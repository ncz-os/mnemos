"""Q03 observation (2026-12-11): ``verbatim_content`` must not be left
holding the PRE-update text after a content PATCH.

The live server showed ``content`` = new text while ``verbatim_content``
still held the old text after ``update_memory``. No engine refreshes the
column on UPDATE (no trigger does either), so every read that surfaces
``verbatim_content`` (get_memory, the search frame pass) showed the old
text beside the new content.

The fix applies the create-path convention in the PATCH handler:

* a content PATCH with NO explicit ``verbatim_content`` mirrors the new
  content into ``verbatim_content`` (same UPDATE, same transaction);
* an explicit ``verbatim_content`` in the SAME request still wins;
* a PATCH that does not carry ``content`` never touches
  ``verbatim_content`` (partial-update semantics preserved).

These tests drive ``memories_handler.update_memory`` through the fake
backend and assert the ``fields`` dict the handler hands the repository —
the exact payload the engine would persist — so the contract is proven on
the handler side, engine-agnostic. The engine-side column write is the
repository's shared ``update_memory`` ABC surface (no per-engine SQL).
"""

from __future__ import annotations

import asyncio


from mnemos.api.dependencies import UserContext
from mnemos.api.routes import memories as memories_handler
from mnemos.domain.models import MemoryUpdateRequest

from tests._fake_backend import install_fake_backend


def _alice(namespace: str = "alice-ns") -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace=namespace,
        authenticated=True,
    )


def _root() -> UserContext:
    return UserContext(
        user_id="admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


def _memory_row(*, content: str = "updated content", verbatim: str = "updated content") -> dict:
    return {
        "id": "memory-1",
        "content": content,
        "category": "solutions",
        "subcategory": None,
        "created": "2026-04-29T12:34:56",
        "updated": "2026-04-29T12:34:56",
        "metadata": "{}",
        "quality_rating": 75,
        "verbatim_content": verbatim,
        "owner_id": "alice",
        "group_id": None,
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "content_hash": "a" * 64,
    }


def _last_call(backend, method: str) -> dict:
    for name, kw in reversed(backend.memories.calls):
        if name == method:
            return kw
    raise AssertionError(f"no {method} call recorded")


def _run_update(monkeypatch, request: MemoryUpdateRequest, user=None):
    backend = install_fake_backend(monkeypatch)

    # Echo the persisted fields back as the post-write row image, the way
    # every engine's ``update_memory ... RETURNING`` does. This lets the
    # response-shape assertions see the synced values. The call is recorded
    # into ``backend.memories.calls`` so ``_last_call`` still works.
    async def _echo_update(tx, memory_id, *, visibility, fields):
        backend.memories.calls.append(
            ("update_memory", {"memory_id": memory_id, "visibility": visibility, "fields": fields})
        )
        row = _memory_row()
        row.update({k: v for k, v in fields.items() if k in row})
        return row

    backend.memories.update_memory = _echo_update

    # The metadata-only PATCH reclassification path reads the existing row
    # through get_memory. Provide a fake row so the handler can proceed.
    async def _fake_get_memory(tx, memory_id, *, visibility, include_archived=False, for_update=False):
        backend.memories.calls.append(
            ("get_memory", {"memory_id": memory_id, "visibility": visibility, "include_archived": include_archived})
        )
        return _memory_row()

    backend.memories.get_memory = _fake_get_memory

    # The post-PATCH re-embed reads the lifecycle embedder; stub it so the
    # test does not load a model. The vector write is fenced by the row's
    # content_hash, which the fake row carries.
    async def _fake_embed(_text):
        return [0.1] * 8

    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_get_embedding", _fake_embed)
    # The PATCH response runs through the injection-defense frame gate by
    # default. These tests assert the PERSISTED fields (the real contract);
    # disabling the frame gate keeps the response comparable to the raw text.
    monkeypatch.setattr(memories_handler, "_should_frame_data", lambda user, **kw: False)
    resp = asyncio.run(memories_handler.update_memory("memory-1", request, user=user or _alice()))
    return backend, resp


# ─────────────────────────── content PATCH syncs verbatim ───────────────────


def test_content_patch_mirrors_new_content_into_verbatim(monkeypatch):
    """A content PATCH with no explicit verbatim_content syncs the column."""
    backend, resp = _run_update(monkeypatch, MemoryUpdateRequest(content="brand new text"), user=_root())
    fields = _last_call(backend, "update_memory")["fields"]
    assert fields["content"] == "brand new text"
    # The Q03 contract: verbatim_content tracks the new content when the
    # PATCH does not carry one explicitly, so no read can show the old text
    # beside the new content.
    assert fields["verbatim_content"] == "brand new text"
    # The response reflects the synced row (root caller: unframed).
    assert resp.content == "brand new text"
    assert resp.verbatim_content == "brand new text"


def test_explicit_verbatim_content_in_same_request_still_wins(monkeypatch):
    """An explicit verbatim_content beats the content mirror (explicit wins)."""
    backend, resp = _run_update(
        monkeypatch,
        MemoryUpdateRequest(content="new text", verbatim_content="caller original"),
        user=_root(),
    )
    fields = _last_call(backend, "update_memory")["fields"]
    assert fields["content"] == "new text"
    assert fields["verbatim_content"] == "caller original"
    assert resp.verbatim_content == "caller original"


# ─────────────────────────── partial PATCH untouched ────────────────────────


def test_metadata_only_patch_does_not_touch_verbatim(monkeypatch):
    """A PATCH without content never writes verbatim_content (partial update)."""
    backend, resp = _run_update(monkeypatch, MemoryUpdateRequest(metadata={"k": "v"}))
    fields = _last_call(backend, "update_memory")["fields"]
    assert "content" not in fields
    assert "verbatim_content" not in fields
    assert fields["metadata"] is not None


def test_category_only_patch_does_not_touch_verbatim(monkeypatch):
    backend, resp = _run_update(monkeypatch, MemoryUpdateRequest(category="facts"))
    fields = _last_call(backend, "update_memory")["fields"]
    assert "content" not in fields
    assert "verbatim_content" not in fields
    assert fields["category"] == "facts"


def test_verbatim_only_patch_writes_verbatim_without_content(monkeypatch):
    """An explicit verbatim_content PATCH writes ONLY that column."""
    backend, resp = _run_update(monkeypatch, MemoryUpdateRequest(verbatim_content="only verbatim changed"))
    fields = _last_call(backend, "update_memory")["fields"]
    assert "content" not in fields
    assert fields["verbatim_content"] == "only verbatim changed"


# ─────────────────────────── response shape ─────────────────────────────────


def test_response_verbatim_matches_persisted_content(monkeypatch):
    """The PATCH response's verbatim_content is the synced value, not stale."""
    backend, resp = _run_update(monkeypatch, MemoryUpdateRequest(content="fresh text"), user=_root())
    # The fake returns the row image the handler persisted into; the response
    # is built from it, so verbatim must equal the new content (root caller:
    # unframed, so the raw text is comparable).
    assert resp.content == "fresh text"
    assert resp.verbatim_content == "fresh text"
    # No stale old text anywhere in the response.
    assert "old" not in (resp.verbatim_content or "")
