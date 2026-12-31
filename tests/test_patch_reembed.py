"""NG-MN-13: PATCH of a memory's content must refresh its stored embedding.

Regression: ``PATCH /memories/{id}`` with new content committed the new
text but left the old vector in place, so semantic search kept matching
the previous text. ``update_memory`` never called the embedder or
``upsert_memory_embedding`` (the only in-module call is the bulk create
path); the replica embed worker (``domain/federation/local_embed.py``)
covers federated rows only.

Acceptance (from the task):

* Failing route test first (SQLite + fake embedder): PATCH content ->
  the stored vector equals embed(new content).
* Embedding is computed after the update commits (outside the
  transaction, like create).
* On embedder failure the stale vector is cleared (embedding NULL) and
  a WARNING logged so the backfill picks the row up.
* Metadata-only PATCH does not re-embed.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace

import pytest
import pytest_asyncio

import mnemos.core.lifecycle as lifecycle
from mnemos.api.dependencies import UserContext
from mnemos.api.routes import memories as memories_route
from mnemos.domain.models import MemoryCreateRequest, MemoryUpdateRequest
from mnemos.persistence.sqlite import SqliteBackend


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path):
    backend = SqliteBackend(
        tmp_path / "patch-reembed.sqlite3",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
    )
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


def _user(user_id: str = "alice") -> UserContext:
    return UserContext(
        user_id=user_id,
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def _embed(text: str) -> list[float]:
    """Deterministic fake embedder: vector is a pure function of text."""
    seed = sum(ord(c) for c in text) % 100
    return [float(seed + i) / 100.0 for i in range(8)]


async def _stored_vector(backend: SqliteBackend, memory_id: str):
    """Read the raw stored ``memories.embedding`` JSON for one row."""
    from mnemos.persistence.sqlite import _fetch_val

    async with backend.transactional() as tx:
        raw = await _fetch_val(tx.conn, "SELECT embedding FROM memories WHERE id = ?", (memory_id,))
    if raw is None:
        return None
    return json.loads(raw) if isinstance(raw, str) else list(raw)


@pytest.fixture
def _route_no_embed(monkeypatch):
    async def _fake_embed(text: str):
        return _embed(text)

    async def _no_publish(*_args, **_kwargs):
        return None

    async def _no_invalidate(*_args, **_kwargs):
        return None

    # NG-MN-13 re-embed runs through mnemos.core.lifecycle._get_embedding
    # (memory_mutations calls the canonical implementation, not the route
    # re-export — see the import-linter fix in memory_mutations.py), so the
    # fake must be installed where the helper reads it, not only on the
    # route binding.
    monkeypatch.setattr(lifecycle, "_get_embedding", _fake_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _fake_embed)
    monkeypatch.setattr(memories_route, "_publish_nats_with_timeout", _no_publish)
    monkeypatch.setattr(memories_route, "_invalidate_caches_after_mutation", _no_invalidate)


@pytest.mark.asyncio
async def test_patch_content_reembeds_stored_vector(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """PATCH content -> stored vector equals embed(new content)."""
    from fastapi import Response

    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="the quick brown fox", category="facts"),
        Response(),
        user=_user(),
    )
    # Create stores the vector inline (dim guard off on sqlite -> raw 8-dim OK).
    vec_before = await _stored_vector(sqlite_backend, created.id)
    assert vec_before == _embed("the quick brown fox"), f"setup: create must store embed(content); got {vec_before!r}"

    # Track whether the re-embed happens inside the transaction.
    state = {"in_tx": False, "embed_inside_tx": 0, "embed_calls": 0}

    async def _tracking_embed(text: str):
        state["embed_calls"] += 1
        if state["in_tx"]:
            state["embed_inside_tx"] += 1
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _tracking_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _tracking_embed)
    original_transactional = sqlite_backend.transactional

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def _tracking_transactional(*args, **kwargs):
        state["in_tx"] = True
        try:
            async with original_transactional(*args, **kwargs) as tx:
                yield tx
        finally:
            state["in_tx"] = False

    monkeypatch.setattr(sqlite_backend, "transactional", _tracking_transactional)

    await memories_route.update_memory(
        created.id,
        MemoryUpdateRequest(content="completely different zebra text"),
        user=_user(),
    )
    vec_after = await _stored_vector(sqlite_backend, created.id)
    assert vec_after == _embed("completely different zebra text"), (
        f"NG-MN-13 regression: PATCH kept the old embedding (before={vec_before!r} after={vec_after!r})"
    )
    assert vec_after != vec_before
    assert state["embed_calls"] >= 1, "PATCH content must call the embedder"
    assert state["embed_inside_tx"] == 0, "re-embed must run AFTER the update commits (outside the transaction)"


@pytest.mark.asyncio
async def test_patch_metadata_only_does_not_reembed(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """Metadata-only PATCH must not touch the stored vector."""
    from fastapi import Response

    calls: list[str] = []

    async def _counting_embed(text: str):
        calls.append(text)
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _counting_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _counting_embed)
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="stable content here", category="facts"),
        Response(),
        user=_user(),
    )
    vec_before = await _stored_vector(sqlite_backend, created.id)
    n_calls_after_create = len(calls)

    await memories_route.update_memory(
        created.id,
        MemoryUpdateRequest(metadata={"note": "just a label"}),
        user=_user(),
    )
    vec_after = await _stored_vector(sqlite_backend, created.id)
    assert vec_after == vec_before, "metadata-only PATCH must not change the stored vector"
    assert len(calls) == n_calls_after_create, "metadata-only PATCH must not call the embedder"


@pytest.mark.asyncio
async def test_patch_embed_failure_clears_stale_vector(sqlite_backend, tmp_path, monkeypatch, _route_no_embed, caplog):
    """On embedder failure the stale vector is cleared (NULL) + WARNING logged."""
    from fastapi import Response

    state = {"fail": False}

    async def _flaky_embed(text: str):
        if state["fail"]:
            raise RuntimeError("model exploded")
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _flaky_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _flaky_embed)
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="original text here", category="facts"),
        Response(),
        user=_user(),
    )
    vec_before = await _stored_vector(sqlite_backend, created.id)
    assert vec_before == _embed("original text here")

    state["fail"] = True
    with caplog.at_level(logging.WARNING, logger="mnemos.api.routes.memories"):
        updated = await memories_route.update_memory(
            created.id,
            MemoryUpdateRequest(content="new text after failure"),
            user=_user(),
        )

    assert updated.embedding_status == "pending"
    vec_after = await _stored_vector(sqlite_backend, created.id)
    assert vec_after is None, (
        f"embedder failure must clear the stale vector (NULL) so the backfill picks the row up; got {vec_after!r}"
    )
    assert any(r.levelno >= logging.WARNING for r in caplog.records), "embedder failure on PATCH must log a WARNING"


@pytest.mark.asyncio
async def test_patch_reversed_completion_keeps_newest_vector(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """Two content PATCHes whose embeds complete out of order keep the newest vector.

    The vector write is fenced by the committed content revision: a slower
    re-embed for an older PATCH must not overwrite the vector a newer PATCH
    already stored. The model round trip runs outside any transaction, so the
    fence is applied at write time, not by holding a lock during embedding.
    """
    from fastapi import Response

    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="original alpha text", category="facts"),
        Response(),
        user=_user(),
    )
    mid = created.id

    gate_older = asyncio.Event()
    older_started = asyncio.Event()

    async def _gated_embed(text: str):
        if text == "content bravo":
            older_started.set()
            await gate_older.wait()
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _gated_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _gated_embed)

    # Older PATCH commits its content, then blocks inside the embedder.
    older_task = asyncio.create_task(
        memories_route.update_memory(mid, MemoryUpdateRequest(content="content bravo"), user=_user())
    )
    await asyncio.wait_for(older_started.wait(), timeout=5)

    # Newer PATCH commits and completes its embed while the older one is blocked.
    await memories_route.update_memory(mid, MemoryUpdateRequest(content="content charlie"), user=_user())
    vec_newer = await _stored_vector(sqlite_backend, mid)
    assert vec_newer == _embed("content charlie"), "setup: newer PATCH must store its own vector"

    # Let the older embed complete last; its write must be fenced out.
    gate_older.set()
    await asyncio.wait_for(older_task, timeout=5)

    vec_final = await _stored_vector(sqlite_backend, mid)
    assert vec_final == _embed("content charlie"), (
        f"reversed completion must retain the newest vector; got {vec_final!r} "
        f"(older embed overwrote the newer committed revision)"
    )


@pytest.mark.asyncio
async def test_patch_older_embed_failure_does_not_clear_newer_vector(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """An older PATCH's embed failure must not clear a newer PATCH's vector.

    The failure-path clear is fenced by the same committed revision as the
    success-path write: once a newer content revision is committed, the older
    failure no longer owns the row's vector and must leave it intact.
    """
    from fastapi import Response

    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="original alpha text", category="facts"),
        Response(),
        user=_user(),
    )
    mid = created.id

    gate_older = asyncio.Event()
    older_started = asyncio.Event()

    async def _gated_flaky_embed(text: str):
        if text == "content bravo":
            older_started.set()
            await gate_older.wait()
            raise RuntimeError("older embed generation failed")
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _gated_flaky_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _gated_flaky_embed)

    older_task = asyncio.create_task(
        memories_route.update_memory(mid, MemoryUpdateRequest(content="content bravo"), user=_user())
    )
    await asyncio.wait_for(older_started.wait(), timeout=5)

    await memories_route.update_memory(mid, MemoryUpdateRequest(content="content charlie"), user=_user())
    vec_newer = await _stored_vector(sqlite_backend, mid)
    assert vec_newer == _embed("content charlie"), "setup: newer PATCH must store its own vector"

    gate_older.set()
    older = await asyncio.wait_for(older_task, timeout=5)
    assert older.embedding_status is None

    vec_final = await _stored_vector(sqlite_backend, mid)
    assert vec_final == _embed("content charlie"), (
        f"an older embed failure must not clear the newer committed vector; got {vec_final!r}"
    )


@pytest.mark.asyncio
async def test_revision_read_is_the_stored_content_hash(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """The fence revision is read from the stored content_hash, not recomputed.

    ``fetch_memory_content_revision`` must return exactly the persisted
    ``content_hash`` column (the single source of truth the conditional
    mutations guard), and ``None`` for an absent or soft-deleted row.
    """
    from fastapi import Response

    from mnemos.persistence.sqlite import _execute, _fetch_val

    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="hash source of truth", category="facts"),
        Response(),
        user=_user(),
    )
    mid = created.id

    async with sqlite_backend.transactional() as tx:
        stored_hash = await _fetch_val(tx.conn, "SELECT content_hash FROM memories WHERE id = ?", (mid,))
        revision = await sqlite_backend.memories.fetch_memory_content_revision(tx, mid)
    assert revision == stored_hash, (
        f"revision must equal the stored content_hash column; got {revision!r} vs {stored_hash!r}"
    )
    assert isinstance(revision, str) and len(revision) == 64

    # Absent row -> no revision.
    async with sqlite_backend.transactional() as tx:
        assert await sqlite_backend.memories.fetch_memory_content_revision(tx, "no-such-id") is None

    # Soft-deleted row -> no live revision (the fence's deleted_at IS NULL guard).
    async with sqlite_backend.transactional() as tx:
        await _execute(tx.conn, "UPDATE memories SET deleted_at = '2026-01-01T00:00:00' WHERE id = ?", (mid,))
    async with sqlite_backend.transactional() as tx:
        assert await sqlite_backend.memories.fetch_memory_content_revision(tx, mid) is None


@pytest.mark.asyncio
async def test_patch_crlf_content_fence_still_matches(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """A CRLF content PATCH still lands its vector — the fence reads the committed hash.

    The revision is read from the stored ``content_hash`` (which the backend
    computes from newline-normalized content), never recomputed from the raw
    PATCH text. So even when the patched content carries CRLF line endings,
    the captured revision matches the persisted column and the vector write
    is applied rather than fenced out.
    """
    from fastapi import Response

    from mnemos.persistence.sqlite import _fetch_val

    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="original text", category="facts"),
        Response(),
        user=_user(),
    )
    mid = created.id
    vec_before = await _stored_vector(sqlite_backend, mid)

    captured: list[str] = []

    async def _capturing_embed(text: str):
        captured.append(text)
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _capturing_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _capturing_embed)

    crlf_content = "first line\r\nsecond line\r\n"
    await memories_route.update_memory(
        mid, MemoryUpdateRequest(content=crlf_content), user=_user()
    )

    assert captured, "CRLF content PATCH must call the embedder"
    vec_after = await _stored_vector(sqlite_backend, mid)
    assert vec_after == _embed(captured[-1]), (
        f"CRLF PATCH must land embed(new content); the fence mismatched if this fails "
        f"(before={vec_before!r} after={vec_after!r})"
    )
    assert vec_after != vec_before, "CRLF PATCH must refresh the vector, not keep the old one"

    # The captured revision still equals the persisted hash after normalization.
    async with sqlite_backend.transactional() as tx:
        stored_hash = await _fetch_val(tx.conn, "SELECT content_hash FROM memories WHERE id = ?", (mid,))
        revision = await sqlite_backend.memories.fetch_memory_content_revision(tx, mid)
    assert revision == stored_hash


@pytest.mark.asyncio
async def test_patch_delete_recreate_during_embedding_fences_old_vector(sqlite_backend, tmp_path, monkeypatch, _route_no_embed):
    """Delete/recreate while an embed is in flight must not receive the old vector.

    The older PATCH commits its content, then blocks inside the embedder.
    While it is blocked the row is deleted and recreated under the same id
    with new content (a new committed revision). When the older embed finally
    completes, its fenced write must not land on the recreated row.
    """
    from fastapi import Response

    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    root = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    created = await memories_route.create_memory(
        MemoryCreateRequest(content="original alpha text", category="facts"),
        Response(),
        user=_user(),
    )
    mid = created.id

    gate_older = asyncio.Event()
    older_started = asyncio.Event()

    async def _gated_embed(text: str):
        if text == "content bravo":
            older_started.set()
            await gate_older.wait()
        return _embed(text)

    monkeypatch.setattr(lifecycle, "_get_embedding", _gated_embed)
    monkeypatch.setattr(memories_route, "_get_embedding", _gated_embed)

    older_task = asyncio.create_task(
        memories_route.update_memory(mid, MemoryUpdateRequest(content="content bravo"), user=_user())
    )
    await asyncio.wait_for(older_started.wait(), timeout=5)

    # Delete and recreate the row under the same id while the older embed blocks.
    async with sqlite_backend.transactional() as tx:
        await sqlite_backend.memories.delete_memory(tx, mid, visibility=root, request_kind="admin_purge")
    async with sqlite_backend.transactional() as tx:
        await sqlite_backend.memories.insert_memory(
            tx,
            memory_id=mid,
            content="charlie recreated text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="alice-ns",
            permission_mode=0,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="charlie recreated text",
            embedding=None,
            created=None,
            updated=None,
        )

    gate_older.set()
    await asyncio.wait_for(older_task, timeout=5)

    vec_final = await _stored_vector(sqlite_backend, mid)
    assert vec_final != _embed("content bravo"), (
        f"delete/recreate during embedding must not receive the old vector; got {vec_final!r}"
    )
    assert vec_final is None, (
        f"recreated row had no embedding and the old fenced write must not land; got {vec_final!r}"
    )
    from mnemos.persistence.sqlite import _fetch_val

    async with sqlite_backend.transactional() as tx:
        content = await _fetch_val(tx.conn, "SELECT content FROM memories WHERE id = ?", (mid,))
    assert content == "charlie recreated text", "the recreated content must survive the older PATCH"


@pytest.mark.asyncio
async def test_clear_join_row_delete_is_hard_not_swallowed(sqlite_backend, tmp_path, monkeypatch):
    """A failed join-row DELETE on the clear path must raise, not degrade.

    CROSS-T02 review finding: the clear path used to swallow
    ``sqlite3.OperationalError`` on ``DELETE FROM memory_embeddings`` and
    log a debug line, claiming parity with the vec0 tolerance. That
    justification was false (the base DELETE was a bare hard _execute)
    and the tolerance is unsafe: the join table is the canonical vector
    source ``semantic_search`` reads, and a failed delete leaves a join
    row for a memory whose mirror embedding is now NULL. Such a row is
    treated as embedded by
    ``count_federated_rows_without_embedding_per_peer`` and skipped by
    ``list_federated_missing_embeddings`` (both require
    ``me.embedding IS NULL`` on the join side), so the row would never be
    re-embedded and the stale vector would keep being served. Pin the
    hard delete: a failing join-row DELETE propagates.
    """
    import sqlite3

    from mnemos.persistence import sqlite as storage

    mid = "hard-delete-probe"
    async with sqlite_backend.transactional() as tx:
        await sqlite_backend.memories.insert_memory(
            tx,
            memory_id=mid,
            content="join-row hard delete probe",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="alice-ns",
            permission_mode=0,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="join-row hard delete probe",
            embedding=_embed("join-row hard delete probe"),
            created=None,
            updated=None,
        )

    real_execute = storage._execute

    async def fail_join_delete(conn, sql, params=()):
        if sql.startswith("DELETE FROM memory_embeddings"):
            raise sqlite3.OperationalError("no such table: memory_embeddings")
        return await real_execute(conn, sql, params)

    monkeypatch.setattr(storage, "_execute", fail_join_delete)

    # The unconditional clear must propagate the failure (not swallow it).
    with pytest.raises(sqlite3.OperationalError):
        async with sqlite_backend.transactional() as tx:
            await sqlite_backend.memories.clear_memory_embedding(tx, mid)

    # The fenced clear on a matching revision must propagate too.
    async with sqlite_backend.transactional() as tx:
        rev = await sqlite_backend.memories.fetch_memory_content_revision(tx, mid)
    with pytest.raises(sqlite3.OperationalError):
        async with sqlite_backend.transactional() as tx:
            await sqlite_backend.memories.clear_memory_embedding_if_revision(
                tx, mid, expected_revision=rev
            )


@pytest.mark.asyncio
async def test_reembed_fence_miss_is_logged_diagnosable(monkeypatch, caplog):
    """A fence miss (``False``) on the post-PATCH re-embed is logged at DEBUG.

    CROSS-T02 review finding: the three fenced calls in
    ``_reembed_memory_after_patch`` discarded the returned bool, so a
    dropped vector write — the expected outcome when a newer revision has
    already claimed the row — was indistinguishable in the logs from an
    applied write, and a genuinely lost vector refresh left no trace.
    Each fenced call now records a DEBUG line on a miss; an applied write
    (``True``) records nothing extra.
    """
    import logging
    from contextlib import asynccontextmanager

    from mnemos.api import memory_mutations
    from mnemos.core import lifecycle

    class _FakeMemories:
        def __init__(self, fenced_result):
            self._fenced_result = fenced_result
            self.calls: list[tuple[str, str, str]] = []

        async def set_memory_embedding_if_revision(self, tx, memory_id, vec, *, expected_revision):
            self.calls.append(("set", memory_id, expected_revision))
            return self._fenced_result

        async def clear_memory_embedding_if_revision(self, tx, memory_id, *, expected_revision):
            self.calls.append(("clear", memory_id, expected_revision))
            return self._fenced_result

    class _FakeBackend:
        def __init__(self, fenced_result):
            self.memories = _FakeMemories(fenced_result)

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def _vector_embed(text: str):
        return _embed(text)

    async def _failing_embed(text: str):
        raise RuntimeError("model exploded")

    async def _empty_embed(text: str):
        return []

    logger_name = "mnemos.api.memory_mutations"

    def _fenced_out_records():
        return [
            record
            for record in caplog.records
            if record.levelno == logging.DEBUG and "fenced out" in record.getMessage()
        ]

    # Success path fenced out: the set returns False -> one DEBUG line.
    monkeypatch.setattr(lifecycle, "_get_embedding", _vector_embed)
    backend = _FakeBackend(False)
    with caplog.at_level(logging.DEBUG, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-1", embed_text="text one", expected_revision="rev-1"
        )
    assert backend.memories.calls == [("set", "mem-1", "rev-1")]
    assert _fenced_out_records(), "a fenced-out vector write must be logged at DEBUG"

    # Embedder-failure path fenced out: the clear returns False -> DEBUG.
    caplog.clear()
    monkeypatch.setattr(lifecycle, "_get_embedding", _failing_embed)
    backend = _FakeBackend(False)
    with caplog.at_level(logging.DEBUG, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-2", embed_text="text two", expected_revision="rev-2"
        )
    assert backend.memories.calls == [("clear", "mem-2", "rev-2")]
    assert _fenced_out_records(), "a fenced-out stale-vector clear must be logged at DEBUG"

    # Empty-embed path fenced out: the clear returns False -> DEBUG.
    caplog.clear()
    monkeypatch.setattr(lifecycle, "_get_embedding", _empty_embed)
    backend = _FakeBackend(False)
    with caplog.at_level(logging.DEBUG, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-3", embed_text="text three", expected_revision="rev-3"
        )
    assert backend.memories.calls == [("clear", "mem-3", "rev-3")]
    assert _fenced_out_records(), "a fenced-out empty-embed clear must be logged at DEBUG"

    # An applied write (fence matched) records no fence-miss line.
    caplog.clear()
    monkeypatch.setattr(lifecycle, "_get_embedding", _vector_embed)
    backend = _FakeBackend(True)
    with caplog.at_level(logging.DEBUG, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-4", embed_text="text four", expected_revision="rev-4"
        )
    assert backend.memories.calls == [("set", "mem-4", "rev-4")]
    assert not _fenced_out_records(), "an applied vector write must not log a fence miss"


@pytest.mark.asyncio
async def test_falsy_vector_branch_is_live_and_distinct_from_failure(monkeypatch, caplog):
    """The falsy-vector branch is reachable code, distinct from the raise path.

    CROSS-T02 r9 review finding: the ``if not vec:`` branch after the
    try/except in ``_reembed_memory_after_patch`` was reported as dead
    code. Pin the real behavior of the single shared failure path: an
    embedder that RAISES and an embedder that RETURNS [] both reach the
    one fenced clear, and the two WARNINGs name the distinct causes, so
    the falsy-vector case is provably live and handled separately from
    a successful embed (which is the only path that writes).
    """
    from contextlib import asynccontextmanager

    from mnemos.api import memory_mutations
    from mnemos.core import lifecycle

    class _RecordingMemories:
        def __init__(self):
            self.calls: list[tuple[str, str]] = []

        async def set_memory_embedding_if_revision(self, tx, memory_id, vec, *, expected_revision):
            self.calls.append(("set", memory_id))
            return True

        async def clear_memory_embedding_if_revision(self, tx, memory_id, *, expected_revision):
            self.calls.append(("clear", memory_id))
            return True

    class _RecordingBackend:
        def __init__(self):
            self.memories = _RecordingMemories()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def _failing_embed(text: str):
        raise RuntimeError("model exploded")

    async def _empty_embed(text: str):
        return []

    logger_name = "mnemos.api.memory_mutations"

    # Raise path: one fenced clear, WARNING names the failure cause.
    caplog.clear()
    monkeypatch.setattr(lifecycle, "_get_embedding", _failing_embed)
    backend = _RecordingBackend()
    with caplog.at_level(logging.WARNING, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-raise", embed_text="text", expected_revision="rev-1"
        )
    assert backend.memories.calls == [("clear", "mem-raise")]
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("embed generation failed" in m for m in warnings), warnings
    assert not any("returned empty" in m for m in warnings), warnings

    # Empty-vector path: one fenced clear, WARNING names the empty cause.
    caplog.clear()
    monkeypatch.setattr(lifecycle, "_get_embedding", _empty_embed)
    backend = _RecordingBackend()
    with caplog.at_level(logging.WARNING, logger=logger_name):
        await memory_mutations._reembed_memory_after_patch(
            backend, "mem-empty", embed_text="text", expected_revision="rev-2"
        )
    assert backend.memories.calls == [("clear", "mem-empty")], (
        "the falsy-vector branch must be live code: an empty embedder result "
        f"reaches the fenced clear; got {backend.memories.calls!r}"
    )
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("returned empty" in m for m in warnings), warnings
    assert not any("embed generation failed" in m for m in warnings), warnings
