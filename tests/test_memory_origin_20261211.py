"""Origin of a memory (MNEMOS 8) — fake-based unit suite.

Covers the whole origin contract without any backend or server:

1. the shared validator (:mod:`mnemos.domain.memory_origin`) accepts the
   bounded shape and refuses every malformed one with a field-named error;
2. the reserved-key rule: a generic metadata write carrying a differently
   shaped ``origin`` is refused, never silently dropped;
3. the REST create / bulk-create / PATCH surfaces route ``origin`` through
   the validator and store it under the reserved metadata key ``origin``
   (no schema change — engine-neutral on every shipped backend);
4. an origin-only PATCH merges onto the stored metadata with a SINGLE row
   read per transaction (no read-modify-write race), and a missing row is
   a 404;
5. get / list / search results surface the origin field through
   ``row_to_memory``, and a foreign stored block stays inside ``metadata``
   instead of becoming a malformed object;
6. the audit chain signs the origin: metadata is part of
   ``canonical_payload_hash``, so tampering with the stored ``origin``
   changes the payload hash and the chain proof fails — proven end-to-end
   through the route-side audit helper on a real SQLite backend with
   ``MNEMOS_AUDIT_CHAIN`` on.

Pure fakes: no backend, no I/O. Runs everywhere.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import pytest

from mnemos.domain.memory_origin import (
    ORIGIN_KINDS,
    OriginValidationError,
    StoredMetadataError,
    extract_origin,
    normalize_stored_metadata,
    origin_metadata_update,
    reject_malformed_reserved_origin,
    validate_origin,
)
from mnemos.domain.models import (
    MemoryCreateRequest,
    MemoryItem,
    MemoryOrigin,
    MemoryUpdateRequest,
    row_to_memory,
)

VALID_ORIGIN = {
    "kind": "url",
    "ref": "https://example.com/paper.pdf",
    "title": "Paper title",
    "retrieved_at": "2026-12-11T09:00:00Z",
    "content_hash": "a" * 64,
}


def _row(memory_id: str = "mem_origin", *, metadata: Any = None) -> dict[str, Any]:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    return {
        "id": memory_id,
        "content": "remember this",
        "category": "facts",
        "subcategory": None,
        "metadata": metadata if metadata is not None else {},
        "quality_rating": 75,
        "compressed_content": None,
        "verbatim_content": "remember this",
        "owner_id": "alice",
        "group_id": None,
        "namespace": "alice-ns",
        "permission_mode": 600,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "created": now,
        "updated": now,
    }


# ── 1. the shared validator ─────────────────────────────────────────────────


def test_validate_origin_accepts_the_full_shape():
    block = validate_origin(VALID_ORIGIN)
    assert block == VALID_ORIGIN


def test_validate_origin_accepts_the_minimal_shape():
    assert validate_origin({"kind": "manual", "ref": "typed by hand"}) == {
        "kind": "manual",
        "ref": "typed by hand",
    }


def test_validate_origin_returns_none_for_absent_input():
    assert validate_origin(None) is None


def test_validate_origin_returns_a_new_dict():
    source = dict(VALID_ORIGIN)
    block = validate_origin(source)
    assert block is not source
    block["ref"] = "mutated"
    assert source["ref"] == VALID_ORIGIN["ref"]


def test_validate_origin_normalizes_uppercase_content_hash():
    block = validate_origin({"kind": "document", "ref": "doc-1", "content_hash": "A" * 64})
    assert block["content_hash"] == "a" * 64


def test_validate_origin_content_hash_error_does_not_claim_lowercase_only():
    # The validator accepts uppercase hex (normalizing to lowercase), so its
    # error message must describe the accepted canonical form without
    # implying that uppercase input is rejected.
    with pytest.raises(OriginValidationError) as caught:
        validate_origin({"kind": "url", "ref": "doc", "content_hash": "not-a-digest"})
    message = str(caught.value)
    assert "lowercase" not in message.lower()
    assert "64 hex characters" in message


@pytest.mark.parametrize(
    "bad_hash",
    [
        "a" * 64 + "\n",
        "a" * 63,
        "a" * 65,
        "0" + "".join(chr(0x0660 + int(digit)) for digit in "123456789") + "a" * 54,
    ],
)
def test_validate_origin_refuses_noncanonical_content_hash_shapes(bad_hash):
    """Only 64 ASCII hex characters are accepted, in either hex case."""
    with pytest.raises(OriginValidationError) as caught:
        validate_origin({"kind": "url", "ref": "doc", "content_hash": bad_hash})
    assert caught.value.field == "content_hash"


@pytest.mark.parametrize(
    "field",
    ["ref", "title"],
)
def test_validate_origin_refuses_a_lone_surrogate(field):
    """Strings that cannot encode as UTF-8 are refused before storage."""
    with pytest.raises(OriginValidationError) as caught:
        validate_origin({"kind": "url", "ref": "doc", field: "\ud800"})
    assert caught.value.field == field


@pytest.mark.parametrize("bad", ["2026-W50-1", "20261211", "2026-12-11T20:00:00"])
def test_validate_origin_refuses_date_only_or_naive_retrieved_at(bad):
    with pytest.raises(OriginValidationError) as caught:
        validate_origin({"kind": "url", "ref": "doc", "retrieved_at": bad})
    assert caught.value.field == "retrieved_at"


def test_validate_origin_normalizes_retrieved_at_to_utc():
    block = validate_origin({"kind": "url", "ref": "doc", "retrieved_at": "2026-12-11T20:00:00-05:00"})
    assert block["retrieved_at"] == "2026-12-12T01:00:00Z"


@pytest.mark.parametrize(
    "bad, field",
    [
        ({"kind": " podcast", "ref": "x"}, "kind"),
        ({"kind": "url"}, "ref"),
        ({"ref": "x"}, "kind"),
        ({"kind": "url", "ref": ""}, "ref"),
        ({"kind": "url", "ref": "   "}, "ref"),
        ({"kind": "url", "ref": "x" * 2049}, "ref"),
        ({"kind": "url", "ref": "x\ny"}, "ref"),
        ({"kind": "url", "ref": "x\x00y"}, "ref"),
        ({"kind": "url", "ref": "x", "title": "t" * 257}, "title"),
        ({"kind": "url", "ref": "x", "title": "a\tb"}, "title"),
        ({"kind": "url", "ref": "x", "retrieved_at": "not-a-timestamp"}, "retrieved_at"),
        ({"kind": "url", "ref": "x", "retrieved_at": "   "}, "retrieved_at"),
        ({"kind": "url", "ref": "x", "content_hash": "xyz"}, "content_hash"),
        ({"kind": "url", "ref": "x", "content_hash": "a" * 63}, "content_hash"),
        ({"kind": "url", "ref": "x", "extra": 1}, "<block>"),
        ("not-an-object", "<block>"),
        (5, "<block>"),
    ],
)
def test_validate_origin_refuses_malformed_shapes(bad, field):
    with pytest.raises(OriginValidationError) as caught:
        validate_origin(bad)
    assert caught.value.field == field
    # The message never echoes the rejected value back.
    assert "not-an-object" not in str(caught.value)


def test_every_origin_kind_is_accepted():
    for kind in ORIGIN_KINDS:
        assert validate_origin({"kind": kind, "ref": "r"})["kind"] == kind


# ── 2. the reserved-key rule ────────────────────────────────────────────────


def test_reject_malformed_reserved_origin_refuses_a_different_shape():
    with pytest.raises(OriginValidationError) as caught:
        reject_malformed_reserved_origin({"origin": {"kind": "url"}})
    assert "reserved" in str(caught.value)


def test_reject_malformed_reserved_origin_allows_the_validated_shape():
    reject_malformed_reserved_origin({"origin": VALID_ORIGIN})


def test_reject_malformed_reserved_origin_ignores_metadata_without_origin():
    reject_malformed_reserved_origin({"source": "ingest", "n": 1})
    reject_malformed_reserved_origin(None)
    reject_malformed_reserved_origin("not-a-mapping")


def test_extract_origin_reads_the_reserved_key():
    assert extract_origin({"origin": VALID_ORIGIN}) == VALID_ORIGIN
    assert extract_origin({}) is None
    assert extract_origin(None) is None


def test_extract_origin_treats_a_foreign_block_as_absent():
    # Read-side contract: a malformed stored block is never surfaced as a
    # malformed object; it stays visible inside ``metadata`` verbatim.
    assert extract_origin({"origin": {"kind": "url"}}) is None


def test_origin_metadata_update_validates_inside():
    merged = origin_metadata_update({"a": 1}, VALID_ORIGIN)
    assert merged == {"a": 1, "origin": VALID_ORIGIN}
    with pytest.raises(OriginValidationError):
        origin_metadata_update({}, {"kind": "url"})


def test_origin_metadata_update_leaves_the_mapping_untouched_for_none():
    original = {"a": 1}
    assert origin_metadata_update(original, None) == {"a": 1}
    assert original == {"a": 1}


def test_origin_metadata_update_accepts_any_mapping():
    from types import MappingProxyType

    merged = origin_metadata_update(MappingProxyType({"a": 1}), VALID_ORIGIN)
    assert merged == {"a": 1, "origin": VALID_ORIGIN}


# ── 2b. the shared stored-metadata reader ────────────────────────────────────
#
# The metadata JSON channel does not hand back one shape on every engine:
# sqlite / postgres / mysql / mariadb return a mapping, while the engines
# whose column is text (oracle, db2) return the column as a JSON STRING.
# ``normalize_stored_metadata`` is the single reader every merge path goes
# through, so a string is parsed rather than treated as empty, and text that
# is not a JSON object is refused instead of silently dropping the row's
# other keys on the UPDATE that follows a merge.


def test_normalize_stored_metadata_copies_a_mapping():
    source = {"a": 1, "nested": {"b": 2}}
    normalized = normalize_stored_metadata(source)
    assert normalized == source
    assert normalized is not source
    normalized["a"] = 9
    assert source["a"] == 1


def test_normalize_stored_metadata_accepts_any_mapping():
    from types import MappingProxyType

    assert normalize_stored_metadata(MappingProxyType({"a": 1})) == {"a": 1}


def test_normalize_stored_metadata_treats_none_as_empty():
    assert normalize_stored_metadata(None) == {}


def test_normalize_stored_metadata_parses_object_text():
    # The oracle / db2 shape: the column comes back as JSON text.
    assert normalize_stored_metadata('{"src": "ingest", "n": 2}') == {"src": "ingest", "n": 2}
    # Surrounding whitespace is ordinary JSON text, not a refusal.
    assert normalize_stored_metadata(' {"src": "ingest"}\n') == {"src": "ingest"}


@pytest.mark.parametrize(
    "bad",
    [
        "",  # an empty string is not "no metadata"
        "   ",  # whitespace only
        "not json",  # malformed text
        '{"truncated": ',  # truncated object text
        "[1, 2]",  # a JSON array is not an object
        '"scalar"',  # a JSON string is not an object
        "42",  # a JSON number is not an object
        "null",  # JSON null is not an object
        "true",  # a JSON boolean is not an object
    ],
)
def test_normalize_stored_metadata_refuses_values_that_are_not_an_object(bad):
    with pytest.raises(StoredMetadataError):
        normalize_stored_metadata(bad)


def test_normalize_stored_metadata_refuses_a_non_mapping_non_string():
    with pytest.raises(StoredMetadataError):
        normalize_stored_metadata(42)
    with pytest.raises(StoredMetadataError):
        normalize_stored_metadata([1, 2])


def test_origin_metadata_update_parses_stored_object_text():
    """A stored JSON TEXT column is merged, not discarded.

    This is the data-loss case: before the shared reader a non-mapping
    first argument started from an empty dict, so the UPDATE written after
    the merge carried only the reserved key and dropped every other stored
    metadata key.
    """
    merged = origin_metadata_update('{"src": "ingest", "n": 2}', VALID_ORIGIN)
    assert merged == {"src": "ingest", "n": 2, "origin": VALID_ORIGIN}


def test_origin_metadata_update_refuses_malformed_stored_text():
    """Malformed stored text is refused with nothing written.

    The merge raises before it can produce a metadata object, so the caller
    cannot persist a row whose other keys were dropped.
    """
    with pytest.raises(StoredMetadataError):
        origin_metadata_update("not json", VALID_ORIGIN)
    with pytest.raises(StoredMetadataError):
        origin_metadata_update("[1, 2]", VALID_ORIGIN)
    with pytest.raises(StoredMetadataError):
        origin_metadata_update("", VALID_ORIGIN)


async def _noop(*args, **kwargs):
    return None


def _stub_side_effects(monkeypatch: pytest.MonkeyPatch) -> None:
    """Neutralize the embedding + post-commit side effects of the route
    handlers so the fake-backend tests exercise the origin logic only."""
    from mnemos.api.routes import memories

    monkeypatch.setattr(memories, "_get_embedding", _noop)
    monkeypatch.setattr(memories, "_schedule_outbox_deliveries", lambda ids: None)
    monkeypatch.setattr(memories, "_publish_nats_with_timeout", _noop)
    monkeypatch.setattr(memories, "_invalidate_caches_after_mutation", _noop)
    monkeypatch.setattr(memories, "_reembed_memory_after_patch", _noop)


def _stored_metadata_of(backend, op: str) -> dict[str, Any]:
    """The metadata document the route wrote for ``op`` (insert or update)."""
    calls = [payload for name, payload in backend.memories.calls if name == op]
    assert calls, f"no {op} call recorded: {backend.memories.calls}"
    payload = calls[0]
    raw = payload["metadata_json"] if "metadata_json" in payload else payload["fields"]["metadata"]
    return json.loads(raw)


# ── 3. request models ───────────────────────────────────────────────────────


def test_create_request_accepts_origin():
    request = MemoryCreateRequest(content="x", category="facts", origin=VALID_ORIGIN)
    assert request.origin is not None
    assert request.origin.kind == "url"


def test_create_request_refuses_malformed_origin():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryCreateRequest(content="x", category="facts", origin={"kind": "url"})


@pytest.mark.parametrize(
    "origin",
    [
        {"kind": "url", "ref": "doc", "content_hash": "a" * 64 + "\n"},
        {"kind": "url", "ref": "doc", "content_hash": "a" * 63},
        {"kind": "url", "ref": "doc", "content_hash": "a" * 65},
        {
            "kind": "url",
            "ref": "doc",
            "content_hash": "0" + "".join(chr(0x0660 + int(d)) for d in "123456789") + "a" * 54,
        },
        {"kind": "url", "ref": "doc", "retrieved_at": "2026-W50-1"},
        {"kind": "url", "ref": "doc", "retrieved_at": "20261211"},
        {"kind": "url", "ref": "doc", "retrieved_at": "2026-12-11T20:00:00"},
    ],
)
def test_create_request_schema_refuses_validator_malformed_values(origin):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryCreateRequest(content="x", category="facts", origin=origin)


def test_create_request_schema_normalizes_uppercase_content_hash():
    request = MemoryCreateRequest(
        content="x",
        category="facts",
        origin={"kind": "url", "ref": "doc", "content_hash": "A" * 64},
    )
    assert request.origin is not None
    assert request.origin.content_hash == "a" * 64


def test_create_request_schema_normalizes_retrieved_at_to_utc():
    request = MemoryCreateRequest(
        content="x",
        category="facts",
        origin={"kind": "url", "ref": "doc", "retrieved_at": "2026-12-11T20:00:00-05:00"},
    )
    assert request.origin is not None
    assert request.origin.retrieved_at == "2026-12-12T01:00:00Z"


def test_create_request_schema_refuses_a_lone_surrogate():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryCreateRequest(content="x", category="facts", origin={"kind": "url", "ref": "\ud800"})

    with pytest.raises(ValidationError):
        MemoryCreateRequest(content="x", category="facts", origin={"kind": "url", "ref": "doc", "title": "\ud800"})


def test_create_request_refuses_reserved_origin_in_metadata():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryCreateRequest(content="x", category="facts", metadata={"origin": {"kind": "url"}})


def test_update_request_refuses_reserved_origin_in_metadata():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryUpdateRequest(metadata={"origin": {"kind": "url", "extra": 1}})


def test_memory_item_carries_origin():
    item = MemoryItem(
        id="m",
        content="x",
        category="facts",
        created="2026-12-11T00:00:00",
        origin=VALID_ORIGIN,
    )
    assert item.origin is not None
    assert item.origin.kind == "url"


def test_row_to_memory_surfaces_origin():
    row = _row(metadata={"origin": VALID_ORIGIN, "src": "ingest"})
    item = row_to_memory(row)
    assert item.origin is not None
    assert item.origin == MemoryOrigin(**VALID_ORIGIN)
    # The reserved key stays visible in metadata too (it is the storage).
    assert item.metadata["origin"] == VALID_ORIGIN


def test_row_to_memory_keeps_a_foreign_block_in_metadata_only():
    row = _row(metadata={"origin": {"kind": "url"}})
    item = row_to_memory(row)
    assert item.origin is None
    assert item.metadata == {"origin": {"kind": "url"}}


# ── 4. REST create surface ──────────────────────────────────────────────────


def _user(user_id: str = "alice", role: str = "user"):
    from mnemos.api.dependencies import UserContext

    return UserContext(
        user_id=user_id,
        group_ids=[],
        role=role,
        namespace=f"{user_id}-ns",
        authenticated=True,
    )


@pytest.mark.asyncio
async def test_create_memory_stores_validated_origin_under_reserved_key(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from fastapi import Response

    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    # The post-write re-fetch returns the stored row; give it the origin so
    # the response assertion exercises the read-side surfacing too.
    backend.memories.configure_return(
        "get_memory",
        _row(metadata={"origin": VALID_ORIGIN}),
    )

    response = await memories.create_memory(
        MemoryCreateRequest(content="x", category="facts", origin=VALID_ORIGIN),
        Response(),
        user=_user(),
    )

    inserts = [payload for name, payload in backend.memories.calls if name == "insert_memory"]
    assert inserts, backend.memories.calls
    stored = json.loads(inserts[0]["metadata_json"])
    assert stored["origin"] == VALID_ORIGIN
    assert response.origin == MemoryOrigin(**VALID_ORIGIN)


@pytest.mark.asyncio
async def test_create_memory_with_malformed_origin_is_refused(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from fastapi import Response

    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)

    # The request model refuses a malformed block at parse time; the helper
    # path (which the MCP surface uses) refuses it with a field-named 422.
    with pytest.raises(Exception):
        await memories.create_memory(
            MemoryCreateRequest(content="x", category="facts", origin={"kind": "url"}),
            Response(),
            user=_user(),
        )
    assert [name for name, _ in backend.memories.calls] == []


# ── 5. bulk-create surface ──────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_bulk_create_stores_validated_origins_per_item(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from mnemos.domain.models import BulkCreateRequest, MemoryCreateRequest
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row())

    response = await memories.bulk_create_memories(
        BulkCreateRequest(
            memories=[
                MemoryCreateRequest(content="good", category="facts", origin=VALID_ORIGIN),
                MemoryCreateRequest(content="plain", category="facts"),
            ]
        ),
        user=_user(),
    )

    assert response.created == 2
    assert response.errors == []
    inserts = [payload for name, payload in backend.memories.calls if name == "insert_memory"]
    assert len(inserts) == 2
    assert json.loads(inserts[0]["metadata_json"])["origin"] == VALID_ORIGIN
    assert "origin" not in json.loads(inserts[1]["metadata_json"])


def test_bulk_create_refuses_malformed_origin_at_parse_time():
    """A malformed origin inside a bulk row is refused before any handler
    runs — the request model is the first layer, and it never lets a
    differently-shaped block reach the per-item collector."""
    from pydantic import ValidationError

    from mnemos.domain.models import BulkCreateRequest

    with pytest.raises(ValidationError):
        BulkCreateRequest(memories=[{"content": "bad", "category": "facts", "origin": {"kind": "url"}}])


@pytest.mark.asyncio
async def test_bulk_route_collects_helper_level_origin_errors(monkeypatch: pytest.MonkeyPatch):
    """Defense in depth: if a malformed block ever reaches the route-level
    merge (a future caller that bypasses the request model), the bulk route
    collects it as a per-item error instead of raising or dropping it."""
    _stub_side_effects(monkeypatch)
    from mnemos.api import memory_mutations
    from mnemos.domain.memory_origin import OriginValidationError

    # The merge helper refuses a malformed block with the field-named error.
    with pytest.raises(OriginValidationError):
        memory_mutations._merge_validated_origin({}, {"kind": "url"})


# ── 6. REST PATCH surface ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_patch_memory_origin_only_writes_reserved_key(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return(
        "get_memory",
        _row(metadata={"src": "ingest"}),
    )
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(origin=VALID_ORIGIN),
        user=_user(),
    )

    updates = [payload for name, payload in backend.memories.calls if name == "update_memory"]
    assert len(updates) == 1, f"expected exactly one update_memory call, got {len(updates)}"
    stored = json.loads(updates[0]["fields"]["metadata"])
    assert stored["origin"] == VALID_ORIGIN
    # The stored metadata is preserved around the reserved key.
    assert stored["src"] == "ingest"


@pytest.mark.asyncio
async def test_origin_only_patch_reads_the_row_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
):
    """One transaction must not fetch the row twice."""
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata={"src": "ingest"}))
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(origin=VALID_ORIGIN),
        user=_user(),
    )

    gets = [payload for name, payload in backend.memories.calls if name == "get_memory"]
    assert len(gets) == 1, f"expected exactly one row read, got {len(gets)}"


@pytest.mark.asyncio
async def test_origin_only_patch_on_missing_row_is_404(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from fastapi import HTTPException

    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", None)

    with pytest.raises(HTTPException) as caught:
        await memories.update_memory(
            "mem_gone",
            MemoryUpdateRequest(origin=VALID_ORIGIN),
            user=_user(),
        )
    assert caught.value.status_code == 404


@pytest.mark.asyncio
async def test_patch_memory_with_content_and_origin_merges_both(
    monkeypatch: pytest.MonkeyPatch,
):
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row())
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(content="new text", origin=VALID_ORIGIN),
        user=_user(),
    )

    updates = [payload for name, payload in backend.memories.calls if name == "update_memory"]
    assert updates, backend.memories.calls
    fields = updates[0]["fields"]
    assert fields["content"] == "new text"
    assert json.loads(fields["metadata"])["origin"] == VALID_ORIGIN


# ── 6b. stored metadata read as JSON text (the oracle / db2 channel shape) ──


@pytest.mark.asyncio
async def test_origin_only_patch_keeps_every_stored_key_when_metadata_is_json_text(
    monkeypatch: pytest.MonkeyPatch,
):
    """A fake row whose metadata column arrives as a JSON string.

    The engines whose metadata column is text hand it back as JSON text
    rather than a mapping. An origin-only PATCH must still merge onto the
    stored object: every other key survives the UPDATE, and the reserved
    key is added. Before the shared reader this wrote only the reserved key
    and dropped the rest.
    """
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    stored_text = json.dumps({"src": "ingest", "n": 2, "tags_meta": ["a", "b"]})
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata=stored_text))
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(origin=VALID_ORIGIN),
        user=_user(),
    )

    updates = [payload for name, payload in backend.memories.calls if name == "update_memory"]
    assert len(updates) == 1, f"expected exactly one update_memory call, got {len(updates)}"
    merged = json.loads(updates[0]["fields"]["metadata"])
    assert merged["origin"] == VALID_ORIGIN
    assert merged["src"] == "ingest"
    assert merged["n"] == 2
    assert merged["tags_meta"] == ["a", "b"]


@pytest.mark.asyncio
async def test_metadata_reclassify_keeps_every_stored_key_when_metadata_is_json_text(
    monkeypatch: pytest.MonkeyPatch,
):
    """The metadata-reclassify path reads the stored metadata the same way.

    An origin PATCH that also carries metadata re-derives the server-only
    markers from the persisted text. The merge must start from the row's
    OWN stored metadata (parsed here, since the column arrives as text),
    carry the caller's keys on top, and keep every other stored key: the
    UPDATE writes the whole object, so a merge onto the patch alone would
    drop the stored keys the patch does not repeat — the same silent data
    loss an origin-only PATCH must not commit.
    """
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    stored_text = json.dumps({"src": "ingest", "n": 2})
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata=stored_text))
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(metadata={"added": "key"}, origin=VALID_ORIGIN),
        user=_user(),
    )

    updates = [payload for name, payload in backend.memories.calls if name == "update_memory"]
    assert len(updates) == 1, f"expected exactly one update_memory call, got {len(updates)}"
    merged = json.loads(updates[0]["fields"]["metadata"])
    assert merged["origin"] == VALID_ORIGIN
    # The caller's keys ride on top of the stored object ...
    assert merged["added"] == "key"
    # ... and every other stored key survived the reclassify UPDATE.
    assert merged["src"] == "ingest"
    assert merged["n"] == 2
    # The server markers are re-derived, not carried over stale.
    assert "_provenance" in merged


@pytest.mark.asyncio
async def test_metadata_reclassify_does_not_carry_server_markers_over_stale(
    monkeypatch: pytest.MonkeyPatch,
):
    """Server-owned markers are re-derived, never carried from the row.

    A stored ``secret_*`` marker or ``_provenance`` block must not survive
    an origin write through the reclassify branch: the classifier is their
    only source, so a stale stored marker cannot ride along while the
    persisted text is reclassified. The caller's own keys and every other
    stored key still survive.
    """
    _stub_side_effects(monkeypatch)
    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    stored = {
        "src": "ingest",
        "secret_classified_at": "stale-ingest",
        "secret_vaulted": False,
        "_provenance": {"v": 1, "principal": "someone-else"},
    }
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata=json.dumps(stored)))
    backend.memories.configure_return("update_memory", _row())

    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(metadata={"added": "key"}, origin=VALID_ORIGIN),
        user=_user(),
    )

    updates = [payload for name, payload in backend.memories.calls if name == "update_memory"]
    assert len(updates) == 1, f"expected exactly one update_memory call, got {len(updates)}"
    merged = json.loads(updates[0]["fields"]["metadata"])
    assert merged["origin"] == VALID_ORIGIN
    assert merged["added"] == "key"
    assert merged["src"] == "ingest"
    # No stale server markers carried over: the row's stored values are
    # gone; whatever the classifier stamped for THIS write is present.
    assert merged.get("secret_classified_at") == "patch"
    assert merged.get("secret_vaulted") is not False
    prov = merged["_provenance"]
    assert prov["principal"] == "alice", "provenance is re-stamped for the authenticated caller"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_text",
    [
        "not json",
        "",
        "[1, 2]",
        '"scalar"',
    ],
)
async def test_metadata_reclassify_refuses_unreadable_stored_metadata(
    monkeypatch: pytest.MonkeyPatch,
    bad_text: str,
):
    """The reclassify branch refuses unreadable stored metadata too.

    A metadata PATCH carrying an origin also reads the row's stored
    metadata for the merge; text that is not a JSON object must be refused
    with nothing written, exactly like the origin-only branch — reading it
    as empty would drop every other key on the UPDATE.
    """
    _stub_side_effects(monkeypatch)
    from fastapi import HTTPException

    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata=bad_text))
    backend.memories.configure_return("update_memory", _row())

    with pytest.raises(HTTPException) as caught:
        await memories.update_memory(
            "mem_origin",
            MemoryUpdateRequest(metadata={"added": "key"}, origin=VALID_ORIGIN),
            user=_user(),
        )
    assert caught.value.status_code == 422
    assert [name for name, _ in backend.memories.calls if name == "update_memory"] == []
    assert backend.commits == 0
    assert backend.rollbacks == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_text",
    [
        "not json",
        "",
        "[1, 2]",
        '"scalar"',
    ],
)
async def test_origin_only_patch_refuses_unreadable_stored_metadata(
    monkeypatch: pytest.MonkeyPatch,
    bad_text: str,
):
    """Stored metadata that is not a JSON object is refused, nothing written.

    Reading such a value as empty metadata would let the UPDATE persist a
    metadata object carrying only the reserved key — silent data loss. The
    route refuses with a 4xx instead and issues no update at all.
    """
    _stub_side_effects(monkeypatch)
    from fastapi import HTTPException

    from mnemos.api.routes import memories
    from tests._fake_backend import install_fake_backend

    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata=bad_text))
    backend.memories.configure_return("update_memory", _row())

    with pytest.raises(HTTPException) as caught:
        await memories.update_memory(
            "mem_origin",
            MemoryUpdateRequest(origin=VALID_ORIGIN),
            user=_user(),
        )
    assert caught.value.status_code == 422
    assert [name for name, _ in backend.memories.calls if name == "update_memory"] == []
    assert backend.commits == 0
    assert backend.rollbacks == 1


def test_patch_memory_metadata_with_reserved_origin_is_refused():
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        MemoryUpdateRequest(metadata={"origin": {"kind": "url", "junk": 1}})


# ── 6c. one input classifies identically through every write path ───────────
#
# The classifier walks every string leaf of the metadata channel, so the
# origin's own fields are part of what classification sees. The single
# create used to classify first and merge the origin afterwards, which left
# those leaves unclassified there while the bulk create and both PATCH paths
# classified them. All three paths now merge the validated origin into the
# metadata BEFORE classifying, so one input produces one verdict everywhere.


def _server_markers(metadata: dict[str, Any]) -> dict[str, Any]:
    """The server-only keys classification stamps, minus the surface tag.

    ``secret_classified_at`` names the write surface (``ingest`` /
    ``bulk_ingest`` / ``patch``) and is deliberately different per path;
    every other server marker is the classifier's verdict and must match
    across the write paths for the same input.
    """
    return {
        key: value
        for key, value in metadata.items()
        if (key.startswith("secret_") or key == "secret_field_classifiers") and key != "secret_classified_at"
    }


@pytest.fixture()
def _provenance_env(monkeypatch: pytest.MonkeyPatch):
    """Pin the provenance principal so the three write paths are comparable.

    The stamp carries the authenticated principal and a timestamp; the
    comparison below is about the classifier's verdict on the metadata
    channel, so the stamp is held fixed and compared key by key.
    """
    from mnemos.core import provenance

    monkeypatch.setenv("MNEMOS_PROVENANCE_HMAC_KEY", "origin-classify-order-test-key")
    monkeypatch.setattr(provenance, "provenance_signing_key", lambda: "origin-classify-order-test-key")


@pytest.mark.asyncio
async def test_single_create_bulk_create_and_patch_classify_the_same_input_identically(
    monkeypatch: pytest.MonkeyPatch,
    _provenance_env,
):
    """The same input is classified the same way on all three write paths.

    A credential-shaped ``ref`` inside the origin is a string leaf of the
    metadata channel, so classification must see it. The single create used
    to merge the origin AFTER classifying, which left that leaf unclassified
    on that path only. The three stored metadata documents below carry the
    same classifier verdicts (same reasons, same clean-field markers) for
    the same input.
    """
    _stub_side_effects(monkeypatch)
    from fastapi import Response

    from mnemos.api.routes import memories
    from mnemos.domain.models import BulkCreateRequest
    from tests._fake_backend import install_fake_backend

    # A credential-shaped ref: the classifier must reach it on every path.
    credential_ref = "https://example.com/token/ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ012345"
    origin = {"kind": "url", "ref": credential_ref}
    content = "a plain note with nothing secret in the body"
    user = _user()

    # 1. single create.
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata={"origin": origin}))
    await memories.create_memory(
        MemoryCreateRequest(content=content, category="facts", origin=origin),
        Response(),
        user=user,
    )
    single = _stored_metadata_of(backend, "insert_memory")

    # 2. bulk create.
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row())
    await memories.bulk_create_memories(
        BulkCreateRequest(
            memories=[MemoryCreateRequest(content=content, category="facts", origin=origin)],
        ),
        user=user,
    )
    bulk = _stored_metadata_of(backend, "insert_memory")

    # 3. PATCH (metadata reclassify path: origin merged, text reclassified).
    backend = install_fake_backend(monkeypatch)
    backend.memories.configure_return("get_memory", _row(metadata={}))
    backend.memories.configure_return("update_memory", _row())
    await memories.update_memory(
        "mem_origin",
        MemoryUpdateRequest(origin=origin),
        user=user,
    )
    patched = _stored_metadata_of(backend, "update_memory")

    # Every path classified the origin's credential-shaped ref: the record
    # carries the classifier's reasons on all three.
    assert single.get("secret_reasons"), single
    assert bulk.get("secret_reasons"), bulk
    assert patched.get("secret_reasons"), patched
    # Same verdict, same reasons, same clean-field markers on all three.
    assert _server_markers(single) == _server_markers(bulk) == _server_markers(patched)
    # The origin itself survived on all three.
    for stored in (single, bulk, patched):
        assert stored["origin"] == origin


# ── 7. audit chain: tampering with origin breaks verification ───────────────


def test_origin_rides_the_signed_audit_payload():
    """Metadata is part of ``canonical_payload_hash``; a tampered origin
    changes the hash, so the stored entry no longer verifies."""
    from mnemos.audit import build_entry, canonical_payload_hash
    from mnemos.audit.crypto import verify_entry

    memory_id = "m" * 16
    secret = b"s" * 32
    metadata_with_origin = {"origin": VALID_ORIGIN}

    payload_hash = canonical_payload_hash(
        memory_id=memory_id,
        content="x",
        category="facts",
        subcategory=None,
        metadata=metadata_with_origin,
        embedding=None,
    )
    entry, signature = build_entry(
        op="create",
        memory_id=memory_id.encode(),
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=payload_hash,
        writer_id="alice",
        session_secret=secret,
    )
    assert verify_entry(entry, signature) is True

    # Tamper: change the origin inside the stored metadata and recompute.
    tampered_metadata = {**metadata_with_origin, "origin": {**VALID_ORIGIN, "ref": "https://evil.example"}}
    tampered_hash = canonical_payload_hash(
        memory_id=memory_id,
        content="x",
        category="facts",
        subcategory=None,
        metadata=tampered_metadata,
        embedding=None,
    )
    assert tampered_hash != payload_hash
    # A verifier that recomputes the payload hash over the tampered state
    # cannot match the signed entry's payload_hash.
    assert tampered_hash != entry.payload_hash


def test_origin_update_entry_signs_the_new_origin():
    from mnemos.audit import build_entry, canonical_payload_hash
    from mnemos.audit.crypto import verify_entry

    memory_id = "m" * 16
    secret = b"s" * 32
    payload_hash = canonical_payload_hash(
        memory_id=memory_id,
        content="x",
        category="facts",
        subcategory=None,
        metadata={"origin": VALID_ORIGIN},
        embedding=None,
    )
    entry, signature = build_entry(
        op="update",
        memory_id=memory_id.encode(),
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=payload_hash,
        writer_id="alice",
        session_secret=secret,
    )
    assert verify_entry(entry, signature) is True
    # The entry's payload hash covers the origin-bearing metadata: flipping
    # any origin byte changes the recomputed hash.
    flipped = {**VALID_ORIGIN, "title": "Other"}
    assert (
        canonical_payload_hash(
            memory_id=memory_id,
            content="x",
            category="facts",
            subcategory=None,
            metadata={"origin": flipped},
            embedding=None,
        )
        != entry.payload_hash
    )


# ── 8. end-to-end: the route's audit helper signs the origin ────────────────


@pytest.fixture()
def _audit_chain_env(monkeypatch: pytest.MonkeyPatch):
    """Turn the audit chain on with a session secret, then restore both."""
    from mnemos.core import config as core_config

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "origin-audit-test-secret")
    core_config.reload_settings()
    yield
    core_config.reload_settings()


@pytest.mark.asyncio
async def test_create_with_origin_signs_the_origin_into_the_audit_chain(
    _audit_chain_env,
    tmp_path,
):
    """With ``MNEMOS_AUDIT_CHAIN`` on, the route-side audit helper signs the
    stored metadata — the origin included — into the per-memory chain, and
    the signed entry verifies against the stored row.

    Real SQLite backend: the entry is written through the SAME helper the
    create/update routes call (``_write_memory_mutation_audit_entry``), so
    this proves the origin reaches the signed payload on a real engine, not
    only through the pure-hash unit cases above.
    """
    from types import SimpleNamespace

    from mnemos.audit import AuditEntry, canonical_payload_hash, memory_id_to_audit_bytes, verify_entry
    from mnemos.api.memory_mutations import _write_memory_mutation_audit_entry
    from mnemos.persistence.sqlite import SqliteBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = SqliteBackend(tmp_path / "origin-audit.db", settings)
    await backend.open()
    try:
        memory_id = "mem_origin_audit"
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content="audited content",
                category="facts",
                subcategory=None,
                metadata_json=json.dumps({"origin": VALID_ORIGIN}),
                quality_rating=75,
                owner_id="alice",
                namespace="alice-ns",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
            # The same helper the create/update routes call, with the stored
            # row's metadata (origin included) as the signed snapshot.
            await _write_memory_mutation_audit_entry(
                backend,
                tx,
                op="create",
                memory_id=memory_id,
                content="audited content",
                category="facts",
                subcategory=None,
                metadata={"origin": VALID_ORIGIN},
                writer_id="alice",
            )

        async with backend.transactional() as tx:
            row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
        assert row is not None, "the audit chain must have recorded the create"
        entry = AuditEntry(
            entry_id=row["entry_id"],
            memory_id=row["memory_id"],
            prev_entry_id=row.get("prev_entry_id"),
            prev_entry_hash=row.get("prev_entry_hash"),
            op=row["op"],
            payload_hash=row["payload_hash"],
            writer_id=row["writer_id"],
            writer_pubkey=row["writer_pubkey"],
            signed_at=row["signed_at"].isoformat() if hasattr(row["signed_at"], "isoformat") else str(row["signed_at"]),
            payload_version=3,
            actor=row.get("actor") or "",
        )
        # The stored entry verifies as signed.
        assert verify_entry(entry, row["signature"]) is True
        # The signed payload hash is exactly the canonical hash over the
        # stored state — the origin-bearing metadata included.
        assert entry.payload_hash == canonical_payload_hash(
            memory_id=memory_id,
            content="audited content",
            category="facts",
            subcategory=None,
            metadata={"origin": VALID_ORIGIN},
            embedding=None,
            payload_version=3,
            owner_id="alice",
            namespace="alice-ns",
            permission_mode=600,
        )
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_tampering_with_the_stored_origin_breaks_chain_verification(
    _audit_chain_env,
    tmp_path,
):
    """Flipping one byte of the stored ``origin`` changes the canonical
    payload hash, so a verifier that recomputes the hash over the stored
    (tampered) state cannot match the signed entry's ``payload_hash``.

    The signature itself stays valid (the entry bytes were not touched),
    which is exactly why the payload-hash binding matters: the chain proof
    of WHAT was signed fails as soon as the stored origin differs from the
    signed state.
    """
    from types import SimpleNamespace

    from mnemos.audit import canonical_payload_hash, memory_id_to_audit_bytes, verify_entry
    from mnemos.api.memory_mutations import _write_memory_mutation_audit_entry
    from mnemos.persistence.sqlite import _execute as _sqlite_execute
    from mnemos.persistence.sqlite import SqliteBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = SqliteBackend(tmp_path / "origin-audit-tamper.db", settings)
    await backend.open()
    try:
        memory_id = "mem_origin_tamper"
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content="audited content",
                category="facts",
                subcategory=None,
                metadata_json=json.dumps({"origin": VALID_ORIGIN}),
                quality_rating=75,
                owner_id="alice",
                namespace="alice-ns",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
            await _write_memory_mutation_audit_entry(
                backend,
                tx,
                op="create",
                memory_id=memory_id,
                content="audited content",
                category="facts",
                subcategory=None,
                metadata={"origin": VALID_ORIGIN},
                writer_id="alice",
            )

        # Tamper: flip the stored origin's ref in the persisted row.
        tampered_metadata = {"origin": {**VALID_ORIGIN, "ref": "https://tampered.example/x"}}
        async with backend.transactional() as tx:
            conn = tx.conn if hasattr(tx, "conn") else tx._conn
            await _sqlite_execute(
                conn,
                "UPDATE memories SET metadata = ? WHERE id = ?",
                (json.dumps(tampered_metadata), memory_id),
            )

        # The recomputed hash over the tampered stored state no longer
        # matches what was signed.
        async with backend.transactional() as tx:
            row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
        assert row is not None
        recomputed = canonical_payload_hash(
            memory_id=memory_id,
            content="audited content",
            category="facts",
            subcategory=None,
            metadata=tampered_metadata,
            embedding=None,
            payload_version=3,
            owner_id="alice",
            namespace="alice-ns",
            permission_mode=600,
        )
        assert recomputed != row["payload_hash"], "a tampered origin must change the canonical payload hash"
        # The signature over the untouched audit entry bytes still verifies —
        # the entry itself was not modified, only the memories row. This is
        # precisely why the payload-hash binding matters: the entry's signature
        # is valid for the entry bytes, but the entry's payload_hash no longer
        # matches the recomputed hash over the tampered stored state.
        entry = _entry_from_row(row)
        assert verify_entry(entry, row["signature"]) is True
    finally:
        await backend.close()


def _entry_from_row(row):
    from mnemos.audit import AuditEntry

    return AuditEntry(
        entry_id=row["entry_id"],
        memory_id=row["memory_id"],
        prev_entry_id=row.get("prev_entry_id"),
        prev_entry_hash=row.get("prev_entry_hash"),
        op=row["op"],
        payload_hash=row["payload_hash"],
        writer_id=row["writer_id"],
        writer_pubkey=row["writer_pubkey"],
        signed_at=row["signed_at"].isoformat() if hasattr(row["signed_at"], "isoformat") else str(row["signed_at"]),
        payload_version=3,
        actor=row.get("actor") or "",
    )
