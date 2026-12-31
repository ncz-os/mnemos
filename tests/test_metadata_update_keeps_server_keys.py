"""A memory update keeps the metadata keys the server maintains.

``PATCH /v1/memories/{id}`` writes the whole ``metadata`` object. The caller's
own keys follow the documented rule (a metadata update replaces them; an
update without metadata leaves them alone). Keys the server maintains are not
the caller's to drop: the preserved MIF fields, the origin, the supersession
record, the consolidation records and the MPF record fields stay on the row
unless they are changed through the path that owns them.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set. The MCP update tool sends the same PATCH.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest
import pytest_asyncio

import mnemos.api.routes.memories as memories
import mnemos.core.lifecycle as lc
from mnemos.api.dependencies import UserContext
from mnemos.core.provenance import PROVENANCE_KEY
from mnemos.core.server_metadata import (
    SERVER_MAINTAINED_METADATA_KEYS,
    metadata_for_update,
)
from mnemos.core.stored_metadata import StoredMetadataError
from mnemos.domain.memory_origin import ORIGIN_METADATA_KEY
from mnemos.domain.models import MemoryUpdateRequest
from mnemos.domain.portability.serializers import _MPF_V0_2_RECORD_FIELDS_METADATA_KEY
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
EXAMPLES = Path(__file__).parent / "fixtures" / "mif_examples"

ENVELOPE = {"v": 1, "title": "Rate limit policy", "aliases": ["limits"], "foreign": True, "id": "urn:mif:abc"}
ORIGIN = {"kind": "url", "ref": "https://example.com/paper.pdf"}
OTHER_ORIGIN = {"kind": "manual", "ref": "typed by hand"}
CITATIONS = [
    {
        "@type": "Citation",
        "citationType": "paper",
        "citationRole": "supports",
        "title": "Rate limiting in practice",
        "url": "https://example.com/paper.pdf",
    }
]
MAINTAINED = {
    mif.ENVELOPE_KEY: ENVELOPE,
    ORIGIN_METADATA_KEY: ORIGIN,
    "citations": CITATIONS,
    "supersession": {"by": "mem_next", "at": "2026-12-01T00:00:00+00:00", "reason": "revised", "actor": "alice"},
    "pre_consolidate_permission_mode": 644,
    "federation_consolidation": {"remote_id": "r1", "remote_consolidated_into": "r2", "peer": "peer-a"},
    "federation_remote_id": "r1",
    _MPF_V0_2_RECORD_FIELDS_METADATA_KEY: {"kind": "memory"},
    _MPF_V0_2_RECORD_FIELDS_METADATA_KEY + "_imported_envelope": {"kind": "memory"},
}


def _alice() -> UserContext:
    return UserContext(user_id="alice", group_ids=[], role="user", namespace="team", authenticated=True)


async def _noop_async(*_args, **_kwargs):
    return None


@pytest_asyncio.fixture
async def store(backend, monkeypatch):  # noqa: F811
    _arm, instance = backend
    monkeypatch.setattr(lc, "_persistence_backend", instance, raising=False)
    monkeypatch.setattr(memories, "_backend_or_503", lambda: instance)
    monkeypatch.setattr(memories, "_get_embedding", _noop_async)
    monkeypatch.setattr(memories, "_publish_nats_with_timeout", _noop_async)
    monkeypatch.setattr(memories, "_invalidate_caches_after_mutation", _noop_async)
    monkeypatch.setattr(memories, "_schedule_outbox_deliveries", lambda _ids: None)
    return instance


async def _add(instance, metadata: dict) -> str:
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    async with instance.transactional() as tx:
        await instance.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="The limit is 100 requests per minute.",
            category="facts",
            subcategory=None,
            metadata_json=json.dumps(metadata),
            quality_rating=75,
            owner_id="alice",
            namespace="team",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="The limit is 100 requests per minute.",
            created=None,
            updated=None,
        )
    return memory_id


async def _stored(instance, memory_id: str) -> dict:
    async with instance.transactional() as tx:
        row = await instance.memories.get_memory(tx, memory_id, visibility=ROOT, include_archived=True)
    assert row is not None
    meta = row["metadata"]
    return dict(json.loads(meta) if isinstance(meta, str) else meta or {})


async def _patch(memory_id: str, **fields) -> None:
    await memories.update_memory(memory_id, MemoryUpdateRequest(**fields), user=_alice())


# ── the update route ────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_metadata_update_keeps_every_maintained_key_and_replaces_the_callers(store):
    memory_id = await _add(store, {**MAINTAINED, "note": "old"})
    await _patch(memory_id, metadata={"added": "key"})
    after = await _stored(store, memory_id)
    assert {key: after.get(key) for key in MAINTAINED} == MAINTAINED
    assert after["added"] == "key"
    assert "note" not in after, "a metadata update replaces the caller's own keys"


@pytest.mark.asyncio
async def test_content_update_without_metadata_keeps_the_stored_metadata(store):
    memory_id = await _add(store, {**MAINTAINED, "note": "old"})
    await _patch(memory_id, content="The limit is 200 requests per minute.")
    after = await _stored(store, memory_id)
    assert {key: after.get(key) for key in MAINTAINED} == MAINTAINED
    assert after["note"] == "old"
    assert PROVENANCE_KEY in after


@pytest.mark.asyncio
async def test_content_and_metadata_update_keeps_every_maintained_key(store):
    memory_id = await _add(store, {**MAINTAINED, "note": "old"})
    await _patch(memory_id, content="The limit is 200 requests per minute.", metadata={"added": "key"})
    after = await _stored(store, memory_id)
    assert {key: after.get(key) for key in MAINTAINED} == MAINTAINED
    assert after["added"] == "key" and "note" not in after


@pytest.mark.asyncio
async def test_verbatim_update_without_metadata_keeps_the_stored_metadata(store):
    memory_id = await _add(store, {**MAINTAINED, "note": "old"})
    await _patch(memory_id, verbatim_content="The limit is 100 requests per minute, per key.")
    after = await _stored(store, memory_id)
    assert {key: after.get(key) for key in MAINTAINED} == MAINTAINED
    assert after["note"] == "old"


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [{"metadata": {"added": "key"}}, {"content": "new text", "metadata": {"a": 1}}])
async def test_metadata_update_cannot_change_or_add_a_maintained_key(store, fields):
    # The origin and citations have their own arguments, and a malformed value
    # for either is refused outright rather than dropped.
    own_argument = {ORIGIN_METADATA_KEY, "citations"}
    planted = {key: {"planted": True} for key in MAINTAINED if key not in own_argument}
    fields = {**fields, "metadata": {**fields["metadata"], **planted}}

    kept = await _add(store, dict(MAINTAINED))
    await _patch(kept, **fields)
    after = await _stored(store, kept)
    assert {key: after.get(key) for key in MAINTAINED} == MAINTAINED

    bare = await _add(store, {"note": "old"})
    await _patch(bare, **fields)
    after = await _stored(store, bare)
    assert not set(after) & set(planted), "a metadata update wrote a key only the server maintains"


@pytest.mark.asyncio
async def test_origin_changes_only_through_its_own_paths(store):
    memory_id = await _add(store, dict(MAINTAINED))
    # The origin argument sets it; the rest of the stored metadata stays.
    await _patch(memory_id, origin=OTHER_ORIGIN)
    after = await _stored(store, memory_id)
    assert after[ORIGIN_METADATA_KEY] == OTHER_ORIGIN
    assert after[mif.ENVELOPE_KEY] == ENVELOPE
    # A validated block in the metadata argument is the documented second path.
    await _patch(memory_id, metadata={ORIGIN_METADATA_KEY: ORIGIN})
    after = await _stored(store, memory_id)
    assert after[ORIGIN_METADATA_KEY] == ORIGIN
    assert after[mif.ENVELOPE_KEY] == ENVELOPE
    # With both, the origin argument wins and metadata replaces the caller's keys.
    await _patch(memory_id, metadata={"added": "key"}, origin=OTHER_ORIGIN)
    after = await _stored(store, memory_id)
    assert after[ORIGIN_METADATA_KEY] == OTHER_ORIGIN
    assert after["added"] == "key"
    assert after[mif.ENVELOPE_KEY] == ENVELOPE


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [{"origin": OTHER_ORIGIN}, {"citations": CITATIONS}, {"metadata": {"note": "new"}}])
async def test_metadata_updates_keep_recorded_spans_for_unchanged_text(store, fields):
    from mnemos.api.read_policy import _redacted_for_webhook
    from mnemos.domain.federation.native_bridge import _redacted_row

    spans = [[13, 16]]
    memory_id = await _add(store, {
        "secret_redact_spans": spans,
        "label": "north meadow",
        "secret_redact_metadata": [["label"]],
    })
    await _patch(memory_id, **fields)
    async with store.transactional() as tx:
        row = await store.memories.get_memory(tx, memory_id, visibility=ROOT)
    after = await _stored(store, memory_id)
    assert after["secret_redact_spans"] == spans
    assert after["secret_redact_fields"] == {"content": spans, "verbatim_content": spans}
    expected = "The limit is [REDACTED] requests per minute."
    assert _redacted_for_webhook(row["content"], row["metadata"]) == expected
    wire = _redacted_row(row)
    assert wire["content"] == wire["verbatim_content"] == expected
    assert wire["metadata"].get("label") == (None if "metadata" in fields else "[REDACTED]")


@pytest.mark.asyncio
async def test_verbatim_update_keeps_coordinates_for_unchanged_text(store):
    spans = [[13, 16]]
    memory_id = await _add(store, {"secret_redact_spans": spans})
    await _patch(
        memory_id,
        verbatim_content="An updated transcript with ordinary words.",
        metadata={"secret_redact_fields": {"verbatim_content": [[0, 10]]}},
    )
    after = await _stored(store, memory_id)
    assert after["secret_redact_fields"] == {"content": spans}
    assert after["secret_redact_spans"] == spans


@pytest.mark.asyncio
async def test_update_that_names_no_metadata_field_leaves_metadata_alone(store):
    stored = {**MAINTAINED, "note": "old"}
    memory_id = await _add(store, stored)
    await _patch(memory_id, category="decisions")
    await _patch(memory_id, tags=["policy"])
    assert await _stored(store, memory_id) == stored


@pytest.mark.asyncio
async def test_imported_concept_keeps_its_preserved_fields_through_updates(store, tmp_path):
    report = await charon.import_bundle_to_backend(store, EXAMPLES, owner_id="alice", namespace="team")
    assert report["memories_inserted"] >= 1
    async with store.transactional() as tx:
        rows = await store.memories.fetch_memory_export(
            tx, effective_owner="alice", effective_ns="team", category=None, limit=100, offset=0
        )
    envelopes = {}
    for row in rows:
        meta = row["metadata"]
        meta = json.loads(meta) if isinstance(meta, str) else dict(meta or {})
        if mif.ENVELOPE_KEY in meta:
            envelopes[str(row["id"])] = meta[mif.ENVELOPE_KEY]
    assert envelopes, "the example bundle carries fields with no column"
    for memory_id, envelope in envelopes.items():
        await _patch(memory_id, metadata={"reviewed": True})
        assert (await _stored(store, memory_id))[mif.ENVELOPE_KEY] == envelope
        await _patch(memory_id, category="facts")
        assert (await _stored(store, memory_id))[mif.ENVELOPE_KEY] == envelope


# ── the shared rule ─────────────────────────────────────────────────────────


def test_the_maintained_keys_are_the_ones_the_writers_use():
    assert SERVER_MAINTAINED_METADATA_KEYS == frozenset(MAINTAINED)


def test_no_patch_keeps_the_stored_object_without_the_derived_markers():
    stored = {**MAINTAINED, "note": "old", "secret_reasons": ["x"], PROVENANCE_KEY: {"principal": "bob"}}
    assert metadata_for_update(stored, None) == {**MAINTAINED, "note": "old"}


def test_patch_replaces_caller_keys_and_keeps_maintained_ones():
    stored = {**MAINTAINED, "note": "old", "secret_reasons": ["x"]}
    patch = {"added": "key", mif.ENVELOPE_KEY: {"planted": True}, "supersession": None}
    assert metadata_for_update(stored, patch) == {**MAINTAINED, "added": "key"}
    assert patch[mif.ENVELOPE_KEY] == {"planted": True}, "the caller's mapping is not changed"


def test_patch_origin_is_the_callers_to_set_but_not_to_drop():
    assert metadata_for_update({ORIGIN_METADATA_KEY: ORIGIN}, {})[ORIGIN_METADATA_KEY] == ORIGIN
    assert (
        metadata_for_update({ORIGIN_METADATA_KEY: ORIGIN}, {ORIGIN_METADATA_KEY: None})[ORIGIN_METADATA_KEY] == ORIGIN
    )
    assert ORIGIN_METADATA_KEY not in metadata_for_update({}, {ORIGIN_METADATA_KEY: None})
    updated = metadata_for_update({ORIGIN_METADATA_KEY: ORIGIN}, {ORIGIN_METADATA_KEY: OTHER_ORIGIN})
    assert updated[ORIGIN_METADATA_KEY] == OTHER_ORIGIN


def test_stored_metadata_as_json_text_is_read_and_unreadable_text_is_refused():
    assert metadata_for_update(json.dumps({**MAINTAINED, "note": "old"}), {"a": 1}) == {**MAINTAINED, "a": 1}
    assert metadata_for_update(None, {"a": 1}) == {"a": 1}
    with pytest.raises(StoredMetadataError):
        metadata_for_update("not json", {"a": 1})
