"""Deletion records, vault data and restore round trips: identity, consent and bounds.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
"""

from __future__ import annotations

import json
import uuid
from decimal import Decimal
from types import SimpleNamespace

import pytest

from mnemos.domain.portability.export import export_memories
from mnemos.core.secret_detection import with_vault_designation
from mnemos.domain.memory_citations import CitationValidationError, validate_citations
from mnemos.domain.portability import archives, concept_ids, serializers
from mnemos.persistence.pinakes_compiled_audit import provenance_digest
from mnemos.persistence.portability_state import MemoryLineagePortabilityMixin
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon, mif
from mnemos.portability.bundle_state import graph_context, resolve_replacements
from mnemos.portability.container import pack_container, unpack_container
from mnemos.portability.limits import ImportLimitError, check_entries
from mnemos.tools import export_memories_for_docling, memory_import, mpf_to_mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_charon_portability import _write_bundle_sidecar
from tests.test_mif_compiled_records_cross_backend import (
    _drop_record,
    _restore,
    _seed,
    _stored,
    signing,  # noqa: F401  (fixture)
)
from tests.test_portability_bounds_and_tools import _bundle, _memory, _text, _write
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT_USER,
    _add,
    _all,
    _envelope,
    _export,
    _import,
    _mid,
    _record,
    _run,
)
from tests.test_portability_fixes_r3_cross_backend import (
    _archive,
    _delete,
    _full_bundle,
    _memory as _stored_memory,
    _rewrite,
    _wipe,
)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
MARK = {"secret_vaulted": True}
PROSE = "private prose"
BODY = "the archived text of a memory"


def _foreign(urn: str) -> dict:
    return {"mif": {"v": 1, "id": urn, "foreign": True}}


def _urn() -> str:
    return f"urn:mif:{uuid.uuid4()}"


async def _update(store, memory_id: str, content: str) -> None:
    async with store.transactional() as tx:
        assert await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"content": content})


async def _protect_first_version(store, memory_id: str) -> None:
    await _run(
        store,
        "UPDATE memory_versions SET metadata = ? WHERE memory_id = ? AND version_num = 1",
        json.dumps(MARK),
        memory_id,
    )


# ── identity across deletion ─────────────────────────────────────────────────


def test_an_id_an_import_derives_names_its_concept_and_its_record():
    urn = _urn()
    stored = concept_ids.destination_memory_id("bob", "work", urn, "native-1", "text")
    assert len(stored) <= 64
    assert concept_ids.ConceptIndex({urn: "bob"}).named_by(stored) == {urn}
    # A file that names only the record finds it again through the record key.
    other = _urn()
    records = {concept_ids.source_key("bob", "native-1"): other}
    assert concept_ids.ConceptIndex({other: "bob"}, records).named_by(stored) == {other}
    # An id written with the earlier key is still read.
    earlier = concept_ids.earlier_recorded_memory_id("bob", "work", urn, "native-1", "text")
    records = {concept_ids.record_key("bob", "native-1", "text"): other}
    assert len(earlier) <= 64
    assert concept_ids.ConceptIndex({other: "bob"}, records).named_by(earlier) == {other}


@pytest.mark.asyncio
async def test_a_deleted_record_stays_deleted_when_a_later_file_drops_its_concept(backend):  # noqa: F811
    _arm, store = backend
    record_id, content, urn = _mid(), f"text {uuid.uuid4().hex}", _urn()
    stated = _envelope([_record(record_id, content, metadata=_foreign(urn))])
    await _import(store, stated, user=ALICE)
    (row,) = await _all(store, "SELECT id FROM memories WHERE content = ?", content)
    await _delete(store, row["id"])
    await _import(store, _envelope([_record(record_id, content)]), user=ALICE)
    # MySQL and MariaDB keep a deleted row, marked as deleted.
    assert await _all(store, "SELECT id FROM memories WHERE content = ? AND deleted_at IS NULL", content) == []


class _Ops:
    dialect = "mysql"

    def __init__(self) -> None:
        self.sql: list[str] = []

    async def fetchall(self, sql, *args):
        self.sql.append(sql)
        return []


@pytest.mark.asyncio
async def test_the_current_deletion_read_locks_on_mysql(monkeypatch):
    from mnemos.persistence import portability_state

    ops = _Ops()
    monkeypatch.setattr(portability_state, "_ops", lambda tx: ops)
    await MemoryLineagePortabilityMixin().fetch_deletion_log_ids(None, owner_id="alice", current=True)
    await MemoryLineagePortabilityMixin().fetch_deletion_log_ids(None, owner_id=None, current=True)
    await MemoryLineagePortabilityMixin().fetch_deletion_log_ids(None, owner_id="alice")
    assert [sql.endswith("LOCK IN SHARE MODE") for sql in ops.sql] == [True, True, False]


# ── restoring what an export states ──────────────────────────────────────────


@pytest.mark.asyncio
async def test_an_envelope_cannot_restore_what_its_own_deletion_log_removes(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    older = await _export(store)
    await _delete(store, memory_id)
    later = await _export(store)
    combined = older.model_copy(update={"deletion_log": later.deletion_log})
    assert combined.deletion_log and combined.records
    await _wipe(store, memory_id)
    await _import(store, combined, preserve_owner=True, user=ROOT_USER)
    assert await _stored_memory(store, memory_id) is None


@pytest.mark.asyncio
async def test_a_history_with_a_version_left_out_restores(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="first")
    await _update(store, memory_id, "second")
    await _update(store, memory_id, "third")
    await _protect_first_version(store, memory_id)
    assert len(await _all(store, "SELECT id FROM memory_versions WHERE memory_id = ?", memory_id)) >= 3
    envelope = await _export(store)
    await _wipe(store, memory_id)
    await _import(store, envelope, preserve_owner=True, user=ROOT_USER)
    assert (await _stored_memory(store, memory_id))["content"] == "third"
    versions = await _all(store, "SELECT content FROM memory_versions WHERE memory_id = ?", memory_id)
    assert sorted(row["content"] for row in versions)[-1] == "third"
    assert "first" not in [row["content"] for row in versions]


@pytest.mark.asyncio
async def test_a_bundle_restore_refers_to_no_version_it_left_out(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="first")
    await _update(store, memory_id, "second")
    await _update(store, memory_id, "third")
    await _protect_first_version(store, memory_id)
    assert len(await _all(store, "SELECT id FROM memory_versions WHERE memory_id = ?", memory_id)) >= 3
    await _full_bundle(store, tmp_path / "bundle")
    await _wipe(store, memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memories_inserted"] == 1
    rows = await _all(store, "SELECT id, parent_version_id FROM memory_versions WHERE memory_id = ?", memory_id)
    held = {str(row["id"]) for row in rows}
    assert all(row["parent_version_id"] is None or str(row["parent_version_id"]) in held for row in rows)


# ── vault data a backup states ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_source_the_backup_protects_needs_vault_consent(backend, tmp_path, signing):  # noqa: F811
    _arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    _rewrite(
        tmp_path / "bundle",
        charon.MEMORIES_SIDECAR,
        lambda row: row.update(metadata=with_vault_designation(row.get("metadata"), "work", {"metadata": MARK})),
    )
    await _drop_record(store, namespace)
    report = await _restore(store, tmp_path / "bundle")
    assert report.get("compiled_records_sources_protected") == 1 and "compiled_records_restored" not in report
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_a_vault_deletion_keeps_its_text_only_with_consent(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id, kept = _mid(), _mid()
    await _add(store, memory_id, namespace="vault")
    await _add(store, kept)
    await _delete(store, memory_id)
    await _run(store, "UPDATE deletion_log SET reason = ? WHERE memory_id = ?", PROSE, memory_id)
    await _full_bundle(store, tmp_path / "bundle")
    await _wipe(store, memory_id, kept)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    (row,) = await _all(store, "SELECT reason, requested_by FROM deletion_log WHERE memory_id = ?", memory_id)
    assert row["reason"] != PROSE and report["deletion_record_text_withheld"] == 1


# ── bounds ───────────────────────────────────────────────────────────────────


def test_entries_are_measured_in_bytes_under_any_spelling_of_records(monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", "200")
    wide = json.dumps({"records": [{"content": "é" * 150}]}, ensure_ascii=False)
    assert len(wide) < 200
    with pytest.raises(ImportLimitError):
        check_entries(wide, label="file")
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", "100000")
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "2")
    escaped = '{"rec\\u006frds": [{}, {}, {}]}'
    with pytest.raises(ImportLimitError):
        check_entries(escaped, label="file")


def test_nesting_is_refused_before_entries_are_scanned(monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_DEPTH", "5")
    with pytest.raises(ImportLimitError, match="nest|deep"):
        check_entries("[" * 1000 + "]" * 1000, label="file")


def test_every_jsonl_record_counts(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "2")
    lines = [{"id": f"r{n}", "kind": "other", "payload": {}} for n in range(3)]
    with pytest.raises(ValueError, match="record"):
        mpf_to_mif.convert(_write(tmp_path / "in.jsonl", lines), tmp_path / "out")


def test_frontmatter_and_body_share_one_record_bound(monkeypatch):
    head = (
        "---\nid: x\ntype: semantic\ncreated: 2026-01-01T00:00:00Z\nnote: &n " + "a" * 300 + "\nmore: [*n, *n]\n---\n\n"
    )
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", "1200")
    assert mif.markdown_to_concept(head + "b")["content"] == "b"
    with pytest.raises(ValueError, match="expands"):
        mif.markdown_to_concept(head + "b" * 600)


# ── smaller rules ────────────────────────────────────────────────────────────


def test_an_empty_vault_state_is_not_the_absent_one():
    source = {"source_memory_id": "m", "vault_state": ""}
    assert provenance_digest([source]) != provenance_digest([{**source, "vault_state": None}])


@pytest.mark.parametrize(
    ("raw", "kept"),
    [(5, 5), (-1, -1), (Decimal("7"), 7), (None, None), ("x" * 20, None), (1.5, None), (True, None), (2**31, None)],
)
def test_token_counts_are_bounded_integers(raw, kept):
    assert serializers.token_count(raw) == kept


def test_placeholder_text_on_a_live_row_is_content():
    assert not archives.holds_only_placeholder({"archived_at": None, "content": "ARCHIVED:m"}, "m")
    assert archives.holds_only_placeholder({"archived_at": "2026-01-01", "content": "ARCHIVED:m"}, "m")


def test_a_public_graph_names_no_row_id():
    triples = [{"memory_id": "mem_a", "object": "mnemos_" + "b" * 32, "object_type": "memory", "predicate": "p"}]
    _edges, private = graph_context(triples, "mem_a", lambda name: None)
    _edges, public = graph_context(triples, "mem_a", lambda name: None, public=True)
    assert private and not public


def test_an_unconfirmed_statement_relates_one_owners_memories_only():
    rows = {
        key: {"id": key, "namespace": "work", "memory": {"owner_id": owner}}
        for key, owner in (("a", "alice"), ("b", "bob"))
    }
    accepted, refused = resolve_replacements([("a", "b", {"from": None})], rows)
    assert not accepted and refused == 1


def test_an_author_list_and_an_address_have_to_be_usable():
    for extra in ({"author": []}, {"url": "https://example.org:abc/page"}):
        with pytest.raises(CitationValidationError):
            validate_citations([{"title": "t", "citationType": "article", "citationRole": "supports", **extra}])


def test_generated_body_links_survive_further_generated_data():
    concept = {"extensions": {mif.DERIVED_KEY: {"mirror": {"offset": 0, "text": "x"}}}}
    memory = {"id": "mem_a"}
    context = {"compressed_at": "2026-01-01T00:00:00Z", "compressed_summary": "s"}
    mif._apply_row_features(concept, memory, context, is_vault=False, foreign=True, mode=mif.FULL)
    assert concept["extensions"][mif.DERIVED_KEY]["mirror"] == {"offset": 0, "text": "x"}


def test_a_restored_vault_concept_keeps_its_citations(tmp_path):
    citations = validate_citations(
        [{"title": "t", "citationType": "article", "citationRole": "supports", "url": "https://example.org/a"}]
    )
    memory = _memory(namespace="vault", metadata={"citations": citations})
    (path,) = [
        path
        for path in _bundle(tmp_path / "b", memory, redact_vault=False).rglob("*.md")
        if path.name not in mif.RESERVED_FILENAMES
    ]
    restored = mif.concept_to_memory(mif.markdown_to_concept(path.read_text(encoding="utf-8")))
    assert restored["metadata"]["citations"] == citations


def test_output_cannot_go_through_a_link(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    (tmp_path / "alias").symlink_to(real)
    with pytest.raises(ValueError, match="link"):
        charon.export_bundle([_memory()], tmp_path / "alias" / "bundle")
    assert "first" not in _text(real)


def test_a_bundle_with_a_repeated_sidecar_id_is_refused(tmp_path):
    root = _bundle(tmp_path / "b", _memory())
    row = {"id": "mem_a", "content": "first"}
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [row, row])
    with pytest.raises(ValueError):
        charon.read_bundle(root)


def test_a_container_keeps_the_bundle_configuration(tmp_path):
    root = _bundle(tmp_path / "b", _memory())
    (root / ".mif").mkdir(exist_ok=True)
    (root / charon.CONFIG_PATH).write_text("key: value\n", encoding="utf-8")
    pack_container(root, tmp_path / "all.corpus.json")
    unpack_container(tmp_path / "all.corpus.json", tmp_path / "out")
    assert (tmp_path / "out" / charon.CONFIG_PATH).read_text(encoding="utf-8") == "key: value\n"


def test_a_container_is_not_written_through_a_link(tmp_path):
    root = _bundle(tmp_path / "b", _memory())
    (tmp_path / "real").mkdir()
    (tmp_path / "alias").symlink_to(tmp_path / "real")
    with pytest.raises(ValueError, match="link"):
        pack_container(root, tmp_path / "alias" / "all.corpus.json")
    assert list((tmp_path / "real").iterdir()) == []


async def _column(store, name: str, memory_id: str):
    (row,) = await _all(store, f"SELECT {name} FROM memories WHERE id = ?", memory_id)
    return row[name]


# ── a trusted MPF restore carries the row state ──────────────────────────────


@pytest.mark.asyncio
async def test_a_trusted_restore_keeps_tags_consolidation_and_replica_state(backend):  # noqa: F811
    arm, store = backend
    merged, kept, replica = _mid(), _mid(), _mid()
    for memory_id in (merged, kept, replica):
        await _add(store, memory_id, content=f"text {memory_id}")
    async with store.transactional() as tx:
        await store.memories.replace_memory_tags(tx, kept, ["alpha", "beta"])
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", kept, merged)
    await _run(store, "UPDATE memories SET federation_source = ? WHERE id = ?", "peer-a", replica)
    listed = [merged] if arm == "postgres" else json.dumps([merged])  # an array column on PostgreSQL
    await _run(store, "UPDATE memories SET source_memories = ? WHERE id = ?", listed, kept)
    envelope = await _export(store)
    await _wipe(store, merged, kept, replica)
    await _import(store, envelope, preserve_owner=True, user=ROOT_USER)
    assert await _column(store, "consolidated_into", merged) == kept
    assert await _column(store, "federation_source", replica) == "peer-a"
    sources = await _column(store, "source_memories", kept)
    assert (json.loads(sources) if isinstance(sources, str) else sources) == [merged]
    async with store.transactional() as tx:
        assert sorted((await store.memories.fetch_memory_tags(tx, [kept]))[kept]) == ["alpha", "beta"]


@pytest.mark.asyncio
@pytest.mark.parametrize("version", ["0.1.1", "0.2"])
async def test_a_scoped_export_names_no_memory_outside_its_scope(backend, version):  # noqa: F811
    arm, store = backend
    summary, own, other = _mid(), _mid(), _mid()
    for memory_id in (summary, own):
        await _add(store, memory_id, content=f"text {memory_id}")
    await _add(store, other, content="text elsewhere", namespace="elsewhere")
    listed = [own, other] if arm == "postgres" else json.dumps([own, other])
    await _run(store, "UPDATE memories SET source_memories = ? WHERE id = ?", listed, summary)
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", other, summary)
    async with store.transactional() as tx:
        envelope = await export_memories(
            store,
            tx,
            user=ROOT_USER,
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace="work",
            include_sidecars=False,
            include_secrets=False,
            mpf_version=version,
        )
    (record,) = [item for item in envelope.records if item.id == summary]
    assert record.payload["derivation"]["source_memory_ids"] == [own]
    assert other not in json.dumps([item.payload for item in envelope.records])


@pytest.mark.asyncio
async def test_repeated_restores_leave_metadata_as_it_was(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    stamp = {"_provenance": {"principal": "alice"}, "note": "n"}
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(stamp), memory_id)
    await _run(store, "UPDATE memory_versions SET metadata = ? WHERE memory_id = ?", json.dumps(stamp), memory_id)
    for _round in range(2):
        envelope = await _export(store)
        await _wipe(store, memory_id)
        await _import(store, envelope, preserve_owner=True, user=ROOT_USER)
    row = await _stored_memory(store, memory_id)
    metadata = row["metadata"]
    metadata = json.loads(metadata) if isinstance(metadata, str) else metadata
    assert metadata == stamp
    assert row["namespace"] == "work"


# ── deleting a memory other rows refer to ────────────────────────────────────


@pytest.mark.asyncio
async def test_an_archived_memory_can_be_deleted(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    async with store.transactional() as tx:
        await store.admin_lifecycle.archive_memory(tx, memory_id, "alice")
    await _delete(store, memory_id)
    assert await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", memory_id)


@pytest.mark.asyncio
async def test_a_consolidation_target_is_not_deleted_from_under_its_sources(backend):  # noqa: F811
    from mnemos.persistence.base import MemoryReferencedError

    _arm, store = backend
    merged, kept = _mid(), _mid()
    await _add(store, merged)
    await _add(store, kept)
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", kept, merged)
    with pytest.raises(MemoryReferencedError):
        await _delete(store, kept)
    assert await _stored_memory(store, kept) is not None
    await _delete(store, merged)
    await _delete(store, kept)


@pytest.mark.asyncio
async def test_a_scope_erasure_releases_pointers_from_outside_it(backend):  # noqa: F811
    from mnemos.persistence.memory_references import release_references_to_swept
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    _arm, store = backend
    merged, kept = _mid(), _mid()
    await _add(store, merged, namespace="other")
    await _add(store, kept)
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", kept, merged)
    await _run(store, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", kept)
    async with store.transactional() as tx:
        await release_references_to_swept(_Ops(tx, transaction_dialect(tx)), "alice", "work")
    assert await _column(store, "consolidated_into", merged) is None


# ── large files, deletion records and concept ids ────────────────────────────


def test_a_large_envelope_is_split_by_memory_with_deletions_first():
    records = [_record(f"mem_{n}", "x" * 300) for n in range(6)]
    records[5]["payload"]["consolidated_into"] = "mem_0"
    envelope = {
        "mpf_version": "0.2.0",
        "records": records,
        "memory_versions": [{"record_id": record["id"], "content": "y" * 300} for record in records],
        "deletion_log": [{"id": "d", "record_id": "mem_gone"}],
    }
    requests = memory_import.split_envelope(envelope, 2000)
    assert len(requests) > 2 and all(len(json.dumps(request)) <= 2000 for request in requests)
    assert requests[0]["deletion_log"] and not requests[0]["records"]
    for request in requests[1:]:
        ids = {record["id"] for record in request["records"]}
        assert ids == {row["record_id"] for row in request.get("memory_versions", [])}
        assert ("mem_0" in ids) == ("mem_5" in ids)
    with pytest.raises(ValueError, match="request limit"):
        memory_import.split_envelope(envelope, 700)


@pytest.mark.asyncio
async def test_a_deletion_record_applies_whatever_concept_id_the_file_states(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _full_bundle(store, tmp_path / "older")
    await _delete(store, memory_id)
    await _full_bundle(store, tmp_path / "later")
    sidecar = tmp_path / "later" / "_sidecars" / charon.TOMBSTONES_SIDECAR
    tombstones = [json.loads(line) for line in sidecar.read_text(encoding="utf-8").splitlines()]
    (path,) = [p for p in (tmp_path / "older").rglob("*.md") if p.name not in mif.RESERVED_FILENAMES]
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    other = _urn()
    path.write_text(path.read_text(encoding="utf-8").replace(concept["@id"], other), encoding="utf-8")
    manifest_path = tmp_path / "older" / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8").replace(concept["@id"], other))
    manifest.setdefault("sidecars", {})["tombstones"] = {
        "path": f"_sidecars/{charon.TOMBSTONES_SIDECAR}",
        "count": len(tombstones),
    }
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    _write(tmp_path / "older" / "_sidecars" / charon.TOMBSTONES_SIDECAR, tombstones)
    await _wipe(store, memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "older", preserve_owner=True)
    assert await _stored_memory(store, memory_id) is None
    assert len(await _all(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", memory_id)) == 1


@pytest.mark.asyncio
async def test_a_designation_in_metadata_covers_the_deletion_record(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(MARK), memory_id)
    await _delete(store, memory_id)
    await _full_bundle(store, tmp_path / "bundle", include_vault=False, redact_vault=True)
    assert memory_id not in _text(tmp_path / "bundle")


# ── writers without an archive entry, and readers of repeated identities ──────


@pytest.mark.asyncio
async def test_a_shareable_export_states_the_archived_text(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "out", include_archived=True)
    text = _text(tmp_path / "out")
    assert BODY in text and f"ARCHIVED:{memory_id}" not in text


def test_a_document_export_writes_no_placeholder(tmp_path):
    stub = {"id": "mem_a", "content": "ARCHIVED:mem_a", "archived_at": "2026-01-01T00:00:00+00:00"}
    export_memories_for_docling.export_memories_plaintext([stub], tmp_path / "out.txt")
    assert "ARCHIVED:mem_a" not in (tmp_path / "out.txt").read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_an_ordinary_import_leaves_out_a_placeholder_without_its_text(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    stub_id = _mid()
    bundle = _bundle(tmp_path / "bundle", _memory(stub_id, f"ARCHIVED:{stub_id}"))
    report = await charon.import_bundle_to_backend(store, bundle)
    assert await _all(store, "SELECT id FROM memories WHERE content = ?", f"ARCHIVED:{stub_id}") == []
    assert report["memories_inserted"] == 0


def _add_concept(root, change) -> None:
    """Add a second concept, copied from the first and passed through ``change``."""
    manifest = json.loads((root / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
    entry = manifest["concepts"][0]
    concept = mif.markdown_to_concept((root / entry["path"]).read_text(encoding="utf-8"))
    concept["@id"] = _urn()
    path = change(entry["path"], concept)
    (root / path).parent.mkdir(parents=True, exist_ok=True)
    (root / path).write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    manifest["concepts"].append({**entry, "id": concept["@id"], "path": path})
    manifest["count"] = len(manifest["concepts"])
    (root / charon.MANIFEST_NAME).write_text(json.dumps(manifest), encoding="utf-8")


def test_two_concepts_cannot_name_one_memory(tmp_path):
    bundle = _bundle(tmp_path / "bundle", _memory())
    _add_concept(bundle, lambda path, _concept: f"copy/{path}")
    with pytest.raises(ValueError, match="same memory id"):
        charon.import_bundle(bundle)


def test_a_container_is_not_packed_with_paths_that_differ_only_in_case(tmp_path):
    bundle = _bundle(tmp_path / "bundle", _memory())

    def upper(path, concept):
        concept.pop("extensions", None)
        return path.upper().replace(".MD", ".md")

    _add_concept(bundle, upper)
    with pytest.raises(ValueError, match="duplicate concept"):
        pack_container(bundle, tmp_path / "out.corpus.json")


def test_a_refused_record_takes_its_graph_references_with_it():
    rows = [{"subject_id": "refused"}, {"object_id": "refused"}, {"subject_id": "kept"}]
    kept, dropped = memory_import._drop_refused_references({"kg_triples": rows}, {"refused"})
    assert kept["kg_triples"] == [{"subject_id": "kept"}] and dropped == 2


def test_a_trusted_command_line_restore_keeps_exact_text():
    concept_memory = {"id": "mem_a", "content": "one\ntwo", "metadata": {}}
    row = {"id": "mem_a", "content": "one\r\ntwo  ", "verbatim_content": "as typed \r\n"}
    importer = SimpleNamespace(preserve_metadata=True)
    merged = memory_import.MifImporter._with_memory_row(importer, concept_memory, row)
    assert merged["content"] == row["content"] and merged["verbatim_content"] == row["verbatim_content"]
