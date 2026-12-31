"""Bounded inputs, export policy and restore identity checks for NCZ MNEMOS."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mnemos.domain.portability import archives, concept_ids, serializers
from mnemos.persistence import memory_references, portability_state
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE, deletion_source_entries, rollback_source
from mnemos.portability import charon, mif
from mnemos.tools import memory_import, mpf_to_mif
from mnemos.tools.export_memories_for_docling import _readable

TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3
TIME = "2026-12-01T00:00:00+00:00"
RECORD = {"id": "mem_s", "kind": "memory", "payload_version": "mnemos-3.1", "payload": {"content": "text"}}
DELETION = {"id": "d1", "record_id": "mem_s", "deleted_at": TIME}
TRAILER = {"mpf_sidecars": True, "deletion_log": [DELETION]}


def _refused(path, text, *, trusted=False):
    path.write_text(text, encoding="utf-8")
    importer = memory_import.JsonImporter(str(path), preserve_metadata=trusted)
    importer._post = lambda _: pytest.fail("a refused input must finish before submission")
    assert importer.run()["failed"] >= 1


@pytest.mark.parametrize("trusted", [False, True])
@pytest.mark.parametrize("jsonl", [False, True])
def test_deletions_are_checked_against_original_record_identities(tmp_path, trusted, jsonl):
    records = [RECORD, {**RECORD, "id": "mem_t", "payload": {"id": "mem_s", "content": "another"}}]
    if jsonl:
        _refused(tmp_path / "in.jsonl", "\n".join(map(json.dumps, [*records, TRAILER])), trusted=trusted)
    else:
        data = {"mpf_version": "0.2.0", "records": records, "deletion_log": [DELETION]}
        _refused(tmp_path / "in.json", json.dumps(data), trusted=trusted)


def test_native_jsonl_with_provenance_keeps_the_mpf_version(tmp_path):
    path = tmp_path / "native.jsonl"
    record = {**RECORD, "provenance": {"wasAttributedTo": "alice"}}
    path.write_text("\n".join(map(json.dumps, [record, TRAILER])), encoding="utf-8")
    importer = memory_import.JsonImporter(str(path), preserve_metadata=True)
    assert len(importer._parse_source()) == 1
    assert importer.source_envelope["source_system"] == "mnemos"
    assert importer.source_envelope["mpf_version"] == "0.2.0"


def test_one_final_trailer_has_its_own_count(tmp_path, monkeypatch):
    path = tmp_path / "in.jsonl"
    text = "\n".join(map(json.dumps, [RECORD, TRAILER]))
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "1")
    path.write_text(text, encoding="utf-8")
    importer = memory_import.JsonImporter(str(path), preserve_metadata=True)
    assert len(importer._parse_source()) == 1
    assert importer.source_envelope["deletion_log"] == [DELETION]
    _refused(path, text + "\n" + json.dumps({"mpf_sidecars": True, "deletion_log": []}), trusted=True)
    with pytest.raises(ValueError, match="last entry"):
        mpf_to_mif._read_mpf(path)


@pytest.mark.parametrize("trusted", [False, True])
def test_jsonl_invalid_input_cannot_separate_records_from_sidecars(tmp_path, trusted):
    path = tmp_path / "in.jsonl"
    record, trailer = json.dumps(RECORD), json.dumps(TRAILER)
    for lines in ([record, trailer, record], [record, trailer[:-1]], [record, "bad line", trailer]):
        _refused(path, "\n".join(lines), trusted=trusted)


def test_jsonl_invalid_lines_still_count_toward_the_limit(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "1")
    _refused(tmp_path / "in.jsonl", "bad line\n" + json.dumps(RECORD))


def test_fresh_copies_keep_both_names_of_a_native_urn():
    native = mif.concept_urn("first")
    named = mif.concept_urn(native)
    index = concept_ids.ConceptIndex({named: "alice"}, native={native: named})
    assert index.named_by("first") == {named}
    for urn in (native, named):
        assert index.named_by(concept_ids.fresh_concept_memory_id("alice", urn)) == {named}


@pytest.mark.parametrize("ext", ["json", "jsonl"])
def test_memory_input_requires_unique_keys_and_finite_numbers(tmp_path, ext):
    for bad in ['{"content":"a","content":"b"}', '{"content":"a","other":NaN}']:
        _refused(tmp_path / f"in.{ext}", bad if ext == "jsonl" else f"[{bad}]")


def test_record_limit_applies_to_every_json_wrapper(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "1")
    rows = [{"content": "one"}, {"content": "two"}]
    for data in (rows, {"memories": rows}, {"data": rows}, dict(enumerate(rows))):
        _refused(tmp_path / "in.json", json.dumps(data))


@pytest.mark.parametrize("fresh", [False, True])
def test_public_copy_shares_locks_and_restore_group_with_both_names(fresh):
    from mnemos.persistence.identity_lock import shared_identities

    canonical = mif.concept_urn(RECORD["id"])
    public = mif.concept_urn("retained")
    stored = concept_ids.public_memory_id("alice", public, canonical, fresh=fresh)
    assert len(stored) <= 64
    for name in (public, canonical):
        base = concept_ids.concept_memory_id("alice", name)
        assert set(shared_identities(stored)).intersection(shared_identities(base))
        assert concept_ids.public_deletion_index([name], "alice").named_by(stored) == {name}
        assert not concept_ids.public_deletion_index([name], "bob").named_by(stored)
    record = {**RECORD, "payload": {"content": "text", "owner_id": "alice"}}
    other = {**RECORD, "id": "mem_other", "payload": {"content": "z" * 1200}}
    deletion = {**DELETION, "record_id": stored}
    backup = {"source_system": "mnemos", "records": [record, other], "deletion_log": [deletion]}
    requests = memory_import.split_envelope(backup, memory_import._encoded(backup) - 1)
    assert len(requests) == 2
    assert requests[0]["records"] == [record] and requests[0]["deletion_log"] == [deletion]


def test_public_copy_recognizes_a_literal_urn_original():
    native = mif.concept_urn("original")
    retained = mif.concept_urn("retained")
    stored = concept_ids.public_memory_id("alice", retained, native, fresh=True)
    index = concept_ids.ConceptIndex({retained: "alice"}, native={stored: retained})
    assert index.named_by(native) == {retained}
    assert index.named_by(mif.concept_urn("different")) == set()


@pytest.mark.parametrize("fresh", [False, True])
def test_public_copy_and_derived_original_deletion_stay_together(fresh):
    native = concept_ids.concept_memory_id("alice", mif.concept_urn("original"))
    retained = mif.concept_urn("retained")
    stored = concept_ids.public_memory_id("alice", retained, mif.concept_urn(native), fresh=fresh)
    index = concept_ids.ConceptIndex({retained: "alice"}, native={stored: retained})
    assert index.named_by(native) == {retained}
    assert not index.named_by(concept_ids.concept_memory_id("alice", mif.concept_urn("unrelated")))

    record = {**RECORD, "id": stored, "payload": {
        "content": "text", "owner_id": "alice", "metadata": {"mif": {"v": 1, "id": retained, "foreign": True}},
    }}
    other = {**RECORD, "id": "mem_other", "payload": {"content": "z" * 1200}}
    deletion = {**DELETION, "record_id": native}
    backup = {"source_system": "mnemos", "records": [record, other], "deletion_log": [deletion]}
    parts = memory_import.split_envelope(backup, memory_import._encoded(backup) - 1)
    (part,) = [part for part in parts if part.get("deletion_log")]
    assert part["records"] == [record]


def test_split_restore_groups_copy_deletions_with_live_rows():
    records = [
        {**RECORD, "id": f"m{i}", "payload": {"content": "x" * 400, "owner_id": "alice"}}
        for i in range(6)
    ]
    removed = concept_ids.fresh_concept_memory_id("alice", mif.concept_urn("m2"))
    data = {"records": records, "deletion_log": [{**DELETION, "record_id": removed}]}
    parts = memory_import.split_envelope(data, 1300)
    assert len(parts) > 1
    (part,) = [p for p in parts if p.get("deletion_log")]
    assert records[2] in part["records"]


@pytest.mark.parametrize("order", [False, True])
def test_native_names_and_concept_names_have_one_mapping(order):
    urn = mif.concept_urn("first")
    loaded = [({"id": urn}, mif.concept_urn(urn), "a.md", []), ({"id": "second"}, urn, "b.md", [])]
    with pytest.raises(ValueError):
        charon.check_native_mapping(loaded[::-1] if order else loaded, [])


def test_public_concepts_and_native_references_are_checked_together():
    urn = mif.concept_urn("public")
    loaded = [({}, urn, "public.md", []), ({"id": urn}, mif.concept_urn(urn), "other.md", [])]
    with pytest.raises(ValueError, match="mnemos:id"):
        charon.check_native_mapping(loaded, [])


def test_sidecar_only_memory_reserves_its_generated_name(tmp_path):
    urn = mif.concept_urn("first")
    writer = charon._BundleWriter(tmp_path, mif.FULL)
    try:
        writer.add({"id": "other", "metadata": {"mif": {"v": 1, "id": urn, "foreign": True}}})
        writer.reserve("first")
        writer.settle()
        assert writer.planned["other"][0] != urn
    finally:
        writer.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["id", "owner_id", "namespace", "permission_mode", "group_id"])
async def test_duplicate_restore_requires_known_identity_and_access(field):
    stated = {
        "id": "one",
        "content": "body",
        "owner_id": "alice",
        "namespace": "work",
        "permission_mode": 0,
        "group_id": None,
    }
    stored = dict(stated)
    store = SimpleNamespace(memories=SimpleNamespace(fetch_memory_by_id=AsyncMock(return_value=stored)))
    assert await charon._same_stored_memory(store, None, "one", stated)
    del stored[field]
    assert not await charon._same_stored_memory(store, None, "one", stated)


@pytest.mark.parametrize("flag", [None, False])
def test_directory_readers_require_an_explicit_sidecar_inventory(tmp_path, flag):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    row = {"id": "one", "content": "text", "category": "facts"}
    charon.export_bundle([row], tmp_path, mode="full")
    assert charon.read_bundle(tmp_path)[1] == []
    _write_bundle_sidecar(tmp_path, "memories", charon.MEMORIES_SIDECAR, [row])
    path = tmp_path / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if flag is None:
        del manifest["sidecars_included"]
    else:
        manifest["sidecars_included"] = flag
    path.write_text(json.dumps(manifest), encoding="utf-8")
    for reader in (charon.read_bundle, charon.import_bundle, charon.bundle_deletion_records):
        with pytest.raises(ValueError, match="sidecars"):
            reader(tmp_path)
    with pytest.raises(ValueError, match="sidecars"):
        memory_import.MifImporter(str(tmp_path), preserve_metadata=True)._read()


def test_nested_source_entries_retain_the_vault_designation():
    canonical = ["morpheus.rollback", "run-1", VAULT_DELETION_SOURCE]
    obj = json.dumps(rollback_source("run-1", True))
    for source in ([obj], json.dumps([[obj]]), [json.dumps([obj])], [",  ".join(canonical)]):
        assert deletion_source_entries(source) == canonical


@pytest.mark.asyncio
async def test_recorded_head_is_checked_before_numbered_history(monkeypatch):
    ops = SimpleNamespace(fetchall=AsyncMock(return_value=[{"memory_id": "mem_s", "head_version_id": "unnumbered"}]))
    monkeypatch.setattr(portability_state, "_ops", lambda _: ops)
    repo = portability_state.BranchPortabilityMixin()
    assert await repo.omitted_main_heads(None, {"mem_s": "v1"}) == {"mem_s"}
    ops.fetchall.assert_awaited_once()
    query, mid = ops.fetchall.await_args.args
    assert "name = 'main'" in query and "deleted_at IS NULL" in query and mid == "mem_s"


@pytest.mark.asyncio
async def test_postgres_direct_removal_requires_a_locked_target():
    from mnemos.persistence.postgres import PostgresMemoryRepository, PostgresTransaction
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    conn = SimpleNamespace(execute=AsyncMock(), fetchrow=AsyncMock(side_effect=[None, {"id": "later"}]))
    visibility = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
    result = await PostgresMemoryRepository().delete_memory(
        PostgresTransaction(conn, None), "later", visibility=visibility,
    )
    assert result is None
    conn.fetchrow.assert_awaited_once()
    assert "FOR UPDATE" in conn.fetchrow.await_args.args[0]


@pytest.mark.asyncio
async def test_postgres_deletion_scope_is_applied_before_paging():
    from mnemos.db import portability_repo

    conn = SimpleNamespace(fetch=AsyncMock(return_value=[]))
    await portability_repo.fetch_deletion_log_for_export(
        conn, effective_owner="alice", effective_ns="work", hard_limit=10
    )
    query, *params = conn.fetch.await_args.args
    assert "array_to_string(source" in query and "owner_id = $3" in query and "namespace = $4" in query
    assert params == ["vault", VAULT_DELETION_SOURCE, "alice", "work"]


@pytest.mark.asyncio
async def test_snapshot_counts_only_deletions_in_the_export():
    from mnemos.domain.portability import snapshots
    from tests.test_export_snapshot_resume import FakeBackend, _alice, _deletion_rows

    rows = _deletion_rows(2)
    rows[0]["source"] = [json.dumps(rollback_source("run-1", True))]
    backend = FakeBackend(deletion_rows=rows)
    opened = await snapshots.open_export_snapshot(backend, user=_alice(), include_sidecars=True, mpf_version="0.3")
    page = await snapshots.fetch_snapshot_page(backend, opened["snapshot_id"], None, user=_alice())
    assert opened["tombstone_count"] == page["tombstone_count"] == 1
    assert [row["id"] for row in page["deletion_log"]] == [str(rows[1]["id"])]


@pytest.mark.parametrize("version", ["0.1.1", "0.2.0", "0.3.0"])
def test_bookkeeping_and_restore_text_use_the_export_policy(version):
    row = {
        "id": "mem_s", "memory_id": "mem_s", "content": "text", "version_num": 1, "change_type": TOKEN,
        "archive": {"archived_at": TIME, "archived_by": TOKEN, "memory": {"content": "body"}},
        "restore_state": {"consolidated_at": TOKEN, "federation_remote_updated": TOKEN},
        "embedding_model": TOKEN, "commit_hash": TOKEN,
    }
    for redact in (True, False):
        memory = serializers._memory_to_record(row, mpf_version=version, redact_secrets=redact)
        history = serializers._memory_version_to_entry(row, mpf_version=version, redact_secrets=redact)
        assert history.get("commit_hash") == (None if redact else TOKEN)
        for data in (memory.payload, history):
            assert (TOKEN in json.dumps(data)) == (not redact)
    row["commit_hash"] = "ab" * 32
    assert serializers._memory_version_to_entry(row, redact_secrets=True)["commit_hash"] == row["commit_hash"]
    assert TOKEN not in json.dumps(charon._redact_row(row))
    assert "consolidated_at" not in charon._redact_vault_row({**row, "consolidated_at": TOKEN})


@pytest.mark.parametrize("same", [False, True])
def test_recorded_and_current_spans_apply_to_all_exported_bodies(same):
    row = {
        "id": "mem_s", "memory_id": "mem_s", "version_num": 1, "category": "facts",
        "content": "legacy " + TOKEN, "verbatim_content": "second",
        "metadata": {"secret_redact_spans": [[0, 6]]},
    }
    if same:
        row["verbatim_content"] = row["content"]
    else:
        row["metadata"]["secret_redact_fields"] = {"verbatim_content": [[0, 6]]}
    for data in (
        serializers._memory_to_record(row, redact_secrets=True).payload,
        serializers._memory_version_to_entry(row, redact_secrets=True),
        charon._redact_row(row),
        archives.redact_archive({"memory": row})["memory"],
        next(_readable([row])),
    ):
        assert "legacy" not in data["content"] and TOKEN not in data["content"]
        assert data["verbatim_content"] == (data["content"] if same else "[REDACTED]")
    assert serializers._memory_to_record(row).payload["content"] == row["content"]
    assert next(_readable([{**row, "namespace": "vault"}]))["content"] == mif.VAULT_REDACTED_BODY


def test_trusted_cli_reports_sidecar_only_rows_before_submission(tmp_path, capsys):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = tmp_path / "bundle"
    memory = {"id": "one", "content": "text", "category": "facts"}
    charon.export_bundle([memory], root, mode="full")
    hidden = {"id": "two", "content": "", "category": "facts", "namespace": "vault"}
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [memory, hidden])
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text())
    path.write_text(json.dumps({**manifest, "sidecar_only": ["two"]}))
    importer = memory_import.MifImporter(str(root), preserve_metadata=True)
    importer._post = lambda _: pytest.fail("submission requires a complete restore")
    stats = importer.run()
    assert stats["imported"] == 0 and stats["failed"] == 2 and stats["vault_excluded"] == 1
    assert "store-side bundle restore" in capsys.readouterr().err


@pytest.mark.parametrize("projected", [True, False])
def test_trusted_cli_honors_projected_citation_removals(projected):
    importer = memory_import.MifImporter("bundle", preserve_metadata=True)
    importer._citations_projected = projected
    mem = {"id": "one", "content": "text", "category": "facts"}
    citations = [{"citationType": "website", "citationRole": "supports", "title": "Site", "url": "https://example.com"}]
    merged = importer._with_memory_row(mem, {**mem, "metadata": {"citations": citations}})
    assert merged["metadata"].get("citations") == (None if projected else citations)
    edited = [{**citations[0], "title": "Updated"}]
    merged = importer._with_memory_row(
        {**mem, "metadata": {"citations": edited}}, {**mem, "metadata": {"citations": citations}}
    )
    assert merged["metadata"]["citations"] == edited


@pytest.mark.parametrize("location", ["concept", "source_memories", "source_memory_ids"])
def test_trusted_cli_translates_lineage_into_mpf(location):
    importer = memory_import.MifImporter("bundle", preserve_metadata=True)
    mem = {"id": "one", "content": "text", "category": "facts"}
    lineage = {"prov_kind": "derived", "morpheus_run_id": "run-1"}
    row = None
    if location == "concept":
        mem.update(lineage, source_memory_ids=["source"])
    else:
        row = {**mem, **lineage, location: '["source"]'}
    merged = importer._with_memory_row(mem, row)
    payload = memory_import._trusted_payload(merged, category="facts")
    assert payload["derivation"] == {
        "source_memory_ids": ["source"], "provenance": "derived", "morpheus_run_id": "run-1",
    }


@pytest.mark.asyncio
async def test_shareable_concept_redacts_stored_embedding_labels(monkeypatch):
    from tests.test_export_snapshot_resume import FakeBackend

    store = FakeBackend()
    store.memories.fetch_embedding_models = AsyncMock(return_value={"m": {"model": TOKEN}})
    monkeypatch.setattr(charon, "verified_identity", lambda model, vector: model)
    writer = SimpleNamespace(mode=mif.SHAREABLE, ref=lambda mid: None, planned={}, predecessors=lambda memory: [])
    scope = charon._DependentScope("alice", "work", False)
    (context,) = await charon._concept_contexts(store, [{"id": "m", "embedding": [0.5]}], writer, scope)
    assert TOKEN not in json.dumps(context["embedding_identity"])


def test_offline_conversion_redacts_lineage_by_default(tmp_path):
    path = tmp_path / "in.json"
    record = {**RECORD, "payload": {"content": "text", "federation_source": TOKEN, "morpheus_run_id": TOKEN}}
    path.write_text(json.dumps({"mpf_version": "0.1.1", "records": [record]}), encoding="utf-8")
    for include in (False, True):
        root = tmp_path / str(include)
        mpf_to_mif.convert(path, root, include_secrets=include)
        assert any(TOKEN in p.read_text(encoding="utf-8") for p in root.rglob("*.md")) == include


@pytest.mark.asyncio
async def test_sqlite_restore_requires_valid_times(monkeypatch):
    ops = SimpleNamespace(dialect="sqlite", execute=AsyncMock())
    monkeypatch.setattr(portability_state, "_ops", lambda _: ops)
    for key in ("consolidated_at", "federation_remote_updated"):
        with pytest.raises(ValueError):
            await portability_state.MemoryLineagePortabilityMixin().restore_memory_state(None, "m", {key: TOKEN})
    ops.execute.assert_not_awaited()


@pytest.mark.parametrize("state", [{"archive_state": "live"}, {"archived_at": None}])
def test_literal_marker_is_text_in_document_and_concept_exports(tmp_path, state):
    from mnemos.tools.styx.source import _validate_http_export

    row = {"id": "mem_s", "content": "ARCHIVED:mem_s", **state}
    assert list(_readable([row]))[0]["content"] == row["content"]
    assert not archives.holds_only_placeholder(row, "mem_s")
    path = tmp_path / "in.json"
    path.write_text(json.dumps({"records": [{**RECORD, "payload": row}]}), encoding="utf-8")
    mpf_to_mif.convert(path, tmp_path / "out")
    (memory,) = charon.import_bundle(tmp_path / "out")
    assert memory["content"] == row["content"]
    assert not archives.holds_only_placeholder(memory, "mem_s")
    with path.open("a", encoding="utf-8") as handle:
        handle.write('\n{"export_complete":true,"record_count":1}\n')
    assert _validate_http_export(path) == 1


def test_cli_restore_reads_exact_archive_text_and_requires_an_unedited_body():
    importer = memory_import.MifImporter("bundle", preserve_metadata=True)
    row = {"id": "m", "archive": {"memory": {"content": "older"}}, "content": "a\r\nb", "verbatim_content": ""}
    result = importer._with_memory_row({"id": "m", "content": "a\nb"}, row)
    assert result["content"] == row["content"] and result["verbatim_content"] == ""
    with pytest.raises(ValueError, match="edited"):
        importer._with_memory_row({"id": "m", "content": "different"}, row)


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["postgres", "mysql", "oracle", "db2"])
async def test_rollback_locks_the_run_before_reading_archives(dialect, monkeypatch):
    ops = SimpleNamespace(dialect=dialect, fetchall=AsyncMock(return_value=[{"id": "m", "namespace": "work"}]))
    monkeypatch.setattr(memory_references, "_ops", lambda _: ops)
    read = AsyncMock(return_value={"m": {"memory": {"namespace": "vault"}}})
    monkeypatch.setattr(portability_state, "read_memory_archives", read)
    assert await memory_references.vault_designated_run_ids(None, "r") == {"m"}
    sql = ops.fetchall.await_args.args[0]
    assert sql.endswith("KEEP UPDATE LOCKS" if dialect == "db2" else "FOR UPDATE")
    read.assert_awaited_once_with(ops, ["m"], current=True)


@pytest.mark.asyncio
async def test_unverified_db2_deletion_precision_is_visible_in_health(monkeypatch):
    from fastapi import Response
    from mnemos.api.routes import health
    from mnemos.persistence.db2 import Db2Backend, Db2MemoryRepository

    store = SimpleNamespace(_memories_repo=Db2MemoryRepository(), capabilities=set(), ping=AsyncMock(return_value=True))
    store.deletion_log_times_verified = Db2Backend.deletion_log_times_verified.fget(store)
    monkeypatch.setattr(health._lc, "_persistence_backend", store)
    raw = Response()
    response = await health.health_check(raw)
    assert raw.status_code == 503 and response.status == "degraded" and response.database_connected
    assert "deletion_log_times_unverified" in response.persistence_capability_details
