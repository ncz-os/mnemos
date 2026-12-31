"""Vault designation and archive state through every import, export and restore path.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import json

import pytest
from fastapi import HTTPException

import mnemos.api.routes.memories as memories
from mnemos.core.secret_detection import is_vault_designated, with_vault_designation
from mnemos.domain.models import MemoryUpdateRequest
from mnemos.domain.portability import snapshots as snap
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.portability import charon
from mnemos.tools import mpf_to_mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_bounds_and_tools import _bundle, _cli, _write, calls  # noqa: F401  (fixture)
from tests.test_portability_bounds_and_tools import _memory as _row
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT_USER,
    _add,
    _add_variant,
    _all,
    _envelope,
    _export,
    _import,
    _mid,
    _record,
    _run,
)
from tests.test_portability_fixes_r3_cross_backend import (
    BODY,
    _archive,
    _full_bundle,
    _lines,
    _memory,
    _native_export,
    _rewrite,
    _unarchive,
    _wipe,
)

MARK = {"secret_vaulted": True}
PROSE = "private prose"


def _metadata(row: dict) -> dict:
    value = row["metadata"]
    return json.loads(value) if isinstance(value, str) else dict(value or {})


async def _set_metadata(store, memory_id: str, metadata: dict) -> None:
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(metadata), memory_id)


async def _archived_with_marker(store) -> str:
    """A memory whose archive entry holds the designation and whose live row does not."""
    memory_id = _mid()
    await _add(store, memory_id, content=PROSE)
    await _set_metadata(store, memory_id, MARK)
    await _archive(store, memory_id)
    await _set_metadata(store, memory_id, {})
    return memory_id


def _text_of(root) -> str:
    return "".join(path.read_text(encoding="utf-8") for path in root.rglob("*") if path.is_file())


# ── the shared rule ──────────────────────────────────────────────────────────


def test_a_designation_in_either_copy_counts_for_the_row():
    for memory in ({"namespace": "vault"}, {"metadata": MARK}, {"metadata": json.dumps(MARK)}):
        assert is_vault_designated({"namespace": "work", "archive": {"memory": memory}})
    assert not is_vault_designated({"namespace": "work", "archive": {"memory": {"metadata": {}}}})
    assert not is_vault_designated({"namespace": "work", "archive": None})


def test_a_rewritten_row_keeps_the_designation_of_its_sources():
    assert with_vault_designation({"a": 1}, "work", {"namespace": "vault"}) == {"a": 1, **MARK}
    assert with_vault_designation('{"a": 1}', "work", {"metadata": MARK}) == {"a": 1, **MARK}
    assert with_vault_designation(None, "work", None, {"metadata": MARK}) == MARK
    # Nothing is added where the row says so itself, or where no source does.
    assert with_vault_designation({"a": 1}, "vault", {"namespace": "vault"}) == {"a": 1}
    assert with_vault_designation('{"a": 1}', "work", {"namespace": "work"}) == '{"a": 1}'


# ── exports ──────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_default_exports_leave_out_a_memory_whose_archive_is_vault_data(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id, open_id = await _archived_with_marker(store), _mid()
    await _add(store, open_id)
    await _add_variant(store, memory_id, content=PROSE)
    envelope = await _export(store)
    assert [record.id for record in envelope.records] == [open_id], arm
    assert PROSE not in envelope.model_dump_json()
    await charon.export_bundle_from_backend(store, tmp_path / "open", mode="full", include_archived=True)
    assert PROSE not in _text_of(tmp_path / "open") and memory_id not in _text_of(tmp_path / "open"), arm


@pytest.mark.asyncio
async def test_a_redacted_full_bundle_redacts_the_archive_too(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = await _archived_with_marker(store)
    manifest = await _full_bundle(store, tmp_path / "bundle", redact_vault=True)
    assert manifest["count"] == 1 and PROSE not in _text_of(tmp_path / "bundle"), arm
    (row,) = _lines(tmp_path / "bundle", charon.MEMORIES_SIDECAR)
    assert row["id"] == memory_id and "archive" not in row


@pytest.mark.asyncio
async def test_a_snapshot_page_leaves_out_a_memory_whose_archive_is_vault_data(backend, monkeypatch):  # noqa: F811
    arm, store = backend
    if getattr(store, "export_snapshots", None) is None:
        pytest.skip("no snapshot store on this engine")
    await _archived_with_marker(store)
    open_id = _mid()
    await _add(store, open_id)
    opened = await snap.open_export_snapshot(store, user=ROOT_USER, mpf_version="0.3")
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], None, user=ROOT_USER)
    assert [record["id"] for record in page["records"]] == [open_id], arm
    assert PROSE not in json.dumps(page, default=str)


@pytest.mark.asyncio
async def test_a_default_export_states_only_known_archive_fields(backend):  # noqa: F811
    arm, store = backend
    memory_id, other = _mid(), _mid()
    await _add(store, memory_id, content=BODY)
    await _run(store, "UPDATE memories SET source_memories = ? WHERE id = ?", _id_list(arm, other), memory_id)
    await _archive(store, memory_id)
    (record,) = (await _export(store)).records
    assert record.payload["archive"]["memory"]["content"] == BODY
    assert other not in record.model_dump_json(), arm
    (record,) = (await _export(store, include_secrets=True)).records
    assert other in json.dumps(record.payload["archive"], default=str), arm


def _id_list(arm: str, *ids: str):
    return list(ids) if arm == "postgres" else json.dumps(ids)


@pytest.mark.parametrize("nested", [{"namespace": "vault"}, {"namespace": "work", "metadata": MARK}])
def test_offline_conversion_keeps_the_archive_designation(tmp_path, nested):
    archive = {"archived_at": "2026-01-01T00:00:00+00:00", "memory": {"id": "mem_a", "content": PROSE, **nested}}
    record = _record("mem_a", "ARCHIVED:mem_a", namespace="work", created="2026-01-01T00:00:00+00:00", archive=archive)
    source = _write(tmp_path / "in.json", {"mpf_version": "0.1.1", "records": [record]})
    mpf_to_mif.convert(str(source), str(tmp_path / "out"), drop_unsupported_sidecars=True)
    assert PROSE not in _text_of(tmp_path / "out")
    mpf_to_mif.convert(
        str(source), str(tmp_path / "all"), drop_unsupported_sidecars=True, redact_vault=False, include_secrets=True
    )
    (memory,) = charon.import_bundle(tmp_path / "all")
    assert memory["content"] == PROSE and is_vault_designated(memory)


# ── imports and restores ─────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("sidecar_only", [False, True])
async def test_ordinary_import_leaves_out_a_vault_archive(backend, tmp_path, sidecar_only):  # noqa: F811
    arm, store = backend
    memory_id = await _archived_with_marker(store)
    bundle = tmp_path / "bundle"
    await _full_bundle(store, bundle)
    if sidecar_only:
        path = bundle / "mif-manifest.json"
        manifest = json.loads(path.read_text(encoding="utf-8"))
        for entry in manifest["concepts"]:
            (bundle / entry["path"]).unlink()
        manifest.update(concepts=[], count=0, sidecar_only=[memory_id])
        path.write_text(json.dumps(manifest), encoding="utf-8")
    await _wipe(store, memory_id)
    report = await charon.import_bundle_to_backend(store, bundle, owner_id="bob", namespace="work")
    assert (report["memories_inserted"], report["vault_memories_skipped"]) == (0, 1), arm
    assert await _all(store, "SELECT id FROM memories WHERE owner_id = ?", "bob") == []


@pytest.mark.asyncio
async def test_trusted_bundle_restore_keeps_a_designation_only_the_concept_states(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=PROSE)
    await _set_metadata(store, memory_id, MARK)
    bundle = tmp_path / "bundle"
    await _full_bundle(store, bundle)
    _rewrite(bundle, charon.MEMORIES_SIDECAR, lambda row: row.update(metadata={}))
    await _wipe(store, memory_id)
    options = {"preserve_owner": True, "redact_vault": False}
    report = await charon.import_bundle_to_backend(store, bundle, **options)
    assert report["memories_inserted"] == 1, arm
    assert is_vault_designated(await _memory(store, memory_id))
    # The row it wrote is the one the bundle describes; one without is not.
    assert "memories_conflicting" not in await charon.import_bundle_to_backend(store, bundle, **options)
    await _set_metadata(store, memory_id, {})
    assert (await charon.import_bundle_to_backend(store, bundle, **options))["memories_conflicting"] == 1


@pytest.mark.asyncio
async def test_unarchiving_keeps_the_designation_of_either_copy(backend):  # noqa: F811
    arm, store = backend
    marked_entry, marked_row = await _archived_with_marker(store), _mid()
    await _add(store, marked_row, content=PROSE)
    await _archive(store, marked_row)
    await _set_metadata(store, marked_row, MARK)
    for memory_id in (marked_entry, marked_row):
        await _unarchive(store, memory_id)
        row = await _memory(store, memory_id)
        assert row["content"] == PROSE and is_vault_designated(row), arm


def test_cli_namespace_override_keeps_the_designation(tmp_path, calls):  # noqa: F811
    bundle = _bundle(tmp_path / "bundle", _row("mem_v", PROSE, namespace="vault"), redact_vault=False)
    argv = ("--preserve-metadata", "--namespace", "work")
    assert _cli("mif", "--source", str(bundle), "--restore-vault", *argv) == 0
    (record,) = [record for call in calls.seen for record in call["body"]["records"]]
    assert record["payload"]["namespace"] == "work" and record["payload"]["metadata"]["secret_vaulted"] is True


@pytest.mark.asyncio
async def test_an_update_keeps_a_restored_designation(backend, monkeypatch):  # noqa: F811
    arm, store = backend

    async def nothing(*_args, **_options):
        return None

    monkeypatch.setattr(memories, "_backend_or_503", lambda: store)
    for name in ("_get_embedding", "_publish_nats_with_timeout", "_invalidate_caches_after_mutation"):
        monkeypatch.setattr(memories, name, nothing)
    monkeypatch.setattr(memories, "_schedule_outbox_deliveries", lambda _ids: None)
    marked, plain = _mid(), _mid()
    records = [
        _record(marked, PROSE, namespace="work", owner_id="alice", metadata=MARK),
        _record(plain, "plain text", namespace="work", owner_id="alice"),
    ]
    await _import(store, _envelope(records), user=ROOT_USER, preserve_owner=True)
    for fields in ({"metadata": {"note": "x"}}, {"citations": []}, {"content": "other prose"}):
        with pytest.raises(HTTPException) as refused:
            await memories.update_memory(marked, MemoryUpdateRequest(**fields), user=ALICE)
        assert refused.value.status_code == 404, arm
        await memories.update_memory(marked, MemoryUpdateRequest(**fields), user=ROOT_USER)
        await memories.update_memory(plain, MemoryUpdateRequest(**fields), user=ALICE)
        assert _metadata(await _memory(store, marked)).get("secret_vaulted") is True, (arm, fields)
        assert "secret_vaulted" not in _metadata(await _memory(store, plain))
    assert [record.id for record in (await _export(store)).records] == [plain]


# ── archived memories whose row was edited ───────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["mif", "mpf"])
async def test_a_row_edited_after_archiving_travels_with_its_archive(backend, tmp_path, path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    await _run(store, "UPDATE memories SET content = ? WHERE id = ?", "edited text", memory_id)
    options = {"include_history": False}
    if path == "mif":
        manifest = await _full_bundle(store, tmp_path / "bundle", **options)
        assert "archives_missing" not in manifest
        await _wipe(store, memory_id)
        await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    else:
        envelope = await _native_export(store)
        envelope.memory_versions = None
        await _wipe(store, memory_id)
        stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
        assert (stats.imported, stats.failed) == (1, 0), stats.errors
    row = await _memory(store, memory_id)
    assert row["content"] == "edited text" and row["archived_at"] is not None, arm
    await _unarchive(store, memory_id)
    assert (await _memory(store, memory_id))["content"] == BODY, arm


@pytest.mark.asyncio
async def test_the_text_of_an_archived_memory_is_not_edited(backend, monkeypatch):  # noqa: F811
    from fastapi import HTTPException

    arm, store = backend
    monkeypatch.setattr(memories, "_backend_or_503", lambda: store)
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    with pytest.raises(HTTPException) as refused:
        await memories.update_memory(memory_id, MemoryUpdateRequest(content="edited text"), user=ALICE)
    assert refused.value.status_code == 409, arm
    assert (await _memory(store, memory_id))["content"] == f"ARCHIVED:{memory_id}"


@pytest.mark.asyncio
@pytest.mark.parametrize("history", [True, False])
async def test_a_repeated_restore_of_an_archived_memory_matches(backend, history):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    # As an engine that keeps no version of the archived state exports it: the
    # history ends in the text the archive entry holds.
    record = _record(
        memory_id,
        f"ARCHIVED:{memory_id}",
        namespace="work",
        owner_id="alice",
        archive={"archived_at": "2026-01-01T00:00:00+00:00", "archived_by": "alice", "memory": {"content": BODY}},
    )
    version = {
        "id": "8d0c0e5e-6a0f-4a50-9d0c-1f2e3d4c5b6a",
        "record_id": memory_id,
        "version_num": 1,
        "branch": "main",
        "content": BODY,
        "category": "facts",
        "owner_id": "alice",
        "namespace": "work",
        "permission_mode": 600,
        "commit_hash": "c" * 40,
        "change_type": "create",
    }

    def envelope() -> MPFEnvelope:
        sidecars = {"memory_versions": [dict(version)]} if history else {}
        return _envelope([json.loads(json.dumps(record))], **sidecars)

    for expected in ((1, 0, 0), (0, 1, 0)):
        stats = await _import(store, envelope(), user=ROOT_USER, preserve_owner=True)
        assert (stats.imported, stats.skipped, stats.failed) == expected, (arm, stats.errors)
    # An entry with other text is not the archived memory the file describes.
    record["payload"]["archive"]["memory"]["content"] = "other text"
    stats = await _import(store, _envelope([record]), user=ROOT_USER, preserve_owner=True)
    assert stats.failed == 1 and "archive" in stats.errors[0], arm


@pytest.mark.asyncio
@pytest.mark.parametrize("archived", [False, True])
async def test_mutations_apply_the_live_vault_rule(backend, monkeypatch, archived):  # noqa: F811
    from fastapi import HTTPException

    arm, store = backend
    monkeypatch.setattr(memories, "_backend_or_503", lambda: store)
    mid = _mid()
    await _add(store, mid, content=PROSE, mode=644)
    await _set_metadata(store, mid, MARK)
    if archived:
        await _archive(store, mid)
    for request in (MemoryUpdateRequest(category="other"), MemoryUpdateRequest(tags=["one"])):
        with pytest.raises(HTTPException) as refused:
            await memories.update_memory(mid, request, user=ALICE)
        assert refused.value.status_code == 404, arm
    (row,) = await _all(store, "SELECT category FROM memories WHERE id = ?", mid)
    assert row["category"] == "facts"
    assert not await _all(store, "SELECT tag FROM memory_tags WHERE memory_id = ?", mid)


@pytest.mark.asyncio
@pytest.mark.parametrize("edited", [False, True])
async def test_unarchive_restores_the_content_revision(backend, edited):  # noqa: F811
    from mnemos.core.embedding_identity import content_revision

    arm, store = backend
    mid = _mid()
    body = "one\r\ntwo\rthree"
    await _add(store, mid, content=body)
    await _archive(store, mid)
    held = "later text" if edited else f"ARCHIVED:{mid}"
    await _run(store, "UPDATE memories SET content = ? WHERE id = ?", held, mid)
    if arm != "postgres":
        await _run(store, "UPDATE memories SET content_hash = ? WHERE id = ?", content_revision(held), mid)
    await _unarchive(store, mid)
    (row,) = await _all(store, "SELECT content, content_hash FROM memories WHERE id = ?", mid)
    assert row["content"] == body and row["content_hash"] == content_revision(body), arm
