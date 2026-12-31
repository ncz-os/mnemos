"""Export scope, trusted restores and deletion fences on each live backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import uuid

import pytest

from mnemos.domain.portability import snapshots as snap
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT,
    ROOT_USER,
    SHORT_TOKEN,
    TOKEN,
    _add,
    _add_triple,
    _add_variant,
    _add_version,
    _all,
    _envelope,
    _export,
    _import,
    _mid,
    _record,
    _run,
    _triple,
)

MARKER = '{"secret_vaulted": true}'


def _text(root) -> str:
    return "".join(
        path.read_text(encoding="utf-8", errors="replace") for path in sorted(root.rglob("*")) if path.is_file()
    )


def _rows(root, name: str) -> list[dict]:
    path = root / charon.SIDECAR_DIR / name
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []


def _edit_rows(root, name: str, change) -> None:
    rows = _rows(root, name)
    for row in rows:
        change(row)
    (root / charon.SIDECAR_DIR / name).write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


async def _set_metadata(store, memory_id: str, metadata: dict) -> None:
    assert await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(metadata), memory_id) == 1


async def _tag(store, memory_id: str, *tags: str) -> None:
    async with store.transactional() as tx:
        assert await store.memories.replace_memory_tags(tx, memory_id, list(tags))


async def _drop(store, memory_id: str) -> None:
    """Remove a row without a deletion record, as a new store would have none."""
    await _run(store, "DELETE FROM kg_triples WHERE memory_id = ?", memory_id)
    await _run(store, "DELETE FROM memories WHERE id = ?", memory_id)
    # After the memory: its removal may itself write a history row.
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", memory_id)


async def _delete(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="alice")


@pytest.mark.asyncio
async def test_unpinned_root_exact_lookup_applies_namespace_exclusions(backend):  # noqa: F811
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    _, store = backend
    open_id, excluded, vaulted, marked = (_mid() for _ in range(4))
    for mid, namespace in ((open_id, "work"), (excluded, "private"), (vaulted, "vault"), (marked, "work")):
        await _add(store, mid, namespace=namespace)
    await _set_metadata(store, marked, {"secret_vaulted": True})
    visibility = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None,
        exclude_namespaces=("private", "vault"),
    )
    async with store.transactional() as tx:
        assert await store.memories.get_memory(tx, open_id, visibility=visibility) is not None
        for mid in (excluded, vaulted, marked):
            assert await store.memories.get_memory(tx, mid, visibility=visibility) is None


# ── what an export writes ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_shareable_bundle_redacts_tags(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _tag(store, memory_id, "plain-tag", SHORT_TOKEN)
    await charon.export_bundle_from_backend(store, tmp_path / "share")
    text = _text(tmp_path / "share")
    assert SHORT_TOKEN not in text, arm
    assert "plain-tag" in text
    await charon.export_bundle_from_backend(store, tmp_path / "full", mode="full")
    assert SHORT_TOKEN in _text(tmp_path / "full")


@pytest.mark.asyncio
@pytest.mark.parametrize("by_namespace", [True, False])
async def test_redacted_vault_row_keeps_bookkeeping_only(backend, tmp_path, by_namespace):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="private body", namespace="vault" if by_namespace else "work")
    metadata = {"note": "private note", "citations": [{"title": "private title", "url": "https://example.com/a"}]}
    await _set_metadata(store, memory_id, metadata if by_namespace else {**metadata, "secret_vaulted": True})
    await _tag(store, memory_id, "private-tag")
    await _add_triple(store, memory_id, "private-subject")
    manifest = await charon.export_bundle_from_backend(
        store, tmp_path / "bundle", mode="full", include_vault=True, redact_vault=True, include_history=True
    )
    assert manifest["vault_redacted"] is True, arm
    (row,) = _rows(tmp_path / "bundle", charon.MEMORIES_SIDECAR)
    assert row["id"] == memory_id and row["owner_id"] == "alice"
    assert row["metadata"] == {"secret_vaulted": True}
    concepts = "".join(path.read_text(encoding="utf-8") for path in (tmp_path / "bundle").rglob("*.md"))
    for private in ("private body", "private note", "private title", "private-tag", "private-subject"):
        assert private not in json.dumps(row) and private not in concepts, private


@pytest.mark.asyncio
async def test_vault_deletion_records_follow_the_vault_flags(backend, tmp_path):  # noqa: F811
    arm, store = backend
    plain, sealed = _mid(), _mid()
    await _add(store, plain)
    await _add(store, sealed, namespace="vault")
    for memory_id in (plain, sealed):
        await _delete(store, memory_id)
    await _run(store, "UPDATE deletion_log SET reason = ? WHERE memory_id = ?", "private reason", sealed)

    async def exported(name: str, **options) -> dict[str, dict]:
        await charon.export_bundle_from_backend(store, tmp_path / name, mode="full", **options)
        return {row["mnemos:id"]: row for row in _rows(tmp_path / name, charon.TOMBSTONES_SIDECAR)}

    assert set(await exported("plain")) == {plain}, arm
    redacted = await exported("redacted", include_vault=True, redact_vault=True)
    assert set(redacted) == {plain, sealed} and redacted[sealed].get("reason") is None
    complete = await exported("complete", include_vault=True, redact_vault=False)
    assert complete[sealed]["reason"] == "private reason"


@pytest.mark.asyncio
async def test_concepts_state_only_graph_rows_in_scope(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _add_triple(store, memory_id, "InScopeName")
    foreign = await _add_triple(store, memory_id, "OtherOwnerName")
    sealed = await _add_triple(store, memory_id, "SealedName")
    for column in ("subject_type", "object_type"):
        await _run(store, f"UPDATE kg_triples SET {column} = ?", "person")
    await _run(store, "UPDATE kg_triples SET owner_id = ? WHERE id = ?", "mallory", foreign)
    await _run(store, "UPDATE kg_triples SET namespace = ? WHERE id = ?", "vault", sealed)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", owner_id="alice", namespace="work", mode="full")
    text = _text(tmp_path / "bundle")
    assert "InScopeName" in text, arm
    assert "OtherOwnerName" not in text and "SealedName" not in text


@pytest.mark.asyncio
async def test_default_exports_replace_branch_names_that_need_redaction(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    other = f"{SHORT_TOKEN[:-1]}Z"
    for number, branch in ((41, SHORT_TOKEN), (42, other), (43, "plain-side")):
        version_id = await _add_version(store, memory_id, number, branch=branch)
        async with store.transactional() as tx:
            await store.memory_branches.restore_memory_branch(
                tx, memory_id=memory_id, name=branch, head_version_id=version_id, created_by=branch, created_at=None
            )
    envelope = json.loads((await _export(store)).model_dump_json(exclude_none=True))
    names = {entry["version_num"]: entry["branch"] for entry in envelope["memory_versions"]}
    assert SHORT_TOKEN not in json.dumps(envelope) and other not in json.dumps(envelope), arm
    assert names[43] == "plain-side" and names[41] != names[42], "different branches stay different"

    await charon.export_bundle_from_backend(store, tmp_path / "share", include_history=True)
    text = _text(tmp_path / "share")
    assert SHORT_TOKEN not in text and other not in text
    heads = {row["name"] for row in _rows(tmp_path / "share", charon.BRANCHES_SIDECAR)}
    history = {row["branch"] for row in _rows(tmp_path / "share", charon.MEMORY_VERSIONS_SIDECAR)}
    assert heads and heads <= history, "a branch head names the branch its versions are on"

    kept = json.loads((await _export(store, include_secrets=True)).model_dump_json(exclude_none=True))
    assert {entry["branch"] for entry in kept["memory_versions"]} >= {SHORT_TOKEN, other}


@pytest.mark.asyncio
async def test_default_exports_leave_out_rows_marked_as_vault(backend, tmp_path):  # noqa: F811
    arm, store = backend
    plain, marked = _mid(), _mid()
    await _add(store, plain)
    await _add(store, marked, content="private body")
    await _set_metadata(store, marked, {"secret_vaulted": True})
    envelope = await _export(store)
    assert [record.id for record in envelope.records] == [plain], arm
    opened = await snap.open_export_snapshot(store, user=ROOT_USER, include_sidecars=True, mpf_version="0.3")
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ROOT_USER)
    assert "private body" not in json.dumps(page, default=str)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle")
    assert "private body" not in _text(tmp_path / "bundle")
    # An export that asks for vault content has it, and keeps the marking.
    await charon.export_bundle_from_backend(
        store, tmp_path / "full", mode="full", include_vault=True, redact_vault=False
    )
    shutil.rmtree(tmp_path / "full" / charon.SIDECAR_DIR)
    manifest_path = tmp_path / "full" / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest.pop("sidecars")
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    loaded = {row["content"]: row for row in charon.import_bundle(tmp_path / "full")}
    assert loaded["private body"]["metadata"]["secret_vaulted"] is True


@pytest.mark.asyncio
async def test_ordinary_bundle_import_leaves_out_rows_marked_as_vault(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="private body")
    await _set_metadata(store, memory_id, {"secret_vaulted": True})
    await charon.export_bundle_from_backend(
        store, tmp_path / "bundle", mode="full", include_vault=True, redact_vault=False
    )
    await _drop(store, memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", owner_id="bob", namespace="team")
    assert await _all(store, "SELECT id FROM memories") == [], arm


# ── snapshots ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_snapshot_page_tells_row_ids_apart_by_case(backend):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("graph ids are stored without case on this backend")
    memory_id = _mid()
    await _add(store, memory_id)
    for name in ("EdgeA", "edgea"):
        triple = await _add_triple(store, memory_id, name)
        await _run(store, "UPDATE kg_triples SET id = ? WHERE id = ?", name, triple)
    opened = await snap.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")
    await _run(store, "DELETE FROM kg_triples WHERE id = ?", "EdgeA")
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    assert [entry["id"] for entry in page["kg_triples"]] == ["edgea"]


@pytest.mark.asyncio
async def test_snapshot_page_drops_dependent_rows_of_a_record_it_does_not_serve(backend, monkeypatch):  # noqa: F811
    """The parent leaves the scope between the eligibility read and the row read."""
    arm, store = backend
    kept, moved = _mid(), _mid()
    for memory_id, subject in ((kept, "kept"), (moved, "moved")):
        await _add(store, memory_id)
        await _add_triple(store, memory_id, subject)
        await _add_variant(store, memory_id)
    opened = await snap.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")
    real = store.memories.fetch_memory_by_id

    async def changed(tx, memory_id, **options):
        row = await real(tx, memory_id, **options)
        return {**dict(row), "namespace": "vault"} if row is not None and memory_id == moved else row

    monkeypatch.setattr(store.memories, "fetch_memory_by_id", changed)
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    assert {record["id"] for record in page["records"]} == {kept}, arm
    assert {entry["subject_literal"] for entry in page["kg_triples"]} == {"kept"}
    assert moved not in json.dumps(page, default=str)


# ── deletion fences ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_record_named_by_concept_id_matches_the_native_memory(backend):  # noqa: F811
    """A concept id in an MPF record is resolved to the memory it was made from."""
    arm, store = backend
    live, gone = _mid(), _mid()
    await _add(store, live)
    await _add(store, gone)
    await _delete(store, gone)
    records = [_record(mif.concept_urn(live)), _record(mif.concept_urn(gone))]
    stats = await _import(store, _envelope(records), user=ALICE)
    assert (stats.imported, stats.skipped, stats.deleted_skipped) == (0, 2, 1), (arm, stats)
    assert [row["id"] for row in await _all(store, "SELECT id FROM memories WHERE deleted_at IS NULL")] == [live]


@pytest.mark.asyncio
async def test_fresh_id_bundle_import_sees_a_deletion_of_the_native_source(backend, tmp_path, monkeypatch):  # noqa: F811
    """The native memory is deleted after the concept lookup and before the write."""
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle")
    real = charon._rows_by_concept_id

    async def then_deleted(*args, **options):
        found = await real(*args, **options)
        if found:
            await _delete(store, memory_id)
        return found

    monkeypatch.setattr(charon, "_rows_by_concept_id", then_deleted)
    await charon.import_bundle_to_backend(
        store, tmp_path / "bundle", owner_id="alice", namespace="work", preserve_ids=False
    )
    assert await _all(store, "SELECT id FROM memories WHERE deleted_at IS NULL") == [], arm


@pytest.mark.asyncio
async def test_fresh_id_bundle_import_holds_the_native_source(backend, tmp_path, monkeypatch):  # noqa: F811
    """A deletion of the native memory waits for an import that copies it."""
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle")
    real = store.memories.insert_memory
    deletion: list[asyncio.Task] = []
    finished_early: list[bool] = []

    async def while_deleting(tx, **row):
        deletion.append(asyncio.create_task(_delete(store, memory_id)))
        await asyncio.sleep(1.0)
        finished_early.append(deletion[0].done())
        return await real(tx, **row)

    monkeypatch.setattr(store.memories, "insert_memory", while_deleting)
    await charon.import_bundle_to_backend(
        store, tmp_path / "bundle", owner_id="alice", namespace="work", preserve_ids=False
    )
    monkeypatch.undo()
    assert finished_early == [False], arm
    await deletion[0]
    assert await _all(store, "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL", memory_id) == []


@pytest.mark.asyncio
async def test_restore_does_not_bring_back_a_withdrawn_replica(backend, tmp_path):  # noqa: F811
    from mnemos.domain.federation import _apply_withdrawal
    from mnemos.persistence import federation_journal

    arm, store = backend
    peer, remote = "peer:one", "mem:remote"
    replica = f"fed:{peer}:{remote}"
    await _add(store, replica)
    await _run(store, "UPDATE memories SET federation_source = ? WHERE id = ?", peer, replica)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    envelope = json.loads((await _export(store, include_secrets=True)).model_dump_json(exclude_none=True))
    async with store.transactional() as tx:
        event = {"id": remote, "federation_sequence": 7, "withdrawn_at": "2026-12-01T00:00:00+00:00"}
        await _apply_withdrawal(store.federation, tx, peer, event)
    assert await _all(store, "SELECT id FROM memories WHERE id = ?", replica) == [], arm

    async def restore_both() -> list[dict]:
        await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
        await _import(store, MPFEnvelope.model_validate(envelope), user=ROOT_USER, preserve_owner=True)
        return await _all(store, "SELECT id FROM memories WHERE id = ?", replica)

    assert await restore_both() == [], arm
    # Published again by the peer, the memory may be restored again.
    async with store.transactional() as tx:
        assert await federation_journal.accept_event(
            tx, peer, remote, sequence=8, remote_updated="2026-12-02T00:00:00+00:00", withdrawn=False
        )
    assert await restore_both() == [{"id": replica}], arm


# ── trusted restores ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["owner", "content", "group"])
async def test_restore_attaches_nothing_to_a_different_memory(backend, tmp_path, change):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _add_triple(store, memory_id, "from-bundle")
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)
    await _drop(store, memory_id)
    await _add(store, memory_id, mode=640, content="another body" if change == "content" else "plain text")
    if change == "owner":
        await _run(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "mallory", memory_id)
    if change == "group":
        await _run(store, "UPDATE memories SET group_id = ? WHERE id = ?", "team-now", memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memories_conflicting"] == 1, (arm, report)
    assert await _all(store, "SELECT id FROM kg_triples WHERE memory_id = ?", memory_id) == []


@pytest.mark.asyncio
async def test_restore_attaches_nothing_to_a_soft_deleted_memory(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    triple = await _add_triple(store, memory_id, "from-bundle")
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    await _run(store, "DELETE FROM kg_triples WHERE id = ?", triple)
    async with store.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", memory_id
        )
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert await _all(store, "SELECT id FROM kg_triples WHERE id = ?", triple) == [], arm


@pytest.mark.asyncio
async def test_repeated_restore_is_not_a_conflict_and_a_changed_version_is(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _add_version(store, memory_id, 41, group_id="team-then")
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)
    for _ in range(2):
        report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
        assert "memories_conflicting" not in report and "memory_versions_conflicting" not in report, (arm, report)

    def other_text(row):
        if row["version_num"] == 41:
            row["content"] = "not what is stored"

    _edit_rows(tmp_path / "bundle", charon.MEMORY_VERSIONS_SIDECAR, other_text)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memory_versions_conflicting"] == 1, (arm, report)
    contents = await _all(store, "SELECT content FROM memory_versions WHERE memory_id = ?", memory_id)
    assert "not what is stored" not in {row["content"] for row in contents}


@pytest.mark.asyncio
async def test_ordinary_import_does_not_state_local_row_state(backend, tmp_path):  # noqa: F811
    arm, store = backend
    metadata = {"pre_consolidate_permission_mode": 644, "federation_consolidation": {"peer": "p"}, "note": "kept"}
    stats = await _import(store, _envelope([_record(_mid(), metadata=metadata)]))
    assert stats.imported == 1
    (row,) = await _all(store, "SELECT metadata, permission_mode FROM memories")
    stored = row["metadata"] if isinstance(row["metadata"], dict) else json.loads(row["metadata"])
    assert stored["note"] == "kept", arm
    assert not {"pre_consolidate_permission_mode", "federation_consolidation"} & set(stored)

    # A bundle is held to the same rule; a trusted restore keeps the row as it was.
    source = _mid()
    await _run(store, "DELETE FROM memories")
    await _add(store, source)
    await _set_metadata(store, source, metadata)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    await _drop(store, source)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", owner_id="bob", namespace="team")
    (row,) = await _all(store, "SELECT metadata FROM memories")
    assert "pre_consolidate_permission_mode" not in str(row["metadata"]) and "kept" in str(row["metadata"])
    await _run(store, "DELETE FROM memories")
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    (row,) = await _all(store, "SELECT metadata FROM memories")
    assert "pre_consolidate_permission_mode" in str(row["metadata"])


@pytest.mark.asyncio
async def test_consolidation_records_the_mode_it_replaces(backend):  # noqa: F811
    """An earlier value under the same key does not stand in for the row's own mode."""
    arm, store = backend
    ids = [_mid() for _ in range(3)]
    for memory_id in ids:
        await _add(store, memory_id, mode=600)
        await _set_metadata(store, memory_id, {"pre_consolidate_permission_mode": 644})
    async with store.transactional() as tx:
        run_id = await store.morpheus.begin_run(
            tx,
            triggered_by="api",
            window_hours=24,
            cluster_min_size=3,
            config={"clusters": [{"cluster_id": 0, "member_memory_ids": ids}]},
            namespace=None,
        )
        result = await store.morpheus.phase_consolidate(tx, run_id=run_id, consolidated_permission_mode=400)
    assert result.memories_consolidated == 2, arm
    rows = await _all(store, "SELECT metadata FROM memories WHERE consolidated_into IS NOT NULL")
    stored = [row["metadata"] if isinstance(row["metadata"], dict) else json.loads(row["metadata"]) for row in rows]
    assert [int(item["pre_consolidate_permission_mode"]) for item in stored] == [600, 600]


@pytest.mark.asyncio
async def test_group_that_cannot_be_stored_leaves_no_memory(backend, monkeypatch):  # noqa: F811
    arm, store = backend
    bad, good = _mid(), _mid()
    real = store.memories.restore_memory_group

    async def limited(tx, memory_id, group_id):
        if group_id == "too-long":
            raise ValueError("group does not fit")
        return await real(tx, memory_id, group_id)

    monkeypatch.setattr(store.memories, "restore_memory_group", limited)
    records = [
        _record(bad, owner_id="alice", namespace="work", permission_mode=640, group_id="too-long"),
        _record(good, owner_id="alice", namespace="work", permission_mode=640, group_id="team-now"),
    ]
    stats = await _import(store, _envelope(records), user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.failed) == (1, 1), (arm, stats)
    assert await _all(store, "SELECT id, group_id FROM memories") == [{"id": good, "group_id": "team-now"}]
    monkeypatch.undo()
    records[0]["payload"]["group_id"] = "team-then"
    stats = await _import(store, _envelope(records[:1]), user=ROOT_USER, preserve_owner=True)
    assert stats.imported == 1, "the corrected record imports"


@pytest.mark.asyncio
async def test_version_id_in_upper_case_keeps_its_own_group(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = ? WHERE id = ?", "team-now", memory_id)
    version_id = await _add_version(store, memory_id, 41)
    asked = version_id if arm == "sqlite" else version_id.upper()
    async with store.transactional() as tx:
        await store.memory_versions.restore_memory_version_group(tx, version_id=asked, group_id=None)
        groups = await store.memory_versions.fetch_memory_version_groups(tx, [asked])
    assert groups == {asked: None}, arm
    async with store.transactional() as tx:
        with pytest.raises(Exception, match="group"):
            await store.memory_versions.restore_memory_version_group(
                tx, version_id=str(uuid.uuid4()), group_id="team-now"
            )


@pytest.mark.asyncio
async def test_exported_confidence_outside_the_range_restores(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    triple = await _add_triple(store, memory_id, "measured")
    try:
        await _run(store, "UPDATE kg_triples SET confidence = ? WHERE id = ?", 1.5, triple)
    except Exception as exc:  # noqa: BLE001 - a column constraint, whatever the driver calls it
        pytest.skip(f"this backend keeps confidence in range: {type(exc).__name__}")
    dumped = json.loads((await _export(store, include_secrets=True)).model_dump_json(exclude_none=True))
    (edge,) = dumped["kg_triples"]
    assert edge["confidence"] == 1.0 and edge["metadata"]["_mnemos_raw_confidence"] == 1.5
    await _drop(store, memory_id)
    stats = await _import(store, MPFEnvelope.model_validate(dumped), user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported["kg_triples"] == 1, (arm, stats)
    (row,) = await _all(store, "SELECT confidence FROM kg_triples")
    assert float(row["confidence"]) == 1.5
    # Any other metadata is still refused rather than dropped.
    other = _envelope([], kg_triples=[_triple(memory_id, "x", owner_id="alice", namespace="work", metadata={"a": 1})])
    with pytest.raises(Exception, match="metadata"):
        await _import(store, other, user=ROOT_USER, preserve_owner=True)


@pytest.mark.asyncio
async def test_vector_of_another_width_is_left_out(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    _edit_rows(tmp_path / "bundle", charon.MEMORIES_SIDECAR, lambda row: row.update(embedding=[0.1] * 5))
    await _drop(store, memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["embeddings_left_out"] == 1, (arm, report)
    assert await _all(store, "SELECT id FROM memories") == [{"id": memory_id}]


@pytest.mark.asyncio
@pytest.mark.parametrize("namespace", ["work", "vault"])
@pytest.mark.parametrize("edited_title", [None, "An edited title"])
async def test_bundle_reconciles_projected_citations_with_the_concept(backend, tmp_path, namespace, edited_title):  # noqa: F811
    from mnemos.domain.memory_citations import validate_citations
    from mnemos.tools.memory_import import MifImporter

    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, namespace=namespace)
    citations = [
        {"citationType": "website", "citationRole": "supports", "title": "A title", "url": "https://example.com/a"}
    ]
    await _set_metadata(store, memory_id, {"citations": citations})
    await charon.export_bundle_from_backend(
        store, tmp_path / "bundle", mode="full", include_vault=namespace == "vault", redact_vault=False
    )

    def edit_citations(bundle, *, redacted=False):
        for path in bundle.rglob("*.md"):
            concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
            if redacted:
                concept["properties"]["mnemos:redacted"] = True
            if edited_title is None or redacted:
                concept.pop("citations", None)
            else:
                concept["citations"][0]["title"] = edited_title
            path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")

    edit_citations(tmp_path / "bundle")
    shutil.copytree(tmp_path / "bundle", tmp_path / "older")
    manifest_path = tmp_path / "older" / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest.pop("projected") == ["citations"]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    async def restored(name: str) -> str:
        await _drop(store, memory_id)
        await charon.import_bundle_to_backend(store, tmp_path / name, preserve_owner=True, redact_vault=False)
        (row,) = await _all(store, "SELECT metadata FROM memories")
        return str(row["metadata"])

    text = await restored("bundle")
    assert "A title" not in text, arm
    if edited_title is None:
        assert "A title" in await restored("older"), arm
    else:
        assert edited_title in text, arm

    importer = MifImporter(str(tmp_path / "bundle"), preserve_metadata=True, restore_vault=True)
    ((memory, vaulted),), allowed = importer._read()
    assert vaulted == (namespace == "vault")
    assert allowed == vaulted
    expected = validate_citations([{**citations[0], "title": edited_title}]) if edited_title else None
    assert memory["metadata"].get("citations") == expected

    if namespace == "vault" and edited_title is None:
        redacted = tmp_path / "redacted"
        shutil.copytree(tmp_path / "bundle", redacted)
        edit_citations(redacted, redacted=True)
        assert "A title" in await restored("redacted"), arm
        importer = MifImporter(str(redacted), preserve_metadata=True, restore_vault=True)
        ((memory, vaulted),), allowed = importer._read()
        assert vaulted and allowed
        assert memory["metadata"]["citations"] == citations


@pytest.mark.asyncio
async def test_extended_vault_citations_require_a_representable_list(backend, tmp_path):  # noqa: F811
    from mnemos.tools.memory_import import MifImporter

    _, store = backend
    mid = _mid()
    await _add(store, mid, namespace="vault")
    await _set_metadata(store, mid, {"citations": [
        {"citationType": "website", "citationRole": "supports", "title": "Source", "url": "https://example.com/a"},
    ]})
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, root, mode="full", include_vault=True, redact_vault=False)
    (path,) = root.rglob("*.md")
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    concept["citations"][0]["title"] = "A" * 1025
    assert not mif.validate_concept(concept)
    path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    await _drop(store, mid)

    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["vault_memories_skipped"] == 1
    with pytest.raises(mif.VaultCitationError, match="native citation limits"):
        mif.concept_to_memory(concept)
    with pytest.raises(ValueError, match="native citation limits"):
        charon.import_bundle(root)
    with pytest.raises(ValueError, match="native citation limits"):
        await charon.import_bundle_to_backend(store, root, preserve_owner=True, redact_vault=False)
    with pytest.raises(ValueError, match="native citation limits"):
        MifImporter(str(root), preserve_metadata=True, restore_vault=True)._read()
    assert not await _all(store, "SELECT id FROM memories")


@pytest.mark.asyncio
async def test_body_with_windows_line_breaks_restores_exactly(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id, target = _mid(), _mid()
    body = "First line.\r\n\r\nSecond line.\r\nThird line."
    await _add(store, memory_id, content=body)
    await _add(store, target)
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", target, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    await _drop(store, memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    (row,) = await _all(store, "SELECT content, verbatim_content FROM memories WHERE id = ?", memory_id)
    assert row == {"content": body, "verbatim_content": body}, arm


def test_a_token_is_recognized_by_the_redactor():
    """The fixtures above rely on it."""
    from mnemos.core.secret_detection import redact_content

    assert TOKEN not in redact_content(TOKEN) and SHORT_TOKEN not in redact_content(SHORT_TOKEN)
    assert MARKER == json.dumps({"secret_vaulted": True})
