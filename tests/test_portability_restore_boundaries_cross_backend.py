"""Import, export and deletion boundaries on each configured NCZ MNEMOS backend."""

from __future__ import annotations

import asyncio
import io
import json
import uuid
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from mnemos.domain.portability.concept_ids import concept_memory_id, public_memory_id
from mnemos.domain.portability.timestamps import _same_instant
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE, rollback_source
from mnemos.portability import charon, mif
from mnemos.tools import mpf_to_mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401
from tests.test_federation_journal import backend as federation_backend  # noqa: F401
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT,
    ROOT_USER,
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
)
from tests.test_portability_fixes_r3_cross_backend import (
    _delete, _full_bundle, _head, _memory, _rewrite, _set_head, _wipe,
)
from tests.test_portability_fixes_r6 import _update
from tests.test_portability_fixes_r7b_cross_backend import COPIES, ORDINARY, RESTORE, _copy_id, _foreign, _live, _urn

pytestmark = pytest.mark.asyncio


async def test_compression_exports_use_the_parent_recorded_spans(backend, tmp_path):  # noqa: F811
    _, store = backend
    identical, derived = _mid(), _mid()
    body = "a blue meadow beyond town"
    metadata = {"secret_redact_spans": [[2, 13]]}
    for mid, variant in ((identical, body), (derived, "blue meadow")):
        await _add(store, mid, content=body)
        await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(metadata), mid)
        await _add_variant(store, mid, content=variant)

    mpf = await _export(store)
    assert {row["record_id"]: row["compressed_content"] for row in mpf.compression_manifest} == {
        identical: "a [REDACTED] beyond town", derived: "[REDACTED]",
    }
    full = await _export(store, include_secrets=True)
    assert {row["record_id"]: row["compressed_content"] for row in full.compression_manifest} == {
        identical: body, derived: "blue meadow",
    }

    root = tmp_path / "shareable"
    await charon.export_bundle_from_backend(store, root, mode="shareable", include_sidecars=True)
    _, _, manifest = charon.read_bundle(root)
    concepts = [
        mif.markdown_to_concept((root / entry["path"]).read_text(encoding="utf-8"))
        for entry in manifest["concepts"]
    ]
    summaries = {concept["@id"]: concept.get("summary") for concept in concepts}
    assert summaries == {mif.concept_urn(identical): "a [REDACTED] beyond town", mif.concept_urn(derived): None}
    sidecar = root / manifest["sidecars"]["compression"]["path"]
    variants = [json.loads(line)["compressed_content"] for line in sidecar.read_text(encoding="utf-8").splitlines()]
    assert sorted(variants) == ["[REDACTED]", "a [REDACTED] beyond town"]


async def test_snapshot_rechecks_the_version_vault_marker(backend):  # noqa: F811
    from mnemos.domain.portability import snapshots

    _, store = backend
    mid = _mid()
    await _add(store, mid)
    version = await _add_version(store, mid, 41, content="side branch body")
    opened = await snapshots.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")
    await _run(
        store, "UPDATE memory_versions SET metadata = ? WHERE id = ?", json.dumps({"secret_vaulted": True}), version,
    )
    async with store.transactional() as tx:
        for include in (False, True):
            rows = await store.memories.fetch_current_dependent_rows(
                tx, surface="memory_versions", row_ids=[version],
                effective_owner="alice", effective_ns="work", include_secrets=include,
            )
            assert rows == ({version: mid} if include else {})
    page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], None, user=ALICE)
    assert [row["id"] for row in page["records"]] == [mid]
    assert version not in {row["id"] for row in page["memory_versions"]}


@pytest.mark.parametrize("scope_column, new_value", [("owner_id", "alice "), ("namespace", "work ")])
async def test_snapshot_rechecks_the_exact_sidecar_scope(backend, scope_column, new_value):  # noqa: F811
    from mnemos.domain.portability import snapshots

    _, store = backend
    mid = _mid()
    await _add(store, mid)
    version = await _add_version(store, mid, 41)
    triple = await _add_triple(store, mid)
    await _add_variant(store, mid)
    opened = await snapshots.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")
    initial = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], None, user=ALICE)
    assert version in {row["id"] for row in initial["memory_versions"]}
    assert triple in {row["id"] for row in initial["kg_triples"]}
    assert [row["record_id"] for row in initial["compression_manifest"]] == [mid]

    await _run(store, f"UPDATE memory_versions SET {scope_column} = ? WHERE id = ?", new_value, version)
    await _run(store, f"UPDATE kg_triples SET {scope_column} = ? WHERE id = ?", new_value, triple)
    if scope_column == "owner_id":
        await _run(store, "UPDATE memory_compressed_variants SET owner_id = ? WHERE memory_id = ?", new_value, mid)

    page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], None, user=ALICE)
    assert [row["id"] for row in page["records"]] == [mid]
    assert version not in {row["id"] for row in page["memory_versions"]}
    assert triple not in {row["id"] for row in page["kg_triples"]}
    assert [row["record_id"] for row in page["compression_manifest"]] == (
        [] if scope_column == "owner_id" else [mid]
    )


async def test_vault_count_and_deletion_lookup_use_the_full_owner(backend, tmp_path):  # noqa: F811
    _, store = backend
    deleted, vault, near_vault, spaced_owner_vault = (_mid() for _ in range(4))
    await _add(store, deleted)
    await _delete(store, deleted)
    await _add(store, vault, namespace="vault")
    await _add(store, near_vault, namespace="vault ")
    await _add(store, spaced_owner_vault, namespace="vault")
    await _run(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "alice ", spaced_owner_vault)

    async with store.transactional() as tx:
        memories = store.memories
        assert await memories.count_vault_memories_for_export(tx, effective_owner=None) == 2
        for current in (False, True):
            assert deleted in await memories.fetch_deletion_log_ids(tx, owner_id="alice", current=current)
            assert deleted not in await memories.fetch_deletion_log_ids(tx, owner_id="alice ", current=current)
    report = await charon.export_bundle_from_backend(store, tmp_path / "full", owner_id="alice ", mode="full")
    assert report["vault_memories_omitted"] == 1
    assert report["count"] == 0


async def test_dependent_exports_distinguish_vault_namespace_spellings(backend):  # noqa: F811
    _, store = backend
    namespace = "vault "
    mid = _mid()
    await _add(store, mid, namespace=namespace)
    triple = await _add_triple(store, mid)
    await _run(store, "UPDATE kg_triples SET namespace = ? WHERE id = ?", namespace, triple)
    scope = dict(effective_owner="alice", effective_ns=namespace, hard_limit=10)
    async with store.transactional() as tx:
        rows = await store.kg_triples.fetch_kg_triples_for_export(
            tx, memory_ids=[mid], include_unattached=False, **scope
        )
        assert [row["id"] for row in rows] == [triple]
        current = await store.memories.fetch_current_dependent_rows(
            tx, surface="kg_triples", row_ids=[triple], effective_owner="alice", effective_ns=namespace,
        )
        assert current == {triple: mid}
    await _delete(store, mid)
    async with store.transactional() as tx:
        rows = await store.memories.fetch_deletion_log_for_export(tx, **scope)
        assert [row["memory_id"] for row in rows] == [mid]


async def test_mpf_history_uses_the_snapshot_recorded_redactions(backend):  # noqa: F811
    from mnemos.api.routes.versions import _row_to_version
    from mnemos.persistence.visibility import VisibilityFilter

    _, store = backend
    mid = _mid()
    await _add(store, mid, content="live body")
    version_id = await _add_version(store, mid, 2, content="book chapter")
    metadata = {"label": "north meadow", "secret_redact_metadata": [["label"]], "secret_redact_spans": [[0, 4]]}
    await _run(
        store, "UPDATE memory_versions SET metadata = ?, verbatim_content = ? WHERE id = ?",
        json.dumps(metadata), "book chapter", version_id,
    )

    async with store.transactional() as tx:
        row = await store.memory_versions.get_memory_version(tx, mid, 2, "side", VisibilityFilter.for_history(ALICE))
    snapshot = _row_to_version(row, redact_secrets=True)
    assert snapshot.content == snapshot.verbatim_content == "[REDACTED] chapter"
    assert snapshot.metadata["label"] == "[REDACTED]"

    ordinary = await _export(store, user=ALICE)
    (version,) = [item for item in ordinary.memory_versions if item["id"] == version_id]
    assert version["content"] == version["verbatim_content"] == "[REDACTED] chapter"
    assert version["metadata"] == {"label": "[REDACTED]"}
    trusted = await _export(store, include_secrets=True)
    (original,) = [item for item in trusted.memory_versions if item["id"] == version_id]
    assert original["content"] == original["verbatim_content"] == "book chapter"
    assert original["metadata"] == metadata


async def test_reimport_of_redacted_mpf_keeps_existing_version_metadata(backend):  # noqa: F811
    from mnemos.core.secret_detection import SECRET_CLEAN_MARKER_KEY, clean_marker_fields

    _, store = backend
    mid = _mid()
    await _add(store, mid)
    version_id = await _add_version(store, mid, 1)
    marker = {SECRET_CLEAN_MARKER_KEY: clean_marker_fields(["content"])}
    commit = uuid.uuid4().hex + uuid.uuid4().hex
    await _run(
        store, "UPDATE memory_versions SET metadata = ?, commit_hash = ? WHERE id = ?",
        json.dumps(marker), commit, version_id,
    )
    redacted = await _export(store)
    (version,) = [row for row in redacted.memory_versions if row["id"] == version_id]
    assert "metadata" not in version
    assert version["commit_hash"] == commit
    redacted.memory_versions = [version]
    result = await _import(store, redacted, user=ROOT_USER, preserve_owner=True)
    assert result.sidecars_failed["memory_versions"] == 1

    full = await _export(store, include_secrets=True)
    (version,) = [row for row in full.memory_versions if row["id"] == version_id]
    assert version["metadata"] == marker
    full.memory_versions = [version]
    result = await _import(store, full, user=ROOT_USER, preserve_owner=True)
    assert not result.sidecars_failed.get("memory_versions")
    assert result.sidecars_skipped["memory_versions"] == 1


@pytest.mark.parametrize("first", ["mpf", "mif"])
async def test_urn_record_preserves_deletion_across_formats(backend, tmp_path, first):  # noqa: F811
    _, store = backend
    urn = _urn()
    envelope = _envelope([_record(urn)])
    path = tmp_path / "records.json"
    path.write_text(envelope.model_dump_json(), encoding="utf-8")
    root = tmp_path / "bundle"
    mpf_to_mif.convert(path, root)

    async def load(kind):
        if kind == "mpf":
            stats = await _import(store, envelope, user=ALICE)
            return stats.imported, stats.deleted_skipped
        report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
        return report["memories_inserted"], report.get("memories_deleted_skipped", 0)

    assert await load(first) == (1, 0)
    (stored,) = await _live(store)
    await _delete(store, stored)
    assert await load("mif" if first == "mpf" else "mpf") == (0, 1)
    assert not await _live(store)


async def test_named_urn_follows_deletion_of_the_memory_it_names(backend, tmp_path):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    await _delete(store, mid)
    root = tmp_path / "full"
    charon.export_bundle([{"id": mif.concept_urn(mid), "content": "body", "category": "facts"}], root, mode="full")
    result = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert result["memories_deleted_skipped"] == 1 and not await _live(store)


async def test_mif_holds_and_rechecks_the_mpf_urn_destination(backend, tmp_path, monkeypatch):  # noqa: F811
    _, store = backend
    urn = _urn()
    destination = concept_memory_id("alice", urn)
    root = tmp_path / "full"
    charon.export_bundle([{"id": urn, "category": "facts", "content": "body"}], root, mode="full")
    held = set()
    lock = store.memories.lock_memory_identities
    lookup = store.memories.fetch_deleted_memory_ids

    async def remember(tx, ids):
        held.update(ids)
        await lock(tx, ids)

    async def lookup_current(tx, ids, *, current=False):
        if current and destination in ids:
            return [destination]
        return await lookup(tx, ids, current=current)

    monkeypatch.setattr(store.memories, "lock_memory_identities", remember)
    monkeypatch.setattr(store.memories, "fetch_deleted_memory_ids", lookup_current)
    with pytest.raises(charon.BundleImportConflict):
        await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert {urn, destination} <= held
    assert not await _live(store)


@pytest.mark.parametrize("kind", COPIES)
async def test_shareable_deletion_covers_generated_and_recorded_copies(backend, tmp_path, kind):  # noqa: F811
    _, store = backend
    source = _mid()
    copy = _copy_id(kind, source)
    await _add(store, source)
    await _add(store, copy)
    await _delete(store, copy)
    root = tmp_path / "shareable"
    await charon.export_bundle_from_backend(store, root, mode="shareable")
    (entry,) = charon.bundle_deletion_records(root)
    assert "mnemos:id" not in entry and copy not in json.dumps(entry)
    if kind == "concept":
        # Older files carry just the public name of the deleted memory.
        _rewrite(root, charon.TOMBSTONES_SIDECAR, lambda row: row.pop("mnemos:concepts", None))
    await _wipe(store, source, copy)
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_deleted_skipped"] == 1
    assert not await _live(store)


async def test_shareable_deletion_identifies_a_sibling_copy(backend, tmp_path):  # noqa: F811
    from mnemos.domain.portability.concept_ids import fresh_concept_memory_id

    _, store = backend
    source = _mid()
    kept, removed = [fresh_concept_memory_id("alice", _urn(), (source, text)) for text in ("one", "two")]
    for mid in (kept, removed):
        await _add(store, mid)
    await _delete(store, removed)
    root = tmp_path / "siblings"
    await charon.export_bundle_from_backend(store, root, mode="shareable")
    (entry,) = charon.bundle_deletion_records(root)
    assert entry["mnemos:concepts"] == [mif.concept_urn(kept)]
    await _wipe(store, kept, removed)
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_deleted_skipped"] == 1 and not await _live(store)


@pytest.mark.parametrize("kind", COPIES)
@pytest.mark.parametrize("already_deleted", [True, False])
async def test_mpf_live_original_and_removed_copy(backend, kind, already_deleted):  # noqa: F811
    _, store = backend
    source = _mid()
    copy = _copy_id(kind, source)
    await _add(store, source)
    await _add_triple(store, source)
    await _add(store, copy)
    await _delete(store, copy)
    data = await _export(store, include_secrets=True)
    assert data.deletion_log and data.kg_triples
    await _wipe(store, source)
    if not already_deleted:
        await _wipe(store, copy)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert not result.failed, result.errors
    if already_deleted:
        assert result.deleted_skipped == 1
        assert not await _live(store)
    else:
        assert result.imported == 1 and result.sidecars_imported["kg_triples"] == 1
        assert await _live(store) == [source]
        assert await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", copy)


async def test_mpf_originals_own_deletion_is_always_applied(backend):  # noqa: F811
    _, store = backend
    source = _mid()
    copy = _copy_id("fresh", source)
    await _add(store, source)
    await _add(store, copy)
    await _delete(store, copy)
    data = await _export(store, include_secrets=True)
    data.deletion_log.append({**data.deletion_log[0], "id": str(uuid.uuid4()), "record_id": source})
    await _wipe(store, source, copy)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert result.deleted_skipped == 1 and not await _live(store)
    assert result.sidecars_imported["deletion_log"] == 2


async def test_foreign_concept_names_leave_native_names_reserved(backend, tmp_path):  # noqa: F811
    _, store = backend
    first, second = _mid(), _mid()
    for mid, urn in ((first, _urn()), (second, mif.concept_urn(first))):
        await _add(store, mid, content=mid)
        await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(_foreign(urn)), mid)
    root = tmp_path / "bundle"
    await _full_bundle(store, root)
    loaded, rows, _ = charon.read_bundle(root)
    charon.check_native_mapping(loaded, rows)
    assert len(loaded) == 2
    await _wipe(store, first, second)
    report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert report["memories_inserted"] == 2 and set(await _live(store)) == {first, second}


async def test_vault_source_in_historical_rollback_entry(backend, tmp_path):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    await _delete(store, mid)
    root = tmp_path / "bundle"
    await _full_bundle(store, root)
    await _wipe(store, mid)

    def legacy(entry):
        entry.update(source=[json.dumps(rollback_source("r", True))], requestedBy="author", reason="note")

    _rewrite(root, charon.TOMBSTONES_SIDECAR, legacy)
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["deletion_record_text_withheld"] == 1
    assert not (await _export(store)).deletion_log
    (deletion,) = (await _export(store, include_secrets=True)).deletion_log
    assert deletion.get("reason") is None and deletion["deleted_by"] != "author"
    assert VAULT_DELETION_SOURCE in deletion["metadata"]["_mnemos_source"]


@pytest.mark.parametrize("older_main", [False, True])
@pytest.mark.parametrize("kind", ["mpf", "mif", "mif-filter-on-restore"])
async def test_filtered_main_restores_live_body_and_side_branch(backend, tmp_path, older_main, kind):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid, content="earlier" if older_main else "current")
    if older_main:
        await _update(store, mid, "current")
    side = await _add_version(store, mid, 1)
    await _set_head(store, mid, side, "side")
    await _run(
        store,
        "UPDATE memory_versions SET namespace = ? WHERE memory_id = ? AND branch = ? AND version_num = ?",
        "vault", mid, "main", 2 if older_main else 1,
    )
    if kind == "mpf":
        data = await _export(store)
        assert any(row.get("main_head_omitted") for row in data.memory_versions)
        await _wipe(store, mid)
        result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
        assert result.imported == 1 and not result.failed
    else:
        root = tmp_path / "full"
        include = kind == "mif-filter-on-restore"
        await _full_bundle(store, root, include_vault=include, redact_vault=not include)
        await _wipe(store, mid)
        result = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
        assert result["memories_inserted"] == 1
    assert await _head(store, mid, "side") == side
    async with store.transactional() as tx:
        (check,) = await store.memories.fetch_memory_head_checks(tx, [mid])
        assert check["head_content"] == check["memory_content"] == "current"


@pytest.mark.parametrize("kind", ["mpf", "mif"])
async def test_deleted_external_version_is_distinct_from_absent(backend, tmp_path, kind):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    parent = await _add_version(store, mid, 1)
    child = await _add_version(store, mid, 2)
    await _run(store, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", parent)
    async with store.transactional() as tx:
        states = await store.memory_versions.fetch_version_parent_states(tx, [parent, child, str(uuid.uuid4())])
    assert states == {parent: None, child: mid}

    def refer(row):
        if str(row.get("id")) == child:
            row["parent_version_id"] = parent
            row["omitted_parents"] = [parent]

    if kind == "mpf":
        data = await _export(store, include_secrets=True)
        for row in data.memory_versions:
            refer(row)
    else:
        root = tmp_path / "full"
        await _full_bundle(store, root)
        _rewrite(root, charon.MEMORY_VERSIONS_SIDECAR, refer)
    await _run(store, "DELETE FROM memory_versions WHERE id = ?", child)
    if kind == "mpf":
        result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
        assert result.sidecars_failed["memory_versions"] >= 1
    else:
        report = await charon.import_bundle_to_backend(store, root, **RESTORE)
        assert report["memory_versions_conflicting"] >= 1
    assert not await _all(store, "SELECT id FROM memory_versions WHERE id = ?", child)


async def test_restore_of_consolidation_is_transactional(backend):  # noqa: F811
    _, store = backend
    source, target = _mid(), _mid()
    row = _record(source, consolidated_into=target, memory_tags=["topic"])
    with pytest.raises(HTTPException) as error:
        await _import(store, _envelope([row]), user=ROOT_USER, preserve_owner=True)
    assert error.value.status_code == 422 and "consolidation target" in error.value.detail
    assert not await _live(store)
    result = await _import(store, _envelope([row, _record(target)]), user=ROOT_USER, preserve_owner=True)
    assert result.imported == 2
    (held,) = await _all(store, "SELECT consolidated_into FROM memories WHERE id = ?", source)
    assert held["consolidated_into"] == target


async def test_ordinary_mif_starts_without_internal_lineage(backend, tmp_path):  # noqa: F811
    _, store = backend
    root = tmp_path / "full"
    charon.export_bundle(
        [{"id": _mid(), "category": "facts", "content": "body", "source_memory_ids": ["source"]}],
        root, mode="full",
    )
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_inserted"] == 1
    (row,) = await _all(store, "SELECT source_memories FROM memories")
    assert not row["source_memories"] or row["source_memories"] == "[]"


async def test_live_marker_round_trip(backend, tmp_path):  # noqa: F811
    _, store = backend
    mid = _mid()
    body = f"ARCHIVED:{mid}"
    await _add(store, mid, content=body)
    (record,) = (await _export(store)).records
    assert record.payload["archive_state"] == "live"
    root = tmp_path / "full"
    assert not (await _full_bundle(store, root)).get("archives_missing")
    await _wipe(store, mid)
    await charon.import_bundle_to_backend(store, root, **ORDINARY)
    (new_id,) = await _live(store)
    assert (await _memory(store, new_id))["content"] == body


@pytest.mark.parametrize("case", ["unnamed", "conversion", "packed"])
async def test_vector_without_text_requires_explicit_omission(backend, tmp_path, case, monkeypatch):  # noqa: F811
    from mnemos.portability.container import pack_container

    _, store = backend
    mid = _mid()
    await _add(store, mid, content="   ")
    root = tmp_path / "bundle"
    manifest = await _full_bundle(store, root, include_history=False)
    assert mid in manifest["sidecar_only"]
    await _wipe(store, mid)
    vector = ["unknown"] if case == "conversion" else [1.0, 0.0, 0.0]
    _rewrite(root, charon.MEMORIES_SIDECAR, lambda row: row.update(embedding=vector))
    if case == "packed":
        target = tmp_path / "bundle.corpus.json"
        pack_container(root, target)
        root = target

        async def declined(*args):
            return False

        monkeypatch.setattr(charon, "_vector_fits", lambda *args: True)
        monkeypatch.setattr(charon, "admit_vector", declined)
    with pytest.raises(ValueError, match="discard_unreproducible"):
        await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert not await _live(store)
    report = await charon.import_bundle_to_backend(store, root, **RESTORE, discard_unreproducible=True)
    assert report["embeddings_left_out"] == report["unreproducible_embeddings_left_out"] == 1
    assert await _live(store) == [mid]


@pytest.mark.parametrize("kind", ["mpf", "mif"])
async def test_trusted_restore_keeps_explicit_empty_verbatim_text(backend, tmp_path, kind):  # noqa: F811
    arm, store = backend
    mid = _mid()
    if kind == "mpf":
        data = _envelope([_record(mid, verbatim_content="")])
        result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
        assert result.imported == 1
    else:
        await _add(store, mid)
        root = tmp_path / "full"
        await _full_bundle(store, root, include_history=False)
        _rewrite(root, charon.MEMORIES_SIDECAR, lambda row: row.update(verbatim_content=""))
        await _wipe(store, mid)
        result = await charon.import_bundle_to_backend(store, root, **RESTORE)
        assert result["memories_inserted"] == 1
    stored = await _memory(store, mid)
    assert stored["content"] == "plain text"
    assert stored["verbatim_content"] in (("", None) if arm == "oracle" else ("",))


async def test_full_replica_restore_keeps_freshness(federation_backend, tmp_path):  # noqa: F811
    from mnemos.persistence.worker_lifecycle import transaction_dialect

    store = federation_backend
    mid = _mid()
    await _add(store, mid, content="current")
    revision = datetime(2026, 12, 2, 0, 0, 0, 500001, tzinfo=timezone.utc)
    async with store.transactional() as tx:
        await store.memories.restore_memory_state(
            tx, mid, {"federation_source": "peer", "federation_remote_updated": revision.isoformat()}
        )
    root = tmp_path / "full"
    await _full_bundle(store, root)
    await _wipe(store, mid)
    await charon.import_bundle_to_backend(store, root, **RESTORE)
    earlier = revision.replace(microsecond=500000)
    async with store.transactional() as tx:
        marker = await store.federation.fetch_federated_memory_marker(tx, mid)
        assert _same_instant(marker["federation_remote_updated"], revision)
        assert not await store.federation.update_federated_memory_if_newer(
            tx, local_id=mid, peer_name="peer", content="older", category="facts", subcategory=None, metadata_json="{}",
            verbatim_content="older", quality_rating=75, namespace="work",
            remote_updated=earlier.isoformat() if transaction_dialect(tx) == "sqlite" else earlier,
        )
    assert (await _memory(store, mid))["content"] == "current"


@pytest.mark.parametrize("kind", ["mpf", "mif", "mif-restore"])
async def test_live_original_does_not_replace_a_deleted_copy(backend, tmp_path, kind):  # noqa: F811
    _, store = backend
    original = _mid()
    await _add(store, original)
    result = await _import(store, _envelope([_record(original)]), user=ALICE)
    assert result.imported == 1
    (copy,) = set(await _live(store)) - {original}
    await _delete(store, copy)
    if kind == "mpf":
        stats = await _import(store, _envelope([_record(original, "revised")]), user=ALICE)
        assert (stats.imported, stats.deleted_skipped) == (0, 1)
    else:
        root = tmp_path / "full"
        charon.export_bundle(
            [{"id": original, "owner_id": "alice", "category": "facts", "content": "revised"}], root, mode="full"
        )
        options = RESTORE if kind == "mif-restore" else ORDINARY
        result = await charon.import_bundle_to_backend(store, root, preserve_ids=False, **options)
        assert result["memories_deleted_skipped"] == 1
    assert await _live(store) == [original]


async def test_deletion_record_restore_respects_the_grace_period(backend):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    await _run(store, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", mid)
    deletion = {"record_id": mid, "deleted_at": "2026-12-01T12:34:56Z", "reason": "old entry"}
    data = _envelope([], deletion_log=[deletion])
    data.source_system = "mnemos"
    data.mpf_version = "0.2.0"
    stats = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_skipped == {"deletion_log": 1}
    assert any(mid in error for error in stats.errors)
    assert await _all(store, "SELECT id FROM deletion_log WHERE memory_id = ?", mid) == []
    assert await _all(store, "SELECT id FROM memories WHERE id = ? AND deleted_at IS NOT NULL", mid)


async def test_legacy_unscoped_deletion_applies_to_both_concept_importers(backend, tmp_path):  # noqa: F811
    _, store = backend
    native = _mid()
    deletion = {"record_id": native, "deleted_at": "2026-12-01T12:34:56Z", "reason": "old entry"}
    data = _envelope([], deletion_log=[deletion])
    data.source_system = "mnemos"
    data.mpf_version = "0.2.0"
    stats = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported["deletion_log"] == 1
    assert not (await _export(store, user=ALICE)).deletion_log
    stats = await _import(store, _envelope([_record(mif.concept_urn(native))]), user=ALICE)
    assert stats.deleted_skipped == 1
    root = tmp_path / "concepts"
    charon.export_bundle([{"id": native, "category": "facts", "content": "text"}], root, mode="shareable")
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_deleted_skipped"] == 1
    assert not await _live(store)


@pytest.mark.parametrize("invalid", [{"created": "invalid"}, {"group_id": 4}])
async def test_copy_deletion_and_original_restore_retry_together(backend, invalid):  # noqa: F811
    _, store = backend
    native = _mid()
    copy = _copy_id("record", native)
    deletion = {"record_id": copy, "deleted_at": "2026-12-01T12:34:56Z"}
    data = _envelope([_record(native, owner_id="alice")], deletion_log=[deletion])
    failed = data.model_copy(deep=True)
    failed.records[0].payload.update(invalid)
    with pytest.raises(HTTPException, match="deletion log"):
        await _import(store, failed, user=ROOT_USER, preserve_owner=True)
    assert not await _all(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", copy)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert result.imported == result.sidecars_imported["deletion_log"] == 1
    assert await _live(store) == [native]


@pytest.mark.parametrize("kind", ["mpf", "mif"])
async def test_lineage_restore_with_no_local_run(backend, tmp_path, kind):  # noqa: F811
    _, store = backend
    source, summary, run = _mid(), _mid(), str(uuid.uuid4())
    await _add(store, source)
    await _add(store, summary)
    await _run(store, "INSERT INTO morpheus_runs (id, status, phase) VALUES (?, 'success', 'original')", run)
    async with store.transactional() as tx:
        for mid in (source, summary):
            await store.memories.restore_memory_lineage(
                tx, mid, provenance="morpheus_local" if mid == summary else None,
                morpheus_run_id=run, source_memory_ids=[source] if mid == summary else None, federation_source=None,
            )
    assert (await _all(store, "SELECT phase FROM morpheus_runs WHERE id = ?", run))[0]["phase"] == "original"
    if kind == "mpf":
        data = await _export(store, include_secrets=True)
    else:
        await _full_bundle(store, tmp_path / "bundle")
    await _wipe(store, summary, source)
    assert await _run(store, "DELETE FROM morpheus_runs WHERE id = ?", run) == 1
    if kind == "mpf":
        result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
        assert result.imported == 2
    else:
        report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", **RESTORE)
        assert report["memories_inserted"] == 2
    async with store.transactional() as tx:
        states = await store.memories.fetch_restore_state(tx, [source, summary])
    assert states[source]["derivation"]["morpheus_run_id"] == run
    assert states[summary]["derivation"] == {
        "morpheus_run_id": run, "provenance": "morpheus_local", "source_memory_ids": [source],
    }
    (parent,) = await _all(store, "SELECT phase, status FROM morpheus_runs WHERE id = ?", run)
    assert (parent["phase"], parent["status"]) == ("restored", "success")
    await _wipe(store, summary, source)
    await _run(store, "DELETE FROM morpheus_runs WHERE id = ?", run)


async def test_native_mpf_to_full_mif_restores_literal_main(backend, tmp_path):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    metadata = {"secret_field_classifiers": {"content": 1}, "label": "first"}
    for table, key in (("memories", "id"), ("memory_versions", "memory_id")):
        await _run(
            store, f"UPDATE {table} SET verbatim_content = NULL, metadata = ? WHERE {key} = ?",
            json.dumps(metadata), mid,
        )
    data = await _export(store, include_secrets=True)
    assert "verbatim_content" not in data.records[0].payload
    await _wipe(store, mid)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert result.imported == 1
    await _full_bundle(store, tmp_path / "again")
    await _wipe(store, mid)
    await charon.import_bundle_to_backend(store, tmp_path / "again", **RESTORE)
    live = await _memory(store, mid)
    assert live["verbatim_content"] is None
    assert charon.bundle_state.json_dict(live["metadata"]) == metadata
    async with store.transactional() as tx:
        head = await store.memory_branches.lock_memory_branch_head(tx, memory_id=mid, name="main")
        assert await charon._head_matches_memory(store, tx, mid, head)


@pytest.mark.parametrize("change", [{"verbatim_content": "different"}, {"metadata": {"label": "different"}}])
async def test_native_mpf_requires_matching_versioned_fields(backend, change):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    data = await _export(store, include_secrets=True)
    data.records[0].payload.update(change)
    await _wipe(store, mid)
    with pytest.raises(HTTPException, match="diverges"):
        await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert not await _live(store)


async def _consolidate_pair(store, *, legacy_member=False, namespace="work"):
    canonical, member = _mid(), _mid()
    await _add(store, canonical, content="canonical memory")
    await _add(store, member, content="member memory")
    await _run(store, "UPDATE memories SET recall_count = 10 WHERE id = ?", canonical)
    first = await _head(store, member)
    if legacy_member:
        await _run(store, "DELETE FROM memory_branches WHERE memory_id = ?", member)
        await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", member)
    async with store.transactional() as tx:
        run = await store.morpheus.begin_run(
            tx, triggered_by="api", window_hours=24, cluster_min_size=2, namespace=namespace,
            config={"clusters": [{"member_memory_ids": [canonical, member]}]},
        )
        result = await store.morpheus.phase_consolidate(tx, run_id=run, consolidated_permission_mode=400)
        assert result.memories_consolidated == 1
    return canonical, member, run, first


async def test_category_selection_scopes_consolidation_across_export_pages(backend):  # noqa: F811
    from mnemos.domain.portability.export import export_memories

    _, store = backend
    target, member, _, _ = await _consolidate_pair(store)
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, target, visibility=ROOT, fields={"category": "notes"})
        options = {
            "user": ROOT_USER, "include_secrets": True, "include_sidecars": True, "mpf_version": "0.2",
            "limit": 1, "owner_id": None, "namespace": None,
        }
        filtered = await export_memories(store, tx, category="facts", offset=0, **options)
        assert [record.id for record in filtered.records] == [member]
        assert filtered.records[0].payload["consolidation_omitted"] is True
        assert "consolidated_into" not in filtered.records[0].payload
        assert "consolidated_at" not in filtered.records[0].payload

        await store.memories.update_memory(tx, target, visibility=ROOT, fields={"category": "facts"})
        pages = [await export_memories(store, tx, category="facts", offset=i, **options) for i in range(2)]
        member_page = next(page for page in pages if page.records[0].id == member)
        assert member_page.records[0].payload["consolidated_into"] == target
        assert "consolidation_omitted" not in member_page.records[0].payload
    # The consolidated member still references its target.
    await _wipe(store, member, target)
    restored = await _import(store, filtered, user=ROOT_USER, preserve_owner=True)
    assert restored.imported == 1 and not restored.failed and not restored.sidecars_failed, restored.errors
    assert await _live(store) == [member]
    async with store.transactional() as tx:
        state = await store.memories.fetch_restore_state(tx, [member])
    assert (state.get(member) or {}).get("consolidated_into") is None


async def test_morpheus_member_history_follows_consolidation_and_rollback(backend):  # noqa: F811
    _, store = backend
    _, member, run, first = await _consolidate_pair(store)
    consolidated = await _head(store, member)
    assert consolidated != first
    async with store.transactional() as tx:
        assert await charon._head_matches_memory(store, tx, member, consolidated)
        await store.morpheus.phase_consolidate(tx, run_id=run, consolidated_permission_mode=400)
        assert str(await store.memory_branches.lock_memory_branch_head(tx, memory_id=member, name="main")) == consolidated
        await store.morpheus.finish_run(tx, run)
        await store.morpheus.rollback_run(tx, run, requested_by="root")
        restored = await store.memory_branches.lock_memory_branch_head(tx, memory_id=member, name="main")
        assert str(restored) != consolidated
        assert await charon._head_matches_memory(store, tx, member, restored)
        live = await store.memories.fetch_memory_by_id(tx, member)
        assert live["permission_mode"] == 600
        assert "pre_consolidate_permission_mode" not in charon.bundle_state.json_dict(live["metadata"])


@pytest.mark.parametrize(
    ("action", "namespace"), [("consolidate", "work"), ("consolidate", None), ("rollback", "work")]
)
async def test_first_morpheus_edit_records_both_images(backend, action, namespace):  # noqa: F811
    _, store = backend
    canonical, member, run, _ = await _consolidate_pair(
        store, legacy_member=action == "consolidate", namespace=namespace,
    )
    try:
        if action == "rollback":
            await _run(store, "DELETE FROM memory_branches WHERE memory_id = ?", member)
            await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", member)
            async with store.transactional() as tx:
                await store.morpheus.finish_run(tx, run)
                await store.morpheus.rollback_run(tx, run, requested_by="root")
        initial, edited = await _all(
            store, "SELECT id, version_num, permission_mode, metadata, parent_version_id "
            "FROM memory_versions WHERE memory_id = ? AND branch = 'main' ORDER BY version_num", member,
        )
        consolidated, original = (edited, initial) if action == "consolidate" else (initial, edited)
        assert [initial["version_num"], edited["version_num"]] == [1, 2]
        assert initial["parent_version_id"] is None
        assert str(edited["parent_version_id"]) == str(initial["id"])
        assert consolidated["permission_mode"] == 400 and original["permission_mode"] == 600
        key = "pre_consolidate_permission_mode"
        assert charon.bundle_state.json_dict(consolidated["metadata"])[key] == 600
        assert key not in charon.bundle_state.json_dict(original["metadata"])
        async with store.transactional() as tx:
            assert await charon._head_matches_memory(store, tx, member, str(edited["id"]))
    finally:
        await _wipe(store, member, canonical)


@pytest.mark.parametrize("legacy_member", [False, True])
async def test_replica_consolidation_records_the_live_main_head(backend, legacy_member):  # noqa: F811
    _, store = backend
    peer = "peer-" + uuid.uuid4().hex[:10]
    canonical, member = f"fed:{peer}:canonical", f"fed:{peer}:member"
    for mid in (canonical, member):
        await _add(store, mid, content=mid)
        await _run(store, "UPDATE memories SET federation_source = ? WHERE id = ?", peer, mid)
    first = await _head(store, member)
    if legacy_member:
        await _run(store, "DELETE FROM memory_branches WHERE memory_id = ?", member)
        await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", member)
    async with store.transactional() as tx:
        assert await store.federation.apply_consolidation_tombstone(
            tx, local_id=member, local_canonical_id=canonical, consolidated_at=None,
            remote_id="member", canonical_remote_id="canonical", peer_name=peer,
        )
        head = await store.memory_branches.lock_memory_branch_head(tx, memory_id=member, name="main")
        assert str(head) != first and await charon._head_matches_memory(store, tx, member, head)
    rows = await _all(
        store, "SELECT permission_mode FROM memory_versions WHERE memory_id = ? ORDER BY version_num", member,
    )
    assert [row["permission_mode"] for row in rows] == [600, 400]


@pytest.mark.parametrize("kind", ["scoped-mpf", "full-mpf", "scoped-mif", "full-mif"])
async def test_legacy_consolidated_member_restores_with_its_live_state(backend, tmp_path, kind):  # noqa: F811
    _, store = backend
    canonical, member, _, first = await _consolidate_pair(store)
    await _set_head(store, member, first)
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ? AND version_num > 1", member)

    if kind.endswith("mpf"):
        data = await _export(store, **({"user": ALICE} if kind == "scoped-mpf" else {"include_secrets": True}))
        versions = data.memory_versions
        key = "record_id"
    else:
        bundle = tmp_path / "bundle"
        await _full_bundle(store, bundle, **({"owner_id": "alice", "namespace": "work"} if kind == "scoped-mif" else {}))
        versions = [
            json.loads(line) for line in
            (bundle / charon.SIDECAR_DIR / charon.MEMORY_VERSIONS_SIDECAR).read_text(encoding="utf-8").splitlines()
        ]
        key = "memory_id"
    (retained,) = [entry for entry in versions if entry[key] == member]
    assert retained["permission_mode"] == 600 and retained["main_head_omitted"] is True

    await _wipe(store, member, canonical)
    if kind.endswith("mpf"):
        assert (await _import(store, data, user=ROOT_USER, preserve_owner=True)).imported == 2
    else:
        assert (await charon.import_bundle_to_backend(store, bundle, **RESTORE))["memories_inserted"] == 2
    async with store.transactional() as tx:
        live = await store.memories.fetch_memory_by_id(tx, member)
        assert live["permission_mode"] == 400
        assert charon.bundle_state.json_dict(live["metadata"])["pre_consolidate_permission_mode"] == 600
        head = await store.memory_branches.lock_memory_branch_head(tx, memory_id=member, name="main")
        assert str(head) != first and await charon._head_matches_memory(store, tx, member, head)


@pytest.mark.parametrize("change", ["history-cut", "body", "citations"])
async def test_repeat_mif_restore_keeps_the_restored_main_segment(federation_backend, tmp_path, change):  # noqa: F811
    store = federation_backend
    mid = _mid()
    original_body = "original concept body"
    await _add(store, mid, content=original_body)
    (version,) = await _all(store, "SELECT id FROM memory_versions WHERE memory_id = ? AND branch = 'main'", mid)
    retained_head = str(version["id"])
    await _set_head(store, mid, retained_head)
    await _run(
        store, "UPDATE memory_versions SET permission_mode = ?, verbatim_content = ? WHERE id = ?",
        644 if change == "history-cut" else 600, original_body, retained_head,
    )
    bundle = tmp_path / "bundle"
    manifest = await _full_bundle(store, bundle)
    versions_path = bundle / manifest["sidecars"]["memory_versions"]["path"]
    (retained,) = [json.loads(line) for line in versions_path.read_text(encoding="utf-8").splitlines()]
    assert (retained.get("main_head_omitted") is True) == (change == "history-cut")

    expected_body = original_body
    if change in {"body", "citations"}:
        saved_manifest = json.loads((bundle / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
        (entry,) = saved_manifest["concepts"]
        path = bundle / entry["path"]
        concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
        if change == "body":
            expected_body = "edited concept body"
            concept["content"] = expected_body
        else:
            concept["citations"] = [
                {
                    "@type": "Citation",
                    "title": "Field notes",
                    "citationType": "article",
                    "citationRole": "supports",
                    "url": "https://example.org/notes",
                }
            ]
        path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")

    if change == "body":
        await _update(store, mid, expected_body)
        local_head = await _head(store, mid)
        assert local_head is not None and local_head != retained_head
        existing = await charon.import_bundle_to_backend(store, bundle, **RESTORE)
        assert existing["memories_skipped"] == 1 and existing["memory_versions_inserted"] == 0
        assert "memory_versions_conflicting" not in existing
        assert "memory_branches_conflicting" not in existing
        assert await _head(store, mid) == local_head

    await _wipe(store, mid)

    first = await charon.import_bundle_to_backend(store, bundle, **RESTORE)
    assert first["memories_inserted"] == 1
    restored_head = await _head(store, mid)
    assert restored_head is not None and restored_head != retained_head
    async with store.transactional() as tx:
        snapshot = await store.memory_versions.fetch_memory_version_by_id(tx, restored_head)
        assert snapshot["content"] == expected_body and snapshot["parent_version_id"] is None
        assert await charon._head_matches_memory(store, tx, mid, restored_head)
        if change == "citations":
            assert charon.bundle_state.json_dict(snapshot["metadata"])["citations"][0]["title"] == "Field notes"

    again = await charon.import_bundle_to_backend(store, bundle, **RESTORE)
    assert again["memories_inserted"] == 0 and again["memories_skipped"] == 1
    assert again["memory_versions_inserted"] == 0
    assert "memories_conflicting" not in again
    assert "memory_versions_conflicting" not in again
    assert "memory_branches_conflicting" not in again
    assert await _head(store, mid) == restored_head


@pytest.mark.parametrize("event", ["update", "compress"])
async def test_native_mpf_restores_historical_metadata_and_event(backend, event):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("SQLite fixture uses both native event types")
    mid = _mid()
    await _add(store, mid)
    customer = {"_mnemos_change_type": "delete"}
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, mid, visibility=ROOT, fields={"metadata": json.dumps(customer)})
        await store.memories.update_memory(tx, mid, visibility=ROOT, fields={"metadata": "{}"})
    await _run(store, "UPDATE memory_versions SET change_type = ? WHERE memory_id = ? AND version_num = 2", event, mid)
    data = await _export(store, include_secrets=True)
    await _wipe(store, mid)
    assert (await _import(store, data, user=ROOT_USER, preserve_owner=True)).imported == 1
    (prior,) = await _all(
        store, "SELECT metadata, change_type FROM memory_versions WHERE memory_id = ? AND version_num = 2", mid,
    )
    assert prior["change_type"] == event
    assert charon.bundle_state.json_dict(prior["metadata"]) == customer


@pytest.mark.parametrize("category", ["", None])
async def test_native_mpf_restores_literal_category(backend, category):  # noqa: F811
    arm, store = backend
    if (category is None and arm not in {"oracle", "db2"}) or (category == "" and arm != "sqlite"):
        pytest.skip("The fixture uses the destination's literal category representation")
    mid = _mid()
    await _add(store, mid)
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, mid, visibility=ROOT, fields={"category": category})
    data = await _export(store, include_secrets=True)
    await _wipe(store, mid)
    assert (await _import(store, data, user=ROOT_USER, preserve_owner=True)).imported == 1
    async with store.transactional() as tx:
        head = await store.memory_branches.lock_memory_branch_head(tx, memory_id=mid, name="main")
        assert (await store.memories.fetch_memory_by_id(tx, mid))["category"] == category
        assert await charon._head_matches_memory(store, tx, mid, head)


@pytest.mark.parametrize("category", ["", None])
async def test_full_mif_restores_literal_category(backend, tmp_path, monkeypatch, category):  # noqa: F811
    from mnemos import audit
    from mnemos.core import config
    from mnemos.tools.styx.source import _require_restorable

    arm, store = backend
    if (category is None and arm not in {"oracle", "db2"}) or (category == "" and arm == "oracle"):
        pytest.skip("The fixture requires a destination that stores the category as supplied")
    mid = _mid()
    await _add(store, mid)
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, mid, visibility=ROOT, fields={"category": category})
        stored_category = (await store.memories.fetch_memory_by_id(tx, mid))["category"]
    head = await _head(store, mid)
    bundle = tmp_path / "literal-category"
    _require_restorable(await _full_bundle(store, bundle))
    await _wipe(store, mid)

    written = {}

    async def audit_entry(*args, **kwargs):
        written[kwargs["memory_id_str"]] = kwargs["category"]

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", uuid.uuid4().hex)
    monkeypatch.setattr(config, "_settings", None)
    monkeypatch.setattr(audit, "write_audit_entry", audit_entry)
    assert (await charon.import_bundle_to_backend(store, bundle, **RESTORE))["memories_inserted"] == 1
    async with store.transactional() as tx:
        assert (await store.memories.fetch_memory_by_id(tx, mid))["category"] == stored_category
        assert await charon._head_matches_memory(store, tx, mid, head)
    assert await _head(store, mid) == head
    assert written[mid] == (stored_category if stored_category is not None else "")


@pytest.mark.parametrize("edited", [False, True])
async def test_full_mif_defaults_null_category_on_required_destination(backend, tmp_path, edited):  # noqa: F811
    _, store = backend
    if store.memories.supports_null_category:
        pytest.skip("The fixture requires a destination with a required live category")
    mid = _mid()
    await _add(store, mid)
    await _update(store, mid, "latest body")
    head = await _head(store, mid)
    bundle = tmp_path / "null-category"
    manifest = await _full_bundle(store, bundle)
    saved_manifest = json.loads((bundle / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
    (entry,) = saved_manifest["concepts"]
    path = bundle / entry["path"]
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    concept["properties"].pop("mnemos:category")
    if edited:
        concept["content"] = "revised body"
    path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    for key in ("memories", "memory_versions"):
        sidecar = manifest["sidecars"][key]["path"].split("/")[-1]
        _rewrite(bundle, sidecar, lambda row: row.update(category=None))
    await _wipe(store, mid)
    assert (await charon.import_bundle_to_backend(store, bundle, **RESTORE))["memories_inserted"] == 1
    restored_head = await _head(store, mid)
    async with store.transactional() as tx:
        assert (await store.memories.fetch_memory_by_id(tx, mid))["category"] == "facts"
        assert await charon._head_matches_memory(store, tx, mid, restored_head)
    assert (restored_head != head) == edited


async def test_native_mpf_defaults_missing_category_when_required(backend):  # noqa: F811
    arm, store = backend
    if arm in {"oracle", "db2"}:
        pytest.skip("The live memory category is nullable on this destination")
    mid = _mid()
    await _add(store, mid)
    await _update(store, mid, "latest body")
    data = await _export(store, include_secrets=True)
    data.records[0].payload.pop("category")
    for version in data.memory_versions:
        version.pop("category")
    await _wipe(store, mid)
    assert (await _import(store, data, user=ROOT_USER, preserve_owner=True)).imported == 1
    async with store.transactional() as tx:
        head = await store.memory_branches.lock_memory_branch_head(tx, memory_id=mid, name="main")
        assert (await store.memories.fetch_memory_by_id(tx, mid))["category"] == "imported"
        assert await charon._head_matches_memory(store, tx, mid, head)


async def test_ordinary_full_bundle_starts_without_native_replacement(backend, tmp_path):  # noqa: F811
    _, store = backend
    first, second = _mid(), _mid()
    for mid in (first, second):
        await _add(store, mid)
    await _run(
        store, "UPDATE memories SET consolidated_into = ?, metadata = ? WHERE id = ?",
        second, json.dumps({"supersession": {"by": second, "reason": "old state"}}), first,
    )
    root = tmp_path / "full"
    await _full_bundle(store, root)
    await _wipe(store, first, second)
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_inserted"] == 2
    for row in await _all(store, "SELECT consolidated_into, consolidated_at, metadata FROM memories"):
        assert row["consolidated_into"] is row["consolidated_at"] is None
        assert "supersession" not in charon.bundle_state.json_dict(row["metadata"])


async def test_duplicate_checks_effective_ownership_before_attaching_graph_rows(backend, tmp_path):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    await _add_triple(store, mid)
    root = tmp_path / "bundle"
    await _full_bundle(store, root, include_history=False)
    await _run(store, "DELETE FROM kg_triples WHERE memory_id = ?", mid)
    (path,) = [path for path in root.rglob("*.md") if path.parent != root]
    concept = mif.markdown_to_concept(path.read_text())
    for key in ("owner_id", "permission_mode"):
        concept["properties"].pop(f"mnemos:{key}", None)
        _rewrite(root, charon.MEMORIES_SIDECAR, lambda row: row.pop(key, None))
    path.write_text(mif.concept_to_markdown(concept))
    report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert report["memories_conflicting"] == 1 and not report["kg_triples_inserted"]
    assert not await _all(store, "SELECT id FROM kg_triples WHERE memory_id = ?", mid)


async def test_scoped_history_checks_only_main(backend, monkeypatch):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    await _update(store, mid, "current")

    async def unrelated_branches(*args, **kwargs):
        pytest.fail("a scoped export only needs the main head")

    monkeypatch.setattr(store.memory_branches, "fetch_memory_branch_heads", unrelated_branches)
    data = await _export(store, user=ALICE)
    assert data.memory_versions and not any(row.get("main_head_omitted") for row in data.memory_versions)
    first = next(row for row in data.memory_versions if row["version_num"] == 1)
    async with store.transactional() as tx:
        assert await store.memory_branches.omitted_main_heads(tx, {mid: first["id"]}) == {mid}


async def test_mpf_completes_main_after_an_unnumbered_head(backend):  # noqa: F811
    arm, store = backend
    if arm not in {"oracle", "db2"}:
        pytest.skip("Legacy history with nullable version numbers")
    mid = _mid()
    await _add(store, mid, content="earlier")
    await _update(store, mid, "current")
    assert await _run(
        store, "UPDATE memory_versions SET version_num = NULL "
        "WHERE memory_id = ? AND branch = 'main' AND version_num = 2", mid,
    ) == 1
    data = await _export(store, include_secrets=True)
    (first,) = data.memory_versions
    assert first["version_num"] == 1 and first["main_head_omitted"]
    await _wipe(store, mid)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert result.imported == 1 and not result.sidecars_failed
    async with store.transactional() as tx:
        (check,) = await store.memories.fetch_memory_head_checks(tx, [mid])
        assert check["head_content"] == check["memory_content"] == "current"


@pytest.mark.parametrize("change", ["remove", "advance"])
async def test_resumed_main_is_completed_from_current_memory(backend, change):  # noqa: F811
    from mnemos.domain.portability import snapshots

    _, store = backend
    mid = _mid()
    await _add(store, mid, content="first")
    await _update(store, mid, "second")
    opened = await snapshots.open_export_snapshot(
        store, user=ROOT_USER, include_sidecars=True, include_secrets=True, mpf_version="0.3"
    )
    if change == "remove":
        assert await _run(
            store, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP "
            "WHERE memory_id = ? AND branch = 'main' AND version_num = 2", mid,
        ) == 1
    else:
        await _update(store, mid, "third")
    page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ROOT_USER)
    versions = page["memory_versions"]
    assert len(versions) == (1 if change == "remove" else 2)
    assert all(row["main_head_omitted"] for row in versions)
    data = _envelope(page["records"], memory_versions=versions)
    data.source_system = "mnemos"
    data.mpf_version = "0.2.0"
    await _wipe(store, mid)
    result = await _import(store, data, user=ROOT_USER, preserve_owner=True)
    assert result.imported == 1 and not result.sidecars_failed
    assert (await _memory(store, mid))["content"] == ("second" if change == "remove" else "third")


@pytest.mark.parametrize("history", [True, False])
@pytest.mark.parametrize("record_version", [True, False])
async def test_later_snapshot_page_checks_the_original_main_head(backend, history, record_version):  # noqa: F811
    from mnemos.domain.portability import snapshots

    _, store = backend
    ids = {_mid(), _mid()}
    for mid in ids:
        await _add(store, mid)
    opened = await snapshots.open_export_snapshot(
        store, user=ROOT_USER, include_sidecars=history, include_secrets=True, mpf_version="0.3"
    )
    first = await snapshots.fetch_snapshot_page(
        store, opened["snapshot_id"], opened["cursor"], user=ROOT_USER, limit=1
    )
    (remaining,) = ids - {first["records"][0]["id"]}
    cursor = first["next_cursor"]
    unchanged = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], cursor, user=ROOT_USER)
    assert unchanged["records"][0]["id"] == remaining
    async with store.transactional() as tx:
        if not record_version:
            await store.memories.set_suppress_version_snapshot(tx)
        await store.memories.update_memory(tx, remaining, visibility=ROOT, fields={"content": "later revision"})
    if history:
        with pytest.raises(HTTPException, match="Reopen") as exc:
            await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], cursor, user=ROOT_USER)
        assert exc.value.status_code == 409
    else:
        page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], cursor, user=ROOT_USER)
        assert page["records"][0]["payload"]["content"] == "later revision"


@pytest.mark.parametrize("secrets", [False, True])
async def test_resumed_literal_archive_marker_matches_export(backend, secrets):  # noqa: F811
    from mnemos.domain.portability import snapshots

    _, store = backend
    mid = _mid()
    await _add(store, mid, content=f"ARCHIVED:{mid}")
    await _add_triple(store, mid)
    data = await _export(store, include_secrets=secrets)
    opened = await snapshots.open_export_snapshot(
        store, user=ROOT_USER, include_sidecars=True, include_secrets=secrets, mpf_version="0.3"
    )
    page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ROOT_USER)
    (record,) = page["records"]
    assert record["payload"]["content"] == data.records[0].payload["content"]
    assert record["payload"]["archive_state"] == "live"
    assert page["kg_triples"] and page["memory_versions"]


async def test_full_bundle_distinguishes_native_id_equal_to_generated_urn(backend, tmp_path):  # noqa: F811
    _, store = backend
    first = _mid()
    second = mif.concept_urn(first)
    for mid in (first, second):
        await _add(store, mid, content=mid)
        await _add_triple(store, mid, subject=mid)
    root = tmp_path / "full"
    await _full_bundle(store, root)
    loaded, rows, _ = charon.read_bundle(root)
    charon.check_native_mapping(loaded, rows)
    assert len(loaded) == 2 and second not in {entry[1] for entry in loaded}
    await _wipe(store, first, second)
    report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert report["memories_inserted"] == report["kg_triples_inserted"] == 2
    assert {row["memory_id"] for row in await _all(store, "SELECT memory_id FROM kg_triples")} == {first, second}


@pytest.mark.parametrize(
    "collision, remove_first", [("native", True), ("native", False), ("retained", False), ("retained", True)]
)
async def test_shareable_identity_stays_resolvable_after_deletion(backend, tmp_path, collision, remove_first):  # noqa: F811
    _, store = backend
    first = _mid()
    canonical = mif.concept_urn(first)
    second = canonical if collision == "native" else _mid()
    for mid in (first, second):
        await _add(store, mid, content=f"body for {mid}")
    if collision == "retained":
        for mid in (first, second):
            await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(_foreign(canonical)), mid)
    root = tmp_path / "shareable"
    await charon.export_bundle_from_backend(store, root, mode="shareable")
    loaded, _, _ = charon.read_bundle(root)
    assert {entry[1] for entry in loaded} == {canonical, mif.concept_urn(second)}
    assert all("id" not in memory for memory, *_ in loaded)

    removed = first if remove_first else second
    await _delete(store, removed)
    report = await charon.import_bundle_to_backend(store, root, **ORDINARY)
    assert report["memories_deleted_skipped"] == 1
    assert report["memories_inserted"] == 0
    assert await _live(store) == [second if removed == first else first]


def _route_import_cli(monkeypatch, store, *, user, preserve_owner):
    from mnemos.domain.portability.schemas import MPFEnvelope
    from mnemos.tools import memory_import

    loop = asyncio.get_running_loop()
    submitted = []

    def urlopen(request, timeout):
        suffix = "?preserve_owner=true" if preserve_owner else ""
        assert request.full_url.endswith(f"/v1/import{suffix}")
        submitted.append(json.loads(request.data))
        envelope = MPFEnvelope.model_validate(submitted[-1])
        result = asyncio.run_coroutine_threadsafe(
            _import(store, envelope, user=user, preserve_owner=preserve_owner), loop,
        ).result(timeout=timeout)
        return io.BytesIO(result.model_dump_json().encode())

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", urlopen)
    return submitted


async def test_earlier_canonical_deletion_follows_a_retained_name(backend, tmp_path):  # noqa: F811
    from mnemos.core.ids import caller_scoped_id

    _, store = backend
    mid, retained = _mid(), _urn()
    previous = caller_scoped_id(
        caller_owner="alice", caller_namespace="work", envelope_id=mif.concept_urn(mid), content="plain text",
    )
    await _add(store, previous)
    await _delete(store, previous)
    bundle = tmp_path / "shareable"
    row = {"id": mid, "content": "plain text", "category": "facts", "metadata": _foreign(retained)}
    charon.export_bundle([row], bundle, mode="shareable")
    report = await charon.import_bundle_to_backend(store, bundle, **ORDINARY)
    assert report["memories_deleted_skipped"] == 1
    stats = await _import(store, _envelope([_record(mid, metadata=_foreign(retained))]), user=ALICE)
    assert stats.deleted_skipped == 1 and not await _live(store)


@pytest.mark.parametrize("format", ["mpf", "mif"])
async def test_deleted_native_original_is_recognized_from_exported_public_copy(backend, tmp_path, format):  # noqa: F811
    _, store = backend
    original, retained = _mid(), _urn()
    stored = public_memory_id("alice", retained, mif.concept_urn(original))
    await _add(store, stored)
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(_foreign(retained)), stored)

    if format == "mpf":
        envelope = await _export(store, user=ALICE, include_sidecars=False)
        assert [record.id for record in envelope.records] == [stored]
        assert not envelope.memory_versions
    else:
        bundle = tmp_path / "full"
        await _full_bundle(store, bundle)
    await _wipe(store, stored)
    await _add(store, original)
    await _delete(store, original)

    if format == "mpf":
        stats = await _import(store, envelope, user=ALICE)
        assert (stats.imported, stats.deleted_skipped) == (0, 1)
    else:
        report = await charon.import_bundle_to_backend(store, bundle, **ORDINARY)
        assert (report["memories_inserted"], report["memories_deleted_skipped"]) == (0, 1)
    assert not await _live(store)


@pytest.mark.parametrize("path", ["bundle", "fresh", "cli"])
async def test_deleted_public_copy_keeps_its_canonical_identity(backend, tmp_path, monkeypatch, path):  # noqa: F811
    from mnemos.tools.memory_import import MifImporter

    _, store = backend
    mid, retained = _mid(), _urn()
    bundle = tmp_path / "shareable"
    row = {"id": mid, "content": "plain text", "category": "facts", "metadata": _foreign(retained)}
    charon.export_bundle([row], bundle, mode="shareable")
    loaded, _, _ = charon.read_bundle(bundle)
    assert loaded.public_aliases == {retained: mif.concept_urn(mid)}
    if path == "cli":
        _route_import_cli(monkeypatch, store, user=ALICE, preserve_owner=False)
        result = await asyncio.to_thread(MifImporter(source=str(bundle)).run)
        assert result["imported"] == 1
    else:
        result = await charon.import_bundle_to_backend(store, bundle, preserve_ids=path != "fresh", **ORDINARY)
        assert result["memories_inserted"] == 1
    (stored,) = await _live(store)
    await _delete(store, stored)
    for name in (mid, retained, mif.concept_urn(mid)):
        stats = await _import(store, _envelope([_record(name)]), user=ALICE)
        assert stats.deleted_skipped == 1 and not stats.imported
    assert not await _live(store)


@pytest.mark.parametrize("remove_first", [False, True])
async def test_mif_cli_reconciles_both_names_after_a_retained_name_collision(backend, tmp_path, monkeypatch, remove_first):  # noqa: F811
    from mnemos.domain.portability.schemas import MIF_BRIDGE_VERSION
    from mnemos.tools.memory_import import MifImporter

    _, store = backend
    first, second = _mid(), _mid()
    retained = _urn()
    for index, mid in enumerate((first, second)):
        await _add(store, mid, content=f"body for {mid}")
        await _run(
            store, "UPDATE memories SET metadata = ?, created = ? WHERE id = ?",
            json.dumps(_foreign(retained)), datetime(2025, 1, index + 1), mid,
        )
    bundle = tmp_path / "shared"
    await charon.export_bundle_from_backend(store, bundle, mode="shareable")
    loaded, _, _ = charon.read_bundle(bundle)
    assert loaded.public_aliases == {retained: mif.concept_urn(first), mif.concept_urn(second): mif.concept_urn(second)}

    await _delete(store, first if remove_first else second)
    submitted = _route_import_cli(monkeypatch, store, user=ALICE, preserve_owner=False)
    importer = MifImporter(source=str(bundle))
    importer.MPF_BATCH_SIZE = 1
    result = await asyncio.to_thread(importer.run)
    assert result["imported"] == result["failed"] == 0
    assert result["reconciliation"]["deleted_skipped"] == 1
    assert all(request["mpf_version"] == MIF_BRIDGE_VERSION for request in submitted)
    submitted_aliases = {public: urn for request in submitted for public, urn in request["public_aliases"].items()}
    assert submitted_aliases == loaded.public_aliases
    assert await _live(store) == [second if remove_first else first]


@pytest.mark.parametrize("kind", ["mif", "mpf"])
@pytest.mark.parametrize("existing_deletion", [False, True])
async def test_trusted_restore_distinguishes_native_deletion_from_concept(backend, tmp_path, kind, existing_deletion):  # noqa: F811
    _, store = backend
    first = _mid()
    second = mif.concept_urn(first)
    await _add(store, first)
    await _add_triple(store, first)
    await _add(store, second)
    await _delete(store, second)
    if kind == "mif":
        root = tmp_path / "full"
        await _full_bundle(store, root)
    else:
        data = await _export(store, include_secrets=True)
    await _wipe(store, first, *(() if existing_deletion else (second,)))
    if kind == "mif":
        report = await charon.import_bundle_to_backend(store, root, **RESTORE)
        assert report["memories_inserted"] == (0 if existing_deletion else 1)
    else:
        report = await _import(store, data, user=ROOT_USER, preserve_owner=True)
        assert report.imported == (0 if existing_deletion else 1) and not report.failed, report.errors
    assert await _live(store) == ([] if existing_deletion else [first])
    assert await _all(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", second)
    if not existing_deletion:
        assert await _all(store, "SELECT memory_id FROM kg_triples WHERE memory_id = ?", first)


@pytest.mark.parametrize("existing_deletion", [False, True])
async def test_split_cli_restores_a_literal_urn_deletion_with_its_surviving_record(backend, tmp_path, monkeypatch, existing_deletion):  # noqa: F811
    from mnemos.tools import memory_import

    _, store = backend
    survivor, other = _mid(), _mid()
    removed = mif.concept_urn(survivor)
    await _add(store, survivor)
    await _add_triple(store, survivor)
    await _add(store, other, content="another memory " * 80)
    await _add(store, removed)
    await _delete(store, removed)
    backup = (await _export(store, include_secrets=True)).model_dump(mode="json", exclude_none=True)
    path = tmp_path / "backup.mpf.json"
    path.write_text(json.dumps(backup), encoding="utf-8")
    await _wipe(store, survivor, other, *(() if existing_deletion else (removed,)))

    monkeypatch.setattr(memory_import, "_request_bytes", lambda: memory_import._encoded(backup) - 1)
    submitted = _route_import_cli(monkeypatch, store, user=ROOT_USER, preserve_owner=True)
    result = await asyncio.to_thread(memory_import.JsonImporter(str(path), preserve_metadata=True).run)
    assert result["failed"] == 0 and result["imported"] == (1 if existing_deletion else 2)
    assert len(submitted) == 2
    request = next(request for request in submitted if request.get("deletion_log"))
    assert [record["id"] for record in request["records"]] == [survivor]
    assert request["kg_triples"][0]["memory_id"] == survivor
    assert set(await _live(store)) == ({other} if existing_deletion else {other, survivor})
    assert bool(await _all(store, "SELECT memory_id FROM kg_triples WHERE memory_id = ?", survivor)) != existing_deletion


@pytest.mark.parametrize("split", [False, True])
async def test_trusted_mpf_repeats_literal_urn_rows_with_their_graph(backend, split):  # noqa: F811
    _, store = backend
    first = _mid()
    second = mif.concept_urn(first)
    await _add(store, first, content="first row")
    await _run(store, "UPDATE memories SET created = ? WHERE id = ?", datetime(2025, 1, 1), first)
    first_page = await _export(store, include_secrets=True)
    await _add(store, second, content="second row")
    valid_from = datetime(2025, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc)
    valid_until = datetime(2026, 1, 1, 0, 0, 0, 654321, tzinfo=timezone.utc)
    await _add_triple(store, second, subject="second subject", valid_from=valid_from, valid_until=valid_until)
    backup = await _export(store, include_secrets=True)
    await _wipe(store, first, second)
    if split:
        outcome = await _import(store, first_page, user=ROOT_USER, preserve_owner=True)
        assert outcome.imported == 1 and not outcome.failed, outcome.errors
    for count in (1 if split else 2, 0):
        outcome = await _import(store, backup.model_copy(deep=True), user=ROOT_USER, preserve_owner=True)
        assert outcome.imported == count and not outcome.failed and not outcome.sidecars_failed, outcome.errors
        assert set(await _live(store)) == {first, second}
        (triple,) = await _all(store, "SELECT memory_id, valid_from, valid_until FROM kg_triples")
        assert triple["memory_id"] == second
        assert _same_instant(triple["valid_from"], valid_from)
        assert _same_instant(triple["valid_until"], valid_until)


@pytest.mark.parametrize("stated_format", [True, False])
async def test_trusted_mpf_refuses_an_ambiguous_concept_only_reference(backend, stated_format):  # noqa: F811
    from tests.test_portability_fixes_r2_cross_backend import _triple

    native = _mid()
    urn = mif.concept_urn(native)
    _, store = backend
    await _add(store, native)
    await _add(store, urn)
    envelope = _envelope([_record(urn)], kg_triples=[_triple(urn)])
    if not stated_format:
        envelope = type(envelope).model_validate(envelope.model_dump(exclude={"source_system"}))
    result = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert result.failed == 1 and "concept resolves to multiple memories" in result.errors[0]
    assert not await _all(store, "SELECT memory_id FROM kg_triples")


@pytest.mark.parametrize("stated_owner", [None, "alice"])
@pytest.mark.parametrize("native", [False, True])
async def test_full_bundle_deletion_resolves_derived_row(backend, tmp_path, stated_owner, native):  # noqa: F811
    from mnemos.domain.portability.concept_ids import fresh_concept_memory_id

    _, store = backend
    urn = _urn()
    source = (
        fresh_concept_memory_id("alice", urn)
        if stated_owner is None
        else fresh_concept_memory_id("alice", _urn(), (urn, "body"))
    )
    await _add(store, source)
    await _add_triple(store, source)
    root = tmp_path / "full"
    await _full_bundle(store, root)
    manifest_path = root / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text())
    rel = f"{charon.SIDECAR_DIR}/{charon.TOMBSTONES_SIDECAR}"
    deletion = {"concept": urn, "deletedAt": "2026-12-01T00:00:00Z", "scope": {"owner": stated_owner}}
    if native:
        deletion["mnemos:id"] = _mid()
    (root / rel).write_text(json.dumps(deletion) + "\n")
    manifest["sidecars"]["tombstones"] = {"path": rel, "count": 1}
    manifest_path.write_text(json.dumps(manifest))
    await _wipe(store, source)
    report = await charon.import_bundle_to_backend(store, root, owner_id="bob", namespace="work")
    assert report["memories_deleted_skipped"] == 1 and report["kg_triples_inserted"] == 0
    assert not await _live(store)


async def test_snapshot_and_live_export_agree_on_native_provenance(backend):  # noqa: F811
    from mnemos.domain.portability import snapshots
    from mnemos.domain.portability.export import export_memories

    _, store = backend
    visible, hidden, summary, replica = (_mid() for _ in range(4))
    for mid in (visible, hidden, summary, replica):
        await _add(store, mid, namespace="vault" if mid == hidden else "work")
    async with store.transactional() as tx:
        await store.memories.restore_memory_lineage(
            tx,
            summary,
            provenance="morpheus_local",
            morpheus_run_id=str(uuid.uuid4()),
            source_memory_ids=[visible, hidden],
            federation_source=None,
        )
        await store.memories.restore_memory_state(tx, replica, {"federation_source": "peer"})
        data = await export_memories(
            store, tx, user=ROOT_USER, category=None, limit=10, offset=0,
            owner_id=None, namespace=None, include_sidecars=False, mpf_version="0.3",
        )
    opened = await snapshots.open_export_snapshot(store, user=ROOT_USER, mpf_version="0.3")
    provenance = {}
    cursor = opened["cursor"]
    while cursor:
        page = await snapshots.fetch_snapshot_page(store, opened["snapshot_id"], cursor, user=ROOT_USER, limit=1)
        provenance.update((row["id"], row["provenance"]) for row in page["records"])
        cursor = page["next_cursor"]
    assert provenance == {row.id: row.provenance for row in data.records}
    assert provenance[summary]["wasInfluencedBy"] == [{"type": "memory", "id": visible}]
    assert provenance[replica]["wasGeneratedBy"]["type"] == "federation_pull"


async def test_sqlite_legacy_sources_and_optional_commit_hash_round_trip(backend):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("SQLite legacy source column")
    source, summary = _mid(), _mid()
    await _add(store, source)
    await _add(store, summary)
    await _run(
        store, "UPDATE memories SET source_memories = NULL, source_memory_ids = ? WHERE id = ?",
        json.dumps([source]), summary,
    )
    await _run(store, "UPDATE memory_versions SET commit_hash = NULL WHERE memory_id = ?", summary)
    data = await _export(store, include_secrets=True)
    record = next(record for record in data.records if record.id == summary)
    assert record.payload["derivation"]["source_memory_ids"] == [source]
    await _wipe(store, summary, source)
    for count in (2, 0):
        result = await _import(store, data.model_copy(deep=True), user=ROOT_USER, preserve_owner=True)
        assert result.imported == count and not result.failed and not result.sidecars_failed, result.errors
    (row,) = await _all(store, "SELECT source_memories FROM memories WHERE id = ?", summary)
    assert json.loads(row["source_memories"]) == [source]


@pytest.mark.parametrize("archived", [False, True])
async def test_a_fresh_bundle_copy_has_no_live_replica_identity(federation_backend, tmp_path, archived):  # noqa: F811
    from mnemos.domain.federation import _store_memories

    store = federation_backend
    peer = "peer-" + uuid.uuid4().hex[:10]
    original = f"fed:{peer}:Report"
    async with store.transactional() as tx:
        assert await _store_memories(
            store.federation, tx, peer, [
                {"id": "Report", "content": "replicated report", "namespace": "work",
                 "updated": "2026-12-01T00:00:00Z", "federation_sequence": 5},
            ],
        ) == (1, 0)
        if archived:
            await store.admin_lifecycle.archive_memory(tx, original, peer)
    bundle = tmp_path / "full"
    await _full_bundle(store, bundle, namespace="work", include_history=False)
    report = await charon.import_bundle_to_backend(store, bundle, preserve_owner=True, preserve_ids=False)
    assert report["memories_inserted"] == 1
    (created,) = await _all(store, "SELECT id FROM memories WHERE id <> ?", original)
    if archived:
        async with store.transactional() as tx:
            await store.admin_lifecycle.restore_memory(tx, created["id"], peer)
    (copy,) = await _all(
        store, "SELECT federation_source, federation_remote_updated, metadata FROM memories WHERE id = ?",
        created["id"],
    )
    assert copy["federation_source"] is None and copy["federation_remote_updated"] is None
    assert "federation_remote_id" not in charon.bundle_state.json_dict(copy["metadata"])


@pytest.mark.parametrize("format", ["mpf", "mif"])
async def test_consolidation_of_an_absent_replica_is_retained_for_restore(federation_backend, tmp_path, format):  # noqa: F811
    from mnemos.domain.federation import _store_memories
    from mnemos.persistence import federation_journal as journal

    store = federation_backend
    peer = "peer-" + uuid.uuid4().hex[:10]
    mid = f"fed:{peer}:member"
    async with store.transactional() as tx:
        assert await _store_memories(
            store.federation, tx, peer, [{"id": "member", "content": "first replica", "federation_sequence": 1}],
        ) == (1, 0)
    if format == "mpf":
        backup = await _export(store, include_secrets=True)
    else:
        backup = tmp_path / "bundle"
        await _full_bundle(store, backup)
    await _wipe(store, mid)

    consolidation = {"type": "consolidation", "id": "member", "consolidated_into": "canonical", "federation_sequence": 3}
    async with store.transactional() as tx:
        assert await _store_memories(
            store.federation, tx, peer, [{"id": "canonical", "content": "canonical text", "federation_sequence": 2}],
        ) == (1, 0)
        assert await _store_memories(store.federation, tx, peer, [consolidation]) == (0, 0)
        assert await journal.is_withdrawn(tx, peer, "member")
    if format == "mpf":
        assert (await _import(store, backup, user=ROOT_USER, preserve_owner=True)).imported == 0
    else:
        assert (await charon.import_bundle_to_backend(store, backup, **RESTORE))["memories_inserted"] == 0
    assert await _memory(store, mid) is None
