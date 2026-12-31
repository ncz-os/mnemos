"""Whole-class import, export and restore rules on each live backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import pytest

from mnemos.core.embedding_identity import VectorIdentity, record_vector_model
from mnemos.domain.portability.concept_ids import concept_memory_id, earlier_concept_memory_ids
from mnemos.domain.portability.export import export_memories
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.persistence.stored_width import recorded_spaces
from mnemos.portability import charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT,
    ROOT_USER,
    TOKEN,
    _add,
    _add_triple,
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

pytestmark = pytest.mark.asyncio

BODY = "the whole archived text"


async def _wipe(store, *memory_ids: str) -> None:
    """Empty the store of these memories, leaving no deletion record: a fresh target."""
    for memory_id in memory_ids:
        for sql in (
            "DELETE FROM memory_archive WHERE id = ?",
            "DELETE FROM kg_triples WHERE memory_id = ?",
            "DELETE FROM memory_branches WHERE memory_id = ?",
            "DELETE FROM memory_versions WHERE memory_id = ?",
            "DELETE FROM memories WHERE id = ?",
        ):
            await _run(store, sql, memory_id)
        await _run(store, "DELETE FROM deletion_log WHERE memory_id = ?", memory_id)
        await _run(store, "DELETE FROM memory_versions WHERE memory_id = ?", memory_id)


async def _native_export(store) -> MPFEnvelope:
    """A complete export in the format whose records state nothing beside their payload."""
    async with store.transactional() as tx:
        return await export_memories(
            store,
            tx,
            user=ROOT_USER,
            category=None,
            limit=1000,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            include_secrets=True,
            mpf_version="0.1.1",
        )


async def _delete(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="alice")


async def _archive(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        await store.admin_lifecycle.archive_memory(tx, memory_id, "alice")


async def _unarchive(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        await store.admin_lifecycle.restore_memory(tx, memory_id, "alice")


async def _memory(store, memory_id: str) -> dict | None:
    rows = await _all(
        store,
        "SELECT id, content, verbatim_content, metadata, namespace, owner_id, group_id, archived_at "
        "FROM memories WHERE id = ? AND deleted_at IS NULL",
        memory_id,
    )
    return rows[0] if rows else None


async def _full_bundle(store, path, **options):
    return await charon.export_bundle_from_backend(
        store,
        path,
        mode="full",
        **{"include_vault": True, "redact_vault": False, "include_history": True, "include_archived": True, **options},
    )


def _lines(root, name: str) -> list[dict]:
    text = (root / "_sidecars" / name).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _rewrite(root, name: str, change) -> None:
    rows = _lines(root, name)
    for row in rows:
        change(row)
    (root / "_sidecars" / name).write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


# ── archived memories ────────────────────────────────────────────────────────


@pytest.mark.parametrize("path", ["mif", "mpf"])
async def test_an_archived_memory_can_be_unarchived_after_a_restore(backend, tmp_path, path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    if path == "mif":
        manifest = await _full_bundle(store, tmp_path / "bundle")
        assert "archives_missing" not in manifest
        await _wipe(store, memory_id)
        await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    else:
        envelope = await _export(store, include_secrets=True)
        await _wipe(store, memory_id)
        stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
        assert (stats.imported, stats.failed) == (1, 0), stats.errors
    row = await _memory(store, memory_id)
    assert row["content"] == f"ARCHIVED:{memory_id}" and row["archived_at"] is not None, arm
    await _unarchive(store, memory_id)
    row = await _memory(store, memory_id)
    assert (row["content"], row["verbatim_content"], row["archived_at"]) == (BODY, BODY, None), arm


@pytest.mark.parametrize("path", ["mif", "mif_fresh", "mpf"])
async def test_an_ordinary_import_takes_the_archived_text(backend, tmp_path, path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    if path.startswith("mif"):
        await _full_bundle(store, tmp_path / "bundle", include_history=False)
        if path == "mif_fresh":
            _rewrite(tmp_path / "bundle", charon.MEMORIES_SIDECAR, lambda r: r["archive"]["memory"].pop("id", None))
        await _wipe(store, memory_id)
        await charon.import_bundle_to_backend(
            store, tmp_path / "bundle", owner_id="bob", namespace="work", preserve_ids=path != "mif_fresh"
        )
    else:
        envelope = await _export(store)
        envelope.memory_versions = None
        await _import(store, envelope)
    (row,) = await _all(store, "SELECT content, verbatim_content, archived_at FROM memories WHERE owner_id = ?", "bob")
    assert (row["content"], row["verbatim_content"], row["archived_at"]) == (BODY, BODY, None), arm


async def test_a_default_export_redacts_the_archived_text(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=f"note {TOKEN}")
    await _archive(store, memory_id)
    (record,) = (await _export(store)).records
    assert "archive" in record.payload and TOKEN not in json.dumps(record.payload), arm


async def test_a_bundle_counts_archived_memories_without_their_text(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content=BODY)
    await _archive(store, memory_id)
    await _run(store, "DELETE FROM memory_archive WHERE id = ?", memory_id)
    manifest = await _full_bundle(store, tmp_path / "bundle")
    assert manifest["archives_missing"] == 1, arm


# ── vault designation ────────────────────────────────────────────────────────


async def test_trusted_mpf_restore_keeps_a_designation_held_only_in_metadata(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    marked = _record(memory_id, "private prose", namespace="work", owner_id="alice", metadata={"secret_vaulted": True})
    for expected in ((1, 0), (0, 1)):
        stats = await _import(store, _envelope([marked]), user=ROOT_USER, preserve_owner=True)
        assert (stats.imported, stats.skipped) == expected, (arm, stats.errors)
    metadata = (await _memory(store, memory_id))["metadata"]
    metadata = json.loads(metadata) if isinstance(metadata, str) else metadata
    assert metadata["secret_vaulted"] is True
    assert memory_id not in {record.id for record in (await _export(store)).records}

    # A stored row without the designation is not the row the file describes.
    open_id = _mid()
    plain = _record(open_id, "private prose", namespace="work", owner_id="alice")
    await _import(store, _envelope([plain]), user=ROOT_USER, preserve_owner=True)
    plain["payload"]["metadata"] = {"secret_vaulted": True}
    stats = await _import(store, _envelope([plain]), user=ROOT_USER, preserve_owner=True)
    assert stats.failed == 1 and "vault designation" in stats.errors[0]


async def test_ordinary_mpf_import_leaves_out_vault_labelled_dependent_rows(backend):  # noqa: F811
    arm, store = backend
    record_id = _mid()
    envelope = _envelope(
        [_record(record_id)],
        kg_triples=[
            _triple(record_id, "kept"),
            _triple(record_id, "private attached", namespace="vault"),
            _triple(None, "private standalone", namespace="vault"),
        ],
        compression_manifest=[
            {"record_id": record_id, "engine_id": "e", "compressed_content": "private short", "namespace": "vault"}
        ],
    )
    stats = await _import(store, envelope, import_unattached_kg=True)
    assert stats.sidecars_vault_skipped == {"kg_triples": 2, "compression_manifest": 1}, arm
    assert [row["subject"] for row in await _all(store, "SELECT subject FROM kg_triples")] == ["kept"]
    assert await _all(store, "SELECT memory_id FROM memory_compressed_variants") == []


# ── concept identity ─────────────────────────────────────────────────────────


FOREIGN = "urn:mif:11111111-2222-4333-8444-555555555555"


def _foreign_bundle(root, urn: str = FOREIGN, content: str = "written elsewhere"):
    """A shareable bundle whose one concept has an id its own author gave it."""
    charon.export_bundle(
        [{"id": "mem_x", "content": content, "category": "facts", "created": "2026-01-01T00:00:00Z"}],
        root,
        mode="shareable",
    )
    (concept,) = [path for path in root.rglob("*.md") if path.name not in mif.RESERVED_FILENAMES]
    old, urn = mif.concept_urn("mem_x").rpartition(":")[2], urn.rpartition(":")[2]
    for path in root.rglob("*"):
        if path.is_file():
            text = path.read_text(encoding="utf-8")
            if old in text:
                path.write_text(text.replace(old, urn), encoding="utf-8")
    concept = concept.rename(concept.with_name(concept.name.replace(old, urn)))
    assert urn in concept.read_text(encoding="utf-8")
    return root


async def test_every_importer_gives_a_concept_the_same_id(backend, tmp_path):  # noqa: F811
    arm, store = backend
    urn = FOREIGN
    bundle = _foreign_bundle(tmp_path / "bundle", urn)
    own_id = concept_memory_id("bob", urn)
    stats = await _import(store, _envelope([_record(urn, "written elsewhere")]))
    assert stats.imported == 1 and await _memory(store, own_id), arm
    report = await charon.import_bundle_to_backend(store, bundle, owner_id="bob", namespace="work")
    assert (report["memories_inserted"], report["memories_skipped"]) == (0, 1)

    # Removed through one importer's row, it stays removed for the other.
    await _delete(store, own_id)
    stats = await _import(store, _envelope([_record(urn, "written elsewhere")]))
    assert (stats.imported, stats.deleted_skipped) == (0, 1)
    for preserve_ids in (True, False):
        report = await charon.import_bundle_to_backend(
            store, bundle, owner_id="bob", namespace="work", preserve_ids=preserve_ids
        )
        assert (report["memories_inserted"], report["memories_deleted_skipped"]) == (0, 1)


async def test_a_deleted_fresh_copy_of_a_concept_stays_deleted(backend, tmp_path):  # noqa: F811
    arm, store = backend
    bundle = _foreign_bundle(tmp_path / "bundle")
    options = {"owner_id": "bob", "namespace": "work"}
    report = await charon.import_bundle_to_backend(store, bundle, preserve_ids=False, **options)
    assert report["memories_inserted"] == 1, arm
    (row,) = await _all(store, "SELECT id FROM memories WHERE owner_id = ?", "bob")
    await _delete(store, row["id"])
    report = await charon.import_bundle_to_backend(store, bundle, **options)
    assert report["memories_inserted"] == 0
    stats = await _import(store, _envelope([_record(FOREIGN, "written elsewhere")]))
    assert stats.imported == 0


async def test_ids_of_earlier_importers_are_honored(backend, tmp_path):  # noqa: F811
    arm, store = backend
    urn, text = FOREIGN, "written elsewhere"
    bundle = _foreign_bundle(tmp_path / "bundle", urn, text)
    (earlier,) = [
        item
        for item in earlier_concept_memory_ids("bob", "work", urn, text)
        if item not in earlier_concept_memory_ids("bob", "vault", urn, text)
    ]
    await _add(store, earlier, content=text)
    await _run(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "bob", earlier)
    stats = await _import(store, _envelope([_record(urn, text)]))
    assert (stats.imported, stats.skipped) == (0, 1), arm
    await _delete(store, earlier)
    stats = await _import(store, _envelope([_record(urn, text)]))
    assert (stats.imported, stats.deleted_skipped) == (0, 1)
    report = await charon.import_bundle_to_backend(store, bundle, owner_id="bob", namespace="work")
    assert report["memories_inserted"] == 0


async def test_a_withdrawn_replica_is_recognized_by_its_concept_id(backend, tmp_path):  # noqa: F811
    arm, store = backend
    replica = "fed:peer-a:mem_1"
    await _add(store, replica, content="shared text")
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace="work")
    await _wipe(store, replica)
    await _run(
        store,
        "INSERT INTO federation_receive_state (peer_name, remote_id, withdrawn) VALUES (?, ?, 1)",
        "peer-a",
        "mem_1",
    )
    urn = mif.concept_urn(replica)
    stats = await _import(store, _envelope([_record(urn, "shared text")]))
    assert (stats.imported, stats.deleted_skipped) == (0, 1), arm
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", owner_id="bob", namespace="work")
    assert report["memories_inserted"] == 0

    # A later publication by the peer clears the withdrawal.
    await _run(store, "UPDATE federation_receive_state SET withdrawn = 0 WHERE remote_id = ?", "mem_1")
    assert (await _import(store, _envelope([_record(urn, "shared text")]))).imported == 1


async def test_a_vaulted_source_is_recognized_and_its_deletion_honored(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", namespace="work")
    await _run(store, "UPDATE memories SET namespace = 'vault' WHERE id = ?", memory_id)
    options = {"owner_id": "alice", "namespace": "work"}
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", **options)
    assert report["memories_inserted"] == 0, arm
    await _delete(store, memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_ids=False, **options)
    assert report["memories_inserted"] == 0


async def test_trusted_restore_compares_a_record_matched_by_concept_id(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    urn = mif.concept_urn(memory_id)
    stated = {"owner_id": "alice", "namespace": "work"}
    other = _envelope([_record(urn, "different text", **stated)], kg_triples=[_triple(urn, owner_id="alice")])
    stats = await _import(store, other, user=ROOT_USER, preserve_owner=True)
    assert (stats.failed, stats.sidecars_failed) == (1, {"kg_triples": 1}), arm
    assert await _all(store, "SELECT id FROM kg_triples WHERE memory_id = ?", memory_id) == []

    same = _envelope([_record(urn, **stated)], kg_triples=[_triple(urn, owner_id="alice")])
    stats = await _import(store, same, user=ROOT_USER, preserve_owner=True)
    assert (stats.skipped, stats.failed) == (1, 0), stats.errors
    assert len(await _all(store, "SELECT id FROM kg_triples WHERE memory_id = ?", memory_id)) == 1


# ── graph confidence ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", [TOKEN, "0.5", True, [1]])
async def test_mpf_import_refuses_a_confidence_that_is_not_a_number(backend, value):  # noqa: F811
    arm, store = backend
    record_id = _mid()
    stats = await _import(store, _envelope([_record(record_id)], kg_triples=[_triple(record_id, confidence=value)]))
    assert (stats.imported, stats.sidecars_failed) == (1, {"kg_triples": 1}), arm
    assert await _all(store, "SELECT id FROM kg_triples") == []


async def test_a_stored_confidence_that_is_not_a_number_does_not_travel(backend, tmp_path):  # noqa: F811
    arm, store = backend
    if arm != "sqlite":
        pytest.skip("only SQLite columns can hold text here")
    memory_id = _mid()
    await _add(store, memory_id)
    triple_id = await _add_triple(store, memory_id)
    await _run(store, "UPDATE kg_triples SET confidence = ? WHERE id = ?", TOKEN, triple_id)
    for version in ("0.1.1", "0.2"):
        async with store.transactional() as tx:
            exported = await export_memories(
                store,
                tx,
                user=ROOT_USER,
                category=None,
                limit=10,
                offset=0,
                owner_id=None,
                namespace=None,
                include_sidecars=True,
                include_secrets=False,
                mpf_version=version,
            )
        assert TOKEN not in exported.model_dump_json()
    await charon.export_bundle_from_backend(store, tmp_path / "share")
    assert not [
        path for path in tmp_path.rglob("*.*") if path.suffix in {".md", ".jsonl"} and TOKEN in path.read_text()
    ]
    await _wipe(store, memory_id)
    stats = await _import(store, exported, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported["kg_triples"] == 1, stats.errors


async def test_an_earlier_export_with_an_unusable_confidence_restores(backend):  # noqa: F811
    arm, store = backend
    record_id = _mid()
    entry = _triple(record_id, owner_id="alice", metadata={"_mnemos_raw_confidence": "nan"})
    envelope = MPFEnvelope(
        mpf_version="0.2.0",
        source_system="test",
        records=[_record(record_id, owner_id="alice", namespace="work")],
        kg_triples=[entry],
    )
    stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported == {"kg_triples": 1}, (arm, stats.errors)
    assert [float(row["confidence"]) for row in await _all(store, "SELECT confidence FROM kg_triples")] == [1.0]


# ── history ──────────────────────────────────────────────────────────────────


async def _history(store, memory_id: str) -> list[dict]:
    return await _all(
        store,
        "SELECT id, namespace, group_id, version_num, branch FROM memory_versions "
        "WHERE memory_id = ? AND deleted_at IS NULL ORDER BY version_num",
        memory_id,
    )


async def _head(store, memory_id: str, name: str = "main") -> str | None:
    rows = await _all(
        store, "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = ?", memory_id, name
    )
    return str(rows[0]["head_version_id"]) if rows else None


async def _set_head(store, memory_id: str, version_id: str, name: str = "main") -> None:
    async with store.transactional() as tx:
        await store.memory_branches.upsert_memory_branch_head(
            tx, memory_id=memory_id, branch=name, head_version_id=version_id
        )


@pytest.mark.parametrize("change", ["deleted", "mode"])
async def test_bundle_history_is_not_accepted_from_another_state(backend, tmp_path, change):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    side = await _add_version(store, memory_id, 1, branch="side")
    await _set_head(store, memory_id, side, "side")
    await _full_bundle(store, tmp_path / "bundle")
    await _run(store, "DELETE FROM memory_branches WHERE memory_id = ? AND name = 'side'", memory_id)
    if change == "deleted":
        await _run(store, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", side)
    else:
        await _run(store, "UPDATE memory_versions SET permission_mode = 600 WHERE id = ?", side)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    assert report["memory_versions_conflicting"] == 1, arm
    assert await _head(store, memory_id, "side") is None


async def test_mpf_history_is_not_accepted_from_a_deleted_version(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    side = await _add_version(store, memory_id, 1, branch="side")
    envelope = await _native_export(store)
    await _run(store, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", side)
    stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_failed == {"memory_versions": 1}, (arm, stats.errors)


async def test_trusted_mpf_restore_keeps_history_from_another_namespace(backend):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    second = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.memory_versions.insert_memory_version(
            tx,
            version_id=second,
            memory_id=memory_id,
            version_num=2,
            content="plain text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            verbatim_content="plain text",
            owner_id="alice",
            namespace="vault",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            snapshot_at=None,
            snapshot_by="alice",
            change_type="update",
            commit_hash=uuid.uuid4().hex,
            parent_version_id=str(first["id"]),
            branch="main",
            merge_parents=[],
            group_id=None,
        )
    await _run(store, "UPDATE memories SET namespace = 'vault' WHERE id = ?", memory_id)
    history = await _history(store, memory_id)
    await _set_head(store, memory_id, str(history[-1]["id"]))
    envelope = await _native_export(store)
    before = [row["namespace"] for row in history]
    assert before[0] == "work" and before[-1] == "vault"
    await _wipe(store, memory_id)
    stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.failed, stats.sidecars_failed) == (1, 0, {}), (arm, stats.errors)
    assert [row["namespace"] for row in await _history(store, memory_id)] == before


async def test_restored_history_without_a_group_column_has_no_group(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = 'team-b' WHERE id = ?", memory_id)
    await _full_bundle(store, tmp_path / "bundle")
    _rewrite(tmp_path / "bundle", "memory_versions.jsonl", lambda row: row.pop("group_id", None))
    await _wipe(store, memory_id)
    options = {"preserve_owner": True, "redact_vault": False}
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", **options)
    assert (await _memory(store, memory_id))["group_id"] == "team-b", arm
    assert {row["group_id"] for row in await _history(store, memory_id)} == {None}

    # A repeat finds the same rows, and a row that got a group since is not one.
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", **options)
    assert "memory_versions_conflicting" not in report
    await _run(store, "UPDATE memory_versions SET group_id = 'team-b' WHERE memory_id = ?", memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", **options)
    assert report["memory_versions_conflicting"] >= 1


async def test_a_grouped_bundle_restore_groups_its_first_version(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    await _run(store, "UPDATE memories SET group_id = 'team-b' WHERE id = ?", memory_id)
    await _full_bundle(store, tmp_path / "bundle", include_history=False)
    await _wipe(store, memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    history = await _history(store, memory_id)
    assert history and {row["group_id"] for row in history} == {"team-b"}, arm


@pytest.mark.parametrize("path", ["mif", "mpf"])
async def test_a_group_restore_leaves_retained_history_alone(backend, tmp_path, path):  # noqa: F811
    arm, store = backend
    if arm != "postgres":
        pytest.skip("only PostgreSQL keeps history of a removed memory")
    memory_id = _mid()
    await _add(store, memory_id, mode=640)
    side = await _add_version(store, memory_id, 1, branch="feature", group_id="team-a")
    await _run(store, "UPDATE memories SET group_id = 'team-b' WHERE id = ?", memory_id)
    await _full_bundle(store, tmp_path / "bundle", include_history=False)
    await _run(store, "DELETE FROM memory_branches WHERE memory_id = ?", memory_id)
    await _run(store, "DELETE FROM memories WHERE id = ?", memory_id)
    await _run(store, "DELETE FROM deletion_log WHERE memory_id = ?", memory_id)
    if not await _all(store, "SELECT id FROM memory_versions WHERE id::text = ?", side):
        pytest.skip("this schema removes the history with the memory")
    if path == "mif":
        await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    else:
        record = _record(memory_id, owner_id="alice", namespace="work", permission_mode=640, group_id="team-b")
        stats = await _import(store, _envelope([record]), user=ROOT_USER, preserve_owner=True)
        assert stats.imported == 1, stats.errors
    rows = await _all(store, "SELECT group_id FROM memory_versions WHERE id::text = ?", side)
    assert rows[0]["group_id"] == "team-a"


async def _advance(store, memory_id: str, parent: str | None, number: int = 2) -> str:
    version_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        status = await store.memory_versions.insert_memory_version(
            tx,
            version_id=version_id,
            memory_id=memory_id,
            version_num=number,
            content="plain text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            verbatim_content="plain text",
            owner_id="alice",
            namespace="work",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            snapshot_at=None,
            snapshot_by="alice",
            change_type="update",
            commit_hash=uuid.uuid4().hex,
            parent_version_id=parent,
            branch="main",
            merge_parents=[],
            group_id=None,
        )
    assert status == "INSERT 0 1"
    await _set_head(store, memory_id, version_id)
    return version_id


@pytest.mark.parametrize("path", ["mif", "mpf"])
@pytest.mark.parametrize("related", [True, False])
async def test_replaying_an_older_export_does_not_move_a_branch_back(backend, tmp_path, path, related):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    await _set_head(store, memory_id, str(first["id"]))
    envelope = await _native_export(store)
    await _full_bundle(store, tmp_path / "bundle")
    newer = await _advance(store, memory_id, str(first["id"]) if related else None)
    if path == "mif":
        report = await charon.import_bundle_to_backend(
            store, tmp_path / "bundle", preserve_owner=True, redact_vault=False
        )
        conflicts = report.get("memory_branches_conflicting", 0)
    else:
        stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
        assert stats.failed == 0, stats.errors
        conflicts = stats.sidecars_failed.get("memory_branches", 0)
    assert await _head(store, memory_id) == newer, arm
    assert conflicts == (0 if related else 1)


async def test_history_with_another_uuid_spelling_replays(backend):  # noqa: F811
    arm, store = backend
    if not getattr(store.memory_versions, "requires_uuid_ids", False):
        pytest.skip("this engine keeps the exact text of an id")
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    await _advance(store, memory_id, str(first["id"]))
    envelope = await _native_export(store)
    for entry in envelope.memory_versions:
        for key in ("id", "parent_version_id"):
            if entry.get(key):
                entry[key] = entry[key].upper() if key == "id" else entry[key].replace("-", "")
    await _wipe(store, memory_id)
    copy = envelope.model_copy(deep=True)
    stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.sidecars_failed) == (1, {}), (arm, stats.errors)
    stats = await _import(store, copy, user=ROOT_USER, preserve_owner=True)
    assert (stats.skipped, stats.sidecars_failed) == (1, {}), (arm, stats.errors)


# ── pagination ───────────────────────────────────────────────────────────────


async def test_offset_pages_do_not_repeat_records_around_vaulted_rows(backend):  # noqa: F811
    arm, store = backend
    ids = [f"mem_{index:04d}" for index in range(8)]
    for index, memory_id in enumerate(ids):
        await _add(store, memory_id)
        await _run(
            store,
            "UPDATE memories SET created = ? WHERE id = ?",
            datetime(2026, 1, 1, 0, index, tzinfo=timezone.utc),
            memory_id,
        )
        if index % 2 == 0:
            await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", '{"secret_vaulted": true}', memory_id)
    seen = []
    for offset in range(5):
        async with store.transactional() as tx:
            page = await export_memories(
                store,
                tx,
                user=ALICE,
                category=None,
                limit=1,
                offset=offset,
                owner_id=None,
                namespace=None,
                include_sidecars=False,
                include_secrets=False,
                mpf_version="0.2",
            )
        seen += [record.id for record in page.records]
    assert seen == ids[1::2], arm


# ── audit chain ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_the_import_audit_entry_holds_the_final_metadata(backend, tmp_path, monkeypatch, mode):  # noqa: F811
    from mnemos.core import config

    arm, store = backend
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", uuid.uuid4().hex)
    monkeypatch.setattr(config, "_settings", None)
    written = {}
    real = charon._write_charon_import_audit_entry

    async def record(*args, **options):
        written[options["memory_id"]] = options["metadata"]
        return await real(*args, **options)

    monkeypatch.setattr(charon, "_write_charon_import_audit_entry", record)
    old, new = _mid(), _mid()
    charon.export_bundle(
        [
            {
                "id": old,
                "content": "old",
                "category": "facts",
                "created": "2026-01-01T00:00:00Z",
                "consolidated_into": new,
                "metadata": {"supersession": {"by": new, "at": "2026-01-02T00:00:00Z", "reason": "newer"}},
            },
            {"id": new, "content": "new", "category": "facts", "created": "2026-01-01T00:00:00Z"},
        ],
        tmp_path / "bundle",
        mode=mode,
    )
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", owner_id="bob", namespace="work")
    assert report["memories_inserted"] == 2, arm
    rows = await _all(store, "SELECT id, metadata FROM memories WHERE owner_id = ?", "bob")
    assert len(rows) == len(written) == 2
    # An ordinary import can relate shareable concepts. It discards the
    # source store's native replacement state from a full backup.
    replacements = [meta["supersession"] for meta in written.values() if "supersession" in meta]
    if mode == "shareable":
        assert len(replacements) == 1
        assert replacements[0]["by"] in written and replacements[0]["reason"] is None
    else:
        assert replacements == []
    for row in rows:
        stored = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
        assert stored == written[row["id"]]
    config._settings = None


# ── vectors ──────────────────────────────────────────────────────────────────


async def _embed(store, memory_id: str, vector: list[float], identity: VectorIdentity) -> None:
    async with store.transactional() as tx:
        await store.memories.upsert_memory_embedding(tx, memory_id, vector)
        await record_vector_model(store.memories, tx, memory_id, vector, identity)


@pytest.mark.parametrize("stated", ["same", "other", "out of range"])
async def test_a_bundle_vector_must_be_of_the_models_the_store_holds(backend, tmp_path, monkeypatch, stated):  # noqa: F811
    arm, store = backend
    kept, restored = _mid(), _mid()
    width = await store.embedding_column_dim() or 3
    vector = [1.0, 0.5, 0.25] + [0.0] * (width - 3)
    ours, theirs = VectorIdentity("acme-embed", "1"), VectorIdentity("acme-embed", "2")
    incoming = theirs if stated == "other" else ours
    await _add(store, kept)
    await _add(store, restored)
    await _embed(store, restored, vector, incoming)
    await _full_bundle(store, tmp_path / "bundle")
    if stated == "out of range":
        _rewrite(
            tmp_path / "bundle",
            charon.MEMORIES_SIDECAR,
            lambda row: row.update(embedding=[1e39, *vector[1:]]) if row["id"] == restored else None,
        )
    async with store.transactional() as tx:
        await store.memories.clear_memory_embedding(tx, restored)
    await _wipe(store, restored)
    await _embed(store, kept, vector, ours)

    # Resolve the producer to the incoming space so the existing claim is
    # what rejects a vector from a different model.
    monkeypatch.setattr("mnemos.runtime.embedder.producer_identity", lambda: incoming)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    assert report.get("embeddings_left_out", 0) == (0 if stated == "same" else 1), (arm, report)
    assert await _memory(store, restored) is not None
    # What the next start checks: the store still holds one model's vectors.
    assert await recorded_spaces(store) == ("acme-embed@1",), arm
