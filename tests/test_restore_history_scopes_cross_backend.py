"""Deletion records, history scopes and branch heads during a restore, on each live backend.

Live arms as in ``test_portability_fixes_r2_cross_backend``;
``test_portability_oracle_db2_live.py`` runs the same checks on Oracle and Db2.
"""

from __future__ import annotations

import json

import pytest
from fastapi import HTTPException

from mnemos.domain.portability.concept_ids import concept_memory_id, earlier_concept_memory_ids
from mnemos.portability import charon, mif
from tests.persistence.test_deletion_fence_contract import _seed_active_request
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import (
    ALICE,
    ROOT_USER,
    _add,
    _add_version,
    _all,
    _envelope,
    _import,
    _mid,
    _record,
    _run,
)
from tests.test_portability_fixes_r3_cross_backend import _delete, _full_bundle, _memory, _rewrite, _wipe

pytestmark = pytest.mark.asyncio

RESTORE = {"preserve_owner": True, "redact_vault": False}


async def _import_file(store, path, root, memory_id: str) -> int:
    """Bring the complete copy of ``memory_id`` in; the number of new memories."""
    if path == "mif restore":
        report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    elif path.startswith("mif"):
        report = await charon.import_bundle_to_backend(
            store, root, owner_id="alice", namespace="work", preserve_ids=path != "mif fresh"
        )
    else:
        trusted = path == "mpf restore"
        record = _record(memory_id, "plain text", owner_id="alice", namespace="work")
        user = ROOT_USER if trusted else ALICE
        stats = await _import(store, _envelope([record]), user=user, preserve_owner=trusted)
        assert stats.failed == 0, stats.errors
        assert stats.imported + stats.deleted_skipped == 1
        return stats.imported
    assert report["memories_inserted"] + report.get("memories_deleted_skipped", 0) == 1
    return report["memories_inserted"]


PATHS = ["mif", "mif fresh", "mif restore", "mpf", "mpf restore"]


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("stored_as", ["concept", "earlier concept", "earlier record"])
async def test_a_removed_concept_stays_removed(backend, tmp_path, path, stored_as):  # noqa: F811
    arm, store = backend
    source = _mid()
    await _add(store, source)
    await _full_bundle(store, tmp_path / "full")
    await _wipe(store, source)
    urn = mif.concept_urn(source)
    if stored_as == "concept":
        copy = concept_memory_id("alice", urn)
    else:
        name = urn if stored_as == "earlier concept" else source
        (copy,) = earlier_concept_memory_ids("alice", "work", name, "plain text") - earlier_concept_memory_ids(
            "alice", "vault", name, "plain text"
        )
    await _add(store, copy)
    await _delete(store, copy)
    assert await _import_file(store, path, tmp_path / "full", source) == 0, arm
    assert await _all(store, "SELECT id FROM memories WHERE deleted_at IS NULL") == []


@pytest.mark.parametrize("path", PATHS)
async def test_a_removal_by_another_owner_does_not_count(backend, tmp_path, path):  # noqa: F811
    arm, store = backend
    source = _mid()
    await _add(store, source)
    await _full_bundle(store, tmp_path / "full")
    await _wipe(store, source)
    copy = concept_memory_id("bob", mif.concept_urn(source))
    await _add(store, copy)
    await _run(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "bob", copy)
    await _delete(store, copy)
    assert await _import_file(store, path, tmp_path / "full", source) == 1, arm


async def test_a_new_copy_of_a_record_names_its_concept(backend, tmp_path):  # noqa: F811
    arm, store = backend
    source = _mid()
    await _add(store, source)
    await _full_bundle(store, tmp_path / "full")
    await _wipe(store, source)
    assert await _import_file(store, "mif fresh", tmp_path / "full", source) == 1
    (row,) = await _all(store, "SELECT id FROM memories")
    assert row["id"].startswith(concept_memory_id("alice", mif.concept_urn(source)) + "_"), arm
    await _delete(store, row["id"])
    assert await _import_file(store, "mif", tmp_path / "full", source) == 0


async def test_a_removed_copy_leaves_the_original_restorable(backend, tmp_path):  # noqa: F811
    """A backup that holds a memory and the removal of its copy restores, also twice."""
    arm, store = backend
    source = _mid()
    await _add(store, source)
    copy = concept_memory_id("alice", mif.concept_urn(source))
    await _add(store, copy)
    await _delete(store, copy)
    await _full_bundle(store, tmp_path / "full")
    await _wipe(store, source, copy)
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert report["memories_inserted"] == 1, arm
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert (report["memories_skipped"], report.get("memories_deleted_skipped", 0)) == (1, 0)


# ── history scopes ───────────────────────────────────────────────────────────


async def test_a_version_of_a_scope_under_deletion_refuses_the_restore(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _add_version(store, memory_id, 1)
    await _full_bundle(store, tmp_path / "full")
    await _wipe(store, memory_id)

    def move(row):
        if row["branch"] == "side":
            row["namespace"] = "former"

    _rewrite(tmp_path / "full", "memory_versions.jsonl", move)
    await _seed_active_request(store, "alice", "former")
    try:
        with pytest.raises(HTTPException) as refused:
            await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
        assert refused.value.status_code == 409, arm
        assert await _memory(store, memory_id) is None
        assert await _all(store, "SELECT id FROM memory_versions WHERE memory_id = ?", memory_id) == []
    finally:
        await _run(store, "DELETE FROM deletion_requests WHERE target_namespace = ?", "former")
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert (report["memories_inserted"], report["memory_versions_inserted"]) == (1, 2)


# ── branch heads ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("recorded", [True, False])
async def test_a_refused_version_never_becomes_a_branch_head(backend, tmp_path, recorded):  # noqa: F811
    """``recorded``: the bundle names the refused version as the head of the branch."""
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    await _add_version(store, memory_id, 1, group_id="team-a")
    second = await _add_version(store, memory_id, 2, group_id="team-a")
    async with store.transactional() as tx:
        await store.memory_branches.upsert_memory_branch_head(
            tx, memory_id=memory_id, branch="side", head_version_id=second
        )
    await _full_bundle(store, tmp_path / "full")
    if not recorded:
        path = tmp_path / "full" / "_sidecars" / "memory_branches.jsonl"
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        kept = [row for row in rows if row["name"] != "side"]
        path.write_text("".join(json.dumps(row) + "\n" for row in kept), encoding="utf-8")
        manifest_path = tmp_path / "full" / charon.MANIFEST_NAME
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["sidecars"]["memory_branches"]["count"] = len(kept)
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    # The store's copy of the second version differs, and the pointer is gone.
    await _run(
        store,
        "UPDATE memory_versions SET permission_mode = 600 WHERE memory_id = ? AND branch = ? AND version_num = 2",
        memory_id,
        "side",
    )
    await _run(store, "DELETE FROM memory_branches WHERE memory_id = ? AND name = ?", memory_id, "side")
    report = await charon.import_bundle_to_backend(store, tmp_path / "full", **RESTORE)
    assert report["memory_versions_conflicting"] == 1, arm
    heads = await _all(
        store, "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = ?", memory_id, "side"
    )
    assert heads == []
    if recorded:
        assert report["memory_branches_conflicting"] == 1


@pytest.mark.parametrize("inventory", ["empty", "deleted", "legacy"])
async def test_bundle_branch_inventory_controls_inference(backend, tmp_path, inventory):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    side = await _add_version(store, mid, 1)
    async with store.transactional() as tx:
        await store.memory_branches.upsert_memory_branch_head(tx, memory_id=mid, branch="side", head_version_id=side)
    root = tmp_path / "bundle"
    await _full_bundle(store, root)
    manifest_path = root / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text())
    if inventory == "deleted":
        _rewrite(root, charon.BRANCHES_SIDECAR, lambda row: row.update(deleted_at="2026-01-02T00:00:00Z"))
    elif inventory == "empty":
        (root / "_sidecars" / charon.BRANCHES_SIDECAR).write_text("")
        manifest["sidecars"]["memory_branches"]["count"] = 0
    else:
        del manifest["sidecars"]["memory_branches"]
        (root / "_sidecars" / charon.BRANCHES_SIDECAR).unlink()
    manifest_path.write_text(json.dumps(manifest))
    await _wipe(store, mid)
    report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert report["memory_versions_inserted"] == 2
    heads = await _all(store, "SELECT name FROM memory_branches WHERE memory_id = ?", mid)
    assert {row["name"] for row in heads} == ({"main", "side"} if inventory == "legacy" else set())


@pytest.mark.parametrize("link", ["parent_version_id", "merge_parents"])
@pytest.mark.parametrize("state", ["deleted", "withheld", "deleted_withheld"])
async def test_history_distinguishes_omitted_and_deleted_parents(backend, tmp_path, link, state):  # noqa: F811
    _, store = backend
    mid = _mid()
    await _add(store, mid)
    parent = await _add_version(store, mid, 1)
    child = await _add_version(store, mid, 2)
    root = tmp_path / "bundle"
    await _full_bundle(store, root)

    def history(row):
        if row["id"] == parent:
            if "withheld" in state:
                row["state"] = "withheld"
            else:
                row["version_num"] = None
        if row["id"] == child:
            row[link] = [parent] if link == "merge_parents" else parent

    _rewrite(root, charon.MEMORY_VERSIONS_SIDECAR, history)
    await _run(store, "DELETE FROM memory_versions WHERE memory_id = ? AND branch = 'side' AND version_num = 2", mid)
    if "deleted" in state:
        await _run(
            store,
            "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND branch = 'side'",
            mid,
        )
    report = await charon.import_bundle_to_backend(store, root, **RESTORE)
    assert report["memory_versions_inserted"] == int(state == "withheld")
    assert report.get("version_parents_omitted", 0) == int(state == "withheld")
    assert report.get("memory_versions_conflicting", 0) == int("deleted" in state)
