"""Restoring version history that covers part of a file, or carries foreign ids.

Memories created before an engine recorded history have no versions, so an
export can carry history for some of its records only, and engines have minted
version ids that are not UUIDs. A trusted restore accepts both. Runs on SQLite
always, and on each other engine whose DSN variable is set.
"""

from __future__ import annotations

import uuid

import pytest
from fastapi import HTTPException

from tests.persistence.test_memory_origin_contract import live_backend as live_backend
from tests.test_portability_fixes_r2_cross_backend import ROOT_USER, _all, _envelope, _import, _mid, _record


def _version(record_id: str, number: int, version_id: str, *, parent: str | None = None, **extra) -> dict:
    return {
        "id": version_id,
        "record_id": record_id,
        "version_num": number,
        "content": f"text {number}",
        "category": "facts",
        "metadata": {},
        "owner_id": "alice",
        "namespace": "work",
        "permission_mode": 600,
        "snapshot_at": "2026-12-01T00:00:00+00:00",
        "change_type": "create" if number == 1 else "update",
        "commit_hash": uuid.uuid4().hex,
        "parent_version_id": parent,
        "branch": "main",
        **extra,
    }


async def _versions(store, memory_id: str) -> list[dict]:
    return await _all(
        store,
        "SELECT id, version_num, content, group_id, parent_version_id FROM memory_versions "
        "WHERE memory_id = ? ORDER BY version_num",
        memory_id,
    )


async def _head(store, memory_id: str) -> str:
    rows = await _all(
        store, "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = 'main'", memory_id
    )
    assert len(rows) == 1
    return str(rows[0]["head_version_id"])


@pytest.mark.asyncio
async def test_foreign_head_without_commit_hash_can_be_restored_twice(live_backend):
    from mnemos.persistence.worker_lifecycle import backend_dialect

    mid, version = _mid(), str(uuid.uuid4())

    def envelope():
        head = _version(mid, 1, version, metadata={"commit_message": "Initial snapshot"})
        del head["commit_hash"]
        return _envelope([_record(mid, "text 1", owner_id="alice", namespace="work")], memory_versions=[head])

    first = await _import(live_backend, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (first.imported, first.sidecars_failed) == (1, {}), first.errors
    again = await _import(live_backend, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (again.skipped, again.sidecars_failed) == (1, {}), again.errors
    assert again.sidecars_skipped == {"memory_versions": 1}
    async with live_backend.transactional() as tx:
        row = await live_backend.memory_versions.fetch_memory_version_by_id(tx, version)
    assert row["verbatim_content"] == "text 1"
    if backend_dialect(live_backend) == "postgres":
        assert len(row["commit_hash"]) == 64
    else:
        assert row["commit_hash"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [{"verbatim_content": None}, {"metadata": {"different": True}}])
async def test_foreign_head_with_a_conflicting_field_rolls_back(live_backend, change):
    mid = _mid()
    envelope = _envelope(
        [_record(mid, "text 1", owner_id="alice", namespace="work")],
        memory_versions=[_version(mid, 1, str(uuid.uuid4()), **change)],
    )
    with pytest.raises(HTTPException) as conflict:
        await _import(live_backend, envelope, user=ROOT_USER, preserve_owner=True)
    assert conflict.value.status_code == 500 and "diverges" in conflict.value.detail
    assert await _versions(live_backend, mid) == []


@pytest.mark.asyncio
async def test_records_without_history_are_restored_beside_records_with_it(live_backend):
    store = live_backend
    recorded, unrecorded = _mid(), _mid()
    owner = {"owner_id": "alice", "namespace": "work"}
    first, second = str(uuid.uuid4()), str(uuid.uuid4())

    def envelope():
        return _envelope(
            # The record with history comes first: order must not matter.
            [
                _record(recorded, "text 2", **owner),
                _record(unrecorded, "no history", group_id="team", permission_mode=640, **owner),
            ],
            memory_versions=[
                _version(recorded, 1, first, commit_hash="a" * 32 + recorded),
                _version(recorded, 2, second, parent=first, commit_hash="b" * 32 + recorded),
            ],
        )

    stats = await _import(store, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.failed) == (2, 0), stats.errors
    assert [str(row["id"]) for row in await _versions(store, recorded)] == [first, second]
    assert await _head(store, recorded) == second

    # The record without history gets the initial version any new memory has,
    # under the group the restore gave the memory.
    (initial,) = await _versions(store, unrecorded)
    assert (int(initial["version_num"]), initial["content"], initial["group_id"]) == (1, "no history", "team")
    assert await _head(store, unrecorded) == str(initial["id"])

    again = await _import(store, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (again.imported, again.failed, again.sidecars_failed) == (0, 0, {}), again.errors
    assert len(await _versions(store, unrecorded)) == 1


@pytest.mark.asyncio
async def test_feature_history_preserves_the_initial_main_head(live_backend):
    mid, draft = _mid(), str(uuid.uuid4())
    envelope = _envelope(
        [_record(mid, "current", owner_id="alice", namespace="work")],
        memory_versions=[_version(mid, 1, draft, branch="draft")],
    )
    stats = await _import(live_backend, envelope, user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.sidecars_failed) == (1, {}), stats.errors
    main = await _head(live_backend, mid)
    assert {str(row["id"]): row["content"] for row in await _versions(live_backend, mid)} == {
        main: "current", draft: "text 1"
    }


@pytest.mark.asyncio
async def test_version_ids_of_another_shape_are_restored_with_their_links(live_backend):
    store = live_backend
    memory_id = _mid()
    first, second = f"mv_{uuid.uuid4().hex}", f"mv_{uuid.uuid4().hex}"

    def envelope():
        return _envelope(
            [_record(memory_id, "text 2", owner_id="alice", namespace="work")],
            memory_versions=[
                _version(memory_id, 1, first, commit_hash="c" * 32 + memory_id),
                _version(memory_id, 2, second, parent=first, merge_parents=[first], commit_hash="d" * 32 + memory_id),
            ],
        )

    stats = await _import(store, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (stats.imported, stats.failed, stats.sidecars_failed) == (1, 0, {}), stats.errors
    old, new = await _versions(store, memory_id)
    assert str(new["parent_version_id"]) == str(old["id"])
    assert await _head(store, memory_id) == str(new["id"])

    again = await _import(store, envelope(), user=ROOT_USER, preserve_owner=True)
    assert (again.imported, again.failed, again.sidecars_failed) == (0, 0, {}), again.errors
    assert len(await _versions(store, memory_id)) == 2
