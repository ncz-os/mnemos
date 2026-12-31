"""REST history reads through the configured persistence backend."""

from dataclasses import replace
from datetime import datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from mnemos.api.routes import dag, kg, versions
from mnemos.core import lifecycle, replica_mode
from mnemos.domain.models import KGTripleCreate, KGTripleUpdate
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend
from tests.persistence.test_version_access_contract import ROOT, _commits
from tests.persistence.test_version_read_visibility_contract import (
    GROUP, OTHER_NS, OUTSIDER, OWNER, _caller, _grant_read, _insert, _memory_id, _purge, _update,
)

pytestmark = pytest.mark.asyncio


@pytest.fixture
def history_backend(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setattr(dag, "record_history_read", AsyncMock())
    monkeypatch.setattr(versions, "record_history_read", AsyncMock())
    return live_backend


@pytest.mark.parametrize("access", ["owner", "group", "world", "federation", "acl"])
async def test_numbered_history_uses_full_live_visibility(history_backend, access):
    mid = _memory_id(f"history-{access}-{uuid4().hex[:12]}")
    mode = {"group": 640, "world": 644}.get(access, 600)
    groups = (GROUP,) if access in {"group", "acl"} else ()
    user = _caller(OWNER if access == "owner" else OUTSIDER, groups)[1]
    try:
        await _insert(history_backend, mid, permission_mode=mode)
        if access == "group":
            await _sql(history_backend, "UPDATE memories SET group_id = ? WHERE id = ?", (GROUP, mid))
        await _update(history_backend, mid, {"content": "text 2"})
        if access == "group":
            await _sql(history_backend, "UPDATE memory_versions SET group_id = ? WHERE memory_id = ?", (GROUP, mid))
        elif access == "federation":
            # Public snapshots still require access to the private live row.
            await _sql(history_backend, "UPDATE memory_versions SET permission_mode = 644 WHERE memory_id = ?", (mid,))
            with pytest.raises(HTTPException) as refused:
                await versions.list_versions(mid, branch="main", user=user)
            assert refused.value.status_code == 404
            await _sql(history_backend, "UPDATE memories SET federation_source = ? WHERE id = ?", ("test-peer", mid))
        elif access == "acl":
            await _grant_read(history_backend, mid, f"group:{GROUP}")

        listed = await versions.list_versions(mid, branch="main", user=user)
        assert [row.version_num for row in listed] == [1, 2]
        version = await versions.get_version(mid, 1, branch="main", user=user)
        assert "text 1" in version.content
        diff = await versions.diff_versions(mid, 1, 2, branch="main", user=user)
        assert "-text 1" in diff.diff
        assert "+text 2" in diff.diff
        with pytest.raises(HTTPException) as refused:
            await versions.list_versions(mid, branch="main", user=replace(user, namespace=OTHER_NS))
        assert refused.value.status_code == 404
    finally:
        await _purge(history_backend, mid)


async def test_history_and_kg_routes_return_503_without_persistence(monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", None)
    monkeypatch.setattr(replica_mode, "_replica", False)
    owner = _caller(OWNER)[1]
    for endpoint, args, kwargs in (
        (dag.get_memory_log, ("memory",), {}),
        (dag.get_memory_branches, ("memory",), {}),
        (dag.get_commit, ("memory", "hash"), {}),
        (versions.revert_memory, ("memory", 1), {}),
        (kg.create_triple, (KGTripleCreate(subject="person", predicate="visits", object="place"),), {}),
        (kg.list_triples, (), {}),
        (kg.get_timeline, ("person",), {}),
        (kg.update_triple, ("triple", KGTripleUpdate(object="park")), {}),
        (kg.delete_triple, ("triple",), {}),
    ):
        with pytest.raises(HTTPException) as unavailable:
            await endpoint(*args, user=owner, **kwargs)
        assert unavailable.value.status_code == 503
        assert unavailable.value.detail == "Persistence backend not available"


async def test_history_routes_hide_foreign_and_missing_memories(history_backend):
    mid = _memory_id(f"history-tenancy-{uuid4().hex[:12]}")
    owner = _caller(OWNER)[1]
    root = replace(ROOT, namespace=OTHER_NS)
    try:
        await _insert(history_backend, mid)
        (commit_hash,) = await _commits(history_backend, mid)
        for endpoint, args, kwargs in (
            (dag.get_memory_log, (), {}),
            (dag.get_memory_branches, (), {}),
            (dag.get_commit, (commit_hash,), {}),
            (versions.list_versions, (), {"branch": "main"}),
            (versions.get_version, (1,), {"branch": "main"}),
            (versions.diff_versions, (1, 1), {"branch": "main"}),
        ):
            assert await endpoint(mid, *args, user=root, **kwargs)
            for user in (_caller(OUTSIDER)[1], replace(owner, namespace=OTHER_NS)):
                with pytest.raises(HTTPException) as foreign:
                    await endpoint(mid, *args, user=user, **kwargs)
                with pytest.raises(HTTPException) as missing:
                    await endpoint(mid + "-missing", *args, user=user, **kwargs)
                assert foreign.value.status_code == missing.value.status_code == 404
                assert foreign.value.detail.replace(mid, "<id>") == missing.value.detail.replace(
                    mid + "-missing", "<id>"
                )
    finally:
        await _purge(history_backend, mid)


async def test_dag_routes_round_trip_branch_and_commit(history_backend):
    mid = _memory_id(f"dag-roundtrip-{uuid4().hex[:12]}")
    owner = _caller(OWNER)[1]
    try:
        await _insert(history_backend, mid)
        await _update(history_backend, mid, {"content": "text 2"})
        latest, initial = await dag.get_memory_log(mid, user=owner)
        assert [latest.version_num, initial.version_num] == [2, 1]
        assert [latest.change_type, initial.change_type] == ["update", "create"]
        assert latest.parent_hash == initial.commit_hash
        assert initial.parent_hash is None
        assert "text 2" in latest.content
        assert datetime.fromisoformat(latest.snapshot_at)

        (main,) = await dag.get_memory_branches(mid, user=owner)
        assert (main.name, main.head_commit_hash) == ("main", latest.commit_hash)
        assert datetime.fromisoformat(main.created_at)
        assert await dag.get_commit(mid, latest.commit_hash, user=owner) == latest
        with pytest.raises(HTTPException) as missing_branch:
            await dag.get_memory_log(mid, branch="missing", user=owner)
        assert missing_branch.value.status_code == 404
        with pytest.raises(HTTPException) as missing_commit:
            await dag.get_commit(mid, uuid4().hex, user=owner)
        assert missing_commit.value.status_code == 404

        # A cycle does not repeat either commit or prevent the requested page.
        async with history_backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            head_id = await ops.scalar(
                "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = 'main'", mid,
            )
            await ops.execute(
                "UPDATE memory_versions SET parent_version_id = ? WHERE memory_id = ? AND version_num = 1",
                head_id, mid,
            )
        assert [row.commit_hash for row in await dag.get_memory_log(mid, user=owner)] == [
            latest.commit_hash, initial.commit_hash,
        ]
        assert [row.commit_hash for row in await dag.get_memory_log(mid, limit=1, user=owner)] == [
            latest.commit_hash,
        ]
    finally:
        await _purge(history_backend, mid)
