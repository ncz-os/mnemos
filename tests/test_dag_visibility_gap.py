"""DAG routes honor live row and snapshot visibility independently."""

from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from mnemos.api.routes import dag
from mnemos.core import lifecycle
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.core.visibility import ACL_READ_BIT, ACL_WRITE_BIT
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend
from tests.persistence.test_version_access_contract import OWNER_CALLER, ROOT, _branch, _commits
from tests.persistence.test_version_read_visibility_contract import (
    GRANTEE, GROUP, NS, OUTSIDER, _caller, _grant_read, _insert, _memory_id, _purge, _update,
)

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("hidden", ["other-owner", "vault", "deleted"])
async def test_get_memory_log_does_not_bridge_invisible_parent(live_backend, monkeypatch, hidden):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    mid = _memory_id("dag-gap-" + hidden)
    user = OWNER_CALLER[1]
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "second commit"})
        first, second = await _commits(live_backend, mid)
        assert (await _branch(live_backend, mid, "old", user))["success"] is True
        await _update(live_backend, mid, {"content": "third commit"})
        _, _, third = await _commits(live_backend, mid)
        if hidden == "deleted":
            await _sql(
                live_backend, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND version_num = 2",
                (mid,),
            )
        elif hidden == "vault":
            await _sql(
                live_backend, "UPDATE memory_versions SET namespace = ? WHERE memory_id = ? AND version_num = 2",
                (VAULT_NAMESPACE, mid),
            )
        else:
            await _sql(
                live_backend, "UPDATE memory_versions SET owner_id = 'other' WHERE memory_id = ? AND version_num = 2",
                (mid,),
            )
        commits = await dag.get_memory_log(mid, user=user)
        assert [row.commit_hash for row in commits] == ([third] if hidden == "deleted" else [third, first])
        assert all(row.parent_hash is None for row in commits)
        assert (await dag.get_commit(mid, third, user=user)).parent_hash is None
        with pytest.raises(HTTPException) as refused:
            await dag.get_commit(mid, second, user=user)
        assert refused.value.status_code == 404
        assert [row.name for row in await dag.get_memory_branches(mid, user=user)] == ["main"]
        if hidden != "other-owner":
            assert [row.name for row in await dag.get_memory_branches(mid, user=ROOT)] == ["main"]

        await _sql(live_backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (mid,))
        for caller in (user, ROOT):
            for endpoint, args in ((dag.get_commit, (third,)), (dag.get_memory_branches, ()), (dag.get_memory_log, ())):
                with pytest.raises(HTTPException) as refused:
                    await endpoint(mid, *args, user=caller)
                assert refused.value.status_code == 404
    finally:
        await _purge(live_backend, mid)


async def test_dag_routes_use_group_and_acl_visibility(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setattr(dag, "record_history_read", AsyncMock())
    mid = _memory_id(f"dag-read-scope-{uuid4().hex[:12]}")
    acl_user, group_user, outsider = _caller(GRANTEE)[1], _caller("group-reader", (GROUP,))[1], _caller(OUTSIDER)[1]
    try:
        await _insert(live_backend, mid)
        await _sql(live_backend, "UPDATE memories SET group_id = ? WHERE id = ?", (GROUP, mid))
        await _update(live_backend, mid, {"content": "group content", "permission_mode": 640})
        first, second = await _commits(live_backend, mid)
        await _grant_read(live_backend, mid, f"user:{GRANTEE}")
        assert [row.commit_hash for row in await dag.get_memory_log(mid, user=acl_user)] == [second, first]
        assert [row.commit_hash for row in await dag.get_memory_log(mid, user=group_user)] == [second]
        commit = await dag.get_commit(mid, second, user=acl_user)
        assert (commit.commit_hash, commit.version_num, commit.parent_hash) == (second, 2, first)
        assert [(row.name, row.head_commit_hash) for row in await dag.get_memory_branches(mid, user=acl_user)] == [
            ("main", second),
        ]
        assert outsider.namespace == NS
        for endpoint, args in ((dag.get_commit, (second,)), (dag.get_memory_branches, ()), (dag.get_memory_log, ())):
            with pytest.raises(HTTPException) as refused:
                await endpoint(mid, *args, user=outsider)
            assert refused.value.status_code == 404
    finally:
        await _purge(live_backend, mid)


async def test_dag_snapshot_acl_requires_the_read_bit(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setattr(dag, "record_history_read", AsyncMock())
    mid = _memory_id(f"dag-acl-bit-{uuid4().hex[:12]}")
    reader = _caller(GRANTEE)[1]
    principal = f"user:{GRANTEE}"
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "public revision", "permission_mode": 644})
        first, second = await _commits(live_backend, mid)
        await _grant_read(live_backend, mid, principal)
        for perm, readable in ((ACL_WRITE_BIT, False), (ACL_READ_BIT, True), (ACL_READ_BIT | ACL_WRITE_BIT, True)):
            await _sql(
                live_backend, "UPDATE memory_acl SET perm = ? WHERE memory_id = ? AND principal = ?",
                (perm, mid, principal),
            )
            log = await dag.get_memory_log(mid, user=reader)
            assert [row.commit_hash for row in log] == ([second, first] if readable else [second])
            assert log[0].parent_hash == (first if readable else None)
            if readable:
                assert (await dag.get_commit(mid, first, user=reader)).version_num == 1
            else:
                with pytest.raises(HTTPException) as refused:
                    await dag.get_commit(mid, first, user=reader)
                assert refused.value.status_code == 404
    finally:
        await _purge(live_backend, mid)
