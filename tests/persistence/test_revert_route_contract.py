"""Memory reverts preserve visibility, branch state, and transactional history."""

import asyncio
import json
from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from mnemos.api.routes import versions
from mnemos.core import lifecycle
from mnemos.core.secret_detection import VAULT_NAMESPACE, VAULTED_METADATA_KEY
from mnemos.persistence.version_snapshot import new_version_id
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend
from tests.persistence.test_version_access_contract import OWNER_CALLER, ROOT, _branch
from tests.persistence.test_version_read_visibility_contract import (
    GROUP, NS, OTHER_GROUP, OTHER_NS, OUTSIDER, OWNER, _caller, _insert, _memory_id, _purge, _recorded, _update,
)

pytestmark = pytest.mark.asyncio
OWNER_USER = OWNER_CALLER[1]


async def _head(store, mid, branch="main"):
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return await ops.fetchone(
            "SELECT v.id, v.version_num, v.content, v.snapshot_by, v.parent_version_id, "
            "v.owner_id, v.namespace, v.permission_mode, v.group_id "
            "FROM memory_branches b JOIN memory_versions v ON v.id = b.head_version_id AND v.memory_id = b.memory_id "
            "WHERE b.memory_id = ? AND b.name = ?",
            mid, branch,
        )


async def _current(store, mid):
    async with store.transactional() as tx:
        return await store.memories.get_memory(tx, mid, visibility=VisibilityFilter.for_system(include_vault=True))


async def test_concurrent_main_reverts_follow_the_locked_head(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    mid = _memory_id("revert-concurrent")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        await _update(live_backend, mid, {"content": "text 3"})
        head_before = await _head(live_backend, mid)
        one, two = await asyncio.gather(
            versions.revert_memory(mid, 1, user=OWNER_USER),
            versions.revert_memory(mid, 2, user=OWNER_USER),
        )
        assert "text 1" in one.content and "text 2" in two.content
        head = await _head(live_backend, mid)
        assert (head["version_num"], head["snapshot_by"]) == (5, OWNER)
        assert (await _current(live_backend, mid))["content"] == head["content"]
        async with live_backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            fourth = await ops.fetchone(
                "SELECT id, parent_version_id FROM memory_versions "
                "WHERE memory_id = ? AND branch = 'main' AND version_num = 4", mid,
            )
        assert head["parent_version_id"] == fourth["id"]
        assert fourth["parent_version_id"] == head_before["id"]
    finally:
        await _purge(live_backend, mid)


async def test_main_revert_rolls_back_if_audit_write_fails(live_backend, monkeypatch):
    from mnemos.audit import route_helper

    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    mid = _memory_id("revert-audit")
    calls = []

    async def refuse(tx, **entry):
        calls.append(entry)
        raise RuntimeError("audit write failed")

    monkeypatch.setattr(route_helper, "write_transaction_audit", refuse)
    user = replace(OWNER_USER, agent_id="test-agent")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        before = await _head(live_backend, mid)
        with pytest.raises(RuntimeError, match="audit write failed"):
            await versions.revert_memory(mid, 1, user=user)
        assert [(c["snapshot"]["content"], c["writer_id"], c["actor"]) for c in calls] == [("text 1", OWNER, "test-agent")]
        assert (await _current(live_backend, mid))["content"] == "text 2"
        assert await _head(live_backend, mid) == before
    finally:
        await _purge(live_backend, mid)


@pytest.mark.parametrize("designation", ["namespace", "metadata"])
async def test_revert_keeps_vault_and_deleted_versions_out_of_ordinary_memories(live_backend, monkeypatch, designation):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    mid = _memory_id(f"revert-vault-{designation}-{uuid4().hex[:12]}")
    namespace = VAULT_NAMESPACE if designation == "namespace" else NS
    metadata = json.dumps({VAULTED_METADATA_KEY: True} if designation == "metadata" else {})
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        await _sql(
            live_backend,
            "UPDATE memory_versions SET namespace = ?, metadata = ? WHERE memory_id = ? AND version_num = 1",
            (namespace, metadata, mid),
        )
        before = await _head(live_backend, mid)
        for caller, status in ((OWNER_USER, 404), (ROOT, 409)):
            with pytest.raises(HTTPException) as refused:
                await versions.revert_memory(mid, 1, user=caller)
            assert refused.value.status_code == status
        assert (await _current(live_backend, mid))["content"] == "text 2"
        assert await _head(live_backend, mid) == before
        assert len(await _recorded(live_backend, mid)) == 2
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 2, user=_caller("other")[1])
        assert refused.value.status_code == 404
        await _sql(
            live_backend,
            "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND version_num = 1",
            (mid,),
        )
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 1, user=ROOT)
        assert refused.value.status_code == 404
        assert (await _current(live_backend, mid))["content"] == "text 2"
        await _sql(live_backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (mid,))
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 2, user=ROOT)
        assert refused.value.status_code == 404
    finally:
        await _purge(live_backend, mid)


@pytest.mark.parametrize("head_group", [None, GROUP], ids=["no-group", "with-group"])
async def test_feature_revert_uses_the_visible_head_scope_and_preserves_deleted_numbers(
    live_backend, monkeypatch, head_group,
):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    mid = _memory_id(f"revert-feature-{uuid4().hex[:12]}")
    try:
        await _insert(live_backend, mid, permission_mode=644)
        assert (await _branch(live_backend, mid, "draft", OWNER_USER))["success"]
        async with live_backend.transactional() as tx:
            repo = live_backend.memory_versions
            ids = [new_version_id() for _ in range(3)]
            for number, version_id in enumerate(ids, start=1):
                assert await repo.insert_memory_version(
                    tx, version_id=version_id, memory_id=mid, branch="draft", version_num=number,
                    content=f"draft {number}", category="solutions", subcategory=None, verbatim_content=None,
                    metadata_json="{}", owner_id=OUTSIDER if number == 1 else OWNER,
                    namespace=NS, permission_mode=644 if number == 1 else 600,
                    group_id=OTHER_GROUP if number == 1 else head_group,
                    source_model=None, source_provider=None, source_session=None, source_agent=None,
                    snapshot_at=None, snapshot_by=OWNER, change_type="update",
                    commit_hash=None, parent_version_id=ids[number - 2] if number > 1 else None, merge_parents=None,
                ) == "INSERT 0 1"
            await live_backend.memory_branches.upsert_memory_branch_head(
                tx, memory_id=mid, branch="draft", head_version_id=ids[1],
            )
        await _sql(live_backend, "UPDATE memories SET group_id = 'live-group' WHERE id = ?", (mid,))
        await _sql(
            live_backend,
            "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP "
            "WHERE memory_id = ? AND branch = 'draft' AND version_num = 3",
            (mid,),
        )
        await _sql(
            live_backend,
            "UPDATE memory_versions SET owner_id = ? WHERE memory_id = ? AND branch = 'draft' AND version_num = 2",
            (OUTSIDER, mid),
        )
        before = await _head(live_backend, mid, "draft")
        recorded_count = len(await _recorded(live_backend, mid))
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 1, branch="draft", user=OWNER_USER)
        assert refused.value.status_code == 404
        assert refused.value.detail == "Branch 'draft' not found"
        assert await _head(live_backend, mid, "draft") == before
        assert len(await _recorded(live_backend, mid)) == recorded_count
        await _sql(
            live_backend,
            "UPDATE memory_versions SET owner_id = ? WHERE memory_id = ? AND branch = 'draft' AND version_num = 2",
            (OWNER, mid),
        )
        live = await versions.revert_memory(mid, 1, branch="draft", user=OWNER_USER)
        assert "text 1" in live.content
        head = await _head(live_backend, mid, "draft")
        assert (head["version_num"], head["content"], str(head["parent_version_id"])) == (4, "draft 1", ids[1])
        assert (head["owner_id"], head["namespace"], head["permission_mode"], head["group_id"]) == (
            OWNER, NS, 600, head_group,
        )
        assert (await _head(live_backend, mid))["version_num"] == 1
        assert (await _current(live_backend, mid))["content"] == "text 1"
        assert [
            row.version_num for row in await versions.list_versions(mid, branch="draft", user=_caller(OUTSIDER)[1])
        ] == [1]
    finally:
        await _purge(live_backend, mid)


async def test_main_revert_requires_an_aligned_head_and_leaves_noop_history_in_place(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    mid = _memory_id("revert-head")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        before = await _head(live_backend, mid)
        await versions.revert_memory(mid, 2, user=OWNER_USER)
        assert await _head(live_backend, mid) == before

        await _sql(
            live_backend,
            "UPDATE memory_versions SET content = 'different content' WHERE memory_id = ? AND version_num = 2",
            (mid,),
        )
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 1, user=OWNER_USER)
        assert refused.value.status_code == 409
        assert "drifted" in refused.value.detail

        await _sql(live_backend, "DELETE FROM memory_branches WHERE memory_id = ? AND name = 'main'", (mid,))
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 1, user=OWNER_USER)
        assert refused.value.status_code == 409
        assert "HEAD missing" in refused.value.detail
        assert (await _current(live_backend, mid))["content"] == "text 2"
    finally:
        await _purge(live_backend, mid)


async def test_main_revert_restores_content_and_records_a_version(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setattr(versions, "record_history_read", AsyncMock())
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    mid = _memory_id(f"revert-roundtrip-{uuid4().hex[:12]}")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        before = await _head(live_backend, mid)
        cases = (
            (mid, 99, OWNER_USER, f"Version 99 not found for memory {mid} on branch 'main'"),
            (mid + "-missing", 1, OWNER_USER, f"Memory {mid}-missing not found"),
            (mid, 1, _caller(OUTSIDER)[1], f"Memory {mid} not found"),
            (mid, 1, replace(OWNER_USER, namespace=OTHER_NS), f"Memory {mid} not found"),
        )
        for target, number, user, detail in cases:
            with pytest.raises(HTTPException) as refused:
                await versions.revert_memory(target, number, user=user)
            assert refused.value.status_code == 404
            assert refused.value.detail == detail
        assert (await _current(live_backend, mid))["content"] == "text 2"
        assert await _head(live_backend, mid) == before
        assert [row[0] for row in await _recorded(live_backend, mid)] == [1, 2]

        result = await versions.revert_memory(mid, 1, user=replace(ROOT, namespace=OTHER_NS))
        assert "text 1" in result.content
        assert (await _current(live_backend, mid))["content"] == "text 1"
        head = await _head(live_backend, mid)
        assert (head["version_num"], head["parent_version_id"], head["snapshot_by"]) == (3, before["id"], ROOT.user_id)
        listed = await versions.list_versions(mid, branch="main", user=OWNER_USER)
        assert [row.version_num for row in listed] == [1, 2, 3]
        assert "text 1" in (await versions.get_version(mid, 3, branch="main", user=OWNER_USER)).content
    finally:
        await _purge(live_backend, mid)


async def test_main_revert_uses_the_source_snapshots_group(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    mid = _memory_id(f"revert-group-{uuid4().hex[:12]}")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        await _sql(
            live_backend,
            "UPDATE memory_versions SET owner_id = ?, permission_mode = 640, group_id = ? "
            "WHERE memory_id = ? AND version_num = 1",
            (OUTSIDER, GROUP, mid),
        )
        with pytest.raises(HTTPException) as refused:
            await versions.revert_memory(mid, 1, user=OWNER_USER)
        assert refused.value.status_code == 404
        result = await versions.revert_memory(mid, 1, user=replace(OWNER_USER, group_ids=[GROUP]))
        assert "text 1" in result.content
    finally:
        await _purge(live_backend, mid)


@pytest.mark.parametrize("live_backend", ["sqlite"], indirect=True)
async def test_sqlite_revert_rolls_back_if_snapshot_write_fails(live_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    mid = _memory_id(f"revert-snapshot-{uuid4().hex[:12]}")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "text 2"})
        before = await _head(live_backend, mid)

        async def fail_snapshot(self, tx, **kwargs):
            row = await self.get_memory(tx, mid, visibility=VisibilityFilter.for_system())
            assert row["content"] == "text 1"
            raise RuntimeError("snapshot write failed")

        monkeypatch.setattr(type(live_backend.memories), "_write_version_snapshot", fail_snapshot)
        with pytest.raises(RuntimeError, match="snapshot write failed"):
            await versions.revert_memory(mid, 1, user=OWNER_USER)
        assert (await _current(live_backend, mid))["content"] == "text 2"
        assert await _head(live_backend, mid) == before
        assert [row[0] for row in await _recorded(live_backend, mid)] == [1, 2]
    finally:
        await _purge(live_backend, mid)
