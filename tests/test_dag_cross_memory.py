"""Commit and branch reads require a same-memory version."""

import pytest

from mnemos.api.routes import dag
from mnemos.core import lifecycle
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import live_backend as live_backend
from tests.persistence.test_version_access_contract import OWNER_CALLER, ROOT, _branch, _commits
from tests.persistence.test_version_read_visibility_contract import _insert, _memory_id, _purge, _update

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("user", [ROOT, OWNER_CALLER[1]], ids=["root", "owner"])
async def test_get_commit_suppresses_cross_memory_parent_hash(live_backend, monkeypatch, user):
    monkeypatch.setattr(lifecycle, "_persistence_backend", live_backend)
    outer, foreign = _memory_id("dag-outer"), _memory_id("dag-foreign")
    try:
        await _insert(live_backend, outer)
        await _insert(live_backend, foreign)
        await _update(live_backend, outer, {"content": "second commit"})
        _, child = await _commits(live_backend, outer)
        assert (await _branch(live_backend, outer, "other", user))["success"] is True
        async with live_backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            # Bind the foreign ID so the version update needs no self-referencing subquery.
            (foreign_version,) = await ops.fetchall(
                "SELECT id FROM memory_versions WHERE memory_id = ? AND branch = 'main' AND version_num = 1",
                foreign,
            )
            foreign_id = foreign_version["id"]
            updated_parent = await ops.execute(
                "UPDATE memory_versions SET parent_version_id = ? "
                "WHERE memory_id = ? AND branch = 'main' AND version_num = 2",
                foreign_id, outer,
            )
            updated_head = await ops.execute(
                "UPDATE memory_branches SET head_version_id = ? WHERE memory_id = ? AND name = 'other'",
                foreign_id, outer,
            )
            assert (updated_parent, updated_head) == (1, 1)
        assert (await dag.get_commit(outer, child, user=user)).parent_hash is None
        assert [row.name for row in await dag.get_memory_branches(outer, user=user)] == ["main"]
        assert [row.commit_hash for row in await dag.get_memory_log(outer, user=user)] == [child]
    finally:
        await _purge(live_backend, outer, foreign)
