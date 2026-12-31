"""Historical version reads are journaled so stale answers can be traced.

``checkout_memory`` / ``get_memory_version`` and their REST routes write one
``memory.checkout`` journal entry per successful read, naming the version and
the head on main, never the content. Failed reads write nothing, and a failed
journal write never fails the read.
"""

from __future__ import annotations

import json

import pytest
import pytest_asyncio

import mnemos.core.lifecycle as lifecycle
from mnemos.api.history_access import HISTORY_READ_TOPIC
from mnemos.api.routes.versions import get_version
from mnemos.core.auth_context import UserContext
from mnemos.core.config import _reset_settings_for_tests
from mnemos.mcp.tools import dag as mcp_dag
from mnemos.persistence.sqlite import SqliteBackend, _execute, _fetch_one

pytestmark = pytest.mark.asyncio

ROOT = UserContext(user_id="root", group_ids=[], role="root", namespace="root", authenticated=True)
ALICE = UserContext(user_id="alice", group_ids=[], role="user", namespace="alice-ns", authenticated=True)
BOB = UserContext(user_id="bob", group_ids=[], role="user", namespace="bob-ns", authenticated=True)


def _install_backend_for_tools(monkeypatch, backend: SqliteBackend) -> None:
    monkeypatch.setattr(mcp_dag, "_get_persistence_backend", lambda: backend)


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path):
    _reset_settings_for_tests()
    from mnemos.core.config import get_settings

    backend = SqliteBackend(str(tmp_path / "history_read_test.db"), get_settings())
    await backend.open()

    conn = backend._conn
    await _execute(
        conn,
        "INSERT INTO memories (id, content, owner_id, namespace, permission_mode) "
        "VALUES ('m1', 'seed', 'alice', 'alice-ns', 7)",
    )
    await _execute(
        conn,
        "INSERT INTO memory_versions "
        "(id, memory_id, commit_hash, version_num, branch, content, change_type, "
        " snapshot_at, snapshot_by, owner_id, namespace, permission_mode, category) "
        "VALUES ('v1', 'm1', 'aaa111', 1, 'main', 'hello v1', 'create', "
        " '2026-05-02T00:00:00+00:00', 'alice', 'alice', 'alice-ns', 7, 'facts')",
    )
    await _execute(
        conn,
        "INSERT INTO memory_versions "
        "(id, memory_id, commit_hash, parent_version_id, version_num, branch, content, "
        " change_type, snapshot_at, snapshot_by, owner_id, namespace, permission_mode, category) "
        "VALUES ('v2', 'm1', 'bbb222', 'v1', 2, 'main', 'hello v2', 'update', "
        " '2026-05-03T00:00:00+00:00', 'alice', 'alice', 'alice-ns', 7, 'facts')",
    )
    head = await _fetch_one(
        conn,
        "SELECT id FROM memory_versions WHERE memory_id = 'm1' AND version_num = 2",
    )
    await _execute(
        conn,
        "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES ('m1', 'main', ?, 'alice')",
        (head["id"],),
    )
    await conn.commit()
    yield backend
    await backend.close()


async def _reads(backend: SqliteBackend, user: UserContext = ALICE) -> list[dict]:
    async with backend.transactional() as tx:
        rows = await backend.list_journal_entries(
            tx,
            owner_id=user.user_id,
            namespace=user.namespace,
            entry_date=None,
            topic=HISTORY_READ_TOPIC,
            search=None,
            limit=50,
        )
    entries = []
    for row in rows:
        entry = dict(row)
        if isinstance(entry["metadata"], str):
            entry["metadata"] = json.loads(entry["metadata"])
        entries.append(entry)
    return entries


async def test_checkout_of_old_version_is_recorded_as_stale(sqlite_backend, monkeypatch):
    _install_backend_for_tools(monkeypatch, sqlite_backend)
    result = await mcp_dag.tool_checkout_memory("m1", "aaa111", user=ALICE)
    assert result["success"] is True, result

    (entry,) = await _reads(sqlite_backend)
    assert entry["metadata"] == {
        "memory_id": "m1",
        "commit_hash": "aaa111",
        "version_num": 1,
        "branch": "main",
        "head_version_num": 2,
        "stale": True,
        "via": "mcp.checkout_memory",
    }
    assert "hello v1" not in entry["content"]


async def test_read_of_head_version_is_recorded_as_current(sqlite_backend, monkeypatch):
    _install_backend_for_tools(monkeypatch, sqlite_backend)
    result = await mcp_dag.tool_get_memory_version("m1", 2, user=ALICE)
    assert result["success"] is True, result

    (entry,) = await _reads(sqlite_backend)
    assert entry["metadata"]["stale"] is False
    assert entry["metadata"]["via"] == "mcp.get_memory_version"


async def test_rest_version_read_is_recorded(sqlite_backend, monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend, raising=False)
    version = await get_version("m1", 1, branch="main", user=ALICE)
    assert version.version_num == 1

    (entry,) = await _reads(sqlite_backend)
    assert entry["metadata"]["via"] == "rest.version"
    assert entry["metadata"]["commit_hash"] == "aaa111"
    assert entry["metadata"]["stale"] is True


async def test_refused_read_records_nothing(sqlite_backend, monkeypatch):
    _install_backend_for_tools(monkeypatch, sqlite_backend)
    result = await mcp_dag.tool_checkout_memory("m1", "aaa111", user=BOB)
    assert result["success"] is False

    assert await _reads(sqlite_backend, BOB) == []
    assert await _reads(sqlite_backend, ALICE) == []


async def test_journal_failure_does_not_fail_the_read(sqlite_backend, monkeypatch):
    _install_backend_for_tools(monkeypatch, sqlite_backend)

    async def _boom(*_args, **_kwargs):
        raise RuntimeError("journal unavailable")

    monkeypatch.setattr(sqlite_backend, "create_journal_entry", _boom)
    result = await mcp_dag.tool_checkout_memory("m1", "aaa111", user=ALICE)
    assert result["success"] is True, result
    assert result["content"] == "hello v1"
