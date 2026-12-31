import asyncio
import json
from types import SimpleNamespace

import pytest

from mnemos.core import lifecycle
from mnemos.domain.mcp_audit_repo import persist_audit_record
from mnemos.mcp.tools._security import _mcp_log_tool_audit, drain_pending_audit_tasks
from mnemos.persistence.sqlite import SqliteBackend, _fetch_all, _fetch_val


@pytest.mark.asyncio
async def test_sqlite_tool_audit_persists_redacted_fields(tmp_path, monkeypatch):
    backend = SqliteBackend(tmp_path / "audit.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    await backend.open()
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
    monkeypatch.setattr("mnemos.core.replica_mode.replica_mode_enabled", lambda: False)
    try:
        _mcp_log_tool_audit(
            caller_id="alice", role="user", tool_name="search_memories",
            parameters={"query": "meeting notes"}, outcome="error", error_class="LookupError",
        )
        await drain_pending_audit_tasks()
        async with backend.transactional() as tx:
            [row] = await _fetch_all(tx.conn, "SELECT * FROM mcp_audit_log")
        assert row["caller_user_id"] == "alice"
        assert row["role"] == "user"
        assert row["tool"] == "search_memories"
        assert json.loads(row["parameter_shape"]) == {"query": {"type": "str", "length": 13}}
        assert row["outcome"] == "error"
        assert row["error_class"] == "LookupError"
        assert row["created_at"]
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_sqlite_audit_lock_wait_is_bounded(tmp_path, monkeypatch):
    backend = SqliteBackend(tmp_path / "audit.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    await backend.open()
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
    try:
        async with backend.transactional() as tx:
            assert await asyncio.wait_for(
                persist_audit_record(
                    caller_user_id="alice", role="user", tool="search_memories",
                    parameter_shape={}, outcome="success",
                ),
                timeout=2,
            ) is False
            assert await _fetch_val(tx.conn, "SELECT COUNT(*) FROM mcp_audit_log") == 0
    finally:
        await backend.close()
