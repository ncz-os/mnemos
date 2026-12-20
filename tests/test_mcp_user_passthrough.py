"""Regression tests for authenticated MCP transport user pass-through."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from unittest.mock import AsyncMock

import pytest

from mnemos.core.auth_context import UserContext
from tests.test_mcp_tool_registry_parity import (
    _fresh_import,
    _install_mcp_stubs,
    _mcp_request,
)


def _alice() -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role="user",
        namespace="alice-ns",
        authenticated=True,
    )


def test_stdio_dispatch_passes_authenticated_context_user(monkeypatch):
    _install_mcp_stubs(monkeypatch)
    mcp_server = _fresh_import("mnemos.mcp.stdio")
    from mnemos.mcp.tools import reset_mcp_backend_context, set_mcp_backend_context

    seen: dict[str, UserContext | None] = {}

    async def fake_execute_tool(_name, _arguments, user=None):
        seen["user"] = user
        return {"success": True, "user_id": user.user_id if user else None}

    monkeypatch.setattr(mcp_server, "execute_tool", fake_execute_tool)
    tokens = set_mcp_backend_context(
        api_key="alice-api-key",
        user_id="alice",
        role="user",
        namespace="alice-ns",
    )
    try:
        result = asyncio.run(mcp_server.app._call_tool_handler("get_stats", {}))
    finally:
        reset_mcp_backend_context(tokens)

    payload = json.loads(result[0].text)
    assert payload == {"success": True, "user_id": "alice"}
    assert seen["user"] is not None
    assert seen["user"].user_id == "alice"


def test_http_sse_dispatch_passes_authenticated_context_user(monkeypatch):
    _install_mcp_stubs(monkeypatch)
    monkeypatch.setenv("MNEMOS_MCP_TOKENS", "alice:alice-token:alice-api-key")
    monkeypatch.setenv("MNEMOS_MCP_AUTH_ENABLED", "true")  # enforced-auth path; edge default is off
    mcp_server = _fresh_import("mnemos.mcp.stdio")
    mcp_http = _fresh_import("mnemos.mcp.http")

    principal = mcp_http.TOKEN_PRINCIPALS["alice-token"]
    principal_id = mcp_http._principal_id(principal)
    mcp_http._principal_context_cache[principal_id] = mcp_http.MCPUserContext(
        user_id="alice",
        role="user",
        namespace="alice-ns",
    )
    seen: dict[str, UserContext | None] = {}

    async def fake_execute_tool(_name, _arguments, user=None):
        seen["user"] = user
        return {"success": True, "user_id": user.user_id if user else None}

    async def run_one_tool(*_args, **_kwargs):
        await mcp_http.app._call_tool_handler("get_stats", {})

    monkeypatch.setattr(mcp_server, "execute_tool", fake_execute_tool)
    monkeypatch.setattr(mcp_http.app, "run", run_one_tool)

    asyncio.run(mcp_http.handle_sse(_mcp_request(mcp_http, "alice-token")))

    assert seen["user"] is not None
    assert seen["user"].user_id == "alice"


class _FakeTransaction:
    pass


class _FakeMemoryRepository:
    def __init__(self):
        self._fetch_memory_log = AsyncMock(
            return_value=[
                {
                    "commit_hash": "abc123",
                    "version_num": 1,
                    "change_type": "create",
                    "category": "note",
                    "snapshot_at": datetime(2026, 5, 2, tzinfo=timezone.utc),
                    "snapshot_by": "alice",
                },
            ]
        )
        self._assert_memory_readable = AsyncMock()

    # The tool resolves ``memories.fetch_memory_log`` /
    # ``memories.assert_memory_readable`` on the facade each call, so the
    # repository exposes the SAME AsyncMock instance the test asserts on —
    # no duplicate aliases that could be asserted on by mistake.
    @property
    def fetch_memory_log(self):
        return self._fetch_memory_log

    @property
    def assert_memory_readable(self):
        return self._assert_memory_readable


class _FakeBackendFacade:
    """ABC-shaped facade: ``memories`` repository + ``transactional()``.

    The DAG tools call ``backend.memories.fetch_memory_log(tx, ...)`` and the
    read gate goes through ``backend.memories.assert_memory_readable`` (the
    same ABC surface the REST routes use), so the fake exposes one
    repository object with both methods.
    """

    def __init__(self):
        self._tx = _FakeTransaction()
        self.memories = _FakeMemoryRepository()

    @asynccontextmanager
    async def transactional(self):
        yield self._tx


@pytest.mark.asyncio
async def test_dag_log_memory_uses_persistence_abc_path_when_backend_exists(monkeypatch):
    import mnemos.core.lifecycle as lifecycle
    from mnemos.mcp.tools import dag as mcp_dag

    backend = _FakeBackendFacade()
    # The tool resolves the backend via the shared ``_get_persistence_backend``
    # helper (bound in ``mnemos.mcp.tools._runtime`` and re-exported into the
    # tool modules), which reads ``lifecycle._persistence_backend``. Patching
    # the lifecycle global reaches every tool module at once.
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend, raising=False)
    monkeypatch.setattr(mcp_dag, "_rest_get", AsyncMock())

    result = await mcp_dag.tool_log_memory(
        "mem_1234567890123_a1b2c3",
        user=_alice(),
    )

    mcp_dag._rest_get.assert_not_awaited()
    # Assert on the public ABC surface the tool actually calls. The
    # properties return the SAME AsyncMock instances the tool awaited,
    # so this is the same assertion — just stated against the contract
    # rather than against the fake's private storage.
    backend.memories.assert_memory_readable.assert_awaited_once()
    backend.memories.fetch_memory_log.assert_awaited_once()
    assert result["success"] is True
    assert result["commits"][0]["hash"] == "abc123"


@pytest.mark.asyncio
async def test_kronos_anomalies_reads_the_backend_series_when_user_is_present(monkeypatch):
    """With an authenticated user the tool reads the namespace's recall series
    directly through the backend ABC, not the REST route.

    KRONOS used to gate on a Postgres ``isinstance`` and then read
    ``_lc._pool``; it now reads ``backend.recall_series`` on any backend that
    advertises the capability. A SQLite backend with no rows is the honest
    empty answer, so the result is the zero-anomaly shape rather than a
    503 or an unsupported-backend error.
    """
    import mnemos.core.lifecycle as lc
    from mnemos.core.config import _reset_settings_for_tests, get_settings
    from mnemos.mcp.tools import kronos as mcp_kronos
    from mnemos.persistence.sqlite import SqliteBackend

    monkeypatch.setenv("MNEMOS_KRONOS_ENABLED", "true")
    _reset_settings_for_tests()
    monkeypatch.setattr(lc, "_pool", None, raising=False)
    backend = SqliteBackend(":memory:", get_settings())
    await backend.open()
    monkeypatch.setattr(lc, "_persistence_backend", backend, raising=False)
    monkeypatch.setattr(mcp_kronos, "_rest_get", AsyncMock())
    try:
        result = await mcp_kronos.tool_kronos_anomalies("alice-ns", user=_alice())
    finally:
        await backend.close()
        monkeypatch.delenv("MNEMOS_KRONOS_ENABLED", raising=False)
        _reset_settings_for_tests()

    mcp_kronos._rest_get.assert_not_awaited()
    # ``source`` names the series the answer came from. The repository path
    # reads the recall-event log first and, when it holds nothing for the
    # namespace, reports the counters fallback it used instead.
    assert result == {
        "success": True,
        "namespace": "alice-ns",
        "count": 0,
        "anomalies": [],
        "truncated": False,
        "source": "counters",
    }
