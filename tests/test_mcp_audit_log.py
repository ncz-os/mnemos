"""Tests for MCP audit logging and persistence across backends."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from mnemos.persistence.mcp_audit import MCPAuditWriter
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import live_backend as live_backend


# ---------------------------------------------------------------------------
# Migration list sync (regression for #143 follow-up)
# ---------------------------------------------------------------------------


def test_mcp_audit_log_migration_in_postgres_list():
    """The new v5_3_4 migration must be in the canonical postgres
    list (matched by tests/test_migration_lists_sync.py)."""
    from pathlib import Path
    from tests.test_migration_lists_sync import EXPECTED_MIGRATIONS

    assert "migrations_v5_3_4_mcp_audit_log.sql" in EXPECTED_MIGRATIONS
    repo_root = Path(__file__).resolve().parents[1]
    assert (repo_root / "mnemos" / "db_migrations" / "migrations_v5_3_4_mcp_audit_log.sql").exists()


def test_mcp_audit_log_migration_in_sqlite_list():
    """The SQLite parallel migration must be in the SQLite list."""
    from pathlib import Path
    from tests.test_migration_lists_sync import EXPECTED_SQLITE_MIGRATIONS

    assert "migrations_v5_3_4_mcp_audit_log_sqlite.sql" in EXPECTED_SQLITE_MIGRATIONS
    repo_root = Path(__file__).resolve().parents[1]
    assert (repo_root / "mnemos" / "db_migrations" / "migrations_sqlite" / "migrations_v5_3_4_mcp_audit_log_sqlite.sql").exists()


# Repository writes
# ---------------------------------------------------------------------------


class _AuditBackend:
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def transactional(self):
        yield SimpleNamespace(conn=self.conn)


class _StubPgConn:
    def __init__(self):
        self.calls = []

    async def execute(self, sql, *args):
        self.calls.append((sql, args))
        return "INSERT 0 1"


class _StubDbapiCursor:
    rowcount = 1

    def __init__(self):
        self.calls = []
        self.closed = False

    async def execute(self, sql, args):
        self.calls.append((sql, args))

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["called", "success", "failure", "error", "denied", "root_bypass"])
async def test_postgres_audit_record_fields(outcome):
    conn = _StubPgConn()
    await MCPAuditWriter(_AuditBackend(conn), "postgres").write(
        caller_user_id="alice", role="user", tool="search_memories",
        parameter_shape={"query": {"type": "str", "length": 5}}, outcome=outcome, error_class="ToolError",
    )
    [(sql, args)] = conn.calls
    assert "INSERT INTO mcp_audit_log" in sql
    assert "$4::jsonb" in sql
    assert args[:3] == ("alice", "user", "search_memories")
    assert json.loads(args[3]) == {"query": {"type": "str", "length": 5}}
    assert args[4:] == (outcome, "ToolError")


@pytest.mark.asyncio
@pytest.mark.parametrize(("dialect", "markers"), [("oracle", ":1, :2, :3, :4"), ("db2", "?, ?, ?, ?")])
async def test_compatible_audit_record_fields(dialect, markers):
    cursor = _StubDbapiCursor()
    backend = _AuditBackend(SimpleNamespace(cursor=lambda: cursor))
    await MCPAuditWriter(backend, dialect).write(
        caller_user_id="alice", role="user", tool="create_memory",
        parameter_shape={"content": {"type": "str", "length": 20}}, outcome="success",
    )
    [(sql, parameters)] = cursor.calls
    assert f"VALUES ({markers})" in sql
    assert parameters[1] == "create_memory"
    assert json.loads(parameters[2]) == {
        "caller_user_id": "alice", "role": "user",
        "parameter_shape": {"content": {"type": "str", "length": 20}},
    }
    assert json.loads(parameters[3]) == {"outcome": "success", "error_class": None}
    assert cursor.closed


@pytest.mark.asyncio
async def test_mysql_family_audit_record_fields():
    cursor = _StubDbapiCursor()
    backend = _AuditBackend(SimpleNamespace(cursor=lambda: cursor))
    await MCPAuditWriter(backend, "mysql").write(
        caller_user_id="alice", role="user", tool="search_memories", parameter_shape={}, outcome="denied",
    )
    [(sql, parameters)] = cursor.calls
    assert "INSERT INTO mcp_audit_log" in sql
    assert "VALUES (%s, %s, %s, %s, %s, %s, %s)" in sql
    assert parameters[1:] == ("alice", "user", "search_memories", "{}", "denied", None)
    assert cursor.closed


@pytest.mark.asyncio
async def test_insert_audit_record_rejects_invalid_outcome():
    conn = _StubPgConn()
    with pytest.raises(ValueError, match="invalid mcp_audit_log outcome"):
        await MCPAuditWriter(_AuditBackend(conn), "postgres").write(
            caller_user_id="alice", role="user", tool="search_memories", parameter_shape={}, outcome="invalid",
        )
    assert conn.calls == []


def _decoded_json(value: Any) -> Any:
    """Read either serialized JSON or the driver's decoded value."""
    if isinstance(value, (str, bytes, bytearray)):
        return json.loads(value)
    return value


@pytest.mark.asyncio
async def test_audit_facade_commits_records(live_backend):  # noqa: F811
    backend = live_backend
    tool = f"audit_{uuid4().hex}"
    shape = {"query": {"type": "str", "length": 5}}
    assert backend.supports_mcp_audit
    try:
        await backend.mcp_audit.write(
            caller_user_id="alice", role="user", tool=tool, parameter_shape=shape, outcome="success",
        )
        async with backend.transactional() as tx:
            dialect = transaction_dialect(tx)
            ops = _Ops(tx, dialect)
            if dialect in {"oracle", "db2"}:
                row = await ops.fetchone("SELECT request, response FROM mcp_audit_log WHERE tool_name = ?", tool)
                assert row is not None
                assert _decoded_json(row["request"]) == {
                    "caller_user_id": "alice", "role": "user", "parameter_shape": shape,
                }
                assert _decoded_json(row["response"]) == {"outcome": "success", "error_class": None}
            else:
                row = await ops.fetchone(
                    "SELECT caller_user_id, parameter_shape, outcome FROM mcp_audit_log WHERE tool = ?", tool,
                )
                assert row is not None
                assert _decoded_json(row["parameter_shape"]) == shape
                assert row["caller_user_id"] == "alice"
                assert row["outcome"] == "success"
    finally:
        async with backend.transactional() as tx:
            dialect = transaction_dialect(tx)
            statement = (
                "DELETE FROM mcp_audit_log WHERE tool_name = ?" if dialect in {"oracle", "db2"}
                else "DELETE FROM mcp_audit_log WHERE tool = ?"
            )
            await _Ops(tx, dialect).execute(statement, tool)


# ---------------------------------------------------------------------------


def test_postgres_migration_creates_mcp_audit_log_table():
    """Schema includes the table + indexes + outcome CHECK."""
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_v5_3_4_mcp_audit_log.sql").read_text()
    assert "CREATE TABLE IF NOT EXISTS mcp_audit_log" in sql
    assert "parameter_shape JSONB NOT NULL DEFAULT '{}'::jsonb" in sql
    # Outcome CHECK constraint matches VALID_OUTCOMES in the repo.
    assert "outcome IN (" in sql
    for outcome in ("called", "success", "failure", "error", "denied", "root_bypass"):
        assert f"'{outcome}'" in sql
    # Three indexes for common operator queries.
    assert "idx_mcp_audit_log_created_desc" in sql
    assert "idx_mcp_audit_log_caller_created_desc" in sql
    assert "idx_mcp_audit_log_tool_created_desc" in sql


def test_sqlite_migration_creates_parallel_table():
    from pathlib import Path

    sql = (
        Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_sqlite" / "migrations_v5_3_4_mcp_audit_log_sqlite.sql"
    ).read_text()
    assert "CREATE TABLE IF NOT EXISTS mcp_audit_log" in sql
    # Same outcome CHECK, sqlite version stores parameter_shape as TEXT.
    assert "parameter_shape TEXT NOT NULL DEFAULT" in sql
    for outcome in ("called", "success", "failure", "error", "denied", "root_bypass"):
        assert f"'{outcome}'" in sql


# ---------------------------------------------------------------------------
# Dispatcher integration — fire-and-forget DB write scheduled
# ---------------------------------------------------------------------------


def test_log_tool_audit_schedules_persist_when_loop_running(monkeypatch):
    """When called inside a running asyncio loop, _mcp_log_tool_audit
    schedules persistence via create_task."""
    from mnemos.mcp.tools import _security

    captured: list[dict[str, Any]] = []

    async def fake_persist(**kwargs: Any) -> bool:
        captured.append(kwargs)
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        fake_persist,
    )

    async def run():
        _security._mcp_log_tool_audit(
            caller_id="alice",
            role="user",
            tool_name="search_memories",
            parameters={"query": "abc"},
            outcome="success",
        )
        # Yield to the loop so the create_task runs.
        await asyncio.sleep(0)

    asyncio.run(run())
    assert len(captured) == 1
    record = captured[0]
    assert record["caller_user_id"] == "alice"
    assert record["role"] == "user"
    assert record["tool"] == "search_memories"
    assert record["outcome"] == "success"
    # parameter_shape is the redacted shape, not raw values.
    assert record["parameter_shape"] == {"query": {"type": "str", "length": 3}}


def test_log_tool_audit_no_running_loop_does_not_raise(monkeypatch):
    """Sync caller (no running loop) — DB persist skipped silently,
    logger entry remains the always-on surface."""
    from mnemos.mcp.tools import _security

    persist_called = False

    async def fake_persist(**kwargs: Any) -> bool:
        nonlocal persist_called
        persist_called = True
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        fake_persist,
    )

    # Sync context — no running loop. Must not raise.
    _security._mcp_log_tool_audit(
        caller_id="alice",
        role="user",
        tool_name="get_stats",
        parameters={},
        outcome="success",
    )
    assert persist_called is False


def test_log_root_bypass_schedules_persist_with_root_bypass_outcome(monkeypatch):
    """Root-bypass calls also persist, with outcome='root_bypass' so
    operators can query for elevation events."""
    from mnemos.mcp.tools import _security

    captured: list[dict[str, Any]] = []

    async def fake_persist(**kwargs: Any) -> bool:
        captured.append(kwargs)
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        fake_persist,
    )

    async def run():
        _security._mcp_log_root_bypass(
            caller_id="root",
            tool_name="delete_memory",
            parameters={"memory_id": "abc-123"},
        )
        await asyncio.sleep(0)

    asyncio.run(run())
    assert len(captured) == 1
    assert captured[0]["outcome"] == "root_bypass"
    assert captured[0]["role"] == "root"


@pytest.mark.asyncio
async def test_persist_audit_record_returns_false_on_store_failure(monkeypatch):
    from mnemos.core import lifecycle
    from mnemos.domain import mcp_audit_repo

    async def failed_write(**kwargs):
        raise RuntimeError("store unavailable")

    async def bridge_write(**kwargs):
        pytest.fail("an in-process record should use the store")

    backend = SimpleNamespace(mcp_audit=SimpleNamespace(write=failed_write))
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
    monkeypatch.setattr(mcp_audit_repo, "persist_audit_record_via_http", bridge_write)
    assert await mcp_audit_repo.persist_audit_record(
        caller_user_id="alice", role="user", tool="search_memories", parameter_shape={}, outcome="success",
    ) is False


# ---------------------------------------------------------------------------
# Round-1 fix: HTTP fallback for standalone MCP bridges
# ---------------------------------------------------------------------------


def test_persist_audit_record_uses_http_without_a_local_backend(monkeypatch):
    import mnemos.core.lifecycle as _lc
    import mnemos.domain.mcp_audit_repo as repo

    def raise_no_backend():
        raise RuntimeError("backend not initialized")

    monkeypatch.setattr(_lc, "get_persistence_backend", raise_no_backend)

    captured: dict[str, Any] = {}

    class _StubResponse:
        status_code = 204

    class _StubClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            captured["client_init"] = kwargs

        async def __aenter__(self) -> "_StubClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def post(self, url: str, json: dict[str, Any], headers: dict[str, str]) -> _StubResponse:
            captured["url"] = url
            captured["json"] = json
            captured["headers"] = headers
            return _StubResponse()

    import httpx

    monkeypatch.setattr(httpx, "AsyncClient", _StubClient)

    # Stub settings to point at a known base + token.
    class _StubServer:
        base = "http://localhost:5002"
        api_key = "test-token"
        internal_audit_token = ""

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _StubSettings())

    async def run():
        return await repo.persist_audit_record(
            caller_user_id="alice",
            role="user",
            tool="search_memories",
            parameter_shape={"query": {"type": "str", "length": 5}},
            outcome="success",
        )

    rc = asyncio.run(run())
    assert rc is True
    assert captured["url"] == "http://localhost:5002/v1/internal/mcp_audit"
    assert captured["headers"]["Authorization"] == "Bearer test-token"
    # Body MUST NOT carry caller_user_id or role — those come from auth
    # context server-side.
    assert "caller_user_id" not in captured["json"]
    assert "role" not in captured["json"]
    assert captured["json"]["tool"] == "search_memories"
    assert captured["json"]["outcome"] == "success"
    assert captured["json"]["parameter_shape"] == {"query": {"type": "str", "length": 5}}


def test_persist_audit_record_via_http_skips_when_no_base(monkeypatch):
    """No MNEMOS_BASE → http path is a no-op (silent False)."""
    import mnemos.domain.mcp_audit_repo as repo

    class _EmptyServer:
        base = ""
        api_key = "test-token"
        internal_audit_token = ""

    class _EmptySettings:
        server = _EmptyServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _EmptySettings())

    async def run():
        return await repo.persist_audit_record_via_http(
            tool="search_memories",
            parameter_shape={},
            outcome="success",
        )

    rc = asyncio.run(run())
    assert rc is False


def test_persist_audit_record_via_http_skips_when_no_token(monkeypatch):
    """No MNEMOS_API_KEY → http path is a no-op."""
    import mnemos.domain.mcp_audit_repo as repo

    class _EmptyServer:
        base = "http://localhost:5002"
        api_key = ""
        internal_audit_token = ""

    class _EmptySettings:
        server = _EmptyServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _EmptySettings())

    async def run():
        return await repo.persist_audit_record_via_http(
            tool="search_memories",
            parameter_shape={},
            outcome="success",
        )

    rc = asyncio.run(run())
    assert rc is False


def test_persist_audit_record_via_http_swallows_post_errors(monkeypatch):
    """httpx errors must NOT propagate — audit failures break tools otherwise."""
    import mnemos.domain.mcp_audit_repo as repo

    class _StubServer:
        base = "http://localhost:5002"
        api_key = "test-token"
        internal_audit_token = ""

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _StubSettings())

    class _BoomClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_BoomClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def post(self, *args: Any, **kwargs: Any) -> None:
            raise ConnectionError("API unreachable")

    import httpx

    monkeypatch.setattr(httpx, "AsyncClient", _BoomClient)

    async def run():
        return await repo.persist_audit_record_via_http(
            tool="search_memories",
            parameter_shape={},
            outcome="success",
        )

    # Must not raise.
    rc = asyncio.run(run())
    assert rc is False


def test_mcp_audit_route_mounted():
    """Source-level guard: the API mounts mcp_audit_router."""
    import inspect
    from mnemos.api import main

    src = inspect.getsource(main)
    assert "mcp_audit_router" in src
    assert "from mnemos.api.routes.mcp_audit import router" in src


def test_mcp_audit_route_authenticates_caller_from_context():
    """Source-level guard: the route reads caller_user_id and role
    from auth context (UserContext), NOT from the body. Prevents
    bridge from forging attribution."""
    import inspect
    from mnemos.api.routes import mcp_audit

    src = inspect.getsource(mcp_audit.write_mcp_audit_record)
    # Body model must NOT have caller_user_id or role fields.
    body_src = inspect.getsource(mcp_audit.MCPAuditRequest)
    assert "caller_user_id" not in body_src
    # The handler reads from `user.user_id` and `user.role`.
    assert "user.user_id" in src
    assert "user.role" in src


# ---------------------------------------------------------------------------
# Round-2 fixes: per-user backend api_key + parameter_shape validation + GRANT
# ---------------------------------------------------------------------------


def test_persist_audit_record_via_http_prefers_mcp_backend_context_api_key(monkeypatch):
    """Round-2 HIGH: per-user MCP mode (MNEMOS_MCP_TOKENS=user:mcp:api)
    sets the active backend api_key in MCP context. The httpx fallback
    must use that context's key, not settings.server.api_key (which
    would either be empty or a global key)."""
    import mnemos.domain.mcp_audit_repo as repo
    import mnemos.mcp.tools._runtime as _runtime

    captured: dict[str, Any] = {}

    class _StubResponse:
        status_code = 204

    class _StubClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_StubClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def post(self, url: str, json: dict[str, Any], headers: dict[str, str]) -> _StubResponse:
            captured["headers"] = headers
            return _StubResponse()

    import httpx

    monkeypatch.setattr(httpx, "AsyncClient", _StubClient)

    # No global api_key — per-user MCP mode shape.
    class _StubServer:
        base = "http://localhost:5002"
        api_key = ""
        internal_audit_token = ""

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _StubSettings())

    # Set the per-call MCP backend context to a per-user api_key.
    tokens = _runtime.set_mcp_backend_context(
        api_key="per-user-key-abc",
        user_id="alice",
        role="user",
        namespace="alice-ns",
    )
    try:

        async def run():
            return await repo.persist_audit_record_via_http(
                tool="search_memories",
                parameter_shape={},
                outcome="success",
            )

        rc = asyncio.run(run())
        assert rc is True
        # Per-user context key wins over the empty settings key.
        assert captured["headers"]["Authorization"] == "Bearer per-user-key-abc"
    finally:
        _runtime.reset_mcp_backend_context(tokens)


def test_mcp_audit_route_rejects_raw_string_parameter_shape():
    """Round-2 MEDIUM: route validator must reject parameter_shape
    that contains raw string values (not the redacted-shape pattern)."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape({"query": "raw-secret-value"})
    # The string is not an object — fails the per-key shape check.
    assert "must be an object" in str(exc_info.value)


def test_mcp_audit_route_rejects_nested_dict_in_shape():
    """Nested dicts (where values are not type-shape entries) must reject."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape(
            {
                "query": {
                    "type": "str",
                    "secret": "hidden-value",  # NOT in allowed entry keys
                }
            }
        )
    assert "unexpected fields" in str(exc_info.value)


def test_mcp_audit_route_rejects_too_many_keys():
    """Round-2 size limit: parameter_shape capped at 64 keys."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    big_shape = {f"key{i}": {"type": "str", "length": 1} for i in range(100)}
    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape(big_shape)
    assert "too many keys" in str(exc_info.value)


def test_mcp_audit_route_rejects_oversized_key_name():
    """#158: _MAX_PARAMETER_SHAPE_KEY_LENGTH (128) must reject keys
    over the limit. Defends against an attacker stuffing the audit
    table with megabyte-scale keys to balloon the row size."""
    from mnemos.api.routes.mcp_audit import (
        _MAX_PARAMETER_SHAPE_KEY_LENGTH,
        _validate_parameter_shape,
    )

    long_key = "a" * (_MAX_PARAMETER_SHAPE_KEY_LENGTH + 1)
    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape({long_key: {"type": "str", "length": 0}})
    assert "exceeds max length" in str(exc_info.value)


def test_mcp_audit_route_accepts_key_at_max_length():
    """Boundary: exactly _MAX_PARAMETER_SHAPE_KEY_LENGTH chars is OK."""
    from mnemos.api.routes.mcp_audit import (
        _MAX_PARAMETER_SHAPE_KEY_LENGTH,
        _validate_parameter_shape,
    )

    key = "a" * _MAX_PARAMETER_SHAPE_KEY_LENGTH
    # Must not raise.
    _validate_parameter_shape({key: {"type": "str", "length": 0}})


def test_mcp_audit_route_rejects_too_many_item_types():
    """#158: _MAX_PARAMETER_SHAPE_ITEM_TYPES (16) must reject lists
    over the limit."""
    from mnemos.api.routes.mcp_audit import (
        _MAX_PARAMETER_SHAPE_ITEM_TYPES,
        _validate_parameter_shape,
    )

    too_many = ["str"] * (_MAX_PARAMETER_SHAPE_ITEM_TYPES + 1)
    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape({"tags": {"type": "list", "count": 0, "item_types": too_many}})
    assert "item_types too long" in str(exc_info.value)


def test_mcp_audit_route_accepts_item_types_at_max_length():
    """Boundary: exactly _MAX_PARAMETER_SHAPE_ITEM_TYPES is OK."""
    from mnemos.api.routes.mcp_audit import (
        _MAX_PARAMETER_SHAPE_ITEM_TYPES,
        _validate_parameter_shape,
    )

    items = ["str"] * _MAX_PARAMETER_SHAPE_ITEM_TYPES
    # Must not raise.
    _validate_parameter_shape({"tags": {"type": "list", "count": 0, "item_types": items}})


def test_mcp_audit_route_no_dead_type_name_length_constant():
    """#158: ensure the dead `_MAX_PARAMETER_SHAPE_TYPE_NAME` was
    removed. The closed `_ALLOWED_SHAPE_TYPE_NAMES` allowlist is
    strictly stricter than any character-count ceiling, so the
    constant was unused. Its removal is a deliberate cleanup."""
    import mnemos.api.routes.mcp_audit as audit_route

    assert not hasattr(audit_route, "_MAX_PARAMETER_SHAPE_TYPE_NAME"), (
        "_MAX_PARAMETER_SHAPE_TYPE_NAME was removed in #158 as dead "
        "code (the allowlist is strictly stricter than any length "
        "ceiling). If you need to reintroduce it, write a test that "
        "exercises a limit it actually enforces."
    )


def test_mcp_audit_route_accepts_valid_shape_from_mcp_parameter_shape():
    """Sanity: shapes produced by _mcp_parameter_shape pass validation."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape
    from mnemos.mcp.tools._security import _mcp_parameter_shape

    shape = _mcp_parameter_shape(
        {
            "query": "hello",
            "limit": 10,
            "tags": ["a", "b", "c"],
            "config": {"nested": "value"},
        }
    )
    # Must not raise.
    result = _validate_parameter_shape(shape)
    assert result == shape


def test_postgres_migration_grants_insert_to_runtime_role():
    """Round-2 MEDIUM: migration must grant INSERT to the runtime
    app role (mnemos_user) so post-installer-upgrade writes don't
    silently fail with permission denied."""
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_v5_3_4_mcp_audit_log.sql").read_text()
    assert "GRANT SELECT, INSERT ON mcp_audit_log TO mnemos_user" in sql
    # Idempotent: only granted if role exists.
    assert "FROM pg_roles WHERE rolname = 'mnemos_user'" in sql


def test_mcp_audit_route_validator_rejects_non_dict_value():
    """parameter_shape must be a dict at the top level."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape("not-a-dict")  # type: ignore[arg-type]
    assert "must be an object" in str(exc_info.value)


# ---------------------------------------------------------------------------
# Round-3 fix: closed type allowlist
# ---------------------------------------------------------------------------


def test_mcp_audit_route_rejects_raw_value_in_type_field():
    """Round-3 MEDIUM: parameter_shape[*].type must be one of the
    closed allowlist (str/bool/int/float/list/dict/none/bytes/tuple/
    set/frozenset/NoneType). Earlier round only filtered length and
    whitespace, letting values like 'sk_live_secret' slip through."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape({"api_key": {"type": "sk_live_secret"}})
    assert "not in the allowed type allowlist" in str(exc_info.value)


def test_mcp_audit_route_rejects_raw_value_in_item_types():
    """Same closed allowlist applies to item_types."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    with pytest.raises(ValueError) as exc_info:
        _validate_parameter_shape(
            {
                "tags": {
                    "type": "list",
                    "count": 1,
                    "item_types": ["raw-secret-value"],
                }
            }
        )
    assert "not in the allowed type allowlist" in str(exc_info.value)


def test_mcp_audit_route_accepts_all_allowlist_type_names():
    """All canonical type names from _mcp_parameter_shape pass."""
    from mnemos.api.routes.mcp_audit import _validate_parameter_shape

    for type_name in (
        "str",
        "bool",
        "int",
        "float",
        "list",
        "dict",
        "none",
        "bytes",
        "tuple",
        "set",
        "frozenset",
        "NoneType",
    ):
        # Must not raise.
        _validate_parameter_shape({"k": {"type": type_name}})


# ---------------------------------------------------------------------------
# #148: service-only credential for /v1/internal/mcp_audit
# ---------------------------------------------------------------------------


def test_internal_audit_token_required_when_configured(monkeypatch):
    """When MNEMOS_INTERNAL_AUDIT_TOKEN is set, the route MUST reject
    requests without (or with wrong) X-Mnemos-Audit-Token. Constant-
    time compare prevents timing leaks."""
    from fastapi import HTTPException
    from mnemos.api.routes.mcp_audit import _require_internal_audit_token

    class _StubServer:
        internal_audit_token = "secret-bridge-token"

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr(
        "mnemos.api.routes.mcp_audit.get_settings",
        lambda: _StubSettings(),
    )

    # Missing header → 401.
    with pytest.raises(HTTPException) as exc_info:
        _require_internal_audit_token(x_mnemos_audit_token=None)
    assert exc_info.value.status_code == 401
    assert "X-Mnemos-Audit-Token" in exc_info.value.detail

    # Empty header → 401.
    with pytest.raises(HTTPException):
        _require_internal_audit_token(x_mnemos_audit_token="")

    # Wrong token → 401.
    with pytest.raises(HTTPException) as exc_info:
        _require_internal_audit_token(x_mnemos_audit_token="wrong-token")
    assert exc_info.value.status_code == 401

    # Correct token → returns None (no raise).
    result = _require_internal_audit_token(x_mnemos_audit_token="secret-bridge-token")
    assert result is None


def test_internal_audit_token_unset_falls_back_to_legacy(monkeypatch):
    """When MNEMOS_INTERNAL_AUDIT_TOKEN is unset, the gating is a
    no-op (legacy mode). Allows phased rollout — operators can ship
    without the token configured, then add it later."""
    from mnemos.api.routes.mcp_audit import _require_internal_audit_token

    class _EmptyServer:
        internal_audit_token = ""

    class _EmptySettings:
        server = _EmptyServer()

    monkeypatch.setattr(
        "mnemos.api.routes.mcp_audit.get_settings",
        lambda: _EmptySettings(),
    )

    # No header — should not raise (legacy mode).
    result = _require_internal_audit_token(x_mnemos_audit_token=None)
    assert result is None
    # Even a wrong header is ignored in legacy mode.
    result = _require_internal_audit_token(x_mnemos_audit_token="anything")
    assert result is None


def test_persist_audit_record_via_http_includes_audit_token_when_configured(monkeypatch):
    """The bridge-side httpx writer includes X-Mnemos-Audit-Token
    when the service-only credential is configured."""
    import mnemos.domain.mcp_audit_repo as repo

    captured: dict[str, Any] = {}

    class _StubResponse:
        status_code = 204

    class _StubClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_StubClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def post(self, url: str, json: dict[str, Any], headers: dict[str, str]) -> _StubResponse:
            captured["headers"] = headers
            return _StubResponse()

    import httpx

    monkeypatch.setattr(httpx, "AsyncClient", _StubClient)

    class _StubServer:
        base = "http://localhost:5002"
        api_key = "test-token"
        internal_audit_token = "secret-bridge-token"

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _StubSettings())

    async def run():
        return await repo.persist_audit_record_via_http(
            tool="search_memories",
            parameter_shape={},
            outcome="success",
        )

    rc = asyncio.run(run())
    assert rc is True
    assert captured["headers"]["X-Mnemos-Audit-Token"] == "secret-bridge-token"
    # Bearer auth still included for caller attribution.
    assert captured["headers"]["Authorization"] == "Bearer test-token"


def test_persist_audit_record_via_http_omits_audit_token_when_not_configured(monkeypatch):
    """When token is unset, no X-Mnemos-Audit-Token header is sent
    (matching legacy mode on the route side)."""
    import mnemos.domain.mcp_audit_repo as repo

    captured: dict[str, Any] = {}

    class _StubResponse:
        status_code = 204

    class _StubClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> "_StubClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def post(self, url: str, json: dict[str, Any], headers: dict[str, str]) -> _StubResponse:
            captured["headers"] = dict(headers)
            return _StubResponse()

    import httpx

    monkeypatch.setattr(httpx, "AsyncClient", _StubClient)

    class _StubServer:
        base = "http://localhost:5002"
        api_key = "test-token"
        internal_audit_token = ""  # legacy mode

    class _StubSettings:
        server = _StubServer()

    monkeypatch.setattr("mnemos.core.config.get_settings", lambda: _StubSettings())

    async def run():
        return await repo.persist_audit_record_via_http(
            tool="search_memories",
            parameter_shape={},
            outcome="success",
        )

    asyncio.run(run())
    assert "X-Mnemos-Audit-Token" not in captured["headers"]
    assert captured["headers"]["Authorization"] == "Bearer test-token"


# ---------------------------------------------------------------------------
# #149: track audit tasks for shutdown drain
# ---------------------------------------------------------------------------


def test_schedule_audit_persist_tracks_inflight_task(monkeypatch):
    """Round-3 residual #2 (#149): scheduled tasks land in the
    _INFLIGHT_AUDIT_TASKS set so transport-shutdown drain can await
    them. Without tracking, asyncio.run cancels and silently drops."""
    from mnemos.mcp.tools import _security

    persist_started = asyncio.Event()
    persist_done = asyncio.Event()

    async def slow_persist(**kwargs: Any) -> bool:
        persist_started.set()
        await asyncio.sleep(0.05)
        persist_done.set()
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        slow_persist,
    )

    async def run():
        # Clear any leftover state.
        _security._INFLIGHT_AUDIT_TASKS.clear()
        _security._mcp_log_tool_audit(
            caller_id="alice",
            role="user",
            tool_name="search_memories",
            parameters={"query": "abc"},
            outcome="success",
        )
        # The task is in-flight while persist sleeps.
        await persist_started.wait()
        assert len(_security._INFLIGHT_AUDIT_TASKS) == 1
        # Drain awaits to completion.
        drained = await _security.drain_pending_audit_tasks(timeout=2.0)
        assert drained == 1
        assert persist_done.is_set()
        # Task was removed from the set after completion (via
        # add_done_callback).
        assert len(_security._INFLIGHT_AUDIT_TASKS) == 0

    asyncio.run(run())


def test_drain_pending_audit_tasks_with_no_pending_returns_zero():
    """Empty drain is a fast no-op."""
    from mnemos.mcp.tools import _security

    async def run():
        _security._INFLIGHT_AUDIT_TASKS.clear()
        return await _security.drain_pending_audit_tasks(timeout=1.0)

    assert asyncio.run(run()) == 0


def test_drain_pending_audit_tasks_handles_timeout(monkeypatch):
    """Tasks that don't complete within timeout don't propagate;
    drain returns the count anyway. Caller can log if non-zero."""
    from mnemos.mcp.tools import _security

    async def never_finishes(**kwargs: Any) -> bool:
        await asyncio.sleep(60)
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        never_finishes,
    )

    async def run():
        _security._INFLIGHT_AUDIT_TASKS.clear()
        _security._mcp_log_tool_audit(
            caller_id="alice",
            role="user",
            tool_name="search_memories",
            parameters={"query": "abc"},
            outcome="success",
        )
        # Drain with a tight timeout — task is still pending.
        # Must not raise.
        result = await _security.drain_pending_audit_tasks(timeout=0.05)
        return result

    rc = asyncio.run(run())
    # Non-zero count even though the task didn't finish.
    assert rc == 1


def test_schedule_audit_persist_bounded_backlog(monkeypatch, caplog):
    """When _INFLIGHT_AUDIT_TASKS reaches MAX, new tasks are
    dropped (logger entry is still emitted; row is the loss).
    Prevents unbounded growth during an audit-DB outage.

    #165: ALSO verify the warning log line is emitted — without
    that, an operator hitting the cap would have no signal that
    audit rows were being dropped silently.
    """
    import logging as _logging

    from mnemos.mcp.tools import _security

    async def stuck_persist(**kwargs: Any) -> bool:
        await asyncio.sleep(60)
        return True

    monkeypatch.setattr(
        "mnemos.domain.mcp_audit_repo.persist_audit_record",
        stuck_persist,
    )
    caplog.set_level(_logging.WARNING, logger="mnemos.mcp.audit")

    async def run():
        _security._INFLIGHT_AUDIT_TASKS.clear()
        # Pre-populate set to MAX. We do this directly with sentinel
        # tasks so we don't need MAX_INFLIGHT_AUDIT_TASKS real ones.
        loop = asyncio.get_running_loop()
        sentinel_tasks = []
        for _ in range(_security._MAX_INFLIGHT_AUDIT_TASKS):
            t = loop.create_task(asyncio.sleep(60))
            sentinel_tasks.append(t)
            _security._INFLIGHT_AUDIT_TASKS.add(t)

        # New schedule should be refused (bounded). The set is
        # already at MAX, so the count after the call should be MAX
        # still — no new task added.
        before = len(_security._INFLIGHT_AUDIT_TASKS)
        _security._schedule_audit_persist(
            caller_user_id="alice",
            role="user",
            tool="search_memories",
            parameter_shape={},
            outcome="success",
            error_class=None,
        )
        after = len(_security._INFLIGHT_AUDIT_TASKS)
        assert after == before  # no new task added

        # Cleanup.
        for t in sentinel_tasks:
            t.cancel()
        _security._INFLIGHT_AUDIT_TASKS.clear()

    asyncio.run(run())

    # The warning log message must surface so operators know audit
    # rows are being dropped (the table-row loss is silent at the
    # repo layer; the only signal is this warning).
    backlog_warnings = [
        rec.message
        for rec in caplog.records
        if rec.levelno >= _logging.WARNING and "inflight backlog" in rec.message and "dropping persist" in rec.message
    ]
    assert backlog_warnings, (
        f"expected an inflight-backlog warning when _MAX_INFLIGHT_AUDIT_TASKS "
        f"is reached; captured records: "
        f"{[r.message for r in caplog.records]}"
    )
    # The warning must name the dropped tool + caller so operators
    # can tell what they're losing.
    full_text = " ".join(backlog_warnings)
    assert "search_memories" in full_text
    assert "alice" in full_text


def test_lifecycle_hook_registers_audit_drain():
    """Source-level guard: API lifecycle registers the drain hook
    so the FastAPI process awaits pending writes on shutdown."""
    import inspect
    from mnemos.api import lifecycle_hooks

    src = inspect.getsource(lifecycle_hooks)
    assert "drain_pending_audit_tasks" in src
    assert 'register_lifespan_cleanup_hook("mcp audit drain"' in src


def test_stdio_transport_drains_audit_on_shutdown():
    """Source-level guard: stdio bridge's main() awaits the drain
    in a finally block so taskloss-on-exit is prevented."""
    import inspect
    from mnemos.mcp import stdio

    src = inspect.getsource(stdio.main)
    assert "drain_pending_audit_tasks" in src
    assert "finally:" in src


def test_stdio_transport_logs_drained_count():
    """#163: stdio bridge logs the drained count for parity with the
    http bridge. Without this, stdio operators have no observable
    signal that audit writes were waiting at shutdown — the http
    bridge already logs `drained N pending mcp_audit_log persist
    task(s)`."""
    import inspect
    from mnemos.mcp import stdio

    src = inspect.getsource(stdio.main)
    # Capture return value and gate on truthiness.
    assert (
        "drained = await drain_pending_audit_tasks" in src or "drained=await drain_pending_audit_tasks" in src
    ), "expected `drained = await drain_pending_audit_tasks(...)` to capture the return value"
    assert "if drained:" in src
    # Round-2 of #163: stdio's basicConfig sets WARNING level, so
    # logger.info would be suppressed. logger.warning is required so
    # the drain count actually surfaces.
    assert "logger.warning" in src, (
        "stdio's basicConfig sets WARNING level — logger.info would be "
        "suppressed; use logger.warning for the drain-count signal"
    )
    assert "pending mcp_audit_log persist" in src


def test_http_transport_registers_drain_on_shutdown():
    """Source-level guard: MCP HTTP Starlette app registers the drain
    via the ``lifespan=`` context manager (`_mcp_http_lifespan` →
    `_drain_audit_tasks_on_shutdown`). Read the file directly
    because mnemos.mcp.http has module-level code that calls
    sys.exit(2) when MNEMOS_MCP_TOKEN is unset (test env).

    Updated in #199: Starlette 1.0 removed the legacy
    `on_shutdown=[...]` kwarg, so the registration shape moved to
    `lifespan=_mcp_http_lifespan` with the drain awaited inside
    the context manager's exit."""
    from pathlib import Path

    src = (Path(__file__).resolve().parents[1] / "mnemos" / "mcp" / "http.py").read_text()
    assert "_drain_audit_tasks_on_shutdown" in src
    # Pre-Starlette-1.0 shape was `on_shutdown=[...]`; current is
    # the lifespan context manager `_mcp_http_lifespan` that
    # awaits `_drain_audit_tasks_on_shutdown` on exit.
    assert "lifespan=_mcp_http_lifespan" in src, (
        "mnemos/mcp/http.py no longer registers the audit-drain "
        "via `lifespan=_mcp_http_lifespan`. If the registration "
        "shape changed deliberately, update this guard."
    )
    assert "_mcp_http_lifespan" in src
    assert "await _drain_audit_tasks_on_shutdown()" in src, (
        "The audit drain is no longer awaited inside the "
        "lifespan context manager; the persist tasks would be "
        "cancelled before completion on shutdown."
    )
    assert "drain_pending_audit_tasks" in src
