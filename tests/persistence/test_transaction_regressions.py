import asyncio
import re
import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from mnemos.persistence import db2, oracle, sqlite

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("method", ["commit", "rollback"])
async def test_db2_completion(method):
    pool = db2._Db2AsyncConnectionPool({}, max_size=1)
    conn = Mock(spec=["commit", "rollback", "close"])
    conn.close = AsyncMock()
    setattr(conn, method, AsyncMock(side_effect=ValueError(method)))
    pool._open = AsyncMock(side_effect=[conn, Mock(spec=["close"], close=AsyncMock())])
    backend = db2.Db2Backend(pool, SimpleNamespace())
    with pytest.raises(ValueError, match=method):
        async with backend.transactional():
            if method == "rollback":
                raise RuntimeError
    conn.close.assert_awaited_once()
    async with pool.acquire() as replacement:
        assert replacement is not conn
    await pool.close()


async def test_db2_warmup_limit():
    pool = db2._Db2AsyncConnectionPool({}, min_size=2, max_size=1)
    pool._open = AsyncMock(return_value=Mock(close=AsyncMock()))
    await pool.warmup()
    pool._open.assert_awaited_once()
    await pool.close()


async def test_db2_native_export():
    cursor = Mock(description=[("ID",)], rowcount=1)
    cursor.fetchall.return_value = [("a",)]
    raw = Mock()
    raw.cursor.return_value = cursor
    tx = db2._Db2Transaction(db2._Db2NativeAsyncConnection(raw))
    backend = db2.Db2BackendNative(None, SimpleNamespace())
    rows = await backend.memories.fetch_deletion_log_for_export(
        tx, effective_owner="owner", effective_ns=None, hard_limit=1
    )
    sql, params = cursor.execute.call_args.args
    # Vault namespace, vault source marker, owner.
    assert sql.count("?") == len(params) == 3
    assert params[2] == "owner"
    assert rows == [{"id": "a"}]


class _OracleCursor:
    """Scripted Oracle cursor enforcing named-bind agreement on every execute."""

    description = (
        ("ID",),
        ("CONTENT",),
        ("CATEGORY",),
        ("SUBCATEGORY",),
        ("METADATA",),
        ("QUALITY_RATING",),
        ("COMPRESSED_CONTENT",),
        ("VERBATIM_CONTENT",),
        ("OWNER_ID",),
        ("NAMESPACE",),
        ("PERMISSION_MODE",),
        ("SOURCE_MODEL",),
        ("SOURCE_PROVIDER",),
        ("SOURCE_SESSION",),
        ("SOURCE_AGENT",),
        ("GROUP_ID",),
        ("CREATED",),
        ("UPDATED",),
        ("ARCHIVED_AT",),
        ("DELETED_AT",),
    )

    def __init__(self) -> None:
        self.rowcount = 1
        self.executed: list[tuple[str, object]] = []
        self.closed = 0

    async def execute(self, sql: str, params: object = None) -> None:
        wanted = set(re.findall(r":(\w+)", sql))
        supplied = set(params) if isinstance(params, dict) else set()
        assert wanted == supplied, f"bind mismatch: {sorted(wanted)} != {sorted(supplied)}"
        self.executed.append((sql, params))

    async def fetchone(self) -> tuple:
        return ("a",) + (None,) * (len(self.description) - 1)

    async def close(self) -> None:
        self.closed += 1


class _OracleConn:
    def __init__(self, cursor: _OracleCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _OracleCursor:
        return self._cursor

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


class _OracleAcquire:
    def __init__(self, pool: "_OraclePool", conn: _OracleConn) -> None:
        self._pool = pool
        self._conn = conn

    async def __aenter__(self) -> _OracleConn:
        self._pool.acquires += 1
        return self._conn

    async def __aexit__(self, *_exc: object) -> bool:
        return False


class _OraclePool:
    def __init__(self, conn: _OracleConn) -> None:
        self._conn = conn
        self.acquires = 0

    def acquire(self) -> _OracleAcquire:
        return _OracleAcquire(self, self._conn)


@pytest.mark.parametrize("mode", ["transaction", "raw", "wrapper"])
async def test_oracle_memory(mode):
    cursor = _OracleCursor()
    conn = _OracleConn(cursor)
    pool = _OraclePool(conn)
    repo = oracle.OracleMemoryRepository()
    backend = oracle.OracleBackend(pool, SimpleNamespace())
    if mode == "transaction":
        async with backend.transactional() as tx:
            # Version history has its own tests; it is switched off here the
            # way an import switches it off.
            tx._suppress_version_snapshot = True
            result = await backend.memories.insert_memory(
                tx,
                memory_id="a",
                content="text",
                category="imported",
                subcategory=None,
                metadata_json="[]",
                quality_rating=75,
                owner_id="default",
                namespace="default",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
            fetched = await backend.memories.fetch_memory_by_id(tx, "a")
        assert pool.acquires == 1
    else:
        tx = SimpleNamespace(conn=conn) if mode == "wrapper" else conn
        tx._suppress_version_snapshot = True
        result = await repo.insert_memory(
            tx,
            memory_id="a",
            content="text",
            category="imported",
            subcategory=None,
            metadata_json="[]",
            quality_rating=75,
            owner_id="default",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
        fetched = await repo.fetch_memory_by_id(tx, "a")
        assert pool.acquires == 0
    assert result == "INSERT 0 1"
    insert_sql, insert_params = cursor.executed[0]
    assert set(re.findall(r":(\w+)", insert_sql)) == set(insert_params)
    assert insert_params["id"] == "a" and insert_params["metadata"] == "[]"
    assert fetched["id"] == "a"
    assert cursor.executed[1][1] == {"id": "a"}
    assert cursor.closed == 2


@pytest.mark.parametrize(
    "operation, prefix",
    [
        ("_fetch_val", "SELECT 1 FROM sqlite_schema"),
        ("_fetch_val", "PRAGMA query_only"),
        ("_execute", "PRAGMA query_only=1"),
    ],
)
async def test_sqlite_setup(monkeypatch, operation, prefix):
    backend = sqlite.SqliteBackend(":memory:", SimpleNamespace())
    conn = backend._conn = sqlite3.connect(":memory:")
    original = getattr(sqlite, operation)

    async def cancel_after(connection, sql, *args):
        result = await original(connection, sql, *args)
        if sql.startswith(prefix):
            raise asyncio.CancelledError
        return result

    monkeypatch.setattr(sqlite, operation, cancel_after)
    try:
        with pytest.raises(asyncio.CancelledError):
            async with backend.transactional(readonly=True, isolation="serializable"):
                pytest.fail()
        assert not conn.in_transaction
        assert conn.execute("PRAGMA query_only").fetchone() == (0,)
    finally:
        await backend.close()


@pytest.mark.parametrize("rollback_error", [False, True])
async def test_sqlite_commit(rollback_error):
    backend = sqlite.SqliteBackend(":memory:", SimpleNamespace())
    conn = backend._conn = AsyncMock()
    conn.commit.side_effect = ValueError("commit")
    if rollback_error:
        conn.rollback.side_effect = ValueError("rollback")
    with pytest.raises(ValueError):
        async with backend.transactional():
            pass
    conn.rollback.assert_awaited_once()
    if rollback_error:
        assert backend._conn is None
        conn.close.assert_awaited_once()
    else:
        assert backend._conn is conn


async def test_sqlite_retry(monkeypatch):
    backend = sqlite.SqliteBackend(":memory:", SimpleNamespace())
    monkeypatch.setattr(sqlite, "aiosqlite", None)
    first = sqlite3.connect(":memory:")
    second = sqlite3.connect(":memory:")
    monkeypatch.setattr(sqlite.sqlite3, "connect", Mock(side_effect=[first, second]))
    register = backend._register_functions
    monkeypatch.setattr(backend, "_register_functions", AsyncMock(side_effect=ValueError))
    with pytest.raises(ValueError):
        await backend.open()
    assert backend._conn is None
    with pytest.raises(sqlite3.ProgrammingError):
        first.execute("SELECT 1")
    monkeypatch.setattr(backend, "_register_functions", register)
    await backend.open()
    assert backend._conn is second
    await backend.close()


async def test_sqlite_export():
    backend = sqlite.SqliteBackend(":memory:", SimpleNamespace())
    try:
        async with backend.transactional() as tx:
            for key, stamp in [
                ("a", "2026-12-16 12:00:00"),
                ("b", "2026-12-16T12:00:00+00:00"),
                ("c", "2026-12-16 12:00:00.000001"),
            ]:
                await sqlite._execute(
                    tx.conn,
                    "INSERT INTO deletion_log (id, memory_id, content_hash, requested_by, requested_at, "
                    "executed_at, request_kind) VALUES (?, 'm','h','u',CURRENT_TIMESTAMP,?,'admin_purge')",
                    (key, stamp),
                )
            noon = datetime(2026, 12, 16, 12, tzinfo=timezone.utc)

            async def page(**kwargs):
                rows = await backend.memories.fetch_deletion_log_for_export(
                    tx, effective_owner=None, effective_ns=None, hard_limit=5, **kwargs
                )
                return [r["id"] for r in rows]

            assert await page(from_executed_at=noon.replace(hour=11)) == ["a", "b", "c"]
            assert await page(export_as_of=noon) == ["a", "b"]
            assert await page(cursor_executed_at=noon, cursor_id="a", to_executed_at=noon) == ["b"]
    finally:
        await backend.close()


async def test_sqlite_tombstone_upgrade(tmp_path):
    path = tmp_path / "legacy.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE deletion_log (id TEXT PRIMARY KEY, memory_id TEXT, requested_at TEXT, owner_id TEXT, namespace TEXT);
        INSERT INTO deletion_log (memory_id) VALUES ('one'), ('two');
    """)
    conn.close()
    backend = sqlite.SqliteBackend(path, SimpleNamespace())
    try:
        async with backend.transactional() as tx:
            rows = await sqlite._fetch_all(tx.conn, "SELECT id FROM deletion_log")
            assert len({row["id"] for row in rows if row["id"]}) == 2
            with pytest.raises(sqlite3.IntegrityError):
                await sqlite._execute(tx.conn, "UPDATE deletion_log SET id = NULL")
            with pytest.raises(sqlite3.IntegrityError):
                await sqlite._execute(tx.conn, "INSERT INTO deletion_log (memory_id) VALUES ('three')")
    finally:
        await backend.close()
