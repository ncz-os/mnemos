"""Contract suite for ``ExportSnapshotRepository`` (CROSS-T29).

Parametrised over every backend that owns a snapshot repository:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` / ``mysql`` / ``mariadb`` / ``oracle`` / ``db2`` — run only
  when ``MNEMOS_TEST_{POSTGRES,MYSQL,MARIADB,ORACLE,DB2}_DSN`` is set,
  otherwise skip with a reason naming the variable.

The adapter is one shared class (``ExportSnapshotAdapter``) persisting into
the backend's existing ``state`` table, so this suite checks the contract
end to end on each engine: store → load round-trip, unknown id → None,
delete, expiry + retention purge, and key isolation from caller state rows.
"""

from __future__ import annotations

import json
import os
import re
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import ExportSnapshotRepository
from mnemos.persistence.export_snapshot import (
    _EXPORT_SNAPSHOT_NAMESPACE,
    _EXPORT_SNAPSHOT_OWNER,
    ExportSnapshotAdapter,
)

DSN_ENV = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

CONFORMING_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")


def _document(snapshot_id: str, expires_at: str = "2099-01-01T00:00:00+00:00") -> str:
    return json.dumps(
        {
            "v": 3,
            "snapshot_id": snapshot_id,
            "scope": {"owner": "alice", "namespace": "alice-ns"},
            "memory_ids": ["m1", "m2"],
            "expires_at": expires_at,
        }
    )


async def _sqlite_backend(tmp_path: Any) -> Any:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms are fresh tmp databases: the local default mirrors the
    # historical value; no live column exists to read.
    backend = SqliteBackend(
        tmp_path / "export-snapshot-contract.db",
        provisioned_settings(),
    )
    await backend.open()
    return backend


async def _live_backend(name: str) -> Any:
    """Build a live backend from its DSN env var (caller checks presence).

    Every pool is built through the backend's OWN factory so the DSN shape
    and the driver keyword names are the production ones: aiomysql's
    ``create_pool`` takes no DSN positional (its first positional is
    ``minsize``) and uses ``minsize``/``maxsize``, and oracledb's async pool
    factory applies the production statement-cache/acquire-timeout defaults.
    """
    from tests.persistence._embedding_dim import provisioned_settings

    dsn = os.environ[DSN_ENV[name]]
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend
        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        async with pool.acquire() as conn:
            width = await read_postgres_embedding_column_dim(conn)
        backend = PostgresBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name in ("mysql", "mariadb"):
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        if name == "mysql":
            from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

            pool = await create_mysql_pool(dsn, min_size=1, max_size=2)
        else:
            # Use the MariaDB facade's OWN production pool factory so the
            # live contract arm exercises the same wiring the backend uses
            # in production (create_mariadb_pool wraps create_mysql_pool for
            # the wire-compatible aiomysql driver).
            from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

            pool = await create_mariadb_pool(dsn, min_size=1, max_size=2)
        cls = MysqlBackend if name == "mysql" else MariadbBackend
        async with pool.acquire() as conn:
            table, column = cls._embedding_column_target
            width = await read_mysql_embedding_column_dim(conn, table, column)
        backend = cls(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        pool = await create_oracle_pool(dsn, min_size=1, max_size=2)
        async with pool.acquire() as conn:
            width = await read_oracle_embedding_column_dim(conn)
        backend = OracleBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "db2":
        import ibm_db  # noqa: F401

        from mnemos.persistence.db2 import Db2Backend, create_db2_pool
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        pool = await create_db2_pool(dsn, min_size=1, max_size=2)
        async with pool.acquire() as conn:
            width = await read_db2_embedding_column_dim(conn)
        backend = Db2Backend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    raise AssertionError(f"unknown snapshot contract backend {name}")


async def _close_live(backend: Any) -> None:
    # backend.close() already drains and closes the pool on every facade
    # (MysqlBackend.close -> pool.close()/wait_closed()); a second close on
    # the same pool would be a redundant driver call.
    await backend.close()


def _backend_params() -> list[Any]:
    params = [pytest.param("sqlite", id="sqlite")]
    for name in CONFORMING_BACKENDS[1:]:
        params.append(
            pytest.param(
                name,
                id=name,
                marks=pytest.mark.skipif(
                    not os.environ.get(DSN_ENV[name]),
                    reason=f"{name} backend not configured — set {DSN_ENV[name]} to a live database to run this arm",
                ),
            )
        )
    return params


_CONTRACT_SNAPSHOT_IDS = ("snap-1", "snap-2", "snap-old", "snap-new", "snap-bad", "snap-a", "snap-b")


async def _delete_contract_snapshots(backend: Any) -> None:
    repo = backend.export_snapshots
    async with backend.transactional() as tx:
        for snapshot_id in _CONTRACT_SNAPSHOT_IDS:
            await repo.delete_snapshot(tx, snapshot_id=snapshot_id)


@pytest_asyncio.fixture
async def snapshot_backend(request: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    name = request.param
    if name == "sqlite":
        backend = await _sqlite_backend(tmp_path)
        try:
            yield backend
        finally:
            await backend.close()
        return
    backend = await _live_backend(name)
    try:
        # A retention sweep covers the whole snapshot scope, including other suites' rows.
        monkeypatch.setattr(
            "mnemos.persistence.export_snapshot._EXPORT_SNAPSHOT_NAMESPACE", f"snapshot-contract-{uuid4().hex}"
        )
        yield backend
    finally:
        try:
            await _delete_contract_snapshots(backend)
        finally:
            await _close_live(backend)


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshot_backend", _backend_params(), indirect=True)
async def test_store_load_roundtrip(snapshot_backend: Any) -> None:
    repo = snapshot_backend.export_snapshots
    assert isinstance(repo, ExportSnapshotRepository)
    assert not type(repo).__abstractmethods__
    backend_name = type(snapshot_backend).__name__
    _ = backend_name
    async with snapshot_backend.transactional() as tx:
        assert await repo.load_snapshot(tx, snapshot_id="no-such-snapshot") is None
        await repo.store_snapshot(tx, snapshot_id="snap-1", document=_document("snap-1"))
    async with snapshot_backend.transactional() as tx:
        row = await repo.load_snapshot(tx, snapshot_id="snap-1")
    assert row is not None
    value = row.get("value") if isinstance(row, dict) else row["value"]
    assert json.loads(value)["memory_ids"] == ["m1", "m2"]


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshot_backend", _backend_params(), indirect=True)
async def test_store_overwrites_and_delete_removes(snapshot_backend: Any) -> None:
    repo = snapshot_backend.export_snapshots
    async with snapshot_backend.transactional() as tx:
        await repo.store_snapshot(tx, snapshot_id="snap-2", document=_document("snap-2"))
        await repo.store_snapshot(
            tx, snapshot_id="snap-2", document=_document("snap-2", expires_at="2099-06-01T00:00:00+00:00")
        )
    async with snapshot_backend.transactional() as tx:
        row = await repo.load_snapshot(tx, snapshot_id="snap-2")
        value = row.get("value") if isinstance(row, dict) else row["value"]
        assert json.loads(value)["expires_at"] == "2099-06-01T00:00:00+00:00"
        assert await repo.delete_snapshot(tx, snapshot_id="snap-2") is True
        assert await repo.delete_snapshot(tx, snapshot_id="snap-2") is False
        assert await repo.load_snapshot(tx, snapshot_id="snap-2") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("snapshot_backend", _backend_params(), indirect=True)
async def test_purge_expired_and_retention_bound(snapshot_backend: Any) -> None:
    repo = snapshot_backend.export_snapshots
    async with snapshot_backend.transactional() as tx:
        await repo.store_snapshot(
            tx, snapshot_id="snap-old", document=_document("snap-old", expires_at="2000-01-01T00:00:00+00:00")
        )
        await repo.store_snapshot(
            tx, snapshot_id="snap-new", document=_document("snap-new", expires_at="2099-01-01T00:00:00+00:00")
        )
        removed = await repo.purge_expired(tx, now_iso="2026-12-09T00:00:00+00:00", keep_newest=100)
    assert removed == 1
    async with snapshot_backend.transactional() as tx:
        assert await repo.load_snapshot(tx, snapshot_id="snap-old") is None
        assert await repo.load_snapshot(tx, snapshot_id="snap-new") is not None
        # Unparseable and empty-expiry rows purge rather than linger.
        await repo.store_snapshot(tx, snapshot_id="snap-bad", document="not-json{{{")
        removed_bad = await repo.purge_expired(tx, now_iso="2026-12-09T00:00:00+00:00", keep_newest=100)
        assert removed_bad == 1
        # Retention bound: keep only the newest live row.
        await repo.store_snapshot(tx, snapshot_id="snap-a", document=_document("snap-a"))
        await repo.store_snapshot(tx, snapshot_id="snap-b", document=_document("snap-b"))
        removed_overflow = await repo.purge_expired(tx, now_iso="2026-12-09T00:00:00+00:00", keep_newest=1)
        assert removed_overflow == 2
        # Keys order ascending; keep_newest=1 keeps the newest key
        # (snap-new > snap-b > snap-a), so the two older rows are gone.
        assert await repo.load_snapshot(tx, snapshot_id="snap-a") is None
        assert await repo.load_snapshot(tx, snapshot_id="snap-b") is None
        remaining = await repo.load_snapshot(tx, snapshot_id="snap-new")
        assert remaining is not None


def test_snapshot_keys_do_not_collide_with_caller_state() -> None:
    assert _EXPORT_SNAPSHOT_OWNER == "export"
    assert _EXPORT_SNAPSHOT_NAMESPACE == "snapshots"


class _DialectTx:
    """Base for the recording tx doubles; ``transaction_dialect`` resolves
    from the tx CLASS name, so each dialect's dynamic subclass gets its own
    name. ``conn`` is injected per instance by ``_recording_tx``."""


class _AiosqliteConn:
    """aiosqlite-shaped conn: the conn IS the awaitable cursor.

    ``transaction_dialect`` resolves sqlite via the tx class name OR the
    conn class name; naming the class keeps the resolution on sqlite.
    ``execute`` returns the awaitable cursor itself, having executed the
    statement (aiosqlite's ``conn.execute`` does execute — the sqlite
    branch of ``_Ops`` never calls ``cursor.execute`` afterwards).
    """

    def __init__(self) -> None:
        self.sqls: list[str] = []

    async def execute(self, sql: str, params: Any = ()) -> "_AiosqliteCursor":
        cursor = _AiosqliteCursor(self.sqls)
        await cursor.execute(sql, params)
        return cursor


class _AiosqliteCursor:
    """The awaitable cursor aiosqlite's ``conn.execute`` hands back."""

    def __init__(self, sqls: list[str]) -> None:
        self._sqls = sqls
        self.rowcount = 1
        self.description = None

    async def execute(self, sql: str, params: Any = None) -> None:
        self._sqls.append(sql)

    async def fetchone(self) -> Any:
        return None

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


class _RecordingCursor:
    """Async DB-API cursor double (mysql/oracle/db2 execute+fetch)."""

    def __init__(self, sqls: list[str]) -> None:
        self._sqls = sqls
        self.rowcount = 1
        self.description = None

    async def execute(self, sql: str, params: Any = None) -> None:
        self._sqls.append(sql)

    async def fetchone(self) -> Any:
        return None

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


class _RecordingConn:
    """Minimal conn double recording rendered SQL (dialect shape tests)."""

    def __init__(self) -> None:
        self.sqls: list[str] = []

    async def fetchrow(self, sql: str, *params: Any) -> None:
        # asyncpg's single-row fetch.
        self.sqls.append(sql)
        return None

    async def fetch(self, sql: str, *params: Any) -> list[Any]:
        # asyncpg's multi-row fetch.
        self.sqls.append(sql)
        return []

    async def execute(self, sql: str, *params: Any) -> str:
        self.sqls.append(sql)
        return "UPDATE 1"

    def cursor(self) -> Any:
        # The DB-API dialects (mysql/oracle/db2) use an async cursor wrapper;
        # sqlite uses _AiosqliteConn (the conn IS the awaitable cursor).
        return _RecordingCursor(self.sqls)


def _recording_tx(dialect: str) -> tuple[Any, Any]:
    if dialect == "sqlite":
        conn = _AiosqliteConn()
    else:
        conn = _RecordingConn()
    tx_cls_name = {
        "postgres": "PostgresTransaction",
        "sqlite": "SqliteTransaction",
        "mysql": "MysqlTransaction",
        "mariadb": "MariadbTransaction",
        "oracle": "OracleTransaction",
        # Db2 rides Oracle's tx wrapper; the dialect resolves from the CONN
        # module (mnemos.persistence.db2), matching the live facade.
        "db2": "OracleTransaction",
    }[dialect]
    tx = type(tx_cls_name, (_DialectTx,), {})()
    tx.__dict__["conn"] = conn
    if dialect == "db2":
        # transaction_dialect falls through the tx name for Db2 and reads the
        # conn MODULE instead (mnemos.persistence.db2). Mutating a shared
        # class attribute (``conn.__class__.__module__``) would leak across
        # tests: both oracle and db2 use the OracleTransaction wrapper, so
        # leaving the module patched would cause ``transaction_dialect(tx)``
        # to misidentify a subsequent oracle tx as db2. Build a per-instance
        # conn subclass with the db2 module so the patch is scoped to this
        # single tx and cannot leak.
        scoped_conn_cls = type("Db2RecordingConn", (_RecordingConn,), {"__module__": "mnemos.persistence.db2"})
        # Re-bind the conn to the scoped class while preserving the recorded
        # SQL list (the conn is already wired into tx.__dict__["conn"]).
        scoped_conn = scoped_conn_cls()
        scoped_conn.sqls = conn.sqls
        tx.__dict__["conn"] = scoped_conn
        conn = scoped_conn
    return tx, conn


def _conn_sqls(conn: Any) -> list[str]:
    """Recorded SQL for either conn double shape (sqlite conn is the list
    owner; cursor doubles append into the same list object)."""
    return getattr(conn, "sqls", [])


async def _exercise_adapter(dialect: str) -> list[str]:
    tx, conn = _recording_tx(dialect)
    adapter = ExportSnapshotAdapter()
    # Every statement that names the state.key column must render through
    # the adapter: store (upsert), load, delete, purge.
    await adapter.store_snapshot(tx, snapshot_id="s1", document="{}")
    await adapter.load_snapshot(tx, snapshot_id="s1")
    await adapter.delete_snapshot(tx, snapshot_id="s1")
    await adapter.purge_expired(tx, now_iso="2099-01-01T00:00:00+00:00", keep_newest=10)
    sqls = _conn_sqls(conn)
    if not sqls:  # pragma: no cover - diagnostic only
        from mnemos.persistence.worker_lifecycle import transaction_dialect

        raise AssertionError(
            f"adapter emitted no SQL for {dialect}; resolved dialect={transaction_dialect(tx)!r}, "
            f"tx class={type(tx).__name__}, conn class={type(conn).__name__}"
        )
    return sqls


@pytest.mark.parametrize("dialect", ["mysql", "mariadb"])
@pytest.mark.asyncio
async def test_mysql_family_quotes_reserved_key_column(dialect: str) -> None:
    """`key` is reserved across the WHOLE MySQL family — MySQL and MariaDB
    share the reserved-word rules: EVERY statement must backtick it.

    Regression for the review finding where load/delete/purge referenced an
    unquoted `key` and failed with a SQL syntax error on the MySQL family.
    The mariadb arm drives the adapter through a MariadbTransaction double,
    so the raw family name reaches the quoting helper directly (the live
    ``transaction_dialect`` normalises mariadb -> mysql, and both names must
    render quoted).
    """
    sqls = await _exercise_adapter(dialect)
    assert sqls, "adapter emitted no SQL"
    for sql in sqls:
        if "state" not in sql:
            continue
        # The column must appear only as the quoted identifier.
        assert "`key`" in sql, f"{dialect} statement names state.key unquoted: {sql}"
        assert re.search(r"(?<!`)key(?!`)", sql) is None, f"{dialect} statement has unquoted key: {sql}"


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["postgres", "sqlite", "oracle", "db2"])
async def test_other_dialects_use_plain_key_column(dialect: str) -> None:
    """Backticks are MySQL-family syntax only; the other four engines keep
    the plain ``key`` identifier (valid unquoted on Postgres/SQLite/Oracle
    case-insensitive Db2)."""
    sqls = await _exercise_adapter(dialect)
    assert sqls, "adapter emitted no SQL"
    for sql in sqls:
        assert "`key`" not in sql, f"{dialect} statement must not use backticks: {sql}"
        if "state" in sql:
            # Enforce the plain-identifier invariant independently: the word
            # ``key`` must appear as a standalone identifier (no substring
            # match on ``keys``/``monkey``), and the statement must not try
            # to quote it with the MySQL-family syntax.
            assert (
                re.search(r"(?<![_a-zA-Z])key(?![_a-zA-Z])", sql) is not None
            ), f"{dialect} statement never names the state key column: {sql}"
