"""Engine-native implementation of the PINAKES shared lifecycle lock."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import math
import logging
import time
import weakref
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mnemos.persistence.base import (
    DistributedSharedLock,
    Transaction,
    validate_lifecycle_lock,
)
from mnemos.persistence.duplicate_errors import (
    is_mysql_unique_violation,
    is_oracle_db2_unique_violation,
)
from mnemos.persistence.oracle_helpers import _call
from mnemos.persistence.row_types import normalize_row_value
from mnemos.persistence.schema import _execute_cursor_statement

logger = logging.getLogger(__name__)

_MYSQL_LOCK_PREFIX = "mnemos_pinakes_"
_SQLITE_LOCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS pinakes_shared_locks (
    scope TEXT PRIMARY KEY NOT NULL,
    owner TEXT NOT NULL,
    expires_at TEXT NOT NULL
)
"""
_ORACLE_LOCK_SCHEMA = """
CREATE TABLE pinakes_shared_locks (
    scope VARCHAR2(255 CHAR) NOT NULL,
    owner VARCHAR2(255 CHAR) NOT NULL,
    expires_at VARCHAR2(32 CHAR) NOT NULL,
    CONSTRAINT pinakes_shared_locks_pk PRIMARY KEY (scope)
)
"""
_DB2_LOCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS pinakes_shared_locks (
    scope VARCHAR(255) NOT NULL,
    owner VARCHAR(255) NOT NULL,
    expires_at VARCHAR(32) NOT NULL,
    CONSTRAINT pinakes_shared_locks_pk PRIMARY KEY (scope)
)
"""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _deadline_iso(deadline_at: datetime) -> str:
    if deadline_at.tzinfo is None:
        raise ValueError("deadline_at must be timezone-aware")
    return deadline_at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _require_monotonic_deadline(deadline_at: datetime) -> float:
    if deadline_at.tzinfo is None:
        raise ValueError("deadline_at must be timezone-aware")
    return time.monotonic() + max(0.0, (deadline_at - _utc_now()).total_seconds())


def _pg_lock_ids(scope: str) -> tuple[int, int]:
    digest = hashlib.sha256(scope.encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big", signed=True), int.from_bytes(digest[4:8], "big", signed=True)


def _mysql_lock_name(scope: str) -> str:
    """Hash the caller scope into MySQL/MariaDB's 64-character lock-name limit.

    MySQL 5.7+ and MariaDB reject ``GET_LOCK``/``RELEASE_LOCK`` names longer
    than 64 characters (ER_USER_LOCK_OVER_MAX_LEN). The 15-character prefix
    leaves 49 characters for a SHA-256 digest of the caller scope, which keeps
    lock names bounded, collision-resistant, and independent of scope length.
    """
    digest = hashlib.sha256(scope.encode("utf-8")).hexdigest()
    return f"{_MYSQL_LOCK_PREFIX}{digest[:49]}"


_LOCK_DIALECTS = ("sqlite", "postgres", "mariadb", "mysql", "db2", "oracle")


def _backend_dialect(backend: Any) -> str:
    """Resolve the shared-lock dialect explicitly from a formal ``lock_dialect`` property."""
    dialect = getattr(backend, "lock_dialect", None)
    if isinstance(dialect, str) and dialect.lower() in _LOCK_DIALECTS:
        return dialect.lower()
    raise TypeError(f"unsupported shared-lock backend: {type(backend).__name__}")


def _tx_connection(tx: Any) -> Any:
    conn = getattr(tx, "conn", None)
    if conn is None and hasattr(tx, "raw_connection"):
        conn = tx.raw_connection()
    if conn is None:
        raise TypeError("shared-lock transaction does not expose a connection")
    return conn


def _is_asyncpg_conn(conn: Any) -> bool:
    return hasattr(conn, "fetchrow")


def _render_sql(sql: str, dialect: str, count: int) -> str:
    if dialect == "postgres":
        for index in range(1, count + 1):
            sql = sql.replace("?", f"${index}", 1)
    elif dialect in {"mysql", "mariadb"}:
        sql = sql.replace("?", "%s")
    elif dialect == "oracle":
        for index in range(1, count + 1):
            sql = sql.replace("?", f":{index}", 1)
    return sql


async def _execute(conn: Any, sql: str, params: tuple[Any, ...] = (), *, dialect: str = "sqlite") -> Any:
    """Run one statement on an asyncpg connection, an aiomysql/pymysql
    connection, or a DB-API-style connection/cursor.

    asyncpg takes bind parameters as positional varargs; aiomysql/pymysql
    connections take a single sequence parameter. On a connection without an
    ``execute`` method the returned cursor stays open until the caller closes
    it (``_fetchone`` reads ``fetchone`` and ``rowcount`` after execute).
    """
    sql = _render_sql(sql, dialect, len(params))
    if _is_asyncpg_conn(conn):
        return await conn.execute(sql, *params)
    if hasattr(conn, "execute"):
        # A synchronous DB-API connection (sqlite3) returns a cursor object
        # directly; an async connection returns an awaitable. ``_call``
        # resolves both shapes so the engine-neutral helpers work on either.
        return await _call(conn.execute, sql, params)
    cursor = conn.cursor()
    if inspect.isawaitable(cursor):
        cursor = await cursor
    try:
        await _call(cursor.execute, sql, params)
        return cursor
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result


async def _execute_rowcount(conn: Any, sql: str, params: tuple[Any, ...] = (), *, dialect: str = "sqlite") -> int:
    """Run one DML statement and return its affected-row count.

    The count is read before the cursor is closed: some drivers (python-oracledb)
    do not report it afterwards.
    """
    sql = _render_sql(sql, dialect, len(params))
    if _is_asyncpg_conn(conn):
        tag = await conn.execute(sql, *params)
        return int(str(tag).rsplit(" ", 1)[-1]) if tag else 0
    if hasattr(conn, "cursor"):
        # python-oracledb's connection.execute() returns nothing, so use a cursor.
        cursor = conn.cursor()
        if inspect.isawaitable(cursor):
            cursor = await cursor
        await _call(cursor.execute, sql, params)
    else:
        cursor = await _call(conn.execute, sql, params)
    try:
        return max(0, int(getattr(cursor, "rowcount", 0) or 0))
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result


def _row_mapping(row: Any, cursor: Any) -> Any:
    """Normalize one engine row into a ``{column: value}`` mapping."""
    if row is None:
        return None
    if isinstance(row, dict) or (cursor is None and hasattr(row, "items")):
        # SQLite rows are dicts; asyncpg Records are mapping-like with no cursor.
        return {str(key).lower(): normalize_row_value(value) for key, value in row.items()}
    keys = [str(item[0]).lower() for item in (cursor.description or ())]
    return {key: normalize_row_value(value) for key, value in zip(keys, row)}


async def _fetchone(conn: Any, sql: str, params: tuple[Any, ...] = (), *, dialect: str = "sqlite") -> Any:
    """Run one query and return the first row as a dict, or ``None``.

    asyncpg rows are already mapping-like; SQLite rows are dictionaries;
    DB-API-style cursors are zipped against ``cursor.description``.
    """
    if _is_asyncpg_conn(conn):
        row = await conn.fetchrow(_render_sql(sql, dialect, len(params)), *params)
        return _row_mapping(row, None)
    cursor = await _execute(conn, sql, params, dialect=dialect)
    try:
        row = await _call(cursor.fetchone)
        return _row_mapping(row, cursor)
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result


def _is_benign_row_insert_error(exc: Exception) -> bool:
    """True when exc is the primary-key/unique violation raised by a duplicate INSERT."""
    if is_oracle_db2_unique_violation(exc) or is_mysql_unique_violation(exc):
        return True
    sqlstate = str(getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", "") or "")
    db_code = getattr(exc, "code", None)
    return sqlstate in {"23505", "23P01", "42Y60"} or db_code in {1, -803, -144}


def _is_benign_lock_table_error(exc: Exception) -> bool:
    sqlstate = str(getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", "") or "")
    db_code = getattr(exc, "code", None)
    # Already exists: Oracle ORA-00955 (955 / 42710), Db2 SQL0601N (-601),
    # PostgreSQL 42P07 duplicate_table.
    # Does not exist: Oracle ORA-00942 (942 / 42S02), Db2 SQL0204N (-204),
    # PostgreSQL 42704 / 42S02 undefined_table.
    return sqlstate in {"42704", "42S02", "42P07", "42710"} or db_code in {942, -204, 955, -601}


class _ConnectionOwners:
    """Owner of a session lock, per connection and scope.

    Session locks (PostgreSQL advisory, MySQL/MariaDB GET_LOCK) belong to one
    connection and carry no owner of their own, so the repository remembers who
    took each one. Records live as long as the connection does: a weak map keyed
    by the connection object, so a connection that goes away without a release
    takes its records with it and a recycled ``id()`` can never inherit them.
    A driver connection that cannot be weakly referenced falls back to an
    ``id()``-keyed map capped at ``_FALLBACK_CAP`` records (oldest dropped).
    """

    _FALLBACK_CAP = 4096

    def __init__(self) -> None:
        self._weak: weakref.WeakKeyDictionary[Any, dict[str, str]] = weakref.WeakKeyDictionary()
        self._by_id: dict[tuple[int, str], str] = {}

    def set(self, conn: Any, scope: str, owner: str) -> None:
        try:
            self._weak.setdefault(conn, {})[scope] = owner
        except TypeError:
            self._by_id[(id(conn), scope)] = owner
            while len(self._by_id) > self._FALLBACK_CAP:
                self._by_id.pop(next(iter(self._by_id)))

    def get(self, conn: Any, scope: str) -> str | None:
        try:
            return self._weak.get(conn, {}).get(scope)
        except TypeError:
            return self._by_id.get((id(conn), scope))

    def pop(self, conn: Any, scope: str) -> None:
        try:
            self._weak.get(conn, {}).pop(scope, None)
        except TypeError:
            self._by_id.pop((id(conn), scope), None)


class SharedLockRepository(DistributedSharedLock):
    """Shared lifecycle lock exposed by every MNEMOS backend facade.

    PostgreSQL uses session advisory locks; MySQL-family engines use session
    ``GET_LOCK``/``RELEASE_LOCK`` with a shared namespace prefix; SQLite uses a
    lock table guarded by ``BEGIN IMMEDIATE``; Oracle and Db2 use persistent
    owner rows guarded by ``SELECT ... FOR UPDATE``.

    SQLite isolation: callers must use a write transaction (SQLite's default
    ``BEGIN IMMEDIATE``) so the lock-row check and insert are atomic across
    processes. SQLite's database-level write lock prevents any concurrent
    transaction from inserting or deleting the same scope until this one
    commits or rolls back.

    PostgreSQL advisory locks and MySQL-family named locks are reentrant per
    connection and ignore owner identity; release must use the acquiring connection.
    """

    def __init__(self, backend: Any) -> None:
        self._backend = backend
        self._dialect = _backend_dialect(backend)
        self._session_owners = _ConnectionOwners()

    @property
    def dialect(self) -> str:
        return self._dialect

    async def acquire(self, tx: Transaction, *, scope: str, owner: str, deadline_at: datetime) -> bool:
        scope, owner = validate_lifecycle_lock(scope, owner)
        deadline = _require_monotonic_deadline(deadline_at)
        if self._dialect in {"postgres", "mysql", "mariadb"}:
            acquired = await (
                self._acquire_postgres(tx, scope, owner, deadline)
                if self._dialect == "postgres"
                else self._acquire_mysql(tx, scope, owner, deadline)
            )
            if acquired:
                self._session_owners.set(_tx_connection(tx), scope, owner)
            return acquired
        if self._dialect == "sqlite":
            return await self._acquire_sqlite(tx, scope, owner, deadline_at, deadline)
        if self._dialect in {"oracle", "db2"}:
            return await self._acquire_row(tx, scope, owner, deadline_at, deadline)
        raise TypeError(f"unsupported shared-lock dialect: {self._dialect}")

    async def release(self, tx: Transaction, *, scope: str, owner: str) -> bool:
        scope, owner = validate_lifecycle_lock(scope, owner)
        if self._dialect == "postgres":
            conn = _tx_connection(tx)
            if self._session_owners.get(conn, scope) != owner:
                return False
            classid, objid = _pg_lock_ids(scope)
            row = await _fetchone(
                _tx_connection(tx),
                "SELECT pg_advisory_unlock($1, $2) AS released",
                (classid, objid),
                dialect=self._dialect,
            )
            released = bool(row and row.get("released") is True)
            if released:
                self._session_owners.pop(conn, scope)
            return released
        if self._dialect in {"mysql", "mariadb"}:
            conn = _tx_connection(tx)
            if self._session_owners.get(conn, scope) != owner:
                return False
            row = await _fetchone(
                _tx_connection(tx),
                "SELECT RELEASE_LOCK(?) AS released",
                (_mysql_lock_name(scope),),
                dialect=self._dialect,
            )
            released = bool(row and (row.get("released") in {1, True, "1"}))
            if released:
                self._session_owners.pop(conn, scope)
            return released
        # Row engines keep the owner in the row itself: the DELETE only matches the
        # caller's own row, from any connection, so no in-process record is needed.
        deleted = await _execute_rowcount(
            _tx_connection(tx),
            "DELETE FROM pinakes_shared_locks WHERE scope = ? AND owner = ?",
            (scope, owner),
            dialect=self._dialect,
        )
        return deleted > 0

    async def _acquire_postgres(self, tx: Transaction, scope: str, owner: str, deadline: float) -> bool:
        conn = _tx_connection(tx)
        classid, objid = _pg_lock_ids(scope)
        # pg_try_advisory_lock is session-reentrant (the same scope re-acquires
        # successfully on the same connection while held), so poll until
        # deadline instead of one non-blocking probe.
        while True:
            row = await _fetchone(
                conn,
                "SELECT pg_try_advisory_lock($1, $2) AS acquired",
                (classid, objid),
                dialect=self._dialect,
            )
            if row and row.get("acquired") is True:
                return True
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

    async def _acquire_mysql(self, tx: Transaction, scope: str, owner: str, deadline: float) -> bool:
        conn = _tx_connection(tx)
        # MySQL and MariaDB interpret the GET_LOCK timeout argument in whole
        # seconds; passing milliseconds would block up to 1000x too long.
        remaining_seconds = max(0, int(deadline - time.monotonic()))
        row = await _fetchone(
            conn,
            "SELECT GET_LOCK(?, ?) AS acquired",
            (_mysql_lock_name(scope), remaining_seconds),
            dialect=self._dialect,
        )
        return bool(row and row.get("acquired") in {1, True, "1"})

    async def _acquire_sqlite(
        self,
        tx: Transaction,
        scope: str,
        owner: str,
        deadline_at: datetime,
        deadline: float,
    ) -> bool:
        conn = _tx_connection(tx)
        # If the deadline is already in the past, refuse immediately rather
        # than inserting an expired lock row and reporting success.
        if time.monotonic() >= deadline:
            return False
        now = _utc_now().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        expires_at = _deadline_iso(deadline_at)
        # BEGIN IMMEDIATE is already issued by SqliteBackend.transactional()
        # (default write isolation). Inside that transaction the DELETE of
        # expired rows and the INSERT of this owner's row run atomically with
        # respect to other processes: SQLite's database-level write lock
        # prevents any other writer from inserting or deleting the same scope
        # until this transaction commits or rolls back.
        await _execute(
            conn,
            "DELETE FROM pinakes_shared_locks WHERE scope = ? AND expires_at <= ?",
            (scope, now),
            dialect=self._dialect,
        )
        existing = await _fetchone(
            conn,
            "SELECT owner, expires_at FROM pinakes_shared_locks WHERE scope = ?",
            (scope,),
            dialect=self._dialect,
        )
        if existing and existing.get("owner") == owner:
            updated = await _execute(
                conn,
                "UPDATE pinakes_shared_locks SET expires_at = ? WHERE scope = ? AND owner = ? AND expires_at = ?",
                (expires_at, scope, owner, existing.get("expires_at")),
                dialect=self._dialect,
            )
            return int(getattr(updated, "rowcount", 0) or 0) > 0
        result = await _execute(
            conn,
            "INSERT OR IGNORE INTO pinakes_shared_locks (scope, owner, expires_at) VALUES (?, ?, ?)",
            (scope, owner, expires_at),
            dialect=self._dialect,
        )
        return int(getattr(result, "rowcount", 0) or 0) > 0

    async def _acquire_row(
        self,
        tx: Transaction,
        scope: str,
        owner: str,
        deadline_at: datetime,
        deadline: float,
    ) -> bool:
        conn = _tx_connection(tx)
        expires_at = _deadline_iso(deadline_at)

        prior_call_timeout = getattr(conn, "call_timeout", None)
        db2_timeout_changed = False

        async def bound(operation: Any) -> Any:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            if self._dialect == "db2":
                # Db2 accepts whole seconds; zero means do not wait for a lock.
                seconds = max(0, math.floor(remaining))
                await asyncio.wait_for(
                    _execute(conn, f"SET CURRENT LOCK TIMEOUT {seconds}", dialect=self._dialect), remaining
                )
                nonlocal db2_timeout_changed
                db2_timeout_changed = True
            if self._dialect == "oracle" and hasattr(conn, "call_timeout"):
                # Looser than the asyncio deadline so wait_for always expires first; a server-side
                # cancel that fires together with it would land on the next call (ORA-01013).
                conn.call_timeout = max(1, int(remaining * 1000)) + 1000
            return await asyncio.wait_for(operation(), remaining)

        async def run(sql: str, params: tuple[Any, ...] = ()) -> Any:
            return await bound(lambda: _execute(conn, sql, params, dialect=self._dialect))

        async def read(sql: str, params: tuple[Any, ...] = ()) -> Any:
            return await bound(lambda: _fetchone(conn, sql, params, dialect=self._dialect))

        def is_contention(exc: Exception) -> bool:
            message = str(exc).upper()
            code = getattr(exc, "code", None)
            state = str(getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", ""))
            if self._dialect == "oracle":
                return code == 54 or any(
                    token in message for token in ("DPY-4011", "DPY-4024", "ORA-03136", "ORA-00054")
                )
            return code in {-911, -913} or state in {"57033", "40001"} or "SQL0911N" in message

        # Db2 does not support NOWAIT; its non-blocking form is WITH RS.
        # Oracle supports FOR UPDATE NOWAIT and raises ORA-00054 (sqlstate
        # 55W03, code 54) when another transaction holds the row.
        select_lock_sql = (
            "SELECT owner, expires_at FROM pinakes_shared_locks WHERE scope = ? FOR FETCH ONLY WITH RS"
            if self._dialect == "db2"
            else "SELECT owner, expires_at FROM pinakes_shared_locks WHERE scope = ? FOR UPDATE NOWAIT"
        )
        try:
            while True:
                now = _utc_now().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                try:
                    await run("DELETE FROM pinakes_shared_locks WHERE scope = ? AND expires_at <= ?", (scope, now))
                except Exception as exc:
                    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
                        return False
                    if not _is_benign_lock_table_error(exc):
                        if is_contention(exc):
                            if time.monotonic() >= deadline:
                                return False
                            await asyncio.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
                            continue
                        raise
                try:
                    await run(
                        "INSERT INTO pinakes_shared_locks (scope, owner, expires_at) VALUES (?, ?, ?)",
                        (scope, owner, expires_at),
                    )
                    return True
                except Exception as exc:
                    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
                        return False
                    if is_contention(exc):
                        if time.monotonic() >= deadline:
                            return False
                        await asyncio.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
                        continue
                    if not _is_benign_row_insert_error(exc):
                        raise

                # INSERT conflicted. Try to pin the current holder row so no
                # concurrent transaction can modify or delete it while we decide.
                # If the row vanished between the conflict and the SELECT (the
                # holder released or expired in that gap), retry the loop.
                try:
                    row = await read(select_lock_sql, (scope,))
                except Exception as exc:
                    # Oracle ORA-00054 / Db2 lock-timeout and deadlock codes mean
                    # the holder row is pinned elsewhere: back off and retry until
                    # the deadline.
                    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)) or is_contention(exc):
                        if time.monotonic() >= deadline:
                            return False
                        await asyncio.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
                        continue
                    raise

                if row is not None:
                    current_owner = str(row.get("owner") or "")
                    current_expires = str(row.get("expires_at") or "")
                    if current_owner == owner:
                        updated = await run(
                            "UPDATE pinakes_shared_locks SET expires_at = ? WHERE scope = ? AND owner = ? AND expires_at = ?",
                            (expires_at, scope, current_owner, current_expires),
                        )
                        if int(getattr(updated, "rowcount", 0) or 0) > 0:
                            return True
                    if current_expires <= now:
                        updated = await run(
                            "UPDATE pinakes_shared_locks SET owner = ?, expires_at = ? WHERE scope = ? AND owner = ? AND expires_at = ?",
                            (owner, expires_at, scope, current_owner, current_expires),
                        )
                        if int(getattr(updated, "rowcount", 0) or 0) > 0:
                            return True
                    # Held by another owner and unexpired: poll until the deadline
                    # instead of returning False immediately.
                    if time.monotonic() >= deadline:
                        return False
                    await asyncio.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
                    continue
                if time.monotonic() >= deadline:
                    return False
                await asyncio.sleep(min(0.1, max(0.0, deadline - time.monotonic())))

        finally:
            if self._dialect == "oracle" and hasattr(conn, "call_timeout"):
                conn.call_timeout = prior_call_timeout
            elif self._dialect == "db2" and db2_timeout_changed:
                try:
                    # NULL returns the special register to the database default
                    # (LOCKTIMEOUT); a pooled connection must not keep our bound.
                    await _execute(conn, "SET CURRENT LOCK TIMEOUT NULL", dialect=self._dialect)
                except Exception:
                    logger.warning("could not reset CURRENT LOCK TIMEOUT after a shared-lock acquire", exc_info=True)


async def ensure_postgres_lock_schema(conn: Any) -> None:
    """PostgreSQL uses session advisory locks; no DDL is needed."""
    return None


async def ensure_sqlite_lock_schema(conn: Any) -> None:
    await _execute(conn, _SQLITE_LOCK_SCHEMA.strip())


async def ensure_mysql_pinakes_lock_schema(conn: Any) -> None:
    """No-op: MySQL/MariaDB shared locks use session GET_LOCK/RELEASE_LOCK,
    which need no table."""
    return None


async def ensure_oracle_lock_schema(pool: Any) -> None:
    async with pool.acquire() as conn:
        cursor = await _call(conn.cursor)
        try:
            try:
                await _execute_cursor_statement(
                    cursor, _ORACLE_LOCK_SCHEMA.strip(), Path("<shared_lock_schema>"), "oracle"
                )
            except Exception as exc:
                if not _is_benign_lock_table_error(exc):
                    raise
            await _call(conn.commit)
        finally:
            await _call(cursor.close)


async def ensure_db2_lock_schema(pool: Any) -> None:
    async with pool.acquire() as conn:
        cursor = await _call(conn.cursor)
        try:
            try:
                await _execute_cursor_statement(cursor, _DB2_LOCK_SCHEMA.strip(), Path("<shared_lock_schema>"), "db2")
            except Exception as exc:
                if not _is_benign_lock_table_error(exc):
                    raise
            await _call(conn.commit)
        finally:
            await _call(cursor.close)


__all__ = [
    "SharedLockRepository",
    "ensure_postgres_lock_schema",
    "ensure_sqlite_lock_schema",
    "ensure_mysql_pinakes_lock_schema",
    "ensure_oracle_lock_schema",
    "ensure_db2_lock_schema",
]
