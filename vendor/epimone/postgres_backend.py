"""PostgreSQL backend for the connection contract, over asyncpg.

Generic parts only. A product plugs in what is its own through ``StatementHooks`` and ``rewrite``:
Hive renames its JSON helper functions and tracks its advisory-lock order there.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, contextmanager, suppress
from typing import Any

from .backends import require_driver
from .connection import (
    Backend,
    ExecuteResult,
    NestableTransaction,
    RowCursor,
    SavepointNames,
    savepoint_scope,
)
from .dialect import to_numbered
from .migrate import split_postgres_statements

log = logging.getLogger("epimone.postgres")

#: A data-modifying CTE, e.g. ``WITH inserted AS (INSERT ...) SELECT ...``.
_WITH_WRITE = re.compile(r"\b(INSERT|UPDATE|DELETE)\b")
_NULL_CHECK = re.compile(r"\$(\d+)(\s+IS\s+(?:NOT\s+)?NULL)", re.IGNORECASE)
#: Statements that take no row lock: transaction control and savepoints.
_CONTROL = ("SAVEPOINT", "RELEASE", "ROLLBACK", "BEGIN", "COMMIT", "SET ", "LISTEN", "UNLISTEN", "NOTIFY")

READ = "read"
READ_LOCKING = "read_locking"
CONTROL = "control"
WRITE = "write"


def classify_statement(sql: str) -> str:
    """``read``, ``read_locking`` (takes row locks or writes through a CTE), ``control`` or ``write``."""
    upper = sql.lstrip().upper()
    if upper.startswith(("SELECT", "WITH", "PRAGMA")):
        if "FOR UPDATE" in upper or (upper.startswith("WITH") and _WITH_WRITE.search(upper)):
            return READ_LOCKING
        return READ
    if upper.startswith(_CONTROL):
        return CONTROL
    return WRITE


def _pg_type_for(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, float):
        return "double precision"
    return "text"


def type_null_checks(sql: str, params: Any) -> str:
    """``$n IS [NOT] NULL`` becomes ``$n::<type> IS [NOT] NULL``.

    A bind that appears only in a NULL test has no type PostgreSQL can infer. The cast comes from the
    bound Python value; None casts to text, which is right for a NULL of any type.
    """
    values = list(params or ())

    def repl(m: re.Match) -> str:
        idx = int(m.group(1)) - 1
        value = values[idx] if 0 <= idx < len(values) else None
        return f"${m.group(1)}::{_pg_type_for(value)}{m.group(2)}"

    return _NULL_CHECK.sub(repl, sql)


class StatementHooks:
    """Observation points for product bookkeeping (lock order, write tracking). All no-ops by default."""

    def statement(self, sql: str, kind: str) -> None:
        """Called before each statement runs, with its ``classify_statement`` kind."""

    def transaction_ended(self) -> None:
        """Called after commit or rollback, including a failed one."""


class PostgresTransaction:
    """One asyncpg connection used as a transaction. The transaction starts on the first statement."""

    def __init__(
        self,
        conn: Any,
        *,
        fatal_errors: tuple[type[BaseException], ...] = (),
        rewrite: Callable[[str], str] | None = None,
        hooks: StatementHooks | None = None,
    ):
        self._conn = conn
        self._fatal_errors = fatal_errors
        self._rewrite = rewrite or (lambda sql: sql)
        self._hooks = hooks or StatementHooks()
        self._transaction: Any = None
        self._discarded = False
        self._names = SavepointNames()

    @contextmanager
    def _driver_io(self):
        # A fatal driver error means the connection's protocol state is unknown: it must never serve again.
        if self._discarded:
            raise ConnectionError("Postgres connection discarded")
        try:
            yield
        except self._fatal_errors:
            self.discard()
            raise

    def discard(self) -> None:
        self._discarded = True
        # terminate() never waits for a pending command or a cancellation handshake.
        with suppress(Exception):
            self._conn.terminate()

    @property
    def discarded(self) -> bool:
        return self._discarded

    async def _begin(self) -> None:
        if self._transaction is None:
            with self._driver_io():
                transaction = self._conn.transaction()
                await transaction.start()
            self._transaction = transaction

    def _translate(self, sql: str, params: Any) -> str:
        return type_null_checks(to_numbered(self._rewrite(sql)), params)

    def execute(self, sql: str, params: Any = None) -> ExecuteResult:
        return ExecuteResult(self._run(sql, params))

    async def _run(self, sql: str, params: Any = None) -> RowCursor:
        await self._begin()
        translated = self._translate(sql, params)
        kind = classify_statement(sql)
        self._hooks.statement(sql, kind)
        if kind in (READ, READ_LOCKING):
            with self._driver_io():
                rows = await self._conn.fetch(translated, *(params or ()))
            return RowCursor([tuple(r) for r in rows], rowcount=len(rows))
        with self._driver_io():
            tag = await self._conn.execute(translated, *(params or ()))
        # asyncpg returns command tags (UPDATE 0, DELETE 2, INSERT 0 1). A lost compare-and-set stays zero.
        count = tag.rsplit(" ", 1)[-1]
        return RowCursor(rowcount=int(count) if count.isdigit() else 0)

    async def executemany(self, sql: str, seq_of_params: Any) -> RowCursor:
        seq = [tuple(p) for p in seq_of_params]
        await self._begin()
        self._hooks.statement(sql, WRITE)
        translated = self._translate(sql, seq[0] if seq else ())
        with self._driver_io():
            await self._conn.executemany(translated, seq)
        return RowCursor(rowcount=len(seq))

    async def executescript(self, script: str) -> RowCursor:
        await self._begin()
        for statement in split_postgres_statements(script):
            self._hooks.statement(statement, classify_statement(statement))
            with self._driver_io():
                await self._conn.execute(self._rewrite(statement))
        return RowCursor()

    async def commit(self) -> None:
        if self._transaction is not None:
            try:
                with self._driver_io():
                    await self._transaction.commit()
            finally:
                self._transaction = None
                self._hooks.transaction_ended()

    async def rollback(self) -> None:
        if self._transaction is not None:
            try:
                if not self._discarded:
                    with self._driver_io():
                        await self._transaction.rollback()
            finally:
                self._transaction = None
                self._hooks.transaction_ended()

    def savepoint(self):
        return savepoint_scope(self, self._names)

    def raw_connection(self) -> Any:
        return self._conn


async def _return_connection(pool: Any, conn: Any, timeout: float) -> None:
    """Give a connection back without letting that step hang or hide the request's own error."""
    try:
        if pool is not None:
            await pool.release(conn, timeout=timeout)
        else:
            await asyncio.shield(conn.close(timeout=timeout))
    except Exception:
        log.warning("returning a postgres connection failed; terminating it", exc_info=True)
        with suppress(Exception):
            conn.terminate()


def _fatal_error_types(fatal_errors: tuple[type[BaseException], ...] | None) -> tuple[type[BaseException], ...]:
    if fatal_errors is not None:
        return fatal_errors
    asyncpg = require_driver("postgres")
    return (asyncpg.InternalClientError, asyncpg.InterfaceError, asyncpg.PostgresConnectionError)


@asynccontextmanager
async def borrow_connection(
    pool: Any,
    *,
    acquire_timeout: float | None = None,
    release_timeout: float = 10.0,
    bounded_release: bool = True,
    fatal_errors: tuple[type[BaseException], ...] | None = None,
) -> AsyncIterator[Any]:
    """Lend one asyncpg connection from ``pool``.

    The release is shielded and bounded by ``release_timeout`` (``bounded_release=False`` leaves release to the
    pool's own ``async with acquire()``, which asyncpg also shields); a failed release terminates the connection
    instead of raising over the caller's own error. A fatal driver error (default: asyncpg's internal client,
    interface and connection errors) terminates the connection before it goes back, so it never serves again.

    A pool-like object whose ``acquire()`` only works as ``async with`` (a wrapper or a test double) is lent
    through that context manager and releases itself; the fatal-error rule still applies.
    """
    fatal = _fatal_error_types(fatal_errors)
    ctx = pool.acquire() if acquire_timeout is None else pool.acquire(timeout=acquire_timeout)
    if hasattr(ctx, "__aenter__") and (not bounded_release or not hasattr(ctx, "__await__")):
        async with ctx as conn:
            try:
                yield conn
            except fatal:
                with suppress(Exception):
                    conn.terminate()
                raise
        return
    conn = await ctx
    try:
        yield conn
    except fatal:
        with suppress(Exception):
            conn.terminate()
        raise
    finally:
        await _return_connection(pool, conn, release_timeout)


class PostgresBackend(Backend):
    """An asyncpg pool bound to the event loop that created it, or one connection per borrow."""

    def __init__(
        self,
        dsn: str,
        *,
        pooled: bool = True,
        min_size: int = 1,
        max_size: int = 10,
        acquire_timeout: float = 30.0,
        release_timeout: float = 10.0,
        rewrite: Callable[[str], str] | None = None,
        hooks_factory: Callable[[], StatementHooks] | None = None,
    ):
        super().__init__("postgres")
        self.dsn = dsn
        self.pooled = pooled
        self.min_size = min_size
        self.max_size = max_size
        self.acquire_timeout = acquire_timeout
        self.release_timeout = release_timeout
        self._rewrite = rewrite
        self._hooks_factory = hooks_factory
        self._pool: Any = None
        self._pool_loop: Any = None
        self._pool_lock: asyncio.Lock | None = None
        self._pool_lock_loop: Any = None

    def _drop_pool(self) -> None:
        """Terminate and forget the pool. terminate() is safe from a loop other than the owner's."""
        pool, owner, self._pool, self._pool_loop = self._pool, self._pool_loop, None, None
        if pool is None or pool._closed:
            return
        if owner is not None and owner.is_closed():
            return
        pool.terminate()

    async def _get_pool(self) -> Any:
        asyncpg = require_driver("postgres")
        loop = asyncio.get_running_loop()
        if self._pool is not None and self._pool_loop is loop and not self._pool._closed:
            return self._pool
        if self._pool_lock is None or self._pool_lock_loop is not loop:
            self._pool_lock, self._pool_lock_loop = asyncio.Lock(), loop
        async with self._pool_lock:
            if self._pool is None or self._pool_loop is not loop or self._pool._closed:
                self._drop_pool()
                self._pool = await asyncpg.create_pool(self.dsn, min_size=self.min_size, max_size=self.max_size)
                self._pool_loop = loop
        return self._pool

    async def init(self) -> None:
        require_driver("postgres")

    async def close(self) -> None:
        if self._pool is not None and self._pool_loop is asyncio.get_running_loop() and not self._pool._closed:
            pool, self._pool, self._pool_loop = self._pool, None, None
            await pool.close()
        else:
            self._drop_pool()

    @asynccontextmanager
    async def connection(self, *, commit_on_exit: bool = False) -> AsyncIterator[NestableTransaction]:
        asyncpg = require_driver("postgres")
        pool = await self._get_pool() if self.pooled else None
        if pool is not None:
            conn = await pool.acquire(timeout=self.acquire_timeout)
        else:
            conn = await asyncpg.connect(self.dsn, timeout=self.acquire_timeout)
        tx = PostgresTransaction(
            conn,
            fatal_errors=(
                asyncpg.InternalClientError,
                asyncpg.InterfaceError,
                asyncpg.PostgresConnectionError,
            ),
            rewrite=self._rewrite,
            hooks=self._hooks_factory() if self._hooks_factory else None,
        )
        try:
            try:
                yield tx
            except BaseException:
                try:
                    await tx.rollback()
                except BaseException:
                    log.warning("rollback after a failed request failed; terminating its connection", exc_info=True)
                    tx.discard()
                raise
            else:
                try:
                    if commit_on_exit:
                        await tx.commit()
                    else:
                        await tx.rollback()
                except BaseException:
                    tx.discard()
                    raise
        finally:
            await _return_connection(pool, conn, self.release_timeout)
