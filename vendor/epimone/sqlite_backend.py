"""SQLite reference backend for the connection contract."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from .backends import parse_dsn, require_driver
from .connection import Backend, ExecuteResult, NestableTransaction, SavepointNames, savepoint_scope


class SqliteTransaction:
    """One aiosqlite connection used as a transaction. ``execute`` passes straight through."""

    def __init__(self, conn: Any):
        self._conn = conn
        self._names = SavepointNames()

    def execute(self, sql: str, params: Any = ()) -> ExecuteResult:
        return ExecuteResult(self._conn.execute(sql, params))

    async def executemany(self, sql: str, seq_of_params: Any) -> Any:
        return await self._conn.executemany(sql, seq_of_params)

    async def commit(self) -> None:
        """Commit, then reopen a transaction so later statements stay inside one."""
        await self._conn.execute("COMMIT")
        await self._conn.execute("BEGIN")

    async def rollback(self) -> None:
        await self._conn.execute("ROLLBACK")
        await self._conn.execute("BEGIN")

    def savepoint(self):
        return savepoint_scope(self, self._names)

    def raw_connection(self) -> Any:
        return self._conn


class SqliteBackend(Backend):
    def __init__(self, dsn: str):
        super().__init__("sqlite")
        self._args = parse_dsn("sqlite", dsn)
        self._ready = False

    async def init(self) -> None:
        require_driver("sqlite")
        self._ready = True

    async def close(self) -> None:
        self._ready = False

    @asynccontextmanager
    async def connection(self, *, commit_on_exit: bool = False) -> AsyncIterator[NestableTransaction]:
        if not self._ready:
            raise RuntimeError("Call init() before borrowing a connection.")
        aiosqlite = require_driver("sqlite")
        # Autocommit mode, so BEGIN/COMMIT below are explicit and savepoints always have a transaction.
        async with aiosqlite.connect(**self._args, isolation_level=None) as conn:
            await conn.execute("PRAGMA foreign_keys = ON")
            await conn.execute("BEGIN")
            tx = SqliteTransaction(conn)
            try:
                yield tx
            except BaseException:
                if conn.in_transaction:
                    await conn.execute("ROLLBACK")
                raise
            else:
                if conn.in_transaction:
                    await conn.execute("COMMIT" if commit_on_exit else "ROLLBACK")
