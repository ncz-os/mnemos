"""The connection and transaction contract that MNEMOS and Hive repositories are built on.

Products keep their domain repositories. They borrow a ``Transaction`` from a ``Backend`` and
speak the aiosqlite-shaped surface: ``execute`` is awaitable or an async context manager and
yields a cursor, SQL uses ``?`` placeholders, and the backend translates them for its driver.
``Backend.connection()`` lends a transaction. The caller commits; uncommitted work is rolled back
when the block ends or raises. ``commit_on_exit=True`` makes a clean exit commit.
"""

from __future__ import annotations

import itertools
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from typing import Any, Protocol, runtime_checkable

from .backends import normalize_backend


@runtime_checkable
class Cursor(Protocol):
    rowcount: int

    async def fetchone(self) -> Any: ...

    async def fetchall(self) -> list[Any]: ...

    async def close(self) -> None: ...

    def __aiter__(self) -> Any: ...


@runtime_checkable
class Transaction(Protocol):
    """One open transaction on one connection."""

    def execute(self, sql: str, params: Any = ...) -> Any: ...

    async def executemany(self, sql: str, seq_of_params: Any) -> Any: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...


@runtime_checkable
class NestableTransaction(Transaction, Protocol):
    """A transaction that can open savepoint scopes and expose its driver connection.

    A separate protocol so doubles that only commit and roll back stay valid ``Transaction``s.
    """

    def savepoint(self) -> AbstractAsyncContextManager[Any]: ...

    def raw_connection(self) -> Any: ...


class ExecuteResult:
    """Awaitable and async-context result of ``execute``, as aiosqlite returns it."""

    def __init__(self, run: Awaitable[Any]):
        self._run = run
        self._cursor: Any = None

    def __await__(self):
        return self._run.__await__()

    async def __aenter__(self) -> Any:
        self._cursor = await self._run
        return self._cursor

    async def __aexit__(self, *_exc: object) -> None:
        if self._cursor is not None:
            await self._cursor.close()


class RowCursor:
    """A cursor over rows fetched up front, for drivers that return whole result sets."""

    def __init__(self, rows: Sequence[Any] = (), rowcount: int = 0, lastrowid: int | None = None):
        self._rows = list(rows)
        self._i = 0
        self.rowcount = rowcount
        self.lastrowid = lastrowid

    def __aiter__(self) -> RowCursor:
        return self

    async def __anext__(self) -> Any:
        row = await self.fetchone()
        if row is None:
            raise StopAsyncIteration
        return row

    async def fetchone(self) -> Any:
        if self._i >= len(self._rows):
            return None
        row = self._rows[self._i]
        self._i += 1
        return row

    async def fetchall(self) -> list[Any]:
        rows = self._rows[self._i :]
        self._i = len(self._rows)
        return rows

    async def close(self) -> None:
        return None


class Backend(ABC):
    """Lifecycle and transaction borrowing for one database."""

    #: Canonical backend name from :mod:`epimone.backends`.
    name: str

    def __init__(self, name: str):
        self.name = normalize_backend(name)

    @abstractmethod
    async def init(self) -> None:
        """Open the pool or file. Safe to call once before ``connection``."""

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    def connection(self, *, commit_on_exit: bool = False) -> AbstractAsyncContextManager[NestableTransaction]:
        """Borrow a transaction.

        The caller commits explicitly; anything still uncommitted when the block ends is rolled back,
        and so is everything when the block raises. ``commit_on_exit=True`` commits on a clean exit
        instead, for blocks that are one unit of work.
        """


class SavepointNames:
    """Unique savepoint names within one transaction, so an inner rollback never unwinds an outer scope."""

    def __init__(self) -> None:
        self._counter = itertools.count(1)

    def next(self) -> str:
        return f"epimone_sp_{next(self._counter)}"


@asynccontextmanager
async def savepoint_scope(tx: Any, names: SavepointNames) -> AsyncIterator[Any]:
    """Standard SAVEPOINT / RELEASE / ROLLBACK TO scope for any transaction that runs those statements."""
    name = names.next()
    await tx.execute(f"SAVEPOINT {name}")
    try:
        yield tx
    except BaseException:
        # ROLLBACK TO keeps the savepoint, so RELEASE removes it. A failure while cleaning up (for
        # example a dead connection) must not replace the error that is already propagating.
        with suppress(Exception):
            await tx.execute(f"ROLLBACK TO SAVEPOINT {name}")
            await tx.execute(f"RELEASE SAVEPOINT {name}")
        raise
    else:
        await tx.execute(f"RELEASE SAVEPOINT {name}")
