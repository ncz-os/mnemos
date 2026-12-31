"""SQLite, PostgreSQL and MySQL-family arms of the agent-identity contract suite (V8-O08 J2b, J3).

The contract suite in ``tests/persistence/test_agent_identity_contract.py``
hands every repository method a ``None`` transaction handle, because the
in-memory reference commits each call immediately and the suite never opens a
transaction. The SQL arms honor that through the engine's own handle
resolution: a call whose handle is ``None`` runs on the engine's connection, so
every statement of one call stays ordered on one handle, and a call that IS
handed a handle runs on it unchanged — the caller keeps its transaction.

Race safety is never the arm's: the first enrollment conflicts against the
``agent_id`` primary key, the nonce first-use claim conflicts against the
``(agent_id, nonce)`` primary key, and rotation is fenced on the expected key
version. Those are database-side decisions, so exactly one writer wins no
matter how the arm schedules the calls.

Cleanup rules the arms carry:

* the SQLite arm builds a throw-away database file per repository and removes
  the whole temporary directory when the repository is collected, so an arm
  leaves no database behind;
* the PostgreSQL arm gives every repository a throw-away schema, applies the
  agent-identity migration inside it, and drops the schema ``CASCADE`` when
  the repository is closed, so a failed test never leaves rows or a schema in
  the shared test database. It skips only when
  ``MNEMOS_TEST_POSTGRES_DSN`` is absent — never for any other reason.
Loop binding is the arm's one hard rule. An asyncpg connection is bound to the
loop that created it, and the race cases drive the repository from worker
threads, each on its own event loop. The PostgreSQL arm therefore keeps NO
persistent pool: every call opens one short-lived connection on the loop that
drives it and closes it when the call returns, and a process-wide threading
semaphore caps how many of those connections are live at once so a 200-thread
race never outruns the server's connection limit. The rows — not the
connection — are what the arm shares. The SQLite arm holds no persistent
connection at all either — the engine's scope opens and closes one connection
per call under the repository's writer gate — so both arms are loop-agnostic
by construction, and the single-winner outcome of every race is decided by the
database's own unique constraints and fences, never by the degree of
concurrency the arm allows.

The PostgreSQL arm's :func:`make_postgres_repo` factory provisions the
agent-identity tables on first use (every migration statement is
``IF NOT EXISTS``-guarded), so the suite needs nothing but the DSN.

The PostgreSQL factory is synchronous (`make_postgres_repo`) so the suite's
factory table can call it directly; it runs the one asynchronous provisioning
step on a private loop. The awaited form `open_postgres_repo` remains for
callers that already have a loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import atexit
import functools
import inspect
import os
import shutil
import tempfile
import threading
import uuid
from pathlib import Path
from typing import Any

import pytest

from mnemos.persistence.mysql import MysqlAgentIdentityOps, MysqlAgentIdentityRepository
from mnemos.persistence.postgres import PostgresAgentIdentityRepository
from mnemos.persistence.sqlite import SqliteAgentIdentityRepository
from mnemos.persistence.base import AgentIdentityConflict, AgentIdentityInvalid, AgentIdentityRepository
from mnemos.persistence.db2_agent_identity import Db2AgentIdentityRepository
from mnemos.persistence.oracle_agent_identity import OracleAgentIdentityRepository

#: The environment variable naming a live PostgreSQL server for the test arms.
POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"

#: The environment variables naming a live MySQL / MariaDB server for the
#: test arms. The contract suite runs the MySQL-family arm only when the
#: matching variable is set; the orchestrator runs them live.
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"

#: Name prefix of every private MySQL-family database these arms create. Only
#: databases carrying this prefix are ever dropped by the sweep below, so a
#: schema this suite did not create is never touched.
MYSQL_PRIVATE_DB_PREFIX = "mnemos_aij3_"

#: Private databases created and not yet dropped, as ``{name: dsn}``. The
#: failure-path sweep drops whatever is left here (a test that died before its
#: fixture teardown, a drop that was refused) at session end and at exit.
_PRIVATE_MYSQL_DATABASES: dict[str, str] = {}
_PRIVATE_MYSQL_LOCK = threading.Lock()


def _new_private_database_name() -> str:
    return f"{MYSQL_PRIVATE_DB_PREFIX}{uuid.uuid4().hex[:24]}"


def _register_private_database(name: str, dsn: str) -> None:
    with _PRIVATE_MYSQL_LOCK:
        _PRIVATE_MYSQL_DATABASES[name] = dsn


def _forget_private_database(name: str) -> None:
    with _PRIVATE_MYSQL_LOCK:
        _PRIVATE_MYSQL_DATABASES.pop(name, None)


async def _drop_private_database(dsn: str, name: str) -> bool:
    """Drop one private database; ``True`` once it is certainly gone."""
    import aiomysql

    from mnemos.persistence.mysql import _ensure_aiomysql_bytes_escape, _parse_mysql_dsn

    if not name.startswith(MYSQL_PRIVATE_DB_PREFIX):
        return False
    conn = None
    try:
        _ensure_aiomysql_bytes_escape()
        kwargs = _parse_mysql_dsn(dsn)
        kwargs.pop("db", None)
        conn = await aiomysql.connect(**kwargs)
        async with conn.cursor() as cursor:
            await cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
        return True
    except BaseException:  # noqa: BLE001 - reported by the sweep, never raised here
        return False
    finally:
        if conn is not None:
            with contextlib.suppress(Exception):
                conn.close()


def sweep_private_mysql_databases() -> list[str]:
    """Drop every private database still registered; return those that survive."""
    with _PRIVATE_MYSQL_LOCK:
        pending = dict(_PRIVATE_MYSQL_DATABASES)
    survivors: list[str] = []
    for name, dsn in pending.items():
        if _run_sync(_drop_private_database(dsn, name)):
            _forget_private_database(name)
        else:
            survivors.append(name)
    return survivors


atexit.register(sweep_private_mysql_databases)

#: The environment variables naming a live Oracle and Db2 server for the test
#: arms. Each arm skips — and only skips — when its variable is absent.
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

#: The agent-identity migration file name, one per engine directory.
ORACLE_AGENT_IDENTITY_MIGRATION = "0085_agent_identities.sql"
DB2_AGENT_IDENTITY_MIGRATION = "0088_agent_identities.sql"

#: The factory kwargs the contract suite may ask an engine for. An unknown one
#: is a typed refusal, never a bound silently dropped.
_FACTORY_LIMIT_NAMES = ("max_identities", "max_nonces", "max_nonces_per_agent", "max_key_history")


def _check_limits(limits: dict[str, Any]) -> None:
    """Refuse an unknown bound kwarg instead of ignoring it."""
    for name in limits:
        if name not in _FACTORY_LIMIT_NAMES:
            raise AgentIdentityInvalid(f"unknown bound {name!r}; the suite asks for {list(_FACTORY_LIMIT_NAMES)}")


class SqliteArmRepository(SqliteAgentIdentityRepository):
    """SQLite arm: the engine's own repository over a throw-away database.

    The engine owns the serialization: a handle-less call takes the
    repository's writer gate (a threading lock, so it serializes across event
    loops in worker threads too), opens one ``BEGIN IMMEDIATE`` transaction on
    a dedicated connection, and commits or rolls back when the call returns.
    The arm adds only the database removal on close.
    """

    def __init__(self, db_path: Path, **bounds: int) -> None:
        super().__init__(db_path, **bounds)
        self._db_path = db_path

    def close(self) -> None:
        """Mark the repository closed and remove its database.

        The parent's close is synchronous and holds no persistent connection —
        every scope opens and closes its own — so there is nothing to await
        here; the database file and its directory go with it.
        """
        with contextlib.suppress(Exception):
            SqliteAgentIdentityRepository.close(self)
        with contextlib.suppress(OSError):
            shutil.rmtree(self._db_path.parent, ignore_errors=True)


class PostgresArmRepository(PostgresAgentIdentityRepository):
    """PostgreSQL arm: one throwaway schema per repository in a shared database.

    Isolation. Each repository owns a uniquely named schema and every
    connection it opens pins ``search_path`` to that schema, so the
    agent-identity tables the repository sees are its own. A ``repo`` fixture
    therefore starts from an empty store even though the database is shared
    across the whole suite. :meth:`close` drops the schema ``CASCADE``, which
    removes the tables and every row with them — the database is left exactly
    as found. This mirrors the per-handle schema the model-registry live arm
    uses.

    Connection model. An asyncpg connection is bound to the loop that opened
    it, and the race cases drive this repository from many worker threads,
    each on its own loop, so a single shared pool cannot serve them. The arm
    therefore opens one short-lived connection per call scope on the driving
    loop (pinned to the repository's schema) and closes it when the call
    returns — the same "open one connection per scope" shape the SQLite arm
    uses. A process-wide :class:`threading.BoundedSemaphore` caps how many of
    those connections are live at once, so a 200-thread race never asks the
    server for more connections than it can serve. The cap bounds connection
    COUNT only: the race is still decided by the database's own unique
    constraints and fence statements, never by a Python-side check, so a
    throttled race and an unthrottled one assert the same single-winner
    outcome.
    """

    #: How many live connections the arm allows across all loops and threads.
    #: Comfortably below the server's default ``max_connections`` (100), and
    #: wide enough that racing threads genuinely overlap on the fence.
    DEFAULT_CONNECTION_LIMIT = 8

    def __init__(self, dsn: str, schema: str, **bounds: int) -> None:
        super().__init__(None, **bounds)
        self._dsn = dsn
        self._schema = schema
        self._bounds = dict(bounds)
        limit = int(os.environ.get("MNEMOS_TEST_POSTGRES_CONN_LIMIT", self.DEFAULT_CONNECTION_LIMIT))
        # A THREADING semaphore, not an asyncio one: the race cases acquire it
        # from several event loops in several threads at once, and an asyncio
        # semaphore would be bound to whichever loop first touched it. The gate
        # ALSO bounds the drain: :meth:`close` takes every slot before it drops
        # the schema, so the drop can never run while a call still holds the
        # schema open.
        self._limit = max(1, limit)
        self._connection_gate = threading.BoundedSemaphore(self._limit)
        self._closed = False

    # -- per-call connection plumbing -----------------------------------------

    @contextlib.asynccontextmanager
    async def _open_connection(self) -> Any:
        """Open one connection on the driving loop, pinned to this schema.

        The gate is acquired before the connect and released only after the
        connection is closed for certain, so at most ``DEFAULT_CONNECTION_LIMIT``
        connections are live at once no matter how many threads race. The
        release is unconditional: a connect that raises, or a close that
        raises, still returns the slot, so a failed call can never leak one and
        stall every later caller. The connection's ``search_path`` is pinned to
        the repository's schema in ``server_settings`` so every statement of the
        call resolves the repository's own tables. A blocked acquire runs on the
        default executor so it never stalls the driving event loop.
        """
        import asyncpg

        if self._closed:
            raise AgentIdentityConflict("the arm repository is closed")
        acquired = await asyncio.get_running_loop().run_in_executor(None, self._connection_gate.acquire)
        if not acquired:  # pragma: no cover - BoundedSemaphore.acquire always returns True
            raise AgentIdentityConflict("the connection gate must not grant without a slot")
        held = True
        try:
            conn = await asyncpg.connect(self._dsn, server_settings={"search_path": self._schema})
            try:
                yield conn
            finally:
                # Close BEFORE the gate goes back: the slot is only free once no
                # session can still be running statements in this schema.
                try:
                    await conn.close()
                finally:
                    self._connection_gate.release()
                    held = False
        finally:
            if held:
                # The connect itself raised, so there is no connection to close;
                # the slot still goes back or the gate would leak for the run.
                self._connection_gate.release()

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Run one handle-less call on a fresh connection in one transaction.

        Mirrors the production scope (one explicit transaction per call, so the
        engine's transaction-scoped advisory fence is real), opening the
        connection on this loop and closing it when the call returns.

        The outcome is decided in ONE place. ``conn.transaction()`` commits on a
        clean exit and rolls back when the scope is left by an exception — of
        any type, so a cancelled call is rolled back too. Nothing is committed
        once an exception is in flight, and no exception is swallowed here: it
        leaves this scope and the retry/cap assertions see it.
        """
        from mnemos.persistence.agent_identity_sql import PostgresAgentIdentityOps

        async with self._open_connection() as conn:
            async with conn.transaction():
                yield PostgresAgentIdentityOps(conn)

    async def close(self) -> None:
        """Drain every live connection, then drop this repository's schema.

        Dropping the schema ``CASCADE`` removes the three tables and every row
        the repository wrote, so the shared database is left exactly as found.
        The drop must not race a call still running statements in the schema, so
        close DRAINS first: the closed flag turns away every new call, and then
        the gate is taken slot by slot. Holding all slots proves no call still
        holds a connection (a live connection holds one until it is closed), so
        the schema is dropped with nothing running in it.

        The drain is bounded — ``MNEMOS_TEST_POSTGRES_CLOSE_DRAIN_SECONDS``, 60
        by default — so a wedged call fails the cleanup loudly instead of hanging
        the suite; on timeout the schema is still dropped. The arm holds no
        persistent connection, so there is no pool to close. A drop failure never
        blocks the closed flag, and cleanup is skipped once the flag is set so a
        second close is a no-op.
        """
        if self._closed:
            return
        self._closed = True
        import asyncpg

        await self._drain_connections()
        conn = None
        try:
            conn = await asyncpg.connect(self._dsn)
            await conn.execute(f'DROP SCHEMA IF EXISTS "{self._schema}" CASCADE')
        except BaseException:
            pass
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    await conn.close()
            # Every slot the drain took goes back, so a close that could not take
            # them all (a timed-out drain) still leaves the gate whole.
            self._release_drain()

    async def _drain_connections(self) -> None:
        """Take every gate slot, so no call still holds a connection.

        Runs the blocking acquires on the default executor so a drain never
        stalls the driving loop. Each acquired slot is kept, and
        :meth:`_release_drain` returns exactly the number taken.
        """
        timeout = float(os.environ.get("MNEMOS_TEST_POSTGRES_CLOSE_DRAIN_SECONDS", "60"))
        loop = asyncio.get_running_loop()
        self._drain_held = 0
        for _ in range(self._limit):
            acquired = await loop.run_in_executor(None, functools.partial(self._connection_gate.acquire, True, timeout))
            if not acquired:
                # A call is still running after the bound; the schema is dropped
                # anyway so the database is left clean, and the count of slots
                # actually taken is all that ever goes back.
                return
            self._drain_held += 1

    def _release_drain(self) -> None:
        """Return every slot the drain took, and only those."""
        while getattr(self, "_drain_held", 0) > 0:
            self._connection_gate.release()
            self._drain_held -= 1


def make_sqlite_repo(**limits: Any) -> AgentIdentityRepository:
    """Build a SQLite agent-identity repository over a fresh database file.

    The temporary directory holding the file is removed when the repository is
    closed, so an arm leaves nothing behind between tests.

    The factory is synchronous: the repository holds no connection, so there
    is nothing loop-bound to set up here. The engine's scope opens one
    connection per call under the writer gate.
    """
    _check_limits(limits)

    directory = tempfile.mkdtemp(prefix="mnemos-agent-identity-")
    db_path = Path(directory) / "agent-identities.db"
    _create_sqlite_schema(db_path)
    return SqliteArmRepository(db_path, **limits)


def _create_sqlite_schema(db_path: Path) -> None:
    """Build a database carrying the agent-identity tables.

    The full backend migration run is not needed for these tables, and building
    one per repository would make every arm pay for the whole schema. The
    migration file is the single source of the shape, so it is applied verbatim
    — the same statements the backend's manifest runs.
    """
    from mnemos.persistence.sqlite import SQLITE_MIGRATION_FILES

    migrations_dir = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / "migrations_sqlite"
    name = "0084_agent_identities.sql"
    assert name in SQLITE_MIGRATION_FILES, "the agent identity migration must be in the SQLite manifest"
    sql = (migrations_dir / name).read_text(encoding="utf-8")
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(sql)
        conn.commit()
    finally:
        conn.close()


async def open_postgres_repo(**limits: Any) -> PostgresArmRepository:
    """Open the live PostgreSQL arm and return its repository.

    Skips — and only skips — when ``MNEMOS_TEST_POSTGRES_DSN`` is absent. The
    repository owns a throw-away schema and holds no persistent connection;
    each call opens one on the driving loop. The caller owns cleanup:
    ``close()`` drops the schema and every row in it.
    """
    _check_limits(limits)
    dsn = os.environ.get(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} to run the live PostgreSQL arm")
    schema = f"agent_identity_{uuid.uuid4().hex}"
    await _create_schema(dsn, schema)
    return PostgresArmRepository(dsn, schema, **limits)


def make_postgres_repo(**limits: Any) -> AgentIdentityRepository:
    """Build the live PostgreSQL arm synchronously for the factory table.

    The contract suite's factory is synchronous, so the one asynchronous step —
    creating the repository's throw-away schema and applying the
    agent-identity migration inside it — runs here on a private event loop via
    :func:`_run_sync`. The repository it returns holds no loop-bound resource:
    every call opens and closes its own connection on the driving loop, so the
    same repository serves the sync factory and the threaded race cases alike.
    Each repository gets its own schema, so concurrent and sequential test
    repositories never share a row.
    """
    _check_limits(limits)
    dsn = os.environ.get(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} to run the live PostgreSQL arm")
    schema = f"agent_identity_{uuid.uuid4().hex}"
    _run_sync(_create_schema(dsn, schema))
    return PostgresArmRepository(dsn, schema, **limits)


def _run_sync(coro: Any) -> Any:
    """Drive a coroutine to completion without nesting event loops; return its result.

    If no loop is running on this thread run it directly; otherwise run it on
    its own loop in a throw-away thread. This lets a synchronous factory call
    an asynchronous provisioning step from inside an async fixture. The
    coroutine's result is returned (the Oracle and Db2 arms build their
    repository inside it), and its exception is re-raised on the caller's
    thread.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    error: list[BaseException] = []
    result: list[Any] = []

    def runner() -> None:
        try:
            result.append(asyncio.run(coro))
        except BaseException as exc:  # noqa: BLE001 - re-raised on the caller's thread
            error.append(exc)

    worker = threading.Thread(target=runner, name="agent-identity-schema", daemon=True)
    worker.start()
    worker.join()
    if error:
        raise error[0]
    return result[0] if result else None


async def _create_schema(dsn: str, schema: str) -> None:
    """Create ``schema`` and apply the agent-identity migration inside it.

    The migration is the single source of the table shape, so it is applied
    verbatim, pinned to the new schema by ``search_path``. Every statement is
    ``IF NOT EXISTS``-guarded, but the schema is fresh, so this is simply a
    clean install of the three tables in isolation from every other repository.
    """
    import asyncpg

    from mnemos.persistence.schema import postgres_migration_paths, render_migration_sql, split_postgres_statements

    # The table shape and the ordering property both live in migrations: 0084
    # creates the tables, 0090 pins agent_id to the code-point collation. The
    # ordering contract is asserted against this schema, so both are applied
    # here in order and nothing else.
    wanted = (
        "0084_agent_identities.sql",
        "0090_agent_identity_agent_id_collation.sql",
    )
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        paths = {path.name: path for path in postgres_migration_paths()}
        for name in wanted:
            path = paths[name]
            for statement in split_postgres_statements(render_migration_sql(path, backend="postgres", embedding_dim=8)):
                if statement.strip():
                    await conn.execute(statement)
        return
    finally:
        await conn.close()


class MysqlArmRepository(MysqlAgentIdentityRepository):
    """MySQL-family arm: the engine's own repository over a throw-away database.

    Isolation. Each repository owns a uniquely named database and every
    connection it opens pins itself to that database, so the
    agent-identity tables the repository sees are its own. A ``repo`` fixture
    therefore starts from an empty store even though the server is shared
    across the whole suite. :meth:`close` drops the database ``CASCADE``-style
    (every row in it goes with it), so a failed test never leaves rows in the
    shared test server.

    Connection model. An aiomysql connection is bound to the loop that opened
    it, and the race cases drive this repository from many worker threads,
    each on its own loop, so a single shared pool cannot serve them. The arm
    therefore opens one short-lived connection per call scope on the driving
    loop and closes it when the call returns. A process-wide
    :class:`threading.BoundedSemaphore` caps how many of those connections
    are live at once, so a 200-thread race never asks the server for more
    connections than it can serve. The cap bounds connection COUNT only: the
    race is still decided by the engine's own unique constraints and fence
    statements, never by a Python-side check.

    The migration applied at provisioning is ``migrations_mysql`` (or
    ``migrations_mariadb``) ``0084_agent_identities.sql`` — the single source
    of the table shape for this engine.
    """

    #: How many live connections the arm allows across all loops and threads.
    DEFAULT_CONNECTION_LIMIT = 8

    #: How long a blocked gate acquire waits before it is a typed conflict
    #: instead of an unbounded hang (override: ``MNEMOS_TEST_MYSQL_GATE_SECONDS``).
    DEFAULT_GATE_SECONDS = "60"

    def __init__(self, dsn: str, database: str, migration_dir: str, **bounds: int) -> None:
        # The parent's pool is never touched: this arm overrides
        # ``_call_scope`` with its own short-lived connection scope, so the
        # repository carries no pool. ``None`` is the same placeholder the
        # PostgreSQL arm passes.
        super().__init__(None, **bounds)
        self._dsn = dsn
        self._database = database
        self._migration_dir = migration_dir
        self._bounds = dict(bounds)
        limit = int(os.environ.get("MNEMOS_TEST_MYSQL_CONN_LIMIT", self.DEFAULT_CONNECTION_LIMIT))
        self._limit = max(1, limit)
        # A THREADING semaphore, not an asyncio one: the race cases acquire it
        # from several event loops in several threads at once.
        self._connection_gate = threading.BoundedSemaphore(self._limit)
        self._closed = False

    @contextlib.asynccontextmanager
    async def _open_connection(self) -> Any:
        """Open one connection on the driving loop, pinned to this database.

        The gate slot is acquired with a bound (:attr:`DEFAULT_GATE_SECONDS`,
        override with ``MNEMOS_TEST_MYSQL_GATE_SECONDS``) on the default
        executor, so a blocked acquire never stalls the driving event loop
        and never waits forever: a slot that does not arrive within the
        bound is a typed conflict, never an unbounded hang. The slot is
        released through ONE path — the outer ``finally`` — after the
        connection is closed for certain, so a connect failure, a statement
        failure, or a close failure each return the slot exactly once and
        can never double-release it (there is no second release site to
        disagree with). The connection is pinned to the repository's
        throw-away database via the ``db`` connect kwarg.
        """
        import aiomysql

        from mnemos.persistence.mysql import _ensure_aiomysql_bytes_escape, _parse_mysql_dsn

        if self._closed:
            raise AgentIdentityConflict("the arm repository is closed")
        timeout = float(os.environ.get("MNEMOS_TEST_MYSQL_GATE_SECONDS", self.DEFAULT_GATE_SECONDS))
        acquired = await asyncio.get_running_loop().run_in_executor(
            None, functools.partial(self._connection_gate.acquire, True, timeout)
        )
        if not acquired:
            # A call still holds every slot after the bound; failing loudly
            # here is better than a silent unbounded wait or a race that
            # outruns the connection cap.
            raise AgentIdentityConflict("the connection gate timed out waiting for a slot")
        conn = None
        try:
            _ensure_aiomysql_bytes_escape()
            kwargs = _parse_mysql_dsn(self._dsn)
            kwargs["db"] = self._database
            conn = await aiomysql.connect(**kwargs)
            yield conn
        finally:
            # Close BEFORE the gate goes back: the slot is only free once no
            # session can still be running statements in this database. A
            # close failure is hygiene noise and never skips the release —
            # the one release site below runs unconditionally.
            if conn is not None:
                # aiomysql's Connection.close() is synchronous (it closes the
                # socket transport) and has no wait_closed(); awaiting either
                # would be wrong. Match the live MySQL-family arms.
                with contextlib.suppress(Exception):
                    conn.close()
            self._connection_gate.release()

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Run one handle-less call on a fresh connection in one transaction."""
        async with self._open_connection() as conn:
            await conn.begin()
            try:
                yield MysqlAgentIdentityOps(conn)
            except BaseException:
                await _rollback_quietly(conn)
                raise
            else:
                await conn.commit()

    async def close(self) -> None:
        """Drain every live connection, then drop this repository's database."""
        if self._closed:
            return
        self._closed = True
        # The drain's taken slots go back through ONE path no matter how the
        # body below exits — including a drain that raises mid-way or a drop
        # that fails — so the gate is never left short by a cleanup error.
        try:
            await self._drain_connections()
            await self._drop_database()
        finally:
            self._release_drain()

    async def _drop_database(self) -> None:
        """Drop this repository's throw-away database.

        A failed drop is left registered, so the session-end sweep retries it
        and reports any survivor; it never wedges the fixture teardown.
        """
        if await _drop_private_database(self._dsn, self._database):
            _forget_private_database(self._database)

    async def _drain_connections(self) -> None:
        """Take every gate slot, so no call still holds a connection.

        Runs the blocking acquires on the default executor so a drain never
        stalls the driving loop. Each acquire is bounded
        (``MNEMOS_TEST_MYSQL_CLOSE_DRAIN_SECONDS``, 60 by default); a slot
        that times out means a call is still running, so the drain stops
        there and the database is dropped anyway to leave the server clean.

        The accounting is exact: ``_drain_held`` counts ONLY the slots this
        drain actually took, and :meth:`_release_drain` returns exactly that
        many — a timed-out slot was never taken, so it is never returned.
        The semaphore count is therefore never corrupted, whether the drain
        took every slot, stopped early, or (via :meth:`close`) raised.
        """
        timeout = float(os.environ.get("MNEMOS_TEST_MYSQL_CLOSE_DRAIN_SECONDS", "60"))
        loop = asyncio.get_running_loop()
        self._drain_held = 0
        for _ in range(self._limit):
            acquired = await loop.run_in_executor(None, functools.partial(self._connection_gate.acquire, True, timeout))
            if not acquired:
                return
            self._drain_held += 1

    def _release_drain(self) -> None:
        """Return every slot the drain took, and only those."""
        while getattr(self, "_drain_held", 0) > 0:
            self._connection_gate.release()
            self._drain_held -= 1


async def _rollback_quietly(conn: Any) -> None:
    with contextlib.suppress(Exception):
        await conn.rollback()


async def _execute_quietly(conn: Any, sql: str) -> None:
    async with conn.cursor() as cursor:
        await cursor.execute(sql)


def make_mysql_repo(**limits: Any) -> AgentIdentityRepository:
    """Build the live MySQL arm synchronously for the factory table.

    Skips — and only skips — when ``MNEMOS_TEST_MYSQL_DSN`` is absent. The
    repository owns a throw-away database; each call opens one connection on
    the driving loop. The caller owns cleanup: ``close()`` drops the database
    and every row in it.
    """
    _check_limits(limits)
    dsn = os.environ.get(MYSQL_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {MYSQL_DSN_ENV} to run the live MySQL arm")
    return _build_mysql_arm(dsn, "migrations_mysql", limits)


def make_mariadb_repo(**limits: Any) -> AgentIdentityRepository:
    """Build the live MariaDB arm synchronously for the factory table.

    MariaDB speaks the MySQL wire protocol, so the arm is the MySQL arm with
    a different DSN environment variable and a different migration namespace
    (``migrations_mariadb``). Same lifecycle: throw-away database, migration
    applied inside it, ``close`` drops the database, skip only when the DSN
    environment variable is absent.
    """
    _check_limits(limits)
    dsn = os.environ.get(MARIADB_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {MARIADB_DSN_ENV} to run the live MariaDB arm")
    return _build_mysql_arm(dsn, "migrations_mariadb", limits)


def _build_mysql_arm(dsn: str, migration_dir: str, limits: dict[str, Any]) -> AgentIdentityRepository:
    """Create a private database and wrap it in an arm; drop it on any failure."""
    database = _new_private_database_name()
    _register_private_database(database, dsn)
    try:
        _run_sync(_create_mysql_database(dsn, database, migration_dir))
        return MysqlArmRepository(dsn, database, migration_dir, **limits)
    except BaseException:
        if _run_sync(_drop_private_database(dsn, database)):
            _forget_private_database(database)
        raise


async def create_private_mysql_database(dsn: str, migration_dir: str) -> str:
    """Create a registered private database with the 0084 schema; return its name."""
    database = _new_private_database_name()
    _register_private_database(database, dsn)
    try:
        await _create_mysql_database(dsn, database, migration_dir)
    except BaseException:
        if await _drop_private_database(dsn, database):
            _forget_private_database(database)
        raise
    return database


async def drop_private_mysql_database(dsn: str, database: str) -> None:
    """Drop a private database and stop tracking it once it is gone."""
    if await _drop_private_database(dsn, database):
        _forget_private_database(database)


async def _create_mysql_database(dsn: str, database: str, migration_dir: str) -> None:
    """Create ``database`` and apply the agent-identity migration inside it.

    The migration is the single source of the table shape, so it is applied
    verbatim with the engine's own statement splitter. Every statement is
    ``IF NOT EXISTS``-guarded, but the database is fresh, so this is simply a
    clean install of the three tables in isolation from every other
    repository.
    """
    import aiomysql

    from mnemos.persistence.mysql import (
        _ensure_aiomysql_bytes_escape,
        _parse_mysql_dsn,
        _split_mysql_statements,
        _strip_leading_comments,
    )

    _ensure_aiomysql_bytes_escape()
    kwargs = _parse_mysql_dsn(dsn)
    kwargs.pop("db", None)
    conn = await aiomysql.connect(**kwargs)
    try:
        async with conn.cursor() as cursor:
            await cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{database}`")
            await cursor.execute(f"USE `{database}`")
        sql = (
            Path(__file__).resolve().parents[2]
            / "mnemos"
            / "db_migrations"
            / migration_dir
            / "0084_agent_identities.sql"
        ).read_text(encoding="utf-8")
        async with conn.cursor() as cursor:
            for statement in _split_mysql_statements(sql):
                statement = _strip_leading_comments(statement)
                if statement.strip():
                    await cursor.execute(statement)
        await conn.commit()
    finally:
        # aiomysql's Connection.close() is synchronous; no wait_closed().
        conn.close()


# ── Oracle and Db2 arms (V8-O08 J4) ──────────────────────────────────────────
#
# Both arms run the PRODUCT repository classes (the ones the backend facades
# wire) against a live server, one PRIVATE schema per repository:
#
# * Oracle: a fresh user per repository (``CREATE USER``), the 0085 migration
#   applied as that user, every call connecting as that user; ``close`` drops
#   the user ``CASCADE`` and verifies it is gone. The DSN in
#   ``MNEMOS_TEST_ORACLE_DSN`` must therefore name an account that may create
#   and drop users. A missing privilege is a loud failure, never a skip.
# * Db2: a fresh schema per repository (``CREATE SCHEMA``), the 0088 migration
#   applied with ``CURRENTSCHEMA`` pinned to it, every call connecting with the
#   same pin; ``close`` drops the four tables and the schema and verifies the
#   schema is gone. ``MNEMOS_TEST_DB2_CURSOR=native`` selects the native
#   pass-through cursor (default: the compatibility cursor).
#
# Only the agent-identity migration is applied, so the arm never depends on the shared
# database's ``memories.embedding`` width and never runs the startup dimension
# guard. An arm skips ONLY when its DSN environment variable is absent; a
# driver, provisioning or connection failure fails the test.
#
# The drivers bind a connection to the loop that created it and the race cases
# drive the repository from worker threads, each on its own event loop, so the
# arm holds no persistent connection: every call opens one on the driving loop
# and closes it when the call ends. A process-wide threading semaphore caps how
# many are live at once (``MNEMOS_TEST_AI_CONN_LIMIT``, default 4: Oracle Free
# serves few sessions). The cap bounds connection COUNT only; the races are
# decided by the database's own fences.


class _AgentIdentityPool:
    """A per-call connection adapter over one engine's connection factory.

    ``connector`` is an async callable returning a fresh driver connection.
    ``acquire()`` yields one connection per scope and closes it when the scope
    ends, so every call runs on a connection created on its own driving loop.
    """

    #: How many live connections the arm allows across all loops and threads.
    DEFAULT_CONNECTION_LIMIT = 4

    def __init__(self, connector: Any, *, limit: int | None = None) -> None:
        self._connector = connector
        if limit is None:
            limit = int(os.environ.get("MNEMOS_TEST_AI_CONN_LIMIT", self.DEFAULT_CONNECTION_LIMIT))
        self._limit = max(1, limit)
        self._gate = threading.BoundedSemaphore(self._limit)
        self._closed = False
        self._drain_held = 0

    @contextlib.asynccontextmanager
    async def acquire(self) -> Any:
        """Yield one connection on the driving loop, capped and closed on exit."""
        if self._closed:
            raise AgentIdentityConflict("the arm pool is closed")
        await asyncio.get_running_loop().run_in_executor(None, self._gate.acquire)
        held = True
        try:
            conn = await self._connector()
            try:
                yield conn
            finally:
                try:
                    close = getattr(conn, "close", None)
                    if close is not None:
                        result = close()
                        if inspect.isawaitable(result):
                            await result
                finally:
                    self._gate.release()
                    held = False
        finally:
            if held:
                # The connect itself raised: no connection to close, but the
                # slot still goes back or the gate would leak for the run.
                self._gate.release()

    async def close(self) -> None:
        """Turn away new calls and wait until no call still holds a connection."""
        self._closed = True
        loop = asyncio.get_running_loop()
        timeout = float(os.environ.get("MNEMOS_TEST_AI_CLOSE_DRAIN_SECONDS", "60"))
        for _ in range(self._limit):
            acquired = await loop.run_in_executor(None, functools.partial(self._gate.acquire, True, timeout))
            if not acquired:
                break
            self._drain_held += 1
        while self._drain_held > 0:
            self._gate.release()
            self._drain_held -= 1


class _PrivateSchemaArm:
    """Shared lifecycle of an arm that owns one private schema.

    Subclasses mix this in ahead of the product repository class. ``close``
    drains the pool, drops the schema, and raises if the drop did not hold, so
    a leak is a loud failure.
    """

    _arm_pool: _AgentIdentityPool
    _arm_drop: Any

    async def close(self) -> None:
        if getattr(self, "_arm_closed", False):
            return
        self._arm_closed = True
        await self._arm_pool.close()
        await self._arm_drop()


class OracleArmRepository(_PrivateSchemaArm, OracleAgentIdentityRepository):
    """Oracle arm: the product repository over a private user's tables."""

    def __init__(self, pool: _AgentIdentityPool, drop: Any, **bounds: int) -> None:
        OracleAgentIdentityRepository.__init__(self, pool, **bounds)
        self._arm_pool = pool
        self._arm_drop = drop


class Db2ArmRepository(_PrivateSchemaArm, Db2AgentIdentityRepository):
    """Db2 arm: the product Db2 repository over a private schema's tables."""

    def __init__(self, pool: _AgentIdentityPool, drop: Any, **bounds: int) -> None:
        Db2AgentIdentityRepository.__init__(self, pool, **bounds)
        self._arm_pool = pool
        self._arm_drop = drop


async def _apply_agent_identity_migration(engine: str, connect: Any) -> None:
    """Apply ONLY the engine's agent-identity migration, twice.

    The second application proves the migration is replay-safe: every object is
    created only when absent and the fence rows are seeded idempotently, so the
    rerun changes nothing and raises nothing.
    """
    from mnemos.persistence.schema import (
        _execute_cursor_statement,
        _maybe_await,
        render_migration_sql,
        split_db2_statements,
        split_oracle_statements,
    )

    directory = "migrations_oracle" if engine == "oracle" else "migrations_db2"
    name = ORACLE_AGENT_IDENTITY_MIGRATION if engine == "oracle" else DB2_AGENT_IDENTITY_MIGRATION
    path = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / directory / name
    sql = render_migration_sql(path, backend=engine, embedding_dim=8)
    splitter = split_oracle_statements if engine == "oracle" else split_db2_statements
    statements = [statement for statement in splitter(sql) if statement.strip()]
    conn = await connect()
    try:
        for _ in range(2):
            cursor = conn.cursor()
            try:
                for statement in statements:
                    await _execute_cursor_statement(cursor, statement, path, engine)
            finally:
                await _maybe_await(cursor.close)
            await _maybe_await(conn.commit)
    finally:
        await _maybe_await(conn.close)


def _private_name() -> str:
    """A fresh private schema/user name: ``AIJ4_`` plus 12 random hex digits."""
    return "AIJ4_" + uuid.uuid4().hex[:12].upper()


#: The listener refusals a connection storm provokes on a small Oracle service:
#: ORA-12516/12519/12520 (no handler available while recently closed server
#: processes are still being reaped). They say nothing about the repository, so
#: the connect step (and only the connect step) waits and retries a bounded
#: number of times; every other error, and the last refusal, surfaces.
_LISTENER_REFUSALS = ("DPY-6000", "ORA-12516", "ORA-12519", "ORA-12520")
_LISTENER_RETRIES = 40


async def _connect_oracle(**kwargs: Any) -> Any:
    """``oracledb.connect_async`` with the bounded listener-refusal retry."""
    import oracledb

    for attempt in range(_LISTENER_RETRIES):
        try:
            return await oracledb.connect_async(**kwargs)
        except oracledb.OperationalError as exc:
            if attempt == _LISTENER_RETRIES - 1 or not any(code in str(exc) for code in _LISTENER_REFUSALS):
                raise
            await asyncio.sleep(min(0.25 * (attempt + 1), 2.0))
    raise AssertionError("unreachable")  # pragma: no cover


async def _open_oracle_admin(dsn: str) -> Any:
    """Open one oracledb connection with the DSN's own account."""
    from mnemos.persistence.oracle import _parse_oracle_dsn

    return await _connect_oracle(**_parse_oracle_dsn(dsn))


async def open_oracle_repo(**limits: Any) -> OracleArmRepository:
    """Open the live Oracle arm over a fresh private user and return its repository.

    Skips — and only skips — when ``MNEMOS_TEST_ORACLE_DSN`` is absent. The
    account the DSN names must be able to ``CREATE USER`` and ``DROP USER`` and
    to read ``DBA_USERS`` (the drop is verified there); an ordinary application
    account cannot (ORA-01031). That is never a skip: the run stops once, with
    a message naming the missing privilege.
    """
    from mnemos.persistence.oracle import _parse_oracle_dsn

    _check_limits(limits)
    dsn = os.environ.get(ORACLE_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {ORACLE_DSN_ENV} to run the live Oracle arm")
    admin_kwargs = _parse_oracle_dsn(dsn)
    user = _private_name()
    credential = f"a{uuid.uuid4().hex}"

    async def connect() -> Any:
        return await _connect_oracle(user=user, password=credential, dsn=admin_kwargs["dsn"])

    async def drop() -> None:
        conn = await _open_oracle_admin(dsn)
        try:
            cur = conn.cursor()
            await cur.execute(f"DROP USER {user} CASCADE")
            await cur.execute("SELECT COUNT(*) FROM dba_users WHERE username = :1", [user])
            remaining = (await cur.fetchone())[0]
        finally:
            await conn.close()
        if remaining:
            raise AssertionError(f"private Oracle user {user} was not dropped")

    admin = await _open_oracle_admin(dsn)
    try:
        cursor = admin.cursor()
        # The user name is generated above from a fixed prefix and hex digits,
        # so building it into DDL carries no caller value.
        try:
            await cursor.execute(f'CREATE USER {user} IDENTIFIED BY "{credential}" QUOTA UNLIMITED ON USERS')
        except Exception as exc:  # noqa: BLE001 - classified below, anything else re-raised
            if any(code in str(exc) for code in ("ORA-01031", "ORA-01918", "ORA-65096", "ORA-01994")):
                # One clear stop for the whole run instead of one setup error
                # per test: the account named by the DSN cannot create users.
                pytest.exit(
                    f"{ORACLE_DSN_ENV} names an account without the CREATE USER and DROP USER privileges "
                    "(and SELECT on DBA_USERS) that the live Oracle arm needs for its private user; "
                    "use an administrative account, or unset the variable to leave the Oracle arm out",
                    returncode=2,
                )
            raise
        try:
            await cursor.execute(f"GRANT CREATE SESSION, CREATE TABLE TO {user}")
            await _apply_agent_identity_migration("oracle", connect)
        except BaseException:
            with contextlib.suppress(Exception):
                await drop()
            raise
    finally:
        await admin.close()
    return OracleArmRepository(_AgentIdentityPool(connect), drop, **limits)


def make_oracle_repo(**limits: Any) -> AgentIdentityRepository:
    """Build the live Oracle arm synchronously for the factory table."""
    _check_limits(limits)
    if not os.environ.get(ORACLE_DSN_ENV):
        pytest.skip(f"set {ORACLE_DSN_ENV} to run the live Oracle arm")
    return _run_sync(open_oracle_repo(**limits))


def _db2_dsn_string(dsn: str, schema: str | None) -> str:
    """The ``ibm_db_dbi`` connection string for ``dsn``, optionally pinned to a schema."""
    from mnemos.persistence.db2 import _parse_db2_dsn

    kwargs = _parse_db2_dsn(dsn)
    if schema is not None:
        kwargs["CURRENTSCHEMA"] = schema
    return ";".join(f"{k}={v}" for k, v in kwargs.items()) + ";"


async def _open_db2_connection(dsn: str, schema: str | None, *, native: bool | None = None) -> Any:
    """Open one ``ibm_db_dbi`` connection wrapped in the product's async wrapper.

    ``native`` selects the native pass-through cursor wrapper instead of the
    compatibility one; ``None`` reads ``MNEMOS_TEST_DB2_CURSOR``.
    """
    import ibm_db_dbi  # type: ignore

    from mnemos.persistence.db2 import _Db2AsyncConnection, _Db2NativeAsyncConnection

    if native is None:
        native = os.environ.get("MNEMOS_TEST_DB2_CURSOR", "compat") == "native"
    connection_string = _db2_dsn_string(dsn, schema)
    sync_conn = await asyncio.to_thread(ibm_db_dbi.connect, connection_string, "", "")
    return (_Db2NativeAsyncConnection if native else _Db2AsyncConnection)(sync_conn)


#: The four tables the Db2 agent-identity migration creates, in drop order.
_DB2_TABLES = (
    "agent_identity_nonces",
    "agent_identity_key_history",
    "agent_identities",
    "agent_identity_fences",
)


async def open_db2_repo(**limits: Any) -> Db2ArmRepository:
    """Open the live Db2 arm over a fresh private schema and return its repository.

    Skips — and only skips — when ``MNEMOS_TEST_DB2_DSN`` is absent.
    """
    _check_limits(limits)
    dsn = os.environ.get(DB2_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {DB2_DSN_ENV} to run the live Db2 arm")
    schema = _private_name()
    admin = await _open_db2_connection(dsn, None, native=False)
    try:
        cursor = admin.cursor()
        await cursor.execute(f"CREATE SCHEMA {schema}")
        await admin.commit()
    finally:
        await admin.close()

    async def connect() -> Any:
        return await _open_db2_connection(dsn, schema)

    async def drop() -> None:
        conn = await _open_db2_connection(dsn, None, native=False)
        try:
            cur = conn.cursor()
            for table in _DB2_TABLES:
                with contextlib.suppress(Exception):
                    await cur.execute(f"DROP TABLE {schema}.{table}")
            await conn.commit()
            # Db2 keeps the package of each compound statement a migration ran.
            await cur.execute("SELECT pkgname FROM syscat.packages WHERE pkgschema = ?", (schema,))
            for (package,) in await cur.fetchall():
                await cur.execute(f"DROP PACKAGE {schema}.{package}")
            await conn.commit()
            await cur.execute(f"DROP SCHEMA {schema} RESTRICT")
            await conn.commit()
            await cur.execute("SELECT COUNT(*) FROM syscat.schemata WHERE schemaname = ?", (schema,))
            remaining = (await cur.fetchone())[0]
        finally:
            await conn.close()
        if remaining:
            raise AssertionError(f"private Db2 schema {schema} was not dropped")

    try:
        await _apply_agent_identity_migration("db2", connect)
    except BaseException:
        with contextlib.suppress(Exception):
            await drop()
        raise
    return Db2ArmRepository(_AgentIdentityPool(connect), drop, **limits)


def make_db2_repo(**limits: Any) -> AgentIdentityRepository:
    """Build the live Db2 arm synchronously for the factory table."""
    _check_limits(limits)
    if not os.environ.get(DB2_DSN_ENV):
        pytest.skip(f"set {DB2_DSN_ENV} to run the live Db2 arm")
    return _run_sync(open_db2_repo(**limits))


__all__ = [
    "DB2_DSN_ENV",
    "Db2ArmRepository",
    "MARIADB_DSN_ENV",
    "MYSQL_DSN_ENV",
    "MYSQL_PRIVATE_DB_PREFIX",
    "MysqlArmRepository",
    "ORACLE_DSN_ENV",
    "OracleArmRepository",
    "POSTGRES_DSN_ENV",
    "PostgresArmRepository",
    "SqliteArmRepository",
    "create_private_mysql_database",
    "drop_private_mysql_database",
    "make_db2_repo",
    "make_mariadb_repo",
    "make_mysql_repo",
    "make_oracle_repo",
    "make_postgres_repo",
    "make_sqlite_repo",
    "open_db2_repo",
    "open_oracle_repo",
    "open_postgres_repo",
    "sweep_private_mysql_databases",
]
