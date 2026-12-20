"""Engine contract suite for ``SourceIntakeRepository`` (V8-P11 job J2).

The J1 suite (``test_source_intake_contract.py``) covers the ABC plus the
in-memory reference through its ``REPOSITORY_FACTORIES`` table. This module
covers the SQL engines through the same ABC surface: register / get / list / enable /
state / failure / delete, hash dedup with the origin rule and the
insert-then-read-back, release compare-and-delete, prune on
``last_seen_at``, ceilings, and error typing.

The MySQL family, Oracle and Db2 arms run when their private-database DSNs
are configured.
"""

from __future__ import annotations

import inspect
import os
from pathlib import Path
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import (
    SOURCE_INTAKE_LIST_MAX_LIMIT,
    SOURCE_INTAKE_PRUNE_MAX_LIMIT,
    SourceIntakeDuplicate,
    SourceIntakeError,
    SourceIntakeFull,
    SourceIntakeInvalid,
    SourceIntakeNotFound,
    SourceIntakeRepository,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"


def test_db2_source_intake_seed_statements_are_idempotent() -> None:
    """Db2's static source-intake fences must be safe on migration replay."""
    migration = Path(__file__).resolve().parents[2] / "mnemos/db_migrations/migrations_db2/0091_source_intake.sql"
    body = migration.read_text(encoding="utf-8").upper()
    assert "INSERT INTO INTAKE_FENCES" not in body
    assert body.count("MERGE INTO INTAKE_FENCES") == 2
    assert body.count("WHEN NOT MATCHED THEN INSERT (FENCE_KEY) VALUES (S.FENCE_KEY)") == 2


@pytest.mark.asyncio
async def test_db2_intake_migration_set_replays_live() -> None:
    """Apply the full Db2 migration set twice against the configured schema."""
    dsn = os.getenv("MNEMOS_TEST_DB2_DSN")
    if not dsn:
        pytest.skip("requires MNEMOS_TEST_DB2_DSN for live migration replay")
    from mnemos.persistence.db2 import create_db2_pool
    from mnemos.persistence.schema import ensure_db2_schema

    pool = await create_db2_pool(dsn)
    try:
        await ensure_db2_schema(pool)
        await ensure_db2_schema(pool)
    finally:
        await pool.close()


CONFORMING_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb")

T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
T2 = "2026-01-03T00:00:00.000000Z"
T3 = "2026-01-04T00:00:00.000000Z"

HASH_A = "a" * 64
HASH_B = "b" * 64
MEM_A = b"memory-a"
MEM_B = b"memory-b"


@dataclass
class IntakeHandle:
    """A backend instance plus the transaction factory the contract uses."""

    backend: Any
    repo: SourceIntakeRepository
    transaction: Any


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[IntakeHandle]:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    settings = provisioned_settings()
    backend = SqliteBackend(tmp_path / "source-intake-engine-contract.db", settings)
    await backend.open()
    try:
        yield IntakeHandle(backend=backend, repo=backend.source_intake, transaction=backend.transactional)
    finally:
        await backend.close()


async def _provision_sqlite(db_path: Any) -> None:
    """Open a backend once to create the schema, then close it safely."""
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    backend = SqliteBackend(db_path, provisioned_settings())
    await backend.open()
    try:
        pass
    finally:
        await backend.close()


async def _postgres_handle() -> AsyncIterator[IntakeHandle]:
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend
    from mnemos.persistence.schema import read_postgres_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    dsn = os.environ[POSTGRES_DSN_ENV]
    schema = f"intake_handle_{uuid4().hex}"
    pool = await asyncpg.create_pool(
        dsn,
        min_size=1,
        max_size=2,
        server_settings={"search_path": f"{schema},public"},
    )
    try:
        async with pool.acquire() as conn:
            await conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            await conn.execute(f'SET search_path TO "{schema}", public')
    except BaseException:
        await pool.close()
        raise

    async with pool.acquire() as conn:
        width = await read_postgres_embedding_column_dim(conn)
    backend = PostgresBackend(pool, provisioned_settings(width))
    try:
        # ``open()`` replays the whole migration stack — including the source intake migration —
        # into the throwaway schema (every pooled connection resolves
        # objects there via the pool's ``search_path``), so the tables
        # below exist by the time the fixture cleans them.
        await backend.open()
        async with backend.transactional() as tx:
            conn = tx.conn
            await conn.execute(f'DELETE FROM "{schema}".intake_hashes')
            await conn.execute(f'DELETE FROM "{schema}".intake_sources')
        yield IntakeHandle(backend=backend, repo=backend.source_intake, transaction=backend.transactional)
    finally:
        try:
            await backend.close()
        finally:
            try:
                await pool.close()
            finally:
                try:
                    conn = await asyncpg.connect(dsn)
                    try:
                        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                    finally:
                        await conn.close()
                except Exception:  # noqa: BLE001 — cleanup must never mask the test result
                    pass


async def _mysql_family_handle(engine: str) -> AsyncIterator[IntakeHandle]:
    """A private database with the 0089 tables behind a small pool."""
    from types import SimpleNamespace

    import aiomysql  # noqa: F401

    from mnemos.persistence import mysql as mysql_module
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend, _ensure_mysql_source_intake_schema
    from tests.persistence.agent_identity_sql_arms import create_private_mysql_database, drop_private_mysql_database

    env, directory, cls = {
        "mysql": (MYSQL_DSN_ENV, "migrations_mysql", MysqlBackend),
        "mariadb": (MARIADB_DSN_ENV, "migrations_mariadb", MariadbBackend),
    }[engine]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{engine} backend not configured — set {env} to a live database to run this arm")
    database = await create_private_mysql_database(dsn, directory)
    pool = None
    try:
        mysql_module._ensure_aiomysql_bytes_escape()
        kwargs = mysql_module._parse_mysql_dsn(dsn)
        kwargs["db"] = database
        pool = await aiomysql.create_pool(minsize=1, maxsize=4, **kwargs)
        async with pool.acquire() as conn:
            await _ensure_mysql_source_intake_schema(conn, directory_name=directory)
        backend = cls(pool, SimpleNamespace())
        yield IntakeHandle(backend=backend, repo=backend.source_intake, transaction=backend.transactional)
    finally:
        if pool is not None:
            pool.close()
            await pool.wait_closed()
        await drop_private_mysql_database(dsn, database)


async def _oracle_db2_handle(engine: str) -> AsyncIterator[IntakeHandle]:
    """Run the product facades against the existing private Oracle/Db2 arms."""
    from types import SimpleNamespace

    from mnemos.persistence.schema import (
        _execute_cursor_statement,
        _maybe_await,
        render_migration_sql,
        split_db2_statements,
        split_oracle_statements,
    )
    from tests.persistence.agent_identity_sql_arms import (
        DB2_DSN_ENV,
        ORACLE_DSN_ENV,
        open_db2_repo,
        open_oracle_repo,
    )

    env, opener = (ORACLE_DSN_ENV, open_oracle_repo) if engine == "oracle" else (DB2_DSN_ENV, open_db2_repo)
    if not os.environ.get(env):
        pytest.skip(f"{engine} backend not configured — set {env} to a live database to run this arm")
    arm = await opener()
    pool = arm._arm_pool
    directory = f"migrations_{engine}"
    migration = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / directory / "0091_source_intake.sql"
    try:
        async with pool.acquire() as conn:
            sql = render_migration_sql(migration, backend=engine, embedding_dim=8)
            splitter = split_oracle_statements if engine == "oracle" else split_db2_statements
            cursor = await _maybe_await(conn.cursor)
            try:
                for statement in splitter(sql):
                    if statement.strip():
                        await _execute_cursor_statement(cursor, statement, migration, engine)
            finally:
                await _maybe_await(cursor.close)
            await _maybe_await(conn.commit)
        if engine == "oracle":
            from mnemos.persistence.oracle import OracleBackend

            backend = OracleBackend(pool, SimpleNamespace())
        else:
            from mnemos.persistence.db2 import Db2Backend

            backend = Db2Backend(pool, SimpleNamespace())
        yield IntakeHandle(backend=backend, repo=backend.source_intake, transaction=backend.transactional)
    finally:
        if engine == "db2":
            async with pool.acquire() as conn:
                cursor = await _maybe_await(conn.cursor)
                try:
                    for table in ("intake_hashes", "intake_sources", "intake_fences"):
                        try:
                            await _maybe_await(cursor.execute, f"DROP TABLE {table}")
                        except Exception:
                            pass
                finally:
                    await _maybe_await(cursor.close)
                await _maybe_await(conn.commit)
        await arm.close()


@pytest_asyncio.fixture
async def intake(request: Any, tmp_path: Any) -> AsyncIterator[IntakeHandle]:
    """Yield a live intake handle for the requested backend, or skip by name."""
    backend_name = request.param
    if backend_name == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
        return
    if backend_name == "postgres":
        if not os.environ.get(POSTGRES_DSN_ENV):
            pytest.skip(f"postgres backend not configured — set {POSTGRES_DSN_ENV} to a live database to run this arm")
        async for handle in _postgres_handle():
            yield handle
        return
    if backend_name in ("mysql", "mariadb"):
        async for handle in _mysql_family_handle(backend_name):
            yield handle
        return
    if backend_name in ("oracle", "db2"):
        async for handle in _oracle_db2_handle(backend_name):
            yield handle
        return
    pytest.skip(f"{backend_name} backend not configured — its implementation lands in a follow-up job")


def _conforming() -> Any:
    """Parametrize ``intake`` over the conforming backends, as an async test."""
    params = [
        pytest.param("sqlite", id="sqlite"),
        pytest.param("postgres", id="postgres"),
        pytest.param("mysql", id="mysql"),
        pytest.param("mariadb", id="mariadb"),
        pytest.param("oracle", id="oracle"),
        pytest.param("db2", id="db2"),
    ]

    def wrap(func: Any) -> Any:
        marked = pytest.mark.parametrize("intake", params, indirect=True)(func)
        return pytest.mark.asyncio(marked)

    return wrap


def _ceiling(**limits: Any) -> Any:
    """Parametrize ``intake`` over the conforming backends with repo bounds."""
    params = [
        pytest.param(("sqlite", limits), id="sqlite"),
        pytest.param(("postgres", limits), id="postgres"),
        pytest.param(("mysql", limits), id="mysql"),
        pytest.param(("mariadb", limits), id="mariadb"),
    ]

    def wrap(func: Any) -> Any:
        marked = pytest.mark.parametrize("bounded", params, indirect=True)(func)
        return pytest.mark.asyncio(marked)

    return wrap


@pytest_asyncio.fixture
async def bounded(request: Any, tmp_path: Any) -> AsyncIterator[IntakeHandle]:
    """Yield a live intake handle whose repository carries explicit bounds."""
    backend_name, limits = request.param
    if backend_name == "sqlite":
        from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

        async for handle in _sqlite_handle(tmp_path):
            repo = SqliteSourceIntakeRepository(tmp_path / "source-intake-engine-contract.db", **limits)
            yield IntakeHandle(backend=handle.backend, repo=repo, transaction=handle.transaction)
            return
        return
    if backend_name == "postgres":
        if not os.environ.get(POSTGRES_DSN_ENV):
            pytest.skip(f"postgres backend not configured — set {POSTGRES_DSN_ENV} to a live database to run this arm")
        async for handle in _postgres_handle():
            from mnemos.persistence.postgres import PostgresSourceIntakeRepository

            repo = PostgresSourceIntakeRepository(handle.backend._pool, **limits)
            yield IntakeHandle(backend=handle.backend, repo=repo, transaction=handle.transaction)
            return
        return
    if backend_name in ("mysql", "mariadb"):
        from mnemos.persistence.mariadb import MariadbSourceIntakeRepository
        from mnemos.persistence.mysql import MysqlSourceIntakeRepository

        repo_cls = MysqlSourceIntakeRepository if backend_name == "mysql" else MariadbSourceIntakeRepository
        async for handle in _mysql_family_handle(backend_name):
            repo = repo_cls(handle.backend._pool, **limits)
            yield IntakeHandle(backend=handle.backend, repo=repo, transaction=handle.transaction)
            return
        return
    pytest.skip(f"{backend_name} backend not configured")


def _source_kwargs(source_id: str = "src-01", created_at: str = T0, **over: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "source_id": source_id,
        "connector": "local-directory",
        "config": {"path": "/data/docs"},
        "namespace": "ns-01",
        "owner_id": "alice",
        "created_at": created_at,
        "enabled": True,
        "schedule_minutes": 60,
    }
    kwargs.update(over)
    return kwargs


@pytest.mark.asyncio
async def test_concurrent_handleless_registers_complete_on_one_loop(tmp_path: Any) -> None:
    """Two handle-less operations on one loop must both finish.

    Regression: the test-arm scope serialized writers with a bare
    ``threading.Lock.acquire()`` inside the async context manager, so a
    second same-loop task could block the loop thread while holding no
    way to yield — a permanent deadlock. An async gate now orders
    same-loop callers before the cross-thread gate is taken.
    """
    import asyncio

    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    db_path = tmp_path / "concurrent-registers.db"
    await _provision_sqlite(db_path)

    repo = SqliteSourceIntakeRepository(db_path)

    async def _register(n: int) -> None:
        await repo.register_source(None, **_source_kwargs(source_id=f"src-loop-{n}", created_at=T0))

    try:
        await asyncio.wait_for(asyncio.gather(_register(0), _register(1)), timeout=30)
    finally:
        await repo.close()

    probe = SqliteSourceIntakeRepository(db_path)
    try:
        got = {
            (await probe.get_source(None, "src-loop-0")).source_id,
            (await probe.get_source(None, "src-loop-1")).source_id,
        }
    finally:
        await probe.close()
    assert got == {"src-loop-0", "src-loop-1"}


@pytest.mark.asyncio
async def test_concurrent_registers_complete_across_threads(tmp_path: Any) -> None:
    """Writers from several threads and loops serialize without deadlocks.

    The cross-thread writer gate is loop-independent, and each loop
    keeps its own async gate — so no loop ever blocks its own thread
    waiting on itself, and no asyncio lock is ever shared across loops.
    """
    import threading

    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    db_path = tmp_path / "cross-thread-registers.db"
    await _provision_sqlite(db_path)

    errors: list[BaseException] = []

    def _register_in_own_loop(n: int) -> None:
        import asyncio as _asyncio

        async def _main() -> None:
            repo = SqliteSourceIntakeRepository(db_path)
            try:
                await repo.register_source(None, **_source_kwargs(source_id=f"src-thread-{n}", created_at=T0))
            finally:
                await repo.close()

        try:
            _asyncio.run(_main())
        except BaseException as exc:  # noqa: BLE001 — collected and re-raised below
            errors.append(exc)

    threads = [threading.Thread(target=_register_in_own_loop, args=(n,)) for n in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert not any(thread.is_alive() for thread in threads)
    assert not errors

    probe = SqliteSourceIntakeRepository(db_path)
    try:
        names = {(await probe.get_source(None, f"src-thread-{n}")).source_id for n in range(4)}
    finally:
        await probe.close()
    assert names == {f"src-thread-{n}" for n in range(4)}


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_release_another_holders_gate(tmp_path: Any) -> None:
    """A waiter cancelled before taking the writer gate must not release it.

    Regression: the scope's finally called ``release()`` unconditionally
    after a polling loop, so a task cancelled while still waiting ran
    ``release()`` on a gate it never held — raising ``RuntimeError`` and,
    worse, freeing the gate out from under its real holder.
    """
    import asyncio

    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    db_path = tmp_path / "cancelled-waiter.db"
    await _provision_sqlite(db_path)

    repo = SqliteSourceIntakeRepository(db_path)
    holder_entered = asyncio.Event()
    release_holder = asyncio.Event()
    waiter_errors: list[BaseException] = []

    async def _holder() -> None:
        async with repo._call_scope():
            holder_entered.set()
            await release_holder.wait()
            assert repo._writer_gate.locked()

    async def _cancelled_waiter() -> None:
        try:
            async with repo._call_scope():
                pass
        except asyncio.CancelledError:
            raise
        except BaseException as exc:  # noqa: BLE001 - collected for assertion
            waiter_errors.append(exc)

    try:
        holder_task = asyncio.create_task(_holder())
        await holder_entered.wait()
        waiter_task = asyncio.create_task(_cancelled_waiter())
        await asyncio.sleep(0.05)
        waiter_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter_task
        assert not waiter_errors
        # The holder must still own the gate; a cancelled waiter must
        # not have released it.
        assert repo._writer_gate.locked()
        release_holder.set()
        await holder_task
    finally:
        await repo.close()


@pytest.mark.asyncio
async def test_concurrent_same_seen_at_hash_reports_one_creator(tmp_path: Any) -> None:
    """Two recorders of the same hash at the same instant share one win.

    Regression: ``inserted`` used to be inferred from the pre-claim
    probe plus the read-back timestamps, so two concurrent same-``seen_at``
    recorders could both report True. It now comes from the claim
    write itself, so exactly one caller reports True.
    """
    import asyncio

    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    db_path = tmp_path / "concurrent-hash-claim.db"
    await _provision_sqlite(db_path)

    repo = SqliteSourceIntakeRepository(db_path)
    try:
        first, second = await asyncio.wait_for(
            asyncio.gather(
                repo.record_hash(None, content_hash=HASH_A, memory_id=MEM_A, source_id="src-0", seen_at=T0),
                repo.record_hash(None, content_hash=HASH_A, memory_id=MEM_A, source_id="src-0", seen_at=T0),
            ),
            timeout=30,
        )
    finally:
        await repo.close()
    assert sorted((first.inserted, second.inserted)) == [False, True]
    assert first.hit == second.hit
    assert first.hit.recorded_at == T0 and first.hit.last_seen_at == T0


def test_backend_is_structurally_conformant() -> None:
    from mnemos.persistence.postgres import PostgresSourceIntakeRepository
    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    expected = {
        "delete_source",
        "get_source",
        "hash_seen",
        "list_sources",
        "prune_intake_history",
        "record_hash",
        "record_source_failure",
        "register_source",
        "release_hash",
        "set_source_enabled",
        "update_source_state",
    }
    assert set(SourceIntakeRepository.__abstractmethods__) == expected
    for cls in (SqliteSourceIntakeRepository, PostgresSourceIntakeRepository):
        assert not cls.__abstractmethods__, f"{cls.__name__} still has abstract methods"


def test_facades_advertise_source_intake() -> None:
    from mnemos.persistence.postgres import PostgresBackend
    from mnemos.persistence.sqlite import SqliteBackend

    for backend_cls in (SqliteBackend, PostgresBackend):
        assert isinstance(backend_cls.source_intake, property), (
            f"{backend_cls.__name__}.source_intake must be the facade property"
        )


def test_oracle_and_db2_advertise_source_intake() -> None:
    from mnemos.persistence.db2 import Db2Backend, Db2SourceIntakeRepository
    from mnemos.persistence.oracle import OracleBackend
    from mnemos.persistence.source_intake_oracle import OracleSourceIntakeRepository

    for backend_cls, repo_cls in (
        (OracleBackend, OracleSourceIntakeRepository),
        (Db2Backend, Db2SourceIntakeRepository),
    ):
        assert isinstance(getattr(backend_cls, "source_intake", None), property)
        assert backend_cls._supports_source_intake_persistence is True
        backend = backend_cls.__new__(backend_cls)
        backend._source_intake = repo_cls(None)
        assert isinstance(backend.source_intake, repo_cls)


@pytest.mark.asyncio
@pytest.mark.parametrize("db2", [False, True], ids=["oracle", "db2"])
async def test_oracle_db2_source_intake_ops_bind_every_parameter(db2: bool) -> None:
    from mnemos.persistence.source_intake_oracle import OracleSourceIntakeOps

    class Cursor:
        rowcount = 1
        description = None

        async def execute(self, sql: str, params: Any) -> None:
            self.sql, self.params = sql, params

        async def close(self) -> None:
            pass

    class Connection:
        def cursor(self) -> Cursor:
            self.last = Cursor()
            return self.last

    conn = Connection()
    count = await OracleSourceIntakeOps(conn, db2=db2).execute(
        "UPDATE intake_sources SET enabled = ?, last_status = ? WHERE source_id = ?",
        True,
        "ready",
        "source-1",
    )
    assert count == 1
    if db2:
        assert conn.last.sql.count("?") == len(conn.last.params) == 3
        assert conn.last.params == (1, "ready", "source-1")
    else:
        assert conn.last.sql.count(":p") == len(conn.last.params) == 3
        assert conn.last.params == {"p0": 1, "p1": "ready", "p2": "source-1"}


@pytest.mark.asyncio
@pytest.mark.parametrize("db2", [False, True], ids=["oracle", "db2"])
async def test_oracle_db2_duplicate_hash_uses_unique_error_and_refreshes_only_last_seen(db2: bool) -> None:
    from mnemos.persistence.source_intake_oracle import Db2SourceIntakeRepository, OracleSourceIntakeRepository

    class UniqueViolation(Exception):
        pass

    class Ops:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[Any, ...]]] = []

        async def execute(self, sql: str, *params: Any) -> int:
            self.calls.append((sql, params))
            if sql.startswith("INSERT INTO intake_hashes"):
                message = "SQLSTATE=23505 duplicate key" if db2 else "ORA-00001: unique constraint"
                raise UniqueViolation(message)
            return 1

    repo = Db2SourceIntakeRepository(None) if db2 else OracleSourceIntakeRepository(None)
    ops = Ops()
    values = {
        "content_hash": "a" * 64,
        "memory_id": b"memory-id",
        "source_id": "origin-source",
        "recorded_at": T0,
        "last_seen_at": T1,
    }
    assert await repo._claim_hash(ops, values) is False
    insert = next(call for call in ops.calls if call[0].startswith("INSERT INTO intake_hashes"))
    refresh = next(call for call in ops.calls if call[0].startswith("UPDATE intake_hashes SET last_seen_at"))
    assert "(content_hash, memory_id, source_id, recorded_at, last_seen_at) VALUES (?, ?, ?, ?, ?)" in insert[0]
    assert insert[1] == ("a" * 64, b"memory-id", "origin-source", T0, T1)
    assert "WHERE content_hash = ? AND last_seen_at < ?" in refresh[0]
    assert refresh[0].count("?") == len(refresh[1]) == 3
    assert refresh[1] == (T1, "a" * 64, T1)
    assert "source_id =" not in refresh[0] and "recorded_at =" not in refresh[0]


def test_mysql_family_advertises_source_intake() -> None:
    from mnemos.persistence.mariadb import MariadbBackend, MariadbSourceIntakeRepository
    from mnemos.persistence.mysql import MysqlBackend, MysqlSourceIntakeRepository

    for backend_cls, repo_cls in (
        (MysqlBackend, MysqlSourceIntakeRepository),
        (MariadbBackend, MariadbSourceIntakeRepository),
    ):
        assert isinstance(getattr(backend_cls, "source_intake", None), property)
        assert backend_cls._supports_source_intake_persistence is True
        backend = backend_cls.__new__(backend_cls)
        backend._source_intake = repo_cls(None)
        assert isinstance(backend.source_intake, repo_cls)


@_conforming()
async def test_register_get_round_trip(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        record = await intake.repo.register_source(tx, **_source_kwargs())
        fetched = await intake.repo.get_source(tx, "src-01")
    assert record.source_id == "src-01"
    assert record.last_status == "registered"
    assert record.failure_count == 0
    assert record.last_pull_at is None
    assert record.last_content_hash is None
    assert record.last_error is None
    assert record.config == {"path": "/data/docs"}
    assert fetched == record


@_conforming()
async def test_register_returns_a_fresh_copy_not_a_live_view(intake: IntakeHandle) -> None:
    probe = {"path": "/data/docs", "nested": {"depth": [1, 2]}}
    async with intake.transaction() as tx:
        record = await intake.repo.register_source(tx, **_source_kwargs(source_id="src-copy", config=probe))
        probe["nested"]["depth"].append(999)
        probe["path"] = "/mutated"
        fetched = await intake.repo.get_source(tx, "src-copy")
    assert fetched is not None
    assert fetched.config == {"path": "/data/docs", "nested": {"depth": [1, 2]}}
    assert record.config == {"path": "/data/docs", "nested": {"depth": [1, 2]}}


@_conforming()
async def test_get_unknown_returns_none(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        assert await intake.repo.get_source(tx, "no-such-source") is None


@_conforming()
async def test_duplicate_registration_raises(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        await intake.repo.register_source(tx, **_source_kwargs(source_id="src-dup"))
        with pytest.raises(SourceIntakeDuplicate):
            await intake.repo.register_source(tx, **_source_kwargs(source_id="src-dup"))


@_conforming()
async def test_set_source_enabled_flips_only_the_flag(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        before = await intake.repo.register_source(tx, **_source_kwargs(source_id="src-flag"))
        flipped = await intake.repo.set_source_enabled(tx, source_id="src-flag", enabled=False)
        assert flipped.enabled is False
        assert flipped.source_id == before.source_id
        assert flipped.created_at == before.created_at
        assert flipped.config == before.config
        restored = await intake.repo.set_source_enabled(tx, source_id="src-flag", enabled=True)
        assert restored.enabled is True


@_conforming()
async def test_set_source_enabled_unknown_raises_not_found(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        with pytest.raises(SourceIntakeNotFound):
            await intake.repo.set_source_enabled(tx, source_id="missing", enabled=True)


@_conforming()
async def test_delete_source_removes_and_reports(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        await intake.repo.register_source(tx, **_source_kwargs(source_id="src-del"))
        assert await intake.repo.delete_source(tx, "src-del") is True
        assert await intake.repo.get_source(tx, "src-del") is None
        assert await intake.repo.delete_source(tx, "src-del") is False


@_conforming()
async def test_update_source_state_sets_absolute_values(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        await intake.repo.register_source(tx, **_source_kwargs(source_id="src-state"))
        updated = await intake.repo.update_source_state(
            tx,
            source_id="src-state",
            last_pull_at=T1,
            last_content_hash=HASH_A,
            last_status="ok",
            failure_count=0,
            last_error=None,
        )
    assert updated.last_pull_at == T1
    assert updated.last_content_hash == HASH_A
    assert updated.last_status == "ok"
    assert updated.failure_count == 0


@_conforming()
async def test_record_source_failure_increments_and_saturates(intake: IntakeHandle) -> None:
    ceiling = 2**31 - 1
    async with intake.transaction() as tx:
        await intake.repo.register_source(tx, **_source_kwargs(source_id="src-fail"))
        first = await intake.repo.record_source_failure(
            tx, source_id="src-fail", last_pull_at=T1, last_status="fetch_error", last_error="timeout"
        )
        assert first.failure_count == 1
        assert first.last_content_hash is None
        await intake.repo.update_source_state(
            tx,
            source_id="src-fail",
            last_pull_at=T1,
            last_content_hash=HASH_A,
            last_status="ok",
            failure_count=ceiling,
            last_error=None,
        )
        again = await intake.repo.record_source_failure(
            tx, source_id="src-fail", last_pull_at=T2, last_status="fetch_error", last_error="timeout"
        )
        assert again.failure_count == ceiling
        assert again.last_pull_at == T2


@_conforming()
async def test_state_writes_on_unknown_raise_not_found(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        with pytest.raises(SourceIntakeNotFound):
            await intake.repo.update_source_state(
                tx,
                source_id="missing",
                last_pull_at=T1,
                last_content_hash=None,
                last_status="ok",
                failure_count=0,
                last_error=None,
            )
        with pytest.raises(SourceIntakeNotFound):
            await intake.repo.record_source_failure(
                tx, source_id="missing", last_pull_at=T1, last_status="x", last_error=None
            )


@_conforming()
async def test_list_sources_orders_filters_and_pages(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        await intake.repo.register_source(tx, **_source_kwargs(source_id="s-01", created_at=T0, namespace="a"))
        await intake.repo.register_source(tx, **_source_kwargs(source_id="s-02", created_at=T1, namespace="a"))
        await intake.repo.register_source(
            tx, **_source_kwargs(source_id="s-03", created_at=T2, namespace="b", enabled=False)
        )
        await intake.repo.register_source(tx, **_source_kwargs(source_id="s-04", created_at=T2, namespace="a"))
        all_rows = await intake.repo.list_sources(tx)
        assert [r.source_id for r in all_rows] == ["s-01", "s-02", "s-03", "s-04"]
        only_a = await intake.repo.list_sources(tx, namespace="a")
        assert [r.source_id for r in only_a] == ["s-01", "s-02", "s-04"]
        disabled = await intake.repo.list_sources(tx, enabled=False)
        assert [r.source_id for r in disabled] == ["s-03"]
        page = await intake.repo.list_sources(tx, limit=2)
        assert [r.source_id for r in page] == ["s-01", "s-02"]
        rest = await intake.repo.list_sources(tx, after=(T1, "s-02"))
        assert [r.source_id for r in rest] == ["s-03", "s-04"]


@_conforming()
async def test_list_sources_rejects_bad_limit_and_cursor(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.list_sources(tx, limit=0)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.list_sources(tx, limit=SOURCE_INTAKE_LIST_MAX_LIMIT + 1)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.list_sources(tx, after=("not-a-timestamp", "s-01"))
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.list_sources(tx, enabled="yes")  # type: ignore[arg-type]


@_conforming()
async def test_record_hash_first_call_inserts_second_repeats(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        first = await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="src-01", seen_at=T1)
        assert first.inserted is True
        assert first.hit.content_hash == HASH_A
        assert first.hit.memory_id == MEM_A
        assert first.hit.recorded_at == T1
        assert first.hit.last_seen_at == T1
        second = await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_B, source_id="src-02", seen_at=T2)
        assert second.inserted is False
        assert second.hit.memory_id == MEM_A
        assert second.hit.source_id == "src-01"
        assert second.hit.recorded_at == T1
        assert second.hit.last_seen_at == T2
        third = await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_B, source_id="src-02", seen_at=T1)
        assert third.inserted is False
        assert third.hit.last_seen_at == T2


@_conforming()
async def test_hash_seen_reads_without_refreshing(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        assert await intake.repo.hash_seen(tx, content_hash=HASH_B) is None
        await intake.repo.record_hash(tx, content_hash=HASH_B, memory_id=MEM_A, source_id="src-01", seen_at=T1)
        seen = await intake.repo.hash_seen(tx, content_hash=HASH_B)
        assert seen is not None
        assert seen.last_seen_at == T1
        again = await intake.repo.hash_seen(tx, content_hash=HASH_B)
        assert again == seen


@_conforming()
async def test_record_hash_validates_its_arguments(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.record_hash(tx, content_hash="nope", memory_id=MEM_A, source_id="s", seen_at=T1)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id="text", source_id="s", seen_at=T1)  # type: ignore[arg-type]
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="s", seen_at="yesterday")


@_conforming()
async def test_release_hash_deletes_and_compare_deletes(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        assert await intake.repo.release_hash(tx, content_hash=HASH_A) is False
        await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="src-01", seen_at=T1)
        assert await intake.repo.release_hash(tx, content_hash=HASH_A, memory_id=MEM_B) is False
        assert await intake.repo.hash_seen(tx, content_hash=HASH_A) is not None
        assert await intake.repo.release_hash(tx, content_hash=HASH_A, memory_id=MEM_A) is True
        assert await intake.repo.hash_seen(tx, content_hash=HASH_A) is None


@_conforming()
async def test_prune_sweeps_on_last_seen_strictly(intake: IntakeHandle) -> None:
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc).replace(microsecond=0)
    old = (now - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")
    mid = (now - timedelta(days=20)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")
    new = (now - timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")
    async with intake.transaction() as tx:
        await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="src-01", seen_at=old)
        await intake.repo.record_hash(tx, content_hash=HASH_B, memory_id=MEM_B, source_id="src-01", seen_at=mid)
        assert await intake.repo.prune_intake_history(tx, older_than=mid, limit=10) == 1
        assert await intake.repo.hash_seen(tx, content_hash=HASH_A) is None
        assert await intake.repo.hash_seen(tx, content_hash=HASH_B) is not None
        assert await intake.repo.prune_intake_history(tx, older_than=new, limit=1) == 1
        assert await intake.repo.hash_seen(tx, content_hash=HASH_B) is None


@_conforming()
async def test_prune_refuses_future_bound_and_bad_limit(intake: IntakeHandle) -> None:
    from datetime import datetime, timedelta, timezone

    future = (datetime.now(timezone.utc) + timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")
    async with intake.transaction() as tx:
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.prune_intake_history(tx, older_than=future, limit=10)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.prune_intake_history(tx, older_than=T0, limit=0)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.prune_intake_history(tx, older_than=T0, limit=SOURCE_INTAKE_PRUNE_MAX_LIMIT + 1)


@_ceiling(max_sources=2)
async def test_source_ceiling_refuses_but_repeat_reads_still_work(bounded: IntakeHandle) -> None:
    async with bounded.transaction() as tx:
        await bounded.repo.register_source(tx, **_source_kwargs(source_id="c-01", created_at=T0))
        await bounded.repo.register_source(tx, **_source_kwargs(source_id="c-02", created_at=T1))
        with pytest.raises(SourceIntakeFull):
            await bounded.repo.register_source(tx, **_source_kwargs(source_id="c-03", created_at=T2))
        assert await bounded.repo.get_source(tx, "c-01") is not None


@_ceiling(max_hashes=1)
async def test_hash_ceiling_refuses_new_but_never_a_repeat(bounded: IntakeHandle) -> None:
    async with bounded.transaction() as tx:
        first = await bounded.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="s", seen_at=T1)
        assert first.inserted is True
        with pytest.raises(SourceIntakeFull):
            await bounded.repo.record_hash(tx, content_hash=HASH_B, memory_id=MEM_B, source_id="s", seen_at=T1)
        repeat = await bounded.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_B, source_id="t", seen_at=T2)
        assert repeat.inserted is False
        assert repeat.hit.memory_id == MEM_A


def _postgres_only() -> Any:
    def wrap(func: Any) -> Any:
        marked = pytest.mark.parametrize("intake", [pytest.param("postgres", id="postgres")], indirect=True)(func)
        return pytest.mark.asyncio(marked)

    return wrap


@_postgres_only()
@pytest.mark.parametrize("fence", ["source-intake", "source-intake-hashes"])
async def test_postgres_writes_wait_on_the_advisory_fence(intake: IntakeHandle, fence: str) -> None:
    """A registration or hash claim must queue behind the held fence lock.

    Another transaction holds the engine advisory lock for the fence key; the
    ceiling-checked write must not complete until that lock is released. A
    repository that skipped the fence would finish at once.
    """
    import asyncio

    from mnemos.persistence.postgres import _source_intake_fence_lock_key

    async def write() -> None:
        async with intake.transaction() as tx:
            if fence == "source-intake":
                await intake.repo.register_source(tx, **_source_kwargs(source_id="fence-01"))
            else:
                await intake.repo.record_hash(tx, content_hash=HASH_A, memory_id=MEM_A, source_id="s", seen_at=T1)

    pool = intake.backend._pool
    async with pool.acquire() as holder:
        async with holder.transaction():
            await holder.execute("SELECT pg_advisory_xact_lock($1)", _source_intake_fence_lock_key(fence))
            task = asyncio.ensure_future(write())
            done, _ = await asyncio.wait({task}, timeout=0.5)
            assert not done, "the write finished while the fence lock was held elsewhere"
        await asyncio.wait_for(task, timeout=10)


@_conforming()
async def test_hostile_arguments_raise_typed_errors(intake: IntakeHandle) -> None:
    async with intake.transaction() as tx:
        for bad in ("", "   ", "a\x00b"):
            with pytest.raises(SourceIntakeInvalid):
                await intake.repo.get_source(tx, bad)
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.get_source(tx, 123)  # type: ignore[arg-type]
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.register_source(tx, **_source_kwargs(source_id="t-bad", config=["not", "a", "dict"]))  # type: ignore[arg-type]
        with pytest.raises(SourceIntakeInvalid):
            await intake.repo.register_source(tx, **_source_kwargs(source_id="t-bad2", enabled="yes"))  # type: ignore[arg-type]


def test_error_classes_are_distinct_from_value_errors() -> None:
    assert not issubclass(SourceIntakeError, ValueError)
    for cls in (SourceIntakeInvalid, SourceIntakeDuplicate, SourceIntakeNotFound, SourceIntakeFull):
        assert issubclass(cls, SourceIntakeError)
    assert inspect.isabstract(SourceIntakeRepository)
