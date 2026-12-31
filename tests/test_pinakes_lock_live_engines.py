from __future__ import annotations

import asyncio
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse
from uuid import uuid4

import pytest

from mnemos.persistence.db2 import Db2Backend, create_db2_pool
from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool
from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
from mnemos.persistence.pinakes_lock import (
    _execute,
    _mysql_lock_name,
    _tx_connection,
)
from mnemos.persistence.postgres import PostgresBackend
from mnemos.persistence.sqlite import SqliteBackend

DSN_ENV = {
    "sqlite": "MNEMOS_TEST_SQLITE_PATH",
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}


def _deadline(seconds: int = 5) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


def _require_dsn(engine: str) -> str:
    if engine == "sqlite":
        return ""
    name = DSN_ENV[engine]
    value = os.environ.get(name, "")
    if not value:
        pytest.skip(f"{name} is not configured")
    return value


async def _backend(engine: str, pool, settings, tmp_path):
    from tests.persistence._embedding_dim import live_settings

    if engine == "sqlite":
        return SqliteBackend(tmp_path / f"live-{engine}-{uuid4()}.sqlite3", settings)
    settings = await live_settings(engine, pool, db2_dialect=settings.database.db2_dialect)
    if engine == "postgres":
        return PostgresBackend(pool, settings)
    if engine == "mysql":
        return MysqlBackend(pool, settings)
    if engine == "mariadb":
        return MariadbBackend(pool, settings)
    if engine == "oracle":
        return OracleBackend(pool, settings)
    if engine == "db2":
        return Db2Backend(pool, settings)
    raise ValueError(f"unknown engine: {engine}")


async def _pool(engine: str, dsn: str):
    from mnemos.core.config import get_settings

    settings = get_settings()
    if engine == "sqlite":
        return None, settings
    if engine == "postgres":
        import asyncpg

        return await asyncpg.create_pool(dsn=dsn), settings
    if engine == "mysql":
        return await create_mysql_pool(dsn), settings
    if engine == "mariadb":
        return await create_mariadb_pool(dsn), settings
    if engine == "oracle":
        return await create_oracle_pool(dsn), settings
    return await create_db2_pool(dsn), settings


async def _cleanup_locks(backend, scope: str, tx=None) -> None:
    """Release MySQL-family session locks on the holder's connection and
    delete lock rows for the scope on the engines that keep a lock table.

    PostgreSQL advisory locks and MySQL-family GET_LOCK keep no table, and
    each engine binds parameters in its own style, so the cleanup goes
    through the lock module's dialect-aware ``_execute``."""
    lock = backend.shared_lock
    dialect = lock.dialect
    if dialect in {"mysql", "mariadb"}:
        if tx is not None:
            await _execute(
                _tx_connection(tx),
                "SELECT RELEASE_LOCK(?) AS released",
                (_mysql_lock_name(scope),),
                dialect=dialect,
            )
        return
    if dialect == "postgres":
        return
    async with backend.transactional() as cleanup_tx:
        await _execute(
            _tx_connection(cleanup_tx),
            "DELETE FROM pinakes_shared_locks WHERE scope = ?",
            (scope,),
            dialect=dialect,
        )


async def _reachable(engine: str) -> bool:
    if engine == "sqlite":
        return True
    try:
        parsed = urlparse(_require_dsn(engine))
    except OSError:
        return False
    if parsed.port is None:
        return True
    try:
        _, writer = await asyncio.wait_for(asyncio.open_connection(parsed.hostname, parsed.port), timeout=2.0)
    except (OSError, asyncio.TimeoutError):
        return False
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
    except (OSError, asyncio.TimeoutError):
        pass
    return True


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"])
async def test_shared_lock_live_round_trip(engine: str, tmp_path) -> None:
    dsn = _require_dsn(engine)
    if not await _reachable(engine):
        pytest.skip(f"{engine} test DSN is unavailable")
    pool, settings = await _pool(engine, dsn)
    backend = await _backend(engine, pool, settings, tmp_path)
    await backend.open()
    scope = f"pinakes:live:{engine}:{uuid4()}"
    tx = None
    try:
        lock = backend.shared_lock
        async with backend.transactional() as tx:
            assert await lock.acquire(tx, scope=scope, owner="owner-1", deadline_at=_deadline())
            assert not await lock.release(tx, scope=scope, owner="wrong-owner")
            assert await lock.release(tx, scope=scope, owner="owner-1")
        async with backend.transactional() as tx:
            assert await lock.acquire(tx, scope=scope, owner="owner-2", deadline_at=_deadline())
            assert await lock.release(tx, scope=scope, owner="owner-2")
    finally:
        await _cleanup_locks(backend, scope, tx=tx)
        await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"])
async def test_shared_lock_live_timeout(engine: str, tmp_path) -> None:
    dsn = _require_dsn(engine)
    if not await _reachable(engine):
        pytest.skip(f"{engine} test DSN is unavailable")
    pool, settings = await _pool(engine, dsn)
    backend = await _backend(engine, pool, settings, tmp_path)
    await backend.open()
    scope = f"pinakes:live-timeout:{engine}:{uuid4()}"
    tx = None
    try:
        lock = backend.shared_lock
        if engine == "sqlite":
            # SQLite has one writer: a nested second transaction would block at
            # BEGIN IMMEDIATE. The lock row outlives the first commit, so a second
            # owner is refused once the first transaction is done.
            async with backend.transactional() as tx:
                assert await lock.acquire(tx, scope=scope, owner="owner-1", deadline_at=_deadline())
            async with backend.transactional() as tx2:
                assert not await lock.acquire(tx2, scope=scope, owner="owner-2", deadline_at=_deadline(1))
            return
        async with backend.transactional() as tx:
            assert await lock.acquire(tx, scope=scope, owner="owner-1", deadline_at=_deadline())
            async with backend.transactional() as tx2:
                assert not await lock.acquire(tx2, scope=scope, owner="owner-2", deadline_at=_deadline(1))
    finally:
        await _cleanup_locks(backend, scope, tx=tx)
        await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"])
async def test_shared_lock_live_two_contenders(engine: str, tmp_path) -> None:
    dsn = _require_dsn(engine)
    if not await _reachable(engine):
        pytest.skip(f"{engine} test DSN is unavailable")
    pool, settings = await _pool(engine, dsn)
    backend = await _backend(engine, pool, settings, tmp_path)
    await backend.open()
    scope = f"pinakes:live-race:{engine}:{uuid4()}"

    async def contender(owner: str) -> bool:
        async with backend.transactional() as tx:
            acquired = await backend.shared_lock.acquire(tx, scope=scope, owner=owner, deadline_at=_deadline(1))
            if acquired:
                await asyncio.sleep(1.2)
                await backend.shared_lock.release(tx, scope=scope, owner=owner)
            return acquired

    try:
        started = asyncio.get_running_loop().time()
        results = await asyncio.gather(contender("owner-a"), contender("owner-b"))
        if engine == "sqlite":
            # Writers serialize at BEGIN IMMEDIATE: the second contender only starts
            # once the first has released and committed, so both succeed in turn.
            assert results == [True, True]
        else:
            assert sorted(results) == [False, True]
        assert asyncio.get_running_loop().time() - started <= 4
    finally:
        await _cleanup_locks(backend, scope)
        await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["oracle", "db2"])
async def test_shared_lock_live_expired_takeover_race(engine: str, tmp_path) -> None:
    dsn = _require_dsn(engine)
    if not await _reachable(engine):
        pytest.skip(f"{engine} test DSN is unavailable")
    pool, settings = await _pool(engine, dsn)
    backend = await _backend(engine, pool, settings, tmp_path)
    await backend.open()
    scope = f"pinakes:live-takeover:{engine}:{uuid4()}"
    try:
        async with backend.transactional() as tx:
            await _execute(
                _tx_connection(tx),
                "INSERT INTO pinakes_shared_locks (scope, owner, expires_at) VALUES (?, ?, ?)",
                (scope, "expired-owner", "2000-01-01T00:00:00.000000Z"),
                dialect=backend.shared_lock.dialect,
            )

        async def contender(owner: str) -> bool:
            async with backend.transactional() as tx:
                acquired = await backend.shared_lock.acquire(tx, scope=scope, owner=owner, deadline_at=_deadline(2))
                if acquired:
                    await asyncio.sleep(2.2)
                    await backend.shared_lock.release(tx, scope=scope, owner=owner)
                return acquired

        results = await asyncio.gather(contender("owner-a"), contender("owner-b"))
        assert sorted(results) == [False, True]
    finally:
        await _cleanup_locks(backend, scope)
        await backend.close()
