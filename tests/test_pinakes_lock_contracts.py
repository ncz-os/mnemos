from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from mnemos.core.config import get_settings
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
    _execute,
    _tx_connection,
)
from mnemos.persistence.sqlite import SqliteBackend


def _deadline(seconds: int = 5) -> datetime:
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)


def _backend(name: str):
    dialect_map = {
        "SqliteBackend": "sqlite",
        "PostgresBackend": "postgres",
        "MariadbBackend": "mariadb",
        "MysqlBackend": "mysql",
        "Db2Backend": "db2",
        "OracleBackend": "oracle",
    }
    return type(name, (), {"lock_dialect": dialect_map.get(name, "")})()


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("SqliteBackend", "sqlite"),
        ("PostgresBackend", "postgres"),
        ("MariadbBackend", "mariadb"),
        ("MysqlBackend", "mysql"),
        ("Db2Backend", "db2"),
        ("OracleBackend", "oracle"),
    ],
)
def test_backend_dialects(name: str, expected: str) -> None:
    assert SharedLockRepository(_backend(name)).dialect == expected


def test_unsupported_backend_is_rejected() -> None:
    with pytest.raises(TypeError):
        SharedLockRepository(SimpleNamespace())


async def _cleanup_lock_row(backend, scope: str) -> None:
    async with backend.transactional() as tx:
        await _execute(
            _tx_connection(tx),
            "DELETE FROM pinakes_shared_locks WHERE scope = ?",
            (scope,),
        )


@pytest.mark.asyncio
async def test_sqlite_lock_is_released_and_reacquired(tmp_path) -> None:
    backend = SqliteBackend(tmp_path / "pinakes-lock.sqlite3", get_settings())
    await backend.open()
    scope = f"pinakes:contract:{uuid4()}"
    try:
        lock = backend.shared_lock
        async with backend.transactional() as tx:
            assert await lock.acquire(tx, scope=scope, owner="owner-1", deadline_at=_deadline())
            assert await lock.acquire(tx, scope=scope, owner="owner-1", deadline_at=_deadline())
            assert not await lock.release(tx, scope=scope, owner="wrong-owner")
            assert await lock.release(tx, scope=scope, owner="owner-1")
        async with backend.transactional() as tx:
            assert await lock.acquire(tx, scope=scope, owner="owner-2", deadline_at=_deadline())
            assert await lock.release(tx, scope=scope, owner="owner-2")
    finally:
        await _cleanup_lock_row(backend, scope)
        await backend.close()


@pytest.mark.asyncio
async def test_sqlite_lock_times_out_while_held(tmp_path) -> None:
    backend = SqliteBackend(tmp_path / "pinakes-lock-timeout.sqlite3", get_settings())
    await backend.open()
    scope = f"pinakes:contract:{uuid4()}"
    try:
        lock = backend.shared_lock
        # Acquire the lock inside one transaction.
        async with backend.transactional() as tx1:
            assert await lock.acquire(tx1, scope=scope, owner="owner-1", deadline_at=_deadline())
        # A second backend (simulating a different process) cannot acquire it.
        second = SqliteBackend(tmp_path / "pinakes-lock-timeout.sqlite3", get_settings())
        await second.open()
        try:
            async with second.transactional() as tx2:
                assert not await lock.acquire(tx2, scope=scope, owner="owner-2", deadline_at=_deadline(0))
        finally:
            await second.close()
    finally:
        await _cleanup_lock_row(backend, scope)
        await backend.close()
