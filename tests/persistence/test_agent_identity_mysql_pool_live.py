"""Live tests of the MySQL-family agent-identity repository through a real pool.

The contract suite drives the repository through an arm that replaces
``_call_scope`` with a fresh connection per call. These tests do not: they
build an ``aiomysql`` pool pinned to a private database and call
``backend.agent_identities`` the way production does, so the PRODUCTION call
scope (pool acquire, transaction, named-lock fence, release, fatal-error
marking) runs against a real server. Every statement the repository issues is
executed here against the engine, not rendered against a fake.

Runs on MySQL and MariaDB wherever the matching DSN variable is set; skips
only when the variable is absent. Each test owns a private database that is
dropped in the fixture teardown on success and on failure.
"""

from __future__ import annotations

import asyncio
import os
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence import mysql as mysql_module
from mnemos.persistence.agent_identity_sql import IDENTITY_FENCE_PREFIX, PRINCIPAL_FENCE_PREFIX, STORE_FENCE_KEY
from mnemos.persistence.base import AgentIdentityCapExceeded
from mnemos.persistence.mariadb import MariadbBackend
from mnemos.persistence.mysql import MysqlBackend, _mysql_agent_identity_fence_lock_name
from tests.persistence.agent_identity_sql_arms import (
    MARIADB_DSN_ENV,
    MYSQL_DSN_ENV,
    create_private_mysql_database,
    drop_private_mysql_database,
    sweep_private_mysql_databases,
)

T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
T2 = "2026-01-03T00:00:00.000000Z"
T_FAR = "2099-01-01T00:00:00.000000Z"
PROOF = b"\x01\x02\x03\x04" * 16
NONCE = "ECAwQFBgcICQoLDA0ODwAQ"

ENGINES = {
    "mysql": (MYSQL_DSN_ENV, "migrations_mysql", MysqlBackend),
    "mariadb": (MARIADB_DSN_ENV, "migrations_mariadb", MariadbBackend),
}


@pytest.fixture(scope="module", autouse=True)
def _no_private_database_survives() -> Any:
    yield
    survivors = sweep_private_mysql_databases()
    assert not survivors, f"private databases could not be dropped: {survivors}"


def _dsn_for(engine: str) -> str:
    env = ENGINES[engine][0]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"set {env} to run the live {engine} pool tests")
    return dsn


async def _connect(dsn: str, database: str | None, **extra: Any) -> Any:
    import aiomysql

    kwargs = mysql_module._parse_mysql_dsn(dsn)
    kwargs.pop("db", None)
    if database is not None:
        kwargs["db"] = database
    kwargs.update(extra)
    return await aiomysql.connect(**kwargs)


async def _make_pool(dsn: str, database: str, **extra: Any) -> Any:
    import aiomysql

    mysql_module._ensure_aiomysql_bytes_escape()
    kwargs = mysql_module._parse_mysql_dsn(dsn)
    kwargs["db"] = database
    kwargs.update(extra)
    return await aiomysql.create_pool(minsize=1, maxsize=1, **kwargs)


class _Env:
    """One private database, its single-connection pool, and the backend."""

    def __init__(self, engine: str, dsn: str, database: str) -> None:
        self.engine = engine
        self.dsn = dsn
        self.database = database
        self.pool: Any = None
        self.backend: Any = None
        self._extra: list[Any] = []

    async def open(self, **pool_extra: Any) -> "_Env":
        self.pool = await _make_pool(self.dsn, self.database, **pool_extra)
        self.backend = ENGINES[self.engine][2](self.pool, SimpleNamespace())
        return self

    @property
    def repo(self) -> Any:
        return self.backend.agent_identities

    async def side_connection(self) -> Any:
        conn = await _connect(self.dsn, self.database)
        self._extra.append(conn)
        return conn

    async def lock_is_free(self, key: str) -> bool:
        conn = await self.side_connection()
        async with conn.cursor() as cursor:
            await cursor.execute("SELECT IS_FREE_LOCK(%s)", (_mysql_agent_identity_fence_lock_name(key),))
            row = await cursor.fetchone()
        return int(row[0]) == 1

    async def close(self) -> None:
        for conn in self._extra:
            try:
                conn.close()
            except Exception:  # noqa: BLE001 - teardown hygiene
                pass
        if self.pool is not None:
            self.pool.close()
            await self.pool.wait_closed()
        await drop_private_mysql_database(self.dsn, self.database)


@pytest_asyncio.fixture(params=["mysql", "mariadb"])
async def env(request: pytest.FixtureRequest) -> Any:
    engine = request.param
    dsn = _dsn_for(engine)
    database = await create_private_mysql_database(dsn, ENGINES[engine][1])
    holder = _Env(engine, dsn, database)
    try:
        yield holder
    finally:
        await holder.close()


async def _enroll(repo: Any, agent_id: str, user_id: str = "alice", tx: Any = None, **extra: Any) -> Any:
    return await repo.enroll(
        tx,
        agent_id=agent_id,
        user_id=user_id,
        public_key=bytes([len(agent_id) % 250 + 1]) * 32,
        label=None,
        scopes=None,
        created_at=T0,
        expires_at=None,
        owner_id=user_id,
        enrolled_by="root",
        max_active=extra.pop("max_active", 8),
        possession_proof=PROOF,
    )


async def _all_fence_locks_free(env: _Env, agent_ids: tuple[str, ...], user_id: str = "alice") -> bool:
    keys = [PRINCIPAL_FENCE_PREFIX + user_id, STORE_FENCE_KEY, *(IDENTITY_FENCE_PREFIX + a for a in agent_ids)]
    for key in keys:
        if not await env.lock_is_free(key):
            return False
    return True


@pytest.mark.asyncio
async def test_every_operation_runs_through_the_production_pool_scope(env: _Env) -> None:
    """Each repository operation, one pooled connection, fence re-taken each call."""
    await env.open()
    repo = env.repo
    first = await _enroll(repo, "agent-pool-one")
    # A second call on the SAME pooled connection re-takes the principal and
    # the store fence (a stale held lock would have blocked or been reentrant
    # without being released: every lock must be free in between).
    assert await _all_fence_locks_free(env, ("agent-pool-one",))
    second = await _enroll(repo, "agent-pool-two")
    assert await _all_fence_locks_free(env, ("agent-pool-one", "agent-pool-two"))
    assert first.agent_id != second.agent_id

    assert (await repo.get_agent_identity(None, "agent-pool-one")).key_version == 1
    by_key = await repo.get_agent_identity_by_key_id(None, "agent-pool-one:v1")
    assert by_key is not None and by_key.agent_id == "agent-pool-one"
    assert [r.agent_id for r in await repo.list_agent_identities(None, "alice")] == [
        "agent-pool-one",
        "agent-pool-two",
    ]
    assert await repo.count_active_agent_identities(None, "alice", now=T1) == 2

    rotated = await repo.rotate(
        None,
        agent_id="agent-pool-one",
        public_key=b"\x09" * 32,
        rotated_at=T1,
        rotated_by="alice",
        possession_proof=PROOF,
        expected_key_version=1,
    )
    assert rotated.key_version == 2
    assert await repo.revoke(None, "agent-pool-one", revoked_at=T2) is True
    assert await repo.revoke(None, "agent-pool-one", revoked_at=T2) is False
    assert await repo.revoke(None, "no-such-agent", revoked_at=T2) is False

    fresh = await repo.record_nonce(None, agent_id="agent-pool-two", nonce=NONCE, first_seen_at=T0, expires_at=T1)
    replay = await repo.record_nonce(None, agent_id="agent-pool-two", nonce=NONCE, first_seen_at=T0, expires_at=T1)
    assert fresh.first_seen is True
    assert replay.first_seen is False
    assert replay.record.nonce == NONCE
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 1
    assert await _all_fence_locks_free(env, ("agent-pool-one", "agent-pool-two"))


@pytest.mark.asyncio
async def test_fence_lock_is_released_after_an_exception_and_the_connection_is_reusable(env: _Env) -> None:
    await env.open()
    repo = env.repo
    await _enroll(repo, "agent-cap-one", max_active=1)
    with pytest.raises(AgentIdentityCapExceeded):
        await _enroll(repo, "agent-cap-two", max_active=1)
    # The failed call took the principal and store fences before it raised;
    # both must be free now, and the failed enrollment must have stored nothing.
    assert await _all_fence_locks_free(env, ("agent-cap-one", "agent-cap-two"))
    assert await repo.get_agent_identity(None, "agent-cap-two") is None
    # The single pooled connection serves the next call and re-takes the lock.
    await _enroll(repo, "agent-cap-three", user_id="bob", max_active=1)
    assert await _all_fence_locks_free(env, ("agent-cap-three",), user_id="bob")


class _MarkRecorder:
    """Records every call the fatal-error mark receives, then delegates."""

    def __init__(self, original: Any) -> None:
        self.original = original
        self.calls: list[Any] = []

    def __call__(self, tx: Any) -> None:
        self.calls.append(tx)
        self.original(tx)


def _errno(exc: BaseException) -> int | None:
    return exc.args[0] if exc.args and isinstance(exc.args[0], int) else None


@pytest.mark.asyncio
async def test_lock_wait_timeout_marks_fatal_and_surfaces_the_original_error(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    await env.open(init_command="SET SESSION innodb_lock_wait_timeout=1")
    repo = env.repo
    await _enroll(repo, "agent-timeout")
    recorder = _MarkRecorder(mysql_module._mark_agent_identity_savepoint_fatal)
    monkeypatch.setattr(mysql_module, "_mark_agent_identity_savepoint_fatal", recorder)

    holder = await env.side_connection()
    await holder.begin()
    async with holder.cursor() as cursor:
        await cursor.execute("SELECT agent_id FROM agent_identities WHERE agent_id = %s FOR UPDATE", ("agent-timeout",))
        await cursor.fetchall()
    try:
        with pytest.raises(Exception) as caught:
            await repo.revoke(None, "agent-timeout", revoked_at=T1)
    finally:
        await holder.rollback()
    assert _errno(caught.value) == 1205, f"the original server error must surface untouched: {caught.value!r}"
    assert len(recorder.calls) == 1
    assert isinstance(recorder.calls[0], mysql_module._MysqlTransaction)
    assert await _all_fence_locks_free(env, ("agent-timeout",))
    # The pooled connection is clean: the same revoke now succeeds.
    assert await repo.revoke(None, "agent-timeout", revoked_at=T1) is True


@pytest.mark.asyncio
async def test_deadlock_marks_fatal_and_surfaces_the_original_error(env: _Env, monkeypatch: pytest.MonkeyPatch) -> None:
    await env.open()
    repo = env.repo
    await _enroll(repo, "agent-deadlock")
    await repo.rotate(
        None,
        agent_id="agent-deadlock",
        public_key=b"\x09" * 32,
        rotated_at=T1,
        rotated_by="alice",
        possession_proof=PROOF,
        expected_key_version=1,
    )
    recorder = _MarkRecorder(mysql_module._mark_agent_identity_savepoint_fatal)
    monkeypatch.setattr(mysql_module, "_mark_agent_identity_savepoint_fatal", recorder)

    # The holder first locks the retained history row (and a batch of other
    # rows, so the server picks the lighter repository transaction as victim),
    # then reaches for the identity row the revoke has already locked.
    holder = await env.side_connection()
    await holder.begin()
    async with holder.cursor() as cursor:
        for index in range(60):
            await cursor.execute(
                "INSERT INTO agent_identity_nonces (agent_id, nonce, first_seen_at, expires_at) VALUES (%s, %s, %s, %s)",
                ("agent-deadlock", f"ballast-{index:03d}", T0, T1),
            )
        await cursor.execute(
            "UPDATE agent_identity_key_history SET label = label WHERE agent_id = %s", ("agent-deadlock",)
        )

    async def revoke() -> BaseException | None:
        try:
            await repo.revoke(None, "agent-deadlock", revoked_at=T2)
        except Exception as exc:  # noqa: BLE001 - classified by the test
            return exc
        return None

    revoke_task = asyncio.create_task(revoke())
    await asyncio.sleep(1.5)  # the revoke holds the identity row and waits on the history row
    holder_error: BaseException | None = None
    try:
        async with holder.cursor() as cursor:
            await cursor.execute("UPDATE agent_identities SET label = label WHERE agent_id = %s", ("agent-deadlock",))
    except Exception as exc:  # noqa: BLE001
        holder_error = exc
    finally:
        await holder.rollback()
    revoke_error = await asyncio.wait_for(revoke_task, timeout=30)
    assert holder_error is None, f"the holder was picked as the deadlock victim: {holder_error!r}"
    assert revoke_error is not None and _errno(revoke_error) == 1213, repr(revoke_error)
    assert len(recorder.calls) == 1
    assert await _all_fence_locks_free(env, ("agent-deadlock",))
    assert await repo.revoke(None, "agent-deadlock", revoked_at=T2) is True


@pytest.mark.asyncio
async def test_snapshot_conflict_1020_marks_fatal_on_mariadb(monkeypatch: pytest.MonkeyPatch) -> None:
    """MariaDB's snapshot isolation refuses an update of a row changed since the read (1020)."""
    dsn = _dsn_for("mariadb")
    database = await create_private_mysql_database(dsn, ENGINES["mariadb"][1])
    holder = _Env("mariadb", dsn, database)
    try:
        await holder.open()
        repo = holder.repo
        await _enroll(repo, "agent-1020")
        recorder = _MarkRecorder(mysql_module._mark_agent_identity_savepoint_fatal)
        monkeypatch.setattr(mysql_module, "_mark_agent_identity_savepoint_fatal", recorder)
        other = await holder.side_connection()
        with pytest.raises(Exception) as caught:
            async with repo._call_scope() as ops:
                await ops.fetchone("SELECT label FROM agent_identities WHERE agent_id = ?", "agent-1020")
                async with other.cursor() as cursor:
                    await cursor.execute("UPDATE agent_identities SET label = 'x' WHERE agent_id = %s", ("agent-1020",))
                await other.commit()
                await ops.execute("UPDATE agent_identities SET label = ? WHERE agent_id = ?", "y", "agent-1020")
        assert _errno(caught.value) == 1020, repr(caught.value)
        assert len(recorder.calls) == 1
        # The pooled connection serves the next call.
        assert await repo.revoke(None, "agent-1020", revoked_at=T1) is True
    finally:
        await holder.close()


# -- the caller-supplied transaction path ------------------------------------


class _Boom(Exception):
    """Raised by a test body to leave a ``transactional()`` scope abnormally."""


async def _second_session_can_enroll_promptly(env: _Env, agent_id: str, user_id: str = "alice") -> None:
    """A second pool/session enrolls the same principal well inside the 10 s fence bound."""
    pool = await _make_pool(env.dsn, env.database)
    try:
        other = ENGINES[env.engine][2](pool, SimpleNamespace())
        started = asyncio.get_running_loop().time()
        await _enroll(other.agent_identities, agent_id, user_id=user_id)
        assert asyncio.get_running_loop().time() - started < 5, "the fence was still held by another session"
    finally:
        pool.close()
        await pool.wait_closed()


@pytest.mark.asyncio
async def test_caller_transaction_releases_fences_after_commit(env: _Env) -> None:
    await env.open()
    async with env.backend.transactional() as tx:
        await _enroll(env.repo, "agent-tx-one", tx=tx)
        # Re-entrancy: a second call in the same transaction must not take a
        # lock it already holds (one release would leave a counted lock held).
        await _enroll(env.repo, "agent-tx-two", tx=tx)
    assert await _all_fence_locks_free(env, ("agent-tx-one", "agent-tx-two"))
    await _second_session_can_enroll_promptly(env, "agent-tx-three")
    assert await env.repo.get_agent_identity(None, "agent-tx-two") is not None


@pytest.mark.asyncio
async def test_caller_transaction_releases_fences_after_rollback(env: _Env) -> None:
    await env.open()
    with pytest.raises(_Boom):
        async with env.backend.transactional() as tx:
            await _enroll(env.repo, "agent-tx-rb", tx=tx)
            await env.repo.revoke(tx, "agent-tx-rb", revoked_at=T1)
            raise _Boom()
    assert await _all_fence_locks_free(env, ("agent-tx-rb",))
    assert await env.repo.get_agent_identity(None, "agent-tx-rb") is None
    await _second_session_can_enroll_promptly(env, "agent-tx-after-rb")


@pytest.mark.asyncio
async def test_caller_transaction_releases_fences_after_a_repository_error(env: _Env) -> None:
    await env.open()
    await _enroll(env.repo, "agent-tx-cap-one", max_active=1)
    with pytest.raises(AgentIdentityCapExceeded):
        async with env.backend.transactional() as tx:
            await _enroll(env.repo, "agent-tx-cap-two", tx=tx, max_active=1)
    assert await _all_fence_locks_free(env, ("agent-tx-cap-one", "agent-tx-cap-two"))
    await _second_session_can_enroll_promptly(env, "agent-tx-after-err", user_id="bob")
