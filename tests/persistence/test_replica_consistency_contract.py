"""Contract suite for ``ReplicaConsistencyRepository`` (replica read barriers).

Covers every engine MNEMOS ships — ``sqlite``, ``postgres``, ``mysql``,
``mariadb``, ``oracle`` and ``db2`` — through two layers:

* live arms run only when the matching ``MNEMOS_TEST_<ENGINE>_DSN`` variable
  points at a database, otherwise they skip naming the variable;
* fake arms run everywhere with no server: recording transaction stubs for
  the Postgres barrier (``WAIT FOR LSN`` on 19+, ``pg_last_wal_replay_lsn``
  poll before, no-op on a ``None`` LSN) and no-op checks for the other five
  engines.
"""

from __future__ import annotations

import os
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import (
    ReplicaConsistencyError,
    ReplicaConsistencyRepository,
    UnsupportedReplicaConsistencyRepository,
)

_DSN_ENV = {
    "sqlite": (),
    "postgres": ("MNEMOS_TEST_POSTGRES_DSN",),
    "mysql": ("MNEMOS_TEST_MYSQL_DSN",),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN",),
    "oracle": ("MNEMOS_TEST_ORACLE_DSN", "ORACLE_DSN"),
    "db2": ("MNEMOS_TEST_DB2_DSN",),
}


def _dsn_for(engine: str) -> str | None:
    for var in _DSN_ENV.get(engine, ()):
        value = os.environ.get(var)
        if value:
            return value
    return None


def _backend_params() -> list[str]:
    return ["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"]


@pytest_asyncio.fixture(params=_backend_params())
async def consistency_case(request: Any, tmp_path: Any, monkeypatch: Any) -> Any:
    """Yield ``(engine, backend, repo)`` for one backend arm, or skip by name."""
    engine = request.param
    if engine == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        backend = SqliteBackend(
            str(tmp_path / f"replica-consistency-{uuid4().hex[:8]}.sqlite3"),
            SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
        )
        await backend.open()
        try:
            yield (engine, backend, backend.replica_consistency)
        finally:
            await backend.close()
        return
    dsn = _dsn_for(engine)
    if not dsn:
        names = ", ".join(_DSN_ENV[engine])
        pytest.skip(f"{engine}: set {names} to a live database to run this arm")
    if engine == "db2":
        try:
            import ibm_db  # noqa: F401
        except Exception:
            pytest.skip("db2: ibm_db driver unavailable on this host/arch")
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle
    from tests.persistence._embedding_dim import no_embedder, selection_extra_env

    monkeypatch.setattr(config, "_settings", None, raising=False)
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    for key, value in (selection_extra_env(engine, dsn) or {}).items():
        monkeypatch.setenv(key, value)
    with no_embedder():
        _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    try:
        yield (engine, backend, backend.replica_consistency)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_none_lsn_is_a_noop_on_every_engine(consistency_case: Any) -> None:
    """Opt-in, off by default: a missing LSN waits for nothing."""
    _, backend, repo = consistency_case
    assert isinstance(repo, ReplicaConsistencyRepository)
    async with backend.transactional() as tx:
        assert await repo.wait_for_commit(tx, None) is True


@pytest.mark.asyncio
async def test_non_postgres_commit_lsn_is_none_and_wait_returns_at_once(
    consistency_case: Any,
) -> None:
    """Engines without a commit position report None and never block."""
    engine, backend, repo = consistency_case
    if engine == "postgres":
        pytest.skip("postgres has a real barrier; the no-op shape is covered below")
    async with backend.transactional() as tx:
        assert await repo.commit_lsn(tx) is None
        assert await repo.wait_for_commit(tx, "0/16B3748", timeout_ms=50) is True


class _FakeConn:
    """Minimal asyncpg-shaped stub recording the statements it serves."""

    def __init__(
        self,
        version_num: int | None = None,
        replay_lsn: str | None = "0/16B3748",
        fail_statements: tuple[str, ...] = (),
        in_recovery: bool = True,
    ) -> None:
        self.version_num = version_num
        self.replay_lsn = replay_lsn
        self.fail_statements = fail_statements
        self.in_recovery = in_recovery
        self.executed: list[str] = []
        self.fetched: list[str] = []
        self.savepoints = 0

    def transaction(self) -> Any:
        """Savepoint scope: ``async with conn.transaction():``."""
        from contextlib import asynccontextmanager

        conn = self

        @asynccontextmanager
        async def _scope() -> Any:
            conn.savepoints += 1
            try:
                yield conn
            except BaseException:
                raise

        return _scope()

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.fetched.append(sql)
        for fail in self.fail_statements:
            if fail in sql:
                raise RuntimeError(f"boom: {fail}")
        lowered = sql.lower()
        if "server_version_num" in lowered:
            if self.version_num is None:
                raise RuntimeError("no version")
            return self.version_num
        if "pg_is_in_recovery" in lowered:
            return self.in_recovery
        if "pg_current_wal_lsn" in lowered:
            return "0/16B3748"
        if "pg_wal_lsn_diff" in lowered:
            if self.replay_lsn is None:
                return None  # primary: pg_last_wal_replay_lsn() is NULL
            target = str(args[0]) if args else "0/0"
            return _lsn_diff(target, self.replay_lsn)
        raise AssertionError(f"unexpected fetchval: {sql!r}")

    async def execute(self, sql: str, *args: Any) -> str:
        self.executed.append(sql)
        for fail in self.fail_statements:
            if fail in sql:
                raise RuntimeError(f"boom: {fail}")
        return "WAIT 0"


def _lsn_diff(target: str, replayed: str) -> int:
    """Signed ``target - replayed`` over ``X/Y`` hex pairs."""

    def _parse(lsn: str) -> int:
        high, _, low = lsn.partition("/")
        return (int(high, 16) << 32) + int(low, 16)

    return _parse(target) - _parse(replayed)


class _FakeTx:
    def __init__(self, conn: _FakeConn) -> None:
        self.conn = conn


def _postgres_repo() -> Any:
    from mnemos.persistence.postgres import PostgresReplicaConsistencyRepository

    return PostgresReplicaConsistencyRepository()


def _postgres_tx(conn: _FakeConn) -> Any:
    """Wrap the stub conn in a real PostgresTransaction without a server."""
    from mnemos.persistence.postgres import PostgresTransaction

    tx = PostgresTransaction.__new__(PostgresTransaction)
    tx._conn = conn  # noqa: SLF001
    return tx


@pytest.mark.asyncio
async def test_postgres_wait_for_none_lsn_skips_sql() -> None:
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000)
    assert await repo.wait_for_commit(_postgres_tx(conn), None) is True
    assert conn.executed == [] and conn.fetched == []


@pytest.mark.asyncio
async def test_postgres_uses_wait_for_lsn_on_19() -> None:
    """On 19+ the barrier is one ``WAIT FOR LSN`` with a bound, NO_THROW."""
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000)
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=250) is True
    assert len(conn.executed) == 1
    statement = conn.executed[0]
    assert statement.startswith("WAIT FOR LSN '0/16B3748'")
    assert "NO_THROW" in statement
    assert "TIMEOUT" in statement


@pytest.mark.asyncio
async def test_postgres_wait_timeout_is_false_not_raise() -> None:
    """NO_THROW timeout: WAIT succeeds but replay never catches up -> False.

    Simulates the real PG19 NO_THROW shape — the statement returns
    normally with status ``WAIT 0`` and the confirm read still shows the
    target ahead of the replay position.
    """
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000, replay_lsn="0/1000000")
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=60) is False


@pytest.mark.asyncio
async def test_postgres_wait_error_is_false_not_raise() -> None:
    """A server-side WAIT FOR LSN error (under a savepoint) reads as False."""
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000, fail_statements=("WAIT FOR LSN",))
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=50) is False


@pytest.mark.asyncio
async def test_postgres_wait_confirms_replay_before_true() -> None:
    """19+ still answers True once the NO_THROW wait actually replayed."""
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000, replay_lsn="0/16B3748")
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=250) is True
    assert len(conn.executed) == 1
    assert any("pg_wal_lsn_diff" in sql for sql in conn.fetched)
    # Every probe runs in a savepoint so the caller's tx stays usable.
    assert conn.savepoints >= 3


@pytest.mark.asyncio
async def test_postgres_polls_replay_lsn_before_19() -> None:
    """On 16-18 there is no ``WAIT FOR LSN``; the poll compares replay LSNs."""
    repo = _postgres_repo()
    conn = _FakeConn(version_num=180000, replay_lsn="0/16B3748")
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3740", timeout_ms=500) is True
    assert conn.executed == []
    assert any("pg_last_wal_replay_lsn" in sql for sql in conn.fetched)


@pytest.mark.asyncio
async def test_postgres_poll_times_out_false() -> None:
    repo = _postgres_repo()
    conn = _FakeConn(version_num=170000, replay_lsn="0/1000000")
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=60) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_ms", [None, 5000])
async def test_postgres_poll_on_primary_is_true_at_once(
    monkeypatch: Any,
    timeout_ms: int | None,
) -> None:
    """A primary has no replay gap; bounded and unbounded polls both exit at once."""
    import mnemos.persistence.postgres as pg_module

    repo = _postgres_repo()
    sleeps = [0]

    async def _counting_sleep(_s: float) -> None:
        sleeps[0] += 1

    monkeypatch.setattr(pg_module.asyncio, "sleep", _counting_sleep)
    conn = _FakeConn(version_num=170000, replay_lsn=None, in_recovery=False)
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=timeout_ms) is True
    assert sleeps[0] == 0
    assert any("pg_is_in_recovery" in sql for sql in conn.fetched)


@pytest.mark.asyncio
async def test_postgres_wait_on_primary_is_true_at_once(monkeypatch: Any) -> None:
    """19+ primary: NO_THROW returns, and the primary confirmation is immediate."""
    import mnemos.persistence.postgres as pg_module

    repo = _postgres_repo()
    sleeps = [0]

    async def _counting_sleep(_s: float) -> None:
        sleeps[0] += 1

    monkeypatch.setattr(pg_module.asyncio, "sleep", _counting_sleep)
    conn = _FakeConn(version_num=190000, replay_lsn=None, in_recovery=False)
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=500) is True
    assert len(conn.executed) == 1  # WAIT FOR LSN still runs (NO_THROW)
    assert sleeps[0] == 0


@pytest.mark.asyncio
async def test_postgres_probe_failure_keeps_tx_usable() -> None:
    """Probe SQL runs inside a savepoint, never on the bare tx connection."""

    class _RecordingTxConn(_FakeConn):
        async def fetchval(self, sql: str, *args: Any) -> Any:
            if "pg_current_wal_lsn" in sql.lower():
                raise RuntimeError("standby cannot read pg_current_wal_lsn")
            return await super().fetchval(sql, *args)

    repo = _postgres_repo()
    conn = _RecordingTxConn(version_num=190000)
    assert await repo.commit_lsn(_postgres_tx(conn)) is None
    assert conn.savepoints >= 1


@pytest.mark.asyncio
async def test_postgres_commit_lsn_reads_current_wal() -> None:
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000)
    assert await repo.commit_lsn(_postgres_tx(conn)) == "0/16B3748"


@pytest.mark.asyncio
async def test_live_postgres_commit_and_wait_roundtrip(consistency_case: Any) -> None:
    """Exercise the live barrier contract on a primary or standby connection.

    ``pg_current_wal_lsn()`` identifies the write position, and the barrier
    must then either confirm that position or report its bounded timeout as
    False. It must never raise, and the caller's transaction must remain usable.
    """
    engine, backend, repo = consistency_case
    if engine != "postgres":
        pytest.skip("postgres-only live arm")
    async with backend.transactional() as tx:
        lsn = await repo.commit_lsn(tx)
        assert lsn is not None and "/" in lsn
        assert await repo.wait_for_commit(tx, lsn, timeout_ms=5000) in (True, False)
        # The transaction must still be usable after the barrier probes.
        assert await repo.commit_lsn(tx) is not None


@pytest.mark.asyncio
async def test_postgres_commit_lsn_failure_is_none() -> None:
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000, fail_statements=("pg_current_wal_lsn",))
    assert await repo.commit_lsn(_postgres_tx(conn)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_ms", [None, 5000])
async def test_postgres_bad_lsn_raises_before_touching_connection(timeout_ms: int | None) -> None:
    """An unusable explicit barrier request is rejected without executing SQL."""
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000)

    with pytest.raises(ReplicaConsistencyError):
        await repo.wait_for_commit(_postgres_tx(conn), "not-an-lsn", timeout_ms=timeout_ms)

    assert conn.executed == []
    assert conn.fetched == []


@pytest.mark.asyncio
async def test_postgres_negative_timeout_raises() -> None:
    repo = _postgres_repo()
    conn = _FakeConn(version_num=190000)
    with pytest.raises(ReplicaConsistencyError):
        await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=-1)
    assert conn.executed == [] and conn.fetched == []


def test_noop_repo_is_complete() -> None:
    assert not type(UnsupportedReplicaConsistencyRepository()).__abstractmethods__


@pytest.mark.asyncio
async def test_postgres_value_error_falls_back_to_poll() -> None:
    """A ``ValueError`` from the statement builder polls, never no-ops."""
    import mnemos.persistence.postgres as pg_module

    repo = _postgres_repo()
    conn = _FakeConn(version_num=180000, replay_lsn="0/16B3748")
    real_builder = pg_module.wait_for_lsn_sql

    def _raising(lsn: str, version: int, **kwargs: Any) -> Any:
        assert real_builder(lsn, version, **kwargs) is None
        raise ValueError("no WAIT FOR LSN before 19")

    pg_module.wait_for_lsn_sql = _raising  # type: ignore[method-assign]
    try:
        assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3740", timeout_ms=500) is True
    finally:
        pg_module.wait_for_lsn_sql = real_builder  # type: ignore[method-assign]
    assert conn.executed == []
    assert any("pg_last_wal_replay_lsn" in sql for sql in conn.fetched)


@pytest.mark.asyncio
async def test_postgres_unbounded_poll_has_no_deadline(monkeypatch: Any) -> None:
    """``timeout_ms=None`` waits without a bound, even past the old 5 s cap."""
    import mnemos.persistence.postgres as pg_module

    repo = _postgres_repo()
    monkeypatch.setattr(pg_module.asyncio, "sleep", lambda _s: _fake_sleep())
    now = [1000.0]
    monkeypatch.setattr(pg_module.time, "monotonic", lambda: now[0])

    async def _fake_sleep() -> None:
        now[0] += 1.0  # each poll advances the fake clock by a second

    class _LateConn(_FakeConn):
        def __init__(self) -> None:
            super().__init__(version_num=170000, replay_lsn="0/1000000")
            self.calls = 0

        async def fetchval(self, sql: str, *args: Any) -> Any:
            if "pg_wal_lsn_diff" in sql.lower():
                self.calls += 1
                if self.calls >= 8:  # replayed only after 7+ s of polling
                    return _lsn_diff(str(args[0]), "0/16B3748")
                return _lsn_diff(str(args[0]), self.replay_lsn)
            return await super().fetchval(sql, *args)

    conn = _LateConn()
    assert await repo.wait_for_commit(_postgres_tx(conn), "0/16B3748", timeout_ms=None) is True
    assert conn.calls >= 8
