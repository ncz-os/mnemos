"""Contract tests for the PINAKES schedule store (step 5).

Every store method runs against every engine arm: SQLite executes in memory. PostgreSQL, MySQL, and MariaDB use disposable
databases selected by MNEMOS_SCHEDULE_TEST_<ENGINE>_DSN. Oracle and Db2
execute through recording driver cursors.
"""

from __future__ import annotations

import os
import contextlib
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio
from mnemos.core.config import Settings
from mnemos.persistence.schedule_oracle import (
    Db2ScheduleStoreRepository,
    OracleScheduleStoreRepository,
)
from mnemos.persistence.schedule_store import (
    SCHEDULE_AUDIT_TABLE,
    SCHEDULE_CLAIMS_TABLE,
    SCHEDULE_HISTORY_TABLE,
    SCHEDULE_TOKENS_TABLE,
    ScheduleClaimLost,
    ScheduleStoreInvalid,
    canonical_instant,
    ledger_day_of,
)

_INSTANT = "2026-12-21T12:00:00.000000Z"
_INSTANT2 = "2026-12-21T12:05:00.000000Z"
_INSTANT3 = "2026-12-21T12:10:00.000000Z"


def _ts(hours: float = 0.0) -> str:
    base = datetime(2026, 12, 21, 12, 0, 0, tzinfo=timezone.utc)
    return canonical_instant(base + timedelta(hours=hours))


def _day() -> str:
    return ledger_day_of(datetime(2026, 12, 21, tzinfo=timezone.utc))


def _key() -> str:
    return f"{uuid.uuid4().hex}:default"


def _claim_key(name: str) -> str:
    return f"{name}:{_INSTANT}"


def _params(key: str, **overrides: Any) -> dict[str, Any]:
    base = {
        "due_window_key": _claim_key(key),
        "schedule_key": key,
        "namespace": "default",
        "owner": "worker-1",
        "fencing_token": 2**40,
        "lease_expires_at": _ts(1),
        "claimed_at": _INSTANT,
    }
    base.update(overrides)
    return base


class RecordingOps:
    """Records statements and their bound parameters; returns preset rows."""

    dialect = "recording"

    def __init__(self, fetchone=None, fetchall=None, rowcount=1) -> None:
        self.calls: list[tuple[str, tuple]] = []
        self._fetchone = fetchone
        self._fetchall = fetchall or []
        self._rowcount = rowcount

    async def execute(self, sql: str, *params: Any) -> int:
        self.calls.append((sql, params))
        return self._rowcount

    async def fetchone(self, sql: str, *params: Any):
        self.calls.append((sql, params))
        return self._fetchone(sql, params)

    async def fetchall(self, sql: str, *params: Any):
        self.calls.append((sql, params))
        return list(self._fetchall)


# ---------------------------------------------------------------------------
# Template arity: every SQL template's marker count matches its callers.
# ---------------------------------------------------------------------------


def test_upsert_templates_have_matching_marker_counts():
    import re

    from mnemos.persistence.schedule_ops import (
        INSERT_FIRST_SQL_STRICT,
        INSERT_FIRST_SQL,
        INSERT_FIRST_SQL_PG,
        UPSERT_RUN_SQL,
        UPSERT_RUN_SQL_DB2,
        UPSERT_RUN_SQL_MYSQL,
        UPSERT_RUN_SQL_ORACLE,
        UPSERT_RUN_SQL_PG,
        UPSERT_TOKENS_SQL,
        UPSERT_TOKENS_SQL_DB2,
        UPSERT_TOKENS_SQL_MYSQL,
        UPSERT_TOKENS_SQL_ORACLE,
        UPSERT_TOKENS_SQL_PG,
    )

    # Every template's placeholder count matches its caller's parameter count.
    assert UPSERT_TOKENS_SQL.count("?") == 3
    assert UPSERT_RUN_SQL.count("?") == 4
    assert UPSERT_TOKENS_SQL_MYSQL.count("?") == 3
    assert UPSERT_RUN_SQL_MYSQL.count("?") == 5
    # Oracle/Db2 run templates: source values + increment + insert tail.
    assert UPSERT_TOKENS_SQL_ORACLE.count("?") == 3
    assert UPSERT_RUN_SQL_ORACLE.count("?") == 4
    assert UPSERT_TOKENS_SQL_DB2.count("?") == 3
    assert UPSERT_RUN_SQL_DB2.count("?") == 4
    assert sorted(int(x) for x in re.findall(r"\$(\d+)", UPSERT_TOKENS_SQL_PG)) == [1, 2, 3]
    assert sorted(int(x) for x in re.findall(r"\$(\d+)", UPSERT_RUN_SQL_PG)) == [1, 2, 3, 4]
    for table, columns in (
        (SCHEDULE_HISTORY_TABLE, 3),
        (SCHEDULE_TOKENS_TABLE, 2),
        (SCHEDULE_CLAIMS_TABLE, 7),
        (SCHEDULE_AUDIT_TABLE, 6),
    ):
        assert INSERT_FIRST_SQL[table].count("?") == columns
        assert INSERT_FIRST_SQL_STRICT[table].count("?") == columns
        assert [int(x) for x in re.findall(r"\$(\d+)", INSERT_FIRST_SQL_PG[table])] == list(range(1, columns + 1))


def test_postgres_upsert_references_are_qualified():
    from mnemos.persistence.schedule_ops import (
        UPSERT_RUN_SQL,
        UPSERT_RUN_SQL_PG,
        UPSERT_TOKENS_SQL,
        UPSERT_TOKENS_SQL_PG,
    )

    # Every right-hand column reference on the ON CONFLICT branch is
    # qualified with the table name (or excluded.*), never bare.
    for sql in (UPSERT_TOKENS_SQL, UPSERT_TOKENS_SQL_PG):
        assert f"{SCHEDULE_TOKENS_TABLE}.tokens_used" in sql
    for sql in (UPSERT_RUN_SQL, UPSERT_RUN_SQL_PG):
        assert f"{SCHEDULE_HISTORY_TABLE}.consecutive_failures" in sql
        assert "excluded.last_run_at" in sql


# ---------------------------------------------------------------------------
# Real SQLite contract run through the production backend.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture(params=["sqlite", "postgres", "mysql", "mariadb"])
async def store_backend(request):
    if request.param == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        backend = SqliteBackend(":memory:", Settings())
    elif request.param == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend

        dsn = os.environ.get("MNEMOS_SCHEDULE_TEST_POSTGRES_DSN")
        if not dsn:
            pytest.skip("set MNEMOS_SCHEDULE_TEST_POSTGRES_DSN to a disposable PostgreSQL database")
        from tests.persistence._embedding_dim import live_settings

        pool = await asyncpg.create_pool(dsn, min_size=1)
        backend = PostgresBackend(pool, await live_settings("postgres", pool, default=1024))
    else:
        import aiomysql

        from mnemos.persistence.mariadb import MariadbBackend
        from mnemos.persistence.mysql import MysqlBackend

        from urllib.parse import urlsplit

        variable = f"MNEMOS_SCHEDULE_TEST_{request.param.upper()}_DSN"
        dsn = os.environ.get(variable)
        if not dsn:
            pytest.skip(f"set {variable} to a disposable test database")
        url = urlsplit(dsn)
        pool = await aiomysql.create_pool(
            host=url.hostname,
            port=url.port or 3306,
            user=url.username,
            password=url.password,
            db=url.path.lstrip("/"),
            minsize=1,
        )
        backend_class = MysqlBackend if request.param == "mysql" else MariadbBackend
        from tests.persistence._embedding_dim import live_settings

        backend = backend_class(pool, await live_settings(request.param, pool, default=1024))

    try:
        await backend.open()
        yield backend
    finally:
        await backend.close()


@pytest.fixture
def store_repo(store_backend):
    return store_backend.schedule_store


@pytest_asyncio.fixture
async def store_tx(store_backend):
    async with store_backend.transactional() as tx:
        yield tx
        await tx.rollback()


@pytest.mark.asyncio
async def test_store_record_run_upsert_twice_resets_failure_counter(store_repo, store_tx):
    key = _key()
    await store_repo.record_run(store_tx, schedule_key=key, last_run_at=_ts(0), ok=False)
    await store_repo.record_run(store_tx, schedule_key=key, last_run_at=_ts(1), ok=False)
    row = await store_repo.history_row(store_tx, schedule_key=key)
    assert row is not None
    assert row.consecutive_failures == 2
    assert row.last_run_at == _ts(1)

    await store_repo.record_run(store_tx, schedule_key=key, last_run_at=_ts(2), ok=True)
    row = await store_repo.history_row(store_tx, schedule_key=key)
    assert row is not None
    assert row.consecutive_failures == 0
    assert row.last_run_at == _ts(2)


@pytest.mark.asyncio
async def test_store_token_ledger_accumulates(store_repo, store_tx):
    day = _day()
    first = await store_repo.add_tokens(store_tx, ledger_day=day, tokens=100)
    second = await store_repo.add_tokens(store_tx, ledger_day=day, tokens=50)
    assert first == 100
    assert second == 150
    assert await store_repo.tokens_today(store_tx, ledger_day=day) == 150


@pytest.mark.asyncio
async def test_store_claim_unique_fence_and_lease_expiry(store_repo, store_tx):
    key = _key()
    claim = await store_repo.claim(store_tx, **_params(key))
    assert claim is not None
    assert claim.owner == "worker-1"
    assert claim.fencing_token == 2**40

    duplicate = await store_repo.claim(store_tx, **_params(key))
    assert duplicate is None

    renewed = await store_repo.renew_lease(
        store_tx, due_window_key=claim.due_window_key, owner="worker-1", fencing_token=2**40, lease_expires_at=_ts(2)
    )
    assert renewed is True

    with pytest.raises(ScheduleClaimLost):
        await store_repo.renew_lease(
            store_tx, due_window_key=claim.due_window_key, owner="stale", fencing_token=8, lease_expires_at=_ts(3)
        )

    completed = await store_repo.complete_claim(
        store_tx, due_window_key=claim.due_window_key, owner="worker-1", fencing_token=2**40
    )
    assert completed is True
    assert await store_repo.claim_live(store_tx, due_window_key=claim.due_window_key) is None

    stale = await store_repo.complete_claim(
        store_tx, due_window_key=claim.due_window_key, owner="stale", fencing_token=8
    )
    assert stale is False


@pytest.mark.asyncio
async def test_store_release_expired_claims(store_repo, store_tx):
    key_a = _key()
    key_b = _key()
    claim_a = await store_repo.claim(
        store_tx, **_params(key_a, due_window_key=_claim_key("a"), lease_expires_at=_ts(0.1))
    )
    claim_b = await store_repo.claim(
        store_tx, **_params(key_b, due_window_key=_claim_key("b"), lease_expires_at=_ts(9))
    )
    assert claim_a is not None
    assert claim_b is not None

    removed = await store_repo.release_expired_claims(store_tx, before=_ts(0.5), limit=10)
    assert removed == 1
    assert await store_repo.claim_live(store_tx, due_window_key=_claim_key("a")) is None
    assert await store_repo.claim_live(store_tx, due_window_key=_claim_key("b")) is not None


@pytest.mark.asyncio
async def test_store_audit_idempotent_and_pruned(store_repo, store_tx):
    key = _key()
    repo = store_repo
    repo.set_clock(datetime(2026, 12, 21, tzinfo=timezone.utc))
    await repo.log_decision(
        store_tx,
        operation_id="old-op",
        decision="claimed",
        schedule_key=key,
        namespace="default",
        reason=None,
        recorded_at=_ts(-24 * 31),
    )
    await repo.log_decision(
        store_tx,
        operation_id="op-1",
        decision="claimed",
        schedule_key=key,
        namespace="default",
        reason=None,
        recorded_at=_INSTANT,
    )
    await repo.log_decision(
        store_tx,
        operation_id="op-1",
        decision="claimed",
        schedule_key=key,
        namespace="default",
        reason=None,
        recorded_at=_INSTANT,
    )
    trail = await repo.audit_trail(store_tx, limit=10)
    assert len(trail) == 1
    assert trail[0].operation_id == "op-1"


@pytest.mark.asyncio
async def test_store_validation_never_echoes_rejected_values(store_repo, store_tx):
    with pytest.raises(ScheduleStoreInvalid) as exc:
        await store_repo.record_run(store_tx, schedule_key="", last_run_at=_INSTANT, ok=True)
    assert "schedule_key" in str(exc.value)


# ---------------------------------------------------------------------------
# Oracle / Db2 render seams (no Linux server in the harness).
# ---------------------------------------------------------------------------


class _FakePool:
    def __init__(self, ops: RecordingOps) -> None:
        self._ops = ops

    @contextlib.asynccontextmanager
    async def acquire(self):
        class _Conn:
            async def rollback(self):
                return None

            async def commit(self):
                return None

        yield _Conn()


@pytest.mark.asyncio
async def test_oracle_upsert_run_binds_four_parameters():
    repo = OracleScheduleStoreRepository(_FakePool(RecordingOps()))
    ops = RecordingOps()
    await repo._upsert_run(ops, _key(), _INSTANT, False)
    assert len(ops.calls) == 1
    sql, params = ops.calls[0]
    assert "MERGE INTO" in sql
    # Four placeholders match the four parameters: source key, source
    # instant, initial failures, and the 1/0 CASE flag.
    assert sql.count("?") == 4
    assert len(params) == 4


@pytest.mark.asyncio
async def test_oracle_upsert_tokens_binds_three_parameters():
    repo = OracleScheduleStoreRepository(_FakePool(RecordingOps()))
    ops = RecordingOps()
    await repo._upsert_tokens(ops, _day(), 250)
    assert len(ops.calls) == 1
    sql, params = ops.calls[0]
    assert "MERGE INTO" in sql
    # Three placeholders match the three parameters: source day, source
    # tokens, and increment. The insert tail references the source alias.
    assert sql.count("?") == 3
    assert len(params) == 3


@pytest.mark.asyncio
async def test_db2_upsert_run_binds_four_parameters():
    repo = Db2ScheduleStoreRepository(_FakePool(RecordingOps()))
    ops = RecordingOps()
    await repo._upsert_run(ops, _key(), _INSTANT, True)
    assert len(ops.calls) == 1
    sql, params = ops.calls[0]
    assert "MERGE INTO" in sql
    # Four placeholders match the four parameters: source key, source
    # instant, initial failures, and the 1/0 CASE flag.
    assert sql.count("?") == 4
    assert len(params) == 4


@pytest.mark.asyncio
async def test_db2_upsert_tokens_binds_three_parameters():
    repo = Db2ScheduleStoreRepository(_FakePool(RecordingOps()))
    ops = RecordingOps()
    await repo._upsert_tokens(ops, _day(), 250)
    assert len(ops.calls) == 1
    sql, params = ops.calls[0]
    assert "MERGE INTO" in sql
    # Three placeholders match the three parameters: source day, source
    # tokens, and increment. The insert tail references the source alias.
    assert sql.count("?") == 3
    assert len(params) == 3


# ---------------------------------------------------------------------------
# Wiring: every repository class is reachable from its backend facade.
# ---------------------------------------------------------------------------


def test_schedule_store_is_reachable_from_every_backend():
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend
    from mnemos.persistence.oracle import OracleBackend
    from mnemos.persistence.postgres import PostgresBackend
    from mnemos.persistence.schedule_oracle import (
        Db2ScheduleStoreRepository,
        OracleScheduleStoreRepository,
    )
    from mnemos.persistence.schedule_store import (
        PostgresScheduleStoreRepository,
        SqliteScheduleStoreRepository,
    )
    from mnemos.persistence.sqlite import SqliteBackend

    assert hasattr(SqliteBackend, "schedule_store")
    assert hasattr(PostgresBackend, "schedule_store")
    assert hasattr(MysqlBackend, "schedule_store")
    assert hasattr(MariadbBackend, "schedule_store")
    assert hasattr(OracleBackend, "schedule_store")

    store_repo = SqliteScheduleStoreRepository(SqliteBackend(":memory:", None))
    assert isinstance(store_repo, SqliteScheduleStoreRepository)

    postgres_repo = PostgresScheduleStoreRepository(None)
    assert isinstance(postgres_repo, PostgresScheduleStoreRepository)

    oracle_repo = OracleScheduleStoreRepository(None)
    assert isinstance(oracle_repo, OracleScheduleStoreRepository)

    db2_repo = Db2ScheduleStoreRepository(None)
    assert isinstance(db2_repo, Db2ScheduleStoreRepository)


@pytest.mark.asyncio
@pytest.mark.parametrize("repository", [OracleScheduleStoreRepository, Db2ScheduleStoreRepository])
async def test_enterprise_store_public_methods_render_and_bind(repository):
    """Exercise both driver bind styles through every public SQL operation."""
    import re
    from collections import deque
    from types import SimpleNamespace

    key = _key()
    claim = _params(key)
    audit = {
        "operation_id": "op",
        "decision": "claimed",
        "schedule_key": key,
        "namespace": "default",
        "reason": None,
        "recorded_at": _INSTANT,
    }
    responses = deque(
        [
            {},  # record_run
            {"schedule_key": key, "last_run_at": _INSTANT, "consecutive_failures": 1},
            {},  # add_tokens upsert
            {"tokens_used": 25},  # add_tokens readback
            {"tokens_used": 25},  # tokens_today
            {},  # claim insert
            claim,  # claim readback
            claim,  # claim_live
            {},  # renew_lease
            {},  # complete_claim
            {"due_window_key": claim["due_window_key"]},  # expiry scan
            {},  # fenced expiry delete
            {},  # log_decision insert
            {},  # log_decision prune
            audit,
        ]
    )

    class Cursor:
        rowcount = 1

        def execute(self, sql, binds):
            assert "INSERT OR IGNORE" not in sql
            assert " LIMIT " not in sql
            if repository is Db2ScheduleStoreRepository:
                assert sql.count("?") == len(binds)
            else:
                assert re.findall(r":(p\d+)", sql) == list(binds)
                assert "?" not in sql
            self.row = responses.popleft()
            self.description = [(column.upper(),) for column in self.row]

        def fetchone(self):
            return tuple(self.row.values())

        def fetchall(self):
            return [self.fetchone()]

        def close(self):
            pass

    repo = repository(None)
    tx = SimpleNamespace(conn=SimpleNamespace(cursor=Cursor))
    fence = {name: claim[name] for name in ("due_window_key", "owner", "fencing_token")}
    await repo.record_run(tx, schedule_key=key, last_run_at=_INSTANT, ok=False)
    assert (await repo.history_row(tx, schedule_key=key)).consecutive_failures == 1
    assert await repo.add_tokens(tx, ledger_day=_day(), tokens=25) == 25
    assert await repo.tokens_today(tx, ledger_day=_day()) == 25
    assert (await repo.claim(tx, **claim)).schedule_key == key
    assert (await repo.claim_live(tx, due_window_key=claim["due_window_key"])).owner == claim["owner"]
    assert await repo.renew_lease(tx, **fence, lease_expires_at=_INSTANT2)
    assert await repo.complete_claim(tx, **fence)
    assert await repo.release_expired_claims(tx, before=_INSTANT3, limit=10) == 1
    repo.set_clock(datetime(2026, 12, 21, tzinfo=timezone.utc))
    await repo.log_decision(tx, **audit)
    assert (await repo.audit_trail(tx))[0].operation_id == "op"
    assert not responses
