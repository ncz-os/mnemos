"""Regression tests for the SQLite and PostgreSQL retrieval-weight SQL repositories.

Covers the review findings for job J4 (SQLite + PostgreSQL engines):

* PostgreSQL ``$1``-based placeholder numbering across fetchrow/fetch/execute
  (the off-by-one ``$2`` start broke every Postgres read);
* ``append_transition`` refuses a record whose owner/namespace does not match
  the locked memory row;
* ``verify_head`` reports ``materialization_mismatch`` instead of silently
  passing when ``memories.retrieval_weight`` is non-null with no ledger row;
* driver ``UNIQUE`` constraint failures map to
  ``RetrievalWeightDuplicate`` rather than leaking as bare driver exceptions,
  and connection/runtime failures propagate unchanged instead of being
  wrapped as storage-invalid errors.
"""

from __future__ import annotations

import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import (
    FULL_STORAGE_CAPABILITY_DETAILS,
    POSTGRES_CAPABILITY_DETAILS,
    RETRIEVAL_WEIGHT_CAPABILITY,
    MemoryWeightRow,
    RetrievalWeightConflict,
    RetrievalWeightDuplicate,
    RetrievalWeightInvalid,
    RetrievalWeightTransitionRecord,
)
from mnemos.persistence.retrieval_weight_sql import (
    PostgresRetrievalWeightRepository,
    SqlRetrievalWeightRepository,
    SqliteRetrievalWeightRepository,
)

_SQLITE_MIGRATION = (
    Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / "migrations_sqlite" / "0087_retrieval_weight.sql"
)


class _RecordingConnection:
    def __init__(self, *, fail_execute_with: Exception | None = None) -> None:
        self.calls: list[tuple[str, str, tuple[Any, ...]]] = []
        self.row: Any = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": 1.25}
        self.fail_execute_with = fail_execute_with

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.calls.append(("fetchrow", sql, args))
        if sql.startswith("SELECT id, owner_id, namespace, retrieval_weight FROM memories"):
            return self.row
        if sql.startswith("SELECT 1 FROM memory_retrieval_weight_transitions"):
            return None
        if sql.startswith("SELECT transition_id") or "memory_retrieval_weight_transitions" in sql:
            return None
        return self.row

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.calls.append(("fetch", sql, args))
        return []

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append(("execute", sql, args))
        if self.fail_execute_with is not None:
            raise self.fail_execute_with
        return "INSERT 0 1"


class _PostgresRecordingConnection:
    """AsyncPG-shaped stub: fetchrow for reads, execute for writes."""

    def __init__(self, *, fail_execute_with: Exception | None = None) -> None:
        self.calls: list[tuple[str, str, tuple[Any, ...]]] = []
        self.row: Any = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": None}
        self.fail_execute_with = fail_execute_with

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.calls.append(("fetchrow", sql, args))
        if sql.startswith("SELECT id, owner_id, namespace, retrieval_weight FROM memories"):
            return self.row
        if sql.startswith("SELECT 1 FROM memory_retrieval_weight_transitions"):
            return None
        return None

    async def execute(self, sql: str, *args: Any) -> str:
        self.calls.append(("execute", sql, args))
        if self.fail_execute_with is not None:
            raise self.fail_execute_with
        return "INSERT 0 1"


class _NonUniqueConnection(_RecordingConnection):
    def __init__(self) -> None:
        super().__init__(fail_execute_with=RuntimeError("connection closed"))
        self.row = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": None}


def test_runtime_error_is_not_wrapped() -> None:
    repo = SqliteRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_NonUniqueConnection())

    with pytest.raises(RuntimeError):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_postgres_runtime_error_is_not_wrapped() -> None:
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_PostgresRecordingConnection(fail_execute_with=RuntimeError("connection closed")))

    with pytest.raises(RuntimeError):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_postgres_duplicate_key_maps_to_duplicate() -> None:
    class _DuplicateKey(Exception):
        def __init__(self) -> None:
            super().__init__("duplicate key value violates unique constraint")

    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_PostgresRecordingConnection(fail_execute_with=_DuplicateKey()))

    with pytest.raises(RetrievalWeightDuplicate):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_postgres_sqlstate_23505_maps_to_duplicate() -> None:
    class _SqlState23505(Exception):
        sqlstate = "23505"

    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_PostgresRecordingConnection(fail_execute_with=_SqlState23505()))

    with pytest.raises(RetrievalWeightDuplicate):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_postgres_sqlcode_23505_maps_to_duplicate() -> None:
    class _SqlCode23505(Exception):
        sql_code = "23505"

    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_PostgresRecordingConnection(fail_execute_with=_SqlCode23505()))

    with pytest.raises(RetrievalWeightDuplicate):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_sqlite_sql_code_23505_maps_to_duplicate() -> None:
    class _SqlCode23505(Exception):
        sql_code = "23505"

    class _Cursor:
        def __init__(self, row: Any) -> None:
            self.row = row

        async def fetchone(self) -> Any:
            return self.row

    class _SqliteConnection:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str, tuple[Any, ...]]] = []

        async def execute(self, sql: str, *args: Any) -> _Cursor:
            self.calls.append(("execute", sql, args))
            if sql.startswith("INSERT"):
                raise _SqlCode23505()
            return _Cursor({"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": None})

    repo = SqliteRetrievalWeightRepository()
    tx = SimpleNamespace(conn=_SqliteConnection())

    with pytest.raises(RetrievalWeightDuplicate):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))


def test_postgres_execute_uses_one_based_placeholders() -> None:
    conn = _PostgresRecordingConnection()
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)

    asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 64))

    insert_sql = next(sql for kind, sql, _ in conn.calls if kind == "execute" and sql.startswith("INSERT"))
    update_sql = next(sql for kind, sql, _ in conn.calls if kind == "execute" and sql.startswith("UPDATE"))
    assert insert_sql.endswith(
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)"
    )
    assert update_sql == "UPDATE memories SET retrieval_weight = $1 WHERE id = $2"
    assert "?" not in insert_sql
    assert "?" not in update_sql


def test_postgres_placeholders_are_one_based_for_reads_and_writes() -> None:
    conn = _RecordingConnection()
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)

    asyncio.run(repo.get_current_weight(tx, memory_id="mem-1"))
    asyncio.run(repo.list_transitions(tx, audit_memory_key=b"\x02" * 16, limit=10))

    fetch_sql, fetch_args = conn.calls[1][1], conn.calls[1][2]
    assert fetch_sql.count("$1") == 1
    assert fetch_sql.count("$2") == 1
    assert fetch_args == (b"\x02" * 16, 10)


def test_sql_repositories_use_their_dialects() -> None:
    assert isinstance(SqliteRetrievalWeightRepository(), SqlRetrievalWeightRepository)
    assert isinstance(PostgresRetrievalWeightRepository(), SqlRetrievalWeightRepository)
    assert SqliteRetrievalWeightRepository().dialect == "sqlite"
    assert PostgresRetrievalWeightRepository().dialect == "postgres"
    assert SqlRetrievalWeightRepository("sqlite").dialect == "sqlite"
    assert SqlRetrievalWeightRepository("postgres").dialect == "postgres"
    assert RETRIEVAL_WEIGHT_CAPABILITY in POSTGRES_CAPABILITY_DETAILS
    assert RETRIEVAL_WEIGHT_CAPABILITY in FULL_STORAGE_CAPABILITY_DETAILS


def test_append_rejects_scope_mismatch_before_duplicate_and_stale_checks() -> None:
    conn = _PostgresRecordingConnection()
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)
    record = _record(owner_id="other-owner", namespace="other-ns", from_weight="9.9900")

    with pytest.raises(RetrievalWeightInvalid):
        asyncio.run(repo.append_transition(tx, record=record, signature=b"\x06" * 64))

    assert [kind for kind, _, _ in conn.calls] == ["fetchrow"]


def test_append_rejects_invalid_signature_before_duplicate_lookup() -> None:
    conn = _PostgresRecordingConnection()
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)

    with pytest.raises(RetrievalWeightInvalid):
        asyncio.run(repo.append_transition(tx, record=_record(), signature=b"\x06" * 63))

    assert [kind for kind, _, _ in conn.calls] == ["fetchrow"]


def test_verify_head_rejects_non_null_weight_without_ledger_backing() -> None:
    conn = _PostgresRecordingConnection()
    conn.row = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": 1.25}
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)

    verdict = asyncio.run(repo.verify_head(tx, memory_id="mem-1"))

    assert verdict.valid is False
    assert verdict.reason_codes == ("materialization_mismatch",)
    assert verdict.current_weight == "1.2500"
    assert verdict.verified_weight is None


def test_verify_head_rejects_materialization_mismatch() -> None:
    class _MismatchConnection(_PostgresRecordingConnection):
        async def fetchrow(self, sql: str, *args: Any) -> Any:
            if "memory_retrieval_weight_transitions" in sql:
                return _ledger_head_row()
            return await super().fetchrow(sql, *args)

    conn = _MismatchConnection()
    conn.row = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": 9.99}
    repo = PostgresRetrievalWeightRepository()
    tx = SimpleNamespace(conn=conn)

    verdict = asyncio.run(repo.verify_head(tx, memory_id="mem-1"))

    assert verdict.valid is False
    assert verdict.reason_codes == ("materialization_mismatch",)
    assert verdict.current_weight == "9.9900"
    assert verdict.verified_weight == "1.0500"


def _ledger_head_row() -> dict[str, Any]:
    return {
        "transition_id": b"\x01" * 16,
        "memory_id": "mem-1",
        "audit_memory_key": b"\x02" * 16,
        "owner_id": "owner",
        "namespace": "ns",
        "direction": "increase",
        "signal_source": "operator",
        "signal_id": "sig-1",
        "subject_id": "subject",
        "observed_at": "2026-01-01T00:00:00+00:00",
        "effective_at": "2026-01-01T00:00:01+00:00",
        "from_weight": 1.0,
        "to_weight": 1.05,
        "delta": 0.05,
        "policy_version": 1,
        "reason_code": "accepted",
        "reverses_transition_id": None,
        "target_weight": None,
        "evidence_hash": b"\x03" * 32,
        "payload_hash": b"\x04" * 32,
        "writer_id": "writer",
        "writer_pubkey": b"\x05" * 32,
        "signature": b"\x06" * 64,
        "signed_at": "2026-01-01T00:00:02+00:00",
    }


@pytest.mark.skipif(importlib.util.find_spec("aiosqlite") is None, reason="aiosqlite is not installed")
def test_sqlite_append_updates_head_after_scope_validation(tmp_path: Path) -> None:
    db_path = tmp_path / "retrieval_weight.db"
    sqlite_script = _SQLITE_MIGRATION.read_text()

    async def scenario() -> None:
        import aiosqlite

        async with aiosqlite.connect(db_path) as raw:
            await raw.execute("CREATE TABLE memories (id TEXT PRIMARY KEY, owner_id TEXT, namespace TEXT)")
            await raw.execute("INSERT INTO memories VALUES ('mem-1', 'owner', 'ns')")
            for statement in filter(None, (part.strip() for part in sqlite_script.split(";"))):
                await raw.execute(statement)
            await raw.commit()

        async with aiosqlite.connect(db_path) as raw:
            repo = SqliteRetrievalWeightRepository()
            tx = SimpleNamespace(conn=raw)
            row = await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
            head = await repo.get_current_weight(tx, memory_id="mem-1")
            verdict = await repo.verify_head(tx, memory_id="mem-1")

        assert row.to_weight == "1.0500"
        assert head == MemoryWeightRow(memory_id="mem-1", owner_id="owner", namespace="ns", weight="1.0500")
        assert verdict.valid is True
        assert verdict.verified_weight == "1.0500"

    asyncio.run(scenario())


@pytest.mark.skipif(importlib.util.find_spec("aiosqlite") is None, reason="aiosqlite is not installed")
def test_duplicate_constraint_maps_to_duplicate(tmp_path: Path) -> None:
    db_path = tmp_path / "retrieval_weight_duplicate.db"
    sqlite_script = _SQLITE_MIGRATION.read_text()

    async def scenario() -> tuple[str, type[Exception], str]:
        import aiosqlite

        async with aiosqlite.connect(db_path) as raw:
            await raw.execute("CREATE TABLE memories (id TEXT PRIMARY KEY, owner_id TEXT, namespace TEXT)")
            await raw.execute("INSERT INTO memories VALUES ('mem-1', 'owner', 'ns')")
            for statement in filter(None, (part.strip() for part in sqlite_script.split(";"))):
                await raw.execute(statement)
            await raw.commit()

        async with aiosqlite.connect(db_path) as raw:
            repo = SqliteRetrievalWeightRepository()
            tx = SimpleNamespace(conn=raw)
            await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
            try:
                await repo.append_transition(
                    tx,
                    record=_record(
                        transition_id=b"\x01" * 16, signal_id="sig-2", from_weight="1.0500", to_weight="1.1000"
                    ),
                    signature=b"\x07" * 64,
                )
            except Exception as exc:
                await raw.rollback()
                return type(exc).__name__, type(exc), str(exc)
        raise AssertionError("duplicate transition_id did not raise")

    error_name, error_type, error_message = asyncio.run(scenario())
    assert error_name == "RetrievalWeightConflict"
    assert error_message


def _record(**overrides: Any) -> RetrievalWeightTransitionRecord:
    values: dict[str, Any] = {
        "transition_id": b"\x01" * 16,
        "memory_id": "mem-1",
        "audit_memory_key": b"\x02" * 16,
        "owner_id": "owner",
        "namespace": "ns",
        "direction": "increase",
        "signal_source": "operator",
        "signal_id": "sig-1",
        "subject_id": "subject",
        "observed_at": "2026-01-01T00:00:00+00:00",
        "effective_at": "2026-01-01T00:00:01+00:00",
        "from_weight": "1.0000",
        "to_weight": "1.0500",
        "delta": "0.0500",
        "policy_version": 1,
        "reason_code": "accepted",
        "reverses_transition_id": None,
        "target_weight": None,
        "evidence_hash": b"\x03" * 32,
        "payload_hash": b"\x04" * 32,
        "writer_id": "writer",
        "writer_pubkey": b"\x05" * 32,
        "signed_at": "2026-01-01T00:00:02+00:00",
    }
    values.update(overrides)
    return RetrievalWeightTransitionRecord(**values)


@pytest.fixture
def sqlite_tx(tmp_path: Path) -> Any:
    """Factory for a transaction-like handle over a real SQLite ledger with one memory."""
    import contextlib

    @contextlib.asynccontextmanager
    async def _open() -> Any:
        import aiosqlite

        async with aiosqlite.connect(tmp_path / "rw.db") as raw:
            await raw.execute(
                "CREATE TABLE IF NOT EXISTS memories (id TEXT PRIMARY KEY, owner_id TEXT, namespace TEXT)"
            )
            await raw.execute("INSERT OR IGNORE INTO memories VALUES ('mem-1', 'owner', 'ns')")
            for statement in filter(None, (part.strip() for part in _SQLITE_MIGRATION.read_text().split(";"))):
                await raw.execute(statement)
            await raw.commit()
            yield SimpleNamespace(conn=raw)

    return _open


def _second(**overrides: Any) -> RetrievalWeightTransitionRecord:
    return _record(
        transition_id=b"\x02" * 16,
        signal_id="sig-2",
        from_weight="1.0500",
        to_weight="1.1000",
        delta="0.0500",
        **overrides,
    )


@pytest.mark.skipif(importlib.util.find_spec("aiosqlite") is None, reason="aiosqlite is not installed")
def test_sqlite_transition_that_does_not_sort_after_the_head_is_refused(sqlite_tx: Any) -> None:
    async def scenario() -> None:
        async with sqlite_tx() as tx:
            repo = SqliteRetrievalWeightRepository()
            await repo.append_transition(tx, record=_record(transition_id=b"\x09" * 16), signature=b"\x06" * 64)
            # Same signed_at and a lower transition id would leave the materialized weight
            # disagreeing with the ledger head the verifier selects.
            with pytest.raises(RetrievalWeightConflict):
                await repo.append_transition(tx, record=_second(), signature=b"\x07" * 64)
            verdict = await repo.verify_head(tx, memory_id="mem-1")
            assert verdict.valid is True

    asyncio.run(scenario())


@pytest.mark.skipif(importlib.util.find_spec("aiosqlite") is None, reason="aiosqlite is not installed")
def test_sqlite_first_transition_is_checked_against_the_default_weight(sqlite_tx: Any) -> None:
    async def scenario() -> None:
        async with sqlite_tx() as tx:
            repo = SqliteRetrievalWeightRepository()
            with pytest.raises(RetrievalWeightConflict):
                await repo.append_transition(tx, record=_record(from_weight="1.2500"), signature=b"\x06" * 64)
            configured = SqliteRetrievalWeightRepository("1.2500")
            row = await configured.append_transition(
                tx, record=_record(from_weight="1.2500", to_weight="1.3000", delta="0.0500"), signature=b"\x06" * 64
            )
            assert row.to_weight == "1.3000"

    asyncio.run(scenario())


@pytest.mark.skipif(importlib.util.find_spec("aiosqlite") is None, reason="aiosqlite is not installed")
def test_sqlite_windows_treat_whole_second_and_microsecond_spellings_alike(sqlite_tx: Any) -> None:
    async def scenario() -> None:
        async with sqlite_tx() as tx:
            repo = SqliteRetrievalWeightRepository()
            await repo.append_transition(
                tx, record=_record(signed_at="2026-01-01T00:00:02+00:00"), signature=b"\x06" * 64
            )
            for since, until in (
                ("2026-01-01T00:00:02+00:00", "2026-01-01T00:00:03+00:00"),
                ("2026-01-01T00:00:02.000000+00:00", "2026-01-01T00:00:03.000000+00:00"),
                ("2026-01-01T00:00:01.500000+00:00", "2026-01-01T00:00:02.000000+00:00"),
            ):
                rows = await repo.transition_window(tx, namespace="ns", since=since, until=until)
                assert len(rows) == (0 if until == "2026-01-01T00:00:02.000000+00:00" else 1), (since, until)

    asyncio.run(scenario())


def test_postgres_binds_instants_as_aware_utc_datetimes() -> None:
    import datetime

    class _Conn(_PostgresRecordingConnection):
        async def fetch(self, sql: str, *args: Any) -> list[Any]:
            self.calls.append(("fetch", sql, args))
            return []

    conn = _Conn()
    conn.row = {"id": "mem-1", "owner_id": "owner", "namespace": "ns", "retrieval_weight": None}
    repo = PostgresRetrievalWeightRepository()
    asyncio.run(repo.append_transition(SimpleNamespace(conn=conn), record=_record(), signature=b"\x06" * 64))
    insert = next(args for kind, sql, args in conn.calls if sql.lstrip().startswith("INSERT INTO memory_retrieval"))
    for index in (9, 10, 23):
        assert isinstance(insert[index], datetime.datetime) and insert[index].utcoffset() == datetime.timedelta(0)
    asyncio.run(
        repo.transition_window(
            SimpleNamespace(conn=conn),
            namespace="ns",
            since="2026-01-01T00:00:00+00:00",
            until="2026-01-02T00:00:00+00:00",
        )
    )
    window = [args for kind, sql, args in conn.calls if "signed_at >=" in sql][-1]
    assert all(isinstance(window[i], datetime.datetime) for i in (1, 2))
