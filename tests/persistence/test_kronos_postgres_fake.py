"""Fake-connection unit tests for the Postgres KRONOS recall-series repository.

These run on every engine host — no live Postgres server is involved. The
recording connection below stands in for the asyncpg connection inside a
``PostgresTransaction``: it records every statement the repository issues
and answers from canned row sets, so the test can pin the SQL shape (the
bounded window, the ``limit + 1`` cap probe, the namespace scoping) and the
two-stage source selection without a database.

The live-server equivalence arm lives in
``tests/persistence/test_kronos_postgres_contract.py`` and runs only when
``MNEMOS_TEST_POSTGRES_DSN`` names a real server.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.postgres import PostgresKronosRepository, PostgresTransaction

UTC = timezone.utc

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
SINCE = NOW - timedelta(days=8)
UNTIL = NOW


class _RecordingPgConn:
    """Records every statement; answers ``fetchval``/``fetch`` from canned rows."""

    def __init__(self, *, event_table_present: bool, event_rows: list[dict], counter_rows: list[dict]):
        self.event_table_present = event_table_present
        self.event_rows = event_rows
        self.counter_rows = counter_rows
        self.calls: list[tuple[str, tuple]] = []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.calls.append((sql, args))
        if "to_regclass" in sql:
            return "memory_recall_log" if self.event_table_present else None
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict]:
        self.calls.append((sql, args))
        if "FROM memory_recall_log" in sql:
            return list(self.event_rows)
        if "FROM memories" in sql:
            return list(self.counter_rows)
        raise AssertionError(f"unexpected statement: {sql}")


def _tx(conn: _RecordingPgConn) -> PostgresTransaction:
    return PostgresTransaction(conn, SimpleNamespace())


async def _recall_series(conn: _RecordingPgConn, **overrides: Any):
    kwargs: dict[str, Any] = {
        "namespace": "default",
        "since": SINCE,
        "until": UNTIL,
    }
    kwargs.update(overrides)
    return await PostgresKronosRepository().recall_series(_tx(conn), **kwargs)


# ── event-log primary read ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_event_rows_serve_the_series_and_report_their_source():
    """One observation per event row; ``source='events'`` names the stage."""
    conn = _RecordingPgConn(
        event_table_present=True,
        event_rows=[
            {"memory_id": "mem-a", "recalled_at": NOW - timedelta(hours=2), "recall_count": 1},
            {"memory_id": "mem-b", "recalled_at": NOW - timedelta(hours=1), "recall_count": 1},
        ],
        counter_rows=[],
    )
    series = await _recall_series(conn)

    assert series.source == "events"
    assert series.namespace == "default"
    assert series.since == SINCE
    assert series.until == UNTIL
    assert series.truncated is False
    assert [row.memory_id for row in series.rows] == ["mem-a", "mem-b"]
    assert series.total_recalls == 2
    # The counter fallback must NOT have been consulted.
    assert not any("FROM memories" in sql for sql, _ in conn.calls)


@pytest.mark.asyncio
async def test_event_read_is_namespace_scoped_and_window_bounded_with_cap_probe():
    """The primary statement binds namespace and both window bounds, and
    asks for ``limit + 1`` rows so a hit cap is detectable."""
    conn = _RecordingPgConn(event_table_present=True, event_rows=[], counter_rows=[])
    series = await _recall_series(conn, limit=5)

    event_calls = [(sql, args) for sql, args in conn.calls if "FROM memory_recall_log" in sql]
    assert len(event_calls) == 1
    sql, args = event_calls[0]
    assert "namespace = $1" in sql
    assert "recalled_at >= $2" in sql
    assert "recalled_at < $3" in sql
    assert args[0] == "default"
    assert args[1] == SINCE
    assert args[2] == UNTIL
    assert args[3] == 6  # limit + 1
    assert "ORDER BY recalled_at DESC, id DESC" in sql
    # The window column is never wrapped in a function (SARGable predicate).
    assert "date_trunc" not in sql
    assert "AT TIME ZONE" not in sql
    assert series.source == "counters"  # empty event window -> fallback


@pytest.mark.asyncio
async def test_absent_event_table_takes_the_counter_fallback():
    """``to_regclass`` reports no table: the fallback reads the counters and
    reports ``source='counters'`` — never an error, never an empty series."""
    conn = _RecordingPgConn(
        event_table_present=False,
        event_rows=[],
        counter_rows=[
            {"memory_id": "mem-a", "recalled_at": NOW - timedelta(hours=3), "recall_count": 7},
        ],
    )
    series = await _recall_series(conn)

    assert series.source == "counters"
    assert series.truncated is False
    assert [(row.memory_id, row.recall_count) for row in series.rows] == [("mem-a", 7)]
    assert series.total_recalls == 7
    # The event table was never queried.
    assert not any("FROM memory_recall_log" in sql for sql, _ in conn.calls)


@pytest.mark.asyncio
async def test_counter_read_is_bounded_and_carries_the_coalesce_instant():
    """The fallback statement binds the window and the cap, filters soft
    deletes and non-positive counts in SQL, and orders by the coalesced
    instant with the row-id tie-break."""
    conn = _RecordingPgConn(event_table_present=False, event_rows=[], counter_rows=[])
    await _recall_series(conn, limit=3)

    counter_calls = [(sql, args) for sql, args in conn.calls if "FROM memories" in sql]
    assert len(counter_calls) == 1
    sql, args = counter_calls[0]
    assert "namespace = $1" in sql
    assert "deleted_at IS NULL" in sql
    assert "COALESCE(recall_count, 0) > 0" in sql
    assert "COALESCE(last_recalled_at, created) >= $2" in sql
    assert "COALESCE(last_recalled_at, created) < $3" in sql
    assert args[3] == 4  # limit + 1
    assert "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC" in sql


@pytest.mark.asyncio
async def test_truncation_is_reported_when_the_cap_is_hit():
    """When the server returns ``limit + 1`` rows the read hit the cap: the
    series reports ``truncated=True`` and keeps exactly ``limit``
    observations (the newest ones, which is what the ORDER BY + cap probe
    guarantees on a real server)."""
    rows = [
        {"memory_id": f"mem-{idx}", "recalled_at": NOW - timedelta(hours=idx + 1), "recall_count": 1}
        for idx in range(4)
    ]
    conn = _RecordingPgConn(event_table_present=True, event_rows=rows, counter_rows=[])
    series = await _recall_series(conn, limit=3)

    assert series.truncated is True
    assert series.limit == 3
    assert len(series.rows) == 3
    assert [row.memory_id for row in series.rows] == ["mem-0", "mem-1", "mem-2"]


@pytest.mark.asyncio
async def test_non_positive_counts_never_reach_the_series():
    """A zero-count row inside the window is dropped by the defensive
    re-check even if the backend's SQL let it through."""
    conn = _RecordingPgConn(
        event_table_present=True,
        event_rows=[
            {"memory_id": "mem-a", "recalled_at": NOW - timedelta(hours=1), "recall_count": 1},
            {"memory_id": "mem-b", "recalled_at": NOW - timedelta(hours=2), "recall_count": 0},
        ],
        counter_rows=[],
    )
    series = await _recall_series(conn)

    assert [row.memory_id for row in series.rows] == ["mem-a"]


@pytest.mark.asyncio
async def test_window_validation_is_mandatory_and_half_open():
    """The repository enforces the contract's bounds: a missing/inverted
    window and a non-positive cap are rejected before any statement runs."""
    conn = _RecordingPgConn(event_table_present=True, event_rows=[], counter_rows=[])

    with pytest.raises(ValueError):
        await PostgresKronosRepository().recall_series(_tx(conn), namespace="default", since=UNTIL, until=SINCE)
    with pytest.raises(ValueError):
        await _recall_series(conn, limit=0)
    with pytest.raises(TypeError):
        await _recall_series(conn, limit="5")
    assert conn.calls == []


@pytest.mark.asyncio
async def test_naive_window_bounds_are_rejected():
    """A naive datetime is an ambiguous window: the repository rejects it
    rather than guessing a timezone."""
    conn = _RecordingPgConn(event_table_present=True, event_rows=[], counter_rows=[])
    with pytest.raises(ValueError):
        await PostgresKronosRepository().recall_series(
            _tx(conn),
            namespace="default",
            since=NOW.replace(tzinfo=None),
            until=UNTIL,
        )
    assert conn.calls == []
