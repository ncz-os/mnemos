"""Postgres KRONOS repository SQL shape, over an asyncpg-shaped fake.

There is no live Postgres server in the test environment, so these tests run
the *real* :class:`mnemos.persistence.postgres.PostgresKronosRepository`
against a fake connection that records the statements it receives and
answers them from in-memory rows. They pin the parts of the read that a
SQLite-only run cannot see: the event log is preferred, non-positive counts
are filtered in SQL before the cap, the ordering is newest-first, and the
counter fallback runs only when the event table is missing or empty.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from mnemos.persistence.postgres import PostgresKronosRepository, PostgresTransaction

pytestmark = pytest.mark.asyncio

UTC = timezone.utc


class _Record(dict):
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as exc:  # pragma: no cover - mirrors asyncpg
            raise AttributeError(name) from exc


class _FakeKronosConn:
    """Answers the two KRONOS statements; records every SQL string it saw."""

    def __init__(self, *, event_rows=None, counter_rows=None, has_event_table=True):
        # event_rows / counter_rows: dicts with memory_id, recalled_at, recall_count
        self.event_rows = list(event_rows or [])
        self.counter_rows = list(counter_rows or [])
        self.has_event_table = has_event_table
        self.statements: list[str] = []

    @staticmethod
    def _normalise(sql: str) -> str:
        return " ".join(sql.split()).lower()

    async def fetchval(self, sql: str, *args):
        self.statements.append(sql)
        if "to_regclass" in self._normalise(sql):
            return "memory_recall_log" if self.has_event_table else None
        return None

    def _apply_window(self, rows, args):
        # The production statements bind the namespace and the two window
        # bounds as parameters against the raw columns (SARGable, no function
        # wraps a column); the fake reproduces that filter so the bound
        # arithmetic matches the real query. Bounds are aware UTC.
        namespace, start, end, cap = args
        out = []
        for row in rows:
            if row.get("namespace") not in (None, namespace):
                continue
            if int(row.get("recall_count") or 0) <= 0:
                continue
            instant = row["recalled_at"]
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=UTC)
            else:
                instant = instant.astimezone(UTC)
            if not (start <= instant < end):
                continue
            out.append(row)
        out.sort(key=lambda r: r["recalled_at"], reverse=True)
        return [_Record(r) for r in out[:cap]]

    async def fetch(self, sql: str, *args):
        self.statements.append(sql)
        normalised = self._normalise(sql)
        if "from memory_recall_log" in normalised:
            return self._apply_window(self.event_rows, args)
        if "from memories" in normalised:
            return self._apply_window(self.counter_rows, args)
        raise AssertionError(f"unexpected statement: {normalised[:100]!r}")


def _tx(conn: _FakeKronosConn) -> PostgresTransaction:
    return PostgresTransaction(conn, None)


async def test_event_rows_preferred_and_reported_as_events():
    base = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    conn = _FakeKronosConn(
        event_rows=[
            {"memory_id": "m1", "recalled_at": base - timedelta(hours=1), "recall_count": 1, "namespace": "ns"},
            {"memory_id": "m1", "recalled_at": base - timedelta(days=2), "recall_count": 1, "namespace": "ns"},
        ],
        counter_rows=[
            {"memory_id": "m1", "recalled_at": base - timedelta(hours=1), "recall_count": 9, "namespace": "ns"},
        ],
    )

    series = await PostgresKronosRepository().recall_series(
        _tx(conn), namespace="ns", since=base - timedelta(days=7), until=base + timedelta(seconds=1), limit=100
    )

    assert series.source == "events"
    # Two distinct days, not one collapsed counter observation.
    assert len(series.rows) == 2
    assert {row.recalled_at for row in series.rows} == {base - timedelta(hours=1), base - timedelta(days=2)}
    assert any("from memory_recall_log" in " ".join(sql.split()).lower() for sql in conn.statements)


async def test_counter_fallback_filters_zero_counts_before_cap():
    base = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    counters = [
        {"memory_id": f"z{i}", "recalled_at": base - timedelta(minutes=i), "recall_count": 0, "namespace": "ns"}
        for i in range(10)
    ]
    counters += [
        {"memory_id": f"r{i}", "recalled_at": base - timedelta(minutes=30 + i), "recall_count": 1, "namespace": "ns"}
        for i in range(3)
    ]
    conn = _FakeKronosConn(counter_rows=counters, has_event_table=False)

    series = await PostgresKronosRepository().recall_series(
        _tx(conn), namespace="ns", since=base - timedelta(days=7), until=base + timedelta(seconds=1), limit=2
    )

    assert series.source == "counters"
    assert {row.memory_id for row in series.rows} == {"r0", "r1"}
    assert series.truncated is True


async def test_counter_query_selects_and_filters_before_limit():
    base = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    conn = _FakeKronosConn(has_event_table=False, counter_rows=[])
    await PostgresKronosRepository().recall_series(
        _tx(conn), namespace="ns", since=base - timedelta(days=1), until=base + timedelta(seconds=1), limit=5
    )
    counter_sql = next(" ".join(s.split()).lower() for s in conn.statements if "from memories" in s.lower())
    # The positive-count filter is in the WHERE clause, ahead of ORDER BY and LIMIT.
    where = counter_sql.split(" where ", 1)[1]
    positive_at = where.index("coalesce(recall_count, 0) > 0")
    assert positive_at < where.index("order by")
    assert positive_at < where.index("limit")


async def test_counter_fallback_when_event_table_empty_for_window():
    """An event table that exists but holds no rows in the window falls back
    to the counters and reports source='counters'. This is the task's stated
    behaviour: the fallback is for an event table that is absent *or empty
    for the window*, so an empty read is not served as an empty event series."""
    base = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    conn = _FakeKronosConn(
        event_rows=[],  # table present, nothing inside the window
        counter_rows=[
            {"memory_id": "m1", "recalled_at": base - timedelta(hours=3), "recall_count": 2, "namespace": "ns"},
        ],
        has_event_table=True,
    )

    series = await PostgresKronosRepository().recall_series(
        _tx(conn), namespace="ns", since=base - timedelta(days=7), until=base + timedelta(seconds=1), limit=100
    )

    assert series.source == "counters"
    assert {row.memory_id for row in series.rows} == {"m1"}
    # The event read was attempted first, then the counter read served it.
    joined = " ".join(conn.statements).lower()
    assert "from memory_recall_log" in joined
    assert "from memories" in joined
