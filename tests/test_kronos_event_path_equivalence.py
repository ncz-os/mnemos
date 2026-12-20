"""Equivalence of the recall-series analysis with the previous event SQL path.

Before the recall series moved behind the persistence ABC, the Postgres KRONOS
anomaly path read per-recall events from ``memory_recall_log`` and bucketed them
in SQL::

    SELECT memory_id,
           date_trunc('day', recalled_at AT TIME ZONE 'UTC') AS bucket_day,
           COUNT(*)::int AS recall_count
      FROM memory_recall_log
     WHERE namespace = $1
       AND recalled_at >= NOW() - ($2::int * INTERVAL '1 hour')
     GROUP BY memory_id, bucket_day

The round-1 repository read only the ``memories`` counters, which collapsed a
memory's recalls from different days into one bucket and changed the analysis.
The series now reads the same per-recall events; these tests reimplement the
previous SQL bucketing in Python over a shared fixture and assert the analysis
over the event series produces the identical daily counts and anomaly outcome.

No database is involved: the fixture is a list of recall events, and both the
reference bucketing and the series analysis consume it.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pytest

from mnemos.domain.kronos.series import detect_recall_anomaly_series
from mnemos.domain.kronos.timeutil import floor_day
from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

UTC = timezone.utc

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)


def _reference_daily_counts(events, *, lookback_hours: int) -> dict[tuple[str, date], int]:
    """Reproduce the previous SQL: group events by (memory, UTC day), COUNT(*)."""
    horizon = NOW - timedelta(hours=lookback_hours)
    counts: dict[tuple[str, date], int] = defaultdict(int)
    for memory_id, recalled_at in events:
        if recalled_at >= horizon:
            counts[(memory_id, floor_day(recalled_at).date())] += 1
    return dict(counts)


def _reference_anomalies(events, *, lookback_hours: int, sensitivity: float):
    """Reproduce the previous detector over the SQL daily counts."""
    counts = _reference_daily_counts(events, lookback_hours=lookback_hours)
    by_memory: dict[str, dict[date, int]] = defaultdict(lambda: defaultdict(int))
    for (memory_id, day), count in counts.items():
        by_memory[memory_id][day] += count

    current_day = (NOW.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)).date()
    baseline_days = max(1, int(np.ceil(lookback_hours / 24.0)))
    baseline_range = [current_day - timedelta(days=o) for o in range(baseline_days, 0, -1)]

    out = {}
    for memory_id, buckets in by_memory.items():
        baseline = np.asarray([buckets.get(day, 0) for day in baseline_range], dtype=float)
        mean = float(np.mean(baseline))
        stddev = float(np.std(baseline))
        observed = int(buckets.get(current_day, 0))
        upper = mean + sensitivity * stddev
        lower = mean - sensitivity * stddev
        if observed > upper:
            out[memory_id] = ("spike", observed, mean)
        elif lower > 0 and observed < lower:
            out[memory_id] = ("drop", observed, mean)
    return out


def _event_series(events, *, since: datetime, until: datetime) -> RecallSeries:
    """One observation per event, exactly as the event read returns them."""
    return RecallSeries(
        namespace="root",
        since=since,
        until=until,
        limit=1_000_000,
        truncated=False,
        source="events",
        rows=[
            RecallObservation(memory_id=memory_id, recalled_at=recalled_at, recall_count=1)
            for memory_id, recalled_at in events
            if since <= recalled_at < until
        ],
    )


def _mixed_fixture() -> list[tuple[str, datetime]]:
    """A memory recalled on several days, plus steady and sparse memories.

    ``multi`` is the key case: recalled three times on one day and twice on
    another. The counter path would have collapsed it to a single row at its
    most recent recall with a lifetime count of 5; the event path keeps the
    per-day shape the previous SQL produced.
    """
    events: list[tuple[str, datetime]] = []
    day = NOW.replace(hour=0, minute=0, second=0, microsecond=0)
    # multi: 3 recalls two days ago, 2 recalls yesterday.
    for hour in (8, 12, 20):
        events.append(("multi", day - timedelta(days=2) + timedelta(hours=hour)))
    for hour in (9, 15):
        events.append(("multi", day - timedelta(days=1) + timedelta(hours=hour)))
    # steady: one recall a day across the baseline.
    for offset in range(7, 0, -1):
        events.append(("steady", day - timedelta(days=offset) + timedelta(hours=10)))
    events.append(("steady", day - timedelta(days=1) + timedelta(hours=11)))
    # spike: quiet baseline, then a burst yesterday.
    for hour in (1, 2, 3, 4, 5, 6, 7, 8):
        events.append(("spike", day - timedelta(days=1) + timedelta(hours=hour)))
    for offset in range(7, 1, -1):
        events.append(("spike", day - timedelta(days=offset) + timedelta(hours=12)))
    return events


@pytest.mark.parametrize("lookback_hours", [168, 24 * 10])
def test_series_daily_counts_match_previous_sql_buckets(lookback_hours):
    """Per-memory, per-day counts from the event series equal the previous
    SQL's ``GROUP BY memory_id, date_trunc('day')`` counts — including a
    memory recalled on several days, which the counter path collapsed."""
    events = _mixed_fixture()
    # Build the series over exactly the horizon the reference applies, so
    # both sides bucket the identical event set with no post-filtering:
    # the reference keeps events with ``recalled_at >= horizon`` and the
    # series keeps rows with ``since <= recalled_at < until``.
    horizon = NOW - timedelta(hours=lookback_hours)
    series = _event_series(
        events,
        since=horizon,
        until=NOW + timedelta(seconds=1),
    )

    series_counts: dict[tuple[str, date], int] = defaultdict(int)
    for row in series.rows:
        series_counts[(row.memory_id, floor_day(row.recalled_at).date())] += row.recall_count

    reference_counts = _reference_daily_counts(events, lookback_hours=lookback_hours)

    assert dict(series_counts) == reference_counts
    # The multi-day memory keeps distinct per-day buckets (3 and 2), not 5 in one.
    assert series_counts.get(("multi", (NOW - timedelta(days=2)).date())) == 3
    assert series_counts.get(("multi", (NOW - timedelta(days=1)).date())) == 2


def test_series_anomalies_match_previous_path():
    """The anomaly pass over the event series reports the same spikes and
    drops, with the same observed and expected counts, as the previous
    SQL-bucketed detector on the same events."""
    events = _mixed_fixture()
    series = _event_series(
        events,
        since=NOW - timedelta(days=7),
        until=NOW + timedelta(seconds=1),
    )

    result = detect_recall_anomaly_series(series, namespace="root", lookback_hours=168, now=NOW)
    got = {a.memory_id: (a.anomaly_type, a.observed_count, a.expected_count) for a in result.anomalies}
    expected = _reference_anomalies(events, lookback_hours=168, sensitivity=2.5)

    assert set(got) == set(expected)
    for memory_id, (kind, observed, mean) in expected.items():
        assert got[memory_id][0] == kind
        assert got[memory_id][1] == observed
        assert got[memory_id][2] == pytest.approx(mean)

    # Sanity: the fixture actually exercises a spike, and the multi-day memory
    # is visible with its per-day shape rather than collapsed.
    assert "spike" in got and got["spike"][0] == "spike"


def test_counter_only_series_would_collapse_the_multi_day_memory():
    """The regression the round-1 counter read introduced: a single row per
    memory at its last recall with its lifetime count hides the per-day
    buckets the event path preserves. This pins why the event read matters."""
    events = _mixed_fixture()
    counters = _event_series(events, since=NOW - timedelta(days=7), until=NOW + timedelta(seconds=1))

    # Build the counter shape: one row per memory at its newest recall, count
    # equal to the lifetime total inside the window.
    latest: dict[str, datetime] = {}
    total: dict[str, int] = defaultdict(int)
    for row in counters.rows:
        latest[row.memory_id] = max(latest.get(row.memory_id, row.recalled_at), row.recalled_at)
        total[row.memory_id] += row.recall_count

    counter_series = RecallSeries(
        namespace="root",
        since=NOW - timedelta(days=7),
        until=NOW + timedelta(seconds=1),
        limit=100,
        truncated=False,
        source="counters",
        rows=[RecallObservation(memory_id=m, recalled_at=latest[m], recall_count=total[m]) for m in sorted(latest)],
    )

    event_counts = detect_recall_anomaly_series(counters, namespace="root", lookback_hours=168, now=NOW)
    counter_counts = detect_recall_anomaly_series(counter_series, namespace="root", lookback_hours=168, now=NOW)

    # The counter shape loses the multi-day bucket structure, so the two
    # analyses disagree — which is exactly the semantic regression being fixed.
    event_observed = {a.memory_id: a.observed_count for a in event_counts.anomalies}
    counter_observed = {a.memory_id: a.observed_count for a in counter_counts.anomalies}
    assert event_observed != counter_observed
