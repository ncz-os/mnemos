"""MCP KRONOS tools read the engine-neutral recall series.

``mnemos/mcp/tools/kronos.py`` no longer holds a raw pool: both tools call
:func:`mnemos.persistence.kronos_series.read_recall_series`, which reads the
``KronosRepository`` ABC on any backend that advertises ``kronos_series`` and
raises :class:`KronosBackendUnavailable` everywhere else. The contract is:

* a backend that serves the series (SQLite, Postgres, MySQL, MariaDB,
  Oracle and Db2) answers with real
  bucketed analysis over the rows it holds;
* a backend that does not serve it answers with a null-valued,
  reason-bearing error — never a
  fabricated 0-count success;
* with no backend at all (startup race / edge profile) it says so and still
  does not fabricate.

Everything here runs on a real SQLite backend; no Postgres pool is involved.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio

from mnemos.core.auth_context import UserContext
from mnemos.core.config import _reset_settings_for_tests, get_settings
from mnemos.mcp.tools import kronos as mcp_kronos
from mnemos.persistence.sqlite import SqliteBackend

pytestmark = pytest.mark.asyncio

ROOT = UserContext(user_id="root", group_ids=[], role="root", namespace="root", authenticated=True)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _sqlite_ts(value: datetime) -> str:
    """Render a UTC instant in SQLite's native storage text.

    SQLite's ``CURRENT_TIMESTAMP`` and ``isoformat(sep=' ')`` write
    ``YYYY-MM-DD HH:MM:SS`` (space-separated, no offset). This mirrors that
    so test fixtures store timestamps in the same textual form production
    writes — which is exactly what the SARGable KRONOS reads compare
    against. Fractional seconds are preserved when present.
    """
    utc = value.astimezone(timezone.utc)
    if utc.microsecond:
        return utc.strftime("%Y-%m-%d %H:%M:%S.%f")
    return utc.strftime("%Y-%m-%d %H:%M:%S")


async def _insert_memory(
    backend: SqliteBackend,
    *,
    memory_id: str,
    namespace: str,
    recalled_at: datetime,
    count: int,
) -> None:
    """Insert one memory row with a per-memory recall counter (UTC text)."""
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "INSERT INTO memories (id, content, namespace, created, updated, last_recalled_at, recall_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                memory_id,
                f"content for {memory_id}",
                namespace,
                _sqlite_ts(recalled_at),
                _sqlite_ts(recalled_at),
                _sqlite_ts(recalled_at),
                count,
            ),
        )


@pytest_asyncio.fixture
async def sqlite_backend(monkeypatch, tmp_path):
    """A real SQLite backend as the active persistence facade, no Postgres pool."""
    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", None, raising=False)

    backend = SqliteBackend(str(tmp_path / "kronos_test.db"), get_settings())
    await backend.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend, raising=False)
    yield backend
    await backend.close()
    os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
    _reset_settings_for_tests()


async def test_kronos_anomalies_runs_on_sqlite(sqlite_backend, monkeypatch):
    """A steady baseline day followed by a spike is reported as a spike."""
    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    current_day = (_now() - timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)
    for offset in range(7, 0, -1):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"mem-{offset}",
            namespace="root",
            recalled_at=current_day - timedelta(days=offset),
            count=100,
        )
    await _insert_memory(
        sqlite_backend,
        memory_id="mem-today",
        namespace="root",
        recalled_at=current_day,
        count=500,
    )

    result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)

    assert result["success"] is True, result
    assert result["namespace"] == "root"
    assert result["count"] == 1, result
    assert result["anomalies"][0]["memory_id"] == "mem-today"
    assert result["anomalies"][0]["anomaly_type"] == "spike"
    assert result["truncated"] is False


async def test_kronos_anomalies_is_namespace_scoped(sqlite_backend, monkeypatch):
    """Rows in another namespace never leak into the answer."""
    await _insert_memory(
        sqlite_backend,
        memory_id="mem-other",
        namespace="other-ns",
        recalled_at=_now() - timedelta(hours=2),
        count=50,
    )

    result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)

    assert result["success"] is True, result
    assert result["count"] == 0, result


async def test_kronos_forecast_runs_on_sqlite(sqlite_backend, monkeypatch):
    """A week of steady hourly recalls forecasts a positive load."""
    now_hour = _now().replace(minute=0, second=0, microsecond=0)
    for hour in range(24 * 7):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"mem-{hour}",
            namespace="root",
            recalled_at=now_hour - timedelta(hours=hour),
            count=5,
        )

    result = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=ROOT)

    assert result["success"] is True, result
    assert result["forecast_window_hours"] == 12
    assert result["predicted_total_recalls"] > 0
    assert result["truncated"] is False


async def test_kronos_forecast_reads_only_the_window_the_forecast_buckets(sqlite_backend, monkeypatch):
    """The forecast tool's read is sized to the hourly window, not the baseline.

    The forecast buckets seven days and discards the rest, so reading the
    configured drift baseline (31 days by default) only spends the row cap on
    rows that are thrown away. This pins the window the tool actually hands the
    read: it must cover the hourly window and must not reach back to the
    baseline's first day.
    """
    from mnemos.persistence.kronos_series import (
        HOURLY_FORECAST_WINDOW_HOURS,
        forecast_window_days,
    )

    seen: dict[str, object] = {}
    real_read = mcp_kronos.read_recall_series

    async def _recording_read(backend, *, namespace, window=None, limit=10_000):
        seen["window"] = window
        return await real_read(backend, namespace=namespace, window=window, limit=limit)

    monkeypatch.setattr(mcp_kronos, "read_recall_series", _recording_read)

    now_hour = _now().replace(minute=0, second=0, microsecond=0)
    for hour in range(24 * 7):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"mem-{hour}",
            namespace="root",
            recalled_at=now_hour - timedelta(hours=hour),
            count=5,
        )

    result = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=ROOT)

    assert result["success"] is True, result
    window = seen["window"]
    assert window is not None, "the forecast tool must pass an explicit window to the read"

    anchor = _now()
    hourly_start = now_hour - timedelta(hours=HOURLY_FORECAST_WINDOW_HOURS - 1)
    # The whole hourly window is inside the read.
    assert window.since <= hourly_start, (window.since, hourly_start)
    # The read stops at the configured drift baseline's first day, which is
    # what the shared builder would have reached back to.
    from mnemos.core.config import get_settings
    from mnemos.persistence.kronos_series import default_recall_series_window

    baseline_window = default_recall_series_window(
        now=anchor,
        lookback_hours=get_settings().kronos.default_lookback_hours,
        drift_baseline_days=get_settings().kronos.default_baseline_days,
    )
    assert window.since > baseline_window.since, (window.since, baseline_window.since)
    assert (window.until - window.since).days == forecast_window_days(), (window.until - window.since).days


class _EnginelessBackend:
    """A backend facade with no ``kronos_series`` capability at all.

    Stands in for a backend whose repository does not implement the
    bounded read; every shipped engine serves it after the Oracle/Db2
    slice, so this is a hypothetical engine, not a current one.
    """

    @property
    def capability_details(self) -> set[str]:
        return set()


async def test_kronos_anomalies_reports_unsupported_without_the_series(monkeypatch):
    import mnemos.core.lifecycle as lifecycle

    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", _EnginelessBackend(), raising=False)
    try:
        result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is False, result
    assert "recall series" in result["error"], result
    assert "count" not in result, result


async def test_kronos_forecast_reports_unsupported_without_the_series(monkeypatch):
    import mnemos.core.lifecycle as lifecycle

    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", _EnginelessBackend(), raising=False)
    try:
        result = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is False, result
    assert "recall series" in result["error"], result
    assert "predicted_total_recalls" not in result, result


async def test_kronos_reports_unsupported_without_any_backend(monkeypatch):
    """No backend at all still reports the truth, not a fabricated answer."""
    import mnemos.core.lifecycle as lifecycle

    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", None, raising=False)
    try:
        result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is False, result
    assert "no backend" in result["error"], result


# ── the bounded read itself: window, cap, truncation ─────────────────────


async def test_recall_series_caps_rows_and_reports_truncation(sqlite_backend):
    """A read that hits the hard cap reports ``truncated=True`` and returns
    exactly ``limit`` rows — never more, never a silent partial answer."""
    from mnemos.persistence.kronos_series import read_recall_series

    now = _now()
    for index in range(5):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"cap-{index}",
            namespace="root",
            recalled_at=now - timedelta(minutes=index + 1),
            count=1,
        )

    capped = await read_recall_series(sqlite_backend, namespace="root", limit=3)

    assert capped.count == 3, capped.count
    assert capped.truncated is True
    assert capped.limit == 3

    roomy = await read_recall_series(sqlite_backend, namespace="root", limit=10)

    assert roomy.count == 5, roomy.count
    assert roomy.truncated is False


async def test_recall_series_window_is_half_open_and_mandatory(sqlite_backend):
    """Rows at ``since`` are in, rows at ``until`` are out, and an empty or
    naive window is refused rather than guessed."""
    from datetime import datetime as _dt

    from mnemos.persistence.kronos_repository import require_recall_series_window
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    base = _now().replace(minute=0, second=0, microsecond=0) - timedelta(hours=5)
    await _insert_memory(sqlite_backend, memory_id="at-since", namespace="root", recalled_at=base, count=1)
    await _insert_memory(
        sqlite_backend,
        memory_id="at-until",
        namespace="root",
        recalled_at=base + timedelta(hours=2),
        count=1,
    )
    await _insert_memory(
        sqlite_backend,
        memory_id="middle",
        namespace="root",
        recalled_at=base + timedelta(hours=1),
        count=1,
    )

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base + timedelta(hours=2)),
    )

    assert {row.memory_id for row in series.rows} == {"at-since", "middle"}

    with pytest.raises(ValueError):
        require_recall_series_window(since=base, until=base)
    # A naive boundary is an ambiguous window, refused rather than read as UTC.
    with pytest.raises(ValueError):
        require_recall_series_window(since=_dt(2026, 1, 1), until=_dt(2026, 1, 2))
    # A non-datetime boundary is a type error, not a silent coercion.
    with pytest.raises(TypeError):
        require_recall_series_window(since="2026-01-01", until=base)


async def test_the_analysis_anchor_is_the_series_read_time_not_the_wall_clock(sqlite_backend):
    """Bucketing is deterministic: the same series analysed twice, with no
    ``now`` passed, gives the same window and counts."""
    from mnemos.domain.kronos.series import detect_recall_anomaly_series
    from mnemos.persistence.kronos_series import read_recall_series

    hour = _now().replace(minute=0, second=0, microsecond=0)
    for offset in range(3):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"det-{offset}",
            namespace="root",
            recalled_at=hour - timedelta(hours=offset),
            count=10,
        )

    series = await read_recall_series(sqlite_backend, namespace="root")
    first = detect_recall_anomaly_series(series, namespace="root")
    second = detect_recall_anomaly_series(series, namespace="root")

    assert first.window_start == second.window_start
    assert first.window_end == second.window_end
    # The anchor is ``until`` less the one-second read nudge: exact, not "now".
    # The result echoes the series window verbatim; the anchor itself is
    # ``until`` less the one-second read nudge, so two runs cannot disagree.
    assert first.window_end == series.until


async def test_every_hour_of_the_forecast_window_lands_in_its_own_bucket(sqlite_backend):
    """One observation in each of the last ``HOURLY_WINDOW_HOURS`` hours fills
    every slot of the history array exactly once.

    This pins the window/array relationship instead of restating the index
    formula: a window that were one hour shorter than the array, or an index
    that skipped the newest hour, would leave a slot empty or fold 168 rows
    into fewer buckets.
    """
    from mnemos.domain.kronos.series import HOURLY_WINDOW_HOURS, forecast_recall_load_series
    from mnemos.persistence.kronos_series import read_recall_series

    hour = _now().replace(minute=0, second=0, microsecond=0)
    for offset in range(HOURLY_WINDOW_HOURS):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"slot-{offset}",
            namespace="root",
            recalled_at=hour - timedelta(hours=offset),
            count=1,
        )

    series = await read_recall_series(sqlite_backend, namespace="root", limit=HOURLY_WINDOW_HOURS * 2)
    assert series.count == HOURLY_WINDOW_HOURS, series.count
    result = forecast_recall_load_series(series, namespace="root", hours_ahead=6)

    assert series.truncated is False
    # Every observation is counted: none falls outside [start_hour, now_hour].
    assert result.observed_rows == HOURLY_WINDOW_HOURS, result.observed_rows


async def test_an_observation_in_the_newest_hour_is_not_dropped(sqlite_backend):
    """A recall recorded in the hour in progress reaches the analysis.

    The forecast fits its rate on completed hours alone, so one partial hour
    cannot produce a total on its own; what must hold is that the newest
    hour is still inside the window and counted. A window that ended before
    ``now`` would silently drop the row (``observed_rows`` 0).
    """
    hour = _now().replace(minute=0, second=0, microsecond=0)
    await _insert_memory(
        sqlite_backend,
        memory_id="newest-hour",
        namespace="root",
        # The hour boundary, never later than now: a fixed offset into the
        # hour lies in the future when the test runs inside that offset.
        recalled_at=hour,
        count=7,
    )

    from mnemos.persistence.kronos_series import read_recall_series

    series = await read_recall_series(sqlite_backend, namespace="root")
    from mnemos.domain.kronos.series import forecast_recall_load_series

    result = forecast_recall_load_series(series, namespace="root", hours_ahead=6)

    assert result.observed_rows == 1, result.observed_rows
    assert any(row.memory_id == "newest-hour" for row in series.rows)


async def test_forecast_bucketing_is_independent_of_the_wall_clock(sqlite_backend):
    """The forecast over a fixed series is identical whatever the clock says,
    because the window is anchored on the series, not ``datetime.now``."""
    from mnemos.domain.kronos.series import forecast_recall_load_series
    from mnemos.persistence.kronos_series import read_recall_series

    hour = _now().replace(minute=0, second=0, microsecond=0)
    for offset in range(48):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"fc-{offset}",
            namespace="root",
            recalled_at=hour - timedelta(hours=offset),
            count=5,
        )

    series = await read_recall_series(sqlite_backend, namespace="root")
    one = forecast_recall_load_series(series, namespace="root", hours_ahead=12)
    two = forecast_recall_load_series(series, namespace="root", hours_ahead=12)

    assert one.forecast == two.forecast
    assert one.forecast.predicted_total_recalls > 0


async def test_forecast_rate_follows_the_recall_count_not_the_bucket_shape():
    """One observation per hour carrying ``count`` recalls is the same load as
    ``count`` single-recall rows in that hour.

    The repositories return per-observation rows carrying ``recall_count``,
    not pre-aggregated buckets. If the bucketing summed rows instead of their
    counts, the two forms below would forecast differently.
    """
    from mnemos.domain.kronos.series import forecast_recall_load_series
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    until = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    def build(rows):
        return RecallSeries(
            namespace="root",
            since=until - timedelta(days=8),
            until=until,
            limit=100_000,
            truncated=False,
            source="counters",
            rows=rows,
        )

    aggregated = [RecallObservation("m", until - timedelta(hours=h + 1), 4) for h in range(48)]
    spread = [RecallObservation("m", until - timedelta(hours=h + 1), 1) for h in range(48) for _ in range(4)]

    one = forecast_recall_load_series(build(aggregated), namespace="root", hours_ahead=12)
    two = forecast_recall_load_series(build(spread), namespace="root", hours_ahead=12)

    assert one.forecast.predicted_total_recalls == pytest.approx(two.forecast.predicted_total_recalls, rel=1e-9)
    assert one.forecast.predicted_total_recalls > 0


async def test_anomaly_compares_the_last_complete_day_against_the_days_before_it():
    """The observed day is the last one that ended, and the baseline is the
    ``baseline_days`` complete days immediately preceding it — contiguous, no
    gap and no overlap — measured over that memory's own rows.

    ``steady`` is flat for a fortnight, so it is never flagged. ``spike`` is
    flat except on the last complete day, which is flagged.
    """
    from mnemos.domain.kronos.series import detect_recall_anomaly_series
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    until = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    rows = [RecallObservation("steady", until - timedelta(days=back), 100) for back in range(1, 15)]
    rows += [RecallObservation("spike", until - timedelta(days=1), 900)]
    rows += [RecallObservation("spike", until - timedelta(days=back), 100) for back in range(2, 15)]

    series = RecallSeries(
        namespace="root",
        since=until - timedelta(days=30),
        until=until,
        limit=1000,
        truncated=False,
        source="counters",
        rows=rows,
    )

    result = detect_recall_anomaly_series(series, namespace="root", lookback_hours=168)

    # The result echoes the series bounds it was read over, unchanged.
    assert result.window_start == series.since
    assert result.window_end == series.until
    assert result.truncated is False
    assert [a.memory_id for a in result.anomalies] == ["spike"]
    assert result.anomalies[0].anomaly_type == "spike"
    assert result.anomalies[0].observed_count == 900
    assert result.anomalies[0].expected_count == pytest.approx(100.0)


async def test_a_flat_baseline_yields_a_finite_score():
    """A perfectly steady baseline has zero spread. That must yield a finite,
    sign-preserving score — never a division by zero, NaN or infinity."""
    import numpy as np

    from mnemos.domain.kronos.scoring import z_score

    flat = np.full(7, 100.0)
    mean = float(np.mean(flat))
    stddev = float(np.std(flat))
    assert stddev == 0.0

    assert z_score(100, mean, stddev) == 0.0
    assert z_score(500, mean, stddev) == 400.0
    assert z_score(10, mean, stddev) == -90.0
    for observed in (0, 100, 500):
        score = z_score(observed, mean, stddev)
        assert np.isfinite(score), score

    # A vanishing (but non-zero) spread is treated as no spread, not as an
    # arbitrarily large ratio.
    assert z_score(500, mean, 1e-13) == 400.0


# ── recall events, coverage scaling, window sizing, caps and ordering ─────
#
# These exercise the repository contract directly: the primary read prefers
# the per-recall event log (``memory_recall_log``) with an explicit
# counters-only fallback, a coverage correction applies only to a truncated
# forecast, each read is sized from the detector's configured windows,
# non-positive rows never consume the cap, and SQLite comparisons preserve
# fractional seconds.


async def _insert_event(
    backend: SqliteBackend,
    *,
    memory_id: str,
    namespace: str,
    recalled_at: datetime,
    ts_text: str | None = None,
) -> None:
    """Insert one recall event row (the table is created inside each test)."""
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "INSERT INTO memory_recall_log (memory_id, namespace, recalled_at) VALUES (?, ?, ?)",
            (memory_id, namespace, ts_text if ts_text is not None else _sqlite_ts(recalled_at)),
        )


async def _drop_event_table(backend: SqliteBackend) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute("DROP TABLE IF EXISTS memory_recall_log")


async def _create_event_table(backend: SqliteBackend) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "CREATE TABLE IF NOT EXISTS memory_recall_log ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "memory_id TEXT NOT NULL,"
            "namespace TEXT NOT NULL DEFAULT 'default',"
            "recalled_at TEXT NOT NULL)"
        )


async def test_recall_series_prefers_events_over_counters(sqlite_backend):
    """The primary read returns per-recall events, not collapsed counters.

    Two memories recalled once each stay distinct observations; the result
    reports ``source='events'``.
    """
    from mnemos.persistence.kronos_series import read_recall_series

    await _create_event_table(sqlite_backend)
    base = _now() - timedelta(days=1)
    await _insert_event(sqlite_backend, memory_id="e-1", namespace="root", recalled_at=base - timedelta(hours=5))
    await _insert_event(sqlite_backend, memory_id="e-2", namespace="root", recalled_at=base - timedelta(hours=3))

    series = await read_recall_series(sqlite_backend, namespace="root")

    assert series.source == "events", series.source
    assert {row.memory_id for row in series.rows} == {"e-1", "e-2"}
    assert all(row.recall_count == 1 for row in series.rows)


async def test_recall_series_falls_back_to_counters_when_log_absent(sqlite_backend):
    """No event table: the counters fallback serves the read and says so."""
    from mnemos.persistence.kronos_series import read_recall_series

    await _insert_memory(
        sqlite_backend,
        memory_id="c-1",
        namespace="root",
        recalled_at=_now() - timedelta(hours=2),
        count=7,
    )

    series = await read_recall_series(sqlite_backend, namespace="root")

    assert series.source == "counters", series.source
    assert series.rows and series.rows[0].recall_count == 7


async def test_recall_series_falls_back_to_counters_when_log_empty_for_window(sqlite_backend):
    """An event table that holds nothing for the window still reports
    ``source='counters'`` — the fallback is explicit, never silent."""
    from mnemos.persistence.kronos_series import read_recall_series

    await _create_event_table(sqlite_backend)
    await _insert_event(
        sqlite_backend,
        memory_id="old",
        namespace="root",
        recalled_at=_now() - timedelta(days=400),
    )
    await _insert_memory(
        sqlite_backend,
        memory_id="c-2",
        namespace="root",
        recalled_at=_now() - timedelta(hours=2),
        count=3,
    )

    series = await read_recall_series(sqlite_backend, namespace="root")

    assert series.source == "counters", series.source
    assert {row.memory_id for row in series.rows} == {"c-2"}


async def test_recall_series_uses_events_when_any_exist_in_window(sqlite_backend):
    """One event inside the window makes the source 'events', even when
    counter rows also exist."""
    from mnemos.persistence.kronos_series import read_recall_series

    await _create_event_table(sqlite_backend)
    await _insert_event(
        sqlite_backend,
        memory_id="only-event",
        namespace="root",
        recalled_at=_now() - timedelta(hours=1),
    )
    await _insert_memory(
        sqlite_backend,
        memory_id="counter-only",
        namespace="root",
        recalled_at=_now() - timedelta(hours=3),
        count=9,
    )

    series = await read_recall_series(sqlite_backend, namespace="root")

    assert series.source == "events", series.source
    assert {row.memory_id for row in series.rows} == {"only-event"}


async def test_zero_count_rows_do_not_consume_the_cap(sqlite_backend):
    """The counter fallback filters non-positive counts in SQL before the
    cap is applied, so many zero rows cannot push real observations past
    the limit."""
    from mnemos.persistence.kronos_series import read_recall_series

    base = _now() - timedelta(hours=1)
    for index in range(20):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"zero-{index}",
            namespace="root",
            recalled_at=base - timedelta(minutes=index),
            count=0,
        )
    for index in range(3):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"real-{index}",
            namespace="root",
            recalled_at=base - timedelta(minutes=30 + index),
            count=1,
        )

    series = await read_recall_series(sqlite_backend, namespace="root", limit=2)

    assert series.source == "counters"
    assert {row.memory_id for row in series.rows} == {"real-0", "real-1"}, [r.memory_id for r in series.rows]
    assert series.truncated is True


async def test_event_read_orders_by_fractional_seconds(sqlite_backend):
    """Same-second events keep their order by fractional seconds; the cap
    never drops a later-fraction row in favour of an earlier one, and
    half-open bounds include the lower and exclude the upper instant."""
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    for micro, label in ((200_000, "mid"), (400_000, "late"), (100_000, "early")):
        ts = base.replace(microsecond=micro)
        await _insert_event(sqlite_backend, memory_id=f"ev-{label}", namespace="root", recalled_at=ts)

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base + timedelta(seconds=1)),
        limit=100,
    )

    assert series.source == "events"
    assert [row.memory_id for row in series.rows] == ["ev-late", "ev-mid", "ev-early"], [
        r.memory_id for r in series.rows
    ]

    # The half-open bound is exact: include base, exclude base + 1 second.
    lower = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base - timedelta(seconds=1), until=base),
        limit=100,
    )
    assert [row.memory_id for row in lower.rows] == [], lower.rows
    upper = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base + timedelta(seconds=1)),
        limit=100,
    )
    assert {row.memory_id for row in upper.rows} == {"ev-early", "ev-mid", "ev-late"}
    assert all(row.recalled_at >= base and row.recalled_at < base + timedelta(seconds=1) for row in upper.rows)


async def test_fractional_bounds_keep_rows_inside_a_sub_second_window(sqlite_backend):
    """A window narrower than a second still selects by instant.

    The bounds are fractional, and SQLite stores these columns as TEXT. A
    predicate that truncates to whole seconds would read every row in the
    second as in-window (or as out of it); the read must compare instants, so
    a row one microsecond before ``until`` is in and one a microsecond before
    ``since`` is out.
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    # Same whole second, distinct fractions straddling both bounds.
    inside_a = base.replace(microsecond=250_000)
    inside_b = base.replace(microsecond=750_000)
    before = base - timedelta(microseconds=1)
    after = base + timedelta(microseconds=1_000_000)
    for label, ts in (("a", inside_a), ("b", inside_b), ("before", before), ("after", after)):
        await _insert_event(sqlite_backend, memory_id=f"frac-{label}", namespace="root", recalled_at=ts)

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base + timedelta(seconds=1)),
        limit=100,
    )

    assert {row.memory_id for row in series.rows} == {"frac-a", "frac-b"}, [r.memory_id for r in series.rows]


async def test_capped_event_read_keeps_the_newest_instants(sqlite_backend):
    """Under a cap the read keeps the newest rows by instant, including rows
    that share a whole second and differ only by fractional seconds."""
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    # Four rows in the same second, fractions ascending.
    for micro in (100_000, 200_000, 300_000, 400_000):
        await _insert_event(
            sqlite_backend,
            memory_id=f"same-second-{micro}",
            namespace="root",
            recalled_at=base.replace(microsecond=micro),
        )
    # An older row that must lose the cap race even though it shares the second.
    await _insert_event(sqlite_backend, memory_id="oldest", namespace="root", recalled_at=base - timedelta(seconds=1))

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base - timedelta(seconds=5), until=base + timedelta(seconds=5)),
        limit=2,
    )

    assert series.truncated is True
    assert [row.memory_id for row in series.rows] == ["same-second-400000", "same-second-300000"], [
        r.memory_id for r in series.rows
    ]


async def test_tied_instants_under_a_cap_break_the_tie_stably(sqlite_backend):
    """Rows with an identical timestamp order deterministically under the cap.

    Equal instants leave the SQL ordering ambiguous unless a further key is
    given. The read orders by the row id, so the newest-written tied rows are
    the ones kept, and repeating the read yields the same rows in the same
    order.
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    for index in range(5):
        await _insert_event(sqlite_backend, memory_id=f"tie-{index}", namespace="root", recalled_at=base)

    window = RecallSeriesWindow(since=base - timedelta(hours=1), until=base + timedelta(hours=1))
    first = await read_recall_series(sqlite_backend, namespace="root", window=window, limit=3)
    second = await read_recall_series(sqlite_backend, namespace="root", window=window, limit=3)

    assert first.truncated is True
    kept = [row.memory_id for row in first.rows]
    assert kept == ["tie-4", "tie-3", "tie-2"], kept
    assert kept == [row.memory_id for row in second.rows]


async def test_fractional_window_bounds_are_exact_in_both_directions(sqlite_backend):
    """Sub-second window edges move the window, never the stored rows.

    A lower bound truncated to whole seconds would admit rows stamped
    microseconds *before* the intended start; an upper bound truncated that
    way would exclude rows stamped microseconds *before* the intended end
    that the half-open ``[since, until)`` window must include. Both bounds
    are rendered at full microsecond precision, so the read selects exactly
    the instants the window names — including a row exactly *at* a
    whole-second bound, whose bare stored text compares equal to the
    fraction-free bound (a ``'.000000'`` suffix would sort after it and
    silently drop it).
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    start = base.replace(microsecond=123_000)
    end = base.replace(second=1, microsecond=876_000)

    # Exactly at the lower bound: in.
    await _insert_event(sqlite_backend, memory_id="at-start", namespace="root", recalled_at=start)
    # One microsecond before the lower bound: out.
    await _insert_event(
        sqlite_backend,
        memory_id="before-start",
        namespace="root",
        recalled_at=start - timedelta(microseconds=1),
    )
    # One microsecond before the upper bound: in.
    await _insert_event(
        sqlite_backend,
        memory_id="just-before-end",
        namespace="root",
        recalled_at=end - timedelta(microseconds=1),
    )
    # Exactly at the upper bound: out (half-open).
    await _insert_event(sqlite_backend, memory_id="at-end", namespace="root", recalled_at=end)

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=start, until=end),
        limit=100,
    )

    assert {row.memory_id for row in series.rows} == {"at-start", "just-before-end"}, [r.memory_id for r in series.rows]

    # A whole-second window start still admits a row stamped exactly at that
    # second: the bare stored text '…:00' must compare >= the bound, which is
    # rendered fraction-free for exactly this case. A fresh second keeps the
    # window disjoint from the rows above.
    whole = (_now() - timedelta(days=2)).replace(hour=10, minute=0, second=0, microsecond=0)
    await _insert_event(sqlite_backend, memory_id="whole-second", namespace="root", recalled_at=whole)
    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=whole, until=whole + timedelta(hours=1)),
        limit=100,
    )
    assert {row.memory_id for row in series.rows} == {"whole-second"}, [r.memory_id for r in series.rows]


async def test_mixed_precision_stored_instants_order_by_their_instant(sqlite_backend):
    """Stored precision must not decide the order — the instant must.

    ``CURRENT_TIMESTAMP`` writes whole seconds; an ``isoformat``-style writer
    keeps microseconds. Raw TEXT ordering lets the *stored precision* decide
    the order of rows that describe the same instant: ``'…:01'`` sorts
    *before* ``'…:01.000000'``, so a bare-text row always loses a
    fraction-bearing row of the same instant regardless of which was written
    first — the tie-break becomes a storage artefact instead of the row id.
    The read normalises the sort text to a fixed-width UTC instant, making a
    same-instant tie a true tie broken by row id, and orders genuinely
    different instants by the instant itself.
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)

    # A true tie across stored precisions: the bare-text row is written
    # SECOND (higher id) but describes the SAME instant as the fraction row.
    # Raw TEXT would order by precision ('…:01.000000' first); the normalised
    # sort makes it a true tie and the row id decides (higher id first).
    await _insert_event(
        sqlite_backend,
        memory_id="tie-frac-first",
        namespace="root",
        recalled_at=base.replace(microsecond=0),
        ts_text=_sqlite_ts(base.replace(microsecond=0)) + ".000000",
    )
    await _insert_event(
        sqlite_backend,
        memory_id="tie-bare-second",
        namespace="root",
        recalled_at=base.replace(microsecond=0),
    )
    # Genuinely later instants in the same second, written last.
    await _insert_event(
        sqlite_backend,
        memory_id="same-second-frac-10",
        namespace="root",
        recalled_at=base.replace(microsecond=100_000),
    )
    await _insert_event(
        sqlite_backend,
        memory_id="same-second-frac-5",
        namespace="root",
        recalled_at=base.replace(microsecond=500_000),
    )

    # Order by instant descending; the two tied rows (same instant, different
    # stored precision) break by row id DESC — 'tie-bare-second' was written
    # last, so its higher id leads the tie.
    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base - timedelta(hours=1), until=base + timedelta(hours=1)),
        limit=100,
    )
    assert [row.memory_id for row in series.rows] == [
        "same-second-frac-5",
        "same-second-frac-10",
        "tie-bare-second",
        "tie-frac-first",
    ], [r.memory_id for r in series.rows]

    # Under a cap the newest instants are kept, whatever the stored precision.
    capped = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base - timedelta(hours=1), until=base + timedelta(hours=1)),
        limit=2,
    )
    assert capped.truncated is True
    assert [row.memory_id for row in capped.rows] == [
        "same-second-frac-5",
        "same-second-frac-10",
    ], [r.memory_id for r in capped.rows]


async def test_counter_fallback_orders_mixed_precision_instants(sqlite_backend):
    """The counters fallback sorts by instant, not by stored TEXT.

    ``last_recalled_at`` is written by the ``CURRENT_TIMESTAMP`` path in
    production (whole seconds), while fixtures and other writers may keep
    microseconds. Two behaviours must hold under the normalised sort: rows
    are ordered by their instants whatever precision the text carries, and
    rows describing the SAME instant tie on the row id — ``memories.id`` is
    TEXT, so that tie-break is lexicographic and precision-independent.
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    base = (_now() - timedelta(days=1)).replace(hour=10, minute=0, second=0, microsecond=0)
    # Written in ascending instant order, so ids ascend with the instants:
    # a whole-second row (id 1) at base+2s, then a fractional row (id 2) at
    # base+0.5s. The later whole-second instant must lead.
    await _insert_memory(
        sqlite_backend,
        memory_id="c-whole-later",
        namespace="root",
        recalled_at=base + timedelta(seconds=2),
        count=1,
    )
    await _insert_memory(
        sqlite_backend,
        memory_id="c-frac-earlier",
        namespace="root",
        recalled_at=base + timedelta(milliseconds=500),
        count=2,
    )

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base - timedelta(hours=1), until=base + timedelta(hours=1)),
        limit=100,
    )

    assert series.source == "counters", series.source
    assert [row.memory_id for row in series.rows] == ["c-whole-later", "c-frac-earlier"], [
        r.memory_id for r in series.rows
    ]

    # A true tie across stored precisions in the same second: the bare-text
    # row is written SECOND (higher id) but describes the SAME instant as
    # the fraction-bearing row. Raw TEXT orders by precision; the normalised
    # sort makes it a true tie and the row id decides (higher id first).
    tie_base = (_now() - timedelta(days=3)).replace(hour=10, minute=0, second=0, microsecond=0)
    async with sqlite_backend.transactional() as tx:
        await tx.conn.execute(
            "INSERT INTO memories (id, content, namespace, created, updated, last_recalled_at, recall_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                "c-tie-frac",
                "tie fraction",
                "root",
                _sqlite_ts(tie_base),
                _sqlite_ts(tie_base),
                _sqlite_ts(tie_base) + ".000000",
                1,
            ),
        )
        await tx.conn.execute(
            "INSERT INTO memories (id, content, namespace, created, updated, last_recalled_at, recall_count) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                "c-tie-bare",
                "tie bare",
                "root",
                _sqlite_ts(tie_base),
                _sqlite_ts(tie_base),
                _sqlite_ts(tie_base),
                2,
            ),
        )

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=tie_base - timedelta(hours=1), until=tie_base + timedelta(hours=1)),
        limit=100,
    )

    assert series.source == "counters", series.source
    # Same instant, different stored precision: the normalised sort makes it
    # a true tie and the row id decides. ``memories.id`` is TEXT, so the id
    # tie-break is lexicographic and precision-independent — 'c-tie-frac'
    # sorts after 'c-tie-bare' and DESC puts it first. (This pair guards the
    # COALESCE sort and the full-precision bounds; the event-log tie test
    # above is the one that actually discriminates against raw-TEXT
    # ordering, because its row id is an integer.)
    assert [row.memory_id for row in series.rows] == ["c-tie-frac", "c-tie-bare"], [r.memory_id for r in series.rows]


async def test_day_aligned_window_reads_the_whole_first_baseline_day(sqlite_backend):
    """The default window starts at a UTC midnight, so an event at 00:00 of
    the oldest day a detector needs is read, not clipped by a partial day.

    A read anchored mid-afternoon that started ``n`` whole days earlier would
    begin at that same afternoon on the first day and silently drop its
    morning; the day-aligned bound keeps the day whole.
    """
    from mnemos.persistence.kronos_series import default_recall_series_window, read_recall_series

    await _create_event_table(sqlite_backend)
    anchor = (_now() - timedelta(days=1)).replace(hour=15, minute=20, second=5, microsecond=0)
    window = default_recall_series_window(now=anchor)
    assert window.since.hour == 0 and window.since.minute == 0 and window.since.second == 0, window.since

    # The first instant of the window must be read; one microsecond earlier must not.
    await _insert_event(sqlite_backend, memory_id="at-since", namespace="root", recalled_at=window.since)
    await _insert_event(
        sqlite_backend,
        memory_id="just-before",
        namespace="root",
        recalled_at=window.since - timedelta(microseconds=1),
    )

    series = await read_recall_series(sqlite_backend, namespace="root", window=window, limit=100)

    assert [row.memory_id for row in series.rows] == ["at-since"], [r.memory_id for r in series.rows]
    # The span is a whole number of days plus the anchor's time of day.
    assert (window.until - window.since) >= timedelta(days=30), window


# ── coverage scaling applies only to truncated histories ─────────────────


async def test_complete_sparse_series_is_not_scaled_by_coverage():
    """A complete history that spans only a few hours keeps its fitted value —
    no multiplication by the missing 164 hours.

    Updated for CROSS-T35 round 3: a truncated series is no longer inflated by
    row-span coverage either. The forecast is unavailable with an explicit
    reason when truncation swallowed history the fit needs, and reporting an
    inflated total was the defect being removed.
    """
    from mnemos.domain.kronos.series import forecast_recall_load_series
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    until = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

    def build(*, truncated):
        rows = [RecallObservation("sparse", until - timedelta(hours=h + 1), 4) for h in range(24)]
        return RecallSeries(
            namespace="root",
            since=until - timedelta(days=7),
            until=until,
            limit=100_000,
            truncated=truncated,
            source="counters",
            rows=rows,
        )

    complete = forecast_recall_load_series(build(truncated=False), namespace="root", hours_ahead=12)
    truncated = forecast_recall_load_series(build(truncated=True), namespace="root", hours_ahead=12)

    assert complete.forecast.predicted_total_recalls > 0
    assert complete.truncated is False
    # The rows stop one day into the week, so the cap cut off history the fit
    # needs: unavailable, flagged, and explained instead of scaled up.
    assert truncated.truncated is True
    assert truncated.available is False
    assert truncated.reason
    assert truncated.forecast.predicted_total_recalls == 0.0


async def test_truncated_series_with_zero_coverage_reports_zero():
    """A truncated read with no usable history reports zero, not a division
    by near-zero coverage."""
    from mnemos.domain.kronos.series import forecast_recall_load_series
    from mnemos.persistence.kronos_repository import RecallSeries

    until = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    series = RecallSeries(
        namespace="root",
        since=until - timedelta(days=7),
        until=until,
        limit=10,
        truncated=True,
        source="counters",
        rows=[],
    )
    result = forecast_recall_load_series(series, namespace="root", hours_ahead=12)

    assert result.truncated is True
    assert result.forecast.predicted_total_recalls == 0.0
    # An empty truncated read reached nothing, so it is reported as
    # unavailable rather than as a confident zero-load forecast.
    assert result.available is False
    assert result.reason


# ── window sizing from the configured detector windows ────────────────────


async def test_default_series_window_covers_the_default_detector_windows():
    """The default read covers the anomaly detector's baseline-plus-one-day
    span and the drift detector's 30-day baseline plus recent day."""
    from mnemos.persistence.kronos_series import default_recall_series_window
    from mnemos.core.config import get_settings

    settings = get_settings().kronos
    window = default_recall_series_window(
        now=datetime(2026, 1, 1, tzinfo=timezone.utc),
        lookback_hours=settings.default_lookback_hours,
        drift_baseline_days=settings.default_baseline_days,
    )
    span_days = (window.until - window.since).days

    anomaly_days = int((settings.default_lookback_hours + 23) // 24) + 1
    drift_days = settings.default_baseline_days + 1
    assert span_days >= max(anomaly_days, drift_days), (span_days, anomaly_days, drift_days)


async def test_forecast_series_window_covers_only_the_hourly_window():
    """The forecast read is sized to the seven days the forecast buckets.

    :func:`forecast_recall_load_series` buckets
    ``HOURLY_FORECAST_WINDOW_HOURS`` and drops every row outside it, so a read
    sized from the configured drift baseline spends the row cap on history the
    forecast discards. A namespace heavy enough to exhaust the cap inside the
    31-day read would then report a truncated series and lose the forecast —
    for history it never used.

    The window is the same shape the shared builder gives the forecast's own
    stretch: a UTC-midnight lower bound ``forecast_window_days()`` back, and an
    upper bound carrying the read nudge so a row stamped in the current second
    is still inside.
    """
    from mnemos.persistence.kronos_series import (
        HOURLY_FORECAST_WINDOW_HOURS,
        READ_WINDOW_NUDGE,
        default_recall_series_window,
        forecast_recall_series_window,
        forecast_window_days,
    )

    now = datetime(2026, 1, 15, 12, 34, 56, 789_000, tzinfo=timezone.utc)
    window = forecast_recall_series_window(now=now)

    assert window.until == now + READ_WINDOW_NUDGE
    assert window.since == now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=forecast_window_days()
    )
    # The lower bound is a UTC midnight, so the forecast's first hour is whole.
    assert (window.since.hour, window.since.minute, window.since.second) == (0, 0, 0)
    # Everything from the lower bound to the anchor is inside the hourly
    # window the forecast buckets: 167 hours back from the anchor's hour, and
    # the read starts at or before that.
    hourly_start = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=HOURLY_FORECAST_WINDOW_HOURS - 1)
    assert window.since <= hourly_start

    # The default builder covers every detector, so it is wider — that is the
    # over-read this window exists to avoid.
    default_window = default_recall_series_window(now=now)
    assert default_window.since < window.since
    assert (default_window.until - default_window.since) > (window.until - window.since)


async def test_default_series_window_respects_custom_detector_windows():
    """Non-default detector windows size the read accordingly: a longer
    anomaly lookback or a longer drift baseline widens the span, and a
    non-positive window is refused."""
    from mnemos.persistence.kronos_series import default_recall_series_window

    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    # Every bound is a UTC midnight, so the span is a whole number of days.
    wide = default_recall_series_window(now=now, lookback_hours=24 * 14, drift_baseline_days=60)
    assert (wide.until - wide.since).days == 61, (wide.until - wide.since).days
    assert wide.since.hour == 0 and wide.since.minute == 0, wide.since

    # A short configuration still reads from a day boundary, never from a
    # non-midnight instant part-way through the first day. The seven-day
    # forecast window is the floor here: its first hour is seven midnights
    # before the anchor's day, so the read starts there.
    narrow = default_recall_series_window(now=now, lookback_hours=24, drift_baseline_days=2)
    assert (narrow.until - narrow.since).days == 7, (narrow.until - narrow.since).days
    assert narrow.since == now - timedelta(days=7)
    assert narrow.since.hour == 0 and narrow.since.minute == 0, narrow.since

    # Off midnight the anchor's own fraction of a day rides on top, but the
    # start is still a UTC midnight: the first detector day is never partial.
    midday = now.replace(hour=12, minute=37)
    partial = default_recall_series_window(now=midday, lookback_hours=24 * 14, drift_baseline_days=60)
    assert partial.since == now - timedelta(days=61)
    assert partial.since.hour == 0 and partial.since.minute == 0, partial.since

    with pytest.raises(ValueError):
        default_recall_series_window(now=now, lookback_hours=0, drift_baseline_days=30)
    with pytest.raises(ValueError):
        default_recall_series_window(now=now, lookback_hours=168, drift_baseline_days=0)


async def test_drift_reports_insufficient_coverage_for_a_short_window():
    """A drift baseline longer than the series window reports
    ``insufficient_coverage``; the default-sized window does not."""
    from mnemos.domain.kronos.series import detect_namespace_drift_series
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    until = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    rows = [RecallObservation("m", until - timedelta(days=2), 10) for _ in range(3)]

    short = RecallSeries(
        namespace="root",
        since=until - timedelta(days=7),
        until=until,
        limit=1000,
        truncated=False,
        source="counters",
        rows=rows,
    )
    wide = RecallSeries(
        namespace="root",
        since=until - timedelta(days=40),
        until=until,
        limit=1000,
        truncated=False,
        source="counters",
        rows=rows,
    )

    short_result = detect_namespace_drift_series(short, namespace="root", baseline_days=30)
    wide_result = detect_namespace_drift_series(wide, namespace="root", baseline_days=30)

    assert short_result.insufficient_coverage is True
    assert wide_result.insufficient_coverage is False


async def test_event_read_keeps_fractional_seconds_across_a_second_boundary(sqlite_backend):
    """A lower bound *inside* a second must not admit earlier events, and an
    upper bound inside a second must not drop later ones.

    Truncating the comparison text to whole seconds collapses every event in
    a second onto one key: a sub-second lower bound then includes earlier
    events and a sub-second upper bound excludes nothing, so the cap can drop
    a later event in favour of an earlier one. The comparison keeps the
    fractional part.
    """
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=9, minute=30, second=0, microsecond=0)
    for micro in (100_000, 500_000, 900_000):
        await _insert_event(
            sqlite_backend,
            memory_id=f"ev-{micro}",
            namespace="root",
            recalled_at=base.replace(microsecond=micro),
        )

    mid = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base.replace(microsecond=200_000), until=base + timedelta(seconds=1)),
        limit=100,
    )
    assert {row.memory_id for row in mid.rows} == {"ev-500000", "ev-900000"}, [r.memory_id for r in mid.rows]

    upper = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base.replace(microsecond=600_000)),
        limit=100,
    )
    assert {row.memory_id for row in upper.rows} == {"ev-100000", "ev-500000"}, [r.memory_id for r in upper.rows]


async def test_event_read_cap_keeps_same_second_later_fraction(sqlite_backend):
    """Under a cap of one, the newest event in a second is the one kept even
    though every event shares the same whole second."""
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0)
    for micro in (100_000, 700_000, 400_000):
        await _insert_event(
            sqlite_backend,
            memory_id=f"e{micro}",
            namespace="root",
            recalled_at=base.replace(microsecond=micro),
        )

    series = await read_recall_series(
        sqlite_backend,
        namespace="root",
        window=RecallSeriesWindow(since=base, until=base + timedelta(seconds=1)),
        limit=1,
    )

    assert series.source == "events"
    assert [row.memory_id for row in series.rows] == ["e700000"], [r.memory_id for r in series.rows]
    assert series.truncated is True


async def test_counter_fallback_keeps_fractional_ordering_under_the_cap(sqlite_backend):
    """The counter fallback also orders by fractional seconds, so the cap
    keeps the newest rows rather than an arbitrary same-second subset."""
    from mnemos.persistence.kronos_series import read_recall_series

    await _drop_event_table(sqlite_backend)
    base = (_now() - timedelta(hours=1)).replace(microsecond=0)
    for micro, label in ((100_000, "a"), (800_000, "b"), (450_000, "c")):
        await _insert_memory(
            sqlite_backend,
            memory_id=f"c-{label}",
            namespace="root",
            recalled_at=base.replace(microsecond=micro),
            count=1,
        )

    series = await read_recall_series(sqlite_backend, namespace="root", limit=2)

    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["c-b", "c-c"], [r.memory_id for r in series.rows]
    assert series.truncated is True


async def test_event_cap_truncates_when_the_last_page_is_full(sqlite_backend):
    """Exactly ``limit`` events with more behind them reports
    ``truncated=True``; exactly ``limit`` events with nothing behind them
    does not. The probe reads one row past the cap to tell them apart."""
    from mnemos.persistence.kronos_series import RecallSeriesWindow, read_recall_series

    await _create_event_table(sqlite_backend)
    base = (_now() - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    for index in range(3):
        await _insert_event(
            sqlite_backend,
            memory_id=f"ev-{index}",
            namespace="root",
            recalled_at=base + timedelta(minutes=index),
        )
    window = RecallSeriesWindow(since=base, until=base + timedelta(hours=1))

    exact = await read_recall_series(sqlite_backend, namespace="root", window=window, limit=3)
    assert exact.truncated is False
    assert exact.count == 3

    capped = await read_recall_series(sqlite_backend, namespace="root", window=window, limit=2)
    assert capped.truncated is True
    assert capped.count == 2
    # Newest first: the two most recent events survive the cap.
    assert [row.memory_id for row in capped.rows] == ["ev-2", "ev-1"]


async def test_drift_default_window_is_not_flagged_insufficient():
    """The window built from the configuration covers the default drift
    baseline, so the default configuration never reports missing history."""
    from mnemos.core.config import get_settings
    from mnemos.domain.kronos.series import detect_namespace_drift_series
    from mnemos.persistence.kronos_repository import RecallSeries
    from mnemos.persistence.kronos_series import default_recall_series_window

    settings = get_settings().kronos
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    window = default_recall_series_window(now=now)
    series = RecallSeries(
        namespace="root",
        since=window.since,
        until=window.until,
        limit=1000,
        truncated=False,
        source="events",
        rows=[],
    )

    result = detect_namespace_drift_series(series, namespace="root", baseline_days=settings.default_baseline_days)

    assert result.insufficient_coverage is False


async def test_drift_exact_baseline_span_is_not_flagged_insufficient():
    """A window of exactly ``baseline_days + 1`` whole days is sufficient;
    floating-point rounding of the seconds-to-days division must not flag it.
    One second short of that span is flagged instead."""
    from mnemos.domain.kronos.series import detect_namespace_drift_series
    from mnemos.persistence.kronos_repository import RecallSeries

    until = datetime(2026, 1, 8, 0, 0, tzinfo=timezone.utc)
    baseline_days = 30
    required = timedelta(days=baseline_days + 1)

    exact = RecallSeries(
        namespace="root",
        since=until - required,
        until=until,
        limit=1000,
        truncated=False,
        source="events",
        rows=[],
    )
    one_second_short = RecallSeries(
        namespace="root",
        since=until - required + timedelta(seconds=1),
        until=until,
        limit=1000,
        truncated=False,
        source="events",
        rows=[],
    )

    assert (
        detect_namespace_drift_series(exact, namespace="root", baseline_days=baseline_days).insufficient_coverage
        is False
    )
    assert (
        detect_namespace_drift_series(
            one_second_short, namespace="root", baseline_days=baseline_days
        ).insufficient_coverage
        is True
    )


async def test_drift_coverage_checks_boundaries_not_duration():
    """Misaligned windows at least as wide as the aligned one are insufficient.

    The drift comparison reads whole UTC days, so coverage is a property of
    where the bounds fall on the day grid, not how many days the window spans.
    Each insufficient window below is misaligned yet no narrower than the
    aligned window, so a duration test (any ``width >= required`` rule) passes
    it even though part of a required day is outside the read:

    * a lower bound part-way through the oldest baseline day, with the upper
      bound pulled back so the window ends up an hour WIDER than the aligned
      one — the earlier hours of that day were never read, so they count as
      quiet history;
    * an upper bound that stops 12h before the most recent complete day ends,
      with the lower bound pulled 23h earlier — the recalls after the bound
      are absent rather than zero.

    The extensions stay inside a single day on purpose: the analysis anchor
    moves with ``until``, so a whole-day shift would slide the detector's own
    day grid along with the bounds instead of misaligning them.

    The aligned window, and the default read window, are sufficient.
    """
    from mnemos.domain.kronos.series import detect_namespace_drift_series
    from mnemos.domain.kronos.timeutil import floor_day, floor_span_start
    from mnemos.persistence.kronos_repository import RecallSeries
    from mnemos.persistence.kronos_series import READ_WINDOW_NUDGE

    anchor = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
    baseline_days = 30
    need_start = floor_span_start(anchor, baseline_days + 1)
    need_end = floor_day(anchor)

    def _series(since: datetime, until: datetime) -> RecallSeries:
        return RecallSeries(
            namespace="root",
            since=since,
            until=until,
            limit=1000,
            truncated=False,
            source="events",
            rows=[],
        )

    aligned = _series(need_start, anchor + READ_WINDOW_NUDGE)
    # Mid-day lower bound, extended 23h back: the read starts 12h into the
    # oldest baseline day it was meant to cover, so that day's earlier hours
    # count as quiet history — yet the window is a full hour WIDER than the
    # aligned one (both bounds move back, the upper by 22h), so a duration
    # test (any ``width >= required`` rule) passes it. The extensions stay
    # inside a single day on purpose: the analysis anchor moves with
    # ``until``, so a whole-day shift would slide the detector's own day grid
    # along with the bounds instead of misaligning them.
    mid_day_start = _series(
        need_start - timedelta(hours=23),
        anchor + READ_WINDOW_NUDGE - timedelta(hours=22),
    )
    # Upper bound stops 12h before the most recent complete day ends: the
    # recalls after the bound are absent rather than zero. The lower bound is
    # pulled 23h earlier so this window is also misaligned against the
    # day grid its own anchor implies — the read still starts part-way
    # through the first baseline day it needs.
    short_end = _series(
        need_start - timedelta(hours=23),
        need_end - timedelta(hours=12),
    )

    assert detect_namespace_drift_series(aligned, namespace="root", baseline_days=baseline_days).insufficient_coverage is False
    assert (
        detect_namespace_drift_series(mid_day_start, namespace="root", baseline_days=baseline_days).insufficient_coverage
        is True
    )
    assert (
        detect_namespace_drift_series(short_end, namespace="root", baseline_days=baseline_days).insufficient_coverage
        is True
    )

    # Duration is NOT what separates the three: the mid-day window is WIDER
    # than the aligned one (an hour wider, here), so a test that only checked
    # ``width >= required`` would have passed it too.
    aligned_width = (aligned.until - aligned.since).total_seconds()
    assert (mid_day_start.until - mid_day_start.since).total_seconds() > aligned_width
    widths = {(s.until - s.since).total_seconds() for s in (aligned, mid_day_start, short_end)}
    assert len(widths) == 3, widths


async def test_drift_coverage_is_reported_for_a_truncated_read():
    """A capped read reports coverage it may not have.

    The truncation note travels with the coverage flag: a read cut off at the
    row cap kept only its newest rows, so the oldest baseline days may be
    missing entirely — and missing history reads as quiet history. The flag is
    therefore set for any truncated read whose retained rows do not reach the
    first baseline day, including one that kept nothing at all.
    """
    from mnemos.domain.kronos.series import detect_namespace_drift_series
    from mnemos.domain.kronos.timeutil import floor_span_start
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    anchor = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
    need_start = floor_span_start(anchor, 31)

    def _capped(*, oldest_retained: datetime | None) -> RecallSeries:
        rows = [] if oldest_retained is None else [RecallObservation("m", oldest_retained, 5)]
        return RecallSeries(
            namespace="root",
            since=need_start,
            until=anchor + timedelta(seconds=1),
            limit=1,
            truncated=True,
            source="events",
            rows=rows,
        )

    for uncovered, label in (
        (_capped(oldest_retained=need_start + timedelta(days=3)), "cap dropped the oldest days"),
        (_capped(oldest_retained=None), "cap kept no rows"),
    ):
        result = detect_namespace_drift_series(uncovered, namespace="root", baseline_days=30)
        assert result.truncated is True, label
        assert result.insufficient_coverage is True, label

    # An uncapped read over the same aligned window is not flagged: the cap,
    # not the window, is what makes the baseline partial here.
    whole = RecallSeries(
        namespace="root",
        since=need_start,
        until=anchor + timedelta(seconds=1),
        limit=1000,
        truncated=False,
        source="events",
        rows=[RecallObservation("m", anchor, 5)],
    )
    assert detect_namespace_drift_series(whole, namespace="root", baseline_days=30).insufficient_coverage is False
