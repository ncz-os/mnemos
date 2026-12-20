"""KRONOS recall-series analysis over a backend-neutral series.

The storage read lives behind
:meth:`mnemos.persistence.kronos_repository.KronosRepository.recall_series`;
this module owns the analysis entry points that consume it:

* :func:`detect_recall_anomaly_series` — per-memory daily buckets, z-scored
  against the trailing baseline window (shape of
  :class:`mnemos.domain.kronos.anomaly.RecallAnomaly`);
* :func:`forecast_recall_load_series` — EWMA forecast over hourly buckets
  (:class:`mnemos.domain.kronos.forecast.ForecastResult`);
* :func:`detect_namespace_drift_series` — recent-vs-baseline summary
  (:class:`mnemos.domain.kronos.anomaly.NamespaceDrift`).

Each function returns a small ``…SeriesResult`` wrapper carrying the
``truncated`` flag next to the existing result type, so a caller keeps the
familiar payload and still learns that the backend's row cap was hit.

Every bucket is computed in Python (:mod:`mnemos.domain.kronos.timeutil`), so
identical rows produce identical results on every engine. The bucket maths
mirrors what the Postgres recount path computes in SQL (``date_trunc('day' /
'hour', recalled_at AT TIME ZONE 'UTC')``): a series observation stands for
``recall_count`` recalls recorded at ``recalled_at``, and anomalies sum those
counts per UTC day while the forecast treats them as recall events. That is
the same reading the characterised Postgres path produces for the
per-memory counters, which is what makes the two paths comparable.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import numpy as np

from mnemos.domain.kronos.anomaly import NamespaceDrift, RecallAnomaly
from mnemos.domain.kronos.forecast import (
    _MIN_ELAPSED_HOUR_FRACTION,
    ForecastResult,
    forecast_from_hourly_history,
)
from mnemos.domain.kronos.scoring import z_score
from mnemos.domain.kronos.timeutil import coerce_utc, floor_day, floor_hour, floor_span_start
from mnemos.persistence.kronos_repository import RecallSeries
from mnemos.persistence.kronos_series import (  # noqa: E402  (import cycle: kronos_series imports this module's repository)
    HOURLY_FORECAST_WINDOW_HOURS,
    anomaly_window_days,
    drift_window_days,
    series_anchor,
)

HOURLY_WINDOW_HOURS = HOURLY_FORECAST_WINDOW_HOURS

#: The explicit reason carried by an unavailable forecast over a truncated
#: series that does not reach the start of the history window.
_TRUNCATED_SERIES_REASON = (
    "series truncated: the read was cut off at the row cap and does not reach "
    "the start of the seven-day history window, so no reliable forecast is "
    "available"
)


@dataclass(frozen=True)
class AnomalySeriesResult:
    """Outcome of an anomaly pass over one bounded series.

    ``source`` echoes which table fed the read (``'events'`` or
    ``'counters'``, see :class:`mnemos.persistence.kronos_repository.RecallSeries`).
    """

    anomalies: list[RecallAnomaly]
    truncated: bool
    observed_rows: int
    window_start: datetime
    window_end: datetime
    source: str = ""


@dataclass(frozen=True)
class ForecastSeriesResult:
    """A forecast plus the series metadata it was fitted on.

    ``source`` echoes which table fed the read. ``available`` is ``False``
    when the read window or row cap leaves the hourly history incomplete.
    In that case ``reason`` explains why and ``forecast`` holds zero placeholders.
    """

    forecast: ForecastResult
    truncated: bool
    observed_rows: int
    source: str = ""
    available: bool = True
    reason: str | None = None


@dataclass(frozen=True)
class DriftSeriesResult:
    """Recent-vs-baseline drift plus the series metadata.

    ``insufficient_coverage`` is ``True`` when the series window does not
    contain the whole interval the drift comparison reads: from the first
    baseline day's midnight to the end of the recent day. The check is on
    boundaries rather than on the window's duration, so a window that is wide
    in total but misaligned (a mid-day lower bound, or an upper bound that
    stops before the recent day is complete) is reported instead of quietly
    measuring a narrower baseline. It is always ``False`` with the default read
    window, which is sized to cover the default 30-day baseline on the same
    day grid.
    """

    drift: NamespaceDrift
    truncated: bool
    observed_rows: int
    insufficient_coverage: bool = False
    source: str = ""


def _anchor(now: datetime | None, series: RecallSeries | None = None) -> datetime:
    """The analysis clock: an explicit aware ``now``, else the series read time.

    Falling back to ``series.until - READ_WINDOW_NUDGE`` (rather than the
    wall clock) keeps the buckets deterministic: the same rows produce the
    same window no matter when the analysis runs relative to the read.
    """
    if series is not None:
        return series_anchor(series, now)
    if now is None:
        return datetime.now(timezone.utc)
    anchor = coerce_utc(now)
    if anchor is None:
        raise ValueError("now must name an instant")
    return anchor


def _observed_days(series: RecallSeries) -> dict[date, int]:
    """Sum every observation's count into its UTC calendar day."""
    days: dict[date, int] = {}
    for row in series.rows:
        day = floor_day(row.recalled_at).date()
        days[day] = days.get(day, 0) + int(row.recall_count)
    return days


def _detector_window_incomplete(
    series: RecallSeries,
    anchor: datetime,
    *,
    span_days: int,
    truncated_note: str,
) -> str | None:
    """Why the series cannot be trusted for a ``span_days``-day detector, if it cannot.

    Three ways a bounded read stops short of the days a detector needs, all of
    which would count missing history as quiet history:

    * the read window does not start on or before the first day the detector
      needs (the caller sized it from a shorter configuration, or from a bound
      part-way through that first day);
    * the read window ends before the last day the detector needs is complete,
      so that day's recalls after the bound are simply absent;
    * the read hit the row cap before reaching that first day, so the oldest
      observations the detector needs were kept only if the cap was generous.

    The two window checks are comparisons of *boundaries*, not of duration: a
    window can be wide enough in total and still miss a required day, because
    the days a detector needs are anchored on the UTC day grid while the read
    bounds are not. Returns ``None`` when the read covers the span.
    """
    need_start = floor_span_start(anchor, span_days)
    # The days the detector reads are *complete* UTC days: the newest is the
    # day before the anchor's own, so the interval runs to that day's end —
    # midnight of the anchor's day.
    need_end = floor_day(anchor)
    if series.since > need_start:
        return (
            f"series window starts at {series.since.isoformat()}, after the "
            f"{span_days}-day window the detector needs ({need_start.isoformat()}); "
            "the missing days would be read as quiet ones"
        )
    if series.until < need_end:
        return (
            f"series window ends at {series.until.isoformat()}, before the end of "
            f"the {span_days}-day window the detector needs ({need_end.isoformat()}); "
            "the most recent complete day would be read as quiet ones"
        )
    if not series.truncated:
        return None
    # The cap kept the newest rows. An empty truncated series, or one whose
    # oldest retained row is at or after the first day the detector
    # needs, cannot be trusted to hold that day's history.
    if not series.rows:
        return truncated_note
    oldest = min(row.recalled_at for row in series.rows)
    return truncated_note if oldest >= need_start else None


def detect_recall_anomaly_series(
    series: RecallSeries,
    *,
    namespace: str,
    lookback_hours: int = 168,
    sensitivity: float = 2.5,
    now: datetime | None = None,
) -> AnomalySeriesResult:
    """Daily-bucket every memory in ``series`` and flag spikes and drops.

    The current day is the last complete UTC day before ``now``'s day; the
    baseline is the ``baseline_days`` complete days before it — the same
    windowing the pool-based detector uses. A row lands in exactly one UTC
    day bucket, so day boundaries cannot differ between engines.
    """
    if lookback_hours <= 0:
        raise ValueError("lookback_hours must be positive")
    if sensitivity <= 0:
        raise ValueError("sensitivity must be positive")

    anchor = _anchor(now, series)
    end = anchor.replace(hour=0, minute=0, second=0, microsecond=0)
    current_day = (end - timedelta(days=1)).date()
    baseline_days = max(1, int(np.ceil(lookback_hours / 24.0)))
    baseline_range = [current_day - timedelta(days=offset) for offset in range(baseline_days, 0, -1)]

    by_memory: dict[str, dict[date, int]] = {}
    for row in series.rows:
        day = floor_day(row.recalled_at).date()
        per_memory = by_memory.setdefault(row.memory_id, {})
        per_memory[day] = per_memory.get(day, 0) + int(row.recall_count)

    anomalies: list[RecallAnomaly] = []
    for memory_id, buckets in by_memory.items():
        baseline_counts = np.asarray([buckets.get(day, 0) for day in baseline_range], dtype=float)
        if baseline_counts.size == 0:
            continue
        mean = float(np.mean(baseline_counts))
        stddev = float(np.std(baseline_counts))
        observed = int(buckets.get(current_day, 0))
        score = z_score(observed, mean, stddev)
        # A baseline with no spread (stddev 0, e.g. a steady 100/day) puts the
        # threshold band exactly on the constant, so any departure trips the
        # comparison below without a division -- ``z_score`` reports the raw
        # difference when variance is zero instead of dividing by it. No
        # special case is needed; a flat-zero baseline still cannot report a
        # drop because ``lower > 0`` fails.
        upper = mean + sensitivity * stddev
        lower = mean - sensitivity * stddev
        if observed > upper:
            anomalies.append(
                RecallAnomaly(
                    memory_id=memory_id,
                    namespace=namespace,
                    anomaly_type="spike",
                    z_score=score,
                    observed_count=observed,
                    expected_count=mean,
                    suggested_action="trending",
                )
            )
        elif lower > 0 and observed < lower:
            anomalies.append(
                RecallAnomaly(
                    memory_id=memory_id,
                    namespace=namespace,
                    anomaly_type="drop",
                    z_score=score,
                    observed_count=observed,
                    expected_count=mean,
                    suggested_action="eligible_for_persephone",
                )
            )

    anomalies.sort(key=lambda item: abs(item.z_score), reverse=True)
    incomplete = _detector_window_incomplete(
        series,
        anchor,
        span_days=anomaly_window_days(lookback_hours),
        truncated_note=(
            "series truncated: the read was cut off at the row cap before it "
            "reached the first day of the baseline, so the baseline is partial"
        ),
    )
    return AnomalySeriesResult(
        anomalies=anomalies,
        truncated=series.truncated or incomplete is not None,
        observed_rows=series.count,
        window_start=series.since,
        window_end=series.until,
        source=series.source,
    )


def forecast_recall_load_series(
    series: RecallSeries,
    *,
    namespace: str,
    hours_ahead: int = 24,
    now: datetime | None = None,
) -> ForecastSeriesResult:
    """EWMA forecast over hourly buckets computed in Python.

    The maths is :func:`mnemos.domain.kronos.forecast.forecast_from_hourly_history`,
    the same function the pool-based forecast fits, so the two paths cannot
    drift apart. Each observation stands for ``recall_count`` recall events.

    Coverage is never scaled. A complete series (``truncated`` false) reports
    exactly what its rows hold, however sparse; multiplying a week of sparse
    data by the inverse of its coverage read an hour of history as 168 hours.

    A truncated series is usable only when its rows reach before the start of
    the hourly window: the cap then dropped the oldest rows beyond the window,
    which the forecast does not read, so the history it needs is whole. When
    the rows stop short of the window start, the read kept only the newest
    ``limit`` observations — a fraction of the week — and no scaling of that
    partial fit is reliable. The forecast is then reported as unavailable
    (``available=False``) with zero-valued placeholders, ``truncated=True``
    and an explicit ``reason``. ``source`` echoes which table fed the read.
    """
    if hours_ahead <= 0:
        raise ValueError("hours_ahead must be positive")

    anchor = _anchor(now, series)
    now_hour = floor_hour(anchor)
    start_hour = now_hour - timedelta(hours=HOURLY_WINDOW_HOURS - 1)

    history = np.zeros(HOURLY_WINDOW_HOURS, dtype=float)
    observed = 0
    for row in series.rows:
        bucket_hour = floor_hour(row.recalled_at)
        idx = (bucket_hour - start_hour) // timedelta(hours=1)
        if not 0 <= idx < HOURLY_WINDOW_HOURS:
            continue
        history[int(idx)] += float(row.recall_count)
        observed += 1

    reason = None
    if series.since > start_hour or series.until < anchor:
        reason = "series window does not cover the required hourly history"
    elif series.truncated and not any(row.recalled_at < start_hour for row in series.rows):
        reason = _TRUNCATED_SERIES_REASON
    if reason:
        return ForecastSeriesResult(
            forecast=ForecastResult(
                namespace=namespace,
                forecast_window_hours=hours_ahead,
                predicted_total_recalls=0.0,
                predicted_p95_per_hour=0.0,
                ci_lower=0.0,
                ci_upper=0.0,
            ),
            truncated=series.truncated,
            observed_rows=observed,
            source=series.source,
            available=False,
            reason=reason,
        )

    forecast = forecast_from_hourly_history(
        history,
        namespace=namespace,
        hours_ahead=hours_ahead,
        elapsed=_elapsed_hour_fraction(anchor),
    )
    return ForecastSeriesResult(
        forecast=forecast,
        truncated=series.truncated,
        observed_rows=observed,
        source=series.source,
    )


def detect_namespace_drift_series(
    series: RecallSeries,
    *,
    namespace: str,
    baseline_days: int = 30,
    now: datetime | None = None,
) -> DriftSeriesResult:
    """Compare the last complete UTC day with the preceding ``baseline_days``.

    Reports the same :class:`NamespaceDrift` fields as the pool-based
    detector (per-recall averages are weighted by ``recall_count``, unique
    ratios count distinct memories per day). When the series window is
    shorter than the requested baseline plus the recent day, the missing
    history is silently zero and ``insufficient_coverage`` is set so a
    caller can say so.
    """
    if baseline_days <= 0:
        raise ValueError("baseline_days must be positive")

    anchor = _anchor(now, series)
    end = anchor.replace(hour=0, minute=0, second=0, microsecond=0)
    recent_day = (end - timedelta(days=1)).date()
    baseline_range = {recent_day - timedelta(days=offset) for offset in range(baseline_days, 0, -1)}

    recent_total = 0
    baseline_total = 0
    recent_memories: dict[date, set[str]] = {}
    baseline_memories: dict[date, set[str]] = {}
    for row in series.rows:
        day = floor_day(row.recalled_at).date()
        if day == recent_day:
            recent_total += int(row.recall_count)
            recent_memories.setdefault(day, set()).add(row.memory_id)
        elif day in baseline_range:
            baseline_total += int(row.recall_count)
            baseline_memories.setdefault(day, set()).add(row.memory_id)

    recent_unique = sum(len(ids) for ids in recent_memories.values())
    baseline_unique = sum(len(ids) for ids in baseline_memories.values())
    recent_ratio = recent_unique / float(max(1, recent_total))
    baseline_ratio = baseline_unique / float(max(1, baseline_total))
    # One day on each side: the average per recalled memory, not per day.
    recent_avg = recent_total / float(max(1, recent_unique))
    baseline_avg = baseline_total / float(max(1, baseline_unique))
    total = recent_total + baseline_total
    delta = 0.0 if total == 0 else (recent_total - baseline_total) / float(total)

    drift = NamespaceDrift(
        namespace=namespace,
        recent_days=1,
        baseline_days=baseline_days,
        recent_total_recalls=recent_total,
        baseline_total_recalls=baseline_total,
        total_recall_delta=delta,
        recent_unique_memory_ratio=recent_ratio,
        baseline_unique_memory_ratio=baseline_ratio,
        unique_memory_ratio_delta=recent_ratio - baseline_ratio,
        recent_average_recall_count=recent_avg,
        baseline_average_recall_count=baseline_avg,
        average_recall_count_delta=recent_avg - baseline_avg,
    )
    # Coverage is a property of the window's BOUNDARIES, not its duration. The
    # detector compares whole UTC days, so it needs every instant from
    # ``floor_span_start(anchor, required_days)`` to the end of the anchor's own
    # day; a window merely "31 days wide" can still leave the oldest baseline
    # day partly outside that interval (a mid-day ``since``, or an ``until`` at
    # midnight where the anchor steps a day back). ``_detector_window_incomplete``
    # checks both edges against the day grid; the old duration test
    # (``window_days < required_days - 0.5``) passed exactly those windows.
    incomplete = _detector_window_incomplete(
        series,
        anchor,
        span_days=drift_window_days(baseline_days),
        truncated_note=(
            "series truncated: the read was cut off at the row cap before it "
            "reached the first day of the baseline, so the baseline is partial"
        ),
    )
    return DriftSeriesResult(
        drift=drift,
        truncated=series.truncated or incomplete is not None,
        observed_rows=series.count,
        insufficient_coverage=incomplete is not None,
        source=series.source,
    )


def _elapsed_hour_fraction(anchor: datetime) -> float:
    """Fraction of the anchor's UTC hour elapsed, floored at five minutes."""
    elapsed = (anchor.minute * 60 + anchor.second + anchor.microsecond / 1_000_000) / 3600.0
    return min(1.0, max(elapsed, _MIN_ELAPSED_HOUR_FRACTION))
