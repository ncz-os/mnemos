"""User-facing KRONOS reads over the bounded recall-series repository.

Both front doors — the admin routes in :mod:`mnemos.api.routes.kronos` and the
MCP tools in :mod:`mnemos.mcp.tools.kronos` — call :func:`read_recall_series`
and hand the result to the analysis functions in
:mod:`mnemos.domain.kronos.series`. Keeping that pairing in one place means
the two surfaces cannot disagree about the window, the row cap, or which
backend serves the read.

A backend serves KRONOS through this repository when it advertises
:data:`KRONOS_SERIES_CAPABILITY` (equivalently, exposes a
``kronos_series`` repository or the ``recall_series`` facade method) —
currently SQLite, Postgres, MySQL, MariaDB, Oracle and Db2. Any other
backend raises :class:`KronosBackendUnavailable` — never a fabricated
empty series, which would read as "no recall traffic".

The read itself goes through the facade method ``backend.recall_series``
(which opens the backend's own read-only transaction and delegates to the
repository ABC). The repository contract takes a caller transaction; the
facade is the tx-free form the front doors can call.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY, capability_details_for_backend
from mnemos.persistence.kronos_repository import (
    DEFAULT_RECALL_SERIES_LIMIT,
    RecallSeries,
)


#: The upper-bound nudge :func:`default_recall_series_window` applies so a row
#: stamped in the current second lands inside the half-open window. It is the
#: one piece of the window that is bookkeeping rather than time, so the read
#: instant is ``until - READ_WINDOW_NUDGE``.
READ_WINDOW_NUDGE = timedelta(seconds=1)

#: The forecast's hourly window, in hours (seven days). The default series
#: window floors its lower bound on the same grid, so the forecast history is
#: never truncated at the read edge.
HOURLY_FORECAST_WINDOW_HOURS = 24 * 7

#: Days the drift detector needs behind the anchor: its configured baseline
#: days plus the recent complete day it compares against.
DRIFT_DEFAULT_BASELINE_DAYS = 30


class KronosBackendUnavailable(Exception):
    """The active backend does not serve the KRONOS recall series."""

    def __init__(self, backend: object) -> None:
        self.backend_name = type(backend).__name__ if backend is not None else "no backend"
        super().__init__(
            f"KRONOS recall analysis needs a backend that serves the recall series "
            f"(SQLite, Postgres, MySQL, MariaDB, Oracle or Db2); this deployment is configured with {self.backend_name}."
        )


@dataclass(frozen=True)
class RecallSeriesWindow:
    """The half-open UTC window a read covers."""

    since: datetime
    until: datetime


def anomaly_window_days(lookback_hours: int) -> int:
    """Days the anomaly detector reads: baseline days plus the last complete day.

    ``lookback_hours=168`` (seven days) is seven baseline days plus the last
    complete day — eight UTC days in all.
    """
    if lookback_hours <= 0:
        raise ValueError("lookback_hours must be positive")
    return math.ceil(lookback_hours / 24.0) + 1


def drift_window_days(drift_baseline_days: int) -> int:
    """Days the drift detector reads: baseline days plus the recent day."""
    if drift_baseline_days <= 0:
        raise ValueError("drift_baseline_days must be positive")
    return drift_baseline_days + 1


def forecast_window_days() -> int:
    """Days the seven-day hourly forecast window spans on the UTC day grid.

    The window holds ``HOURLY_FORECAST_WINDOW_HOURS`` hour buckets ending at
    the anchor's hour, so it starts at ``floor_hour(anchor) - 167h`` — a
    non-midnight instant at any time of day. Reading from the UTC midnight
    that begins that stretch keeps every day whole while never starting
    after the hourly window: the midnight at or before it, which is the
    day-grid floor of the forecast's own first hour.
    """
    return math.ceil(HOURLY_FORECAST_WINDOW_HOURS / 24.0)


def default_recall_series_window(
    now: datetime | None = None,
    *,
    lookback_hours: int = 168,
    drift_baseline_days: int = DRIFT_DEFAULT_BASELINE_DAYS,
) -> RecallSeriesWindow:
    """A UTC day-aligned window that covers every detector the caller runs.

    Every bound is a UTC midnight, so no detector day is ever partially
    omitted — including for short window configurations where the whole span
    is only a few days:

    * the anomaly detector needs ``ceil(lookback_hours / 24)`` complete
      baseline days plus the last complete day — ``floor_day(anchor)`` minus
      that many days;
    * the drift detector needs ``drift_baseline_days`` complete baseline days
      plus the recent day — ``floor_day(anchor)`` minus that many days;
    * the seven-day hourly forecast window starts at
      ``floor_hour(anchor) - 167h``, which is part-way through a day; the read
      starts at the UTC midnight at or before it
      (:func:`forecast_window_days` days back from ``floor_day(anchor)``), so
      the hours before that instant are present in the history rather than
      missing, and a detector configured shorter than a week still sees whole
      days.

    The read starts from the earliest of those midnights and ends at the
    anchor plus :data:`READ_WINDOW_NUDGE`, so a row stamped in the current
    second lands inside the half-open window. The window is therefore a whole
    number of UTC days wide (plus the nudge) whenever the anchor is midnight,
    and wider by the anchor's fraction of a day otherwise — the alignment buys
    the missing fraction of the first day rather than truncating it.
    :func:`read_now` undoes the nudge, so the window round-trips the instant
    it was built from.
    """
    anchor = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    day_floor = anchor.replace(hour=0, minute=0, second=0, microsecond=0)
    anomaly_floor = day_floor - timedelta(days=anomaly_window_days(lookback_hours))
    drift_floor = day_floor - timedelta(days=drift_window_days(drift_baseline_days))
    forecast_floor = day_floor - timedelta(days=forecast_window_days())
    since = min(anomaly_floor, drift_floor, forecast_floor)
    return RecallSeriesWindow(since=since, until=anchor + READ_WINDOW_NUDGE)


def forecast_recall_series_window(now: datetime | None = None) -> RecallSeriesWindow:
    """The window the seven-day hourly forecast alone needs.

    :func:`default_recall_series_window` sizes the read for whichever detector
    the caller runs NEXT, and the MCP tools share one configured baseline: a
    forecast read therefore pulled the drift detector's whole baseline window
    (31 days by default) even though :func:`forecast_recall_load_series`
    buckets only :data:`HOURLY_FORECAST_WINDOW_HOURS` — seven days — and
    drops every row outside it.

    The extra weeks are not free. The read is capped at
    ``DEFAULT_RECALL_SERIES_LIMIT`` rows and keeps the NEWEST, so a namespace
    with heavy recall traffic can exhaust the cap inside the 31-day read while
    the seven days the forecast uses are comfortably under it. The cap then
    truncates the read, and a truncated read that does not reach the start of
    the hourly window reports ``available=False`` — a forecast refused because
    the caller asked for more history than the forecast needed.

    This window holds only the forecast's own stretch, so the cap is spent on
    the rows the forecast consumes. Callers that run more than the forecast
    keep using :func:`default_recall_series_window`.
    """
    anchor = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    day_floor = anchor.replace(hour=0, minute=0, second=0, microsecond=0)
    return RecallSeriesWindow(
        since=day_floor - timedelta(days=forecast_window_days()),
        until=anchor + READ_WINDOW_NUDGE,
    )


def backend_serves_kronos_series(backend: object) -> bool:
    """True when ``backend`` serves the bounded recall-series read."""
    if backend is None:
        return False
    if KRONOS_SERIES_CAPABILITY not in capability_details_for_backend(backend):
        return False
    return hasattr(backend, "kronos_series") or hasattr(backend, "recall_series")


async def read_recall_series(
    backend: object,
    *,
    namespace: str,
    window: RecallSeriesWindow | None = None,
    limit: int = DEFAULT_RECALL_SERIES_LIMIT,
) -> RecallSeries:
    """Read one bounded, namespace-scoped series through the repository ABC.

    The facade method ``backend.recall_series`` owns the read transaction and
    delegates to ``KronosRepository.recall_series``; a backend that exposes
    only the repository object is called directly (a bare-repository test
    double).

    Raises :class:`KronosBackendUnavailable` when the backend does not serve
    the read; every other error is the backend's own and propagates.
    """
    if not backend_serves_kronos_series(backend):
        raise KronosBackendUnavailable(backend)
    span = window or default_recall_series_window()
    facade = getattr(backend, "recall_series", None)
    if facade is not None:
        return await facade(
            namespace=namespace,
            since=span.since,
            until=span.until,
            limit=limit,
        )
    return await backend.kronos_series.recall_series(
        namespace=namespace,
        since=span.since,
        until=span.until,
        limit=limit,
    )


def read_now(series: RecallSeries) -> datetime:
    """The instant a series was read, recovered from its ``until`` bound.

    A series built by :func:`default_recall_series_window` ends at
    ``now + READ_WINDOW_NUDGE``, so ``until - READ_WINDOW_NUDGE`` is exactly
    the clock the window was built from. Analysis functions use this as their
    anchor when the caller does not pass ``now``: the same rows then always
    bucket to the same result, instead of shifting with the wall clock
    between the read and the analysis.
    """
    return series.until - READ_WINDOW_NUDGE


def series_anchor(series: RecallSeries, now: datetime | None) -> datetime:
    """The analysis clock: explicit aware ``now``, else the series read time."""
    if now is None:
        return read_now(series)
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be a timezone-aware instant")
    return now.astimezone(timezone.utc)
