"""KRONOS recall-series storage contract — the bounded read behind KRONOS.

KRONOS analysis (anomaly detection, forecasting, drift) is fed from one
place: a namespace-scoped, time-bounded series of recall observations. That
read used to be backend-specific SQL issued against a raw connection
(``date_trunc``, ``AT TIME ZONE``, ``INTERVAL`` arithmetic, and a two-stage
``memory_recall_log`` -> ``memories`` fallback), which made the whole feature
Postgres-only by construction.

This module is the ABC that replaces it. It has a single method::

    async def recall_series(tx, *, namespace, since, until, limit) -> RecallSeries

The contract returns *plain, unbucketed* rows — ``(memory_id, recalled_at,
recall_count)`` — and leaves every hour/day bucketing decision to
:mod:`mnemos.domain.kronos`. Two engines therefore produce identical bucket
counts for identical rows: the Python bucketing code is the only truncation
logic, and no SQL dialect's notion of ``date_trunc`` / ``AT TIME ZONE`` /
string-vs-datetime comparison can change a result.

Bounds are part of the contract, not caller hygiene:

* the time window is mandatory — ``since`` and ``until`` are required
  keyword arguments and ``since < until`` is enforced;
* ``limit`` is a hard row cap; a backend reads at most ``limit + 1`` rows so
  it can report ``truncated=True`` when the cap was hit.

Primary source — recall events. Every read prefers the per-recall event log
(``memory_recall_log``), where each row is one recall at its own UTC instant.
A memory recalled on several days therefore appears as several observations
carrying the count 1 — the shape the historical per-recall read produced.
The ``source`` field of the result is ``'events'`` whenever that table is
present and holds at least one row in the window.

Fallback — per-memory counters. Only when the event table is absent or empty
for the window does a backend fall back to the per-memory counters
(``memories.recall_count`` / ``memories.last_recalled_at``), reporting
``source='counters'``. Those rows stand for the memory's lifetime
``recall_count`` at its most recent recall instant (falling back to
``memories.created`` when that instant is absent). The fallback is explicit,
never silent: consumers learn which source fed the read.

Served backends in this slice: all six shipped engines — SQLite, Postgres,
MySQL, MariaDB, Oracle and Db2 — each through its own repository
implementation of this contract (``SqliteKronosRepository`` in
:mod:`mnemos.persistence.sqlite`, ``PostgresKronosRepository`` in
:mod:`mnemos.persistence.postgres`, ``MysqlKronosRepository`` in
:mod:`mnemos.persistence.mysql` — MariaDB inherits the MySQL statements
unchanged, ``OracleKronosRepository`` in :mod:`mnemos.persistence.oracle`
— Db2 subclasses it as ``Db2KronosRepository`` in
:mod:`mnemos.persistence.db2`, a native ``?``-bind spelling used by both
the compat and the native Db2 backend). SQLite and Postgres read the same
two tables and produce identical buckets for identical rows. The
``kronos_series`` capability detail is advertised only where it is
served, and the routes and MCP tools answer a reason-bearing error on
every engine that does not serve the read.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from mnemos.core.timestamps import coerce_utc
from mnemos.persistence.base import Row, Transaction, require_utc_window

#: Default hard row cap. Callers pass their own; this is the ceiling a caller
#: may rely on when it has no opinion.
DEFAULT_RECALL_SERIES_LIMIT = 10_000


@dataclass(frozen=True)
class RecallObservation:
    """One bounded observation: recalls recorded at one UTC instant.

    ``recalled_at`` is the instant the backend recorded; ``recall_count`` is
    how many recalls that row stands for. ``memory_id`` is carried so
    per-memory analysis can group on it without a second read.
    """

    memory_id: str
    recalled_at: datetime
    recall_count: int


@dataclass(frozen=True)
class RecallSeries:
    """A bounded, namespace-scoped series of recall observations.

    ``truncated`` is ``True`` when the backend stopped at ``limit`` and more
    rows existed inside the window. Consumers must not treat a truncated
    series as complete (the ``…_series`` analysis functions surface the flag
    next to their result, and the route handlers report it).

    ``source`` reports which table fed the observations: ``'events'`` when
    they came from the per-recall ``memory_recall_log`` rows, ``'counters'``
    when the fallback read the per-memory recall counters on ``memories``.
    """

    namespace: str
    since: datetime
    until: datetime
    limit: int
    truncated: bool
    source: str
    rows: list[RecallObservation] = field(default_factory=list)

    @property
    def count(self) -> int:
        """Number of observations returned."""
        return len(self.rows)

    @property
    def total_recalls(self) -> int:
        """Sum of every observation's ``recall_count``."""
        return sum(row.recall_count for row in self.rows)


class KronosRepository(ABC):
    """Recall-series read contract for KRONOS analysis."""

    @abstractmethod
    async def recall_series(
        self,
        tx: Transaction,
        *,
        namespace: str,
        since: datetime,
        until: datetime,
        limit: int = DEFAULT_RECALL_SERIES_LIMIT,
    ) -> RecallSeries:
        """Read at most ``limit`` recall observations in ``[since, until)``.

        Implementations must:

        * scope every row to ``namespace`` (no cross-namespace rows, ever);
        * prefer the per-recall event log (``memory_recall_log``): read its
          rows in the window, ordered by the stored instant descending with a
          stable tie-break, filtered to positive counts *before* the cap is
          applied, and report ``source='events'`` when the table holds at
          least one such row in the window;
        * fall back to the per-memory counters on ``memories`` only when the
          event table is absent or empty for the window, reporting
          ``source='counters'`` with the most recent observations first;
        * set ``truncated=True`` when at least one more row existed in the
          window than were returned;
        * never bucket, truncate to day/hour, or apply the timezone of the
          session — bucketing is the domain layer's job.
        """
        ...


class KronosNotSupported(Exception):
    """Raised when a backend does not serve the KRONOS recall series.

    Subclasses :class:`NotImplementedError` so existing capability-missing
    detection recognises it, and carries the backend name so the route layer
    can say *which* engine is missing the capability.
    """

    def __init__(self, backend: str) -> None:
        self.backend = backend
        super().__init__(f"KRONOS recall series is not served by the {backend} backend")


def require_recall_series_window(*, since: Any, until: Any) -> tuple[datetime, datetime]:
    """Validate and normalise the mandatory ``[since, until)`` window.

    Delegates to :func:`mnemos.persistence.base.require_utc_window`, which
    rejects naive datetimes (an ambiguous window is a defect, not a default)
    and an empty / inverted window. Both returned bounds are aware UTC.
    """
    return require_utc_window(since, until, order=("since", "until"))


def require_recall_series_limit(limit: Any) -> int:
    """Validate the hard row cap: a positive integer, never absent."""
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError("limit must be an int")
    if limit <= 0:
        raise ValueError("limit must be positive")
    return limit


def source_from_event_rows(rows: list[Row]) -> str:
    """Which source fed the series: the event log, or the counter fallback.

    ``'events'`` when the backend found at least one usable recall-event row
    in the window (the log table exists and is not empty there);
    ``'counters'`` when it fell back to the per-memory recall counters.
    """
    for row in rows:
        recalled_at = coerce_utc(row.get("recalled_at"))
        memory_id = row.get("memory_id") or row.get("id")
        if recalled_at is None or memory_id is None:
            continue
        if int(row.get("recall_count") or 0) <= 0:
            continue
        return "events"
    return "counters"


def observations_from_rows(
    rows: list[Row],
    *,
    since: datetime,
    until: datetime,
) -> list[RecallObservation]:
    """Convert raw repository rows to :class:`RecallObservation` values.

    Rows carry ``memory_id`` (or ``id``), ``recalled_at`` and ``recall_count``.
    A naive ``recalled_at`` (SQLite hands back text, which the dialect
    comparison already constrained to the window) is read as UTC; every
    result is aware UTC, so the window test below never mixes naive and aware
    datetimes. Rows outside the window or without a positive count are
    dropped defensively: a backend that widened the window in SQL must never
    leak an out-of-window observation into the analysis.
    """
    out: list[RecallObservation] = []
    for row in rows:
        recalled_at = coerce_utc(row.get("recalled_at"))
        memory_id = row.get("memory_id") or row.get("id")
        if recalled_at is None or memory_id is None:
            continue
        if not (since <= recalled_at < until):
            continue
        count = int(row.get("recall_count") or 0)
        if count <= 0:
            continue
        out.append(
            RecallObservation(
                memory_id=str(memory_id),
                recalled_at=recalled_at,
                recall_count=count,
            )
        )
    return out
