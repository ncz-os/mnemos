"""Fake-cursor unit tests for the Db2 KRONOS recall-series read.

No live server and no ``ibm_db``: a scripted cursor records every statement,
replays queued rows, and can raise a chosen error, so
:class:`~mnemos.persistence.db2.Db2KronosRepository` runs to completion
everywhere. Covered:

* the two-stage contract — the event read runs directly and the counters
  fallback serves the read when it raises the missing-table error (or
  holds nothing for the window), and the result says which stage fed
  it (``source``);
* the missing-object mapping — only Db2's undefined-name family (SQLSTATE
  42704 / ``SQL0204N``) maps to the fallback; every other error propagates,
  so a real failure is never read as an absent table;
* statement shape — ``?`` positional binds (both the compat translator and
  the native pass-through cursor accept them unchanged), ``FETCH FIRST ?
  ROWS ONLY`` for the cap, ``(cap + 1)`` rows so ``truncated`` is
  detectable, no bucketing function anywhere in the SQL;
* window and limit validation — the mandatory half-open window and the
  positive-int cap are enforced before any SQL runs;
* the facade wiring — ``Db2Backend.recall_series`` opens its own
  transaction, commits it, and delegates to the repository; the MCP tools
  serve a real bucketed series on a Db2 backend instead of the unsupported
  error.
"""

from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY, capability_details_for_backend
from mnemos.persistence.db2 import Db2Backend, Db2BackendNative, Db2KronosRepository, _is_missing_table_db2
from mnemos.persistence.kronos_repository import RecallSeries
from mnemos.persistence.kronos_series import backend_serves_kronos_series, read_recall_series

UTC = timezone.utc

_MISSING_TABLE = Exception(
    '[IBM][CLI Driver][DB2/LINUXX8664] SQL0204N  "MNEMOS"."MEMORY_RECALL_LOG" is an undefined name.  SQLSTATE=42704 SQLCODE=-803'
)


@dataclass
class _Scripted:
    """One scripted cursor statement outcome."""

    fetchone: Any = None
    fetchall: list[Any] = field(default_factory=list)
    error: BaseException | None = None


class ScriptedCursor:
    """Records statements, replays queued outcomes, closes cleanly."""

    description = (("MEMORY_ID",), ("RECALLED_AT",), ("RECALL_COUNT",))

    def __init__(self, statements: list[_Scripted]) -> None:
        self._queue = list(statements)
        self._current: _Scripted | None = None
        self.executed: list[tuple[str, Any]] = []
        self.rowcount = -1
        self.closed = False

    async def execute(self, sql: str, params: Any = None) -> None:
        if not self._queue:
            raise AssertionError(f"cursor executed more statements than scripted: {sql}")
        self._current = self._queue.pop(0)
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))
        if self._current.error is not None:
            raise self._current.error

    async def fetchone(self) -> Any:
        return self._current.fetchone if self._current is not None else None

    async def fetchall(self) -> list[Any]:
        return list(self._current.fetchall) if self._current is not None else []

    async def close(self) -> None:
        self.closed = True


class _ScriptedConn:
    """Hands out one scripted cursor per ``cursor()`` call, in order."""

    def __init__(self, cursors: list[ScriptedCursor]) -> None:
        self._cursors = list(cursors)
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> ScriptedCursor:
        if not self._cursors:
            raise AssertionError("more cursor() calls than scripted")
        return self._cursors.pop(0)

    async def commit(self) -> None:
        self.commits += 1

    async def rollback(self) -> None:
        self.rollbacks += 1


class _FakePool:
    """Pool stand-in: every acquire yields the same scripted connection."""

    def __init__(self, conn: _ScriptedConn) -> None:
        self._conn = conn
        self.acquisitions = 0

    def acquire(self) -> Any:
        self.acquisitions += 1

        @asynccontextmanager
        async def _ctx() -> Any:
            yield self._conn

        return _ctx()


def _tx(*cursors: ScriptedCursor) -> Any:
    return SimpleNamespace(conn=_ScriptedConn(list(cursors)))


def _window() -> tuple[datetime, datetime]:
    until = datetime.now(UTC).replace(microsecond=0)
    return until - timedelta(hours=2), until


def _counter_rows() -> list[tuple[Any, Any, int]]:
    since, _ = _window()
    return [
        ("m-new", since + timedelta(minutes=90), 5),
        ("m-old", since + timedelta(minutes=10), 2),
    ]


def _db2_backend(*cursors: ScriptedCursor) -> Db2BackendNative:
    """A real Db2 backend facade over a scripted pool — no server, no ibm_db."""
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8, db2_dialect="native"))
    return Db2BackendNative(_FakePool(_ScriptedConn(list(cursors))), settings)


# ── structural conformance ───────────────────────────────────────────────────


def test_db2_kronos_repository_satisfies_the_abc() -> None:
    """``Db2KronosRepository`` leaves no abstract method unimplemented."""
    from mnemos.persistence.kronos_repository import KronosRepository

    assert issubclass(Db2KronosRepository, KronosRepository)
    assert not Db2KronosRepository.__abstractmethods__, Db2KronosRepository.__abstractmethods__


def test_db2_backends_advertise_the_series_capability() -> None:
    """Db2 (compat and native) advertises ``kronos_series`` and serves it.

    Oracle serves the same read through its own repository now, so both
    families are asserted served here — the capability is inherited, and
    the Db2 override must not leak into (or out of) either family.
    """
    from mnemos.persistence.oracle import OracleBackend

    for cls in (Db2Backend, Db2BackendNative):
        backend = cls.__new__(cls)
        assert KRONOS_SERIES_CAPABILITY in capability_details_for_backend(backend)
        assert backend_serves_kronos_series(backend)

    oracle = OracleBackend.__new__(OracleBackend)
    assert backend_serves_kronos_series(oracle)


# ── the two-stage read ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_event_table_absent_serves_counters() -> None:
    """A missing ``memory_recall_log`` serves the counters fallback."""
    since, until = _window()
    events = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    repo = Db2KronosRepository()

    series = await repo.recall_series(_tx(events, counters), namespace="root", since=since, until=until)

    assert isinstance(series, RecallSeries)
    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["m-new", "m-old"]
    assert series.rows[0].recall_count == 5
    assert series.truncated is False
    assert events.closed and counters.closed
    # The event read raises the missing-table error and the counters
    # fallback serves the read — no probe, one statement per cursor.
    assert len(events.executed) == 1
    assert "FROM memory_recall_log" in events.executed[0][0]


@pytest.mark.asyncio
async def test_event_rows_prefer_events() -> None:
    """A present, non-empty event log serves the read as ``source='events'``."""
    since, until = _window()
    base = since + timedelta(minutes=30)
    events = ScriptedCursor(
        [
            _Scripted(
                fetchall=[
                    ("e-2", base + timedelta(minutes=30), 1),
                    ("e-1", base, 1),
                ]
            )
        ]
    )
    repo = Db2KronosRepository()

    series = await repo.recall_series(_tx(events), namespace="root", since=since, until=until)

    assert series.source == "events"
    assert [row.memory_id for row in series.rows] == ["e-2", "e-1"]
    assert all(row.recall_count == 1 for row in series.rows)
    # One statement on the event cursor: no counters read behind real events.
    assert len(events.executed) == 1
    assert "FROM memory_recall_log" in events.executed[0][0]


@pytest.mark.asyncio
async def test_event_table_empty_for_window_serves_counters() -> None:
    """An event table that holds nothing for the window still falls back."""
    since, until = _window()
    events = ScriptedCursor([_Scripted(fetchall=[])])
    counters = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    repo = Db2KronosRepository()

    series = await repo.recall_series(_tx(events, counters), namespace="root", since=since, until=until)

    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["m-new", "m-old"]


@pytest.mark.asyncio
async def test_event_probe_error_propagates() -> None:
    """A failing event read that is not "missing table" propagates.

    Db2 has no catalog probe: the event read runs directly, so only
    SQLSTATE 42704 / SQL0204N maps to the counters fallback and any
    other error — an authorization failure here — must propagate.
    """
    since, until = _window()
    events = ScriptedCursor([_Scripted(error=Exception("SQLSTATE=42502 unauthorized"))])
    repo = Db2KronosRepository()

    with pytest.raises(Exception, match="42502"):
        await repo.recall_series(_tx(events), namespace="root", since=since, until=until)

    assert len(events.executed) == 1


@pytest.mark.asyncio
async def test_event_read_undefined_name_maps_to_counters() -> None:
    """SQLSTATE 42704 / SQL0204N on the event read serves the fallback.

    Only the missing-table family maps to the counters fallback; any
    other error propagates and is never read as an absent table.
    """
    since, until = _window()
    events = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    repo = Db2KronosRepository()

    series = await repo.recall_series(_tx(events, counters), namespace="root", since=since, until=until)

    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["m-new", "m-old"]


@pytest.mark.asyncio
async def test_event_read_other_errors_propagate() -> None:
    """A real failure is never read as an absent table."""
    since, until = _window()
    boom = Exception("SQLCODE=-30000 timeout")
    events = ScriptedCursor([_Scripted(error=boom)])
    repo = Db2KronosRepository()

    with pytest.raises(Exception) as excinfo:
        await repo.recall_series(_tx(events), namespace="root", since=since, until=until)

    assert excinfo.value is boom


def test_missing_object_mapping_reads_the_driver_error() -> None:
    """The mapper recognises the Db2 undefined-name family only."""

    class _SqlState(Exception):
        sqlstate = "42704"
        sqlcode = "-803"

    assert _is_missing_table_db2(_SqlState("undefined name"))
    assert _is_missing_table_db2(Exception("SQL0204N ... SQLSTATE=42704"))
    assert not _is_missing_table_db2(Exception("SQLCODE=-30000 timeout"))
    assert not _is_missing_table_db2(ValueError("bad window"))


# ── bounds: cap, truncation, window, limit ───────────────────────────────────


@pytest.mark.asyncio
async def test_cap_reads_one_extra_row_and_reports_truncation() -> None:
    """The events path fetches ``cap + 1`` rows; more than the cap means truncated."""
    since, until = _window()
    base = since + timedelta(minutes=10)
    # Rows are ordered DESC by recalled_at (newest first), matching the SQL.
    rows = [(f"m-{idx}", base + timedelta(minutes=idx), 1) for idx in range(2, -1, -1)]
    events = ScriptedCursor([_Scripted(fetchall=rows)])
    repo = Db2KronosRepository()

    series = await repo.recall_series(_tx(events), namespace="root", since=since, until=until, limit=2)

    assert series.source == "events"
    assert series.truncated is True
    assert series.limit == 2
    assert [row.memory_id for row in series.rows] == ["m-2", "m-1"]
    # The cap went to the server as cap + 1, so truncation is detectable.
    assert events.executed[0][1][3] == 3


@pytest.mark.asyncio
async def test_statements_are_bounded_and_never_bucket() -> None:
    """Every statement is namespace/window/cap bounded and bucket-free.

    The contract leaves all bucketing to the domain layer: no SQL may carry
    a truncation or timezone function, and every read binds its parameters
    positionally (``?``) — the form both Db2 cursors accept unchanged.
    """
    since, until = _window()
    events = ScriptedCursor([_Scripted(fetchall=[])])
    counters = ScriptedCursor([_Scripted(fetchall=[])])
    repo = Db2KronosRepository()

    await repo.recall_series(_tx(events, counters), namespace="root", since=since, until=until, limit=7)

    counter_sql, counter_params = counters.executed[0]
    assert "FETCH FIRST ? ROWS ONLY" in counter_sql
    assert "COALESCE(recall_count, 0) > 0" in counter_sql
    assert "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC" in counter_sql
    assert counter_params[0] == "root"
    assert counter_params[3] == 8  # cap + 1
    for sql, _params in events.executed + counters.executed:
        upper = sql.upper()
        assert "DATE_TRUNC" not in upper
        assert "STRFTIME" not in upper
        assert "TRUNC(" not in upper
        assert "AT TIME ZONE" not in upper
        assert ":" not in sql.replace("::", "")  # no Oracle-style named binds


@pytest.mark.asyncio
async def test_event_read_orders_newest_first_with_stable_tie_break() -> None:
    """The event read orders newest-first with a stable row-id tie-break.

    The Oracle-derived statement spells the tie-break as bare ``id``; Db2
    resolves it against the table (not only the select list), so the
    statement is valid and the event path — the one that serves the series
    — returns rows. The counters read keeps the same ``id`` tie-break shape.
    """
    since, until = _window()
    base = since + timedelta(minutes=30)
    events = ScriptedCursor([_Scripted(fetchall=[("e-2", base + timedelta(minutes=30), 1), ("e-1", base, 1)])])
    repo = Db2KronosRepository()

    await repo.recall_series(_tx(events), namespace="root", since=since, until=until)

    event_sql = events.executed[0][0]
    # The event stage is served; assert on it directly.
    assert "FROM memory_recall_log" in event_sql
    assert "ORDER BY recalled_at DESC, id DESC" in event_sql


@pytest.mark.asyncio
async def test_window_and_limit_are_validated_before_any_sql() -> None:
    """The window is mandatory, aware, and non-empty; the limit is a positive int."""
    until = datetime.now(UTC)
    since = until - timedelta(hours=1)
    repo = Db2KronosRepository()
    unused = _tx()  # no scripted statements: validation must fail before SQL

    with pytest.raises(ValueError):
        await repo.recall_series(unused, namespace="root", since=since, until=since)
    with pytest.raises(ValueError):
        await repo.recall_series(unused, namespace="root", since=until, until=since)
    with pytest.raises(ValueError):
        await repo.recall_series(unused, namespace="root", since=since, until=until, limit=0)
    with pytest.raises(TypeError):
        await repo.recall_series(unused, namespace="root", since=since, until=until, limit="5")
    naive = datetime.now().replace(tzinfo=None)
    with pytest.raises(ValueError):
        await repo.recall_series(unused, namespace="root", since=naive, until=until)


# ── facade and tool wiring ───────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_facade_opens_its_own_transaction_and_delegates() -> None:
    """``Db2Backend.recall_series`` owns the read transaction end to end."""
    since, until = _window()
    events = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    conn = _ScriptedConn([events, counters])
    backend = _db2_backend()
    backend._pool = _FakePool(conn)

    series = await backend.recall_series(namespace="root", since=since, until=until)

    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["m-new", "m-old"]
    assert conn.commits == 1
    assert conn.rollbacks == 0
    assert backend._pool.acquisitions == 1


@pytest.mark.asyncio
async def test_read_recall_series_routes_through_the_db2_facade() -> None:
    """The shared reader serves a Db2 backend — no unsupported error."""
    since, until = _window()
    events = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    backend = _db2_backend()
    backend._pool = _FakePool(_ScriptedConn([events, counters]))

    series = await read_recall_series(backend, namespace="root", window=SimpleNamespace(since=since, until=until))

    assert series.source == "counters"
    assert series.rows


@pytest.mark.asyncio
async def test_mcp_tools_serve_a_real_series_on_db2(monkeypatch: pytest.MonkeyPatch) -> None:
    """The MCP tools answer with real bucketed analysis on a Db2 backend.

    Before the repository landed, a Db2 deployment got the reason-bearing
    unsupported error here. With it, the tools read the series through the
    facade and analyse it — the same path SQLite and Postgres take.
    """
    import mnemos.core.lifecycle as lifecycle
    from mnemos.core.auth_context import UserContext
    from mnemos.core.config import _reset_settings_for_tests, get_settings
    from mnemos.mcp.tools import kronos as mcp_kronos

    root = UserContext(user_id="root", group_ids=[], role="root", namespace="root", authenticated=True)
    since, until = _window()
    # Script two reads: missing-table events -> counters for anomalies,
    # then the same pair again for forecast.
    events1 = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters1 = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    events2 = ScriptedCursor([_Scripted(error=_MISSING_TABLE)])
    counters2 = ScriptedCursor([_Scripted(fetchall=_counter_rows())])
    backend = _db2_backend()
    backend._pool = _FakePool(_ScriptedConn([events1, counters1, events2, counters2]))

    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend, raising=False)
    try:
        assert get_settings().kronos.enabled is True
        anomalies = await mcp_kronos.tool_kronos_anomalies("root", user=root)
        forecast = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=root)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert anomalies["success"] is True, anomalies
    assert anomalies["source"] == "counters", anomalies
    assert "count" in anomalies, anomalies
    assert forecast["success"] is True, forecast
    assert forecast["source"] == "counters", forecast
    assert "predicted_total_recalls" in forecast, forecast
