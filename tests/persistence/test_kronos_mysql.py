"""Contract tests for the MySQL/MariaDB KRONOS recall-series repository.

Two layers of coverage:

* **Fake-cursor unit tests** that run everywhere (no database required). A
  tiny in-memory aiomysql double replays the exact statements
  :class:`~mnemos.persistence.mysql.MysqlKronosRepository` issues, so the
  emitted SQL (``%s`` placeholders, the ``information_schema`` table guard,
  the ``ORDER BY … id DESC`` tiebreak, the ``LIMIT cap + 1`` row cap) and the
  cap / truncation / counter-fallback logic are exercised directly, not merely
  asserted to exist.
* **Live DSN contract tests** that run only when the operator has set the
  engine's DSN environment variable (pattern:
  ``tests/persistence/test_model_registry_contract.py``); they are skipped
  otherwise.

The repository must keep the same semantics the SQLite implementation and the
engine-neutral equivalence suite (``tests/test_mcp_kronos_engine_neutral.py``,
``tests/test_kronos_event_path_equivalence.py``) pin: prefer the per-recall
event log, fall back to the per-memory counters only when that table is absent
or empty in the window, bound every read by namespace + half-open window + row
cap, and report which stage served the rows.
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from mnemos.persistence.mysql import MysqlKronosRepository

UTC = timezone.utc

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)


# ── a tiny aiomysql double ────────────────────────────────────────────────


class _FakeCursor:
    """Replays the recall-series reads against a small in-memory dataset.

    Only the reads :class:`MysqlKronosRepository` makes are modelled; the
    recorded ``executed`` list is what the SQL-shape assertions read. The
    event-log existence probe is answered from ``tables``; the event and
    counter reads return the seeded rows for the matching stage.
    """

    def __init__(self, owner: "_FakeTx") -> None:
        self._owner = owner
        self._description: list[tuple] = []
        self._rows: list[tuple] = []

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    @property
    def description(self) -> list[tuple]:
        return self._description

    async def execute(self, sql: str, params: Any = ()) -> int:
        owner = self._owner
        owner.executed.append((re.sub(r"\s+", " ", sql).strip(), tuple(params or ())))
        flat = " ".join(sql.split()).upper()
        if "INFORMATION_SCHEMA.TABLES" in flat:
            present = owner.tables is not None
            self._description = [("1",)]
            self._rows = [(1,)] if present else []
            return 1
        if "FROM MEMORY_RECALL_LOG" in flat:
            self._description = [("memory_id",), ("recalled_at",), ("recall_count",)]
            self._rows = list(owner.event_rows)
            return 1
        if "COALESCE(LAST_RECALLED_AT, CREATED)" in flat or "FROM MEMORIES" in flat:
            self._description = [("memory_id",), ("recalled_at",), ("recall_count",)]
            self._rows = list(owner.counter_rows)
            return 1
        self._description = []
        self._rows = []
        return 1

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple]:
        return list(self._rows)


class _FakeTx:
    """Stands in for the caller ``Transaction``: it owns the dataset and log."""

    def __init__(
        self,
        *,
        tables: str | None = None,
        event_rows: list[tuple] | None = None,
        counter_rows: list[tuple] | None = None,
    ) -> None:
        self.tables = tables
        self.event_rows = event_rows or []
        self.counter_rows = counter_rows or []
        self.executed: list[tuple[str, tuple]] = []
        self.conn = _FakeConn(self)


class _FakeConn:
    def __init__(self, owner: "_FakeTx") -> None:
        self._owner = owner

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._owner)


def _tx_with_counters(counter_rows: list[tuple]) -> _FakeTx:
    """A transaction with no event log, so the read falls back to counters."""
    return _FakeTx(tables=None, counter_rows=counter_rows)


def _tx_with_events(event_rows: list[tuple]) -> _FakeTx:
    """A transaction whose event log is present and populated."""
    return _FakeTx(tables="mnemos", event_rows=event_rows)


def _statements(tx: _FakeTx) -> list[str]:
    return [sql for sql, _params in tx.executed]


# ── dialect correctness: the emitted SQL shape ────────────────────────────


@pytest.mark.asyncio
async def test_event_read_uses_mysql_placeholders_and_row_cap():
    """The event-log read uses ``%s`` placeholders, orders by instant then id,
    and caps at ``limit + 1`` so a hit cap is detectable."""
    repo = MysqlKronosRepository()
    tx = _tx_with_events([("m1", NOW - timedelta(hours=1), 1)])

    await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=3)

    event_sql = next(sql for sql in _statements(tx) if "FROM MEMORY_RECALL_LOG" in sql.upper())
    assert "%s" in event_sql
    # No named or ``?`` placeholders leak into MySQL SQL.
    assert "?" not in event_sql
    assert "$" not in event_sql
    assert "ORDER BY recalled_at DESC, id DESC" in event_sql
    params = next(p for sql, p in tx.executed if "FROM MEMORY_RECALL_LOG" in sql.upper())
    # cap + 1: a read that could return one row past the cap detects truncation.
    assert params[-1] == 4  # limit 3 + 1


@pytest.mark.asyncio
async def test_counter_read_uses_mysql_placeholders_orders_and_caps():
    """The counter fallback closes its statement, breaks ties by id, and caps
    at ``limit + 1`` — the determinism the cap logic depends on."""
    repo = MysqlKronosRepository()
    tx = _tx_with_counters([("m1", NOW - timedelta(hours=2), 5)])

    await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=10)

    counter_sql = next(sql for sql in _statements(tx) if "COALESCE(LAST_RECALLED_AT, CREATED)" in sql.upper())
    assert "%s" in counter_sql
    assert "?" not in counter_sql
    # The statement is complete: it names ORDER BY, a deterministic id tiebreak,
    # and a bound LIMIT — the properties the review flagged.
    assert "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC" in counter_sql
    assert "LIMIT %s" in counter_sql
    params = next(p for sql, p in tx.executed if "COALESCE(LAST_RECALLED_AT, CREATED)" in sql.upper())
    assert params[-1] == 11  # limit 10 + 1


@pytest.mark.asyncio
async def test_event_table_guard_probes_information_schema():
    """The read probes for the event table before touching it, and reports the
    counter source when the table is absent — never a fabricated empty series."""
    repo = MysqlKronosRepository()
    tx = _tx_with_counters([("m1", NOW - timedelta(hours=1), 3)])

    series = await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=100)

    assert any("INFORMATION_SCHEMA.TABLES" in sql.upper() for sql in _statements(tx))
    assert series.source == "counters"
    assert series.count == 1


@pytest.mark.asyncio
async def test_events_are_preferred_when_the_log_is_present():
    """When the event log holds a row in the window, the read reports
    ``source='events'`` and does not fall back to the counters."""
    repo = MysqlKronosRepository()
    tx = _tx_with_events([("m1", NOW - timedelta(minutes=5), 1), ("m2", NOW - timedelta(minutes=10), 1)])
    # Seed a counter that must NOT be used while the event log is populated.
    tx.counter_rows = [("counter-only", NOW - timedelta(hours=1), 99)]

    series = await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=100)

    assert series.source == "events"
    assert series.count == 2
    assert {row.memory_id for row in series.rows} == {"m1", "m2"}


# ── cap / truncation semantics match the SQLite template ──────────────────


@pytest.mark.asyncio
async def test_capped_read_reports_truncation():
    """A read that returns more rows than the cap reports ``truncated=True``
    and yields exactly ``limit`` rows, never the extra probe row."""
    repo = MysqlKronosRepository()
    rows = [(f"m{i}", NOW - timedelta(minutes=i + 1), 1) for i in range(5)]
    tx = _tx_with_counters(rows)

    capped = await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=3)

    assert capped.truncated is True
    assert capped.count == 3
    assert capped.limit == 3


@pytest.mark.asyncio
async def test_roomy_read_is_not_truncated():
    """A read under the cap reports ``truncated=False`` and every row."""
    repo = MysqlKronosRepository()
    rows = [(f"m{i}", NOW - timedelta(minutes=i + 1), 1) for i in range(3)]
    tx = _tx_with_counters(rows)

    series = await repo.recall_series(tx, namespace="root", since=NOW - timedelta(days=1), until=NOW, limit=10)

    assert series.truncated is False
    assert series.count == 3


@pytest.mark.asyncio
async def test_window_is_normalised_to_utc():
    """The read normalises the window to aware UTC before querying."""
    repo = MysqlKronosRepository()
    tx = _tx_with_counters([("m1", NOW - timedelta(hours=1), 1)])
    since = (NOW - timedelta(days=1)).astimezone(UTC)
    until = NOW.astimezone(UTC)

    series = await repo.recall_series(tx, namespace="root", since=since, until=until, limit=10)

    assert series.since.tzinfo is not None
    assert series.until.tzinfo is not None


# ── facade / capability wiring ────────────────────────────────────────────


def test_mysql_backend_has_kronos_series_property():
    """Verify MysqlBackend exposes the kronos_series property and facade."""
    from mnemos.persistence.mysql import MysqlBackend

    assert hasattr(MysqlBackend, "kronos_series")
    assert hasattr(MysqlBackend, "recall_series")


def test_mariadb_backend_inherits_kronos_series():
    """Verify MariadbBackend wires its own kronos repository at init."""
    from types import SimpleNamespace

    from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend, MysqlKronosRepository

    assert issubclass(MariadbBackend, MysqlBackend)
    assert hasattr(MariadbBackend, "kronos_series")
    assert hasattr(MariadbBackend, "recall_series")

    # The inherited ``kronos_series`` property reads ``self._kronos_repo``,
    # which MariadbBackend.__init__ must set itself — inheritance of the
    # property alone would raise AttributeError on a MariaDB instance.
    backend = MariadbBackend(None, SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    assert isinstance(backend._kronos_repo, MysqlKronosRepository)
    assert backend.kronos_series is backend._kronos_repo
    assert KRONOS_SERIES_CAPABILITY in backend.capability_details


def test_mysql_capability_details_includes_kronos_series():
    """Verify MySQL capability_details includes KRONOS_SERIES_CAPABILITY."""
    from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY
    from mnemos.persistence.mysql import MysqlBackend

    # capability_details is a property; resolve it against a bare instance is
    # not possible without a pool, so read the fget over a settings-only stub.
    details = MysqlBackend.capability_details.fget(_SettingsOnlyBackend())
    assert KRONOS_SERIES_CAPABILITY in details


class _SettingsOnlyBackend:
    """The minimum stand-in ``capability_details`` needs (it is stateless)."""


def test_mysql_recall_series_window_validation():
    """The recall-series window validator refuses an inverted window."""
    from mnemos.persistence.kronos_repository import require_recall_series_window

    start, end = require_recall_series_window(since=NOW - timedelta(days=1), until=NOW)
    assert start == NOW - timedelta(days=1)
    assert end == NOW

    with pytest.raises(ValueError):
        require_recall_series_window(since=NOW, until=NOW - timedelta(days=1))


def test_mysql_recall_series_limit_validation():
    """The row-cap validator refuses a non-positive or non-integer limit."""
    from mnemos.persistence.kronos_repository import require_recall_series_limit

    assert require_recall_series_limit(100) == 100

    with pytest.raises(ValueError):
        require_recall_series_limit(0)

    with pytest.raises(TypeError):
        require_recall_series_limit("100")


# ── live DSN contract (skipped unless the operator set the env var) ───────


def _mysql_dsn() -> str | None:
    return os.environ.get("MNEMOS_MYSQL_DSN") or os.environ.get("MNEMOS_DATABASE_DSN")


def _mariadb_dsn() -> str | None:
    return os.environ.get("MNEMOS_MARIADB_DSN")


@pytest.mark.asyncio
async def test_live_mysql_recall_series_contract():
    """Run the bounded read against a real MySQL deployment when configured.

    Skipped unless ``MNEMOS_MYSQL_DSN`` is set. Asserts the read returns a
    well-formed series bounded by the window and the row cap.
    """
    dsn = _mysql_dsn()
    if not dsn or not dsn.startswith("mysql://"):
        pytest.skip("MNEMOS_MYSQL_DSN not set")

    from mnemos.core.config import get_settings
    from mnemos.persistence.kronos_repository import DEFAULT_RECALL_SERIES_LIMIT

    settings = get_settings()
    # A real deployment builds an aiomysql pool from the DSN; this contract is
    # only meaningful against one, so skip when the driver/pool is unavailable.
    try:
        from mnemos.persistence.mysql import create_mysql_pool  # type: ignore[attr-defined]
    except ImportError:
        pytest.skip("aiomysql pool builder unavailable in this environment")

    pool = await create_mysql_pool(dsn, settings=settings)
    from mnemos.persistence.mysql import MysqlBackend

    backend = MysqlBackend(pool, settings)
    try:
        series = await backend.recall_series(
            namespace="default",
            since=NOW - timedelta(days=7),
            until=NOW,
            limit=DEFAULT_RECALL_SERIES_LIMIT,
        )
        assert series.source in {"events", "counters"}
        assert series.count <= DEFAULT_RECALL_SERIES_LIMIT
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_live_mariadb_recall_series_contract():
    """Run the bounded read against a real MariaDB deployment when configured.

    Skipped unless ``MNEMOS_MARIADB_DSN`` is set.
    """
    dsn = _mariadb_dsn()
    if not dsn:
        pytest.skip("MNEMOS_MARIADB_DSN not set")

    from mnemos.core.config import get_settings
    from mnemos.persistence.kronos_repository import DEFAULT_RECALL_SERIES_LIMIT

    settings = get_settings()
    try:
        from mnemos.persistence.mysql import create_mysql_pool  # type: ignore[attr-defined]
    except ImportError:
        pytest.skip("aiomysql pool builder unavailable in this environment")

    pool = await create_mysql_pool(dsn, settings=settings)
    from mnemos.persistence.mariadb import MariadbBackend

    backend = MariadbBackend(pool, settings)
    try:
        series = await backend.recall_series(
            namespace="default",
            since=NOW - timedelta(days=7),
            until=NOW,
            limit=DEFAULT_RECALL_SERIES_LIMIT,
        )
        assert series.source in {"events", "counters"}
        assert series.count <= DEFAULT_RECALL_SERIES_LIMIT
    finally:
        await backend.close()
