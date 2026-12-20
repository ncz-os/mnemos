"""Fake-cursor unit tests for the Oracle/Db2 KRONOS recall-series SQL.

No live server: scripted cursors record every statement, enforce bind-name
agreement (Oracle rejects both a missing and an unused bind), and replay
rows so the repository runs to completion. Covered:

* statement shape and dialect per engine (``:name`` on Oracle,
  ``?`` on Db2, ``FETCH FIRST`` caps, no bucketing functions);
* the event-table probe maps only the engine's missing-table error to
  the counters fallback (ORA-00942 on Oracle, SQLSTATE 42704 on Db2);
* every other error propagates -- a real failure is never read as an
  absent table;
* ordering is newest-first with a stable id tie-break, and the cap
  keeps ``(cap + 1)`` rows so ``truncated`` is detectable.
* the compat Db2 backend selects the Db2 repository (not the Oracle
  ORA-only error matcher).
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.db2 import Db2Backend, Db2KronosRepository
from mnemos.persistence.kronos_repository import KronosRepository
from mnemos.persistence.oracle import OracleKronosRepository

UTC = timezone.utc

_BIND = re.compile(r"(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)")
_LITERAL = re.compile(r"'(?:[^']|'')*'")


def _sql_binds(sql: str) -> set[str]:
    return set(_BIND.findall(_LITERAL.sub("''", sql)))


def _sql_placeholder_count(sql: str) -> int:
    """Count ``?`` placeholders outside quoted SQL literals."""
    return _LITERAL.sub("''", sql).count("?")


class ScriptedCursor:
    """Records statements, enforces bind agreement, replays queued rows."""

    description = (("MEMORY_ID",), ("RECALLED_AT",), ("RECALL_COUNT",))

    def __init__(self, rows: list[Any] | None = None, *, error: Exception | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows = list(rows or [])
        self.error = error
        self.closed = False

    async def execute(self, sql: str, params: Any = None) -> None:
        if self.error is not None:
            raise self.error
        if isinstance(params, dict):
            wanted = _sql_binds(sql)
            supplied = set(params)
            assert wanted == supplied, f"bind mismatch: sql wants {sorted(wanted)}, supplied {sorted(supplied)}: {sql}"
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))

    async def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    async def fetchall(self) -> Any:
        rows = list(self.rows)
        self.rows.clear()
        return rows

    async def close(self) -> None:
        self.closed = True
        return None


def _tx(cursor: ScriptedCursor) -> Any:
    class Conn:
        def cursor(self) -> ScriptedCursor:
            return cursor

    return SimpleNamespace(conn=Conn())


def _window() -> tuple[datetime, datetime]:
    until = datetime.now(UTC).replace(microsecond=0)
    return until - timedelta(hours=2), until


def _counter_rows() -> list[tuple[Any, Any, int]]:
    since, _ = _window()
    return [
        ("m-new", since + timedelta(minutes=90), 5),
        ("m-old", since + timedelta(minutes=10), 2),
    ]


@pytest.mark.asyncio
async def test_missing_event_table_falls_back_to_counters() -> None:
    """ORA-00942 on the event probe serves the counters fallback."""
    since, until = _window()
    repo = OracleKronosRepository()
    counter_rows = [{"memory_id": mid, "recalled_at": at, "recall_count": count} for mid, at, count in _counter_rows()]

    async def replay_counters(tx: Any, **kwargs: Any) -> Any:
        return list(counter_rows)

    # Exercise the real ``recall_series`` dispatch: the probe runs its
    # real SQL against a cursor that raises ORA-00942, and the counters
    # are replayed from memory.
    probe_cursor = ScriptedCursor(error=Exception("ORA-00942: table or view does not exist"))
    repo._read_counter_rows = replay_counters  # type: ignore[method-assign]
    series = await repo.recall_series(_tx(probe_cursor), namespace="root", since=since, until=until)

    assert series.source == "counters"
    assert [row.memory_id for row in series.rows] == ["m-new", "m-old"]


@pytest.mark.asyncio
async def test_event_probe_uses_named_binds_and_fetch_first() -> None:
    """The Oracle event read is shaped for oracledb: ``:name``, no casts."""
    since, until = _window()
    cursor = ScriptedCursor(rows=[("e-1", since + timedelta(minutes=1), 1)])
    repo = OracleKronosRepository()
    series = await repo.recall_series(_tx(cursor), namespace="root", since=since, until=until)

    assert series.source == "events"
    assert [row.memory_id for row in series.rows] == ["e-1"]
    sql = cursor.executed[0][0]
    assert "FROM memory_recall_log" in sql
    assert "FETCH FIRST" in sql
    assert "date_trunc" not in sql.lower() and "AT TIME ZONE" not in sql
    params = cursor.executed[0][1]
    assert set(params) == {"namespace", "window_start", "window_end", "cap_plus_one"}
    assert params["cap_plus_one"] == 10_001  # default limit + 1


@pytest.mark.asyncio
async def test_counter_read_uses_named_binds_and_newest_first() -> None:
    """The Oracle counters read filters positive counts and orders newest-first."""
    since, until = _window()
    cursor = ScriptedCursor(rows=_counter_rows())
    repo = OracleKronosRepository()
    rows = await repo._read_counter_rows(_tx(cursor), namespace="root", start=since, end=until, cap=10)

    assert [(row["memory_id"], row["recalled_at"], row["recall_count"]) for row in rows] == _counter_rows()
    sql = cursor.executed[0][0]
    assert "FROM memories" in sql
    assert "COALESCE(recall_count, 0) > 0" in sql
    assert "deleted_at IS NULL" in sql
    assert "ORDER BY" in sql and "DESC" in sql
    assert "FETCH FIRST" in sql
    params = cursor.executed[0][1]
    assert set(params) == {"namespace", "window_start", "window_end", "cap_plus_one"}


@pytest.mark.asyncio
async def test_event_probe_propagates_non_missing_errors() -> None:
    """A connection failure on the event probe is never read as absent."""
    since, until = _window()
    cursor = ScriptedCursor(error=Exception("ORA-03113: end-of-file on communication channel"))
    repo = OracleKronosRepository()
    with pytest.raises(Exception, match="ORA-03113"):
        await repo._read_event_rows(_tx(cursor), namespace="root", start=since, end=until, cap=10)


@pytest.mark.asyncio
async def test_truncation_is_detected_at_the_cap() -> None:
    """``cap + 1`` rows in means ``truncated=True`` with ``cap`` kept."""
    since, until = _window()
    rows = [(f"m-{i}", since + timedelta(minutes=i), 1) for i in range(4)]
    cursor = ScriptedCursor(rows=list(rows))
    repo = OracleKronosRepository()
    series = await repo.recall_series(_tx(cursor), namespace="root", since=since, until=until, limit=3)

    assert series.truncated is True
    assert len(series.rows) == 3


@pytest.mark.asyncio
async def test_db2_native_spelling_uses_positional_binds() -> None:
    """Db2 native: ``?`` binds, ``FETCH FIRST ?``, no Oracle tokens."""
    since, until = _window()
    cursor = ScriptedCursor(rows=_counter_rows())
    repo = Db2KronosRepository()
    rows = await repo._read_counter_rows(_tx(cursor), namespace="root", start=since, end=until, cap=10)

    assert [(row["memory_id"], row["recalled_at"], row["recall_count"]) for row in rows] == _counter_rows()
    sql = cursor.executed[0][0]
    assert "?" in sql and "FETCH FIRST ? ROWS ONLY" in sql
    assert _sql_binds(sql) == set(), f"native SQL must not use :name binds: {sql}"
    assert _sql_placeholder_count(sql) == 4, f"native SQL must use four ? positional binds: {sql}"
    upper = sql.upper()
    assert "SYSTIMESTAMP" not in upper and "FROM DUAL" not in upper and "TIMESTAMP WITH TIME ZONE" not in upper
    params = cursor.executed[0][1]
    assert tuple(params) == ("root", since, until, 11)


@pytest.mark.asyncio
async def test_db2_native_event_probe_uses_positional_binds() -> None:
    """Db2 native event read uses ``?`` binds and the exact positional tuple."""
    since, until = _window()
    cursor = ScriptedCursor(rows=[("e-1", since + timedelta(minutes=1), 1)])
    repo = Db2KronosRepository()
    series = await repo.recall_series(_tx(cursor), namespace="root", since=since, until=until)

    assert series.source == "events"
    assert [row.memory_id for row in series.rows] == ["e-1"]
    sql = cursor.executed[0][0]
    assert "FROM memory_recall_log" in sql
    assert "FETCH FIRST ? ROWS ONLY" in sql
    assert _sql_binds(sql) == set(), f"native SQL must not use :name binds: {sql}"
    assert _sql_placeholder_count(sql) == 4, f"native SQL must use four ? positional binds: {sql}"
    assert cursor.executed[0][1] == ("root", since, until, 10_001)


def test_db2_compat_backend_uses_db2_missing_table_fallback() -> None:
    """Compat Db2Backend wires the Db2 repository, not Oracle ORA matching."""
    backend = Db2Backend(pool=object(), settings=SimpleNamespace())
    assert type(backend._kronos_repo) is Db2KronosRepository


@pytest.mark.asyncio
async def test_db2_native_missing_table_maps_sqlstate_42704() -> None:
    """SQLSTATE 42704 on the Db2 event probe falls back; other errors raise."""

    class _Db2Missing(Exception):
        def __init__(self) -> None:
            super().__init__("SQL0204N ... SQLSTATE=42704")
            self.sqlstate = "42704"
            self.sqlcode = -204

    repo = Db2KronosRepository()
    assert (
        await repo._read_event_rows(
            _tx(ScriptedCursor(error=_Db2Missing())), namespace="r", start=None, end=None, cap=1
        )
        is None
    )
    with pytest.raises(Exception, match="SQLCODE=-99999"):
        await repo._read_event_rows(
            _tx(ScriptedCursor(error=Exception("SQLCODE=-99999"))), namespace="r", start=None, end=None, cap=1
        )


def test_both_repositories_satisfy_the_abc() -> None:
    """No abstract method is left unimplemented on either repository."""
    assert not OracleKronosRepository.__abstractmethods__
    assert not Db2KronosRepository.__abstractmethods__
    assert issubclass(OracleKronosRepository, KronosRepository)
    assert issubclass(Db2KronosRepository, OracleKronosRepository)


@pytest.mark.asyncio
async def test_read_paths_close_their_cursors() -> None:
    """Both reads close the cursor, including the counters fallback."""
    since, until = _window()

    class _Missing(Exception):
        def __init__(self) -> None:
            super().__init__("ORA-00942: table or view does not exist")

    oracle = OracleKronosRepository()
    event_cursor = ScriptedCursor(error=_Missing())
    counter_cursor = ScriptedCursor(rows=_counter_rows())
    await oracle._read_event_rows(_tx(event_cursor), namespace="r", start=since, end=until, cap=1)
    assert event_cursor.closed is True
    await oracle._read_counter_rows(_tx(counter_cursor), namespace="r", start=since, end=until, cap=10)
    assert counter_cursor.closed is True

    db2 = Db2KronosRepository()
    db2_cursor = ScriptedCursor(rows=_counter_rows())
    await db2._read_counter_rows(_tx(db2_cursor), namespace="r", start=since, end=until, cap=10)
    assert db2_cursor.closed is True
