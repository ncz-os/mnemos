"""Db2 revision-fenced embedding mutation tests (CROSS-T02, driver-free).

These unit tests pin the ``set_memory_embedding_if_revision`` /
``clear_memory_embedding_if_revision`` contract on the Db2 backend without a
live Db2 instance:

* the fence match is read with ``SELECT ... FOR UPDATE`` (the exclusive row
  lock is the atomicity primitive that keeps the revision stable across the
  subsequent write);
* the ``UPDATE`` carries the *same* fence predicate in its ``WHERE`` clause;
* the result comes from the probe, not ``cursor.rowcount`` — Db2 reports 0
  affected rows for an identical-value UPDATE, which must still report
  ``True`` on a fence match and ``False`` on a fence miss.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence import db2 as db2_module


class _FakeAsyncCursor:
    """Async cursor stand-in that records SQL + params and serves one row."""

    def __init__(self, rows: list[tuple[Any, ...] | None]) -> None:
        self._rows = list(rows)
        self.executed: list[tuple[str, tuple | None]] = []
        self.rowcount = 0  # identical-value UPDATE: 0 affected rows
        self.closed = False

    async def execute(self, sql: str, params: tuple | None = None) -> None:
        self.executed.append((sql, params))

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    async def close(self) -> None:
        self.closed = True


class _FakeAsyncConnection:
    """Minimal connection whose ``cursor()`` is async; ``_conn`` absent so the
    backend takes its async path rather than the sync-connection fast path."""

    def __init__(self, cursor: _FakeAsyncCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeAsyncCursor:
        return self._cursor


class _Tx:
    def __init__(self, conn: _FakeAsyncConnection) -> None:
        self.conn = conn


def _repo() -> Any:
    return db2_module.Db2MemoryRepository()


def _sql(call: tuple[str, tuple | None]) -> str:
    return " ".join(str(call[0]).split()).lower()


@pytest.mark.asyncio
async def test_db2_set_fenced_true_on_match_despite_zero_rowcount() -> None:
    """A fence match reports True even though the identical-value UPDATE is 0 rows."""
    cursor = _FakeAsyncCursor(rows=[("mem1",)])  # probe finds the live revision
    repo = _repo()
    repo._expected_embedding_dim = 3

    result = await repo.set_memory_embedding_if_revision(
        _Tx(_FakeAsyncConnection(cursor)),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is True
    probe_sql, probe_params = cursor.executed[0]
    write_sql, write_params = cursor.executed[1]
    p = " ".join(probe_sql.split()).lower()
    w = " ".join(write_sql.split()).lower()
    assert "for update" in p
    assert "content_hash = ?" in p and "deleted_at is null" in p
    assert "update memories set embedding" in w
    # The write carries the SAME fence predicate, not a weaker one.
    assert "content_hash = ?" in w and "deleted_at is null" in w
    assert probe_params == ("mem1", "rev-1")
    assert write_params[1] == "mem1" and write_params[2] == "rev-1"


@pytest.mark.asyncio
async def test_db2_set_fenced_false_on_miss_writes_nothing() -> None:
    """A fence miss reports False and never issues the UPDATE."""
    cursor = _FakeAsyncCursor(rows=[None])  # probe finds no matching live row
    repo = _repo()
    repo._expected_embedding_dim = 3

    result = await repo.set_memory_embedding_if_revision(
        _Tx(_FakeAsyncConnection(cursor)),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is False
    assert len(cursor.executed) == 1, "a fenced-out set must not run the UPDATE"


@pytest.mark.asyncio
async def test_db2_clear_fenced_true_on_match_despite_zero_rowcount() -> None:
    """A matching clear reports True even when the embedding was already NULL."""
    cursor = _FakeAsyncCursor(rows=[("mem1",)])  # probe finds the live revision
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _Tx(_FakeAsyncConnection(cursor)),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is True
    probe_sql, probe_params = cursor.executed[0]
    write_sql, write_params = cursor.executed[1]
    p = " ".join(probe_sql.split()).lower()
    w = " ".join(write_sql.split()).lower()
    assert "for update" in p
    assert "content_hash = ?" in p and "deleted_at is null" in p
    assert "update memories set embedding = null" in w
    # Same fence predicate on the write -> no weaker WHERE than the probe.
    assert "content_hash = ?" in w and "deleted_at is null" in w
    assert probe_params == ("mem1", "rev-1")
    assert write_params == ("mem1", "rev-1")


@pytest.mark.asyncio
async def test_db2_clear_fenced_false_on_miss_writes_nothing() -> None:
    """A fenced-out clear reports False and never issues the UPDATE."""
    cursor = _FakeAsyncCursor(rows=[None])
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _Tx(_FakeAsyncConnection(cursor)),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is False
    assert len(cursor.executed) == 1, "a fenced-out clear must not run the UPDATE"
