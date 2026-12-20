"""Oracle revision-fenced embedding mutation tests (CROSS-T02, driver-free).

These unit tests pin the ``set_memory_embedding_if_revision`` /
``clear_memory_embedding_if_revision`` contract on the Oracle backend without a
live Oracle instance:

* the fence match is read with ``SELECT ... FOR UPDATE`` (the exclusive row
  lock is the atomicity primitive that keeps the revision stable across the
  subsequent write);
* the ``UPDATE`` carries the *same* fence predicate in its ``WHERE`` clause;
* the result comes from the probe, not from ``cursor.rowcount`` — a re-apply
  of an identical vector affects 0 rows, which must still report ``True`` on a
  fence match and ``False`` on a fence miss.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence import oracle as oracle_module


class _FakeCursor:
    """Async cursor stand-in that records SQL + params and serves one row."""

    def __init__(self, rows: list[Any]) -> None:
        self._rows = list(rows)
        self.executed: list[tuple[str, Any]] = []
        self.rowcount = 0  # identical-value UPDATE: 0 affected rows
        self.closed = False

    async def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((sql, params))

    async def fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    async def close(self) -> None:
        self.closed = True


class _FakeConnection:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor


class _Tx:
    def __init__(self, conn: _FakeConnection) -> None:
        self.conn = conn


def _repo() -> Any:
    return oracle_module.OracleMemoryRepository()


def _sql(call: tuple[str, Any]) -> str:
    return " ".join(str(call[0]).split()).lower()


@pytest.mark.asyncio
async def test_oracle_set_fenced_true_on_match_despite_zero_rowcount() -> None:
    """A fence match reports True even though the identical-value UPDATE is 0 rows."""
    cursor = _FakeCursor(rows=[{"id": "mem1"}])  # probe finds the live revision
    repo = _repo()

    result = await repo.set_memory_embedding_if_revision(
        _Tx(_FakeConnection(cursor)),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is True
    assert len(cursor.executed) == 2
    probe_sql, probe_params = cursor.executed[0]
    write_sql, write_params = cursor.executed[1]
    p = _sql((probe_sql, probe_params))
    w = _sql((write_sql, write_params))
    assert "select id from memories" in p
    assert "for update" in p
    assert "content_hash = :rev" in p and "deleted_at is null" in p
    assert "update memories set embedding = to_vector(:vec)" in w
    # The write carries the SAME fence predicate, not a weaker one.
    assert "content_hash = :rev" in w and "deleted_at is null" in w
    assert probe_params == {"id": "mem1", "rev": "rev-1"}
    assert write_params["id"] == "mem1" and write_params["rev"] == "rev-1"


@pytest.mark.asyncio
async def test_oracle_set_fenced_false_on_miss_writes_nothing() -> None:
    """A fence miss reports False and never issues the UPDATE."""
    cursor = _FakeCursor(rows=[None])  # probe finds no matching live row
    repo = _repo()

    result = await repo.set_memory_embedding_if_revision(
        _Tx(_FakeConnection(cursor)),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is False
    assert len(cursor.executed) == 1, "a fenced-out set must not run the UPDATE"


@pytest.mark.asyncio
async def test_oracle_clear_fenced_true_on_match_despite_zero_rowcount() -> None:
    """A matching clear reports True even when the embedding was already NULL."""
    cursor = _FakeCursor(rows=[{"id": "mem1"}])  # probe finds the live revision
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _Tx(_FakeConnection(cursor)),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is True
    probe_sql, probe_params = cursor.executed[0]
    write_sql, write_params = cursor.executed[1]
    p = _sql((probe_sql, probe_params))
    w = _sql((write_sql, write_params))
    assert "for update" in p
    assert "content_hash = :rev" in p and "deleted_at is null" in p
    assert "update memories set embedding = null" in w
    # Same fence predicate on the write -> no weaker WHERE than the probe.
    assert "content_hash = :rev" in w and "deleted_at is null" in w
    assert probe_params == {"id": "mem1", "rev": "rev-1"}
    assert write_params == {"id": "mem1", "rev": "rev-1"}


@pytest.mark.asyncio
async def test_oracle_clear_fenced_false_on_miss_writes_nothing() -> None:
    """A fenced-out clear reports False and never issues the UPDATE."""
    cursor = _FakeCursor(rows=[None])
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _Tx(_FakeConnection(cursor)),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is False
    assert len(cursor.executed) == 1, "a fenced-out clear must not run the UPDATE"
