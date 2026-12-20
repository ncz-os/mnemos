"""Postgres revision-fenced embedding mutation tests (CROSS-T02, driver-free).

These unit tests pin the ``set_memory_embedding_if_revision`` /
``clear_memory_embedding_if_revision`` contract on the Postgres backend without
a live Postgres instance:

* the fence match is read with ``SELECT ... FOR UPDATE`` (the exclusive row
  lock is the atomicity primitive that keeps the revision stable across the
  subsequent write);
* the ``UPDATE`` carries the *same* fence predicate in its ``WHERE`` clause;
* the result comes from the probe, not from the ``UPDATE`` command tag —
  a re-apply of an identical vector can report 0 affected rows, which must
  still report ``True`` on a fence match and ``False`` on a fence miss.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence import postgres as pg_module


class _FakeConn:
    """asyncpg-style connection recording ``fetchval`` / ``execute`` calls."""

    def __init__(self, probe_value: Any) -> None:
        self._probe_value = probe_value
        self.fetchval_calls: list[tuple[str, tuple]] = []
        self.execute_calls: list[tuple[str, tuple]] = []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.fetchval_calls.append((sql, args))
        return self._probe_value

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.fetchval_calls.append((sql, args))
        return None if self._probe_value is None else {"id": self._probe_value}

    async def execute(self, sql: str, *args: Any) -> str:
        self.execute_calls.append((sql, args))
        # A no-op UPDATE's command tag: the result must NOT be derived from it.
        return "UPDATE 0"


def _tx(conn: _FakeConn) -> Any:
    return pg_module.PostgresTransaction(conn, None)


def _repo() -> Any:
    return pg_module.PostgresMemoryRepository()


def _sql(statement: str) -> str:
    return " ".join(statement.split()).lower()


@pytest.mark.asyncio
async def test_postgres_set_fenced_true_on_match_despite_zero_update_tag() -> None:
    """A fence match reports True even though the UPDATE affects 0 rows."""
    conn = _FakeConn(probe_value="mem1")  # probe finds the live revision
    repo = _repo()
    repo._expected_embedding_dim = 3

    result = await repo.set_memory_embedding_if_revision(
        _tx(conn),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is True
    assert len(conn.fetchval_calls) == 1
    probe_sql, probe_params = conn.fetchval_calls[0]
    p = _sql(probe_sql)
    assert "for update" in p
    assert "content_hash = $2" in p and "deleted_at is null" in p
    assert probe_params == ("mem1", "rev-1")

    assert len(conn.execute_calls) == 1
    write_sql, write_params = conn.execute_calls[0]
    w = _sql(write_sql)
    assert "update memories set embedding = $1::vector" in w
    # The write carries the SAME fence predicate, not a weaker one.
    assert "content_hash = $3" in w and "deleted_at is null" in w
    assert write_params == (conn.execute_calls[0][1][0], "mem1", "rev-1")


@pytest.mark.asyncio
async def test_postgres_set_fenced_false_on_miss_writes_nothing() -> None:
    """A fence miss reports False and never issues the UPDATE."""
    conn = _FakeConn(probe_value=None)  # probe finds no matching live row
    repo = _repo()
    repo._expected_embedding_dim = 3

    result = await repo.set_memory_embedding_if_revision(
        _tx(conn),
        "mem1",
        [0.1, 0.2, 0.3],
        expected_revision="rev-1",
    )

    assert result is False
    assert conn.execute_calls == [], "a fenced-out set must not run the UPDATE"


@pytest.mark.asyncio
async def test_postgres_set_empty_embedding_is_noop_before_probe() -> None:
    """The ABC's empty-vector no-op never reaches the probe or the serializer."""
    conn = _FakeConn(probe_value="mem1")
    repo = _repo()
    repo._expected_embedding_dim = 3

    result = await repo.set_memory_embedding_if_revision(
        _tx(conn),
        "mem1",
        [],
        expected_revision="rev-1",
    )

    assert result is False
    assert conn.fetchval_calls == []
    assert conn.execute_calls == []


@pytest.mark.asyncio
async def test_postgres_clear_fenced_true_on_match_despite_zero_update_tag() -> None:
    """A matching clear reports True even when the embedding was already NULL."""
    conn = _FakeConn(probe_value="mem1")  # probe finds the live revision
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _tx(conn),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is True
    probe_sql, probe_params = conn.fetchval_calls[0]
    p = _sql(probe_sql)
    assert "for update" in p
    assert "content_hash = $2" in p and "deleted_at is null" in p
    assert probe_params == ("mem1", "rev-1")

    write_sql, write_params = conn.execute_calls[0]
    w = _sql(write_sql)
    assert "update memories set embedding = null" in w
    # Same fence predicate on the write -> no weaker WHERE than the probe.
    assert "content_hash = $2" in w and "deleted_at is null" in w
    assert write_params == ("mem1", "rev-1")


@pytest.mark.asyncio
async def test_postgres_clear_fenced_false_on_miss_writes_nothing() -> None:
    """A fenced-out clear reports False and never issues the UPDATE."""
    conn = _FakeConn(probe_value=None)
    repo = _repo()

    result = await repo.clear_memory_embedding_if_revision(
        _tx(conn),
        "mem1",
        expected_revision="rev-1",
    )

    assert result is False
    assert conn.execute_calls == [], "a fenced-out clear must not run the UPDATE"
