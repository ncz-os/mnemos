"""Unit tests for the Postgres revision-fenced embedding mutations (CROSS-T02).

The ABC contract for ``set_memory_embedding_if_revision`` and
``clear_memory_embedding_if_revision`` is: **True means the fence matched**,
not that a value changed. The Postgres backend reads the fence with
``SELECT ... FOR UPDATE`` first and derives the result from that probe — so an
already-NULL clear, or a re-apply of an identical vector, still reports
``True`` when the revision matches. These tests pin both idempotent cases to
``True`` and the genuine fence-miss case to ``False``.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence.postgres import PostgresMemoryRepository, PostgresTransaction


class _FakeAsyncpgConn:
    """Records executed statements and serves a scripted ``fetchrow`` sequence."""

    def __init__(self, fetchrow_results: list[Any]) -> None:
        self._fetchrow_results = list(fetchrow_results)
        self.fetched: list[tuple[str, tuple[Any, ...]]] = []
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchrow(self, sql: str, *params: Any) -> Any:
        self.fetched.append((" ".join(sql.split()), params))
        return self._fetchrow_results.pop(0)

    async def execute(self, sql: str, *params: Any) -> str:
        self.executed.append((" ".join(sql.split()), params))
        # Worst case for the old rowcount-based implementation: Oracle/pg both
        # can affect 0 rows on an identical-value write; the result must not
        # depend on this.
        return "UPDATE 0"


def _tx(conn: _FakeAsyncpgConn) -> PostgresTransaction:
    return PostgresTransaction(conn, tx=object())


@pytest.mark.asyncio
async def test_set_reapply_of_identical_vector_reports_fence_match() -> None:
    """A matching revision with an unchanged vector is a match, not a miss."""
    conn = _FakeAsyncpgConn(fetchrow_results=[{"id": "mem1"}])
    repo = PostgresMemoryRepository()

    result = await repo.set_memory_embedding_if_revision(
        _tx(conn), "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1"
    )

    assert result is True
    assert len(conn.fetched) == 1
    probe, probe_params = conn.fetched[0]
    assert probe.lower().startswith("select id from memories")
    assert "for update" in probe.lower()
    assert "content_hash = $2" in probe
    assert "deleted_at is null" in probe.lower()
    assert probe_params == ("mem1", "rev-1")
    assert len(conn.executed) == 1
    write, write_params = conn.executed[0]
    assert write.lower().startswith("update memories set embedding = $1::vector")
    assert write_params[1:] == ("mem1", "rev-1")


@pytest.mark.asyncio
async def test_set_fence_miss_reports_false_and_skips_write() -> None:
    """No row under the fence -> False, and no UPDATE is attempted."""
    conn = _FakeAsyncpgConn(fetchrow_results=[None])
    repo = PostgresMemoryRepository()

    result = await repo.set_memory_embedding_if_revision(
        _tx(conn), "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1"
    )

    assert result is False
    assert conn.executed == [], "a fenced-out write must not touch the row"


@pytest.mark.asyncio
async def test_clear_of_already_null_row_reports_fence_match() -> None:
    """Clearing an already-NULL vector under a matching revision is True."""
    conn = _FakeAsyncpgConn(fetchrow_results=[{"id": "mem1"}])
    repo = PostgresMemoryRepository()

    result = await repo.clear_memory_embedding_if_revision(
        _tx(conn), "mem1", expected_revision="rev-1"
    )

    assert result is True
    assert len(conn.fetched) == 1
    probe, probe_params = conn.fetched[0]
    assert probe.lower().startswith("select id from memories")
    assert "for update" in probe.lower()
    assert probe_params == ("mem1", "rev-1")
    assert len(conn.executed) == 1
    clear, clear_params = conn.executed[0]
    assert clear.lower().startswith("update memories set embedding = null")
    assert clear_params == ("mem1", "rev-1")


@pytest.mark.asyncio
async def test_clear_fence_miss_reports_false_and_skips_update() -> None:
    """No row under the fence -> False, and no UPDATE is attempted."""
    conn = _FakeAsyncpgConn(fetchrow_results=[None])
    repo = PostgresMemoryRepository()

    result = await repo.clear_memory_embedding_if_revision(
        _tx(conn), "mem1", expected_revision="rev-1"
    )

    assert result is False
    assert conn.executed == [], "a fenced-out clear must not touch the row"
