"""Unit tests for the Oracle revision-fenced embedding mutations (CROSS-T02).

The ABC contract for ``set_memory_embedding_if_revision`` and
``clear_memory_embedding_if_revision`` is: **True means the fence matched**,
not that a value changed. Oracle reports ``cursor.rowcount == 0`` when an
``UPDATE`` assigns an identical vector (re-apply) or NULLs an already-NULL
column (idempotent clear). An implementation that returns ``rowcount > 0``
would therefore misreport a matching revision as a fence miss, and the
post-PATCH re-embed path would leave a stale vector in place.

The Oracle backend reads the fence with ``SELECT ... FOR UPDATE`` first and
derives the result from that probe, matching Db2/MySQL/MariaDB. These tests
pin the two idempotent cases (identical write, already-cleared clear) to
``True`` and the genuine fence-miss case to ``False``.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence.oracle import OracleMemoryRepository


class _FakeCursor:
    """Records executed SQL and serves a scripted ``fetchone`` sequence."""

    def __init__(self, fetchone_results: list[Any]) -> None:
        self._fetchone_results = list(fetchone_results)
        self.executed: list[tuple[str, Any]] = []
        # Oracle reports 0 affected rows on an identical-value UPDATE / a
        # clear of an already-NULL column. The default is that worst case so
        # the tests prove the implementation ignores rowcount.
        self.rowcount = 0

    async def execute(self, sql: str, params: Any = None) -> None:
        self.executed.append((" ".join(sql.split()), params))

    async def fetchone(self) -> Any:
        return self._fetchone_results.pop(0)

    async def close(self) -> None:
        self.rowcount = 0


class _FakeConn:
    def __init__(self, cursor: _FakeCursor) -> None:
        self._cursor = cursor

    def cursor(self) -> _FakeCursor:
        return self._cursor


class _FakeTx:
    def __init__(self, cursor: _FakeCursor) -> None:
        self.conn = _FakeConn(cursor)


def _sqls(cur: _FakeCursor) -> list[str]:
    return [sql for sql, _ in cur.executed]


@pytest.mark.asyncio
async def test_set_reapply_of_identical_vector_reports_fence_match() -> None:
    """A matching revision with an unchanged vector is a match, not a miss.

    Oracle's UPDATE affects 0 rows, yet the row exists under the fence, so
    the method must return True and let the caller keep the (already
    current) vector.
    """
    # Probe finds the row under the fence.
    cur = _FakeCursor(fetchone_results=[("mem1",)])
    repo = OracleMemoryRepository()

    result = await repo.set_memory_embedding_if_revision(
        _FakeTx(cur), "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1"
    )

    assert result is True
    statements = _sqls(cur)
    assert len(statements) == 2, "probe then write"
    probe, write = statements
    assert probe.lower().startswith("select id from memories")
    assert "for update" in probe.lower()
    assert "content_hash = :rev" in probe
    assert "deleted_at is null" in probe.lower()
    assert write.lower().startswith("update memories set embedding = to_vector")
    assert "content_hash = :rev" in write


@pytest.mark.asyncio
async def test_set_fence_miss_reports_false_and_skips_write() -> None:
    """No row under the fence -> False, and no UPDATE is attempted."""
    cur = _FakeCursor(fetchone_results=[None])
    repo = OracleMemoryRepository()

    result = await repo.set_memory_embedding_if_revision(
        _FakeTx(cur), "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1"
    )

    assert result is False
    assert len(_sqls(cur)) == 1, "a fenced-out write must not touch the row"


@pytest.mark.asyncio
async def test_clear_of_already_null_row_reports_fence_match() -> None:
    """Clearing an already-NULL vector under a matching revision is True.

    Oracle affects 0 rows for ``SET embedding = NULL`` on a row that is
    already NULL, but the fence matched, so the clear must report True.
    """
    cur = _FakeCursor(fetchone_results=[("mem1",)])
    repo = OracleMemoryRepository()

    result = await repo.clear_memory_embedding_if_revision(
        _FakeTx(cur), "mem1", expected_revision="rev-1"
    )

    assert result is True
    statements = _sqls(cur)
    assert len(statements) == 2, "probe then clear"
    probe, clear = statements
    assert probe.lower().startswith("select id from memories")
    assert "for update" in probe.lower()
    assert clear.lower().startswith("update memories set embedding = null")
    assert "content_hash = :rev" in clear


@pytest.mark.asyncio
async def test_clear_fence_miss_reports_false_and_skips_update() -> None:
    """No row under the fence -> False, and no UPDATE is attempted."""
    cur = _FakeCursor(fetchone_results=[None])
    repo = OracleMemoryRepository()

    result = await repo.clear_memory_embedding_if_revision(
        _FakeTx(cur), "mem1", expected_revision="rev-1"
    )

    assert result is False
    assert len(_sqls(cur)) == 1, "a fenced-out clear must not touch the row"
