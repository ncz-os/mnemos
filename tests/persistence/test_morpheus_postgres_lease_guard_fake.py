"""PostgreSQL MORPHEUS rollback lease guard tests without a live server."""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.domain.morpheus.runner import rollback_run
from mnemos.persistence.morpheus_jobs import MorpheusExecutionActive as PostgresExecutionActive
from mnemos.persistence.postgres import PostgresMorpheusRepository, PostgresTransaction


class _RecordingConn:
    def __init__(self, row: Any):
        self.row = row
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.calls.append((sql, args))
        highest = max((int(value) for value in re.findall(r"\$(\d+)", sql)), default=0)
        assert highest == len(args)
        return self.row


@pytest.mark.asyncio
@pytest.mark.parametrize("row, expected", [(None, False), ({"run_id": "id"}, True)])
async def test_postgres_rollback_guard_uses_live_clock_and_locks_row(row, expected):
    conn = _RecordingConn(row)
    tx = PostgresTransaction(conn, SimpleNamespace())

    result = await PostgresMorpheusRepository().rollback_blocked_by_live_lease(tx, "run-id")

    assert result is expected
    sql, args = conn.calls[0]
    assert "expires_at > clock_timestamp()" in sql
    assert "FOR UPDATE" in sql
    assert args == ("run-id",)


@pytest.mark.asyncio
async def test_postgres_rollback_lease_refusal_keeps_advisory_exception_type():
    class Repository:
        supports_queue = False

        async def rollback_blocked_by_live_lease(self, tx, run_id):
            return True

    class Backend:
        supports_morpheus_lease_rollback = True
        morpheus = Repository()

        @asynccontextmanager
        async def transactional(self):
            yield SimpleNamespace()

    with pytest.raises(PostgresExecutionActive):
        await rollback_run(Backend(), "00000000-0000-0000-0000-000000000001")
