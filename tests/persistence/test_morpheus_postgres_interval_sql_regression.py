"""PostgreSQL MORPHEUS interval arithmetic and projection regression tests.

These are the SQL-shape regressions the codex review found on the
``hv/lane-c-hive-feat-crosst36-codex-fix-20261215c-r2-onto-11bb38ee``
branch, pinned here without a live server.

The three defects were all the same family of mistake: rewriting a
numeric-second/numeric-hour parameter as ``$n::interval`` and then
multiplying it by ``INTERVAL '1 second'``. PostgreSQL has no
``interval * interval`` operator, so every one of those statements
raised at runtime; the sweep additionally changed its unit from hours
to seconds, which would have narrowed the reclaim window by a factor of
3600 even had the arithmetic parsed.

The canonical forms are therefore pinned here:

* the sweep window stays in HOURS -- ``$1::double precision * INTERVAL
  '1 hour'`` -- because ``sweep_orphan_runs`` receives
  ``threshold_hours``;
* the lease deadline stays in SECONDS -- ``$4::double precision *
  INTERVAL '1 second'`` -- because ``lease_seconds`` is a number of
  seconds;
* ``group_id`` stays in the ``fetch_memory_by_id`` projection, because
  the PINAKES compiler assembles a source's permission document from
  the real permission columns and every other engine carries it.
"""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.postgres import (
    PostgresMemoryRepository,
    PostgresMorpheusRepository,
    PostgresTransaction,
)

#: ``$n::interval * INTERVAL '...'`` -- PostgreSQL has no ``interval *
#: interval`` operator, so this raises at runtime.
_INTERVAL_TIMES_INTERVAL = re.compile(r"\$\d+::interval\s*\*\s*INTERVAL")

_RUN_ID = "11111111-1111-1111-1111-111111111111"
_OWNER = "worker"
_TOKEN = "tok"


class _RecordingConn:
    """Records the SQL a repository issues, without a live server.

    The responses are keyed off the statement so each repository call
    reaches the branch it would reach against a live server: the claim
    path finds a queued run, grants the lease, and updates the phase.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def _record(self, sql: str, args: tuple[Any, ...]) -> None:
        self.calls.append((sql, args))
        highest = max((int(value) for value in re.findall(r"\$(\d+)", sql)), default=0)
        assert highest == len(args), f"SQL has highest placeholder ${highest} but received {len(args)} arguments: {sql}"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self._record(sql, args)
        return []

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self._record(sql, args)
        if "FROM morpheus_runs WHERE status = 'running'" in sql:
            return {"id": _RUN_ID, "config": {"durable_queue": True}}
        if "SELECT owner, token FROM morpheus_run_leases" in sql:
            return {"owner": _OWNER, "token": _TOKEN}
        if "FROM morpheus_run_leases" in sql:
            return {"?column?": 1}
        return None

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self._record(sql, args)
        if "INSERT INTO morpheus_run_leases" in sql:
            return _RUN_ID
        if "FROM morpheus_run_leases WHERE expires_at > clock_timestamp() LIMIT 1" in sql:
            # No live lease holds the single execution slot.
            return None
        return None

    async def execute(self, sql: str, *args: Any) -> str:
        self._record(sql, args)
        if sql.lstrip().upper().startswith("DELETE"):
            return "DELETE 1"
        return "UPDATE 1"


def _tx(conn: _RecordingConn) -> PostgresTransaction:
    return PostgresTransaction(conn, SimpleNamespace())


# ── Finding 1: the ``group_id`` projection ───────────────────────────────────


@pytest.mark.asyncio
async def test_fetch_memory_by_id_projection_carries_group_id():
    """The projection must carry ``group_id`` like every other engine.

    The PINAKES compiler builds a source's permission document from the
    real permission columns; a projection without ``group_id`` leaves
    that document undeterminable on Postgres, which diverges from
    mysql/oracle/db2/sqlite that all carry the column.
    """
    conn = _RecordingConn()
    repo = PostgresMemoryRepository()

    await repo.fetch_memory_by_id(_tx(conn), "mem-1")

    sql, args = conn.calls[0]
    assert "permission_mode, group_id" in sql, sql
    assert "FROM memories WHERE id = $1" in sql
    assert args == ("mem-1",)


# ── Finding 2: the orphan-sweep window stays in hours ───────────────────────


@pytest.mark.asyncio
async def test_sweep_orphan_runs_keeps_the_hour_threshold():
    """``sweep_orphan_runs`` receives hours, so the SQL must scale hours.

    A seconds-based window would narrow the reclaim window by 3600x, and
    the ``interval * interval`` form would not parse at all.
    """
    conn = _RecordingConn()
    repo = PostgresMorpheusRepository()

    await repo.sweep_orphan_runs(_tx(conn), threshold_hours=2.5)

    sql, args = conn.calls[0]
    assert "started_at < NOW() - ($1::double precision * INTERVAL '1 hour')" in sql, sql
    assert "INTERVAL '1 second'" not in sql, sql
    assert not _INTERVAL_TIMES_INTERVAL.search(sql), sql
    # The threshold is a float number of hours, not an interval.
    assert args[0] == pytest.approx(2.5)
    assert isinstance(args[0], float)


# ── Finding 3: the lease deadline stays in seconds ──────────────────────────


@pytest.mark.asyncio
async def test_claim_next_run_writes_the_lease_deadline_in_seconds():
    """``lease_seconds`` is a number of seconds, so the SQL scales seconds."""
    conn = _RecordingConn()
    repo = PostgresMorpheusRepository()

    claimed = await repo.claim_next_run(_tx(conn), owner=_OWNER, lease_seconds=60)

    assert claimed is not None
    insert_sql = next(sql for sql, _args in conn.calls if "INSERT INTO morpheus_run_leases" in sql)
    assert "clock_timestamp() + $4::double precision * INTERVAL '1 second'" in insert_sql, insert_sql
    assert not _INTERVAL_TIMES_INTERVAL.search(insert_sql), insert_sql


@pytest.mark.asyncio
async def test_heartbeat_run_re_anchors_the_lease_deadline_in_seconds():
    """The heartbeat re-anchors the same deadline; it must use the same form."""
    conn = _RecordingConn()
    repo = PostgresMorpheusRepository()

    assert await repo.heartbeat_run(_tx(conn), _RUN_ID, owner=_OWNER, token=_TOKEN, lease_seconds=60) is True

    update_sql = next(sql for sql, _args in conn.calls if sql.lstrip().startswith("UPDATE morpheus_run_leases"))
    assert "clock_timestamp() + $4::double precision * INTERVAL '1 second'" in update_sql, update_sql
    assert not _INTERVAL_TIMES_INTERVAL.search(update_sql), update_sql


@pytest.mark.asyncio
async def test_lease_statements_never_multiply_two_intervals():
    """No Postgres MORPHEUS statement may use ``interval * interval``.

    PostgreSQL has no such operator, so the statement fails at
    runtime -- this sweep guards every statement the lease queue
    issues, not just the two named in the review.
    """
    conn = _RecordingConn()
    repo = PostgresMorpheusRepository()
    tx = _tx(conn)

    await repo.claim_next_run(tx, owner=_OWNER, lease_seconds=60)
    await repo.heartbeat_run(tx, _RUN_ID, owner=_OWNER, token=_TOKEN, lease_seconds=60)
    await repo.release_run(tx, _RUN_ID, owner=_OWNER, token=_TOKEN)
    await repo.verify_execution_lease(tx, _RUN_ID, owner=_OWNER, token=_TOKEN)
    await repo.rollback_blocked_by_lease(tx, _RUN_ID)

    offenders = [sql for sql, _args in conn.calls if _INTERVAL_TIMES_INTERVAL.search(sql)]
    assert offenders == [], offenders
