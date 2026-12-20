"""Fake-based unit tests for the Oracle MORPHEUS lease queue.

No ``oracledb`` driver and no live Oracle server are needed. A recording
fake connection answers the small statement vocabulary the queue methods
use, so the tests pin the contract locally:

* queue flag advertised, expired leases visible only by expiry,
  heartbeat extends a live lease and refuses a dead one;
* claim inserts the lease row and promotes the run phase in one
  transaction window, serialised through ``LOCK TABLE``, and a live
  lease blocks a second claimer;
* the emitted SQL is Oracle-correct: ``FETCH FIRST 1 ROW ONLY FOR UPDATE
  SKIP LOCKED`` (ORA-02014 forbids FOR UPDATE over an inline view with
  ROWNUM/ORDER BY), ``:name`` binds, and EVERY lease clock read — the
  busy probe, the lease INSERT expiry, the heartbeat extension and
  liveness check, the live-only release, and both liveness predicates —
  reads the UTC-normalised database clock
  (``CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)``). No lease
  statement binds a client-side ``datetime.now`` instant, and no lease
  clock read may fall back to a bare session-timezone ``SYSTIMESTAMP``.

There is no live-Oracle arm of this contract: Oracle queue coverage is
mock-only until a live-Oracle fixture exists.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from mnemos.persistence.base import Transaction
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    MorpheusQueue,
)
from mnemos.persistence.oracle import OracleMorpheusRepository


class _FakeSyncCursor:
    """Minimal oracledb-shaped cursor over two in-memory tables."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]], calls: list[dict[str, Any]]) -> None:
        self._tables = tables
        self._calls = calls
        self.description: tuple[tuple[str], ...] | list[tuple[str]] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def _now(self) -> datetime:
        # The fake clock stands in for the DATABASE clock: every expiry
        # computation and liveness comparison in the implementation is
        # evaluated in SQL, and the fake evaluates those SQL expressions
        # against this clock. No lease statement binds a worker-side
        # instant, so this is the only clock the lease contract sees.
        return datetime.now()

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        params = dict(params or {})
        self._calls.append({"sql": sql, "params": params})
        upper = sql.upper()
        runs = self._tables["morpheus_runs"]
        leases = self._tables["morpheus_run_leases"]
        now = self._now()

        def col_names(names: list[str]) -> None:
            self.description = tuple((n,) for n in names)

        if upper.startswith("LOCK TABLE"):
            # Table-level claim serialization; no result set.
            self.description = None
            self._rows = []
            self.rowcount = -1
            return
        if "FROM MORPHEUS_RUN_LEASES WHERE EXPIRES_AT >" in upper and "RUN_ID" not in upper:
            # Busy probe: any live lease blocks a second claimer. The
            # liveness clause must read the same UTC-normalised database
            # clock as every other lease comparison, not a bare
            # session-timezone SYSTIMESTAMP.
            assert (
                "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)" in sql
            ), f"busy probe must normalise the DB clock to naive UTC: {sql!r}"
            live = [r for r in leases if r["expires_at"] > now]
            col_names(["1"])
            self._rows = [(1,) for _ in live[:1]]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT ID, CONFIG FROM MORPHEUS_RUNS"):
            queued = sorted(
                [r for r in runs if r["status"] == "running" and r["phase"] == QUEUED_PHASE],
                key=lambda r: (r["started_at"], r["id"]),
            )
            if "FOR UPDATE" in upper:
                # The implementation pages with FETCH FIRST 1 ROW ONLY on
                # every pass and locks with SKIP LOCKED; the fake mirrors
                # the server by serving the head of the queue only.
                assert (
                    "FETCH FIRST 1 ROW ONLY FOR UPDATE SKIP LOCKED" in upper
                ), f"candidate SELECT must page and lock: {sql!r}"
                assert "ROWNUM" not in upper, f"FOR UPDATE over ROWNUM view is ORA-02014: {sql!r}"
                # A run that still owns a lease row is not a candidate: the
                # busy probe ruled out live leases, so any leased row here
                # is stale, and the unique-violation ``continue`` would
                # otherwise re-select the same locked head run forever.
                assert "NOT EXISTS" in upper, f"candidate SELECT must exclude leased runs: {sql!r}"
                leased = {r["run_id"] for r in leases}
                queued = [r for r in queued if r["id"] not in leased]
                queued = queued[:1]
            col_names(["id", "config"])
            self._rows = [(r["id"], r["config"]) for r in queued]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT ID, CONFIG, NAMESPACE FROM MORPHEUS_RUNS"):
            col_names(["id", "config", "namespace"])
            self._rows = [
                (r["id"], r["config"], r["namespace"])
                for r in runs
                if r["status"] == "running" and r["phase"] is not None
            ]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT OWNER, TOKEN FROM MORPHEUS_RUN_LEASES"):
            # The liveness predicate is ``expires_at >
            # CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)``; the fake
            # clock stands in for that expression (see _now).
            assert (
                "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)" in sql
            ), f"verify must normalise the DB clock to naive UTC: {sql!r}"
            run_id = params["run_id"]
            col_names(["owner", "token"])
            self._rows = [(r["owner"], r["token"]) for r in leases if r["run_id"] == run_id and r["expires_at"] > now]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT 1 FROM MORPHEUS_RUN_LEASES"):
            # Same UTC-normalised clock predicate as the verify SELECT.
            assert (
                "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)" in sql
            ), f"rollback guard must normalise the DB clock to naive UTC: {sql!r}"
            run_id = params["run_id"]
            col_names(["live"])
            live = [r for r in leases if r["run_id"] == run_id and r["expires_at"] > now]
            self._rows = [(1,) for _ in live[:1]]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT") and "FROM MORPHEUS_RUNS WHERE ID" in upper:
            run_id = params["id"]
            names = [
                "id",
                "started_at",
                "finished_at",
                "status",
                "phase",
                "triggered_by",
                "window_started_at",
                "window_ended_at",
                "window_hours",
                "cluster_min_size",
                "memories_scanned",
                "clusters_found",
                "summaries_created",
                "memories_consolidated",
                "clusters_consolidated",
                "triples_extracted",
                "memories_processed_for_extraction",
                "error",
                "config",
                "namespace",
            ]
            col_names(names)
            match = [r for r in runs if r["id"] == run_id]
            self._rows = [tuple(r[n] for n in names) for r in match]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT 1 FROM MORPHEUS_RUNS WHERE ID"):
            run_id = params["id"]
            col_names(["1"])
            self._rows = [(1,) for r in runs if r["id"] == run_id]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("INSERT INTO MORPHEUS_RUN_LEASES"):
            run_id = params["run_id"]
            if any(r["run_id"] == run_id for r in leases):
                raise Exception("ORA-00001: unique constraint violated")
            # The expiry is computed in SQL from the database clock; the
            # fake evaluates the same expression against its stand-in
            # clock and binds only the lease duration.
            assert (
                "SYSTIMESTAMP" in upper and "NUMTODSINTERVAL" in upper
            ), f"lease INSERT must compute the expiry in SQL: {sql!r}"
            leases.append(
                {
                    "run_id": run_id,
                    "owner": params["owner"],
                    "token": params["token"],
                    "expires_at": now + timedelta(seconds=float(params["lease"])),
                }
            )
            col_names(["run_id"])
            self._rows = []
            self.rowcount = 1
            return
        if upper.startswith("INSERT INTO MORPHEUS_RUNS"):
            raise AssertionError("queue tests create runs via the fake helper, not SQL")
        if upper.startswith("UPDATE MORPHEUS_RUN_LEASES"):
            # The liveness comparison and the new expiry are both SQL-side
            # database-clock expressions; the fake evaluates them against
            # its stand-in clock. Both must be the UTC-normalised clock —
            # a bare session-timezone SYSTIMESTAMP would judge liveness
            # against a different frame than the writes.
            assert (
                sql.count("CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)") == 2
            ), f"heartbeat must set and compare against the UTC-normalised DB clock: {sql!r}"
            changed = 0
            for r in leases:
                if (
                    r["run_id"] == params["run_id"]
                    and r["owner"] == params["owner"]
                    and r["token"] == params["token"]
                    and r["expires_at"] > now
                ):
                    r["expires_at"] = now + timedelta(seconds=float(params["lease"]))
                    changed += 1
            col_names(["expires_at"])
            self._rows = []
            self.rowcount = changed
            return
        if upper.startswith("UPDATE MORPHEUS_RUNS SET PHASE"):
            changed = 0
            for r in runs:
                if r["id"] == params["id"] and r["phase"] == params["old_phase"]:
                    r["phase"] = params["new_phase"]
                    changed += 1
            col_names(["phase"])
            self._rows = []
            self.rowcount = changed
            return
        if upper.startswith("DELETE FROM MORPHEUS_RUN_LEASES"):
            before = len(leases)
            # The live-only release compares against the SQL-side database
            # clock; the claim cleanup path (no expiry clause) deletes
            # unconditionally.
            live_only = "EXPIRES_AT >" in upper
            if live_only:
                assert (
                    "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)" in sql
                ), f"release must read the UTC-normalised DB clock: {sql!r}"
            leases[:] = [
                r
                for r in leases
                if not (
                    r["run_id"] == params["run_id"]
                    and r["owner"] == params["owner"]
                    and r["token"] == params["token"]
                    and (r["expires_at"] > now if live_only else True)
                )
            ]
            col_names(["run_id"])
            self._rows = []
            self.rowcount = before - len(leases)
            return
        raise AssertionError(f"unexpected SQL in fake: {sql!r}")

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    async def close(self) -> None:
        return None


class _FakeConn:
    def __init__(self) -> None:
        self.tables: dict[str, list[dict[str, Any]]] = {
            "morpheus_runs": [],
            "morpheus_run_leases": [],
        }
        self.calls: list[dict[str, Any]] = []

    async def cursor(self) -> _FakeSyncCursor:
        return _FakeSyncCursor(self.tables, self.calls)


def _tx(conn: _FakeConn) -> Any:
    return SimpleNamespace(conn=conn)


def _add_run(
    conn: _FakeConn,
    run_id: str,
    *,
    phase: str = QUEUED_PHASE,
    config: dict[str, Any] | None = None,
    namespace: str | None = "alice",
) -> None:
    now = datetime.now()
    conn.tables["morpheus_runs"].append(
        {
            "id": run_id,
            "started_at": now,
            "finished_at": None,
            "status": "running",
            "phase": phase,
            "triggered_by": "api",
            "window_started_at": now,
            "window_ended_at": now,
            "window_hours": 24,
            "cluster_min_size": 3,
            "memories_scanned": 0,
            "clusters_found": 0,
            "summaries_created": 0,
            "memories_consolidated": 0,
            "clusters_consolidated": 0,
            "triples_extracted": 0,
            "memories_processed_for_extraction": 0,
            "error": None,
            "config": json.dumps({"durable_queue": True, **(config or {})}),
            "namespace": namespace,
        }
    )


def test_supports_queue_advertised() -> None:
    assert OracleMorpheusRepository.supports_queue is True


@pytest.mark.asyncio
async def test_claim_inserts_lease_and_promotes_phase() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    assert claimed is not None
    run_id, config, token = claimed
    assert run_id == "run-1"
    assert config["durable_queue"] is True
    assert token
    assert conn.tables["morpheus_runs"][0]["phase"] == CLAIMED_PHASE
    assert len(conn.tables["morpheus_run_leases"]) == 1
    assert conn.tables["morpheus_run_leases"][0]["owner"] == "w1"
    sql_text = "\n".join(call["sql"] for call in conn.calls)
    assert "FOR UPDATE SKIP LOCKED" in sql_text
    assert "FETCH FIRST 1 ROW ONLY FOR UPDATE" in sql_text
    assert "ROWNUM" not in sql_text
    assert "LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE" in sql_text
    # Oracle bind style, not positional.
    assert "?" not in sql_text


@pytest.mark.asyncio
async def test_second_claim_loses_while_lease_live() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    first = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert first is not None
    second = await repo.claim_next_run(tx, owner="w2", lease_seconds=600.0)
    assert second is None
    assert len(conn.tables["morpheus_run_leases"]) == 1


@pytest.mark.asyncio
async def test_claim_serializes_through_table_lock() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    assert claimed is not None
    lock_stmts = [c["sql"] for c in conn.calls if c["sql"].upper().startswith("LOCK TABLE")]
    assert len(lock_stmts) == 1
    assert "MORPHEUS_RUN_LEASES" in lock_stmts[0].upper()


@pytest.mark.asyncio
async def test_claim_runs_the_whole_sequence_under_the_table_lock() -> None:
    # Review round 3: the LOCK TABLE, the busy probe, the candidate SELECT,
    # the lease INSERT, the phase flip and the orphan-lease DELETE must all
    # execute under the table lock. The busy-probe cursor is closed after
    # the liveness check; a fresh cursor is opened per claim-loop pass and
    # closed in its own finally. The happy path opens the probe cursor plus
    # one cursor per statement in the winning pass (SELECT, INSERT, UPDATE).
    #
    # The asserted invariant is about the SEQUENCE, not about cursor count:
    # on the happy path the phase flip is the final statement (the
    # orphan-lease DELETE only runs on the phase-race path, where it is
    # followed by ``continue``), and the DELETE must always come AFTER the
    # UPDATE it cleans up.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    opened: list[_FakeSyncCursor] = []
    closed: list[_FakeSyncCursor] = []
    real_cursor = conn.cursor
    real_close = _FakeSyncCursor.close

    async def _tracking_cursor() -> _FakeSyncCursor:
        cur = await real_cursor()
        opened.append(cur)
        return cur

    async def _tracking_close(self: _FakeSyncCursor) -> None:
        closed.append(self)
        await real_close(self)

    conn.cursor = _tracking_cursor  # type: ignore[method-assign]
    _FakeSyncCursor.close = _tracking_close  # type: ignore[method-assign]
    try:
        claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.close = real_close  # type: ignore[method-assign]
    assert claimed is not None
    # The probe cursor plus one per pass statement (SELECT, INSERT, UPDATE)
    # = 4 cursors on the happy path.
    assert len(opened) == 4, f"expected 4 cursors (probe + select + insert + update), opened {len(opened)}"
    # All opened cursors are closed.
    assert len(closed) == len(opened), "every opened cursor must be closed"
    # The sequence starts with the lock and ends with the phase flip.
    assert conn.calls and conn.calls[0]["sql"].upper().startswith("LOCK TABLE")
    assert conn.calls[-1]["sql"].upper().startswith("UPDATE MORPHEUS_RUNS SET PHASE")


@pytest.mark.asyncio
async def test_orphan_lease_delete_follows_the_phase_flip_update() -> None:
    # Review round 2 (test-fragility): when the phase flip is rejected a
    # rival already moved the run out of ``queued``. The orphan-lease
    # DELETE that cleans up the lease this pass wrote must execute AFTER
    # the phase-flip UPDATE it cleans up -- the invariant the claim test
    # must not get backwards.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    real_execute = _FakeSyncCursor.execute

    def _race(self: _FakeSyncCursor, sql: str, params: dict[str, Any] | None = None) -> None:
        upper = sql.upper()
        if upper.startswith("UPDATE MORPHEUS_RUNS SET PHASE") and params and params.get("new_phase") == CLAIMED_PHASE:
            # A rival moved run-1 out of queued between our SELECT and
            # our phase flip: the conditional UPDATE rejects (rowcount 0).
            for r in self._tables["morpheus_runs"]:
                if r["id"] == "run-1":
                    r["phase"] = CLAIMED_PHASE
        real_execute(self, sql, params)

    _FakeSyncCursor.execute = _race  # type: ignore[method-assign]
    try:
        # No other queued run exists, so after the rejected flip and the
        # orphan-lease cleanup the claim exhausts the queue.
        claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]
    assert claimed is None
    sqls = [c["sql"].upper() for c in conn.calls]
    idx_update = next(i for i, s in enumerate(sqls) if s.startswith("UPDATE MORPHEUS_RUNS SET PHASE"))
    idx_delete = next(i for i, s in enumerate(sqls) if s.startswith("DELETE FROM MORPHEUS_RUN_LEASES"))
    assert idx_delete > idx_update, "orphan-lease DELETE must follow the phase-flip UPDATE it cleans up"
    # The cleanup removed the lease this pass wrote (no orphan left).
    assert conn.tables["morpheus_run_leases"] == []
    # The sequence starts with the table lock.
    assert conn.calls[0]["sql"].upper().startswith("LOCK TABLE")


@pytest.mark.asyncio
async def test_unique_violation_skips_candidate_and_opens_fresh_cursor() -> None:
    # Review round 3: a unique violation may leave the cursor in a failed
    # state, so it is closed immediately and never reused. A fresh cursor
    # is opened for the next pass. The violated candidate is SKIPPED — the
    # scan moves to the next run instead of retrying the same one. Each
    # pass opens its own cursor, so the next pass is automatically on a
    # fresh cursor. The test verifies: the candidate is skipped, the next
    # one is served, no cursor leaks, and no cursor is closed twice.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")

    real_execute = _FakeSyncCursor.execute
    real_close = _FakeSyncCursor.close
    planted: list[bool] = []
    # Track cursors by a unique sequence number assigned at creation time.
    cursor_seq = 0
    cursor_ids: dict[int, int] = {}  # maps python id() -> seq at creation
    close_count: dict[int, int] = {}  # maps seq -> close count
    real_cursor = conn.cursor

    async def _tracking_cursor() -> _FakeSyncCursor:
        nonlocal cursor_seq
        cur = await real_cursor()
        cursor_seq += 1
        cursor_ids[id(cur)] = cursor_seq
        return cur

    conn.cursor = _tracking_cursor  # type: ignore[method-assign]

    def _rival_wins(self: _FakeSyncCursor, sql: str, params: dict[str, Any] | None = None) -> None:
        upper = sql.upper()
        # StopIteration is a BaseException on Python 3.14 and would not be
        # caught by ``except Exception`` in the repository; emulate the
        # driver's error type so the restart path is exercised.
        if upper.startswith("INSERT INTO MORPHEUS_RUN_LEASES") and (params or {}).get("run_id") == "run-1":
            if not planted:
                planted.append(True)
                self._tables["morpheus_run_leases"].append(
                    {
                        "run_id": "run-1",
                        "owner": "rival",
                        "token": "rival-token",
                        "expires_at": self._now() + timedelta(seconds=600),
                    }
                )
            raise Exception("ORA-00001: unique constraint violated")
        real_execute(self, sql, params)

    async def _tracking_close(self: _FakeSyncCursor) -> None:
        seq = cursor_ids.get(id(self), -1)
        close_count[seq] = close_count.get(seq, 0) + 1
        await real_close(self)

    _FakeSyncCursor.execute = _rival_wins  # type: ignore[method-assign]
    _FakeSyncCursor.close = _tracking_close  # type: ignore[method-assign]
    try:
        claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]
        _FakeSyncCursor.close = real_close  # type: ignore[method-assign]
    assert claimed is not None and claimed[0] == "run-2"

    # The violated candidate was SKIPPED, not retried: run-1 is never
    # selected a second time (the INSERT raised before recording, so
    # only the successful passes' SELECTs appear).
    sqls = [c["sql"].upper() for c in conn.calls]
    selects = [i for i, s in enumerate(sqls) if s.startswith("SELECT ID, CONFIG FROM MORPHEUS_RUNS")]
    assert len(selects) >= 2, f"the restart must select the next candidate; sequence: {sqls}"
    # The first pass selects run-1 (the head), the second pass selects
    # run-2. The violated candidate is skipped.
    #
    # Cursor lifecycle: the probe cursor is opened and closed, then each
    # pass opens its own cursor (SELECT pass opens one, INSERT pass opens
    # one, UPDATE pass opens one). After the unique violation on run-1,
    # the next pass opens fresh cursors for run-2. No cursor leaks.
    # Every cursor was closed exactly once.
    total_opened = cursor_seq
    total_closes = sum(close_count.values())
    assert (
        total_closes == total_opened
    ), f"every opened cursor must be closed exactly once: opened {total_opened}, closed {total_closes}"
    for seq, count in close_count.items():
        assert count == 1, f"cursor seq {seq} was closed {count} times, expected 1"
    # run-1 was never leased to us and run-2 was: the violated candidate
    # was skipped, not retried.
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-1", "run-2"]
    assert conn.tables["morpheus_run_leases"][1]["owner"] == "w1"


@pytest.mark.asyncio
async def test_heartbeat_release_verify_and_guard() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert claimed is not None
    _, _, token = claimed
    assert await repo.heartbeat_run(tx, "run-1", owner="w1", token=token, lease_seconds=600.0) is True
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token=token) is True
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token="wrong") is False
    assert await repo.rollback_blocked_by_lease(tx, "run-1") is True
    assert await repo.release_run(tx, "run-1", owner="w1", token=token) is True
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token=token) is False
    assert await repo.rollback_blocked_by_lease(tx, "run-1") is False
    # Releasing twice reports nothing removed.
    assert await repo.release_run(tx, "run-1", owner="w1", token=token) is False


@pytest.mark.asyncio
async def test_no_lease_statement_binds_a_client_clock() -> None:
    # One clock frame for the whole lease contract: every expiry and
    # liveness comparison is computed in SQL from the database clock
    # (CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)), so a worker
    # clock that differs from the database clock can never make the busy
    # probe and the liveness checks disagree. This test walks every
    # statement the full lease lifecycle emits and fails if any lease
    # statement binds a client-side instant (a datetime value, or a
    # :now/:expiry/:expires_at bind).
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert claimed is not None
    _, _, token = claimed
    assert await repo.heartbeat_run(tx, "run-1", owner="w1", token=token, lease_seconds=600.0) is True
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token=token) is True
    assert await repo.rollback_blocked_by_lease(tx, "run-1") is True
    assert await repo.release_run(tx, "run-1", owner="w1", token=token) is True

    db_clock = "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)"
    lease_calls = [c for c in conn.calls if "MORPHEUS_RUN_LEASES" in c["sql"].upper()]
    assert lease_calls, "the lifecycle must exercise the lease table"
    for call in lease_calls:
        sql = call["sql"]
        upper = sql.upper()
        params = call["params"]
        # No bound instant: only identity strings and the lease duration
        # (a float, never a datetime) are legitimate binds.
        for name, value in params.items():
            assert not isinstance(value, datetime), f"lease statement binds a client clock value ({name}): {sql!r}"
        # No legacy instant binds in the SQL text either.
        for bind in (":NOW", ":EXPIRY", ":EXPIRES_AT"):
            assert bind not in upper, f"lease statement still binds {bind}: {sql!r}"
        # Every statement that writes or compares an expiry must read the
        # database clock in SQL rather than a bound instant.
        if "EXPIRES_AT" in upper and (
            upper.startswith("INSERT INTO MORPHEUS_RUN_LEASES")
            or upper.startswith("UPDATE MORPHEUS_RUN_LEASES")
            or "EXPIRES_AT >" in upper
        ):
            assert db_clock in sql, f"lease statement must compute expiry/liveness in SQL: {sql!r}"


@pytest.mark.asyncio
async def test_expired_lease_blocks_but_is_not_reclaimed() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert claimed is not None
    _, _, token = claimed
    conn.tables["morpheus_run_leases"][0]["expires_at"] = datetime.now() - timedelta(seconds=1)
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token=token) is False
    assert await repo.heartbeat_run(tx, "run-1", owner="w1", token=token, lease_seconds=600.0) is False
    assert await repo.rollback_blocked_by_lease(tx, "run-1") is False
    # An expired lease is never silently re-claimed: the run keeps phase claimed.
    assert conn.tables["morpheus_runs"][0]["phase"] == CLAIMED_PHASE
    assert await repo.claim_next_run(tx, owner="w2", lease_seconds=600.0) is None


@pytest.mark.asyncio
async def test_outstanding_and_fetch_run_shapes() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1", namespace="alice")
    _add_run(conn, "run-2", namespace="bob")
    tx = _tx(conn)
    outstanding = await repo.list_outstanding_runs(tx)
    assert {row.run_id for row in outstanding} == {"run-1", "run-2"}
    assert all(row.durable_queue for row in outstanding)
    row = await repo.fetch_run(tx, "run-1")
    assert row is not None
    for column in ("id", "status", "phase", "config", "namespace"):
        assert column in row


@pytest.mark.asyncio
async def test_queue_end_to_end_through_orchestrator() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()

    class _Backend:
        morpheus = repo

        def transactional(self):  # noqa: ANN204
            from contextlib import asynccontextmanager

            @asynccontextmanager
            async def _scope():
                yield _tx(conn)

            return _scope()

    backend = _Backend()
    _add_run(conn, "run-9")
    queue = MorpheusQueue(backend)  # type: ignore[arg-type]
    claim = await queue.claim_next_run(owner="w1", lease_seconds=60.0)
    assert claim is not None and claim.run_id == "run-9"
    assert await queue.heartbeat_run("run-9", owner="w1", token=claim.token, lease_seconds=60.0) is True
    assert await queue.release_run("run-9", owner="w1", token=claim.token) is True


@pytest.mark.asyncio
async def test_non_durable_run_is_parked_not_claimed() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-plain", config={"durable_queue": False})
    _add_run(conn, "run-queued")
    claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    # The unmarked run is promoted out of the queue with no lease row;
    # the worker receives the durable candidate. Order by started_at, id
    # puts run-plain first, so it is parked on pass one and run-queued
    # is claimed on pass two.
    assert claimed is not None and claimed[0] == "run-queued"
    phases = {r["id"]: r["phase"] for r in conn.tables["morpheus_runs"]}
    assert phases["run-plain"] == CLAIMED_PHASE
    assert phases["run-queued"] == CLAIMED_PHASE
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-queued"]


@pytest.mark.asyncio
async def test_stale_lease_row_is_skipped_without_partial_state() -> None:
    # A run that still has a lease row is treated as taken: the candidate
    # SELECT excludes it with NOT EXISTS, so it is never selected, never
    # INSERTed against, and nothing is half-written. The stale row stays,
    # the run stays queued, and no lease is created for the caller.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    now = datetime.now()
    # A stale (expired) lease row still occupies run-1's primary key.
    conn.tables["morpheus_run_leases"].append(
        {"run_id": "run-1", "owner": "old", "token": "stale", "expires_at": now - timedelta(seconds=5)}
    )
    assert await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0) is None
    assert conn.tables["morpheus_runs"][0]["phase"] == QUEUED_PHASE
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-1"]
    assert conn.tables["morpheus_run_leases"][0]["token"] == "stale"


@pytest.mark.asyncio
async def test_stale_lease_row_does_not_starve_the_queue() -> None:
    # Head-of-line starvation guard: the head queued run owns a stale lease
    # row, but the run behind it is claimable. The candidate SELECT's NOT
    # EXISTS drops the leased head run from the candidate set, so the first
    # pass selects run-2 and claims it — the old code re-selected the same
    # locked head run on every pass and returned None, blocking every run
    # behind it. The stale head run is left exactly as it was: queued, with
    # its stale row intact, for operator inspection.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")
    now = datetime.now()
    conn.tables["morpheus_run_leases"].append(
        {"run_id": "run-1", "owner": "old", "token": "stale", "expires_at": now - timedelta(seconds=5)}
    )
    claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    assert claimed is not None and claimed[0] == "run-2"
    phases = {r["id"]: r["phase"] for r in conn.tables["morpheus_runs"]}
    assert phases["run-1"] == QUEUED_PHASE
    assert phases["run-2"] == CLAIMED_PHASE
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-1", "run-2"]
    # Anti-spin proof: the stale head run cost exactly one candidate select.
    # Without the NOT EXISTS exclusion the loop would burn the whole pass
    # budget (64 selects) on run-1 and still return None.
    candidate_selects = [
        c
        for c in conn.calls
        if c["sql"].upper().startswith("SELECT ID, CONFIG FROM MORPHEUS_RUNS") and "FOR UPDATE" in c["sql"].upper()
    ]
    assert len(candidate_selects) == 1


@pytest.mark.asyncio
async def test_phase_race_cleans_up_orphan_lease() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")
    tx = _tx(conn)
    real_execute = _FakeSyncCursor.execute

    def _race(self: _FakeSyncCursor, sql: str, params: dict[str, Any] | None = None) -> None:
        upper = sql.upper()
        if upper.startswith("UPDATE MORPHEUS_RUNS SET PHASE") and params and params.get("new_phase") == CLAIMED_PHASE:
            # Simulate a rival worker moving run-1 out from under us
            # between our SELECT and our phase flip.
            for r in self._tables["morpheus_runs"]:
                if r["id"] == "run-1":
                    r["phase"] = CLAIMED_PHASE
        real_execute(self, sql, params)

    _FakeSyncCursor.execute = _race  # type: ignore[method-assign]
    try:
        claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]
    # run-1's orphan lease is deleted and the worker moves on to run-2.
    assert claimed is not None and claimed[0] == "run-2"
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-2"]


@pytest.mark.asyncio
async def test_non_unique_insert_error_propagates() -> None:
    # Only the duplicate-key error means "taken": any other INSERT failure
    # (bind error, missing table, permissions) must propagate instead of
    # masquerading as an empty queue. The fake raises a non-duplicate
    # error on the lease INSERT; the claim must surface it, not return None.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    real_execute = _FakeSyncCursor.execute

    def _boom(self: _FakeSyncCursor, sql: str, params: dict[str, Any] | None = None) -> None:
        if sql.upper().startswith("INSERT INTO MORPHEUS_RUN_LEASES"):
            raise Exception("ORA-00942: table or view does not exist")
        real_execute(self, sql, params)

    _FakeSyncCursor.execute = _boom  # type: ignore[method-assign]
    try:
        with pytest.raises(Exception, match="ORA-00942"):
            await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]


@pytest.mark.asyncio
async def test_duplicate_insert_error_is_treated_as_taken() -> None:
    # The defense-in-depth path: the candidate SELECT normally excludes
    # leased runs and the table lock serializes claimants, but if the
    # INSERT still hits a unique violation, the claim moves on to the next
    # candidate instead of failing — and the NOT EXISTS predicate is what
    # makes that ``continue`` terminate. The fake plants the rival lease
    # row (as if a concurrent claim landed between our SELECT and INSERT)
    # before raising ORA-00001; the next pass must then exclude run-1 via
    # NOT EXISTS and claim run-2, not re-select run-1 and spin.
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")

    real_execute = _FakeSyncCursor.execute
    planted: list[bool] = []

    def _rival_wins(self: _FakeSyncCursor, sql: str, params: dict[str, Any] | None = None) -> None:
        if sql.upper().startswith("INSERT INTO MORPHEUS_RUN_LEASES") and (params or {}).get("run_id") == "run-1":
            if not planted:
                planted.append(True)
                self._tables["morpheus_run_leases"].append(
                    {
                        "run_id": "run-1",
                        "owner": "rival",
                        "token": "rival-token",
                        "expires_at": self._now() + timedelta(seconds=600),
                    }
                )
            raise Exception("ORA-00001: unique constraint violated")
        real_execute(self, sql, params)

    _FakeSyncCursor.execute = _rival_wins  # type: ignore[method-assign]
    try:
        claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]
    assert claimed is not None and claimed[0] == "run-2"
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-1", "run-2"]


@pytest.mark.asyncio
async def test_rejects_nonpositive_lease() -> None:
    repo = OracleMorpheusRepository()
    conn = _FakeConn()
    tx = _tx(conn)
    with pytest.raises(ValueError):
        await repo.claim_next_run(tx, owner="w1", lease_seconds=-0.5)


@pytest.fixture
def oracle_repo():
    """Create an OracleMorpheusRepository instance for testing."""
    return OracleMorpheusRepository()


@pytest.fixture
def mock_conn():
    """Create a mock Oracle connection."""
    conn = MagicMock()
    conn.cursor = AsyncMock()
    return conn


@pytest.fixture
def mock_tx(mock_conn):
    """Create a mock transaction that resolves to the mock connection."""
    tx = MagicMock()
    tx.conn = mock_conn
    return tx


@pytest.fixture
def mock_cursor():
    """Create a mock Oracle cursor."""
    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=None)
    cursor.fetchall = AsyncMock(return_value=[])
    cursor.close = AsyncMock()
    cursor.description = [("id",), ("config",), ("namespace",)]
    cursor.rowcount = 0
    return cursor


class TestOracleListOutstandingRuns:
    """Verify list_outstanding_runs generates correct SQL."""

    @pytest.mark.asyncio
    async def test_list_outstanding_runs_sql(self, oracle_repo, mock_tx, mock_cursor, mock_conn):
        """Should query for running runs with non-null phase."""
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchall.return_value = [
            ("run-1", '{"durable_queue": true}', "ns1"),
            ("run-2", '{"durable_queue": false}', None),
        ]
        mock_cursor.description = [("id",), ("config",), ("namespace",)]

        result = await oracle_repo.list_outstanding_runs(mock_tx)

        # Verify the SQL was executed
        mock_cursor.execute.assert_called_once()
        call_args = mock_cursor.execute.call_args
        sql = call_args[0][0]
        assert "morpheus_runs" in sql
        assert "status = 'running'" in sql
        assert "phase IS NOT NULL" in sql

        # Verify results
        assert len(result) == 2
        assert result[0].run_id == "run-1"
        assert result[0].namespace == "ns1"
        assert result[0].durable_queue is True
        assert result[1].run_id == "run-2"
        assert result[1].namespace is None
        assert result[1].durable_queue is False


class TestOracleBeginQueuedRun:
    """Verify begin_queued_run creates a run and sets phase to queued."""

    @pytest.mark.asyncio
    async def test_begin_queued_run_calls_begin_and_set_phase(self, oracle_repo, mock_tx, mock_cursor, mock_conn):
        """Should call begin_run then set_phase to QUEUED_PHASE."""
        mock_conn.cursor.return_value = mock_cursor

        # Mock begin_run to return a run_id
        expected_run_id = str(uuid.uuid4())
        with patch.object(oracle_repo, "begin_run", return_value=expected_run_id) as mock_begin:
            with patch.object(oracle_repo, "set_phase") as mock_set_phase:
                result = await oracle_repo.begin_queued_run(
                    mock_tx,
                    triggered_by="api",
                    window_hours=24,
                    cluster_min_size=3,
                    config={DURABLE_QUEUE_KEY: True},
                    namespace="test-ns",
                )

                assert result == expected_run_id
                mock_begin.assert_called_once()
                mock_set_phase.assert_called_once_with(mock_tx, expected_run_id, QUEUED_PHASE)


def test_transaction_type_import() -> None:
    assert Transaction is not None
