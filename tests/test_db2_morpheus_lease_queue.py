"""Fake-based unit tests for the Db2 MORPHEUS lease queue.

No ``ibm_db`` driver and no live Db2 server are needed. A recording fake
connection answers the small statement vocabulary the queue methods use,
so the tests pin the contract locally:

* queue flag advertised, expired leases reclaimable only by expiry,
  heartbeat extends a live lease and refuses a dead one;
* claim inserts the lease row and promotes the run phase in one
  transaction window, and two workers cannot both win the same run;
* the emitted SQL is Db2-correct: ``SKIP LOCKED DATA`` (Db2 12.1
  requires the trailing ``DATA`` keyword), ``CURRENT TIMESTAMP``
  clock reads, ``?`` positional binds, ``FETCH FIRST`` paging.

A live-Db2 arm of the same contract lives in
``tests/persistence/test_morpheus_lease_contract.py`` and runs only
when ``MNEMOS_TEST_DB2`` names a server.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import Transaction
from mnemos.persistence.db2 import Db2MorpheusRepository
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    QUEUED_PHASE,
    MorpheusQueue,
)


class _FakeSyncCursor:
    """Minimal ibm_db_dbi-shaped cursor over two in-memory tables."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]], calls: list[dict[str, Any]]) -> None:
        self._tables = tables
        self._calls = calls
        self.description: tuple[tuple[str], ...] | None = None
        self._rows: list[tuple[Any, ...]] = []
        self.rowcount = -1

    def _now(self) -> datetime:
        return datetime.now()

    def execute(self, sql: str, params: tuple[Any, ...] | None = None) -> None:
        params = tuple(params or ())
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
        if "FROM MORPHEUS_RUN_LEASES WHERE EXPIRES_AT > CURRENT TIMESTAMP" in upper and "RUN_ID" not in upper:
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
                # every pass; the fake mirrors the server by serving the
                # head of the queue only.
                assert "FETCH FIRST 1 ROW ONLY" in upper, f"candidate SELECT must page: {sql!r}"
                # The candidate SELECT must exclude runs that already own a
                # lease row (NOT EXISTS): a stale row at the head of the
                # queue must not starve the runs behind it, because the
                # unique-violation ``continue`` would otherwise re-select
                # the same locked head run on every pass.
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
            (run_id,) = params
            col_names(["owner", "token"])
            self._rows = [(r["owner"], r["token"]) for r in leases if r["run_id"] == run_id and r["expires_at"] > now]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT 1 FROM MORPHEUS_RUN_LEASES"):
            (run_id,) = params
            col_names(["live"])
            live = [r for r in leases if r["run_id"] == run_id and r["expires_at"] > now]
            self._rows = [(1,) for _ in live[:1]]
            self.rowcount = len(self._rows)
            return
        if upper.startswith("SELECT") and "FROM MORPHEUS_RUNS WHERE ID" in upper:
            (run_id,) = params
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
        if upper.startswith("INSERT INTO MORPHEUS_RUN_LEASES"):
            run_id, owner, token, microseconds = params
            seconds = float(microseconds) / 1_000_000
            if any(r["run_id"] == run_id for r in leases):
                raise Exception("SQL0803N SQLSTATE=23505 duplicate run_id")
            leases.append(
                {
                    "run_id": run_id,
                    "owner": owner,
                    "token": token,
                    "expires_at": now + timedelta(seconds=float(seconds)),
                }
            )
            col_names(["run_id"])
            self._rows = []
            self.rowcount = 1
            return
        if upper.startswith("INSERT INTO MORPHEUS_RUNS"):
            raise AssertionError("queue tests create runs via the fake helper, not SQL")
        if upper.startswith("UPDATE MORPHEUS_RUN_LEASES"):
            microseconds, run_id, owner, token = params
            seconds = float(microseconds) / 1_000_000
            changed = 0
            for r in leases:
                if r["run_id"] == run_id and r["owner"] == owner and r["token"] == token and r["expires_at"] > now:
                    r["expires_at"] = now + timedelta(seconds=float(seconds))
                    changed += 1
            col_names(["expires_at"])
            self._rows = []
            self.rowcount = changed
            return
        if upper.startswith("UPDATE MORPHEUS_RUNS SET PHASE"):
            new_phase, run_id, old_phase = params
            changed = 0
            for r in runs:
                if r["id"] == run_id and r["phase"] == old_phase:
                    r["phase"] = new_phase
                    changed += 1
            col_names(["phase"])
            self._rows = []
            self.rowcount = changed
            return
        if upper.startswith("DELETE FROM MORPHEUS_RUN_LEASES"):
            run_id, owner, token = params
            before = len(leases)
            live_only = "EXPIRES_AT > CURRENT TIMESTAMP" in upper
            leases[:] = [
                r
                for r in leases
                if not (
                    r["run_id"] == run_id
                    and r["owner"] == owner
                    and r["token"] == token
                    and (r["expires_at"] > now if live_only else True)
                )
            ]
            col_names(["run_id"])
            self._rows = []
            self.rowcount = before - len(leases)
            return
        raise AssertionError(f"unexpected SQL in fake: {sql!r}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def close(self) -> None:
        return None


class _FakeConn:
    def __init__(self) -> None:
        self.tables: dict[str, list[dict[str, Any]]] = {
            "morpheus_runs": [],
            "morpheus_run_leases": [],
        }
        self.calls: list[dict[str, Any]] = []
        self.cursor_opens = 0

    def cursor(self) -> _FakeSyncCursor:
        self.cursor_opens += 1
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
    assert Db2MorpheusRepository.supports_queue is True


@pytest.mark.asyncio
async def test_db2_claim_inserts_lease_and_promotes_phase() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert claimed is not None
    run_id, config, token = claimed
    assert run_id == "run-1"
    assert config["durable_queue"] is True
    assert token
    assert conn.tables["morpheus_runs"][0]["phase"] == CLAIMED_PHASE
    assert len(conn.tables["morpheus_run_leases"]) == 1
    assert conn.tables["morpheus_run_leases"][0]["owner"] == "w1"
    sql_text = "\n".join(call["sql"] for call in conn.calls)
    assert "SKIP LOCKED DATA" in sql_text
    assert "CURRENT TIMESTAMP" in sql_text
    assert ":run_id" not in sql_text and ":owner" not in sql_text
    # The claim performs both writes inside claim_next_run: the lease INSERT
    # and the phase UPDATE, with the lease written before the phase flip.
    lease_insert_at = next(
        i for i, c in enumerate(conn.calls) if c["sql"].upper().startswith("INSERT INTO MORPHEUS_RUN_LEASES")
    )
    phase_update_at = next(
        i
        for i, c in enumerate(conn.calls)
        if i > lease_insert_at and c["sql"].upper().startswith("UPDATE MORPHEUS_RUNS SET PHASE")
    )
    assert lease_insert_at < phase_update_at
    # The lease write binds the database clock, never a client-side now.
    lease_sql = conn.calls[lease_insert_at]["sql"]
    assert "CURRENT TIMESTAMP" in lease_sql
    assert all(not isinstance(p, datetime) for p in conn.calls[lease_insert_at]["params"])


@pytest.mark.asyncio
async def test_db2_second_claim_loses_while_lease_live() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    first = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
    assert first is not None
    second = await repo.claim_next_run(tx, owner="w2", lease_seconds=600.0)
    assert second is None
    assert len(conn.tables["morpheus_run_leases"]) == 1


@pytest.mark.asyncio
async def test_db2_heartbeat_release_verify_and_guard() -> None:
    repo = Db2MorpheusRepository()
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
async def test_db2_expired_lease_blocks_but_is_not_reclaimed() -> None:
    repo = Db2MorpheusRepository()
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
async def test_db2_sub_second_lease_keeps_fraction() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=0.5)
    assert claimed is not None
    _, _, token = claimed
    assert await repo.heartbeat_run(tx, "run-1", owner="w1", token=token, lease_seconds=0.5) is True
    assert await repo.verify_execution_lease(tx, "run-1", owner="w1", token=token) is True


@pytest.mark.asyncio
async def test_db2_outstanding_and_fetch_run_shapes() -> None:
    repo = Db2MorpheusRepository()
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
async def test_db2_queue_end_to_end_through_orchestrator() -> None:
    repo = Db2MorpheusRepository()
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
async def test_db2_non_durable_run_is_parked_not_claimed() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-plain", config={"durable_queue": False})
    _add_run(conn, "run-queued")
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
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
async def test_db2_stale_lease_row_is_skipped_without_partial_state() -> None:
    # A run that still has a lease row is treated as taken: the candidate
    # SELECT excludes it with NOT EXISTS, so it is never selected, never
    # INSERTed against, and nothing is half-written. The stale row stays,
    # the run stays queued, and no lease is created for the caller.
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    now = datetime.now()
    # A stale (expired) lease row still occupies run-1's primary key.
    conn.tables["morpheus_run_leases"].append(
        {"run_id": "run-1", "owner": "old", "token": "stale", "expires_at": now - timedelta(seconds=5)}
    )
    tx = _tx(conn)
    assert await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0) is None
    assert conn.tables["morpheus_runs"][0]["phase"] == QUEUED_PHASE
    assert [r["run_id"] for r in conn.tables["morpheus_run_leases"]] == ["run-1"]
    assert conn.tables["morpheus_run_leases"][0]["token"] == "stale"


@pytest.mark.asyncio
async def test_db2_stale_lease_row_does_not_starve_the_queue() -> None:
    # Head-of-line starvation guard: the head queued run owns a stale lease
    # row, but the run behind it is claimable. The candidate SELECT's NOT
    # EXISTS drops the leased head run from the candidate set, so the first
    # pass selects run-2 and claims it -- the old code re-selected the same
    # locked head run on all 64 passes and returned None, blocking every run
    # behind it. The stale head run is left exactly as it was: queued, with
    # its stale row intact, for operator inspection.
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")
    now = datetime.now()
    conn.tables["morpheus_run_leases"].append(
        {"run_id": "run-1", "owner": "old", "token": "stale", "expires_at": now - timedelta(seconds=5)}
    )
    tx = _tx(conn)
    claimed = await repo.claim_next_run(tx, owner="w1", lease_seconds=600.0)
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
async def test_db2_phase_race_cleans_up_orphan_lease() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    _add_run(conn, "run-2")
    tx = _tx(conn)
    real_execute = _FakeSyncCursor.execute

    def _race(self: _FakeSyncCursor, sql: str, params: tuple[Any, ...] | None = None) -> None:
        upper = sql.upper()
        if upper.startswith("UPDATE MORPHEUS_RUNS SET PHASE") and params and params[0] == CLAIMED_PHASE:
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
async def test_db2_claim_serializes_through_table_lock() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    claimed = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    assert claimed is not None
    lock_stmts = [c["sql"] for c in conn.calls if c["sql"].upper().startswith("LOCK TABLE")]
    assert len(lock_stmts) == 1
    assert "MORPHEUS_RUN_LEASES" in lock_stmts[0].upper()
    # The lock, the busy probe and the lease INSERT must all run inside one
    # try/finally window on a single cursor: the cursor closes only when
    # the claim returns, and closing a cursor never releases the
    # connection's locks, so the exclusive table lock provably covers the
    # lease INSERT of the same claim. One cursor serves the whole method:
    # exactly one ``conn.cursor()`` is opened for the entire claim.
    assert conn.cursor_opens == 1
    statements = [c["sql"].upper() for c in conn.calls]
    lock_at = next(i for i, s in enumerate(statements) if s.startswith("LOCK TABLE"))
    probe_at = next(
        i for i, s in enumerate(statements) if i > lock_at and "MORPHEUS_RUN_LEASES" in s and s.startswith("SELECT")
    )
    insert_at = next(i for i, s in enumerate(statements) if s.startswith("INSERT INTO MORPHEUS_RUN_LEASES"))
    assert lock_at < probe_at < insert_at


@pytest.mark.asyncio
async def test_db2_rejects_nonpositive_lease() -> None:
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    tx = _tx(conn)
    with pytest.raises(ValueError):
        await repo.claim_next_run(tx, owner="w1", lease_seconds=0)
    with pytest.raises(ValueError):
        await repo.heartbeat_run(tx, "run-1", owner="w1", token="t", lease_seconds=-1)


def test_db2_transaction_type_import() -> None:
    assert Transaction is not None


@pytest.mark.asyncio
async def test_db2_cursor_closes_when_lease_busy() -> None:
    """The busy-probe early return still closes the cursor (try/finally).

    Guards the documented invariant: one cursor serves the whole claim and
    its ``close()`` runs on every return path, including the
    live-lease ``return None`` right after the probe.
    """
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    first = await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    assert first is not None
    closed: list[bool] = []
    real_close = _FakeSyncCursor.close

    def _record_close(self: _FakeSyncCursor) -> None:
        closed.append(True)
        real_close(self)

    _FakeSyncCursor.close = _record_close  # type: ignore[method-assign]
    try:
        # A live lease is present, so the claim backs off via the probe path.
        assert await repo.claim_next_run(_tx(conn), owner="w2", lease_seconds=600.0) is None
    finally:
        _FakeSyncCursor.close = real_close  # type: ignore[method-assign]
    assert closed, "cursor.close() must run even on the busy-probe early return"


@pytest.mark.asyncio
async def test_db2_cursor_closes_when_probe_raises() -> None:
    """An exception mid-claim still closes the cursor (try/finally)."""
    repo = Db2MorpheusRepository()
    conn = _FakeConn()
    _add_run(conn, "run-1")
    closed: list[bool] = []
    real_close = _FakeSyncCursor.close

    def _record_close(self: _FakeSyncCursor) -> None:
        closed.append(True)
        real_close(self)

    _FakeSyncCursor.close = _record_close  # type: ignore[method-assign]
    real_execute = _FakeSyncCursor.execute

    def _boom(self: _FakeSyncCursor, sql: str, params: tuple[Any, ...] | None = None) -> None:
        if sql.upper().startswith("SELECT 1 FROM MORPHEUS_RUN_LEASES"):
            raise RuntimeError("simulated probe failure")
        real_execute(self, sql, params)

    _FakeSyncCursor.execute = _boom  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError, match="simulated probe failure"):
            await repo.claim_next_run(_tx(conn), owner="w1", lease_seconds=600.0)
    finally:
        _FakeSyncCursor.execute = real_execute  # type: ignore[method-assign]
        _FakeSyncCursor.close = real_close  # type: ignore[method-assign]
    assert closed, "cursor.close() must run even when the probe raises"
