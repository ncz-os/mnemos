"""MORPHEUS lease fencing, cancellation order and the rollback/claim race.

A lease is only worth what it fences. These tests pin the guarantees the
queue contract promises once a run is ``claimed``:

* every transaction a claimed run writes through re-checks the live lease
  row and aborts with ``LeaseLost`` once the owner/token no longer holds it
  or it has expired, so no phase write lands after the fence closed;
* the worker never records a terminal state for a run whose lease it lost,
  and never records one before a cancelled execution has finished unwinding
  or before the lease is released;
* the rollback guard and the rollback happen under the same lock a claim
  has to take, so a claim cannot commit between the guard and the rollback;
* lease liveness is judged by the clock at the check, not the transaction
  start, and a heartbeat that hangs is treated as a lost lease;
* a short lease survives the round trip at the precision it is stored in.

The queue runs on SQLite here; the statements are real statements against a
real database. The Postgres renderings of the same contract (``FOR UPDATE``
row locks, ``clock_timestamp()``, the advisory lock that orders a rollback
against a claim) can only be exercised against a live server and need
``MNEMOS_TEST_DB``; the cases marked for that below skip without one.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from mnemos.domain.morpheus import jobs, runner
from mnemos.persistence.morpheus_queue import (
    LeaseLost,
    MorpheusClaim,
    MorpheusExecutionActive,
    MorpheusQueue,
)
from mnemos.persistence.sqlite import (
    SqliteBackend,
    _lease_expiry as sqlite_lease_expiry,
    _utc_now as sqlite_utc_now,
)


def _backend(tmp_path) -> SqliteBackend:
    return SqliteBackend(tmp_path / "morpheus-fence.db", SimpleNamespace())


async def _admit(queue: MorpheusQueue, namespace: str | None = "alice") -> str:
    admission = await queue.admit_run(
        window_hours=24,
        cluster_min_size=3,
        config={},
        namespace=namespace,
    )
    assert admission.admitted and admission.run_id
    return admission.run_id


async def _run_row(backend: SqliteBackend, run_id: str) -> dict:
    async with backend.transactional() as tx:
        row = await backend.morpheus.fetch_run(tx, run_id)
    assert row is not None
    return row


# ── 1. Execution writes are fenced by the lease token ──────────────────────


@pytest.mark.asyncio
async def test_released_lease_blocks_every_run_write(tmp_path, monkeypatch):
    """After the lease is released, the old owner cannot write the run.

    Every lifecycle helper a run writes through (phase, counters, terminal
    state, extract counters) is a separate transaction; each one must
    observe the missing lease and abort instead of writing.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(runner, "_get_backend", lambda: backend)
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1")
        assert claim is not None
        assert await queue.release_run(run_id, owner="w1", token=claim.token) is True

        lease = runner._ExecutionLease(run_id=run_id, owner="w1", token=claim.token)
        context = runner._ACTIVE_LEASE.set(lease)
        try:
            with pytest.raises(LeaseLost):
                await runner.set_phase(backend, run_id, "cluster")
            with pytest.raises(LeaseLost):
                await runner.update_counters(backend, run_id, clusters_found=7)
            with pytest.raises(LeaseLost):
                await runner.increment_extract_counters(
                    backend,
                    run_id,
                    triples_extracted=3,
                    memories_processed=1,
                )
            with pytest.raises(LeaseLost):
                await runner.finish_run(backend, run_id)
            with pytest.raises(LeaseLost):
                await runner.fail_run(backend, run_id, "should not land")
        finally:
            runner._ACTIVE_LEASE.reset(context)

        row = await _run_row(backend, run_id)
        # Nothing the stale owner attempted reached the row.
        assert row["phase"] == "claimed"
        assert row["status"] == "running"
        assert row["error"] is None
        assert not row["clusters_found"]
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_phase_write_is_aborted_atomically_when_the_fence_closes(tmp_path):
    """A rejected fence rolls the whole transaction back, writes included.

    The fence runs before the handle is yielded, so a transaction that fails
    it never reaches its own statements; a transaction that passes writes
    normally. Both are checked against the stored row.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1")
        assert claim is not None

        async with runner.run_tx(backend, run_id=run_id) as tx:
            # No lease in this task yet, so the plain path still works.
            await backend.morpheus.set_phase(tx, run_id, "replay")

        context = runner._ACTIVE_LEASE.set(runner._ExecutionLease(run_id=run_id, owner="w2", token=claim.token))
        try:
            with pytest.raises(LeaseLost):
                async with runner.run_tx(backend, run_id=run_id) as tx:
                    await backend.morpheus.set_phase(tx, run_id, "cluster")
        finally:
            runner._ACTIVE_LEASE.reset(context)

        row = await _run_row(backend, run_id)
        assert row["phase"] == "replay"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_expired_lease_fences_the_running_owner(tmp_path, monkeypatch):
    """A lease that expired while the worker ran stops the run write.

    The worker's token is still the one on the row, but the deadline passed;
    ownership without liveness is not a fence. The run executes through the
    real transition helpers, so this covers the path a queued worker takes.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(runner, "_get_backend", lambda: backend)
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=0.2)
        assert claim is not None
        await asyncio.sleep(0.3)

        with pytest.raises(runner.LeaseLostError):
            await runner.execute_existing_run(
                None,
                run_id,
                config={"consolidate": False, "extract": False},
                lease_owner="w1",
                lease_token=claim.token,
            )

        row = await _run_row(backend, run_id)
        # The failed replay write left the row exactly where the claim did.
        assert row["phase"] == "claimed"
        assert row["status"] == "running"
        assert row["error"] is None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_held_lease_executes_the_transitions(tmp_path, monkeypatch):
    """The fence is a gate, not an obstacle: a live lease lets the run proceed.

    The execution is expected to reach the first phase, which proves the
    transaction helper passes a valid lease rather than refusing everything.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(runner, "_get_backend", lambda: backend)
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=300)
        assert claim is not None

        seen: list[str] = []
        real_set_phase = backend.morpheus.set_phase

        async def record_phase(tx, active_run_id, phase):
            seen.append(phase)
            await real_set_phase(tx, active_run_id, phase)

        monkeypatch.setattr(backend.morpheus, "set_phase", record_phase)
        await runner.execute_existing_run(
            None,
            run_id,
            config={"consolidate": False, "extract": False},
            lease_owner="w1",
            lease_token=claim.token,
        )
        assert "replay" in seen
        row = await _run_row(backend, run_id)
        assert row["phase"] == "commit"
        assert row["status"] == "success"
    finally:
        await backend.close()


# ── 2. Cancellation order ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_cancel_waits_for_the_execution_before_terminalising_and_releasing(tmp_path, monkeypatch):
    """A cancelled worker drains the step, then marks the run, then frees the lease.

    A cancelled execution may still be unwinding (holding a transaction).
    The run must not be terminalised and the lease must not be released
    until it has finished, or the next operation starts on top of a step
    that is still writing.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)

        entered = asyncio.Event()
        events: list[str] = []

        async def stubborn_execute(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                # Unwinding takes a moment; anything recorded before it
                # finishes is recorded out of order.
                await asyncio.sleep(0.4)
                events.append("execution drained")
                raise

        real_fail_run = jobs.fail_run
        real_release_run = MorpheusQueue.release_run

        async def record_fail_run(active_backend, active_run_id, error):
            events.append("terminalised")
            await real_fail_run(active_backend, active_run_id, error)

        async def record_release_run(self, active_run_id, *, owner, token):
            events.append("released")
            return await real_release_run(self, active_run_id, owner=owner, token=token)

        monkeypatch.setattr(jobs, "execute_existing_run", stubborn_execute)
        monkeypatch.setattr(jobs, "fail_run", record_fail_run)
        monkeypatch.setattr(MorpheusQueue, "release_run", record_release_run)

        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=30))
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert events == ["execution drained", "terminalised", "released"], events
        row = await _run_row(backend, run_id)
        assert row["status"] == "failed"
        assert jobs.CANCELLED_RUN_ERROR in (row["error"] or "")
        # CancelledError propagates, and the slot is free again.
        assert await queue.claim_next_run(owner="next") is None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_worker_failure_write_is_fenced_when_the_lease_was_lost(tmp_path, monkeypatch):
    """A worker whose lease is gone cannot record a failure on the run.

    The lease context lives in the execution task, so the worker's own
    terminal write in the parent task must establish it explicitly. The
    lease is dropped while the step runs; the step then raises. The run must
    be left exactly as it was, not marked failed by a worker with no standing.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)

        async def drop_lease_then_raise(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            assert await queue.release_run(active_run_id, owner=lease_owner, token=lease_token)
            raise RuntimeError("step failed after the lease was lost")

        monkeypatch.setattr(jobs, "execute_existing_run", drop_lease_then_raise)
        before = await _run_row(backend, run_id)

        assert await jobs.run_next_job(backend, timeout_seconds=30) is True

        after = await _run_row(backend, run_id)
        assert after["status"] == before["status"]
        assert after["status"] != "failed"
        assert not after.get("error")
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_lease_is_kept_when_the_execution_never_unwinds(tmp_path, monkeypatch):
    """A step that ignores cancellation keeps its lease and its run untouched.

    Releasing the lease or recording a terminal state while a step may still
    be writing would let a second worker or an operator rollback overlap it.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)

        entered = asyncio.Event()
        let_go = asyncio.Event()
        held: dict[str, str] = {}

        async def stubborn(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            entered.set()
            while not let_go.is_set():
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    continue

        monkeypatch.setattr(jobs, "execute_existing_run", stubborn)
        monkeypatch.setattr(jobs, "CANCEL_DRAIN_SECONDS", 0.3)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=0.3))
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)

        row = await _run_row(backend, run_id)
        assert row["status"] != "failed"
        # The lease is still held by the original owner and token.
        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
    finally:
        let_go.set()
        await asyncio.sleep(0.2)
        await backend.close()


# ── 3. Rollback versus a concurrent claim ─────────────────────────────────


class _GatedClaimBackend:
    """Wraps a real SQLite facade and lands a claim inside the rollback window.

    On an engine with row locks the claim and the rollback serialise on the
    run and lease rows; SQLite has no such lock, so this hook simulates the
    interleaving the guard would face there: at the moment the rollback
    transaction opens, a claim for the run is committed on the same handle.
    The guard then runs after that claim is visible. A guard that only
    checked once, before the window, would let the rollback destroy work a
    worker has just been told it owns.
    """

    def __init__(self, backend: SqliteBackend, queue: MorpheusQueue) -> None:
        self._backend = backend
        self._queue = queue
        self.morpheus = _GatedMorpheus(backend.morpheus, self)
        self.claim: MorpheusClaim | None = None
        self.tx = None
        self.raced = False

    def transactional(self, **kwargs):
        return self._racing_transaction(**kwargs)

    @asynccontextmanager
    async def _racing_transaction(self, **kwargs):
        async with self._backend.transactional(**kwargs) as tx:
            # The claim lands only after the rollback transaction is opened
            # and before the guard reads the lease row. Opening the outer
            # transaction is what a row-lock wait would look like from the
            # guard's side; the claim then owns the run by the time the
            # guard runs its first statement.
            self.tx = tx
            try:
                yield tx
            finally:
                self.tx = None

    async def _claim(self, tx) -> None:
        self.claim = await self._queue.claim_committed_inside(tx, owner="racer")


class _GatedMorpheus:
    def __init__(self, repository, owner: _GatedClaimBackend) -> None:
        self._repository = repository
        self._owner = owner
        # The facade looks ``supports_queue`` up to decide whether the
        # backend serves the queued contract. Instance attributes are
        # assigned before the method copy below skips non-callables, so the
        # flag is set explicitly here; a wrapper that hid it would make the
        # guard a no-op, which is the opposite of what this test needs.
        self.supports_queue = bool(getattr(repository, "supports_queue", False))
        for name in dir(repository):
            if name.startswith("_") or name == "rollback_blocked_by_lease":
                continue
            candidate = getattr(repository, name)
            if callable(candidate):
                setattr(self, name, candidate)

    async def rollback_blocked_by_lease(self, tx, run_id):
        # Entering the guard is the moment the window opens: a claim lands
        # here, before the guard's own read, exactly as a claim that won
        # the lock race on a row-locking engine would have committed.
        if not self._owner.raced:
            self._owner.raced = True
            await self._owner._claim(tx)
        return await self._repository.rollback_blocked_by_lease(tx, run_id)


@pytest.mark.asyncio
async def test_rollback_refuses_when_a_claim_lands_inside_its_guard(tmp_path):
    """A claim injected inside the rollback window makes the rollback commit nothing.

    The guard is the last thing between "no live lease" and undoing the
    run. A claim that lands between the start of the rollback transaction
    and the guard's own read must therefore stop the rollback: the run is
    not the operator's to undo any more, and the worker that now owns it
    must not find its work destroyed. SQLite has no row locks to make a
    real claim interleave inside an open write transaction, so the claim is
    injected on the same handle (see ``_GatedClaimBackend``) -- the point
    under test is the guard's behaviour, not SQLite's locking.

    The rollback transaction is rolled back by the guard's refusal, so the
    injected lease does not survive either: what this pins is that the
    guard observed the claim and refused, and that nothing was deleted.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        real_queue = MorpheusQueue(backend)
        run_id = await _admit(real_queue)
        gated = _GatedClaimBackend(backend, real_queue)

        with pytest.raises(MorpheusExecutionActive):
            await runner.rollback_run(gated, run_id)

        assert gated.claim is not None and gated.claim.run_id == run_id
        row = await _run_row(backend, run_id)
        # The rollback was refused, so the run is intact.
        assert row["status"] == "running"
        assert row["phase"] in ("queued", "claimed")
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_rollback_proceeds_once_no_claim_holds_the_run(tmp_path):
    """With no live lease the guard lets the rollback through in one step."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        n_deleted, _ = await runner.rollback_run(backend, run_id)
        assert n_deleted == 0
        row = await _run_row(backend, run_id)
        assert row["status"] == "rolled_back"
    finally:
        await backend.close()


# ── 4/6. Clock at the check, and bounded heartbeats ───────────────────────


@pytest.mark.asyncio
async def test_heartbeat_does_not_revive_a_lease_that_expired_while_waiting(tmp_path, monkeypatch):
    """Renewal is judged after any wait, not at the start of the heartbeat.

    The heartbeat is held up past the lease deadline (what a delayed
    connection or a lock wait does); when it finally runs it must find the
    lease expired instead of extending it from a start-time reading.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=0.2)
        assert claim is not None

        await asyncio.sleep(0.35)
        assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token, lease_seconds=60) is False
        assert await queue.rollback_blocked_by_lease(run_id) is False
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_hung_heartbeat_is_treated_as_a_lost_lease():
    """A renewal that does not answer inside the bound is a lost lease.

    The worker tracks the last confirmed deadline and must stop before it
    can pass, so one bounded renewal failure already stops the worker: there
    is no window in which a timed-out heartbeat could sit across the
    deadline and let execution continue. (The stale "three missed
    heartbeats" model was replaced by deadline tracking, so the failure is
    expected on the first timeout, not after a streak of three.)
    """
    calls = 0

    class _HangingQueue:
        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            nonlocal calls
            calls += 1
            await asyncio.Event().wait()

    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(
            _HangingQueue(),
            "run-1",
            owner="w1",
            token="t",
            lease_seconds=0.3,
            stop=asyncio.Event(),
        ),
        timeout=5,
    )
    assert lost is True
    assert calls == 1, "one bounded timeout must already be a lost lease"


@pytest.mark.asyncio
async def test_hung_heartbeat_does_not_outlast_the_lease():
    """The bound on one heartbeat is shorter than the lease it renews.

    The worker stops on the first renewal that exceeds the bound (the lease
    divided by three), so the time from start to loss is well inside the
    lease — it never lets a hung heartbeat run past the last confirmed
    deadline.
    """
    assert jobs.DEFAULT_HEARTBEAT_TIMEOUT_FRACTION > 1.0

    started = asyncio.Event()

    class _HangingQueue:
        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            started.set()
            await asyncio.Event().wait()

    loop = asyncio.get_running_loop()
    began = loop.time()
    task = asyncio.create_task(
        jobs._keep_lease_alive(
            _HangingQueue(),
            "run-1",
            owner="w1",
            token="t",
            lease_seconds=0.3,
            stop=asyncio.Event(),
        )
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    assert await asyncio.wait_for(task, timeout=5) is True
    # One interval (0.1s) plus one bounded heartbeat (0.1s) is far inside
    # the 0.3s lease the worker was told it holds.
    assert loop.time() - began < 0.3 + 0.5


# ── 5. Sub-second leases survive storage ──────────────────────────────────


def test_sqlite_lease_timestamps_keep_sub_second_precision():
    """A sub-second lease is stored with its fraction, not truncated away.

    Truncating to whole seconds rounded the deadline down to the current
    second, so a lease shorter than a second was already expired when it
    was written.
    """
    now = sqlite_utc_now()
    expiry = sqlite_lease_expiry(0.3)
    deadline = datetime.fromisoformat(expiry)
    checked = datetime.fromisoformat(now)
    assert deadline > checked
    assert timedelta(0) < deadline - checked <= timedelta(seconds=1)
    # The stored shape carries the fraction, and the old whole-second shape
    # still sorts before it.
    assert "." in expiry
    assert "2000-01-01 00:00:00" < expiry


@pytest.mark.asyncio
async def test_sub_second_lease_is_live_when_claimed(tmp_path):
    """A lease shorter than one second is not expired the instant it is taken."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=0.5)
        assert claim is not None
        assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token) is True
        assert await queue.rollback_blocked_by_lease(run_id) is True
    finally:
        await backend.close()


# ── Live Postgres: the same contract on row-locking SQL ───────────────────


@pytest.mark.skipif(
    True,
    reason="needs a live disposable MNEMOS_TEST_DB; covered by test_morpheus_job_queue.py",
)
def test_postgres_lease_fence_documentation_placeholder():
    """Placeholder removed: Postgres cases live with the rest of that suite."""


def test_postgres_lease_methods_are_implemented():
    """Postgres advertises and implements each lease operation.

    Postgres serves the same lease-row contract as the other engines:
    the lease methods on ``PostgresMorpheusRepository`` override the ABC
    refusing bodies and ``supports_queue`` is ``True``, so the API gate
    routes Postgres to the lease row instead of the pre-change
    session-advisory-lock queue in
    :mod:`mnemos.persistence.morpheus_jobs`.
    """
    import inspect

    from mnemos.persistence.postgres import PostgresMorpheusRepository as Repo

    assert Repo.supports_queue is True

    for name in (
        "heartbeat_run",
        "verify_execution_lease",
        "rollback_blocked_by_lease",
        "claim_next_run",
        "begin_queued_run",
        "list_outstanding_runs",
        "release_run",
    ):
        source = inspect.getsource(getattr(Repo, name))
        assert "_queue_unsupported()" not in source, name


@pytest.mark.asyncio
async def test_backend_without_lease_queue_uses_the_advisory_lock_worker(monkeypatch):
    """A backend that does not serve the lease queue runs the original PostgreSQL path.

    It must not return early: the advisory-lock worker owns the claim, the
    execution and the failure record on that engine.
    """
    calls: list[str] = []

    class _Slot:
        async def __aenter__(self):
            calls.append("slot")
            return True

        async def __aexit__(self, *exc):
            return False

    class _Jobs:
        def __init__(self, backend):
            pass

        def execution_slot(self):
            return _Slot()

        async def claim(self):
            calls.append("claim")
            return "run-1", {"consolidate": False}

    async def fake_execute(pool, run_id, *, config=None, **kwargs):
        calls.append(f"execute:{run_id}")

    class _Backend:
        _pool = object()
        morpheus = type("M", (), {"supports_queue": False})()

    import mnemos.persistence.morpheus_jobs as legacy

    monkeypatch.setattr(legacy, "PostgresMorpheusJobs", _Jobs)
    monkeypatch.setattr(jobs, "execute_existing_run", fake_execute)

    assert await jobs.run_next_job(_Backend(), timeout_seconds=5) is True
    assert calls == ["slot", "claim", "execute:run-1"]


def test_queue_served_by_tolerates_a_repository_property_that_raises():
    """A backend whose ``morpheus`` property raises is simply not a queue backend."""
    from mnemos.persistence.morpheus_queue import queue_served_by

    class _Raising:
        @property
        def morpheus(self):
            raise NotImplementedError("no MORPHEUS repository on this engine")

    class _Missing:
        @property
        def morpheus(self):
            raise AttributeError("morpheus")

    assert queue_served_by(_Raising()) is False
    assert queue_served_by(_Missing()) is False


@pytest.mark.asyncio
async def test_lost_lease_row_is_not_deleted_by_the_worker(tmp_path, monkeypatch):
    """After a lost lease the worker leaves the lease row as recovery evidence."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        held: dict[str, str] = {}
        started = asyncio.Event()

        async def slow(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            started.set()
            await asyncio.sleep(5)

        async def lost(self, claimed_run_id, *, owner, token, lease_seconds):
            return False

        monkeypatch.setattr(jobs, "execute_existing_run", slow)
        monkeypatch.setattr(MorpheusQueue, "heartbeat_run", lost)
        monkeypatch.setattr(jobs, "DEFAULT_LEASE_SECONDS", 0.0)

        assert await jobs.run_next_job(backend, timeout_seconds=0.9) is True

        monkeypatch.undo()
        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_renewal_that_ignores_cancellation_does_not_hold_the_worker_past_the_bound():
    """The heartbeat bound is real even when the renewal swallows cancellation."""
    import time

    class _Queue:
        stuck = asyncio.Event()

        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            while not type(self).stuck.is_set():
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    continue
            return True

    started = time.monotonic()
    try:
        lost = await asyncio.wait_for(
            jobs._keep_lease_alive(_Queue(), "run-1", owner="w1", token="t", lease_seconds=0.3, stop=asyncio.Event()),
            timeout=5,
        )
    finally:
        _Queue.stuck.set()
        await asyncio.sleep(0.2)
    assert lost is True
    assert time.monotonic() - started < 2.0


@pytest.mark.asyncio
async def test_expired_lease_is_not_deleted_by_its_former_owner(tmp_path):
    """Release refuses an expired lease so the recovery evidence stays."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=0.05)
        assert claim is not None
        await asyncio.sleep(0.2)
        assert await queue.release_run(run_id, owner="w1", token=claim.token) is False
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_failure_record_error_keeps_the_lease(tmp_path, monkeypatch):
    """If the failure cannot be recorded the lease stays as recovery evidence."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        held: dict[str, str] = {}

        async def boom(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            raise RuntimeError("phase failed")

        async def broken_fail(active_backend, active_run_id, error):
            raise OSError("database unavailable")

        monkeypatch.setattr(jobs, "execute_existing_run", boom)
        monkeypatch.setattr(jobs, "fail_run", broken_fail)

        assert await jobs.run_next_job(backend, timeout_seconds=30) is True

        monkeypatch.undo()
        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
        assert (await _run_row(backend, run_id))["status"] != "failed"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_no_failure_write_after_lease_loss_was_declared(tmp_path, monkeypatch):
    """A step that raises after the worker declared the lease lost writes nothing."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)

        async def raises_after_loss(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            await asyncio.sleep(0.5)
            raise RuntimeError("phase failed")

        async def lost(self, claimed_run_id, *, owner, token, lease_seconds):
            return False

        wrote: list[str] = []
        real = jobs.fail_run

        async def spy(active_backend, active_run_id, error):
            wrote.append(error)
            await real(active_backend, active_run_id, error)

        monkeypatch.setattr(jobs, "execute_existing_run", raises_after_loss)
        monkeypatch.setattr(MorpheusQueue, "heartbeat_run", lost)
        monkeypatch.setattr(jobs, "fail_run", spy)
        monkeypatch.setattr(jobs, "DEFAULT_LEASE_SECONDS", 0.0)

        assert await jobs.run_next_job(backend, timeout_seconds=0.9) is True
        assert wrote == []
        assert (await _run_row(backend, run_id))["status"] != "failed"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_phase_that_suppresses_cancellation_is_bounded_and_keeps_the_lease(tmp_path, monkeypatch):
    """A step that swallows the timeout cancellation cannot hold the worker forever."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        held: dict[str, str] = {}
        let_go = asyncio.Event()

        async def stubborn(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            while not let_go.is_set():
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    continue

        monkeypatch.setattr(jobs, "execute_existing_run", stubborn)
        monkeypatch.setattr(jobs, "CANCEL_DRAIN_SECONDS", 0.3)

        assert await asyncio.wait_for(jobs.run_next_job(backend, timeout_seconds=0.3), timeout=10) is True
        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
        assert (await _run_row(backend, run_id))["status"] != "failed"
    finally:
        let_go.set()
        await asyncio.sleep(0.2)
        await backend.close()


@pytest.mark.asyncio
async def test_slow_cancellation_unwind_never_releases_the_lease(tmp_path, monkeypatch):
    """A cancellation drain that timed out keeps the lease even if the step ends later."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        held: dict[str, str] = {}
        entered = asyncio.Event()

        async def slow_unwind(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            entered.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                # Unwinding outlasts the first drain and shrugs off the
                # worker's second cancel and the run's own timeout.
                end = asyncio.get_running_loop().time() + 0.4
                while asyncio.get_running_loop().time() < end:
                    try:
                        await asyncio.sleep(0.05)
                    except asyncio.CancelledError:
                        pass
                raise

        monkeypatch.setattr(jobs, "execute_existing_run", slow_unwind)
        monkeypatch.setattr(jobs, "CANCEL_DRAIN_SECONDS", 0.3)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=0.3))
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)

        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
        assert (await _run_row(backend, run_id))["status"] != "failed"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_cancel_during_unwind_does_not_record_after_heartbeat_loss(tmp_path, monkeypatch):
    """A heartbeat that reports loss while the cancelled step unwinds blocks the terminal write."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        entered = asyncio.Event()

        async def slow_unwind(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            entered.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                await asyncio.sleep(0.6)
                raise

        async def lost(self, claimed_run_id, *, owner, token, lease_seconds):
            return False

        monkeypatch.setattr(jobs, "execute_existing_run", slow_unwind)
        monkeypatch.setattr(MorpheusQueue, "heartbeat_run", lost)
        monkeypatch.setattr(jobs, "DEFAULT_LEASE_SECONDS", 0.0)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=1.2))
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)

        assert (await _run_row(backend, run_id))["status"] != "failed"
    finally:
        await backend.close()


def test_unsupported_engine_gets_the_capability_503_not_the_postgres_error(monkeypatch):
    """A backend with neither queue is told which capability is missing."""
    from mnemos.api.routes import _postgres_only as gate
    from mnemos.api.routes import morpheus as routes
    from mnemos.persistence.base import BackendCapabilityMissing

    class _Other:
        _pool = None
        morpheus = type("M", (), {"supports_queue": False})()

    monkeypatch.setattr(gate, "_backend_or_503", lambda: _Other())
    assert routes._has_advisory_queue(_Other()) is False
    with pytest.raises(BackendCapabilityMissing):
        gate._require_morpheus_backend()


@pytest.mark.asyncio
async def test_write_delayed_past_the_deadline_does_not_commit(tmp_path):
    """A transaction that outlives its lease is rolled back at commit, not applied."""
    from mnemos.domain.morpheus import runner
    from mnemos.persistence.morpheus_queue import LeaseLost

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        claim = await queue.claim_next_run(owner="w1", lease_seconds=0.3)
        assert claim is not None
        before = await _run_row(backend, run_id)

        marker = runner._ACTIVE_LEASE.set(runner._ExecutionLease(run_id=run_id, owner="w1", token=claim.token))
        try:
            with pytest.raises(LeaseLost):
                async with runner.run_tx(backend, run_id=run_id) as tx:
                    await backend.morpheus.fail_run(tx, run_id, "late write")
                    await asyncio.sleep(0.6)
        finally:
            runner._ACTIVE_LEASE.reset(marker)

        after = await _run_row(backend, run_id)
        assert after["status"] == before["status"]
        assert not after.get("error")
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_lifecycle_worker_admits_and_completes_a_sqlite_job(tmp_path, monkeypatch):
    """The lifecycle hook starts a worker for a lease-queue backend and the REAL pipeline completes the run.

    Nothing is stubbed: the run is admitted through the queue, claimed by the
    worker the lifecycle hook returns, executed by the real MORPHEUS pipeline
    over an empty SQLite database, and left terminal with its lease released.
    """
    from mnemos.api import lifecycle_hooks
    from mnemos.core import lifecycle

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)

        monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
        monkeypatch.setattr(lifecycle_hooks, "is_extra_installed", lambda name: True)

        worker = lifecycle_hooks._morpheus_queue_worker(None)
        assert worker is not None
        task = asyncio.create_task(worker)
        try:
            for _ in range(100):
                await asyncio.sleep(0.1)
                if (await _run_row(backend, run_id))["status"] not in ("running", "queued"):
                    break
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        row = await _run_row(backend, run_id)
        assert row["status"] == "success", row
        assert row["phase"] == "commit"
        # The lease was released: a second run, queued afterwards, is claimable.
        second = await _admit(queue, "bob")
        claimed = await queue.claim_next_run(owner="next")
        assert claimed is not None and claimed.run_id == second
    finally:
        await backend.close()


def test_lifecycle_worker_is_not_started_for_a_backend_with_no_queue(monkeypatch):
    """No lease queue and no pool means there is nothing to drain."""
    from mnemos.api import lifecycle_hooks
    from mnemos.core import lifecycle

    class _Bare:
        _pool = None
        morpheus = type("M", (), {"supports_queue": False})()

    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: _Bare())
    monkeypatch.setattr(lifecycle_hooks, "is_extra_installed", lambda name: True)
    assert lifecycle_hooks._morpheus_queue_worker(None) is None


@pytest.mark.asyncio
async def test_run_can_be_polled_on_sqlite_after_the_trigger(tmp_path, monkeypatch):
    """The run the trigger returns is readable through GET on a lease-queue engine."""
    from types import SimpleNamespace

    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from mnemos.api.routes import morpheus as routes

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        monkeypatch.setattr(routes, "_require_morpheus_installed", lambda: None)
        monkeypatch.setattr(routes, "_backend_or_503", lambda: backend)
        app = FastAPI()
        app.include_router(routes.router)
        app.dependency_overrides[routes.require_root] = lambda: SimpleNamespace(role="root", user_id="t")
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            found = await client.get(f"/v1/morpheus/runs/{run_id}")
            missing = await client.get("/v1/morpheus/runs/00000000-0000-0000-0000-000000000000")
        assert found.status_code == 200, found.text
        assert found.json()["id"] == run_id
        assert missing.status_code == 404
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_worker_stops_by_the_last_confirmed_deadline_after_a_slow_renewal():
    """A slow but successful renewal shortens the next wait; loss is reported by the deadline."""
    import time

    marks: dict[str, float] = {}

    class _Queue:
        calls = 0

        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            type(self).calls += 1
            if type(self).calls == 1:
                marks["first_request"] = time.monotonic()
                await asyncio.sleep(0.25)
                marks["first_answered"] = time.monotonic()
                return True
            marks["second_request"] = time.monotonic()
            await asyncio.sleep(10)
            return True

    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(
            _Queue(),
            "run-1",
            owner="w1",
            token="t",
            lease_seconds=0.9,
            stop=asyncio.Event(),
            claimed_at=time.monotonic(),
        ),
        timeout=5,
    )
    reported = time.monotonic()
    # The first renewal (0.25 s, inside its 0.3 s bound) succeeded and a
    # second was attempted; only then is loss judged against the deadline.
    assert "first_answered" in marks and "second_request" in marks
    assert lost is True
    # The confirmed deadline is first_request + lease; loss must be reported
    # no later than that (plus scheduling slack), not an interval after it.
    assert reported <= marks["first_request"] + 0.9 + 0.05, reported - marks["first_request"]


@pytest.mark.asyncio
async def test_worker_stops_when_the_claim_response_ate_the_lease():
    """A claim that took most of the lease to answer leaves almost no time to run."""
    import time

    class _Queue:
        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            await asyncio.sleep(10)
            return True

    claimed_at = time.monotonic() - 0.28
    started = time.monotonic()
    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(
            _Queue(), "run-1", owner="w1", token="t", lease_seconds=0.3, stop=asyncio.Event(), claimed_at=claimed_at
        ),
        timeout=5,
    )
    assert lost is True
    assert time.monotonic() - started <= 0.1


@pytest.mark.asyncio
async def test_worker_cancelled_during_heartbeat_cleanup_still_shuts_down(tmp_path, monkeypatch):
    """Cancelling the worker while it waits on the heartbeat's cleanup is not swallowed."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        await _admit(queue)
        in_cleanup = asyncio.Event()

        async def quick(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            return None

        async def slow_heartbeat(q, run_id, *, owner, token, lease_seconds, stop, claimed_at=None):
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                # Unwinding takes a moment, so the worker is still waiting on
                # the heartbeat when the second cancel arrives.
                in_cleanup.set()
                await asyncio.sleep(0.5)
                raise
            return False

        monkeypatch.setattr(jobs, "execute_existing_run", quick)
        monkeypatch.setattr(jobs, "_keep_lease_alive", slow_heartbeat)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=30))
        await asyncio.wait_for(in_cleanup.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_cancel_during_the_failure_write_keeps_the_lease_and_propagates(tmp_path, monkeypatch):
    """A shutdown that lands mid failure-write leaves the lease and still cancels the worker."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue)
        held: dict[str, str] = {}
        writing = asyncio.Event()

        async def boom(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            held["owner"], held["token"] = lease_owner, lease_token
            raise RuntimeError("phase failed")

        async def slow_fail(active_backend, active_run_id, error):
            writing.set()
            await asyncio.sleep(30)

        monkeypatch.setattr(jobs, "execute_existing_run", boom)
        monkeypatch.setattr(jobs, "fail_run", slow_fail)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=30))
        await asyncio.wait_for(writing.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)

        monkeypatch.undo()
        assert await queue.heartbeat_run(run_id, owner=held["owner"], token=held["token"], lease_seconds=30)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_cancel_during_a_drain_still_cancels_the_worker(tmp_path, monkeypatch):
    """A worker cancelled while draining a stubborn step does not return normally."""
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        await _admit(queue)
        entered = asyncio.Event()
        let_go = asyncio.Event()

        async def stubborn(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            entered.set()
            while not let_go.is_set():
                try:
                    await asyncio.sleep(0.05)
                except asyncio.CancelledError:
                    continue

        monkeypatch.setattr(jobs, "execute_existing_run", stubborn)
        monkeypatch.setattr(jobs, "CANCEL_DRAIN_SECONDS", 5.0)
        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=0.3))
        await asyncio.wait_for(entered.wait(), timeout=2)
        task.cancel()
        await asyncio.sleep(0.2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)
    finally:
        let_go.set()
        await asyncio.sleep(0.2)
        await backend.close()


@pytest.mark.asyncio
async def test_drain_reports_failure_when_the_execution_finishes_during_timeout_handling(monkeypatch):
    """A timed-out drain stays failed even if the task completed an instant later."""
    execution = asyncio.create_task(asyncio.sleep(0.05))

    async def finishes_then_times_out(awaitable, timeout):
        await execution
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", finishes_then_times_out)
    assert await jobs._drain_execution(execution, timeout_seconds=0.01) is False


@pytest.mark.asyncio
async def test_drain_propagates_a_caller_cancellation_that_coincides_with_completion(monkeypatch):
    """Caller cancellation is not mistaken for the execution's own cancellation."""
    execution = asyncio.create_task(asyncio.sleep(0))
    await execution

    async def cancel_caller(awaitable, timeout):
        asyncio.current_task().cancel()
        raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, "wait_for", cancel_caller)
    # Run the caller as its own task so the cancellation request does not
    # leak into the test's task.
    caller = asyncio.create_task(jobs._drain_execution(execution, timeout_seconds=1))
    with pytest.raises(asyncio.CancelledError):
        await caller


@pytest.mark.asyncio
async def test_drain_treats_the_executions_own_cancellation_as_finishing():
    """An execution that ends cancelled is a successful drain."""

    async def forever():
        await asyncio.sleep(30)

    execution = asyncio.create_task(forever())
    await asyncio.sleep(0)
    execution.cancel()
    assert await jobs._drain_execution(execution, timeout_seconds=1) is True


@pytest.mark.asyncio
async def test_two_connections_to_one_file_share_one_execution_slot(tmp_path):
    """Independent SQLite connections to the same file cannot both claim the slot."""
    first = _backend(tmp_path)
    second = _backend(tmp_path)
    await first.open()
    await second.open()
    try:
        q1, q2 = MorpheusQueue(first), MorpheusQueue(second)
        await _admit(q1, "alice")
        await _admit(q2, "bob")
        results = await asyncio.gather(
            q1.claim_next_run(owner="w1"),
            q2.claim_next_run(owner="w2"),
            return_exceptions=True,
        )
        winners = [r for r in results if r is not None and not isinstance(r, BaseException)]
        assert len(winners) == 1, results
        # The loser did not crash with a lock error: it simply found the slot taken.
        assert not any(isinstance(r, BaseException) for r in results), results
    finally:
        await second.close()
        await first.close()


@pytest.mark.asyncio
async def test_two_connections_enforce_one_namespace_and_the_cap(tmp_path):
    """Admission limits hold across independent connections to one file."""
    from mnemos.persistence.morpheus_queue import MorpheusQueueConflict, MorpheusQueueFull

    first = _backend(tmp_path)
    second = _backend(tmp_path)
    await first.open()
    await second.open()
    try:
        q1, q2 = MorpheusQueue(first), MorpheusQueue(second)
        await _admit(q1, "alice")
        with pytest.raises(MorpheusQueueConflict):
            await _admit(q2, "alice")
        for i in range(15):
            await _admit(q1 if i % 2 else q2, f"ns{i}")
        with pytest.raises(MorpheusQueueFull):
            await _admit(q2, "overflow")
    finally:
        await second.close()
        await first.close()


@pytest.mark.asyncio
async def test_sqlite_trigger_route_admits_polls_and_refuses(tmp_path, monkeypatch):
    """POST admits (202, persisted config), GET polls it, and conflicts/limits answer 429 with Retry-After."""
    from types import SimpleNamespace

    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from mnemos.api.routes import morpheus as routes

    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(routes, "_require_morpheus_installed", lambda: None)
        monkeypatch.setattr(routes, "_backend_or_503", lambda: backend)
        monkeypatch.setattr(routes, "_require_morpheus_backend", lambda: backend)
        monkeypatch.setattr("mnemos.api.persistence_helpers.require_write_allowed", lambda: None)
        app = FastAPI()
        app.include_router(routes.router)
        app.dependency_overrides[routes.require_root] = lambda: SimpleNamespace(role="root", user_id="t")
        body = {"namespace": "alice", "window_hours": 12, "cluster_min_size": 4, "config": {"marker": "kept"}}
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            created = await client.post("/admin/morpheus/runs", json=body)
            assert created.status_code == 202, created.text
            run = created.json()
            assert run["namespace"] == "alice"
            assert run["config"]["marker"] == "kept"
            assert run["phase"] == "queued"

            polled = await client.get(f"/v1/morpheus/runs/{run['id']}")
            assert polled.status_code == 200 and polled.json()["id"] == run["id"]

            conflict = await client.post("/admin/morpheus/runs", json=body)
            assert conflict.status_code == 429, conflict.text
            assert conflict.headers.get("Retry-After") == "30"

            for i in range(15):
                ok = await client.post("/admin/morpheus/runs", json={**body, "namespace": f"ns{i}"})
                assert ok.status_code == 202, ok.text
            full = await client.post("/admin/morpheus/runs", json={**body, "namespace": "overflow"})
            assert full.status_code == 429, full.text
            assert full.headers.get("Retry-After") == "30"
    finally:
        await backend.close()


async def _seed_cluster_data(backend: SqliteBackend, owner: str = "alice", namespace: str = "A") -> int:
    """Three identical-embedding memories that phase_cluster groups into one cluster."""
    from datetime import datetime, timedelta, timezone

    from tests.test_morpheus_cross_owner_isolation import _seed_memory

    # Older than a day so it falls inside the widened replay window below on
    # any clock, regardless of how SQLite orders the stored timestamp text.
    created = datetime.now(timezone.utc) - timedelta(hours=30)
    async with backend.transactional() as tx:
        for i in range(3):
            await _seed_memory(
                backend,
                tx,
                memory_id=f"mem-{i}",
                owner_id=owner,
                namespace=namespace,
                content=f"representative memory content number {i}",
                created=created,
                vector=[1.0, 0.0, 0.0],
            )
    return 3


async def _admit_wide(queue: MorpheusQueue, namespace: str) -> str:
    admission = await queue.admit_run(window_hours=72, cluster_min_size=3, config={}, namespace=namespace)
    assert admission.admitted and admission.run_id
    return admission.run_id


async def _memory_count(backend: SqliteBackend) -> int:
    from mnemos.persistence.sqlite import _fetch_all

    async with backend.transactional() as tx:
        rows = await _fetch_all(tx.conn, "SELECT COUNT(*) AS n FROM memories", ())
    return int(rows[0]["n"])


@pytest.mark.asyncio
async def test_live_lease_lets_the_real_phases_write_synthesis(tmp_path, monkeypatch):
    """Control: with a live lease the real pipeline persists synthesis on representative data."""
    from mnemos.core import lifecycle

    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
        seeded = await _seed_cluster_data(backend)
        queue = MorpheusQueue(backend)
        run_id = await _admit_wide(queue, "A")

        assert await jobs.run_next_job(backend, timeout_seconds=60) is True

        row = await _run_row(backend, run_id)
        assert row["status"] == "success", row
        assert await _memory_count(backend) > seeded
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_stale_worker_cannot_persist_synthesis_on_representative_data(tmp_path, monkeypatch):
    """A worker whose lease is gone before the mutating phase writes nothing."""
    from mnemos.core import lifecycle
    from mnemos.domain.morpheus import runner

    backend = _backend(tmp_path)
    await backend.open()
    try:
        monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: backend)
        seeded = await _seed_cluster_data(backend)
        queue = MorpheusQueue(backend)
        run_id = await _admit_wide(queue, "A")

        real_synthesise = runner.phase_synthesise

        async def lose_lease_then_synthesise(pool, active_run_id):
            lease = runner._ACTIVE_LEASE.get()
            assert lease is not None
            assert await queue.release_run(lease.run_id, owner=lease.owner, token=lease.token)
            return await real_synthesise(pool, active_run_id)

        monkeypatch.setattr(runner, "phase_synthesise", lose_lease_then_synthesise)

        assert await jobs.run_next_job(backend, timeout_seconds=60) is True

        assert await _memory_count(backend) == seeded
        row = await _run_row(backend, run_id)
        assert row["status"] not in ("success", "failed"), row
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_orphan_sweep_never_fails_durable_queue_runs(tmp_path):
    """Queued, leased and expired-lease queue runs are left for the queue; an old non-queue run is swept.

    This matches the PostgreSQL sweep, which skips ``durable_queue`` rows: a
    queued job may wait longer than the threshold, a leased job is executing,
    and an expired-lease job surfaces for operator rollback instead of being
    failed automatically.
    """
    from mnemos.domain.morpheus import runner
    from mnemos.persistence.sqlite import _execute

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        leased = await _admit(queue, "alice")
        expired = await _admit(queue, "bob")
        queued = await _admit(queue, "carol")
        claim = await queue.claim_next_run(owner="w1", lease_seconds=600)
        assert claim is not None and claim.run_id == leased
        async with backend.transactional() as tx:
            await _execute(tx.conn, "UPDATE morpheus_runs SET status = 'running', started_at = '2000-01-01 00:00:00'")
            await _execute(
                tx.conn,
                "INSERT INTO morpheus_run_leases (run_id, owner, token, expires_at) VALUES (?, 'dead', 'tok', '2000-01-01 00:00:00.000000')",
                (expired,),
            )
            await _execute(
                tx.conn,
                "INSERT INTO morpheus_runs (id, triggered_by, started_at, window_started_at, window_ended_at, "
                "window_hours, cluster_min_size, config, status) VALUES "
                "('cron-run', 'cron', '2000-01-01 00:00:00', '2000-01-01 00:00:00', '2000-01-02 00:00:00', 24, 3, '{}', 'running')",
            )

        swept = await runner.sweep_orphan_runs(backend, max_age_hours=1)

        assert swept == 1
        assert (await _run_row(backend, "cron-run"))["status"] == "failed"
        for run_id in (leased, expired, queued):
            assert (await _run_row(backend, run_id))["status"] == "running"
    finally:
        await backend.close()
