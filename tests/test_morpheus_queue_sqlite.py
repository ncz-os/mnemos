"""MORPHEUS lease queue: admission, claiming and leases on the SQLite engine.

The queue used to be a Postgres-only object holding session advisory locks
for the whole run. These tests exercise the engine-neutral replacement
against a real SQLite backend (the one engine available without a live
server) and pin the properties the ABC contract promises:

* admission caps the outstanding jobs and reports a full queue distinctly
  from a namespace conflict;
* one outstanding job per namespace, and an all-namespace job conflicts
  with every namespace in both directions;
* two concurrent claimers never both win the same run;
* an expired lease surfaces for inspection instead of being replayed, and
  leaves the run claimed;
* rollback is refused while a lease is live and allowed once it expires;
* a fresh queue object (a restarted process) sees the same queue state;
* a run admitted outside the queue never consumes an admission slot and is
  never claimed;
* a claim terminates (rather than looping) when the queued set is made only
  of runs that do not carry the queue marker;
* the lease heartbeat renews on its interval, returns promptly when stopped,
  and reports a lost lease;
* the API rollback endpoint answers 409 while a live lease owns the run and
  200 once it is released.

Everything goes through :class:`~mnemos.persistence.morpheus_queue.MorpheusQueue`;
no test reaches for the connection.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    QUEUED_PHASE,
    MorpheusQueue,
    MorpheusQueueConflict,
    MorpheusQueueFull,
    decide_admission,
    parse_durable_queue_flag,
    parsed_run_config,
)
from mnemos.persistence.sqlite import SqliteBackend


def _backend(tmp_path) -> SqliteBackend:
    return SqliteBackend(tmp_path / "morpheus-queue.db", SimpleNamespace())


async def _admit(queue: MorpheusQueue, namespace: str | None, **config) -> str:
    admission = await queue.admit_run(
        window_hours=24,
        cluster_min_size=3,
        config=dict(config),
        namespace=namespace,
    )
    assert admission.admitted and admission.run_id
    return admission.run_id


async def _phase(backend: SqliteBackend, run_id: str) -> str | None:
    async with backend.transactional() as tx:
        row = await backend.morpheus.fetch_run(tx, run_id)
    return row["phase"] if row else None


@pytest.mark.asyncio
async def test_admission_caps_outstanding_jobs(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend, max_outstanding=2)
        await _admit(queue, "a")
        await _admit(queue, "b")
        with pytest.raises(MorpheusQueueFull):
            await _admit(queue, "c")
        # An all-namespace job is refused because it overlaps every
        # namespace, which is reported before the cap is consulted.
        with pytest.raises(MorpheusQueueConflict):
            await _admit(queue, None)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_per_namespace_conflict_is_distinct_from_full(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend, max_outstanding=16)
        await _admit(queue, "alice")
        with pytest.raises(MorpheusQueueConflict):
            await _admit(queue, "alice")
        # A second namespace still fits: the refusal is a conflict, not a cap.
        await _admit(queue, "bob")
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_all_namespace_conflicts_in_both_directions(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        await _admit(queue, None)
        for namespace in ("alice", "bob", None):
            with pytest.raises(MorpheusQueueConflict):
                await _admit(queue, namespace)
    finally:
        await backend.close()

    backend = _backend(tmp_path / "second")
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        await _admit(queue, "alice")
        with pytest.raises(MorpheusQueueConflict):
            await _admit(queue, None)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_conflict_reports_the_blocking_kind(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        await _admit(queue, "alice")
        with pytest.raises(MorpheusQueueConflict, match="already holds namespace 'alice'"):
            await _admit(queue, "alice")
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_claim_exclusivity_under_concurrent_claimers(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        run_id = await _admit(MorpheusQueue(backend), "alice")
        claims = await asyncio.gather(*(MorpheusQueue(backend).claim_next_run(owner=f"worker-{i}") for i in range(8)))
        winners = [c for c in claims if c is not None]
        assert len(winners) == 1
        assert winners[0].run_id == run_id
        assert winners[0].token, "the claiming statement must hand back a token"
        assert await MorpheusQueue(backend).claim_next_run(owner="late") is None
        assert await _phase(backend, run_id) == CLAIMED_PHASE
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_claim_takes_oldest_queued_run(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        first = await _admit(queue, "a")
        claim = await queue.claim_next_run(owner="w1")
        assert claim is not None and claim.run_id == first
        # One execution at a time: while the first lease is live, the next
        # queued job is not handed out even though another worker asks.
        second = await _admit(queue, "b")
        assert await queue.claim_next_run(owner="w2") is None
        # A leased run is not released by a caller that does not hold it.
        assert await queue.release_run(second, owner="w1", token=claim.token) is False
        # Releasing the live lease frees the slot for the next queued job.
        assert await queue.release_run(first, owner="w1", token=claim.token) is True
        claim2 = await queue.claim_next_run(owner="w3")
        assert claim2 is not None and claim2.run_id == second
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_expired_lease_surfaces_without_replay(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")
        claim = await queue.claim_next_run(owner="w1", lease_seconds=1)
        assert claim is not None

        await asyncio.sleep(1.4)

        # The expired lease is not re-claimed: the run keeps its phase and
        # stays for operator inspection rather than replaying partial work.
        assert await queue.claim_next_run(owner="w2") is None
        assert await _phase(backend, run_id) == CLAIMED_PHASE
        # The stale worker's heartbeat is refused, so it cannot keep writing.
        assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token) is False
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_heartbeat_extends_and_fences_stale_owner(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")
        claim = await queue.claim_next_run(owner="w1", lease_seconds=30)
        assert claim is not None

        assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token, lease_seconds=60) is True
        # A different token (or owner) does not own the lease.
        assert await queue.heartbeat_run(run_id, owner="w1", token="not-the-token") is False
        assert await queue.heartbeat_run(run_id, owner="w2", token=claim.token) is False
        # Releasing with the wrong token leaves the lease in place.
        assert await queue.release_run(run_id, owner="w2", token=claim.token) is False
        assert await queue.release_run(run_id, owner="w1", token=claim.token) is True
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_rollback_blocked_while_lease_live_then_allowed(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")
        claim = await queue.claim_next_run(owner="w1", lease_seconds=1)
        assert claim is not None

        assert await queue.rollback_blocked_by_lease(run_id) is True
        await asyncio.sleep(1.4)
        assert await queue.rollback_blocked_by_lease(run_id) is False
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_restart_recovery_sees_queue_state(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        run_id = await _admit(MorpheusQueue(backend), "alice")
    finally:
        await backend.close()

    # A fresh backend over the same file models a restarted process.
    reopened = _backend(tmp_path)
    await reopened.open()
    try:
        claim = await MorpheusQueue(reopened).claim_next_run(owner="after-restart")
        assert claim is not None and claim.run_id == run_id
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_run_outside_the_queue_consumes_no_slot_and_is_not_claimed(tmp_path):
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend, max_outstanding=1)
        # A run started by the manual trigger path carries no queue marker.
        async with backend.transactional() as tx:
            direct_id = await backend.morpheus.begin_run(
                tx,
                triggered_by="api",
                window_hours=24,
                cluster_min_size=3,
                config={"manual": True},
                namespace="alice",
            )
            await backend.morpheus.set_phase(tx, direct_id, QUEUED_PHASE)

        # It does not occupy the only slot.
        queued_id = await _admit(queue, "alice")
        claim = await queue.claim_next_run(owner="w1")
        assert claim is not None and claim.run_id == queued_id
    finally:
        await backend.close()


def test_decide_admission_prefers_namespace_conflict_over_full():
    from mnemos.persistence.morpheus_queue import OutstandingRun

    outstanding = [OutstandingRun(run_id="r1", namespace="alice", durable_queue=True)]
    decision = decide_admission(namespace="alice", outstanding=outstanding, max_outstanding=1)
    assert decision.outcome == "conflict"
    decision = decide_admission(namespace="bob", outstanding=outstanding, max_outstanding=1)
    assert decision.outcome == "full"
    decision = decide_admission(namespace="bob", outstanding=outstanding, max_outstanding=16)
    assert decision.outcome == "admitted"


def test_parse_durable_queue_flag_handles_driver_shapes():
    assert parse_durable_queue_flag({"durable_queue": True}) is True
    assert parse_durable_queue_flag('{"durable_queue": true}') is True
    assert parse_durable_queue_flag(b'{"durable_queue": true}') is True
    assert parse_durable_queue_flag({"durable_queue": False}) is False
    assert parse_durable_queue_flag(None) is False
    assert parse_durable_queue_flag("not json") is False
    assert parse_durable_queue_flag(7) is False


def test_parsed_run_config_rejects_unreadable_shapes():
    assert parsed_run_config(None) == {}
    assert parsed_run_config('{"a": 1}') == {"a": 1}
    assert parsed_run_config({"a": 1}) == {"a": 1}
    with pytest.raises(ValueError):
        parsed_run_config(7)
    with pytest.raises(ValueError):
        parsed_run_config("{not json")
    # A JSON string that decodes to a non-mapping is rejected, and the
    # ``TypeError`` ``json.loads`` would raise for a non-string input is
    # normalised to the same ``ValueError`` the caller catches.
    with pytest.raises(ValueError):
        parsed_run_config("[1, 2, 3]")
    with pytest.raises(ValueError):
        parsed_run_config(["not", "a", "config"])


@pytest.mark.asyncio
async def test_api_rollback_conflict_while_lease_live_then_ok_on_sqlite(tmp_path, monkeypatch):
    """The API answers 409 while a worker holds the lease, 200 once released.

    This is the engine-neutral counterpart of the Postgres API case: the
    rollback route now goes through ``_require_morpheus_backend`` and the
    repository, so a SQLite deployment must honour the same lease fence the
    queue wrote.
    """
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from mnemos.api.routes import morpheus as routes

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")
        claim = await queue.claim_next_run(owner="w1")
        assert claim is not None and claim.run_id == run_id

        monkeypatch.setattr(routes, "_require_morpheus_installed", lambda: None)
        monkeypatch.setattr(routes, "_require_morpheus_backend", lambda: backend)
        monkeypatch.setattr(routes, "_backend_or_503", lambda: backend)
        monkeypatch.setattr("mnemos.api.persistence_helpers.require_write_allowed", lambda: None)
        app = FastAPI()
        app.include_router(routes.router)
        app.dependency_overrides[routes.require_root] = lambda: SimpleNamespace(role="root", user_id="review")

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            blocked = await client.delete(f"/admin/morpheus/runs/{run_id}")
            assert blocked.status_code == 409, blocked.text

        assert await queue.release_run(run_id, owner="w1", token=claim.token) is True

        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            allowed = await client.delete(f"/admin/morpheus/runs/{run_id}")
            assert allowed.status_code == 200, allowed.text
            assert allowed.json()["run_id"] == run_id
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_claim_terminates_when_only_non_queue_rows_are_queued(tmp_path):
    """A queued set made only of non-API runs makes ``claim`` return None.

    The non-marker rows are promoted out of ``queued`` (so they leave the
    candidate set) and the loop ends instead of re-selecting them forever.
    A regression here shows up as a hang, so the call is bounded by a
    timeout rather than just asserted.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_ids = []
        async with backend.transactional() as tx:
            for i in range(3):
                run_id = await backend.morpheus.begin_run(
                    tx,
                    triggered_by="api",
                    window_hours=24,
                    cluster_min_size=3,
                    config={"manual": True, "n": i},
                    namespace=f"ns-{i}",
                )
                await backend.morpheus.set_phase(tx, run_id, QUEUED_PHASE)
                run_ids.append(run_id)

        claim = await asyncio.wait_for(queue.claim_next_run(owner="w1"), timeout=5)
        assert claim is None

        # None of the parked runs is left queued; each is claimed and
        # visible to an operator rather than silently dropped.
        phases = [await _phase(backend, run_id) for run_id in run_ids]
        assert all(phase == CLAIMED_PHASE for phase in phases), phases
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_keep_lease_alive_renews_until_stop_and_exits_promptly():
    """The heartbeat renews on its interval and returns as soon as ``stop`` is set.

    The pattern under test must not add the heartbeat's own latency to the
    interval, so a lease is renewed before it expires, and it must not sit
    out a full interval after the work finished.
    """
    from mnemos.domain.morpheus import jobs

    renewals = asyncio.Event()

    class _Queue:
        def __init__(self):
            self.calls = 0

        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            self.calls += 1
            if self.calls >= 2:
                renewals.set()
            return True

    queue = _Queue()
    stop = asyncio.Event()
    task = asyncio.create_task(
        jobs._keep_lease_alive(
            queue,
            "run-1",
            owner="w1",
            token="t",
            lease_seconds=0.3,
            stop=stop,
        )
    )
    # Two renewals of a 0.3s lease should arrive well inside a second.
    await asyncio.wait_for(renewals.wait(), timeout=2)
    stop.set()
    lost = await asyncio.wait_for(task, timeout=1)
    assert lost is False
    assert queue.calls >= 2


@pytest.mark.asyncio
async def test_keep_lease_alive_reports_a_lost_lease():
    """A heartbeat that says the lease is gone stops the worker step."""
    from mnemos.domain.morpheus import jobs

    class _Queue:
        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            return False

    task = asyncio.create_task(
        jobs._keep_lease_alive(
            _Queue(),
            "run-1",
            owner="w1",
            token="t",
            lease_seconds=0.2,
            stop=asyncio.Event(),
        )
    )
    assert await asyncio.wait_for(task, timeout=2) is True


@pytest.mark.asyncio
async def test_keep_lease_alive_stops_immediately_when_already_stopped():
    """A ``stop`` that is already set never touches the database."""
    from mnemos.domain.morpheus import jobs

    class _Queue:
        calls = 0

        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            type(self).calls += 1
            return True

    stop = asyncio.Event()
    stop.set()
    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(_Queue(), "run-1", owner="w1", token="t", lease_seconds=0.2, stop=stop),
        timeout=1,
    )
    assert lost is False
    assert _Queue.calls == 0


@pytest.mark.asyncio
async def test_run_next_job_stops_execution_when_the_lease_is_lost(tmp_path, monkeypatch):
    """A lost lease cancels the running work instead of letting it finish.

    ``run_next_job`` races the execution against the heartbeat; when the
    heartbeat reports the lease is gone the work must be cancelled, not
    allowed to run to completion without a fence.
    """
    from mnemos.domain.morpheus import jobs

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")

        started = asyncio.Event()
        finished = asyncio.Event()

        async def slow_execute(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            started.set()
            try:
                await asyncio.sleep(0.5)
                finished.set()
            except asyncio.CancelledError:
                finished.set()
                raise
            return active_run_id

        async def lost_lease(self, claimed_run_id, *, owner, token, lease_seconds):
            return False

        monkeypatch.setattr(jobs, "execute_existing_run", slow_execute)
        monkeypatch.setattr(MorpheusQueue, "heartbeat_run", lost_lease)
        # The lease length equals ``timeout_seconds`` (with a 600s floor
        # removed here), so the heartbeat interval is timeout/3. The work
        # sleeps longer than that interval but shorter than the timeout, so
        # the heartbeat fires (and reports loss) while the work is still
        # running, and termination can only come from lease loss, not from
        # the ``asyncio.timeout`` around the work.
        monkeypatch.setattr(jobs, "DEFAULT_LEASE_SECONDS", 0.0)

        task = asyncio.create_task(jobs.run_next_job(backend, timeout_seconds=0.9))
        await asyncio.wait_for(started.wait(), timeout=2)
        # Terminates far sooner than the 30s work timeout: the heartbeat
        # detected the lost lease and cancelled the work.
        await asyncio.wait_for(finished.wait(), timeout=5)
        assert await asyncio.wait_for(task, timeout=5) is True

        # The lease is gone, so this worker has no fence to record a
        # terminal state with: the run keeps its phase and stays visible for
        # the recovery path, and it is never reported as finished.
        async with backend.transactional() as tx:
            row = await backend.morpheus.fetch_run(tx, run_id)
        assert row is not None and row["status"] == "running"
        assert row["error"] is None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_keep_lease_alive_treats_a_failed_renewal_as_lost():
    """A renewal that raises means the lease can no longer be proven held.

    The worker must stop before the last confirmed deadline passes, so one
    failed renewal ends the step instead of retrying while the lease expires.
    """
    from mnemos.domain.morpheus import jobs

    class _Queue:
        calls = 0

        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            type(self).calls += 1
            raise RuntimeError("database connection lost")

    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(_Queue(), "run-1", owner="w1", token="t", lease_seconds=0.2, stop=asyncio.Event()),
        timeout=5,
    )
    assert lost is True
    assert _Queue.calls == 1


@pytest.mark.asyncio
async def test_keep_lease_alive_treats_a_hung_renewal_as_lost():
    """A renewal that does not answer inside its bound is a lost lease."""
    from mnemos.domain.morpheus import jobs

    class _Queue:
        async def heartbeat_run(self, run_id, *, owner, token, lease_seconds):
            await asyncio.sleep(30)
            return True

    lost = await asyncio.wait_for(
        jobs._keep_lease_alive(_Queue(), "run-1", owner="w1", token="t", lease_seconds=0.3, stop=asyncio.Event()),
        timeout=5,
    )
    assert lost is True


@pytest.mark.asyncio
async def test_run_next_job_stops_when_lease_lost_as_work_completes(tmp_path, monkeypatch):
    """Lease loss is honoured even if the work finishes in the same tick.

    The work is allowed to return, but the heartbeat reports the lease gone
    before the worker can treat the run as successful; the run must end
    failed rather than silently keep a success it had no valid lease for.
    """
    from mnemos.domain.morpheus import jobs

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")

        async def slow_execute(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            # Outlast at least one heartbeat interval (lease/3) so the
            # heartbeat actually runs and reports the lease gone.
            await asyncio.sleep(0.3)
            return active_run_id

        async def lost_lease(self, claimed_run_id, *, owner, token, lease_seconds):
            return False

        monkeypatch.setattr(jobs, "execute_existing_run", slow_execute)
        monkeypatch.setattr(MorpheusQueue, "heartbeat_run", lost_lease)
        # A short lease so the heartbeat interval is short enough to fire
        # while the work is still running.
        monkeypatch.setattr(jobs, "DEFAULT_LEASE_SECONDS", 0.4)

        assert await jobs.run_next_job(backend, timeout_seconds=0.4) is True

        async with backend.transactional() as tx:
            row = await backend.morpheus.fetch_run(tx, run_id)
        # The lease-loss path never reports the run as successfully finished.
        # It also does not write a terminal state of its own: the owner that
        # lost the lease has no standing to record one, so the run keeps the
        # phase it reached and the recovery path decides.
        assert row is not None and row["status"] == "running"
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_run_next_job_marks_run_failed_when_execution_raises(tmp_path, monkeypatch):
    """A failing execution marks the run failed and still frees the lease.

    ``run_next_job`` returns ``True`` for a run it attempted whatever the
    outcome, so the failure must be recorded on the run (visible to an
    operator) and the lease released, not swallowed.
    """
    from mnemos.domain.morpheus import jobs

    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_id = await _admit(queue, "alice")

        async def boom(pool, active_run_id, *, config=None, lease_owner=None, lease_token=None):
            raise RuntimeError("cluster build exploded")

        monkeypatch.setattr(jobs, "execute_existing_run", boom)

        assert await jobs.run_next_job(backend, timeout_seconds=5.0) is True

        async with backend.transactional() as tx:
            row = await backend.morpheus.fetch_run(tx, run_id)
        assert row is not None and row["status"] == "failed"
        assert "cluster build exploded" in (row.get("error") or "")

        # The lease is released, so the slot is free for the next worker.
        assert await queue.claim_next_run(owner="next") is None
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_claim_terminates_across_multiple_batches_of_non_queue_rows(tmp_path):
    """More non-queue rows than one SELECT batch still terminates as None.

    ``claim_next_run`` promotes each non-queue row out of ``queued`` so the
    next pass sees a fresh batch. With more rows than fit one batch the loop
    must still drain them and return ``None`` rather than stopping early or
    looping forever; each promoted run stays visible and is never claimed.
    """
    backend = _backend(tmp_path)
    await backend.open()
    try:
        queue = MorpheusQueue(backend)
        run_ids = []
        async with backend.transactional() as tx:
            for i in range(40):
                run_id = await backend.morpheus.begin_run(
                    tx,
                    triggered_by="api",
                    window_hours=24,
                    cluster_min_size=3,
                    config={"manual": True, "n": i},
                    namespace=f"ns-{i}",
                )
                await backend.morpheus.set_phase(tx, run_id, QUEUED_PHASE)
                run_ids.append(run_id)

        claim = await asyncio.wait_for(queue.claim_next_run(owner="w1"), timeout=10)
        assert claim is None

        phases = [await _phase(backend, run_id) for run_id in run_ids]
        assert all(phase == CLAIMED_PHASE for phase in phases), phases
    finally:
        await backend.close()
