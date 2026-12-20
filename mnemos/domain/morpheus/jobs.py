"""Bounded execution of persisted MORPHEUS jobs, outside HTTP requests.

The queue itself (admission, claiming, leases) lives behind the persistence
ABC — see :mod:`mnemos.persistence.morpheus_queue`. This module only runs
the work: it leases one queued run, executes it under a timeout while
renewing the lease, and releases the lease when the run reaches a terminal
state. No database session is held across the run, so the engine that
serves the queue is an operator choice rather than a wiring constraint.
"""

import asyncio
import logging
import os
import socket
import time
import uuid

from mnemos.persistence.morpheus_queue import (
    DEFAULT_LEASE_SECONDS,
    LeaseLost,
    MorpheusExecutionActive,
    MorpheusQueue,
    queue_served_by,
)

from .runner import _ACTIVE_LEASE, LeaseLostError, _ExecutionLease, execute_existing_run, fail_run

logger = logging.getLogger(__name__)

#: Seconds between lease renewals. A third of the default lease leaves two
#: failed heartbeats before another worker could take the run.
DEFAULT_HEARTBEAT_SECONDS = DEFAULT_LEASE_SECONDS / 3

#: Fraction of the lease one heartbeat may take before it is abandoned. A
#: heartbeat that has not answered inside a third of the lease is no longer
#: evidence the lease is held, and there is still time before the deadline
#: for the worker to notice and stop writing.
DEFAULT_HEARTBEAT_TIMEOUT_FRACTION = 3.0

#: Upper bound on waiting for a cancelled execution to finish unwinding.
#: Exceeding it is logged; the worker then stops unwinding the run itself
#: without recording a terminal state, leaves the lease to expire, and
#: surfaces the run for operator inspection.
CANCEL_DRAIN_SECONDS = 30.0

#: Error recorded when a queued worker is cancelled before the run finished.
CANCELLED_RUN_ERROR = "queue worker cancelled; inspect partial run before retry"


def _worker_owner() -> str:
    """Per-process lease owner: host, pid and a random suffix."""
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def _consume_task_result(task: "asyncio.Future") -> None:
    """Retrieve an abandoned renewal's outcome so it is never logged as unretrieved."""
    if not task.cancelled():
        task.exception()


async def _keep_lease_alive(
    queue: MorpheusQueue,
    run_id: str,
    *,
    owner: str,
    token: str,
    lease_seconds: float,
    stop: asyncio.Event,
    claimed_at: float | None = None,
) -> bool:
    """Renew the lease on a timer until ``stop`` is set.

    Returns ``True`` when the lease was lost before the work finished; the
    caller uses that to stop executing instead of writing without a lease.

    The worker must stop *before* the last confirmed deadline passes, not
    after a streak of missed renewals. The interval therefore waits only
    ``lease / 3`` (measured between renewals, so each renewal lands inside
    one third of the way to the previous deadline), and a renewal that has
    not answered inside ``lease / 3`` is already a lost lease: one bounded
    failure stops the worker instead of letting three failures run past the
    deadline. ``stop`` cancels the sleep immediately, so the caller's
    ``finally`` block never waits a full interval for a finished run.
    """
    interval = max(lease_seconds / 3.0, 0.05)
    heartbeat_timeout = max(lease_seconds / DEFAULT_HEARTBEAT_TIMEOUT_FRACTION, 0.05)
    # The last CONFIRMED deadline, on the monotonic clock and measured from
    # *before* the request that confirmed it (the lease cannot have been
    # granted earlier than the request started, so this never overstates it).
    # ``claimed_at`` is that instant for the claim itself.
    deadline = (claimed_at if claimed_at is not None else time.monotonic()) + lease_seconds
    while not stop.is_set():
        remaining = deadline - time.monotonic()
        # Wait the usual interval, but never past the point where a renewal
        # could still be asked for and answered inside the confirmed lease.
        wait = min(interval, max(remaining - heartbeat_timeout, 0.0))
        if wait > 0:
            try:
                await asyncio.wait_for(stop.wait(), timeout=wait)
                return False
            except asyncio.TimeoutError:
                pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            logger.warning("MORPHEUS lease for run %s reached its confirmed deadline; stopping the worker step", run_id)
            return True
        request_bound = min(heartbeat_timeout, remaining)
        requested_at = time.monotonic()
        # The renewal runs as its own task and the bound is applied with
        # ``asyncio.wait``: ``wait_for`` would block until a renewal that
        # delays or swallows cancellation finished unwinding, so the worker
        # could outlive the lease it was supposed to stop at.
        renewal = asyncio.ensure_future(
            queue.heartbeat_run(run_id, owner=owner, token=token, lease_seconds=lease_seconds)
        )
        try:
            finished, _pending = await asyncio.wait({renewal}, timeout=request_bound)
            if not finished:
                renewal.cancel()
                renewal.add_done_callback(_consume_task_result)
                logger.warning(
                    "MORPHEUS lease renewal for run %s timed out after %.3fs; treating the lease as lost",
                    run_id,
                    request_bound,
                )
                return True
            held = renewal.result()
        except asyncio.CancelledError:
            renewal.cancel()
            renewal.add_done_callback(_consume_task_result)
            raise
        except Exception:
            logger.warning(
                "MORPHEUS lease renewal for run %s failed; treating the lease as lost",
                run_id,
                exc_info=True,
            )
            return True
        if not held:
            logger.warning("MORPHEUS lease for run %s was lost; stopping the worker step", run_id)
            return True
        deadline = requested_at + lease_seconds
    return False


async def _drain_execution(execution: asyncio.Task, *, timeout_seconds: float) -> bool:
    """Wait for a cancelled execution to finish unwinding.

    Returns ``True`` when the execution ended; ``False`` when it did not
    finish inside ``timeout_seconds`` (the execution's own bound, applied
    to the first wait as well). The wait is shielded so the caller's own
    cancellation cannot abandon the task mid-unwind.

    When the execution still has not unwound, the caller must not
    terminalise the run or release the lease: a step that never stopped may
    still be writing, and releasing or recording a state would open exactly
    the overlap the lease exists to prevent. The caller logs the situation,
    cancels the stuck task, leaves the lease to expire, and surfaces the run
    for operator inspection.
    """
    current = asyncio.current_task()
    cancellations_before = current.cancelling() if current is not None else 0
    try:
        await asyncio.wait_for(asyncio.shield(execution), timeout=timeout_seconds)
    except asyncio.CancelledError:
        # Either the execution ended by raising CancelledError (part of
        # finishing) or the CALLER was cancelled while waiting. A new
        # cancellation of the caller is told apart by its cancellation count,
        # not by whether the execution happened to finish in the same tick.
        if current is not None and current.cancelling() > cancellations_before:
            raise
    except TimeoutError:
        # A drain that timed out is a failed drain even if the execution
        # finished a moment later: the lease is kept after ANY timed-out drain.
        return False
    except Exception:
        # A failure raised while unwinding is handled by the ``done()`` check.
        pass
    return execution.done()


def _heartbeat_reported_loss(heartbeat: "asyncio.Future") -> bool:
    """Whether the renewal task has already finished and reported a lost lease."""
    if not heartbeat.done() or heartbeat.cancelled():
        return False
    try:
        return bool(heartbeat.result())
    except Exception:
        return True


async def _fail_run_fenced(backend, run_id: str, error: str, *, owner: str, token: str) -> None:
    """Record a failure for a leased run, verifying the lease in the same transaction.

    The lease context is set inside the execution task, so the worker's own
    terminal writes, which run in the parent task, must establish it
    explicitly. A lost lease raises :class:`LeaseLost` from inside the
    transaction and leaves the run unchanged.
    """
    marker = _ACTIVE_LEASE.set(_ExecutionLease(run_id=run_id, owner=owner, token=token))
    try:
        await fail_run(backend, run_id, error)
    finally:
        _ACTIVE_LEASE.reset(marker)


async def _run_next_job_advisory(backend, *, timeout_seconds: float) -> bool:
    """PostgreSQL worker path: one execution slot under a session advisory lock.

    Unchanged from before the lease queue. Backends without a connection pool
    (engines that serve neither queue) have nothing to run.
    """
    if getattr(backend, "_pool", None) is None:
        return False
    from mnemos.persistence.morpheus_jobs import PostgresMorpheusJobs

    queue = PostgresMorpheusJobs(backend)
    async with queue.execution_slot() as acquired:
        if not acquired:
            return False
        job = await queue.claim()
        if job is None:
            return False
        run_id, config = job
        try:
            async with asyncio.timeout(timeout_seconds):
                await execute_existing_run(backend._pool, run_id, config=config)
        except asyncio.CancelledError:
            await asyncio.shield(fail_run(backend, run_id, CANCELLED_RUN_ERROR))
            raise
        except Exception as exc:
            await fail_run(backend, run_id, f"queue execution failed: {type(exc).__name__}: {exc}")
            logger.exception("MORPHEUS queued run %s failed", run_id)
        return True


async def run_next_job(backend, *, timeout_seconds: float = 600) -> bool:
    """Lease and execute at most one queued run.

    Returns ``True`` when a run was processed (whatever its outcome) and
    ``False`` when nothing was queued. Engines that do not serve the lease
    queue use the PostgreSQL advisory-lock path (or return ``False``).

    Every worker-initiated terminal write is fenced by the claimed lease.
    A write that would land without the fence — because the lease expired,
    was released, or was superseded — raises :class:`LeaseLost` from inside
    the transaction and leaves the run untouched: the worker then stops
    unwinding that run without recording a terminal state and without
    releasing the lease it no longer holds.

    Ordering matters as much as the work itself. Every exit path first
    stops the execution and waits for it to finish unwinding (a cancelled
    step can still hold a transaction open), then records the run's
    outcome only if the fence is still open, then releases the lease.
    Releasing the lease before the execution has unwound would let another
    operation — a claim, an operator rollback — begin while a step of this
    run is still writing, which is exactly the overlap the lease exists to
    prevent.

    A run whose lease is lost is not marked failed by this worker: without
    the lease the write would be unfenced, and the run's fate belongs to
    whoever holds or inspects the lease (operator recovery marks it).
    """
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    if not queue_served_by(backend):
        return await _run_next_job_advisory(backend, timeout_seconds=timeout_seconds)
    owner = _worker_owner()
    queue = MorpheusQueue(backend)
    lease_seconds = float(max(timeout_seconds, DEFAULT_LEASE_SECONDS))
    claim_requested_at = time.monotonic()
    claim = await queue.claim_next_run(owner=owner, lease_seconds=lease_seconds)
    if claim is None:
        return False
    run_id = claim.run_id
    stop = asyncio.Event()
    heartbeat = asyncio.create_task(
        _keep_lease_alive(
            queue,
            run_id,
            owner=owner,
            token=claim.token,
            lease_seconds=lease_seconds,
            stop=stop,
            claimed_at=claim_requested_at,
        )
    )

    async def _execute() -> None:
        # The same bound applies to the first wait as to any later renewal
        # wait; ``asyncio.timeout`` covers the whole execution lifetime.
        async with asyncio.timeout(timeout_seconds):
            await execute_existing_run(
                None,
                run_id,
                config=claim.config,
                lease_owner=owner,
                lease_token=claim.token,
            )

    execution = asyncio.create_task(_execute())
    lease_lost = False
    shutdown_requested = False

    async def _drain() -> bool:
        """Drain the execution; a cancellation of this worker is deferred, not lost.

        The lease handling in the exit path still has to run, so the
        cancellation is recorded here and re-raised once that is done.
        """
        nonlocal shutdown_requested
        try:
            return await _drain_execution(execution, timeout_seconds=CANCEL_DRAIN_SECONDS)
        except asyncio.CancelledError:
            shutdown_requested = True
            return False

    try:
        # Race the work against the heartbeat: the moment the heartbeat
        # reports the lease is gone, stop executing instead of writing
        # without a fence. ``stop`` is what ends the heartbeat when the work
        # finishes first, so exactly one of the two waits returns first.
        done, _ = await asyncio.wait(
            {execution, heartbeat},
            timeout=timeout_seconds + CANCEL_DRAIN_SECONDS,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done:
            # Neither the work nor the heartbeat finished inside the run's own
            # bound plus the unwind allowance: a phase is suppressing the
            # cancellation ``asyncio.timeout`` issued. Stop it, wait for it
            # once more, and leave the lease to expire for inspection.
            execution.cancel()
            await _drain()
            raise MorpheusExecutionActive(f"MORPHEUS run {run_id} did not stop at its time bound")
        # Evaluate the heartbeat whenever it finished, even if the work
        # finished in the same tick: a completed work item says nothing about
        # whether the lease survived while it ran. If the heartbeat itself
        # raised, that is a signal the lease could not be maintained; treat
        # it as a lost lease rather than masking it.
        if heartbeat in done:
            try:
                lease_lost = bool(heartbeat.result())
            except Exception:
                logger.warning("MORPHEUS lease renewal for run %s ended abnormally", run_id, exc_info=True)
                lease_lost = True
        if lease_lost and not execution.done():
            logger.warning("MORPHEUS run %s lost its lease; cancelling the worker step", run_id)
            execution.cancel()
            drained = await _drain()
            if not drained:
                lease_lost = True
                logger.warning(
                    "MORPHEUS run %s still unwinding after %.0fs; leaving the lease to expire and "
                    "surfacing the run for inspection",
                    run_id,
                    timeout_seconds,
                )
                execution.cancel()
            # The fence is closed: record nothing, release nothing. The run
            # keeps the phase it reached and the stale lease row remains for
            # the recovery path to inspect.
            raise MorpheusExecutionActive(f"MORPHEUS run {run_id} lost its lease during execution")
        # The work finished (or was cancelled above); await it so any
        # exception it raised is propagated and handled below. When both
        # finished in the same tick the work's own outcome wins, so a real
        # execution failure is not hidden behind the lease-loss branch.
        await execution
    except asyncio.CancelledError:
        # Stop the work and let it finish unwinding before anything else
        # touches the run or the lease.
        execution.cancel()
        drained = await _drain()
        if not drained:
            lease_lost = True
            # The execution never unwound. Writing a terminal state now
            # would race a step that is still writing, and releasing the
            # lease would open the slot for a second worker on the same run.
            logger.warning(
                "MORPHEUS run %s did not finish unwinding within %.0fs of cancellation; "
                "not terminalising it and leaving the lease to expire for operator inspection",
                run_id,
                timeout_seconds,
            )
            execution.cancel()
        elif lease_lost or _heartbeat_reported_loss(heartbeat):
            lease_lost = True
            logger.warning("MORPHEUS run %s cancelled after its lease was reported lost; not recording", run_id)
        else:
            try:
                await asyncio.shield(
                    _fail_run_fenced(backend, run_id, CANCELLED_RUN_ERROR, owner=owner, token=claim.token)
                )
            except (asyncio.CancelledError, LeaseLost, Exception):
                lease_lost = True
                # Cancelled again while recording, or the lease left no
                # standing to record: either way the run is left for the
                # operator path unchanged.
                logger.warning("MORPHEUS run %s could not be marked cancelled", run_id)
        raise
    except LeaseLostError:
        lease_lost = True
        # The fence closed mid-run, so the worker already stopped writing
        # and declining to record a terminal state is the point: the run
        # keeps the phase it reached for whoever inspects the lease.
        logger.warning("MORPHEUS queued run %s stopped after losing its lease", run_id)
    except MorpheusExecutionActive:
        lease_lost = True
        # The heartbeat reported the lease gone before the work noticed.
        # Same reasoning as above: no terminal write without the fence.
        logger.warning("MORPHEUS queued run %s stopped after losing its lease", run_id)
    except LeaseLost:
        lease_lost = True
        logger.warning("MORPHEUS queued run %s lost its lease before its result could be recorded", run_id)
    except Exception as exc:
        if lease_lost:
            # The worker already declared the lease lost; a renewal that
            # merely timed out can leave the database lease live, so no
            # terminal write is attempted on its authority.
            logger.warning("MORPHEUS queued run %s failed after losing its lease; not recording", run_id)
        else:
            try:
                await _fail_run_fenced(
                    backend,
                    run_id,
                    f"queue execution failed: {type(exc).__name__}: {exc}",
                    owner=owner,
                    token=claim.token,
                )
            except asyncio.CancelledError:
                # Shutdown arrived mid-write: the failure may not have been
                # recorded, so the lease stays as recovery evidence.
                lease_lost = True
                shutdown_requested = True
            except LeaseLost:
                # The lease left the worker with no standing to record the
                # failure; the transaction was aborted, so the run is untouched
                # and surfaces for whoever holds or inspects the lease.
                lease_lost = True
                logger.warning("MORPHEUS queued run %s lost its lease before its failure could be recorded", run_id)
            except Exception:
                # The outcome was not recorded: keep the lease as the
                # recovery evidence instead of releasing a run that is still
                # claimed and nonterminal.
                lease_lost = True
                logger.exception("MORPHEUS queued run %s: recording its failure also failed", run_id)
        logger.exception("MORPHEUS queued run %s failed", run_id)
    finally:
        # Order on every exit path: the execution is finished (or was drained
        # or abandoned above), the heartbeat is stopped, and only then is the
        # lease released — unless the fence is already closed, in which case
        # the release is refused by the token and left for expiry.
        if not execution.done():
            execution.cancel()
            if not await _drain():
                lease_lost = True
                logger.warning(
                    "MORPHEUS run %s did not finish unwinding in the exit path; leaving it "
                    "and its lease for operator inspection",
                    run_id,
                )
                execution.cancel()
        if heartbeat.done() and not heartbeat.cancelled():
            try:
                lease_lost = lease_lost or bool(heartbeat.result())
            except Exception:
                lease_lost = True
        stop.set()
        heartbeat.cancel()
        # The heartbeat task ends by raising CancelledError (or by
        # returning False); either way its result is not interesting here.
        # ``asyncio.wait`` raises CancelledError only when THIS task is
        # cancelled; the heartbeat's own cancellation is read from the task.
        # A worker cancelled during cleanup still finishes the lease handling
        # below and then re-raises, so shutdown is never swallowed.
        try:
            await asyncio.wait({heartbeat})
        except asyncio.CancelledError:
            shutdown_requested = True
        if heartbeat.done() and not heartbeat.cancelled() and heartbeat.exception() is not None:
            logger.warning(
                "MORPHEUS lease renewal task for run %s ended abnormally", run_id, exc_info=heartbeat.exception()
            )
        # Shielding keeps the release from being cancelled along with the
        # worker, so a cancelled run always frees its lease for the operator
        # when it still holds it; a fence that is already closed makes the
        # token mismatch and the row is left untouched.
        if not execution.done():
            # The execution never finished unwinding: a step may still be
            # writing, so the lease is NOT released. It expires on its own and
            # the run is surfaced for operator inspection.
            logger.warning("MORPHEUS run %s: lease left to expire because execution has not stopped", run_id)
        elif lease_lost:
            # The lease was lost (or could not be renewed): its row is the
            # recovery evidence, so it is left for expiry or the operator
            # path rather than deleted by a worker with no standing.
            logger.warning("MORPHEUS run %s: lease lost; leaving the lease row for inspection", run_id)
        else:
            try:
                await asyncio.shield(queue.release_run(run_id, owner=owner, token=claim.token))
            except Exception:
                logger.warning("MORPHEUS could not release the lease for run %s", run_id, exc_info=True)
        if shutdown_requested:
            raise asyncio.CancelledError
    return True


async def morpheus_job_worker(backend) -> None:
    """Poll the queue forever; each pass tries to run one queued job."""
    while True:
        try:
            if await run_next_job(backend):
                continue
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("MORPHEUS queue polling failed")
        await asyncio.sleep(1)
