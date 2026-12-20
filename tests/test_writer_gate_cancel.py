"""Writer-gate acquisition must release the gate for an abandoned waiter."""

from __future__ import annotations

import asyncio
import threading
import time

from mnemos.persistence.sqlite import _WriterGateAcquire


def _run(coro) -> None:
    # Own loop closed without joining executor threads, so a blocked worker
    # cannot hang the test (asyncio.run would wait for it).
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(coro)
    finally:
        loop.close()


def _wait(cond, timeout=5.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


def test_cancelled_waiter_releases_gate_after_holder_lets_go() -> None:
    gate = threading.Lock()
    gate.acquire()  # held from another thread/context
    acq = _WriterGateAcquire(gate)

    async def scenario() -> None:
        task = asyncio.ensure_future(acq.acquire())
        await asyncio.sleep(0.05)  # worker is now blocked on the gate
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    _run(scenario())
    gate.release()  # holder lets go; the abandoned worker takes then releases
    assert _wait(lambda: acq._state == _WriterGateAcquire._RELEASED)
    assert not gate.locked()
    # the gate is usable again
    assert gate.acquire(timeout=1)
    gate.release()


def test_acquire_then_release_normal_path() -> None:
    gate = threading.Lock()
    acq = _WriterGateAcquire(gate)

    async def scenario() -> None:
        await acq.acquire()
        assert gate.locked()
        acq.release()

    _run(scenario())
    assert not gate.locked()


def test_cancel_before_worker_starts_never_takes_gate() -> None:
    gate = threading.Lock()
    acq = _WriterGateAcquire(gate)

    async def scenario() -> None:
        task = asyncio.ensure_future(acq.acquire())
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    _run(scenario())
    assert _wait(lambda: not gate.locked())
    assert gate.acquire(timeout=1)
    gate.release()
