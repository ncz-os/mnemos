"""Db2 pool acquire() cancellation accounting.

A task cancelled while the pool is opening a physical connection must leave
the pool's bookkeeping unchanged:

* the ``_reserved`` slot is released as part of the cancellation, so the pool
  does not lose a slot for the rest of the process lifetime (which shows up as
  every later acquire blocking until ``acquire_timeout``);
* a connection that finishes opening afterwards is closed exactly once rather
  than leaking;
* a connection that was already handed out is never closed by the cleanup path;
* ``close()`` still drains every detached cleanup task.

The pool is exercised directly with a stubbed ``_open``; no real Db2 driver is
involved.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from mnemos.persistence.db2 import _Db2AsyncConnectionPool


class _FakePool:
    """Pool plus a stand-in ``_open`` that records every closed handle."""

    def __init__(self, max_size: int = 2) -> None:
        self.pool = _Db2AsyncConnectionPool({"DATABASE": "test"}, min_size=0, max_size=max_size)
        self.closed: list[MagicMock] = []

    def handle(self) -> MagicMock:
        conn = MagicMock()
        conn._mnemos_discard = False
        conn.close = AsyncMock(side_effect=lambda: self.closed.append(conn))
        return conn

    def opener(self, delay: float):
        async def _open() -> MagicMock:
            await asyncio.sleep(delay)
            return self.handle()

        return _open


async def _hold_one(pool: _Db2AsyncConnectionPool) -> None:
    async with pool.acquire():
        await asyncio.sleep(0.05)


async def _cancel_while_opening(pool: _Db2AsyncConnectionPool) -> None:
    """Start an acquire that is still opening, cancel it, and await it."""
    task = asyncio.create_task(_hold_one(pool))
    await asyncio.sleep(0.02)  # let the task reach the shielded open
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def _take_then_cancel(pool: _Db2AsyncConnectionPool) -> None:
    """Hand out one connection, cancel its holder, then cancel a second
    acquire while the pool is opening a replacement.

    This is the shape that matters for accounting: the cancelled holder's
    connection is released back to the pool, so the cancelled replacement open
    is the only thing holding a reservation.
    """
    started = asyncio.Event()

    async def hold_until_cancelled() -> None:
        async with pool.acquire():
            started.set()
            await asyncio.sleep(5)

    holder = asyncio.create_task(hold_until_cancelled())
    await started.wait()
    holder.cancel()
    with pytest.raises(asyncio.CancelledError):
        await holder
    await asyncio.sleep(0)  # let the release run: connection back in _idle

    pool._idle.clear()  # force the next acquire down the open path
    await _cancel_while_opening(pool)


@pytest.mark.asyncio
async def test_cancelled_replace_open_releases_reservation():
    """The reservation is released when an acquire is cancelled mid-open.

    Regression: the reservation used to be released only by a detached
    cleanup task queued behind ``asyncio.shield``, which the cancellation
    unwound past -- leaving ``_reserved`` at 1 permanently and the pool one
    slot short for the rest of the process lifetime.
    """
    fake = _FakePool(max_size=1)
    try:
        fake.pool._open = fake.opener(0.2)
        fake.pool._idle.clear()
        await _take_then_cancel(fake.pool)

        assert fake.pool._reserved == 0
        assert len(fake.pool._in_use) == 0

        await asyncio.sleep(0.35)
        # The late connection was closed; the handed-out one was not.
        assert len(fake.closed) == 1
        assert len(fake.pool._idle) == 0
    finally:
        await asyncio.wait_for(fake.pool.close(), timeout=5)


@pytest.mark.asyncio
async def test_cancelled_open_late_connection_closed_exactly_once():
    """A connection produced after the cancellation is closed once."""
    fake = _FakePool()
    try:
        fake.pool._open = fake.opener(0.2)
        fake.pool._idle.clear()
        await _cancel_while_opening(fake.pool)

        assert fake.pool._reserved == 0
        await asyncio.sleep(0.35)
        assert len(fake.closed) == 1
    finally:
        await asyncio.wait_for(fake.pool.close(), timeout=5)

    # close() must not close the reclaimed connection a second time.
    assert len(fake.closed) == 1


@pytest.mark.asyncio
async def test_cancelled_open_does_not_pin_pool_capacity():
    """After a cancellation the pool still grants its full max_size."""
    fake = _FakePool(max_size=1)
    try:
        fake.pool._open = fake.opener(0.2)
        fake.pool._idle.clear()
        await _take_then_cancel(fake.pool)

        # With a leaked reservation this would block until acquire_timeout.
        async with asyncio.timeout(5):
            fake.pool._open = fake.opener(0.01)
            await _hold_one(fake.pool)
    finally:
        await asyncio.wait_for(fake.pool.close(), timeout=5)


@pytest.mark.asyncio
async def test_handed_out_connection_survives_opener_failure():
    """A connection already in ``_in_use`` is never closed by the cleanup path.

    Only a reservation that never became a handed-out connection may be
    closed by ``reclaim``; the guard against ``_in_use`` membership pins that.
    """
    fake = _FakePool(max_size=1)
    try:
        fake.pool._open = fake.opener(0)
        fake.pool._idle.clear()
        started = asyncio.Event()

        async def hold() -> None:
            async with fake.pool.acquire():
                started.set()
                await asyncio.sleep(5)

        task = asyncio.create_task(hold())
        await started.wait()
        assert len(fake.pool._in_use) == 1

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.05)

        # Released to idle, not closed.
        assert len(fake.pool._idle) == 1
        assert fake.closed == []
    finally:
        await asyncio.wait_for(fake.pool.close(), timeout=5)


@pytest.mark.asyncio
async def test_close_drains_pending_cleanup_after_cancellation():
    """close() waits for the detached cleanup and leaves nothing behind."""
    fake = _FakePool()
    fake.pool._open = fake.opener(0.2)
    fake.pool._idle.clear()
    await _cancel_while_opening(fake.pool)

    await asyncio.wait_for(fake.pool.close(), timeout=5)

    assert fake.pool._closed
    assert len(fake.pool._pending_cleanup) == 0
    assert fake.pool._reserved == 0


@pytest.mark.asyncio
async def test_successful_acquire_still_hands_out_connection():
    """The accounting change must not alter the happy path."""
    conn = MagicMock()
    conn.close = AsyncMock()
    conn._mnemos_discard = False
    pool = _Db2AsyncConnectionPool({"DATABASE": "test"}, min_size=0, max_size=2)
    pool._open = AsyncMock(return_value=conn)
    pool._idle.clear()
    try:
        async with pool.acquire() as acquired:
            assert acquired is conn
            assert conn in pool._in_use
            assert pool._reserved == 0
        assert conn in pool._idle
        assert conn not in pool._in_use
    finally:
        await asyncio.wait_for(pool.close(), timeout=5)


@pytest.mark.asyncio
async def test_open_that_finished_before_failure_is_closed():
    """A connection produced by an open that outlived its acquire is closed.

    Shape: the shielded open returns a connection, the acquire task is
    cancelled, and the connection is never adopted. The open task is
    ``done()`` and nobody owns the connection, so the release path must close
    it exactly once instead of dropping the slot and walking away.
    """
    pool = _Db2AsyncConnectionPool({"DATABASE": "test"}, min_size=0, max_size=1)
    closed: list[MagicMock] = []
    handle = MagicMock()
    handle._mnemos_discard = False
    handle.close = AsyncMock(side_effect=lambda: closed.append(handle))

    async def _open() -> MagicMock:
        return handle

    pool._open = _open
    pool._idle.clear()

    task = asyncio.create_task(_hold_one(pool))
    await asyncio.sleep(0)  # let the shield return the connection
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    try:
        assert pool._reserved == 0
        assert len(pool._in_use) == 0
        assert len(pool._idle) == 0
        assert closed == [handle]
    finally:
        await asyncio.wait_for(pool.close(), timeout=5)


@pytest.mark.asyncio
async def test_success_path_connection_never_closed_by_release():
    """The success path keeps ownership of a freshly opened connection.

    Regression: ``_release_reservation`` used to decide from
    ``opening.done()``. On the success path the open is always ``done()`` by
    the time the lock is taken, so a release racing the adoption could close
    a connection the caller had just been handed.
    """
    fake = _FakePool(max_size=1)
    try:
        fake.pool._open = fake.opener(0)
        fake.pool._idle.clear()

        async with fake.pool.acquire() as acquired:
            assert acquired in fake.pool._in_use
            assert fake.pool._reserved == 0
            assert fake.closed == []
        assert acquired in fake.pool._idle
        assert fake.closed == []
    finally:
        await asyncio.wait_for(fake.pool.close(), timeout=5)
