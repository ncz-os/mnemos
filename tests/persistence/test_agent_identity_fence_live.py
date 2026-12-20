"""Live check that the Oracle and Db2 write fence really blocks a second session.

The contract suite's race cases prove the outcomes (exactly N winners) but a
race that is not hit cannot tell a working fence from a missing one, so this
file pins the mechanism itself, deterministically, on a live server: session A
takes a fence and holds its transaction open; session B asks for the SAME
fence and must wait until A ends the transaction; a fence on a DIFFERENT slot
must not wait. A fence that is a no-op, or whose row lock is released when the
cursor closes instead of when the transaction ends, fails the first case.

Each case runs only when its DSN variable is set (the arms skip on nothing
else) and uses a private user or schema that is dropped afterwards.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.agent_identity_sql import IDENTITY_FENCE_PREFIX, PRINCIPAL_FENCE_PREFIX, fence_slot
from mnemos.persistence.base import AgentIdentityConflict

#: How long session A keeps the fence while B tries for it.
HOLD_SECONDS = 2.0

#: Two fence keys that map to different fence rows.
KEY_A = IDENTITY_FENCE_PREFIX + "fence-live-a"
KEY_B = next(
    key
    for key in (f"{IDENTITY_FENCE_PREFIX}fence-live-{index}" for index in range(1000))
    if fence_slot(key) != fence_slot(KEY_A)
)


def _factory(name: str) -> Callable[..., Any]:
    from tests.persistence import agent_identity_sql_arms as arms

    return arms.make_oracle_repo if name == "oracle" else arms.make_db2_repo


@pytest_asyncio.fixture(params=["oracle", "db2"])
async def live_repo(request: pytest.FixtureRequest) -> Any:
    repository = _factory(request.param)()
    try:
        yield repository
    finally:
        await repository.close()


async def _contend(repo: Any, first_key: str, second_key: str) -> tuple[bool, float]:
    """Hold ``first_key`` in session A while session B takes ``second_key``.

    Returns (B was still waiting when the hold ended, seconds B waited).
    """
    outcome: dict[str, float] = {}
    errors: list[BaseException] = []

    def contender() -> None:
        async def go() -> None:
            async with repo._pool.acquire() as conn:
                tx = await repo._begin(conn)
                try:
                    started = time.monotonic()
                    await repo._write_fence(repo._ops(tx), second_key)
                    outcome["waited"] = time.monotonic() - started
                finally:
                    await tx.rollback()

        try:
            asyncio.run(go())
        except BaseException as exc:  # noqa: BLE001 - reported on the test's thread
            errors.append(exc)

    async with repo._pool.acquire() as conn:
        tx = await repo._begin(conn)
        await repo._write_fence(repo._ops(tx), first_key)
        worker = threading.Thread(target=contender, name="fence-contender")
        worker.start()
        await asyncio.sleep(HOLD_SECONDS)
        still_waiting = "waited" not in outcome and not errors
        await tx.commit()
        await asyncio.get_running_loop().run_in_executor(None, lambda: worker.join(timeout=60))
    assert not worker.is_alive(), "session B never got the fence after session A ended its transaction"
    if errors:
        raise errors[0]
    return still_waiting, outcome["waited"]


@pytest.mark.asyncio
async def test_a_second_session_waits_for_the_same_fence_until_the_first_ends(live_repo: Any) -> None:
    still_waiting, waited = await _contend(live_repo, KEY_A, KEY_A)
    assert still_waiting, "the fence did not hold: a second session took it while the first still held it"
    assert waited >= HOLD_SECONDS * 0.8


@pytest.mark.asyncio
async def test_a_fence_on_another_slot_does_not_wait(live_repo: Any) -> None:
    assert fence_slot(KEY_A) != fence_slot(KEY_B)
    still_waiting, waited = await _contend(live_repo, KEY_A, KEY_B)
    assert not still_waiting, "a different fence slot must not wait for the first"
    assert waited < HOLD_SECONDS * 0.8


#: Two principals whose per-principal fences land on different rows, so the
#: only row both enrollments share is the store-wide fence.
PRINCIPAL_X = "fence-live-principal-x"
PRINCIPAL_Y = next(
    name
    for name in (f"fence-live-principal-{index}" for index in range(1000))
    if fence_slot(PRINCIPAL_FENCE_PREFIX + name) != fence_slot(PRINCIPAL_FENCE_PREFIX + PRINCIPAL_X)
)


def _enroll_kwargs(principal: str, agent_id: str, key_byte: int) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "user_id": principal,
        "public_key": bytes([key_byte]) * 32,
        "label": None,
        "scopes": None,
        "created_at": "2026-01-01T00:00:00.000000Z",
        "expires_at": None,
        "owner_id": principal,
        "enrolled_by": "root",
        "max_active": 4,
        "possession_proof": b"proof-bytes",
    }


async def _enroll_contend(repo: Any) -> tuple[bool, float, BaseException | None]:
    """Hold an open enroll for principal X; enroll principal Y on another session.

    Returns (B was still waiting when A ended its transaction, seconds B
    waited, the error B raised, if any).
    """
    outcome: dict[str, float] = {}
    errors: list[BaseException] = []

    def contender() -> None:
        async def go() -> None:
            async with repo._pool.acquire() as conn:
                tx = await repo._begin(conn)
                try:
                    started = time.monotonic()
                    await repo.enroll(tx, **_enroll_kwargs(PRINCIPAL_Y, "agent-fence-b", 2))
                    outcome["waited"] = time.monotonic() - started
                finally:
                    await tx.rollback()

        try:
            asyncio.run(go())
        except BaseException as exc:  # noqa: BLE001 - reported on the test's thread
            errors.append(exc)

    async with repo._pool.acquire() as conn:
        tx = await repo._begin(conn)
        await repo.enroll(tx, **_enroll_kwargs(PRINCIPAL_X, "agent-fence-a", 1))
        worker = threading.Thread(target=contender, name="enroll-contender")
        worker.start()
        await asyncio.sleep(HOLD_SECONDS)
        still_waiting = "waited" not in outcome and not errors
        await tx.rollback()
        await asyncio.get_running_loop().run_in_executor(None, lambda: worker.join(timeout=90))
    assert not worker.is_alive(), "session B never finished after session A ended its transaction"
    return still_waiting, outcome.get("waited", 0.0), errors[0] if errors else None


@pytest.mark.asyncio
async def test_an_enroll_for_another_principal_waits_on_the_store_wide_fence(live_repo: Any) -> None:
    still_waiting, waited, error = await _enroll_contend(live_repo)
    assert error is None, repr(error)
    assert still_waiting, "the store-wide fence did not hold: another principal's enroll ran inside the first"
    assert waited >= HOLD_SECONDS * 0.8


@pytest.mark.asyncio
async def test_a_lock_wait_that_expires_is_a_typed_conflict(live_repo: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from mnemos.persistence import db2_agent_identity, oracle_agent_identity

    short = 2
    monkeypatch.setattr(oracle_agent_identity, "FENCE_WAIT_SECONDS", short)
    monkeypatch.setattr(db2_agent_identity, "LOCK_TIMEOUT_SECONDS", short)
    # The patch must have taken effect in the statements the engines will run.
    assert oracle_agent_identity._fence_lock_sql().endswith(f"WAIT {short}")
    assert db2_agent_identity._set_lock_timeout_sql() == f"SET CURRENT LOCK TIMEOUT {short}"
    outcome: list[BaseException | None] = []

    def contender() -> None:
        async def go() -> None:
            async with live_repo._pool.acquire() as conn:
                tx = await live_repo._begin(conn)
                try:
                    await live_repo._write_fence(live_repo._ops(tx), KEY_A)
                finally:
                    await tx.rollback()

        try:
            asyncio.run(go())
            outcome.append(None)
        except BaseException as exc:  # noqa: BLE001 - asserted on the test's thread
            outcome.append(exc)

    async with live_repo._pool.acquire() as conn:
        tx = await live_repo._begin(conn)
        await live_repo._write_fence(live_repo._ops(tx), KEY_A)
        worker = threading.Thread(target=contender, name="timeout-contender")
        worker.start()
        await asyncio.get_running_loop().run_in_executor(None, lambda: worker.join(timeout=60))
        await tx.rollback()
    assert not worker.is_alive()
    assert isinstance(outcome[0], AgentIdentityConflict), repr(outcome[0])


async def _hold_fence_then(repo: Any, key: str, action: Any) -> tuple[bool, float, BaseException | None]:
    """Hold the fence for ``key`` in session A; run ``action(repo, tx)`` in session B.

    Returns (B was still waiting when the hold ended, seconds B waited, the
    error B raised, if any).
    """
    outcome: dict[str, float] = {}
    errors: list[BaseException] = []

    def contender() -> None:
        async def go() -> None:
            async with repo._pool.acquire() as conn:
                tx = await repo._begin(conn)
                try:
                    started = time.monotonic()
                    await action(repo, tx)
                    outcome["waited"] = time.monotonic() - started
                finally:
                    await tx.rollback()

        try:
            asyncio.run(go())
        except BaseException as exc:  # noqa: BLE001 - reported on the test's thread
            errors.append(exc)

    async with repo._pool.acquire() as conn:
        tx = await repo._begin(conn)
        await repo._write_fence(repo._ops(tx), key)
        worker = threading.Thread(target=contender, name="fence-action")
        worker.start()
        await asyncio.sleep(HOLD_SECONDS)
        still_waiting = "waited" not in outcome and not errors
        await tx.rollback()
        await asyncio.get_running_loop().run_in_executor(None, lambda: worker.join(timeout=90))
    assert not worker.is_alive(), "session B never finished after session A ended its transaction"
    return still_waiting, outcome.get("waited", 0.0), errors[0] if errors else None


@pytest.mark.asyncio
async def test_a_rotate_waits_on_the_agent_fence_before_it_reads(live_repo: Any) -> None:
    """A rotate must take the same per-agent fence ``revoke`` takes.

    Session A holds that fence (the row lock is on the fence row only, never
    on the identity row), so a rotate that skipped its fence would finish
    immediately; one that takes it waits until A ends. The row lock on the
    identity row would also make a fenceless rotate wait, but only at its
    UPDATE, after it had already read, so an outcome comparison cannot tell
    the two apart; the timing of a rotate that has no other lock can.
    """
    agent_id = "agent-fence-rotate"
    await live_repo.enroll(None, **_enroll_kwargs(PRINCIPAL_X, agent_id, 3))

    async def rotate(repo: Any, tx: Any) -> None:
        await repo.rotate(
            tx,
            agent_id=agent_id,
            public_key=bytes([4]) * 32,
            rotated_at="2026-01-02T00:00:00.000000Z",
            rotated_by="root",
            possession_proof=b"proof-bytes",
            expected_key_version=1,
        )

    still_waiting, waited, error = await _hold_fence_then(live_repo, IDENTITY_FENCE_PREFIX + agent_id, rotate)
    assert error is None, repr(error)
    assert still_waiting, "the rotate ran while another session held the agent fence"
    assert waited >= HOLD_SECONDS * 0.8
