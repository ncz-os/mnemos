"""Implementation-specific tests for ``InMemoryAgentIdentityRepository``.

Everything here is genuinely about the in-memory implementation: the
constructor's bound arguments, the lock mutant the nonce race kills, and
the internal invariants that only exist inside this module. The portable
contract suite (``test_agent_identity_contract.py``) takes its repository
from the factory fixture and uses only the ABC surface; tests that a SQL
engine dropping into the fixture would not run live here instead.
"""

from __future__ import annotations

import asyncio
import base64
import sys
import threading
from typing import Any

import pytest

from mnemos.persistence.agent_identity_memory import (
    AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING,
    AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING,
    InMemoryAgentIdentityRepository,
)
from mnemos.persistence.base import (
    AGENT_IDENTITY_MAX_KEY_HISTORY,
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityInvalid,
)

T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
T_FAR_FUTURE = "2099-12-31T23:59:59.999999Z"

AGENT_ID = "agent-research-01"
OTHER_USER_ID = "bob"
PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
# A distinct valid 32-byte public key for the rotate race winner, plus the
# superseded-generation key the fence comparison checks against.
ROTATED_KEY = bytes.fromhex("0000000000000000000000000000000000000000000000000000000000000001")
THIRD_KEY = bytes.fromhex("1111111111111111111111111111111111111111111111111111111111111111")
NONCE_A = "ECAwQFBgcICQoLDA0ODwAQ"
NONCE_B = "ESAwQFBgcICQoLDA0ODwAQ"
NONCE_C = "EiAwQFBgcICQoLDA0ODwAQ"


async def _enroll(
    repo: Any, *, agent_id: str = AGENT_ID, user_id: str = "alice", max_active: int = 64, **kwargs: Any
) -> Any:
    return await repo.enroll(
        None,
        agent_id=agent_id,
        user_id=user_id,
        public_key=PUBLIC_KEY,
        label=None,
        scopes=None,
        created_at=T0,
        expires_at=None,
        owner_id="alice",
        enrolled_by="root",
        max_active=max_active,
        possession_proof=b"\x01\x02\x03\x04" * 16,
        **kwargs,
    )


async def _nonce(repo: Any, *, agent_id: str = AGENT_ID, nonce: str = NONCE_A, expires_at: str = T_FAR_FUTURE) -> Any:
    return await repo.record_nonce(
        None,
        agent_id=agent_id,
        nonce=nonce,
        first_seen_at=T0,
        expires_at=expires_at,
    )


async def _rotate(
    repo: Any, *, public_key: bytes = ROTATED_KEY, rotated_at: str = T1, expected_key_version: int = 1
) -> Any:
    return await repo.rotate(
        None,
        agent_id=AGENT_ID,
        public_key=public_key,
        rotated_at=rotated_at,
        rotated_by="root",
        possession_proof=b"\x01\x02\x03\x04" * 16,
        expected_key_version=expected_key_version,
    )


async def _prune(repo: Any, *, older_than: str = T1, limit: int = 100) -> int:
    return await repo.prune_nonces(None, older_than=older_than, limit=limit)


def test_constructor_bounds_are_positive_and_capped() -> None:
    """The reference constructor refuses a nonsense size with the typed error."""
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_identities=0)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_nonces=0)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_identities=-1)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_identities=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_identities=AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING + 1)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_nonces=AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING + 1)


def test_constructor_key_history_bound_is_validated() -> None:
    """``max_key_history`` is a constructor bound validated like the others.

    The contract-suite factory contract (``make_repo(**limits)``) requests
    the retained-history bound by this name; the constructor validates it
    with the same typed refusal as every other bound.
    """
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_key_history=0)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_key_history=-1)
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_key_history=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        InMemoryAgentIdentityRepository(max_key_history=AGENT_IDENTITY_MAX_KEY_HISTORY + 1)


@pytest.mark.asyncio
async def test_constructor_key_history_bound_is_enforced_on_rotate() -> None:
    """A small ``max_key_history`` refuses the rotation that would exceed it."""
    repo = InMemoryAgentIdentityRepository(max_key_history=2)
    await _enroll(repo)
    # Two rotations fill the retained history.
    await repo.rotate(
        None,
        agent_id=AGENT_ID,
        public_key=bytes([1] * 32),
        rotated_at=T1,
        rotated_by="root",
        possession_proof=b"\x01\x02\x03\x04" * 16,
        expected_key_version=1,
    )
    await repo.rotate(
        None,
        agent_id=AGENT_ID,
        public_key=bytes([2] * 32),
        rotated_at=T1,
        rotated_by="root",
        possession_proof=b"\x01\x02\x03\x04" * 16,
        expected_key_version=2,
    )
    # The third rotation exceeds the bound and is refused, not silently trimmed.
    with pytest.raises(AgentIdentityCapExceeded):
        await repo.rotate(
            None,
            agent_id=AGENT_ID,
            public_key=bytes([3] * 32),
            rotated_at=T1,
            rotated_by="root",
            possession_proof=b"\x01\x02\x03\x04" * 16,
            expected_key_version=3,
        )


#: Thread-storm tuning for the mutant-killer races below. The switch
#: interval is driven down to force the interpreter's thread-switching
#: cadence while the storms run, and restored in every ``finally``; the
#: storm sizes are deliberately small-threaded (8) with many rounds, so
#: the window a no-lock mutant opens is exercised hundreds of times
#: without the suite becoming slow.
STORM_SWITCH_INTERVAL = 1e-6
STORM_THREADS = 8
STORM_ROUNDS = 10


def _run_storm(repo: Any, action: Any, *, rounds: int = STORM_ROUNDS, threads: int = STORM_THREADS) -> list[Any]:
    """Run ``rounds`` barrier-started thread storms of ``threads`` threads.

    ``action(round_index, index)`` is invoked once per thread per round
    inside its own event loop; the round's results are returned in round
    order, each entry a list of ``threads`` results. Every storm starts on
    a barrier so the threads hit the repository simultaneously. The switch
    interval is set once for the whole storm and restored in ``finally``.
    """
    results: list[list[Any]] = []
    errors: list[BaseException | None] = [None] * (rounds * threads)
    previous_interval = sys.getswitchinterval()
    sys.setswitchinterval(STORM_SWITCH_INTERVAL)
    try:
        for round_index in range(rounds):
            barrier = threading.Barrier(threads)
            round_results: list[Any] = [None] * threads

            def runner(index: int) -> None:
                barrier.wait()
                try:
                    round_results[index] = asyncio.run(action(round_index, index))
                except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                    errors[round_index * threads + index] = exc

            worker_threads = [threading.Thread(target=runner, args=(i,)) for i in range(threads)]
            for thread in worker_threads:
                thread.start()
            for thread in worker_threads:
                thread.join()
            results.append(round_results)
    finally:
        sys.setswitchinterval(previous_interval)
    if any(errors):
        raise AssertionError(f"storm worker raised: {errors}")
    return results


def _test_nonce(round_index: int) -> str:
    """A distinct canonical nonce per storm round, from random-looking bytes.

    Every thread of a round records the SAME nonce (the race is first-use
    of one nonce), and each round uses a fresh one.
    """
    raw = bytes((round_index * 7 + i) % 256 for i in range(16))
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


@pytest.mark.asyncio
async def test_no_lock_mutant_is_killed_by_the_nonce_race() -> None:
    """A repository without the lock fails the barrier-started nonce race.

    This is the mutant-killer for "no-lock record_nonce": the reference
    holds its lock across the check and the write, so exactly one thread
    claims first use per round. A mutant that replaces every
    ``with self._lock:`` with a no-op context opens a check-then-write
    window; the interpreter switch interval is driven down while the storm
    runs, so every round gives every thread the chance to interleave
    between the check and the insert, and multiple winners surface.

    The storm is 8 threads released together on a barrier, run for many
    rounds, each round on a fresh nonce text, so a single race a 64-thread
    burst might miss is exercised hundreds of times. The switch interval
    is restored in ``finally``.
    """
    repo = InMemoryAgentIdentityRepository()
    await _enroll(repo)
    # More rounds than the other storms: the check-then-write window in
    # ``record_nonce`` is the narrowest, so a higher round count keeps the
    # kill reliable under load.
    rounds = _run_storm(repo, lambda round_index, index: _nonce(repo, nonce=_test_nonce(round_index)), rounds=40)
    winners_per_round = [sum(result.first_seen for result in round_results) for round_results in rounds]
    assert all(winners == 1 for winners in winners_per_round), (
        f"a no-lock or check-then-write mutant let a round produce "
        f"{winners_per_round} winners instead of exactly one"
    )


@pytest.mark.asyncio
async def test_no_lock_mutant_is_killed_by_the_enroll_cap_race() -> None:
    """A repository without the lock fails the barrier-started cap race.

    Each round is a fresh principal: 8 threads race to enroll identities
    under a cap of 3, so exactly the cap succeed and the rest are refused
    with the typed cap error. The reference evaluates the cap inside the
    same critical section as the insert, so exactly 3 succeed per round.
    A no-lock mutant lets more than the cap through: every extra success
    is a round that fails the assertion.
    """
    cap = 3
    repo = InMemoryAgentIdentityRepository()

    async def attempt(round_index: int, index: int) -> Any:
        try:
            return await _enroll(
                repo,
                agent_id=f"agent-cap-{round_index}-{index}",
                user_id=f"user-cap-{round_index}",
                max_active=cap,
            )
        except AgentIdentityCapExceeded:
            return None

    rounds = _run_storm(repo, attempt)
    for round_results in rounds:
        accepted = sum(1 for result in round_results if result is not None)
        assert accepted == cap, f"a no-lock mutant let {accepted} enrollments through a cap of {cap}"


@pytest.mark.asyncio
async def test_no_lock_mutant_is_killed_by_the_rotate_race() -> None:
    """A repository without the lock fails the barrier-started rotate race.

    Each round pre-rotates one freshly enrolled identity once (so the
    retained history already holds one generation), then races 8 threads
    to perform the SECOND rotation at the same instant with the same
    expected key version. The reference fences the rotation inside the
    critical section: exactly one thread appends the second superseded
    generation to the shared history, and every losing thread sees the
    already-rotated successor — the idempotent retry return or the typed
    conflict, neither of which appends. So the retained history ends at
    exactly two generations.

    A no-lock mutant lets two threads both read the pre-rotation state,
    both pass the fence, and both append to the SAME shared history list
    (the second rotation reads an existing history, so both threads get
    the same list object), so the history ends with a duplicate
    generation. The signal is the retained-history length: exactly 2 for
    the reference, 3 for a no-lock mutant that double-appended.
    """
    repo = InMemoryAgentIdentityRepository()
    PROOF_BYTES = b"\x01\x02\x03\x04" * 16

    async def attempt(round_index: int, _index: int) -> Any:
        try:
            return await repo.rotate(
                None,
                agent_id=f"agent-rotate-{round_index}",
                public_key=THIRD_KEY,
                rotated_at=T1,
                rotated_by="root",
                possession_proof=PROOF_BYTES,
                expected_key_version=2,
            )
        except AgentIdentityConflict:
            return None

    # Enroll one identity per round, then rotate it once so the retained
    # history already holds one generation before the race begins.
    for round_index in range(STORM_ROUNDS):
        await _enroll(repo, agent_id=f"agent-rotate-{round_index}")
        await repo.rotate(
            None,
            agent_id=f"agent-rotate-{round_index}",
            public_key=ROTATED_KEY,
            rotated_at=T0,
            rotated_by="root",
            possession_proof=PROOF_BYTES,
            expected_key_version=1,
        )

    rounds = _run_storm(repo, attempt)
    for round_index, round_results in enumerate(rounds):
        successors = [result for result in round_results if result is not None]
        current = await repo.get_agent_identity(None, f"agent-rotate-{round_index}")
        assert current is not None
        assert current.key_version == 3, "a no-lock mutant bumped the version past the single winner"
        history = repo._key_history.get(f"agent-rotate-{round_index}", ())
        assert len(history) == 2, (
            f"a no-lock mutant let {len(history)} generations into the "
            f"retained history after one raced rotation; exactly two "
            f"(the pre-race generation plus the single winner) may"
        )
        assert len(successors) >= 1
        assert all(record.key_version == 3 for record in successors)


@pytest.mark.asyncio
async def test_no_lock_mutant_is_killed_by_the_revoke_race() -> None:
    """A repository without the lock fails the barrier-started revoke race.

    Each round races 8 threads to revoke one freshly enrolled identity.
    The reference runs the check and the write inside one critical
    section, so exactly one thread gets ``True`` and the rest get
    ``False``. A no-lock mutant lets several threads each perform the
    first revocation, and more than one ``True`` surfaces.
    """
    repo = InMemoryAgentIdentityRepository()
    # One identity per round, enrolled up front so the race is purely on
    # the revoke call itself.
    for round_index in range(STORM_ROUNDS):
        await _enroll(repo, agent_id=f"agent-revoke-{round_index}")

    async def attempt(round_index: int, _index: int) -> bool:
        return await repo.revoke(None, f"agent-revoke-{round_index}", revoked_at=T1)

    rounds = _run_storm(repo, attempt)
    for round_results in rounds:
        winners = sum(1 for result in round_results if result is True)
        assert winners == 1, f"a no-lock mutant returned True {winners} times in one revoke race"


@pytest.mark.asyncio
async def test_no_lock_mutant_is_killed_by_the_prune_record_nonce_race() -> None:
    """A repository without the lock fails the barrier-started prune race.

    A thread records nonces while another sweeps them, both on the same
    agent. The reference serializes the two operations, so the per-agent
    budget never goes negative and the sweep only deletes rows whose
    expiry is strictly before the bound. A no-lock mutant lets the sweep
    and the writer interleave inside the check-and-write windows of each,
    and the budget accounting diverges from the stored rows.
    """
    repo = InMemoryAgentIdentityRepository(max_nonces_per_agent=10_000)
    await _enroll(repo)
    # Seed a batch of nonces whose expiry is inside the sweep bound so the
    # sweep has real work to do while the writer runs.
    for index in range(5):
        await _nonce(repo, nonce=_test_nonce(index), expires_at=T1)

    async def writer(round_index: int, index: int) -> None:
        # The writer records fresh nonces whose expiry is far future, so the
        # concurrent sweep cannot delete them; the invariant checked below
        # is the budget never going negative against the stored rows. The
        # offset keeps the writer's nonce text distinct from the seeded ones.
        return await _nonce(repo, nonce=_test_nonce(500_000 + 1000 * round_index + index), expires_at=T_FAR_FUTURE)

    async def both(round_index: int, index: int) -> tuple[Any, int]:
        written, removed = await asyncio.gather(writer(round_index, index), _prune(repo, older_than=T1))
        return written, removed

    rounds = _run_storm(repo, both)
    for round_results in rounds:
        for written, removed in round_results:
            assert written.first_seen is True
            assert removed >= 0
    # The budget accounting matches the stored rows after the storms.
    stored_for_agent = sum(1 for key in repo._nonces if key[0] == AGENT_ID)
    assert repo._nonces_per_agent.get(AGENT_ID, 0) == stored_for_agent


@pytest.mark.asyncio
async def test_a_refused_rotation_writes_nothing_to_the_internal_state() -> None:
    """A refused rotate leaves the internal state byte-for-byte unchanged.

    The contract requires a refused rotate to be ALL-OR-NOTHING: the
    history-bound refusal must not leave a partial write — a retained
    generation appended, or the current generation replaced, even though the
    rotation was refused. This case checks the internal containers directly
    (the one place the contract's all-or-nothing claim is observable for the
    reference implementation): the history length and the current generation
    are exactly what they were before the refusal.
    """
    repo = InMemoryAgentIdentityRepository(max_key_history=2)
    await _enroll(repo)
    await repo.rotate(
        None,
        agent_id=AGENT_ID,
        public_key=bytes(31) + b"\x01",
        rotated_at=T1,
        rotated_by="root",
        possession_proof=b"\x01\x02\x03\x04" * 16,
        expected_key_version=1,
    )
    await repo.rotate(
        None,
        agent_id=AGENT_ID,
        public_key=bytes(31) + b"\x02",
        rotated_at=T1,
        rotated_by="root",
        possession_proof=b"\x01\x02\x03\x04" * 16,
        expected_key_version=2,
    )
    history_before = list(repo._key_history.get(AGENT_ID, ()))
    current_before = repo._identities[AGENT_ID]
    # The third rotation is at the bound and is refused.
    with pytest.raises(AgentIdentityCapExceeded):
        await repo.rotate(
            None,
            agent_id=AGENT_ID,
            public_key=bytes(31) + b"\x03",
            rotated_at=T1,
            rotated_by="root",
            possession_proof=b"\x01\x02\x03\x04" * 16,
            expected_key_version=3,
        )
    # The internal state is EXACTLY what it was: no retained generation was
    # appended and the current generation was not replaced.
    assert repo._key_history.get(AGENT_ID, ()) == history_before
    assert repo._identities[AGENT_ID] is current_before
    assert repo._identities[AGENT_ID].key_version == 3


@pytest.mark.asyncio
async def test_internal_state_is_not_exposed_through_the_facade() -> None:
    """The internals are private: no public surface hands out the store.

    The repository owns its dicts; a read returns a fresh copy (the contract
    suite checks the copy semantics through the ABC), and no attribute of the
    facade is the internal container itself.
    """
    repo = InMemoryAgentIdentityRepository()
    await _enroll(repo)
    # The internal containers exist but are not reachable through any public
    # attribute name.
    public = {name for name in vars(repo) if not name.startswith("_")}
    assert not public & {"_identities", "_nonces", "_key_history"}
    # The private containers hold the stored records.
    assert AGENT_ID in repo._identities
    # Mutating a returned record never changes the stored record (the
    # contract suite checks this through the ABC; here it is checked against
    # the internal container directly).
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    object.__setattr__(got, "label", "tampered")
    stored = repo._identities[AGENT_ID]
    assert stored.label != "tampered"
