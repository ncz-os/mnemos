"""In-memory reference implementation of :class:`AgentIdentityRepository`.

This module is the contract reference for job J2a
(docs/design/AGENT_IDENTITY.md § 3.3, § 3.4, § 3.7): a strictly-correct,
thread-safe, dependency-free implementation of the agent-identity and
replay-nonce persistence contract. It is NOT a production backend — the six
SQL engines get their own dialect-correct implementations in later jobs —
but it is the yardstick the contract suite in
``tests/persistence/test_agent_identity_contract.py`` is written against,
and every later SQL engine must satisfy the same suite.

Design decisions this implementation pins:

* **Never reads the clock for a stored value.** Every stored timestamp is a
  caller argument (``created_at``, ``revoked_at``, ``rotated_at``,
  ``first_seen_at``, ``expires_at``, ``older_than``, and ``now`` for the
  active count). The same sequence of calls with the same arguments produces
  the same stored state, which is what lets the contract tests inject exact
  instants and assert them. The ONE exception is the sweep's own bound check:
  ``prune_nonces`` reads the clock ONLY to refuse an ``older_than`` later
  than the current instant (the ``prune_in_future`` guard), and an injected
  ``now`` argument keeps that check deterministic for the tests — but an
  injected ``now`` later than the repository's own clock reading is refused
  with the same typed error, so a caller-supplied ``now`` can never lift the
  guard and delete rows still inside their replay window.
* **Atomic first-use nonces.** ``record_nonce`` performs the
  check-and-insert under one lock, relying on the ``(agent_id, nonce)``
  primary key — never a check-then-write race — so exactly one of 200
  concurrent attempts wins (§ 3.4).
* **Atomic caps.** The per-principal active cap in ``enroll`` and the
  per-agent nonce bound in ``record_nonce`` are both evaluated INSIDE the same
  lock hold as the write they guard, so racing writers cannot each pass a
  check that the other's write should have failed. The nonce bound is PER
  AGENT: one agent's flood exhausts its own budget and raises
  :class:`AgentIdentityCapExceeded` for that agent only, so it can never make
  another agent's ``record_nonce`` fail.
* **Bounded sizes.** The identity table and the nonce table each carry a
  documented ceiling; a write that would exceed it raises the typed
  :class:`AgentIdentityError` rather than growing without limit. The nonce
  ceiling exists so a flood of valid-signature requests cannot bloat the
  store without bound between prune sweeps. Rotation replaces the current
  row (§ 3.7) and retains at most
  :data:`AGENT_IDENTITY_MAX_KEY_HISTORY` superseded generations per agent;
  the 65th rotation is REFUSED with a typed error rather than silently
  dropping the head of the chain, so the chain back to the first enrollment
  is never lost quietly.
* **The prune bound is ``expires_at``.** ``prune_nonces`` deletes only rows
  whose ``expires_at`` is earlier than ``older_than`` — never rows by
  ``first_seen_at``, and never a row whose ``expires_at`` EQUALS the bound
  (the bound is strict: the nonce is still inside its replay window at that
  instant). A row whose ``expires_at`` is still in the future can still be
  replayed, so deleting it would make the same nonce text a first use again
  and reopen the replay window (§ 3.3 time bound). The bound itself must not
  lie about the past: an ``older_than`` later than ``now`` is refused with
  the typed ``prune_in_future`` error rather than deleting live nonces, and
  an injected ``now`` later than the repository's own clock reading is
  refused with the same typed error — a caller-supplied ``now`` can never
  lift the guard, because the guard's job is to refuse a sweep bound ahead
  of the present instant, and a future ``now`` would do exactly that.
* **Deep immutability of returned values.** Records are frozen dataclasses
  carrying immutable ``bytes`` and tuples, and EVERY public method — every
  read AND every write path (``enroll``, ``rotate``, and the rotate
  idempotent retry) — hands back a FRESH copy of the stored record: a caller
  that reaches past the frozen dataclass (``object.__setattr__`` on a
  returned record) mutates the copy only, never the stored state, and a
  record handed back is never a live view of the store. A caller that mutates
  an argument after a call cannot mutate stored state either, because every
  argument is validated and copied at the boundary.
* **One definition of "revoked" for every gate.** ``record_nonce``,
  ``rotate`` and ``count_active_agent_identities`` all treat an identity as
  revoked only once its ``revoked_at`` is not later than the instant the gate
  compares against (the request's ``first_seen_at`` / ``rotated_at``, or the
  injected ``now``): a revocation stamped in the future does not block a call
  stamped before it, exactly as an expiry stamped in the future does not
  expire the identity, and the per-principal enroll cap counts identities
  active at the new identity's ``created_at`` under the same definition. A
  rotation stamped BEFORE a scheduled (future) revocation is accepted, and
  the scheduled revocation is CARRIED to the successor record: the
  successor's ``revoked_at`` is that same scheduled instant, so a rotation
  that does not block the revocation never erases it — every gate keeps its
  relative definition and the revocation takes effect at its own instant.
  A revoke stamp may not be earlier than the latest rotation instant of the
  chain (the maximum of the chain's retained ``superseded_at`` instants):
  such a revoke returns ``False`` and changes nothing, because moving a
  revocation earlier than a rotation that already happened would
  retroactively invalidate nonces accepted after the new stamp (replay
  safety is unchanged: a replay still returns ``first_seen=False``).
* **Typed errors only.** Driver exceptions never escape: every failure is
  one of the :class:`AgentIdentityError` subclasses from
  :mod:`mnemos.persistence.base`, and no bare ``TypeError`` / ``ValueError``
  / ``RuntimeError`` escapes on a hostile argument either.
* **Exact input types.** Every argument is accepted only as the exact
  ``str`` / ``bytes`` / ``int`` type the contract names. A ``str`` subclass
  with a mutating ``__hash__`` would defeat the duplicate-enroll check, one
  whose ``__eq__`` is always true would make every principal compare equal,
  and a ``bytes`` subclass with a changing ``__bytes__`` would store different
  bytes than the caller handed over. Subclasses are REFUSED with the typed
  invalid, never normalized: a value the caller handed over as a subclass is
  a value the store will not accept, so no coercion hook can reach the
  stored or compared state.

Thread safety: every public method holds the instance lock across the
check-and-write (or read) it guards, so concurrent calls from multiple
threads serialize correctly. Validation of the arguments happens BEFORE the
lock is taken — a hostile argument can never hold the lock — and the prune
sweep reads the repository clock once outside the lock for its bound check,
so neither sits inside the critical section. The lock is a plain
``threading.Lock`` — the operations are short and synchronous in effect, so
there is no reason to reach for an async primitive that the repository
interface does not expose anyway.
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    AGENT_IDENTITY_KEY_VERSION_MAX,
    AGENT_IDENTITY_LIST_MAX_LIMIT,
    AGENT_IDENTITY_MAX_KEY_HISTORY,
    AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING,
    AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING,
    AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT,
    AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES,
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityExpired,
    AgentIdentityInvalid,
    AgentIdentityNotFound,
    AgentIdentityRecord,
    AgentIdentityRepository,
    AgentIdentityRevoked,
    AgentNonceRecord,
    AgentNonceRecordResult,
    Transaction,
    _agent_identity_agent_id,
    _agent_identity_key_id,
    _agent_identity_label,
    _agent_identity_nonce,
    _agent_identity_bounded_int,
    _agent_identity_positive_int,
    _agent_identity_principal,
    _agent_identity_public_key,
    _agent_identity_scopes,
    _agent_identity_timestamp,
    _require_exact_type,
)

#: Ceiling on the number of enrolled identities the reference store holds by
#: default. The production engines bound this with the per-principal cap
#: (§ 3.1) and the retention worker; the reference carries a flat ceiling so
#: the contract suite can prove the bound is enforced.
AGENT_IDENTITY_MEMORY_MAX_IDENTITIES = 10_000

#: Ceiling on the number of nonce rows the reference store holds by default.
#: § 3.4 bounds the store by (request rate x window); the reference carries a
#: flat ceiling so a flood cannot bloat it without bound.
AGENT_IDENTITY_MEMORY_MAX_NONCES = 100_000

#: Default per-agent nonce budget. § 3.4 bounds the nonce store per agent, so
#: the flood of one agent cannot exhaust another agent's budget.
AGENT_IDENTITY_MEMORY_MAX_NONCES_PER_AGENT = 10_000

#: Default per-principal active-identity cap. Callers pass the real cap to
#: :meth:`InMemoryAgentIdentityRepository.enroll`, which enforces it inside
#: the same critical section as the insert.
AGENT_IDENTITY_MEMORY_DEFAULT_MAX_ACTIVE = 8


class InMemoryAgentIdentityRepository(AgentIdentityRepository):
    """Thread-safe, bounded, clock-free reference implementation.

    Construct one instance per test or per process; it holds no connection
    and needs no setup. The ``tx`` argument of every method is accepted and
    ignored — the reference commits each call immediately under its lock,
    which is the closest in-memory analogue of the per-call committed
    transaction the SQL engines use for the nonce write (§ 3.3).

    ``max_identities``, ``max_nonces`` and ``max_key_history`` are
    constructor bounds validated to be positive ``int`` values within the
    ceilings :data:`AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING` /
    :data:`AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING` /
    :data:`AGENT_IDENTITY_MAX_KEY_HISTORY`: a constructor argument of
    ``0``, a negative value, a non-``int``, or an absurd size is a typed
    :class:`AgentIdentityInvalid`, never a store that cannot hold anything.
    ``max_key_history`` is the number of superseded generations retained
    per agent; the contract-suite factory contract (``make_repo(**limits)``)
    requests it by this name.
    """

    def __init__(
        self,
        *,
        max_identities: int = AGENT_IDENTITY_MEMORY_MAX_IDENTITIES,
        max_nonces: int = AGENT_IDENTITY_MEMORY_MAX_NONCES,
        max_nonces_per_agent: int = AGENT_IDENTITY_MEMORY_MAX_NONCES_PER_AGENT,
        max_key_history: int = AGENT_IDENTITY_MAX_KEY_HISTORY,
    ) -> None:
        _require_exact_type(max_identities, int, "max_identities")
        _require_exact_type(max_nonces, int, "max_nonces")
        _require_exact_type(max_nonces_per_agent, int, "max_nonces_per_agent")
        _require_exact_type(max_key_history, int, "max_key_history")
        if max_identities < 1 or max_identities > AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING:
            raise AgentIdentityInvalid(
                f"max_identities must be between 1 and {AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING}"
            )
        if max_nonces < 1 or max_nonces > AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING:
            raise AgentIdentityInvalid(f"max_nonces must be between 1 and {AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING}")
        if max_nonces_per_agent < 1 or max_nonces_per_agent > max_nonces:
            raise AgentIdentityInvalid("max_nonces_per_agent must be between 1 and max_nonces")
        if max_key_history < 1 or max_key_history > AGENT_IDENTITY_MAX_KEY_HISTORY:
            raise AgentIdentityInvalid(f"max_key_history must be between 1 and {AGENT_IDENTITY_MAX_KEY_HISTORY}")
        self._max_identities = max_identities
        self._max_nonces = max_nonces
        self._max_nonces_per_agent = max_nonces_per_agent
        self._max_key_history = max_key_history
        self._lock = threading.Lock()
        # agent_id -> record. Insertion-ordered dict; the listing read sorts
        # explicitly so ordering never depends on dict internals. The value
        # is always the CURRENT key generation.
        self._identities: dict[str, AgentIdentityRecord] = {}
        # agent_id -> superseded generations, oldest first, capped at
        # AGENT_IDENTITY_MAX_KEY_HISTORY per agent. Rotation is a
        # re-enrollment (§ 3.7): the current row is replaced, but the chain
        # back to the first enrollment stays resolvable through
        # get_agent_identity_by_key_id. The history is bounded, and a rotation
        # past the bound is REFUSED rather than dropping the chain head.
        self._key_history: dict[str, list[AgentIdentityRecord]] = {}
        # (agent_id, nonce) -> record. The primary key of the nonce store.
        self._nonces: dict[tuple[str, str], AgentNonceRecord] = {}
        # agent_id -> nonce row count for that agent. The per-agent budget is
        # counted separately from the global store so one agent's flood cannot
        # exhaust another agent's budget.
        self._nonces_per_agent: dict[str, int] = {}

    # -- public contract --------------------------------------------------------

    async def enroll(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        user_id: str,
        public_key: bytes,
        label: str | None,
        scopes: Sequence[str] | None,
        created_at: str,
        expires_at: str | None,
        owner_id: str,
        enrolled_by: str,
        max_active: int,
        possession_proof: bytes | None = None,
    ) -> AgentIdentityRecord:
        # Every argument is validated BEFORE the lock is taken, so a hostile
        # argument can never hold the lock and so the validation error is the
        # typed one rather than whatever the value raised on the way in.
        agent_id = _agent_identity_agent_id(agent_id)
        user_id = _agent_identity_principal(user_id, "user_id")
        owner_id = _agent_identity_principal(owner_id, "owner_id")
        enrolled_by = _agent_identity_principal(enrolled_by, "enrolled_by")
        public_key = _agent_identity_public_key(public_key)
        label = _agent_identity_label(label)
        scopes = _agent_identity_scopes(scopes)
        created_at = _agent_identity_timestamp(created_at, "created_at")
        expires_at = _agent_identity_timestamp(expires_at, "expires_at", required=False)
        # An explicit expiry must not precede the enrollment instant: a record
        # stored already-expired would make the active-count gate mis-classify
        # it and the text comparison semantically wrong. The record's own
        # ``__post_init__`` re-checks the bound; this one catches it before the
        # lock so the refusal names the argument the caller passed.
        if expires_at is not None and expires_at < created_at:
            raise AgentIdentityInvalid("expires_at must not precede created_at")
        max_active = _agent_identity_positive_int(max_active, "max_active")
        if max_active < 1:
            raise AgentIdentityInvalid("max_active must be at least 1")
        # The possession proof is verified by the enrollment route before it
        # reaches the repository (§ 3.1). The repository's recording
        # obligation is the boolean proof_recorded flag on the record — the
        # signature bytes themselves are never stored.
        if possession_proof is not None:
            _require_exact_type(possession_proof, bytes, "possession_proof")
            if len(possession_proof) > AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES:
                raise AgentIdentityInvalid(
                    f"possession_proof must not exceed {AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES} bytes"
                )
        proof_recorded = possession_proof is not None and len(possession_proof) > 0

        with self._lock:
            # Duplicate check and cap check run in the SAME critical section as
            # the insert, so a racing writer cannot slip past either.
            if agent_id in self._identities:
                raise AgentIdentityDuplicate("that agent_id is already enrolled")
            # The cap counts identities active at the NEW identity's
            # ``created_at`` under the SAME injected-instant definition
            # ``count_active_agent_identities`` uses (one definition for both,
            # per the contract): an identity is active when its ``revoked_at``
            # is ``None`` or later than ``created_at`` and its ``expires_at``
            # is ``None`` or not earlier than ``created_at``. An identity
            # whose expiry passed before ``created_at`` does not consume a
            # slot, exactly as the active count at that instant does not
            # count it. The comparison is text on the canonical form, which
            # is instant order on every engine.
            active = sum(
                1
                for record in self._identities.values()
                if record.user_id == user_id
                and (record.revoked_at is None or record.revoked_at > created_at)
                and (record.expires_at is None or record.expires_at >= created_at)
            )
            if active >= max_active:
                raise AgentIdentityCapExceeded("this principal is at its active identity cap")
            if len(self._identities) >= self._max_identities:
                raise AgentIdentityError("the agent identity store is full")
            record = AgentIdentityRecord(
                agent_id=agent_id,
                user_id=user_id,
                public_key=public_key,
                label=label,
                scopes=scopes,
                key_version=1,
                created_at=created_at,
                expires_at=expires_at,
                revoked_at=None,
                rotated_from=None,
                owner_id=owner_id,
                enrolled_by=enrolled_by,
                proof_recorded=proof_recorded,
                rotated_by=None,
                superseded_at=None,
            )
            self._identities[agent_id] = record
        # Every write path hands back a fresh copy, never the stored record
        # itself: a caller that reached past the frozen dataclass
        # (``object.__setattr__`` on the returned object) mutates the copy
        # only, never the stored state (design item 11).
        return self._copy_record(record)

    @staticmethod
    def _copy_record(record: AgentIdentityRecord) -> AgentIdentityRecord:
        """Return a fresh copy of ``record`` so no handed-out record is a live
        view of the store.

        The stored record is handed out only through a copy — from every read
        AND every write path (``enroll``, ``rotate``, and the rotate
        idempotent retry): a caller that reached past the frozen dataclass
        (``object.__setattr__`` on the returned object) would otherwise mutate
        the STORED record, because the frozen flag is an attribute check, not
        memory protection. Every field is immutable already (``str`` /
        ``bytes`` / ``tuple``), so the copy is a new object with the same
        values — the scopes tuple is re-copied explicitly so no caller can
        ever hold the stored tuple itself.
        """
        return AgentIdentityRecord(
            agent_id=record.agent_id,
            user_id=record.user_id,
            public_key=record.public_key,
            label=record.label,
            scopes=tuple(record.scopes) if record.scopes is not None else None,
            key_version=record.key_version,
            created_at=record.created_at,
            expires_at=record.expires_at,
            revoked_at=record.revoked_at,
            rotated_from=record.rotated_from,
            owner_id=record.owner_id,
            enrolled_by=record.enrolled_by,
            proof_recorded=record.proof_recorded,
            rotated_by=record.rotated_by,
            superseded_at=record.superseded_at,
        )

    @staticmethod
    def _copy_nonce(record: AgentNonceRecord) -> AgentNonceRecord:
        """Return a fresh copy of a stored nonce record."""
        return AgentNonceRecord(
            agent_id=record.agent_id,
            nonce=record.nonce,
            first_seen_at=record.first_seen_at,
            expires_at=record.expires_at,
        )

    async def get_agent_identity(self, tx: Transaction, agent_id: str) -> AgentIdentityRecord | None:
        agent_id = _agent_identity_agent_id(agent_id)
        with self._lock:
            record = self._identities.get(agent_id)
            return self._copy_record(record) if record is not None else None

    async def get_agent_identity_by_key_id(self, tx: Transaction, key_id: str) -> AgentIdentityRecord | None:
        # key_id is "<agent_id>:v<key_version>". Split on the LAST colon so an
        # agent_id carrying no colon (the § 3.1 shape forbids one, but the
        # parse must not assume) still resolves. The digit run is capped and
        # ASCII-checked before the conversion, so a 5000-digit or superscript
        # version is a typed refusal, never a bare ValueError. The version
        # must be the canonical spelling (no leading zero), so one key id has
        # exactly one text on every engine.
        agent_id, version = _agent_identity_key_id(key_id)
        with self._lock:
            # The current generation first.
            record = self._identities.get(agent_id)
            if record is not None and record.key_version == version:
                return self._copy_record(record)
            # Then the retained superseded generations, oldest first, so the
            # rotation chain stays walkable back to the first enrollment for
            # the bounded window (§ 3.7). A retained generation carries its
            # own superseded_at and, once the identity is revoked, its own
            # revoked_at, so it never reads as a live key.
            for superseded in self._key_history.get(agent_id, ()):
                if superseded.key_version == version:
                    return self._copy_record(superseded)
        return None

    async def list_agent_identities(
        self,
        tx: Transaction,
        user_id: str,
        *,
        after: tuple[str, str] | None = None,
        limit: int = 100,
    ) -> list[AgentIdentityRecord]:
        user_id = _agent_identity_principal(user_id, "user_id")
        limit = _agent_identity_bounded_int(limit, "limit", maximum=AGENT_IDENTITY_LIST_MAX_LIMIT)
        cursor = self._validate_cursor(after)
        # The validator refuses a negative bound and a bound above the
        # ceiling; the page itself is the validated ``limit`` (§ 3.3 bounded
        # paging). A caller that asks for more than the ceiling gets a typed
        # refusal rather than a silently smaller page.
        # The whole read — filter, order, keyset — runs under one lock hold so
        # the returned page is a consistent snapshot: a concurrent enroll or
        # revoke can never split the filter from the ordering. Records are
        # frozen, so sorting a local copy outside the lock would be safe in
        # itself, but the snapshot guarantee is the contract, and the hold is
        # short.
        with self._lock:
            rows = [record for record in self._identities.values() if record.user_id == user_id]
            # Deterministic total order: created_at ascending, ties by
            # agent_id ascending. The canonical timestamp form is what makes
            # this text comparison an instant comparison.
            rows.sort(key=lambda record: (record.created_at, record.agent_id))
            if cursor is not None:
                # Keyset: strictly after the cursor in the total order. An
                # offset page would shift under a concurrent insert and skip
                # or repeat a row; this cursor does not.
                cursor_at, cursor_id = cursor
                rows = [record for record in rows if (record.created_at, record.agent_id) > (cursor_at, cursor_id)]
            # Every row is handed out as a fresh copy, so a page is a value
            # snapshot, never a live view of the stored records.
            return [self._copy_record(record) for record in rows[:limit]]

    @staticmethod
    def _validate_cursor(after: Any) -> tuple[str, str] | None:
        """Validate the keyset cursor and return it as a ``(str, str)`` tuple."""
        if after is None:
            return None
        if type(after) not in (tuple, list) or len(after) != 2:
            raise AgentIdentityInvalid("after must be a (created_at, agent_id) pair or None")
        items = list(after)
        created_at = _agent_identity_timestamp(items[0], "after created_at")
        agent_id = _agent_identity_agent_id(items[1])
        assert created_at is not None  # the timestamp validator refuses None
        return (created_at, agent_id)

    async def count_active_agent_identities(self, tx: Transaction, user_id: str, *, now: str) -> int:
        user_id = _agent_identity_principal(user_id, "user_id")
        now = _agent_identity_timestamp(now, "now")
        with self._lock:
            # Active = not revoked AT ``now`` AND (no expiry OR the expiry is
            # not earlier than ``now``). ``now`` is a caller argument, never a
            # clock read, so the same call returns the same count: a
            # revocation stamped after ``now`` does not count against the
            # identity at ``now``, exactly as an expiry stamped after ``now``
            # does not. The comparison is text on the canonical form, which
            # is instant order on every engine.
            return sum(
                1
                for record in self._identities.values()
                if record.user_id == user_id
                and (record.revoked_at is None or record.revoked_at > now)
                and (record.expires_at is None or record.expires_at >= now)
            )

    async def revoke(self, tx: Transaction, agent_id: str, *, revoked_at: str) -> bool:
        agent_id = _agent_identity_agent_id(agent_id)
        revoked_at = _agent_identity_timestamp(revoked_at, "revoked_at")
        with self._lock:
            record = self._identities.get(agent_id)
            if record is None:
                # An unknown id returns False, so the caller 404s it the same
                # way as an already-revoked id without a second round-trip
                # (exactly like OAuthRepository.revoke_api_key).
                return False
            if record.revoked_at is not None and revoked_at >= record.revoked_at:
                # Already revoked AT OR BEFORE this stamp: the state after
                # this call is still revoked because of the PREVIOUS call,
                # and this call changes nothing — a repeat (or a later
                # stamp) returns False, not an error.
                return False
            # This call CHANGES the revocation state: either the first
            # revocation, or an already-revoked identity whose stamp moves
            # EARLIER (an operator making a scheduled revocation
            # immediate). A stamp that precedes the creation is refused.
            if revoked_at < record.created_at:
                raise AgentIdentityInvalid("revoked_at must not precede created_at")
            # A revoke stamp may not be earlier than the latest rotation
            # instant of the chain: the maximum of every retained
            # generation's ``superseded_at`` (each is the instant it stopped
            # being current, i.e. a rotation instant) — the current
            # generation carries none, so the retained history IS the chain's
            # rotation instants. A stamp earlier than that would place the
            # revocation BEFORE a rotation that already happened, which would
            # retroactively invalidate nonces accepted after the new stamp —
            # a replay of such a nonce would then read as accepted under a
            # revocation that postdates its acceptance. The contract refuses
            # the move: such a revoke returns False and changes nothing. (The
            # revocation is never moved later; a stamp at or after the latest
            # rotation instant is accepted.)
            latest_rotation = revoked_at
            for superseded in self._key_history.get(agent_id, ()):
                if superseded.superseded_at is not None and superseded.superseded_at > latest_rotation:
                    latest_rotation = superseded.superseded_at
            if revoked_at < latest_rotation:
                return False
            # The current generation AND every retained superseded generation
            # carry the revocation, so a past key id never reads as a live key
            # after the identity it belongs to is revoked (§ 3.7). Moving a
            # scheduled revocation earlier rewrites every carried stamp to
            # the new earlier instant, so the history and any rotate
            # successor stay consistent with the current record.
            self._identities[agent_id] = self._with_revoked(record, revoked_at)
            history = self._key_history.get(agent_id)
            if history:
                self._key_history[agent_id] = [self._with_revoked(item, revoked_at) for item in history]
        return True

    @staticmethod
    def _with_revoked(record: AgentIdentityRecord, revoked_at: str) -> AgentIdentityRecord:
        """Return ``record`` with ``revoked_at`` set, preserving every field."""
        return AgentIdentityRecord(
            agent_id=record.agent_id,
            user_id=record.user_id,
            public_key=record.public_key,
            label=record.label,
            scopes=record.scopes,
            key_version=record.key_version,
            created_at=record.created_at,
            expires_at=record.expires_at,
            revoked_at=revoked_at,
            rotated_from=record.rotated_from,
            owner_id=record.owner_id,
            enrolled_by=record.enrolled_by,
            proof_recorded=record.proof_recorded,
            rotated_by=record.rotated_by,
            superseded_at=record.superseded_at,
        )

    @staticmethod
    def _is_revoked_at(record: AgentIdentityRecord, instant: str) -> bool:
        """True when ``record`` is revoked AT ``instant``.

        One definition of "revoked" for every gate the contract names
        (``record_nonce``, ``rotate`` and ``count_active_agent_identities``):
        an identity is revoked at an instant only once its ``revoked_at`` is
        not LATER than that instant. A revocation stamped after the instant
        has not taken effect at that instant yet — exactly as an expiry
        stamped after the instant does not expire the identity — so a future
        ``revoked_at`` never blocks a call stamped before it, and the gate
        matches the active count at that instant. The comparison is text on
        the canonical form, which is instant order on every engine.
        """
        return record.revoked_at is not None and record.revoked_at <= instant

    async def rotate(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        public_key: bytes,
        rotated_at: str,
        rotated_by: str,
        possession_proof: bytes,
        expected_key_version: int,
        expires_at: str | None = None,
        scopes: Sequence[str] | None = None,
        label: str | None = None,
    ) -> AgentIdentityRecord:
        agent_id = _agent_identity_agent_id(agent_id)
        rotated_at = _agent_identity_timestamp(rotated_at, "rotated_at")
        rotated_by = _agent_identity_principal(rotated_by, "rotated_by")
        public_key = _agent_identity_public_key(public_key)
        expected_key_version = _agent_identity_positive_int(
            expected_key_version, "expected_key_version", maximum=AGENT_IDENTITY_KEY_VERSION_MAX
        )
        if expected_key_version < 1:
            raise AgentIdentityInvalid("expected_key_version must be at least 1")
        label = _agent_identity_label(label)
        scopes = _agent_identity_scopes(scopes)
        expires_at = _agent_identity_timestamp(expires_at, "expires_at", required=False)
        # A rotation is a re-enrollment: it requires a proof of possession of
        # the NEW private key (§ 3.1), verified at the route. The repository
        # records the boolean flag from it and never stores the bytes.
        _require_exact_type(possession_proof, bytes, "possession_proof")
        if not possession_proof:
            raise AgentIdentityInvalid("possession_proof must not be empty")
        if len(possession_proof) > AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES:
            raise AgentIdentityInvalid(
                f"possession_proof must not exceed {AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES} bytes"
            )

        with self._lock:
            record = self._identities.get(agent_id)
            if record is None:
                raise AgentIdentityNotFound(f"no agent identity for {agent_id!r}")
            # The revocation gate is relative to ``rotated_at`` — the same
            # injected-instant definition ``count_active_agent_identities``
            # uses: an identity is revoked only once its ``revoked_at`` is not
            # later than ``rotated_at``, so a revocation stamped after the
            # rotation instant does not block the rotation.
            if self._is_revoked_at(record, rotated_at):
                raise AgentIdentityRevoked(f"agent identity {agent_id!r} is revoked and cannot be rotated")
            # A SCHEDULED (future) revocation is CARRIED to the successor: the
            # revocation was recorded against the identity, so a rotation that
            # does not block it must not erase it. Building the successor with
            # ``revoked_at=None`` would drop the revocation from the current
            # record — the revocation would silently disappear while the
            # retained history still carried it. The carried instant is still
            # not yet effective at any instant before it, so every gate keeps
            # its relative definition.
            successor_revoked_at = record.revoked_at
            # The identity is expired only when the rotation instant is PAST
            # its expiry; a rotation exactly AT the expiry is still allowed
            # (the per-request expiry check, § 3.5, is what refuses an expired
            # identity, not this gate). The canonical timestamp form is what
            # makes this text comparison an instant comparison — a mixed-zone
            # or variable-precision pair would compare wrongly here.
            if record.expires_at is not None and rotated_at > record.expires_at:
                raise AgentIdentityExpired(f"agent identity {agent_id!r} is expired and cannot be rotated")

            # The fence. An EXACT retry whose successor is already stored
            # returns that record unchanged, so a retry of a lost rotation does
            # not bump a second time. Any other mismatch is a conflict: the
            # caller built its request on a generation another caller already
            # rotated.
            if record.key_version != expected_key_version:
                if record.key_version == expected_key_version + 1:
                    # The successor of ``expected_key_version`` may already be
                    # the current generation. It counts as a retry only when
                    # the whole request matches that successor — same key, and
                    # an expiry that EQUALS the stored successor's (a retry
                    # that drops the expiry is not the request that stored it)
                    # — so a caller that read the old generation and then
                    # asks for a DIFFERENT key or a DIFFERENT expiry gets a
                    # conflict instead of silently inheriting someone else's
                    # rotation.
                    predecessor_key_id = f"{agent_id}:v{expected_key_version}"
                    if (
                        record.rotated_from == predecessor_key_id
                        and public_key == record.public_key
                        and expires_at == record.expires_at
                    ):
                        # The idempotent retry hands back a fresh copy, never
                        # the stored record itself: a caller that mutated the
                        # returned object could otherwise mutate the stored
                        # successor (design item 11).
                        return self._copy_record(record)
                raise AgentIdentityConflict("expected_key_version does not match the stored key_version")

            if public_key == record.public_key:
                # Rotating onto the key already stored changes nothing while
                # invalidating the key that is in fact in use, so it is never
                # what the caller meant.
                raise AgentIdentityInvalid("public_key must differ from the stored public_key")
            if rotated_at < record.created_at:
                raise AgentIdentityInvalid("rotated_at must not precede created_at")
            # An explicit new expiry must also be a real instant for this
            # identity: not before the enrollment, and not before the rotation
            # that would carry it. The successor record's own ``__post_init__``
            # re-checks the first bound; this one catches it before the write
            # so the refusal names the argument the caller passed.
            if expires_at is not None:
                if expires_at < record.created_at:
                    raise AgentIdentityInvalid("expires_at must not precede created_at")
                if expires_at < rotated_at:
                    raise AgentIdentityInvalid("expires_at must not precede rotated_at")
            if record.key_version >= AGENT_IDENTITY_KEY_VERSION_MAX:
                raise AgentIdentityCapExceeded("the key version has reached its ceiling")
            history = self._key_history.get(agent_id, [])
            if len(history) >= self._max_key_history:
                # Refuse rather than drop the head of the chain: silently
                # losing the first enrollment would make the chain unresolvable
                # with no signal to the caller.
                raise AgentIdentityCapExceeded(f"the retained key history is at its bound of {self._max_key_history}")

            successor = AgentIdentityRecord(
                agent_id=record.agent_id,
                user_id=record.user_id,
                public_key=public_key,
                # ``None`` inherits the previous value; an explicit ``()``
                # clears the scopes to no rights and an explicit label
                # replaces the previous one.
                label=label if label is not None else record.label,
                scopes=scopes if scopes is not None else record.scopes,
                key_version=record.key_version + 1,
                created_at=record.created_at,
                expires_at=expires_at if expires_at is not None else record.expires_at,
                revoked_at=successor_revoked_at,
                rotated_from=record.key_id,
                owner_id=record.owner_id,
                # ``enrolled_by`` keeps the ORIGINAL enroller; the principal
                # that performed this rotation is recorded separately.
                enrolled_by=record.enrolled_by,
                proof_recorded=True,
                rotated_by=rotated_by,
                superseded_at=None,
            )
            # Retain the superseded generation, marked with the instant it
            # stopped being current, so the chain stays walkable through
            # get_agent_identity_by_key_id (§ 3.7) and never reads as live.
            history.append(
                AgentIdentityRecord(
                    agent_id=record.agent_id,
                    user_id=record.user_id,
                    public_key=record.public_key,
                    label=record.label,
                    scopes=record.scopes,
                    key_version=record.key_version,
                    created_at=record.created_at,
                    expires_at=record.expires_at,
                    revoked_at=record.revoked_at,
                    rotated_from=record.rotated_from,
                    owner_id=record.owner_id,
                    enrolled_by=record.enrolled_by,
                    proof_recorded=record.proof_recorded,
                    rotated_by=record.rotated_by,
                    superseded_at=rotated_at,
                )
            )
            self._key_history[agent_id] = history
            self._identities[agent_id] = successor
        # The returned record is a fresh copy, never the stored successor
        # itself: a caller that mutated the returned object could otherwise
        # mutate the stored key (design item 11).
        return self._copy_record(successor)

    async def record_nonce(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        nonce: str,
        first_seen_at: str,
        expires_at: str,
    ) -> AgentNonceRecordResult:
        agent_id = _agent_identity_agent_id(agent_id)
        nonce = _agent_identity_nonce(nonce)
        first_seen_at = _agent_identity_timestamp(first_seen_at, "first_seen_at")
        expires_at = _agent_identity_timestamp(expires_at, "expires_at")
        key = (agent_id, nonce)
        with self._lock:
            # The agent must be enrolled and not revoked AT ``first_seen_at``:
            # a nonce for an unknown or revoked identity is a row the auth
            # path can never reach, and would let one caller fill another's
            # nonce budget. The revocation gate is relative to
            # ``first_seen_at`` — the same injected-instant definition
            # ``count_active_agent_identities`` uses — so a revocation
            # stamped after ``first_seen_at`` does not block this call.
            #
            # The replay check runs FIRST: a nonce that is already recorded
            # is a replay regardless of the identity's state, and a replay
            # must ALWAYS report ``first_seen=False`` with the stored record
            # — never a revocation error. Replay safety is the row's
            # existence, and it is unchanged by anything the identity does
            # afterwards (including a revocation moved earlier than this
            # nonce's acceptance instant): the row exists, so the replay is
            # detected, never stored twice. The revocation gate below only
            # guards the FIRST-use path.
            record = self._identities.get(agent_id)
            if record is None:
                raise AgentIdentityNotFound(f"no agent identity for {agent_id!r}")
            existing = self._nonces.get(key)
            if existing is not None:
                # Replay: the nonce is already recorded. Return the existing
                # record with first_seen=False; never store it twice. The
                # returned record is a fresh copy, never the stored object.
                return AgentNonceRecordResult(first_seen=False, record=self._copy_nonce(existing))
            if self._is_revoked_at(record, first_seen_at):
                raise AgentIdentityRevoked(f"agent identity {agent_id!r} is revoked")
            # Per-agent budget, checked in the same critical section as the
            # write. One agent's flood exhausts its own budget only, so it
            # cannot make another agent's record_nonce fail.
            used = self._nonces_per_agent.get(agent_id, 0)
            if used >= self._max_nonces_per_agent:
                raise AgentIdentityCapExceeded("this agent has reached its nonce budget")
            # The GLOBAL store ceiling is checked in the same critical
            # section as the per-agent budget and the insert: the store may
            # never GROW PAST ``max_nonces`` — a repository built with
            # ``max_nonces = N`` refuses the row that would make the store
            # N+1 rows — even when every agent is under its own budget. The
            # refusal is the typed cap error, not the generic full-store
            # error the identity table uses: the nonce ceiling is a cap, and
            # a caller that sees the typed cap error knows the sweep path
            # (``prune_nonces``) is what frees a slot.
            if len(self._nonces) + 1 > self._max_nonces:
                raise AgentIdentityCapExceeded("the nonce store has reached its global ceiling")
            stored = AgentNonceRecord(
                agent_id=agent_id,
                nonce=nonce,
                first_seen_at=first_seen_at,
                expires_at=expires_at,
            )
            self._nonces[key] = stored
            self._nonces_per_agent[agent_id] = used + 1
        # The result carries a fresh copy, never the stored object.
        return AgentNonceRecordResult(first_seen=True, record=self._copy_nonce(stored))

    async def prune_nonces(
        self,
        tx: Transaction,
        *,
        older_than: str,
        limit: int,
        now: str | None = None,
    ) -> int:
        older_than = _agent_identity_timestamp(older_than, "older_than")
        # The sweep bound may not lie about the past: an ``older_than`` later
        # than ``now`` would delete rows that are still inside their replay
        # window (the retention worker's clock is the authority on what
        # "expired" means, and a bound ahead of it is a caller defect). The
        # refusal is the typed invalid with the ``prune_in_future`` code.
        # ``now`` defaults to the repository's own clock reading in the
        # canonical form; an injected ``now`` keeps the check deterministic.
        if now is None:
            now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        now = _agent_identity_timestamp(now, "now")
        assert now is not None  # the timestamp validator refuses None
        # The injected ``now`` is a convenience for the contract tests; it may
        # NEVER be later than the repository's own clock reading. Without this
        # bound a caller could pass a future ``now`` with a future
        # ``older_than`` and delete rows still inside their replay window —
        # the same ``prune_in_future`` defect the default clock path refuses.
        # The clock is read once here, outside the lock, so the check is
        # deterministic and cheap; the bound is ``<=`` (equal is accepted,
        # exactly like the default path).
        wall_now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if now > wall_now:
            raise AgentIdentityInvalid(
                "now must not be later than the repository clock reading (code: prune_in_future)",
            )
        if older_than > now:
            raise AgentIdentityInvalid(
                "older_than must not be later than now (code: prune_in_future)",
            )
        limit = _agent_identity_bounded_int(limit, "limit", maximum=AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT)
        removed = 0
        with self._lock:
            for key, record in list(self._nonces.items()):
                if removed >= limit:
                    break
                # The bound is ``expires_at``, never ``first_seen_at``: a row
                # whose expiry is still in the future can still be replayed,
                # so deleting it would make the same nonce text a first use
                # again and reopen the replay window (§ 3.3 time bound). The
                # bound is STRICT: a row whose ``expires_at`` EQUALS
                # ``older_than`` is KEPT, because the nonce is still inside
                # its replay window at that instant; only a row whose expiry
                # is earlier than the bound is deleted.
                if record.expires_at < older_than:
                    del self._nonces[key]
                    self._nonces_per_agent[record.agent_id] = max(0, self._nonces_per_agent.get(record.agent_id, 0) - 1)
                    removed += 1
        return removed
