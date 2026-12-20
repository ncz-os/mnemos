"""In-memory reference implementation of :class:`RetrievalWeightRepository`.

Contract reference for V8-O07 job J3 (docs/design/RETRIEVAL_WEIGHT.md
§ 14): a strictly-correct, thread-safe, dependency-free implementation of
the retrieval-weight transition-ledger contract. It is NOT a production
backend — the six SQL engines get their own dialect-correct
implementations in later jobs (J4–J7) — but it is the yardstick the
contract suite in ``tests/persistence/test_retrieval_weight_contract.py``
is written against, and every later SQL engine must satisfy the same
suite.

Behavior pinned here:

* **Never reads the clock.** Every stored timestamp is a caller argument
  (``observed_at``, ``effective_at``, ``signed_at`` on the record;
  ``since``/``until`` on reads). The same sequence of calls with the same
  arguments produces the same stored state.
* **Atomic append.** :meth:`append_transition` performs the
  idempotency-key check, the stale-``from_weight`` check, the ledger
  insert and the materialized-head update under one lock, so exactly one
  of two racing writers wins and the other sees
  :class:`RetrievalWeightConflict` — never a half-written transition.
* **Idempotency fence first.** A repeat ``(memory_id, subject_id,
  signal_id)`` raises :class:`RetrievalWeightDuplicate` and writes
  nothing, even when the ``from_weight`` would also be stale: a replay is
  a replay, not a conflict.
* **Missing and invisible memories.** :meth:`lock_memory_for_weight_update`
  raises :class:`RetrievalWeightNotFound` when the memory is unknown.
  Visibility filtering is a route concern (the writer re-checks scope
  from the locked row's ``owner_id``/``namespace``); this reference
  stores exactly the memories the tests register and nothing else.
* **Bounded.** ``transitions`` carries a documented ceiling; a write past
  it raises :class:`RetrievalWeightUnavailable` rather than growing
  without bound. List and window ``limit`` values are 1..ceiling.
* **Deep immutability of returned values.** Records are frozen dataclasses
  carrying immutable ``bytes``, and every method hands back a FRESH copy
  of the stored record: a caller that reaches past the frozen dataclass
  (``object.__setattr__`` on a returned record) mutates the copy only,
  never the stored state.
* **Deterministic order.** Every list read orders by ``signed_at DESC,
  transition_id DESC``, so equal timestamps still have one order.
* **Head verification is partial and says so.** :meth:`verify_head` checks
  only that a materialized ``None`` head has no ledger rows, or that a
  non-NULL head equals the latest ledger ``to_weight``.
  Every verdict lists the checks it did not run in ``skipped_checks``
  (:data:`RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS`); ``valid=True`` means the
  head is materialized consistently, not that the signed row verifies.
* **No engine rounding.** Stored and compared weights are the canonical
  four-decimal strings the caller signed; this module never parses them as
  floats.
"""

from __future__ import annotations

import threading
from dataclasses import replace
from decimal import Decimal
from typing import Any

from mnemos.persistence.retrieval_weight_time import canonical_instant
from mnemos.persistence.base import (
    RETRIEVAL_WEIGHT_DEFAULT_TEXT,
    MemoryWeightRow,
    RetrievalWeightConflict,
    RetrievalWeightDuplicate,
    RetrievalWeightInvalid,
    RetrievalWeightNotFound,
    RetrievalWeightRepository,
    RetrievalWeightTransitionRecord,
    RetrievalWeightTransitionRow,
    RetrievalWeightUnavailable,
    RetrievalWeightVerification,
    Transaction,
    _rw_hex16,
    _rw_hex64,
    _rw_instant,
    _rw_limit,
    _rw_text,
)

#: Ceiling on stored ledger rows in this reference implementation.
RETRIEVAL_WEIGHT_MEMORY_MAX_TRANSITIONS = 100_000

#: The verification checks :meth:`InMemoryRetrievalWeightRepository.verify_head`
#: does NOT run. It compares the materialized weight with the latest ledger
#: row's ``to_weight`` and nothing else: no signature, canonical-bytes,
#: payload-hash, evidence-hash, bounds, step or direction check, and no audit
#: entry check. Every verdict names them in ``skipped_checks`` so a
#: materialization-only pass is never mistaken for a full verification. The
#: names are the ``SKIPPED_*`` vocabulary of
#: ``mnemos.domain.retrieval_weight.payload``; a unit test pins the match.
RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS: tuple[str, ...] = (
    "signature",
    "canonical_bytes",
    "payload_hash",
    "evidence_hash",
    "bounds",
    "step",
    "policy_direction",
    "audit_entry_signature",
)


def _order_key(row: RetrievalWeightTransitionRow) -> tuple[str, bytes]:
    """Ledger head order: signing instant (one spelling per instant), then transition id."""
    return (canonical_instant(row.signed_at), row.transition_id)


class _NullTransaction:
    """Minimal :class:`Transaction` the unit tests pass in."""

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def __aenter__(self) -> "_NullTransaction":
        return self

    async def __aexit__(self, *args: object) -> bool:
        return False


class InMemoryRetrievalWeightRepository(RetrievalWeightRepository):
    """Thread-safe in-memory retrieval-weight ledger (contract reference)."""

    def __init__(
        self,
        *,
        max_transitions: int = RETRIEVAL_WEIGHT_MEMORY_MAX_TRANSITIONS,
        default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT,
    ) -> None:
        if type(max_transitions) is not int or max_transitions < 1:
            raise RetrievalWeightInvalid("max_transitions must be a positive int")
        self._max_transitions = max_transitions
        self._default_weight = f"{Decimal(str(default_weight)):.4f}"
        self._lock = threading.Lock()
        self._memories: dict[str, MemoryWeightRow] = {}
        self._rows: dict[bytes, RetrievalWeightTransitionRow] = {}
        self._signal_keys: set[tuple[str, str, str]] = set()

    # -- test seam: register a memory head --------------------------------

    def register_memory(self, row: MemoryWeightRow) -> MemoryWeightRow:
        """Register (or replace) a memory head for later locking reads."""
        if type(row) is not MemoryWeightRow:
            raise RetrievalWeightInvalid("row must be a MemoryWeightRow")
        with self._lock:
            stored = replace(row)
            self._memories[row.memory_id] = stored
            return replace(stored)

    # -- ABC ---------------------------------------------------------------

    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        _rw_text(memory_id, "memory_id", 128)
        with self._lock:
            stored = self._memories.get(memory_id)
            if stored is None:
                raise RetrievalWeightNotFound("memory not found")
            return replace(stored)

    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        _rw_text(memory_id, "memory_id", 128)
        with self._lock:
            stored = self._memories.get(memory_id)
            return replace(stored) if stored is not None else None

    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        if type(record) is not RetrievalWeightTransitionRecord:
            raise RetrievalWeightInvalid("record must be a RetrievalWeightTransitionRecord")
        _rw_hex64(signature, "signature")
        key = (record.memory_id, record.subject_id, record.signal_id)
        with self._lock:
            if key in self._signal_keys:
                raise RetrievalWeightDuplicate("signal_id already recorded for this memory and subject")
            stored_memory = self._memories.get(record.memory_id)
            if stored_memory is None:
                raise RetrievalWeightNotFound("memory not found")
            effective = stored_memory.weight if stored_memory.weight is not None else self._default_weight
            if effective != record.from_weight:
                raise RetrievalWeightConflict("from_weight is stale: another writer won first")
            if len(self._rows) >= self._max_transitions:
                raise RetrievalWeightUnavailable("transition store is full")
            if record.transition_id in self._rows:
                raise RetrievalWeightConflict("transition_id already recorded")
            head_key = max(
                (
                    (canonical_instant(r.signed_at), r.transition_id)
                    for r in self._rows.values()
                    if r.memory_id == record.memory_id
                ),
                default=None,
            )
            if head_key is not None and (canonical_instant(record.signed_at), record.transition_id) <= head_key:
                raise RetrievalWeightConflict("transition does not sort after the current ledger head")
            row = RetrievalWeightTransitionRow.from_record(record, signature=signature)
            self._rows[row.transition_id] = row
            self._signal_keys.add(key)
            self._memories[record.memory_id] = MemoryWeightRow(
                memory_id=stored_memory.memory_id,
                owner_id=stored_memory.owner_id,
                namespace=stored_memory.namespace,
                weight=record.to_weight,
            )
            return replace(row)

    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        _rw_hex16(audit_memory_key, "audit_memory_key")
        with self._lock:
            candidates = [r for r in self._rows.values() if r.audit_memory_key == bytes(audit_memory_key)]
            if not candidates:
                return None
            winner = sorted(candidates, key=_order_key, reverse=True)[0]
            return replace(winner)

    async def list_transitions(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
        since: str | None = None,
        until: str | None = None,
        limit: int = 100,
    ) -> list[RetrievalWeightTransitionRow]:
        _rw_hex16(audit_memory_key, "audit_memory_key")
        limit = _rw_limit(limit)
        window = self._window(since, until, required=False)
        with self._lock:
            rows = [r for r in self._rows.values() if r.audit_memory_key == bytes(audit_memory_key)]
            if window is not None:
                start, end = window
                rows = [r for r in rows if start <= canonical_instant(r.signed_at) < end]
            rows.sort(key=_order_key, reverse=True)
            return [replace(r) for r in rows[:limit]]

    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        _rw_text(namespace, "namespace", 128)
        limit = _rw_limit(limit)
        start, end = self._window(since, until, required=True)
        with self._lock:
            rows = [
                r
                for r in self._rows.values()
                if r.namespace == namespace and start <= canonical_instant(r.signed_at) < end
            ]
            rows.sort(key=_order_key, reverse=True)
            return [replace(r) for r in rows[:limit]]

    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        _rw_text(memory_id, "memory_id", 128)
        with self._lock:
            stored_memory = self._memories.get(memory_id)
            if stored_memory is None:
                raise RetrievalWeightNotFound("memory not found")
            candidates = [r for r in self._rows.values() if r.memory_id == memory_id]
            if not candidates:
                valid = stored_memory.weight is None
                return RetrievalWeightVerification(
                    valid=valid,
                    reason_codes=() if valid else ("materialization_mismatch",),
                    skipped_checks=RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS,
                    memory_id=memory_id,
                    current_weight=stored_memory.weight,
                    verified_weight=None,
                )
            head = sorted(candidates, key=_order_key, reverse=True)[0]
            if stored_memory.weight != head.to_weight:
                return RetrievalWeightVerification(
                    valid=False,
                    reason_codes=("materialization_mismatch",),
                    skipped_checks=RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS,
                    transition_id=head.transition_id,
                    memory_id=memory_id,
                    from_weight=head.from_weight,
                    to_weight=head.to_weight,
                    delta=head.delta,
                    policy_version=head.policy_version,
                    reason_code=head.reason_code,
                    signal_source=head.signal_source,
                    subject_id=head.subject_id,
                    observed_at=head.observed_at,
                    effective_at=head.effective_at,
                    signed_at=head.signed_at,
                    payload_hash=head.payload_hash,
                    evidence_hash=head.evidence_hash,
                    signature=head.signature,
                    writer_id=head.writer_id,
                    current_weight=stored_memory.weight,
                    verified_weight=head.to_weight,
                )
            return RetrievalWeightVerification(
                valid=True,
                skipped_checks=RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS,
                transition_id=head.transition_id,
                memory_id=memory_id,
                from_weight=head.from_weight,
                to_weight=head.to_weight,
                delta=head.delta,
                policy_version=head.policy_version,
                reason_code=head.reason_code,
                signal_source=head.signal_source,
                subject_id=head.subject_id,
                observed_at=head.observed_at,
                effective_at=head.effective_at,
                signed_at=head.signed_at,
                payload_hash=head.payload_hash,
                evidence_hash=head.evidence_hash,
                signature=head.signature,
                writer_id=head.writer_id,
                current_weight=stored_memory.weight,
                verified_weight=head.to_weight,
            )

    # -- helpers ------------------------------------------------------------

    @staticmethod
    def _window(since: Any, until: Any, *, required: bool) -> tuple[str, str] | None:
        if since is None and until is None:
            if required:
                raise RetrievalWeightInvalid("since and until are both required")
            return None
        if since is None or until is None:
            raise RetrievalWeightInvalid("since and until must be set together")
        start = canonical_instant(_rw_instant(since, "since"))
        end = canonical_instant(_rw_instant(until, "until"))
        if start >= end:
            raise RetrievalWeightInvalid("since must precede until")
        return (start, end)


__all__ = [
    "RETRIEVAL_WEIGHT_MEMORY_MAX_TRANSITIONS",
    "RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS",
    "InMemoryRetrievalWeightRepository",
]
