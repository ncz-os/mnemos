"""Fake-based unit tests for the retrieval-weight storage contract (V8-O07, J3).

Run everywhere: no server, no database. They pin the ABC surface, the
frozen dataclass validation, the capability wiring and the in-memory
reference behavior the six engine implementations must match.
"""

from __future__ import annotations

import pytest

from mnemos.persistence.base import (
    ALL_CAPABILITIES,
    RETRIEVAL_WEIGHT_CAPABILITY,
    RETRIEVAL_WEIGHT_OPERATIONS,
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
    UnsupportedRetrievalWeightRepository,
    require_retrieval_weights,
)
from mnemos.persistence.retrieval_weight_memory import InMemoryRetrievalWeightRepository


def _record(**overrides) -> RetrievalWeightTransitionRecord:
    base = {
        "transition_id": b"\x01" * 16,
        "memory_id": "mem_001",
        "audit_memory_key": b"\x02" * 16,
        "owner_id": "owner",
        "namespace": "ns",
        "direction": "increase",
        "signal_source": "operator",
        "signal_id": "sig-1",
        "subject_id": "subject",
        "observed_at": "2026-01-01T00:00:00+00:00",
        "effective_at": "2026-01-01T00:00:01+00:00",
        "from_weight": "1.0000",
        "to_weight": "1.0500",
        "delta": "0.0500",
        "policy_version": 1,
        "reason_code": "accepted",
        "reverses_transition_id": None,
        "target_weight": None,
        "evidence_hash": b"\x03" * 32,
        "payload_hash": b"\x04" * 32,
        "writer_id": "writer",
        "writer_pubkey": b"\x05" * 32,
        "signed_at": "2026-01-01T00:00:02+00:00",
    }
    base.update(overrides)
    return RetrievalWeightTransitionRecord(**base)


def test_operation_set_matches_the_abc() -> None:
    assert set(RETRIEVAL_WEIGHT_OPERATIONS) == set(RetrievalWeightRepository.__abstractmethods__)
    assert len(RETRIEVAL_WEIGHT_OPERATIONS) == len(set(RETRIEVAL_WEIGHT_OPERATIONS))


def test_capability_registered() -> None:
    assert RETRIEVAL_WEIGHT_CAPABILITY == "retrieval_weight"
    # Like agent-identities and source-intake: a detailed capability
    # advertised only by engines that ship the repository, not a member of
    # the base coarse set, so existing backends are unchanged until J4-J7.
    assert RETRIEVAL_WEIGHT_CAPABILITY not in ALL_CAPABILITIES


@pytest.mark.asyncio
async def test_unsupported_repository_raises() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    class Stub(UnsupportedRetrievalWeightRepository):
        backend_name = "sqlite"

    stub = Stub()
    with pytest.raises(RetrievalWeightUnavailable):
        await stub.append_transition(tx=_NullTransaction(), record=_record(), signature=b"\x06" * 64)
    with pytest.raises(RetrievalWeightUnavailable):
        await stub.latest_transition(tx=_NullTransaction(), audit_memory_key=b"\x00" * 16)


def test_require_retrieval_weights_missing_capability() -> None:
    class Fake:
        capabilities = set()

    with pytest.raises(Exception):
        require_retrieval_weights(Fake())


def test_require_retrieval_weights_returns_repo() -> None:
    repo = InMemoryRetrievalWeightRepository()

    class Fake:
        capabilities = {RETRIEVAL_WEIGHT_CAPABILITY}
        retrieval_weights = repo

    assert require_retrieval_weights(Fake()) is repo


def test_record_rejects_non_canonical_weight() -> None:
    with pytest.raises(RetrievalWeightInvalid):
        _record(to_weight="1.00")


def test_record_rejects_negative_zero() -> None:
    with pytest.raises(RetrievalWeightInvalid):
        _record(to_weight="-0.0000")


def test_record_rejects_blank_signal_id() -> None:
    with pytest.raises(RetrievalWeightInvalid):
        _record(signal_id="   ")


def test_record_rejects_subclass_str() -> None:
    class Evil(str):
        pass

    with pytest.raises(RetrievalWeightInvalid):
        _record(memory_id=Evil("mem_001"))


def test_record_accepts_hex_text_bytes() -> None:
    rec = _record(transition_id="01" * 16)
    assert rec.transition_id == b"\x01" * 16


def test_row_from_record_carries_signature() -> None:
    row = RetrievalWeightTransitionRow.from_record(_record(), signature=b"\x06" * 64)
    assert row.signature == b"\x06" * 64
    assert row.transition_id == b"\x01" * 16


def test_verification_primary_reason() -> None:
    ok = RetrievalWeightVerification(valid=True, memory_id="m")
    assert ok.primary_reason == "ok"
    bad = RetrievalWeightVerification(valid=False, memory_id="m", reason_codes=("materialization_mismatch",))
    assert bad.primary_reason == "materialization_mismatch"


@pytest.mark.asyncio
async def test_memory_round_trip_and_head_agree() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    row = await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    assert row.to_weight == "1.0500"
    head = await repo.get_current_weight(tx, memory_id="mem_001")
    assert head is not None and head.weight == "1.0500"
    latest = await repo.latest_transition(tx, audit_memory_key=b"\x02" * 16)
    assert latest is not None and latest.transition_id == b"\x01" * 16
    verdict = await repo.verify_head(tx, memory_id="mem_001")
    assert verdict.valid is True
    assert verdict.verified_weight == "1.0500"


@pytest.mark.asyncio
async def test_signal_replay_is_duplicate_and_writes_nothing() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    with pytest.raises(RetrievalWeightDuplicate):
        await repo.append_transition(
            tx, record=_record(transition_id=b"\x09" * 16, to_weight="1.0600", delta="0.0100"), signature=b"\x07" * 64
        )
    rows = await repo.list_transitions(tx, audit_memory_key=b"\x02" * 16)
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_stale_from_weight_conflicts() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    with pytest.raises(RetrievalWeightConflict):
        await repo.append_transition(
            tx,
            record=_record(transition_id=b"\x09" * 16, signal_id="sig-2", from_weight="1.0000"),
            signature=b"\x07" * 64,
        )


@pytest.mark.asyncio
async def test_lock_missing_memory_raises() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    repo = InMemoryRetrievalWeightRepository()
    with pytest.raises(RetrievalWeightNotFound):
        await repo.lock_memory_for_weight_update(_NullTransaction(), memory_id="nope")


@pytest.mark.asyncio
async def test_window_ordering_and_bounds() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    await repo.append_transition(
        tx,
        record=_record(
            transition_id=b"\x09" * 16,
            signal_id="sig-2",
            from_weight="1.0500",
            to_weight="1.0600",
            delta="0.0100",
            signed_at="2026-01-01T00:00:02+00:00",
            effective_at="2026-01-01T00:00:03+00:00",
        ),
        signature=b"\x07" * 64,
    )
    rows = await repo.transition_window(
        tx, namespace="ns", since="2026-01-01T00:00:00+00:00", until="2026-01-02T00:00:00+00:00"
    )
    assert [r.transition_id for r in rows] == [b"\x09" * 16, b"\x01" * 16]
    with pytest.raises(RetrievalWeightInvalid):
        await repo.transition_window(
            tx, namespace="ns", since="2026-01-02T00:00:00+00:00", until="2026-01-01T00:00:00+00:00"
        )
    with pytest.raises(RetrievalWeightInvalid):
        await repo.list_transitions(tx, audit_memory_key=b"\x02" * 16, limit=0)


@pytest.mark.asyncio
async def test_verify_head_reports_materialization_mismatch() -> None:
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight="1.0200"))
    verdict = await repo.verify_head(tx, memory_id="mem_001")
    assert verdict.valid is False
    assert verdict.reason_codes == ("materialization_mismatch",)


@pytest.mark.asyncio
async def test_verify_head_names_every_check_it_does_not_run() -> None:
    from mnemos.domain.retrieval_weight import payload as payload_module
    from mnemos.persistence.retrieval_weight_memory import (
        RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS,
        _NullTransaction,
    )

    assert set(RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS) == {
        payload_module.SKIPPED_SIGNATURE,
        payload_module.SKIPPED_CANONICAL_BYTES,
        payload_module.SKIPPED_PAYLOAD_HASH,
        payload_module.SKIPPED_EVIDENCE_HASH,
        payload_module.SKIPPED_BOUNDS,
        payload_module.SKIPPED_STEP,
        payload_module.SKIPPED_POLICY_DIRECTION,
        payload_module.SKIPPED_AUDIT_ENTRY_SIGNATURE,
    }
    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    empty = await repo.verify_head(tx, memory_id="mem_001")
    assert empty.skipped_checks == RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS
    await repo.append_transition(tx, record=_record(), signature=b"\x06" * 64)
    valid = await repo.verify_head(tx, memory_id="mem_001")
    assert valid.valid is True and valid.skipped_checks == RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight="1.0200"))
    broken = await repo.verify_head(tx, memory_id="mem_001")
    assert broken.valid is False and broken.skipped_checks == RETRIEVAL_WEIGHT_MEMORY_SKIPPED_CHECKS


@pytest.mark.asyncio
async def test_null_head_accepts_the_default_as_transient_from_weight() -> None:
    """Design section 5 rule 2: the first transition after a NULL head carries the default as from_weight."""
    from mnemos.persistence.retrieval_weight_memory import _NullTransaction

    tx = _NullTransaction()
    repo = InMemoryRetrievalWeightRepository()
    repo.register_memory(MemoryWeightRow(memory_id="mem_001", owner_id="owner", namespace="ns", weight=None))
    await repo.append_transition(tx, record=_record(from_weight="1.0000"), signature=b"\x06" * 64)
    head = await repo.get_current_weight(tx, memory_id="mem_001")
    assert head is not None and head.weight == "1.0500"
    with pytest.raises(RetrievalWeightConflict):
        await repo.append_transition(
            tx,
            record=_record(transition_id=b"\x09" * 16, signal_id="sig-2", from_weight="1.0000"),
            signature=b"\x07" * 64,
        )
