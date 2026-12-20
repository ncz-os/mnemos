"""Oracle live arm for the portable retrieval-weight repository contract."""

from __future__ import annotations

import hashlib
import os
import re
import uuid
from pathlib import Path

import pytest


@pytest.mark.asyncio
async def test_oracle_window_rejects_equal_instants_with_differing_fractions() -> None:
    """Window bounds are compared as parsed datetimes, not canonical spellings.

    ``2026-01-01T00:00:00+00:00`` and ``2026-01-01T00:00:00.000000+00:00``
    denote the same instant, but the no-fraction spelling sorts before the
    six-digit one lexicographically — a string compare would let an empty or
    inverted window through. Both ``transition_window`` and ``list_transitions``
    must parse the bounds with ``_instant`` and reject ``since >= until`` on
    the parsed values, before any pool access.
    """
    from mnemos.persistence.base import RetrievalWeightInvalid
    from mnemos.persistence.oracle_retrieval_weight import OracleRetrievalWeightRepository

    repo = OracleRetrievalWeightRepository(pool=object())

    class _UnusableTx:
        """Fails the test if the repository reaches the database."""

        def __getattr__(self, name: str) -> object:
            raise AssertionError(f"validation must reject before any pool access (got {name})")

    with pytest.raises(RetrievalWeightInvalid):
        await repo.transition_window(
            _UnusableTx(),
            namespace="ns",
            since="2026-01-01T00:00:00+00:00",
            until="2026-01-01T00:00:00.000000+00:00",
        )
    with pytest.raises(RetrievalWeightInvalid):
        await repo.list_transitions(
            _UnusableTx(),
            audit_memory_key=b"\x02" * 16,
            since="2026-01-01T00:00:00.000000+00:00",
            until="2026-01-01T00:00:00+00:00",
        )


def test_oracle_migration_is_guarded_and_standard_size_safe() -> None:
    migration = (
        Path(__file__).resolve().parents[2]
        / "mnemos"
        / "db_migrations"
        / "migrations_oracle"
        / "0092_retrieval_weight.sql"
    ).read_text()
    assert "NUMBER(6,4)" in migration
    assert "RAW(64)" in migration
    assert "FOR UPDATE" not in migration
    ddl = "\n".join(line.split("--", 1)[0] for line in migration.splitlines())
    assert not re.search(r"\bCOLLATE\b", ddl, flags=re.IGNORECASE)
    normalized = migration.upper()
    assert "USER_TAB_COLUMNS" in normalized
    assert "USER_TABLES" in normalized
    assert "USER_INDEXES" in normalized
    assert "'WEIGHT'" in normalized


@pytest.mark.asyncio
async def test_oracle_retrieval_weight_contract_live() -> None:
    dsn = os.environ.get("MNEMOS_TEST_ORACLE_DSN")
    if not dsn:
        pytest.skip("live Oracle retrieval-weight contract needs MNEMOS_TEST_ORACLE_DSN")

    from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
    from mnemos.persistence.base import RetrievalWeightTransitionRecord

    pool = await create_oracle_pool(dsn, min_size=1, max_size=2)
    from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

    backend = OracleBackend(pool, provisioned_settings(await read_provisioned_width("oracle", pool)))
    await backend.open()
    suffix = uuid.uuid4().hex
    memory_id = f"rw-{suffix}"
    memory_key = hashlib.sha256(memory_id.encode("utf-8")).digest()[:16]
    try:
        async with backend.transactional() as tx:
            cursor = tx.conn.cursor()
            try:
                await cursor.execute(
                    "INSERT INTO memories (id, content, owner_id, namespace) VALUES (:id, :content, :owner, :ns)",
                    {"id": memory_id, "content": "contract", "owner": "rw-owner", "ns": "rw-contract"},
                )
            finally:
                cursor.close()

        record = RetrievalWeightTransitionRecord(
            transition_id=uuid.uuid4().bytes,
            memory_id=memory_id,
            audit_memory_key=memory_key,
            owner_id="rw-owner",
            namespace="rw-contract",
            direction="increase",
            signal_source="operator",
            signal_id="signal-" + suffix,
            subject_id="contract-subject",
            observed_at="2026-01-01T00:00:00+00:00",
            effective_at="2026-01-01T00:00:01+00:00",
            from_weight="1.0000",
            to_weight="1.0500",
            delta="0.0500",
            policy_version=1,
            reason_code="accepted",
            reverses_transition_id=None,
            target_weight=None,
            evidence_hash=b"\x03" * 32,
            payload_hash=b"\x04" * 32,
            writer_id="contract-writer",
            writer_pubkey=b"\x05" * 32,
            signed_at="2026-01-01T00:00:02+00:00",
        )
        async with backend.transactional() as tx:
            locked = await backend.retrieval_weights.lock_memory_for_weight_update(tx, memory_id=memory_id)
            assert locked.weight is None
            stored = await backend.retrieval_weights.append_transition(tx, record=record, signature=b"\x06" * 64)
            assert stored.transition_id == record.transition_id
        async with backend.transactional() as tx:
            current = await backend.retrieval_weights.get_current_weight(tx, memory_id=memory_id)
            latest = await backend.retrieval_weights.latest_transition(tx, audit_memory_key=memory_key)
            window = await backend.retrieval_weights.transition_window(
                tx,
                namespace="rw-contract",
                since="2026-01-01T00:00:00+00:00",
                until="2026-01-02T00:00:00+00:00",
                limit=1,
            )
            verdict = await backend.retrieval_weights.verify_head(tx, memory_id=memory_id)
        assert current is not None and current.weight == "1.0500"
        assert latest is not None and latest.transition_id == record.transition_id
        assert [item.transition_id for item in window] == [record.transition_id]
        assert verdict.valid and verdict.current_weight == "1.0500"
    finally:
        async with backend.transactional() as tx:
            cursor = tx.conn.cursor()
            try:
                await cursor.execute(
                    "DELETE FROM memory_retrieval_weight_transitions WHERE memory_id=:id", {"id": memory_id}
                )
                await cursor.execute("DELETE FROM memories WHERE id=:id", {"id": memory_id})
            finally:
                cursor.close()
        await backend.close()
