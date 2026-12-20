"""Oracle persistence for the bounded retrieval-weight transition ledger."""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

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
    _rw_instant,
    _rw_limit,
    _rw_text,
)
from mnemos.persistence.duplicate_errors import is_oracle_db2_unique_violation
from mnemos.persistence.oracle_helpers import _call, _conn_from_tx, _row_to_dict

_COLUMNS = "transition_id, memory_id, audit_memory_key, owner_id, namespace, direction, signal_source, signal_id, subject_id, observed_at, effective_at, from_weight, to_weight, delta, policy_version, reason_code, reverses_transition_id, target_weight, evidence_hash, payload_hash, writer_id, writer_pubkey, signature, signed_at"


def _audit_key(memory_id: str) -> bytes:
    return hashlib.sha256(memory_id.encode()).digest()[:16]


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _row(raw: dict[str, Any] | None) -> RetrievalWeightTransitionRow | None:
    if raw is None:
        return None

    def instant(value: Any) -> str:
        # Oracle TIMESTAMP columns come back as naive UTC datetimes; the
        # contract is a canonical ``+00:00`` instant, so label (or convert)
        # explicitly rather than returning a naive isoformat string.
        if not isinstance(value, datetime):
            value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.replace(tzinfo=None).isoformat(timespec="microseconds") + "+00:00"

    return RetrievalWeightTransitionRow(
        transition_id=bytes(raw["transition_id"]),
        memory_id=raw["memory_id"],
        audit_memory_key=bytes(raw["audit_memory_key"]),
        owner_id=raw["owner_id"],
        namespace=raw["namespace"],
        direction=raw["direction"],
        signal_source=raw["signal_source"],
        signal_id=raw["signal_id"],
        subject_id=raw["subject_id"],
        observed_at=instant(raw["observed_at"]),
        effective_at=instant(raw["effective_at"]),
        from_weight=f"{Decimal(raw['from_weight']):.4f}",
        to_weight=f"{Decimal(raw['to_weight']):.4f}",
        delta=f"{Decimal(raw['delta']):.4f}",
        policy_version=int(raw["policy_version"]),
        reason_code=raw["reason_code"],
        reverses_transition_id=bytes(raw["reverses_transition_id"])
        if raw["reverses_transition_id"] is not None
        else None,
        target_weight=f"{Decimal(raw['target_weight']):.4f}" if raw["target_weight"] is not None else None,
        evidence_hash=bytes(raw["evidence_hash"]),
        payload_hash=bytes(raw["payload_hash"]),
        writer_id=raw["writer_id"],
        writer_pubkey=bytes(raw["writer_pubkey"]),
        signature=bytes(raw["signature"]),
        signed_at=instant(raw["signed_at"]),
    )


class OracleRetrievalWeightRepository(RetrievalWeightRepository):
    """Oracle implementation using named binds and transaction row locks."""

    def __init__(self, pool: Any, default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT) -> None:
        self._pool = pool
        self._default_weight = f"{Decimal(str(default_weight)):.4f}"

    @staticmethod
    def _connection(tx: Transaction) -> Any:
        conn = _conn_from_tx(tx)
        if conn is None or not callable(getattr(conn, "cursor", None)):
            raise RetrievalWeightUnavailable("Oracle retrieval-weight operation needs an active transaction")
        return conn

    async def _execute(self, tx: Transaction, sql: str, params: dict[str, Any] | None = None) -> int:
        cursor = await _call(self._connection(tx).cursor)
        try:
            await _call(cursor.execute, sql, params or {})
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def _fetch(self, tx: Transaction, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        cursor = await _call(self._connection(tx).cursor)
        try:
            await _call(cursor.execute, sql, params or {})
            rows = await _call(cursor.fetchall)
            out = []
            for raw in rows or []:
                item = await _row_to_dict(cursor, raw)
                if item is not None:
                    out.append(item)
            return out
        finally:
            await _call(cursor.close)

    async def _one(self, tx: Transaction, sql: str, params: dict[str, Any] | None = None) -> dict[str, Any] | None:
        rows = await self._fetch(tx, sql, params)
        return rows[0] if rows else None

    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        _rw_text(memory_id, "memory_id", 128)
        row = await self._one(
            tx,
            "SELECT id, owner_id, namespace, retrieval_weight FROM memories WHERE id = :memory_id FOR UPDATE",
            {"memory_id": memory_id},
        )
        if row is None:
            raise RetrievalWeightNotFound("memory not found")
        weight = row["retrieval_weight"]
        return MemoryWeightRow(
            memory_id=row["id"],
            owner_id=row["owner_id"],
            namespace=row["namespace"],
            weight=f"{Decimal(weight):.4f}" if weight is not None else None,
        )

    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        _rw_text(memory_id, "memory_id", 128)
        row = await self._one(
            tx,
            "SELECT id, owner_id, namespace, retrieval_weight FROM memories WHERE id = :memory_id",
            {"memory_id": memory_id},
        )
        if row is None:
            return None
        weight = row["retrieval_weight"]
        return MemoryWeightRow(
            memory_id=row["id"],
            owner_id=row["owner_id"],
            namespace=row["namespace"],
            weight=f"{Decimal(weight):.4f}" if weight is not None else None,
        )

    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        if type(record) is not RetrievalWeightTransitionRecord or type(signature) is not bytes or len(signature) != 64:
            raise RetrievalWeightInvalid("transition record or signature is invalid")
        # verify_head derives the key from the memory id, so a record carrying any
        # other 16-byte key would be accepted here and then never found there.
        if bytes(record.audit_memory_key) != _audit_key(record.memory_id):
            raise RetrievalWeightInvalid("audit_memory_key does not match memory_id")
        row = await self.lock_memory_for_weight_update(tx, memory_id=record.memory_id)
        if row.owner_id != record.owner_id or row.namespace != record.namespace:
            raise RetrievalWeightNotFound("memory not found")
        replay = await self._one(
            tx,
            "SELECT transition_id FROM memory_retrieval_weight_transitions "
            "WHERE memory_id=:memory_id AND subject_id=:subject_id AND signal_id=:signal_id",
            {"memory_id": record.memory_id, "subject_id": record.subject_id, "signal_id": record.signal_id},
        )
        if replay is not None:
            raise RetrievalWeightDuplicate("signal already recorded")
        effective = row.weight if row.weight is not None else self._default_weight
        if effective != record.from_weight:
            raise RetrievalWeightConflict("from_weight is stale")
        head = await self._one(
            tx,
            "SELECT transition_id, signed_at FROM memory_retrieval_weight_transitions WHERE memory_id=:memory_id "
            "ORDER BY signed_at DESC, transition_id DESC FETCH FIRST 1 ROWS ONLY",
            {"memory_id": record.memory_id},
        )
        if head is not None:
            new_at = _instant(record.signed_at)
            new_at = new_at.astimezone(timezone.utc).replace(tzinfo=None) if new_at.tzinfo else new_at
            head_at = head["signed_at"]
            head_at = head_at.astimezone(timezone.utc).replace(tzinfo=None) if head_at.tzinfo else head_at
            if (new_at, bytes(record.transition_id)) <= (head_at, bytes(head["transition_id"])):
                raise RetrievalWeightConflict("transition does not sort after the current ledger head")
        params = {
            name: getattr(record, name)
            for name in (
                "transition_id",
                "memory_id",
                "audit_memory_key",
                "owner_id",
                "namespace",
                "direction",
                "signal_source",
                "signal_id",
                "subject_id",
                "from_weight",
                "to_weight",
                "delta",
                "policy_version",
                "reason_code",
                "evidence_hash",
                "payload_hash",
                "writer_id",
                "writer_pubkey",
            )
        }
        params.update(
            {
                "observed_at": _instant(record.observed_at),
                "effective_at": _instant(record.effective_at),
                "signed_at": _instant(record.signed_at),
                "reverses_transition_id": record.reverses_transition_id,
                "target_weight": record.target_weight,
                "signature": signature,
            }
        )
        try:
            await self._execute(
                tx,
                f"INSERT INTO memory_retrieval_weight_transitions ({_COLUMNS}) VALUES (:transition_id,:memory_id,:audit_memory_key,:owner_id,:namespace,:direction,:signal_source,:signal_id,:subject_id,:observed_at,:effective_at,:from_weight,:to_weight,:delta,:policy_version,:reason_code,:reverses_transition_id,:target_weight,:evidence_hash,:payload_hash,:writer_id,:writer_pubkey,:signature,:signed_at)",
                params,
            )
        except Exception as exc:
            if is_oracle_db2_unique_violation(exc):
                check = await self._one(
                    tx,
                    "SELECT transition_id FROM memory_retrieval_weight_transitions WHERE memory_id=:memory_id AND subject_id=:subject_id AND signal_id=:signal_id",
                    {"memory_id": record.memory_id, "subject_id": record.subject_id, "signal_id": record.signal_id},
                )
                if check:
                    raise RetrievalWeightDuplicate("signal already recorded") from exc
                raise RetrievalWeightConflict("transition already recorded") from exc
            raise
        changed = await self._execute(
            tx,
            "UPDATE memories SET retrieval_weight=:weight WHERE id=:memory_id",
            {"weight": Decimal(record.to_weight), "memory_id": record.memory_id},
        )
        if changed != 1:
            raise RetrievalWeightConflict("memory head changed")
        stored = await self._one(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE transition_id=:transition_id",
            {"transition_id": record.transition_id},
        )
        result = _row(stored)
        assert result is not None
        return result

    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        _rw_hex16(audit_memory_key, "audit_memory_key")
        row = await self._one(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE audit_memory_key=:key ORDER BY signed_at DESC, transition_id DESC FETCH FIRST 1 ROWS ONLY",
            {"key": audit_memory_key},
        )
        return _row(row)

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
        _rw_limit(limit)
        if (since is None) != (until is None):
            raise RetrievalWeightInvalid("since and until must both be set")
        params: dict[str, Any] = {"key": audit_memory_key, "limit": limit}
        where = "audit_memory_key=:key"
        if since is not None:
            since, until = _rw_instant(since, "since"), _rw_instant(until, "until")
            # Compare parsed datetimes, not the canonical spellings: the
            # optional six-digit fraction lets two distinct strings denote
            # the same instant, which a lexicographic compare would mis-order.
            since_dt, until_dt = _instant(since), _instant(until)
            if since_dt >= until_dt:
                raise RetrievalWeightInvalid("since must be before until")
            where += " AND signed_at >= :since AND signed_at < :until"
            params.update(since=since_dt, until=until_dt)
        rows = await self._fetch(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE {where} ORDER BY signed_at DESC, transition_id DESC FETCH FIRST :limit ROWS ONLY",
            params,
        )
        return [item for item in (_row(r) for r in rows) if item is not None]

    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        _rw_text(namespace, "namespace", 128)
        _rw_limit(limit)
        since, until = _rw_instant(since, "since"), _rw_instant(until, "until")
        # Compare parsed datetimes, not the canonical spellings (see
        # list_transitions): equal instants with differing fractional
        # spellings must still be rejected here.
        since_dt, until_dt = _instant(since), _instant(until)
        if since_dt >= until_dt:
            raise RetrievalWeightInvalid("since must be before until")
        rows = await self._fetch(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE namespace=:namespace AND signed_at >= :since AND signed_at < :until ORDER BY signed_at DESC, transition_id DESC FETCH FIRST :limit ROWS ONLY",
            {"namespace": namespace, "since": since_dt, "until": until_dt, "limit": limit},
        )
        return [item for item in (_row(r) for r in rows) if item is not None]

    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        row = await self.get_current_weight(tx, memory_id=memory_id)
        if row is None:
            raise RetrievalWeightNotFound("memory not found")
        latest = await self.latest_transition(tx, audit_memory_key=_audit_key(memory_id))
        verified = latest.to_weight if latest else None
        valid = row.weight == verified
        return RetrievalWeightVerification(
            valid=valid,
            memory_id=memory_id,
            verified_weight=verified,
            current_weight=row.weight,
            reason_codes=() if valid else ("materialization_mismatch",),
            skipped_checks=(
                "signature",
                "canonical_bytes",
                "payload_hash",
                "evidence_hash",
                "bounds",
                "step",
                "policy_direction",
                "audit_entry_signature",
            ),
        )
