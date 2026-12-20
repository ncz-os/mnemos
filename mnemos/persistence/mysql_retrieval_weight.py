"""MySQL-family implementation of the retrieval-weight repository."""

from __future__ import annotations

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
    _rw_hex64,
    _rw_instant,
    _rw_limit,
    _rw_text,
)

_COLUMNS = (
    "transition_id, memory_id, audit_memory_key, owner_id, namespace, direction, "
    "signal_source, signal_id, subject_id, observed_at, effective_at, from_weight, "
    "to_weight, delta, policy_version, reason_code, reverses_transition_id, "
    "target_weight, evidence_hash, payload_hash, writer_id, writer_pubkey, signature, signed_at"
)


def _dt(value: str) -> datetime:
    instant = datetime.fromisoformat(_rw_instant(value, "timestamp").replace("Z", "+00:00"))
    # Normalize any offset to UTC before dropping tzinfo: the column is a
    # naive UTC DATETIME, so stripping a non-UTC offset without converting
    # would silently shift the stored instant by that offset.
    if instant.tzinfo is not None:
        instant = instant.astimezone(timezone.utc)
    return instant.replace(tzinfo=None)


def _instant(value: Any) -> str:
    if isinstance(value, datetime):
        # Aware values must be converted to UTC, not merely stripped: a
        # non-UTC offset would otherwise be relabelled as +00:00 unchanged.
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc)
        return value.replace(tzinfo=None).isoformat(timespec="microseconds") + "+00:00"
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    return parsed.replace(tzinfo=None).isoformat(timespec="microseconds") + "+00:00"


def _row(raw: dict[str, Any]) -> RetrievalWeightTransitionRow:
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
        observed_at=_instant(raw["observed_at"]),
        effective_at=_instant(raw["effective_at"]),
        from_weight=format(raw["from_weight"], ".4f"),
        to_weight=format(raw["to_weight"], ".4f"),
        delta=format(raw["delta"], ".4f"),
        policy_version=int(raw["policy_version"]),
        reason_code=raw["reason_code"],
        reverses_transition_id=bytes(raw["reverses_transition_id"])
        if raw["reverses_transition_id"] is not None
        else None,
        target_weight=format(raw["target_weight"], ".4f") if raw["target_weight"] is not None else None,
        evidence_hash=bytes(raw["evidence_hash"]),
        payload_hash=bytes(raw["payload_hash"]),
        writer_id=raw["writer_id"],
        writer_pubkey=bytes(raw["writer_pubkey"]),
        signature=bytes(raw["signature"]),
        signed_at=_instant(raw["signed_at"]),
    )


#: ABC-level failures must pass through untranslated; only driver errors map.
_ABC_ERRORS = (
    RetrievalWeightNotFound,
    RetrievalWeightConflict,
    RetrievalWeightDuplicate,
    RetrievalWeightInvalid,
    RetrievalWeightUnavailable,
)


class MysqlRetrievalWeightRepository(RetrievalWeightRepository):
    """Bounded ledger persistence for MySQL and MariaDB."""

    def __init__(
        self,
        pool: Any = None,
        default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT,
    ) -> None:
        self._pool = pool
        self._default_weight = f"{Decimal(str(default_weight)):.4f}"

    @staticmethod
    def _conn(tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise RetrievalWeightUnavailable("retrieval-weight repository needs an open transaction")
        return conn

    @staticmethod
    async def _fetch(cursor: Any) -> dict[str, Any] | None:
        value = await cursor.fetchone()
        if value is None:
            return None
        names = [c[0].lower() for c in cursor.description]
        return dict(zip(names, value))

    @staticmethod
    def _translate(exc: Exception) -> None:
        args = getattr(exc, "args", ())
        code = args[0] if args else None
        if code == 1062:
            if "uq_retrieval_weight_signal" in str(exc):
                raise RetrievalWeightDuplicate("signal id already recorded") from None
            raise RetrievalWeightConflict("transition id already recorded") from None
        if code in (1205, 1213, 1020):
            raise RetrievalWeightConflict("concurrent retrieval-weight update must be retried") from None
        raise RetrievalWeightUnavailable("retrieval-weight database operation failed") from None

    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        _rw_text(memory_id, "memory_id", 128)
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    "SELECT id AS memory_id, owner_id, namespace, retrieval_weight AS weight "
                    "FROM memories WHERE id = %s FOR UPDATE",
                    (memory_id,),
                )
                raw = await self._fetch(cursor)
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        if raw is None:
            raise RetrievalWeightNotFound("memory not found")
        weight = None if raw["weight"] is None else format(raw["weight"], ".4f")
        return MemoryWeightRow(raw["memory_id"], raw["owner_id"], raw["namespace"], weight)

    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        _rw_text(memory_id, "memory_id", 128)
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    "SELECT id AS memory_id, owner_id, namespace, retrieval_weight AS weight FROM memories WHERE id = %s",
                    (memory_id,),
                )
                raw = await self._fetch(cursor)
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        if raw is None:
            return None
        weight = None if raw["weight"] is None else format(raw["weight"], ".4f")
        return MemoryWeightRow(raw["memory_id"], raw["owner_id"], raw["namespace"], weight)

    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        if type(record) is not RetrievalWeightTransitionRecord:
            raise RetrievalWeightInvalid("record must be a RetrievalWeightTransitionRecord")
        _rw_hex64(signature, "signature")
        conn = self._conn(tx)
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    "SELECT retrieval_weight, owner_id, namespace FROM memories WHERE id = %s FOR UPDATE",
                    (record.memory_id,),
                )
                current = await cursor.fetchone()
                if current is None:
                    raise RetrievalWeightNotFound("memory not found")
                if current[1] != record.owner_id or current[2] != record.namespace:
                    raise RetrievalWeightConflict("memory scope changed")
                await cursor.execute(
                    "SELECT transition_id FROM memory_retrieval_weight_transitions "
                    "WHERE memory_id = %s AND subject_id = %s AND signal_id = %s LIMIT 1",
                    (record.memory_id, record.subject_id, record.signal_id),
                )
                if await cursor.fetchone() is not None:
                    raise RetrievalWeightDuplicate("signal id already recorded")
                effective = format(current[0], ".4f") if current[0] is not None else self._default_weight
                if effective != record.from_weight:
                    raise RetrievalWeightConflict("from_weight is stale")
                await cursor.execute(
                    "SELECT transition_id, signed_at FROM memory_retrieval_weight_transitions "
                    "WHERE memory_id = %s ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
                    (record.memory_id,),
                )
                head = await cursor.fetchone()
                if head is not None and (_dt(record.signed_at), bytes(record.transition_id)) <= (
                    head[1],
                    bytes(head[0]),
                ):
                    raise RetrievalWeightConflict("transition does not sort after the current ledger head")
                values = (
                    record.transition_id,
                    record.memory_id,
                    record.audit_memory_key,
                    record.owner_id,
                    record.namespace,
                    record.direction,
                    record.signal_source,
                    record.signal_id,
                    record.subject_id,
                    _dt(record.observed_at),
                    _dt(record.effective_at),
                    record.from_weight,
                    record.to_weight,
                    record.delta,
                    record.policy_version,
                    record.reason_code,
                    record.reverses_transition_id,
                    record.target_weight,
                    record.evidence_hash,
                    record.payload_hash,
                    record.writer_id,
                    record.writer_pubkey,
                    signature,
                    _dt(record.signed_at),
                )
                await cursor.execute(
                    f"INSERT INTO memory_retrieval_weight_transitions ({_COLUMNS}) VALUES ({', '.join(['%s'] * len(values))})",
                    values,
                )
                await cursor.execute(
                    "UPDATE memories SET retrieval_weight = %s WHERE id = %s",
                    (record.to_weight, record.memory_id),
                )
                await cursor.execute(
                    f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE transition_id = %s",
                    (record.transition_id,),
                )
                raw = await self._fetch(cursor)
            if raw is None:
                raise RetrievalWeightUnavailable("inserted transition could not be read back")
            return _row(raw)
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)

    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        key = _rw_hex16(audit_memory_key, "audit_memory_key")
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE audit_memory_key = %s ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
                    (key,),
                )
                raw = await self._fetch(cursor)
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        return _row(raw) if raw else None

    async def list_transitions(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
        since: str | None = None,
        until: str | None = None,
        limit: int = 100,
    ) -> list[RetrievalWeightTransitionRow]:
        key = _rw_hex16(audit_memory_key, "audit_memory_key")
        cap = _rw_limit(limit)
        if (since is None) != (until is None):
            raise RetrievalWeightInvalid("since and until must be set together")
        where = "audit_memory_key = %s"
        params: list[Any] = [key]
        if since is not None:
            start, end = _dt(_rw_instant(since, "since")), _dt(_rw_instant(until, "until"))
            if start >= end:
                raise RetrievalWeightInvalid("since must precede until")
            where += " AND signed_at >= %s AND signed_at < %s"
            params.extend((start, end))
        params.append(cap)
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE {where} ORDER BY signed_at DESC, transition_id DESC LIMIT %s",
                    tuple(params),
                )
                rows = await cursor.fetchall()
                names = [c[0].lower() for c in cursor.description]
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        return [_row(dict(zip(names, r))) for r in rows]

    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        _rw_text(namespace, "namespace", 128)
        cap = _rw_limit(limit)
        start, end = _dt(_rw_instant(since, "since")), _dt(_rw_instant(until, "until"))
        if start >= end:
            raise RetrievalWeightInvalid("since must precede until")
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE namespace = %s AND BINARY namespace = BINARY %s AND signed_at >= %s AND signed_at < %s ORDER BY signed_at DESC, transition_id DESC LIMIT %s",
                    (namespace, namespace, start, end, cap),
                )
                rows = await cursor.fetchall()
                names = [c[0].lower() for c in cursor.description]
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        return [_row(dict(zip(names, r))) for r in rows]

    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        memory = await self.get_current_weight(tx, memory_id=memory_id)
        if memory is None:
            raise RetrievalWeightNotFound("memory not found")
        try:
            async with self._conn(tx).cursor() as cursor:
                await cursor.execute(
                    f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE memory_id = %s ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
                    (memory_id,),
                )
                raw = await self._fetch(cursor)
        except _ABC_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 - driver errors mapped to ABC failures
            self._translate(exc)
        if raw is None:
            valid = memory.weight is None
            return RetrievalWeightVerification(
                valid=valid,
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
                memory_id=memory_id,
                current_weight=memory.weight,
                verified_weight=None,
            )
        head = _row(raw)
        valid = memory.weight == head.to_weight
        return RetrievalWeightVerification(
            valid=valid,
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
            current_weight=memory.weight,
            verified_weight=head.to_weight,
        )
