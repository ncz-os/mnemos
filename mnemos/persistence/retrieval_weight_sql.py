"""SQL repositories for the SQLite and PostgreSQL retrieval-weight ledgers."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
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
    RetrievalWeightVerification,
    Transaction,
    _rw_hex16,
    _rw_hex64,
    _rw_instant,
    _rw_limit,
    _rw_text,
)

_COLUMNS = (
    "transition_id,memory_id,audit_memory_key,owner_id,namespace,direction,signal_source,signal_id,subject_id,"
    "observed_at,effective_at,from_weight,to_weight,delta,policy_version,reason_code,reverses_transition_id,"
    "target_weight,evidence_hash,payload_hash,writer_id,writer_pubkey,signature,signed_at"
)


def retrieval_weight_default_from(settings: Any) -> str:
    """Configured default retrieval weight as four-decimal text."""
    section = getattr(settings, "retrieval_weight", None)
    configured = getattr(section, "default_weight", None)
    if configured is None:
        return RETRIEVAL_WEIGHT_DEFAULT_TEXT
    return f"{Decimal(str(configured)):.4f}"


class SqlRetrievalWeightRepository(RetrievalWeightRepository):
    """Shared contract implementation with dialect-specific binds and connection calls."""

    def __init__(self, dialect: str, default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT):
        self.dialect = dialect
        self._default_weight = f"{Decimal(str(default_weight)):.4f}"

    def _bind_instant(self, text: str) -> Any:
        """Bind a validated instant: an aware UTC datetime for PostgreSQL, text for SQLite."""
        canonical = canonical_instant(text)
        if self.dialect == "postgres":
            return datetime.fromisoformat(canonical).astimezone(timezone.utc)
        return canonical

    def _conn(self, tx: Transaction) -> Any:
        return tx.conn

    @staticmethod
    def _postgres_placeholders(sql: str) -> str:
        """Convert portable ``?`` binds to 1-based PostgreSQL ``$n`` placeholders."""
        result: list[str] = []
        index = 0
        for char in sql:
            if char == "?":
                index += 1
                result.append(f"${index}")
            else:
                result.append(char)
        return "".join(result)

    async def _fetchone(self, tx: Transaction, sql: str, *args: Any) -> Any:
        conn = self._conn(tx)
        if self.dialect == "postgres":
            return await conn.fetchrow(self._postgres_placeholders(sql), *args)
        from mnemos.persistence.sqlite import _fetch_one

        return await _fetch_one(conn, sql, args)

    async def _fetchall(self, tx: Transaction, sql: str, *args: Any) -> list[Any]:
        conn = self._conn(tx)
        if self.dialect == "postgres":
            return list(await conn.fetch(self._postgres_placeholders(sql), *args))
        from mnemos.persistence.sqlite import _fetch_all

        return await _fetch_all(conn, sql, args)

    async def _execute(self, tx: Transaction, sql: str, *args: Any) -> Any:
        conn = self._conn(tx)
        if self.dialect == "postgres":
            return await conn.execute(self._postgres_placeholders(sql), *args)
        from mnemos.persistence.sqlite import _execute_count

        # Closes the write cursor deterministically.
        return await _execute_count(conn, sql, args)

    @staticmethod
    def _value(row: Any, key: str, index: int) -> Any:
        try:
            return row[key]
        except (TypeError, KeyError, IndexError):
            return row[index]

    def _memory(self, row: Any) -> MemoryWeightRow | None:
        if row is None:
            return None
        weight = self._value(row, "retrieval_weight", 3)
        return MemoryWeightRow(
            str(self._value(row, "id", 0)),
            str(self._value(row, "owner_id", 1)),
            str(self._value(row, "namespace", 2)),
            None if weight is None else f"{float(weight):.4f}",
        )

    def _row(self, row: Any) -> RetrievalWeightTransitionRow:
        values = [self._value(row, name, index) for index, name in enumerate(_COLUMNS.split(","))]
        values[9] = self._instant(values[9])
        values[10] = self._instant(values[10])
        values[23] = self._instant(values[23])
        values[11:14] = [f"{float(v):.4f}" for v in values[11:14]]
        values[17] = None if values[17] is None else f"{float(values[17]):.4f}"
        for i in (0, 2, 16, 18, 19, 21, 22):
            if values[i] is not None:
                values[i] = bytes(values[i])
        return RetrievalWeightTransitionRow(*values)

    @staticmethod
    def _instant(value: Any) -> str:
        if hasattr(value, "astimezone"):
            from datetime import timezone

            return value.astimezone(timezone.utc).isoformat(timespec="microseconds")
        text = str(value)
        return text.replace("Z", "+00:00")

    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        _rw_text(memory_id, "memory_id", 128)
        suffix = " FOR UPDATE" if self.dialect == "postgres" else ""
        row = await self._fetchone(
            tx,
            "SELECT id, owner_id, namespace, retrieval_weight FROM memories WHERE id = ?" + suffix,
            memory_id,
        )
        result = self._memory(row)
        if result is None:
            raise RetrievalWeightNotFound("memory not found")
        return result

    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        _rw_text(memory_id, "memory_id", 128)
        return self._memory(
            await self._fetchone(
                tx,
                "SELECT id, owner_id, namespace, retrieval_weight FROM memories WHERE id = ?",
                memory_id,
            )
        )

    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        if type(record) is not RetrievalWeightTransitionRecord:
            raise RetrievalWeightInvalid("record must be a RetrievalWeightTransitionRecord")
        locked = await self.lock_memory_for_weight_update(tx, memory_id=record.memory_id)
        if record.owner_id != locked.owner_id or record.namespace != locked.namespace:
            raise RetrievalWeightInvalid("transition scope does not match the locked memory")
        _rw_hex64(signature, "signature")
        row = RetrievalWeightTransitionRow.from_record(record, signature=signature)
        key = await self._fetchone(
            tx,
            "SELECT 1 FROM memory_retrieval_weight_transitions"
            " WHERE memory_id = ? AND subject_id = ? AND signal_id = ?",
            record.memory_id,
            record.subject_id,
            record.signal_id,
        )
        if key:
            raise RetrievalWeightDuplicate("signal already recorded")
        effective = locked.weight if locked.weight is not None else self._default_weight
        if effective != record.from_weight:
            raise RetrievalWeightConflict("from_weight is stale")
        head = await self._fetchone(
            tx,
            "SELECT transition_id, signed_at FROM memory_retrieval_weight_transitions"
            " WHERE memory_id = ? ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
            record.memory_id,
        )
        if head is not None:
            head_key = (
                self._instant(self._value(head, "signed_at", 1)),
                bytes(self._value(head, "transition_id", 0)),
            )
            if (canonical_instant(record.signed_at), bytes(record.transition_id)) <= head_key:
                raise RetrievalWeightConflict("transition does not sort after the current ledger head")
        try:
            values = [
                row.transition_id,
                row.memory_id,
                row.audit_memory_key,
                row.owner_id,
                row.namespace,
                row.direction,
                row.signal_source,
                row.signal_id,
                row.subject_id,
                self._bind_instant(row.observed_at),
                self._bind_instant(row.effective_at),
                row.from_weight,
                row.to_weight,
                row.delta,
                row.policy_version,
                row.reason_code,
                row.reverses_transition_id,
                row.target_weight,
                row.evidence_hash,
                row.payload_hash,
                row.writer_id,
                row.writer_pubkey,
                row.signature,
                self._bind_instant(row.signed_at),
            ]
            placeholders = ",".join("?" for _ in values)
            await self._execute(
                tx,
                f"INSERT INTO memory_retrieval_weight_transitions ({_COLUMNS}) VALUES ({placeholders})",
                *values,
            )
            await self._execute(
                tx,
                "UPDATE memories SET retrieval_weight = ? WHERE id = ?",
                float(row.to_weight),
                row.memory_id,
            )
            return replace(row)
        except Exception as exc:
            sqlstate = getattr(exc, "sqlstate", None)
            sql_code = getattr(exc, "sql_code", None)
            message = str(exc).lower()
            if sqlstate == "23505" or sql_code == "23505" or "unique" in message or "duplicate" in message:
                if "signal_id" not in message and ("transition_id" in message or "_pkey" in message):
                    raise RetrievalWeightConflict("transition id already recorded") from exc
                raise RetrievalWeightDuplicate("signal already recorded") from exc
            raise

    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        _rw_hex16(audit_memory_key, "audit_memory_key")
        row = await self._fetchone(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions"
            " WHERE audit_memory_key = ? ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
            audit_memory_key,
        )
        return self._row(row) if row else None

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
            raise RetrievalWeightInvalid("since and until must both be set or unset")
        sql = f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions WHERE audit_memory_key = ?"
        args: list[Any] = [audit_memory_key]
        if since is not None:
            start, end = _rw_instant(since, "since"), _rw_instant(until, "until")
            if start >= end:
                raise RetrievalWeightInvalid("window must be non-empty")
            sql += " AND signed_at >= ? AND signed_at < ?"
            args.extend((self._bind_instant(start), self._bind_instant(end)))
        sql += " ORDER BY signed_at DESC, transition_id DESC LIMIT ?"
        args.append(limit)
        return [self._row(r) for r in await self._fetchall(tx, sql, *args)]

    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        _rw_text(namespace, "namespace", 128)
        _rw_limit(limit)
        start, end = _rw_instant(since, "since"), _rw_instant(until, "until")
        if start >= end:
            raise RetrievalWeightInvalid("window must be non-empty")
        rows = await self._fetchall(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions"
            " WHERE namespace = ? AND signed_at >= ? AND signed_at < ?"
            " ORDER BY signed_at DESC, transition_id DESC LIMIT ?",
            namespace,
            self._bind_instant(start),
            self._bind_instant(end),
            limit,
        )
        return [self._row(r) for r in rows]

    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        current = await self.get_current_weight(tx, memory_id=memory_id)
        if current is None:
            raise RetrievalWeightNotFound("memory not found")
        row = await self._fetchone(
            tx,
            f"SELECT {_COLUMNS} FROM memory_retrieval_weight_transitions"
            " WHERE memory_id = ? ORDER BY signed_at DESC, transition_id DESC LIMIT 1",
            memory_id,
        )
        if row is None:
            valid = current.weight is None
            return RetrievalWeightVerification(
                valid=valid,
                reason_codes=() if valid else ("materialization_mismatch",),
                memory_id=memory_id,
                current_weight=current.weight,
                verified_weight=None,
            )
        head = self._row(row)
        valid = current.weight == head.to_weight
        return RetrievalWeightVerification(
            valid=valid,
            reason_codes=() if valid else ("materialization_mismatch",),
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
            current_weight=current.weight,
            verified_weight=head.to_weight,
        )


class SqliteRetrievalWeightRepository(SqlRetrievalWeightRepository):
    def __init__(self, default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT):
        super().__init__("sqlite", default_weight)


class PostgresRetrievalWeightRepository(SqlRetrievalWeightRepository):
    def __init__(self, default_weight: str = RETRIEVAL_WEIGHT_DEFAULT_TEXT):
        super().__init__("postgres", default_weight)
