"""Bounded PINAKES event metadata and transactional audit-chain writes."""

from __future__ import annotations

import hashlib
import json
import logging
from contextlib import asynccontextmanager
from uuid import uuid4
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.audit.writer import AuditOp, build_entry
from mnemos.persistence.base import (
    COMPILED_AUDIT_EVENT_RECORD_MUTATION,
    COMPILED_AUDIT_EVENT_SOURCE_STALE,
    CompiledRecordMutationEvent,
    SourceImpactEvent,
    Transaction,
    memory_id_audit_key,
)

logger = logging.getLogger(__name__)

COMPILED_AUDIT_WRITER_ID = "system:pinakes-compiles"
COMPILED_AUDIT_SOURCE_CHAIN_OP: AuditOp = "archive"

_SOURCE_ID_LIMIT = 256
_SOURCE_ID_LIST_LIMIT = 256
_REASON_LIMIT = 64
_HASH_LIMIT = 64
_VERSION_LIMIT = 64  # pinakes_records.compiler_version is VARCHAR(64)
_ID_LIMIT = 128


def record_chain_key(namespace: str, slug: str) -> str:
    """The history key of one compiled record.

    ``/`` separates the parts, so a namespace that contains it (or that equals
    the ``source`` prefix of source histories) is escaped: two records never
    share a key. A namespace without such text keeps its plain key.
    """
    name = namespace.replace("%", "%25").replace("/", "%2F")
    if name == "source":
        name = "%73ource"
    return f"pinakes/{name}/{slug}"


def recorded_vault_state(value: Any) -> Any:
    return "sealed" if value == "" else value


def provenance_digest(sources: Sequence[Mapping[str, Any]]) -> str:
    """SHA-256 over every provenance row of a record, in source-id order.

    Covers what the bounded ``source_ids`` / ``source_hashes`` lists cannot:
    every source, and each one's version, permission and vault state.
    """
    rows = []
    for source in sorted(sources, key=lambda item: str(item["source_memory_id"])):
        version = source.get("source_version")
        permission = source.get("permission")
        rows.append(
            {
                "id": str(source["source_memory_id"]),
                "version": None if version is None else int(version),
                "content_hash": source.get("content_hash") or None,
                "permission": None if permission is None else {str(key): permission[key] for key in permission},
                # An empty state is closed, so it is not the absent (open) one.
                "vault_state": recorded_vault_state(source.get("vault_state")),
            }
        )
    text = json.dumps(rows, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical_json_bytes(value: Mapping[str, Any]) -> bytes:
    """Canonical sorted-key compact JSON text, UTF-8 encoded."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")


def validate_bounded_text(value: Any, maximum: int, *, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    if len(value.encode("utf-8")) > maximum:
        raise ValueError(f"{field} exceeds {maximum} UTF-8 bytes")
    return value


def validate_source_ids(values: Sequence[Any], *, field: str) -> list[str]:
    out: list[str] = []
    for value in values or ():
        text = validate_bounded_text(value, _SOURCE_ID_LIMIT, field=field)
        if text not in out:
            out.append(text)
    return out


def validate_revision(value: Any, *, field: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{field} must be a non-negative int")
    return value


def validate_reason(value: Any, *, field: str) -> str:
    return validate_bounded_text(value, _REASON_LIMIT, field=field)


def validate_hash(value: Any, *, field: str) -> str:
    return validate_bounded_text(value, _HASH_LIMIT, field=field)


def validate_version(value: Any, *, field: str) -> int | None:
    """Validate a source snapshot version for a source-impact payload.

    ``None`` is a valid reading: a deleted source has no current version and
    a brand-new one has no prior version. Any other value must be a
    non-negative ``int`` — a negative number, a string or a bool is refused
    rather than written into the chain as if it were a version.
    """
    if value is None:
        return None
    if type(value) is not int or value < 0:
        raise ValueError(f"{field} must be a non-negative int or None")
    return value


def validate_content_hash(value: Any, *, field: str) -> str:
    """Validate a source snapshot content hash for a source-impact payload.

    ``None`` and the empty string both read as "no hash recorded" (a deleted
    source, or a snapshot captured before hashes were stored) and normalise
    to the empty string. Any other value goes through the same bounded-text
    rule the record-mutation payload applies to its hashes, so a hash is
    never written into the chain unbounded or non-string.
    """
    if value is None or value == "":
        return ""
    return validate_hash(value, field=field)


def compiled_record_payload(event: CompiledRecordMutationEvent) -> dict[str, Any]:
    """Build the bounded, validated payload for one record-mutation event."""
    sources = validate_source_ids(event.source_ids, field="source_ids")
    payload: dict[str, Any] = {
        "event": event.event,
        "decision": event.decision or "completed",
        "operation_id": validate_bounded_text(event.operation_id, _ID_LIMIT, field="operation_id"),
        "task_id": validate_bounded_text(event.task_id, _ID_LIMIT, field="task_id"),
        "namespace": validate_bounded_text(event.namespace, 128, field="namespace"),
        "slug": validate_bounded_text(event.slug, 255, field="slug"),
        "reason": validate_reason(event.reason, field="reason"),
        "content_hash": validate_hash(event.content_hash, field="content_hash") if event.content_hash else "",
        "source_ids": sources[:_SOURCE_ID_LIST_LIMIT],
        "source_count": len(sources),
        "source_hashes": [
            [source_id, validate_hash(digest, field="source_hash")]
            for source_id, digest in event.source_hashes
            if source_id in sources[:_SOURCE_ID_LIST_LIMIT] and digest
        ],
        "merged_from": validate_source_ids(event.merged_from, field="merged_from")[:_SOURCE_ID_LIST_LIMIT],
        "compiler_version": (
            validate_bounded_text(event.compiler_version, _VERSION_LIMIT, field="compiler_version")
            if event.compiler_version
            else ""
        ),
        "record_count": validate_revision(event.record_count, field="record_count"),
        "budget_remaining_batches": validate_revision(event.budget_remaining_batches, field="budget_remaining_batches"),
    }
    # ``revision`` is the state AFTER the mutation. A delete has no post-state
    # revision (``revision is None``), so the payload omits it and keeps only
    # ``prior_revision`` — the revision it deleted — instead of re-stating the
    # prior revision twice, which would make a delete indistinguishable from
    # a no-op in the chain.
    if event.revision is not None:
        payload["revision"] = validate_revision(event.revision, field="revision")
    if event.prior_revision is not None:
        payload["prior_revision"] = validate_revision(event.prior_revision, field="prior_revision")
    if event.state:
        payload["state"] = validate_bounded_text(event.state, _REASON_LIMIT, field="state")
    if event.provenance_digest:
        payload["provenance_digest"] = validate_hash(event.provenance_digest, field="provenance_digest")
    if event.prior_content_hash:
        payload["prior_content_hash"] = validate_hash(event.prior_content_hash, field="prior_content_hash")
    return payload


def source_impact_payload(
    event: SourceImpactEvent,
    *,
    source_offset: int = 0,
    record_offset: int = 0,
) -> dict[str, Any]:
    """Build the bounded, validated payload for one source-impact event.

    A batch larger than the per-payload list bound is recorded across several
    events: ``source_offset`` / ``record_offset`` name the position of the
    slice this payload carries in the full sorted list, so the union of the
    pages is every id exactly once and the totals stay the real ones instead
    of being silently truncated. Each page repeats the full counts; only the
    list bodies are bounded.
    """
    sources = validate_source_ids(event.source_ids, field="source_ids")
    affected = [
        [validate_bounded_text(namespace, 128, field="namespace"), validate_bounded_text(slug, 255, field="slug")]
        for namespace, slug in event.affected_records
    ]
    if source_offset < 0 or source_offset > len(sources):
        raise ValueError("source_offset out of range")
    if record_offset < 0 or record_offset > len(affected):
        raise ValueError("record_offset out of range")
    return {
        "event": event.event,
        "decision": event.decision or "completed",
        "operation_id": validate_bounded_text(event.operation_id, _ID_LIMIT, field="operation_id"),
        "task_id": validate_bounded_text(event.task_id, _ID_LIMIT, field="task_id"),
        "source_ids": sources[source_offset : source_offset + _SOURCE_ID_LIST_LIMIT],
        "source_offset": source_offset,
        "source_count": len(sources),
        "reason": validate_reason(event.reason, field="reason"),
        "record_count": validate_revision(event.record_count, field="record_count"),
        "affected_records": affected[record_offset : record_offset + _SOURCE_ID_LIST_LIMIT],
        "record_offset": record_offset,
        "affected_count": validate_revision(event.affected_count, field="affected_count"),
        "prior_version": validate_version(event.prior_version, field="prior_version"),
        "version": validate_version(event.version, field="version"),
        "prior_content_hash": validate_content_hash(event.prior_content_hash, field="prior_content_hash"),
        "content_hash": validate_content_hash(event.content_hash, field="content_hash"),
    }


def _page_offsets(total: int) -> list[int]:
    """Offsets of consecutive payload pages of at most ``_SOURCE_ID_LIST_LIMIT``.

    An empty list still yields one offset so a batch that names no source ids
    (or affects no records) records the event once instead of losing it.
    """
    if total <= 0:
        return [0]
    return list(range(0, total, _SOURCE_ID_LIST_LIMIT))


def payload_digest(payload: Mapping[str, Any]) -> bytes:
    """Canonical SHA-256 digest of one bounded audit payload."""
    return hashlib.sha256(canonical_json_bytes(payload)).digest()


def _require_session_secret() -> bytes:
    from mnemos.core.config import get_settings

    secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
    if not secret:
        raise RuntimeError("compiled-record audit signing requires a configured session secret")
    return secret


def _record_chain_op(event: CompiledRecordMutationEvent) -> AuditOp:
    """Map one record-mutation event onto the shipped chain ``op``.

    First creation (``prior_revision is None``) rides ``'create'``, a
    replacement rides ``'update'``, and a delete (``revision is None`` —
    no post-state revision) rides ``'delete'``.
    """
    if event.revision is None:
        return "delete"
    return "create" if event.prior_revision is None else "update"


def _prev_head(latest: Any) -> tuple[Any, Any]:
    """Link to the previous row the way every other chain writer does.

    The link is the hash of the previous entry and its signature (not its
    payload hash), and the previous entry must verify before it is extended.
    """
    from mnemos.audit.route_helper import _audit_prev_head

    return _audit_prev_head(latest)


@asynccontextmanager
async def _audit_write(tx: Transaction, *, required: bool, event: str):
    """Isolate optional audit failures from the surrounding transaction."""
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    if required:
        yield
        return
    dialect = transaction_dialect(tx)
    ops = _Ops(tx, dialect)
    await ops.execute("SAVEPOINT pinakes_audit" + (" ON ROLLBACK RETAIN CURSORS" if dialect == "db2" else ""))
    try:
        yield
    except Exception:
        await ops.execute("ROLLBACK TO pinakes_audit" if dialect == "oracle" else "ROLLBACK TO SAVEPOINT pinakes_audit")
        logger.exception("[AUDIT] best-effort PINAKES append failed event=%s", event)
    finally:
        if dialect != "oracle":
            await ops.execute("RELEASE SAVEPOINT pinakes_audit")


async def _lock_source_chains(tx, keys: Sequence[str]) -> None:
    """Hold each source chain until commit, so one writer at a time extends it.

    A record's own chain is already serialized by its row lock. A source chain
    is shared by every record citing the source, so two transactions that stamp
    different records would otherwise read the same head. MySQL and MariaDB
    lock the head in ``get_latest_audit_entry``; SQLite has a single writer.
    """
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    ops = _Ops(tx, transaction_dialect(tx))
    if ops.dialect == "postgres":
        # Sorted so two batches sharing sources take the locks in one order.
        for key in sorted(set(keys)):
            digest = memory_id_audit_key(key)
            await ops.execute("SELECT pg_advisory_xact_lock(?)", int.from_bytes(digest[:8], "big", signed=True))
    elif ops.dialect in {"oracle", "db2"}:
        # No transaction-scoped advisory lock; only PINAKES writes this table.
        await ops.execute("LOCK TABLE pinakes_audit_payloads IN EXCLUSIVE MODE")


async def lock_source_chain_heads_before_reads(tx, keys: Sequence[str]) -> None:
    """Take the MySQL-family source chain locks before the transaction reads.

    MariaDB refuses a locking read of a row committed after the transaction's
    first plain read (error 1020), so a writer that read first and then waited
    for another writer's chain head would be refused instead of extending the
    chain after it. Taken as the first statement, the same lock waits and then
    sees the committed head. A transaction that has already read keeps the
    engine's refusal. The other engines lock in ``_lock_source_chains``.
    """
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    ops = _Ops(tx, transaction_dialect(tx))
    if ops.dialect != "mysql":
        return
    # Sorted so two batches sharing sources take the locks in one order.
    head = "SELECT entry_id FROM memory_audit_chain WHERE memory_id = ? ORDER BY signed_at DESC, entry_id DESC LIMIT 1 FOR UPDATE"
    for digest in sorted({memory_id_audit_key(key) for key in keys}):
        await ops.fetchall(head, digest)


async def _append(tx, repo, *, key: str, op: AuditOp, payload: Mapping[str, Any]) -> None:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    audit_key = memory_id_audit_key(key)
    prev_id, prev_hash = _prev_head(await repo.get_latest_audit_entry(tx, audit_key))
    entry, signature = build_entry(
        op=op,
        memory_id=audit_key,
        prev_entry_id=prev_id,
        prev_entry_hash=prev_hash,
        payload_hash=payload_digest(payload),
        writer_id=COMPILED_AUDIT_WRITER_ID,
        session_secret=_require_session_secret(),
        signed_at=datetime.now(timezone.utc),
    )
    await repo.insert_audit_entry(
        tx,
        entry_id=entry.entry_id,
        memory_id=entry.memory_id,
        prev_entry_id=entry.prev_entry_id,
        prev_entry_hash=entry.prev_entry_hash,
        op=entry.op,
        payload_hash=entry.payload_hash,
        writer_id=entry.writer_id,
        writer_pubkey=entry.writer_pubkey,
        signature=signature,
        signed_at=entry.signed_at,
    )
    await _Ops(tx, transaction_dialect(tx)).execute(
        "INSERT INTO pinakes_audit_payloads (entry_id, payload) VALUES (?, ?)",
        entry.entry_id.hex(),
        canonical_json_bytes(payload).decode("utf-8"),
    )


class CompiledAuditMixin:
    """Shared event writes for the compiled-record SQL adapters."""

    _audit_chain = None

    async def fetch_audit_payload(self, tx, entry_id: str) -> str | None:
        """The stored payload text of one history entry (hex entry id), if any."""
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        row = await _Ops(tx, transaction_dialect(tx)).fetchone(
            "SELECT payload FROM pinakes_audit_payloads WHERE entry_id = ?", str(entry_id)
        )
        if row is None:
            return None
        value = next(iter(row.values())) if hasattr(row, "values") else row[0]
        if hasattr(value, "read"):  # a LOB handle
            value = value.read()
        return (
            value.decode("utf-8") if isinstance(value, (bytes, bytearray)) else (None if value is None else str(value))
        )

    @staticmethod
    def _audit_enabled() -> bool:
        from mnemos.core.config import pinakes_compiled_audit_enabled

        return pinakes_compiled_audit_enabled()

    async def _append_mutation_audit(
        self,
        tx,
        *,
        namespace,
        slug,
        sources,
        content_hash,
        compiler_version,
        new_revision,
        prior_revision,
        audit,
        prior_content_hash=None,
        stale=False,
        state=None,
    ) -> None:
        from mnemos.core.config import audit_chain_required_flag

        if not self._audit_enabled():
            return
        context = audit or {}
        reason = context.get("reason") or ("deleted" if new_revision is None else "compiled")
        event = CompiledRecordMutationEvent(
            event="pinakes.record.refresh" if stale and reason == "compiled" else COMPILED_AUDIT_EVENT_RECORD_MUTATION,
            decision="completed",
            operation_id=context.get("operation_id") or uuid4().hex,
            task_id=context.get("task_id") or "pinakes-compile",
            namespace=namespace,
            slug=slug,
            revision=new_revision,
            prior_revision=prior_revision,
            prior_content_hash=prior_content_hash,
            reason=reason,
            source_ids=[str(source["source_memory_id"]) for source in sources],
            source_hashes=[(str(source["source_memory_id"]), source.get("content_hash")) for source in sources],
            merged_from=context.get("merged_from", ()),
            content_hash=content_hash if new_revision is not None else None,
            compiler_version=compiler_version,
            state=state if new_revision is not None else None,
            provenance_digest=provenance_digest(sources) if new_revision is not None else None,
        )
        async with _audit_write(tx, required=audit_chain_required_flag(), event=event.event):
            await _append(
                tx,
                self._audit_chain,
                key=record_chain_key(namespace, slug),
                op=_record_chain_op(event),
                payload=compiled_record_payload(event),
            )

    async def _append_source_impact_audit(
        self,
        tx,
        *,
        source_memory_ids,
        reason,
        operation_id,
        task_id,
        record_count,
        source_change=None,
        record_key=None,
        newly_stale=None,
    ) -> None:
        from mnemos.core.config import audit_chain_required_flag

        if not self._audit_enabled():
            return
        prior, current = source_change or ((None, None), (None, None))
        if newly_stale is not None:
            # The caller stamped these records in the same transaction; a
            # record that was already stale before the stamp is not an
            # affected record of this change.
            affected = set(newly_stale)
        elif record_count == 0:
            # Nothing was stamped, so every record named by the reverse index
            # was already stale; the event records the source change itself.
            affected = set()
        else:
            affected = set()
            if record_key is not None:
                affected.add(record_key)
            else:
                for source_id in dict.fromkeys(source_memory_ids):
                    for row in await self.records_for_source(tx, source_memory_id=source_id):
                        affected.add((row["namespace"], row["slug"]))
        ordered_sources = validate_source_ids(source_memory_ids, field="source_ids")
        ordered_affected = sorted(affected)
        event = SourceImpactEvent(
            event=COMPILED_AUDIT_EVENT_SOURCE_STALE,
            decision="completed",
            operation_id=operation_id or uuid4().hex,
            task_id=task_id,
            source_ids=ordered_sources,
            reason=reason,
            record_count=record_count,
            prior_version=prior[0],
            prior_content_hash=prior[1],
            version=current[0],
            content_hash=current[1],
            affected_count=len(ordered_affected),
            affected_records=ordered_affected,
        )
        # The lists are bounded per payload, so a batch wider than the bound
        # is recorded as consecutive pages: every id lands in exactly one
        # event and each page names its offset, so a reader can tell a
        # truncated page from the last one. The counts on every page are the
        # real totals, not the page size.
        async with _audit_write(tx, required=audit_chain_required_flag(), event=event.event):
            await _lock_source_chains(tx, [f"pinakes/source/{source_id}" for source_id in ordered_sources])
            for source_offset in _page_offsets(len(ordered_sources)):
                for record_offset in _page_offsets(len(ordered_affected)):
                    payload = source_impact_payload(event, source_offset=source_offset, record_offset=record_offset)
                    # One entry per source named on this page: each source's
                    # chain must carry every event that names it.
                    for source_id in payload["source_ids"]:
                        await _append(
                            tx,
                            self._audit_chain,
                            key=f"pinakes/source/{source_id}",
                            op=COMPILED_AUDIT_SOURCE_CHAIN_OP,
                            payload=payload,
                        )
