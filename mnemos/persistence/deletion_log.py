"""Helpers for GDPR deletion-log audit rows."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

#: Stored in ``deletion_log.content_hash`` (the column is NOT NULL on every
#: backend): no digest of erased content is kept.
CONTENT_NOT_RECORDED = "not-recorded"

#: Actor recorded for a permanent deletion issued by an internal caller that
#: supplied no requester. Every permanent deletion leaves a record.
DIRECT_DELETION_SYSTEM_ACTOR = "system:direct-delete"


def naive_utc_timestamp(value: Any) -> datetime:
    """Normalize an export window or cursor timestamp to a naive UTC datetime.

    Used by backends whose ``deletion_log`` time columns hold a UTC wall
    clock without an offset. An aware value is converted to UTC first; a
    naive value is taken as UTC already.
    """
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return parsed
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


def _aware_utc(value: Any) -> datetime:
    """Parse a timestamp into an aware UTC datetime; naive input is UTC."""
    return naive_utc_timestamp(value).replace(tzinfo=timezone.utc)


VALID_REQUEST_KINDS = {"gdpr_wipe", "admin_purge", "tombstone_collected"}


def _validate_request_kind(request_kind: str) -> str:
    if request_kind not in VALID_REQUEST_KINDS:
        raise ValueError(f"invalid deletion_log request_kind: {request_kind!r}")
    return request_kind


def _source_array(source: list[str] | tuple[str, ...] | None) -> list[str] | None:
    if source is None:
        return None
    return [str(item) for item in source]


# #184: removed `log_deleted_memory_row` (single-row variant) —
# defined but never called. The live deletion-log writers are
# `log_target_memory_deletions` (set-scope, used by the deletion
# request worker) and `log_morpheus_run_memory_deletions` (set-
# scope by morpheus run id). If a single-row writer is ever needed,
# wrap one of those with a 1-row argument list rather than
# resurrecting this dead variant.


async def log_target_memory_deletions(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    *,
    requested_by: str,
    requested_at: Any = None,
    request_kind: str = "tombstone_collected",
    reason: str | None = None,
    source: list[str] | tuple[str, ...] | None = None,
) -> None:
    """Audit all soft-deleted memories in an owner/namespace wipe scope."""
    await conn.execute(
        """
        INSERT INTO deletion_log (
            memory_id, content_hash, owner_id, namespace,
            requested_by, requested_at, request_kind, reason, source
        )
        SELECT
            id,
            'not-recorded',
            owner_id,
            namespace,
            $3,
            COALESCE($4::timestamptz, NOW()),
            $5,
            $6,
            $7::text[]
          FROM memories
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
        target_user_id,
        target_namespace,
        requested_by,
        requested_at,
        _validate_request_kind(request_kind),
        reason,
        _source_array(source),
    )


async def log_morpheus_run_memory_deletions(
    conn: Any,
    run_id: str,
    *,
    requested_by: str,
    requested_at: Any = None,
    request_kind: str = "admin_purge",
    reason: str | None = None,
    source: list[str] | tuple[str, ...] | None = None,
) -> None:
    """Audit run-created MORPHEUS memories before rollback deletes them."""
    await conn.execute(
        """
        INSERT INTO deletion_log (
            memory_id, content_hash, owner_id, namespace,
            requested_by, requested_at, request_kind, reason, source
        )
        SELECT
            id,
            'not-recorded',
            owner_id,
            namespace,
            $2,
            COALESCE($3::timestamptz, NOW()),
            $4,
            $5,
            $6::text[]
          FROM memories
         WHERE morpheus_run_id = $1::uuid
           AND provenance = 'morpheus_local'
           AND deleted_at IS NULL
        """,
        run_id,
        requested_by,
        requested_at,
        _validate_request_kind(request_kind),
        reason,
        _source_array(source),
    )


async def fetch_deletion_log(
    conn: Any,
    *,
    from_ts: Any,
    to_ts: Any,
    owner_id: str | None,
    page: int,
    page_size: int,
) -> tuple[list[Any], int]:
    clauses = ["requested_at >= $1", "requested_at <= $2"]
    args: list[Any] = [from_ts, to_ts]
    if owner_id:
        args.append(owner_id)
        clauses.append(f"owner_id = ${len(args)}")

    where = " AND ".join(clauses)
    total = int(
        await conn.fetchval(
            f"SELECT COUNT(*) FROM deletion_log WHERE {where}",
            *args,
        )
        or 0
    )
    limit_param = len(args) + 1
    offset_param = len(args) + 2
    rows = await conn.fetch(
        f"""
        SELECT *
          FROM deletion_log
         WHERE {where}
         ORDER BY requested_at DESC, executed_at DESC, id DESC
         LIMIT ${limit_param} OFFSET ${offset_param}
        """,
        *args,
        page_size,
        (page - 1) * page_size,
    )
    return list(rows), total


async def record_direct_deletion(
    tx: Any,
    row: Any,
    *,
    requested_by: str | None,
    requested_at: Any = None,
    request_kind: str = "admin_purge",
    reason: str | None = None,
    source: list[str] | tuple[str, ...] | None = None,
    executed_at: Any = None,
) -> None:
    """Record one directly deleted memory, on any backend, in ``tx``.

    A caller without a requester is recorded as
    :data:`DIRECT_DELETION_SYSTEM_ACTOR`. ``executed_at`` defaults to now; a
    restore passes the time the deletion originally took effect.
    """
    requested_by = requested_by or DIRECT_DELETION_SYSTEM_ACTOR
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    dialect = transaction_dialect(tx)
    if dialect == "db2":
        from mnemos.persistence.db2 import require_deletion_log_times

        await require_deletion_log_times(tx)
    ops = _Ops(tx, dialect)
    values_by_column = dict(row) if hasattr(row, "keys") else {}
    now = _aware_utc(executed_at) if executed_at is not None else datetime.now(timezone.utc)
    requested = _aware_utc(requested_at) if requested_at is not None else now
    if dialect == "sqlite":
        now = now.isoformat()
        requested = requested.isoformat()
    elif dialect != "postgres":
        # DATETIME / DATE / TIMESTAMP columns without an offset hold a UTC
        # wall clock.
        now = now.replace(tzinfo=None)
        requested = requested.replace(tzinfo=None)
    source_list = [str(item) for item in source or ()]
    columns = [
        "memory_id",
        "content_hash",
        "owner_id",
        "namespace",
        "requested_by",
        "requested_at",
        "executed_at",
        "request_kind",
        "reason",
        "source",
    ]
    values: list[Any] = [
        str(values_by_column["id"]),
        CONTENT_NOT_RECORDED,
        values_by_column.get("owner_id"),
        values_by_column.get("namespace"),
        requested_by,
        requested,
        now,
        _validate_request_kind(request_kind),
        reason,
        source_list if dialect == "postgres" else json.dumps(source_list),
    ]
    if dialect in {"oracle", "db2"}:
        columns.append("status")
        values.append("completed")
    else:
        columns.insert(0, "id")
        values.insert(0, uuid.uuid4() if dialect == "postgres" else uuid.uuid4().hex)
    marks = ", ".join("?" for _ in values)
    await ops.execute(f"INSERT INTO deletion_log ({', '.join(columns)}) VALUES ({marks})", *values)
