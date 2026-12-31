"""GDPR deletion-request workers.

Consumes ``deletion_requests.status='confirmed'`` rows, sweeps the
target user's rows, verifies that no live rows escaped the first pass,
and then marks the request ``soft_deleted`` inside one transaction.
If the transaction aborts, the request remains ``confirmed`` and the
next worker pass retries it.

The hard-delete phase consumes expired ``soft_deleted`` rows and
permanently removes rows already marked with ``deleted_at``. The
``deletion_requests`` row is never deleted; it is the audit breadcrumb
proving the wipe completed.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from dataclasses import dataclass
from typing import Any

from mnemos.db.deletion_log import log_target_memory_deletions
from mnemos.persistence.identity_lock import lock_all_identities_on_postgres
from mnemos.persistence.base import PersistenceBackend
from mnemos.persistence.deletion_ops import (
    bind_args,
    _HARD_DELETE_SQL,
    _LIVE_ROW_COUNT_SQL,  # noqa: F401  re-exported: tests read it off this module
    _OWNER_NAMESPACE_SOFT_DELETE_SQL,  # noqa: F401  re-exported: tests read it off this module
    restore_soft_deleted_target_pg,
    _SOFT_DELETE_SQL,  # noqa: F401  re-exported: tests read it off this module
    DEFAULT_VERIFY_ATTEMPTS,
    _parse_update_count,
    invalidate_deletion_scope_caches,
)

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 10
DEFAULT_CHECK_INTERVAL_SECONDS = 30.0
RESTORE_GRACE_DAYS = 30


@dataclass(frozen=True)
class DeletionRequestResult:
    request_id: str
    target_user_id: str
    target_namespace: str | None
    status: str
    row_counts: dict[str, int]
    soft_deleted_at: Any
    restore_by: Any
    hard_deleted_at: Any = None
    verification_attempts: int = 0
    remaining_counts: dict[str, int] | None = None


async def restore_soft_deleted_target(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    soft_deleted_at: Any,
    *,
    invalidate_cache: bool = True,
) -> dict[str, int]:
    # Restoring a sweep makes its identities live again. Serialize that
    # transition with imports and deletion records before taking row locks.
    await lock_all_identities_on_postgres(conn)
    counts = await restore_soft_deleted_target_pg(conn, target_user_id, target_namespace, soft_deleted_at)
    if invalidate_cache:
        await invalidate_deletion_scope_caches(target_user_id, target_namespace)
    return counts


async def hard_delete_target(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    *,
    requested_by: str = "deletion_request_worker",
    requested_at: Any = None,
    request_kind: str = "tombstone_collected",
    reason: str | None = None,
    source: list[str] | tuple[str, ...] | None = None,
    invalidate_cache: bool = True,
) -> dict[str, int]:
    from mnemos.workers.audit_sealer import audit_chain_enabled

    # Hold the same identities through audit, reference release and removal.
    await lock_all_identities_on_postgres(conn)
    if audit_chain_enabled():
        from mnemos.persistence.postgres import PostgresTransaction
        from mnemos.persistence.worker_lifecycle import _Ops, _audit_scope

        await _audit_scope(
            _Ops(PostgresTransaction(conn, None), "postgres"),
            target_user_id,
            target_namespace,
            "deleted_at IS NOT NULL",
            "delete",
            include_replicas=True,  # these statements carry no replica fence
        )
    counts: dict[str, int] = {}
    from mnemos.persistence.memory_references import release_swept_references_on_postgres

    # Before history is switched off: memories that stay keep theirs.
    await release_swept_references_on_postgres(conn, target_user_id, target_namespace)
    await conn.execute("SET LOCAL mnemos.suppress_version_snapshot = '1'")
    await log_target_memory_deletions(
        conn,
        target_user_id,
        target_namespace,
        requested_by=requested_by,
        requested_at=requested_at,
        request_kind=request_kind,
        reason=reason,
        source=source,
    )
    for label, _table, sql in _HARD_DELETE_SQL:
        result = await conn.execute(sql, *bind_args(sql, target_user_id, target_namespace))
        counts[label] = _parse_update_count(result)
    from mnemos.persistence.worker_lifecycle import _Ops, _hard_delete_identity_rows

    counts.update(await _hard_delete_identity_rows(_Ops(conn, "postgres"), target_user_id, target_namespace))
    if invalidate_cache:
        await invalidate_deletion_scope_caches(target_user_id, target_namespace)
    return counts


async def process_one_deletion_request(
    backend: PersistenceBackend,
) -> DeletionRequestResult | None:
    """Process one confirmed request through the lifecycle-worker ABC."""
    from mnemos.persistence.worker_lifecycle import process_one_deletion_request as process_backend

    payload = await process_backend(
        backend,
        verify_attempts=DEFAULT_VERIFY_ATTEMPTS,
        restore_days=RESTORE_GRACE_DAYS,
    )
    if payload is None:
        return None
    result = DeletionRequestResult(**payload)
    await invalidate_deletion_scope_caches(result.target_user_id, result.target_namespace)
    return result


async def process_one_hard_deletion_request(
    backend: PersistenceBackend,
) -> DeletionRequestResult | None:
    """Hard-delete one expired soft-deleted request through the lifecycle-worker ABC."""
    from mnemos.persistence.worker_lifecycle import (
        process_one_hard_deletion_request as process_backend,
    )

    payload = await process_backend(backend)
    if payload is None:
        return None
    result = DeletionRequestResult(**payload)
    await invalidate_deletion_scope_caches(result.target_user_id, result.target_namespace)
    return result


async def process_deletion_requests(
    backend: PersistenceBackend,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, int]:
    aggregate: Counter[str] = Counter()
    processed = 0
    for _ in range(batch_size):
        result = await process_one_deletion_request(backend)
        if result is None:
            break
        processed += 1
        aggregate.update(result.row_counts)
        if result.status == "soft_deleted":
            logger.info(
                "soft-deleted deletion_request=%s target_user_id=%s target_namespace=%s rows=%s "
                "restore_by=%s verify_attempts=%s",
                result.request_id,
                result.target_user_id,
                result.target_namespace,
                result.row_counts,
                result.restore_by,
                result.verification_attempts,
            )
        else:
            logger.error(
                "deletion_request=%s left in sweep_verifying after %s verify attempts; remaining live rows=%s",
                result.request_id,
                result.verification_attempts,
                result.remaining_counts,
            )
    if processed:
        aggregate["requests"] = processed
    return dict(aggregate)


async def process_hard_deletion_requests(
    backend: PersistenceBackend,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, int]:
    aggregate: Counter[str] = Counter()
    processed = 0
    for _ in range(batch_size):
        result = await process_one_hard_deletion_request(backend)
        if result is None:
            break
        processed += 1
        aggregate.update(result.row_counts)
        logger.info(
            "hard-deleted deletion_request=%s target_user_id=%s target_namespace=%s rows=%s hard_deleted_at=%s",
            result.request_id,
            result.target_user_id,
            result.target_namespace,
            result.row_counts,
            result.hard_deleted_at,
        )
    if processed:
        aggregate["requests"] = processed
    return dict(aggregate)


async def deletion_request_worker_loop(
    backend: PersistenceBackend,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    check_interval_seconds: float = DEFAULT_CHECK_INTERVAL_SECONDS,
    phase: str = "soft_delete",
    on_started: Any = None,
    on_success: Any = None,
    on_error: Any = None,
) -> None:
    """Perpetual lifecycle worker loop."""
    if phase not in {"soft_delete", "hard_delete"}:
        raise ValueError("phase must be 'soft_delete' or 'hard_delete'")
    process_batch = process_hard_deletion_requests if phase == "hard_delete" else process_deletion_requests
    if on_started is not None:
        on_started()
    while True:
        try:
            counts = await process_batch(backend, batch_size=batch_size)
            if on_success is not None:
                on_success()
            if counts:
                logger.info("deletion request worker phase=%s batch: %s", phase, counts)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if on_error is not None:
                on_error(exc)
            logger.exception("deletion request worker phase=%s batch failed", phase)
        await asyncio.sleep(check_interval_seconds)


async def main(*, phase: str = "soft_delete") -> None:
    """Run against the configured backend, including PostgreSQL's timeout-wrapped pool."""
    from mnemos.core.lifecycle import build_configured_persistence_backend

    _backend_type, backend = await build_configured_persistence_backend()
    try:
        await deletion_request_worker_loop(backend, phase=phase)
    finally:
        await backend.close()


def _parse_cli_args() -> Any:
    import argparse

    parser = argparse.ArgumentParser(description="Run the GDPR deletion-request worker.")
    parser.add_argument(
        "--phase",
        choices=("soft_delete", "hard_delete"),
        default="soft_delete",
        help="Deletion-request worker phase to run.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_cli_args()
    asyncio.run(main(phase=args.phase))
