"""PERSEPHONE cold-set archival and restore operations."""

from __future__ import annotations

import json
import logging
from typing import Any


# The archive record format lives in the persistence layer: both layers need
# it and persistence may not import domain (import-linter contract
# "persistence has no upward deps"). Re-exported so existing callers of
# this module keep working.
from mnemos.core.secret_detection import with_vault_designation  # noqa: E402
from mnemos.persistence.archive_format import (  # noqa: E402,F401
    ARCHIVE_CONTENT_PREFIX,
    ARCHIVE_SCHEMA_VERSION,
    DEFAULT_ARCHIVED_BY,
    _archive_payload,
    _compress_payload,
    _decompress_payload,
    _coerce_json_value,
    _json_default,
    _row_get,
)

logger = logging.getLogger(__name__)


_ARCHIVE_SELECT_SQL = """
SELECT id, content, category, subcategory, metadata, quality_rating,
       verbatim_content, owner_id, group_id, namespace, permission_mode,
       source_model, source_provider, source_session, source_agent,
       source_memories, provenance, morpheus_run_id, consolidated_into,
       triples_extracted_at, recall_count, last_recalled_at,
       created, updated, archived_at, embedding
  FROM memories
 WHERE id = $1
   AND deleted_at IS NULL
 FOR UPDATE
"""

_ELIGIBLE_SQL_TEMPLATE = """
SELECT id
  FROM memories
 WHERE deleted_at IS NULL
   AND archived_at IS NULL
   AND consolidated_into IS NULL
   {fence}
   AND (last_recalled_at IS NULL OR last_recalled_at < NOW() - ($2::int * INTERVAL '1 day'))
   AND created < NOW() - ($2::int * INTERVAL '1 day')
   AND namespace = $1
 ORDER BY created ASC
 LIMIT $3
 FOR UPDATE SKIP LOCKED
"""


def eligible_sql() -> str:
    """The cold-set SELECT with the local-sweep replica fence applied.

    PERSEPHONE is a local heuristic, and an archive marker replaces the body:
    archiving a replica destroys the only copy the receiver will ever get, since
    the source's replay is fenced by its sequence. The backend-neutral sweep
    already carries this fence (``worker_lifecycle._replica_fence``); this is the
    asyncpg path, which the admin lifecycle sweep reuses. Empty when
    ``MNEMOS_FEDERATION_REPLICA_FENCE`` is off, exactly like the others.
    """
    from mnemos.core.eligibility import local_sweep_predicate

    fence = local_sweep_predicate("")
    return _ELIGIBLE_SQL_TEMPLATE.format(fence=f"AND {fence}" if fence else "")


async def is_archived(conn: Any, memory_id: str) -> bool:
    """Return True when the live memory row is an archive stub."""
    archived_at = await conn.fetchval(
        "SELECT archived_at FROM memories WHERE id = $1 AND deleted_at IS NULL",
        memory_id,
    )
    return archived_at is not None


async def _audit_mutation(conn, memory_id, op, snapshot, writer_id):
    from mnemos.workers.audit_sealer import audit_chain_enabled

    if not audit_chain_enabled():
        return
    from mnemos.persistence.postgres import PostgresTransaction
    from mnemos.audit.route_helper import write_transaction_audit

    # The surrounding runner transaction owns commit/rollback; this adapter
    # exposes only its connection to the audit repository.
    tx = PostgresTransaction(conn, None)
    await write_transaction_audit(tx, op=op, memory_id_str=memory_id, snapshot=snapshot, writer_id=writer_id)


async def archive_memory(conn: Any, memory_id: str, archived_by: str | None = None) -> None:
    """Move one live memory into compressed archival storage.

    The live row remains in ``memories`` as ``content='ARCHIVED:<id>'`` with
    ``archived_at`` set. The content update intentionally fires the existing
    version/federation trigger path.
    """
    archived_by = archived_by or DEFAULT_ARCHIVED_BY
    async with conn.transaction():
        row = await conn.fetchrow(_ARCHIVE_SELECT_SQL, memory_id)
        if row is None:
            raise ValueError(f"memory {memory_id!r} not found")
        if _row_get(row, "archived_at") is not None:
            return

        payload = _archive_payload(row)
        compressed, original_size = _compress_payload(payload)

        await conn.execute(
            """
            INSERT INTO memory_archive (
                id, archived_by, compressed_content, compression_algo,
                original_size_bytes, compressed_size_bytes, schema_version
            ) VALUES ($1, $2, $3, 'zstd', $4, $5, $6)
            """,
            memory_id,
            archived_by,
            compressed,
            original_size,
            len(compressed),
            ARCHIVE_SCHEMA_VERSION,
        )
        await conn.execute(
            "SELECT set_config('mnemos.current_user_id', $1, true)",
            archived_by,
        )
        result = await conn.execute(
            """
            UPDATE memories
               SET content = $2,
                   verbatim_content = NULL,
                   archived_at = NOW(),
                   updated = NOW()
             WHERE id = $1
               AND archived_at IS NULL
               AND deleted_at IS NULL
            """,
            memory_id,
            f"{ARCHIVE_CONTENT_PREFIX}{memory_id}",
        )
        if result == "UPDATE 0":
            raise RuntimeError(f"memory {memory_id!r} was not archived")
        await _audit_mutation(conn, memory_id, "archive", row, archived_by)


async def restore_memory(
    conn: Any,
    memory_id: str,
    restored_by: str | None = None,
    *,
    expected_owner_id: str | None = None,
    expected_namespace: str | None = None,
) -> None:
    """Restore an archived memory's live content from ``memory_archive``."""
    from mnemos.persistence.postgres import PostgresMemoryRepository, PostgresTransaction

    restored_by = restored_by or "system:persephone-restore"
    async with conn.transaction():
        row = await conn.fetchrow(
            """
            SELECT m.id, m.archived_at, m.namespace, m.metadata, a.compressed_content, a.compression_algo
              FROM memories m
              JOIN memory_archive a ON a.id = m.id
             WHERE m.id = $1
               AND m.deleted_at IS NULL
             FOR UPDATE OF m, a
            """,
            memory_id,
        )
        if row is None or _row_get(row, "archived_at") is None:
            raise ValueError(f"memory {memory_id!r} is not archived")
        if _row_get(row, "compression_algo") != "zstd":
            raise ValueError("unsupported memory archive compression_algo")

        payload = _decompress_payload(_row_get(row, "compressed_content"))
        memory = payload["memory"]
        metadata = with_vault_designation(memory.get("metadata") or {}, _row_get(row, "namespace"), row, memory)

        await conn.execute(
            "SELECT set_config('mnemos.current_user_id', $1, true)",
            restored_by,
        )
        await PostgresMemoryRepository().forget_foreign_vectors(
            PostgresTransaction(conn, None),
            [memory_id],
            restored={memory_id: {"content": memory["content"], "metadata": metadata}},
        )
        args = [
            memory_id,
            memory["content"],
            memory.get("verbatim_content"),
            json.dumps(metadata, sort_keys=True, separators=(",", ":")),
        ]
        predicates = [
            "id = $1",
            "archived_at IS NOT NULL",
            "deleted_at IS NULL",
        ]
        if expected_owner_id is not None:
            args.append(expected_owner_id)
            predicates.append(f"owner_id = ${len(args)}")
        if expected_namespace is not None:
            args.append(expected_namespace)
            predicates.append(f"namespace = ${len(args)}")
        result = await conn.execute(
            f"""
            UPDATE memories
               SET content = $2,
                   verbatim_content = $3,
                   metadata = $4::jsonb,
                   archived_at = NULL,
                   updated = NOW()
             WHERE {" AND ".join(predicates)}
            """,
            *args,
        )
        if result == "UPDATE 0":
            raise RuntimeError(f"memory {memory_id!r} was not restored")
        await conn.execute("DELETE FROM memory_archive WHERE id = $1", memory_id)
        from mnemos.workers.audit_sealer import audit_chain_enabled

        if audit_chain_enabled():
            restored = await conn.fetchrow("SELECT * FROM memories WHERE id = $1", memory_id)
            await _audit_mutation(conn, memory_id, "update", restored, restored_by)


async def sweep_for_archival(
    pool: Any,
    namespace: str,
    archive_after_days: int,
    batch_size: int,
) -> int:
    """Archive up to ``batch_size`` cold memories in one namespace."""
    if hasattr(pool, "transactional") and not hasattr(pool, "acquire"):
        from mnemos.persistence.worker_lifecycle import sweep_for_archival as sweep_backend

        return await sweep_backend(
            pool,
            namespace=namespace,
            archive_after_days=archive_after_days,
            batch_size=batch_size,
        )
    if archive_after_days < 1:
        raise ValueError("archive_after_days must be >= 1")
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    archived = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                eligible_sql(),
                namespace,
                int(archive_after_days),
                int(batch_size),
            )
            for row in rows:
                await archive_memory(conn, row["id"], DEFAULT_ARCHIVED_BY)
                archived += 1
    if archived:
        logger.info(
            "persephone archived %d memory row(s) namespace=%s after_days=%d",
            archived,
            namespace,
            archive_after_days,
        )
    return archived
