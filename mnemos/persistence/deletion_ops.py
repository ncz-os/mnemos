"""Deletion primitives shared by the deletion worker and persistence.

These are the low-level operations a deletion sweep performs against a
connection: soft-deleting a target scope, counting rows that are still live,
and invalidating the caches that scope touches.

They live in the persistence layer because both layers need them and
``mnemos.persistence`` is forbidden from importing ``mnemos.workers``
(import-linter contract "persistence has no upward deps"). Previously
``persistence.worker_lifecycle`` reached up into
``workers.deletion_request_worker`` for exactly these, which also pulled
``mnemos.db`` in transitively and broke a second contract.

Operating on a connection is a persistence concern, so this is their correct
home; the worker imports them from here.
"""

from __future__ import annotations

import re
import logging
from typing import Any

logger = logging.getLogger(__name__)

#: Retries a verification sweep makes before declaring a scope un-drainable.
DEFAULT_VERIFY_ATTEMPTS = 5


_OWNER_NAMESPACE_SOFT_DELETE_SQL: tuple[tuple[str, str, str], ...] = (
    (
        "memories",
        "memories",
        """
        UPDATE memories
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "memory_versions",
        "memory_versions",
        """
        UPDATE memory_versions
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "kg_triples",
        "kg_triples",
        """
        UPDATE kg_triples
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "journal",
        "journal",
        """
        UPDATE journal
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "entities",
        "entities",
        """
        UPDATE entities
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "state",
        "state",
        """
        UPDATE state
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "graeae_consultations",
        "graeae_consultations",
        """
        UPDATE graeae_consultations
           SET deleted_at = NOW()
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
)

_SOFT_DELETE_SQL: tuple[tuple[str, str, str], ...] = (
    (
        "memory_branches",
        "memory_branches",
        """
        WITH target_memories AS (
            SELECT id
              FROM memories
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        UPDATE memory_branches mb
           SET deleted_at = NOW()
          FROM target_memories tm
         WHERE mb.memory_id = tm.id
           AND mb.deleted_at IS NULL
        """,
    ),
    (
        "session_messages",
        "session_messages",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        UPDATE session_messages sm
           SET deleted_at = NOW()
          FROM target_sessions ts
         WHERE sm.session_id = ts.id
           AND sm.deleted_at IS NULL
        """,
    ),
    (
        "session_memory_injections",
        "session_memory_injections",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        UPDATE session_memory_injections smi
           SET deleted_at = NOW()
          FROM target_sessions ts
         WHERE smi.session_id = ts.id
           AND smi.deleted_at IS NULL
        """,
    ),
    (
        "sessions",
        "sessions",
        """
        UPDATE sessions
           SET deleted_at = NOW()
         WHERE user_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "graeae_audit_log",
        "graeae_audit_log",
        """
        WITH target_consultations AS (
            SELECT id
              FROM graeae_consultations
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        UPDATE graeae_audit_log al
           SET deleted_at = NOW()
          FROM target_consultations tc
         WHERE al.consultation_id = tc.id
           AND al.deleted_at IS NULL
        """,
    ),
)

_LIVE_ROW_COUNT_SQL: tuple[tuple[str, str], ...] = (
    (
        "memories",
        """
        SELECT COUNT(*)
          FROM memories
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "memory_versions",
        """
        SELECT COUNT(*)
          FROM memory_versions
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "kg_triples",
        """
        SELECT COUNT(*)
          FROM kg_triples
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "journal",
        """
        SELECT COUNT(*)
          FROM journal
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "entities",
        """
        SELECT COUNT(*)
          FROM entities
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "state",
        """
        SELECT COUNT(*)
          FROM state
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "graeae_consultations",
        """
        SELECT COUNT(*)
          FROM graeae_consultations
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "memory_branches",
        """
        WITH target_memories AS (
            SELECT id
              FROM memories
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        SELECT COUNT(*)
          FROM memory_branches mb
          JOIN target_memories tm ON tm.id = mb.memory_id
         WHERE mb.deleted_at IS NULL
        """,
    ),
    (
        "session_messages",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        SELECT COUNT(*)
          FROM session_messages sm
          JOIN target_sessions ts ON ts.id = sm.session_id
         WHERE sm.deleted_at IS NULL
        """,
    ),
    (
        "session_memory_injections",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        SELECT COUNT(*)
          FROM session_memory_injections smi
          JOIN target_sessions ts ON ts.id = smi.session_id
         WHERE smi.deleted_at IS NULL
        """,
    ),
    (
        "sessions",
        """
        SELECT COUNT(*)
          FROM sessions
         WHERE user_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NULL
        """,
    ),
    (
        "graeae_audit_log",
        """
        WITH target_consultations AS (
            SELECT id
              FROM graeae_consultations
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        SELECT COUNT(*)
          FROM graeae_audit_log al
          JOIN target_consultations tc ON tc.id = al.consultation_id
         WHERE al.deleted_at IS NULL
        """,
    ),
    # Identity / credential tables -- must also verify zero live rows before
    # marking a request hard_deleted, otherwise an all-namespace request could
    # leave raw OAuth claims / active sessions / unrevoked API keys behind
    # (audit trail for incomplete erasure).
    (
        "api_keys",
        """
        SELECT COUNT(*)
          FROM api_keys
         WHERE user_id = $1
           AND NOT revoked
        """,
    ),
    (
        "oauth_sessions",
        """
        SELECT COUNT(*)
          FROM oauth_sessions
         WHERE user_id = $1
        """,
    ),
    (
        "oauth_identities",
        """
        SELECT COUNT(*)
          FROM oauth_identities
         WHERE user_id = $1
        """,
    ),
    (
        "user_groups",
        """
        SELECT COUNT(*)
          FROM user_groups
         WHERE user_id = $1
        """,
    ),
    (
        "users",
        """
        SELECT COUNT(*)
          FROM users
         WHERE id = $1
           AND $2::text IS NULL
        """,
    ),
)


def _parse_update_count(result: str) -> int:
    try:
        return int(result.rsplit(" ", 1)[-1])
    except (AttributeError, ValueError):
        return 0


async def invalidate_deletion_scope_caches(
    target_user_id: str,
    target_namespace: str | None,
) -> None:
    """Evict cached stat responses that may include this target.

    Only the ``/stats`` entries are dropped: there is no cached search
    response to evict (``_lc._cache`` is hard-wired to ``None`` and the
    search handler reads no cache).

    The visibility epoch is STILL bumped so in-flight writers observe the
    narrowing of visibility (the MCP principal-context cache subscribes to
    it).
    """
    import mnemos.core.lifecycle as _lc

    if _lc._cache:
        try:
            await _lc._cache.delete("stats:global")
            await _lc._cache.delete("stats:global:v2")
        except Exception:
            logger.warning(
                "failed to invalidate deletion caches for target_user_id=%s target_namespace=%s",
                target_user_id,
                target_namespace,
                exc_info=True,
            )
    try:
        await _lc._vis_epoch_get_incr()  # bump; errors silently
    except Exception:
        pass


def _has_live_rows(counts: dict[str, int]) -> bool:
    return any(count > 0 for count in counts.values())


async def count_live_target_rows(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for label, sql in _LIVE_ROW_COUNT_SQL:
        counts[label] = int(await conn.fetchval(sql, target_user_id, target_namespace) or 0)
    return counts


async def soft_delete_target(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    *,
    invalidate_cache: bool = True,
) -> dict[str, int]:
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if audit_chain_enabled():
        from mnemos.persistence.postgres import PostgresTransaction
        from mnemos.persistence.worker_lifecycle import _Ops, _audit_scope

        await _audit_scope(
            _Ops(PostgresTransaction(conn, None), "postgres"),
            target_user_id,
            target_namespace,
            "deleted_at IS NULL",
            "delete",
        )
    counts: dict[str, int] = {}
    for label, _table, sql in (*_OWNER_NAMESPACE_SOFT_DELETE_SQL, *_SOFT_DELETE_SQL):
        result = await conn.execute(sql, *bind_args(sql, target_user_id, target_namespace))
        counts[label] = _parse_update_count(result)
    if invalidate_cache:
        await invalidate_deletion_scope_caches(target_user_id, target_namespace)
    return counts


# Hard-delete order is intentional for FK safety. Child tables go first
# (memory_versions, memory_branches, session_messages,
# session_memory_injections, graeae_audit_log), then parent tables
# (memories, sessions, graeae_consultations), then the remaining
# owner/namespace-scoped tables. The worker also SET LOCALs
# mnemos.suppress_version_snapshot before the DELETEs so the memory
# versioning trigger does not synthesize a fresh delete-version row
# during GDPR erasure.
_PLACEHOLDER_RE = re.compile(r"\$(\d+)")


def bind_args(sql: str, *values: Any) -> tuple[Any, ...]:
    """Return only the leading values this statement has placeholders for.

    The sweep statements share one argument list, but the identity-table
    statements reference only ``$1``. The driver rejects a call that passes
    more values than the statement declares, so trim to the highest
    placeholder the SQL text actually uses.
    """
    used = max((int(n) for n in _PLACEHOLDER_RE.findall(sql)), default=0)
    return tuple(values[:used])


_HARD_DELETE_SQL: tuple[tuple[str, str, str], ...] = (
    (
        "memory_versions",
        "memory_versions",
        """
        DELETE FROM memory_versions
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "memory_branches",
        "memory_branches",
        """
        WITH target_memories AS (
            SELECT id
              FROM memories
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        DELETE FROM memory_branches mb
         USING target_memories tm
         WHERE mb.memory_id = tm.id
           AND mb.deleted_at IS NOT NULL
        """,
    ),
    (
        "session_messages",
        "session_messages",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        DELETE FROM session_messages sm
         USING target_sessions ts
         WHERE sm.session_id = ts.id
           AND sm.deleted_at IS NOT NULL
        """,
    ),
    (
        "session_memory_injections",
        "session_memory_injections",
        """
        WITH target_sessions AS (
            SELECT id
              FROM sessions
             WHERE user_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        DELETE FROM session_memory_injections smi
         USING target_sessions ts
         WHERE smi.session_id = ts.id
           AND smi.deleted_at IS NOT NULL
        """,
    ),
    (
        "graeae_audit_log",
        "graeae_audit_log",
        """
        WITH target_consultations AS (
            SELECT id
              FROM graeae_consultations
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
        )
        DELETE FROM graeae_audit_log al
         USING target_consultations tc
         WHERE al.consultation_id = tc.id
           AND al.deleted_at IS NOT NULL
        """,
    ),
    (
        "memory_archive",
        "memory_archive",
        """
        WITH target_memories AS (
            SELECT id
              FROM memories
             WHERE owner_id = $1
               AND ($2::text IS NULL OR namespace = $2::text)
               AND deleted_at IS NOT NULL
        )
        DELETE FROM memory_archive ma
         USING target_memories tm
         WHERE ma.id = tm.id
        """,
    ),
    (
        "memories",
        "memories",
        """
        DELETE FROM memories
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "sessions",
        "sessions",
        """
        DELETE FROM sessions
         WHERE user_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "graeae_consultations",
        "graeae_consultations",
        """
        DELETE FROM graeae_consultations
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "kg_triples",
        "kg_triples",
        """
        DELETE FROM kg_triples
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "journal",
        "journal",
        """
        DELETE FROM journal
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "entities",
        "entities",
        """
        DELETE FROM entities
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    (
        "state",
        "state",
        """
        DELETE FROM state
         WHERE owner_id = $1
           AND ($2::text IS NULL OR namespace = $2::text)
           AND deleted_at IS NOT NULL
        """,
    ),
    # Identity / credential tables. These do NOT carry an ``owner_id`` /
    # ``namespace`` / ``deleted_at`` triple like the memory graph does, so the
    # WHERE clauses differ. The whole point of GDPR erasure is that subject-
    # owned identity data (email, raw OAuth claims, IP addresses, user
    # agents, active credentials) must not outlive the request -- leaving
    # these rows means a hard-deleted user could still authenticate, get
    # contacted by their old email, or have their raw claims recovered
    # later. api_keys is revoked AND deleted (so any in-flight auth check
    # that raced past this DELETE still sees ``revoked = TRUE``).
    (
        "api_keys",
        "api_keys",
        """
        UPDATE api_keys
           SET revoked = TRUE,
               last_used = NULL
         WHERE user_id = $1
        """,
    ),
    (
        "oauth_sessions",
        "oauth_sessions",
        """
        DELETE FROM oauth_sessions
         WHERE user_id = $1
        """,
    ),
    (
        "oauth_identities",
        "oauth_identities",
        """
        DELETE FROM oauth_identities
         WHERE user_id = $1
        """,
    ),
    (
        "user_groups",
        "user_groups",
        """
        DELETE FROM user_groups
         WHERE user_id = $1
        """,
    ),
    # The user row itself is only removed on an all-namespace deletion. For
    # a per-namespace deletion the same logical user may own data in other
    # namespaces, so removing the row would orphan those references and
    # break auth for the surviving namespaces.
    (
        "users",
        "users",
        """
        DELETE FROM users
         WHERE id = $1
           AND $2::text IS NULL
        """,
    ),
)


_RESTORE_OWNER_NAMESPACE_SQL: tuple[tuple[str, str, str], ...] = tuple(
    (
        label,
        table,
        sql.replace("SET deleted_at = NOW()", "SET deleted_at = NULL")
        .replace("AND deleted_at IS NULL", "AND deleted_at = $3::timestamptz")
        .replace("AND mb.deleted_at IS NULL", "AND mb.deleted_at = $3::timestamptz")
        .replace("AND sm.deleted_at IS NULL", "AND sm.deleted_at = $3::timestamptz")
        .replace("AND smi.deleted_at IS NULL", "AND smi.deleted_at = $3::timestamptz")
        .replace("AND al.deleted_at IS NULL", "AND al.deleted_at = $3::timestamptz"),
    )
    for label, table, sql in (*_OWNER_NAMESPACE_SOFT_DELETE_SQL, *_SOFT_DELETE_SQL)
)


async def restore_soft_deleted_target_pg(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    soft_deleted_at: Any,
) -> dict[str, int]:
    """Postgres-conn restore used by the admin lifecycle pg branch.

    Same statements as the deletion worker's restore path
    (``SET deleted_at = NULL`` scoped to the sweep timestamp); the audit
    sweep is handled by the caller through ``worker_lifecycle._audit_scope``.
    """
    counts: dict[str, int] = {}
    for label, _table, sql in _RESTORE_OWNER_NAMESPACE_SQL:
        result = await conn.execute(sql, *bind_args(sql, target_user_id, target_namespace, soft_deleted_at))
        counts[label] = _parse_update_count(result)
    return counts


async def hard_delete_target_pg(
    conn: Any,
    target_user_id: str,
    target_namespace: str | None,
    *,
    requested_by: str,
    requested_at: Any = None,
    request_kind: str = "tombstone_collected",
    reason: str | None = None,
    source: list[str] | tuple[str, ...] | None = None,
) -> dict[str, int]:
    """Postgres-conn hard delete used by the admin lifecycle pg branch.

    Same statement order as the deletion worker (child tables first for
    FK safety, ``SET LOCAL`` guard first so the versioning trigger does
    not synthesize rows during erasure). Cache invalidation stays with
    the caller.
    """
    from mnemos.persistence.deletion_log import log_target_memory_deletions

    counts: dict[str, int] = {}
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
    return counts
