"""Postgres persistence backend.

Legacy memory/DAG helpers live directly behind this backend-neutral
persistence interface.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import time

from mnemos.persistence.branch_log import _branch_advisory_lock_key
from mnemos.core import audit_chain
import inspect
import json
import logging
import math
import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, NamedTuple, Optional

import asyncpg

from mnemos.persistence import _epimone_path  # noqa: F401
from mnemos.persistence.branch_log import LOG_COLUMNS, checked_branch_heads
from mnemos.persistence.embedding_models import EmbeddingModelMixin
from mnemos.persistence.memory_references import (
    VAULT_DELETION_SOURCE,
    prepare_direct_removal,
    vault_designated_run_ids,
)
from mnemos.persistence.portability_rows import required_version_commit
from mnemos.persistence.portability_state import BranchPortabilityMixin, MemoryLineagePortabilityMixin
from mnemos.persistence.pinakes_source_impact import track_source_mutation
from mnemos.persistence.supersession import SupersessionMixin
from mnemos.persistence.agent_identity_sql import (
    IDENTITY_COLUMNS,
    IDENTITY_TABLE,
    AgentIdentityRepository,
    AgentIdentitySqlRepository,
    PostgresAgentIdentityOps,
)
from mnemos.persistence.source_intake_sql import (
    SOURCE_COLUMNS,
    PostgresSourceIntakeOps,
    SourceIntakeSqlRepository,
)
from mnemos.persistence.retrieval_weight_sql import (
    PostgresRetrievalWeightRepository,
    retrieval_weight_default_from,
)
from mnemos.persistence.base import (
    AgentIdentityConflict,
    RetrievalWeightRepository,
    SourceIntakeError,
    SourceIntakeRepository,
)
from epimone.pgversion import (  # noqa: E402
    PG19,
    repack_sql,
    server_version_num,
    supports as pg_supports,
    wait_for_lsn_sql,
)
from epimone.postgres_backend import borrow_connection  # noqa: E402

from mnemos.core.auth_context import UserContext
from mnemos.core.config import embed_http_model_override, hot_rs_enabled
from mnemos.core.native_accel import load_hot_rs, log_hot_rs_fallback
from mnemos.core.oauth import _mint_user_id
from mnemos.core.provider_registry import GRAEAE_REGISTRY_MAP
from mnemos.core.recommendation import choose_recommended_model
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_recall_text
from mnemos.core.visibility import (
    read_visibility_predicate as _core_read_visibility_predicate,
    version_visibility_predicate as _core_version_visibility_predicate,
)
from mnemos.core import eligibility as _eligibility
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
    ensure_postgres_lock_schema,
)
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import CompiledRecordRepository, ExportSnapshotRepository, PinakesReviewRepository
from mnemos.persistence.pinakes_records import CompiledRecordAdapter
from mnemos.persistence.schedule_store import (
    PostgresScheduleStoreRepository,
    ScheduleStoreRepository,
)
from mnemos.persistence.base import DeletionFenceRepository
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.mcp_oauth import MCPOAuthRepositoryMixin
from mnemos.persistence.vector_tuning import (
    PGVECTOR_ITERATIVE_SCAN_MIN_VERSION,
    hnsw_ef_search_for,
    pgvector_version_at_least,
)
from mnemos.persistence.base import (
    AUDIT_KEY_WIDTH,
    POSTGRES_CAPABILITY_DETAILS,
    audit_key_bytes,
    ReplicaConsistencyError,
    build_api_key_row,
    AclRepository,
    AuditChainRepository,
    BranchRepository,
    ClusterCandidateRow,
    CompressionQueueRepository,
    CompressionRepository,
    CompressionStatsRow,
    ConsultationAuditRepository,
    ConsultationsRepository,
    FederationRepository,
    CuratedRouting,
    FieldObservation,
    IsolationLevel,
    KGRepository,
    MemoryRepository,
    MemoryStatsRow,
    memory_id_audit_key,
    ModelFilter,
    ModelRecord,
    ModelRegistryHealth,
    ModelRegistryNotSupported,
    ModelRegistryRepository,
    PriceBand,
    SyncLogEntry,
    PRICE_BANDS,
    PRICING_MODELS,
    canonical_registry_number,
    model_registry_snapshot_digest,
    MorpheusConsolidationResult,
    MorpheusExtractBatch,
    MorpheusExtractCandidate,
    MorpheusExtractFailure,
    MorpheusRepository,
    MorpheusSynthesisCluster,
    MorpheusSynthesisMember,
    NatsDispatchLogRepository,
    OAuthRepository,
    SessionNotFound,
    SessionsRepository,
    ReplicaConsistencyRepository,
    StateRepository,
    Transaction,
    UsageLedgerRecord,
    UsageLedgerResult,
    VersionRepository,
    WebhookDeliveryClaim,
    WebhookDeliveryIntent,
    WebhookDeliveryOutcome,
    WebhookDeliveryRecord,
    WebhookFinalizationResult,
    WebhookRepository,
    WebhookSubscriptionCursor,
    WebhookSubscriptionRecord,
    peer_flag_is_true as _peer_flag,
)

from mnemos.persistence.kronos_repository import (
    DEFAULT_RECALL_SERIES_LIMIT,
    KronosRepository,
    RecallSeries,
    observations_from_rows,
    require_recall_series_limit,
    require_recall_series_window,
    source_from_event_rows,
)

from mnemos.persistence.types import (
    MEMORY_COLS as _MEMORY_COLS,
    Row,
    assemble_consultation_full,
    normalize_metadata_eq,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.core import webhook_constants
from mnemos.persistence import nats_events as persistence_nats_events
from mnemos.persistence.deletion_log import DIRECT_DELETION_SYSTEM_ACTOR
from mnemos.persistence.identity_lock import lock_memory_identities
from mnemos.persistence.postgres_retention import PostgresRetentionRepository
from mnemos.persistence.schema import ensure_postgres_schema
from mnemos.core.replica_mode import (
    detect_replica_mode,
    is_replica as replica_mode_active,
    set_replica_mode as replica_mode_set,
)

_SIDECAR_COLUMNS_RE = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(?:::(?:text|uuid) AS [A-Za-z_][A-Za-z0-9_]*)?(?:, [A-Za-z_][A-Za-z0-9_]*(?:::(?:text|uuid) AS [A-Za-z_][A-Za-z0-9_]*)?)*$"
)
_SIDECAR_TABLES = frozenset({"kg_triples", "memory_versions", "memory_compressed_variants"})
logger = logging.getLogger(__name__)
_RECENCY_E_FOLD_SECONDS = 7 * 24 * 60 * 60
_FEDERATION_NATS_MEMORY_ROW_COLS = (
    "id, content, category, subcategory, created, updated, metadata, "
    "quality_rating, verbatim_content, compressed_content, owner_id, namespace, permission_mode, "
    "source_model, source_provider, source_session, source_agent, archived_at, "
    "federation_source, deleted_at, consolidated_into"
)


def _log_search_phase(
    trace_id: str | None,
    started_at: float | None,
    phase: str,
) -> None:
    if not trace_id or started_at is None:
        return
    elapsed_ms = int((time.monotonic() - started_at) * 1000)
    logger.info("[search:%s] %s done in %dms", trace_id, phase, elapsed_ms)


#: Probe for the installed pgvector extension version. F-8 (2026-10-31):
#: ``hnsw.iterative_scan`` only exists in pgvector >= 0.8, so the GUC is
#: gated on the *installed* version rather than assumed.
_PGVECTOR_VERSION_SQL = "SELECT extversion FROM pg_extension WHERE extname = 'vector'"


#: Tables the replica must be able to read. Verified against the live
#: catalog with SELECTs only — no DDL, no advisory locks, no writes.
_REPLICA_REQUIRED_TABLES = (
    "memories",
    "api_keys",
    "users",
    "oauth_sessions",
    "kg_triples",
    "memory_versions",
    "memory_compressed_variants",
    "memory_embedding_models",
    # Written by 0101. Until it has replayed, stored version groups are the
    # ones that migration clears.
    "memory_version_groups_cleared",
)

#: Columns semantic search reads that later migrations add to those tables.
_REPLICA_REQUIRED_COLUMNS = {
    "memory_embedding_models": ("memory_id", "vector_space", "vector_dimension", "attribution"),
}


async def verify_postgres_replica_schema(pool: Any, settings: Any | None = None) -> None:
    """Read-only schema verification for a replica (hot standby) startup.

    A standby must not run migrations or any DDL (``CREATE EXTENSION``
    fails with "read-only transaction"). Instead we verify with pure
    SELECTs that the replicated catalog is usable:

    * every required table exists, with the columns search reads;
    * the pgvector extension is present when this deployment uses it
      (``MNEMOS_EMBEDDING_DIM`` / the configured embedding dim implies it);
    * the ``memories.embedding`` column width matches the configured
      embedding dim (when both are readable).

    Raises ``RuntimeError`` with an operator-actionable message when the
    schema is behind — a replica serves reads, but a broken schema must
    fail loudly at startup, not 500 on every search.
    """
    async with pool.acquire() as conn:
        missing: list[str] = []
        for table in _REPLICA_REQUIRED_TABLES:
            # The relation the unqualified name resolves to, which is the one
            # every query of this server uses.
            row = await conn.fetchrow("SELECT 1 WHERE to_regclass($1) IS NOT NULL", table)
            if row is None:
                missing.append(table)
        for table, columns in _REPLICA_REQUIRED_COLUMNS.items():
            for column in columns if table not in missing else ():
                row = await conn.fetchrow(
                    "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) "
                    "AND attname = $2 AND attnum > 0 AND NOT attisdropped",
                    table,
                    column,
                )
                if row is None:
                    missing.append(f"{table}.{column}")
        # The catalog is readable by every role; prove the serving role can
        # read what search reads. LIMIT 0 returns no rows.
        for table, columns in _REPLICA_REQUIRED_COLUMNS.items():
            if any(entry == table or entry.startswith(f"{table}.") for entry in missing):
                continue
            try:
                await conn.fetchrow(f"SELECT {', '.join(columns)} FROM {table} LIMIT 0")
            except asyncpg.exceptions.InsufficientPrivilegeError:
                missing.append(f"SELECT privilege on {table}")
        if missing:
            raise RuntimeError(
                "Replica schema verification failed: missing table(s) or column(s) "
                f"{', '.join(missing)}. The standby's WAL replay may be behind "
                "the primary, or the primary has not applied the latest "
                "migrations. Serve reads only after the schema catches up."
            )
        # pgvector presence: required only when the deployment actually
        # uses vector search (embedding dim configured > 0, which is always
        # the case for the default fleet). A missing extension on a replica
        # means the primary's migration set is not fully replayed.
        ext_row = await conn.fetchrow("SELECT extname FROM pg_extension WHERE extname = 'vector'")
        if ext_row is None:
            logger.warning(
                "[REPLICA] pgvector extension not present on standby; "
                "semantic search will fail until WAL replay applies it. "
                "Skipping column-width check (the vector type is unavailable)."
            )
            # The vector column type does not exist without the extension;
            # ``read_postgres_embedding_column_dim`` would fail or return
            # garbage. Skip the width check — the missing extension is
            # already reported above, and the table check passed.
            return
        # Column-width check (M8-style, read-only): the live catalog must
        # agree with the configured embedding dim, or searches will cast
        # wrong-width vectors.
        if settings is not None:
            try:
                from mnemos.persistence.schema import read_postgres_embedding_column_dim

                live_dim = await read_postgres_embedding_column_dim(conn)
                configured_dim = int(getattr(getattr(settings, "database", None), "embedding_dim", 0) or 0)
                if live_dim is not None and configured_dim > 0 and live_dim != configured_dim:
                    raise RuntimeError(
                        f"Replica schema verification failed: memories.embedding is "
                        f"vector({live_dim}) but the configured embedding dim is "
                        f"{configured_dim}. The standby catalog is out of sync with "
                        "the primary's provisioning."
                    )
            except RuntimeError:
                raise
            except Exception:
                logger.warning("[REPLICA] embedding-column dim check skipped (catalog unreadable)")


async def _probe_pgvector_version(conn: Any) -> str | None:
    """Return the installed pgvector ``extversion``, or None if unknown.

    Never raises: a missing extension, a permission error or a
    connection problem must degrade to "no iterative scan", never to a
    failed search. The version is a query-time optimisation, not a
    correctness requirement.
    """
    try:
        version = await conn.fetchval(_PGVECTOR_VERSION_SQL)
    except Exception:  # pragma: no cover - defensive: any probe failure degrades
        logger.debug("pgvector version probe failed; iterative scan disabled", exc_info=True)
        return None
    if version is None:
        return None
    return str(version)


async def _apply_hnsw_query_tuning(
    conn: Any,
    *,
    limit: int,
    pgvector_version: str | None,
) -> None:
    """Set the HNSW query knobs for one semantic search (F-8, 2026-10-31).

    Two knobs, both transaction-local (``set_config(..., true)`` is the
    transaction-scoped form of ``SET LOCAL`` — Postgres' ``SET`` syntax
    does not accept bind parameters, which is why the codebase uses
    ``set_config`` everywhere, e.g. ``mnemos/api/memory_mutations.py``):

    * ``hnsw.ef_search = GREATEST(limit*4, 100)`` — widens the ANN
      candidate window so a selective tenant/category filter still
      leaves ``limit`` rows behind. Without it pgvector stops after 40
      candidates and the query can return fewer rows than asked for.

    * ``hnsw.iterative_scan = strict_order`` — only when the installed
      pgvector is >= 0.8. Older extensions do not know the GUC and
      raise ``unrecognized configuration parameter``; the version probe
      is what makes this safe.

    Failure of either knob is non-fatal: the search still runs with the
    extension defaults. A knob that fails to apply must never turn a
    search into a 500.
    """
    ef_search = hnsw_ef_search_for(limit)
    try:
        await conn.execute("SELECT set_config('hnsw.ef_search', $1, true)", str(ef_search))
    except Exception:  # pragma: no cover - defensive: tuning must never fail a search
        logger.debug("could not set hnsw.ef_search=%s; using extension default", ef_search, exc_info=True)
    if pgvector_version_at_least(pgvector_version, PGVECTOR_ITERATIVE_SCAN_MIN_VERSION):
        try:
            await conn.execute("SELECT set_config('hnsw.iterative_scan', $1, true)", "strict_order")
        except Exception:  # pragma: no cover - defensive
            logger.debug(
                "could not set hnsw.iterative_scan; using extension default",
                exc_info=True,
            )


# Optional Rust hot-path accelerator. Loaded lazily so operators do not
# need the Rust wheel unless they opt in.
_HOT_RS = None
_HOT_RS_ENABLED = hot_rs_enabled()
if _HOT_RS_ENABLED:
    _HOT_RS = load_hot_rs(logger, "Postgres semantic rerank")


def _vector_to_float_list(vector: Sequence[float]) -> list[float]:
    return [float(value) for value in vector]


def _parse_pgvector_text(raw: Any) -> list[float]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return [float(value) for value in raw]
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = [part for part in raw.strip("[]").split(",") if part]
        if isinstance(parsed, list):
            try:
                return [float(value) for value in parsed]
            except (TypeError, ValueError):
                return []
    return []


def _cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    if not left or not right or len(left) != len(right):
        return 0.0
    dot = sum(a * b for a, b in zip(left, right))
    norm_left = sum(a * a for a in left) ** 0.5
    norm_right = sum(b * b for b in right) ** 0.5
    if norm_left == 0.0 or norm_right == 0.0:
        return 0.0
    return dot / (norm_left * norm_right)


def _rerank_composite_python(
    query: Sequence[float],
    candidates: Sequence[Sequence[float]],
    recency_boost: Sequence[float],
    weight_cos: float,
    weight_recency: float,
    k: int,
) -> list[tuple[int, float]]:
    query_values = _vector_to_float_list(query)
    scores = [
        (
            idx,
            weight_cos * _cosine_similarity(query_values, _vector_to_float_list(candidate))
            + weight_recency * float(recency_boost[idx] if idx < len(recency_boost) else 0.0),
        )
        for idx, candidate in enumerate(candidates)
    ]
    scores.sort(key=lambda item: (-item[1], item[0]))
    return scores if k == 0 or k >= len(scores) else scores[:k]


def _rerank_composite(
    query: Sequence[float],
    candidates: Sequence[Sequence[float]],
    recency_boost: Sequence[float],
    weight_cos: float,
    weight_recency: float,
    k: int,
) -> list[tuple[int, float]]:
    if _HOT_RS is not None:
        try:
            result = _HOT_RS.rerank_composite(
                _vector_to_float_list(query),
                [_vector_to_float_list(candidate) for candidate in candidates],
                [float(value) for value in recency_boost],
                float(weight_cos),
                float(weight_recency),
                int(k),
            )
            return [(int(idx), float(score)) for idx, score in result]
        except Exception:
            log_hot_rs_fallback(
                logger,
                "Postgres semantic rerank",
                "rerank_composite",
                _HOT_RS,
            )
    return _rerank_composite_python(
        query,
        candidates,
        recency_boost,
        weight_cos,
        weight_recency,
        k,
    )


def _render_postgres_visibility(
    visibility: VisibilityFilter,
    *,
    start_idx: int = 1,
    table_alias: str = "",
) -> tuple[str, list[Any], int]:
    """Render a ``VisibilityFilter`` into a Postgres WHERE fragment.

    Returns ``(clause, params, next_idx)`` where ``clause`` is the SQL
    fragment using ``$N`` placeholders starting at ``start_idx``,
    ``params`` is the list of values to extend the caller's params
    list with (in placeholder order), and ``next_idx`` is the first
    free placeholder index after consuming ``params``.

    Returns ``("", [], start_idx)`` for ``ROOT_BYPASS`` with no
    namespace pin — the caller omits the WHERE entirely. The
    ``READABLE`` branch delegates to ``mnemos.core.visibility`` so the
    predicate stays one-to-one with the v1_multiuser RLS read policy.
    """
    p = f"{table_alias}." if table_alias else ""

    def _excl_clause(idx: int) -> tuple[str, list[Any], int]:
        excl = tuple(visibility.exclude_namespaces or ())
        if not excl:
            return "", [], idx
        placeholders = [f"${idx + i}" for i in range(len(excl))]
        clause = f"({p}namespace IS NULL OR {p}namespace NOT IN ({', '.join(placeholders)}))"
        if VAULT_NAMESPACE in excl:
            # The vault is the namespace or the marker; both are left out together.
            clause = f"({clause} AND {_eligibility.unmarked_vault_sql(p + 'metadata', dialect='postgres')})"
        return clause, list(excl), idx + len(excl)

    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return _excl_clause(start_idx)
        clause = f"{p}namespace=${start_idx}"
        excl_clause, excl_params, next_idx = _excl_clause(start_idx + 1)
        if excl_clause:
            clause = f"{clause} AND {excl_clause}"
        return clause, [visibility.namespace] + excl_params, next_idx

    if visibility.namespace is None:
        return "1=0", [], start_idx

    if visibility.scope == VisibilityScope.OWN_ONLY:
        # Mutation path: strict owner_id + namespace match, with the
        # same namespace subtraction applied to every visibility scope.
        clause = f"{p}owner_id=${start_idx} AND {p}namespace=${start_idx + 1}"
        excl_clause, excl_params, next_idx = _excl_clause(start_idx + 2)
        if excl_clause:
            clause = f"{clause} AND {excl_clause}"
        return clause, [visibility.user_id, visibility.namespace] + excl_params, next_idx

    # READABLE: full v1_multiuser read predicate via core helper, plus
    # namespace pin appended after.
    clause, vis_params = _core_read_visibility_predicate(
        visibility.user_id or "",
        list(visibility.group_ids),
        start_idx,
        table_alias=table_alias,
    )
    next_idx = start_idx + len(vis_params)
    clause = f"{clause} AND {p}namespace=${next_idx}"
    vis_params = vis_params + [visibility.namespace]
    next_idx += 1
    excl_clause, excl_params, next_idx = _excl_clause(next_idx)
    if excl_clause:
        clause = f"{clause} AND {excl_clause}"
        vis_params += excl_params
    return clause, vis_params, next_idx


async def _fetch_sidecar(
    conn,
    *,
    table: str,
    columns: str,
    memory_id_column: str,
    memory_ids: Sequence[str],
    effective_owner: Optional[str],
    effective_ns: Optional[str],
    bound_to_memories: bool,
    hard_limit: int,
    null_ok: bool = False,
    order_by: Optional[str] = None,
    include_secrets: bool = False,
):
    if table not in _SIDECAR_TABLES:
        raise ValueError("Unsupported sidecar table")
    if order_by not in {None, "memory_id ASC, branch ASC, version_num ASC"}:
        raise ValueError("Unsupported sidecar ordering")
    if memory_id_column != "memory_id":
        raise ValueError("Unsupported sidecar memory identifier column")
    if not _SIDECAR_COLUMNS_RE.fullmatch(columns):
        raise ValueError("Unsupported sidecar column list")
    hard_limit = int(hard_limit)
    if bound_to_memories and not memory_ids and not null_ok:
        return []

    conditions: list[str] = []
    params: list[Any] = []
    idx = 1
    if table in {"kg_triples", "memory_versions"}:
        conditions.append("deleted_at IS NULL")
    # Vault exclusion applies only to the two sidecars that carry their own
    # namespace column. memory_compressed_variants has no namespace, so it is
    # scoped by owner alone and cannot be filtered here.
    if not include_secrets and table in {"kg_triples", "memory_versions"}:
        conditions.append(f"(namespace IS NULL OR namespace <> ${idx})")
        params.append(VAULT_NAMESPACE)
        idx += 1
    if bound_to_memories:
        if null_ok and memory_ids:
            conditions.append(f"({memory_id_column} IS NULL OR {memory_id_column} = ANY(${idx}::text[]))")
            params.append(list(memory_ids))
            idx += 1
        elif null_ok:
            conditions.append(f"{memory_id_column} IS NULL")
        else:
            conditions.append(f"{memory_id_column} = ANY(${idx}::text[])")
            params.append(list(memory_ids))
            idx += 1
    if effective_owner:
        conditions.append(f"owner_id = ${idx}")
        params.append(effective_owner)
        idx += 1
    if effective_ns:
        conditions.append(f"namespace = ${idx}")
        params.append(effective_ns)
        idx += 1

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    order = f"ORDER BY {order_by}" if order_by else ""
    sql = f"SELECT {columns} FROM {table} {where} {order} LIMIT {hard_limit + 1}"
    return await conn.fetch(sql, *params)


class PostgresTransaction:
    """Transaction wrapper that keeps asyncpg private to the Postgres adapter."""

    def __init__(self, conn: asyncpg.Connection, tx: Any):
        self._conn = conn
        self._tx = tx
        self._closed = False
        self._after_commit: list[Callable[[], Awaitable[None] | None]] = []
        #: Memory IDs scheduled for publication, including new rows.
        self.federation_pending: dict[str, None] = {}
        self.federation_inserted: set[str] = set()
        self.federation_prior: dict[str, _FederationPriorState] = {}

    @property
    def conn(self) -> asyncpg.Connection:
        return self._conn

    def raw_connection(self) -> asyncpg.Connection:
        """Driver-level connection for capabilities with no repository
        surface yet (NestableTransaction contract, F-06)."""
        return self._conn

    @property
    def closed(self) -> bool:
        return self._closed

    async def commit(self) -> None:
        if self._closed:
            return
        await _build_federation_nats_events(self)
        await self._tx.commit()
        await _finish_postgres_commit(self)

    async def rollback(self) -> None:
        if self._closed:
            return
        await self._tx.rollback()
        self._closed = True
        self._after_commit = []

    def add_after_commit(self, callback: Callable[[], Awaitable[None] | None]) -> None:
        if self._closed:
            raise RuntimeError("cannot register post-commit callback on a closed transaction")
        self._after_commit.append(callback)

    @asynccontextmanager
    async def savepoint(self) -> AsyncIterator["PostgresTransaction"]:
        """Nested savepoint scope. asyncpg models this natively.

        ``conn.transaction()`` inside an already-open transaction issues a
        SAVEPOINT rather than a BEGIN, so this is a thin pass-through and the
        historical Postgres behaviour is preserved exactly.
        """
        if self._closed:
            raise RuntimeError("cannot open a savepoint on a closed transaction")
        nested = self._conn.transaction()
        await nested.start()
        # What the scope registers goes when its rows do.
        callbacks = len(self._after_commit)
        pending = dict(self.federation_pending)
        inserted = set(self.federation_inserted)
        prior = dict(self.federation_prior)
        try:
            yield self
        except BaseException:
            await nested.rollback()
            del self._after_commit[callbacks:]
            self.federation_pending = pending
            self.federation_inserted = inserted
            self.federation_prior = prior
            raise
        else:
            await nested.commit()

    async def track_federation_memory_changes(self, memory_ids: Iterable[str]) -> None:
        if self._tx is None or not persistence_nats_events.federation_nats_enabled():
            return
        for memory_id in sorted(set(memory_ids)):
            await _note_federation_prior_state(self, memory_id)
            self.federation_pending[memory_id] = None

    def note_federation_insert(self, memory_id: str) -> None:
        self.federation_inserted.add(memory_id)
        if persistence_nats_events.federation_nats_enabled():
            self.federation_pending[memory_id] = None

def _postgres_tx(tx: Transaction) -> PostgresTransaction:
    if not isinstance(tx, PostgresTransaction):
        raise TypeError("Postgres repositories require a PostgresTransaction")
    return tx


def _pg_result_count(result: str | None) -> int:
    if not result:
        return 0
    try:
        return int(str(result).rsplit(" ", 1)[-1])
    except (IndexError, ValueError):
        return 0


async def _snapshot_consolidation_baselines(
    conn: Any, memory_ids: Sequence[str], *, explicit_main: bool = False
) -> None:
    """Record locked originals for the update trigger or an explicit main commit."""
    if not memory_ids:
        return
    await conn.execute(
        """
        WITH snapshot_settings AS (
            SELECT CASE WHEN $2::boolean THEN 'main'
                        ELSE COALESCE(NULLIF(current_setting('mnemos.current_branch', TRUE), ''), 'main')
                   END AS branch,
                   NULLIF(current_setting('mnemos.current_user_id', TRUE), '') AS actor
        ), baseline AS (
            INSERT INTO memory_versions (
                memory_id, version_num, content, category, subcategory, metadata, verbatim_content,
                owner_id, namespace, permission_mode, group_id, source_model, source_provider,
                source_session, source_agent, snapshot_by, change_type, commit_hash, branch
            )
            SELECT m.id, 1, m.content, m.category, m.subcategory, m.metadata, m.verbatim_content,
                   m.owner_id, m.namespace, m.permission_mode, m.group_id, m.source_model, m.source_provider,
                   m.source_session, m.source_agent, s.actor, 'create',
                   encode(sha256(convert_to(m.id || '|1|' || m.content || '|' || NOW()::text, 'UTF8')), 'hex'),
                   s.branch
              FROM memories m CROSS JOIN snapshot_settings s
             WHERE m.id = ANY($1::text[])
               AND ($2::boolean OR current_setting('mnemos.suppress_version_snapshot', TRUE) IS DISTINCT FROM '1')
               AND NOT EXISTS (
                   SELECT 1 FROM memory_versions v WHERE v.memory_id = m.id AND v.branch = s.branch
               )
            RETURNING memory_id, branch, id, snapshot_by
        )
        INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
        SELECT memory_id, branch, id, snapshot_by FROM baseline
        ON CONFLICT (memory_id, name) DO UPDATE
            SET head_version_id = EXCLUDED.head_version_id, deleted_at = NULL
        """,
        list(memory_ids), explicit_main,
    )


def _pg_vector_text(embedding: Sequence[float]) -> str:
    """Serialize an embedding to the pgvector text literal bound as ``$n::vector``.

    The result is a PARAMETER VALUE, never part of the SQL text: callers
    bind it (``$1::vector``) so asyncpg sends it as data and the server
    casts it to ``vector``. Without a registered asyncpg vector codec the
    text-literal form is how every vector write in this backend passes the
    value (insert / upsert / search); a Python sequence cannot be bound
    directly. Each component is coerced with ``float`` and must be finite,
    so only numeric data reaches the literal — no caller-supplied string is
    interpolated into the statement structure.
    """
    if not embedding:
        # ``set_memory_embedding_if_revision`` treats an empty vector as a
        # no-op (returns False) BEFORE reaching here, so this is a defensive
        # invariant for any other caller: an empty vector is never a valid
        # pgvector literal. The error type matches the sibling backends'
        # ``_validate_and_format_vector`` (ValueError) for the same input.
        raise ValueError("embedding must not be empty")
    parts: list[str] = []
    for idx, value in enumerate(embedding):
        num = float(value)
        if not math.isfinite(num):
            raise ValueError(f"embedding[{idx}] is non-finite ({num!r}); NaN and Inf are rejected.")
        parts.append(str(num))
    return "[" + ",".join(parts) + "]"


def _pg_timestamptz(value: Any) -> datetime | None:
    """Coerce an ABC timestamp string to a ``datetime`` asyncpg can bind.

    The ABC carries ``observed_at``/``fetched_at``/``synced_at`` as ISO-8601
    strings (SQLite binds them as text); asyncpg rejects ``str`` for a
    ``timestamptz`` parameter outright, so the Postgres side parses. ``None``
    stays ``None`` (the SQL wraps it in ``COALESCE(..., NOW())``); a real
    ``datetime`` passes through; anything unparseable raises ``ValueError``
    rather than silently becoming "now".
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        raise ValueError(f"invalid timestamp {value!r}; expected ISO-8601")


def _json_list(value: Any) -> list[Any]:
    if value in (None, ""):
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _json_object(value: Any) -> dict[str, Any] | None:
    """Decode a JSONB column value into a dict, or ``None`` when absent.

    asyncpg returns JSONB as a ``str`` (no codec is registered on the
    pool), so a JSONB ``metadata`` column arrives as its JSON text. A
    caller that coerces it with ``dict(...)`` would then iterate the
    string's characters and raise ``ValueError``; this helper parses the
    text instead. A malformed or non-object value is treated as absent,
    matching the defensive ``json.loads`` guards elsewhere in the module.
    """
    if value in (None, ""):
        return None
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


async def _queue_federation_nats_upsert_from_db(tx: PostgresTransaction, memory_id: str) -> None:
    if not persistence_nats_events.federation_nats_enabled():
        return
    tx.federation_pending[memory_id] = None


async def _note_federation_prior_state(tx: PostgresTransaction, memory_id: str) -> None:
    """Record, once per transaction, how a row stood before its first change here."""
    if not persistence_nats_events.federation_nats_enabled():
        return
    if memory_id in tx.federation_prior or memory_id in tx.federation_inserted:
        return
    row = await tx.conn.fetchrow(
        f"SELECT {_FEDERATION_NATS_MEMORY_ROW_COLS} FROM memories WHERE id = $1 FOR UPDATE",
        memory_id,
    )
    if row is None:
        return
    publishable = persistence_nats_events.is_federation_memory_publishable(row)
    tx.federation_prior[memory_id] = _FederationPriorState(row["namespace"], row["category"], row["updated"], publishable)


async def _build_federation_nats_events(tx: PostgresTransaction) -> None:
    """Register the NATS events for the rows as this transaction leaves them.

    Eligibility is read just before the commit: a later statement of the same
    transaction can archive, delete or protect a row written earlier.
    """
    pending, tx.federation_pending = tx.federation_pending, {}
    prior, tx.federation_prior = tx.federation_prior, {}
    if not pending or not persistence_nats_events.federation_nats_enabled():
        return
    for memory_id in pending:
        before = None if memory_id in tx.federation_inserted else prior.get(memory_id)
        row = await tx.conn.fetchrow(
            f"""
            SELECT {_FEDERATION_NATS_MEMORY_ROW_COLS}
            FROM memories
            WHERE id = $1
            """,
            memory_id,
        )
        # A deleted row has no final scope. Use a timestamp after its prior revision.
        if row is None:
            if before is None or not before.publishable:
                continue
            # The source clock can be behind a preserved revision from an import.
            now = datetime.now(timezone.utc)
            if before.updated is not None:
                now = max(now, before.updated + timedelta(microseconds=1))
            row = {"id": memory_id, "updated": now, "deleted_at": now}

        # Build the final events while the affected rows are still locked.
        queued = await _federation_nats_events_for_row(tx, memory_id, before, row)
        # The callbacks publish only after a successful commit.
        for event in queued:
            tx.add_after_commit(
                lambda event=event: persistence_nats_events.publish_federation_memory_upsert_event(event)
            )


def _version_root_exclusion(visibility: VisibilityFilter, start: int) -> tuple[str, list[Any]]:
    """`` AND …`` fragment for a root version-history read (PostgreSQL).

    Root skips the per-snapshot tenancy predicate but still honors an
    explicit namespace pin and ``exclude_namespaces``, as the other engines'
    version repositories do. Placeholders are numbered from ``start``.
    Explicit vault reads clear the vault exclusion before reaching here.
    """
    clause = ""
    params: list[Any] = []
    if visibility.namespace is not None:
        params.append(visibility.namespace)
        clause += f" AND namespace = ${start}"
    excluded = tuple(visibility.exclude_namespaces or ())
    if excluded:
        placeholders = ", ".join(f"${start + len(params) + i}" for i in range(len(excluded)))
        clause += f" AND (namespace IS NULL OR namespace NOT IN ({placeholders}))"
        params.extend(excluded)
        if VAULT_NAMESPACE in excluded:
            clause += f" AND {_eligibility.unmarked_vault_sql('metadata', dialect='postgres')}"
    return clause, params


class PostgresMemoryRepository(EmbeddingModelMixin, MemoryLineagePortabilityMixin, SupersessionMixin, MemoryRepository):
    # semantic_search emits ``similarity`` = 1 - (embedding <=> q) (pgvector
    # cosine similarity in [0,1], higher = better).
    SEMANTIC_SCORE_COLUMN = "similarity"
    SEMANTIC_SCORE_METRIC = "cosine_similarity"
    _VECTOR_TEXT = "m.embedding::text"

    # Set by PostgresBackend on construction so search paths can fail
    # loudly on dim mismatches. None disables the check (e.g. tests
    # that bypass the backend). Mirrors SqliteMemoryRepository's
    # `_expected_embedding_dim` so the operator-facing error has the
    # same shape on both backends — surfaced 2026-05-08 by the
    # cross-code audit (#202).
    _expected_embedding_dim: int | None = None

    # The server version read at open(), kept for the backend's feature
    # reporting (``pg_supports``). insert_memory no longer branches on it:
    # the historical ``ON CONFLICT (id) DO NOTHING`` statement classifies
    # fresh-vs-conflict on every server version through its command tag.
    _server_version_num: int | None = None

    async def embedding_column_dim(self, tx: Transaction) -> int | None:
        """The live width of Postgres' ``memories.embedding`` column.

        Read from the catalog (``format_type`` -> ``vector(1024)``), so the
        F-6 startup contract compares what the column was actually created
        at against the embedder's width — not what the configuration claims.
        """
        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        conn = _postgres_tx(tx).conn
        return await read_postgres_embedding_column_dim(conn)

    # F-8 (2026-10-31): the installed pgvector version, probed once and
    # cached on the repository instance. ``hnsw.iterative_scan`` only
    # exists in pgvector >= 0.8, so the GUC is gated on the *installed*
    # version rather than assumed. ``None`` means "not probed yet";
    # the cached value is set on first use. The probe never raises, so
    # a failed probe leaves the value at None and the search runs with
    # the extension defaults.
    _pgvector_version: str | None = None
    _pgvector_version_probed: bool = False

    async def _pgvector_version_cached(self, conn: Any) -> str | None:
        """Return the cached pgvector version, probing it once per repository."""
        if not self._pgvector_version_probed:
            self._pgvector_version_probed = True
            self._pgvector_version = await _probe_pgvector_version(conn)
        return self._pgvector_version

    def _require_dim(self, embedding: Sequence[float], op: str) -> None:
        """Fail loudly if the embedding length doesn't match the
        configured dim. Without this guard, `embedding <=> $1::vector`
        in semantic_search rejects the cast at the asyncpg layer with
        a generic ``DataError``; the operator-facing message names
        the wrong layer (asyncpg type cast) instead of the actual
        cause (mismatched embedding model). The SQLite repository
        has the same guard for the same reason — keep both backends
        in lockstep so MNEMOS_EMBEDDING_DIM mismatches surface the
        same way regardless of profile.
        """
        expected = self._expected_embedding_dim
        if expected is None:
            return
        actual = len(embedding)
        if actual != expected:
            raise ValueError(
                f"Postgres embedding dim mismatch on {op}: got "
                f"{actual}-D vector but the configured "
                f"MNEMOS_EMBEDDING_DIM is {expected}. The embedding "
                f"endpoint may have been switched to a different "
                f"model. Verify INFERENCE_EMBED_HOST / model "
                f"selection and either restart with the matching "
                f"MNEMOS_EMBEDDING_DIM or swap the embedding "
                f"endpoint back to the model the DB was sized for."
            )

    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: UserContext) -> None:
        # Inlined Postgres impl (matches oracle/db2/sqlite backends) so this
        # concrete backend owns the repository SQL directly.
        conn = _postgres_tx(tx).conn
        if user.role == "root":
            row = await conn.fetchrow(
                "SELECT 1 FROM memory_versions WHERE memory_id = $1 AND deleted_at IS NULL LIMIT 1",
                memory_id,
            )
            if not row:
                raise PermissionError("Memory not found")
            return
        vis_clause, vis_params, _ = _render_postgres_visibility(VisibilityFilter.for_history(user), start_idx=2)
        row = await conn.fetchrow(
            f"SELECT 1 FROM memories WHERE id = $1 AND deleted_at IS NULL AND {vis_clause} LIMIT 1",
            memory_id,
            *vis_params,
        )
        if not row:
            raise PermissionError("Access denied")

    async def fetch_memory_log(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        limit: int,
        user: UserContext,
    ) -> list[Row]:
        from mnemos.persistence.dag_reads import fetch_postgres_log

        scope, params = "TRUE", []
        if user.role != "root":
            vis_clause, vis_params = _core_version_visibility_predicate(
                user.user_id, user.group_ids, start_param_idx=1, table_alias="mv",
            )
            scope = re.sub(r"\$[1-3]\b", "?", vis_clause) + " AND mv.namespace = ? AND mv.namespace <> ?"
            params = [*vis_params, user.namespace, VAULT_NAMESPACE]
        return await fetch_postgres_log(tx, memory_id, branch, limit, LOG_COLUMNS, scope, params)

    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: UserContext,
    ) -> tuple[Row | None, Row | None]:
        conn = _postgres_tx(tx).conn
        if user.role == "root":
            base_sql = (
                "SELECT content, metadata, version_num, verbatim_content FROM memory_versions "
                "WHERE memory_id = $1 AND commit_hash = $2 "
                "AND deleted_at IS NULL"
            )
            return (
                await conn.fetchrow(base_sql, memory_id, commit_a),
                await conn.fetchrow(base_sql, memory_id, commit_b),
            )

        vis_clause, vis_params = _core_version_visibility_predicate(
            user.user_id,
            user.group_ids,
            start_param_idx=3,
        )
        ns_ph = f"${len(vis_params) + 3}"
        vault_ph = f"${len(vis_params) + 4}"
        gated_sql = (
            "SELECT content, metadata, version_num, verbatim_content FROM memory_versions "
            "WHERE memory_id = $1 AND commit_hash = $2 "
            f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph} AND namespace <> {vault_ph}"
        )
        return (
            await conn.fetchrow(gated_sql, memory_id, commit_a, *vis_params, user.namespace, VAULT_NAMESPACE),
            await conn.fetchrow(gated_sql, memory_id, commit_b, *vis_params, user.namespace, VAULT_NAMESPACE),
        )

    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: UserContext,
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        if user.role == "root":
            return await conn.fetchrow(
                """
                SELECT
                    commit_hash, version_num, branch, category, subcategory,
                    content, metadata, change_type, snapshot_at, snapshot_by, verbatim_content
                FROM memory_versions
                WHERE memory_id = $1 AND commit_hash = $2
                  AND deleted_at IS NULL
                """,
                memory_id,
                commit_hash,
            )

        vis_clause, vis_params = _core_version_visibility_predicate(
            user.user_id,
            user.group_ids,
            start_param_idx=3,
        )
        ns_ph = f"${len(vis_params) + 3}"
        vault_ph = f"${len(vis_params) + 4}"
        return await conn.fetchrow(
            f"""
            SELECT
                commit_hash, version_num, branch, category, subcategory,
                content, metadata, change_type, snapshot_at, snapshot_by, verbatim_content
            FROM memory_versions
            WHERE memory_id = $1 AND commit_hash = $2
              AND deleted_at IS NULL
              AND {vis_clause} AND namespace = {ns_ph} AND namespace <> {vault_ph}
            """,
            memory_id,
            commit_hash,
            *vis_params,
            user.namespace,
            VAULT_NAMESPACE,
        )

    async def fetch_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: UserContext,
    ) -> list[Row]:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions (oldest
        # first). Root sees every non-deleted row; non-root callers only
        # see snapshots their own per-version tenancy entitles them to
        # (same predicate the REST route applies), ANDed with the
        # namespace pin so cross-tenant history stays invisible.
        conn = _postgres_tx(tx).conn
        if user.role == "root":
            return list(
                await conn.fetch(
                    "SELECT version_num, snapshot_at, snapshot_by, change_type, "
                    "content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content, "
                    "permission_mode, group_id "
                    "FROM memory_versions WHERE memory_id = $1 AND branch = $2 "
                    "AND deleted_at IS NULL ORDER BY version_num ASC",
                    memory_id,
                    branch,
                )
            )
        vis_clause, vis_params = _core_version_visibility_predicate(
            user.user_id,
            user.group_ids,
            start_param_idx=3,
        )
        ns_ph = f"${len(vis_params) + 3}"
        vault_ph = f"${len(vis_params) + 4}"
        return list(
            await conn.fetch(
                f"SELECT version_num, snapshot_at, snapshot_by, change_type, "
                f"content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content, "
                f"permission_mode, group_id "
                f"FROM memory_versions WHERE memory_id = $1 AND branch = $2 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph} AND namespace <> {vault_ph} "
                f"ORDER BY version_num ASC",
                memory_id,
                branch,
                *vis_params,
                user.namespace,
                VAULT_NAMESPACE,
            )
        )

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions/{n}.
        conn = _postgres_tx(tx).conn
        if user.role == "root":
            return await conn.fetchrow(
                "SELECT id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, source_provider, "
                "source_session, source_agent, snapshot_at, snapshot_by, "
                "change_type, commit_hash, branch "
                "FROM memory_versions WHERE memory_id = $1 AND version_num = $2 "
                "AND branch = $3 AND deleted_at IS NULL",
                memory_id,
                version_num,
                branch,
            )
        vis_clause, vis_params = _core_version_visibility_predicate(
            user.user_id,
            user.group_ids,
            start_param_idx=4,
        )
        ns_ph = f"${len(vis_params) + 4}"
        vault_ph = f"${len(vis_params) + 5}"
        return await conn.fetchrow(
            "SELECT id, memory_id, version_num, content, category, "
            "subcategory, metadata, verbatim_content, owner_id, "
            "namespace, permission_mode, source_model, source_provider, "
            "source_session, source_agent, snapshot_at, snapshot_by, "
            "change_type, commit_hash, branch "
            "FROM memory_versions WHERE memory_id = $1 AND version_num = $2 "
            f"AND branch = $3 AND deleted_at IS NULL "
            f"AND {vis_clause} AND namespace = {ns_ph} AND namespace <> {vault_ph}",
            memory_id,
            version_num,
            branch,
            *vis_params,
            user.namespace,
            VAULT_NAMESPACE,
        )

    async def fetch_memory_export(
        self,
        tx: Transaction,
        *,
        effective_owner: str | None,
        effective_ns: str | None,
        category: str | None,
        limit: int,
        offset: int,
        include_secrets: bool = False,
        record_cursor: tuple[Any, str] | None = None,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        conditions: list[str] = ["deleted_at IS NULL"]
        params: list[Any] = []
        idx = 1
        if not include_secrets:
            conditions.append(f"(namespace IS NULL OR namespace <> ${idx})")
            params.append(VAULT_NAMESPACE)
            idx += 1
        if effective_owner:
            conditions.append(f"owner_id = ${idx}")
            params.append(effective_owner)
            idx += 1
        if effective_ns:
            conditions.append(f"namespace = ${idx}")
            params.append(effective_ns)
            idx += 1
        if category:
            conditions.append(f"category = ${idx}")
            params.append(category)
            idx += 1
        if record_cursor is not None:
            # Row-comparison keyset. Postgres compares composite values
            # lexicographically, so this is the exact "strictly after
            # (created, id)" predicate the ORDER BY below implies.
            conditions.append(f"(created, id) > (${idx}, ${idx + 1})")
            params.extend(record_cursor)
            idx += 2

        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        sql = (
            "SELECT id, content, category, subcategory, created, updated, "
            "owner_id, group_id, namespace, permission_mode, quality_rating, "
            "source_model, source_provider, source_session, source_agent, "
            "metadata, verbatim_content, archived_at, consolidated_into, consolidated_at, superseded_by, embedding::text AS embedding, "
            # Provenance-bearing columns for MPF v0.2 emission. Morpheus
            # writes (provenance='morpheus_local', morpheus_run_id,
            # source_memories[]); federation pulls write
            # (federation_source). The serializer's _record_provenance_v0_2
            # helper uses these to populate PROV-DM wasGeneratedBy +
            # wasInfluencedBy with real lineage rather than heuristic
            # source_agent guesses.
            "provenance AS prov_kind, morpheus_run_id::text AS morpheus_run_id, "
            "source_memories, federation_source "
            "FROM memories "
            f"{where} "
            f"ORDER BY created ASC, id ASC "
            f"LIMIT ${idx} OFFSET ${idx + 1}"
        )
        params.extend([limit, offset])
        return await conn.fetch(sql, *params)

    async def fetch_visible_export_memory_ids(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        include_secrets: bool = False,
        category: str | None = None,
    ) -> set[str]:
        if not memory_ids:
            return set()
        conn = _postgres_tx(tx).conn
        conditions = ["id = ANY($1::text[])", "deleted_at IS NULL"]
        params: list[Any] = [list(memory_ids)]
        for column, value in (("owner_id", effective_owner), ("namespace", effective_ns)):
            if value:
                params.append(value)
                conditions.append(f"{column} = ${len(params)}")
        if category:
            params.append(category)
            conditions.append(f"category = ${len(params)}")
        if not include_secrets:
            params.append(VAULT_NAMESPACE)
            conditions.append(f"(namespace IS NULL OR namespace <> ${len(params)})")
        rows = await conn.fetch("SELECT id FROM memories WHERE " + " AND ".join(conditions), *params)
        return {row["id"] for row in rows}

    async def fetch_deletion_log_for_export(
        self,
        tx: Transaction,
        *,
        effective_owner: str | None,
        effective_ns: str | None,
        hard_limit: int,
        from_executed_at: Any = None,
        to_executed_at: Any = None,
        cursor_executed_at: Any = None,
        cursor_id: str | None = None,
        export_as_of: Any = None,
        include_secrets: bool = False,
    ) -> list[Row]:
        from mnemos.persistence.memory_references import POSTGRES_PUBLIC_DELETION_FILTER

        conn = _postgres_tx(tx).conn
        conditions: list[str] = []
        params: list[Any] = []
        if not include_secrets:
            # Apply the source and namespace scope before paging the log.
            conditions.append(POSTGRES_PUBLIC_DELETION_FILTER)
            params.extend((VAULT_NAMESPACE, VAULT_DELETION_SOURCE))
        idx = len(params) + 1

        if effective_owner:
            conditions.append(f"owner_id = ${idx}")
            params.append(effective_owner)
            idx += 1
        if effective_ns:
            conditions.append(f"namespace = ${idx}")
            params.append(effective_ns)
            idx += 1
        if from_executed_at:
            conditions.append(f"executed_at >= ${idx}::timestamptz")
            params.append(_coerce_timestamptz_param(from_executed_at))
            idx += 1
        if to_executed_at:
            conditions.append(f"executed_at <= ${idx}::timestamptz")
            params.append(_coerce_timestamptz_param(to_executed_at))
            idx += 1
        # Keyset cursor over (executed_at, id). Backed by the composite index
        # from migrations_v5_3_3_deletion_log_export_index.sql.
        if cursor_executed_at and cursor_id:
            conditions.append(f"(executed_at, id) > (${idx}::timestamptz, ${idx + 1}::uuid)")
            params.append(_coerce_timestamptz_param(cursor_executed_at))
            params.append(cursor_id)
            idx += 2
        if export_as_of:
            conditions.append(f"executed_at <= ${idx}::timestamptz")
            params.append(_coerce_timestamptz_param(export_as_of))
            idx += 1
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        sql = (
            "SELECT id::text AS id, memory_id, content_hash, owner_id, namespace, "
            "requested_by, requested_at, executed_at, request_kind, reason, source "
            f"FROM deletion_log {where} "
            f"ORDER BY executed_at ASC, id ASC LIMIT {int(hard_limit) + 1}"
        )
        return await conn.fetch(sql, *params)

    async def fetch_referenced_memory_allowlist(
        self,
        tx: Transaction,
        *,
        referenced_ids: Sequence[str],
        scope_owner: str | None = None,
        scope_namespace: str | None = None,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        sql = "SELECT id, owner_id, namespace FROM memories WHERE id = ANY($1::text[]) AND deleted_at IS NULL"
        params: list[Any] = [list(referenced_ids)]
        if scope_owner is not None:
            sql += " AND owner_id = $2"
            params.append(scope_owner)
            if scope_namespace is not None:
                sql += " AND namespace = $3"
                params.append(scope_namespace)
        elif scope_namespace is not None:
            sql += " AND namespace = $2"
            params.append(scope_namespace)
        return await conn.fetch(sql, *params)

    async def insert_memory(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        content: str,
        category: str | None,
        subcategory: str | None,
        metadata_json: str,
        quality_rating: int,
        owner_id: str,
        namespace: str,
        permission_mode: int,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        verbatim_content: str | None,
        embedding: Sequence[float] | None = None,
        created: Any,
        updated: Any,
    ) -> str:
        pg_tx = _postgres_tx(tx)
        conn = pg_tx.conn
        # Format embedding as pgvector literal; NULL when not provided so
        # the column stays NULL and semantic_search filters it out until
        # backfill.  Inline in the INSERT so the vector commits atomically
        # with the row — no second round-trip needed.
        vec_str: str | None = None
        if embedding:
            self._require_dim(embedding, "insert_memory")
            vec_str = "[" + ",".join(str(float(v)) for v in embedding) + "]"
        insert_sql = """
            INSERT INTO memories (
                id, content, category, subcategory, metadata,
                quality_rating, verbatim_content, owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                embedding, created, updated
            )
            VALUES (
                $1, $2, $3, $4, $5::jsonb,
                $6, $7, $8, $9, $10,
                $11, $12, $13, $14,
                $15::vector, COALESCE($16, NOW()), COALESCE($17, NOW())
            )
        """
        params = (
            memory_id,
            content,
            category,
            subcategory,
            metadata_json,
            quality_rating,
            verbatim_content,
            owner_id,
            namespace,
            permission_mode,
            source_model,
            source_provider,
            source_session,
            source_agent,
            vec_str,
            created,
            updated,
        )
        # ``ON CONFLICT (id) DO NOTHING`` + the command tag is the
        # classification of fresh-vs-conflict on EVERY server version:
        # PostgreSQL reports the insert count of the statement, so a
        # fresh insert is ``INSERT 0 1`` and a conflict hit is
        # ``INSERT 0 0`` — the strings this method returns and the format
        # every other backend uses, which is what keeps the ABC contract
        # uniform across server versions.
        #
        # An earlier shape took the PostgreSQL 19 ``ON CONFLICT (id) DO
        # SELECT`` path and tried to recover the same answer from the
        # tuple header instead (``xmin``/``xmax`` against
        # ``txid_current()``). That heuristic cannot be correct: the
        # range of transaction ids around the caller also contains
        # CONCURRENT transactions, so a row a concurrent transaction
        # committed with a later xid reads as "inserted by me" (a
        # genuine conflict reported as a fresh insert — the importer
        # then counts the record and skips the idempotency comparison,
        # silently dropping different content), and xid wraparound
        # breaks the comparison outright. It is also not needed: the DO
        # NOTHING form classifies every case the live suite covers — a
        # committed older row, a row a concurrent transaction committed
        # with a later xid, a row this same transaction inserted in an
        # earlier savepoint, the same after that savepoint rolled back,
        # an insert after a delete, a barrier race between two
        # connections, and a rolled-back competing insert. The version
        # read at open() is kept for the backend's feature reporting.
        result = await conn.execute(
            insert_sql + " ON CONFLICT (id) DO NOTHING",
            *params,
        )
        if _pg_result_count(result) > 0:
            pg_tx.federation_inserted.add(memory_id)
            await _queue_federation_nats_upsert_from_db(pg_tx, memory_id)
            return "INSERT 0 1"
        return "INSERT 0 0"

    async def replace_memory_tags(
        self,
        tx: Transaction,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        conn = _postgres_tx(tx).conn
        params: list[Any] = [memory_id]
        where = ["m.id = $1", "m.deleted_at IS NULL"]
        if visibility is not None:
            clause, vis_params, _ = _render_postgres_visibility(
                visibility,
                start_idx=2,
                table_alias="m",
            )
            if clause:
                where.append(clause)
                params.extend(vis_params)
        locked = await conn.fetchrow(
            "SELECT m.id FROM memories m WHERE " + " AND ".join(where) + " FOR UPDATE",
            *params,
        )
        if locked is None:
            return False
        await conn.execute("DELETE FROM memory_tags WHERE memory_id = $1", memory_id)
        if tags:
            await conn.executemany(
                "INSERT INTO memory_tags (memory_id, tag) VALUES ($1, $2)",
                [(memory_id, tag) for tag in tags],
            )
        return True

    async def fetch_memory_tags(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, list[str]]:
        if not memory_ids:
            return {}
        rows = await _postgres_tx(tx).conn.fetch(
            "SELECT memory_id, tag FROM memory_tags WHERE memory_id = ANY($1::text[]) ORDER BY memory_id, tag",
            list(memory_ids),
        )
        result = {memory_id: [] for memory_id in memory_ids}
        for row in rows:
            result.setdefault(row["memory_id"], []).append(row["tag"])
        return result

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        """Write a precomputed embedding vector to memories.embedding for the
        given memory_id. Idempotent; no-op when embedding is empty.

        Used by the create_memory path (mnemos/api/routes/memories.py) to
        attach an embedding inline after insert, and by
        scripts/backfill_embeddings.py to fill NULL rows. The embedding
        dim must match the configured `embedding_dim` (768 by default).
        """
        if not embedding:
            return
        self._require_dim(embedding, "upsert_memory_embedding")
        vec_str = "[" + ",".join(str(float(v)) for v in embedding) + "]"
        await _postgres_tx(tx).conn.execute(
            "UPDATE memories SET embedding = $1::vector WHERE id = $2",
            vec_str,
            memory_id,
        )

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13).

        Sets ``memories.embedding`` NULL so the embedding backfill
        (which selects ``embedding IS NULL`` rows) picks the row up.
        """
        await _postgres_tx(tx).conn.execute(
            "UPDATE memories SET embedding = NULL WHERE id = $1",
            memory_id,
        )

    async def fetch_memory_content_revision(self, tx: Transaction, memory_id: str) -> str | None:
        """Read the committed content revision (stored ``content_hash``). See the ABC.

        ``content_hash`` is a STORED generated column, so this returns the
        exact value the conditional mutations fence against — no hashing
        is recomputed here.
        """
        return await _postgres_tx(tx).conn.fetchval(
            "SELECT content_hash FROM memories WHERE id = $1 AND deleted_at IS NULL",
            memory_id,
        )

    async def set_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        embedding: Sequence[float],
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector write (CROSS-T02). See the ABC contract.

        ``content_hash`` is a STORED generated column on Postgres, so it
        always reflects the committed content — the fence stays correct
        even for direct SQL writers. The fence match is read with
        ``SELECT ... FOR UPDATE`` — the exclusive row lock is held across
        the vector write, so a concurrent content update cannot commit
        between the match check and the update (no TOCTOU window).

        The result comes from that probe, not from the ``UPDATE`` command
        tag: re-applying an identical vector can report 0 affected rows,
        which must still yield ``True`` when the fence matched. The
        ``UPDATE`` carries the same fence predicate in its ``WHERE``
        clause as defense-in-depth. The row lock is held only for this
        short write transaction, never across the embedding round trip.
        """
        if not embedding:
            return False
        self._require_dim(embedding, "set_memory_embedding_if_revision")
        # Bound as ``$1::vector`` — a parameter value, not SQL text (see
        # ``_pg_vector_text``). The fence revision and id are bound too.
        vec_str = _pg_vector_text(embedding)
        conn = _postgres_tx(tx).conn
        locked = await conn.fetchrow(
            "SELECT id FROM memories WHERE id = $1 AND content_hash = $2 AND deleted_at IS NULL FOR UPDATE",
            memory_id,
            expected_revision,
        )
        if locked is None:
            return False
        await conn.execute(
            "UPDATE memories SET embedding = $1::vector WHERE id = $2 AND content_hash = $3 AND deleted_at IS NULL",
            vec_str,
            memory_id,
            expected_revision,
        )
        return True

    async def clear_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector clear (CROSS-T02). See the ABC contract.

        The fence match is read with ``SELECT ... FOR UPDATE`` (the
        exclusive row lock is held across the clear). The result comes
        from the probe, not from the ``UPDATE`` rowcount: clearing an
        already-NULL embedding affects 0 rows but is still a fence match
        and must report ``True``. The ``UPDATE`` carries the same fence
        predicate.
        """
        conn = _postgres_tx(tx).conn
        locked = await conn.fetchrow(
            "SELECT id FROM memories WHERE id = $1 AND content_hash = $2 AND deleted_at IS NULL FOR UPDATE",
            memory_id,
            expected_revision,
        )
        if locked is None:
            return False
        await conn.execute(
            "UPDATE memories SET embedding = NULL WHERE id = $1 AND content_hash = $2 AND deleted_at IS NULL",
            memory_id,
            expected_revision,
        )
        return True

    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = _postgres_tx(tx).conn
        return await conn.fetchrow(
            # verbatim_content is part of this projection on mysql/oracle/db2
            # already; postgres and sqlite were the two that omitted it. Callers
            # that compare a stored row against an inbound payload (the MPF
            # importer) need it, and without it they fall back to a second,
            # driver-specific query.
            # group_id joins the projection on every engine (mysql/oracle/db2
            # already carried it): the PINAKES compiler assembles a source's
            # permission document from the real permission columns, and a
            # projection that omits group_id would leave that document
            # undeterminable on this engine.
            "SELECT id, content, content_hash, category, subcategory, "
            "metadata, quality_rating, verbatim_content, owner_id, "
            "namespace, permission_mode, group_id, "
            "source_model, source_provider, "
            "source_session, source_agent, "
            "created, updated, archived_at, "
            "(SELECT MAX(v.version_num) FROM memory_versions v "
            "WHERE v.memory_id = memories.id AND v.branch = 'main' AND v.deleted_at IS NULL) AS pinakes_version "
            "FROM memories WHERE id = $1 AND deleted_at IS NULL",
            memory_id,
        )

    async def _write_baseline_snapshot(self, tx: Transaction, *, memory_id: str, before: Row) -> None:
        """Copy the locked row before an explicit supersession commit."""
        await _snapshot_consolidation_baselines(_postgres_tx(tx).conn, [memory_id], explicit_main=True)

    async def set_suppress_version_snapshot(self, tx: Transaction) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute("SET LOCAL mnemos.suppress_version_snapshot = '1'")

    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        conn = _postgres_tx(tx).conn
        return await conn.fetch(
            "SELECT DISTINCT memory_id FROM memory_versions WHERE memory_id = ANY($1::text[]) AND deleted_at IS NULL",
            list(memory_ids),
        )

    async def fetch_memory_head_checks(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        conn = _postgres_tx(tx).conn
        return await conn.fetch(
            """
            SELECT m.id, m.content AS memory_content,
                   mv.content AS head_content
            FROM memories m
            LEFT JOIN memory_branches b
              ON b.memory_id = m.id AND b.name = 'main'
             AND b.deleted_at IS NULL
            LEFT JOIN memory_versions mv
              ON mv.id = b.head_version_id AND mv.memory_id = m.id
             AND mv.deleted_at IS NULL
            WHERE m.id = ANY($1::text[])
              AND m.deleted_at IS NULL
            """,
            list(memory_ids),
        )

    async def fetch_memory_context(
        self,
        tx: Transaction,
        query: str,
        user: Any,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        conn = _postgres_tx(tx).conn
        try:
            # One VisibilityFilter for every scope, rendered by the shared
            # Postgres renderer -- the secret-vault subtraction is a property
            # of the filter (``exclude_namespaces``), not a hardcoded
            # predicate spliced into each branch. Root reads cross-tenant;
            # the vault rows are still subtracted because ``for_read`` sets
            # ``exclude_namespaces`` for root too.
            visibility = VisibilityFilter.for_caller(user)
            vis_clause, vis_params, next_idx = _render_postgres_visibility(visibility, start_idx=1, table_alias="m")
            q_ph = f"${next_idx}"
            lim_ph = f"${next_idx + 1}"
            where = (
                "m.deleted_at IS NULL "
                "AND m.archived_at IS NULL " + (f"AND {vis_clause} " if vis_clause else "") + f"AND ("
                f"to_tsvector('english', m.content) @@ plainto_tsquery('english', {q_ph})"
                " OR m.category IN ('solutions', 'patterns', 'decisions', 'infrastructure')"
                ")"
            )
            memories = await conn.fetch(
                f"""
                SELECT m.id, m.category, m.namespace, m.metadata, m.verbatim_content,
                       m.compressed_content AS stored_compressed_content,
                       m.content AS raw_content, v.compressed_content IS NOT NULL AS variant_used,
                       COALESCE(v.compressed_content, m.content) AS content
                FROM memories m
                LEFT JOIN memory_compressed_variants v
                    ON v.memory_id = m.id
                WHERE {where}
                ORDER BY m.updated DESC NULLS LAST
                LIMIT {lim_ph}
                """,
                *vis_params,
                query,
                limit,
            )
            logger.info("[MNEMOS] Found %s memories for query '%s...'", len(memories), query[:30])
            return [
                {
                    "id": memory["id"],
                    "content": redact_recall_text(memory),
                    "namespace": memory["namespace"],
                }
                for memory in memories
            ]
        except Exception as exc:
            logger.warning("[MNEMOS] Search failed for '%s...': %s", query[:50], exc)
            return []

    # --- v4.1 handler-through-backend impls -----------------------------------

    async def list_memories(
        self,
        tx: Transaction,
        *,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        limit: int = 20,
        offset: int = 0,
        include_archived: bool = False,
        exclude_superseded: bool = False,
        metadata_eq: Mapping[str, str] | None = None,
    ) -> tuple[list[Row], int]:
        conn = _postgres_tx(tx).conn
        where_parts: list[str] = ["deleted_at IS NULL"]
        if not include_archived:
            where_parts.append("archived_at IS NULL")
        if exclude_superseded:
            where_parts.append("consolidated_into IS NULL")
        params: list[Any] = []
        for meta_key, meta_value in normalize_metadata_eq(metadata_eq).items():
            # FB103: jsonb containment, so both the key and the value are
            # bind parameters and the gin(jsonb_path_ops) index from the
            # 0070 migration serves it. Containment only matches a *string*
            # value, which is what an exact status field always is.
            params.append(json.dumps({meta_key: meta_value}))
            where_parts.append(f"metadata @> ${len(params)}::jsonb")
        if category is not None:
            params.append(category)
            where_parts.append(f"category=${len(params)}")
        if subcategory is not None:
            params.append(subcategory)
            where_parts.append(f"subcategory=${len(params)}")
        if tags:
            params.append(list(tags))
            where_parts.append(
                "EXISTS (SELECT 1 FROM memory_tags mt "
                f"WHERE mt.memory_id = memories.id AND mt.tag = ANY(${len(params)}::text[]))"
            )
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=len(params) + 1,
        )
        if vis_clause:
            where_parts.append(vis_clause)
            params.extend(vis_params)
        where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
        select_sql = (
            f"SELECT {_MEMORY_COLS} FROM memories{where_sql} "
            f"ORDER BY created DESC, id ASC LIMIT ${len(params) + 1} OFFSET ${len(params) + 2}"
        )
        count_sql = f"SELECT COUNT(*) FROM memories{where_sql}"
        rows = await conn.fetch(select_sql, *params, limit, offset)
        total = await conn.fetchval(count_sql, *params)
        return list(rows), int(total or 0)

    async def get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
        for_update: bool = False,
        include_deleted: bool = False,
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        lock_clause = " FOR UPDATE" if for_update else ""
        deleted_clause = "" if include_deleted else " AND deleted_at IS NULL"
        archived_clause = "" if include_archived else " AND archived_at IS NULL"
        if (
            visibility.scope == VisibilityScope.ROOT_BYPASS
            and visibility.namespace is None
            and not visibility.exclude_namespaces
        ):
            return await conn.fetchrow(
                f"SELECT {_MEMORY_COLS} FROM memories WHERE id=$1{deleted_clause}{archived_clause}{lock_clause}",
                memory_id,
            )
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=2,
        )
        sql = f"SELECT {_MEMORY_COLS} FROM memories WHERE id=$1{deleted_clause}{archived_clause} AND {vis_clause}{lock_clause}"
        return await conn.fetchrow(sql, memory_id, *vis_params)

    async def get_memory_by_audit_key(
        self,
        tx: Transaction,
        audit_key: bytes,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
    ) -> Row | None:
        """Bounded audit-key lookup.

        The predicate is the first ``AUDIT_KEY_WIDTH`` bytes of
        ``sha256(convert_to(id::text, 'UTF8'))`` compared with the bound key
        (``$1::bytea``); PostgreSQL's built-in ``sha256(bytea)`` returns 32
        bytes and ``substring`` slices the leading 16. The same visibility
        predicate ``get_memory`` applies narrows the candidate set, each
        candidate id is re-hashed in Python, and only a confirmed match is
        read back through ``get_memory``.
        """
        key = audit_key_bytes(audit_key)
        if not key:
            return None
        conn = _postgres_tx(tx).conn
        where_parts = [
            "deleted_at IS NULL",
            f"substring(sha256(convert_to(id::text, 'UTF8')), 1, {AUDIT_KEY_WIDTH}) = $1::bytea",
        ]
        params: list[Any] = [key]
        if not include_archived:
            where_parts.append("archived_at IS NULL")
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=len(params) + 1,
        )
        if vis_clause:
            where_parts.append(vis_clause)
            params.extend(vis_params)
        sql = f"SELECT id FROM memories WHERE {' AND '.join(where_parts)}"
        rows = await conn.fetch(sql, *params)
        for row in rows:
            memory_id = row["id"]
            if memory_id_audit_key(memory_id) != key:
                continue
            found = await self.get_memory(tx, str(memory_id), visibility=visibility, include_archived=include_archived)
            if found is not None:
                return found
        return None

    @track_source_mutation("source-change")
    async def update_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        fields: dict[str, Any],
    ) -> Row | None:
        if not fields:
            return None
        conn = _postgres_tx(tx).conn
        # $1 = memory_id, $2.. = field values, then visibility params,
        # so update_memory writes are atomic with their authorization
        # check (folded into the WHERE on the same UPDATE).
        keys = [
            k
            for k in fields.keys()
            if k
            in {
                "content",
                "category",
                "subcategory",
                "metadata",
                "quality_rating",
                "compressed_content",
                "verbatim_content",
                "permission_mode",
                "source_model",
                "source_provider",
                "source_session",
                "source_agent",
                "group_id",
                "archived_at",
                "consolidated_into",
                "consolidated_at",
                "namespace",
                "updated",
            }
        ]
        if not keys:
            return await self.get_memory(tx, memory_id, visibility=visibility)
        mutable_keys = [col for col in keys if col != "updated"]
        set_clauses = [f"{col}=${i + 2}" for i, col in enumerate(mutable_keys)]
        values = [fields[k] for k in mutable_keys]
        explicit_updated = "updated" in keys and fields.get("updated") is not None
        if explicit_updated:
            updated = f"${len(values) + 2}::timestamptz"
            values.append(fields["updated"])
        else:
            updated = "clock_timestamp()"
        # Direct federation compares these stored timestamps across transactions.
        if not explicit_updated or persistence_nats_events.federation_nats_enabled():
            updated = f"GREATEST({updated}, updated + INTERVAL '1 microsecond')"
        set_clauses.append(f"updated={updated}")
        set_sql = ", ".join(set_clauses)
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=len(values) + 2,
        )
        if vis_clause:
            sql = (
                f"UPDATE memories SET {set_sql} "
                f"WHERE id=$1 AND deleted_at IS NULL AND {vis_clause} "
                f"RETURNING {_MEMORY_COLS}"
            )
        else:
            sql = f"UPDATE memories SET {set_sql} WHERE id=$1 AND deleted_at IS NULL RETURNING {_MEMORY_COLS}"
        if "consolidated_at" in fields:
            previous = await conn.fetchval("SELECT current_setting('mnemos.suppress_version_snapshot', true)")
            await self.set_suppress_version_snapshot(tx)
        await _note_federation_prior_state(_postgres_tx(tx), memory_id)
        row = await conn.fetchrow(sql, memory_id, *values, *vis_params)
        if "consolidated_at" in fields:
            await conn.execute("SELECT set_config('mnemos.suppress_version_snapshot', $1, true)", previous or "")
        if row is not None:
            await _queue_federation_nats_upsert_from_db(_postgres_tx(tx), memory_id)
        return row

    async def find_active_duplicate_by_content_hash(
        self,
        tx: Transaction,
        *,
        owner_id: str,
        namespace: str,
        content_hash: str,
        cross_namespace: bool = False,
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        namespace_clause = "" if cross_namespace else "AND namespace=$3"
        params: list[Any] = [owner_id, content_hash]
        if not cross_namespace:
            params.append(namespace)
        return await conn.fetchrow(
            f"""
            SELECT id, last_recalled_at
            FROM memories
            WHERE owner_id=$1
              {namespace_clause}
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
              AND content_hash=$2
            ORDER BY created ASC, id ASC
            LIMIT 1
            """,
            *params,
        )

    async def bump_recall_and_get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=2,
        )
        if vis_clause:
            sql = (
                "UPDATE memories "
                "SET recall_count = recall_count + 1, last_recalled_at = NOW() "
                f"WHERE id=$1 AND deleted_at IS NULL AND archived_at IS NULL AND {vis_clause} "
                f"RETURNING {_MEMORY_COLS}"
            )
            return await conn.fetchrow(sql, memory_id, *vis_params)
        return await conn.fetchrow(
            "UPDATE memories "
            "SET recall_count = recall_count + 1, last_recalled_at = NOW() "
            "WHERE id=$1 AND deleted_at IS NULL AND archived_at IS NULL "
            f"RETURNING {_MEMORY_COLS}",
            memory_id,
        )

    async def bump_recall_counts(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> int:
        ids = [str(memory_id) for memory_id in memory_ids]
        if not ids:
            return 0
        result = await _postgres_tx(tx).conn.execute(
            "UPDATE memories "
            "SET recall_count = COALESCE(recall_count, 0) + 1, last_recalled_at = NOW() "
            "WHERE id = ANY($1::text[]) "
            "AND deleted_at IS NULL "
            "AND archived_at IS NULL",
            ids,
        )
        return _pg_result_count(result)

    async def backfill_missing_content_hashes(
        self,
        tx: Transaction,
        *,
        batch_size: int = 500,
        apply: bool = False,
    ) -> int:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        conn = _postgres_tx(tx).conn
        if not apply:
            return int(await conn.fetchval("SELECT COUNT(*) FROM memories WHERE content_hash IS NULL") or 0)
        result = await conn.execute(
            """
            WITH candidates AS (
                SELECT id
                FROM memories
                WHERE content_hash IS NULL
                ORDER BY created ASC, id ASC
                LIMIT $1
            )
            UPDATE memories m
               SET content_hash = encode(
                       digest(
                           replace(replace(COALESCE(m.content, ''), E'\r\n', E'\n'), E'\r', E'\n'),
                           'sha256'
                       ),
                       'hex'
                   ),
                   updated = GREATEST(clock_timestamp(), m.updated + INTERVAL '1 microsecond')
              FROM candidates
             WHERE m.id = candidates.id
               AND m.content_hash IS NULL
            """,
            int(batch_size),
        )
        return _pg_result_count(result)

    async def find_duplicate_content_groups(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        fence = _eligibility.local_sweep_predicate("") or "TRUE"
        return list(
            await conn.fetch(
                f"""
            SELECT
                owner_id,
                namespace,
                content_hash,
                COUNT(*)::int AS duplicate_count,
                ARRAY_AGG(id ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC) AS memory_ids,
                (ARRAY_AGG(id ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC))[1] AS keep_id,
                (ARRAY_AGG(id ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC))[1] AS canonical_id
            FROM (
                SELECT id, owner_id, namespace, content_hash, created, quality_rating,
                       replace(replace(COALESCE(content, ''), E'\r\n', E'\n'), E'\r', E'\n') AS normalized_content
                FROM memories
                WHERE deleted_at IS NULL
                  AND archived_at IS NULL
                  AND consolidated_into IS NULL
                  AND content_hash IS NOT NULL
                  AND ($1::text IS NULL OR namespace=$1)
                  AND {fence}
            ) candidates
            GROUP BY owner_id, namespace, content_hash, normalized_content
            HAVING COUNT(*) > 1
            ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC
            """,
                namespace,
            )
        )

    async def consolidate_duplicate_memories(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        if not duplicate_ids:
            return 0
        # A replica's lifecycle belongs to its source.
        await _postgres_tx(tx).track_federation_memory_changes(set(duplicate_ids) - {canonical_id})
        fence = _eligibility.local_sweep_predicate("") or "TRUE"
        result = await _postgres_tx(tx).conn.execute(
            f"""
            UPDATE memories
            SET consolidated_into = $1,
                consolidated_at = NOW(),
                deleted_at = COALESCE(deleted_at, NOW()),
                updated = GREATEST(clock_timestamp(), updated + INTERVAL '1 microsecond')
            WHERE id = ANY($2::text[])
              AND id <> $1
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
              AND {fence}
              AND EXISTS (
                  SELECT 1 FROM memories
                  WHERE id = $1
                    AND deleted_at IS NULL
                    AND archived_at IS NULL
                    AND consolidated_into IS NULL
                    AND {fence}
              )
            """,
            canonical_id,
            list(duplicate_ids),
        )
        return _pg_result_count(result)

    @track_source_mutation("soft-delete")
    async def soft_delete_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        requested_by: str | None = None,
        requested_at: Any = None,
        request_kind: str = "admin_purge",
        reason: str | None = None,
        source: Sequence[str] | None = None,
    ) -> Row | None:
        _ = (requested_by, requested_at, request_kind, reason, source)
        conn = _postgres_tx(tx).conn
        vis_clause, vis_params, _include = _render_postgres_visibility(visibility, start_idx=2)
        await _note_federation_prior_state(_postgres_tx(tx), memory_id)
        where = f" AND {vis_clause}" if vis_clause else ""
        row = await conn.fetchrow(
            "UPDATE memories SET deleted_at = COALESCE(deleted_at, NOW()), "
            "updated = GREATEST(clock_timestamp(), updated + INTERVAL '1 microsecond') "
            f"WHERE id=$1 AND deleted_at IS NULL{where} "
            "RETURNING owner_id, namespace, id, content, category, subcategory",
            memory_id,
            *vis_params,
        )
        if row is not None:
            await _queue_federation_nats_upsert_from_db(_postgres_tx(tx), memory_id)
        return row

    @track_source_mutation("hard-delete")
    async def delete_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        requested_by: str | None = None,
        requested_at: Any = None,
        request_kind: str = "admin_purge",
        reason: str | None = None,
        source: Sequence[str] | None = None,
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=2,
        )
        target_where = "id=$1 AND deleted_at IS NULL"
        if vis_clause:
            target_where = f"{target_where} AND {vis_clause}"
        audit_start = len(vis_params) + 2
        await lock_memory_identities(tx, [memory_id])
        target = await conn.fetchrow(f"SELECT id FROM memories WHERE {target_where} FOR UPDATE", memory_id, *vis_params)
        if target is None:
            return None
        await _note_federation_prior_state(_postgres_tx(tx), memory_id)
        source = await prepare_direct_removal(tx, memory_id, removes_row=True, source=source)
        # Graph rows attached to the memory go with it; the foreign key
        # would otherwise leave them live with no memory_id.
        await conn.execute("DELETE FROM kg_triples WHERE memory_id = $1", memory_id)
        source_array = list(source) if source is not None else None
        # The delete itself carries the visibility predicate and the log row
        # is written from the rows it returns, so the record and the removal
        # always describe the same row, whatever commits alongside.
        row = await conn.fetchrow(
            f"""
            WITH removed AS (
                DELETE FROM memories
                 WHERE {target_where}
                RETURNING owner_id, namespace, id, content, category, subcategory,
                          metadata, verbatim_content, compressed_content
            ), audit AS (
                INSERT INTO deletion_log (
                    memory_id, content_hash, owner_id, namespace,
                    requested_by, requested_at, request_kind, reason, source
                )
                SELECT
                    id,
                    'not-recorded',
                    owner_id,
                    namespace,
                    ${audit_start},
                    COALESCE(${audit_start + 1}::timestamptz, NOW()),
                    ${audit_start + 2},
                    ${audit_start + 3},
                    ${audit_start + 4}::text[]
                  FROM removed
                RETURNING 1
            )
            SELECT owner_id, namespace, id, content, category, subcategory,
                   metadata, verbatim_content, compressed_content
              FROM removed
            """,
            memory_id,
            *vis_params,
            requested_by or DIRECT_DELETION_SYSTEM_ACTOR,
            requested_at,
            request_kind,
            reason,
            source_array,
        )
        if row is not None:
            await _queue_federation_nats_upsert_from_db(_postgres_tx(tx), memory_id)
        return row

    async def semantic_search(
        self,
        tx: Transaction,
        *,
        embedding: Sequence[float],
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        boost_recency: bool = False,
        recency_weight: float = 0.15,
        exclude_superseded: bool = False,
        search_trace_id: str | None = None,
        search_started_at: float | None = None,
    ) -> list[Row]:
        # Fail loudly on dim mismatches before the asyncpg cast layer
        # produces a vague DataError. Mirrors SqliteMemoryRepository.
        self._require_dim(embedding, "semantic_search")
        conn = _postgres_tx(tx).conn
        # F-8 (2026-10-31): widen the HNSW candidate window for THIS
        # query and, on pgvector >= 0.8, turn on the iterative scan.
        # Without this the extension default (``hnsw.ef_search = 40``)
        # caps the ANN candidate pool, and the tenant/category WHERE
        # clause then post-filters it -- so a query asking for 10 rows
        # can return fewer than 10. Transaction-local, so the knob does
        # not leak to the next query on a pooled connection.
        await _apply_hnsw_query_tuning(
            conn,
            limit=limit,
            pgvector_version=await self._pgvector_version_cached(conn),
        )
        # $1 is the embedding vector, used in both SELECT (for the
        # similarity score) and ORDER BY. Passing as a parameter (not
        # interpolated) eliminates injection risk from a poisoned
        # embedding response.
        vec_str = "[" + ",".join(str(float(x)) for x in embedding) + "]"
        params: list[Any] = [vec_str]
        conditions: list[str] = ["embedding IS NOT NULL", "deleted_at IS NULL"]
        if not include_archived:
            conditions.append("archived_at IS NULL")
        if exclude_superseded:
            conditions.append("consolidated_into IS NULL")
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                params.append(val)
                conditions.append(f"{col}=${len(params)}")
        space_condition, space_params = await self._vector_space_condition(tx, embedding, id_column="memories.id")
        if space_condition:
            params.extend(space_params)
            conditions.append(space_condition.replace("?", f"${len(params)}"))
        if tags:
            params.append(list(tags))
            conditions.append(
                "EXISTS (SELECT 1 FROM memory_tags mt "
                f"WHERE mt.memory_id = memories.id AND mt.tag = ANY(${len(params)}::text[]))"
            )
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=len(params) + 1,
        )
        if vis_clause:
            conditions.append(vis_clause)
            params.extend(vis_params)
        candidate_limit = limit
        if boost_recency:
            candidate_limit = max(limit, min(limit * 4, 200))
        params.append(candidate_limit)
        recency_select = ""
        if boost_recency:
            recency_select = (
                ", embedding::text AS _embedding_text, "
                "EXP(-GREATEST(EXTRACT(EPOCH FROM (timezone('UTC', now()) - "
                "COALESCE(last_recalled_at, updated, created))), 0) / "
                f"{_RECENCY_E_FOLD_SECONDS}.0) AS _recency_boost"
            )
        sql = (
            f"SELECT {_MEMORY_COLS}, 1 - (embedding <=> $1::vector) AS similarity"
            f"{recency_select} "
            "FROM memories "
            f"WHERE {' AND '.join(conditions)} "
            f"ORDER BY embedding <=> $1::vector LIMIT ${len(params)}"
        )
        rows = list(await conn.fetch(sql, *params))
        _log_search_phase(search_trace_id, search_started_at, "ann_scan")
        if not boost_recency or len(rows) <= 1:
            _log_search_phase(search_trace_id, search_started_at, "rerank")
            # Return mutable dicts, not raw asyncpg Records. The route stamps the
            # canonical semantic score onto each row only `if isinstance(r, dict)`
            # (Records are immutable and cannot be assigned to), so returning
            # Records here silently skipped the stamp -> relevance_score=0 for every
            # hit -> the semantic floor dropped all rows. Mirror the recency branch,
            # which already converts via dict(row.items()).
            return [dict(r.items()) if hasattr(r, "items") else dict(r) for r in rows[:limit]]

        candidates = [_parse_pgvector_text(row.get("_embedding_text")) for row in rows]
        recency_boost = [
            0.0
            if (row.get("superseded_by") or row.get("consolidated_into"))
            else float(row.get("_recency_boost") or 0.0)
            for row in rows
        ]
        weight_recency = max(0.0, min(1.0, float(recency_weight)))
        # Recency is an additive ordering boost, not a replacement for raw
        # semantic similarity. Keep cosine at full strength so old but very
        # strong semantic hits stay in the candidate window while recent near
        # ties can still move ahead.
        weight_cos = 1.0
        ranking = _rerank_composite(
            embedding,
            candidates,
            recency_boost,
            weight_cos,
            weight_recency,
            0,
        )
        reranked: list[Row] = []
        for idx, composite_score in ranking:
            row = rows[idx]
            enriched = dict(row.items()) if hasattr(row, "items") else dict(row)
            # Preserve the raw semantic similarity for min_score/OOD gates.
            # Recency is an ordering-only key; overwriting ``similarity``
            # would make a recent but semantically weak row bypass floors.
            enriched["_composite_score"] = composite_score
            enriched["superseded_by"] = enriched.get("superseded_by") or enriched.get("consolidated_into")
            reranked.append(enriched)
        reranked.sort(key=lambda r: bool(r.get("superseded_by") or r.get("consolidated_into")))
        _log_search_phase(search_trace_id, search_started_at, "rerank")
        return reranked[:limit]

    async def fts_search(
        self,
        tx: Transaction,
        *,
        query: str,
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        exclude_superseded: bool = False,
    ) -> list[Row]:
        # plainto_tsquery treats user input as plain text — tsquery
        # operators like |, !, & are not interpreted. Prevents tsquery
        # operator injection.
        conn = _postgres_tx(tx).conn
        clean_query = query.strip()
        # FTS path: $1=query, $2=limit, filter+visibility params at $3+
        params: list[Any] = [clean_query, limit]
        conditions: list[str] = [
            "to_tsvector('english', content) @@ plainto_tsquery('english', $1)",
            "deleted_at IS NULL",
        ]
        if not include_archived:
            conditions.append("archived_at IS NULL")
        if exclude_superseded:
            conditions.append("consolidated_into IS NULL")
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                params.append(val)
                conditions.append(f"{col}=${len(params)}")
        if tags:
            params.append(list(tags))
            conditions.append(
                "EXISTS (SELECT 1 FROM memory_tags mt "
                f"WHERE mt.memory_id = memories.id AND mt.tag = ANY(${len(params)}::text[]))"
            )
        vis_clause, vis_params, _ = _render_postgres_visibility(
            visibility,
            start_idx=len(params) + 1,
        )
        if vis_clause:
            conditions.append(vis_clause)
            params.extend(vis_params)
        sql = (
            f"SELECT {_MEMORY_COLS}, "
            "ts_rank(to_tsvector('english', content), "
            "plainto_tsquery('english', $1)) AS rank "
            "FROM memories "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY rank DESC, id ASC LIMIT $2"
        )

        async def _ilike_search() -> list[Row]:
            # % and _ in the user text are literals, not wildcards (audit F7).
            escaped = str(query).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            like_q = f"%{escaped}%"
            ilike_params: list[Any] = [like_q, limit]
            ilike_conditions: list[str] = ["content ILIKE $1 ESCAPE '\\'", "deleted_at IS NULL"]
            if not include_archived:
                ilike_conditions.append("archived_at IS NULL")
            if exclude_superseded:
                ilike_conditions.append("consolidated_into IS NULL")
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    ilike_params.append(val)
                    ilike_conditions.append(f"{col}=${len(ilike_params)}")
            if tags:
                ilike_params.append(list(tags))
                ilike_conditions.append(
                    "EXISTS (SELECT 1 FROM memory_tags mt "
                    f"WHERE mt.memory_id = memories.id AND mt.tag = ANY(${len(ilike_params)}::text[]))"
                )
            ilike_vis_clause, ilike_vis_params, _ = _render_postgres_visibility(
                visibility,
                start_idx=len(ilike_params) + 1,
            )
            if ilike_vis_clause:
                ilike_conditions.append(ilike_vis_clause)
                ilike_params.extend(ilike_vis_params)
            ilike_sql = (
                f"SELECT {_MEMORY_COLS} FROM memories "
                f"WHERE {' AND '.join(ilike_conditions)} "
                "ORDER BY created DESC, id ASC LIMIT $2"
            )
            return list(await conn.fetch(ilike_sql, *ilike_params))

        try:
            # The FTS attempt runs under a savepoint: a failed statement
            # aborts the enclosing transaction, so without the rollback to
            # the savepoint the fallback below (and every later statement
            # in the caller's transaction) would fail with
            # InFailedSQLTransactionError (audit F6).
            async with conn.transaction():
                rows = list(await conn.fetch(sql, *params))
        except Exception:
            # ILIKE fallback: same predicate shape, $1 becomes the LIKE
            # pattern, $2 still the limit, used when FTS errors (stale or
            # missing text-search config).
            return await _ilike_search()
        if rows:
            return rows
        # Zero FTS results: exact-substring searches survive stop-word /
        # tokenization misses.
        return await _ilike_search()

    async def gather_stats(self, tx: Transaction) -> MemoryStatsRow:
        conn = _postgres_tx(tx).conn
        total = await conn.fetchval("SELECT COUNT(*) FROM memories WHERE deleted_at IS NULL")
        native = await conn.fetchval(
            "SELECT COUNT(*) FROM memories WHERE federation_source IS NULL AND deleted_at IS NULL",
        )
        federated = await conn.fetchval(
            "SELECT COUNT(*) FROM memories WHERE federation_source IS NOT NULL AND deleted_at IS NULL",
        )
        peer_rows = await conn.fetch(
            "SELECT federation_source, COUNT(*) AS cnt FROM memories "
            "WHERE federation_source IS NOT NULL AND deleted_at IS NULL "
            "GROUP BY federation_source ORDER BY cnt DESC",
        )
        cat_rows = await conn.fetch(
            "SELECT category, COUNT(*) AS cnt FROM memories WHERE deleted_at IS NULL GROUP BY category",
        )
        sub_rows = await conn.fetch(
            "SELECT category, subcategory, COUNT(*) AS cnt FROM memories "
            "WHERE subcategory IS NOT NULL AND deleted_at IS NULL "
            "GROUP BY category, subcategory ORDER BY cnt DESC",
        )
        avg_quality = await conn.fetchval(
            "SELECT AVG(quality_rating) FROM memories WHERE quality_rating IS NOT NULL AND deleted_at IS NULL",
        )
        memories_by_subcategory: dict[str, dict[str, int]] = {}
        for r in sub_rows:
            memories_by_subcategory.setdefault(r["category"], {})[r["subcategory"]] = r["cnt"]
        return MemoryStatsRow(
            total_memories=int(total or 0),
            native_memories=int(native or 0),
            federated_memories=int(federated or 0),
            memories_by_peer={r["federation_source"]: r["cnt"] for r in peer_rows},
            memories_by_category={r["category"]: r["cnt"] for r in cat_rows},
            memories_by_subcategory=memories_by_subcategory,
            avg_quality_rating=float(avg_quality) if avg_quality is not None else None,
        )


class PostgresKGRepository(KGRepository):
    async def fetch_kg_triples_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        include_unattached: bool,
        hard_limit: int,
        include_secrets: bool = False,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        return await _fetch_sidecar(
            conn,
            include_secrets=include_secrets,
            table="kg_triples",
            columns=(
                "id, subject, predicate, object, subject_type, "
                "object_type, valid_from, valid_until, memory_id, "
                "confidence, created, owner_id, namespace"
            ),
            memory_id_column="memory_id",
            memory_ids=memory_ids,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
            bound_to_memories=True,
            hard_limit=hard_limit,
            null_ok=include_unattached,
        )

    async def insert_kg_triple(
        self,
        tx: Transaction,
        *,
        triple_id: str,
        subject: str,
        predicate: str,
        obj: str,
        subject_type: str | None,
        object_type: str | None,
        valid_from: Any,
        valid_until: Any,
        memory_id: str | None,
        confidence: float | None,
        created: Any,
        owner_id: str,
        namespace: str | None,
    ) -> str:
        conn = _postgres_tx(tx).conn
        return await conn.execute(
            """
            INSERT INTO kg_triples (
                id, subject, predicate, object,
                subject_type, object_type,
                valid_from, valid_until,
                memory_id, confidence, created,
                owner_id, namespace
            )
            VALUES (
                $1, $2, $3, $4,
                $5, $6,
                COALESCE($7, NOW()), $8,
                $9, COALESCE($10, 1.0),
                COALESCE($11, NOW()),
                $12, $13
            )
            ON CONFLICT (id) DO NOTHING
            """,
            triple_id,
            subject,
            predicate,
            obj,
            subject_type,
            object_type,
            valid_from,
            valid_until,
            memory_id,
            confidence,
            created,
            owner_id,
            namespace,
        )

    async def fetch_kg_triple_by_id(self, tx: Transaction, triple_id: str) -> Row | None:
        conn = _postgres_tx(tx).conn
        return await conn.fetchrow(
            "SELECT subject, predicate, object, subject_type, "
            "object_type, memory_id, confidence, owner_id, "
            "namespace, valid_from, valid_until, created "
            "FROM kg_triples WHERE id = $1 AND deleted_at IS NULL",
            triple_id,
        )

    async def fetch_kg_triples_for_page(
        self,
        tx: Transaction,
        *,
        subject: str | None,
        obj: str | None,
        predicates: Sequence[str],
        namespace: str | None,
        owner_id: str | None,
        limit: int,
        offset: int,
    ) -> tuple[list[Row], int]:
        conn = _postgres_tx(tx).conn
        conditions = ["deleted_at IS NULL"]
        params: list[Any] = []
        idx = 1
        if subject is not None:
            conditions.append(f"subject = ${idx}")
            params.append(subject)
            idx += 1
        if obj is not None:
            conditions.append(f"object = ${idx}")
            params.append(obj)
            idx += 1
        if predicates:
            placeholders = ", ".join(f"${idx + i}" for i in range(len(predicates)))
            conditions.append(f"predicate IN ({placeholders})")
            params.extend(predicates)
            idx += len(predicates)
        if namespace is not None:
            conditions.append(f"namespace = ${idx}")
            params.append(namespace)
            idx += 1
        if owner_id is not None:
            conditions.append(f"owner_id = ${idx}")
            params.append(owner_id)
            idx += 1
        where = " AND ".join(conditions)
        total = await conn.fetchval(f"SELECT COUNT(*) FROM kg_triples WHERE {where}", *params)
        rows = await conn.fetch(
            f"SELECT id, subject, predicate, object, subject_type, object_type, "
            f"valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
            f"FROM kg_triples WHERE {where} "
            f"ORDER BY valid_from ASC, created ASC, id ASC "
            f"LIMIT ${idx} OFFSET ${idx + 1}",
            *params,
            limit,
            offset,
        )
        return rows, int(total or 0)


class PostgresVersionRepository(VersionRepository):
    #: Version ids and parent references are UUID columns here and free text on
    #: the other engines; a restore maps ids of any other shape first.
    requires_uuid_ids = True
    requires_commit_hash = True
    requires_category = True

    async def fetch_memory_versions_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        hard_limit: int,
        include_secrets: bool = False,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        # ``id`` and ``parent_version_id`` are PG UUID columns; cast to
        # text so callers (and the persistence-parity tests) see the
        # same str shape SQLite returns. Without the casts asyncpg
        # decodes UUIDs as ``uuid.UUID`` instances and equality against
        # ``str(uuid)`` fails.
        return await _fetch_sidecar(
            conn,
            include_secrets=include_secrets,
            table="memory_versions",
            columns=(
                "id::text AS id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, source_provider, "
                "source_session, source_agent, snapshot_at, snapshot_by, "
                "change_type, commit_hash, "
                "parent_version_id::text AS parent_version_id, branch, "
                "merge_parents, group_id"
            ),
            memory_id_column="memory_id",
            memory_ids=memory_ids,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
            bound_to_memories=True,
            hard_limit=hard_limit,
            order_by="memory_id ASC, branch ASC, version_num ASC",
        )

    async def fetch_memory_versions_by_ids(self, tx: Transaction, version_ids: Sequence[str]) -> list[Row]:
        conn = _postgres_tx(tx).conn
        return await conn.fetch(
            "SELECT id::text AS id, memory_id, owner_id, namespace "
            "FROM memory_versions WHERE id = ANY($1::uuid[]) "
            "AND deleted_at IS NULL",
            list(version_ids),
        )

    async def insert_memory_version(
        self,
        tx: Transaction,
        *,
        version_id: str,
        memory_id: str,
        version_num: int,
        content: str,
        category: str | None,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str | None,
        owner_id: str,
        namespace: str | None,
        permission_mode: int | None,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        snapshot_at: Any,
        snapshot_by: str | None,
        change_type: str | None,
        commit_hash: str | None,
        parent_version_id: str | None,
        branch: str | None,
        merge_parents: Any,
        group_id: str | None = None,
    ) -> str:
        # Postgres stores merge_parents as uuid[]; normalize JSON text or
        # tuples to the Python list shape asyncpg expects at the repo layer.
        merge_parent_ids = [str(parent) for parent in _json_list(merge_parents)]
        if commit_hash is None:
            commit_hash = required_version_commit(memory_id, version_id)
        metadata_text = metadata_json if isinstance(metadata_json, str) else json.dumps(metadata_json)
        conn = _postgres_tx(tx).conn
        target_branch = branch or "main"
        if version_num is not None and target_branch != "main":
            # Only main has a unique index on the number. Take the lock the
            # merge and revert writers take, then look for another holder.
            await conn.execute("SELECT pg_advisory_xact_lock($1)", _branch_advisory_lock_key(memory_id, target_branch))
            holder = await conn.fetchrow(
                "SELECT 1 FROM memory_versions WHERE memory_id = $1 AND branch = $2 AND version_num = $3 "
                "AND id <> $4::uuid",
                memory_id,
                target_branch,
                version_num,
                version_id,
            )
            if holder is not None:
                return "INSERT 0 0"
        return await conn.execute(
            """
            INSERT INTO memory_versions (
                id, memory_id, version_num, content,
                category, subcategory, metadata, verbatim_content,
                owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                snapshot_at, snapshot_by, change_type,
                commit_hash, parent_version_id, branch, merge_parents, group_id
            )
            VALUES (
                $1::uuid, $2, $3, $4,
                $5, $6, $7::jsonb, $8,
                $9, $10, COALESCE($11, 600),
                $12, $13, $14, $15,
                COALESCE($16, NOW()), $17, COALESCE($18, 'create'),
                $19, $20::uuid, $21, $22::uuid[], $23
            )
            ON CONFLICT (id) DO NOTHING
            """,
            version_id,
            memory_id,
            version_num,
            content,
            category,
            subcategory,
            metadata_text,
            verbatim_content,
            owner_id,
            namespace,
            permission_mode,
            source_model,
            source_provider,
            source_session,
            source_agent,
            snapshot_at,
            snapshot_by,
            change_type,
            commit_hash,
            parent_version_id,
            target_branch,
            merge_parent_ids,
            group_id,
        )

    async def fetch_memory_version_by_id(self, tx: Transaction, version_id: str) -> Row | None:
        conn = _postgres_tx(tx).conn
        return await conn.fetchrow(
            "SELECT memory_id, owner_id, namespace, "
            "version_num, content, commit_hash, "
            "parent_version_id::text AS parent_version_id, "
            "branch, merge_parents, category, subcategory, "
            "metadata, verbatim_content, permission_mode, "
            "source_model, source_provider, source_session, "
            "source_agent, snapshot_at, snapshot_by, "
            "change_type "
            "FROM memory_versions WHERE id = $1::uuid AND deleted_at IS NULL",
            version_id,
        )

    async def list_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        # SQL moved verbatim out of ``api/routes/versions.py::list_versions``
        # (NG2-MN-018): the same per-snapshot tenancy — the snapshot's own
        # owner/namespace/permission_mode, not the live memory's — so a
        # snapshot taken while private stays hidden after a later public
        # flip. ``VisibilityFilter`` carries the envelope; the group/ACL
        # predicate is the shared ``version_visibility_predicate`` plus the
        # namespace pin, exactly as the route rendered it.
        conn = _postgres_tx(tx).conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            scope, scope_params = _version_root_exclusion(visibility, 3)
            return list(
                await conn.fetch(
                    "SELECT version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content "
                    "FROM memory_versions WHERE memory_id = $1 AND branch = $2 "
                    f"AND deleted_at IS NULL{scope} ORDER BY version_num ASC",
                    memory_id,
                    branch,
                    *scope_params,
                )
            )
        if visibility.namespace is None:
            return []
        vis_clause, vis_params = _core_version_visibility_predicate(
            visibility.user_id or "",
            list(visibility.group_ids),
            start_param_idx=3,
        )
        # Vault subtraction: honour ``exclude_namespaces`` exactly like the
        # SQLite / MySQL / Oracle / Db2 version repositories — a snapshot
        # row sitting in an excluded namespace (the secret vault) must never
        # reach a non-root caller even when the tenancy predicate matches.
        # The non-root path always pins ``namespace = <visibility.namespace>``
        # (fail-closed ``1=0``/early-return when unset), so a bare
        # ``NOT IN`` is the precise subtraction: no NULL row can pass the
        # pin, and the shared-renderer ``IS NULL OR`` form would be dead
        # code here. Placeholder numbers derive from the real args list
        # (``params``) rather than hardcoded offsets so a future
        # ``vis_params`` shape change cannot desync $N from its bind.
        params: list[Any] = [memory_id, branch, *vis_params, visibility.namespace]
        ns_ph = f"${len(params)}"
        excl = tuple(visibility.exclude_namespaces or ())
        excl_sql = ""
        if excl:
            start = len(params) + 1
            phs = ", ".join(f"${start + i}" for i in range(len(excl)))
            excl_sql = f" AND namespace NOT IN ({phs})"
            params.extend(excl)
        return list(
            await conn.fetch(
                "SELECT version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content "
                "FROM memory_versions WHERE memory_id = $1 AND branch = $2 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}{excl_sql} "
                "ORDER BY version_num ASC",
                *params,
            )
        )

    async def get_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        # SQL moved verbatim out of ``api/routes/versions.py::get_version``
        # (NG2-MN-018); same per-snapshot tenancy note as
        # :meth:`list_memory_versions`.
        conn = _postgres_tx(tx).conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            scope, scope_params = _version_root_exclusion(visibility, 4)
            return await conn.fetchrow(
                "SELECT id, memory_id, version_num, content, category, subcategory, metadata, "
                "verbatim_content, owner_id, namespace, permission_mode, "
                "source_model, source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type, commit_hash "
                "FROM memory_versions WHERE memory_id = $1 AND version_num = $2 "
                f"AND branch = $3 AND deleted_at IS NULL{scope}",
                memory_id,
                version_num,
                branch,
                *scope_params,
            )
        if visibility.namespace is None:
            return None
        vis_clause, vis_params = _core_version_visibility_predicate(
            visibility.user_id or "",
            list(visibility.group_ids),
            start_param_idx=4,
        )
        # Vault subtraction: bare ``NOT IN`` (no dead ``IS NULL`` — the
        # non-root namespace pin above already rules NULL rows out), with
        # placeholders derived from the real args list so a future
        # ``vis_params`` shape change cannot desync $N from its bind.
        params2: list[Any] = [memory_id, version_num, branch, *vis_params, visibility.namespace]
        ns_ph = f"${len(params2)}"
        excl = tuple(visibility.exclude_namespaces or ())
        excl_sql = ""
        if excl:
            start = len(params2) + 1
            phs = ", ".join(f"${start + i}" for i in range(len(excl)))
            excl_sql = f" AND namespace NOT IN ({phs})"
            params2.extend(excl)
        return await conn.fetchrow(
            "SELECT id, memory_id, version_num, content, category, subcategory, metadata, "
            "verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "snapshot_at, snapshot_by, change_type, commit_hash "
            "FROM memory_versions WHERE memory_id = $1 AND version_num = $2 AND branch = $3 "
            f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}{excl_sql}",
            *params2,
        )

    async def fetch_version_contents(
        self,
        tx: Transaction,
        memory_id: str,
        version_nums: Sequence[int],
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        # SQL moved verbatim out of ``api/routes/versions.py::diff_versions``
        # (NG2-MN-018); same per-snapshot tenancy note as
        # :meth:`list_memory_versions`.
        conn = _postgres_tx(tx).conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            scope, scope_params = _version_root_exclusion(visibility, 4)
            return list(
                await conn.fetch(
                    "SELECT version_num, content, metadata, namespace, verbatim_content FROM memory_versions "
                    "WHERE memory_id = $1 AND version_num = ANY($2::int[]) "
                    f"AND branch = $3 AND deleted_at IS NULL{scope} ORDER BY version_num ASC",
                    memory_id,
                    list(version_nums),
                    branch,
                    *scope_params,
                )
            )
        if visibility.namespace is None:
            return []
        vis_clause, vis_params = _core_version_visibility_predicate(
            visibility.user_id or "",
            list(visibility.group_ids),
            start_param_idx=4,
        )
        # Vault subtraction: bare ``NOT IN`` (no dead ``IS NULL`` — the
        # non-root namespace pin above already rules NULL rows out), with
        # placeholders derived from the real args list so a future
        # ``vis_params`` shape change cannot desync $N from its bind.
        params3: list[Any] = [
            memory_id,
            list(version_nums),
            branch,
            *vis_params,
            visibility.namespace,
        ]
        ns_ph = f"${len(params3)}"
        excl = tuple(visibility.exclude_namespaces or ())
        excl_sql = ""
        if excl:
            start = len(params3) + 1
            phs = ", ".join(f"${start + i}" for i in range(len(excl)))
            excl_sql = f" AND namespace NOT IN ({phs})"
            params3.extend(excl)
        return list(
            await conn.fetch(
                "SELECT version_num, content, metadata, namespace, verbatim_content FROM memory_versions "
                "WHERE memory_id = $1 AND version_num = ANY($2::int[]) AND branch = $3 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}{excl_sql} "
                "ORDER BY version_num ASC",
                *params3,
            )
        )


class PostgresBranchRepository(BranchPortabilityMixin, BranchRepository):
    async def create_rest_branch(self, tx, memory_id, name, from_commit, user):
        from mnemos.persistence.postgres_dag import create_rest_branch

        return await create_rest_branch(tx, memory_id, name, from_commit, user)

    async def merge_memory_branch(self, backend, tx, memory_id, source_branch, target_branch, strategy, user):
        from mnemos.persistence.postgres_dag import merge_branch

        return await merge_branch(backend, tx, memory_id, source_branch, target_branch, strategy, user)

    async def create_memory_branch(
        self,
        tx: Transaction,
        memory_id: str,
        name: str,
        from_commit: str | None,
        user: UserContext,
    ) -> dict[str, Any]:
        if not name:
            return {"success": False, "error": "Branch name required"}
        conn = _postgres_tx(tx).conn

        async def _fetch_branch_start_by_commit() -> Any | None:
            if user.role == "root":
                return await conn.fetchrow(
                    "SELECT id, commit_hash FROM memory_versions "
                    "WHERE memory_id = $1 AND commit_hash = $2 "
                    "AND deleted_at IS NULL",
                    memory_id,
                    from_commit,
                )

            vis_clause, vis_params = _core_version_visibility_predicate(
                user.user_id,
                user.group_ids,
                start_param_idx=3,
            )
            ns_ph = f"${len(vis_params) + 3}"
            return await conn.fetchrow(
                "SELECT id, commit_hash FROM memory_versions "
                "WHERE memory_id = $1 AND commit_hash = $2 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}",
                memory_id,
                from_commit,
                *vis_params,
                user.namespace,
            )

        async def _fetch_main_branch_start() -> Any | None:
            if user.role == "root":
                return await conn.fetchrow(
                    """
                    SELECT mv.id, mv.commit_hash
                    FROM memory_versions mv
                    INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
                    WHERE mv.memory_id = $1 AND mb.name = 'main'
                      AND mv.deleted_at IS NULL
                      AND mb.deleted_at IS NULL
                    """,
                    memory_id,
                )

            vis_clause, vis_params = _core_version_visibility_predicate(
                user.user_id,
                user.group_ids,
                start_param_idx=2,
                table_alias="mv",
            )
            ns_ph = f"${len(vis_params) + 2}"
            return await conn.fetchrow(
                f"""
                SELECT mv.id, mv.commit_hash
                FROM memory_versions mv
                INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
                WHERE mv.memory_id = $1 AND mb.name = 'main'
                  AND mv.deleted_at IS NULL
                  AND mb.deleted_at IS NULL
                  AND {vis_clause} AND mv.namespace = {ns_ph}
                """,
                memory_id,
                *vis_params,
                user.namespace,
            )

        async def _fetch_existing_branch() -> Any | None:
            if user.role == "root":
                return await conn.fetchrow(
                    "SELECT mb.head_version_id, mv.commit_hash "
                    "FROM memory_branches mb "
                    "INNER JOIN memory_versions mv "
                    "    ON mv.id = mb.head_version_id "
                    "   AND mv.memory_id = mb.memory_id "
                    "WHERE mb.memory_id = $1 AND mb.name = $2 "
                    "AND mb.deleted_at IS NULL AND mv.deleted_at IS NULL",
                    memory_id,
                    name,
                )

            vis_clause, vis_params = _core_version_visibility_predicate(
                user.user_id,
                user.group_ids,
                start_param_idx=3,
                table_alias="mv",
            )
            ns_ph = f"${len(vis_params) + 3}"
            return await conn.fetchrow(
                "SELECT mb.head_version_id, mv.commit_hash "
                "FROM memory_branches mb "
                "INNER JOIN memory_versions mv "
                "    ON mv.id = mb.head_version_id "
                "   AND mv.memory_id = mb.memory_id "
                f"   AND {vis_clause} "
                f"   AND mv.namespace = {ns_ph} "
                "WHERE mb.memory_id = $1 AND mb.name = $2 "
                "AND mb.deleted_at IS NULL AND mv.deleted_at IS NULL",
                memory_id,
                name,
                *vis_params,
                user.namespace,
            )

        async def _handle_existing_branch(start: Any) -> dict[str, Any]:
            existing = await _fetch_existing_branch()
            if existing is None:
                return {
                    "success": False,
                    "error": (
                        "branch exists but its head is not visible "
                        "or points at a foreign memory version; "
                        "reconciliation required"
                    ),
                }

            head_matches = existing["head_version_id"] == start["id"]
            if from_commit is None or head_matches:
                return {
                    "success": True,
                    "memory_id": memory_id,
                    "branch": name,
                    "commit_hash": existing["commit_hash"],
                    "created_by": user.user_id,
                    "idempotent": True,
                }

            return {
                "success": False,
                "error": ("branch already exists at a different head; refusing to silently move it"),
            }

        async with conn.transaction():
            # Lock the live memory row for the duration of the transaction.
            # This closes the TOCTOU between auth check and branch insert.
            if user.role == "root":
                live = await conn.fetchrow(
                    "SELECT 1 FROM memories WHERE id = $1 AND deleted_at IS NULL FOR SHARE",
                    memory_id,
                )
            else:
                live = await conn.fetchrow(
                    "SELECT 1 FROM memories WHERE id = $1 "
                    "AND deleted_at IS NULL "
                    f"AND {_eligibility.ordinary_history_sql('postgres')} "
                    "AND owner_id = $2 AND namespace = $3 FOR SHARE",
                    memory_id,
                    user.user_id,
                    user.namespace,
                )
            if not live:
                return {"success": False, "error": "Memory not found"}

            if from_commit:
                start = await _fetch_branch_start_by_commit()
                if not start:
                    return {"success": False, "error": "Commit not found"}
            else:
                start = await _fetch_main_branch_start()
                if not start:
                    return {"success": False, "error": "main branch not found"}

            inserted = await conn.fetchrow(
                """
                INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (memory_id, name) DO NOTHING
                RETURNING head_version_id
                """,
                memory_id,
                name,
                start["id"],
                user.user_id,
            )

        if inserted is None:
            return await _handle_existing_branch(start)

        return {
            "success": True,
            "memory_id": memory_id,
            "branch": name,
            "commit_hash": start["commit_hash"],
            "created_by": user.user_id,
        }

    async def delete_memory_branches_for_memories(self, tx: Transaction, memory_ids: Sequence[str]) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            "DELETE FROM memory_branches WHERE memory_id = ANY($1::text[])",
            list(memory_ids),
        )

    async def fetch_memory_branch_heads(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        params = [list(memory_ids)]
        scope = ""
        if authorized_version_uuids is not None:
            scope = "AND id = ANY($2::uuid[])"
            params.append(list(authorized_version_uuids))
        rows = await conn.fetch(
            f"""
            SELECT DISTINCT ON (memory_id, branch)
                memory_id, branch, id::text AS head_version_id, version_num,
                COUNT(*) OVER (PARTITION BY memory_id, branch, version_num) AS holders
            FROM memory_versions
            WHERE memory_id = ANY($1::text[]) {scope}
              AND deleted_at IS NULL AND version_num IS NOT NULL
            ORDER BY memory_id, branch, version_num DESC
            """,
            *params,
        )
        return checked_branch_heads(rows)

    async def upsert_memory_branch_head(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        head_version_id: Any,
    ) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            """
            INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
            VALUES ($1, $2, $3, NULL)
            ON CONFLICT (memory_id, name) DO UPDATE
            SET head_version_id = EXCLUDED.head_version_id,
                deleted_at = CASE
                    WHEN EXISTS (SELECT 1 FROM memories m WHERE m.id = EXCLUDED.memory_id AND m.deleted_at IS NULL)
                    THEN NULL ELSE memory_branches.deleted_at END
            """,
            memory_id,
            branch,
            head_version_id,
        )


class PostgresCompressionRepository(CompressionRepository):
    async def fetch_compressed_variants_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        hard_limit: int,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        return await _fetch_sidecar(
            conn,
            table="memory_compressed_variants",
            columns=(
                "memory_id, owner_id, winner_candidate_id, engine_id, "
                "engine_version, compressed_content, compressed_tokens, "
                "compression_ratio, quality_score, composite_score, "
                "scoring_profile, judge_model, selected_at"
            ),
            memory_id_column="memory_id",
            memory_ids=memory_ids,
            effective_owner=effective_owner,
            effective_ns=None,
            bound_to_memories=True,
            hard_limit=hard_limit,
        )

    async def compression_candidate_exists(
        self,
        tx: Transaction,
        *,
        candidate_id: str,
        memory_id: str,
        owner_id: str,
    ) -> bool:
        conn = _postgres_tx(tx).conn
        exists = await conn.fetchval(
            "SELECT 1 FROM memory_compression_candidates WHERE id = $1::uuid AND memory_id = $2 AND owner_id = $3",
            candidate_id,
            memory_id,
            owner_id,
        )
        return bool(exists)

    async def insert_compressed_variant(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        owner_id: str,
        winner_candidate_id: str | None,
        engine_id: str,
        engine_version: str | None,
        compressed_content: str | None,
        compressed_tokens: int | None,
        compression_ratio: float | None,
        quality_score: float | None,
        composite_score: float | None,
        scoring_profile: str | None,
        judge_model: str | None,
        selected_at: Any,
    ) -> str:
        conn = _postgres_tx(tx).conn
        return await conn.execute(
            """
            INSERT INTO memory_compressed_variants (
                memory_id, owner_id, winner_candidate_id,
                engine_id, engine_version, compressed_content,
                compressed_tokens, compression_ratio,
                quality_score, composite_score,
                scoring_profile, judge_model, selected_at
            )
            VALUES (
                $1, $2, $3::uuid,
                $4, $5, $6,
                $7, $8,
                $9, $10,
                COALESCE($11, 'balanced'), $12,
                COALESCE($13, NOW())
            )
            ON CONFLICT (memory_id) DO NOTHING
            """,
            memory_id,
            owner_id,
            winner_candidate_id,
            engine_id,
            engine_version,
            compressed_content,
            compressed_tokens,
            compression_ratio,
            quality_score,
            composite_score,
            scoring_profile,
            judge_model,
            selected_at,
        )

    async def fetch_compressed_variant_by_memory_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = _postgres_tx(tx).conn
        return await conn.fetchrow(
            "SELECT owner_id, winner_candidate_id::text "
            "AS winner_candidate_id, engine_id, "
            "engine_version, compressed_content, "
            "compressed_tokens, compression_ratio, "
            "quality_score, composite_score, "
            "scoring_profile, judge_model, selected_at "
            "FROM memory_compressed_variants "
            "WHERE memory_id = $1",
            memory_id,
        )

    async def gather_stats(self, tx: Transaction) -> CompressionStatsRow:
        conn = _postgres_tx(tx).conn
        total = (
            await conn.fetchval(
                "SELECT COUNT(*) FROM memory_compressed_variants",
            )
            or 0
        )
        avg_ratio = await conn.fetchval(
            "SELECT AVG(v.compression_ratio) FROM memory_compressed_variants v",
        )
        unreviewed = (
            await conn.fetchval(
                "SELECT COUNT(*) FROM memory_compressed_variants WHERE quality_score IS NULL",
            )
            or 0
        )
        return CompressionStatsRow(
            total_compressions=int(total),
            average_compression_ratio=float(avg_ratio) if avg_ratio is not None else None,
            unreviewed_compressions=int(unreviewed),
        )


# ── compression-queue SQL (canonical) ───────────────────────────────────────
# These are the authoritative Postgres queue statements, moved here from
# mnemos/domain/compression/worker_contest.py + mnemos/domain/admin_lifecycle_repo.py
# so the queue mechanics live behind the persistence ABC
# (CompressionQueueRepository) and run identically on every backend
# (architectural law mem_1780005765033). CHILD C rewires the worker +
# admin routes onto this repo and deletes the domain-layer copies. Semantics
# preserved verbatim (codex round-28 hardened terminalization).
_PG_DEQUEUE_SQL = """
WITH next AS (
    SELECT id
    FROM memory_compression_queue
    WHERE status = 'pending'
    ORDER BY priority DESC, enqueued_at
    FOR UPDATE SKIP LOCKED
    LIMIT $1
)
UPDATE memory_compression_queue q
SET status      = 'running',
    started_at  = NOW(),
    attempts    = q.attempts + 1
FROM next
WHERE q.id = next.id
RETURNING q.id, q.memory_id, q.owner_id, q.reason,
          q.scoring_profile, q.attempts
"""

_PG_MARK_DONE_SQL = """
UPDATE memory_compression_queue
SET status      = 'done',
    finished_at = NOW(),
    error       = NULL
WHERE id = $1::uuid
"""

_PG_MARK_FAILED_SQL = """
UPDATE memory_compression_queue
SET status      = 'failed',
    finished_at = NOW(),
    error       = $2
WHERE id = $1::uuid
"""

# Reclaim 'running' rows stranded past the stale threshold. Terminalization:
#   * attempts >= max AND error is a recorded content failure (NOT NULL,
#     not an infra_retry: breadcrumb) -> 'failed'.
#   * attempts >= max but error NULL / infra_retry: -> reset 'pending' AND
#     decrement attempts (wedged-pool path).
#   * attempts < max -> reset 'pending', attempts preserved.
_PG_SWEEP_STALE_SQL = """
WITH stale AS (
    SELECT id, attempts, error
    FROM memory_compression_queue
    WHERE status = 'running'
      AND (started_at IS NULL
           OR started_at < NOW() - ($1::int * INTERVAL '1 second'))
    FOR UPDATE SKIP LOCKED
), classified AS (
    SELECT id,
           attempts,
           error,
           (attempts >= $2
            AND error IS NOT NULL
            AND error NOT LIKE 'infra_retry:%'
           ) AS terminalize
    FROM stale
)
UPDATE memory_compression_queue q
SET status      = CASE WHEN c.terminalize THEN 'failed' ELSE 'pending' END,
    started_at  = CASE WHEN c.terminalize THEN q.started_at ELSE NULL END,
    finished_at = CASE WHEN c.terminalize THEN NOW()        ELSE NULL END,
    attempts    = CASE
                    WHEN c.terminalize THEN q.attempts
                    WHEN c.attempts >= $2 THEN GREATEST(c.attempts - 1, 0)
                    ELSE q.attempts
                  END,
    error       = CASE
                    WHEN c.terminalize
                      THEN 'stranded_running: exceeded stale threshold after '
                           || c.attempts || ' attempts'
                    WHEN c.attempts >= $2
                      THEN 'infra_retry: stale-recovered without content-failure breadcrumb'
                    ELSE NULL
                  END
FROM classified c
WHERE q.id = c.id
RETURNING q.id, q.status, c.attempts
"""


class PostgresCompressionQueueRepository(CompressionQueueRepository):
    """Postgres impl of the v3.1 compression work queue (job 019e7049
    CHILD B). Wraps the canonical queue SQL behind the ABC with NO
    behaviour change — the contest semantics are identical to the prior
    asyncpg-direct path in worker_contest.py / admin_lifecycle_repo.py.
    """

    async def enqueue_compression(
        self,
        tx: Transaction,
        *,
        memory_ids: list[str],
        reason: str,
        priority: int,
        scoring_profile: str,
    ) -> list[str]:
        if not memory_ids:
            return []
        conn = _postgres_tx(tx).conn
        known = await conn.fetch(
            "SELECT id, owner_id FROM memories WHERE id = ANY($1::text[]) AND deleted_at IS NULL",
            memory_ids,
        )
        owner_by_id = {r["id"]: r["owner_id"] for r in known}
        enqueued: list[str] = []
        for mid in memory_ids:
            if mid not in owner_by_id:
                continue
            # Dup-pending dedup: skip if this memory already has a
            # 'pending' queue row — avoids flooding the queue with
            # duplicate work for the same memory across multiple
            # enqueue calls (e.g. rapid on_write triggers).
            existing = await conn.fetchval(
                "SELECT 1 FROM memory_compression_queue WHERE memory_id = $1 AND status = 'pending' LIMIT 1",
                mid,
            )
            if existing:
                continue
            await conn.execute(
                "INSERT INTO memory_compression_queue "
                "(memory_id, owner_id, reason, priority, scoring_profile) "
                "VALUES ($1, $2, $3, $4, $5)",
                mid,
                owner_by_id[mid],
                reason,
                priority,
                scoring_profile,
            )
            enqueued.append(mid)
        return enqueued

    async def enqueue_all_compression(
        self,
        tx: Transaction,
        *,
        reason: str,
        priority: int,
        scoring_profile: str,
        category: str | None,
        only_uncompressed: bool,
        limit: int,
    ) -> int:
        conn = _postgres_tx(tx).conn
        where_parts: list[str] = ["m.deleted_at IS NULL"]
        params: list[Any] = []
        if only_uncompressed:
            where_parts.append("NOT EXISTS (SELECT 1 FROM memory_compressed_variants v WHERE v.memory_id = m.id)")
        if category is not None:
            params.append(category)
            where_parts.append(f"m.category = ${len(params)}")
        where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""

        params.extend([reason, priority, scoring_profile, limit])
        reason_idx = len(params) - 3
        priority_idx = len(params) - 2
        profile_idx = len(params) - 1
        limit_idx = len(params)

        sql = (
            "INSERT INTO memory_compression_queue "
            "(memory_id, owner_id, reason, priority, scoring_profile) "
            "SELECT m.id, m.owner_id, "
            f"${reason_idx}, ${priority_idx}, ${profile_idx} "
            f"FROM memories m{where_sql} "
            "ORDER BY LENGTH(m.content) DESC "
            f"LIMIT ${limit_idx}"
        )
        return _pg_result_count(await conn.execute(sql, *params))

    async def dequeue_compression(
        self,
        tx: Transaction,
        *,
        limit: int,
    ) -> list[Row]:
        if limit <= 0:
            return []
        conn = _postgres_tx(tx).conn
        rows = await conn.fetch(_PG_DEQUEUE_SQL, int(limit))
        out: list[Row] = []
        for r in rows:
            d = dict(r)
            d["id"] = str(d["id"])  # normalise UUID -> str for the ABC contract
            out.append(d)
        return out

    async def mark_compression_done(
        self,
        tx: Transaction,
        *,
        queue_id: str,
    ) -> None:
        await _postgres_tx(tx).conn.execute(_PG_MARK_DONE_SQL, str(queue_id))

    async def mark_compression_failed(
        self,
        tx: Transaction,
        *,
        queue_id: str,
        error: str,
    ) -> None:
        await _postgres_tx(tx).conn.execute(_PG_MARK_FAILED_SQL, str(queue_id), error)

    async def sweep_stale_compression(
        self,
        tx: Transaction,
        *,
        stale_threshold_secs: int,
        max_attempts: int,
    ) -> int:
        rows = await _postgres_tx(tx).conn.fetch(_PG_SWEEP_STALE_SQL, int(stale_threshold_secs), int(max_attempts))
        return len(rows)

    async def _count_compressed_variants(self, conn: Any) -> int:
        """Shared read-only COUNT over ``memory_compressed_variants``.

        ``-1`` when the table is absent (pre-v3.1 schema) — the ABC
        contract says report inability, never a fabricated zero.
        Only asyncpg's ``UndefinedTableError`` (SQLSTATE 42P01)
        maps to the sentinel; every other error (connection loss,
        timeout) propagates so the caller sees a genuine
        infrastructure failure.
        """
        try:
            count = await conn.fetchval("SELECT COUNT(*) FROM memory_compressed_variants")
        except asyncpg.UndefinedTableError:
            return -1
        return int(count or 0)

    async def get_queue_stats(self, tx: Transaction) -> dict[str, int]:
        """Postgres stats snapshot for the v3.5 distillation worker.

        Two SELECTs inside the supplied ``tx`` (one for the queue status
        aggregates, one for the variant count). Mirrors the raw-SQL
        shape the prior log_stats() used so the values match exactly;
        ``log_stats()`` consumes every key in the returned dict.
        """
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(CASE WHEN status = 'pending' THEN 1 END) AS pending,
                COUNT(CASE WHEN status = 'running' THEN 1 END) AS running,
                COUNT(CASE WHEN status = 'done' THEN 1 END) AS done,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) AS failed
            FROM memory_compression_queue
            """
        )
        # The snapshot's ``variants`` field keeps the pre-F-15 contract:
        # a non-negative int consumed by distillation-worker monitoring.
        # A missing ``memory_compressed_variants`` table (pre-v3.1
        # schema) is indistinguishable from an empty one for monitoring
        # purposes, so it reports 0 here. The ``-1`` absence sentinel is
        # reserved for the dedicated ``get_compressed_variants_count``
        # ABC read (F-15), which MUST report inability instead of
        # fabricating a zero.
        variants = max(await self._count_compressed_variants(conn), 0)
        return {
            "total": int(row["total"] or 0),
            "pending": int(row["pending"] or 0),
            "running": int(row["running"] or 0),
            "done": int(row["done"] or 0),
            "failed": int(row["failed"] or 0),
            "variants": variants,
        }

    async def get_compressed_variants_count(self, tx: Transaction) -> int:
        """F-15 read-only variant count for the admin status route.

        Single SELECT; no write path. Returns ``-1`` when the
        ``memory_compressed_variants`` table is absent (pre-v3.1
        schema) instead of fabricating a zero — the route maps that
        to ``null`` with a reason per the ABC contract.
        """
        return await self._count_compressed_variants(_postgres_tx(tx).conn)


class PostgresWebhookRepository(WebhookRepository):
    async def insert_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str | None = None,
        url: str,
        events: Sequence[str],
        secret: str | None = None,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> str:
        subscription_id = subscription_id or str(uuid.uuid4())
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO webhook_subscriptions (id, url, events, secret, owner_id, namespace)
            VALUES ($1::uuid, $2, $3::text[], $4, $5, $6)
            """,
            subscription_id,
            url,
            list(events),
            secret or "",
            owner_id,
            namespace,
        )
        return subscription_id

    async def dispatch_event(
        self,
        tx: Transaction,
        event_type: str,
        payload: dict[str, Any],
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> list[WebhookDeliveryIntent]:
        conn = _postgres_tx(tx).conn
        query = """
            SELECT id, url, owner_id, namespace
            FROM webhook_subscriptions
            WHERE NOT revoked AND $1 = ANY(events)
        """
        args: list[Any] = [event_type]
        if owner_id is not None:
            args.append(owner_id)
            query += f" AND owner_id = ${len(args)}"
        if namespace is not None:
            args.append(namespace)
            query += f" AND namespace = ${len(args)}"
        subscriptions = await conn.fetch(query, *args)
        body = json.dumps(
            {"event": event_type, "timestamp": datetime.now(timezone.utc).isoformat(), "data": payload},
            separators=(",", ":"),
            sort_keys=True,
        )
        body_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()
        intents: list[WebhookDeliveryIntent] = []
        for sub in subscriptions:
            delivery_id = str(uuid.uuid4())
            await conn.execute(
                """
                INSERT INTO webhook_deliveries
                  (id, subscription_id, event_type, payload, payload_hash, status, writer_revision)
                VALUES ($1::uuid, $2, $3, $4, $5, 'pending', $6)
                """,
                delivery_id,
                sub["id"],
                event_type,
                body,
                body_hash,
                webhook_constants.NEW_CODE_WRITER_REVISION,
            )
            intents.append(
                WebhookDeliveryIntent(
                    delivery_id=delivery_id,
                    subscription_id=str(sub["id"]),
                    url=sub["url"],
                    namespace=sub["namespace"],
                    owner_id=sub["owner_id"],
                )
            )
        return intents

    async def fetch_deliveries(self, tx: Transaction, subscription_id: str | None = None) -> list[Row]:
        if subscription_id is None:
            return await _postgres_tx(tx).conn.fetch("SELECT * FROM webhook_deliveries ORDER BY created ASC, id ASC")
        return await _postgres_tx(tx).conn.fetch(
            "SELECT * FROM webhook_deliveries WHERE subscription_id = $1::uuid ORDER BY created ASC, id ASC",
            subscription_id,
        )

    # ------------------------------------------------------------------
    # Backend-neutral WebhookRepository (item 3)
    #
    # Every method below mirrors the raw SQL already used by the live
    # ``mnemos/webhooks/{lease,chain,finalize,workers,repair}.py`` modules
    # so the ABC surface and the live worker agree on the same schema and
    # invariants until item 7 wires the worker through the ABC.  No new
    # behavior is introduced here.
    # ------------------------------------------------------------------

    async def create_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        url: str,
        events: Sequence[str],
        secret: str,
        description: str | None,
        owner_id: str,
        namespace: str,
    ) -> WebhookSubscriptionRecord:
        row = await _postgres_tx(tx).conn.fetchrow(
            """
            INSERT INTO webhook_subscriptions
              (id, url, events, secret, description, owner_id, namespace)
            VALUES ($1::uuid, $2, $3::text[], $4, $5, $6, $7)
            RETURNING id, url, events, description, owner_id, namespace,
                      created, revoked, revoked_at
            """,
            subscription_id,
            url,
            list(events),
            secret,
            description,
            owner_id,
            namespace,
        )
        return _row_to_subscription(row)

    async def list_subscriptions(
        self,
        tx: Transaction,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
    ) -> list[WebhookSubscriptionRecord]:
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "list_subscriptions requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _postgres_tx(tx).conn
        conditions: list[str] = []
        args: list[Any] = []
        if not include_revoked:
            conditions.append("NOT revoked")
        if owner_id is not None:
            args.append(owner_id)
            conditions.append(f"owner_id = ${len(args)}")
            assert namespace is not None  # guarded above
            args.append(namespace)
            conditions.append(f"namespace = ${len(args)}")
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        args.append(int(limit))
        limit_clause = f"LIMIT ${len(args)}"
        rows = await conn.fetch(
            f"""
            SELECT id, url, events, description, owner_id, namespace,
                   created, revoked, revoked_at
            FROM webhook_subscriptions
            {where}
            ORDER BY created DESC, id ASC
            {limit_clause}
            """,
            *args,
        )
        return [_row_to_subscription(row) for row in rows]

    async def list_subscriptions_page(
        self,
        tx: Transaction,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
        after: WebhookSubscriptionCursor | None = None,
    ) -> list[WebhookSubscriptionRecord]:
        """Bounded keyset page of newest subscriptions.

        ``created`` is a ``TIMESTAMPTZ`` column here, so the keyset
        compares instants directly. The listing order is ``created DESC,
        id ASC``; "strictly after the cursor" therefore means an older
        ``created``, or the same ``created`` with a greater ``id``.

        The cursor's ``created`` is bound as an aware UTC instant. A
        naive value is read as UTC rather than as a local wall clock, so
        the comparison stays in one domain.
        """
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "list_subscriptions_page requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _postgres_tx(tx).conn
        conditions: list[str] = []
        args: list[Any] = []
        if not include_revoked:
            conditions.append("NOT revoked")
        if owner_id is not None:
            args.append(owner_id)
            conditions.append(f"owner_id = ${len(args)}")
            assert namespace is not None  # guarded above
            args.append(namespace)
            conditions.append(f"namespace = ${len(args)}")
        if after is not None:
            cursor_ts = _postgres_webhook_cursor_instant(after.created)
            args.append(cursor_ts)
            older = f"created < ${len(args)}"
            args.append(cursor_ts)
            args.append(after.id)
            conditions.append(f"({older} OR (created = ${len(args) - 1} AND id > ${len(args)}))")
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        args.append(int(limit))
        limit_clause = f"LIMIT ${len(args)}"
        rows = await conn.fetch(
            f"""
            SELECT id, url, events, description, owner_id, namespace,
                   created, revoked, revoked_at
            FROM webhook_subscriptions
            {where}
            ORDER BY created DESC, id ASC
            {limit_clause}
            """,
            *args,
        )
        return [_row_to_subscription(row) for row in rows]

    async def get_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> WebhookSubscriptionRecord | None:
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "get_subscription requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _postgres_tx(tx).conn
        conditions = ["id = $1::uuid"]
        args: list[Any] = [subscription_id]
        if owner_id is not None:
            assert namespace is not None  # guarded above
            args.append(owner_id)
            args.append(namespace)
            conditions.append(f"owner_id = ${len(args) - 1}")
            conditions.append(f"namespace = ${len(args)}")
        row = await conn.fetchrow(
            f"""
            SELECT id, url, events, description, owner_id, namespace,
                   created, revoked, revoked_at
            FROM webhook_subscriptions
            WHERE {" AND ".join(conditions)}
            """,
            *args,
        )
        return _row_to_subscription(row) if row is not None else None

    async def revoke_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> bool:
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "revoke_subscription requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _postgres_tx(tx).conn
        conditions = ["id = $1::uuid", "NOT revoked"]
        args: list[Any] = [subscription_id]
        if owner_id is not None:
            assert namespace is not None  # guarded above
            args.append(owner_id)
            args.append(namespace)
            conditions.append(f"owner_id = ${len(args) - 1}")
            conditions.append(f"namespace = ${len(args)}")
        row = await conn.fetchrow(
            f"""
            UPDATE webhook_subscriptions
            SET revoked = TRUE,
                revoked_at = clock_timestamp()
            WHERE {" AND ".join(conditions)}
            RETURNING id
            """,
            *args,
        )
        return row is not None

    async def list_deliveries(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
        limit: int,
    ) -> list[WebhookDeliveryRecord]:
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "list_deliveries requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _postgres_tx(tx).conn
        args: list[Any] = [subscription_id]
        scope_clause = ""
        if owner_id is not None:
            assert namespace is not None  # guarded above
            args.append(owner_id)
            args.append(namespace)
            scope_clause = f" AND s.owner_id = ${len(args) - 1} AND s.namespace = ${len(args)}"
        args.append(int(limit))
        rows = await conn.fetch(
            f"""
            SELECT d.id, d.subscription_id, d.event_type, d.payload,
                   d.payload_hash, d.attempt_num, d.status,
                   d.response_status, d.response_body, d.error,
                   d.scheduled_at, d.delivered_at, d.created,
                   d.status_updated_at, d.superseded,
                   d.lease_token, d.lease_expires_at, d.writer_revision
            FROM webhook_deliveries d
            JOIN webhook_subscriptions s ON s.id = d.subscription_id
            WHERE d.subscription_id = $1::uuid{scope_clause}
            ORDER BY d.created DESC, d.id ASC
            LIMIT ${len(args)}
            """,
            *args,
        )
        return [_row_to_delivery(row) for row in rows]

    async def claim_delivery(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> WebhookDeliveryClaim | None:
        """Mirror of ``webhook_lease._claim_delivery`` (lease.py:18-101)."""
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _postgres_tx(tx).conn
        claimed = await conn.fetchrow(
            """
            UPDATE webhook_deliveries d
            SET lease_token=$2::uuid,
                lease_expires_at=claim_clock.claim_now + ($3::int * INTERVAL '1 second'),
                status=CASE WHEN d.status = 'pending' THEN 'retrying' ELSE d.status END
            FROM webhook_subscriptions s,
                 (SELECT clock_timestamp() AS claim_now) claim_clock
            WHERE s.id = d.subscription_id
              AND d.id=$1::uuid
              AND d.scheduled_at <= claim_clock.claim_now
              AND d.attempt_num <= $4
              AND NOT d.superseded
              AND d.status IN ('pending', 'retrying')
              AND (d.lease_token IS NULL OR d.lease_expires_at < claim_clock.claim_now)
              AND d.writer_revision = $5
              AND (
                d.status = 'pending'
                OR (
                  d.status = 'retrying'
                  AND NOT EXISTS (
                    SELECT 1
                    FROM webhook_deliveries newer
                    WHERE newer.subscription_id = d.subscription_id
                      AND newer.event_type = d.event_type
                      AND newer.payload_hash = d.payload_hash
                      AND newer.attempt_num > d.attempt_num
                  )
                )
              )
            RETURNING d.id, d.subscription_id, d.event_type, d.payload,
                      d.payload_hash, d.attempt_num, d.status,
                      d.lease_expires_at, claim_clock.claim_now AS claim_db_now,
                      s.url, s.secret, s.revoked, s.owner_id, s.namespace,
                      d.response_status, d.response_body, d.error,
                      d.scheduled_at, d.delivered_at, d.created,
                      d.status_updated_at, d.superseded, d.writer_revision
            """,
            delivery_id,
            lease_token,
            lease_seconds,
            max_attempts,
            writer_revision,
        )
        if claimed is None:
            return None
        return _row_to_claim(claimed, lease_token)

    async def claim_due_deliveries(
        self,
        tx: Transaction,
        *,
        lease_token: str,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> list[WebhookDeliveryClaim]:
        """Mirror of ``workers._claim_recoverable_deliveries`` (workers.py:99-179).

        ``SKIP LOCKED`` keeps competing recovery workers from claiming the
        same row. The CTE ranks due, lease-free, non-superseded attempts
        ordered by oldest scheduled_at first and updates the chosen rows in
        the same statement.
        """
        if limit <= 0:
            return []
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _postgres_tx(tx).conn
        rows = await conn.fetch(
            """
            WITH claim_clock AS (
              SELECT clock_timestamp() AS claim_now
            ),
            recoverable AS (
              SELECT d.id
              FROM webhook_deliveries d, claim_clock
              WHERE d.scheduled_at <= claim_clock.claim_now
                AND d.attempt_num <= $1
                AND d.status NOT IN ('succeeded', 'abandoned')
                AND NOT d.superseded
                AND d.status IN ('pending', 'retrying')
                AND (d.lease_token IS NULL OR d.lease_expires_at < claim_clock.claim_now)
                AND d.writer_revision = $5
                AND NOT EXISTS (
                  SELECT 1
                  FROM webhook_deliveries peer
                  WHERE peer.subscription_id = d.subscription_id
                    AND peer.event_type = d.event_type
                    AND peer.payload_hash = d.payload_hash
                    AND peer.status = 'succeeded'
                )
                AND (
                  d.status = 'pending'
                  OR (
                    d.status = 'retrying'
                    AND NOT EXISTS (
                      SELECT 1
                      FROM webhook_deliveries newer
                      WHERE newer.subscription_id = d.subscription_id
                        AND newer.event_type = d.event_type
                        AND newer.payload_hash = d.payload_hash
                        AND newer.attempt_num > d.attempt_num
                    )
                  )
                )
              ORDER BY d.scheduled_at
              LIMIT $3
              FOR UPDATE SKIP LOCKED
            )
            UPDATE webhook_deliveries d
            SET lease_token=$2::uuid,
                lease_expires_at=claim_clock.claim_now + ($4::int * INTERVAL '1 second'),
                status=CASE WHEN d.status = 'pending' THEN 'retrying' ELSE d.status END
            FROM recoverable, webhook_subscriptions s, claim_clock
            WHERE d.id = recoverable.id
              AND s.id = d.subscription_id
            RETURNING d.id, d.subscription_id, d.event_type, d.payload,
                      d.payload_hash, d.attempt_num, d.status,
                      d.lease_expires_at, claim_clock.claim_now AS claim_db_now,
                      $2::uuid AS lease_token,
                      s.url, s.secret, s.revoked, s.owner_id, s.namespace,
                      d.response_status, d.response_body, d.error,
                      d.scheduled_at, d.delivered_at, d.created,
                      d.status_updated_at, d.superseded, d.writer_revision
            """,
            max_attempts,
            lease_token,
            limit,
            lease_seconds,
            writer_revision,
        )
        return [_row_to_claim(row, lease_token) for row in rows]

    async def guard_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        """Mirror of ``lease._guard_preclaimed_delivery_before_send``
        (lease.py:104-138) plus the matching release when guards fail.
        """
        conn = _postgres_tx(tx).conn
        delivery = await conn.fetchrow(
            """
            SELECT d.id, d.subscription_id, d.event_type, d.payload,
                   d.payload_hash, d.attempt_num
            FROM webhook_deliveries d
            WHERE d.id = $1::uuid
            """,
            delivery_id,
        )
        if delivery is None:
            return False
        await _lock_delivery_chain(conn, delivery)

        # owned & live (lease + status + not superseded)?
        is_live = await conn.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM webhook_deliveries
              WHERE id=$1::uuid
                AND lease_token=$2::uuid
                AND lease_expires_at > clock_timestamp()
                AND status IN ('pending', 'retrying')
                AND NOT superseded
            )
            """,
            delivery_id,
            lease_token,
        )
        if not is_live:
            return False

        # any chain peer already succeeded?
        peer_succeeded = await conn.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM webhook_deliveries peer
              WHERE peer.subscription_id = $1
                AND peer.event_type = $2
                AND peer.payload_hash = $3
                AND peer.status = 'succeeded'
                AND peer.id <> $4::uuid
            )
            """,
            delivery["subscription_id"],
            delivery["event_type"],
            delivery["payload_hash"],
            delivery_id,
        )
        if peer_succeeded:
            await conn.execute(
                """
                UPDATE webhook_deliveries
                SET status='abandoned',
                    superseded=TRUE,
                    response_status=NULL,
                    response_body=NULL,
                    error='succeeded-chain-peer-before-send',
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND lease_expires_at > clock_timestamp()
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                """,
                delivery_id,
                lease_token,
            )
            return False

        # any live newer attempt owns the forward direction?
        live_successor = await conn.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM webhook_deliveries newer
              WHERE newer.subscription_id = $1
                AND newer.event_type = $2
                AND newer.payload_hash = $3
                AND newer.attempt_num > $4
                AND newer.status IN ('pending', 'retrying')
                AND NOT newer.superseded
            )
            """,
            delivery["subscription_id"],
            delivery["event_type"],
            delivery["payload_hash"],
            delivery["attempt_num"],
        )
        if live_successor:
            await conn.execute(
                """
                UPDATE webhook_deliveries
                SET status='abandoned',
                    superseded=TRUE,
                    status_updated_at=clock_timestamp(),
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND lease_expires_at > clock_timestamp()
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                """,
                delivery_id,
                lease_token,
            )
            return False

        return True

    async def release_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        """Mirror of ``lease._release_owned_lease_for_reclaim`` (lease.py:185-207)."""
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            """
            UPDATE webhook_deliveries
            SET lease_token=NULL,
                lease_expires_at=NULL
            WHERE id=$1::uuid
              AND lease_token=$2::uuid
            RETURNING id, status, superseded
            """,
            delivery_id,
            lease_token,
        )
        if row is None:
            return False
        if row["status"] not in ("pending", "retrying"):
            return False
        if row["superseded"]:
            return False
        return True

    async def finalize_delivery(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
        outcome: WebhookDeliveryOutcome,
        max_attempts: int,
        backoff_schedule: Sequence[int],
    ) -> WebhookFinalizationResult:
        """Atomic per-attempt finalization that converges the retry chain.

        Mirrors ``finalize._finalize_delivery_row`` / ``_commit_successful_delivery_row``
        with the same SQL the live ``mnemos/webhooks/`` subsystem runs
        against the same schema. ``max_attempts`` and ``backoff_schedule``
        are validated up front per the ABC contract.
        """
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        backoff_list = list(backoff_schedule)
        if len(backoff_list) < max_attempts - 1:
            raise ValueError(
                f"backoff_schedule must contain at least max_attempts-1 "
                f"({max_attempts - 1}) entries; got {len(backoff_list)}"
            )
        if any(delay <= 0 for delay in backoff_list):
            raise ValueError("backoff_schedule must contain positive delays")

        conn = _postgres_tx(tx).conn

        # Load the row under the chain lock so concurrent finalize calls
        # serialise per (subscription, event_type, payload_hash).
        delivery = await conn.fetchrow(
            """
            SELECT d.id, d.subscription_id, d.event_type, d.payload,
                   d.payload_hash, d.attempt_num, d.status,
                   s.url, s.secret, s.revoked, s.owner_id, s.namespace
            FROM webhook_deliveries d
            JOIN webhook_subscriptions s ON s.id = d.subscription_id
            WHERE d.id = $1::uuid
            """,
            delivery_id,
        )
        if delivery is None:
            return WebhookFinalizationResult(applied=False)

        await _lock_delivery_chain(conn, delivery)

        # ------- Success path (2xx) -------
        if outcome.succeeded:
            # Succeeded-chain unique index ensures only one canonical success
            # row exists. A racing writer's success INSERT may have already
            # won; converge via the same ``abandon_owned_after_peer`` path
            # the live worker uses (finalize.py:_finalize_successful_delivery_row).
            peer_succeeded = await conn.fetchval(
                """
                SELECT EXISTS (
                  SELECT 1
                  FROM webhook_deliveries peer
                  WHERE peer.subscription_id = $1
                    AND peer.event_type = $2
                    AND peer.payload_hash = $3
                    AND peer.status = 'succeeded'
                    AND peer.id <> $4::uuid
                )
                """,
                delivery["subscription_id"],
                delivery["event_type"],
                delivery["payload_hash"],
                delivery_id,
            )
            if peer_succeeded:
                row = await conn.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status='abandoned',
                        superseded=TRUE,
                        response_status=$3,
                        response_body=$4,
                        error=$5,
                        lease_token=NULL,
                        lease_expires_at=NULL
                    WHERE id=$1::uuid
                      AND lease_token=$2::uuid
                      AND status IN ('pending', 'retrying')
                      AND NOT superseded
                    """,
                    delivery_id,
                    lease_token,
                    outcome.response_status,
                    outcome.response_body,
                    outcome.error,
                )
                return WebhookFinalizationResult(
                    applied=_pg_result_count(row) > 0,
                    status="abandoned",
                )

            # Atomic success UPDATE (matches finalize._commit_successful_delivery_row
            # UPDATE body).
            row = await conn.fetchrow(
                """
                UPDATE webhook_deliveries
                SET status='succeeded',
                    superseded=FALSE,
                    response_status=$3,
                    response_body=$4,
                    error=NULL,
                    delivered_at=clock_timestamp(),
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                RETURNING id
                """,
                delivery_id,
                lease_token,
                outcome.response_status,
                outcome.response_body,
            )
            if row is None:
                # Lease/token mismatch (already terminal). Mirror the live
                # worker's fallback: try to converge as a duplicate-success
                # abandonment, otherwise clear the stale lease.
                abandoned = await conn.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status='abandoned',
                        superseded=TRUE,
                        response_status=$3,
                        response_body=$4,
                        error=$5,
                        lease_token=NULL,
                        lease_expires_at=NULL
                    WHERE id=$1::uuid
                      AND lease_token=$2::uuid
                      AND status IN ('pending', 'retrying')
                      AND NOT superseded
                    """,
                    delivery_id,
                    lease_token,
                    outcome.response_status,
                    outcome.response_body,
                    outcome.error,
                )
                if _pg_result_count(abandoned) > 0:
                    return WebhookFinalizationResult(
                        applied=True,
                        status="abandoned",
                    )
                await conn.execute(
                    """
                    UPDATE webhook_deliveries
                    SET lease_token=NULL,
                        lease_expires_at=NULL
                    WHERE id=$1::uuid
                      AND lease_token=$2::uuid
                    """,
                    delivery_id,
                    lease_token,
                )
                return WebhookFinalizationResult(applied=False)

            # Abandon free live successors that this success makes obsolete.
            successors = await conn.fetch(
                """
                SELECT newer.id
                FROM webhook_deliveries newer
                WHERE newer.subscription_id = $1
                  AND newer.event_type = $2
                  AND newer.payload_hash = $3
                  AND newer.attempt_num > $4
                  AND newer.status IN ('pending', 'retrying')
                  AND NOT newer.superseded
                  AND (newer.lease_token IS NULL OR newer.lease_expires_at < clock_timestamp())
                ORDER BY newer.attempt_num ASC
                """,
                delivery["subscription_id"],
                delivery["event_type"],
                delivery["payload_hash"],
                delivery["attempt_num"],
            )
            for successor in successors:
                await conn.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status='abandoned',
                        superseded=TRUE,
                        status_updated_at=clock_timestamp(),
                        lease_token=NULL,
                        lease_expires_at=NULL
                    WHERE id=$1::uuid
                      AND status IN ('pending', 'retrying')
                      AND NOT superseded
                      AND (lease_token IS NULL OR lease_expires_at < clock_timestamp())
                    """,
                    str(successor["id"]),
                )
            return WebhookFinalizationResult(
                applied=True,
                status="succeeded",
            )

        # ------- Failure path -------
        # Revoked subscription -> abandoned, no successor.
        if delivery["revoked"]:
            row = await conn.fetchrow(
                """
                UPDATE webhook_deliveries
                SET status='abandoned',
                    superseded=FALSE,
                    error='subscription revoked',
                    delivered_at=clock_timestamp(),
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND lease_expires_at >= clock_timestamp()
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                RETURNING id
                """,
                delivery_id,
                lease_token,
            )
            return WebhookFinalizationResult(
                applied=row is not None,
                status="abandoned" if row is not None else None,
            )

        # Chain already converged by another writer.
        peer_succeeded = await conn.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM webhook_deliveries peer
              WHERE peer.subscription_id = $1
                AND peer.event_type = $2
                AND peer.payload_hash = $3
                AND peer.status = 'succeeded'
                AND peer.id <> $4::uuid
            )
            """,
            delivery["subscription_id"],
            delivery["event_type"],
            delivery["payload_hash"],
            delivery_id,
        )
        if peer_succeeded:
            row = await conn.execute(
                """
                UPDATE webhook_deliveries
                SET status='abandoned',
                    superseded=TRUE,
                    response_status=$3,
                    response_body=$4,
                    error=$5,
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND lease_expires_at >= clock_timestamp()
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                """,
                delivery_id,
                lease_token,
                outcome.response_status,
                outcome.response_body,
                outcome.error,
            )
            return WebhookFinalizationResult(
                applied=_pg_result_count(row) > 0,
                status="abandoned",
            )

        next_attempt = delivery["attempt_num"] + 1
        if next_attempt > max_attempts:
            row = await conn.fetchrow(
                """
                UPDATE webhook_deliveries
                SET status='abandoned',
                    superseded=FALSE,
                    response_status=$3,
                    response_body=$4,
                    error=$5,
                    delivered_at=clock_timestamp(),
                    lease_token=NULL,
                    lease_expires_at=NULL
                WHERE id=$1::uuid
                  AND lease_token=$2::uuid
                  AND lease_expires_at >= clock_timestamp()
                  AND status IN ('pending', 'retrying')
                  AND NOT superseded
                RETURNING id
                """,
                delivery_id,
                lease_token,
                outcome.response_status,
                outcome.response_body,
                outcome.error,
            )
            return WebhookFinalizationResult(
                applied=row is not None,
                status="abandoned" if row is not None else None,
            )

        # Retryable failure: terminalize owned attempt, then enqueue
        # at most one successor at the configured backoff time.
        backoff_seconds = backoff_list[delivery["attempt_num"] - 1]
        successor_exists = await conn.fetchval(
            """
            SELECT EXISTS (
              SELECT 1
              FROM webhook_deliveries newer
              WHERE newer.subscription_id = $1
                AND newer.event_type = $2
                AND newer.payload_hash = $3
                AND newer.attempt_num > $4
            )
            """,
            delivery["subscription_id"],
            delivery["event_type"],
            delivery["payload_hash"],
            delivery["attempt_num"],
        )
        finalized = await conn.fetchrow(
            """
            UPDATE webhook_deliveries
            SET status='abandoned',
                superseded=TRUE,
                response_status=$3,
                response_body=$4,
                error=$5,
                lease_token=NULL,
                lease_expires_at=NULL
            WHERE id=$1::uuid
              AND lease_token=$2::uuid
              AND lease_expires_at >= clock_timestamp()
              AND status IN ('pending', 'retrying')
              AND NOT superseded
            RETURNING id
            """,
            delivery_id,
            lease_token,
            outcome.response_status,
            outcome.response_body,
            outcome.error,
        )
        if finalized is None:
            return WebhookFinalizationResult(applied=False)

        successor_id: str | None = None
        if not successor_exists:
            scheduled_at = datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
            inserted = await conn.fetchrow(
                """
                INSERT INTO webhook_deliveries
                  (subscription_id, event_type, payload, payload_hash,
                   attempt_num, status, scheduled_at, writer_revision)
                VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7)
                ON CONFLICT (subscription_id, event_type, payload_hash, attempt_num)
                  WHERE status IN ('pending', 'retrying') AND NOT superseded
                DO NOTHING
                RETURNING id
                """,
                delivery["subscription_id"],
                delivery["event_type"],
                delivery["payload"],
                delivery["payload_hash"],
                next_attempt,
                scheduled_at,
                webhook_constants.NEW_CODE_WRITER_REVISION,
            )
            if inserted is not None:
                successor_id = str(inserted["id"])
        return WebhookFinalizationResult(
            applied=True,
            status="abandoned",
            successor_delivery_id=successor_id,
        )

    async def store_delivery_response_body(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        response_body: str,
    ) -> bool:
        """Mirror of ``finalize._persist_response_body_for_audit`` (finalize.py:391-415)."""
        conn = _postgres_tx(tx).conn
        row = await conn.execute(
            """
            UPDATE webhook_deliveries
            SET response_body=$2
            WHERE id=$1::uuid
            """,
            delivery_id,
            response_body,
        )
        return _pg_result_count(row) > 0

    async def repair_delivery_chains(self, tx: Transaction) -> int:
        """Mirror of ``repair.WEBHOOK_RETRY_SUCCESSOR_REPAIR_SQL``
        (repair.py:10-37). Returns the number of rows changed.
        """
        conn = _postgres_tx(tx).conn
        result = await conn.execute(
            """
            UPDATE webhook_deliveries d
            SET status = 'abandoned',
                superseded = TRUE,
                status_updated_at = clock_timestamp(),
                lease_token = NULL,
                lease_expires_at = NULL
            WHERE d.status IN ('pending', 'retrying')
              AND (d.lease_token IS NULL OR d.lease_expires_at < clock_timestamp())
              AND (
                EXISTS (
                  SELECT 1
                  FROM webhook_deliveries newer
                  WHERE newer.subscription_id = d.subscription_id
                    AND newer.event_type = d.event_type
                    AND newer.payload_hash = d.payload_hash
                    AND newer.attempt_num > d.attempt_num
                )
                OR EXISTS (
                  SELECT 1
                  FROM webhook_deliveries peer
                  WHERE peer.subscription_id = d.subscription_id
                    AND peer.event_type = d.event_type
                    AND peer.payload_hash = d.payload_hash
                    AND peer.status = 'succeeded'
                )
              )
            """
        )
        return _pg_result_count(result)


def _row_to_subscription(row: Any) -> WebhookSubscriptionRecord:
    """Normalize a webhook_subscriptions row into a backend-neutral record."""
    events_value = row["events"]
    if events_value is None:
        events: tuple[str, ...] = ()
    else:
        events = tuple(events_value)
    return WebhookSubscriptionRecord(
        id=str(row["id"]),
        url=row["url"],
        events=events,
        description=row["description"],
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        created=_ensure_aware_utc(row["created"]),
        revoked=bool(row["revoked"]),
        revoked_at=_ensure_aware_utc(row["revoked_at"]) if row["revoked_at"] is not None else None,
    )


def _row_to_delivery(row: Any) -> WebhookDeliveryRecord:
    """Normalize a webhook_deliveries row into a backend-neutral record."""
    raw_status = row["status"]
    if raw_status not in ("pending", "retrying", "succeeded", "abandoned"):
        raise ValueError(f"unexpected webhook_deliveries status {raw_status!r}")
    return WebhookDeliveryRecord(
        id=str(row["id"]),
        subscription_id=str(row["subscription_id"]),
        event_type=row["event_type"],
        payload=row["payload"],
        payload_hash=row["payload_hash"],
        attempt_num=int(row["attempt_num"]),
        status=raw_status,  # type: ignore[arg-type]
        response_status=row["response_status"],
        response_body=row["response_body"],
        error=row["error"],
        scheduled_at=_ensure_aware_utc(row["scheduled_at"]),
        delivered_at=_ensure_aware_utc(row["delivered_at"]) if row["delivered_at"] is not None else None,
        created=_ensure_aware_utc(row["created"]),
        status_updated_at=_ensure_aware_utc(row["status_updated_at"]),
        superseded=bool(row["superseded"]),
        lease_token=str(row["lease_token"]) if row["lease_token"] is not None else None,
        lease_expires_at=(_ensure_aware_utc(row["lease_expires_at"]) if row["lease_expires_at"] is not None else None),
        writer_revision=int(row["writer_revision"] or 0),
    )


def _row_to_claim(row: Any, lease_token: str) -> WebhookDeliveryClaim:
    """Build a WebhookDeliveryClaim from an UPDATE...RETURNING row.

    ``claim_due_deliveries`` projects ``lease_token`` into the RETURNING
    list (so a recovery worker can verify the same token it sent
    round-tripped). ``claim_delivery`` omits it because the caller
    already supplied the only token in play; we fall back to the input
    argument so both shapes work.
    """
    raw_status = row["status"]
    if raw_status not in ("pending", "retrying", "succeeded", "abandoned"):
        raise ValueError(f"unexpected webhook_deliveries status {raw_status!r}")
    lease_expires_at = _ensure_aware_utc(row["lease_expires_at"])
    claim_db_now = _ensure_aware_utc(row["claim_db_now"])
    try:
        row_lease_token = row["lease_token"]
    except KeyError:
        row_lease_token = None
    if row_lease_token is None:
        delivery_lease_token: str | None = lease_token
    elif str(row_lease_token) != lease_token:
        # The DB-projected lease_token (claim_due_deliveries path) must
        # match the caller's input. Mismatch is a programming error.
        raise ValueError("lease_token returned by UPDATE does not match caller-supplied token")
    else:
        delivery_lease_token = lease_token
    return WebhookDeliveryClaim(
        delivery=WebhookDeliveryRecord(
            id=str(row["id"]),
            subscription_id=str(row["subscription_id"]),
            event_type=row["event_type"],
            payload=row["payload"],
            payload_hash=row["payload_hash"],
            attempt_num=int(row["attempt_num"]),
            status=raw_status,  # type: ignore[arg-type]
            response_status=row["response_status"],
            response_body=row["response_body"],
            error=row["error"],
            scheduled_at=_ensure_aware_utc(row["scheduled_at"]),
            delivered_at=(_ensure_aware_utc(row["delivered_at"]) if row["delivered_at"] is not None else None),
            created=_ensure_aware_utc(row["created"]),
            status_updated_at=_ensure_aware_utc(row["status_updated_at"]),
            superseded=bool(row["superseded"]),
            lease_token=delivery_lease_token,
            lease_expires_at=lease_expires_at,
            writer_revision=int(row["writer_revision"] or 0),
        ),
        lease_token=lease_token,
        lease_expires_at=lease_expires_at,
        claim_db_now=claim_db_now,
        url=row["url"],
        secret=row["secret"],
        subscription_revoked=bool(row["revoked"]),
        owner_id=row["owner_id"],
        namespace=row["namespace"],
    )


def _ensure_aware_utc(value: datetime | None) -> datetime:
    """Return a timezone-aware UTC datetime (asyncpg timestamptz values
    come back aware already; legacy ``TIMESTAMP WITHOUT TIME ZONE`` rows
    could surface naive — promote them)."""
    if value is None:
        raise ValueError("expected non-null timestamp")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _postgres_webhook_cursor_instant(value: datetime | str) -> datetime:
    """Normalize a webhook listing cursor position to a UTC instant.

    The cursor position arrives either as the ``datetime`` the row
    mapper returned or as the raw column text. Both must compare against
    the ``TIMESTAMPTZ`` column on the same instant, so the value is
    normalized to an aware UTC datetime: a naive value is read as UTC
    (the domain this column stores), never as a local wall clock.
    """
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _delivery_chain_lock_key(delivery: Any) -> int:
    """Stable signed-int64 advisory-lock key for one webhook retry chain.

    Mirror of ``webhook_chain._delivery_chain_lock_key`` (chain.py:98-111).
    Exposed here so the ABC methods can serialize claim + finalize per
    chain without reaching into the webhook module graph.
    """
    digest = hashlib.sha256(
        (f"webhook-chain:{delivery['subscription_id']}:{delivery['event_type']}:{delivery['payload_hash']}").encode(
            "utf-8"
        )
    ).digest()[:8]
    key = int.from_bytes(digest, "big", signed=False)
    if key >= 2**63:
        key -= 2**64
    return key


async def _lock_delivery_chain(conn: asyncpg.Connection, delivery: Any) -> None:
    """Postgres-only transaction-scoped advisory lock per chain."""
    await conn.execute("SELECT pg_advisory_xact_lock($1)", _delivery_chain_lock_key(delivery))


def _agent_identity_fence_lock_key(key: str) -> int:
    """Stable signed-int64 advisory-lock key for one agent-identity fence key.

    SHA-256 of the key text, first eight bytes interpreted directly as a
    big-endian signed int64 — the exact range ``pg_advisory_xact_lock`` accepts.
    """
    digest = hashlib.sha256(f"agent-identity-fence:{key}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, "big", signed=True)


class PostgresConsultationAuditRepository(ConsultationAuditRepository):
    async def fetch_recommended_model(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        conn = _postgres_tx(tx).conn
        rows = await conn.fetch(
            """
            SELECT
                provider, model_id, display_name,
                capabilities,
                input_cost_per_mtok, output_cost_per_mtok,
                COALESCE(graeae_weight, 0) AS graeae_weight,
                context_window
            FROM model_registry
            WHERE available = true
            AND deprecated = false
            """
        )
        return choose_recommended_model(list(rows), task_type, cost_budget, quality_floor)

    async def fetch_model_recommendation(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float = 10.0,
        quality_floor: float = 0.85,
    ) -> dict[str, Any] | None:
        model, _required = await self.fetch_recommended_model(tx, task_type, cost_budget, quality_floor)
        return model

    async def lookup_provider_for_model(self, tx: Transaction, model: str) -> str | None:
        conn = _postgres_tx(tx).conn
        try:
            row = await conn.fetchrow(
                "SELECT provider FROM model_registry WHERE model_id = $1   AND available = true AND deprecated = false",
                model,
            )
            if row is not None:
                return row["provider"]

            if "/" in model:
                head, tail = model.split("/", 1)
                head_registry = GRAEAE_REGISTRY_MAP.get(head, {"registry_provider": head})["registry_provider"]
                row = await conn.fetchrow(
                    "SELECT provider FROM model_registry "
                    "WHERE provider = $1 AND model_id = $2 "
                    "  AND available = true AND deprecated = false",
                    head_registry,
                    tail,
                )
                if row is not None:
                    return row["provider"]
        except Exception as exc:
            logger.warning("[MNEMOS] model_registry lookup failed for model=%s: %s", model, exc)
        return None

    async def fetch_available_models(self, tx: Transaction) -> list[Row]:
        conn = _postgres_tx(tx).conn
        try:
            return await conn.fetch(
                """
                SELECT provider, model_id, display_name
                FROM model_registry
                WHERE available = true AND deprecated = false
                ORDER BY graeae_weight DESC NULLS LAST, model_id ASC
                """
            )
        except Exception as exc:
            logger.warning(
                "[/v1/models] model_registry query failed, returning an empty discovery list: %s",
                exc,
            )
            return []

    async def fetch_model_provider(self, tx: Transaction, model_id: str) -> str | None:
        conn = _postgres_tx(tx).conn
        try:
            row = await conn.fetchrow(
                """
                SELECT provider
                FROM model_registry
                WHERE model_id = $1
                  AND available = true
                  AND deprecated = false
                LIMIT 1
                """,
                model_id,
            )
        except Exception as exc:
            # The OpenAI-compat gateway maps a failed registry query to a 503
            # (pre-ABC behaviour on the raw asyncpg pool); the other five
            # backends report None instead, so only Postgres raises here --
            # the contract the ABC ``fetch_model_provider`` docstring declares.
            # The exception class is canonical on mnemos.persistence.base;
            # mnemos.db.openai_compat_repo re-exports it for the gateway's
            # historical import path.
            #
            # Catch Exception (not just asyncpg.PostgresError) because the
            # pool connection can also fail with ConnectionError /
            # InterfaceError when the server is unreachable or the pool is
            # draining -- the gateway must still see a 503, not a 500.
            from mnemos.persistence.base import ModelRegistryUnavailable

            logger.warning("[/v1/models/%s] registry lookup failed: %s", model_id, exc)
            raise ModelRegistryUnavailable from exc
        if row is not None:
            return row["provider"]
        return None

    # ── KNEMON Step 2: pricing ingest from llm_provider_registry.json ──────────

    # ── model-registry writes (daily provider sync) ─────────────────────
    async def upsert_model(self, tx: Transaction, model: dict[str, Any]) -> bool:
        """Insert or update one ``model_registry`` row. True when inserted.

        A sync payload that carries no price keeps the stored price.
        """
        row = await _postgres_tx(tx).conn.fetchrow(
            """
            INSERT INTO model_registry
                (provider, model_id, display_name, family, context_window,
                 max_output_tokens, capabilities, input_cost_per_mtok,
                 output_cost_per_mtok, cache_read_per_mtok,
                 cache_write_per_mtok, raw)
            VALUES ($1, $2, $3, $4, $5, $6, $7::text[],
                    COALESCE($8::numeric, 0), COALESCE($9::numeric, 0),
                    COALESCE($10::numeric, 0), COALESCE($11::numeric, 0),
                    $12::jsonb)
            ON CONFLICT (provider, model_id) DO UPDATE SET
                display_name = EXCLUDED.display_name,
                family = EXCLUDED.family,
                context_window = COALESCE(EXCLUDED.context_window, model_registry.context_window),
                max_output_tokens = COALESCE(EXCLUDED.max_output_tokens, model_registry.max_output_tokens),
                capabilities = EXCLUDED.capabilities,
                input_cost_per_mtok = COALESCE($8::numeric, model_registry.input_cost_per_mtok),
                output_cost_per_mtok = COALESCE($9::numeric, model_registry.output_cost_per_mtok),
                cache_read_per_mtok = COALESCE($10::numeric, model_registry.cache_read_per_mtok),
                cache_write_per_mtok = COALESCE($11::numeric, model_registry.cache_write_per_mtok),
                raw = EXCLUDED.raw,
                available = TRUE,
                deprecated = FALSE,
                last_seen = NOW(),
                last_synced = NOW()
            RETURNING (xmax = 0) AS inserted
            """,
            model["provider"],
            model["model_id"],
            model.get("display_name") or model["model_id"],
            model.get("family") or None,
            model.get("context_window"),
            model.get("max_output_tokens"),
            list(model.get("capabilities") or []),
            model.get("input_cost_per_mtok"),
            model.get("output_cost_per_mtok"),
            model.get("cache_read_per_mtok"),
            model.get("cache_write_per_mtok"),
            json.dumps(model.get("raw") or {}),
        )
        return bool(row["inserted"])

    async def mark_models_unavailable(self, tx: Transaction, provider: str, seen_model_ids: Sequence[str]) -> int:
        """Mark this provider's models absent from the latest sync. Aliases are kept."""
        result = await _postgres_tx(tx).conn.execute(
            """
            UPDATE model_registry
               SET available = FALSE, deprecated = TRUE, last_synced = NOW()
             WHERE provider = $1 AND available AND alias_of IS NULL
               AND NOT (model_id = ANY($2::text[]))
            """,
            provider,
            list(seen_model_ids),
        )
        return _pg_result_count(result)

    async def write_model_sync_log(
        self,
        tx: Transaction,
        *,
        provider: str,
        models_found: int,
        added: int,
        updated: int,
        deprecated: int,
        error: str | None,
        duration_ms: int,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO model_registry_sync_log
                (provider, models_found, models_added, models_updated,
                 models_deprecated, error, duration_ms)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            provider,
            models_found,
            added,
            updated,
            deprecated,
            str(error)[:4000] if error else None,
            duration_ms,
        )

    async def update_arena_score(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        family: str,
        arena_score: float,
        arena_rank: int,
        graeae_weight: float,
    ) -> int:
        """Apply an Arena score by exact model id, else by family. Returns rows updated."""
        conn = _postgres_tx(tx).conn
        count = _pg_result_count(
            await conn.execute(
                "UPDATE model_registry SET arena_score = $1, arena_rank = $2, graeae_weight = $3 "
                "WHERE provider = $4 AND model_id = $5",
                arena_score,
                arena_rank,
                graeae_weight,
                provider,
                model_id,
            )
        )
        if count:
            return count
        return _pg_result_count(
            await conn.execute(
                "UPDATE model_registry SET arena_score = $1, arena_rank = $2, graeae_weight = $3 "
                "WHERE provider = $4 AND family = $5",
                arena_score,
                arena_rank,
                graeae_weight,
                provider,
                family,
            )
        )

    async def upsert_model_pricing(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        price_in: float,
        price_out: float,
        price_cached: float,
    ) -> tuple[int, dict | None]:
        """Upsert price columns into model_registry. Returns (rows_updated, old_prices_or_None)."""
        conn = _postgres_tx(tx).conn
        # Read current prices to detect change
        row = await conn.fetchrow(
            "SELECT price_in, price_out, price_cached FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            model_id,
        )
        if row is None:
            return 0, None

        prices = {"price_in": price_in, "price_out": price_out, "price_cached": price_cached}
        old = {column: None if row[column] is None else float(row[column]) for column in prices}
        if all(old[column] is not None and abs(old[column] - price) < 0.000001 for column, price in prices.items()):
            return 0, None

        result = await conn.execute(
            "UPDATE model_registry SET price_in = $1, price_out = $2, "
            "price_cached = $3, price_updated_at = NOW() "
            "WHERE provider = $4 AND model_id = $5",
            price_in,
            price_out,
            price_cached,
            provider,
            model_id,
        )
        n = _pg_result_count(result)
        return n, old

    async def write_price_history(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        price_in: float,
        price_out: float,
        price_cached: float,
        prices: dict | None = None,
    ) -> None:
        """Write a price_history row for audit trail."""
        conn = _postgres_tx(tx).conn
        await conn.execute(
            "INSERT INTO price_history (id, provider, model_id, price_in, "
            "price_out, price_cached, prices, recorded_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())",
            str(uuid.uuid4()),
            provider,
            model_id,
            price_in,
            price_out,
            price_cached,
            json.dumps(prices or {}),
        )


#: "This model row carries a known price." Any non-NULL price column counts --
#: ``price_cached`` included, because a cache-only price is still a price.
#: Kept byte-identical to the SQLite predicate so ``priced`` means the same
#: thing on both conforming backends.
_PRICED_SQL = "(price_in IS NOT NULL OR price_out IS NOT NULL OR price_cached IS NOT NULL)"


class PostgresModelRegistryRepository(ModelRegistryRepository):
    """Postgres end of the model-registry contract (phase 2, complete).

    Phase 2 closed the gap: ``model_prices``, ``model_benchmarks``,
    ``curated_routing`` and ``model_registry_health`` land through migration
    ``0073_model_registry_repository_phase2.sql``,
    and the five operations below are implemented against that shape with the
    same semantics as the SQLite reference — NULL stays unpriced, payg is
    authoritative on the model-row mirror, curated routing is versioned and
    append-only.

    The plain pricing upsert that predates the ABC stays where it is and keeps
    working (``upsert_model_pricing`` / ``write_price_history``); it is not the
    ABC's ``upsert_price``, which is band-aware.
    """

    backend_name = "postgres"

    #: Operations this class does not implement yet. Empty since phase 2:
    #: kept (rather than deleted) so the contract suite's historical
    #: ``MISSING_OPERATIONS`` assertion keeps passing and a future regression
    #: that re-adds a raiser has a named place to declare it.
    MISSING_OPERATIONS: tuple[str, ...] = ()

    @classmethod
    def _unsupported(cls, operation: str) -> ModelRegistryNotSupported:
        return ModelRegistryNotSupported(cls.backend_name, operation)

    @staticmethod
    def _row_to_model(row: Any) -> ModelRecord:
        capabilities = row["capabilities"] or ()
        return ModelRecord(
            provider=row["provider"],
            model_id=row["model_id"],
            display_name=row["display_name"],
            family=row["family"],
            context_window=row["context_window"],
            max_output_tokens=row["max_output_tokens"],
            capabilities=tuple(capabilities),
            # NULL stays NULL: Postgres has no "0 means unknown" convention in
            # the price_* columns.
            price_in=None if row["price_in"] is None else float(row["price_in"]),
            price_out=None if row["price_out"] is None else float(row["price_out"]),
            price_cached=None if row["price_cached"] is None else float(row["price_cached"]),
            pricing_model=row["pricing_model"] or "unknown",
            band=row["band"] or "standard",
            available=bool(row["available"]),
            deprecated=bool(row["deprecated"]),
            alias_of=row["alias_of"],
            price_updated_at=(row["price_updated_at"].isoformat() if row["price_updated_at"] else None),
        )

    _SELECT_COLUMNS = (
        "provider, model_id, display_name, family, context_window, max_output_tokens, "
        "capabilities, price_in, price_out, price_cached, price_updated_at, "
        "COALESCE(pricing_model, 'unknown') AS pricing_model, "
        "COALESCE(band, 'standard') AS band, available, deprecated, alias_of"
    )

    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        conn = _postgres_tx(tx).conn
        result = await conn.execute(
            """
            INSERT INTO model_registry
                (provider, model_id, display_name, family, context_window,
                 max_output_tokens, capabilities, available, deprecated)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (provider, model_id) DO UPDATE SET
                display_name = EXCLUDED.display_name,
                family = EXCLUDED.family,
                context_window = COALESCE(EXCLUDED.context_window, model_registry.context_window),
                max_output_tokens = COALESCE(EXCLUDED.max_output_tokens, model_registry.max_output_tokens),
                capabilities = EXCLUDED.capabilities,
                available = EXCLUDED.available,
                deprecated = EXCLUDED.deprecated,
                last_seen = NOW(),
                last_synced = NOW()
            """,
            model.provider,
            model.model_id,
            model.display_name,
            model.family,
            model.context_window,
            model.max_output_tokens,
            list(model.capabilities),
            model.available,
            model.deprecated,
        )
        return _pg_result_count(result) > 0

    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        conn = _postgres_tx(tx).conn
        clauses = ["alias_of IS NULL"]
        params: list[Any] = []
        filters = filters or ModelFilter()
        if filters.provider is not None:
            params.append(filters.provider)
            clauses.append(f"provider = ${len(params)}")
        if filters.family is not None:
            params.append(filters.family)
            clauses.append(f"family = ${len(params)}")
        if filters.available is not None:
            params.append(filters.available)
            clauses.append(f"available = ${len(params)}")
        if filters.deprecated is not None:
            params.append(filters.deprecated)
            clauses.append(f"deprecated = ${len(params)}")
        if filters.priced is not None:
            priced_sql = _PRICED_SQL
            clauses.append(priced_sql if filters.priced else f"NOT {priced_sql}")
        if filters.capability is not None:
            params.append(filters.capability)
            clauses.append(f"${len(params)} = ANY(capabilities)")
        rows = await conn.fetch(
            f"SELECT {self._SELECT_COLUMNS} FROM model_registry "
            f"WHERE {' AND '.join(clauses)} ORDER BY provider ASC, model_id ASC",
            *params,
        )
        return [self._row_to_model(row) for row in rows]

    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        row = await _postgres_tx(tx).conn.fetchrow(
            f"SELECT {self._SELECT_COLUMNS} FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            model_id,
        )
        return None if row is None else self._row_to_model(row)

    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        """Register ``alias`` -> ``target_model_id``.

        Same validation as SQLite: self-pointing, alias-to-alias chains and
        case/separator lookalikes are refused. Distinct aliases can share a
        target. The lookalike check locks the provider's rows in the caller's
        transaction.
        """
        if alias == target_model_id:
            raise ValueError(f"alias {alias!r} may not point at itself")
        conn = _postgres_tx(tx).conn
        target = await conn.fetchrow(
            "SELECT model_id, alias_of FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            target_model_id,
        )
        if target is None:
            raise ValueError(
                f"alias {alias!r}: target model {target_model_id!r} does not exist in provider {provider!r}"
            )
        if target["alias_of"]:
            raise ValueError(
                f"alias {alias!r}: target {target_model_id!r} is itself an alias "
                f"(-> {target['alias_of']!r}); aliases resolve one hop only"
            )
        wanted = re.sub(r"[^a-z0-9]", "", alias.lower())
        siblings = await conn.fetch(
            "SELECT model_id, alias_of FROM model_registry WHERE provider = $1 FOR UPDATE",
            provider,
        )
        for row in siblings:
            if row["model_id"] == alias:
                if row["alias_of"] is None:
                    raise ValueError(f"alias {alias!r} collides with an existing model id")
                continue
            for candidate in (row["model_id"], row["alias_of"]):
                if not candidate or candidate == alias:
                    continue
                if re.sub(r"[^a-z0-9]", "", str(candidate).lower()) == wanted:
                    raise ValueError(
                        f"alias {alias!r} is a lookalike of existing id {candidate!r} "
                        f"(same after case/separator normalisation)"
                    )
        await conn.execute(
            """
            INSERT INTO model_registry
                (provider, model_id, display_name, capabilities, alias_of)
            VALUES ($1, $2, $3, ARRAY[]::TEXT[], $4)
            ON CONFLICT (provider, model_id) DO UPDATE SET alias_of = EXCLUDED.alias_of
            """,
            provider,
            alias,
            alias,
            target_model_id,
        )

    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            f"SELECT {self._SELECT_COLUMNS} FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            alias,
        )
        if row is None:
            return None
        target_id = row["alias_of"]
        if target_id is None:
            return self._row_to_model(row)
        target = await conn.fetchrow(
            f"SELECT {self._SELECT_COLUMNS} FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            target_id,
        )
        return None if target is None else self._row_to_model(target)

    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            """
            INSERT INTO model_registry_field_obs (provider, model_id, field, value, source, fetched_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (provider, model_id, field) DO UPDATE SET
                value = EXCLUDED.value, source = EXCLUDED.source, fetched_at = EXCLUDED.fetched_at
            """,
            obs.provider,
            obs.model_id,
            obs.field,
            obs.value,
            obs.source,
            _pg_timestamptz(obs.fetched_at),
        )

    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        """Project per-field observations onto the model row.

        Only fields that exist as columns on the Postgres shape are
        projected; everything else stays as an observation. The set matches
        the SQLite reference's ``_MODEL_FIELD_TYPES`` for the columns both
        shapes share (arena fields included — the base Postgres migration
        carries them).
        """
        conn = _postgres_tx(tx).conn
        exists = await conn.fetchrow(
            "SELECT 1 FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            model_id,
        )
        if exists is None:
            return None
        sql = "SELECT field, value FROM model_registry_field_obs WHERE provider = $1 AND model_id = $2"
        params: list[Any] = [provider, model_id]
        if authoritative_source is not None:
            params.append(authoritative_source)
            sql += f" AND source = ${len(params)}"
        observations = await conn.fetch(sql, *params)
        # The observations table stores every value as text; coerce to the
        # column type before writing back (SQLite coerces implicitly, asyncpg
        # does not). Only columns that exist on the Postgres shape are
        # projected; anything else stays as an observation. ``None``
        # (known-unknown) stays ``None`` — never 0. A value that cannot be
        # parsed to the column type is kept as an observation (skipped here)
        # rather than aborting the whole projection: provider payloads are
        # free-form text, and one malformed field must not block every other
        # good field for the model.
        updatable = {
            "display_name": "text",
            "family": "text",
            "context_window": "int",
            "max_output_tokens": "int",
            "arena_score": "float",
            "arena_rank": "int",
            "graeae_weight": "float",
            "alias_of": "text",
        }
        updates: dict[str, Any] = {}
        for row in observations:
            field = row["field"]
            kind = updatable.get(field)
            if kind is None:
                continue
            raw = row["value"]
            if raw is None:
                updates[field] = None
                continue
            try:
                if kind == "int":
                    updates[field] = int(float(raw))
                elif kind == "float":
                    updates[field] = float(raw)
                else:
                    updates[field] = raw
            except (TypeError, ValueError):
                # Non-numeric (or otherwise malformed) text for a numeric
                # column: leave the observation unprojected and keep going.
                continue
        if updates:
            assignments = []
            values: list[Any] = []
            for index, (column, value) in enumerate(sorted(updates.items()), start=1):
                assignments.append(f"{column} = ${index}")
                values.append(value)
            values.extend([provider, model_id])
            await conn.execute(
                f"UPDATE model_registry SET {', '.join(assignments)} "
                f"WHERE provider = ${len(values) - 1} AND model_id = ${len(values)}",
                *values,
            )
        row = await conn.fetchrow(
            f"SELECT {self._SELECT_COLUMNS} FROM model_registry WHERE provider = $1 AND model_id = $2",
            provider,
            model_id,
        )
        return None if row is None else self._row_to_model(row)

    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            """
            INSERT INTO model_registry_sync_log
                (provider, synced_at, models_found, models_added, models_updated,
                 models_deprecated, error, duration_ms)
            VALUES ($1, COALESCE($2::timestamptz, NOW()), $3, $4, $5, $6, $7, $8)
            """,
            entry.provider,
            _pg_timestamptz(entry.synced_at),
            entry.models_found,
            entry.models_added,
            entry.models_updated,
            entry.models_deprecated,
            entry.error,
            entry.duration_ms,
        )

    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            f"""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE {_PRICED_SQL}) AS priced
            FROM model_registry WHERE alias_of IS NULL
            """
        )
        last_sync = await conn.fetchval("SELECT MAX(synced_at) FROM model_registry_sync_log")
        curated = await conn.fetchval("SELECT COALESCE(MAX(version), 0) FROM curated_routing")
        total = int(row["total"] or 0)
        priced = int(row["priced"] or 0)
        return ModelRegistryHealth(
            backend=self.backend_name,
            model_count=total,
            priced_count=priced,
            unpriced_count=total - priced,
            curated_version=int(curated or 0),
            last_sync_at=last_sync.isoformat() if last_sync else None,
        )

    # ── phase-2 operations (same semantics as the SQLite reference) ──────────

    @staticmethod
    def _validate_pricing_model(value: str) -> str:
        if value not in PRICING_MODELS:
            raise ValueError(f"invalid pricing_model {value!r}; expected one of {PRICING_MODELS}")
        return value

    @staticmethod
    def _validate_band(value: str) -> str:
        if value not in PRICE_BANDS:
            raise ValueError(f"invalid band {value!r}; expected one of {PRICE_BANDS}")
        return value

    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        self._validate_pricing_model(band.pricing_model)
        self._validate_band(band.band)
        conn = _postgres_tx(tx).conn
        await conn.execute(
            "INSERT INTO model_prices "
            "(provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8::timestamptz, NOW())) "
            "ON CONFLICT (provider, model_id, pricing_model, band) DO UPDATE SET "
            "price_in = EXCLUDED.price_in, price_out = EXCLUDED.price_out, "
            "price_cached = EXCLUDED.price_cached, observed_at = EXCLUDED.observed_at",
            band.provider,
            band.model_id,
            band.pricing_model,
            band.band,
            band.price_in,
            band.price_out,
            band.price_cached,
            _pg_timestamptz(band.observed_at),
        )
        # The model row mirrors its standard band, exactly as SQLite does:
        # payg is authoritative (always applies); any other pricing model
        # only fills a row that carries no price yet; a row with no prices
        # mirrors nothing so an unpriced model stays NULL, never 0.
        carries_price = band.price_in is not None or band.price_out is not None or band.price_cached is not None
        if band.band == "standard" and carries_price:
            await conn.execute(
                "UPDATE model_registry SET price_in = $1, price_out = $2, price_cached = $3, "
                "price_updated_at = COALESCE($4::timestamptz, NOW()), "
                "pricing_model = $5, band = $6 "
                "WHERE provider = $7 AND model_id = $8 "
                "AND ($9 = 'payg' OR ("
                "price_in IS NULL AND price_out IS NULL AND price_cached IS NULL"
                "))",
                band.price_in,
                band.price_out,
                band.price_cached,
                _pg_timestamptz(band.observed_at),
                band.pricing_model,
                band.band,
                band.provider,
                band.model_id,
                band.pricing_model,
            )

    async def upsert_benchmark(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        benchmark: str,
        score: float,
        source: str,
        fetched_at: str,
    ) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            "INSERT INTO model_benchmarks (provider, model_id, benchmark, score, source, fetched_at) "
            "VALUES ($1, $2, $3, $4, $5, $6::timestamptz) "
            "ON CONFLICT (provider, model_id, benchmark) DO UPDATE SET "
            "score = EXCLUDED.score, source = EXCLUDED.source, fetched_at = EXCLUDED.fetched_at",
            provider,
            model_id,
            benchmark,
            score,
            source,
            _pg_timestamptz(fetched_at),
        )

    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        # The newest curated version. A replacement is one INSERT of one row,
        # so a read-committed reader sees either the previous version or the
        # new one, never a partial layer. The read still takes SHARE so it
        # blocks while a replacement holds its EXCLUSIVE allocation lock and
        # then observes the committed layer — SHARE conflicts with EXCLUSIVE
        # but not with other readers. No upgrade deadlock: the refresh path
        # only ever reads (base ABC contract), and the writer takes EXCLUSIVE
        # directly without a prior SHARE.
        conn = _postgres_tx(tx).conn
        await conn.execute("LOCK TABLE curated_routing IN SHARE MODE")
        row = await conn.fetchrow(
            "SELECT version, rules, note, created_at FROM curated_routing ORDER BY version DESC LIMIT 1"
        )
        if row is None:
            return None
        rules_raw = row["rules"]
        try:
            parsed = json.loads(rules_raw) if isinstance(rules_raw, str) else (rules_raw or [])
        except (TypeError, ValueError):
            parsed = []
        rules = tuple(dict(rule) for rule in parsed if isinstance(rule, Mapping))
        created = row["created_at"]
        return CuratedRouting(
            version=int(row["version"]),
            rules=rules,
            created_at=created.isoformat() if hasattr(created, "isoformat") else str(created),
            note=row["note"],
        )

    @staticmethod
    def _curated_routing_payload(rules: Sequence[Mapping[str, Any]]) -> str:
        """Canonical JSON text for one curated layer version.

        ``rules`` is returned as a JSON **array** — not the ``dict`` that
        ``json.dumps({...})`` would produce for a mapping — so the column always
        holds ``[{"task_type": ...}, ...]`` and the reader replays it as a
        tuple of rules. Numeric fields keep their JSON number type, so the
        version round-trips exactly as it was curated.
        """
        payload: list[dict[str, Any]] = []
        for rule in rules:
            if not isinstance(rule, Mapping):
                raise ValueError(f"curated routing rules must be mappings; got {type(rule).__name__}")
            payload.append(dict(rule))
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))

    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        conn = _postgres_tx(tx).conn
        # ``rules`` arrives as JSON text and is adapted to ``jsonb`` by
        # Postgres itself; asyncpg cannot encode that argument as JSON.
        payload = self._curated_routing_payload(rules)
        # Serialize version allocation through commit so each read-committed
        # INSERT sees the version the previous writer committed.
        await conn.execute("LOCK TABLE curated_routing IN EXCLUSIVE MODE")
        row = await conn.fetchrow(
            "INSERT INTO curated_routing (version, rules, note, created_at) "
            "SELECT COALESCE(MAX(version), 0) + 1, $1::jsonb, $2, NOW() "
            "FROM curated_routing "
            "RETURNING version, rules, note, created_at",
            payload,
            note,
        )
        assert row is not None
        rules_raw = row["rules"]
        try:
            parsed = json.loads(rules_raw) if isinstance(rules_raw, str) else (rules_raw or [])
        except (TypeError, ValueError):
            parsed = []
        created = row["created_at"]
        return CuratedRouting(
            version=int(row["version"]),
            rules=tuple(dict(rule) for rule in parsed if isinstance(rule, Mapping)),
            created_at=created.isoformat() if hasattr(created, "isoformat") else str(created),
            note=row["note"],
        )

    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        """Canonical export document, same shape as the SQLite reference.

        * ``models`` — every non-alias ``model_registry`` row, sorted by
          ``(provider, model_id)``;
        * ``prices`` — the ``model_prices`` rows, sorted by
          ``(provider, model_id, pricing_model, band)``. Until the band table
          holds data for a legacy-priced model (migration ``0073`` backfills
          it only where it was empty), the model row's own price columns are
          the fallback, so a registry priced through the legacy path never
          reports an empty export;
        * ``benchmarks`` — the ``model_benchmarks`` rows, sorted by
          ``(provider, model_id, benchmark)``. A model with no benchmark row
          falls back to its legacy ``arena_score`` column (the backfill in
          ``0073`` only runs where the table was empty);
        * ``curated_version`` — newest ``curated_routing`` version, ``0``
          when the curated layer was never written.

        Numbers use the shared canonical form, so ``NULL`` (unpriced) stays
        ``None`` and ``0`` (free) stays ``"0"``.
        """
        conn = _postgres_tx(tx).conn
        rows = await conn.fetch(
            "SELECT provider, model_id, display_name, family, context_window, "
            "max_output_tokens, capabilities, price_in, price_out, price_cached, "
            "pricing_model, band, available, deprecated, arena_score "
            "FROM model_registry WHERE alias_of IS NULL "
            "ORDER BY provider ASC, model_id ASC"
        )
        price_rows = await conn.fetch(
            "SELECT provider, model_id, pricing_model, band, price_in, price_out, price_cached "
            "FROM model_prices ORDER BY provider ASC, model_id ASC, pricing_model ASC, band ASC"
        )
        bench_rows = await conn.fetch(
            "SELECT provider, model_id, benchmark, score "
            "FROM model_benchmarks ORDER BY provider ASC, model_id ASC, benchmark ASC"
        )
        curated_version = await conn.fetchval("SELECT MAX(version) FROM curated_routing")

        priced_keys = {(str(pr["provider"]), str(pr["model_id"])) for pr in price_rows}
        benchmark_keys = {(str(br["provider"]), str(br["model_id"])) for br in bench_rows}

        canonical_models: list[dict[str, Any]] = []
        for row in rows:
            provider = str(row["provider"])
            model_id = str(row["model_id"])
            price_in = canonical_registry_number(row["price_in"])
            price_out = canonical_registry_number(row["price_out"])
            price_cached = canonical_registry_number(row["price_cached"])

            canonical_models.append(
                {
                    "provider": provider,
                    "model_id": model_id,
                    "display_name": row["display_name"],
                    "family": row["family"],
                    "context_window": row["context_window"],
                    "max_output_tokens": row["max_output_tokens"],
                    "capabilities": sorted(str(c) for c in (row["capabilities"] or ())),
                    "price_in": price_in,
                    "price_out": price_out,
                    "price_cached": price_cached,
                    # pricing_model / band are selected explicitly and carry
                    # NOT NULL defaults (0073); the fallbacks are defensive
                    # only, against schema drift.
                    "pricing_model": row.get("pricing_model") or "unknown",
                    "band": row.get("band") or "standard",
                    "available": bool(row["available"]),
                    "deprecated": bool(row["deprecated"]),
                    "alias_of": None,
                }
            )

        canonical_prices = [
            {
                "provider": str(pr["provider"]),
                "model_id": str(pr["model_id"]),
                "pricing_model": str(pr["pricing_model"]),
                "band": str(pr["band"]),
                "price_in": canonical_registry_number(pr["price_in"]),
                "price_out": canonical_registry_number(pr["price_out"]),
                "price_cached": canonical_registry_number(pr["price_cached"]),
            }
            for pr in price_rows
        ]
        canonical_benchmarks = [
            {
                "provider": str(br["provider"]),
                "model_id": str(br["model_id"]),
                "benchmark": str(br["benchmark"]),
                "score": canonical_registry_number(br["score"]),
            }
            for br in bench_rows
        ]

        # Legacy fallbacks: a model priced through the pre-ABC path
        # (``upsert_model_pricing``) or carrying an ``arena_score`` before the
        # 0073 backfill ran still exports its values. The band table and the
        # benchmark table stay authoritative — the fallback only applies when
        # neither holds data for that model.
        canonical_prices.extend(
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "pricing_model": "unknown",
                "band": "standard",
                "price_in": canonical_registry_number(row["price_in"]),
                "price_out": canonical_registry_number(row["price_out"]),
                "price_cached": canonical_registry_number(row["price_cached"]),
            }
            for row in rows
            if (
                str(row["provider"]),
                str(row["model_id"]),
            )
            not in priced_keys
            and any(row[k] is not None for k in ("price_in", "price_out", "price_cached"))
        )
        canonical_benchmarks.extend(
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "benchmark": "arena_score",
                "score": canonical_registry_number(row["arena_score"]),
            }
            for row in rows
            if (
                str(row["provider"]),
                str(row["model_id"]),
            )
            not in benchmark_keys
            and row["arena_score"] is not None
        )
        canonical_prices.sort(key=lambda p: (p["provider"], p["model_id"], p["pricing_model"], p["band"]))
        canonical_benchmarks.sort(key=lambda b: (b["provider"], b["model_id"], b["benchmark"]))

        return {
            "models": canonical_models,
            "prices": canonical_prices,
            "benchmarks": canonical_benchmarks,
            "curated_version": int(curated_version) if curated_version is not None else 0,
        }

    async def snapshot_digest(self, tx: Transaction) -> str:
        """Stable SHA-256 over :meth:`export_snapshot`'s canonical encoding."""
        return model_registry_snapshot_digest(await self.export_snapshot(tx))

    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        conn = _postgres_tx(tx).conn
        await conn.execute(
            "INSERT INTO model_registry_health "
            "(backend, model_count, priced_count, unpriced_count, curated_version, last_sync_at, recorded_at) "
            "VALUES ($1, $2, $3, $4, $5, $6::timestamptz, NOW()) "
            "ON CONFLICT (backend) DO UPDATE SET "
            "model_count = EXCLUDED.model_count, priced_count = EXCLUDED.priced_count, "
            "unpriced_count = EXCLUDED.unpriced_count, curated_version = EXCLUDED.curated_version, "
            "last_sync_at = EXCLUDED.last_sync_at, recorded_at = NOW()",
            health.backend,
            health.model_count,
            health.priced_count,
            health.unpriced_count,
            health.curated_version,
            _pg_timestamptz(health.last_sync_at),
        )


class PostgresOAuthRepository(MCPOAuthRepositoryMixin, OAuthRepository):
    @staticmethod
    def _mcp_sql(sql: str) -> str:
        parts = sql.split("?")
        return "".join(part + (f"${i + 1}" if i < len(parts) - 1 else "") for i, part in enumerate(parts))

    async def _mcp_fetch(self, tx: Transaction, sql: str, params: tuple = ()) -> Row | None:
        row = await _postgres_tx(tx).conn.fetchrow(self._mcp_sql(sql), *params)
        return dict(row) if row else None

    async def _mcp_execute(self, tx: Transaction, sql: str, params: tuple = ()) -> int:
        result = await _postgres_tx(tx).conn.execute(self._mcp_sql(sql), *params)
        return _pg_result_count(result)

    async def list_enabled_providers(self, tx: Transaction) -> list[Row]:
        return await _postgres_tx(tx).conn.fetch(
            "SELECT name, display_name, kind, enabled FROM oauth_providers WHERE enabled=TRUE ORDER BY display_name"
        )

    async def get_provider(self, tx: Transaction, name: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT name, kind, issuer_url, client_id, client_secret, scope, "
            "authorize_url, token_url, userinfo_url, enabled "
            "FROM oauth_providers WHERE name=$1",
            name,
        )

    async def provision_or_link_user(
        self,
        tx: Transaction,
        *,
        provider: str,
        external_id: str,
        claims: dict[str, Any],
    ) -> tuple[str, str]:
        conn = _postgres_tx(tx).conn
        raw_claims = json.dumps(claims)
        existing = await conn.fetchrow(
            "SELECT id, user_id FROM oauth_identities WHERE provider=$1 AND external_id=$2",
            provider,
            external_id,
        )
        if existing:
            await conn.execute(
                "UPDATE oauth_identities SET last_login_at=NOW(), raw_claims=$2::jsonb WHERE id=$1",
                existing["id"],
                raw_claims,
            )
            return existing["user_id"], str(existing["id"])

        email = claims.get("email")
        display_name = claims.get("name") or claims.get("preferred_username")
        email_verified_claim = claims.get("email_verified")
        if isinstance(email_verified_claim, bool):
            email_verified = email_verified_claim
        elif isinstance(email_verified_claim, str):
            email_verified = email_verified_claim.strip().lower() == "true"
        else:
            email_verified = False

        user_id = None
        if email and email_verified:
            link_target = await conn.fetchrow("SELECT id FROM users WHERE email=$1", email)
            if link_target:
                user_id = link_target["id"]
        if user_id is None:
            user_id = _mint_user_id(provider, external_id)
            inserted_user_id = await conn.fetchval(
                "INSERT INTO users (id, display_name, email, role) "
                "VALUES ($1, $2, $3, 'user') "
                "ON CONFLICT (id) DO NOTHING RETURNING id",
                user_id,
                display_name,
                email,
            )
            if inserted_user_id is None:
                existing = await conn.fetchrow(
                    "SELECT id, user_id FROM oauth_identities WHERE provider=$1 AND external_id=$2",
                    provider,
                    external_id,
                )
                if existing:
                    return existing["user_id"], str(existing["id"])
                raise ValueError("OAuth user id collision during provisioning")
        identity_id = await conn.fetchval(
            "INSERT INTO oauth_identities "
            "(user_id, provider, external_id, email, display_name, raw_claims, last_login_at) "
            "VALUES ($1, $2, $3, $4, $5, $6::jsonb, NOW()) RETURNING id",
            user_id,
            provider,
            external_id,
            email,
            display_name,
            raw_claims,
        )
        return user_id, str(identity_id)

    async def create_session(
        self,
        tx: Transaction,
        *,
        session_id: str,
        user_id: str,
        identity_id: str | None,
        expires_at: Any,
        user_agent: str,
        ip_address: str | None,
    ) -> str:
        await _postgres_tx(tx).conn.execute(
            "INSERT INTO oauth_sessions "
            "(session_id, user_id, identity_id, expires_at, user_agent, ip_address) "
            "VALUES ($1, $2, $3::uuid, $4, $5, $6::inet)",
            session_id,
            user_id,
            identity_id,
            expires_at,
            user_agent,
            ip_address,
        )
        return session_id

    async def revoke_session(self, tx: Transaction, session_id: str) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            "UPDATE oauth_sessions SET revoked=TRUE, revoked_at=NOW() WHERE session_id=$1 AND NOT revoked",
            session_id,
        )
        return _pg_result_count(result) > 0

    async def revoke_all_sessions(self, tx: Transaction, user_id: str) -> int:
        result = await _postgres_tx(tx).conn.execute(
            "UPDATE oauth_sessions SET revoked=TRUE, revoked_at=NOW() WHERE user_id=$1 AND NOT revoked",
            user_id,
        )
        return _pg_result_count(result)

    async def get_identity_for_session(self, tx: Transaction, session_id: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT i.id::text AS id, i.user_id, i.provider, i.external_id, i.email, "
            "i.display_name, i.last_login_at, i.created "
            "FROM oauth_sessions s JOIN oauth_identities i ON i.id = s.identity_id "
            "WHERE s.session_id=$1 AND NOT s.revoked",
            session_id,
        )

    async def lookup_api_key(self, tx: Transaction, key_hash: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT ak.id, ak.user_id, ak.revoked, u.role, u.namespace, "
            "       ug.group_ids "
            "FROM api_keys ak JOIN users u ON u.id = ak.user_id "
            "LEFT JOIN LATERAL ("
            "    SELECT array_agg(group_id) AS group_ids "
            "    FROM user_groups "
            "    WHERE user_id = u.id"
            ") ug ON TRUE "
            "WHERE ak.key_hash = $1",
            key_hash,
        )

    async def lookup_principal(self, tx: Transaction, user_id: str) -> Row | None:
        """The principal row a signed agent request acts for (V8-O08 J6).

        Same shape as :meth:`lookup_api_key`'s row minus the key fields. A
        missing user is ``None``.
        """
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT u.id AS user_id, u.role, u.namespace, "
            "       ug.group_ids "
            "FROM users u "
            "LEFT JOIN LATERAL ("
            "    SELECT array_agg(group_id) AS group_ids "
            "    FROM user_groups "
            "    WHERE user_id = u.id"
            ") ug ON TRUE "
            "WHERE u.id = $1",
            user_id,
        )

    async def touch_api_key(self, tx: Transaction, key_id: Any) -> None:
        await _postgres_tx(tx).conn.execute("UPDATE api_keys SET last_used=NOW() WHERE id=$1", key_id)

    async def user_exists(self, tx: Transaction, user_id: str) -> bool:
        row = await _postgres_tx(tx).conn.fetchrow("SELECT 1 FROM users WHERE id=$1", user_id)
        return row is not None

    async def count_active_api_keys(self, tx: Transaction, user_id: str) -> int:
        value = await _postgres_tx(tx).conn.fetchval(
            "SELECT COUNT(*) FROM api_keys WHERE user_id=$1 AND NOT revoked",
            user_id,
        )
        return int(value or 0)

    async def create_api_key(
        self,
        tx: Transaction,
        *,
        user_id: str,
        key_hash: str,
        key_prefix: str,
        label: str | None,
    ) -> Row:
        row = await _postgres_tx(tx).conn.fetchrow(
            "INSERT INTO api_keys (user_id, key_hash, key_prefix, label) "
            "VALUES ($1, $2, $3, $4) "
            "RETURNING id::text AS id, user_id, key_prefix, label, created_at, last_used, revoked",
            user_id,
            key_hash,
            key_prefix,
            label,
        )
        return build_api_key_row(
            key_id=row["id"],
            user_id=row["user_id"],
            key_prefix=row["key_prefix"],
            label=row["label"],
            created_at=row["created_at"],
            last_used=row["last_used"],
            revoked=row["revoked"],
        )

    async def list_api_keys(self, tx: Transaction, user_id: str) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch(
            "SELECT id::text AS id, user_id, key_prefix, label, created_at, last_used, revoked "
            "FROM api_keys WHERE user_id=$1 ORDER BY created_at",
            user_id,
        )
        return [
            build_api_key_row(
                key_id=row["id"],
                user_id=row["user_id"],
                key_prefix=row["key_prefix"],
                label=row["label"],
                created_at=row["created_at"],
                last_used=row["last_used"],
                revoked=row["revoked"],
            )
            for row in rows
        ]

    async def revoke_api_key(self, tx: Transaction, key_id: Any) -> bool:
        # api_keys.id is a UUID column here. A malformed id used to reach
        # Postgres as `$1::uuid` and surface as a 500 invalid-input error;
        # rejecting it up front makes an unparseable id simply "not found",
        # which is what the caller already renders for an unknown key.
        try:
            uuid.UUID(str(key_id))
        except (AttributeError, TypeError, ValueError):
            return False
        result = await _postgres_tx(tx).conn.execute(
            "UPDATE api_keys SET revoked=true WHERE id=$1::uuid AND NOT revoked",
            str(key_id),
        )
        return _pg_result_count(result) > 0

    async def resolve_active_session(self, tx: Transaction, session_id: str, *, now: Any) -> Row | None:
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            "SELECT user_id, identity_id::text AS identity_id, expires_at, revoked "
            "FROM oauth_sessions WHERE session_id=$1",
            session_id,
        )
        if row is None:
            return None
        if row["revoked"]:
            return None
        if row["expires_at"] <= now:
            return None
        # Replica mode: authentication must work read-only. The
        # last_used_at update is the only write this method performs;
        # skipping it keeps Bearer/session auth fully functional on a
        # read-only standby.
        if not replica_mode_active():
            await conn.execute(
                "UPDATE oauth_sessions SET last_used_at=NOW() WHERE session_id=$1",
                session_id,
            )
        return row

    async def gc_expired_sessions(
        self,
        tx: Transaction,
        *,
        now: Any,
        expired_grace: timedelta,
        revoked_grace: timedelta,
    ) -> int:
        """Delete oauth_sessions past their grace windows (item 13).

        Matches the previous ``mnemos.core.oauth.gc_expired_sessions``:
        expires_at < now - expired_grace (default 7d), or revoked AND
        revoked_at < now - revoked_grace (default 30d). Revoked rows with
        a NULL revoked_at fall through to the second branch as "revoked
        long ago" since NULL comparisons against a timestamp treat the
        missing value as the earliest possible date — same semantic as
        the prior raw asyncpg path.
        """
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM oauth_sessions "
            "WHERE expires_at < ($1::timestamptz - make_interval(secs => $2)) "
            "   OR (revoked AND revoked_at IS NOT NULL "
            "       AND revoked_at < ($1::timestamptz - make_interval(secs => $3))) "
            "   OR (revoked AND revoked_at IS NULL "
            "       AND expires_at < ($1::timestamptz - make_interval(secs => $3)))",
            now,
            int(expired_grace.total_seconds()),
            int(revoked_grace.total_seconds()),
        )
        return _pg_result_count(result)


class PostgresAclRepository(AclRepository):
    async def grant_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
        perm: int,
        granted_by: str | None,
    ) -> Row:
        conn = _postgres_tx(tx).conn
        return await conn.fetchrow(
            "INSERT INTO memory_acl (memory_id, principal, perm, granted_by) "
            "VALUES ($1, $2, $3, $4) "
            "ON CONFLICT (memory_id, principal) DO UPDATE "
            "SET perm = EXCLUDED.perm, granted_by = EXCLUDED.granted_by "
            "RETURNING memory_id, principal, perm, granted_by, created_at",
            memory_id,
            principal,
            perm,
            granted_by,
        )

    async def revoke_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
    ) -> bool:
        status = await _postgres_tx(tx).conn.execute(
            "DELETE FROM memory_acl WHERE memory_id = $1 AND principal = $2",
            memory_id,
            principal,
        )
        return status.upper().startswith("DELETE") and not status.endswith(" 0")

    async def list_acl(self, tx: Transaction, memory_id: str) -> list[Row]:
        return await _postgres_tx(tx).conn.fetch(
            "SELECT memory_id, principal, perm, granted_by, created_at "
            "FROM memory_acl WHERE memory_id = $1 ORDER BY principal",
            memory_id,
        )

    async def is_group_admin(
        self,
        tx: Transaction,
        *,
        user_id: str,
        group_id: str,
    ) -> bool:
        row = await _postgres_tx(tx).conn.fetchrow(
            "SELECT 1 FROM user_groups WHERE user_id = $1 AND group_id = $2 AND is_admin = TRUE",
            user_id,
            group_id,
        )
        return row is not None


class PostgresSessionsRepository(SessionsRepository):
    async def create_session(
        self,
        tx: Transaction,
        *,
        user_id: str,
        namespace: str,
        model: str,
        initial_context: str | None,
    ) -> Row:
        conn = _postgres_tx(tx).conn
        session_id = await conn.fetchval(
            "INSERT INTO sessions (user_id, namespace, model) VALUES ($1, $2, $3) RETURNING id",
            user_id,
            namespace,
            model,
        )
        if initial_context:
            await conn.execute(
                "INSERT INTO session_messages (session_id, role, content) VALUES ($1, 'system', $2)",
                session_id,
                initial_context,
            )
        return await conn.fetchrow(
            "SELECT id, created_at, model FROM sessions "
            "WHERE id=$1 AND user_id=$2 AND namespace=$3 AND deleted_at IS NULL",
            session_id,
            user_id,
            namespace,
        )

    async def get_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT * FROM sessions WHERE id=$1 AND user_id=$2 AND namespace=$3 AND deleted_at IS NULL",
            session_id,
            user_id,
            namespace,
        )

    async def list_injected_memory_ids(self, tx: Transaction, session_id: str, limit: int = 10) -> list[str]:
        rows = await _postgres_tx(tx).conn.fetch(
            "SELECT memory_id FROM session_memory_injections WHERE session_id=$1 AND deleted_at IS NULL "
            "GROUP BY memory_id ORDER BY MAX(injection_timestamp) DESC LIMIT $2",
            session_id,
            limit,
        )
        return [r["memory_id"] for r in rows]

    async def add_message(
        self,
        tx: Transaction,
        *,
        session_id: str,
        role: str,
        content: str,
        model: str | None = None,
        tokens_used: int | None = None,
        memories_injected: int | None = None,
    ) -> Any:
        return await _postgres_tx(tx).conn.fetchval(
            "INSERT INTO session_messages "
            "(session_id, role, content, model, tokens_used, memories_injected) "
            "VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
            session_id,
            role,
            content,
            model,
            tokens_used,
            memories_injected,
        )

    async def fetch_provider_history(self, tx: Transaction, session_id: str) -> list[Row]:
        return await _postgres_tx(tx).conn.fetch(
            """
            WITH first_system AS (
                SELECT id, role, content, timestamp FROM session_messages
                WHERE session_id=$1 AND role='system' AND deleted_at IS NULL
                ORDER BY timestamp ASC, id ASC LIMIT 1
            ), later_system AS (
                SELECT s.id, s.role, s.content, s.timestamp FROM session_messages s
                WHERE s.session_id=$1 AND s.role='system' AND s.deleted_at IS NULL
                AND s.id <> (SELECT id FROM first_system)
                ORDER BY s.timestamp DESC, s.id DESC LIMIT 4
            ), pinned AS (
                SELECT id, role, content, timestamp, 0 AS k FROM first_system
                UNION ALL SELECT id, role, content, timestamp, 0 AS k FROM later_system
            ), recent AS (
                SELECT id, role, content, timestamp, 1 AS k FROM session_messages
                WHERE session_id=$1 AND role <> 'system' AND deleted_at IS NULL
                ORDER BY timestamp DESC, id DESC LIMIT 10
            )
            SELECT role, content FROM (
                SELECT * FROM pinned UNION ALL SELECT * FROM recent
            ) all_msgs ORDER BY k, timestamp ASC, id ASC
            """,
            session_id,
        )

    async def add_memory_injections(
        self,
        tx: Transaction,
        *,
        session_id: str,
        message_id: Any,
        memory_ids: Sequence[str],
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> None:
        if not memory_ids:
            return
        # conn is the transaction's own connection (_postgres_tx resolves
        # tx.conn), so every statement participates in tx. The batch is
        # all-or-nothing: a SessionNotFound raised below propagates out of the
        # caller's transactional() block, which rolls back the whole batch.
        conn = _postgres_tx(tx).conn
        saw_empty = False
        for i, memory_id in enumerate(memory_ids):
            args = [session_id, message_id, memory_id, 0.9 - (i * 0.1), session_id]
            # The fence interpolates only positional placeholders ($N); every
            # caller value is passed separately as a bound parameter, never
            # interpolated into the SQL text.
            fence = "id=$5 AND deleted_at IS NULL"
            if user_id is not None:
                args.append(user_id)
                fence += f" AND user_id=${len(args)}"
            if namespace is not None:
                args.append(namespace)
                fence += f" AND namespace=${len(args)}"
            # Atomic fenced write: the INSERT reads the live (scoped) session
            # row in the same statement, so a concurrent delete cannot orphan a
            # row. RETURNING reports the rows actually written — a robust count
            # that does not depend on parsing the driver's command tag.
            rows = await conn.fetch(
                "INSERT INTO session_memory_injections "
                f"(session_id, message_id, memory_id, relevance_score) SELECT $1, $2, $3, $4 FROM sessions WHERE {fence} "
                "RETURNING session_id",
                *args,
            )
            if not rows:
                saw_empty = True
        # One check for the whole batch — no per-row SELECT. A fenced insert
        # returns no rows iff the live scoped session is absent, so any empty
        # result is a definitive global/scoped miss, independent of how many
        # rows a successful insert reports.
        if saw_empty:
            raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

    async def update_metrics(
        self,
        tx: Transaction,
        *,
        session_id: str,
        user_id: str,
        namespace: str,
        tokens_used: int,
    ) -> None:
        conn = _postgres_tx(tx).conn
        # RETURNING reports the updated row directly; an empty result is a
        # scoped miss (concurrent delete or out-of-scope caller), surfaced
        # explicitly rather than relying on command-tag parsing.
        rows = await conn.fetch(
            "UPDATE sessions SET message_count=message_count+2, total_tokens=total_tokens+$2, "
            "last_activity=NOW() WHERE id=$1 AND user_id=$3 AND namespace=$4 AND deleted_at IS NULL "
            "RETURNING id",
            session_id,
            tokens_used,
            user_id,
            namespace,
        )
        if not rows:
            raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

    async def fetch_history(self, tx: Transaction, session_id: str, limit: int, offset: int) -> tuple[list[Row], int]:
        conn = _postgres_tx(tx).conn
        rows = await conn.fetch(
            "SELECT role, content, timestamp, model FROM session_messages "
            "WHERE session_id=$1 AND deleted_at IS NULL ORDER BY timestamp ASC, id ASC LIMIT $2 OFFSET $3",
            session_id,
            limit,
            offset,
        )
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM session_messages WHERE session_id=$1 AND deleted_at IS NULL",
            session_id,
        )
        return list(rows), int(total or 0)

    async def delete_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM sessions WHERE id=$1 AND user_id=$2 AND namespace=$3 AND deleted_at IS NULL",
            session_id,
            user_id,
            namespace,
        )
        return _pg_result_count(result) > 0


class PostgresConsultationsRepository(ConsultationsRepository):
    async def resolve_tier_lineup(self, tx: Transaction, tier: str) -> list[Row]:
        if tier == "frontier":
            sql = (
                "SELECT DISTINCT ON (provider) provider, model_id FROM model_registry "
                "WHERE available=true AND deprecated=false "
                "AND ((arena_rank IS NOT NULL AND arena_rank <= 5) OR graeae_weight >= 0.95) "
                "ORDER BY provider, graeae_weight DESC NULLS LAST, arena_rank ASC NULLS LAST, model_id"
            )
        elif tier == "premium":
            sql = (
                "SELECT DISTINCT ON (provider) provider, model_id FROM model_registry "
                "WHERE available=true AND deprecated=false "
                "AND ((arena_rank IS NOT NULL AND arena_rank BETWEEN 6 AND 15) "
                "OR (graeae_weight >= 0.85 AND graeae_weight < 0.95)) "
                "ORDER BY provider, graeae_weight DESC NULLS LAST, arena_rank ASC NULLS LAST, model_id"
            )
        else:
            sql = (
                "SELECT DISTINCT ON (provider) provider, model_id FROM model_registry "
                "WHERE available=true AND deprecated=false AND graeae_weight >= 0.75 "
                "AND input_cost_per_mtok IS NOT NULL AND output_cost_per_mtok IS NOT NULL "
                "ORDER BY provider, (input_cost_per_mtok + output_cost_per_mtok) ASC, "
                "graeae_weight DESC NULLS LAST, arena_rank ASC NULLS LAST, model_id"
            )
        return await _postgres_tx(tx).conn.fetch(sql)

    async def resolve_models(self, tx: Transaction, model_ids: Sequence[str]) -> list[Row]:
        return await _postgres_tx(tx).conn.fetch(
            "SELECT provider, model_id FROM model_registry "
            "WHERE model_id = ANY($1::text[]) AND available=true AND deprecated=false",
            list(model_ids),
        )

    async def create_consultation_with_audit(self, tx: Transaction, **kwargs: Any) -> Any:
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            "INSERT INTO graeae_consultations "
            "(prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, owner_id, namespace) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING id",
            kwargs["prompt"],
            kwargs["task_type"],
            kwargs["consensus_response"],
            kwargs["consensus_score"],
            kwargs["winning_muse"],
            kwargs["cost"],
            kwargs["latency_ms"],
            kwargs["mode"],
            kwargs["owner_id"],
            kwargs["namespace"],
        )
        consultation_id = row["id"]
        prompt_hash = hashlib.sha256(kwargs["prompt"].encode()).hexdigest()
        response_hash = hashlib.sha256(kwargs["consensus_response"].encode()).hexdigest()
        await conn.execute("SELECT pg_advisory_xact_lock(285734657)")
        prev = await conn.fetchrow("SELECT id, chain_hash FROM graeae_audit_log ORDER BY sequence_num DESC LIMIT 1")
        prev_chain = prev["chain_hash"] if prev else kwargs["genesis_hash"]
        prev_id = prev["id"] if prev else None
        # sequence_num is BIGSERIAL, so it is not known until the row exists --
        # and the v2 chain hash binds it. Insert first to obtain it, then sign.
        # Both statements run inside this transaction under the advisory lock
        # taken above, so no other writer can interleave and the row is never
        # visible to another session with a placeholder hash.
        task_type = kwargs["task_type"] or "reasoning"
        quality_score = kwargs["consensus_score"]
        audit_row = await conn.fetchrow(
            "INSERT INTO graeae_audit_log "
            "(consultation_id, prompt, prompt_hash, provider, response_text, response_hash, "
            "chain_hash, prev_id, prev_chain_hash, task_type, quality_score, chain_algo) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING sequence_num",
            consultation_id,
            kwargs["prompt"],
            prompt_hash,
            kwargs["winning_muse"],
            kwargs["consensus_response"],
            response_hash,
            "",  # placeholder, replaced below once sequence_num is known
            prev_id,
            prev_chain,
            task_type,
            quality_score,
            audit_chain.CURRENT_ALGO,
        )
        chain_hash = audit_chain.compute_v2(
            key=kwargs.get("audit_key"),
            prev_chain_hash=prev_chain,
            prompt_hash=prompt_hash,
            response_hash=response_hash,
            sequence_num=audit_row["sequence_num"],
            consultation_id=consultation_id,
            task_type=task_type,
            provider=kwargs["winning_muse"],
            quality_score=quality_score,
        )
        await conn.execute(
            "UPDATE graeae_audit_log SET chain_hash=$1 WHERE sequence_num=$2",
            chain_hash,
            audit_row["sequence_num"],
        )
        for memory_id in kwargs["memory_ids"]:
            await conn.execute(
                "INSERT INTO consultation_memory_refs (consultation_id, memory_id, injected_at) "
                "VALUES ($1, $2, NOW()) ON CONFLICT DO NOTHING",
                consultation_id,
                memory_id,
            )
        return consultation_id

    async def list_audit_log(
        self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None, limit: int, offset: int
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        if root and namespace is None:
            return await conn.fetch(
                "SELECT id, sequence_num, consultation_id, prompt_hash, response_hash, chain_hash, prev_id, "
                "task_type, provider, quality_score, created_at FROM graeae_audit_log WHERE deleted_at IS NULL "
                "ORDER BY sequence_num DESC LIMIT $1 OFFSET $2",
                limit,
                offset,
            )
        if root:
            return await conn.fetch(
                "SELECT al.id, al.sequence_num, al.consultation_id, al.prompt_hash, al.response_hash, al.chain_hash, "
                "al.prev_id, al.task_type, al.provider, al.quality_score, al.created_at "
                "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id=al.consultation_id "
                "WHERE c.namespace=$1 AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
                "ORDER BY al.sequence_num DESC LIMIT $2 OFFSET $3",
                namespace,
                limit,
                offset,
            )
        return await conn.fetch(
            "WITH visible AS (SELECT al.id, al.sequence_num AS global_sequence_num, al.consultation_id, "
            "al.prompt_hash, al.response_hash, al.task_type, al.provider, al.quality_score, al.created_at, "
            "ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
            "LAG(al.id) OVER (ORDER BY al.sequence_num ASC) AS scoped_prev_id "
            "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id=al.consultation_id "
            "WHERE c.owner_id=$1 AND c.namespace=$2 AND c.deleted_at IS NULL AND al.deleted_at IS NULL) "
            "SELECT id, scoped_sequence_num AS sequence_num, consultation_id, prompt_hash, response_hash, "
            "NULL::text AS chain_hash, scoped_prev_id AS prev_id, task_type, provider, quality_score, created_at "
            "FROM visible ORDER BY global_sequence_num DESC LIMIT $3 OFFSET $4",
            user_id,
            namespace,
            limit,
            offset,
        )

    async def fetch_audit_chain(self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None) -> list[Row]:
        conn = _postgres_tx(tx).conn
        if root and namespace is None:
            return await conn.fetch(
                # consultation_id/task_type/provider/quality_score are bound into
                # the v2 chain hash, and chain_algo says which algorithm signed
                # the row. Omitting them made the verifier hash None for half its
                # inputs and reject every row.
                "SELECT sequence_num, prompt_hash, response_hash, chain_hash, prev_id, "
                "consultation_id, task_type, provider, quality_score, chain_algo "
                "FROM graeae_audit_log ORDER BY sequence_num ASC"
            )
        owner_clause = "" if root else "c.owner_id = $2 AND "
        params = (namespace,) if root else (namespace, user_id)
        return await conn.fetch(
            "SELECT al.sequence_num, ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
            "al.prompt_hash, al.response_hash, al.chain_hash, al.prev_id, al.prev_chain_hash, "
            "prev.chain_hash AS expected_prev_hash FROM graeae_audit_log al "
            "JOIN graeae_consultations c ON c.id=al.consultation_id "
            "LEFT JOIN LATERAL (SELECT chain_hash FROM graeae_audit_log WHERE sequence_num < al.sequence_num "
            "ORDER BY sequence_num DESC LIMIT 1) prev ON TRUE "
            f"WHERE {owner_clause}c.namespace=$1 AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
            "ORDER BY al.sequence_num ASC",
            *params,
        )

    async def get_consultation(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> Row | None:
        conn = _postgres_tx(tx).conn
        if root and namespace is None:
            return await conn.fetchrow(
                "SELECT id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, created "
                "FROM graeae_consultations WHERE id=$1 AND deleted_at IS NULL",
                consultation_id,
            )
        if root:
            return await conn.fetchrow(
                "SELECT id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, created "
                "FROM graeae_consultations WHERE id=$1 AND namespace=$2 AND deleted_at IS NULL",
                consultation_id,
                namespace,
            )
        return await conn.fetchrow(
            "SELECT id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, created "
            "FROM graeae_consultations WHERE id=$1 AND owner_id=$2 AND namespace=$3 AND deleted_at IS NULL",
            consultation_id,
            user_id,
            namespace,
        )

    async def get_consultation_artifacts(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> tuple[Row | None, list[Row]]:
        conn = _postgres_tx(tx).conn
        consultation = await self.get_consultation(
            tx, consultation_id=consultation_id, root=root, user_id=user_id, namespace=namespace
        )
        if not consultation:
            return None, []
        refs = await conn.fetch(
            "SELECT memory_id, injected_at FROM consultation_memory_refs WHERE consultation_id=$1 ORDER BY injected_at",
            consultation_id,
        )
        return consultation, list(refs)

    async def fetch_consultation_full(
        self,
        tx: Transaction,
        consultation_id: str,
        *,
        root: bool = False,
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any] | None:
        """Postgres implementation of fetch_consultation_full.

        Reads the verbatim ``graeae_consultations`` row (including the
        optional ``context_uncompressed`` / ``context_compressed`` /
        ``model_variants`` columns the v3 DDL defines) plus every
        ``graeae_audit_log`` row for that consultation in invocation
        order. Both queries use the same backend-neutral transaction
        handle so they see a consistent snapshot.

        Owner-scoped: a non-root caller only resolves its own consultations
        (``owner_id = user_id``); an invisible/unknown id returns ``None``.
        Mirrors ``list_audit_log`` scoping.
        """
        conn = _postgres_tx(tx).conn
        where = "id=$1 AND deleted_at IS NULL"
        params: list[Any] = [consultation_id]
        if not root:
            params.append(user_id)
            where += f" AND owner_id=${len(params)}"
        if namespace is not None:
            params.append(namespace)
            where += f" AND namespace=${len(params)}"
        consultation = await conn.fetchrow(
            "SELECT id, prompt, context_uncompressed, context_compressed, "
            "task_type, consensus_response, consensus_score, winning_muse, "
            "cost, latency_ms, mode, model_variants, created "
            "FROM graeae_consultations WHERE " + where,
            *params,
        )
        if consultation is None:
            return None
        audit_rows = await conn.fetch(
            "SELECT provider, model, response_text, response_hash, quality_score, "
            "latency_ms, sequence_num "
            "FROM graeae_audit_log WHERE consultation_id=$1 AND deleted_at IS NULL "
            "ORDER BY sequence_num ASC",
            consultation_id,
        )
        return assemble_consultation_full(dict(consultation), [dict(r) for r in audit_rows])


class PostgresFederationRepository(FederationRepository):
    def __init__(self, backend: Any | None = None) -> None:
        # The backend handle lets ``compact_journal_all`` open one bounded
        # transaction per batch. Repository methods that take a ``tx`` never
        # touch it, so a repository built without one (test doubles, direct
        # construction) still serves every per-transaction call.
        self._backend = backend

    def transactional(self, *, isolation: Any | None = None, readonly: bool = False) -> Any:
        """Open a transaction on the backend this repository belongs to.

        ``compact_journal_all`` is the one operation that spans transactions:
        it commits each bounded batch before asking for the next. Every
        per-transaction method takes the caller's ``tx`` and never reaches
        for this, so a repository constructed without a backend still serves
        them; only the draining form needs it.
        """
        if self._backend is None:
            raise RuntimeError("this federation repository has no backend to open transactions on")
        return self._backend.transactional(isolation=isolation, readonly=readonly)

    _ALLOWED_PEER_COLS = {
        "name",
        "base_url",
        "auth_token",
        "namespace_filter",
        "category_filter",
        "enabled",
        "sync_interval_secs",
        "compat_mode",
        "power_managed",
    }

    @staticmethod
    def _peer_row(row: Row | None) -> Row | None:
        """Normalise one ``federation_peers`` row for every caller.

        asyncpg hands back real Python types, so ``enabled`` and
        ``power_managed`` are already bools; the coercion is here so a row
        from a repository whose SELECT omits the column (or a double) reads as
        ``False`` rather than raising on the consumer side. Same shape as the
        SQLite and MySQL-family repositories.
        """
        if row is None:
            return None
        out = dict(row)
        out["enabled"] = bool(out.get("enabled"))
        out["power_managed"] = _peer_flag(out.get("power_managed"))
        return out

    async def fetch_memory_page(
        self,
        tx: Transaction,
        *,
        updated_after: Any | None = None,
        id_after: str | None = None,
        limit: int = 100,
        include_content_hash: bool = False,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        columns = "id, content, category, subcategory, metadata, owner_id, namespace, updated"
        if include_content_hash:
            columns += ", content_hash"
        if updated_after is not None and id_after is not None:
            return await conn.fetch(
                f"""
                SELECT {columns}
                FROM memories
                WHERE deleted_at IS NULL
                  AND (updated > $1 OR (updated = $1 AND id > $2))
                ORDER BY updated ASC, id ASC
                LIMIT $3
                """,
                updated_after,
                id_after,
                limit,
            )
        return await conn.fetch(
            f"""
            SELECT {columns}
            FROM memories
            WHERE deleted_at IS NULL
            ORDER BY updated ASC, id ASC
            LIMIT $1
            """,
            limit,
        )

    async def create_peer(
        self,
        tx: Transaction,
        *,
        name: str,
        base_url: str,
        auth_token: str,
        namespace_filter: Sequence[str] | None,
        category_filter: Sequence[str] | None,
        enabled: bool,
        sync_interval_secs: int,
        compat_mode: str,
        power_managed: bool = False,
    ) -> Row:
        return await _postgres_tx(tx).conn.fetchrow(
            """
            INSERT INTO federation_peers
              (name, base_url, auth_token, namespace_filter, category_filter,
               enabled, sync_interval_secs, compat_mode, power_managed)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING *
            """,
            name,
            base_url,
            auth_token,
            list(namespace_filter) if namespace_filter is not None else None,
            list(category_filter) if category_filter is not None else None,
            enabled,
            sync_interval_secs,
            compat_mode,
            bool(power_managed),
        )

    async def list_peers(self, tx: Transaction) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch("SELECT * FROM federation_peers ORDER BY name")
        return [self._peer_row(row) for row in rows]  # type: ignore[list-item]

    async def get_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        return self._peer_row(
            await _postgres_tx(tx).conn.fetchrow(
                "SELECT * FROM federation_peers WHERE id = $1::uuid",
                peer_id,
            )
        )

    async def update_peer(self, tx: Transaction, peer_id: str, updates: dict[str, Any]) -> Row | None:
        bad = set(updates) - self._ALLOWED_PEER_COLS
        if bad:
            raise ValueError(f"unknown federation peer fields: {sorted(bad)}")
        if not updates:
            return await self.get_peer(tx, peer_id)
        set_clauses = [f"{col}=${i + 2}" for i, col in enumerate(updates.keys())]
        set_clauses.append("updated=NOW()")
        return await _postgres_tx(tx).conn.fetchrow(
            f"UPDATE federation_peers SET {', '.join(set_clauses)} WHERE id=$1::uuid RETURNING *",
            peer_id,
            *updates.values(),
        )

    async def upsert_peer(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        base_url: str,
        name: str | None = None,
        enabled: bool = True,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO federation_peers (id, base_url, name, auth_token, enabled)
            VALUES ($1::uuid, $2, $3, '', $4)
            ON CONFLICT (id) DO UPDATE
            SET base_url = EXCLUDED.base_url,
                name = EXCLUDED.name,
                enabled = EXCLUDED.enabled
            """,
            peer_id,
            base_url,
            name,
            enabled,
        )

    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        """Fence a sync against a concurrent deletion of the same peer.

        ``FOR UPDATE`` takes the peer's row lock for the rest of the
        transaction, so a deletion either committed before this call (the
        peer is gone) or waits for this transaction and then purges what
        it wrote.
        """
        row = await _postgres_tx(tx).conn.fetchrow(
            "SELECT id FROM federation_peers WHERE id = $1::uuid FOR UPDATE",
            peer_id,
        )
        return row is not None

    async def purge_peer_state(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        peer_name: str,
    ) -> dict[str, int]:
        """Remove every durable sync-state row scoped to one peer.

        See :meth:`mnemos.persistence.base.FederationRepository.purge_peer_state`
        for the retention policy: no peer-scoped row is retained.

        PostgreSQL records consolidation in-place on the row
        (``memories.consolidated_into``), so it has no
        ``federation_consolidation_tombstones`` table and nothing to delete
        there. The key is still reported -- ``0`` -- so every backend returns
        the same set of state kinds and the engines stay parity-equivalent.
        """
        conn = _postgres_tx(tx).conn
        removed: dict[str, int] = {}
        removed["sync_log"] = _pg_result_count(
            await conn.execute(
                "DELETE FROM federation_sync_log WHERE peer_id = $1::uuid",
                peer_id,
            )
        )
        removed["peer_cursors"] = _pg_result_count(
            await conn.execute(
                "DELETE FROM federation_peer_cursors WHERE peer_id = $1",
                peer_id,
            )
        )
        removed["receive_state"] = _pg_result_count(
            await conn.execute(
                "DELETE FROM federation_receive_state WHERE peer_name = $1",
                peer_name,
            )
        )
        removed["consolidation_tombstones"] = 0
        return removed

    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        conn = _postgres_tx(tx).conn
        peer = await conn.fetchrow(
            "SELECT id, name FROM federation_peers WHERE id = $1::uuid FOR UPDATE",
            peer_id,
        )
        if peer is None:
            return False
        await self.purge_peer_state(tx, peer_id=peer_id, peer_name=peer["name"])
        result = await conn.execute(
            "DELETE FROM federation_peers WHERE id = $1::uuid",
            peer_id,
        )
        return _pg_result_count(result) > 0

    async def fetch_sync_log(self, tx: Transaction, peer_id: str, limit: int) -> list[Row]:
        return list(
            await _postgres_tx(tx).conn.fetch(
                """
            SELECT id::text, started_at, finished_at, memories_pulled,
                   memories_new, memories_updated, error,
                   cursor_before, cursor_after,
                   events_received, rows_without_embedding,
                   skipped_deleted
            FROM federation_sync_log
            WHERE peer_id = $1::uuid
            ORDER BY started_at DESC
            LIMIT $2
            """,
                peer_id,
                limit,
            )
        )

    async def feed_query(self, tx, **kwargs):
        from mnemos.persistence.federation_journal import feed_query

        return await feed_query(self, tx, **kwargs)

    async def _legacy_feed_query(
        self,
        tx: Transaction,
        *,
        since_updated: Any | None,
        since_id: str | None,
        namespaces: Sequence[str],
        categories: Sequence[str],
        limit: int,
        prefer_compressed: bool,
        include_embedding: bool = False,
    ) -> list[Row]:
        memory_query_parts = [_eligibility.eligible_for_federation("m", dialect="postgres")]
        tombstone_query_parts = [
            _eligibility.eligible_for_federation_tombstone("m", dialect="postgres"),
            "m.consolidated_at IS NOT NULL",
        ]
        # F07: explicit withdrawal branch — rows that USED TO BE federated
        # but have left the live feed (soft-delete / archive / permission
        # narrowed offsite / moved into the secret vault namespace). The
        # NATS path already handles deletion correctly; this is the HTTP
        # counterpart so a polling replica gets an actionable tombstone
        # instead of silently losing the row on the next poll.
        withdrawal_query_parts = [_eligibility.eligible_for_federation_withdrawal("m", dialect="postgres")]
        args: list[Any] = []
        if since_updated is not None:
            args.append(since_updated)
            since_updated_arg = len(args)
            args.append(since_id)
            since_id_arg = len(args)
            memory_query_parts.append(
                f"(m.updated > ${since_updated_arg} OR (m.updated = ${since_updated_arg} AND m.id > ${since_id_arg}))"
            )
            tombstone_query_parts.append(
                f"(m.consolidated_at > ${since_updated_arg} "
                f"OR (m.consolidated_at = ${since_updated_arg} AND m.id > ${since_id_arg}))"
            )
            withdrawal_query_parts.append(
                f"(m.updated > ${since_updated_arg} OR (m.updated = ${since_updated_arg} AND m.id > ${since_id_arg}))"
            )
        if namespaces:
            args.append(list(namespaces))
            memory_query_parts.append(f"m.namespace = ANY(${len(args)})")
            tombstone_query_parts.append(f"m.namespace = ANY(${len(args)})")
            withdrawal_query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            memory_query_parts.append(f"m.category = ANY(${len(args)})")
            tombstone_query_parts.append(f"m.category = ANY(${len(args)})")
            withdrawal_query_parts.append(f"m.category = ANY(${len(args)})")
        args.append(limit)

        if prefer_compressed:
            use_variant = (
                "m.archived_at IS NULL "
                "AND v.compressed_content IS NOT NULL "
                "AND (2 * octet_length(to_json(v.compressed_content)::text)) "
                "  < (octet_length(to_json(m.content)::text) "
                "     + COALESCE(octet_length(to_json(m.verbatim_content)::text), 0))"
            )
            content_select = f"CASE WHEN {use_variant} THEN v.compressed_content ELSE m.content END AS content,"
            compressed_select = (
                f"CASE WHEN {use_variant} THEN v.compressed_content ELSE NULL::text END AS compressed_content,"
            )
            verbatim_select = f"CASE WHEN {use_variant} THEN NULL ELSE m.verbatim_content END AS verbatim_content,"
            join_compressed = "LEFT JOIN memory_compressed_variants v ON v.memory_id = m.id "
        else:
            content_select = "m.content,"
            compressed_select = "NULL::text AS compressed_content,"
            verbatim_select = "m.verbatim_content,"
            join_compressed = ""

        # v6.1 F-1.2: optional embedding column for the copy_embeddings flow.
        # See docs/v6.1-federation-embeddings-copy.md. Default off preserves
        # v6.0 wire format. embedding_model is a literal so the caller doesn't
        # need a separate roundtrip; the receiver enforces match against its
        # local embedder before accepting the bytes.
        if include_embedding:
            from mnemos.core.config import get_settings as _gs

            try:
                _http_model = embed_http_model_override()
                _embed_model = _http_model or (_gs().providers.inference_embed_model or "").strip() or "unknown"
            except Exception:
                _embed_model = "unknown"
            # Trailing-comma terminators: rely on the always-present _trailer
            # column at the end of the SELECT lists so we can drop in
            # additional columns without re-counting commas every change.
            embedding_select_memory = f"m.embedding AS embedding, '{_embed_model}' AS embedding_model,"
            embedding_select_tombstone = "NULL::vector AS embedding, NULL::text AS embedding_model,"
        else:
            embedding_select_memory = ""
            embedding_select_tombstone = ""

        memory_where_clause = " AND ".join(memory_query_parts)
        tombstone_where_clause = " AND ".join(tombstone_query_parts)
        withdrawal_where_clause = " AND ".join(withdrawal_query_parts)
        return list(
            await _postgres_tx(tx).conn.fetch(
                f"""
            SELECT *
            FROM (
                SELECT NULL::text AS type,
                       m.id, {content_select}
                       m.category, m.subcategory, m.metadata,
                       m.quality_rating, {verbatim_select}
                       m.owner_id, m.namespace,
                       m.permission_mode, m.source_model, m.source_provider,
                       m.source_session, m.source_agent, m.created, m.updated,
                       m.archived_at,
                       NULL::text AS consolidated_into,
                       NULL::timestamptz AS consolidated_at,
                       {compressed_select}
                       {embedding_select_memory}
                       NULL::text AS _trailer
                FROM memories m
                {join_compressed}
                WHERE {memory_where_clause}

                UNION ALL

                SELECT 'consolidation'::text AS type,
                       m.id,
                       NULL::text AS content,
                       NULL::text AS category,
                       NULL::text AS subcategory,
                       NULL::jsonb AS metadata,
                       NULL::int AS quality_rating,
                       NULL::text AS verbatim_content,
                       NULL::text AS owner_id,
                       m.namespace,
                       NULL::smallint AS permission_mode,
                       NULL::text AS source_model,
                       NULL::text AS source_provider,
                       NULL::text AS source_session,
                       NULL::text AS source_agent,
                       m.created,
                       m.consolidated_at AS updated,
                       NULL::timestamptz AS archived_at,
                       m.consolidated_into,
                       m.consolidated_at,
                       NULL::text AS compressed_content,
                       {embedding_select_tombstone}
                       NULL::text AS _trailer
                FROM memories m
                WHERE {tombstone_where_clause}

                UNION ALL

                -- F07: explicit withdrawal/tombstone for rows that left
                -- the live feed (deleted/archived/permission_narrowed/
                -- moved-to-vault). Receivers must drop their local copy
                -- on receipt; superseded by a later upsert for the same id.
                SELECT 'withdrawal'::text AS type,
                       m.id,
                       NULL::text AS content,
                       NULL::text AS category,
                       NULL::text AS subcategory,
                       NULL::jsonb AS metadata,
                       NULL::int AS quality_rating,
                       NULL::text AS verbatim_content,
                       NULL::text AS owner_id,
                       m.namespace,
                       NULL::smallint AS permission_mode,
                       NULL::text AS source_model,
                       NULL::text AS source_provider,
                       NULL::text AS source_session,
                       NULL::text AS source_agent,
                       m.created,
                       m.updated AS updated,
                       m.archived_at,
                       NULL::text AS consolidated_into,
                       NULL::timestamptz AS consolidated_at,
                       NULL::text AS compressed_content,
                       {embedding_select_tombstone}
                       NULL::text AS _trailer
                FROM memories m
                WHERE {withdrawal_where_clause}
            ) feed
            ORDER BY updated ASC, id ASC
            LIMIT ${len(args)}
            """,
                *args,
            )
        )

    async def get_feed_memory(self, tx, memory_id, *, namespaces, categories):
        from mnemos.persistence.federation_journal import get_feed_memory

        return await get_feed_memory(self, tx, memory_id, namespaces=namespaces, categories=categories)

    async def compact_journal(self, tx, *, older_than_days: int = 30, batch: int | None = None) -> int:
        from mnemos.persistence.federation_journal import compact

        return await compact(tx, older_than_days=older_than_days, batch=batch)

    async def compact_journal_all(
        self, *, older_than_days: int = 30, batch: int | None = None, max_batches: int | None = None
    ) -> int:
        from mnemos.persistence.federation_journal import compact_all

        return await compact_all(self, older_than_days=older_than_days, batch=batch, max_batches=max_batches)

    async def _legacy_get_feed_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        namespaces: Sequence[str],
        categories: Sequence[str],
    ) -> Row | None:
        query_parts = [_eligibility.eligible_for_federation("m", dialect="postgres"), "m.id = $1"]
        args: list[Any] = [memory_id]
        if namespaces:
            args.append(list(namespaces))
            query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            query_parts.append(f"m.category = ANY(${len(args)})")
        where_clause = " AND ".join(query_parts)
        return await _postgres_tx(tx).conn.fetchrow(
            f"""
            SELECT id, content, category, subcategory, metadata, quality_rating,
                   verbatim_content, owner_id, namespace, permission_mode,
                   source_model, source_provider, source_session, source_agent,
                   created, updated, archived_at
            FROM memories m
            WHERE {where_clause}
            """,
            *args,
        )

    async def get_sync_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        # v6.1 F-1: copy_embeddings (migration 0028) — COALESCE so rows
        # from pre-migration DB return 0 instead of NULL.
        return self._peer_row(
            await _postgres_tx(tx).conn.fetchrow(
                """
                SELECT id::text, name, base_url, auth_token, namespace_filter,
                       category_filter, enabled, last_sync_cursor,
                       compat_mode,
                       COALESCE(copy_embeddings, 0) AS copy_embeddings,
                       COALESCE(power_managed, FALSE) AS power_managed,
                       last_sync_at, last_unreachable_at, last_unreachable_reason
                FROM federation_peers WHERE id = $1::uuid
                """,
                peer_id,
            )
        )

    async def update_peer_schema_check(
        self,
        tx: Transaction,
        peer_id: str,
        peer_version: str | None,
        embed_model: str | None = None,
        embed_dim: int | None = None,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_peers
            SET peer_mnemos_version = $2,
                last_schema_check_at = NOW(),
                peer_embed_model = $3,
                peer_embed_dim = $4
            WHERE id = $1::uuid
            """,
            peer_id,
            peer_version,
            embed_model,
            embed_dim,
        )

    async def record_sync_lag(
        self,
        tx: Transaction,
        peer_id: str,
        *,
        last_cursor_ts: Any | None = None,
        lag_seconds: float | None = None,
        rows_pulled: int | None = None,
        rows_last_sync: int | None = None,
        embedding_status: str | None = None,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_peers
            SET last_cursor_ts = $2,
                lag_seconds = $3,
                rows_last_sync = $4,
                embedding_status = $5
            WHERE id = $1::uuid
            """,
            peer_id,
            last_cursor_ts,
            lag_seconds,
            rows_pulled if rows_pulled is not None else rows_last_sync,
            embedding_status,
        )

    async def record_consecutive_failures(self, tx: Transaction, peer_id: str, value: int) -> None:
        await _postgres_tx(tx).conn.execute(
            "UPDATE federation_peers SET consecutive_failures = $2 WHERE id = $1::uuid",
            peer_id,
            int(value),
        )

    # ── Sleeping-peer state (docs/federation-sleeping-peers.md) ───────────

    async def record_unreachable_peer(self, tx: Transaction, peer_id: str, *, reason: str) -> None:
        """Record a pass that never reached the peer. See the ABC docstring."""
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_peers
               SET last_unreachable_at = NOW(),
                   last_unreachable_reason = $2
             WHERE id = $1::uuid
            """,
            peer_id,
            reason,
        )

    async def list_peer_reachability(self, tx: Transaction) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT id::text, name, sync_interval_secs, last_sync_at,
                   last_unreachable_at, last_unreachable_reason,
                   COALESCE(power_managed, FALSE) AS power_managed
              FROM federation_peers
             WHERE enabled
             ORDER BY name
            """
        )
        return [{**dict(row), "power_managed": _peer_flag(row["power_managed"])} for row in rows]

    async def list_federated_memory_hashes(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        namespace: str | None = None,
    ) -> list[Row]:
        params: list[Any] = [f"fed:{peer_name}:%", peer_name]
        sql = [
            """
            SELECT id, content, updated, federation_remote_updated
            FROM memories
            WHERE id LIKE $1
              AND federation_source = $2
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
            """
        ]
        if namespace:
            sql.append("AND namespace = $3")
            params.append(namespace)
        result = await _postgres_tx(tx).conn.fetch("".join(sql), *params)
        out: list[Row] = []
        for row in result:
            record = dict(row)
            content = record.get("content") or ""
            out.append(
                {
                    "id": record["id"],
                    "content_hash": hashlib.sha256(str(content).encode("utf-8")).hexdigest(),
                    "updated": record.get("federation_remote_updated") or record.get("updated"),
                }
            )
        return out

    async def record_schema_abort(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        peer_version: str | None,
        cursor_before: Any,
        error: str,
        is_transient: bool,
    ) -> None:
        conn = _postgres_tx(tx).conn
        await self.update_peer_schema_check(tx, peer_id, peer_version)
        log_id = await conn.fetchval(
            """
            INSERT INTO federation_sync_log (peer_id, cursor_before)
            VALUES ($1::uuid, $2) RETURNING id
            """,
            peer_id,
            cursor_before,
        )
        await self.finish_sync_log(
            tx,
            log_id=log_id,
            memories_pulled=0,
            memories_new=0,
            memories_updated=0,
            error=error,
            cursor_after=cursor_before,
        )
        if is_transient:
            await conn.execute(
                """
                UPDATE federation_peers
                SET last_sync_at = NOW()
                                  - (sync_interval_secs || ' seconds')::interval
                                  + INTERVAL '60 seconds',
                    last_error = $2,
                    last_error_at = NOW()
                WHERE id = $1::uuid
                """,
                peer_id,
                error,
            )
        else:
            await conn.execute(
                """
                UPDATE federation_peers
                SET last_sync_at = NOW(),
                    last_error = $2,
                    last_error_at = NOW()
                WHERE id = $1::uuid
                """,
                peer_id,
                error,
            )

    async def create_sync_log(self, tx: Transaction, peer_id: str, cursor_before: Any) -> Any:
        return await _postgres_tx(tx).conn.fetchval(
            """
            INSERT INTO federation_sync_log (peer_id, cursor_before)
            VALUES ($1::uuid, $2) RETURNING id
            """,
            peer_id,
            cursor_before,
        )

    async def finish_sync_log(
        self,
        tx: Transaction,
        *,
        log_id: Any,
        memories_pulled: int,
        memories_new: int,
        memories_updated: int,
        error: str | None,
        cursor_after: Any,
        events_received: int = 0,
        rows_without_embedding: int = 0,
        skipped_deleted: int = 0,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_sync_log
            SET finished_at = NOW(),
                memories_pulled = $2,
                memories_new = $3,
                memories_updated = $4,
                error = $5,
                cursor_after = $6,
                events_received = $7,
                rows_without_embedding = $8,
                skipped_deleted = $9
            WHERE id = $1::uuid
            """,
            log_id,
            memories_pulled,
            memories_new,
            memories_updated,
            error,
            cursor_after,
            events_received,
            rows_without_embedding,
            skipped_deleted,
        )

    async def record_sync_error(self, tx: Transaction, peer_id: str, error: str) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_peers
            SET last_sync_at = NOW(), last_error = $2, last_error_at = NOW()
            WHERE id = $1::uuid
            """,
            peer_id,
            error,
        )

    async def record_sync_success(
        self,
        tx: Transaction,
        peer_id: str,
        cursor: Any,
        total_pulled: int,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE federation_peers
            SET last_sync_at = NOW(),
                last_sync_cursor = $2,
                last_error = NULL,
                last_error_at = NULL,
                last_unreachable_at = NULL,
                last_unreachable_reason = NULL,
                total_pulled = total_pulled + $3
            WHERE id = $1::uuid
            """,
            peer_id,
            cursor,
            total_pulled,
        )

    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        Postgres keeps the vector in the ``memories.embedding`` column
        (pgvector), so a NULL there is the missing-vector signal. A
        replica that copied no vectors is FTS-only: vector search
        excludes NULL embeddings.
        """
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT federation_source AS peer_name, COUNT(*) AS n
            FROM memories
            WHERE federation_source IS NOT NULL
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
              AND embedding IS NULL
            GROUP BY federation_source
            """
        )
        return {str(row["peer_name"]): int(row["n"]) for row in rows}

    async def list_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        after_id: str | None = None,
        limit: int = 100,
        peer_name: str | None = None,
    ) -> list[Row]:
        """F-3: the local-embed queue -- pulled rows with no vector.

        Postgres keeps the vector in the inline ``memories.embedding``
        column (pgvector), so a NULL there is the missing-vector signal.
        Keyset-paginated by ``id`` so a pass can walk the whole queue
        without holding it in memory.
        """
        clauses = [
            "federation_source IS NOT NULL",
            "deleted_at IS NULL",
            "archived_at IS NULL",
            "consolidated_into IS NULL",
            "embedding IS NULL",
        ]
        params: list[Any] = []
        if after_id is not None:
            clauses.append(f"id > ${len(params) + 1}")
            params.append(after_id)
        if peer_name is not None:
            clauses.append(f"federation_source = ${len(params) + 1}")
            params.append(peer_name)
        params.append(max(1, min(int(limit), 1000)))
        return list(
            await _postgres_tx(tx).conn.fetch(
                "SELECT id AS id, content AS content, metadata AS metadata, content_hash AS content_hash "
                "FROM memories "
                f"WHERE {' AND '.join(clauses)} "
                f"ORDER BY id LIMIT ${len(params)}",
                *params,
            )
        )

    async def count_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        peer_name: str | None = None,
    ) -> int:
        """F-3: depth of the local-embed queue, optionally for one peer."""
        clauses = [
            "federation_source IS NOT NULL",
            "deleted_at IS NULL",
            "archived_at IS NULL",
            "consolidated_into IS NULL",
            "embedding IS NULL",
        ]
        params: list[Any] = []
        if peer_name is not None:
            clauses.append(f"federation_source = ${len(params) + 1}")
            params.append(peer_name)
        row = await _postgres_tx(tx).conn.fetchrow(
            f"SELECT COUNT(*) AS n FROM memories WHERE {' AND '.join(clauses)}",
            *params,
        )
        return int(row["n"]) if row else 0

    async def list_due_peers(self, tx: Transaction, *, limit: int = 10) -> list[Row]:
        return list(
            await _postgres_tx(tx).conn.fetch(
                """
            SELECT id::text, name, sync_interval_secs, last_sync_at
            FROM federation_peers
            WHERE enabled
              AND (last_sync_at IS NULL
                   OR last_sync_at + (sync_interval_secs || ' seconds')::interval <= NOW())
            ORDER BY COALESCE(
                last_sync_at + (sync_interval_secs || ' seconds')::interval,
                'epoch'::timestamptz
            )
            LIMIT $1
            """,
                limit,
            )
        )

    async def list_namespace_digest_rows(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        where = "m.namespace = $1" if namespace else "1 = 1"
        params: list[Any] = [namespace] if namespace else []
        limit_placeholder = f"${len(params) + 1}"
        params.append(limit)
        result = await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id, m.content, m.updated
            FROM memories m
            WHERE {where}
              AND {_eligibility.eligible_for_federation("m", dialect="postgres")}
            ORDER BY m.updated ASC, m.id ASC
            LIMIT {limit_placeholder}
            """,
            *params,
        )
        out: list[Row] = []
        for row in result:
            content = row["content"] or ""
            if hasattr(content, "read"):
                content = content.read()
            if isinstance(content, (bytes, bytearray)):
                content = content.decode("utf-8", "replace")
            out.append(
                {
                    "id": row["id"],
                    "content_hash": hashlib.sha256(str(content).encode("utf-8")).hexdigest(),
                    "updated": row["updated"],
                }
            )
        return out

    async def fetch_federated_memory_marker(self, tx: Transaction, local_id: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT federation_remote_updated, deleted_at, id, federation_source FROM memories WHERE id = $1 FOR UPDATE",
            local_id,
        )

    async def fetch_federated_memory_markers(
        self,
        tx: Transaction,
        local_ids: Sequence[str],
    ) -> dict[str, Row]:
        if not local_ids:
            return {}
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT id, federation_remote_updated, deleted_at, federation_source
            FROM memories
            WHERE id = ANY($1::text[]) ORDER BY id FOR UPDATE
            """,
            list(local_ids),
        )
        return {str(row["id"]): row for row in rows}

    async def restore_federated_memory_after_local_damage(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
        content: str,
        verbatim_content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        namespace: str,
    ) -> bool:
        """F-3: restore a replica that a LOCAL sweep damaged, in place."""
        result = await _postgres_tx(tx).conn.execute(
            """
            UPDATE memories
               SET content = $3,
                   verbatim_content = $4,
                   category = $5,
                   subcategory = $6,
                   metadata = $7::jsonb,
                   namespace = $8,
                   deleted_at = NULL,
                   archived_at = NULL,
                   consolidated_into = NULL,
                   consolidated_at = NULL
             WHERE id = $1
               AND federation_source = $2
               AND (deleted_at IS NOT NULL
                    OR archived_at IS NOT NULL
                    OR consolidated_into IS NOT NULL)
               AND (deleted_at IS NULL OR NOT EXISTS (
                   SELECT 1 FROM deletion_log d WHERE d.memory_id = memories.id
               ))
            """,
            local_id,
            peer_name,
            content,
            verbatim_content,
            category,
            subcategory,
            metadata_json,
            namespace,
        )
        if not _pg_result_count(result):
            return False
        from mnemos.persistence.memory_references import remove_replica_archive

        await remove_replica_archive(tx, local_id)
        return True

    async def insert_federated_memory(
        self,
        tx: Transaction,
        *,
        local_id: str,
        content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str,
        quality_rating: int,
        namespace: str,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        peer_name: str,
        remote_updated: Any,
    ) -> bool:
        try:
            result = await _postgres_tx(tx).conn.execute(
                """
                INSERT INTO memories
                  (id, content, category, subcategory, metadata, verbatim_content,
                   quality_rating, owner_id, namespace, permission_mode,
                   source_model, source_provider, source_session, source_agent,
                   federation_source, federation_remote_updated, created, updated)
                VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, 'federation', $8, 644,
                        $9, $10, $11, $12, $13, $14::timestamptz, NOW(),
                        COALESCE($14::timestamptz, NOW()))
                ON CONFLICT (id) DO NOTHING
                """,
                local_id,
                content,
                category,
                subcategory,
                metadata_json,
                verbatim_content,
                quality_rating,
                namespace,
                source_model,
                source_provider,
                source_session,
                source_agent,
                peer_name,
                remote_updated,
            )
            return _pg_result_count(result) > 0
        except asyncpg.UniqueViolationError:
            # A different unique constraint is an actual data-integrity error.
            raise

    async def update_federated_memory_if_newer(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
        content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str,
        quality_rating: int,
        namespace: str,
        remote_updated: Any,
    ) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            """
            UPDATE memories SET
              content = $2, category = $3, subcategory = $4,
              metadata = $5::jsonb, verbatim_content = $6,
              quality_rating = $7, namespace = $8,
              federation_remote_updated = $9::timestamptz,
              updated = COALESCE($9::timestamptz, NOW())
            WHERE id = $1
              AND federation_source = $10
              AND deleted_at IS NULL
              AND (
                  federation_remote_updated IS NULL
                  OR federation_remote_updated < $9::timestamptz
              )
            """,
            local_id,
            content,
            category,
            subcategory,
            metadata_json,
            verbatim_content,
            quality_rating,
            namespace,
            remote_updated,
            peer_name,
        )
        return _pg_result_count(result) > 0

    async def apply_consolidation_tombstone(
        self,
        tx: Transaction,
        *,
        local_id: str,
        local_canonical_id: str,
        consolidated_at: Any,
        remote_id: str,
        canonical_remote_id: str,
        peer_name: str,
    ) -> bool:
        conn = _postgres_tx(tx).conn
        scope = """
            id = $1 AND federation_source = $5::text
              AND deleted_at IS NULL
              AND consolidated_into IS DISTINCT FROM $2
              AND EXISTS (
                  SELECT 1 FROM memories
                  WHERE id = $2 AND deleted_at IS NULL AND federation_source = $5::text
              )
        """
        metadata = """
            COALESCE(metadata, '{}'::jsonb) || jsonb_build_object(
                'federation_consolidation', jsonb_build_object(
                    'remote_id', $3::text, 'remote_consolidated_into', $4::text, 'peer', $5::text
                )
            )
        """
        args = (local_id, local_canonical_id, remote_id, canonical_remote_id, peer_name)
        row = await conn.fetchrow(
            f"SELECT (permission_mode IS DISTINCT FROM 400 OR metadata IS DISTINCT FROM ({metadata})) "
            f"AS snapshot_changed FROM memories WHERE {scope} FOR UPDATE",
            *args,
        )
        if row is None:
            return False
        if row["snapshot_changed"]:
            await _snapshot_consolidation_baselines(conn, [local_id])
        result = await conn.execute(
            f"""
            UPDATE memories
               SET consolidated_into = $2,
                   consolidated_at = COALESCE($6::timestamptz, NOW()),
                   permission_mode = 400,
                   metadata = {metadata}
             WHERE {scope}
            """,
            *args,
            consolidated_at,
        )
        return _pg_result_count(result) > 0

    async def _delete_replica_row(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        local_id = f"fed:{peer_name}:{memory_id}"
        result = await _postgres_tx(tx).conn.execute(
            """
            DELETE FROM memories
            WHERE id = $1
              AND federation_source = $2
            """,
            local_id,
            peer_name,
        )
        return _pg_result_count(result)

    # ── MN-24: repair rows fenced before the replica fence existed ───────

    async def fetch_fenced_damaged_replicas(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        args: list[Any] = [peer_name]
        where = (
            "WHERE m.federation_source = $1 "
            "AND (m.deleted_at IS NOT NULL "
            "OR m.archived_at IS NOT NULL "
            "OR m.consolidated_into IS NOT NULL)"
        )
        if after_id is not None:
            args.append(after_id)
            where += f" AND m.id > ${len(args)}"
        args.append(max(1, int(limit)))
        n = len(args)
        return await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id AS local_id,
                   substr(m.id, length(m.federation_source) + 6) AS remote_id,
                   m.deleted_at AS deleted_at, m.archived_at AS archived_at,
                   m.consolidated_into AS consolidated_into, m.metadata AS metadata,
                   frs.withdrawn AS withdrawn
            FROM memories m
            LEFT JOIN federation_receive_state frs
              ON frs.peer_name = m.federation_source
             AND frs.remote_id = substr(m.id, length(m.federation_source) + 6)
            {where}
            ORDER BY m.id ASC
            LIMIT ${n}
            """,
            *args,
        )

    async def clear_federation_receive_fence(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        remote_id: str,
    ) -> int:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM federation_receive_state WHERE peer_name = $1 AND remote_id = $2",
            peer_name,
            remote_id,
        )
        return _pg_result_count(result)

    async def clear_federation_peer_cursors(
        self,
        tx: Transaction,
        *,
        peer_id: str,
    ) -> int:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM federation_peer_cursors WHERE peer_id = $1",
            peer_id,
        )
        return _pg_result_count(result)

    async def delete_federated_archive_blob(
        self,
        tx: Transaction,
        *,
        local_id: str,
    ) -> int:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM memory_archive WHERE id = $1",
            local_id,
        )
        return _pg_result_count(result)

    # ── F-15 parity / reconcile (read-only, keyset-paged) ────────────────

    async def fetch_parity_page(
        self,
        tx: Transaction,
        *,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        # ``remote_id`` is derived from the local key (``fed:<peer>:<id>``)
        # rather than taken from metadata, so a replica and its source agree
        # on identity even when the receiver never wrote the metadata column.
        # The peer filter is applied by the caller (``parity._replica_keyset``
        # compares ``peer_name`` after the page), so this is the whole
        # ``fed:*`` population in ``local_id`` order.
        where = "WHERE m.federation_source IS NOT NULL"
        args: list[Any] = []
        if after_id is not None:
            args.append(after_id)
            where += f" AND m.id > ${len(args)}"
        args.append(max(1, int(limit)))
        return await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id AS local_id, m.federation_source AS peer_name,
                   substr(m.id, length(m.federation_source) + 6) AS remote_id,
                   m.content_hash AS content_hash,
                   CASE WHEN me.memory_id IS NULL THEN 0 ELSE 1 END AS has_embedding
            FROM memories m
            LEFT JOIN memory_embeddings me ON me.memory_id = m.id
            {where}
            ORDER BY m.id ASC
            LIMIT ${len(args)}
            """,
            *args,
        )

    async def fetch_source_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        query_parts = [_eligibility.eligible_for_federation("m", dialect="postgres")]
        args: list[Any] = []
        if after_id is not None:
            args.append(after_id)
            query_parts.append(f"m.id > ${len(args)}")
        if namespaces:
            args.append(list(namespaces))
            query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            query_parts.append(f"m.category = ANY(${len(args)})")
        args.append(max(1, int(limit)))
        where_clause = " AND ".join(query_parts)
        return await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id AS id, m.content_hash AS content_hash
            FROM memories m
            WHERE {where_clause}
            ORDER BY m.id ASC
            LIMIT ${len(args)}
            """,
            *args,
        )

    async def fetch_source_charon_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        query_parts = [_eligibility.eligible_for_federation_export("m", dialect="postgres")]
        args: list[Any] = []
        if after_id is not None:
            args.append(after_id)
            query_parts.append(f"m.id > ${len(args)}")
        if namespaces:
            args.append(list(namespaces))
            query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            query_parts.append(f"m.category = ANY(${len(args)})")
        args.append(max(1, int(limit)))
        where_clause = " AND ".join(query_parts)
        return await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id AS id, m.content_hash AS content_hash
            FROM memories m
            WHERE {where_clause}
            ORDER BY m.id ASC
            LIMIT ${len(args)}
            """,
            *args,
        )

    async def fetch_source_pullable_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        # The PULLABLE population: the feed's own predicate
        # (``eligible_for_federation``) -- the same one
        # ``fetch_source_export_keyset_page`` applies -- so the two pages
        # agree by construction. Its difference from the CHARON page is the
        # F-2 "exportable but unservable" population.
        query_parts = [_eligibility.eligible_for_federation("m", dialect="postgres")]
        args: list[Any] = []
        if after_id is not None:
            args.append(after_id)
            query_parts.append(f"m.id > ${len(args)}")
        if namespaces:
            args.append(list(namespaces))
            query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            query_parts.append(f"m.category = ANY(${len(args)})")
        args.append(max(1, int(limit)))
        where_clause = " AND ".join(query_parts)
        return await _postgres_tx(tx).conn.fetch(
            f"""
            SELECT m.id AS id, m.content_hash AS content_hash
            FROM memories m
            WHERE {where_clause}
            ORDER BY m.id ASC
            LIMIT ${len(args)}
            """,
            *args,
        )

    async def count_exportable_rows(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
    ) -> int:
        query_parts = [_eligibility.eligible_for_federation("m", dialect="postgres")]
        args: list[Any] = []
        if namespaces:
            args.append(list(namespaces))
            query_parts.append(f"m.namespace = ANY(${len(args)})")
        if categories:
            args.append(list(categories))
            query_parts.append(f"m.category = ANY(${len(args)})")
        where_clause = " AND ".join(query_parts)
        value = await _postgres_tx(tx).conn.fetchval(
            f"SELECT COUNT(*) FROM memories m WHERE {where_clause}",
            *args,
        )
        return int(value or 0)

    async def redispatch_federation_journal(self, tx: Transaction, *, memory_ids: Sequence[str]) -> int:
        from mnemos.persistence.federation_journal import redispatch_memory_ids

        return await redispatch_memory_ids(tx, memory_ids)


@asynccontextmanager
async def _barrier_savepoint(conn: Any) -> AsyncIterator[Any]:
    """Savepoint around replica-barrier probe SQL.

    Barrier probes can raise server-side errors (``pg_current_wal_lsn()``
    on a standby, a rejected ``WAIT FOR LSN``), and any error inside an
    open PostgreSQL transaction aborts the caller's whole transaction.
    The savepoint rolls back only the probe, leaving ``tx`` usable.
    Connections without ``transaction()`` (test stubs) get a no-op scope.
    """
    begin = getattr(conn, "transaction", None)
    if begin is None:
        yield conn
        return
    async with begin():
        yield conn


class PostgresReplicaConsistencyRepository(ReplicaConsistencyRepository):
    """Read-your-writes barrier for Postgres hot-standby replicas.

    Off unless requested: ``wait_for_commit(None)`` returns True at once.
    On PostgreSQL 19+ the barrier is one ``WAIT FOR LSN`` statement built
    by ``epimone.pgversion.wait_for_lsn_sql`` (bounded timeout, NO_THROW).
    NO_THROW never raises on timeout or on a primary (``not in recovery``):
    it returns normally with a status, so the barrier confirms the replay
    position with ``pg_wal_lsn_diff`` afterwards and only answers True when
    the LSN is actually replayed. Before 19 the same LSN is covered by a
    bounded poll of ``pg_last_wal_replay_lsn()`` compared against the target
    with ``pg_wal_lsn_diff``. A primary (``pg_is_in_recovery()`` false) is
    already at or beyond its own current WAL position and reads True at once,
    with or without a bound; a standby with no readable replay position waits
    until its bound expires. Every probe runs inside a savepoint so a
    server-side error cannot abort the caller's transaction.
    """

    _POLL_INTERVAL_S = 0.05

    _LSN_RE = re.compile(r"^[0-9A-Fa-f]+/[0-9A-Fa-f]+$")

    async def commit_lsn(self, tx: Transaction) -> str | None:
        conn = _postgres_tx(tx).conn
        try:
            async with _barrier_savepoint(conn):
                return await conn.fetchval("SELECT pg_current_wal_lsn()::text")
        except Exception:
            return None

    async def wait_for_commit(
        self,
        tx: Transaction,
        lsn: str | None,
        *,
        timeout_ms: int | None = None,
    ) -> bool:
        if not lsn:
            return True
        if not self._LSN_RE.match(lsn):
            raise ReplicaConsistencyError(f"invalid Postgres LSN: {lsn!r}")
        if timeout_ms is not None and int(timeout_ms) < 0:
            raise ReplicaConsistencyError(f"timeout_ms must be non-negative: {timeout_ms!r}")
        conn = _postgres_tx(tx).conn
        version: int | None = None
        try:
            async with _barrier_savepoint(conn):
                version = int(await conn.fetchval("SHOW server_version_num"))
        except Exception:
            version = None
        statement = None
        if version is not None:
            try:
                statement = wait_for_lsn_sql(lsn, version, timeout_ms=timeout_ms)
            except ValueError:
                statement = None
        if statement is not None:
            try:
                async with _barrier_savepoint(conn):
                    await conn.execute(statement)
            except Exception:
                return False
            # NO_THROW returns normally on timeout/primary ("not in
            # recovery"), discarding its status would read as replayed.
            # Confirm the replay position before answering True.
            return await self._poll_replay_lsn(conn, lsn, timeout_ms=0)
        return await self._poll_replay_lsn(conn, lsn, timeout_ms)

    async def _replay_diff(self, conn: Any, lsn: str) -> int | None:
        """Signed ``target - replayed`` via ``pg_wal_lsn_diff``.

        Returns ``0`` when the connection is a primary (``pg_is_in_recovery()``
        is false), because the primary's current WAL position already includes
        the requested LSN. Otherwise, return the signed target-minus-replay LSN
        when available, or ``None`` while a standby has not reached a readable
        replay position or the value cannot be parsed.
        """
        try:
            async with _barrier_savepoint(conn):
                in_recovery = await conn.fetchval("SELECT pg_is_in_recovery()")
        except Exception:
            return None
        if in_recovery is False:
            return 0
        try:
            async with _barrier_savepoint(conn):
                diff = await conn.fetchval("SELECT pg_wal_lsn_diff($1, pg_last_wal_replay_lsn())", lsn)
        except Exception:
            return None
        if diff is None:
            return None
        try:
            return int(diff)
        except (TypeError, ValueError):
            return None

    async def _poll_replay_lsn(self, conn: Any, lsn: str, timeout_ms: int | None = None) -> bool:
        """Poll ``pg_last_wal_replay_lsn`` for servers before 19.

        ``timeout_ms=None`` waits without a bound; a numeric timeout bounds
        the poll and reads as False on expiry (NO_THROW). A primary reads as
        satisfied at once whether the wait is bounded or unbounded.
        """
        # A single confirm read (``timeout_ms=0``): no wait loop.
        if timeout_ms is not None and int(timeout_ms) <= 0:
            diff = await self._replay_diff(conn, lsn)
            return diff is not None and diff <= 0
        deadline: float | None = None
        if timeout_ms is not None:
            deadline = time.monotonic() + max(0, int(timeout_ms)) / 1000.0
        while True:
            diff = await self._replay_diff(conn, lsn)
            if diff is not None and diff <= 0:
                return True
            if deadline is not None and time.monotonic() >= deadline:
                return False
            await asyncio.sleep(self._POLL_INTERVAL_S)


class PostgresStateRepository(StateRepository):
    """state.value is now TEXT on PG (migrations_v4_2_state_value_text.sql).

    Pass-through with no JSON shape coupling — the column matches
    SqliteStateRepository's TEXT contract exactly. Callers who want
    JSON shape (e.g. the HTTP /v1/state route) wrap their payloads
    in json.dumps at the API edge.
    """

    async def get(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT key, value, updated::text AS updated, version, owner_id, namespace FROM state "
            "WHERE owner_id = $1 AND namespace = $2 AND key = $3 "
            "AND deleted_at IS NULL",
            owner_id,
            namespace,
            key,
        )

    async def set(
        self,
        tx: Transaction,
        key: str,
        value: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        expires_at: Any | None = None,
    ) -> Row | None:
        _ = expires_at
        return await _postgres_tx(tx).conn.fetchrow(
            """
            INSERT INTO state (owner_id, namespace, key, value, updated)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (owner_id, namespace, key) DO UPDATE
            SET value = $4,
                updated = NOW(),
                version = state.version + 1
            WHERE state.deleted_at IS NULL
            RETURNING key, value, updated::text AS updated, version, owner_id, namespace
            """,
            owner_id,
            namespace,
            key,
            value,
        )

    async def delete(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM state WHERE owner_id = $1 AND namespace = $2 AND key = $3 AND deleted_at IS NULL",
            owner_id,
            namespace,
            key,
        )
        return _pg_result_count(result) > 0

    async def list_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Row]:
        args: list[Any] = [owner_id, namespace]
        sql = (
            "SELECT key, updated::text AS updated, version, owner_id, namespace FROM state "
            "WHERE owner_id = $1 AND namespace = $2 "
            "AND deleted_at IS NULL ORDER BY key"
        )
        if limit is not None:
            args.extend([limit, offset])
            sql += " LIMIT $3 OFFSET $4"
        return list(await _postgres_tx(tx).conn.fetch(sql, *args))

    async def delete_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> int:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM state WHERE owner_id = $1 AND namespace = $2 AND deleted_at IS NULL",
            owner_id,
            namespace,
        )
        return _pg_result_count(result)


def _iso_or_none(value: Any) -> str | None:
    """Coerce a datetime / None to ISO 8601 string or None."""
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


class PostgresAuditChainRepository(AuditChainRepository):
    """Postgres impl of the v6.2 M-2.2.1 audit chain repository.

    Tables: ``memory_audit_chain`` + ``memory_audit_roots``
    (migrations 0029 + 0030; shipped at 932b127).

    Atomicity: all operations run inside the caller's tx so audit
    inserts and the memory UPSERT commit together. The sealer's
    claim/stamp pair uses ``FOR UPDATE SKIP LOCKED`` so concurrent
    sealer instances coexist (single-row lock per entry).
    """

    async def get_latest_audit_entry(
        self,
        tx: Transaction,
        memory_id: bytes,
    ) -> Row | None:
        row = await _postgres_tx(tx).conn.fetchrow(
            """
            SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM memory_audit_chain
            WHERE memory_id = $1
            ORDER BY signed_at DESC
            LIMIT 1
            """,
            memory_id,
        )
        return dict(row) if row is not None else None

    async def insert_audit_entry(
        self,
        tx: Transaction,
        *,
        entry_id: bytes,
        memory_id: bytes,
        prev_entry_id: bytes | None,
        prev_entry_hash: bytes | None,
        op: str,
        payload_hash: bytes,
        writer_id: str,
        writer_pubkey: bytes,
        signature: bytes,
        signed_at: Any,
        actor: str = "",
    ) -> None:
        if isinstance(signed_at, str):
            signed_at = datetime.fromisoformat(signed_at.replace("Z", "+00:00"))
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO memory_audit_chain (
                entry_id, memory_id, prev_entry_id, prev_entry_hash,
                op, payload_hash, writer_id, writer_pubkey,
                signature, signed_at, actor
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            """,
            entry_id,
            memory_id,
            prev_entry_id,
            prev_entry_hash,
            op,
            payload_hash,
            writer_id,
            writer_pubkey,
            signature,
            signed_at,
            actor,
        )

    async def claim_unsealed_window(
        self,
        tx: Transaction,
        *,
        max_window_seconds: int,
        limit: int,
    ) -> list[Row]:
        """Claim oldest unsealed entries whose signed_at is older than
        ``now - max_window_seconds``. SKIP LOCKED lets concurrent
        sealer instances coexist (Postgres 9.5+; available since
        forever in our supported range).
        """
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT entry_id, signature, signed_at
            FROM memory_audit_chain
            WHERE global_root IS NULL
              AND signed_at <= NOW() - ($1 || ' seconds')::interval
            ORDER BY signed_at ASC, entry_id ASC
            LIMIT $2
            FOR UPDATE SKIP LOCKED
            """,
            str(max_window_seconds),
            limit,
        )
        return [dict(r) for r in rows]

    async def stamp_window_with_root(
        self,
        tx: Transaction,
        *,
        entry_ids: list[bytes],
        global_root: bytes,
        starting_seq: int,
    ) -> None:
        if not entry_ids:
            return
        # Use unnest + WITH ORDINALITY to preserve per-id seq order.
        await _postgres_tx(tx).conn.execute(
            """
            WITH ordered AS (
                SELECT unnest($1::bytea[]) AS entry_id,
                       generate_series($3::bigint,
                                       $3::bigint + array_length($1, 1) - 1) AS seq
            )
            UPDATE memory_audit_chain m
            SET global_root = $2,
                global_seq = o.seq
            FROM ordered o
            WHERE m.entry_id = o.entry_id
            """,
            entry_ids,
            global_root,
            starting_seq,
        )

    async def insert_audit_root(
        self,
        tx: Transaction,
        *,
        global_root: bytes,
        window_start: Any,
        window_end: Any,
        entry_count: int,
        root_signature: bytes,
        signer_pubkey: bytes,
        sealed_at: Any,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO memory_audit_roots (
                global_root, window_start, window_end, entry_count,
                root_signature, signer_pubkey, sealed_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """,
            global_root,
            window_start,
            window_end,
            entry_count,
            root_signature,
            signer_pubkey,
            sealed_at,
        )

    async def get_audit_root(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> Row | None:
        row = await _postgres_tx(tx).conn.fetchrow(
            """
            SELECT global_root, entry_count, root_signature, signer_pubkey, sealed_at
            FROM memory_audit_roots
            WHERE global_root = $1
            """,
            global_root,
        )
        return dict(row) if row is not None else None

    async def list_window_entries(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT entry_id, memory_id, signature, signed_at,
                   global_seq, payload_hash, op
            FROM memory_audit_chain
            WHERE global_root = $1
            ORDER BY signed_at ASC, entry_id ASC
            """,
            global_root,
        )
        return [dict(r) for r in rows]

    async def get_audit_entry_by_id(
        self,
        tx: Transaction,
        entry_id: bytes,
    ) -> Row | None:
        row = await _postgres_tx(tx).conn.fetchrow(
            """
            SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM memory_audit_chain
            WHERE entry_id = $1
            """,
            entry_id,
        )
        return dict(row) if row is not None else None

    async def get_chain_stats(self, tx: Transaction) -> dict:
        conn = _postgres_tx(tx).conn
        chain_stats = await conn.fetchrow(
            """
            SELECT
                COUNT(*)::bigint AS total_entries,
                COUNT(*) FILTER (WHERE global_root IS NULL)::bigint AS unsealed_count,
                MIN(signed_at) FILTER (WHERE global_root IS NULL) AS oldest_unsealed_signed_at
            FROM memory_audit_chain
            """
        )
        root_stats = await conn.fetchrow(
            """
            SELECT
                COUNT(*)::bigint AS sealed_root_count,
                MAX(sealed_at) AS last_sealed_at
            FROM memory_audit_roots
            """
        )
        return {
            "total_entries": int(chain_stats["total_entries"] or 0),
            "unsealed_count": int(chain_stats["unsealed_count"] or 0),
            "oldest_unsealed_signed_at": _iso_or_none(chain_stats["oldest_unsealed_signed_at"]),
            "sealed_root_count": int(root_stats["sealed_root_count"] or 0),
            "last_sealed_at": _iso_or_none(root_stats["last_sealed_at"]),
        }

    async def get_latest_audit_entries_batch(
        self,
        tx: Transaction,
        memory_ids: list[bytes],
    ) -> dict[bytes, Row]:
        """Batch via DISTINCT ON (memory_id) ... ORDER BY memory_id,
        signed_at DESC. Postgres-specific (DISTINCT ON not portable);
        backends without it fall back to the base impl.
        """
        if not memory_ids:
            return {}
        rows = await _postgres_tx(tx).conn.fetch(
            """
            SELECT DISTINCT ON (memory_id)
                   entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM memory_audit_chain
            WHERE memory_id = ANY($1::bytea[])
            ORDER BY memory_id, signed_at DESC
            """,
            memory_ids,
        )
        return {r["memory_id"]: dict(r) for r in rows}


class PostgresMorpheusRepository(MorpheusRepository):
    """Postgres impl of :class:`MorpheusRepository` (item 11a).

    Wraps the canonical v3.3 ``morpheus_runs`` SQL behind the ABC with
    no behaviour change versus the prior raw-asyncpg path in
    ``mnemos/domain/morpheus/runner.py``. Schema is the canonical
    Postgres shape from ``db/migrations_v3_3_morpheus.sql`` +
    namespace/consolidate/extract migrations (19 columns total).

    The ``sweep_orphan_runs`` CTE-with-FOR-UPDATE-SKIP-LOCKED claim and
    the multi-CTE ``rollback_run`` body both run inside the caller-
    supplied ``tx`` so a partial rollback cannot leak across the
    caller's transaction boundary.

    Item 11c keeps Postgres as the canonical native dialect: JSONB audit
    writes use ``?`` / ``jsonb_set`` / ``to_jsonb`` and cluster member
    predicates use ``ANY(text[])``.  EXTRACT retry state uses
    ``ON CONFLICT`` and successful source claims, triples, and counters
    share the supplied transaction.
    """

    _SWEEP_ORPHAN_RUNS_SQL = """
        WITH orphaned AS (
            SELECT id, started_at
            FROM morpheus_runs
            WHERE status = 'running'
              AND started_at < NOW() - ($1::double precision * INTERVAL '1 hour')
              AND config->>'durable_queue' IS DISTINCT FROM 'true'
            FOR UPDATE SKIP LOCKED
        )
        UPDATE morpheus_runs r
        SET status      = 'failed',
            error       = $2,
            finished_at = NOW()
        FROM orphaned o
        WHERE r.id = o.id
        RETURNING r.id, o.started_at
    """

    _ORPHAN_TIMEOUT_ERROR = "orphan_timeout_sweep"

    async def rollback_blocked_by_live_lease(self, tx: Transaction, run_id: str) -> bool:
        """Return whether a live lease row blocks rollback of this run.

        ``clock_timestamp()`` is evaluated after any lock wait, rather than
        using PostgreSQL's transaction-start timestamp. The row lock keeps a
        lease from being released or replaced before the rollback transaction
        finishes.
        """
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            "SELECT run_id FROM morpheus_run_leases "
            "WHERE run_id = $1::uuid AND expires_at > clock_timestamp() FOR UPDATE",
            run_id,
        )
        return row is not None

    # PostgreSQL uses the same lease contract as the other persistence
    # engines. Row locks serialize claimers, while the lease row fences work
    # across transactions and process restarts.
    supports_queue = True

    async def fetch_run(self, tx: Transaction, run_id: str) -> Row | None:
        return await _postgres_tx(tx).conn.fetchrow(
            "SELECT id, started_at, finished_at, status, phase, triggered_by, "
            "window_started_at, window_ended_at, window_hours, cluster_min_size, "
            "memories_scanned, clusters_found, summaries_created, memories_consolidated, "
            "clusters_consolidated, triples_extracted, memories_processed_for_extraction, "
            "error, config, namespace FROM morpheus_runs WHERE id = $1::uuid",
            run_id,
        )

    async def list_outstanding_runs(self, tx: Transaction) -> list[Any]:
        from mnemos.persistence.morpheus_queue import OutstandingRun, parse_durable_queue_flag

        conn = _postgres_tx(tx).conn
        # Serialize admissions through the same run table that receives the
        # admitted row. This lock conflicts with another admission lock and
        # is held through the insert in the caller's transaction.
        await conn.execute("LOCK TABLE morpheus_runs IN SHARE ROW EXCLUSIVE MODE")
        rows = await conn.fetch(
            "SELECT id, config, namespace FROM morpheus_runs WHERE status = 'running' AND phase IS NOT NULL"
        )
        return [
            OutstandingRun(str(row["id"]), row["namespace"], parse_durable_queue_flag(row["config"])) for row in rows
        ]

    async def begin_queued_run(
        self,
        tx: Transaction,
        *,
        triggered_by: str,
        window_hours: int,
        cluster_min_size: int,
        config: dict,
        namespace: str | None,
    ) -> str:
        from mnemos.persistence.morpheus_queue import QUEUED_PHASE

        run_id = await self.begin_run(
            tx,
            triggered_by=triggered_by,
            window_hours=window_hours,
            cluster_min_size=cluster_min_size,
            config=config,
            namespace=namespace,
        )
        await self.set_phase(tx, run_id, QUEUED_PHASE)
        return run_id

    async def claim_next_run(
        self, tx: Transaction, *, owner: str, lease_seconds: float
    ) -> tuple[str, dict, str] | None:
        from mnemos.persistence.morpheus_queue import (
            CLAIMED_PHASE,
            DURABLE_QUEUE_KEY,
            QUEUED_PHASE,
            parsed_run_config,
        )

        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        conn = _postgres_tx(tx).conn
        # The per-run row lock prevents duplicate claims of one run; the
        # lease-table lock also makes the global one-active-run check atomic
        # when workers select different candidates concurrently.
        await conn.execute("LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE")
        if await conn.fetchval("SELECT 1 FROM morpheus_run_leases WHERE expires_at > clock_timestamp() LIMIT 1"):
            return None
        for _ in range(64):
            row = await conn.fetchrow(
                "SELECT id, config FROM morpheus_runs WHERE status = 'running' AND phase = $1 "
                "ORDER BY started_at, id LIMIT 1 FOR UPDATE SKIP LOCKED",
                QUEUED_PHASE,
            )
            if row is None:
                return None
            run_id = str(row["id"])
            config = parsed_run_config(row["config"])
            if not config.get(DURABLE_QUEUE_KEY):
                await conn.execute(
                    "UPDATE morpheus_runs SET phase = $2 WHERE id = $1::uuid AND phase = $3",
                    run_id,
                    CLAIMED_PHASE,
                    QUEUED_PHASE,
                )
                continue
            token = uuid.uuid4().hex
            lease = await conn.fetchval(
                "INSERT INTO morpheus_run_leases (run_id, owner, token, expires_at) "
                "VALUES ($1::uuid, $2, $3, clock_timestamp() + $4::double precision * INTERVAL '1 second') "
                "ON CONFLICT (run_id) DO NOTHING RETURNING run_id",
                run_id,
                owner,
                token,
                lease_seconds,
            )
            if lease is None:
                continue
            updated = await conn.execute(
                "UPDATE morpheus_runs SET phase = $2 WHERE id = $1::uuid AND phase = $3",
                run_id,
                CLAIMED_PHASE,
                QUEUED_PHASE,
            )
            if _pg_result_count(updated) != 1:
                await conn.execute(
                    "DELETE FROM morpheus_run_leases WHERE run_id = $1::uuid AND owner = $2 AND token = $3",
                    run_id,
                    owner,
                    token,
                )
                continue
            return run_id, config, token
        return None

    async def heartbeat_run(
        self, tx: Transaction, run_id: str, *, owner: str, token: str, lease_seconds: float
    ) -> bool:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        result = await _postgres_tx(tx).conn.execute(
            "UPDATE morpheus_run_leases SET expires_at = clock_timestamp() + $4::double precision * INTERVAL '1 second' "
            "WHERE run_id = $1::uuid AND owner = $2 AND token = $3 AND expires_at > clock_timestamp()",
            run_id,
            owner,
            token,
            lease_seconds,
        )
        return _pg_result_count(result) == 1

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            "DELETE FROM morpheus_run_leases WHERE run_id = $1::uuid AND owner = $2 AND token = $3 "
            "AND expires_at > clock_timestamp()",
            run_id,
            owner,
            token,
        )
        return _pg_result_count(result) == 1

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        row = await _postgres_tx(tx).conn.fetchrow(
            "SELECT owner, token FROM morpheus_run_leases WHERE run_id = $1::uuid "
            "AND expires_at > clock_timestamp() FOR UPDATE",
            run_id,
        )
        return row is not None and str(row["owner"]) == owner and str(row["token"]) == token

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        # PostgreSQL still executes queued jobs while holding the legacy
        # session advisory slot. Take the matching xact lock first: it refuses
        # rollback if a worker owns the slot, and prevents a worker entering
        # after this check until the rollback transaction ends.
        from mnemos.persistence.morpheus_jobs import _EXECUTION_LOCK

        conn = _postgres_tx(tx).conn
        acquired = await conn.fetchval("SELECT pg_try_advisory_xact_lock($1)", _EXECUTION_LOCK)
        if not acquired:
            return True
        row = await _postgres_tx(tx).conn.fetchrow(
            "SELECT 1 FROM morpheus_run_leases WHERE run_id = $1::uuid AND expires_at > clock_timestamp() FOR UPDATE",
            run_id,
        )
        return row is not None

    async def begin_run(
        self,
        tx: Transaction,
        *,
        triggered_by: str,
        window_hours: int,
        cluster_min_size: int,
        config: dict | None,
        namespace: str | None,
    ) -> str:
        conn = _postgres_tx(tx).conn
        window_end = datetime.now(timezone.utc)
        window_start = window_end - timedelta(hours=window_hours)
        row = await conn.fetchrow(
            """
            INSERT INTO morpheus_runs
                (triggered_by, window_started_at, window_ended_at,
                 window_hours, cluster_min_size, config, namespace)
            VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)
            RETURNING id
            """,
            triggered_by,
            window_start,
            window_end,
            int(window_hours),
            int(cluster_min_size),
            json.dumps(config or {}),
            namespace,
        )
        return str(row["id"])

    async def set_phase(self, tx: Transaction, run_id: str, phase: str) -> None:
        await _postgres_tx(tx).conn.execute(
            "UPDATE morpheus_runs SET phase = $2 WHERE id = $1::uuid",
            run_id,
            phase,
        )

    async def update_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        memories_scanned: int | None = None,
        clusters_found: int | None = None,
        summaries_created: int | None = None,
        memories_consolidated: int | None = None,
        clusters_consolidated: int | None = None,
        triples_extracted: int | None = None,
        memories_processed_for_extraction: int | None = None,
    ) -> None:
        sets: list[str] = []
        args: list[Any] = []
        counter_map = (
            ("memories_scanned", memories_scanned),
            ("clusters_found", clusters_found),
            ("summaries_created", summaries_created),
            ("memories_consolidated", memories_consolidated),
            ("clusters_consolidated", clusters_consolidated),
            ("triples_extracted", triples_extracted),
            ("memories_processed_for_extraction", memories_processed_for_extraction),
        )
        for column, value in counter_map:
            if value is not None:
                args.append(int(value))
                sets.append(f"{column} = ${len(args)}")
        if not sets:
            return
        args.append(run_id)
        await _postgres_tx(tx).conn.execute(
            f"UPDATE morpheus_runs SET {', '.join(sets)} WHERE id = ${len(args)}::uuid",
            *args,
        )

    async def increment_extract_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        triples_extracted: int,
        memories_processed: int,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            UPDATE morpheus_runs
            SET triples_extracted = COALESCE(triples_extracted, 0) + $2,
                memories_processed_for_extraction =
                    COALESCE(memories_processed_for_extraction, 0) + $3
            WHERE id = $1::uuid
            """,
            run_id,
            int(triples_extracted),
            int(memories_processed),
        )

    async def finish_run(self, tx: Transaction, run_id: str) -> None:
        await _postgres_tx(tx).conn.execute(
            "UPDATE morpheus_runs SET status = 'success', finished_at = now() WHERE id = $1::uuid",
            run_id,
        )

    async def fail_run(self, tx: Transaction, run_id: str, error: str) -> None:
        await _postgres_tx(tx).conn.execute(
            "UPDATE morpheus_runs SET status = 'failed', finished_at = now(), error = $2 WHERE id = $1::uuid",
            run_id,
            str(error)[:4000],
        )

    async def sweep_orphan_runs(
        self,
        tx: Transaction,
        *,
        threshold_hours: float,
    ) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch(
            self._SWEEP_ORPHAN_RUNS_SQL,
            float(threshold_hours),
            self._ORPHAN_TIMEOUT_ERROR,
        )
        # asyncpg's Record supports both ``r["id"]`` and ``r["started_at"]``
        # via the same Row protocol the rest of the persistence layer uses.
        return [r for r in rows]

    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """Undo every memory mutation tagged with this run.

        Uses the multi-CTE pattern from the original
        ``runner.rollback_run`` so a single statement resets the
        ``triples_extracted_at`` mark on every memory touched by this
        run's extract output (kg_triples + morpheus_extract_run_memories
        join), restores consolidated originals from the metadata
        audit key, deletes run-created synthesised memories, and
        flips the run row to ``rolled_back`` — all inside the supplied
        ``tx``.

        The audit-log write that the original runner did via
        ``log_morpheus_run_memory_deletions`` is preserved here as a
        separate ``INSERT`` so the same callable signature holds;
        audit + rollback commit or fail together inside the caller's
        transaction.
        """
        # Rows this run created are removed and recorded below.
        await lock_memory_identities(tx, None)
        conn = _postgres_tx(tx).conn
        from mnemos.persistence.morpheus_queue import MorpheusExecutionActive

        await conn.execute("LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE")
        await conn.fetchrow("SELECT id FROM morpheus_runs WHERE id = $1::uuid FOR UPDATE", run_id)
        if await self.rollback_blocked_by_lease(tx, run_id):
            raise MorpheusExecutionActive("A MORPHEUS worker holds a live lease; retry rollback after it stops")

        extract_reset = await conn.execute(
            """
            WITH deleted_extract_triples AS (
                DELETE FROM kg_triples
                WHERE extracted_by_run_id = $1::uuid
                RETURNING memory_id
            ), run_memories AS (
                DELETE FROM morpheus_extract_run_memories
                WHERE run_id = $1::uuid
                RETURNING memory_id
            ), affected_memories AS (
                SELECT memory_id FROM deleted_extract_triples
                UNION
                SELECT memory_id FROM run_memories
            )
            UPDATE memories
            SET triples_extracted_at = NULL
            WHERE id IN (
                SELECT DISTINCT memory_id
                FROM affected_memories
                WHERE memory_id IS NOT NULL
            )
            """,
            run_id,
        )
        # _PRE_CONSOLIDATE_PERMISSION_KEY ("pre_consolidate_permission_mode")
        # — fixed string, matches the runner-side constant. Inline here to
        # keep the JSONB operators + key constant in one place.
        _PRE_CONSOLIDATE_PERMISSION_KEY = "pre_consolidate_permission_mode"
        restore_scope = """
            morpheus_run_id = $1::uuid AND deleted_at IS NULL
            AND COALESCE(metadata, '{}'::jsonb) ? $2
        """
        originals = await conn.fetch(
            f"SELECT id FROM memories WHERE {restore_scope} ORDER BY id FOR UPDATE",
            run_id, _PRE_CONSOLIDATE_PERMISSION_KEY,
        )
        original_ids = await _track_morpheus_restorations(tx, originals)
        await _snapshot_consolidation_baselines(conn, original_ids)
        restore = await conn.execute(
            f"""
            UPDATE memories
            SET consolidated_into = NULL,
                consolidated_at = NULL,
                permission_mode = COALESCE(
                    (metadata->>$2)::int,
                    permission_mode
                ),
                metadata = COALESCE(metadata, '{{}}'::jsonb) - $2,
                morpheus_run_id = NULL
            WHERE {restore_scope} AND id = ANY($3::text[])
            """,
            run_id,
            _PRE_CONSOLIDATE_PERMISSION_KEY,
            original_ids,
        )
        # Audit-log the run-created memories before removal. The same
        # transaction also records their federation scope while they exist.
        await _track_morpheus_removals(
            tx,
            run_id,
        )
        designated = await vault_designated_run_ids(tx, run_id)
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
                NOW(),
                'admin_purge',
                $3,
                ARRAY['morpheus.rollback', $1::text]
                    || CASE WHEN id = ANY($4::text[]) THEN ARRAY[$5::text] ELSE ARRAY[]::text[] END
              FROM memories
             WHERE morpheus_run_id = $1::uuid
               AND provenance = 'morpheus_local'
               AND deleted_at IS NULL
            """,
            run_id,
            str(requested_by),
            f"MORPHEUS rollback {run_id}",
            sorted(designated),
            VAULT_DELETION_SOURCE,
        )
        del_result = await conn.execute(
            "DELETE FROM memories WHERE morpheus_run_id = $1::uuid "
            "AND provenance = 'morpheus_local' "
            "AND deleted_at IS NULL",
            run_id,
        )
        run_result = await conn.execute(
            "UPDATE morpheus_runs "
            "SET status = 'rolled_back', finished_at = COALESCE(finished_at, now()) "
            "WHERE id = $1::uuid",
            run_id,
        )
        n_restored = _pg_result_count(restore)
        n_deleted = _pg_result_count(del_result)
        n_run = _pg_result_count(run_result)
        n_extract_reset = _pg_result_count(extract_reset)
        logger.warning(
            "[MORPHEUS] run %s rolled back: %d memories deleted, "
            "%d consolidated rows restored, %d extraction markers reset",
            run_id,
            n_deleted,
            n_restored,
            n_extract_reset,
        )
        return n_deleted, n_run

    async def fetch_cluster_candidates(
        self,
        tx: Transaction,
        *,
        run_id: str,
        max_input_count: int,
    ) -> ClusterCandidateRow | None:
        """Postgres impl of MORPHEUS fetch_cluster_candidates — item 11b.

        Returns the run's cluster-window config + the candidate rows
        pre-materialised to ``list[float]`` in a single transaction.
        Uses the canonical ``embedding::text`` pgvector cast the
        pre-11b runner depended on, parsed by ``_parse_pgvector_text``
        — same path the rest of the Postgres persistence surface uses
        for vector serialisation. ``IS DISTINCT FROM`` and
        ``morpheus_runs.config`` JSONB are native Postgres syntax —
        no dialect translation needed.
        """
        conn = _postgres_tx(tx).conn
        run_row = await conn.fetchrow(
            """
            SELECT cluster_min_size, window_started_at, window_ended_at, namespace
            FROM morpheus_runs WHERE id = $1::uuid
            """,
            run_id,
        )
        if run_row is None:
            return None
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        rows = await conn.fetch(
            f"""
            SELECT id, embedding::text AS embedding_text
              FROM memories
             WHERE created BETWEEN $1 AND $2
               AND provenance IS DISTINCT FROM 'morpheus_local'
               AND morpheus_run_id IS NULL
               AND embedding IS NOT NULL
               AND {eligibility_clause}
               AND ($3::text IS NULL OR namespace = $3)
             ORDER BY created
             LIMIT $4
            """,
            run_row["window_started_at"],
            run_row["window_ended_at"],
            run_row["namespace"],
            int(max_input_count),
        )
        candidates: list[tuple[str, list[float]]] = []
        for row in rows:
            mid = row["id"]
            vec = _parse_pgvector_text(row["embedding_text"])
            if not vec:
                continue
            candidates.append((str(mid), vec))
        return ClusterCandidateRow(
            cluster_min_size=int(run_row["cluster_min_size"]),
            window_started_at=run_row["window_started_at"],
            window_ended_at=run_row["window_ended_at"],
            namespace=run_row["namespace"],
            candidates=candidates,
        )

    async def replay_scan_count(
        self,
        tx: Transaction,
        *,
        run_id: str,
    ) -> int:
        """Postgres implementation of the MORPHEUS REPLAY count — item 11d.

        This is the former ``phase_replay`` query verbatim except that the
        transaction is supplied by the active persistence backend.  It has
        no pgvector reads; ``IS DISTINCT FROM`` is native Postgres SQL.
        """
        conn = _postgres_tx(tx).conn
        count = await conn.fetchval(
            f"""
            SELECT COUNT(*)
              FROM memories m
              JOIN morpheus_runs r ON r.id = $1::uuid
             WHERE m.created BETWEEN r.window_started_at AND r.window_ended_at
               AND m.provenance IS DISTINCT FROM 'morpheus_local'
               AND m.morpheus_run_id IS NULL
               AND {_eligibility.eligible_for_morpheus("m")}
               AND (r.namespace IS NULL OR m.namespace = r.namespace)
            """,
            run_id,
        )
        return int(count or 0)

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """Postgres impl of MORPHEUS merge_run_config — item 11b.

        Uses the native ``config || jsonb_build_object(...)`` operator
        so the write stays a single SQL statement (matches the
        pre-11b runner's ``UPDATE morpheus_runs SET config = config ||
        jsonb_build_object('clusters', $2::jsonb) WHERE id=$1::uuid``
        shape). Postgres can short-circuit this path because the
        ``jsonb_build_object`` literal is built from the ``patch``
        dict on the Python side — the dialect cost is one
        ``jsonb_build_object(k, v, k, v, ...)`` call, not the JSONB
        merge search path, so the native operator stays fast.
        """
        if not patch:
            return
        # Bind both the key AND the value as parameters -- jsonb_build_object
        # accepts a text bind in the key position just as well as a literal,
        # so there is no need to splice caller-supplied keys into the SQL
        # text (this method's signature is a general dict[str, Any] patch,
        # not just the one hardcoded "clusters" key the current runner.py
        # caller happens to pass).
        args: list[Any] = []
        pairs: list[str] = []
        i = 2
        for key, value in patch.items():
            pairs.append(f"${i}::text, ${i + 1}::jsonb")
            args.append(str(key))
            args.append(json.dumps(value))
            i += 2
        assignments = ", ".join(pairs)
        await _postgres_tx(tx).conn.execute(
            f"UPDATE morpheus_runs SET config = config || jsonb_build_object({assignments}) WHERE id = $1::uuid",
            run_id,
            *args,
        )

    async def phase_consolidate(
        self,
        tx: Transaction,
        *,
        run_id: str,
        consolidated_permission_mode: int,
    ) -> MorpheusConsolidationResult | None:
        """Postgres-native CONSOLIDATE persistence for item 11c.

        The run row is locked for the phase.  JSONB key existence and
        ``jsonb_set`` preserve the exact audit key consumed by
        :meth:`rollback_run`; member lists use native ``ANY(text[])``.
        """
        from mnemos.persistence.base import MorpheusConsolidationMemory

        conn = _postgres_tx(tx).conn
        run_row = await conn.fetchrow(
            "SELECT config, cluster_min_size, namespace FROM morpheus_runs WHERE id = $1::uuid FOR UPDATE",
            run_id,
        )
        if run_row is None:
            return None
        config = run_row["config"]
        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        from mnemos.persistence.morpheus_isolation import partition_consolidation_clusters

        clusters = await partition_consolidation_clusters(tx, clusters, dialect="postgres")
        min_size = int(run_row["cluster_min_size"])
        namespace = run_row["namespace"]
        memories_consolidated = 0
        clusters_consolidated = 0
        changed_memories: list[MorpheusConsolidationMemory] = []
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        # F-3: MORPHEUS rewrites permission_mode and metadata -- a local,
        # derived decision -- so it must never touch a replica.
        fence_clause = f"AND {_eligibility.local_sweep_predicate('')}" if _eligibility.local_sweep_predicate("") else ""
        consolidated_metadata = (
            "jsonb_set(COALESCE(metadata, '{}'::jsonb), "
            "'{pre_consolidate_permission_mode}', to_jsonb(permission_mode), true)"
        )
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if len(member_ids) < min_size:
                continue
            rows = list(
                await conn.fetch(
                    f"""
                    SELECT id, recall_count, created, permission_mode,
                           consolidated_into, morpheus_run_id, metadata,
                           content, category, subcategory,
                           (permission_mode IS DISTINCT FROM $3::int OR CASE
                               WHEN jsonb_typeof(metadata) = 'object'
                               THEN metadata IS DISTINCT FROM {consolidated_metadata}
                               ELSE TRUE
                            END) AS snapshot_changed
                      FROM memories
                     WHERE id = ANY($1::text[])
                       AND {eligibility_clause}
                       {fence_clause}
                       AND ($2::text IS NULL OR namespace = $2)
                     FOR UPDATE
                    """,
                    member_ids,
                    namespace,
                    int(consolidated_permission_mode),
                )
            )
            if not rows:
                continue
            canonical = sorted(
                rows,
                key=lambda row: (
                    -int(row["recall_count"] or 0),
                    row["created"],
                    str(row["id"]),
                ),
            )[0]
            canonical_id = str(canonical["id"])
            cluster_count = int(
                await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM memories
                     WHERE id = ANY($1::text[])
                       AND deleted_at IS NULL AND archived_at IS NULL
                       AND consolidated_into = $2
                       AND morpheus_run_id = $3::uuid
                       AND COALESCE(metadata, '{}'::jsonb)
                           ? 'pre_consolidate_permission_mode'
                       AND ($4::text IS NULL OR namespace = $4)
                    """,
                    member_ids,
                    canonical_id,
                    run_id,
                    namespace,
                )
                or 0
            )
            if len(rows) + cluster_count < min_size:
                continue
            await _snapshot_consolidation_baselines(conn, [
                row["id"] for row in rows
                if str(row["id"]) != canonical_id and row["snapshot_changed"]
                and row["consolidated_into"] is None and row["morpheus_run_id"] is None
            ])
            changed_ids_in_cluster: list[str] = []
            for member_id in (str(row["id"]) for row in rows):
                if member_id == canonical_id:
                    continue
                await _postgres_tx(tx).track_federation_memory_changes([member_id])
                result = await conn.execute(
                    f"""
                    UPDATE memories
                       SET consolidated_into = $2,
                           consolidated_at = NOW(),
                           permission_mode = $5,
                           morpheus_run_id = $3::uuid,
                           metadata = {consolidated_metadata}
                     WHERE id = $1
                       AND deleted_at IS NULL AND archived_at IS NULL
                       AND consolidated_into IS NULL AND morpheus_run_id IS NULL
                       {fence_clause}
                       AND ($4::text IS NULL OR namespace = $4)
                    """,
                    member_id,
                    canonical_id,
                    run_id,
                    namespace,
                    int(consolidated_permission_mode),
                )
                if _pg_result_count(result):
                    changed_ids_in_cluster.append(member_id)
                cluster_count += _pg_result_count(result)
            if cluster_count:
                memories_consolidated += cluster_count
                clusters_consolidated += 1
                # Fetch post-change data for changed memories in this cluster
                if changed_ids_in_cluster:
                    changed_rows = await conn.fetch(
                        "SELECT id, content, category, subcategory, metadata FROM memories WHERE id = ANY($1::text[])",
                        changed_ids_in_cluster,
                    )
                    for r in changed_rows:
                        changed_memories.append(
                            MorpheusConsolidationMemory(
                                id=str(r["id"]),
                                content=str(r["content"] or ""),
                                category=r["category"],
                                subcategory=r["subcategory"],
                                metadata=_json_object(r["metadata"]),
                            )
                        )

        await self.update_counters(
            tx,
            run_id,
            memories_consolidated=memories_consolidated,
            clusters_consolidated=clusters_consolidated,
        )
        return MorpheusConsolidationResult(
            memories_consolidated=memories_consolidated,
            clusters_consolidated=clusters_consolidated,
            changed_memories=tuple(changed_memories),
        )

    async def phase_synthesise_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
    ) -> tuple[int, list[MorpheusSynthesisCluster]] | None:
        """Postgres impl of MORPHEUS phase_synthesise_load (item 11c + F01).

        Returns ``(cluster_min_size, clusters)`` so the runner can apply
        the per-(owner_id, namespace) partition while still honoring the
        run's ``cluster_min_size`` (F01 cross-owner privacy isolation,
        b5ca7829). The ``cluster_min_size`` lives on ``morpheus_runs``
        and is read in the same SELECT as ``config`` to avoid an extra
        round-trip.
        """
        conn = _postgres_tx(tx).conn
        run_row = await conn.fetchrow(
            "SELECT cluster_min_size, config FROM morpheus_runs WHERE id = $1::uuid",
            run_id,
        )
        if run_row is None:
            return None
        cluster_min_size = int(run_row["cluster_min_size"])
        config = run_row["config"]
        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        loaded: list[MorpheusSynthesisCluster] = []
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if not member_ids:
                continue
            rows = await conn.fetch(
                f"""
                SELECT id, content, category, owner_id, namespace
                  FROM memories
                 WHERE id = ANY($1::text[]) AND {eligibility_clause}
                """,
                member_ids,
            )
            members = tuple(
                MorpheusSynthesisMember(
                    id=str(row["id"]),
                    content=str(row["content"] or ""),
                    category=row["category"],
                    owner_id=row["owner_id"],
                    namespace=row["namespace"],
                )
                for row in rows
            )
            if members:
                loaded.append(MorpheusSynthesisCluster(cluster.get("cluster_id"), members))
        return cluster_min_size, loaded

    async def phase_synthesise_store(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        content: str,
        category: str | None,
        owner_id: str,
        namespace: str,
        run_id: str,
        source_memory_ids: Sequence[str],
        metadata: Mapping[str, Any],
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO memories
                (id, content, category, subcategory, metadata,
                 quality_rating, verbatim_content, owner_id, namespace,
                 permission_mode, morpheus_run_id, source_memories, provenance)
            VALUES ($1, $2, $3, 'morpheus-synthesis', $4::jsonb,
                    75, $2, $5, $6, 600, $7::uuid, $8::text[], 'morpheus_local')
            """,
            memory_id, content,
            category,
            json.dumps(dict(metadata)),
            owner_id,
            namespace,
            run_id,
            list(source_memory_ids),
        )
        _postgres_tx(tx).note_federation_insert(memory_id)

    async def phase_extract_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
        min_chars: int,
        max_input_count: int,
    ) -> MorpheusExtractBatch | None:
        conn = _postgres_tx(tx).conn
        run_row = await conn.fetchrow(
            "SELECT config, namespace, window_ended_at FROM morpheus_runs WHERE id = $1::uuid",
            run_id,
        )
        if run_row is None:
            return None
        config = run_row["config"]
        if isinstance(config, str):
            try:
                config = json.loads(config)
            except json.JSONDecodeError:
                config = {}
        if not isinstance(config, dict):
            config = {}
        eligibility_clause = _eligibility.eligible_for_morpheus("m")
        rows = await conn.fetch(
            f"""
            SELECT m.id, m.verbatim_content, m.owner_id, m.namespace
              FROM memories m
              LEFT JOIN morpheus_extract_failures failure ON failure.memory_id = m.id
             WHERE {eligibility_clause}
               AND m.created <= $1
               AND m.triples_extracted_at IS NULL
               AND m.verbatim_content IS NOT NULL
               AND length(m.verbatim_content) >= $2
               AND ($3::text IS NULL OR m.namespace = $3)
               AND (failure.status IS NULL OR failure.status <> 'dead_letter')
             ORDER BY m.created, m.id
             LIMIT $4
            """,
            run_row["window_ended_at"],
            int(min_chars),
            run_row["namespace"],
            int(max_input_count),
        )
        candidates = tuple(
            MorpheusExtractCandidate(
                id=str(row["id"]),
                verbatim_content=str(row["verbatim_content"] or ""),
                owner_id=str(row["owner_id"]),
                namespace=str(row["namespace"]),
            )
            for row in rows
        )
        return MorpheusExtractBatch(config, run_row["namespace"], candidates)

    async def phase_extract_failure(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        max_failures: int,
        error: str,
    ) -> MorpheusExtractFailure | None:
        conn = _postgres_tx(tx).conn
        pending = await conn.fetchval(
            "SELECT id FROM memories WHERE id = $1 AND triples_extracted_at IS NULL FOR UPDATE",
            memory_id,
        )
        if pending is None:
            return None
        row = await conn.fetchrow(
            """
            INSERT INTO morpheus_extract_failures
                (memory_id, attempts, status, last_error, last_failed_at)
            VALUES ($1, 1,
                    CASE WHEN $2 <= 1 THEN 'dead_letter' ELSE 'retryable' END,
                    $3, NOW())
            ON CONFLICT (memory_id) DO UPDATE
            SET attempts = morpheus_extract_failures.attempts + 1,
                status = CASE
                    WHEN morpheus_extract_failures.attempts + 1 >= $2
                    THEN 'dead_letter' ELSE 'retryable' END,
                last_error = EXCLUDED.last_error,
                last_failed_at = EXCLUDED.last_failed_at
            RETURNING attempts, status
            """,
            memory_id,
            int(max_failures),
            str(error)[:2000],
        )
        return MorpheusExtractFailure(int(row["attempts"]), str(row["status"]))

    async def phase_extract_store(
        self,
        tx: Transaction,
        *,
        run_id: str,
        candidate: MorpheusExtractCandidate,
        triples: Sequence[tuple[str, str, str, str, float]],
    ) -> bool:
        conn = _postgres_tx(tx).conn
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        marked_id = await conn.fetchval(
            f"""
            UPDATE memories SET triples_extracted_at = NOW()
             WHERE id = $1 AND triples_extracted_at IS NULL
               AND {eligibility_clause}
               AND ($2::text IS NULL OR namespace = $2)
            RETURNING id
            """,
            candidate.id,
            candidate.namespace,
        )
        if marked_id is None:
            return False
        await conn.execute("DELETE FROM morpheus_extract_failures WHERE memory_id = $1", candidate.id)
        await conn.execute(
            """
            INSERT INTO morpheus_extract_run_memories (run_id, memory_id)
            VALUES ($1::uuid, $2)
            ON CONFLICT (run_id, memory_id) DO UPDATE
            SET processed_at = EXCLUDED.processed_at
            """,
            run_id,
            candidate.id,
        )
        for triple_id, subject, predicate, object_, confidence in triples:
            await conn.execute(
                """
                INSERT INTO kg_triples
                    (id, subject, predicate, object, memory_id, confidence,
                     extracted_by_run_id, owner_id, namespace)
                VALUES ($1, $2, $3, $4, $5, $6, $7::uuid, $8, $9)
                """,
                triple_id,
                subject,
                predicate,
                object_,
                candidate.id,
                float(confidence),
                run_id,
                candidate.owner_id,
                candidate.namespace,
            )
        await self.increment_extract_counters(
            tx,
            run_id,
            triples_extracted=len(triples),
            memories_processed=1,
        )
        return True


class PostgresNatsDispatchLogRepository(NatsDispatchLogRepository):
    """Postgres impl of :class:`NatsDispatchLogRepository` (item 9/12).

    Uses ``INSERT ... ON CONFLICT (event_id, subject) DO NOTHING RETURNING
    event_id`` so the dedupe is a single round trip and relies on the
    canonical primary-key constraint rather than a SELECT-then-INSERT
    pair — concurrent redeliveries on the same ``(event_id, subject)``
    pair cannot both insert.

    Returns ``True`` only when the call actually inserted a new row; a
    redelivery sees ``RETURNING`` yield ``None`` and we surface
    ``False`` so the caller treats the delivery as a duplicate.
    """

    async def record_if_new(
        self,
        tx: Transaction,
        event_id: str,
        subject: str,
    ) -> bool:
        conn = _postgres_tx(tx).conn
        row = await conn.fetchrow(
            """
            INSERT INTO nats_dispatch_log (event_id, subject)
            VALUES ($1, $2)
            ON CONFLICT (event_id, subject) DO NOTHING
            RETURNING event_id
            """,
            event_id,
            subject,
        )
        return row is not None


class PostgresKronosRepository(KronosRepository):
    """Bounded recall-series read for KRONOS over PostgreSQL.

    The two-stage shape is the shared ABC contract (see
    :mod:`mnemos.persistence.kronos_repository`): the read prefers the
    per-recall event log (``memory_recall_log``), one observation per
    recall newest first, and falls back to the per-memory counters on
    ``memories`` only when the event table is absent or holds no row in
    the window. The result reports which stage served it (``source``).

    Both statements are bounded three ways: namespace, the mandatory
    half-open window, and ``limit + 1`` rows so a hit cap is detectable.
    The columns are compared directly against bound parameters of
    ``timestamptz`` — no function wraps a column, so the range predicate
    stays index-usable (``idx_memories_last_recalled_at`` on
    ``memories.last_recalled_at``). Postgres compares timestamps by
    instant, so the mixed-precision text artefacts the SQLite dialect has
    to normalise in its ORDER BY cannot occur here: the row-id tie-break
    alone makes a same-instant tie stable and a capped read keep the
    newest instants. Non-positive counts are filtered in SQL *before*
    the cap, so an all-zero tail never pushes a real observation past
    the limit.

    The counter fallback reads ``COALESCE(last_recalled_at, created)``:
    a memory with recall bookkeeping but no recall instant is attributed
    to the day it was created, matching the event-day bucketing the
    analysis expects. The ``COALESCE`` branch is evaluated through the
    same scan as the range predicate — the fallback semantics, not an
    index-blocking function call on the predicate column.

    The event table is operator-provisioned on Postgres (it is not part
    of the startup schema), so its presence is checked with ``to_regclass``
    before the primary read; an absent table takes the counter fallback
    exactly as an empty window does.
    """

    async def recall_series(
        self,
        tx: Transaction,
        *,
        namespace: str,
        since: datetime,
        until: datetime,
        limit: int = DEFAULT_RECALL_SERIES_LIMIT,
    ) -> RecallSeries:
        start, end = require_recall_series_window(since=since, until=until)
        cap = require_recall_series_limit(limit)
        conn = _postgres_tx(tx).conn
        event_rows = await self._read_event_rows(conn, namespace=namespace, start=start, end=end, cap=cap)
        if event_rows is not None:
            truncated = len(event_rows) > cap
            return RecallSeries(
                namespace=namespace,
                since=start,
                until=end,
                limit=cap,
                truncated=truncated,
                rows=observations_from_rows(event_rows[:cap], since=start, until=end),
                source=source_from_event_rows(event_rows),
            )
        rows = await self._read_counter_rows(conn, namespace=namespace, start=start, end=end, cap=cap)
        truncated = len(rows) > cap
        return RecallSeries(
            namespace=namespace,
            since=start,
            until=end,
            limit=cap,
            truncated=truncated,
            rows=observations_from_rows(rows[:cap], since=start, until=end),
            source="counters",
        )

    async def _read_event_rows(
        self, conn: Any, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row] | None:
        """Read the event log, or ``None`` when it is absent or empty there."""
        if await conn.fetchval("SELECT to_regclass('memory_recall_log')") is None:
            return None
        # timestamptz parameters against the raw column: no function wraps
        # ``recalled_at``, so the range predicate stays SARGable. The exact
        # window is re-checked in Python by ``observations_from_rows``.
        rows = await conn.fetch(
            "SELECT memory_id, recalled_at, 1 AS recall_count "
            "FROM memory_recall_log "
            "WHERE namespace = $1 "
            "AND recalled_at >= $2 "
            "AND recalled_at < $3 "
            "ORDER BY recalled_at DESC, id DESC "
            "LIMIT $4",
            namespace,
            start,
            end,
            cap + 1,
        )
        return list(rows) or None

    async def _read_counter_rows(
        self, conn: Any, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row]:
        """The per-memory counter fallback, bounded identically."""
        return list(
            await conn.fetch(
                "SELECT id AS memory_id, "
                "COALESCE(last_recalled_at, created) AS recalled_at, "
                "COALESCE(recall_count, 0) AS recall_count "
                "FROM memories "
                "WHERE namespace = $1 "
                "AND deleted_at IS NULL "
                "AND COALESCE(recall_count, 0) > 0 "
                "AND COALESCE(last_recalled_at, created) IS NOT NULL "
                "AND COALESCE(last_recalled_at, created) >= $2 "
                "AND COALESCE(last_recalled_at, created) < $3 "
                "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC "
                "LIMIT $4",
                namespace,
                start,
                end,
                cap + 1,
            )
        )


class PostgresAgentIdentityRepository(AgentIdentitySqlRepository):
    """PostgreSQL rendering of the agent-identity and replay-nonce contract.

    The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this
    class supplies the dialect: asyncpg binds ``$n`` markers positionally and
    reports a statement's affected rows in its command tag (``INSERT 0 1`` for
    a fresh insert, ``INSERT 0 0`` for a conflict hit), which is the project's
    existing conflict classification and works on every server version. The
    tables come from ``migrations/0084_agent_identities.sql``.

    Every statement runs on the caller's transaction, so the cap count and the
    first-creation insert share one transaction and the race is decided by the
    database's own unique index rather than by a check-then-write window.
    """

    def __init__(
        self,
        pool: Any,
        *,
        max_identities: int | None = None,
        max_nonces: int | None = None,
        max_nonces_per_agent: int | None = None,
        max_key_history: int | None = None,
    ) -> None:
        # The facade builds with defaults; a test arm may pass explicit bounds
        # so every contract case runs against the same small bound on every
        # engine. ``None`` means "use the shared default".
        bounds: dict[str, int] = {}
        for name, value in (
            ("max_identities", max_identities),
            ("max_nonces", max_nonces),
            ("max_nonces_per_agent", max_nonces_per_agent),
            ("max_key_history", max_key_history),
        ):
            if value is not None:
                bounds[name] = value
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise AgentIdentityConflict("the agent identity repository needs an open transaction")
        return PostgresAgentIdentityOps(conn)

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one pooled connection inside one transaction and yield its ops.

        The contract suite passes ``None`` for a handle-less call. This scope
        acquires a connection from the pool, opens one transaction on it — the
        same ``conn.transaction()`` scope :meth:`PostgresBackend.transactional`
        opens — yields the ops running on that connection, and commits or
        rolls back when the call returns.

        The explicit transaction is what makes the engine's write fence real:
        ``pg_advisory_xact_lock`` is transaction-scoped, so without a
        transaction every fenced statement would lock and release on its own
        and the critical section it guards would not be serialized at all.
        The connection is released back to the pool when the scope ends, not
        held.
        """
        from mnemos.persistence.agent_identity_sql import PostgresAgentIdentityOps, PoolConnectionHandle

        async with PoolConnectionHandle(self._pool) as handle:
            conn = handle.conn
            async with conn.transaction():
                yield PostgresAgentIdentityOps(conn)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """The engine's fence for a cap-checked critical section.

        PostgreSQL's transaction isolation does not serialize writers, so the
        critical section takes the engine's own transaction-scoped advisory
        lock, keyed by the fence key. The lock is held until the surrounding
        transaction ends, which is why :meth:`_call_scope` opens one.
        """
        await ops.conn.execute("SELECT pg_advisory_xact_lock($1)", _agent_identity_fence_lock_key(key))

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-creation write; the command tag decides the conflict.

        ``ON CONFLICT (agent_id) DO NOTHING`` plus the command tag is the
        classification of fresh-vs-conflict on every server version: a fresh
        insert reports ``INSERT 0 1`` and a conflict hit reports ``INSERT 0 0``.
        Naming the target scopes the no-op to the row-key race this insert
        exists to resolve, so a different uniqueness defect still surfaces.
        """
        placeholders = ", ".join(f"${index}" for index in range(1, len(IDENTITY_COLUMNS) + 1))
        result = await ops.conn.execute(
            f"INSERT INTO {IDENTITY_TABLE} ({', '.join(IDENTITY_COLUMNS)}) VALUES ({placeholders})"
            " ON CONFLICT (agent_id) DO NOTHING",
            *(params[column] for column in IDENTITY_COLUMNS),
        )
        return _pg_result_count(result) > 0


class PostgresSourceIntakeRepository(SourceIntakeSqlRepository):
    """PostgreSQL rendering of the source-intake contract.

    The semantics live in :mod:`mnemos.persistence.source_intake_sql`;
    this class supplies the dialect: asyncpg binds ``$n`` markers
    positionally and reports a statement's affected rows in its command
    tag (``INSERT 0 1`` for a fresh insert, ``INSERT 0 0`` for a
    conflict hit), which is the project's existing conflict
    classification and works on every server version. The tables come
    from ``migrations/0091_source_intake.sql``.

    ``config`` is stored as JSONB; reads go back through the same
    JSON-text reader every engine uses, so an object the driver hands
    back parsed and one it hands back as text decode identically. A
    seen hash moves only ``last_seen_at`` forward under a strictly-newer
    guard — the origin columns are never rewritten — and the winning
    row is read back for ``RecordHashResult``.

    Every statement runs on the caller's transaction, so the ceiling
    count and the insert it guards share one transaction and the race
    is decided by the database's own unique index rather than by a
    check-then-write window.
    """

    def __init__(
        self,
        pool: Any,
        *,
        max_sources: int | None = None,
        max_hashes: int | None = None,
    ) -> None:
        # The facade builds with defaults; a test arm may pass explicit
        # bounds so every contract case runs against the same small
        # bound on every engine. ``None`` means "use the shared
        # default".
        bounds: dict[str, int] = {}
        for name, value in (
            ("max_sources", max_sources),
            ("max_hashes", max_hashes),
        ):
            if value is not None:
                bounds[name] = value
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise SourceIntakeError("the source intake repository needs an open transaction")
        return PostgresSourceIntakeOps(conn)

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one pooled connection inside one transaction and yield its ops."""
        from mnemos.persistence.agent_identity_sql import PoolConnectionHandle

        async with PoolConnectionHandle(self._pool) as handle:
            conn = handle.conn
            async with conn.transaction():
                yield PostgresSourceIntakeOps(conn)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """The engine's fence for a ceiling-checked critical section.

        PostgreSQL's transaction isolation does not serialize writers,
        so the critical section takes the engine's own
        transaction-scoped advisory lock, keyed by the fence key. The
        lock is held until the surrounding transaction ends, which is
        why :meth:`_call_scope` opens one.
        """
        await ops.conn.execute("SELECT pg_advisory_xact_lock($1)", _source_intake_fence_lock_key(key))

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First registration; the command tag decides the conflict."""
        values = ", ".join(
            f"CAST(${index} AS jsonb)" if column == "config" else f"${index}"
            for index, column in enumerate(SOURCE_COLUMNS, start=1)
        )
        bound = tuple(_pg_jsonb(params[column]) if column == "config" else params[column] for column in SOURCE_COLUMNS)
        result = await ops.conn.execute(
            f"INSERT INTO intake_sources ({', '.join(SOURCE_COLUMNS)})"
            f" VALUES ({values})"
            " ON CONFLICT (source_id) DO NOTHING",
            *bound,
        )
        return _pg_result_count(result) > 0

    async def _claim_hash(self, ops: Any, params: dict[str, Any]) -> bool:
        """First sighting wins; a repeat refreshes only ``last_seen_at``.

        The first write is a create-or-nothing whose command tag is
        the whole ``inserted`` decision: only the caller whose insert
        landed reports True. A repeat then moves ``last_seen_at``
        forward only when strictly newer. The advisory fence (taken by
        the caller) holds the two writes against other writers; the
        origin columns and ``recorded_at`` are never rewritten.
        """
        created = await ops.conn.execute(
            "INSERT INTO intake_hashes (content_hash, memory_id, source_id, recorded_at, last_seen_at)"
            " VALUES ($1, $2, $3, $4, $5)"
            " ON CONFLICT (content_hash) DO NOTHING",
            params["content_hash"],
            params["memory_id"],
            params["source_id"],
            params["recorded_at"],
            params["last_seen_at"],
        )
        if _pg_result_count(created):
            return True
        await ops.conn.execute(
            "UPDATE intake_hashes SET last_seen_at = $1 WHERE content_hash = $2 AND $1 > last_seen_at",
            params["last_seen_at"],
            params["content_hash"],
        )
        return False


def _pg_jsonb(text: Any) -> Any:
    """Render canonical JSON text for a ``$n::jsonb`` binding.

    The shared parameter builder stores ``config`` as canonical JSON
    text (``json.dumps``). The tree's established asyncpg pattern is to
    bind that text with an explicit ``::jsonb`` cast at the placeholder
    (never a Python mapping, which the default codec rejects), so this
    helper normalizes mappings back to their canonical text form and
    passes text straight through — SQLite keeps binding the same text
    to its ``TEXT`` column.
    """
    if isinstance(text, dict):
        return json.dumps(text, allow_nan=False, sort_keys=True, separators=(",", ":"))
    return text


def _source_intake_fence_lock_key(key: str) -> int:
    """Stable signed-int64 advisory-lock key for one source-intake fence key."""
    import hashlib

    digest = hashlib.sha256(f"source-intake-fence:{key}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, "big", signed=True)


class PostgresBackend:
    """Postgres persistence facade backed by an asyncpg pool."""

    lock_dialect = "postgres"
    _supports_core_persistence = True
    _supports_oauth_persistence = True
    _supports_sessions_persistence = True
    _supports_consultations_persistence = True
    _supports_federation_persistence = True
    _supports_audit_persistence = True
    _supports_state_persistence = True
    _supports_pinakes_review_persistence = True
    _supports_export_snapshot_persistence = True
    _supports_pinakes_records_persistence = True
    _supports_agent_identities_persistence = True
    _supports_source_intake_persistence = True
    _supports_retrieval_weight_persistence = True
    _supports_schedule_store_persistence = True
    _supports_acl_persistence = True

    supports_listen_notify = True
    supports_advisory_locks = True
    supports_row_level_security = True
    supports_pgvector = True
    supports_webhooks = True  # backed by PostgresWebhookRepository, see .webhooks
    supports_nats_dispatch_log = True  # backed by PostgresNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  Postgres implements the queue predicate
    # against the inline memories.embedding column.
    supports_federation_local_embed = True

    def __init__(self, pool: asyncpg.Pool, settings: Any):
        self._pool = pool
        self._settings = settings
        self._memories = PostgresMemoryRepository()
        # Wire the configured embedding dim into the memory repo so
        # semantic_search fails loudly on dim mismatches with the
        # operator-friendly error rather than the generic asyncpg
        # cast error. Settings shape mirrors what SqliteBackend uses.
        try:
            self._memories._expected_embedding_dim = int(getattr(settings.database, "embedding_dim", 768))
        except (AttributeError, TypeError, ValueError):
            # Defensive: tests or stripped-down settings shapes may
            # not carry `database.embedding_dim`. Leave the slot as
            # None so the guard is a no-op rather than a hard failure
            # at construction.
            self._memories._expected_embedding_dim = None
        # The connected server's version slot, read once at open().
        # insert_memory no longer branches on it (the DO NOTHING statement
        # classifies fresh-vs-conflict on every version); it stays for the
        # backend's feature reporting.
        self._memories._server_version_num = None
        self._kg_triples = PostgresKGRepository()
        self._memory_versions = PostgresVersionRepository()
        self._memory_branches = PostgresBranchRepository()
        self._memories._supersession_versions = self._memory_versions
        self._memories._supersession_branches = self._memory_branches
        self._compression = PostgresCompressionRepository()
        self._compression_queue = PostgresCompressionQueueRepository()
        self._morpheus = PostgresMorpheusRepository()
        self._webhooks = PostgresWebhookRepository()
        self._nats_dispatch_log = PostgresNatsDispatchLogRepository()
        self._consultations_audit = PostgresConsultationAuditRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._export_snapshots = ExportSnapshotAdapter()
        self._pinakes_records = CompiledRecordAdapter()
        self._memories._source_records = self._pinakes_records
        self._agent_identities = PostgresAgentIdentityRepository(self._pool)
        self._source_intake = PostgresSourceIntakeRepository(self._pool)
        self._retrieval_weights = PostgresRetrievalWeightRepository(retrieval_weight_default_from(settings))
        self._schedule_store = PostgresScheduleStoreRepository(self._pool)
        self._model_registry = PostgresModelRegistryRepository()
        self._oauth = PostgresOAuthRepository()
        self._sessions = PostgresSessionsRepository()
        self._consultations = PostgresConsultationsRepository()
        self._federation = PostgresFederationRepository(self)
        self._state_kv = PostgresStateRepository()
        self._replica_consistency = PostgresReplicaConsistencyRepository()
        self._audit_chain = PostgresAuditChainRepository()
        self._pinakes_records._audit_chain = self._audit_chain
        self._admin_lifecycle._source_records = self._pinakes_records
        self._acl = PostgresAclRepository()
        self._kronos = PostgresKronosRepository()
        self._retention = PostgresRetentionRepository(self)
        self._closed = False
        self._schema_ensured = False
        # Replica (hot-standby) mode: resolved in ``open()`` via
        # ``pg_is_in_recovery()`` (or forced by MNEMOS_REPLICA_MODE).
        # True skips migrations/CREATE EXTENSION at startup; reads stay
        # fully working; mutations are rejected with 503.
        self._replica_mode = False
        #: ``server_version_num`` read at open(); None until then or when it could not be read.
        self._server_version_num: int | None = None

    @property
    def settings(self) -> Any:
        return self._settings

    @property
    def replica_mode(self) -> bool:
        """True when this backend serves a read-only Postgres standby."""
        return self._replica_mode

    @property
    def server_version_num(self) -> int | None:
        """PostgreSQL ``server_version_num`` (190000 is 19.0), or None before open() or when unreadable."""
        return self._server_version_num

    def pg_supports(self, feature: str) -> bool:
        """True when the connected server has a PostgreSQL feature gated in ``epimone.pgversion``."""
        return self._server_version_num is not None and pg_supports(feature, self._server_version_num)

    #: Tables ``repack_tables`` rewrites when the caller names none: the high-churn core tables.
    REPACK_DEFAULT_TABLES = ("memories", "memory_versions", "kg_triples")

    async def repack_tables(
        self,
        tables: Sequence[str] | None = None,
        *,
        concurrently: bool = True,
        allow_exclusive_lock: bool = False,
        verbose: bool = False,
    ) -> list[tuple[str, str]]:
        """Rewrite tables to remove bloat; returns ``(table, statement)`` for each one run.

        On PostgreSQL 19 this is ``REPACK (CONCURRENTLY)``. Earlier servers have no concurrent form, so the
        call refuses (``RuntimeError``) unless ``allow_exclusive_lock`` is set, which runs ``VACUUM (FULL)``
        and blocks readers and writers of each table while it runs. Tables that do not exist are skipped.
        A replica serves reads only, so it refuses too. Each statement runs outside a transaction block.
        """
        if self._replica_mode:
            raise RuntimeError("repack is not available on a read-only replica")
        version = self._server_version_num
        if version is None:
            async with borrow_connection(self._pool, bounded_release=False) as conn:
                version = await server_version_num(conn)
        use_concurrent = concurrently and pg_supports("repack", version)
        if concurrently and not use_concurrent and not allow_exclusive_lock:
            raise RuntimeError(
                "REPACK (CONCURRENTLY) needs PostgreSQL 19. This server is older; pass allow_exclusive_lock "
                "to run VACUUM (FULL), which blocks the table while it runs."
            )
        ran: list[tuple[str, str]] = []
        for table in tables or self.REPACK_DEFAULT_TABLES:
            statement = repack_sql(table, version, verbose=verbose, concurrently=use_concurrent)
            async with borrow_connection(self._pool, bounded_release=False) as conn:
                # ``to_regclass`` folds an unquoted identifier to lowercase, so
                # the existence check must use the same quoted form ``repack_sql``
                # puts in the statement, or a mixed-case table the rewrite would
                # target is silently skipped. ``repack_sql`` (called above) has
                # already validated ``table`` as a name or schema.name of plain
                # identifiers, so quoting each part mirrors its ``_quote_table``.
                quoted = ".".join(f'"{part}"' for part in table.split("."))
                if await conn.fetchval("SELECT to_regclass($1)", quoted) is None:
                    continue
                await conn.execute(statement)
            ran.append((table, statement))
        return ran

    @property
    def capabilities(self) -> set[str]:
        return {
            "core",
            "oauth",
            "sessions",
            "consultations",
            "federation",
            "audit",
            "state",
            "acl",
            "pinakes_review",
            "export_snapshot",
            "pinakes_records",
            "agent_identities",
            "source_intake",
            "retrieval_weight",
        }

    @property
    def capability_details(self) -> set[str]:
        # KRONOS on Postgres is served through the recall-series repository
        # ABC (``PostgresKronosRepository``), exactly like SQLite: the facade
        # exposes ``recall_series`` and the capability is advertised.
        return set(POSTGRES_CAPABILITY_DETAILS)

    @property
    def kronos_series(self) -> KronosRepository:
        """KRONOS bounded recall-series repository."""
        return self._kronos

    async def recall_series(
        self, *, namespace: str, since: datetime, until: datetime, limit: int = DEFAULT_RECALL_SERIES_LIMIT
    ) -> RecallSeries:
        """Facade exposure of the KRONOS recall-series ABC (own read tx)."""
        async with self.transactional(readonly=True) as tx:
            return await self._kronos.recall_series(tx, namespace=namespace, since=since, until=until, limit=limit)

    async def embedding_column_dim(self, tx: Transaction | None = None) -> int | None:
        """Facade exposure of the repository ABC method.

        The F-6 startup contract (``verify_startup_embedding_contract``)
        asks the *backend* for the live column width; when called without a
        transaction it acquires its own connection.
        """
        if tx is not None:
            return await self._memories.embedding_column_dim(tx)
        if self._pool is None:
            return None
        async with borrow_connection(self._pool, bounded_release=False) as conn:
            from mnemos.persistence.schema import read_postgres_embedding_column_dim

            return await read_postgres_embedding_column_dim(conn)

    @asynccontextmanager
    async def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncIterator[Transaction]:
        # asyncpg speaks these level names natively and emits
        # BEGIN ISOLATION LEVEL <level> [READ ONLY], so Postgres needs no
        # translation layer -- the server enforces both properties.
        # borrow_connection ends a connection that hit a fatal driver error instead of returning it to the pool.
        async with borrow_connection(self._pool, bounded_release=False) as conn:
            kwargs: dict[str, Any] = {}
            if isolation is not None:
                kwargs["isolation"] = isolation
            if readonly:
                kwargs["readonly"] = True
            raw_tx = conn.transaction(**kwargs)
            await raw_tx.start()
            tx = PostgresTransaction(conn, raw_tx)
            try:
                yield tx
            except BaseException:
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()

    async def fetch_server_now(self, tx: Transaction) -> datetime:
        # now() is transaction-start time under MVCC, which is exactly the
        # anchor semantics the export cursor wants: every row this snapshot
        # can see has executed_at <= this value.
        return await _postgres_tx(tx).conn.fetchval("SELECT now()")

    async def insert_pantheon_routing_audit(
        self,
        tx: Transaction,
        record: Mapping[str, Any],
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO pantheon_routing_audit
                   (request_id, tenant_user_id, alias_or_model, resolved_to, outcome,
                    latency_ms, tokens_in, tokens_out, cost_usd, error_class, payload)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb)
            """,
            record.get("request_id"),
            record.get("tenant_user_id"),
            record.get("alias_or_model"),
            record.get("resolved_to"),
            record.get("outcome"),
            record.get("latency_ms"),
            record.get("tokens_in"),
            record.get("tokens_out"),
            record.get("cost_usd"),
            record.get("error_class"),
            record.get("payload_json"),
        )

    async def record_usage_ledger(
        self,
        tx: Transaction,
        record: UsageLedgerRecord,
    ) -> UsageLedgerResult:
        if record.est_cost_usd is not None:
            row = await _postgres_tx(tx).conn.fetchrow(
                """
                WITH resolved_plan AS (
                    SELECT auth_method
                    FROM subscription_plans
                    WHERE provider=$1 AND plan_name=$10
                      AND effective_from <= CURRENT_DATE
                      AND (effective_until IS NULL OR effective_until >= CURRENT_DATE)
                ),
                inserted AS (
                    INSERT INTO usage_ledger (
                        provider, model, task_kind, tokens_in, tokens_out,
                        tokens_reasoning, est_cost_usd, latency_ms, outcome,
                        caller_subsystem, tier, session_id, request_count,
                        plan_window_id, path_kind, subscription_amortized
                    )
                    SELECT
                        $1, $2, $3, $4, $5, $6,
                        CASE WHEN COALESCE(pl.auth_method, 'api') = 'subscription' THEN 0
                             ELSE $15::NUMERIC
                        END,
                        $7, $8, $9, $10, $11, $12, $13, $14,
                        COALESCE(pl.auth_method, 'api') = 'subscription'
                    FROM (SELECT 1) seed
                    LEFT JOIN resolved_plan pl ON TRUE
                    RETURNING id, est_cost_usd
                )
                SELECT id, est_cost_usd,
                       COALESCE((SELECT auth_method FROM resolved_plan), 'api') AS auth_method
                FROM inserted
                """,
                record.provider,
                record.model,
                record.task_kind,
                record.tokens_in,
                record.tokens_out,
                record.tokens_reasoning,
                record.latency_ms,
                record.outcome,
                record.caller_subsystem,
                record.tier,
                record.session_id,
                record.request_count,
                record.plan_window_id,
                record.path_kind or "api",
                record.est_cost_usd,
            )
            if row is None:
                raise RuntimeError("usage_ledger insert returned no row")
            return UsageLedgerResult(id=int(row["id"]), est_cost_usd=row["est_cost_usd"])

        row = await _postgres_tx(tx).conn.fetchrow(
            """
            WITH resolved_prices AS (
                SELECT input_cost_per_mtok, output_cost_per_mtok
                FROM model_registry
                WHERE provider=$1 AND model_id=$2
            ),
            resolved_plan AS (
                SELECT auth_method
                FROM subscription_plans
                WHERE provider=$1 AND plan_name=$10
                  AND effective_from <= CURRENT_DATE
                  AND (effective_until IS NULL OR effective_until >= CURRENT_DATE)
            ),
            inserted AS (
                INSERT INTO usage_ledger (
                    provider, model, task_kind, tokens_in, tokens_out,
                    tokens_reasoning, est_cost_usd, latency_ms, outcome,
                    caller_subsystem, tier, session_id, request_count,
                    plan_window_id, path_kind, subscription_amortized
                )
                SELECT
                    $1, $2, $3, $4, $5, $6,
                    CASE WHEN COALESCE(pl.auth_method, 'api') = 'subscription' THEN 0
                         ELSE (($4::NUMERIC * COALESCE(rp.input_cost_per_mtok, 0)::NUMERIC)
                              + ($5::NUMERIC * COALESCE(rp.output_cost_per_mtok, 0)::NUMERIC)
                              + ($6::NUMERIC * COALESCE(rp.output_cost_per_mtok, 0)::NUMERIC)) / 1000000
                    END,
                    $7, $8, $9, $10, $11, $12, $13, $14,
                    COALESCE(pl.auth_method, 'api') = 'subscription'
                FROM (SELECT 1) seed
                LEFT JOIN resolved_prices rp ON TRUE
                LEFT JOIN resolved_plan pl ON TRUE
                RETURNING id, est_cost_usd
            )
            SELECT id, est_cost_usd,
                   EXISTS(SELECT 1 FROM resolved_prices) AS registry_match,
                   COALESCE((SELECT auth_method FROM resolved_plan), 'api') AS auth_method
            FROM inserted
            """,
            record.provider,
            record.model,
            record.task_kind,
            record.tokens_in,
            record.tokens_out,
            record.tokens_reasoning,
            record.latency_ms,
            record.outcome,
            record.caller_subsystem,
            record.tier,
            record.session_id,
            record.request_count,
            record.plan_window_id,
            record.path_kind or "api",
        )
        if row is None:
            raise RuntimeError("usage_ledger insert returned no row")
        if row["auth_method"] != "subscription" and not row["registry_match"]:
            logger.warning(
                "usage_ledger model_registry price missing for provider=%s model=%s; recording est_cost_usd=0",
                record.provider,
                record.model,
            )
        return UsageLedgerResult(id=int(row["id"]), est_cost_usd=row["est_cost_usd"])

    async def fetch_category_decay_rows(self, tx: Transaction) -> list[Row]:
        rows = await _postgres_tx(tx).conn.fetch(
            "SELECT category, half_life_days, decay_kind, floor FROM memory_category_decay"
        )
        return [dict(row) for row in rows]

    async def upsert_category_decay(
        self,
        tx: Transaction,
        *,
        category: str,
        half_life_days: float,
        decay_kind: str,
        floor: float,
    ) -> None:
        await _postgres_tx(tx).conn.execute(
            """
            INSERT INTO memory_category_decay (category, half_life_days, decay_kind, floor)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (category) DO UPDATE SET
                half_life_days = EXCLUDED.half_life_days,
                decay_kind = EXCLUDED.decay_kind,
                floor = EXCLUDED.floor
            """,
            category,
            half_life_days,
            decay_kind,
            floor,
        )

    async def create_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
        entry_date: Any | None,
        topic: str,
        content: str,
        metadata: dict[str, Any] | None,
    ) -> Row:
        conn = _postgres_tx(tx).conn
        metadata_json = json.dumps(metadata or {})
        if entry_date is None:
            row = await conn.fetchrow(
                """
                INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata)
                VALUES ($1, $2, $3, CURRENT_DATE, $4, $5, $6::jsonb)
                RETURNING id, entry_date::text, topic, content, metadata, created::text
                """,
                entry_id,
                owner_id,
                namespace,
                topic,
                content,
                metadata_json,
            )
        else:
            row = await conn.fetchrow(
                """
                INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata)
                VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
                RETURNING id, entry_date::text, topic, content, metadata, created::text
                """,
                entry_id,
                owner_id,
                namespace,
                entry_date,
                topic,
                content,
                metadata_json,
            )
        if row is None:
            raise RuntimeError("journal insert returned no row")
        return dict(row)

    async def list_journal_entries(
        self,
        tx: Transaction,
        *,
        owner_id: str,
        namespace: str,
        entry_date: Any | None,
        topic: str | None,
        search: str | None,
        limit: int,
    ) -> list[Row]:
        conn = _postgres_tx(tx).conn
        if entry_date is not None:
            rows = await conn.fetch(
                """
                SELECT id, entry_date::text, topic, content, metadata, created::text
                FROM journal WHERE owner_id = $1 AND namespace = $2 AND entry_date = $3
                  AND deleted_at IS NULL
                ORDER BY created DESC LIMIT $4
                """,
                owner_id,
                namespace,
                entry_date,
                limit,
            )
        elif topic:
            rows = await conn.fetch(
                """
                SELECT id, entry_date::text, topic, content, metadata, created::text
                FROM journal WHERE owner_id = $1 AND namespace = $2 AND topic = $3
                  AND deleted_at IS NULL
                ORDER BY created DESC LIMIT $4
                """,
                owner_id,
                namespace,
                topic,
                limit,
            )
        elif search:
            rows = await conn.fetch(
                """
                SELECT id, entry_date::text, topic, content, metadata, created::text
                FROM journal WHERE owner_id = $1 AND namespace = $2 AND (content ILIKE $3 OR topic ILIKE $3)
                  AND deleted_at IS NULL
                ORDER BY created DESC LIMIT $4
                """,
                owner_id,
                namespace,
                f"%{search}%",
                limit,
            )
        else:
            rows = await conn.fetch(
                """
                SELECT id, entry_date::text, topic, content, metadata, created::text
                FROM journal WHERE owner_id = $1 AND namespace = $2
                  AND deleted_at IS NULL
                ORDER BY created DESC LIMIT $3
                """,
                owner_id,
                namespace,
                limit,
            )
        return [dict(row) for row in rows]

    async def delete_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
    ) -> bool:
        result = await _postgres_tx(tx).conn.execute(
            """
            DELETE FROM journal
            WHERE id = $1 AND owner_id = $2 AND namespace = $3
              AND deleted_at IS NULL
            """,
            entry_id,
            owner_id,
            namespace,
        )
        return result != "DELETE 0"

    @property
    def memories(self) -> MemoryRepository:
        return self._memories

    @property
    def kg_triples(self) -> KGRepository:
        return self._kg_triples

    @property
    def memory_versions(self) -> VersionRepository:
        return self._memory_versions

    @property
    def memory_branches(self) -> BranchRepository:
        return self._memory_branches

    @property
    def compression(self) -> CompressionRepository:
        return self._compression

    @property
    def compression_queue(self) -> CompressionQueueRepository:
        return self._compression_queue

    @property
    def morpheus(self) -> MorpheusRepository:
        return self._morpheus

    @property
    def webhooks(self) -> WebhookRepository:
        return self._webhooks

    @property
    def nats_dispatch_log(self) -> NatsDispatchLogRepository:
        return self._nats_dispatch_log

    @property
    def admin_lifecycle(self) -> AdminLifecycleRepository:
        """Operator archive/restore + deletion lifecycle storage contract."""
        return self._admin_lifecycle

    @property
    def shared_lock(self) -> SharedLockRepository:
        """Engine-native PINAKES lifecycle shared lock."""
        return self._shared_lock

    @property
    def deletion_fence(self) -> DeletionFenceRepository:
        """Non-memory deletion write fence (KG / journal / state / entities / sessions)."""
        return self._deletion_fence

    @property
    def pinakes_review(self) -> PinakesReviewRepository:
        """PINAKES letter review lifecycle storage contract."""
        return self._pinakes_review

    @property
    def export_snapshots(self) -> ExportSnapshotRepository:
        """Resumable MPF v0.3 export snapshots (CROSS-T29)."""
        return self._export_snapshots

    @property
    def pinakes_records(self) -> CompiledRecordRepository:
        """PINAKES compiled-record storage contract (ID_EGO_ARCHITECTURE section 3)."""
        return self._pinakes_records

    @property
    def agent_identities(self) -> AgentIdentityRepository:
        """Signed agent identity and replay-nonce persistence (V8-O08 J2b)."""
        return self._agent_identities

    @property
    def source_intake(self) -> SourceIntakeRepository:
        """Source registration, pull state and content-hash index (V8-P11 J2)."""
        return self._source_intake

    @property
    def retrieval_weights(self) -> RetrievalWeightRepository:
        return self._retrieval_weights

    @property
    def schedule_store(self) -> ScheduleStoreRepository:
        """PINAKES scheduler schedule store (run history, token ledger,
        due-window claims and bounded audit trail)."""
        return self._schedule_store

    @property
    def consultations_audit(self) -> ConsultationAuditRepository:
        return self._consultations_audit

    @property
    def model_registry(self) -> ModelRegistryRepository:
        return self._model_registry

    @property
    def oauth(self) -> OAuthRepository:
        return self._oauth

    @property
    def sessions(self) -> SessionsRepository:
        return self._sessions

    @property
    def acl(self) -> AclRepository:
        return self._acl

    @property
    def consultations(self) -> ConsultationsRepository:
        return self._consultations

    @property
    def federation(self) -> FederationRepository:
        return self._federation

    @property
    def state_kv(self) -> StateRepository:
        return self._state_kv

    @property
    def replica_consistency(self) -> ReplicaConsistencyRepository:
        return self._replica_consistency

    @property
    def audit_chain(self) -> AuditChainRepository:
        return self._audit_chain

    async def ensure_schema(self) -> None:
        """Create or upgrade the configured Postgres schema idempotently.

        In replica mode this is a READ-ONLY verification, never a write:
        a hot standby cannot run migrations or ``CREATE EXTENSION``.
        """
        if self._closed or self._pool is None:
            return
        if self._replica_mode:
            await verify_postgres_replica_schema(self._pool, self._settings)
            logger.info("[REPLICA] schema verified read-only on standby; migrations skipped (read-only API)")
        else:
            await ensure_postgres_schema(self._pool, self._settings)
            await ensure_postgres_lock_schema(self._pool)
        self._schema_ensured = True

    async def open_existing(self) -> None:
        """Open without creating or upgrading the schema, for reports and maintenance."""
        self._schema_ensured = True
        await self.open()

    async def open(self) -> None:
        """Lifecycle hook: detect replica mode, then ensure schema and validate
        connectivity.

        Detection runs first: on a real standby ``pg_is_in_recovery()`` is
        true, so ``ensure_schema`` takes the read-only verification path
        before any DDL is attempted. The process-level flag is set so the
        API layer (route guards, health probes, worker skipping) sees the
        same answer without re-querying.
        """
        if self._closed:
            return
        self._replica_mode = await detect_replica_mode(self._pool)
        await replica_mode_set(self._replica_mode, reason="startup")
        if not self._schema_ensured:
            await self.ensure_schema()
        async with borrow_connection(self._pool, bounded_release=False) as conn:
            await conn.execute("SELECT 1")
            try:
                self._server_version_num = await server_version_num(conn)
            except Exception:  # noqa: BLE001 - the version only gates optional features
                self._server_version_num = None
                logger.debug("could not read server_version_num", exc_info=True)
        # The memory repo keeps a copy of the version slot for its own
        # reporting; insert_memory no longer branches on it.
        self._memories._server_version_num = self._server_version_num
        if self._server_version_num is not None:
            logger.info(
                "PostgreSQL server_version_num=%s%s",
                self._server_version_num,
                " (19 features available)" if self._server_version_num >= PG19 else "",
            )

    async def ping(self) -> bool:
        try:
            async with self._pool.acquire() as conn:
                await conn.execute("SELECT 1")
            return True
        except Exception:
            return False

    async def close(self) -> None:
        if self._closed:
            return
        close = getattr(self._pool, "close", None)
        if close is not None:
            result = close()
            if inspect.isawaitable(result):
                await result
        self._closed = True

    supports_mcp_audit = True

    @property
    def mcp_audit(self):
        from mnemos.persistence.mcp_audit import MCPAuditWriter

        return MCPAuditWriter(self, "postgres")


def _coerce_timestamptz_param(value: Any) -> Any:
    """asyncpg binds ``$n::timestamptz`` only from ``datetime``/``date``.

    The export cursor and snapshot anchor travel as ISO-8601 strings (they
    are serialised into the opaque page cursor), so parse them here instead
    of letting asyncpg raise ``DataError`` mid-stream.
    """
    if isinstance(value, str):
        text = value.strip()
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)
    return value


class _FederationPriorState(NamedTuple):
    namespace: str | None
    category: str | None
    updated: datetime | None
    publishable: bool


@asynccontextmanager
async def postgres_write_transaction(conn: Any) -> AsyncIterator[PostgresTransaction]:
    """Track post-commit events on a borrowed connection's outer transaction."""
    raw = conn.transaction()
    tx = PostgresTransaction(conn, raw)
    async with raw:
        yield tx
        await _build_federation_nats_events(tx)
    await _finish_postgres_commit(tx)


async def _finish_postgres_commit(tx: PostgresTransaction) -> None:
    tx._closed = True
    callbacks = tx._after_commit
    tx._after_commit = []
    for callback in callbacks:
        try:
            result = callback()
            if inspect.isawaitable(result):
                await result
        except Exception:
            logger.warning("Postgres post-commit callback failed", exc_info=True)


async def _federation_nats_events_for_row(
    tx: PostgresTransaction, memory_id: str, before: _FederationPriorState | None, row: Mapping[str, Any],
) -> list[dict[str, Any]]:
    publishable = persistence_nats_events.is_federation_memory_publishable(row)
    if before is None:
        upsert = persistence_nats_events.federation_memory_upsert_event(row) if publishable else None
        return [upsert] if upsert is not None else []

    scope_changed = before.publishable and publishable and (before.namespace, before.category) != (
        row["namespace"], row["category"],
    )
    scope_transition = scope_changed or before.publishable != publishable
    updated = row["updated"]
    regressed = before.updated is not None and (updated is None or updated < before.updated)
    if regressed or (scope_transition and (updated is None or updated == before.updated)):
        # Keep source timestamps ordered through lifecycle and restore statements.
        updated = await tx.conn.fetchval(
            "UPDATE memories SET updated = GREATEST(clock_timestamp(), $2::timestamptz + INTERVAL '1 microsecond') "
            "WHERE id = $1 RETURNING updated",
            memory_id, before.updated,
        )
        row = {**dict(row), "updated": updated}
    elif not scope_transition and updated == before.updated:
        return []

    old_namespace = before.namespace or "default"
    if not publishable:
        if not before.publishable:
            return []
        withdrawal = persistence_nats_events.federation_memory_withdrawal_event(row, namespace=old_namespace)
        return [withdrawal] if withdrawal is not None else []
    upsert = persistence_nats_events.federation_memory_upsert_event(row)
    if upsert is None:
        return []
    if scope_changed:
        return [upsert, persistence_nats_events.federation_memory_scope_change_event(upsert, old_namespace=old_namespace)]
    return [upsert]


async def _track_morpheus_restorations(tx: Transaction, rows: Iterable[Row]) -> list[str]:
    ids = [row["id"] for row in rows]
    await _postgres_tx(tx).track_federation_memory_changes(ids)
    return ids


async def _track_morpheus_removals(tx: Transaction, run_id: str) -> None:
    if persistence_nats_events.federation_nats_enabled():
        pg_tx = _postgres_tx(tx)
        removed = await pg_tx.conn.fetch(
            "SELECT id FROM memories WHERE morpheus_run_id = $1::uuid "
            "AND provenance = 'morpheus_local' AND deleted_at IS NULL ORDER BY id FOR UPDATE",
            run_id,
        )
        await pg_tx.track_federation_memory_changes(row["id"] for row in removed)
