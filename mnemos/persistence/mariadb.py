"""MariaDB 11.7+ persistence backend for MNEMOS.

MariaDB is wire-compatible with ``aiomysql``, so this backend reuses the
MySQL pool, transaction, cursor, and repository machinery. The only SQL
dialect differences are the native vector constructors, distance functions,
and memory-table vector DDL.

Positioning — this is MNEMOS's **default open-source / self-hosted vector
backend**. MariaDB ships native vector search (``VECTOR`` columns,
``VEC_DISTANCE_COSINE`` / ``VEC_FromText``, HNSW ``VECTOR INDEX``) in its
**free Community** edition, and is the default "MySQL" package on most Linux
distros — so a self-hosted operator gets working semantic search with no
license. (Contrast the ``mysql`` backend, whose ``VECTOR_DISTANCE`` is gated
behind MySQL Enterprise / HeatWave — that one targets the Enterprise/cloud
audience: RDS/Aurora MySQL, HeatWave.)
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.core import eligibility as _eligibility
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.persistence.base import (
    BranchRepository,
    ClusterCandidateRow,
    CORE_CAPABILITY,
    CompressionQueueRepository,
    CompressionRepository,
    ConsultationAuditRepository,
    ModelRegistryRepository,
    FEDERATION_CAPABILITY,
    FederationRepository,
    KG_CAPABILITY,
    KGRepository,
    MYSQL_CAPABILITY_DETAILS,
    MemoryRepository,
    MorpheusRepository,
    NatsDispatchLogRepository,
    STATE_CAPABILITY,
    STATE_DETAIL_CAPABILITY,
    StateRepository,
    Transaction,
    VersionRepository,
    WebhookRepository,
)
from mnemos.persistence.model_registry_unsupported import MariadbModelRegistryRepository
from mnemos.persistence.mysql import (
    _DDL_CATEGORY_DECAY,
    _DDL_CATEGORY_DECAY_SEED,
    _DDL_COMPRESSION_QUEUE,
    _DDL_CONSULTATION_MEMORY_REFS,
    _DDL_DELETION_REQUESTS,
    _DDL_DELETION_LOG,
    _DDL_ENTITIES,
    _DDL_FEDERATION_PEERS,
    _DDL_FEDERATION_SYNC_LOG,
    _DDL_GRAEAE_AUDIT_LOG,
    _DDL_GRAEAE_CONSULTATIONS,
    _DDL_JOURNAL,
    _DDL_KG_TRIPLES,
    _DDL_MODEL_REGISTRY,
    _DDL_MODEL_REGISTRY_SYNC_LOG,
    _DDL_MORPHEUS_EXTRACT_FAILURES,
    _DDL_SESSIONS,
    _DDL_SESSION_MESSAGES,
    _DDL_STATE,
    _DDL_USAGE_LEDGER,
    _DEFAULT_EMBEDDING_DIM,
    _MysqlTransaction,
    _boosted_rank_supersession_sort_key,
    _content_hash,
    _ensure_embedding_column_dim,
    _ensure_mysql_columns,
    _ensure_mysql_federation_journal,
    _ensure_mysql_federation_replica_health,
    _ensure_mysql_oauth_schema,
    _ensure_mysql_webhook_schema,
    _fetch_all_dicts,
    _is_unique_violation,
    _is_vec_distance_unsupported,
    _mysql_tx,
    _parse_mysql_dsn,
    _rank_score_sort_key,
    _render_visibility,
    _validate_and_format_vector,
    create_mysql_pool,
    MysqlBackend,
    MysqlOAuthRepository,
    MysqlBranchRepository,
    MysqlCompressionQueueRepository,
    MysqlCompressionRepository,
    MysqlConsultationAuditRepository,
    MysqlFederationRepository,
    MysqlKGRepository,
    MysqlMemoryRepository,
    MysqlMorpheusRepository,
    MysqlNatsDispatchLogRepository,
    MysqlStateRepository,
    MysqlVersionRepository,
    MysqlWebhookRepository,
)
from mnemos.persistence.schema import resolve_embedding_dim, warn_embedding_dimension_mismatch  # noqa: F401
from mnemos.persistence.types import Row
from mnemos.persistence.visibility import VisibilityFilter

_LOG = logging.getLogger(__name__)

# The width is filled in by ``_init_ddls(embedding_dim)`` from the active
# settings (config.toml included) at open() time, never from the environment at
# import time: the DDL and the runtime guard must agree on the same value.
# The placeholder ``{vector_column}`` therefore appears in exactly one DDL entry
# (``_DDL_MEMORY_EMBEDDINGS``) and is substituted by string replacement rather
# than ``str.format`` so the literal ``{``/``}``-free DDL bodies stay untouched;
# ``test_mariadb_ddl_placeholder_renders`` pins that contract.
_VECTOR_COLUMN_TEMPLATE = "VECTOR({embedding_dim}) NOT NULL"

_DDL_MEMORIES = """\
CREATE TABLE IF NOT EXISTS memories (
    id                VARCHAR(64) CHARACTER SET ascii NOT NULL,
    content           LONGTEXT      NOT NULL,
    content_hash      VARCHAR(64)   NOT NULL,
    category          VARCHAR(128)  NOT NULL,
    subcategory       VARCHAR(128),
    metadata          LONGTEXT,
    quality_rating    INT           NOT NULL DEFAULT 3,
    verbatim_content  LONGTEXT,
    compressed_content LONGTEXT,
    source_model      VARCHAR(256),
    source_provider   VARCHAR(256),
    source_session    VARCHAR(512),
    source_agent      VARCHAR(256),
    owner_id          VARCHAR(256)  NOT NULL,
    namespace         VARCHAR(256)  NOT NULL,
    permission_mode   INT           NOT NULL DEFAULT 0,
    group_id          VARCHAR(256),
    federation_source VARCHAR(512),
    federation_remote_updated DATETIME(6),
    consolidated_into VARCHAR(64),
    consolidated_at   DATETIME(6),
    morpheus_run_id   CHAR(36),
    source_memories   LONGTEXT CHECK (source_memories IS NULL OR JSON_VALID(source_memories)),
    provenance        VARCHAR(64),
    triples_extracted_at DATETIME(6),
    federation_last_pushed_at DATETIME(6),
    federation_push_peer VARCHAR(512),
    recall_count      INT           NOT NULL DEFAULT 0,
    last_recalled_at  DATETIME(6),
    archived_at       DATETIME(6),
    deleted_at        DATETIME(6),
    created           DATETIME(6)   NOT NULL DEFAULT NOW(6),
    updated           DATETIME(6)   NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (id),
    INDEX idx_memories_ns_cat  (namespace, category),
    INDEX idx_memories_owner   (owner_id, namespace),
    INDEX idx_memories_hash    (content_hash),
    INDEX idx_memories_federation_remote (federation_source, federation_remote_updated),
    INDEX idx_memories_push (federation_source, federation_last_pushed_at),
    FULLTEXT INDEX idx_memories_ft (content)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_TAGS = """\
CREATE TABLE IF NOT EXISTS memory_tags (
    memory_id VARCHAR(64) CHARACTER SET ascii NOT NULL,
    tag       VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    added_at  DATETIME(6) NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (memory_id, tag),
    KEY idx_memory_tags_tag (tag),
    CONSTRAINT fk_memory_tags_memory FOREIGN KEY (memory_id)
        REFERENCES memories (id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# MariaDB-specific override of mysql._DDL_MEMORY_ARCHIVE: `id` here is a FK to
# memories.id, which this module declares `CHARACTER SET ascii` above (unlike
# mysql.py's memories.id, which has no override and inherits the table's
# utf8mb4_unicode_ci default). Without matching the charset explicitly here,
# `memory_archive.id` inherits utf8mb4_unicode_ci from ITS OWN table default,
# and MariaDB refuses the FK with errno 150 "Foreign key constraint is
# incorrectly formed" because the two columns' character sets don't match.
_DDL_MEMORY_ARCHIVE = """\
CREATE TABLE IF NOT EXISTS memory_archive (
    id VARCHAR(64) CHARACTER SET ascii NOT NULL,
    archived_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    archived_by VARCHAR(256) NOT NULL DEFAULT 'system:persephone',
    compressed_content LONGBLOB NOT NULL,
    compression_algo VARCHAR(32) NOT NULL DEFAULT 'zstd',
    original_size_bytes BIGINT NOT NULL,
    compressed_size_bytes BIGINT NOT NULL,
    schema_version INT NOT NULL DEFAULT 1,
    PRIMARY KEY (id),
    INDEX idx_memory_archive_archived_at (archived_at),
    CONSTRAINT fk_memory_archive_memory FOREIGN KEY (id) REFERENCES memories(id) ON DELETE RESTRICT
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_EMBEDDINGS = """\
CREATE TABLE IF NOT EXISTS memory_embeddings (
    memory_id  VARCHAR(64) CHARACTER SET ascii NOT NULL,
    embedding  {vector_column},
    PRIMARY KEY (memory_id),
    VECTOR INDEX (embedding),
    CONSTRAINT fk_memory_embeddings_memory
        FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_COMPRESSION_CANDIDATES = """\
CREATE TABLE IF NOT EXISTS memory_compression_candidates (
    id                  VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    memory_id           VARCHAR(64) CHARACTER SET ascii NOT NULL,
    owner_id            VARCHAR(256) NOT NULL DEFAULT 'default',
    contest_id          VARCHAR(64),
    engine_id           VARCHAR(100) NOT NULL,
    engine_version      VARCHAR(50),
    compressed_content  LONGTEXT,
    original_tokens     INT,
    compressed_tokens   INT,
    candidate_content   LONGTEXT,
    candidate_tokens    INT,
    compression_ratio   DOUBLE,
    quality_score       DOUBLE,
    speed_factor        DOUBLE,
    composite_score     DOUBLE,
    scoring_profile     VARCHAR(50)  NOT NULL DEFAULT 'balanced',
    elapsed_ms          INT,
    judge_model         VARCHAR(200),
    gpu_used            BOOLEAN      NOT NULL DEFAULT FALSE,
    is_winner           BOOLEAN      NOT NULL DEFAULT FALSE,
    reject_reason       TEXT,
    manifest            JSON,
    created             TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    created_at          TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    INDEX idx_mcc_memory (memory_id),
    INDEX idx_mcc_contest (contest_id),
    INDEX idx_mcc_memory_winner (memory_id, is_winner),
    INDEX idx_mcc_owner (owner_id),
    INDEX idx_mcc_engine (engine_id),
    CONSTRAINT fk_mcc_memory
        FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_COMPRESSED_VARIANTS = """\
CREATE TABLE IF NOT EXISTS memory_compressed_variants (
    memory_id            VARCHAR(64) CHARACTER SET ascii NOT NULL,
    owner_id             VARCHAR(256) NOT NULL DEFAULT 'default',
    winner_candidate_id  VARCHAR(64),
    engine_id            VARCHAR(100) NOT NULL,
    engine_version       VARCHAR(50),
    compressed_content   LONGTEXT,
    compressed_tokens    INT,
    compression_ratio    DOUBLE,
    quality_score        DOUBLE,
    composite_score      DOUBLE,
    scoring_profile      VARCHAR(50)  NOT NULL DEFAULT 'balanced',
    judge_model          VARCHAR(200),
    selected_at          TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (memory_id),
    INDEX idx_mcv_owner (owner_id),
    INDEX idx_mcv_engine (engine_id),
    CONSTRAINT fk_mcv_memory
        FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE,
    CONSTRAINT fk_mcv_candidate
        FOREIGN KEY (winner_candidate_id) REFERENCES memory_compression_candidates(id) ON DELETE SET NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_VERSIONS = """\
CREATE TABLE IF NOT EXISTS memory_versions (
    id                VARCHAR(64)   NOT NULL,
    memory_id         VARCHAR(64) CHARACTER SET ascii NOT NULL,
    version_num       INT           NOT NULL,
    content           LONGTEXT      NOT NULL,
    category          VARCHAR(128),
    subcategory       VARCHAR(128),
    metadata          JSON,
    verbatim_content  LONGTEXT,
    owner_id          VARCHAR(256)  NOT NULL DEFAULT 'default',
    namespace         VARCHAR(256)  NOT NULL DEFAULT 'default',
    permission_mode   INT           NOT NULL DEFAULT 600,
    source_model      VARCHAR(256),
    source_provider   VARCHAR(256),
    source_session    VARCHAR(512),
    source_agent      VARCHAR(256),
    snapshot_at       TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    snapshot_by       VARCHAR(256),
    change_type       VARCHAR(40)   NOT NULL DEFAULT 'create',
    commit_hash       VARCHAR(128),
    parent_version_id VARCHAR(64),
    branch            VARCHAR(128)  NOT NULL DEFAULT 'main',
    merge_parents     JSON,
    deleted_at        TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_memory_versions_memory_version (memory_id, branch, version_num),
    INDEX idx_mv_memory_id (memory_id),
    INDEX idx_mv_memory_id_vnum (memory_id, version_num DESC),
    INDEX idx_mv_snapshot_at (snapshot_at),
    INDEX idx_mv_commit_hash (commit_hash),
    INDEX idx_mv_branch_head (memory_id, branch, version_num DESC),
    INDEX idx_mv_owner_namespace (owner_id, namespace),
    INDEX idx_mv_parent_version (parent_version_id),
    INDEX idx_mv_deleted (deleted_at),
    CONSTRAINT fk_mv_memory
        FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_BRANCHES = """\
CREATE TABLE IF NOT EXISTS memory_branches (
    memory_id       VARCHAR(64) CHARACTER SET ascii NOT NULL,
    name            VARCHAR(128) NOT NULL,
    head_version_id VARCHAR(64),
    created_by      VARCHAR(256),
    created_at      TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at      TIMESTAMP(6) NULL,
    PRIMARY KEY (memory_id, name),
    INDEX idx_memory_branches_memory (memory_id),
    INDEX idx_memory_branches_head (head_version_id),
    CONSTRAINT fk_memory_branches_memory
        FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE,
    CONSTRAINT fk_memory_branches_head
        FOREIGN KEY (head_version_id) REFERENCES memory_versions(id) ON DELETE SET NULL
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# MariaDB-specific override of mysql._DDL_SESSION_MEMORY_INJECTIONS: same
# charset-mismatch class as _DDL_MEMORY_ARCHIVE above. session_id stays
# unmodified (sessions.id is not ascii-overridden in this module, so the
# mysql.py default already matches it); memory_id must be ascii to match
# this module's memories.id override, or MariaDB refuses the FK with errno
# 150.
_DDL_SESSION_MEMORY_INJECTIONS = """\
CREATE TABLE IF NOT EXISTS session_memory_injections (
    id          VARCHAR(64) NOT NULL,
    session_id  VARCHAR(64) NOT NULL,
    memory_id   VARCHAR(64) CHARACTER SET ascii NOT NULL,
    injected_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at  TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_session_memory_injections_session (session_id),
    CONSTRAINT fk_session_memory_injections_session FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE,
    CONSTRAINT fk_session_memory_injections_memory FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS run-lifecycle (item 11a): canonical 19-column ``morpheus_runs``
# table for MariaDB 11.7+. Mirrors the MySQL form but uses LONGTEXT +
# ``json_valid()`` CHECK for ``config`` since MariaDB has no native
# JSON column type. See ``migrations_mariadb/0061c_morpheus_runs.sql``
# for the migration-file mirror.
_DDL_MORPHEUS_RUNS = """
CREATE TABLE IF NOT EXISTS morpheus_runs (
    id                  CHAR(36)        NOT NULL DEFAULT (UUID()),
    started_at          DATETIME(6)     NOT NULL DEFAULT NOW(6),
    finished_at         DATETIME(6)         NULL,
    status              VARCHAR(16)     NOT NULL DEFAULT 'running',
    phase               VARCHAR(64)         NULL,
    triggered_by        VARCHAR(32)     NOT NULL DEFAULT 'cron',

    window_started_at   DATETIME(6)         NULL,
    window_ended_at     DATETIME(6)         NULL,
    window_hours        INT             NOT NULL DEFAULT 168,
    cluster_min_size    INT             NOT NULL DEFAULT 3,

    memories_scanned    INT             NOT NULL DEFAULT 0,
    clusters_found      INT             NOT NULL DEFAULT 0,
    summaries_created   INT             NOT NULL DEFAULT 0,

    memories_consolidated    INT         NOT NULL DEFAULT 0,
    clusters_consolidated    INT         NOT NULL DEFAULT 0,

    triples_extracted               INT    NOT NULL DEFAULT 0,
    memories_processed_for_extraction INT   NOT NULL DEFAULT 0,

    error               TEXT                NULL,
    config              LONGTEXT            NULL,
    namespace           VARCHAR(256)        NULL,

    PRIMARY KEY (id),
    CONSTRAINT morpheus_runs_status_check
        CHECK (status IN ('running','success','failed','rolled_back')),
    CONSTRAINT morpheus_runs_triggered_by_check
        CHECK (triggered_by IN ('cron','manual','api')),
    CONSTRAINT morpheus_runs_config_is_json
        CHECK (config IS NULL OR JSON_VALID(config)),

    KEY idx_morpheus_runs_status (status),
    KEY idx_morpheus_runs_started (started_at DESC),
    KEY idx_morpheus_runs_namespace (namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS EXTRACT processed-memory sidecar (item 11a).
_DDL_MORPHEUS_EXTRACT_RUN_MEMORIES = """
CREATE TABLE IF NOT EXISTS morpheus_extract_run_memories (
    run_id        CHAR(36)        NOT NULL,
    memory_id     VARCHAR(64)     NOT NULL,
    processed_at  DATETIME(6)     NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (run_id, memory_id),
    KEY idx_morpheus_extract_run_memories_memory (memory_id, processed_at DESC)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


_INIT_DDLS = [
    _DDL_MEMORIES,
    _DDL_MEMORY_TAGS,
    _DDL_DELETION_REQUESTS,
    _DDL_DELETION_LOG,
    _DDL_MEMORY_ARCHIVE,
    _DDL_MEMORY_EMBEDDINGS,
    _DDL_FEDERATION_PEERS,
    _DDL_FEDERATION_SYNC_LOG,
    _DDL_MEMORY_VERSIONS,
    _DDL_MEMORY_BRANCHES,
    _DDL_ENTITIES,
    _DDL_SESSIONS,
    _DDL_SESSION_MESSAGES,
    _DDL_SESSION_MEMORY_INJECTIONS,
    _DDL_KG_TRIPLES,
    _DDL_COMPRESSION_CANDIDATES,
    _DDL_COMPRESSED_VARIANTS,
    _DDL_COMPRESSION_QUEUE,
    _DDL_STATE,
    _DDL_MODEL_REGISTRY,
    _DDL_MODEL_REGISTRY_SYNC_LOG,
    _DDL_GRAEAE_CONSULTATIONS,
    _DDL_GRAEAE_AUDIT_LOG,
    _DDL_CONSULTATION_MEMORY_REFS,
    _DDL_JOURNAL,
    _DDL_USAGE_LEDGER,
    _DDL_CATEGORY_DECAY,
    _DDL_CATEGORY_DECAY_SEED,
    _DDL_MORPHEUS_RUNS,
    _DDL_MORPHEUS_EXTRACT_RUN_MEMORIES,
    _DDL_MORPHEUS_EXTRACT_FAILURES,
]


def _init_ddls(embedding_dim: int | None = None) -> list[str]:
    """Render the inline schema with the configured vector width.

    ``embedding_dim`` is resolved from the live settings by the caller; when
    omitted (scripts, tests) it falls back to ``resolve_embedding_dim(None)``
    so the DDL and the runtime guard still share one reader.
    """
    if embedding_dim is None:
        embedding_dim = resolve_embedding_dim()
    vector_column = _VECTOR_COLUMN_TEMPLATE.format(embedding_dim=int(embedding_dim))
    return [ddl.replace("{vector_column}", vector_column) for ddl in _INIT_DDLS]


def _parse_mariadb_dsn(dsn: str) -> dict[str, Any]:
    """Parse ``mariadb://user:pass@host:port/db`` using the MySQL parser."""
    return _parse_mysql_dsn(dsn)


async def create_mariadb_pool(
    dsn: str,
    *,
    min_size: int | None = None,
    max_size: int | None = None,
    settings: Any = None,
) -> Any:
    """Create an aiomysql async connection pool for MariaDB."""
    return await create_mysql_pool(dsn, min_size=min_size, max_size=max_size, settings=settings)


class MariadbMemoryRepository(MysqlMemoryRepository):
    """MariaDB 11.7+ memory repository with MariaDB vector SQL."""

    #: MariaDB stores vectors in the ``memory_embeddings`` join table, not
    #: inline on ``memories`` — the live-width read must point there.
    _embedding_column_target: tuple[str, str] = ("memory_embeddings", "embedding")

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
        # MariaDB stores embeddings in a separate memory_embeddings table (read
        # via VEC_ToText), unlike MySQL's inline memories.embedding column — so the
        # inherited MysqlMemoryRepository.fetch_memory_export (FROM_VECTOR(embedding))
        # cannot run here. Mirror it with a LEFT JOIN + VEC_ToText.
        conn = tx.conn
        where = ["m.deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            where.append("(m.namespace IS NULL OR m.namespace <> %s)")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            where.append("m.owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            where.append("m.namespace = %s")
            params.append(effective_ns)
        if category:
            where.append("m.category = %s")
            params.append(category)
        if record_cursor is not None:
            where.append("(m.created > %s OR (m.created = %s AND m.id > %s))")
            params.extend([record_cursor[0], record_cursor[0], record_cursor[1]])
        sql = (
            "SELECT m.id, m.content, m.category, m.subcategory, m.created, m.updated, "
            "m.owner_id, m.group_id, m.namespace, m.permission_mode, m.quality_rating, "
            "m.source_model, m.source_provider, m.source_session, m.source_agent, "
            "m.metadata, m.verbatim_content, m.archived_at, m.consolidated_into, "
            "VEC_ToText(me.embedding) AS embedding "
            "FROM memories m LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            "WHERE " + " AND ".join(where) + " "
            # `, m.id ASC` is required, not cosmetic: every other backend
            # orders by (created, id), and without the tiebreaker the sort is
            # not a TOTAL order. Rows sharing a `created` value could then be
            # returned in a different relative order on each page, which makes
            # the keyset predicate above unsound (a row could be skipped or
            # repeated) and made plain LIMIT/OFFSET paging non-deterministic
            # even before the cursor existed.
            "ORDER BY m.created ASC, m.id ASC LIMIT %s OFFSET %s"
        )
        params.extend([limit, offset])
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            return await _fetch_all_dicts(cursor)

    async def insert_memory(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        content: str,
        category: str,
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
        conn = tx.conn
        vec_literal: str | None = None
        if embedding:
            self._require_dim(embedding, "insert_memory")
            vec_literal = _validate_and_format_vector(embedding)
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    INSERT INTO memories (
                        id, content, content_hash, category, subcategory, metadata,
                        quality_rating, verbatim_content, owner_id, namespace,
                        permission_mode, source_model, source_provider,
                        source_session, source_agent,
                        created, updated
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        COALESCE(%s, NOW(6)), COALESCE(%s, NOW(6))
                    )
                    ON DUPLICATE KEY UPDATE
                        id = id
                    """,
                    (
                        memory_id,
                        content,
                        _content_hash(content),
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
                        created,
                        updated,
                    ),
                )
                inserted = bool(cursor.rowcount)
                if inserted and vec_literal is not None:
                    await cursor.execute(
                        """
                        INSERT INTO memory_embeddings(memory_id, embedding)
                        VALUES (%s, VEC_FromText(%s))
                        """,
                        (memory_id, vec_literal),
                    )
                return "INSERT 0 1" if inserted else "INSERT 0 0"
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        if not embedding:
            return
        self._require_dim(embedding, "upsert_memory_embedding")
        vec_literal = _validate_and_format_vector(embedding)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memory_embeddings(memory_id, embedding)
                VALUES (%s, VEC_FromText(%s))
                ON DUPLICATE KEY UPDATE embedding = VEC_FromText(%s)
                """,
                (memory_id, vec_literal, vec_literal),
            )

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13).

        MariaDB keeps vectors in the ``memory_embeddings`` join table,
        so clear that row (NULL keeps the FK row for the backfill to
        refill, matching the SQLite join-table behaviour).
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE memory_embeddings SET embedding = NULL WHERE memory_id = %s",
                (memory_id,),
            )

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
    ) -> list[Row]:
        if not embedding:
            return []
        self._require_dim(embedding, "semantic_search")
        vec_literal = _validate_and_format_vector(embedding)
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.deleted_at IS NULL"]
        params: list[Any] = []
        if not include_archived:
            where.append("m.archived_at IS NULL")
        if exclude_superseded:
            where.append("m.consolidated_into IS NULL")
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                where.append(f"m.{col} = %s")
                params.append(val)
        if tags:
            placeholders = ", ".join(["%s"] * len(tags))
            where.append(
                f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
            )
            params.extend(tags)

        # MariaDB VEC_DISTANCE_COSINE returns 0 for identical vectors and grows
        # with dissimilarity. Keep the SQL rank/order expression as the bare
        # distance so the native vector index can serve top-K; recency boost is
        # applied in Python after over-fetching candidates.
        rank_expr = "VEC_DISTANCE_COSINE(me.embedding, VEC_FromText(%s))"
        candidate_limit = max(limit, min(limit * 4, 200)) if boost_recency else limit

        # Bind the VEC_FromText placeholder before the rest of the params.
        # ORDER BY uses the selected alias so the vector is bound once.
        vec_params = [vec_literal] + params + [candidate_limit]

        conn = tx.conn
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                           m.quality_rating, m.compressed_content, m.verbatim_content,
                           m.owner_id, m.namespace, m.permission_mode, m.source_model,
                           m.source_provider, m.source_session, m.source_agent,
                           m.group_id, m.created, m.updated, m.archived_at,
                           m.recall_count, m.last_recalled_at, m.consolidated_into,
                           {rank_expr} AS rank_score
                      FROM memories m
                      JOIN memory_embeddings me ON me.memory_id = m.id
                     WHERE {" AND ".join(where)}
                     ORDER BY rank_score ASC
                     LIMIT %s
                    """,
                    vec_params,
                )
                rows = await _fetch_all_dicts(cursor)
        except Exception as exc:
            if _is_vec_distance_unsupported(exc):
                # Keep degraded search on the same join-table storage shape.
                return await self._python_cosine_search(
                    tx,
                    vec_literal=vec_literal,
                    where=where,
                    params=params,
                    limit=limit,
                    boost_recency=boost_recency,
                    recency_weight=recency_weight,
                )
            raise

        if boost_recency and rows:
            w = float(recency_weight)
            today = datetime.now(timezone.utc).date()
            rows.sort(key=lambda row: _boosted_rank_supersession_sort_key(row, today=today, recency_weight=w))
            rows = rows[:limit]

        return rows

    async def _python_cosine_search(
        self,
        tx: Transaction,
        *,
        vec_literal: str,
        where: list[str],
        params: list[Any],
        limit: int,
        boost_recency: bool,
        recency_weight: float,
    ) -> list[Row]:
        """Fallback semantic search using the MariaDB embedding join table."""
        query_vec = json.loads(vec_literal)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                       m.quality_rating, m.compressed_content, m.verbatim_content,
                       m.owner_id, m.namespace, m.permission_mode, m.source_model,
                       m.source_provider, m.source_session, m.source_agent,
                       m.group_id, m.created, m.updated, m.archived_at,
                       m.recall_count, m.last_recalled_at, m.consolidated_into,
                       VEC_ToText(me.embedding) AS embedding_json
                  FROM memories m
                  JOIN memory_embeddings me ON me.memory_id = m.id
                 WHERE {" AND ".join(where)}
                """,
                params,
            )
            raw_rows = await _fetch_all_dicts(cursor)

        today = datetime.now(timezone.utc).date()
        w = float(recency_weight)
        distances = self._cosine_rank_rows(
            query_vec,
            raw_rows,
            "embedding_json",
            extract_embedding=lambda value: json.loads(value) if value else None,
        )
        for row, dist in zip(raw_rows, distances):
            row.pop("embedding_json", None)
            row["rank_score"] = dist

        if boost_recency:
            raw_rows.sort(key=lambda row: _boosted_rank_supersession_sort_key(row, today=today, recency_weight=w))
        else:
            raw_rows.sort(key=_rank_score_sort_key)
        return raw_rows[:limit]


class MariadbKGRepository(MysqlKGRepository):
    pass


class MariadbVersionRepository(MysqlVersionRepository):
    pass


class MariadbBranchRepository(MysqlBranchRepository):
    pass


class MariadbCompressionRepository(MysqlCompressionRepository):
    pass


class MariadbCompressionQueueRepository(MysqlCompressionQueueRepository):
    pass


class MariadbMorpheusRepository(MysqlMorpheusRepository):
    """MariaDB inherits MySQL's MORPHEUS repository.

    MariaDB has no native JSON CAST (``CAST(... AS JSON)`` is
    MySQL-specific). The ``config`` column on MariaDB is LONGTEXT
    with a ``json_valid()`` CHECK, so the MySQL impl's
    ``CAST(%s AS JSON)`` form would fail. We override ``begin_run``
    to pass the JSON text directly — MariaDB stores it as LONGTEXT
    but treats it as JSON via the CHECK constraint at insert time.

    Item 11b: MariaDB also stores embeddings in a separate
    ``memory_embeddings`` join table (not inline on ``memories``,
    unlike MySQL). The inherited ``fetch_cluster_candidates`` reads
    ``FROM_VECTOR(m.embedding)`` which doesn't exist on MariaDB —
    we override to LEFT JOIN ``memory_embeddings`` + ``VEC_ToText``
    instead (the same pattern ``_python_cosine_search`` uses). The
    inherited ``merge_run_config`` would also fail because of the
    ``CAST(%s AS JSON)`` form — we override to write JSON text
    directly so MariaDB's LONGTEXT column receives a valid JSON
    string.

    Item 11c adds one analogous override for ``phase_synthesise_store``:
    ``source_memories`` is valid JSON text in LONGTEXT rather than a
    MySQL ``CAST(... AS JSON)`` value.  CONSOLIDATE's JSON functions,
    EXTRACT's locking/upsert dialect, and all remaining MySQL methods
    are compatible and inherit unchanged.
    """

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
        conn = tx.conn
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        window_start = now - timedelta(hours=int(window_hours))
        config_json = json.dumps(config or {})
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO morpheus_runs
                    (triggered_by, started_at, window_started_at, window_ended_at,
                     window_hours, cluster_min_size, config, namespace, status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'running')
                """,
                (
                    triggered_by,
                    now,
                    window_start,
                    now,
                    int(window_hours),
                    int(cluster_min_size),
                    config_json,
                    namespace,
                ),
            )
            await cursor.execute(
                """
                SELECT id FROM morpheus_runs
                 WHERE triggered_by = %s
                   AND started_at = %s
                   AND window_hours = %s
                 ORDER BY started_at DESC
                 LIMIT 1
                """,
                (triggered_by, now, int(window_hours)),
            )
            row = await cursor.fetchone()
        if row is None:
            raise RuntimeError("MariaDB begin_run: failed to fetch inserted row id")
        return str(row[0])

    async def fetch_cluster_candidates(
        self,
        tx: Transaction,
        *,
        run_id: str,
        max_input_count: int,
    ) -> ClusterCandidateRow | None:
        """MariaDB override of fetch_cluster_candidates — item 11b.

        MariaDB stores embeddings in ``memory_embeddings`` (a join
        table), so we LEFT JOIN it. ``VEC_ToText`` returns the
        ``VECTOR`` as a JSON-encoded string — same ``json.loads``
        decode the MySQL impl uses on the ``FROM_VECTOR`` output.
        ``memories.embedding`` doesn't exist on MariaDB, so the
        ``embedding IS NOT NULL`` filter has to apply to
        ``me.embedding`` after the join.
        """
        conn = tx.conn
        eligibility_clause = _eligibility.eligible_for_morpheus("m")
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT cluster_min_size, window_started_at, window_ended_at, namespace
                  FROM morpheus_runs WHERE id = %s
                """,
                (run_id,),
            )
            run_row = await cursor.fetchone()
            if run_row is None:
                return None
            await cursor.execute(
                f"""
                SELECT m.id, VEC_ToText(me.embedding) AS embedding_json
                  FROM memories m
                  JOIN memory_embeddings me ON me.memory_id = m.id
                 WHERE m.created BETWEEN %s AND %s
                   AND NOT (m.provenance <=> 'morpheus_local')
                   AND m.morpheus_run_id IS NULL
                   AND me.embedding IS NOT NULL
                   AND {eligibility_clause}
                   AND (%s IS NULL OR m.namespace = %s)
                 ORDER BY m.created
                 LIMIT %s
                """,
                (
                    run_row[1],
                    run_row[2],
                    run_row[3],
                    run_row[3],
                    int(max_input_count),
                ),
            )
            raw_rows = await cursor.fetchall() or []
        candidates: list[tuple[str, list[float]]] = []
        for row in raw_rows:
            mid = row[0]
            raw_embed = row[1]
            if raw_embed is None:
                continue
            if isinstance(raw_embed, (list, tuple)):
                try:
                    vec = [float(value) for value in raw_embed]
                except (TypeError, ValueError):
                    continue
            elif isinstance(raw_embed, (bytes, bytearray)):
                try:
                    parsed = json.loads(raw_embed.decode("utf-8"))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if not isinstance(parsed, list):
                    continue
                try:
                    vec = [float(value) for value in parsed]
                except (TypeError, ValueError):
                    continue
            elif isinstance(raw_embed, str):
                try:
                    parsed = json.loads(raw_embed)
                except json.JSONDecodeError:
                    continue
                if not isinstance(parsed, list):
                    continue
                try:
                    vec = [float(value) for value in parsed]
                except (TypeError, ValueError):
                    continue
            else:
                try:
                    vec = [float(value) for value in raw_embed]
                except (TypeError, ValueError):
                    continue
            if not vec:
                continue
            candidates.append((str(mid), vec))
        return ClusterCandidateRow(
            cluster_min_size=int(run_row[0]),
            window_started_at=run_row[1],
            window_ended_at=run_row[2],
            namespace=run_row[3],
            candidates=candidates,
        )

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """MariaDB override of merge_run_config — item 11b.

        MariaDB's JSON column is a LONGTEXT alias with a
        ``json_valid()`` CHECK, so the MySQL ``CAST(%s AS JSON)``
        form is both unsupported and unnecessary. We write the JSON
        text directly — MariaDB's CHECK constraint enforces the
        same shape at insert time. RMW on the ``config`` column is
        the same pattern the MySQL impl uses.
        """
        if not patch:
            return
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT config FROM morpheus_runs WHERE id = %s",
                (run_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return
            raw_config = row[0]
        if raw_config is None or raw_config == "":
            merged: dict[str, Any] = {}
        elif isinstance(raw_config, dict):
            merged = dict(raw_config)
        elif isinstance(raw_config, (bytes, bytearray)):
            try:
                parsed = json.loads(raw_config.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                parsed = {}
            merged = parsed if isinstance(parsed, dict) else {}
        elif isinstance(raw_config, str):
            try:
                parsed = json.loads(raw_config)
            except json.JSONDecodeError:
                parsed = {}
            merged = parsed if isinstance(parsed, dict) else {}
        else:
            merged = {}
        merged.update(patch)
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_runs SET config = %s WHERE id = %s",
                (json.dumps(merged), run_id),
            )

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
        """MariaDB LONGTEXT-JSON override; MySQL's ``CAST AS JSON`` is invalid."""
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memories
                    (id, content, content_hash, category, subcategory, metadata,
                     quality_rating, verbatim_content, owner_id, namespace,
                     permission_mode, morpheus_run_id, source_memories, provenance)
                VALUES (%s, %s, SHA2(%s, 256), %s, 'morpheus-synthesis', %s,
                        75, %s, %s, %s, 600, %s, %s, 'morpheus_local')
                """,
                (
                    memory_id,
                    content,
                    content,
                    category,
                    json.dumps(dict(metadata)),
                    content,
                    owner_id,
                    namespace,
                    run_id,
                    json.dumps(list(source_memory_ids)),
                ),
            )


class MariadbWebhookRepository(MysqlWebhookRepository):
    pass


class MariadbConsultationAuditRepository(MysqlConsultationAuditRepository):
    pass


class MariadbNatsDispatchLogRepository(MysqlNatsDispatchLogRepository):
    pass


class MariadbFederationRepository(MysqlFederationRepository):
    # MariaDB does not implement ``CAST(x AS JSON)``. Its JSON type is an
    # alias for LONGTEXT with a json_valid() CHECK, so the cast is both
    # unsupported and unnecessary -- the column already holds JSON text.
    # Inheriting the MySQL form made every peer INSERT fail with
    #
    #   (1064, "You have an error in your SQL syntax ... near 'JSON),'")
    #
    # which surfaced as HTTP 500 from POST /v1/federation/peers. A MariaDB
    # node could not be given a peer at all, so it could never federate.
    # Found on a live MariaDB 11 host while wiring the fleet together.
    _JSON_BIND = "%s"
    _JSON_METADATA_EXPR = "COALESCE(NULLIF(metadata, ''), JSON_OBJECT())"

    _journal_embedding_sql = "VEC_ToText(journal_embedding.embedding)"
    _journal_embedding_join = " LEFT JOIN memory_embeddings journal_embedding ON journal_embedding.memory_id = m.id"

    async def list_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        after_id: str | None = None,
        limit: int = 100,
        peer_name: str | None = None,
    ) -> list[Row]:
        """F-3: the local-embed queue -- pulled rows with no vector.

        MariaDB has no inline ``memories.embedding`` column -- the vector
        lives in the ``memory_embeddings`` join table -- so the inherited
        MySQL query (which filters on ``memories.embedding``) would fail
        with "unknown column". Read the join table instead.
        """
        clauses = [
            "m.federation_source IS NOT NULL",
            "m.deleted_at IS NULL",
            "m.archived_at IS NULL",
            "m.consolidated_into IS NULL",
            "me.embedding IS NULL",
        ]
        params: list[Any] = []
        if after_id is not None:
            clauses.append("m.id > %s")
            params.append(after_id)
        if peer_name is not None:
            clauses.append("m.federation_source = %s")
            params.append(peer_name)
        params.append(max(1, min(int(limit), 1000)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT m.id AS id, m.content AS content, m.metadata AS metadata "
                "FROM memories m "
                "LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
                f"WHERE {' AND '.join(clauses)} "
                "ORDER BY m.id LIMIT %s",
                tuple(params),
            )
            rows = await _fetch_all_dicts(cursor)
        return list(rows)

    async def count_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        peer_name: str | None = None,
    ) -> int:
        """F-3: depth of the local-embed queue, optionally for one peer."""
        from mnemos.persistence.federation_journal import count_federated_missing_embeddings

        return await count_federated_missing_embeddings(
            tx,
            peer_name=peer_name,
            join_table=True,
        )

    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        MariaDB has no inline ``memories.embedding`` column -- the vector
        lives in the ``memory_embeddings`` join table -- so the inherited
        MySQL query (which filters on ``memories.embedding``) would fail
        with "unknown column". Count the join table instead.
        """
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT m.federation_source AS peer_name, COUNT(*) AS n
                  FROM memories m
             LEFT JOIN memory_embeddings me ON me.memory_id = m.id
                 WHERE m.federation_source IS NOT NULL
                   AND m.deleted_at IS NULL
                   AND m.archived_at IS NULL
                   AND m.consolidated_into IS NULL
                   AND me.embedding IS NULL
                 GROUP BY m.federation_source
                """
            )
            rows = await _fetch_all_dicts(cursor)
        return {str(row["peer_name"]): int(row["n"]) for row in rows}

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
        memory_where = [_eligibility.eligible_for_federation("m")]
        tombstone_where = [
            _eligibility.eligible_for_federation_tombstone("m"),
            "m.consolidated_at IS NOT NULL",
        ]
        # F07: explicit withdrawal branch — rows that USED TO BE federated
        # but have left the live feed (soft-delete / archive / permission
        # narrowed offsite / moved into the secret vault namespace). The
        # NATS path already handles deletion correctly; this is the HTTP
        # counterpart so a polling replica gets an actionable tombstone
        # instead of silently losing the row on the next poll.
        withdrawal_where = [_eligibility.eligible_for_federation_withdrawal("m")]
        memory_params: list[Any] = []
        tombstone_params: list[Any] = []
        withdrawal_params: list[Any] = []
        if since_updated is not None:
            memory_where.append("(m.updated > %s OR (m.updated = %s AND m.id > %s))")
            memory_params.extend([since_updated, since_updated, since_id])
            tombstone_where.append("(m.consolidated_at > %s OR (m.consolidated_at = %s AND m.id > %s))")
            tombstone_params.extend([since_updated, since_updated, since_id])
            withdrawal_where.append("(m.updated > %s OR (m.updated = %s AND m.id > %s))")
            withdrawal_params.extend([since_updated, since_updated, since_id])
        if namespaces:
            placeholders = ", ".join(["%s"] * len(namespaces))
            memory_where.append(f"m.namespace IN ({placeholders})")
            tombstone_where.append(f"m.namespace IN ({placeholders})")
            withdrawal_where.append(f"m.namespace IN ({placeholders})")
            memory_params.extend(namespaces)
            tombstone_params.extend(namespaces)
            withdrawal_params.extend(namespaces)
        if categories:
            placeholders = ", ".join(["%s"] * len(categories))
            memory_where.append(f"m.category IN ({placeholders})")
            tombstone_where.append(f"m.category IN ({placeholders})")
            withdrawal_where.append(f"m.category IN ({placeholders})")
            memory_params.extend(categories)
            tombstone_params.extend(categories)
            withdrawal_params.extend(categories)

        if prefer_compressed:
            use_variant = (
                "m.archived_at IS NULL "
                "AND v.compressed_content IS NOT NULL "
                "AND (2 * CHAR_LENGTH(JSON_QUOTE(v.compressed_content))) "
                "  < (CHAR_LENGTH(JSON_QUOTE(m.content)) "
                "     + COALESCE(CHAR_LENGTH(JSON_QUOTE(m.verbatim_content)), 0))"
            )
            content_select = f"CASE WHEN {use_variant} THEN v.compressed_content ELSE m.content END AS content,"
            compressed_select = (
                f"CASE WHEN {use_variant} THEN v.compressed_content ELSE NULL END AS compressed_content,"
            )
            verbatim_select = f"CASE WHEN {use_variant} THEN NULL ELSE m.verbatim_content END AS verbatim_content,"
            join_compressed = "LEFT JOIN memory_compressed_variants v ON v.memory_id = m.id"
        else:
            content_select = "m.content,"
            compressed_select = "NULL AS compressed_content,"
            verbatim_select = "m.verbatim_content,"
            join_compressed = ""

        if include_embedding:
            from mnemos.core.config import embed_http_model_override
            from mnemos.core.config import get_settings as _gs

            try:
                http_model = embed_http_model_override()
                embed_model = http_model or (_gs().providers.inference_embed_model or "").strip() or "unknown"
            except Exception:
                embed_model = "unknown"
            join_embedding = "LEFT JOIN memory_embeddings me ON me.memory_id = m.id"
            embed_select_memory = "VEC_ToText(me.embedding) AS embedding, %s AS embedding_model,"
            embed_select_tombstone = "NULL AS embedding, NULL AS embedding_model,"
            select_params = [embed_model]
        else:
            join_embedding = ""
            embed_select_memory = ""
            embed_select_tombstone = ""
            select_params = []

        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT *
                FROM (
                    SELECT NULL AS type,
                           m.id,
                           {content_select}
                           m.category,
                           m.subcategory,
                           m.metadata,
                           m.quality_rating,
                           {verbatim_select}
                           m.owner_id,
                           m.namespace,
                           m.permission_mode,
                           m.source_model,
                           m.source_provider,
                           m.source_session,
                           m.source_agent,
                           m.created,
                           m.updated,
                           m.archived_at,
                           NULL AS consolidated_into,
                           NULL AS consolidated_at,
                           {compressed_select}
                           {embed_select_memory}
                           NULL AS _trailer
                    FROM memories m
                    {join_compressed}
                    {join_embedding}
                    WHERE {" AND ".join(memory_where)}

                    UNION ALL

                    SELECT 'consolidation' AS type,
                           m.id,
                           NULL AS content,
                           NULL AS category,
                           NULL AS subcategory,
                           NULL AS metadata,
                           NULL AS quality_rating,
                           NULL AS verbatim_content,
                           NULL AS owner_id,
                           m.namespace,
                           NULL AS permission_mode,
                           NULL AS source_model,
                           NULL AS source_provider,
                           NULL AS source_session,
                           NULL AS source_agent,
                           m.created,
                           m.consolidated_at AS updated,
                           NULL AS archived_at,
                           m.consolidated_into,
                           m.consolidated_at,
                           NULL AS compressed_content,
                           {embed_select_tombstone}
                           NULL AS _trailer
                    FROM memories m
                    WHERE {" AND ".join(tombstone_where)}

                    UNION ALL

                    -- F07: explicit withdrawal/tombstone for rows that
                    -- left the live feed (deleted/archived/permission
                    -- narrowed/moved-to-vault). Receivers drop their
                    -- local copy on receipt; superseded by a later
                    -- upsert for the same id.
                    SELECT 'withdrawal' AS type,
                           m.id,
                           NULL AS content,
                           NULL AS category,
                           NULL AS subcategory,
                           NULL AS metadata,
                           NULL AS quality_rating,
                           NULL AS verbatim_content,
                           NULL AS owner_id,
                           m.namespace,
                           NULL AS permission_mode,
                           NULL AS source_model,
                           NULL AS source_provider,
                           NULL AS source_session,
                           NULL AS source_agent,
                           m.created,
                           m.updated AS updated,
                           m.archived_at,
                           NULL AS consolidated_into,
                           NULL AS consolidated_at,
                           NULL AS compressed_content,
                           {embed_select_tombstone}
                           NULL AS _trailer
                    FROM memories m
                    WHERE {" AND ".join(withdrawal_where)}
                ) feed
                ORDER BY updated ASC, id ASC
                LIMIT %s
                """,
                [*select_params, *memory_params, *tombstone_params, *withdrawal_params, limit],
            )
            return await _fetch_all_dicts(cursor)


class MariadbStateRepository(MysqlStateRepository):
    pass


class MariadbBackend(MysqlBackend):
    """MariaDB 11.7+ persistence facade backed by an aiomysql connection pool."""

    # MariaDB keeps embeddings in a separate memory_embeddings table, so the
    # startup dimension check has to look there rather than at memories.
    _embedding_column_target = ("memory_embeddings", "embedding")

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    supports_mysql_vector = True
    supports_mariadb_vector = True
    supports_webhooks = False
    supports_nats_dispatch_log = True  # backed by MariadbNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  MariaDB implements the queue predicate
    # against the memory_embeddings join table.
    supports_federation_local_embed = True
    inline_embedding_searchable = True
    _supports_core_persistence = True

    def __init__(self, pool: Any, settings: Any) -> None:
        self._pool = pool
        self._settings = settings
        self._closed = False
        self._memories_repo = MariadbMemoryRepository()
        # The repository reads the live embedding width from the SAME
        # target the startup dimension check inspects (MariaDB's join
        # table, not ``memories``).
        self._memories_repo._embedding_column_target = self._embedding_column_target
        try:
            self._memories_repo._expected_embedding_dim = int(
                getattr(settings.database, "embedding_dim", _DEFAULT_EMBEDDING_DIM)
            )
        except (AttributeError, TypeError, ValueError):
            self._memories_repo._expected_embedding_dim = _DEFAULT_EMBEDDING_DIM
        self._kg_triples_repo = MariadbKGRepository()
        self._memory_versions_repo = MariadbVersionRepository()
        self._memory_branches_repo = MariadbBranchRepository()
        self._compression_repo = MariadbCompressionRepository()
        self._compression_queue_repo = MariadbCompressionQueueRepository()
        self._morpheus_repo = MariadbMorpheusRepository()
        self._webhooks_repo = MariadbWebhookRepository()
        self._nats_dispatch_log_repo = MariadbNatsDispatchLogRepository()
        self._consultations_audit_repo = MariadbConsultationAuditRepository()
        self._model_registry_repo = MariadbModelRegistryRepository()
        self._federation_repo = MariadbFederationRepository()
        self._state_kv_repo = MariadbStateRepository()
        self._oauth_repo = MysqlOAuthRepository()

    @property
    def capabilities(self) -> set[str]:
        return {CORE_CAPABILITY, STATE_CAPABILITY, FEDERATION_CAPABILITY, "oauth"}

    @property
    def capability_details(self) -> set[str]:
        return {*MYSQL_CAPABILITY_DETAILS, KG_CAPABILITY, STATE_DETAIL_CAPABILITY, "oauth"}

    @property
    def memories(self) -> MemoryRepository:
        return self._memories_repo

    @property
    def kg_triples(self) -> KGRepository:
        return self._kg_triples_repo

    @property
    def memory_versions(self) -> VersionRepository:
        return self._memory_versions_repo

    @property
    def memory_branches(self) -> BranchRepository:
        return self._memory_branches_repo

    @property
    def compression(self) -> CompressionRepository:
        return self._compression_repo

    @property
    def compression_queue(self) -> CompressionQueueRepository:
        return self._compression_queue_repo

    @property
    def morpheus(self) -> MorpheusRepository:
        return self._morpheus_repo

    @property
    def webhooks(self) -> WebhookRepository:
        return self._webhooks_repo

    @property
    def nats_dispatch_log(self) -> NatsDispatchLogRepository:
        return self._nats_dispatch_log_repo

    @property
    def consultations_audit(self) -> ConsultationAuditRepository:
        return self._consultations_audit_repo

    @property
    def model_registry(self) -> ModelRegistryRepository:
        # Phase 2: raises ModelRegistryNotSupported("mariadb") on every call.
        return self._model_registry_repo

    @property
    def federation(self) -> FederationRepository:
        return self._federation_repo

    @property
    def state_kv(self) -> StateRepository:
        return self._state_kv_repo

    async def insert_pantheon_routing_audit(
        self,
        tx: Transaction,
        record: Mapping[str, Any],
    ) -> None:
        cost_usd = record.get("cost_usd")
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO pantheon_routing_audit
                       (request_id, tenant_user_id, alias_or_model, resolved_to, outcome,
                        latency_ms, tokens_in, tokens_out, cost_usd, error_class, payload)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    record.get("request_id"),
                    record.get("tenant_user_id"),
                    record.get("alias_or_model"),
                    record.get("resolved_to"),
                    record.get("outcome"),
                    record.get("latency_ms"),
                    record.get("tokens_in"),
                    record.get("tokens_out"),
                    cost_usd,
                    record.get("error_class"),
                    record.get("payload_json"),
                ),
            )

    async def open(self) -> None:
        """Validate pool connectivity and apply UTC + init DDL.

        Mirrors ``MysqlBackend.open`` (UTC session setting, inline schema,
        idempotent column backfill) but renders the DDL from the *live*
        settings instead of MySQL's import-time module state, and runs the M8
        dimension check against ``memory_embeddings.embedding`` rather than
        ``memories.embedding`` — MariaDB keeps embeddings in the join table.
        """
        if self._closed or self._pool is None:
            return
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cursor:
                    await cursor.execute("SET time_zone = '+00:00'")
                    await cursor.execute("SELECT 1")
                    embedding_dim = resolve_embedding_dim(self._settings)
                    for ddl in _init_ddls(embedding_dim):
                        await cursor.execute(ddl)
                await _ensure_embedding_column_dim(
                    conn,
                    table=self._embedding_column_target[0],
                    column=self._embedding_column_target[1],
                    embedding_dim=embedding_dim,
                    label=".".join(self._embedding_column_target),
                )
                await _ensure_mysql_oauth_schema(conn)
                await _ensure_mysql_webhook_schema(conn)
                # separate_embeddings=True: MariaDB keeps vectors in the
                # memory_embeddings join table, not on memories -- the update
                # trigger must not compare OLD.embedding/NEW.embedding (that
                # column does not exist here), and explicit vector mutations
                # are journaled by the memory_embeddings triggers appended by
                # the shared helper (migrations_mariadb/0074 keeps the same
                # shape on file for ordered migration runners).
                await _ensure_mysql_federation_journal(conn, separate_embeddings=True)
                await _ensure_mysql_federation_replica_health(conn)
                await _ensure_mysql_columns(
                    conn,
                    "memories",
                    {
                        "federation_remote_updated": "federation_remote_updated DATETIME(6)",
                        "consolidated_at": "consolidated_at DATETIME(6)",
                        "federation_last_pushed_at": "federation_last_pushed_at DATETIME(6)",
                        "federation_push_peer": "federation_push_peer VARCHAR(512)",
                        "morpheus_run_id": "morpheus_run_id CHAR(36)",
                        "source_memories": "source_memories JSON",
                        "provenance": "provenance VARCHAR(64)",
                        "triples_extracted_at": "triples_extracted_at DATETIME(6)",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "kg_triples",
                    {"extracted_by_run_id": "extracted_by_run_id CHAR(36)"},
                )
                # F-1/F-5: wire events vs applied rows, and the embedding
                # gap. MariaDB has its own ``open()`` (it renders the DDL
                # from the live settings), so it does not inherit
                # MysqlBackend.open's backfill — the columns have to be
                # ensured here too, or the inherited
                # ``finish_sync_log`` UPDATE fails on an upgraded
                # database.
                await _ensure_mysql_columns(
                    conn,
                    "federation_sync_log",
                    {
                        "events_received": "events_received INT NOT NULL DEFAULT 0",
                        "rows_without_embedding": "rows_without_embedding INT NOT NULL DEFAULT 0",
                        # F-2: inbound events a locally soft-deleted replica skipped.
                        "skipped_deleted": "skipped_deleted INT NOT NULL DEFAULT 0",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "memory_branches",
                    {"deleted_at": "deleted_at TIMESTAMP(6) NULL"},
                )
                await _ensure_mysql_columns(
                    conn,
                    "entities",
                    {
                        "owner_id": "owner_id VARCHAR(256) NOT NULL DEFAULT 'default'",
                        "namespace": "namespace VARCHAR(256) NOT NULL DEFAULT 'default'",
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "sessions",
                    {
                        "namespace": "namespace VARCHAR(256) NOT NULL DEFAULT 'default'",
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "session_messages",
                    {"deleted_at": "deleted_at TIMESTAMP(6) NULL"},
                )
                await _ensure_mysql_columns(
                    conn,
                    "session_memory_injections",
                    {"deleted_at": "deleted_at TIMESTAMP(6) NULL"},
                )
                # M12 items 1/2 — replica health + peer embedder fingerprint.
                await _ensure_mysql_columns(
                    conn,
                    "federation_peers",
                    {
                        "last_cursor_ts": "last_cursor_ts TIMESTAMP(6) NULL",
                        "lag_seconds": "lag_seconds DOUBLE NULL",
                        "rows_last_sync": "rows_last_sync INT NULL",
                        "consecutive_failures": "consecutive_failures INT NOT NULL DEFAULT 0",
                        "peer_embed_model": "peer_embed_model VARCHAR(256) NULL",
                        "peer_embed_dim": "peer_embed_dim INT NULL",
                        "embedding_status": "embedding_status TEXT NULL",
                    },
                )
                await conn.commit()
        except Exception:
            _LOG.exception("MariadbBackend.open failed while provisioning the required schema")
            raise


__all__ = [
    "MariadbBackend",
    "MariadbBranchRepository",
    "MariadbCompressionQueueRepository",
    "MariadbCompressionRepository",
    "MariadbConsultationAuditRepository",
    "MariadbFederationRepository",
    "MariadbKGRepository",
    "MariadbMemoryRepository",
    "MariadbStateRepository",
    "MariadbVersionRepository",
    "MariadbWebhookRepository",
    "_MysqlTransaction",
    "_parse_mariadb_dsn",
    "create_mariadb_pool",
]
