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

import re
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.core import eligibility as _eligibility
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    SOURCE_INTAKE_CAPABILITY,
    RETRIEVAL_WEIGHT_CAPABILITY,
    AUDIT_CAPABILITY,
    BranchRepository,
    ClusterCandidateRow,
    CORE_CAPABILITY,
    CompressionQueueRepository,
    CompressionRepository,
    ConsultationAuditRepository,
    ConsultationsRepository,
    CONSULTATIONS_CAPABILITY,
    ModelRegistryRepository,
    FEDERATION_CAPABILITY,
    FederationRepository,
    KG_CAPABILITY,
    KGRepository,
    KRONOS_SERIES_CAPABILITY,
    MYSQL_CAPABILITY_DETAILS,
    MemoryRepository,
    MorpheusRepository,
    NatsDispatchLogRepository,
    PINAKES_RECORDS_CAPABILITY,
    PINAKES_REVIEW_CAPABILITY,
    EXPORT_SNAPSHOT_CAPABILITY,
    SESSIONS_CAPABILITY,
    STATE_CAPABILITY,
    STATE_DETAIL_CAPABILITY,
    ReplicaConsistencyRepository,
    StateRepository,
    Transaction,
    VersionRepository,
    WebhookRepository,
)
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.identity_lock import ensure_mysql_identity_lock_schema
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
)
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.base import DeletionFenceRepository, UnsupportedReplicaConsistencyRepository
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import (
    AclRepository,
    CompiledRecordRepository,
    ExportSnapshotRepository,
    PinakesReviewRepository,
)
from mnemos.persistence.pinakes_records import CompiledRecordAdapter
from mnemos.persistence.mysql_model_registry import MariadbModelRegistryRepository
from mnemos.persistence.mysql_retention import MariadbRetentionRepository
from mnemos.persistence.mysql_sessions import MariadbSessionsRepository
from mnemos.persistence.mysql_retrieval_weight import MysqlRetrievalWeightRepository
from mnemos.persistence.mysql import (
    MysqlSourceIntakeRepository,
    _DDL_CATEGORY_DECAY,
    _DDL_CATEGORY_DECAY_SEED,
    _DDL_COMPRESSION_QUEUE,
    _DDL_CONSULTATION_MEMORY_REFS,
    _DDL_DELETION_REQUESTS,
    _DDL_EMBEDDING_STORE_CLAIM,
    _DDL_EMBEDDING_STORE_CLAIM_SEED,
    _DDL_DELETION_LOG,
    _DDL_ENTITIES,
    _DDL_FEDERATION_PEERS,
    _DDL_FEDERATION_SYNC_LOG,
    _DDL_GRAEAE_AUDIT_LOG,
    _DDL_GRAEAE_CONSULTATIONS,
    _DDL_JOURNAL,
    _DDL_KG_TRIPLES,
    _DDL_MEMORY_AUDIT_CHAIN,
    _DDL_MEMORY_AUDIT_ROOTS,
    _DDL_MODEL_REGISTRY,
    _DDL_MODEL_REGISTRY_SYNC_LOG,
    _DDL_MORPHEUS_EXTRACT_FAILURES,
    _DDL_MORPHEUS_CLAIM_GATE,
    _DDL_MORPHEUS_CLAIM_GATE_SEED,
    _DDL_MORPHEUS_RUN_LEASES,
    _DDL_SESSIONS,
    _DDL_SESSION_MESSAGES,
    _DDL_STATE,
    _DDL_USAGE_LEDGER,
    _DDL_NATS_DISPATCH_LOG,
    _DDL_PINAKES_REVIEW,
    _DDL_PINAKES_REVIEW_REJECTIONS,
    _DEFAULT_EMBEDDING_DIM,
    _MysqlTransaction,
    _boosted_rank_supersession_sort_key,
    _content_hash,
    _ensure_embedding_column_dim,
    _ensure_mysql_columns,
    _ensure_mysql_pinakes_slug_collation,
    _ensure_mysql_federation_journal,
    _recover_mysql_replica_conversion,
    _ensure_mysql_journal_tables,
    _ensure_mysql_agent_identity_schema,
    _ensure_mysql_audit_actor_schema,
    _ensure_mysql_pinakes_lock_schema,
    _ensure_mysql_source_intake_schema,
    _ensure_mysql_retrieval_weight_schema,
    _ensure_mysql_embedding_space_schema,
    _mysql_schema_lock,
    _ensure_mysql_schedule_store_schema,
    _ensure_mysql_identifier_collation,
    _ensure_mysql_key_collation,
    _ensure_mysql_version_group_schema,
    _ensure_mysql_compiled_audit_schema,
    _ensure_mysql_federation_power_managed,
    _ensure_mysql_federation_replica_health,
    _ensure_mysql_model_registry_schema,
    _DDL_MEMORY_ACL,
    _ensure_mysql_acl_schema,
    _ensure_mysql_oauth_schema,
    _ensure_mysql_webhook_schema,
    _DDL_PINAKES_RECORDS,
    _DDL_PINAKES_RECORD_CLAIMS,
    _DDL_PINAKES_RECORD_SOURCES,
    MysqlAclRepository,
    _fetch_all_dicts,
    _is_unique_violation,
    _is_vec_distance_unsupported,
    _mysql_tx,
    _fallback_rank_sort_key,
    _parse_mysql_dsn,
    _render_visibility,
    _validate_and_format_vector,
    create_mysql_pool,
    MysqlBackend,
    MysqlAgentIdentityRepository,
    MysqlAuditChainRepository,
    MysqlOAuthRepository,
    MysqlScheduleStoreRepository,
    MysqlBranchRepository,
    MysqlCompressionQueueRepository,
    MysqlCompressionRepository,
    MysqlConsultationAuditRepository,
    MysqlConsultationsRepository,
    MysqlFederationRepository,
    MysqlKGRepository,
    MysqlKronosRepository,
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

_DDL_MEMORY_EMBEDDING_MODELS = """\
CREATE TABLE IF NOT EXISTS memory_embedding_models (
    memory_id     VARCHAR(64) CHARACTER SET ascii NOT NULL,
    model         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    model_version VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    normalized    TINYINT NULL,
    vector_check  VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    recorded_at   DATETIME(6) NOT NULL DEFAULT NOW(6),
    vector_space  VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    vector_dimension INT NULL,
    attribution   VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'recorded',
    PRIMARY KEY (memory_id),
    KEY ix_memory_embedding_models_space (vector_space),
    CONSTRAINT fk_memory_embedding_models_memory FOREIGN KEY (memory_id)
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
    group_id          VARCHAR(256),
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
    INDEX idx_mv_group (group_id),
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
# 150. message_id and relevance_score mirror the MySQL column set so the
# shared injection insert in mysql_sessions.py lands on both engines;
# existing installs gain them via migrations_mariadb/0090 and the
# session_memory_injections backfill in open().
_DDL_SESSION_MEMORY_INJECTIONS = """\
CREATE TABLE IF NOT EXISTS session_memory_injections (
    id          VARCHAR(64) NOT NULL,
    session_id  VARCHAR(64) NOT NULL,
    message_id  VARCHAR(64) NULL,
    memory_id   VARCHAR(64) CHARACTER SET ascii NOT NULL,
    relevance_score DOUBLE NULL,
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


# MariaDB has no JSON column type (the name is an alias for LONGTEXT), so the
# compiled-record JSON documents ride in LONGTEXT while the MySQL mirror uses
# native JSON — the same JSON-to-LONGTEXT swap the model-registry phase-2
# DDL uses for ``curated_routing.rules``. The neutral adapter stores
# canonical JSON text and parses whatever the driver hands back, so the
# queries are identical on both engines.
_DDL_PINAKES_RECORDS_MARIADB = _DDL_PINAKES_RECORDS.replace(
    "entities        JSON         NOT NULL DEFAULT (JSON_ARRAY()),",
    "entities        LONGTEXT     NOT NULL,",
).replace(
    "permission      JSON         NULL,",
    "permission      LONGTEXT     NULL,",
)
_DDL_PINAKES_RECORD_CLAIMS_MARIADB = _DDL_PINAKES_RECORD_CLAIMS.replace(
    "source_memory_ids JSON         NOT NULL DEFAULT (JSON_ARRAY()),",
    "source_memory_ids LONGTEXT     NOT NULL,",
).replace(
    "source_hashes     JSON         NOT NULL DEFAULT (JSON_ARRAY()),",
    "source_hashes     LONGTEXT     NOT NULL,",
)
_DDL_PINAKES_RECORD_SOURCES_MARIADB = _DDL_PINAKES_RECORD_SOURCES.replace(
    "permission       JSON         NULL,",
    "permission       LONGTEXT     NULL,",
)
for _ddl_name in (
    "_DDL_PINAKES_RECORDS_MARIADB",
    "_DDL_PINAKES_RECORD_CLAIMS_MARIADB",
    "_DDL_PINAKES_RECORD_SOURCES_MARIADB",
):
    if "JSON" in globals()[_ddl_name]:  # pragma: no cover - import-time guard
        raise RuntimeError(f"MariaDB compiled-record DDL {_ddl_name} still names a JSON column")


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
    _DDL_MEMORY_EMBEDDING_MODELS,
    _DDL_DELETION_REQUESTS,
    _DDL_EMBEDDING_STORE_CLAIM,
    _DDL_EMBEDDING_STORE_CLAIM_SEED,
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
    _DDL_PINAKES_REVIEW,
    _DDL_PINAKES_REVIEW_REJECTIONS,
    _DDL_PINAKES_RECORDS_MARIADB,
    _DDL_PINAKES_RECORD_CLAIMS_MARIADB,
    _DDL_PINAKES_RECORD_SOURCES_MARIADB,
    _DDL_MODEL_REGISTRY,
    _DDL_MODEL_REGISTRY_SYNC_LOG,
    _DDL_GRAEAE_CONSULTATIONS,
    _DDL_GRAEAE_AUDIT_LOG,
    _DDL_CONSULTATION_MEMORY_REFS,
    _DDL_JOURNAL,
    _DDL_USAGE_LEDGER,
    _DDL_CATEGORY_DECAY,
    _DDL_CATEGORY_DECAY_SEED,
    _DDL_NATS_DISPATCH_LOG,
    _DDL_MORPHEUS_RUNS,
    _DDL_MORPHEUS_EXTRACT_RUN_MEMORIES,
    _DDL_MORPHEUS_EXTRACT_FAILURES,
    _DDL_MORPHEUS_RUN_LEASES,
    _DDL_MORPHEUS_CLAIM_GATE,
    _DDL_MORPHEUS_CLAIM_GATE_SEED,
    _DDL_MEMORY_AUDIT_CHAIN,
    _DDL_MEMORY_AUDIT_ROOTS,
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


class MariadbSourceIntakeRepository(MysqlSourceIntakeRepository):
    """MariaDB source-intake uses the shared MySQL wire implementation."""


class MariadbRetrievalWeightRepository(MysqlRetrievalWeightRepository):
    """MariaDB variant of the MySQL retrieval-weight repository."""


class MariadbMemoryRepository(MysqlMemoryRepository):
    """MariaDB 11.7+ memory repository with MariaDB vector SQL."""

    #: MariaDB stores vectors in the ``memory_embeddings`` join table, not
    #: inline on ``memories`` — the live-width read must point there.
    _embedding_column_target: tuple[str, str] = ("memory_embeddings", "embedding")
    _VECTOR_FROM = "memories m JOIN memory_embeddings me ON me.memory_id = m.id"
    _VECTOR_COLUMN = "me.embedding"
    _VECTOR_TEXT = "VEC_ToText(me.embedding)"
    _PENDING_FROM = "memories m LEFT JOIN memory_embeddings me ON me.memory_id = m.id"
    _PENDING_CONDITION = "me.embedding IS NULL"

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
            where.append("(m.namespace IS NULL OR m.namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            where.append("m.owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            where.append("m.namespace = CAST(%s AS BINARY)")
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
            "m.metadata, m.verbatim_content, m.archived_at, m.consolidated_into, m.consolidated_at, "
            "VEC_ToText(me.embedding) AS embedding, "
            "m.provenance AS prov_kind, m.morpheus_run_id, "
            "m.source_memories, m.federation_source "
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

    # ``update_memory`` is inherited from ``MysqlMemoryRepository``: it keeps
    # ``content_hash`` current on every content write AND projects the
    # committed revision back onto the returned row image (CROSS-T02), so
    # MariaDB needs no override here.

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
                        ON DUPLICATE KEY UPDATE embedding = VEC_FromText(%s)
                        """,
                        (memory_id, vec_literal, vec_literal),
                    )
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        if not inserted:
            return "INSERT 0 0"
        await self._snapshot_created_memory(tx, memory_id=memory_id, content=content)
        return "INSERT 0 1"

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        if not embedding:
            return
        self._require_dim(embedding, "upsert_memory_embedding")
        vec_literal = _validate_and_format_vector(embedding)
        conn = tx.conn
        async with conn.cursor() as cursor:
            # Existence-gated INSERT ... SELECT (same shape as the fenced
            # set, minus the revision predicate): the join row is only
            # written when a live memories row exists, so an upsert for an
            # absent memory is a clean no-op and can never leave a join
            # row without its memory.
            #
            # The ON DUPLICATE KEY UPDATE clause may only assign columns
            # ``memory_embeddings`` actually has (``memory_id`` +
            # ``embedding``): MySQL/MariaDB resolve the assignment field
            # list when the statement is PREPARED, so naming a column the
            # join table does not have (an earlier revision of this method
            # bumped a join-table ``updated`` that exists only on the
            # SQLite schema) fails EVERY call with ER_BAD_FIELD_ERROR
            # 1054 — not just the duplicate-key path.
            #
            # An embedding-only refresh deliberately does NOT stamp
            # ``memories.updated`` either: every other backend leaves the
            # row timestamp untouched here (Postgres/Oracle/Db2/MySQL
            # inline upserts and the SQLite upsert bump only the join
            # table's own ``updated_at``), and stamping it would make a
            # vector refresh look like a fresh content mutation to
            # updated-ordering, ETag and federation consumers. The gated
            # SELECT above is also the existence guard: when the memory
            # is absent or soft-deleted this writes nothing, and there is
            # no second statement that could no-op behind it.
            await cursor.execute(
                """
                INSERT INTO memory_embeddings(memory_id, embedding)
                SELECT m.id, VEC_FromText(%s)
                FROM memories m
                WHERE m.id = %s AND m.deleted_at IS NULL
                ON DUPLICATE KEY UPDATE embedding = VEC_FromText(%s)
                """,
                (vec_literal, memory_id, vec_literal),
            )

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13).

        MariaDB keeps vectors in the ``memory_embeddings`` join table.
        The join column is NOT NULL, so the clear removes the join row;
        the backfill detects the absence via ``LEFT JOIN memory_embeddings
        ... me.embedding IS NULL`` and re-embeds the row on its next pass.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM memory_embeddings WHERE memory_id = %s",
                (memory_id,),
            )

    async def fetch_memory_content_revision(self, tx: Transaction, memory_id: str) -> str | None:
        """Read the committed content revision (stored ``content_hash``). See the ABC."""
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT content_hash FROM memories WHERE id = %s AND deleted_at IS NULL",
                (memory_id,),
            )
            row = await cursor.fetchone()
        if not row:
            return None
        value = row.get("content_hash") if isinstance(row, dict) else row[0]
        return None if value is None else str(value)

    async def set_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        embedding: Sequence[float],
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector write (CROSS-T02). See the ABC contract.

        MariaDB stores vectors in the ``memory_embeddings`` join table
        while the committed revision (``content_hash``) lives on
        ``memories``. The fence match is read with ``SELECT ... FOR
        UPDATE`` — the exclusive row lock is held across the join-table
        write, so a concurrent content update cannot commit between the
        match check and the vector insert (no TOCTOU window).

        The write itself runs inside the locked window as an explicit
        ``DELETE`` of any existing join row followed by an unconditional
        ``INSERT`` of the new vector: once the ``FOR UPDATE`` probe has
        matched, the locked ``memories`` row cannot change revision, so the
        replace-then-insert writes the vector for exactly the revision the
        fence validated. The insert is an upsert because the server can hold
        a removed row's key as taken (see below); the ``DELETE`` and the row
        lock keep it inside the ``content_hash`` fence. ``cursor.rowcount``
        is not used for the result: MySQL/MariaDB report affected-rows 0 for
        a no-op write (the common re-apply case), which would misreport
        "already current" as "fenced out". The ``FOR UPDATE`` probe reflects
        WHERE-match semantics, not value delta, matching every other backend.
        """
        if not embedding:
            return False
        self._require_dim(embedding, "set_memory_embedding_if_revision")
        vec_literal = _validate_and_format_vector(embedding)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id FROM memories
                WHERE id = %s AND content_hash = %s AND deleted_at IS NULL
                FOR UPDATE
                """,
                (memory_id, expected_revision),
            )
            row = await cursor.fetchone()
            if not row:
                return False
            # The ``memories`` row is now exclusively locked for the rest of
            # this transaction, so no concurrent content update can commit a
            # newer ``content_hash`` between this point and the join-table
            # write -- the fence decision made above stays valid.
            #
            # Replace under the row lock taken above, so the vector is written
            # for exactly the revision the probe matched. The insert still
            # carries ``ON DUPLICATE KEY UPDATE``: once a cascading delete has
            # removed a vector row, the server can report its key as taken
            # although no row is visible, and only an upsert writes it again.
            await cursor.execute(
                "DELETE FROM memory_embeddings WHERE memory_id = %s",
                (memory_id,),
            )
            await cursor.execute(
                """
                INSERT INTO memory_embeddings(memory_id, embedding) VALUES (%s, VEC_FromText(%s))
                ON DUPLICATE KEY UPDATE embedding = VEC_FromText(%s)
                """,
                (memory_id, vec_literal, vec_literal),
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

        The join-row removal is gated by a ``SELECT ... FOR UPDATE`` probe
        of the committed revision on ``memories`` — the exclusive row
        lock is held across the delete, so an older failure cannot clear
        a newer revision's vector and a concurrent content update cannot
        commit between the match check and the delete (no TOCTOU window).

        The probe is the result signal (``True`` = fence matched,
        ``False`` = fenced out), not the ``DELETE`` rowcount: a
        matching-revision clear of an already-cleared row must still
        report ``True`` under the ABC contract, but a ``DELETE`` rowcount
        is 0 when the join row was already absent.

        The ``DELETE`` itself carries the same fence in its ``WHERE``
        clause (``memory_id`` + live row with the exact ``content_hash``)
        via an ``IN`` subquery, so the statement is atomic inside the
        locked window: if the revision still changed, the join row
        belongs to the new revision and is left untouched — the write
        path's ``INSERT ... SELECT`` fence and the clear path's ``DELETE``
        fence are symmetric. The join column is NOT NULL, so the clear
        deletes the join row; the backfill detects the absence via
        ``LEFT JOIN memory_embeddings ... me.embedding IS NULL``.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id FROM memories
                WHERE id = %s AND content_hash = %s AND deleted_at IS NULL
                FOR UPDATE
                """,
                (memory_id, expected_revision),
            )
            if not await cursor.fetchone():
                return False
            await cursor.execute(
                """
                DELETE FROM memory_embeddings
                WHERE memory_id = %s
                AND memory_id IN (
                    SELECT m.id FROM memories m
                    WHERE m.id = %s AND m.content_hash = %s AND m.deleted_at IS NULL
                )
                """,
                (memory_id, memory_id, expected_revision),
            )
            return True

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
        space_condition, space_params = await self._vector_space_condition(tx, embedding)
        if space_condition:
            where.append(space_condition.replace("?", "%s"))
            params.extend(space_params)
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
                           m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at,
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
                       m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at,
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
            raw_rows.sort(
                key=lambda row: (
                    _boosted_rank_supersession_sort_key(row, today=today, recency_weight=w),
                    _fallback_rank_sort_key(row),
                )
            )
        else:
            # Distance alone is not a total order; the row id breaks ties so
            # equal scores always keep the same order between runs.
            raw_rows.sort(key=_fallback_rank_sort_key)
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

    Queued execution (lease-based) is inherited from
    :class:`~mnemos.persistence.mysql.MysqlMorpheusRepository` unchanged:
    ``SELECT ... FOR UPDATE SKIP LOCKED`` is supported by MariaDB 10.6+
    InnoDB (the same primitive the webhook recovery claim uses), the lease
    and claim-gate tables ship in ``migrations_mariadb/0079_morpheus_run_leases.sql``
    and in the inline startup DDL (``_INIT_DDLS`` imports them from
    :mod:`mnemos.persistence.mysql` — neither table has a JSON-typed
    column), and none of the queue statements touch a JSON-typed column, so
    the LONGTEXT-vs-native-JSON difference does not apply.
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


class MariadbConsultationsRepository(MysqlConsultationsRepository):
    """MariaDB GRAEAE consultation persistence (the user-facing surface).

    MariaDB is wire-compatible with ``aiomysql`` and shares MySQL's
    ``graeae_consultations`` / ``graeae_audit_log`` /
    ``consultation_memory_refs`` DDL, including the ``ON DUPLICATE KEY
    UPDATE`` syntax the memory-ref write uses, so the MySQL implementation
    serves this backend unchanged. Kept as its own class (like the audit
    repository and every other MariaDB repository) so a future MariaDB-only
    dialect difference has a place to land and the facade wiring names the
    backend it belongs to.
    """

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

    # Peer deletion and the fence against a concurrent sync are the same
    # statements as on MySQL -- MariaDB speaks the same wire protocol and
    # the same DDL for the federation tables. They are spelled out here so
    # the MariaDB surface is explicit rather than merely inherited.
    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        return await super().lock_peer_for_sync(tx, peer_id)

    async def purge_peer_state(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        peer_name: str,
    ) -> dict[str, int]:
        return await super().purge_peer_state(tx, peer_id=peer_id, peer_name=peer_name)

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
                "SELECT m.id AS id, m.content AS content, m.metadata AS metadata, m.content_hash AS content_hash "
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
        memory_where = [_eligibility.eligible_for_federation("m", dialect="mariadb")]
        tombstone_where = [
            _eligibility.eligible_for_federation_tombstone("m", dialect='mariadb'),
            "m.consolidated_at IS NOT NULL",
        ]
        # F07: explicit withdrawal branch — rows that USED TO BE federated
        # but have left the live feed (soft-delete / archive / permission
        # narrowed offsite / moved into the secret vault namespace). The
        # NATS path already handles deletion correctly; this is the HTTP
        # counterpart so a polling replica gets an actionable tombstone
        # instead of silently losing the row on the next poll.
        withdrawal_where = [_eligibility.eligible_for_federation_withdrawal("m", dialect="mariadb")]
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


# MariaDB's inline schema declares memories.id as ``CHARACTER SET ascii``; an
# InnoDB foreign key needs the referencing column to match, so the ACL table's
# memory_id is ascii here (the MySQL variant keeps the server default).
_DDL_MEMORY_ACL_MARIADB = re.sub(r"(memory_id\s+VARCHAR\(64\))", r"\1 CHARACTER SET ascii", _DDL_MEMORY_ACL, count=1)
if "CHARACTER SET ascii" not in _DDL_MEMORY_ACL_MARIADB:  # pragma: no cover - import-time guard
    raise RuntimeError("MariaDB memory_acl DDL no longer matches the MySQL source DDL")


class MariadbBackend(MysqlBackend):
    """MariaDB 11.7+ persistence facade backed by an aiomysql connection pool."""

    lock_dialect = "mariadb"

    # MariaDB keeps embeddings in a separate memory_embeddings table, so the
    # startup dimension check has to look there rather than at memories.
    _embedding_column_target = ("memory_embeddings", "embedding")

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    supports_mysql_vector = True
    supports_mariadb_vector = True
    # Claim/send/finalize has not yet been verified against this engine.
    supports_webhooks = False
    supports_nats_dispatch_log = True  # backed by MariadbNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  MariaDB implements the queue predicate
    # against the memory_embeddings join table.
    supports_federation_local_embed = True
    inline_embedding_searchable = True
    _supports_core_persistence = True
    _supports_export_snapshot_persistence = True
    # The ACL management surface is shared with MysqlBackend
    # (migrations_mariadb/0073 is DDL-identical, and the inline
    # _DDL_MEMORY_ACL ships through the inherited open path).
    _supports_acl_persistence = True
    # The signed agent identity surface is shared the same way:
    # MysqlAgentIdentityRepository serves the 0084 tables verbatim
    # (migrations_mariadb/0084 is the MariaDB twin) and the inherited
    # ``open()`` provisions them through the inline DDL.
    _supports_agent_identities_persistence = True
    _supports_source_intake_persistence = True
    # PINAKES scheduler schedule store; MariaDB inherits the repository from
    # MysqlBackend (migrations_mariadb/0093 is DDL-identical).
    _supports_schedule_store_persistence = True

    def __init__(self, pool: Any, settings: Any, *, embedding_dim: int | None = None) -> None:
        self._pool = pool
        self._settings = settings
        self._closed = False
        # Explicit provisioned width, honored by the inherited
        # ``_resolve_embedding_dim``: a caller provisioning its own schema at
        # a non-memo width (a contract test seeding its own fixture vectors)
        # passes it here; ``None`` keeps the live settings memo.
        self._explicit_embedding_dim = embedding_dim
        self._memories_repo = MariadbMemoryRepository()
        # The repository reads the live embedding width from the SAME
        # target the startup dimension check inspects (MariaDB's join
        # table, not ``memories``).
        self._memories_repo._embedding_column_target = self._embedding_column_target
        if embedding_dim is not None:
            # An explicit provisioned width has to reach the repository's
            # expected-dim check too, or a width-8 fixture backend would
            # reject its own seeded vectors against the memo width.
            self._memories_repo._expected_embedding_dim = int(embedding_dim)
        else:
            try:
                self._memories_repo._expected_embedding_dim = int(
                    getattr(settings.database, "embedding_dim", _DEFAULT_EMBEDDING_DIM)
                )
            except (AttributeError, TypeError, ValueError):
                self._memories_repo._expected_embedding_dim = _DEFAULT_EMBEDDING_DIM
        self._kg_triples_repo = MariadbKGRepository()
        self._memory_versions_repo = MariadbVersionRepository()
        self._memory_branches_repo = MariadbBranchRepository()
        self._memories_repo._supersession_versions = self._memory_versions_repo
        self._memories_repo._supersession_branches = self._memory_branches_repo
        self._compression_repo = MariadbCompressionRepository()
        self._compression_queue_repo = MariadbCompressionQueueRepository()
        self._morpheus_repo = MariadbMorpheusRepository()
        self._webhooks_repo = MariadbWebhookRepository()
        self._nats_dispatch_log_repo = MariadbNatsDispatchLogRepository()
        self._consultations_audit_repo = MariadbConsultationAuditRepository()
        self._consultations_repo = MariadbConsultationsRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories_repo)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._pinakes_records = CompiledRecordAdapter()
        self._memories_repo._source_records = self._pinakes_records
        self._export_snapshots = ExportSnapshotAdapter()
        self._model_registry_repo = MariadbModelRegistryRepository()
        self._replica_consistency_repo = UnsupportedReplicaConsistencyRepository()
        self._sessions_repo = MariadbSessionsRepository()
        self._federation_repo = MariadbFederationRepository(self)
        self._state_kv_repo = MariadbStateRepository()
        self._oauth_repo = MysqlOAuthRepository()
        self._schedule_store = MysqlScheduleStoreRepository(self._pool)
        self._audit_chain_repo = MysqlAuditChainRepository()
        self._pinakes_records._audit_chain = self._audit_chain_repo
        self._admin_lifecycle._source_records = self._pinakes_records
        # KRONOS recall series shares the MySQL statement shape (aiomysql
        # placeholders, information_schema guard) — inherit the repository.
        self._kronos_repo = MysqlKronosRepository()
        # The ACL management surface is shared with MysqlBackend
        # (migrations_mariadb/0073 is DDL-identical, and the inline
        # _DDL_MEMORY_ACL ships through _ensure_mysql_acl_schema below).
        self._acl_repo = MysqlAclRepository()
        self._retention = MariadbRetentionRepository(self)
        # The agent identity repository is the MySQL family's: MariaDB
        # speaks the MySQL wire protocol and the statements are identical.
        self._agent_identities = MysqlAgentIdentityRepository(self._pool)
        self._source_intake = MariadbSourceIntakeRepository(self._pool)
        _rw_settings = getattr(self._settings, "retrieval_weight", None)
        _rw_default = getattr(_rw_settings, "default_weight", None)
        self._retrieval_weights = MariadbRetrievalWeightRepository(
            self._pool,
            default_weight="1.0000" if _rw_default is None else str(_rw_default),
        )

    @property
    def capabilities(self) -> set[str]:
        # AUDIT: the chain tables and MysqlAuditChainRepository are shared
        # with MysqlBackend (migrations_mariadb/0075 is DDL-identical).
        # ``pinakes_review`` is served by the neutral adapter on this engine
        # and its tables ship in 0076_pinakes_review_lifecycle.sql, so the
        # facade must advertise it or ``require_pinakes_review`` answers 503
        # on a backend that can in fact serve the capability.
        # ``acl`` is shared the same way: ``MysqlAclRepository`` runs on the
        # inline ``memory_acl`` schema (migrations_mariadb/0073 is
        # DDL-identical) and the inherited ``open()`` provisions
        # ``user_groups.is_admin``.
        # ``pinakes_records`` is served by the neutral
        # ``CompiledRecordAdapter`` on the 0082 tables, so it is advertised
        # here like ``pinakes_review`` is.
        return {
            CORE_CAPABILITY,
            STATE_CAPABILITY,
            FEDERATION_CAPABILITY,
            CONSULTATIONS_CAPABILITY,
            AUDIT_CAPABILITY,
            PINAKES_REVIEW_CAPABILITY,
            PINAKES_RECORDS_CAPABILITY,
            EXPORT_SNAPSHOT_CAPABILITY,
            SESSIONS_CAPABILITY,
            "oauth",
            ACL_CAPABILITY,
            AGENT_IDENTITY_CAPABILITY,
            SOURCE_INTAKE_CAPABILITY,
            RETRIEVAL_WEIGHT_CAPABILITY,
        }

    @property
    def capability_details(self) -> set[str]:
        return {*MYSQL_CAPABILITY_DETAILS, KG_CAPABILITY, STATE_DETAIL_CAPABILITY, "oauth", KRONOS_SERIES_CAPABILITY}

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
    def pinakes_records(self) -> CompiledRecordRepository:
        """PINAKES compiled-record storage contract (header, claims, provenance).

        Served by the neutral ``CompiledRecordAdapter`` on the MariaDB 0082
        tables (LONGTEXT in place of MySQL's native JSON); MariaDB shares
        the MySQL ``INSERT IGNORE`` conflict-safe rendering.
        """
        return self._pinakes_records

    @property
    def export_snapshots(self) -> ExportSnapshotRepository:
        """Resumable MPF v0.3 export snapshots (CROSS-T29)."""
        return self._export_snapshots

    @property
    def consultations_audit(self) -> ConsultationAuditRepository:
        return self._consultations_audit_repo

    @property
    def consultations(self) -> ConsultationsRepository:
        return self._consultations_repo

    @property
    def model_registry(self) -> ModelRegistryRepository:
        # Model-registry contract (phase 2): the MySQL implementation is
        # inherited (the SQL is identical on both engines); the MariaDB
        # subclass only reports its own backend name.
        return self._model_registry_repo

    @property
    def federation(self) -> FederationRepository:
        return self._federation_repo

    @property
    def state_kv(self) -> StateRepository:
        return self._state_kv_repo

    @property
    def replica_consistency(self) -> ReplicaConsistencyRepository:
        return self._replica_consistency_repo

    @property
    def acl(self) -> AclRepository:
        """Per-principal memory ACL grant/revoke/list (``memory_acl``).

        Shared with ``MysqlBackend``: ``MysqlAclRepository`` runs on the
        inline ``memory_acl`` schema (migrations_mariadb/0073 is
        DDL-identical), provisioned by ``_ensure_mysql_acl_schema`` in
        ``open()`` below.
        """
        return self._acl_repo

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
            async with self._pool.acquire() as conn, _mysql_schema_lock(conn):
                # PINAKES source trust: the review adapter's column list names
                # ``source_metadata``; a node provisioned before the column
                # existed fails every review read until it is added. MariaDB
                # has no ADD COLUMN IF NOT EXISTS, so this probe-and-ALTER is
                # the path that guarantees it on every open (fresh installs
                # get it from _DDL_PINAKES_REVIEW, upgraded ones from 0080).
                # It runs before the init DDL: ``CREATE TABLE IF NOT EXISTS``
                # cannot add a column to a table that already exists.
                await _ensure_mysql_columns(
                    conn,
                    "pinakes_review",
                    {"source_metadata": "source_metadata LONGTEXT COLLATE utf8mb4_unicode_ci NULL"},
                )
                async with conn.cursor() as cursor:
                    await cursor.execute("SET time_zone = '+00:00'")
                    await cursor.execute("SELECT 1")
                    embedding_dim = self._resolve_embedding_dim()
                    for ddl in _init_ddls(embedding_dim):
                        await cursor.execute(ddl)
                await _ensure_mysql_pinakes_slug_collation(conn)
                await _ensure_embedding_column_dim(
                    conn,
                    table=self._embedding_column_target[0],
                    column=self._embedding_column_target[1],
                    embedding_dim=embedding_dim,
                    label=".".join(self._embedding_column_target),
                    engine="mariadb",
                )
                await _ensure_mysql_oauth_schema(conn)
                await _ensure_mysql_acl_schema(conn, _DDL_MEMORY_ACL_MARIADB)
                await _ensure_mysql_webhook_schema(conn)
                await _ensure_mysql_model_registry_schema(conn, mariadb=True)
                await _ensure_mysql_journal_tables(conn)
                await _ensure_mysql_federation_replica_health(conn)
                await _ensure_mysql_federation_power_managed(conn)
                await _ensure_mysql_agent_identity_schema(conn)
                await _ensure_mysql_source_intake_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_retrieval_weight_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_schedule_store_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_embedding_space_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_compiled_audit_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_audit_actor_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_version_group_schema(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_pinakes_lock_schema(conn)
                await ensure_mysql_identity_lock_schema(conn)
                await _ensure_mysql_columns(
                    conn,
                    "memories",
                    {
                        "federation_remote_updated": "federation_remote_updated DATETIME(6)",
                        "consolidated_at": "consolidated_at DATETIME(6)",
                        "federation_last_pushed_at": "federation_last_pushed_at DATETIME(6)",
                        "federation_push_peer": "federation_push_peer VARCHAR(512) COLLATE utf8mb4_unicode_ci",
                        "morpheus_run_id": "morpheus_run_id CHAR(36) COLLATE utf8mb4_unicode_ci",
                        "source_memories": "source_memories LONGTEXT COLLATE utf8mb4_unicode_ci",
                        "provenance": "provenance VARCHAR(64) COLLATE utf8mb4_unicode_ci",
                        "triples_extracted_at": "triples_extracted_at DATETIME(6)",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "kg_triples",
                    {"extracted_by_run_id": "extracted_by_run_id CHAR(36) COLLATE utf8mb4_unicode_ci"},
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
                        "owner_id": "owner_id VARCHAR(256) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'default'",
                        "namespace": "namespace VARCHAR(256) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'default'",
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "sessions",
                    {
                        "namespace": "namespace VARCHAR(256) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'default'",
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                        # Mirror MySQL's replay-safe session counter backfill
                        # so an upgraded MariaDB table has the columns used by
                        # session creation, context history, and metrics.
                        "model": "model VARCHAR(200) COLLATE utf8mb4_unicode_ci",
                        "last_activity": "last_activity TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        "message_count": "message_count INT NOT NULL DEFAULT 0",
                        "total_tokens": "total_tokens INT NOT NULL DEFAULT 0",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "session_messages",
                    {
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                        # Mirror MySQL's replay-safe message metadata backfill;
                        # shared session SQL reads timestamp, model, tokens_used,
                        # and memories_injected on both MySQL-family engines.
                        "timestamp": "timestamp TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        "model": "model VARCHAR(200) COLLATE utf8mb4_unicode_ci NULL",
                        "tokens_used": "tokens_used INT NULL",
                        "memories_injected": "memories_injected INT NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "session_memory_injections",
                    {
                        "deleted_at": "deleted_at TIMESTAMP(6) NULL",
                        # Mirror the MySQL column set so the shared injection
                        # insert (mysql_sessions.py) lands on upgraded MariaDB
                        # installs too; migrations_mariadb/0090 is the
                        # ordered-runner twin of this backfill.
                        "message_id": "message_id VARCHAR(64) COLLATE utf8mb4_unicode_ci NULL",
                        "relevance_score": "relevance_score DOUBLE NULL",
                    },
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
                        "peer_embed_model": "peer_embed_model VARCHAR(256) COLLATE utf8mb4_unicode_ci NULL",
                        "peer_embed_dim": "peer_embed_dim INT NULL",
                        "embedding_status": "embedding_status TEXT COLLATE utf8mb4_unicode_ci NULL",
                        # Sleeping-peer state (docs/federation-sleeping-peers.md):
                        # the per-peer flag plus the reachability sample the
                        # bounded-backoff gate reads.
                        "power_managed": "power_managed TINYINT(1) NOT NULL DEFAULT 0",
                        "last_unreachable_at": "last_unreachable_at TIMESTAMP(6) NULL",
                        "last_unreachable_reason": "last_unreachable_reason TEXT COLLATE utf8mb4_unicode_ci NULL",
                    },
                )
                # Last, so columns added above are covered too.
                await _recover_mysql_replica_conversion(conn, self._settings)
                await _ensure_mysql_identifier_collation(conn, directory_name="migrations_mariadb")
                await _ensure_mysql_key_collation(conn)
                await _ensure_mysql_federation_journal(conn, separate_embeddings=True)
                from mnemos.persistence.mcp_audit import ensure_mysql_mcp_audit_schema

                await ensure_mysql_mcp_audit_schema(conn, "migrations_mariadb")
            from mnemos.persistence.version_snapshot import backfill_initial_versions

            await backfill_initial_versions(self)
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
