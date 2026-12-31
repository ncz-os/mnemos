"""MySQL 9.0+ persistence backend for MNEMOS.

Uses ``aiomysql`` (asyncio wrapper around PyMySQL) with a native async
connection pool.  MySQL 9.0+ is required for the native ``VECTOR``
column type and ``VECTOR_DISTANCE`` / ``TO_VECTOR`` functions
used by semantic search.

Positioning — this is MNEMOS's **Enterprise / cloud** MySQL-family vector
backend. The ``VECTOR_DISTANCE`` function this backend depends on is available
on **MySQL Enterprise / HeatWave** (and managed services built on them — AWS
RDS/Aurora MySQL, HeatWave) but is NOT present in MySQL Community Edition
(verified absent through 9.3). Self-hosted / open-source operators who want
free native vector search should use the ``mariadb`` backend (MariaDB Community
ships it) — see ``mnemos.persistence.mariadb``.

Key SQL-level differences from Postgres/Oracle:

- Positional ``%s`` placeholders (aiomysql / PyMySQL convention).
- ``TO_VECTOR(%s)`` to bind an embedding string; ``VECTOR_DISTANCE``
  for ANN distance (MySQL 9.0 nomenclature).
- ``DATETIME(6)`` with ``SET time_zone = '+00:00'`` for UTC timestamps.
- ``INSERT … ON DUPLICATE KEY UPDATE id = id`` to preserve
  ``ON CONFLICT DO NOTHING`` semantics for duplicate-key writes.
- ``COALESCE`` (no NVL / NVL2), ``LIMIT n`` (no FETCH FIRST).
- ``MATCH (col) AGAINST (%s IN BOOLEAN MODE)`` for full-text search.
- No advisory locks — ``supports_advisory_locks = False``.
- No LISTEN/NOTIFY — ``supports_listen_notify = False``.
- No pgvector — ``supports_pgvector = False``.

This backend implements the core memory / FTS / vector-search and state
key-value surfaces.
KG triples, compression, versioning, and federation surfaces raise
``NotImplementedError`` (same posture as the initial Oracle port) and will be
filled in across subsequent slices following M4 review. Webhooks are explicitly
declared unsupported and gated before callers can reach the outbox methods.

Configuration example::

    [database]
    backend = "mysql"
    dsn     = "mysql://mnemos:secret@db-primary:3306/mnemos"
    # pool_min_size / pool_max_size from [server] or env vars as usual.

References:
- aiomysql: https://aiomysql.readthedocs.io/
- MySQL 9.0 VECTOR: https://dev.mysql.com/doc/refman/9.0/en/vector-functions.html
- VECTOR_DISTANCE: https://dev.mysql.com/doc/refman/9.0/en/vector-functions.html
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import uuid
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, AsyncIterator, Optional
from urllib.parse import unquote, urlparse

from mnemos.core.eligibility import ordinary_history_sql, unmarked_vault_sql
from mnemos.core.embedding_identity import float32_text
from mnemos.persistence.branch_log import LOG_COLUMNS, branch_commit_ids, commits_in_walk_order
from mnemos.persistence.embedding_models import EmbeddingModelMixin
from mnemos.persistence.memory_references import (
    VAULT_DELETION_SOURCE,
    prepare_direct_removal,
    release_attached_graph_rows,
    rollback_source,
    vault_designated_run_ids,
)
from mnemos.persistence.portability_state import MemoryLineagePortabilityMixin
from mnemos.persistence.deletion_log import naive_utc_timestamp, record_direct_deletion
from mnemos.persistence.identity_lock import ensure_mysql_identity_lock_schema, lock_memory_identities
from mnemos.core.auth_context import UserContext
from mnemos.core import eligibility as _eligibility
from mnemos.core.config import embedding_dim_env, runtime_env_float, runtime_env_int, runtime_env_value_stripped
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_recall_text
from mnemos.core.visibility import ACL_READ_BIT, acl_principals
from mnemos.persistence.portability_state import BranchPortabilityMixin
from mnemos.persistence.savepoint_state import clear_savepoint_fatal
from mnemos.persistence.pinakes_source_impact import track_source_mutation
from mnemos.persistence.supersession import SupersessionMixin
from mnemos.persistence.version_snapshot import VersionSnapshotMixin
from mnemos.persistence.agent_identity_sql import (
    IDENTITY_COLUMNS,
    IDENTITY_TABLE,
    NONCE_TABLE,
    AgentIdentityRepository,
    AgentIdentitySqlRepository,
)
from mnemos.persistence.source_intake_sql import (
    SOURCE_COLUMNS,
    SourceIntakeSqlRepository,
)
from mnemos.persistence.schedule_store import (
    SCHEDULE_AUDIT_TABLE,
    SCHEDULE_CLAIMS_TABLE,
    SCHEDULE_HISTORY_TABLE,
    SCHEDULE_TOKENS_TABLE,
    ScheduleStoreError,
    ScheduleStoreRepository,
    SqlScheduleStoreRepository,
)
from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    SOURCE_INTAKE_CAPABILITY,
    RETRIEVAL_WEIGHT_CAPABILITY,
    RetrievalWeightRepository,
    SourceIntakeRepository,
    AclRepository,
    AgentIdentityConflict,
    AUDIT_KEY_WIDTH,
    AuditChainRepository,
    audit_key_bytes,
    BranchRepository,
    ClusterCandidateRow,
    CompressionStatsRow,
    CompressionQueueRepository,
    CompressionRepository,
    CORE_CAPABILITY,
    FEDERATION_CAPABILITY,
    MYSQL_CAPABILITY_DETAILS,
    ConsultationAuditRepository,
    ConsultationsRepository,
    CONSULTATIONS_CAPABILITY,
    ModelRegistryRepository,
    FederationRepository,
    KG_CAPABILITY,
    IsolationLevel,
    KGRepository,
    KRONOS_SERIES_CAPABILITY,
    MemoryRepository,
    memory_id_audit_key,
    MorpheusConsolidationMemory,
    MorpheusConsolidationResult,
    MorpheusExtractBatch,
    MorpheusExtractCandidate,
    MorpheusExtractFailure,
    MorpheusRepository,
    MorpheusSynthesisCluster,
    MorpheusSynthesisMember,
    NatsDispatchLogRepository,
    PINAKES_RECORDS_CAPABILITY,
    PINAKES_REVIEW_CAPABILITY,
    EXPORT_SNAPSHOT_CAPABILITY,
    SESSIONS_CAPABILITY,
    OAuthRepository,
    AUDIT_CAPABILITY,
    STATE_CAPABILITY,
    STATE_DETAIL_CAPABILITY,
    SessionsRepository,
    ReplicaConsistencyRepository,
    UnsupportedReplicaConsistencyRepository,
    StateRepository,
    Transaction,
    SourceIntakeError,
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
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
)
from mnemos.persistence.base import ExportSnapshotRepository
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    OutstandingRun,
    parse_durable_queue_flag,
    parsed_run_config,
)
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import CompiledRecordRepository, PinakesReviewRepository
from mnemos.persistence.pinakes_records import CompiledRecordAdapter
from mnemos.persistence.kronos_repository import (
    KronosRepository,
    RecallSeries,
    DEFAULT_RECALL_SERIES_LIMIT,
    require_recall_series_window,
    require_recall_series_limit,
    source_from_event_rows,
    observations_from_rows,
)
from mnemos.persistence.base import DeletionFenceRepository
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.sqlite import assemble_consultation_full
from mnemos.core import webhook_constants
from mnemos.persistence.hot_search import HotSearchMixin
from mnemos.persistence.mcp_oauth import MCPOAuthRepositoryMixin, oauth_utc
from mnemos.persistence.mysql_model_registry import MysqlModelRegistryRepository
from mnemos.persistence.mysql_oauth import MysqlBrowserOAuthMixin
from mnemos.persistence.mysql_retention import MysqlRetentionRepository
from mnemos.persistence.mysql_sessions import MysqlSessionsRepository
from mnemos.persistence.mysql_retrieval_weight import MysqlRetrievalWeightRepository
from mnemos.persistence.schema import (
    EmbeddingDimMismatch,
    embedding_dim_mismatch_error,
    resolve_embedding_dim,
    split_postgres_statements,
    warn_embedding_dimension_mismatch,
)
from mnemos.persistence.types import Row, metadata_json_path, normalize_metadata_eq
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

_LOG = logging.getLogger(__name__)

_DEFAULT_EMBEDDING_DIM = embedding_dim_env()
_DEFAULT_MYSQL_POOL_MIN = 2
_DEFAULT_MYSQL_POOL_MAX = 10
_DEFAULT_MYSQL_ACQUIRE_TIMEOUT = 60.0

# MySQL 9.0 native vector column declaration. The width is NOT baked in at
# import time: the DDL templates carry a ``{embedding_dim}`` placeholder that
# ``_init_ddls(embedding_dim)`` fills from the active settings (config.toml
# included) at open() time, so the column is sized by the same value the
# runtime guard enforces. Sizing it from the environment here made a TOML-only
# embedding dim invisible to the DDL.
_VECTOR_COLUMN_TEMPLATE = "VECTOR({embedding_dim})"

# Threshold above which the Python-side cosine fallback is considered
# "operating at scale". When the eligible corpus exceeds this count, we
# emit a loud warning identifying the slow fallback path so operators
# see clearly that they're running without native VECTOR_DISTANCE
# support and can migrate to a backend that ships it (MariaDB Community
# ships ``VEC_DISTANCE`` natively; MySQL Enterprise / HeatWave /
# managed services built on them also ship it; Community Edition does
# not). The threshold is a soft signal — results are still correct, just
# slow — because the alternative (silently truncating or hard-rejecting
# search on a memory store that may have nothing better available)
# would be worse than the slow-but-correct result the operator currently
# has. Tunable via ``MNEMOS_MYSQL_PY_COSINE_MAX_ROWS``.
_DEFAULT_MYSQL_PY_COSINE_MAX_ROWS = 10_000


# ── helpers ───────────────────────────────────────────────────────────────────


def _env_int(name: str, default: int) -> int:
    """Read a pool knob through the shared typed runtime reader.

    M7: the Oracle and MySQL modules each carried their own copy of this
    parser (and ``mnemos.core.config`` carried a third). Delegate, keep the
    local warning so the operator still sees which knob fell back.
    """
    raw = runtime_env_value_stripped(name)
    value = runtime_env_int(name, default)
    if raw and value == default:
        _LOG.warning("Ignoring unparsable %s=%r; using default %d", name, raw, default)
    return value


def _env_float(name: str, default: float) -> float:
    """Read a pool knob through the shared typed runtime reader (see ``_env_int``)."""
    raw = runtime_env_value_stripped(name)
    value = runtime_env_float(name, default)
    if raw and value == default:
        _LOG.warning("Ignoring unparsable %s=%r; using default %.1f", name, raw, default)
    return value


# Threshold (max eligible rows) at which the Python-side cosine
# fallback begins logging a loud warning identifying the slow path.
# 0 disables both the COUNT probe and the warning entirely (the
# per-request probe would still be cheap but it adds a round trip
# even for small corpora, which is what "invisible for normal-sized
# deployments" in the task spec is trying to avoid).
_MYSQL_PY_COSINE_MAX_ROWS_ENV = "MNEMOS_MYSQL_PY_COSINE_MAX_ROWS"


def _mysql_py_cosine_max_rows() -> int:
    """Return the configured per-corpus size threshold (rows)."""
    return _env_int(_MYSQL_PY_COSINE_MAX_ROWS_ENV, _DEFAULT_MYSQL_PY_COSINE_MAX_ROWS)


# Per-process flag: the warning is informational, not actionable per
# request. A busy server with a 100k-row corpus shouldn't spam the log
# once per query — once is enough, then quiet until restart.
_PY_COSINE_SCALE_WARNED = False


def _warn_python_cosine_scale_once(*, eligible_count: int, threshold: int) -> None:
    """Emit a single warning identifying the slow Python-cosine path.

    Idempotent across calls in the same process. Includes the observed
    eligible-corpus size and the configured threshold so operators can
    see exactly how far above the line they are. Mentions the canonical
    remediation paths: MariaDB (Community, ships ``VEC_DISTANCE``
    natively), MySQL Enterprise / HeatWave, or hosted MySQL-family
    services built on them. Community Edition has no native vector
    distance function as of 9.3.
    """
    global _PY_COSINE_SCALE_WARNED
    if _PY_COSINE_SCALE_WARNED:
        return
    _PY_COSINE_SCALE_WARNED = True
    _LOG.warning(
        "[MYSQL][PY-COSINE] eligible corpus=%d rows exceeds the slow-path "
        "threshold=%d. This MySQL backend is using the Python-side cosine "
        "fallback (Community Edition lacks VEC_DISTANCE_COSINE as of 9.3). "
        "Results are still correct, but each search materializes the full "
        "eligible corpus and ranks it in Python, which is slow at scale and "
        "will block other concurrent requests on the same worker. To "
        "restore native vector-distance performance, switch to the "
        "``mariadb`` backend (Community ships VEC_DISTANCE), MySQL "
        "Enterprise / HeatWave, or a managed MySQL-family service that "
        "ships the function. Tune the threshold via %s (0 disables the "
        "probe + warning).",
        eligible_count,
        threshold,
        _MYSQL_PY_COSINE_MAX_ROWS_ENV,
    )


#: GROUP_CONCAT result cap, in bytes. MySQL's default is 1024 and truncates
#: silently once a duplicate group's id list passes it; 4 MB is far beyond any
#: realistic group and still bounded per statement.
_GROUP_CONCAT_MAX_LEN = 4 * 1024 * 1024


def _content_hash(content: Any) -> str:
    normalized = ("" if content is None else str(content)).replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _json_array_text(value: Sequence[Any] | None) -> str | None:
    if value is None:
        return None
    return json.dumps(list(value))


def _json_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    try:
        parsed = json.loads(str(value))
    except (TypeError, ValueError):
        return []
    return parsed if isinstance(parsed, list) else []


def _json_list_text(value: Any) -> str:
    return json.dumps(_json_list(value))


def _mysql_json_object(value: Any) -> dict[str, Any] | None:
    """Decode a JSON column value into a dict, or ``None`` when absent.

    MySQL-family JSON columns arrive as ``dict`` (native JSON),
    ``str``/``bytes`` (LONGTEXT on MariaDB), or ``None``. The consolidation
    audit path needs the post-change metadata as a plain dict; a malformed
    value is treated as absent rather than raised, matching the defensive
    ``json.loads`` guards elsewhere in this module.
    """
    if value is None:
        return None
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _json_text(value: Any, default: Any = None) -> str:
    if value is None:
        value = default
    if isinstance(value, str):
        stripped = value.strip()
        if stripped and stripped[0] in "[{":
            try:
                return json.dumps(json.loads(stripped))
            except json.JSONDecodeError:
                pass
        return value
    return json.dumps(value if value is not None else default)


def _validate_and_format_vector(embedding: Sequence[float]) -> str:
    """Validate and format an embedding into a MySQL TO_VECTOR-compatible string.

    MySQL 9.0 ``TO_VECTOR`` accepts JSON arrays: ``'[0.1,0.2,...]'``.
    """
    if not embedding:
        raise ValueError("embedding must not be empty")
    values = list(embedding)
    formatted: list[str] = []
    for idx, value in enumerate(values):
        try:
            num = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"embedding[{idx}] is not float-convertible: {value!r}") from exc
        if not math.isfinite(num):
            raise ValueError(f"embedding[{idx}] is non-finite ({num!r}); NaN and Inf are rejected.")
        formatted.append(float32_text(num))
    return "[" + ",".join(formatted) + "]"


def _rank_score_value(row: Row) -> float:
    rank = row.get("rank_score") if isinstance(row, dict) else None
    try:
        score = float(rank)
    except (TypeError, ValueError):
        return math.inf
    return score if math.isfinite(score) else math.inf


def _rank_score_sort_key(row: Row) -> float:
    """Distance-only sort key; non-finite or missing scores sort last."""
    return _rank_score_value(row)


def _fallback_rank_sort_key(row: Row) -> tuple[float, str]:
    """Total order for the Python cosine fallback's top-K.

    Distance alone is not a total order: two rows can carry the same
    distance (identical or mirrored vectors, a repeated content), and a
    ranking that stops there leaves their relative order to whichever
    page and insertion order the scan happened to produce. The row id
    breaks the tie, so equal scores always order the same way and the
    exact-match row cannot be displaced by a row it ties with.
    """
    memory_id = row.get("id") if isinstance(row, dict) else None
    return _rank_score_value(row), "" if memory_id is None else str(memory_id)


def _recency_date(row: Row) -> date:
    def _coerce_date(value: Any) -> date | None:
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        if isinstance(value, str):
            try:
                return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
            except ValueError:
                return None
        return None

    if not isinstance(row, dict):
        return date.min
    return (
        _coerce_date(row.get("last_recalled_at"))
        or _coerce_date(row.get("updated"))
        or _coerce_date(row.get("created"))
        or date.min
    )


def _boosted_rank_score_sort_key(row: Row, *, today: date, recency_weight: float) -> float:
    rank = _rank_score_sort_key(row)
    if not math.isfinite(rank):
        return math.inf
    age_days = max(0, (today - _recency_date(row)).days)
    return rank - recency_weight * (1.0 / (1.0 + age_days))


def _boosted_rank_supersession_sort_key(row: Row, *, today: date, recency_weight: float) -> tuple[bool, float]:
    superseded = isinstance(row, dict) and bool(row.get("superseded_by") or row.get("consolidated_into"))
    return superseded, _boosted_rank_score_sort_key(row, today=today, recency_weight=recency_weight)


def _is_vec_distance_unsupported(exc: BaseException) -> bool:
    """True when exc indicates MySQL lacks built-in vector distance functions.

    Error 1305 ("FUNCTION ... does not exist") is raised for any missing
    function name, so the message must name one of the vector-distance
    function family the semantic-search SQL references. ``VECTOR_DISTANCE``
    is MySQL 9.x nomenclature (the name this repository's SQL emits);
    ``VEC_DISTANCE`` / ``VEC_COSINE`` / ``VEC_L2`` are the MariaDB-family
    names the sibling repositories reference. Checking only the MariaDB
    names made the 1305 for ``VECTOR_DISTANCE`` — which MySQL Community
    Edition 9.1 raises, it ships the VECTOR type but no distance
    function — fall through as a hard error instead of degrading to the
    Python-side cosine fallback.
    """
    msg = str(exc)
    return "1305" in msg and (
        "VECTOR_DISTANCE" in msg or "VEC_DISTANCE" in msg or "VEC_COSINE" in msg or "VEC_L2" in msg
    )


#: Per-process memo of the missing vector-distance capability. MySQL
#: Community Edition ships the VECTOR type but NO distance function, so
#: the first semantic search on such a server pays one failing native
#: round trip to learn the function is absent; from then on the
#: repository routes straight to the Python-side cosine fallback
#: without re-probing. It is only set on a confirmed 1305 — never on a
#: timeout, a dead pool or any other transient failure, which must keep
#: surfacing.
#:
#: Why a plain boolean needs no lock. This module is driven by asyncio
#: only (the driver surface here is aiomysql); no thread ever calls
#: ``semantic_search`` or writes this flag, so there is no cross-thread
#: visibility problem to solve. Within one event loop the read and the
#: write are each a single bytecode with no ``await`` between them, so
#: no other task can observe a half-applied value. The only interleaving
#: window is "probe in flight, capability not yet recorded", which lets a
#: concurrent task pay one redundant 1305 — bounded (one per task
#: arriving during an in-flight probe), never a wrong result, and closed
#: by the memo for every later search. Measured: guarding this read with
#: ``asyncio.Lock`` costs ~691ns per semantic search (vs ~32ns for the
#: bare read) and did not reduce the probe count in a 5-task overlap test
#: — the loop already schedules the recording task to completion before
#: the next one reads. A thread lock was also rejected: it would block an
#: event-loop thread, and holding an ``asyncio.Lock`` across the fallback
#: deadlocks, because the fallback issues its own cursor queries on the
#: same connection while the first task still holds the guard.
_VEC_DISTANCE_UNAVAILABLE = False


def _reset_vec_distance_capability_memo() -> None:
    """Clear the missing-vector-distance memo (test seam)."""
    global _VEC_DISTANCE_UNAVAILABLE
    _VEC_DISTANCE_UNAVAILABLE = False


def _mysql_errno(exc: BaseException) -> Optional[int]:
    """The MySQL error number carried by ``exc``, or None.

    aiomysql raises ``OperationalError(1060, "...")`` (or ``ProgrammingError``),
    so the code is ``exc.args[0]``. Indexing that directly assumed at least one
    arg: an argument-less exception raised ``IndexError`` *inside* the
    handler, masking the original failure and turning a "skip this one
    ALTER" path into a startup crash. Every errno comparison must go through
    here.
    """
    args = getattr(exc, "args", ())
    if not args:
        # Argument-less: nothing to read a code from. Never index blindly —
        # that raised IndexError *inside* the handler and masked the failure.
        return None
    first = args[0]
    if isinstance(first, bool):
        return None
    if isinstance(first, int):
        return first
    errno = getattr(first, "errno", None)
    return errno if isinstance(errno, int) else None


from mnemos.persistence.duplicate_errors import (  # noqa: E402
    is_mysql_unique_violation as _is_unique_violation,
)


def _parse_mysql_dsn(dsn: str) -> dict[str, Any]:
    """Parse ``mysql://user:pass@host:port/db`` into aiomysql kwargs."""
    if "://" not in dsn:
        raise ValueError(f"Invalid MySQL DSN (must start with mysql://): {dsn!r}")
    parsed = urlparse(dsn)
    kwargs: dict[str, Any] = {
        "host": parsed.hostname or "localhost",
        "port": parsed.port or 3306,
        "db": (parsed.path or "/mnemos").lstrip("/") or "mnemos",
        "charset": "utf8mb4",
        "autocommit": False,
    }
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    return kwargs


def _ensure_aiomysql_bytes_escape() -> None:
    """Restore a callable bytes escape on the aiomysql connection module.

    aiomysql's ``Connection.escape`` resolves the name
    ``escape_bytes_prefixed`` in its own module globals at call time.
    PyMySQL >= 1.2 turned that name into a plain string
    (``"DO NOT IMPORT THIS!!!"``) instead of a function, so every
    ``bytes`` bind — the audit chain's 16-byte keys, 32-byte hashes and
    64-byte signatures — raises ``TypeError: 'str' object is not
    callable`` deep inside aiomysql instead of reaching the server.

    The fix installs the PyMySQL encoder for ``bytes`` (``escape_bytes``,
    which renders ``_binary X'<hex>'``) under the name aiomysql looks
    for. It is idempotent and never downgrades an existing callable, so
    a future aiomysql/pymysql pairing that ships a real function is left
    untouched. It runs at module import time so ANY aiomysql connection —
    including one opened directly with ``aiomysql.connect`` before a pool
    factory is ever called — sees the callable escape; :func:`
    create_mysql_pool` calls it again as a belt-and-braces re-check.
    """
    try:
        import aiomysql.connection as _aiomysql_connection
    except ImportError:  # pragma: no cover - the driver is an extra
        return
    try:
        from pymysql import converters as _converters
    except ImportError:  # pragma: no cover - aiomysql requires pymysql
        return
    existing = getattr(_aiomysql_connection, "escape_bytes_prefixed", None)
    if callable(existing):
        return
    encoder = getattr(_converters, "escape_bytes", None)
    if callable(encoder):
        _aiomysql_connection.escape_bytes_prefixed = encoder


#: Install the bytes escape before any caller can open an aiomysql
#: connection (see :func:`_ensure_aiomysql_bytes_escape`).
_ensure_aiomysql_bytes_escape()


#: Strict identifier check for table aliases interpolated into rendered
#: SQL fragments (``table_alias``). Only bare SQL identifiers are allowed;
#: anything with spaces, quotes, or special characters is rejected with a
#: ``ValueError`` rather than being spliced into a query string.
_TABLE_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validated_table_prefix(table_alias: str) -> str:
    """Return ``"{alias}."`` for a validated SQL identifier alias, else ``""``.

    Raises ``ValueError`` if ``table_alias`` is not a bare SQL identifier
    matching ``^[A-Za-z_][A-Za-z0-9_]*$`` — i.e. it must start with a
    letter or underscore. Digit-leading names (e.g. ``123bad``) are
    rejected: in MySQL / Postgres they are only legal as *quoted*
    identifiers, and Oracle's ``IS_IDENTIFIER`` treats them as reserved
    words. Quoting is not part of this fragment's contract, so the
    strict bare form is required.

    This is the single choke-point for every SQL fragment built with an
    optional table alias in this module; the builders (``_version_visibility_clause``
    and friends) call it once and interpolate the result.
    """
    if not table_alias:
        return ""
    if not _TABLE_ALIAS_RE.match(table_alias):
        raise ValueError(
            f"Invalid table alias {table_alias!r}: must match ^[A-Za-z_][A-Za-z0-9_]*$ (bare SQL identifier only)"
        )
    return f"{table_alias}."


def _version_visibility_clause(
    user_id: str | None,
    group_ids: Sequence[str],
    *,
    table_alias: str = "",
    namespace: str | None = None,
    exclude_namespaces: Sequence[str] = (),
) -> tuple[str, list[Any]]:
    """Per-snapshot tenancy predicate for ``memory_versions`` rows (MySQL).

    Mirrors ``mnemos.core.visibility.version_visibility_predicate``
    (Postgres ``$N`` form), the SQLite ``_version_visibility_clause``,
    and the Oracle ``_version_visibility_clause`` in ``%s`` positional
    form: tenancy is evaluated against THE SNAPSHOT's own
    ``owner_id`` / ``namespace`` / ``permission_mode`` / ``group_id``
    columns, with the ACL escape hatch joined on the parent
    ``memory_id`` where the schema provisions ``memory_acl`` (migration
    0073 for MySQL / MariaDB — see the ``acl_clause`` render below).
    Deliberately NOT the generic
    ``_render_visibility`` live-memory predicate: ``memory_versions``
    has no ``federation_source`` column (a federation term would 500),
    and the ACL join must use ``memory_id`` (not the snapshot row id)
    where the table exists.

    ``table_alias`` is validated by ``_validated_table_prefix``; only
    bare SQL identifiers are accepted, so the rendered fragment is safe
    to splice into a query (no interpolation of untrusted input).

    When ``table_alias`` is empty (the default), ``p`` falls back to
    ``"memory_versions."`` — the canonical table name every call site
    uses unaliased. This is required, not stylistic: an empty prefix
    would render the ACL EXISTS correlation as
    ``WHERE macl.memory_id = memory_id``, and inside the subquery the
    unqualified ``memory_id`` resolves to ``macl.memory_id`` itself —
    a tautology that bypasses per-snapshot tenancy. The Oracle builder
    applies the same ``"memory_versions."`` fallback; the Db2 builder
    writes the qualified form literally (it takes no alias parameter).
    """
    p = _validated_table_prefix(table_alias) if table_alias else "memory_versions."
    params: list[Any] = [user_id]
    group_list = list(group_ids or [])
    # Binary comparisons preserve trailing spaces even on PAD SPACE collations.
    if group_list:
        group_clause = f"{p}group_id IN ({', '.join(['CAST(%s AS BINARY)'] * len(group_list))})"
        params += group_list
    else:
        group_clause = "0=1"
    # ACL escape hatch: MySQL / MariaDB now provision ``memory_acl``
    # (migration 0073, mirroring 0043 on the other four backends), so
    # version-history reads honour per-principal grants exactly like
    # SQLite / Oracle / Db2 / Postgres — the disjunct joins on the
    # parent ``memory_id`` (not the snapshot row id) with the qualified
    # ``macl.`` correlation. Unconditional for non-root callers (the
    # route never invokes this builder for root), matching the other
    # backends; deployments that have not run migration 0073 fail closed
    # with a table-missing error, the standard migration gap.
    # MIGRATION ORDERING: ``0073_memory_acl.sql`` must be applied BEFORE
    # upgrading the application code — every non-root version read now
    # embeds this EXISTS term, so an un-migrated deployment errors
    # (fail-closed) rather than silently returning pre-0073 results.
    # The live-memory ``_render_visibility`` renders the same grant term on
    # ``memories.id``.
    principals = acl_principals(user_id or "", group_ids)
    if principals:
        acl_placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(principals))
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = {p}memory_id "
            f"AND macl.principal IN ({acl_placeholders}) "
            f"AND (macl.perm & {ACL_READ_BIT}) > 0)"
        )
        params += principals
    else:
        acl_clause = ""
    # ``permission_mode`` comparisons are wrapped in
    # ``COALESCE(permission_mode, 0)`` to match the Db2 / Oracle builders
    # and the live-memory ``_render_visibility`` renderer: a snapshot with
    # NULL ``permission_mode`` must evaluate the world/group bits as 0 so
    # it is reachable through the owner / ACL disjuncts, never through a
    # NULL arithmetic comparison that would silently hide it. The digits
    # are taken with ``MOD`` / ``FLOOR``, as ``_render_visibility`` does: a
    # bare ``%`` is a format marker to the driver once parameters are bound,
    # and ``/`` is decimal division on this engine.
    clause = (
        "("
        f"{p}owner_id = CAST(%s AS BINARY)"
        f" OR MOD(COALESCE({p}permission_mode, 0), 10) >= 4"
        f" OR (MOD(FLOOR(COALESCE({p}permission_mode, 0) / 10), 10) >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause})"
    )
    # The caller filter's namespace pin is applied alongside this
    # fragment (see ``list_memory_versions`` / ``get_memory_version``):
    # a NULL namespace in the filter never reaches the SQL layer —
    # non-root callers with an unresolved namespace fail closed before
    # execution, so the bind here is always a concrete value and
    # ``namespace = %s`` never degenerates to a NULL comparison.
    clause = f"{clause} AND {unmarked_vault_sql(p + 'metadata', dialect='mysql')} AND {p}namespace = CAST(%s AS BINARY)"
    params.append(namespace)
    excl = tuple(dict.fromkeys((*exclude_namespaces, VAULT_NAMESPACE)))
    placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(excl))
    clause = f"{clause} AND ({p}namespace IS NULL OR {p}namespace NOT IN ({placeholders}))"
    params += list(excl)
    return clause, params


def _version_root_exclusion(
    visibility: VisibilityFilter,
) -> tuple[str, list[Any]]:
    """Root-bypass vault subtraction for version-history reads (MySQL).

    Root skips the tenancy predicate but still honours
    ``exclude_namespaces`` and an explicit ``namespace`` pin: version
    history never unlocks a vault snapshot through root. Mirrors the
    SQLite / Oracle / Db2 root handling. Returns ``("", [])`` when
    neither applies.

    Unlike the Oracle/Db2 helper this returns a fragment that starts with
    ``" AND "`` and is spliced straight after the base WHERE; that shape
    is dialect-local (``%s`` positional binds go last in the tuple built
    at each call site), so it is uniform only within the MySQL family —
    MariaDB inherits it unchanged.
    """
    clause = ""
    params: list[Any] = []
    if visibility.namespace is not None:
        clause = " AND namespace = CAST(%s AS BINARY)"
        params.append(visibility.namespace)
    excl = tuple(visibility.exclude_namespaces or ())
    # A namespace pin narrows the read independently of the exclusions.
    # A row must satisfy both when they are present. Explicit vault reads
    # clear the vault exclusion before reaching this predicate.
    if excl:
        placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(excl))
        clause += f" AND (namespace IS NULL OR namespace NOT IN ({placeholders}))"
        params += list(excl)
        if VAULT_NAMESPACE in excl:
            clause += f" AND {unmarked_vault_sql('metadata', dialect='mysql')}"
    return clause, params


def _version_user_clause(user: Any, *, table_alias: str = "") -> tuple[str, list[Any]]:
    """`` AND …`` fragment scoping one ``memory_versions`` read to ``user``.

    Empty for root, which reads every undeleted snapshot. Everyone else is
    limited to the snapshots their own tenancy admits, never the vault, and a
    caller without a namespace reads nothing. The REST version repository
    applies the same predicate from its ``VisibilityFilter``.
    """
    from mnemos.core.security import is_root

    if is_root(user):
        return "", []
    namespace = getattr(user, "namespace", None)
    if namespace is None:
        return " AND 0=1", []
    visibility = VisibilityFilter.for_read(user, namespace=namespace)
    clause, params = _version_visibility_clause(
        visibility.user_id,
        visibility.group_ids,
        table_alias=table_alias,
        namespace=namespace,
        exclude_namespaces=visibility.exclude_namespaces,
    )
    return f" AND {clause}", params


def _render_visibility(
    visibility: VisibilityFilter,
    *,
    table_alias: str = "",
) -> tuple[str, list[Any]]:
    """Render a VisibilityFilter into a MySQL WHERE fragment and positional params."""
    p = f"{table_alias}." if table_alias else ""

    def _with_exclusions(clause: str, params: list[Any]) -> tuple[str, list[Any]]:
        excl = tuple(visibility.exclude_namespaces or ())
        if not excl:
            return clause, params
        placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(excl))
        excl_clause = f"({p}namespace IS NULL OR {p}namespace NOT IN ({placeholders}))"
        if VAULT_NAMESPACE in excl:
            # The vault is the namespace or the marker; both are left out together.
            excl_clause = f"({excl_clause} AND {unmarked_vault_sql(p + 'metadata', dialect='mysql')})"
        clause = f"({clause}) AND {excl_clause}" if clause else excl_clause
        return clause, params + list(excl)

    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return _with_exclusions("", [])
        return _with_exclusions(f"{p}namespace = CAST(%s AS BINARY)", [visibility.namespace])

    if visibility.namespace is None:
        return "1=0", []

    if visibility.scope == VisibilityScope.OWN_ONLY:
        return _with_exclusions(
            f"{p}owner_id = CAST(%s AS BINARY) AND {p}namespace = CAST(%s AS BINARY)",
            [visibility.user_id, visibility.namespace],
        )

    group_ids = list(visibility.group_ids)
    params: list[Any] = [visibility.user_id]
    if group_ids:
        placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(group_ids))
        group_clause = f"{p}group_id IN ({placeholders})"
        params += group_ids
    else:
        group_clause = "0=1"

    principals = acl_principals(visibility.user_id or "", group_ids)
    if principals:
        acl_placeholders = ", ".join(["CAST(%s AS BINARY)"] * len(principals))
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = {p}id "
            f"AND macl.principal IN ({acl_placeholders}) "
            f"AND (macl.perm & {ACL_READ_BIT}) > 0)"
        )
        params += principals
    else:
        acl_clause = ""

    return _with_exclusions(
        "("
        f"{p}owner_id = CAST(%s AS BINARY)"
        f" OR {p}federation_source IS NOT NULL"
        f" OR (MOD({p}permission_mode, 10) >= 4)"
        f" OR (MOD(FLOOR(COALESCE({p}permission_mode, 0) / 10), 10) >= 4"
        f" AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause}"
        f") AND {p}namespace = CAST(%s AS BINARY)",
        params + [visibility.namespace],
    )


async def _fetch_all_dicts(cursor: Any) -> list[Row]:
    """Fetch all rows as a list of column-name-keyed dicts."""
    rows = await cursor.fetchall()
    if not rows:
        return []
    cols = [col[0].lower() for col in cursor.description]
    return [dict(zip(cols, row)) for row in rows]


async def _fetchone_dict(cursor: Any) -> Row | None:
    row = await cursor.fetchone()
    if row is None:
        return None
    cols = [col[0].lower() for col in cursor.description]
    return dict(zip(cols, row))


async def _ensure_mysql_columns(conn: Any, table: str, definitions: dict[str, str]) -> None:
    async with conn.cursor() as cursor:
        await cursor.execute(
            """
            SELECT COLUMN_NAME
              FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE()
               AND TABLE_NAME = %s
            """,
            (table,),
        )
        existing = {str(row[0]).lower() for row in await cursor.fetchall()}
        if not existing:
            # Table absent (fresh install): the init DDL that follows creates
            # it with every column, so there is nothing to backfill and an
            # ALTER would fail with error 1146.
            return
        for column, definition in definitions.items():
            if column.lower() not in existing:
                await cursor.execute(f"ALTER TABLE {table} ADD COLUMN {definition}")


async def _embedding_column_definition(conn: Any, table: str, column: str) -> str | None:
    """Return the live VECTOR(n) type of ``table.column`` (None when absent)."""
    async with conn.cursor() as cursor:
        await cursor.execute(
            """
            SELECT COLUMN_TYPE
              FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE()
               AND TABLE_NAME = %s
               AND COLUMN_NAME = %s
            """,
            (table, column),
        )
        row = await cursor.fetchone()
    if not row:
        return None
    return str(row[0])


async def _column_has_vectors(conn: Any, table: str, column: str) -> bool:
    async with conn.cursor() as cursor:
        await cursor.execute(f"SELECT 1 FROM {table} WHERE {column} IS NOT NULL LIMIT 1")
        return await cursor.fetchone() is not None


async def _retype_embedding_column(conn: Any, table: str, column: str, embedding_dim: int) -> None:
    """Retype an EMPTY VECTOR column to the configured width.

    Only ever called after ``_column_has_vectors`` said the column holds no
    vectors: resizing a populated VECTOR column would silently invalidate every
    stored embedding, which is the operator's decision, not startup's.
    """
    definition = _VECTOR_COLUMN_TEMPLATE.format(embedding_dim=int(embedding_dim))
    async with conn.cursor() as cursor:
        # MODIFY replaces the whole column definition, so keep NOT NULL when the
        # column has it: MariaDB refuses a VECTOR index over a nullable column
        # (error 1252).
        await cursor.execute(
            "SELECT IS_NULLABLE FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = %s",
            (table, column),
        )
        row = await cursor.fetchone()
        if row is not None and str(row[0]).upper() == "NO":
            definition += " NOT NULL"
        await cursor.execute(f"ALTER TABLE {table} MODIFY COLUMN {column} {definition}")


async def _ensure_embedding_column_dim(
    conn: Any,
    *,
    table: str,
    column: str,
    embedding_dim: int,
    label: str,
    engine: str = "mysql",
) -> None:
    """M8 startup check: the live VECTOR column must match the configured width.

    An empty column is retyped in place (the same posture Postgres takes in
    ``_ensure_postgres_embedding_shape``); a populated one raises so startup
    fails loudly instead of running searches and writes against a column that
    cannot hold the configured embedder's output.

    The raised exception is the shared :class:`EmbeddingDimMismatch` (a
    ``RuntimeError`` subclass) carrying ``configured_dim``, ``column_dim``,
    ``engine`` and ``code='embedding_dim_mismatch'`` — the same structured
    contract every engine uses. ``engine`` lets MariaDB name itself while
    MySQL keeps the default. The message never carries a DSN, password or
    host.
    """
    current = await _embedding_column_definition(conn, table, column)
    if current is None:
        # Fresh install (DDL just ran) or an unsupported server: nothing to check.
        return
    if not warn_embedding_dimension_mismatch(embedding_dim, current, label):
        return
    if not await _column_has_vectors(conn, table, column):
        await _retype_embedding_column(conn, table, column, embedding_dim)
        _LOG.warning("%s was empty and has been retyped to VECTOR(%d)", label, int(embedding_dim))
        return
    error = embedding_dim_mismatch_error(embedding_dim, current, engine=engine, label=label)
    if error is not None:
        raise error
    # Unreachable: if warn_embedding_dimension_mismatch returned True, then
    # _column_embed_dim returned non-None, so embedding_dim_mismatch_error
    # will also return non-None. The fallback is removed to satisfy the
    # requirement that ALL engines raise EmbeddingDimMismatch, never a plain
    # RuntimeError.
    raise EmbeddingDimMismatch(  # pragma: no cover - defensive, should never reach
        f"{label} is {current} but MNEMOS_EMBEDDING_DIM={int(embedding_dim)}; refusing to "
        "resize a populated column. Re-embed or clear embeddings before changing dims.",
        configured_dim=int(embedding_dim),
        column_dim=0,  # Will never be used; this line is unreachable.
        engine=engine,
    )


def _split_mysql_statements(sql: str) -> list[str]:
    """Statement splitter that understands MySQL/MariaDB trigger bodies.

    The shared ``split_postgres_statements`` helper in ``mnemos.persistence.schema``
    only handles plpgsql ``$$ ... $$`` dollar-tag blocks; it does not understand
    MySQL ``CREATE TRIGGER ... BEGIN ... END`` bodies, which contain their own
    internal ``;`` separators.  Without BEGIN/END tracking, the splitter chops a
    multi-statement trigger body in half and the engine rejects the partial
    DDL with a syntax error.

    This splitter is the same as ``_split_semicolon_statements`` plus one rule:
    when a top-level statement opens a ``BEGIN ... END`` block, keep consuming
    characters until the matching ``END`` closes the body at depth 0 before
    yielding the buffer as one statement.  BEGIN keywords inside string
    literals, line/block comments, or already-open nested BEGIN blocks do not
    affect the open/close counter.  Composite END tokens (``END IF``, ``END
    LOOP``, ``END CASE``, ``END WHILE``, ``END REPEAT``) never close a body.
    CASE expressions and statements have their own depth so their bare END
    cannot prematurely terminate a surrounding trigger body.
    """
    statements: list[str] = []
    buffer: list[str] = []
    in_line_comment = False
    in_block_comment = False
    in_single = False
    in_double = False
    begin_depth = 0
    case_depth = 0
    i = 0
    length = len(sql)
    composite_enders = ("IF", "LOOP", "CASE", "WHILE", "REPEAT")

    def _is_word_char(ch: str) -> bool:
        return ch.isalnum() or ch == "_"

    def _match_word(idx: int, word: str) -> bool:
        end = idx + len(word)
        if end > length:
            return False
        if sql[idx:end].upper() != word:
            return False
        prev = sql[idx - 1] if idx > 0 else ""
        nxt_char = sql[end] if end < length else ""
        return not _is_word_char(prev) and not _is_word_char(nxt_char)

    while i < length:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < length else ""

        if in_line_comment:
            buffer.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue
        if in_block_comment:
            buffer.append(ch)
            if ch == "*" and nxt == "/":
                buffer.append(nxt)
                in_block_comment = False
                i += 2
                continue
            i += 1
            continue
        if in_single:
            buffer.append(ch)
            if ch == "'" and nxt == "'":
                buffer.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_single = False
            i += 1
            continue
        if in_double:
            buffer.append(ch)
            if ch == '"':
                in_double = False
            i += 1
            continue

        if ch == "-" and nxt == "-":
            buffer.extend((ch, nxt))
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            buffer.extend((ch, nxt))
            in_block_comment = True
            i += 2
            continue
        if ch == "'":
            buffer.append(ch)
            in_single = True
            i += 1
            continue
        if ch == '"':
            buffer.append(ch)
            in_double = True
            i += 1
            continue

        # Inside an open BEGIN block: track depth, ignore outer semicolons.
        if begin_depth > 0:
            if _match_word(i, "CASE"):
                case_depth += 1
                buffer.append(sql[i : i + 4])
                i += 4
                continue
            if _match_word(i, "BEGIN"):
                begin_depth += 1
                buffer.append("BEGIN")
                i += 5
                continue
            if _match_word(i, "END"):
                # Composite END trailers (``END IF``, ``END LOOP``, ...) do
                # NOT close the body. Only a bare ``END`` decrements depth.
                tail_idx = i + 3
                while tail_idx < length and sql[tail_idx] in " \t\r\n":
                    tail_idx += 1
                is_composite = False
                for kw in composite_enders:
                    if _match_word(tail_idx, kw):
                        # Copy the full ``END <kw>`` token verbatim and step past.
                        if kw == "CASE":
                            case_depth -= 1
                        kw_end = tail_idx + len(kw)
                        buffer.append(sql[i:kw_end])
                        i = kw_end
                        is_composite = True
                        break
                if is_composite:
                    continue
                if case_depth:
                    case_depth -= 1
                    buffer.append(sql[i : i + 3])
                    i += 3
                    continue
                begin_depth -= 1
                buffer.append("END")
                i += 3
                if begin_depth == 0:
                    # Consume trailing whitespace + the statement terminator.
                    while i < length and sql[i] in " \t\r\n":
                        buffer.append(sql[i])
                        i += 1
                    if i < length and sql[i] == ";":
                        buffer.append(";")
                        i += 1
                    statement = "".join(buffer).strip()
                    if statement and _has_executable_mysql_sql(statement):
                        statements.append(statement)
                    buffer = []
                continue
            buffer.append(ch)
            i += 1
            continue

        # Top-level: detect BEGIN (opens body) vs ; (ends statement).
        if _match_word(i, "BEGIN"):
            begin_depth = 1
            buffer.append("BEGIN")
            i += 5
            continue

        if ch == ";":
            statement = "".join(buffer).strip()
            if statement and _has_executable_mysql_sql(statement):
                statements.append(statement)
            buffer = []
            i += 1
            continue

        buffer.append(ch)
        i += 1

    tail = "".join(buffer).strip()
    if tail and _has_executable_mysql_sql(tail):
        statements.append(tail)
    return statements


def _has_executable_mysql_sql(statement: str) -> bool:
    for line in statement.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("--"):
            return True
    return False


def _comments_prepended_to_sql(statement: str) -> str:
    """Return the leading ``--`` comment block, or "" when none prefixes SQL.

    Some migration files open with a header comment and then a blank line
    before the first statement. The splitter keeps that pair together (only a
    ``;`` ends a statement), so the resulting item is ``-- header\\n\\nALTER
    ...;`` — a single string aiomysql refuses, because it rejects
    multi-statement text. That made the FIRST statement of every such file a
    silent no-op.

    Only a pure comment block followed by SQL counts; anything else (a
    statement that merely *contains* comments) returns "" and is left alone,
    which keeps trigger bodies and their internal comments byte-identical.
    """
    lines = statement.splitlines()
    first_sql = None
    for index, line in enumerate(lines):
        stripped = line.strip()
        if stripped and not stripped.startswith("--"):
            first_sql = index
            break
    if not first_sql:
        return ""
    return "\n".join(lines[:first_sql])


def _strip_leading_comments(statement: str) -> str:
    """``_comments_prepended_to_sql``'s complement: the statement minus them."""
    comments = _comments_prepended_to_sql(statement)
    if not comments:
        return statement
    return statement[len(comments) :].lstrip("\n")


# ── DDL ───────────────────────────────────────────────────────────────────────

_DDL_MEMORIES = """\
CREATE TABLE IF NOT EXISTS memories (
    id                VARCHAR(64)   NOT NULL,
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
    federation_last_pushed_at DATETIME(6),
    federation_push_peer VARCHAR(512),
    morpheus_run_id  CHAR(36),
    source_memories  JSON,
    provenance       VARCHAR(64),
    triples_extracted_at DATETIME(6),
    recall_count      INT           NOT NULL DEFAULT 0,
    last_recalled_at  DATETIME(6),
    archived_at       DATETIME(6),
    deleted_at        DATETIME(6),
    created           DATETIME(6)   NOT NULL DEFAULT NOW(6),
    updated           DATETIME(6)   NOT NULL DEFAULT NOW(6),
    embedding         {vector_column},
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
    memory_id VARCHAR(64) NOT NULL,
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
    memory_id     VARCHAR(64) NOT NULL,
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

# The vector space the recorded vectors of the store belong to: one row,
# claim_id = 1, read under a row lock by every writer of a vector.
_DDL_EMBEDDING_STORE_CLAIM = """\
CREATE TABLE IF NOT EXISTS embedding_store_claim (
    claim_id     INT NOT NULL,
    vector_space VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    claimed_at   DATETIME(6) NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (claim_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_EMBEDDING_STORE_CLAIM_SEED = """\
INSERT IGNORE INTO embedding_store_claim (claim_id) VALUES (1)
"""

_DDL_DELETION_REQUESTS = """\
CREATE TABLE IF NOT EXISTS deletion_requests (
    id VARCHAR(64) NOT NULL DEFAULT (UUID()),
    target_user_id VARCHAR(256) NOT NULL,
    target_namespace VARCHAR(256),
    requested_by VARCHAR(256) NOT NULL,
    requested_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    confirmed_at DATETIME(6),
    status VARCHAR(32) NOT NULL DEFAULT 'requested',
    notes TEXT,
    soft_deleted_at DATETIME(6),
    restore_by DATETIME(6),
    hard_deleted_at DATETIME(6),
    restored_at DATETIME(6),
    PRIMARY KEY (id),
    INDEX idx_deletion_requests_claim (status, confirmed_at, requested_at),
    INDEX idx_deletion_requests_target (target_user_id, target_namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_ARCHIVE = """\
CREATE TABLE IF NOT EXISTS memory_archive (
    id VARCHAR(64) NOT NULL,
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

_DDL_DELETION_LOG = """\
CREATE TABLE IF NOT EXISTS deletion_log (
    id VARCHAR(64) NOT NULL, memory_id VARCHAR(64) NOT NULL, content_hash VARCHAR(64) NOT NULL,
    owner_id VARCHAR(256), namespace VARCHAR(256), requested_by VARCHAR(256) NOT NULL,
    requested_at DATETIME(6) NOT NULL, executed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    request_kind VARCHAR(32) NOT NULL, reason TEXT, source JSON, PRIMARY KEY (id),
    INDEX idx_deletion_log_memory (memory_id), INDEX idx_deletion_log_owner_ns (owner_id, namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_FEDERATION_PEERS = """\
CREATE TABLE IF NOT EXISTS federation_peers (
    id                   VARCHAR(64)  NOT NULL,
    name                 VARCHAR(256),
    base_url             TEXT,
    auth_token           TEXT,
    api_key              TEXT,
    namespace_filter     JSON,
    category_filter      JSON,
    enabled              BOOLEAN      NOT NULL DEFAULT TRUE,
    sync_interval_secs   INT          NOT NULL DEFAULT 300,
    last_sync_at         TIMESTAMP(6) NULL,
    last_sync_cursor     TEXT,
    cursor_updated       TEXT,
    last_error           TEXT,
    last_error_at        TIMESTAMP(6) NULL,
    total_pulled         INT          NOT NULL DEFAULT 0,
    compat_mode          VARCHAR(32)  NOT NULL DEFAULT 'strict',
    peer_mnemos_version  VARCHAR(128),
    last_schema_check_at TIMESTAMP(6) NULL,
    copy_embeddings      BOOLEAN      NOT NULL DEFAULT FALSE,
    last_cursor_ts       TIMESTAMP(6) NULL,
    lag_seconds          DOUBLE       NULL,
    rows_last_sync       INT          NULL,
    consecutive_failures INT          NOT NULL DEFAULT 0,
    peer_embed_model     VARCHAR(256) NULL,
    peer_embed_dim       INT          NULL,
    embedding_status     TEXT         NULL,
    -- Sleeping-peer state (docs/federation-sleeping-peers.md): the operator's
    -- per-peer flag, and the reachability sample the bounded-backoff gate
    -- reads. Kept apart from last_error/last_error_at, which name the last
    -- recorded FAULT — an unreachable peer is not a fault.
    power_managed        TINYINT(1)   NOT NULL DEFAULT 0,
    last_unreachable_at  TIMESTAMP(6) NULL,
    last_unreachable_reason TEXT      NULL,
    created              TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated              TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    UNIQUE KEY uq_federation_peers_name (name),
    INDEX idx_federation_peers_enabled (enabled, last_sync_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_FEDERATION_SYNC_LOG = """\
CREATE TABLE IF NOT EXISTS federation_sync_log (
    id                VARCHAR(64)  NOT NULL,
    peer_id           VARCHAR(64)  NOT NULL,
    direction         VARCHAR(16)  NOT NULL DEFAULT 'pull',
    status            VARCHAR(32)  NOT NULL DEFAULT 'started',
    started_at        TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    finished_at       TIMESTAMP(6) NULL,
    memories_pulled   INT          NOT NULL DEFAULT 0,
    memories_new      INT          NOT NULL DEFAULT 0,
    memories_updated  INT          NOT NULL DEFAULT 0,
    records_seen      INT          NOT NULL DEFAULT 0,
    records_written   INT          NOT NULL DEFAULT 0,
    events_received      INT       NOT NULL DEFAULT 0,
    rows_without_embedding INT      NOT NULL DEFAULT 0,
    skipped_deleted      INT       NOT NULL DEFAULT 0,
    error             TEXT,
    cursor_before     TEXT,
    cursor_after      TEXT,
    PRIMARY KEY (id),
    INDEX idx_federation_sync_log_peer_started (peer_id, started_at),
    CONSTRAINT fk_federation_sync_log_peer
        FOREIGN KEY (peer_id) REFERENCES federation_peers(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_KG_TRIPLES = """\
CREATE TABLE IF NOT EXISTS kg_triples (
    id           VARCHAR(64)  NOT NULL,
    subject      VARCHAR(512) NOT NULL,
    predicate    VARCHAR(256) NOT NULL,
    object       VARCHAR(512) NOT NULL,
    subject_type VARCHAR(128),
    object_type  VARCHAR(128),
    valid_from   DATETIME(6),
    valid_until  DATETIME(6),
    memory_id    VARCHAR(64),
    confidence   FLOAT,
    created      DATETIME(6)  NOT NULL DEFAULT NOW(6),
    owner_id     VARCHAR(256) NOT NULL,
    namespace    VARCHAR(256),
    extracted_by_run_id CHAR(36),
    deleted_at   DATETIME(6),
    PRIMARY KEY (id),
    INDEX idx_kg_memory  (memory_id),
    INDEX idx_kg_owner   (owner_id, namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_COMPRESSION_QUEUE = """\
CREATE TABLE IF NOT EXISTS memory_compression_queue (
    id              VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    memory_id       VARCHAR(64)  NOT NULL,
    owner_id        VARCHAR(256) NOT NULL,
    reason          VARCHAR(256) NOT NULL,
    status          VARCHAR(32)  NOT NULL DEFAULT 'pending',
    priority        INT          NOT NULL DEFAULT 0,
    scoring_profile VARCHAR(256) NOT NULL,
    attempts        INT          NOT NULL DEFAULT 0,
    enqueued_at     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    started_at      TIMESTAMP(6),
    finished_at     TIMESTAMP(6),
    error           TEXT,
    PRIMARY KEY (id),
    INDEX idx_compression_queue_status   (status),
    INDEX idx_compression_queue_priority (priority)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_COMPRESSION_CANDIDATES = """\
CREATE TABLE IF NOT EXISTS memory_compression_candidates (
    id                  VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    memory_id           VARCHAR(64)  NOT NULL,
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
    memory_id            VARCHAR(64)  NOT NULL,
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

_DDL_STATE = """\
CREATE TABLE IF NOT EXISTS state (
    owner_id   VARCHAR(100) NOT NULL DEFAULT 'default',
    namespace  VARCHAR(100) NOT NULL DEFAULT 'default',
    `key`      VARCHAR(500) NOT NULL,
    value      LONGTEXT,
    updated    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    version    BIGINT       NOT NULL DEFAULT 1,
    deleted_at TIMESTAMP(6) NULL,
    UNIQUE KEY uq_state_owner_namespace_key (owner_id, namespace, `key`),
    INDEX idx_state_owner (owner_id),
    INDEX idx_state_namespace (namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# PINAKES review lifecycle: one row per (namespace, slug) with the content
# hash fence, confidence score and review state. Shared by the MySQL and
# MariaDB backends and mirrored by each engine's 0075 numbered migration, so
# a fresh install and an upgraded one end with the same shape. The CHECK
# constraints and the index are declared inline because the startup DDL runs
# as one batch and MySQL 8 has no IF NOT EXISTS on a standalone CREATE INDEX.
_DDL_PINAKES_REVIEW = """\
CREATE TABLE IF NOT EXISTS pinakes_review (
    namespace    VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    state        VARCHAR(16)  NOT NULL DEFAULT 'draft',
    content_hash VARCHAR(64)  NULL,
    confidence   DOUBLE       NOT NULL DEFAULT 0.5,
    revision     BIGINT       NOT NULL DEFAULT 1,
    reviewer     VARCHAR(255) NULL,
    source_metadata JSON      NULL,
    invalidated_at DATETIME(6) NULL,
    updated_at   DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (namespace, slug),
    INDEX idx_pinakes_review_state (namespace, state),
    CONSTRAINT ck_pinakes_review_state
        CHECK (state IN ('draft', 'verified', 'published')),
    CONSTRAINT ck_pinakes_review_confidence
        CHECK (confidence >= 0 AND confidence <= 1)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_PINAKES_REVIEW_REJECTIONS = """\
CREATE TABLE IF NOT EXISTS pinakes_review_rejections (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    namespace   VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug        VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    revision    BIGINT       NOT NULL,
    reason      VARCHAR(64)  NOT NULL,
    detail      TEXT         NULL,
    rejected_by VARCHAR(255) NULL,
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    INDEX idx_pinakes_review_rejections_slug (namespace, slug, revision)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_PINAKES_REVIEW_REJECTIONS = """\
CREATE TABLE IF NOT EXISTS pinakes_review_rejections (
    id          BIGINT       NOT NULL AUTO_INCREMENT,
    namespace   VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug        VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    revision    BIGINT       NOT NULL,
    reason      VARCHAR(64)  NOT NULL,
    detail      TEXT         NULL,
    rejected_by VARCHAR(255) NULL,
    created_at  DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    INDEX idx_pinakes_review_rejections_slug (namespace, slug, revision)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# PINAKES compiled-record tables (V8-P02a): header, claims, and provenance +
# reverse index, served by the neutral ``CompiledRecordAdapter``. Mirrors
# ``migrations_mysql/0082_pinakes_compiled_records.sql`` so a fresh install
# (this DDL) and an upgraded one (the numbered migration) converge. JSON
# documents ride in MySQL's native JSON columns; datetimes are DATETIME(6)
# with the session pinned to UTC at open() time.
_DDL_PINAKES_RECORDS = """\
CREATE TABLE IF NOT EXISTS pinakes_records (
    namespace       VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug            VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    subject         VARCHAR(512) NULL,
    gist            TEXT         NULL,
    body            MEDIUMTEXT   NULL,
    entities        JSON         NOT NULL DEFAULT (JSON_ARRAY()),
    valid_from      DATETIME(6)  NULL,
    valid_until     DATETIME(6)  NULL,
    confidence      DOUBLE       NOT NULL DEFAULT 0.5,
    state           VARCHAR(16)  NOT NULL DEFAULT 'compiled',
    stale_at        DATETIME(6)  NULL,
    revision        BIGINT       NOT NULL DEFAULT 1,
    content_hash    VARCHAR(64)  NULL,
    permission      JSON         NULL,
    compiler_version VARCHAR(64) NULL,
    compiled_at     DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (namespace, slug),
    INDEX idx_pinakes_records_state (namespace, state),
    INDEX idx_pinakes_records_stale (namespace, stale_at),
    CONSTRAINT ck_pinakes_records_state
        CHECK (state IN ('candidate', 'compiled', 'verified', 'published', 'stale', 'quarantined')),
    CONSTRAINT ck_pinakes_records_confidence
        CHECK (confidence >= 0 AND confidence <= 1)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_PINAKES_RECORD_CLAIMS = """\
CREATE TABLE IF NOT EXISTS pinakes_record_claims (
    namespace         VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug              VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    claim_index       INT          NOT NULL,
    claim_text        MEDIUMTEXT   NOT NULL,
    source_memory_ids JSON         NOT NULL DEFAULT (JSON_ARRAY()),
    quote             MEDIUMTEXT   NULL,
    source_span       TEXT         NULL,
    quote_hash        VARCHAR(64)  NULL,
    source_hashes     JSON         NOT NULL DEFAULT (JSON_ARRAY()),
    PRIMARY KEY (namespace, slug, claim_index),
    INDEX idx_pinakes_record_claims_slug (namespace, slug)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_PINAKES_RECORD_SOURCES = """\
CREATE TABLE IF NOT EXISTS pinakes_record_sources (
    namespace        VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    slug             VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    source_memory_id VARCHAR(128) NOT NULL,
    source_version   BIGINT       NULL,
    content_hash     VARCHAR(64)  NULL,
    permission       JSON         NULL,
    vault_state      VARCHAR(16)  NULL,
    compiled_at      DATETIME(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (namespace, slug, source_memory_id),
    INDEX idx_pinakes_record_sources_source (source_memory_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MODEL_REGISTRY = """\
CREATE TABLE IF NOT EXISTS model_registry (
    id                    VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    provider              VARCHAR(50)  NOT NULL,
    model_id              VARCHAR(512) NOT NULL,
    display_name          TEXT,
    family                TEXT,
    context_window        INT,
    max_output_tokens     INT,
    capabilities          JSON         NOT NULL DEFAULT (JSON_ARRAY()),
    input_cost_per_mtok   DECIMAL(12,6) DEFAULT 0,
    output_cost_per_mtok  DECIMAL(12,6) DEFAULT 0,
    cache_read_per_mtok   DECIMAL(12,6) DEFAULT 0,
    cache_write_per_mtok  DECIMAL(12,6) DEFAULT 0,
    available             BOOLEAN      NOT NULL DEFAULT TRUE,
    deprecated            BOOLEAN      NOT NULL DEFAULT FALSE,
    arena_score           DECIMAL(8,2),
    arena_rank            INT,
    graeae_weight         DECIMAL(5,4),
    first_seen            TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_seen             TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_synced           TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    raw                   JSON         NOT NULL DEFAULT (JSON_OBJECT()),
    PRIMARY KEY (id),
    UNIQUE KEY uq_model_registry_provider_model (provider, model_id),
    INDEX idx_model_registry_provider (provider),
    INDEX idx_model_registry_available (available),
    INDEX idx_model_registry_arena_score (arena_score),
    INDEX idx_model_registry_graeae_weight (graeae_weight),
    INDEX idx_model_registry_family (family(191)),
    INDEX idx_model_registry_last_synced (last_synced)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MODEL_REGISTRY_SYNC_LOG = """\
CREATE TABLE IF NOT EXISTS model_registry_sync_log (
    id                VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    provider          VARCHAR(50)  NOT NULL,
    synced_at         TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    models_found      INT          NOT NULL DEFAULT 0,
    models_added      INT          NOT NULL DEFAULT 0,
    models_updated    INT          NOT NULL DEFAULT 0,
    models_deprecated INT          NOT NULL DEFAULT 0,
    error             TEXT,
    duration_ms       INT,
    PRIMARY KEY (id),
    INDEX idx_model_registry_sync_log_provider (provider),
    INDEX idx_model_registry_sync_log_synced_at (synced_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# ── model-registry phase 2 (contract companion tables) ──────────────────────
#
# The five tables below (and the ``model_registry`` columns listed in
# ``_MODEL_REGISTRY_PHASE2_COLUMNS``) are the physical shape
# ``MysqlModelRegistryRepository`` needs. They are created here for a fresh
# database and by ``_ensure_mysql_model_registry_schema`` for an existing one;
# the ordered migration ``migrations_mysql/0077_model_registry_phase2.sql``
# carries the same statements. Price columns are nullable on purpose: ``NULL``
# is an unknown price and must never read as ``0`` (a demonstrably free model).
_MODEL_REGISTRY_MIGRATION = "0077_model_registry_phase2.sql"

#: ``model_registry`` columns the contract adds, with the definition each one
#: gets from ``_ensure_mysql_model_registry_schema``. Ordered so the startup
#: provisioning and the migration add them in the same sequence.
_MODEL_REGISTRY_PHASE2_COLUMNS: dict[str, str] = {
    "price_in": "price_in DECIMAL(12,6) NULL",
    "price_out": "price_out DECIMAL(12,6) NULL",
    "price_cached": "price_cached DECIMAL(12,6) NULL",
    "price_updated_at": "price_updated_at TIMESTAMP(6) NULL",
    "pricing_model": "pricing_model VARCHAR(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'unknown'",
    "band": "band VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'standard'",
    "alias_of": "alias_of VARCHAR(512) COLLATE utf8mb4_unicode_ci NULL",
}

_DDL_MODEL_PRICES = """\
CREATE TABLE IF NOT EXISTS model_prices (
    provider      VARCHAR(50)    NOT NULL,
    model_id      VARCHAR(512)   NOT NULL,
    pricing_model VARCHAR(32)    NOT NULL DEFAULT 'unknown',
    band          VARCHAR(16)    NOT NULL DEFAULT 'standard',
    price_in      DECIMAL(20,6)  NULL,
    price_out     DECIMAL(20,6)  NULL,
    price_cached  DECIMAL(20,6)  NULL,
    observed_at   TIMESTAMP(6)   NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (provider, model_id, pricing_model, band),
    INDEX idx_model_prices_model (provider, model_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MODEL_REGISTRY_FIELD_OBS = """\
CREATE TABLE IF NOT EXISTS model_registry_field_obs (
    provider   VARCHAR(50)  NOT NULL,
    `field`    VARCHAR(128) NOT NULL,
    model_id   VARCHAR(512) NOT NULL,
    value      TEXT         NULL,
    source     VARCHAR(256) NOT NULL,
    fetched_at VARCHAR(64)  NOT NULL,
    PRIMARY KEY (provider, model_id, `field`),
    INDEX idx_model_registry_field_obs_source (source)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MODEL_BENCHMARKS = """\
CREATE TABLE IF NOT EXISTS model_benchmarks (
    provider   VARCHAR(50)   NOT NULL,
    model_id   VARCHAR(512)  NOT NULL,
    benchmark  VARCHAR(128)  NOT NULL,
    score      DECIMAL(20,6) NULL,
    source     VARCHAR(256)  NOT NULL,
    fetched_at VARCHAR(64)   NOT NULL,
    PRIMARY KEY (provider, model_id, benchmark)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# ``rules`` is JSON here and LONGTEXT on MariaDB (no JSON column type); the
# MariaDB mirror lives in ``migrations_mariadb/0077`` and the MariaDB startup
# path rewrites this one declaration. The repository always writes canonical
# JSON text and parses it back, so both servers read the same document.
_DDL_CURATED_ROUTING_SENTINEL = """\
INSERT INTO curated_routing (version, rules, note, created_at)
    VALUES (0, '[]', NULL, CURRENT_TIMESTAMP(6))
    ON DUPLICATE KEY UPDATE version = version
"""

_DDL_CURATED_ROUTING = """\
CREATE TABLE IF NOT EXISTS curated_routing (
    version    INT          NOT NULL,
    rules      JSON         NOT NULL,
    note       TEXT         NULL,
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (version)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MODEL_REGISTRY_HEALTH = """\
CREATE TABLE IF NOT EXISTS model_registry_health (
    backend         VARCHAR(32)  NOT NULL,
    model_count     INT          NOT NULL DEFAULT 0,
    priced_count    INT          NOT NULL DEFAULT 0,
    unpriced_count  INT          NOT NULL DEFAULT 0,
    curated_version INT          NOT NULL DEFAULT 0,
    last_sync_at    VARCHAR(64)  NULL,
    recorded_at     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (backend)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_GRAEAE_CONSULTATIONS = """\
CREATE TABLE IF NOT EXISTS graeae_consultations (
    id                 VARCHAR(64)  NOT NULL,
    prompt             LONGTEXT     NOT NULL,
    task_type          VARCHAR(100) NOT NULL,
    consensus_response LONGTEXT,
    consensus_score    DOUBLE,
    winning_muse       VARCHAR(100),
    cost               DOUBLE       DEFAULT 0,
    latency_ms         INT          DEFAULT 0,
    mode               VARCHAR(50)  DEFAULT 'single',
    owner_id           VARCHAR(256) NOT NULL DEFAULT 'default',
    namespace          VARCHAR(256) NOT NULL DEFAULT 'default',
    created            TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at         TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_graeae_consult_task_type (task_type),
    INDEX idx_graeae_consult_created (created),
    INDEX idx_graeae_consult_mode (mode),
    INDEX idx_graeae_consult_winning_muse (winning_muse),
    INDEX idx_graeae_consultations_owner (owner_id),
    INDEX idx_graeae_consultations_owner_namespace (owner_id, namespace),
    INDEX idx_graeae_consultations_deleted (deleted_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_GRAEAE_AUDIT_LOG = """\
CREATE TABLE IF NOT EXISTS graeae_audit_log (
    id              VARCHAR(64)  NOT NULL DEFAULT (UUID()),
    sequence_num    BIGINT       NOT NULL AUTO_INCREMENT,
    consultation_id VARCHAR(64),
    prompt          LONGTEXT,
    prompt_hash     VARCHAR(64),
    provider        VARCHAR(50),
    model           VARCHAR(100),
    response_text   LONGTEXT,
    response_hash   VARCHAR(64),
    chain_hash      VARCHAR(64),
    prev_id         VARCHAR(64),
    prev_chain_hash VARCHAR(64),
    task_type       VARCHAR(100),
    quality_score   DOUBLE,
    latency_ms      INT,
    cost_usd        DOUBLE,
    created_at      TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at      TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_graeae_audit_sequence (sequence_num),
    INDEX idx_audit_sequence (sequence_num),
    INDEX idx_audit_created (created_at),
    INDEX idx_graeae_audit_log_consultation (consultation_id),
    INDEX idx_graeae_audit_log_created_at (created_at),
    INDEX idx_graeae_audit_log_chain_hash (chain_hash),
    INDEX idx_graeae_audit_log_deleted (deleted_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_CONSULTATION_MEMORY_REFS = """\
CREATE TABLE IF NOT EXISTS consultation_memory_refs (
    consultation_id VARCHAR(64) NOT NULL,
    memory_id       VARCHAR(64) NOT NULL,
    relevance_score DOUBLE,
    injected_at     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (consultation_id, memory_id),
    INDEX idx_consultation_memory_refs_consultation (consultation_id),
    INDEX idx_consultation_memory_refs_memory (memory_id),
    INDEX idx_consultation_memory_refs_injected_at (injected_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_VERSIONS = """\
CREATE TABLE IF NOT EXISTS memory_versions (
    id                VARCHAR(64)   NOT NULL,
    memory_id         VARCHAR(64)   NOT NULL,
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
    memory_id       VARCHAR(64)  NOT NULL,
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

_DDL_ENTITIES = """\
CREATE TABLE IF NOT EXISTS entities (
    id          VARCHAR(64)  NOT NULL,
    entity_type VARCHAR(50)  NOT NULL,
    name        VARCHAR(255) NOT NULL,
    description TEXT,
    metadata    JSON,
    owner_id    VARCHAR(256) NOT NULL DEFAULT 'default',
    namespace   VARCHAR(256) NOT NULL DEFAULT 'default',
    created     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated     TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at  TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_entities_owner_namespace (owner_id, namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_SESSIONS = """\
CREATE TABLE IF NOT EXISTS sessions (
    id               VARCHAR(64)  NOT NULL,
    user_id          VARCHAR(256) NOT NULL,
    namespace        VARCHAR(256) NOT NULL DEFAULT 'default',
    created_at       TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_activity    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    model            VARCHAR(200),
    message_count    INT NOT NULL DEFAULT 0,
    total_tokens     INT NOT NULL DEFAULT 0,
    compression_tier INT NOT NULL DEFAULT 1,
    deleted_at       TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_sessions_user_namespace (user_id, namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_SESSION_MESSAGES = """\
CREATE TABLE IF NOT EXISTS session_messages (
    id                VARCHAR(64) NOT NULL,
    session_id        VARCHAR(64) NOT NULL,
    role              VARCHAR(20) NOT NULL,
    content           LONGTEXT NOT NULL,
    timestamp         TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    model             VARCHAR(200) NULL,
    tokens_used       INT NULL,
    memories_injected INT NULL,
    deleted_at        TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_session_messages_session (session_id),
    CONSTRAINT fk_session_messages_session FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_SESSION_MEMORY_INJECTIONS = """\
CREATE TABLE IF NOT EXISTS session_memory_injections (
    id                  VARCHAR(64) NOT NULL,
    session_id          VARCHAR(64) NOT NULL,
    message_id          VARCHAR(64) NULL,
    memory_id           VARCHAR(64) NOT NULL,
    relevance_score     DOUBLE NULL,
    injected_at         TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at          TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_session_memory_injections_session (session_id),
    CONSTRAINT fk_session_memory_injections_session FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE,
    CONSTRAINT fk_session_memory_injections_memory FOREIGN KEY (memory_id) REFERENCES memories(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# Journal API table — canonical per-owner/per-namespace journal, matching
# PostgreSQL (db/migrations.sql + v3 ownership/namespace + v4_2 soft-delete).
# The MySQL family never carried these peripheral tables; add them here so the
# inherited journal/usage-ledger/category-decay repositories have schema.
_DDL_JOURNAL = """\
CREATE TABLE IF NOT EXISTS journal (
    id         VARCHAR(36)  NOT NULL,
    owner_id   VARCHAR(100) NOT NULL DEFAULT 'default',
    namespace  VARCHAR(100) NOT NULL DEFAULT 'default',
    entry_date DATE         NOT NULL,
    topic      VARCHAR(100),
    content    LONGTEXT,
    metadata   JSON,
    created    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_journal_owner_namespace (owner_id, namespace),
    INDEX idx_journal_entry_date (entry_date),
    INDEX idx_journal_topic (topic),
    INDEX idx_journal_created (created)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# KNEMON token/cost usage ledger (mirrors db/migrations/0032_usage_ledger.sql).
_DDL_USAGE_LEDGER = """\
CREATE TABLE IF NOT EXISTS usage_ledger (
    id               BIGINT        NOT NULL AUTO_INCREMENT,
    provider         VARCHAR(255)  NOT NULL,
    model            VARCHAR(255)  NOT NULL,
    task_kind        VARCHAR(255)  NOT NULL,
    tokens_in        INT           NOT NULL,
    tokens_out       INT           NOT NULL,
    tokens_reasoning INT           NOT NULL DEFAULT 0,
    est_cost_usd     DECIMAL(12,6) NOT NULL,
    latency_ms       INT           NOT NULL,
    outcome          VARCHAR(32)   NOT NULL,
    caller_subsystem VARCHAR(255)  NOT NULL,
    tier             VARCHAR(255)  NOT NULL,
    session_id       VARCHAR(64),
    request_count    INT           NOT NULL DEFAULT 1,
    plan_window_id   VARCHAR(64),
    path_kind        VARCHAR(64)   NOT NULL DEFAULT 'api',
    subscription_amortized TINYINT NOT NULL DEFAULT 0,
    ts               TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (id),
    INDEX usage_ledger_ts_idx (ts),
    INDEX usage_ledger_model_idx (provider, model),
    INDEX usage_ledger_session_idx (session_id),
    INDEX usage_ledger_window_idx (plan_window_id),
    CONSTRAINT ck_usage_ledger_tokens_in_nonneg CHECK (tokens_in >= 0),
    CONSTRAINT ck_usage_ledger_tokens_out_nonneg CHECK (tokens_out >= 0),
    CONSTRAINT ck_usage_ledger_tokens_reasoning_nonneg CHECK (tokens_reasoning >= 0),
    CONSTRAINT ck_usage_ledger_est_cost_nonneg CHECK (est_cost_usd >= 0),
    CONSTRAINT ck_usage_ledger_latency_nonneg CHECK (latency_ms >= 0),
    CONSTRAINT ck_usage_ledger_outcome CHECK (outcome IN ('ok','err','timeout'))
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# Per-category temporal-decay config (mirrors db/migrations/0031_memory_category_decay.sql).
_DDL_CATEGORY_DECAY = """\
CREATE TABLE IF NOT EXISTS memory_category_decay (
    category       VARCHAR(64)   NOT NULL,
    half_life_days DECIMAL(10,2) NOT NULL,
    decay_kind     VARCHAR(16)   NOT NULL,
    floor          DECIMAL(5,4)  NOT NULL DEFAULT 0,
    PRIMARY KEY (category),
    CONSTRAINT ck_memory_category_decay_kind CHECK (decay_kind IN ('exponential','sigmoid','none')),
    CONSTRAINT ck_memory_category_decay_floor CHECK (floor >= 0 AND floor <= 1),
    CONSTRAINT ck_memory_category_decay_halflife CHECK (half_life_days > 0)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# Seed the canonical decay defaults (idempotent — INSERT IGNORE on the PK).
_DDL_CATEGORY_DECAY_SEED = """\
INSERT IGNORE INTO memory_category_decay (category, half_life_days, decay_kind, floor) VALUES
    ('feedback', 365, 'exponential', 0.5),
    ('rules', 730, 'exponential', 0.7),
    ('user', 365, 'exponential', 0.6),
    ('reference', 180, 'exponential', 0.3),
    ('project', 60, 'exponential', 0.05),
    ('facts', 90, 'exponential', 0.2),
    ('infrastructure', 30, 'exponential', 0.1),
    ('credentials', 14, 'sigmoid', 0.0),
    ('working', 7, 'exponential', 0.0),
    ('(default)', 180, 'exponential', 0.1)
"""

_DDL_NATS_DISPATCH_LOG = """
CREATE TABLE IF NOT EXISTS nats_dispatch_log (
    event_id      VARCHAR(128)   NOT NULL,
    subject       VARCHAR(256)   NOT NULL,
    dispatched_at DATETIME(6)    NOT NULL DEFAULT NOW(6),

    PRIMARY KEY (event_id, subject)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS run-lifecycle (item 11a): canonical 19-column ``morpheus_runs``
# table for MySQL 9.0+. Mirrors the schema shipped for Postgres + SQLite
# + Oracle + Db2 so the new ``MorpheusRepository`` ABC has the same shape
# on every backend. See ``migrations_mysql/0061c_morpheus_runs.sql`` for
# the migration-file mirror (this inline DDL is what MysqlBackend.open()
# actually executes against the live DB).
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
    config              JSON                NULL,
    namespace           VARCHAR(256)        NULL,

    PRIMARY KEY (id),
    CONSTRAINT morpheus_runs_status_check
        CHECK (status IN ('running','success','failed','rolled_back')),
    CONSTRAINT morpheus_runs_triggered_by_check
        CHECK (triggered_by IN ('cron','manual','api')),

    -- Inline KEY indexes match Postgres's partial / ordering indexes.
    -- MySQL 8 does NOT support CREATE INDEX IF NOT EXISTS, so the
    -- indexes must be defined inline in CREATE TABLE on the MySQL arm.
    -- CREATE TABLE IF NOT EXISTS already makes the whole table
    -- (including these) idempotent.
    KEY idx_morpheus_runs_status (status),
    KEY idx_morpheus_runs_started (started_at DESC),
    KEY idx_morpheus_runs_namespace (namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS EXTRACT processed-memory sidecar (item 11a): the same
# ``morpheus_extract_run_memories`` join table Postgres / SQLite /
# Oracle / Db2 already ship, so the ABC's ``rollback_run`` can
# SELECT-then-DELETE on every backend with the same SQL shape.
_DDL_MORPHEUS_EXTRACT_RUN_MEMORIES = """
CREATE TABLE IF NOT EXISTS morpheus_extract_run_memories (
    run_id        CHAR(36)        NOT NULL,
    memory_id     VARCHAR(64)     NOT NULL,
    processed_at  DATETIME(6)     NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (run_id, memory_id),
    KEY idx_morpheus_extract_run_memories_memory (memory_id, processed_at DESC)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MORPHEUS_EXTRACT_FAILURES = """
CREATE TABLE IF NOT EXISTS morpheus_extract_failures (
    memory_id      VARCHAR(64) NOT NULL,
    attempts       INT NOT NULL DEFAULT 1 CHECK (attempts >= 1),
    status         VARCHAR(16) NOT NULL DEFAULT 'retryable',
    last_error     TEXT NOT NULL,
    last_failed_at DATETIME(6) NOT NULL DEFAULT NOW(6),
    PRIMARY KEY (memory_id),
    KEY idx_morpheus_extract_failures_triage (status, last_failed_at DESC),
    CHECK (status IN ('retryable', 'dead_letter'))
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS lease-queue table (lease-based queued execution): the same
# ``morpheus_run_leases`` table SQLite ships
# (``migrations_sqlite/migrations_v7_7_morpheus_run_leases_sqlite.sql``).
# Mirrors ``migrations_mysql/0079_morpheus_run_leases.sql`` and
# ``migrations_mariadb/0079_morpheus_run_leases.sql`` — MariaDB shares the
# shape. This inline DDL is what ``MysqlBackend.open()`` (and therefore
# ``MariadbBackend.open()``) actually executes against the live database.
_DDL_MORPHEUS_RUN_LEASES = """
CREATE TABLE IF NOT EXISTS morpheus_run_leases (
    run_id     VARCHAR(36)  NOT NULL,
    owner      VARCHAR(255) NOT NULL,
    token      VARCHAR(64)  NOT NULL,
    expires_at DATETIME(6)  NOT NULL,
    PRIMARY KEY (run_id),
    KEY idx_morpheus_run_leases_expiry (expires_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# MORPHEUS claim gate (lease-based queued execution): the single row that
# serialises the claim check-and-insert across processes. The liveness read
# ("is another lease live?") and the lease insert that follows it are two
# statements, and on InnoDB the read is not a lock: without this gate two
# concurrent claimers can both observe "no live lease", each take a different
# queued run with FOR UPDATE SKIP LOCKED, and both insert a lease row — two
# live leases at once, breaking the one-job-at-a-time contract. The claim
# takes this row FOR UPDATE before the liveness read and holds the lock until
# its transaction commits, so a second claimer waits for the first claim's
# lease to become visible and then sees it. MySQL has no Postgres-style
# transaction-scoped advisory lock that survives the pool hand-off, so a
# dedicated lock row is the serialization point. One row, gate_id = 1.
_DDL_MORPHEUS_CLAIM_GATE = """
CREATE TABLE IF NOT EXISTS morpheus_claim_gate (
    gate_id  INT  NOT NULL,
    PRIMARY KEY (gate_id)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

# Seed the single gate row (idempotent — INSERT IGNORE on the PK). The claim
# statement also re-asserts the row before locking it, so a database that lost
# the row self-heals on the next claim instead of silently losing the gate.
_DDL_MORPHEUS_CLAIM_GATE_SEED = """\
INSERT IGNORE INTO morpheus_claim_gate (gate_id) VALUES (1)
"""


def _lease_clock_sql() -> str:
    """SQL expression for the database's UTC clock at microsecond precision.

    ``UTC_TIMESTAMP(6)`` rather than ``NOW(6)``: ``NOW()`` is session-timezone
    dependent, and a lease deadline must not drift with a session that forgot
    ``time_zone = '+00:00'``. The clock is read by the statement that compares
    it, so liveness is judged at the check itself, not at transaction start —
    the same contract the ABC states for the fence reads.
    """
    return "UTC_TIMESTAMP(6)"


def _lease_expiry_sql(lease_seconds: float) -> str:
    """SQL expression for a lease deadline ``lease_seconds`` from now.

    ``DATE_ADD(UTC_TIMESTAMP(6), INTERVAL n MICROSECOND)`` keeps the deadline
    on the server clock: a claim writes the expiry the server computes, and
    the heartbeat re-anchors it the same way, so no Python-side clock reading
    enters the comparison.

    The interval is carried in microseconds, not whole seconds: ``expires_at``
    is ``DATETIME(6)`` and the clock is ``UTC_TIMESTAMP(6)``, so a fractional
    lease (``0 < lease_seconds < 1``) keeps its fraction. Truncating to
    ``INTERVAL 0 SECOND`` would write a deadline that is already expired
    against ``expires_at > UTC_TIMESTAMP(6)`` — a lease that dies the instant
    it is written.
    """
    seconds = float(lease_seconds)
    if not (seconds > 0 and seconds != float("inf")):
        raise ValueError("lease_seconds must be a positive, finite number")
    microseconds = max(1, int(round(seconds * 1_000_000)))
    return f"DATE_ADD({_lease_clock_sql()}, INTERVAL {microseconds} MICROSECOND)"


# v6.2 M-2.2.1 audit chain (MySQL family). Mirrors
# ``migrations_mysql/0075_memory_audit_chain.sql`` and the Postgres /
# SQLite / Oracle / Db2 shapes (0029 + 0030). This inline DDL is what
# ``MysqlBackend.open()`` (and therefore ``MariadbBackend.open()``)
# actually executes against the live database.
#
# Bytes columns are ``VARBINARY``: the audit application layer hands the
# repository exact-length byte strings (16/32/64) and they must round-trip
# as ``bytes`` unchanged. ``signed_at`` / ``sealed_at`` are ``DATETIME(6)``
# holding UTC wall-clock (the backend pins ``time_zone = '+00:00'`` on the
# connection); the repository parses the driver-returned ``datetime`` back
# to the ISO 8601 string the audit layer compares against.
#
# A partial index (``WHERE global_root IS NULL``) is MySQL-only syntax and
# MariaDB has no partial indexes at all, so the unsealed-window index is a
# plain ``(global_root, signed_at, entry_id)`` prefix index instead: the
# leftmost prefix ``global_root IS NULL`` still uses it for the sealer's
# claim query, and it is valid DDL on both engines.
_DDL_MEMORY_AUDIT_CHAIN = """
CREATE TABLE IF NOT EXISTS memory_audit_chain (
    entry_id         VARBINARY(16)  NOT NULL,
    memory_id        VARBINARY(16)  NOT NULL,
    prev_entry_id    VARBINARY(16)      NULL,
    prev_entry_hash  VARBINARY(32)      NULL,
    op               VARCHAR(16)    NOT NULL,
    payload_hash     VARBINARY(32)  NOT NULL,
    writer_id        VARCHAR(128)   NOT NULL,
    writer_pubkey    VARBINARY(32)  NOT NULL,
    signature        VARBINARY(64)  NOT NULL,
    signed_at        DATETIME(6)    NOT NULL,
    global_root      VARBINARY(32)      NULL,
    global_seq       BIGINT              NULL,
    actor            VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    PRIMARY KEY (entry_id),
    KEY idx_memory_audit_by_memory (memory_id, signed_at DESC),
    KEY idx_memory_audit_by_root (global_root),
    KEY idx_memory_audit_unsigned (global_root, signed_at, entry_id),
    KEY idx_memory_audit_by_writer (writer_id, signed_at DESC),
    CONSTRAINT ck_memory_audit_op
        CHECK (op IN ('create','update','delete','archive','replicate')),
    CONSTRAINT ck_memory_audit_lengths
        CHECK (
            LENGTH(entry_id) = 16 AND
            LENGTH(memory_id) = 16 AND
            (prev_entry_id IS NULL OR LENGTH(prev_entry_id) = 16) AND
            (prev_entry_hash IS NULL OR LENGTH(prev_entry_hash) = 32) AND
            LENGTH(payload_hash) = 32 AND
            LENGTH(writer_pubkey) = 32 AND
            LENGTH(signature) = 64 AND
            (global_root IS NULL OR LENGTH(global_root) = 32)
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_MEMORY_AUDIT_ROOTS = """
CREATE TABLE IF NOT EXISTS memory_audit_roots (
    global_root     VARBINARY(32)  NOT NULL,
    window_start    DATETIME(6)    NOT NULL,
    window_end      DATETIME(6)    NOT NULL,
    entry_count     BIGINT         NOT NULL,
    root_signature  VARBINARY(64)  NOT NULL,
    signer_pubkey   VARBINARY(32)  NOT NULL,
    sealed_at       DATETIME(6)    NOT NULL,
    PRIMARY KEY (global_root),
    KEY idx_memory_audit_roots_window (window_end DESC),
    CONSTRAINT ck_memory_audit_roots_window
        CHECK (window_end > window_start),
    CONSTRAINT ck_memory_audit_roots_lengths
        CHECK (
            LENGTH(global_root) = 32 AND
            LENGTH(root_signature) = 64 AND
            LENGTH(signer_pubkey) = 32
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# ── agent identity DDL (signed agent identities, key history, replay nonces) ─

# The three agent-identity tables (V8-O08 job J3), mirroring
# ``migrations_mysql/0084_agent_identities.sql`` and
# ``migrations_mariadb/0084_agent_identities.sql``. This inline DDL is what
# ``MysqlBackend.open()`` (and therefore ``MariadbBackend.open()``) actually
# executes against the live database; the numbered migration carries the
# same shape for the ordered runners. Every table is ``IF NOT EXISTS`` with
# its indexes inline, so replaying either path is a no-op.
#
# Every instant is VARCHAR(32) in the ONE canonical form the contract pins
# (``YYYY-MM-DDTHH:MM:SS.ffffffZ``), never a TIMESTAMP column: text
# comparison on that fixed-width spelling IS instant comparison, and a
# native type would renormalize the fractional precision and break the
# fences the repository relies on. The matched text columns carry explicit
# binary collations — the contract refuses a case-insensitive match.
_DDL_AGENT_IDENTITIES = """
CREATE TABLE IF NOT EXISTS agent_identities (
    agent_id       VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id        VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    public_key     VARBINARY(32) NOT NULL,
    label          VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    scopes         TEXT          NULL,
    key_version    INT           NOT NULL DEFAULT 1,
    created_at     VARCHAR(32)   NOT NULL,
    expires_at     VARCHAR(32)   NULL,
    revoked_at     VARCHAR(32)   NULL,
    rotated_from   VARCHAR(191)  NULL,
    owner_id       VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    enrolled_by    VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    proof_recorded TINYINT(1)    NOT NULL DEFAULT 0,
    rotated_by     VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    superseded_at  VARCHAR(32)   NULL,
    PRIMARY KEY (agent_id),
    KEY idx_agent_identities_user_created (user_id, created_at, agent_id),
    CONSTRAINT chk_agent_identities_key_version
        CHECK (key_version >= 1),
    CONSTRAINT chk_agent_identities_proof_recorded
        CHECK (proof_recorded IN (0, 1)),
    CONSTRAINT chk_agent_identities_public_key_length
        CHECK (LENGTH(public_key) = 32)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_AGENT_IDENTITY_KEY_HISTORY = """
CREATE TABLE IF NOT EXISTS agent_identity_key_history (
    agent_id       VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    user_id        VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    public_key     VARBINARY(32) NOT NULL,
    label          VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    scopes         TEXT          NULL,
    key_version    INT           NOT NULL,
    created_at     VARCHAR(32)   NOT NULL,
    expires_at     VARCHAR(32)   NULL,
    revoked_at     VARCHAR(32)   NULL,
    rotated_from   VARCHAR(191)  NULL,
    owner_id       VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    enrolled_by    VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    proof_recorded TINYINT(1)    NOT NULL DEFAULT 0,
    rotated_by     VARCHAR(256) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    superseded_at  VARCHAR(32)   NULL,
    PRIMARY KEY (agent_id, key_version),
    KEY idx_agent_identity_key_history_agent (agent_id, superseded_at),
    CONSTRAINT chk_agent_identity_key_history_key_version
        CHECK (key_version >= 1),
    CONSTRAINT chk_agent_identity_key_history_proof_recorded
        CHECK (proof_recorded IN (0, 1)),
    CONSTRAINT chk_agent_identity_key_history_public_key_length
        CHECK (LENGTH(public_key) = 32)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_AGENT_IDENTITY_NONCES = """
CREATE TABLE IF NOT EXISTS agent_identity_nonces (
    agent_id      VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    nonce         VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    first_seen_at VARCHAR(32) NOT NULL,
    expires_at    VARCHAR(32) NOT NULL,
    PRIMARY KEY (agent_id, nonce),
    KEY idx_agent_identity_nonces_expires (expires_at)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


# The MySQL-family ops seam, shared verbatim by both engines.
class MysqlAgentIdentityOps:
    """The MySQL/MariaDB rendering of the ops seam.

    aiomysql binds ``%s`` markers positionally and reports an affected-row
    count as ``cursor.rowcount`` after an execute. Rows come back as tuples
    through ``cursor.description``; every row is rebuilt as a
    column-name-keyed dict here, the same shape the repository's readers
    expect. A close failure is hygiene noise and never masks the operation's
    own exception.
    """

    dialect = "mysql"

    def __init__(self, conn: Any, tx: Any = None) -> None:
        self.conn = conn
        #: The caller's transaction when the call runs inside one. Its
        #: ``hold_named_lock`` registry is what frees a fence lock when the
        #: caller commits or rolls back; without it the lock would outlive
        #: the transaction on the pooled session.
        self.tx = tx
        #: The named locks this call's write fence took on this connection
        #: when no caller transaction owns them, released by the call scope
        #: when the outcome is decided.
        self.fence_locks: set[str] = set()

    def render(self, sql: str) -> str:
        """Render the neutral ``?`` template as the engine's ``%s`` markers."""
        return sql.replace("?", "%s")

    async def execute(self, sql: str, *params: Any) -> int:
        return await self._execute(self.render(sql), tuple(params))

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        async with self.conn.cursor() as cursor:
            await cursor.execute(self.render(sql), tuple(params))
            row = await cursor.fetchone()
        if row is None:
            return None
        return self._row(cursor, row)

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        async with self.conn.cursor() as cursor:
            await cursor.execute(self.render(sql), tuple(params))
            rows = await cursor.fetchall()
        return [self._row(cursor, row) for row in rows or ()]

    @staticmethod
    def _columns(cursor: Any) -> list[str]:
        description = getattr(cursor, "description", None)
        if not description:
            return []
        return [str(column[0]).lower() for column in description]

    @staticmethod
    def _row(cursor: Any, row: Any) -> dict[str, Any]:
        columns = MysqlAgentIdentityOps._columns(cursor)
        if not columns:
            # No description to key on: nothing readable came back.
            return {}
        return dict(zip(columns, row))

    async def _execute(self, sql: str, params: tuple[Any, ...]) -> int:
        async with self.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return next(iter(row.values())) if row else None


def _mysql_agent_identity_fence_lock_name(key: str) -> str:
    """Stable MySQL session-lock name for one agent-identity fence key.

    MySQL named locks are scoped to the connection and must fit 64
    characters, so the key is hashed and prefixed with a deterministic,
    short namespace tag — the same shape ``_mysql_webhook_chain_lock_name``
    uses for the webhook chain lock.
    """
    digest = hashlib.sha256(f"agent-identity-fence:{key}".encode("utf-8")).hexdigest()[:40]
    return f"mnemos:agent-identity:{digest}"


def _agent_identity_is_transaction_fatal(exc: BaseException) -> bool:
    """Whether ``exc`` is one of the MySQL-family transaction-fatal errors.

    The classification is the project's existing reading
    (``mnemos.domain.morpheus.runner._is_transaction_fatal_error``): 1213
    (deadlock), 1205 (lock wait timeout) and 1020 (ER_CHECKREAD) mean the
    server already rolled the whole transaction back. Imported lazily so the
    persistence layer stays free of a domain-layer import at module load —
    the same laziness the ``_MysqlTransaction._savepoint_rollback_marked``
    path uses.
    """
    from mnemos.persistence.savepoint_state import is_transaction_fatal_error as _is_transaction_fatal_error

    if not isinstance(exc, Exception):
        return False
    return _is_transaction_fatal_error(exc)


async def _release_agent_identity_locks(ops: Any) -> None:
    """Release every fence lock the call took, on the connection that took them.

    ``GET_LOCK`` is session-scoped and the pool recycles sessions, so the
    locks must be released before the connection goes back — otherwise the
    next caller on that session would inherit a held lock. A release that
    fails is hygiene noise: the transaction outcome is already decided and
    the original error (if any) is the one the caller must see.
    """
    locks = tuple(getattr(ops, "fence_locks", ()) or ())
    if not locks:
        return
    ops.fence_locks.clear()
    try:
        async with ops.conn.cursor() as cursor:
            for name in locks:
                await cursor.execute("SELECT RELEASE_LOCK(%s)", (name,))
    except Exception:  # noqa: BLE001 - hygiene only; never mask the real error
        pass


def _mark_agent_identity_savepoint_fatal(tx: Any) -> None:
    """Record that ``tx``'s open savepoints were invalidated.

    Delegates to the MORPHEUS runner's mark, so a savepoint scope enclosing
    an agent-identity call skips its rollback step for exactly the same
    reason it skips it for an audit-chain call: the server already rolled
    the transaction back and the savepoint no longer exists.
    """
    from mnemos.persistence.savepoint_state import mark_savepoint_fatal as _mark_savepoint_fatal

    _mark_savepoint_fatal(tx)


class MysqlSourceIntakeOps(MysqlAgentIdentityOps):
    """MySQL-family cursor adapter for source intake."""


class MysqlScheduleStoreRepository(SqlScheduleStoreRepository):
    """PINAKES schedule store rendered for MySQL 8.0.20+ and MariaDB 10.3.3+."""

    def __init__(self, pool: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise ScheduleStoreError("the schedule store needs an open transaction")
        return MysqlSourceIntakeOps(conn, tx)

    @asynccontextmanager
    async def _call_scope(self) -> Any:
        if self._pool is None:
            raise ScheduleStoreError("the schedule store has no pool")
        async with self._pool.acquire() as conn:
            await conn.begin()
            tx = _MysqlTransaction(conn)
            ops = MysqlSourceIntakeOps(conn, tx)
            try:
                yield ops
            except BaseException:
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()
            finally:
                # aiomysql returns the connection to its pool when the
                # acquire context ends; drain any fence lock this call
                # took directly on the connection before it goes back.
                await _release_agent_identity_locks(ops)

    def _assert_widths(
        self,
        *,
        schedule_key: str | None = None,
        namespace: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
        due_window_key: str | None = None,
        operation_id: str | None = None,
        instant: str | None = None,
        instant_claim_instants: tuple[str | None, ...] = (),
    ) -> None:
        from mnemos.persistence.schedule_ops import (
            INSTANT_MAX_CHARS,
            KEY_MAX_CHARS,
            NAMESPACE_MAX_CHARS,
            OWNER_MAX_CHARS,
            REASON_MAX_CHARS,
        )

        for name, value, limit in (
            ("schedule_key", schedule_key, KEY_MAX_CHARS),
            ("due_window_key", due_window_key, KEY_MAX_CHARS),
            ("operation_id", operation_id, KEY_MAX_CHARS),
            ("namespace", namespace, NAMESPACE_MAX_CHARS),
            ("owner", owner, OWNER_MAX_CHARS),
            ("reason", reason, REASON_MAX_CHARS),
            ("instant", instant, INSTANT_MAX_CHARS),
            *[(f"instant[{index}]", value, INSTANT_MAX_CHARS) for index, value in enumerate(instant_claim_instants)],
        ):
            if isinstance(value, str) and len(value) > limit:
                raise ValueError(f"{name} must not exceed {limit} characters on this engine")

    async def _insert_first(self, ops: Any, params: dict[str, Any], *, table: str) -> bool:
        from mnemos.persistence.schedule_ops import INSERT_FIRST_SQL_STRICT

        columns = {
            SCHEDULE_HISTORY_TABLE: ("schedule_key", "last_run_at", "consecutive_failures"),
            SCHEDULE_TOKENS_TABLE: ("ledger_day", "tokens_used"),
            SCHEDULE_CLAIMS_TABLE: (
                "due_window_key",
                "schedule_key",
                "namespace",
                "owner",
                "fencing_token",
                "lease_expires_at",
                "claimed_at",
            ),
            SCHEDULE_AUDIT_TABLE: ("operation_id", "decision", "schedule_key", "namespace", "reason", "recorded_at"),
        }[table]
        self._assert_widths(
            schedule_key=params.get("schedule_key"),
            due_window_key=params.get("due_window_key"),
            operation_id=params.get("operation_id"),
            namespace=params.get("namespace"),
            owner=params.get("owner"),
            reason=params.get("reason"),
            instant=params.get("last_run_at"),
            instant_claim_instants=(params.get("lease_expires_at"), params.get("claimed_at")),
        )
        try:
            await ops.execute(INSERT_FIRST_SQL_STRICT[table], *(params[column] for column in columns))
            return True
        except Exception as exc:  # noqa: BLE001 - duplicate key is the database decision
            if _is_unique_violation(exc):
                return False
            raise

    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_TOKENS_SQL_MYSQL

        self._assert_widths(instant=ledger_day)
        await ops.execute(UPSERT_TOKENS_SQL_MYSQL, ledger_day, tokens, tokens)

    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        from mnemos.persistence.schedule_ops import UPSERT_RUN_SQL_MYSQL

        self._assert_widths(schedule_key=schedule_key, instant=last_run_at)
        initial_failures = 0 if ok else 1
        await ops.execute(
            UPSERT_RUN_SQL_MYSQL,
            schedule_key,
            last_run_at,
            initial_failures,
            last_run_at,
            self._ok_flag(ok),
        )


class MysqlSourceIntakeRepository(SourceIntakeSqlRepository):
    """Source-intake contract rendered for MySQL and MariaDB."""

    def __init__(self, pool: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise SourceIntakeError("the source intake repository needs an open transaction")
        return MysqlSourceIntakeOps(conn, tx)

    @asynccontextmanager
    async def _call_scope(self) -> Any:
        if self._pool is None:
            raise SourceIntakeError("the source intake repository has no pool")
        async with self._pool.acquire() as conn:
            await conn.begin()
            tx = _MysqlTransaction(conn)
            ops = MysqlSourceIntakeOps(conn)
            try:
                yield ops
            except BaseException:
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()
            finally:
                await _release_agent_identity_locks(ops)

    async def _write_fence(self, ops: Any, key: str) -> None:
        lock_name = _mysql_agent_identity_fence_lock_name(key)
        tx = getattr(ops, "tx", None)
        if tx is not None and tx.named_lock_held(lock_name):
            return
        if lock_name in ops.fence_locks:
            return
        acquired = await ops.scalar("SELECT GET_LOCK(?, ?)", lock_name, 10)
        if int(acquired or 0) != 1:
            raise SourceIntakeError("the source intake write fence could not be taken")
        if tx is not None:
            tx.hold_named_lock(lock_name)
        else:
            ops.fence_locks.add(lock_name)

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        placeholders = ", ".join("?" for _ in SOURCE_COLUMNS)
        try:
            await ops.execute(
                f"INSERT INTO intake_sources ({', '.join(SOURCE_COLUMNS)}) VALUES ({placeholders})",
                *(params[column] for column in SOURCE_COLUMNS),
            )
        except Exception as exc:  # noqa: BLE001 - duplicate key is the database decision
            if _is_unique_violation(exc):
                return False
            raise
        return True

    async def _claim_hash(self, ops: Any, params: dict[str, Any]) -> bool:
        try:
            await ops.execute(
                "INSERT INTO intake_hashes (content_hash, memory_id, source_id, recorded_at, last_seen_at)"
                " VALUES (?, ?, ?, ?, ?)",
                params["content_hash"],
                params["memory_id"],
                params["source_id"],
                params["recorded_at"],
                params["last_seen_at"],
            )
        except Exception as exc:  # noqa: BLE001 - duplicate key means a dedup hit
            if _is_unique_violation(exc):
                await ops.execute(
                    "UPDATE intake_hashes SET last_seen_at = ? WHERE content_hash = ? AND last_seen_at < ?",
                    params["last_seen_at"],
                    params["content_hash"],
                    params["last_seen_at"],
                )
                return False
            raise
        return True


class MysqlAgentIdentityRepository(AgentIdentitySqlRepository):
    """MySQL rendering of the agent-identity and replay-nonce contract.

    The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this
    class supplies the dialect: aiomysql binds ``%s`` markers, ``rowcount``
    reports the affected rows, and every instant is stored as VARCHAR in the
    one canonical form the contract pins. The tables come from
    ``migrations_mysql/0084_agent_identities.sql`` and the inline DDL above.

    ``MariadbBackend`` inherits this class unchanged: MariaDB speaks the
    MySQL wire protocol and the statements below are identical on both
    engines (the dialect differences live in the DDL, not the queries).

    Engine notes the contract pins (design § 3.3, base.py engine notes):

    * **No ``RETURNING``, no ``ON CONFLICT``.** Neither engine supports a
      ``RETURNING`` clause or ``ON CONFLICT``, so the first-creation writes
      (an identity row, a replay nonce) are plain ``INSERT`` statements whose
      duplicate-key error (1062) is the decision: the primary key decides
      atomically, the error maps to "already exists" / "replay", and the
      transaction stays usable because the server rolls back only the failed
      statement. The stored row is then read back by primary key in the SAME
      transaction. ``INSERT IGNORE`` is never used: it downgrades every
      ignored error to a warning. No decision rests on an affected-row count,
      which differs by client flags.
    * **Rows changed, never rows matched.** The default row count is rows
      CHANGED (a no-op update reports 0), so the ``revoke`` result is derived
      from the read-back state, never from a row count. The rotation fence is
      the fenced UPDATE's ``WHERE`` naming the expected generation, taken
      under the per-identity ``GET_LOCK`` fence, so a second racer reads the
      advanced generation and reports the typed conflict.
    * **Deadlock / lock-wait-timeout.** Error 1213 (deadlock) and 1205 (lock
      wait timeout) mean the server already rolled the whole transaction
      back. They are classified with the project's existing fatal-error
      reading (``_is_transaction_fatal_error``), the transaction's open
      savepoints are marked fatal through the MORPHEUS runner's mark so the
      savepoint rollback step is skipped, and the ORIGINAL error propagates
      untouched — never replaced by a 1305 "SAVEPOINT does not exist".
    * **Binary collations.** The matched columns carry explicit binary
      collations (see the DDL), so ``'alice'`` never matches ``'Alice '``
      and two distinct principals are never the same row.
    """

    def __init__(self, pool: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise AgentIdentityConflict("the agent identity repository needs an open transaction")
        return MysqlAgentIdentityOps(conn, tx)

    @asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one transaction on a pooled connection and yield its ops.

        The contract suite passes ``None`` for a handle-less call. This scope
        acquires a connection from the pool, opens one transaction on it (the
        same ``conn.begin()`` shape :meth:`MysqlBackend.transactional` opens),
        yields the ops running on that connection, and commits or rolls back
        when the call returns. The connection is released back to the pool
        when the scope ends, not held.

        The explicit transaction is what makes the engine's write fence real:
        ``GET_LOCK`` is session-scoped and the lock is held until the
        surrounding transaction commits, which is why :meth:`_call_scope`
        opens one.
        """
        if self._pool is None:
            raise AgentIdentityConflict("the agent identity repository has no pool")
        # The arm replaces ``_call_scope`` with its own short-lived
        # connection scope, so the pool is never touched there; the guard is
        # the production path's own refusal of a handle-less call without a
        # pool.
        async with self._pool.acquire() as conn:
            await conn.begin()
            tx = _MysqlTransaction(conn)
            ops = MysqlAgentIdentityOps(conn)
            try:
                yield ops
            except BaseException as exc:
                if _agent_identity_is_transaction_fatal(exc):
                    # 1213 (deadlock) / 1205 (lock wait timeout) / 1020: the
                    # server already rolled the whole transaction back, so
                    # this repository's savepoints are gone. Mark them fatal
                    # through the MORPHEUS runner's mark so an enclosing
                    # savepoint scope skips its ``ROLLBACK TO SAVEPOINT``
                    # (which would fail with 1305 and REPLACE this error) and
                    # the ORIGINAL exception propagates untouched — the same
                    # contract O04-FIX13c states for the audit chain.
                    _mark_agent_identity_savepoint_fatal(tx)
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()
            finally:
                # ``GET_LOCK`` is session-scoped, so every fence lock this
                # call took is released on THIS connection before it goes
                # back to the pool — after the commit (or rollback) decided
                # the outcome, so the lock outlives the critical section it
                # guarded. ``_MysqlTransaction``'s own release hook covers
                # the locks registered through ``hold_named_lock``; this
                # drains the ones the fence took directly.
                await _release_agent_identity_locks(ops)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """The engine's fence for a cap-checked critical section.

        InnoDB's REPEATABLE READ does not serialize writers, so the critical
        section takes a MySQL named session lock (``GET_LOCK``), keyed by the
        fence key, and holds it until the surrounding transaction ends. The
        lock name is deterministic and fits the engine's 64-character limit.
        A lock that could not be taken inside the bound is a typed conflict,
        never a silent pass: the critical section it guards would not be
        serialized.

        Ownership. Inside a caller's transaction the lock is registered with
        the transaction (``hold_named_lock``), which releases it on commit or
        rollback; a lock the transaction already holds is not taken again,
        because ``GET_LOCK`` counts re-acquisitions and a single release
        would leave it held. On a handle-less call the call scope owns it.

        Snapshot caveat. The fence orders writers; it does not refresh a read
        view. A caller that already read inside its own REPEATABLE READ
        transaction before this call has a snapshot older than the fence, so
        the count checks may not see rows committed meanwhile. Callers that
        need the ceilings to hold must make the repository call before any
        other read in the transaction.
        """
        lock_name = _mysql_agent_identity_fence_lock_name(key)
        tx = getattr(ops, "tx", None)
        if tx is not None and tx.named_lock_held(lock_name):
            return
        if lock_name in ops.fence_locks:
            return
        acquired = await ops.scalar("SELECT GET_LOCK(%s, %s)", lock_name, 10)
        if int(acquired or 0) != 1:
            raise AgentIdentityConflict("the agent identity write fence could not be taken")
        if tx is not None:
            tx.hold_named_lock(lock_name)
        else:
            ops.fence_locks.add(lock_name)

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-creation write; the duplicate-key error decides the conflict.

        A plain ``INSERT``: a fresh row stores and returns ``True``; the
        primary key refusing it (duplicate-key 1062) returns ``False``. The
        failed statement leaves the surrounding transaction intact, so the
        caller maps ``False`` to the typed duplicate. Every other error
        surfaces untouched. ``INSERT IGNORE`` is never used (it would hide
        unrelated errors) and no decision reads an affected-row count.
        """
        placeholders = ", ".join("?" for _ in IDENTITY_COLUMNS)
        try:
            await ops.execute(
                f"INSERT INTO {IDENTITY_TABLE} ({', '.join(IDENTITY_COLUMNS)}) VALUES ({placeholders})",
                *(params[column] for column in IDENTITY_COLUMNS),
            )
        except Exception as exc:  # noqa: BLE001 - classified below
            if _is_unique_violation(exc):
                return False
            raise
        return True

    async def _insert_nonce(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-use nonce claim; the primary key decides first use vs replay.

        A plain ``INSERT`` into the ``(agent_id, nonce)`` primary key: stored
        returns ``True``, duplicate-key (1062) returns ``False`` (a replay).
        The decision is the database's, atomic across racers.
        """
        try:
            await ops.execute(
                f"INSERT INTO {NONCE_TABLE} (agent_id, nonce, first_seen_at, expires_at) VALUES (?, ?, ?, ?)",
                params["agent_id"],
                params["nonce"],
                params["first_seen_at"],
                params["expires_at"],
            )
        except Exception as exc:  # noqa: BLE001 - classified below
            if _is_unique_violation(exc):
                return False
            raise
        return True


async def _ensure_mysql_audit_actor_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Replay the audit-actor migration for an existing database.

    Fresh databases get the column from ``_DDL_MEMORY_AUDIT_CHAIN``;
    upgraded ones gain it here. Error 1060 (duplicate column) is the
    already-applied signal and is swallowed, matching the 0081 contract.
    MariaDB passes its own directory (its twin file is DDL-identical).
    """
    from pathlib import Path as _Path

    directory = _Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0085_memory_audit_actor.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if not statement:
                continue
            try:
                await cursor.execute(statement)
            except Exception as exc:
                if _mysql_errno(exc) == 1060:
                    continue
                raise


async def _ensure_mysql_agent_identity_schema(conn: Any) -> None:
    """Provision the three agent-identity tables on first open."""
    async with conn.cursor() as cursor:
        for ddl in (
            _DDL_AGENT_IDENTITIES,
            _DDL_AGENT_IDENTITY_KEY_HISTORY,
            _DDL_AGENT_IDENTITY_NONCES,
        ):
            await cursor.execute(ddl)


async def _ensure_mysql_pinakes_lock_schema(conn: Any) -> None:
    """No-op: MySQL/MariaDB shared locks use GET_LOCK/RELEASE_LOCK, not a table."""
    return None


async def _ensure_mysql_source_intake_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Apply the replay-safe source-intake table migration on startup."""
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0089_source_intake.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if statement:
                await cursor.execute(statement)


async def _ensure_mysql_compiled_audit_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0094_pinakes_compiled_audit.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        await cursor.execute(sql)


async def _ensure_mysql_retrieval_weight_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Provision the replay-safe MySQL-family retrieval-weight schema."""
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0092_retrieval_weight.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if statement:
                await cursor.execute(statement)


async def _ensure_mysql_version_group_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Give ``memory_versions`` its ``group_id`` column on an existing database.

    Fresh databases get the column and ``idx_mv_group`` from
    ``_DDL_MEMORY_VERSIONS``. A database created before the column existed
    gains both here, each from its own ``information_schema`` probe. Versions
    taken before the column existed keep no group, because the group they were
    taken under is not known; no recorded group is ever rewritten.
    """
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0097_memory_versions_group.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if statement:
                await cursor.execute(statement)


_MODIFY_IDENTIFIER = re.compile(r"MODIFY COLUMN (\w+) VARCHAR\(\d+\) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
#: A character column as ``SHOW CREATE TABLE`` prints it, up to its attributes.
_CHARACTER_COLUMN = re.compile(
    r"\s*`(?P<name>[^`]+)` (?P<type>varchar\(\d+\))(?: CHARACTER SET (?P<charset>\w+))?(?: COLLATE \w+)?(?P<rest>.*?),?$",
    re.IGNORECASE,
)


def _identifier_columns(directory_name: str = "migrations_mysql") -> dict[str, tuple[str, ...]]:
    """The table and column pairs migration 0099 changes, read from its file."""
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0099_identifier_collation.sql").read_text(encoding="utf-8")
    pairs: dict[str, tuple[str, ...]] = {}
    for statement in map(_strip_leading_comments, _split_mysql_statements(sql)):
        table = re.match(r"ALTER TABLE (\w+)", statement)
        if table:
            pairs[table.group(1)] = tuple(_MODIFY_IDENTIFIER.findall(statement))
    return pairs


#: Deletion requests that still have a sweep, a restore or a final deletion ahead.
#: ``confirmed`` is among them: a sweep that failed verification leaves its
#: request there with rows already soft-deleted.
_OPEN_DELETION_STATUSES = ("requested", "confirmed", "sweep_verifying", "soft_deleted", "hard_deleting")


async def _refuse_open_case_variant_deletions(cursor: Any, *, converted: bool = False) -> None:
    """Refuse the collation change while an open deletion request covers names it would tell apart.

    Under the earlier collation a request also covers the rows of names that
    differ from its target only in case or accents. After the change no sweep,
    restore or final deletion of that request would find them. Every row the
    request covers today counts, whether it is live or was soft-deleted at any
    time, because the final deletion takes all of them. Every owner table is
    looked at, also one that an interrupted run has converted already.
    """
    from mnemos.persistence.worker_lifecycle import _OWNER_TABLES, _table_fence

    def covered(column: str, target: str) -> tuple[str, str]:
        """The earlier match, and the exact one, of a row name against a request target."""
        loose = (
            f"CONVERT({column} USING utf8mb4) COLLATE utf8mb4_unicode_ci = "
            f"CONVERT({target} USING utf8mb4) COLLATE utf8mb4_unicode_ci"
        )
        exact = (
            f"CONVERT({column} USING utf8mb4) COLLATE utf8mb4_bin = CONVERT({target} USING utf8mb4) COLLATE utf8mb4_bin"
        )
        return loose, exact

    statuses = ", ".join(f"'{status}'" for status in _OPEN_DELETION_STATUSES)
    found: set[str] = set()
    for table, owner in _OWNER_TABLES:
        owner_loose, owner_exact = covered(f"`{table}`.`{owner}`", "r.target_user_id")
        space_loose, space_exact = covered(f"`{table}`.namespace", "r.target_namespace")
        # The replica exclusion is the sweeps' own: they never take a replica.
        await cursor.execute(
            f"SELECT DISTINCT r.id FROM deletion_requests r JOIN `{table}` ON {owner_loose} "
            f"AND (r.target_namespace IS NULL OR {space_loose}) "
            f"WHERE r.status IN ({statuses}){_table_fence(table)} "
            f"AND NOT ({owner_exact} AND (r.target_namespace IS NULL OR {space_exact}))"
        )
        found.update(_as_text(row[0]) for row in await cursor.fetchall())
    if found:
        raise RuntimeError(
            f"open deletion requests cover names that differ only in case ({', '.join(sorted(found))}); identifiers "
            "become case-sensitive with migration 0099 and these requests could not be restored or completed. "
            + (
                "They became open while the collation was being changed, so a process of the previous version was "
                "still running. Stop every old server and deletion worker, restore the backup taken before the "
                "upgrade, and upgrade again"
                if converted
                else "Cancel, restore or complete them with the previous version, then upgrade. "
                "No collation was changed"
            )
        )


#: Local references follow the spelling of the parent during conversion.
_UNKEYED_MEMORY_REFERENCES = {
    "kg_triples": "memory_id",
    "memories": "consolidated_into",
    "consultation_memory_refs": "memory_id",
    "memory_compression_queue": "memory_id",
    "morpheus_extract_failures": "memory_id",
    "morpheus_extract_run_memories": "memory_id",
    "pinakes_record_sources": "source_memory_id",
}
#: Historical and remote spellings are independent of any current local row.
_JOURNAL_KEYS = {"federation_changes": "memory_id", "federation_receive_state": "remote_id"}

_MEMORY_KEY_TABLES = (
    *_UNKEYED_MEMORY_REFERENCES,
    *_JOURNAL_KEYS,
    "memory_acl",
    "memory_archive",
    "memory_branches",
    "memory_compressed_variants",
    "memory_compression_candidates",
    "memory_embedding_models",
    "memory_embeddings",
    "memory_tags",
    "memory_versions",
    "session_memory_injections",
)

#: Foreign keys taken down for a collation change, kept until they are back.
_PENDING_KEYS_TABLE = "mnemos_pending_foreign_keys"


async def _ensure_mysql_key_collation(conn: Any) -> None:
    """Make memory ids and branch names compare case-sensitively.

    Covers ``memories.id``, the branch names, every column that a foreign
    key ties to ``memories.id`` and the columns that name a memory without
    one (graph rows, consolidation pointers). Neither engine changes the collation of a
    keyed column while the key stands (MariaDB refuses even with key checks
    off), so the keys are taken down and put back. Their definitions are stored
    first, and an interrupted start restores them on the next one.
    """
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT TABLE_NAME, COLUMN_NAME, CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA = DATABASE() AND REFERENCED_TABLE_NAME = 'memories' AND REFERENCED_COLUMN_NAME = 'id'"
        )
        references = [tuple(_as_text(value) for value in row) for row in await cursor.fetchall()]
        wanted = {("memories", "id"), ("memory_versions", "memory_id"), ("memory_versions", "branch")}
        wanted |= {("memory_branches", "memory_id"), ("memory_branches", "name")}
        wanted |= {(table, column) for table, column, _ in references}
        wanted.update(_UNKEYED_MEMORY_REFERENCES.items(), _JOURNAL_KEYS.items())
        # Keys an interrupted run took down are no longer listed above.
        wanted |= {(table, column) for table, _, column, _, _ in await _stored_memory_keys(cursor)}
        tables = ", ".join(["%s"] * len(_MEMORY_KEY_TABLES))
        await cursor.execute(
            "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
            f"AND TABLE_NAME IN ({tables}) "
            "AND COLLATION_NAME IS NOT NULL AND RIGHT(COLLATION_NAME, 4) <> '_bin' "
            "ORDER BY TABLE_NAME, ORDINAL_POSITION",
            _MEMORY_KEY_TABLES,
        )
        pending: dict[str, list[str]] = {}
        for row in await cursor.fetchall():
            table, column = _as_text(row[0]), _as_text(row[1])
            if (table, column) in wanted:
                pending.setdefault(table, []).append(column)
        if pending:
            unknown = sorted({table for table, _, _ in references} - set(_MEMORY_KEY_TABLES))
            if unknown:
                raise RuntimeError(
                    f"cannot make memory ids case-sensitive: foreign keys of {', '.join(unknown)} reference "
                    "memories.id. Drop them, start the server once, then add them again"
                )
            await _take_down_memory_keys(cursor, pending, references)
            await _match_memory_key_spelling(cursor, pending)
            if "remote_id" in pending.get("federation_receive_state", ()):
                from mnemos.persistence.federation_journal import preserve_mysql_receive_state

                await preserve_mysql_receive_state(cursor)
            await cursor.execute("SET SESSION foreign_key_checks = 0")
            try:
                for table, columns in pending.items():
                    await cursor.execute(f"SHOW CREATE TABLE `{table}`")
                    lines = _as_text((await cursor.fetchone())[1]).splitlines()
                    table_charset = re.search(r"DEFAULT CHARSET=(\w+)", lines[-1])
                    stated = {m.group("name"): m for m in map(_CHARACTER_COLUMN.match, lines) if m}
                    modifications = []
                    for column in columns:
                        found = stated.get(column)
                        charset = found and (found.group("charset") or (table_charset and table_charset.group(1)))
                        # The MariaDB schema keeps ids in ascii; each column keeps its character set.
                        if charset not in ("utf8mb4", "ascii"):
                            raise RuntimeError(f"{table}.{column} is not a utf8mb4 or ascii column; startup is refused")
                        modifications.append(
                            f"MODIFY COLUMN `{column}` {found.group('type')} CHARACTER SET {charset} COLLATE {charset}_bin"
                            + found.group("rest")
                        )
                    await cursor.execute(f"ALTER TABLE `{table}` " + ", ".join(modifications))
            finally:
                await cursor.execute("SET SESSION foreign_key_checks = 1")
        await _restore_memory_keys(cursor)


async def _recover_mysql_replica_conversion(conn: Any, settings: Any) -> None:
    """Recover receive groups staged by an earlier release candidate."""
    from mnemos.persistence.federation_journal import recover_mysql_staged_receive_state

    nats_peers = getattr(getattr(settings, "federation", None), "nats_peers", ())
    configured_peers = [peer.name.strip() for peer in nats_peers]
    tx = _MysqlTransaction(conn)
    try:
        async with conn.cursor() as cursor:
            await recover_mysql_staged_receive_state(cursor, configured_peers)
        await tx.commit()
    except BaseException:
        await tx.rollback()
        raise


async def _take_down_memory_keys(cursor: Any, pending: dict[str, list[str]], references: list[tuple[str, ...]]) -> None:
    """Store, then drop, each foreign key to ``memories.id`` that a change touches."""
    affected = [
        (table, constraint)
        for table, column, constraint in references
        if "id" in pending.get("memories", ()) or column in pending.get(table, ())
    ]
    if not affected:
        return
    await _begin_mysql_collation_change(cursor)
    columns = {(table, constraint): column for table, column, constraint in references}
    for table, constraint in affected:
        await cursor.execute(
            "SELECT DELETE_RULE, UPDATE_RULE FROM information_schema.REFERENTIAL_CONSTRAINTS "
            "WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = %s AND CONSTRAINT_NAME = %s",
            (table, constraint),
        )
        delete_rule, update_rule = (_as_text(value) for value in await cursor.fetchone())
        await cursor.execute(
            f"REPLACE INTO {_PENDING_KEYS_TABLE} VALUES (%s, %s, %s, %s, %s)",
            (table, constraint, columns[(table, constraint)], delete_rule, update_rule),
        )
        await cursor.execute("COMMIT")
        await cursor.execute(f"ALTER TABLE `{table}` DROP FOREIGN KEY `{constraint}`")


async def _match_memory_key_spelling(cursor: Any, pending: dict[str, list[str]]) -> None:
    """Rewrite references that name a row in another case to that row's spelling.

    Runs while the old collation still matches them, so none of them loses its
    row when the comparison becomes exact.
    """
    if "branch" in pending.get("memory_versions", ()):
        await cursor.execute(
            "UPDATE memory_versions v JOIN memory_branches b ON b.memory_id = v.memory_id AND b.name = v.branch "
            "SET v.branch = b.name WHERE BINARY v.branch <> BINARY b.name"
        )
    if "consolidated_into" in pending.get("memories", ()):
        await cursor.execute(
            "UPDATE memories c JOIN memories m ON m.id = c.consolidated_into SET c.consolidated_into = m.id "
            "WHERE BINARY c.consolidated_into <> BINARY m.id"
        )
    for table, columns in pending.items():
        column = _UNKEYED_MEMORY_REFERENCES.get(table, "id" if table == "memory_archive" else "memory_id")
        if table == "memories" or table in _JOURNAL_KEYS or column not in columns:
            continue
        await cursor.execute(
            f"UPDATE `{table}` c JOIN memories m ON m.id = c.`{column}` SET c.`{column}` = m.id "
            f"WHERE BINARY c.`{column}` <> BINARY m.id"
        )


async def _begin_mysql_collation_change(cursor: Any) -> None:
    """The existing key recovery table also marks an unfinished identifier conversion."""
    await cursor.execute(
        f"CREATE TABLE IF NOT EXISTS {_PENDING_KEYS_TABLE} (table_name VARCHAR(64) NOT NULL, "
        "constraint_name VARCHAR(64) NOT NULL, column_name VARCHAR(64) NOT NULL, delete_rule VARCHAR(32) NOT NULL, "
        "update_rule VARCHAR(32) NOT NULL, PRIMARY KEY (table_name, constraint_name)) "
        "DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )


async def _mysql_collation_pending(cursor: Any) -> bool:
    await cursor.execute(
        "SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
        (_PENDING_KEYS_TABLE,),
    )
    return bool(await cursor.fetchall())


async def _stored_memory_keys(cursor: Any) -> list[tuple[str, ...]]:
    """Foreign keys taken down and not yet put back."""
    if not await _mysql_collation_pending(cursor):
        return []
    await cursor.execute(
        f"SELECT table_name, constraint_name, column_name, delete_rule, update_rule FROM {_PENDING_KEYS_TABLE}"
    )
    return [tuple(_as_text(value) for value in row) for row in await cursor.fetchall()]


async def _restore_memory_keys(cursor: Any) -> None:
    """Put back the stored foreign keys, then remove their record."""
    stored = await _stored_memory_keys(cursor)
    if not stored:
        return
    await cursor.execute("SET SESSION foreign_key_checks = 0")
    try:
        for table, constraint, column, delete_rule, update_rule in stored:
            await cursor.execute(
                "SELECT 1 FROM information_schema.REFERENTIAL_CONSTRAINTS "
                "WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = %s AND CONSTRAINT_NAME = %s",
                (table, constraint),
            )
            if not await cursor.fetchone():
                await cursor.execute(
                    f"ALTER TABLE `{table}` ADD CONSTRAINT `{constraint}` FOREIGN KEY (`{column}`) "
                    f"REFERENCES memories (id) ON DELETE {delete_rule} ON UPDATE {update_rule}"
                )
    finally:
        await cursor.execute("SET SESSION foreign_key_checks = 1")
    await cursor.execute(f"DROP TABLE {_PENDING_KEYS_TABLE}")


async def _ensure_mysql_identifier_collation(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Make tenant and principal identifiers compare case-sensitively.

    The tables default to a case-insensitive collation, under which two
    namespaces, owners or groups that differ only in case are one value to
    every visibility predicate. Only the table and column pairs named by
    migration ``0099_identifier_collation.sql`` are looked at: any other table
    in the database belongs to someone else. Columns already on a binary
    collation are left alone, so a migrated database runs no DDL. A binary
    collation only separates values a unique key used to merge, so the change
    cannot fail on existing rows.

    The new definition is the column's own, with nothing but the collation
    replaced, so its width, default, comment, visibility and checks stay as
    they are. A column that is not a plain ``utf8mb4`` ``VARCHAR``, or that a
    foreign key binds, is not changed, and startup is refused: these columns
    decide who reads a row, and they have to compare exactly. The collations in
    effect afterwards are read back from the server.
    """
    managed = _identifier_columns(directory_name)
    tables = ", ".join(["%s"] * len(managed))
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT c.TABLE_NAME, c.COLUMN_NAME, EXISTS (SELECT 1 FROM information_schema.KEY_COLUMN_USAGE k "
            "WHERE k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.REFERENCED_TABLE_NAME IS NOT NULL "
            "AND ((k.TABLE_NAME = c.TABLE_NAME AND k.COLUMN_NAME = c.COLUMN_NAME) "
            "OR (k.REFERENCED_TABLE_NAME = c.TABLE_NAME AND k.REFERENCED_COLUMN_NAME = c.COLUMN_NAME))) AS bound "
            "FROM information_schema.COLUMNS c "
            "JOIN information_schema.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME "
            "WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' "
            f"AND c.TABLE_NAME IN ({tables}) "
            "AND c.COLLATION_NAME IS NOT NULL AND RIGHT(c.COLLATION_NAME, 4) <> '_bin' "
            "ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION",
            tuple(managed),
        )
        pending: dict[str, dict[str, bool]] = {}
        for table, column, bound in await cursor.fetchall():
            table, column = _as_text(table), _as_text(column)
            if column in managed.get(table, ()):
                pending.setdefault(table, {})[column] = bool(bound)
        resuming = await _mysql_collation_pending(cursor)
        if pending:
            await _refuse_open_case_variant_deletions(cursor, converted=resuming)
            await _begin_mysql_collation_change(cursor)
        for table, columns in pending.items():
            await cursor.execute(f"SHOW CREATE TABLE `{table}`")
            lines = _as_text((await cursor.fetchone())[1]).splitlines()
            table_charset = re.search(r"DEFAULT CHARSET=(\w+)", lines[-1])
            stated = {m.group("name"): m for m in map(_CHARACTER_COLUMN.match, lines) if m}
            modifications = []
            for column, bound in columns.items():
                found = stated.get(column)
                charset = found and (found.group("charset") or (table_charset and table_charset.group(1)))
                if bound or charset != "utf8mb4" or " GENERATED ALWAYS " in f" {found.group('rest')} ".upper():
                    _LOG.warning(
                        "%s.%s was not changed: its definition is not the one migration 0099 expects",
                        table,
                        column,
                    )
                    continue
                modifications.append(
                    f"MODIFY COLUMN `{column}` {found.group('type')} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"
                    + found.group("rest")
                )
            if modifications:
                await cursor.execute(f"ALTER TABLE `{table}` " + ", ".join(modifications))
        if pending or resuming:
            # The schema lock holds back other migrations only. A request made
            # by an old process during the change is reported now.
            await _refuse_open_case_variant_deletions(cursor, converted=True)
            await cursor.execute(
                "SELECT c.TABLE_NAME, c.COLUMN_NAME, EXISTS (SELECT 1 FROM information_schema.KEY_COLUMN_USAGE k "
                "WHERE k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.REFERENCED_TABLE_NAME IS NOT NULL "
                "AND ((k.TABLE_NAME = c.TABLE_NAME AND k.COLUMN_NAME = c.COLUMN_NAME) "
                "OR (k.REFERENCED_TABLE_NAME = c.TABLE_NAME AND k.REFERENCED_COLUMN_NAME = c.COLUMN_NAME))) AS bound "
                "FROM information_schema.COLUMNS c "
                "JOIN information_schema.TABLES t ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME "
                "WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE' "
                f"AND c.TABLE_NAME IN ({tables}) "
                "AND c.COLLATION_NAME IS NOT NULL AND RIGHT(c.COLLATION_NAME, 4) <> '_bin' "
                "ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION",
                tuple(managed),
            )
            left = sorted(
                f"{_as_text(table)}.{_as_text(column)}"
                for table, column, _bound in await cursor.fetchall()
                if _as_text(column) in managed.get(_as_text(table), ())
            )
            if left:
                raise RuntimeError(
                    f"identifier columns still compare case-insensitively: {', '.join(left)}. Give each a binary "
                    "utf8mb4 collation (ALTER TABLE ... MODIFY, dropping and re-creating any foreign key that "
                    "binds it, as in migration 0099_identifier_collation.sql), then start again"
                )
            if not await _stored_memory_keys(cursor):
                await cursor.execute("DROP TABLE mnemos_pending_foreign_keys")


def _as_text(value: Any) -> str:
    """``information_schema`` text, which some servers return as bytes."""
    return value.decode("utf-8") if isinstance(value, (bytes, bytearray)) else str(value)


async def _ensure_mysql_embedding_space_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Add the 0098 columns, index and triggers to a ``memory_embedding_models`` made by 0096."""
    await _ensure_mysql_columns(
        conn,
        "memory_embedding_models",
        {
            "vector_space": "vector_space VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL",
            "vector_dimension": "vector_dimension INT NULL",
            "attribution": (
                "attribution VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'recorded'"
            ),
        },
    )
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() "
            "AND TABLE_NAME = 'memory_embedding_models' AND INDEX_NAME = 'ix_memory_embedding_models_space'"
        )
        if not await cursor.fetchall():
            await cursor.execute(
                "CREATE INDEX ix_memory_embedding_models_space ON memory_embedding_models (vector_space)"
            )
        await cursor.execute("SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE()")
        present = {
            str(next(iter(row.values())) if isinstance(row, dict) else row[0]) for row in await cursor.fetchall()
        }
        directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
        sql = (directory / "0098_embedding_vector_space.sql").read_text(encoding="utf-8")
        for statement in map(_strip_leading_comments, _split_mysql_statements(sql)):
            match = re.match(r"CREATE TRIGGER (?:IF NOT EXISTS )?(\w+)", statement)
            if match and match.group(1) not in present:
                await cursor.execute(statement)


#: Seconds one process waits for another to finish the schema.
_SCHEMA_LOCK_TIMEOUT = 600


@asynccontextmanager
async def _mysql_schema_lock(conn: Any) -> AsyncIterator[None]:
    """Let one process at a time check and repair this database's schema.

    The checks and the statements that follow from them are separate, so two
    processes starting together could both decide to add the same object.
    ``GET_LOCK`` belongs to the session and is released on every way out.
    """
    name = "CONCAT('mnemos-schema:', LEFT(SHA2(DATABASE(), 256), 32))"
    async with conn.cursor() as cursor:
        await cursor.execute(f"SELECT GET_LOCK({name}, {_SCHEMA_LOCK_TIMEOUT}) AS acquired")
        row = await cursor.fetchone()
    acquired = next(iter(row.values())) if isinstance(row, dict) else row[0] if row else None
    if acquired != 1:
        raise RuntimeError("another process still holds the schema lock of this database; try again when it is done")

    async def release() -> None:
        async with conn.cursor() as cursor:
            await cursor.execute(f"SELECT RELEASE_LOCK({name})")
            await cursor.fetchall()

    try:
        yield
    except BaseException:
        # Report the schema error, not a release that failed because of it.
        try:
            await release()
        except Exception as release_error:
            _LOG.warning("schema lock not released after a failed check: %s", release_error)
        raise
    await release()


async def _ensure_mysql_schedule_store_schema(conn: Any, *, directory_name: str = "migrations_mysql") -> None:
    """Provision the replay-safe MySQL-family schedule-store schema."""
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / directory_name
    sql = (directory / "0093_pinakes_schedule_store.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if statement:
                await cursor.execute(statement)


# ── ACL DDL (memory_acl + delegated group-admin flag) ────────────────────────


_DDL_MEMORY_ACL = """
CREATE TABLE IF NOT EXISTS memory_acl (
    memory_id  VARCHAR(64)  NOT NULL,
    principal  VARCHAR(512) NOT NULL,
    perm       INT NOT NULL DEFAULT 4,
    granted_by VARCHAR(256),
    created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (memory_id, principal),
    KEY idx_memory_acl_principal (principal),
    CONSTRAINT fk_memory_acl_memory FOREIGN KEY (memory_id)
        REFERENCES memories(id) ON DELETE CASCADE,
    CONSTRAINT chk_memory_acl_principal CHECK (principal LIKE 'user:%' OR principal LIKE 'group:%'),
    CONSTRAINT chk_memory_acl_perm CHECK (perm >= 0 AND perm <= 7)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


async def _ensure_mysql_acl_schema(conn: Any, ddl: str | None = None) -> None:
    """Provision ``memory_acl`` and the ``user_groups.is_admin`` column.

    Mirrors ``migrations_mysql/0073_memory_acl.sql`` (and the MariaDB
    twin, which is DDL-identical): ``CREATE TABLE IF NOT EXISTS`` makes
    the whole table idempotent, and the delegated group-admin flag is
    backfilled through ``_ensure_mysql_columns``, an
    ``information_schema`` probe, because MySQL 8 has no
    ``ADD COLUMN IF NOT EXISTS`` (the same pattern 0065 and 0071 use).
    Runs after the OAuth ensure, which creates ``user_groups``.
    """
    async with conn.cursor() as cursor:
        await cursor.execute(ddl or _DDL_MEMORY_ACL)
    await _ensure_mysql_columns(
        conn,
        "user_groups",
        {"is_admin": "is_admin TINYINT(1) NOT NULL DEFAULT 0"},
    )


def _init_ddls(embedding_dim: int) -> list[str]:
    """Render the inline schema with the configured vector width."""
    vector_column = _VECTOR_COLUMN_TEMPLATE.format(embedding_dim=int(embedding_dim))
    return [ddl.replace("{vector_column}", vector_column) for ddl in _INIT_DDLS]


async def _ensure_mysql_model_registry_schema(conn: Any, *, mariadb: bool = False) -> None:
    """Provision the model-registry phase-2 shape on an existing database.

    New databases get the whole shape from ``_INIT_DDLS``; this helper brings
    a database created before the contract up to it. Every statement is
    replay-safe:

    * the five companion tables use ``CREATE TABLE IF NOT EXISTS``;
    * the ``model_registry`` columns are added through ``_ensure_mysql_columns``,
      an ``information_schema`` probe, because MySQL 8 has no ``ADD COLUMN IF
      NOT EXISTS`` (the same pattern 0065 and 0071 use). The ordered
      migration ``migrations_mysql/0077`` can therefore be replayed against an
      already-provisioned database without a duplicate-column error.

    ``mariadb=True`` swaps the ``curated_routing.rules`` declaration from
    ``JSON`` to ``LONGTEXT``: MariaDB has no JSON column type, and a table
    created with one there would not match the engine's own DDL.
    """
    await _ensure_mysql_columns(conn, "model_registry", dict(_MODEL_REGISTRY_PHASE2_COLUMNS))
    curated_ddl = _DDL_CURATED_ROUTING
    if mariadb:
        curated_ddl = curated_ddl.replace("rules      JSON         NOT NULL", "rules      LONGTEXT     NOT NULL")
    async with conn.cursor() as cursor:
        for ddl in (
            _DDL_MODEL_PRICES,
            _DDL_MODEL_REGISTRY_FIELD_OBS,
            _DDL_MODEL_BENCHMARKS,
            curated_ddl,
            _DDL_MODEL_REGISTRY_HEALTH,
            # ``_DDL_CURATED_ROUTING`` (in ``_INIT_DDLS``) also inserts this
            # via its ``;``-separated statements; this one covers a database
            # that already has the table from an earlier shape.
            _DDL_CURATED_ROUTING_SENTINEL,
        ):
            await cursor.execute(ddl)


_INIT_DDLS = [
    _DDL_MEMORIES,
    _DDL_MEMORY_TAGS,
    _DDL_MEMORY_EMBEDDING_MODELS,
    _DDL_EMBEDDING_STORE_CLAIM,
    _DDL_EMBEDDING_STORE_CLAIM_SEED,
    _DDL_DELETION_REQUESTS,
    _DDL_DELETION_LOG,
    _DDL_MEMORY_ARCHIVE,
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
    _DDL_PINAKES_RECORDS,
    _DDL_PINAKES_RECORD_CLAIMS,
    _DDL_PINAKES_RECORD_SOURCES,
    _DDL_MODEL_REGISTRY,
    _DDL_MODEL_REGISTRY_SYNC_LOG,
    _DDL_MODEL_PRICES,
    _DDL_MODEL_REGISTRY_FIELD_OBS,
    _DDL_MODEL_BENCHMARKS,
    _DDL_CURATED_ROUTING,
    _DDL_CURATED_ROUTING_SENTINEL,
    _DDL_MODEL_REGISTRY_HEALTH,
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
    _DDL_AGENT_IDENTITIES,
    _DDL_AGENT_IDENTITY_KEY_HISTORY,
    _DDL_AGENT_IDENTITY_NONCES,
]


async def _ensure_mysql_pinakes_slug_collation(conn: Any) -> None:
    """Bring pre-existing Pinakes slug and namespace columns in line with fresh installs."""
    tables = (
        "pinakes_review",
        "pinakes_review_rejections",
        "pinakes_records",
        "pinakes_record_claims",
        "pinakes_record_sources",
    )
    async with conn.cursor() as cursor:
        for table in tables:
            await cursor.execute(
                "SELECT COLLATION_NAME, (SELECT COLLATION_NAME FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = 'namespace') "
                "FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = 'slug'",
                (table, table),
            )
            row = await cursor.fetchone()
            if row is None:
                raise RuntimeError(f"Missing slug column in {table}")
            changes = []
            for column, size, collation in (("slug", 255, row[0]), ("namespace", 128, row[1])):
                if collation is None:
                    raise RuntimeError(f"Missing {column} column in {table}")
                if collation != "utf8mb4_bin":
                    changes.append(
                        f"MODIFY COLUMN {column} VARCHAR({size}) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"
                    )
            if changes:
                await cursor.execute(f"ALTER TABLE `{table}` " + ", ".join(changes))


async def _ensure_mysql_journal_tables(conn: Any) -> None:
    """Create the journal tables before converting their keys and seeding the outbox."""
    root = Path(__file__).resolve().parents[1] / "db_migrations"
    base = root / "migrations_mysql" / "0062_federation_journal.sql"
    async with conn.cursor() as cursor:
        for raw in _split_mysql_statements(base.read_text()):
            statement = _strip_leading_comments(raw)
            if statement.upper().startswith("CREATE TABLE"):
                await cursor.execute(statement)


async def _lock_mysql_journal_memories(cursor: Any) -> None:
    """Lock the full primary key range in the migration's repeatable-read transaction."""
    # The default driver cursor buffers the whole result. Keep each page
    # bounded, including a final short read that covers the end of the range.
    await cursor.execute("SELECT id FROM memories ORDER BY id LIMIT 1024 FOR UPDATE")
    while len(rows := await cursor.fetchall()) == 1024:
        await cursor.execute(
            "SELECT id FROM memories WHERE id > %s ORDER BY id LIMIT 1024 FOR UPDATE",
            (rows[-1][0],),
        )


async def _ensure_mysql_federation_journal(conn: Any, *, separate_embeddings: bool = False) -> None:
    """Provision the federation journal tables and triggers inline.

    Apply the journal tables and the current publication triggers to new
    and existing stores. MariaDB also journals separate embedding writes.
    """
    root = Path(__file__).resolve().parents[1] / "db_migrations"
    directory = root / ("migrations_mariadb" if separate_embeddings else "migrations_mysql")
    metadata = (
        "0074_federation_journal_no_embedding_compare.sql"
        if separate_embeddings else "0072_federation_journal_metadata_only.sql"
    )
    # Run the index and initial population statements after key conversion.
    # The exact NOT EXISTS check also seeds missing ids on a retry. Install only
    # the current triggers, including the separate MariaDB embedding triggers.
    statements = []
    seed = []
    for path in (root / "migrations_mysql" / "0062_federation_journal.sql", directory / metadata):
        for raw in _split_mysql_statements(path.read_text()):
            statement = _strip_leading_comments(raw)
            if statement.upper().startswith("INSERT INTO FEDERATION_CHANGES"):
                seed.append(statement)
            elif not statement.upper().startswith(("CREATE TABLE", "DROP TRIGGER", "CREATE TRIGGER")):
                statements.append(statement)
    current = directory / "0105_federation_publication_scope.sql"
    for raw in _split_mysql_statements(current.read_text()):
        statement = _strip_leading_comments(raw)
        statements.append(statement)
    async with conn.cursor() as cursor:
        await cursor.execute("SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA = DATABASE()")
        present = {row[0] for row in await cursor.fetchall()}
        for statement in statements:
            if statement == "SELECT id FROM memories FOR UPDATE":
                await _lock_mysql_journal_memories(cursor)
                for insert in seed:
                    await cursor.execute(insert)
                continue
            create = re.match(r"CREATE TRIGGER IF NOT EXISTS (\w+)", statement)
            drop = re.match(r"DROP TRIGGER IF EXISTS (\w+)", statement)
            if (create and create[1] in present) or (drop and drop[1] not in present):
                continue
            try:
                await cursor.execute(statement)
            except Exception as exc:
                # 1061: duplicate index (replay of 0062 / the inline index);
                # 1060: duplicate column (replay of the inline 0072 ALTER on
                # an already-provisioned node).
                if _mysql_errno(exc) == 1061 and "CREATE INDEX" in statement.upper():
                    continue
                if _mysql_errno(exc) == 1060 and "ALTER TABLE" in statement.upper():
                    continue
                raise


async def _ensure_mysql_federation_replica_health(conn: Any) -> None:
    """Apply ``migrations_mysql/0071_federation_replica_health.sql`` (M12 1/2).

    0071 is an ALTER-only upgrade file and MySQL has no ``ADD COLUMN IF NOT
    EXISTS`` (that is MariaDB syntax), so replaying it on an already-migrated
    database raises error 1060 (duplicate column). That one code is swallowed
    and every other error propagates — the same contract 0065 uses above.

    This is the path an *upgraded* database takes; a fresh one already gets
    the columns from ``_DDL_FEDERATION_PEERS`` and the inline ensure in
    ``open()``, so the ALTERs are a no-op there.
    """
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_mysql"
    sql = (directory / "0071_federation_replica_health.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            # Drop a leading header comment: aiomysql rejects multi-statement
            # text, and "-- header\n\nALTER ...;" is exactly that.
            statement = _strip_leading_comments(statement)
            try:
                await cursor.execute(statement)
            except Exception as exc:
                if _mysql_errno(exc) == 1060:
                    continue
                raise


async def _ensure_mysql_oauth_schema(conn: Any) -> None:
    """Provision OAuth tables on the node's existing MySQL-family connection.

    0065 is an ALTER-only upgrade file: MySQL has no
    ``ADD COLUMN IF NOT EXISTS``, so replaying it on an already-migrated
    database raises error 1060 (duplicate column). That one code is
    swallowed; every other error still propagates. Fresh installs get the
    same columns straight from 0052's CREATE TABLE, so the ALTERs are a
    no-op there.
    """
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_mysql"
    async with conn.cursor() as cursor:
        for name in ("0052_oauth_repository.sql", "0053_mcp_oauth.sql", "0065_api_keys_key_prefix.sql"):
            for statement in split_postgres_statements((directory / name).read_text(encoding="utf-8")):
                # Each of these files opens with a "-- migration: ..." header
                # block. aiomysql rejects multi-statement text, so without this
                # the first statement (`CREATE TABLE users ...` for 0052) never
                # ran and an upgraded database was left without it.
                statement = _strip_leading_comments(statement)
                try:
                    await cursor.execute(statement)
                except Exception as exc:
                    if _mysql_errno(exc) == 1060:
                        continue
                    raise


async def _ensure_mysql_federation_power_managed(conn: Any) -> None:
    """Apply ``migrations_mysql/0081_federation_peer_power_managed.sql``.

    Same contract as 0071's helper above: the ALTERs are replayed on every
    start, error 1060 (duplicate column) is the already-applied signal and is
    swallowed, and every other error propagates. A fresh database gets the
    columns from ``_DDL_FEDERATION_PEERS``, so the ALTERs are a no-op there.

    The file contains three ALTERs (``power_managed``, ``last_unreachable_at``,
    ``last_unreachable_reason``); the helper replays all three and swallows 1060
    for each, not just one.
    """
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_mysql"
    sql = (directory / "0081_federation_peer_power_managed.sql").read_text(encoding="utf-8")
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
            if not statement:
                continue
            try:
                await cursor.execute(statement)
            except Exception as exc:
                if _mysql_errno(exc) == 1060:
                    continue
                raise


# ── webhook DDL (item 5) ────────────────────────────────────────────────────


_DDL_WEBHOOK_SUBSCRIPTIONS = """
CREATE TABLE IF NOT EXISTS webhook_subscriptions (
    id              VARCHAR(64)   NOT NULL DEFAULT (UUID()),
    url             TEXT         NOT NULL,
    events          JSON         NOT NULL,
    secret          TEXT         NOT NULL,
    description     TEXT         NULL,
    owner_id        VARCHAR(256) NOT NULL DEFAULT 'default',
    namespace       VARCHAR(256) NOT NULL DEFAULT 'default',
    created         DATETIME(6)  NOT NULL DEFAULT NOW(6),
    revoked         TINYINT(1)   NOT NULL DEFAULT 0,
    revoked_at      DATETIME(6)  NULL,
    PRIMARY KEY (id),
    INDEX idx_webhook_subscriptions_owner (owner_id, namespace)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


_DDL_WEBHOOK_DELIVERIES = """
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id                VARCHAR(64)   NOT NULL DEFAULT (UUID()),
    subscription_id   VARCHAR(64)   NOT NULL,
    event_type        VARCHAR(256)  NOT NULL,
    payload           LONGTEXT      NOT NULL,
    payload_hash      VARCHAR(64)   NOT NULL,
    attempt_num       INT           NOT NULL DEFAULT 1,
    status            VARCHAR(32)   NOT NULL DEFAULT 'pending',
    response_status   INT           NULL,
    response_body     LONGTEXT      NULL,
    error             TEXT          NULL,
    scheduled_at      DATETIME(6)   NOT NULL DEFAULT NOW(6),
    delivered_at      DATETIME(6)   NULL,
    created           DATETIME(6)   NOT NULL DEFAULT NOW(6),
    lease_token       VARCHAR(64)   NULL,
    lease_expires_at  DATETIME(6)   NULL,
    writer_revision   INT           NOT NULL DEFAULT 1,
    status_updated_at DATETIME(6)   NOT NULL DEFAULT NOW(6),
    superseded        TINYINT(1)    NOT NULL DEFAULT 0,
    live_chain_key    VARCHAR(768)  GENERATED ALWAYS AS (
        CASE
            WHEN status IN ('pending', 'retrying') AND superseded = 0
            THEN CONCAT(subscription_id, '|', event_type, '|', payload_hash, '|', attempt_num)
            ELSE NULL
        END
    ) STORED,
    succeeded_chain_key VARCHAR(768) GENERATED ALWAYS AS (
        CASE
            WHEN status = 'succeeded'
            THEN CONCAT(subscription_id, '|', event_type, '|', payload_hash)
            ELSE NULL
        END
    ) STORED,
    PRIMARY KEY (id),
    -- RESTRICT not CASCADE: subscription_id feeds the STORED generated
    -- columns above, and MySQL forbids CASCADE/SET NULL/SET DEFAULT on a
    -- FK whose column is used in a generated-column expression (errno 1215).
    -- Subscriptions are soft-deleted via `revoked`, never hard-deleted, so
    -- this is a no-op in practice.
    CONSTRAINT fk_webhook_deliveries_subscription
        FOREIGN KEY (subscription_id) REFERENCES webhook_subscriptions(id) ON DELETE RESTRICT,
    -- Inline, not standalone CREATE INDEX IF NOT EXISTS: real MySQL 8 (as
    -- opposed to MariaDB) doesn't support IF NOT EXISTS on CREATE INDEX at
    -- all. CREATE TABLE IF NOT EXISTS already makes the whole table
    -- (including these) idempotent.
    KEY idx_webhook_deliveries_subscription (subscription_id, created),
    KEY idx_webhook_deliveries_pending (scheduled_at),
    KEY idx_webhook_deliveries_lease_expires_at (lease_expires_at),
    UNIQUE KEY uq_webhook_deliveries_live_chain_attempt (live_chain_key),
    UNIQUE KEY uq_webhook_deliveries_succeeded_chain (succeeded_chain_key)
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


_DDL_WEBHOOK_TRIGGERS = """
DROP TRIGGER IF EXISTS webhook_deliveries_set_status_updated_at;
CREATE TRIGGER webhook_deliveries_set_status_updated_at
BEFORE UPDATE ON webhook_deliveries
FOR EACH ROW
  SET NEW.status_updated_at = IF(OLD.status <> NEW.status, NOW(6), OLD.status_updated_at);

DROP TRIGGER IF EXISTS webhook_deliveries_enforce_succeeded_terminal;
CREATE TRIGGER webhook_deliveries_enforce_succeeded_terminal
BEFORE UPDATE ON webhook_deliveries
FOR EACH ROW
BEGIN
  IF OLD.status = 'succeeded' AND NEW.status <> 'succeeded' THEN
    SIGNAL SQLSTATE '45000'
      SET MESSAGE_TEXT = 'webhook_deliveries: cannot transition status away from succeeded';
  END IF;
END;
"""


async def _ensure_mysql_webhook_schema(conn: Any) -> None:
    """Provision webhook_subscriptions + webhook_deliveries and their
    triggers on first open.  Splits the SQL with ``_split_mysql_statements``
    so the trigger ``BEGIN ... END`` body survives intact.
    """
    async with conn.cursor() as cursor:
        for ddl in (
            _DDL_WEBHOOK_SUBSCRIPTIONS,
            _DDL_WEBHOOK_DELIVERIES,
            _DDL_WEBHOOK_TRIGGERS,
        ):
            for statement in _split_mysql_statements(ddl):
                await cursor.execute(_strip_leading_comments(statement))


# ── Pool factory ──────────────────────────────────────────────────────────────


async def create_mysql_pool(
    dsn: str,
    *,
    min_size: int | None = None,
    max_size: int | None = None,
    settings: Any = None,
) -> Any:
    """Create an aiomysql async connection pool for MNEMOS.

    ``dsn`` must be a ``mysql://user:pass@host:port/db`` URL.
    Pool sizing is driven by ``MNEMOS_MYSQL_POOL_MIN`` /
    ``MNEMOS_MYSQL_POOL_MAX`` env vars (or the ``min_size`` / ``max_size``
    keyword args, which take precedence).
    """
    try:
        import aiomysql
    except ImportError as exc:
        raise ImportError(
            "The MySQL persistence backend requires the 'aiomysql' package. "
            "Install it with: pip install 'mnemos-core[mysql]'"
        ) from exc

    _ensure_aiomysql_bytes_escape()

    kwargs = _parse_mysql_dsn(dsn)
    pool_min = min_size if min_size is not None else _env_int("MNEMOS_MYSQL_POOL_MIN", _DEFAULT_MYSQL_POOL_MIN)
    pool_max = max_size if max_size is not None else _env_int("MNEMOS_MYSQL_POOL_MAX", _DEFAULT_MYSQL_POOL_MAX)

    pool = await aiomysql.create_pool(
        minsize=pool_min,
        maxsize=pool_max,
        connect_timeout=_env_float("MNEMOS_MYSQL_CONNECT_TIMEOUT", 10.0),
        **kwargs,
    )
    return pool


# ── Transaction ───────────────────────────────────────────────────────────────


_MYSQL_ISOLATION_SQL: dict[str, str] = {
    "read_committed": "READ COMMITTED",
    "repeatable_read": "REPEATABLE READ",
    "serializable": "SERIALIZABLE",
}


class _MysqlTransaction:
    """Backend-neutral transaction wrapping an aiomysql connection."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self._closed = False
        self._named_locks: set[str] = set()
        self._savepoint_seq = 0
        # Import-scoped version-snapshot suppression (tx-object scope,
        # Postgres SET LOCAL semantics): dies with the transaction so a
        # CHARON import can never leak suppression into later writes.
        self._suppress_version_snapshot = False
        #: Restore the MariaDB session setting after a write that needs current locking reads.
        self.restore_snapshot_isolation = False

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def conn(self) -> Any:
        return self._conn

    def raw_connection(self) -> Any:
        """Driver-level connection for capabilities with no repository
        surface yet (NestableTransaction contract, F-06)."""
        return self._conn

    def named_lock_held(self, name: str) -> bool:
        return name in self._named_locks

    def hold_named_lock(self, name: str) -> None:
        self._named_locks.add(name)

    def _savepoint_rollback_marked(self) -> bool:
        """Whether the MORPHEUS runner marked this transaction's savepoints fatal.

        O04-FIX13c: a transaction-fatal audit error (server deadlock 1213 /
        lock wait timeout 1205 / ER_CHECKREAD 1020) already rolled the whole
        transaction back server-side, so the open savepoint no longer exists
        and ``ROLLBACK TO SAVEPOINT`` would fail with 1305 "SAVEPOINT does not
        exist", REPLACING the original error. The runner records the mark on
        the transaction object it handed out; consult it here so the
        savepoint's rollback step is skipped and the original error
        propagates untouched. Imported lazily to keep the persistence layer
        free of a domain-layer import at module load.
        """
        from mnemos.persistence.savepoint_state import savepoint_rollback_marked

        return savepoint_rollback_marked(self)

    async def _release_named_locks(self) -> None:
        if not self._named_locks:
            return
        async with self._conn.cursor() as cursor:
            for name in tuple(self._named_locks):
                await cursor.execute("SELECT RELEASE_LOCK(%s)", (name,))
        self._named_locks.clear()

    async def commit(self) -> None:
        if self._closed:
            return
        try:
            await self._conn.commit()
        finally:
            await self._release_named_locks()
            self._closed = True

    async def rollback(self) -> None:
        if self._closed:
            return
        try:
            await self._conn.rollback()
        finally:
            await self._release_named_locks()
            self._closed = True

    @asynccontextmanager
    async def savepoint(self) -> AsyncIterator["_MysqlTransaction"]:
        """Nested savepoint scope. InnoDB supports SAVEPOINT natively.

        Names are sequenced rather than reused: MySQL's ``ROLLBACK TO
        SAVEPOINT`` targets the most recent savepoint of a given name and
        silently drops every savepoint created after it, so a shared name
        would let an inner failure unwind an outer scope.

        Note ``RELEASE SAVEPOINT`` is NOT a commit -- it only discards the
        marker. The enclosing transaction still decides the outcome.
        """
        if self._closed:
            raise RuntimeError("cannot open a savepoint on a closed transaction")
        self._savepoint_seq += 1
        name = f"mnemos_sp_{self._savepoint_seq}"
        async with self._conn.cursor() as cursor:
            await cursor.execute(f"SAVEPOINT {name}")
        # Suppression is savepoint-scoped too: a seed helper can
        # suppress-then-insert inside a savepoint and the RELEASE
        # re-arms snapshots automatically, mirroring SQLite.
        saved_suppress = self._suppress_version_snapshot
        try:
            yield self
        except BaseException:
            self._suppress_version_snapshot = saved_suppress
            # O04-FIX13c: a transaction-fatal audit error (server deadlock
            # 1213 / lock wait timeout 1205 / ER_CHECKREAD 1020) already
            # rolled the WHOLE transaction back server-side, so this
            # savepoint no longer exists: ``ROLLBACK TO SAVEPOINT`` would
            # fail with 1305 "SAVEPOINT does not exist" and REPLACE the
            # original error the caller must surface. When the runner
            # marked this transaction fatal, skip the rollback-to step and
            # let the original exception propagate untouched.
            if self._savepoint_rollback_marked():
                raise
            async with self._conn.cursor() as cursor:
                await cursor.execute(f"ROLLBACK TO SAVEPOINT {name}")
                await cursor.execute(f"RELEASE SAVEPOINT {name}")
            raise
        else:
            self._suppress_version_snapshot = saved_suppress
            async with self._conn.cursor() as cursor:
                await cursor.execute(f"RELEASE SAVEPOINT {name}")


def _mysql_tx(tx: Transaction) -> _MysqlTransaction:
    if not isinstance(tx, _MysqlTransaction):
        raise TypeError("MySQL repositories require a _MysqlTransaction")
    return tx


# ── Boolean-mode full-text expression builder ─────────────────────────────────
#
# ``MATCH ... AGAINST (... IN BOOLEAN MODE)`` gives the characters ``+ - < > ( )
# ~ * " @`` a special meaning: they are search operators, not text. Binding raw
# user text to that expression therefore lets input punctuation change the
# meaning of the search — a hyphenated identifier is parsed as operators
# (``-`` is the NOT operator) and matches nothing, and unbalanced quotes or
# parentheses raise a syntax error instead of returning results.
#
# ``_boolean_fts_expression`` turns user text into a safe BOOLEAN MODE
# expression instead: the text is split on every non-alphanumeric character,
# the surviving word tokens are quoted as phrases and required terms, and
# nothing else from the input can survive as an operator. The result is
# bounded in length (``_BOOLEAN_FTS_MAX_TOKENS`` tokens, ``_BOOLEAN_FTS_MAX_CHARS``
# characters) so a pathological input cannot build an unbounded expression.
#
# Returns ``None`` when nothing indexable remains (empty, whitespace-only, or
# punctuation/operator-only input); callers fall back to a LIKE match on the
# original text, which is also where the InnoDB minimum-token-size and
# stopword behaviors land: a query whose every word is below
# ``innodb_ft_min_token_size`` or is a fulltext stopword produces no boolean
# term here and is served by the LIKE path on the original text.
#
# This mirrors the posture of the SQLite arm (``_fts5_plain_query``) and the
# Postgres arm (``plainto_tsquery``): user input is plain text, never a
# search expression.

#: Boolean-mode operators the builder must never let through as operators.
#: They are dropped from the token stream (never interpreted, never emitted).
_BOOLEAN_FTS_OPERATORS = frozenset('+->()~*"@<')
#: Word characters kept when splitting user text into tokens.
_BOOLEAN_FTS_WORD_RE = re.compile(r"[0-9A-Za-z]+")
#: Upper bound on emitted tokens (phrase + required terms), so the expression
#: stays bounded no matter how large the input is.
_BOOLEAN_FTS_MAX_TOKENS = 32
#: Upper bound on the emitted expression's characters.
_BOOLEAN_FTS_MAX_CHARS = 512
#: Characters one token's emitted pair adds beyond the token itself: the two
#: ``"`` around the quoted phrase and the ``+`` before the required term. A
#: single token's whole expression is ``"token" +token`` —
#: ``2 * len(token) + _BOOLEAN_FTS_TOKEN_OVERHEAD`` characters (the pairs are
#: separated by one space only when more than one token is emitted) — so a
#: token can never be emitted whole unless it fits inside
#: ``_BOOLEAN_FTS_MAX_CHARS`` under that accounting.
_BOOLEAN_FTS_TOKEN_OVERHEAD = 4
#: Largest single token the emitted expression can carry: the token appears
#: twice (quoted phrase + required term), so ``2 * len + overhead`` is the
#: expression's length for one token.
_BOOLEAN_FTS_MAX_TOKEN_CHARS = (_BOOLEAN_FTS_MAX_CHARS - _BOOLEAN_FTS_TOKEN_OVERHEAD) // 2


def _boolean_fts_expression(query: str) -> str | None:
    """Build a safe BOOLEAN MODE expression from raw user text, or ``None``.

    The input is split into alphanumeric word tokens; every other character —
    including every BOOLEAN MODE operator character — is dropped, so no input
    can act as an operator and no input can break the expression syntax. The
    tokens are emitted as one quoted phrase (adjacency-sensitive ranking) plus
    the same tokens as individual required terms (``+token``), so a row that
    carries the words in a different order still matches. The expression is
    bounded: at most ``_BOOLEAN_FTS_MAX_TOKENS`` tokens, every emitted token at
    most ``_BOOLEAN_FTS_MAX_TOKEN_CHARS`` characters, and the emitted
    expression at most ``_BOOLEAN_FTS_MAX_CHARS`` characters. An oversized
    token is truncated to the largest size that fits; a token that cannot fit
    inside the bound at all is dropped.

    Returns ``None`` when no token survives (empty/whitespace/punctuation-only
    input, or an input whose tokens were all dropped by the length bound);
    callers fall back to a LIKE match on the original text.
    """
    if not isinstance(query, str):
        return None
    tokens = _BOOLEAN_FTS_WORD_RE.findall(query)
    if not tokens:
        return None
    # Bound the token count before building anything.
    tokens = tokens[:_BOOLEAN_FTS_MAX_TOKENS]
    # Bound each token too. The emitted pair for one token is ``"token" +token``
    # — twice the token plus the overhead — so a token that cannot fit inside
    # the expression bound even alone would carry the expression past it: the
    # trailing-pair trim below never removes the last pair. Truncate an
    # oversized token to the largest size that fits; drop a token that cannot
    # fit at all (only possible when the bound is too small to carry a pair).
    bounded: list[str] = []
    for token in tokens:
        if len(token) > _BOOLEAN_FTS_MAX_TOKEN_CHARS:
            token = token[:_BOOLEAN_FTS_MAX_TOKEN_CHARS]
        # Not redundant with the truncation above: a token that cannot fit
        # inside the expression bound even on its own would carry the whole
        # expression past it (the trailing-pair trim never removes the last
        # pair). Under the shipped constants every truncated token fits, so
        # this drop is only reachable when the bound is too small to carry a
        # pair at all; it is pinned by the bound-by-construction test.
        if not token or len(token) * 2 + _BOOLEAN_FTS_TOKEN_OVERHEAD > _BOOLEAN_FTS_MAX_CHARS:
            continue
        bounded.append(token)
    if not bounded:
        return None
    parts: list[str] = []
    seen: set[str] = set()
    for token in bounded:
        if token in seen:
            continue
        seen.add(token)
        parts.append('"' + token + '"')
        parts.append("+" + token)
    if not parts:
        return None
    phrase = " ".join(parts)
    # Bound the expression's length too: drop TRAILING term pairs until it
    # fits. Trailing-only is deliberate: the phrase is adjacency-ranked, so
    # dropping a leading token would destroy the ordered semantics the phrase
    # exists to provide, while dropping from the tail keeps the leading
    # (most relevant) tokens intact. Every surviving token fits inside the
    # bound on its own (the pre-pass above), so this loop always converges
    # while more than one pair remains. If the bound is ever too small to
    # carry even the last pair, the loop would stop with an over-long phrase,
    # so the final length is checked explicitly: an over-long remainder is
    # dropped and the request falls back to the LIKE match on the original
    # text. The bound then holds by construction, not by constant arithmetic.
    while len(phrase) > _BOOLEAN_FTS_MAX_CHARS and len(parts) > 2:
        parts = parts[:-2]
        phrase = " ".join(parts)
    if not parts or len(phrase) > _BOOLEAN_FTS_MAX_CHARS:
        return None
    return phrase


def _like_contains_pattern_mysql(text: str) -> str:
    """``%text%`` with LIKE metacharacters escaped (use with ``ESCAPE '\\'``).

    A user query of ``%`` or ``_`` must match those characters literally, not
    every row. MySQL's default backslash escapes apply, so ``\\`` is escaped
    first, then ``%`` and ``_``.
    """
    escaped = str(text).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


# ── Memory repository ─────────────────────────────────────────────────────────


class MysqlMemoryRepository(
    EmbeddingModelMixin,
    VersionSnapshotMixin,
    MemoryLineagePortabilityMixin,
    SupersessionMixin,
    HotSearchMixin,
    MemoryRepository,
):
    """MySQL 9.0+ implementation of the MNEMOS memory repository.

    Vector search uses ``VEC_DISTANCE_COSINE`` (MySQL 9.0) and requires
    a ``VECTOR(n)`` column on the ``memories`` table.  FTS uses MySQL's
    built-in ``FULLTEXT INDEX`` with ``MATCH … AGAINST … IN BOOLEAN MODE``.
    """

    _VECTOR_TEXT = "FROM_VECTOR(m.embedding)"

    _expected_embedding_dim: int | None = _DEFAULT_EMBEDDING_DIM

    #: (table, column) the live-width read inspects. MySQL keeps embeddings
    #: inline on ``memories.embedding``; MariaDB overrides this to its join
    #: table (mirroring ``MariadbBackend._embedding_column_target``).
    _embedding_column_target: tuple[str, str] = ("memories", "embedding")

    async def embedding_column_dim(self, tx: Transaction) -> int | None:
        """The live width of this backend's embedding column.

        ``information_schema.COLUMNS.COLUMN_TYPE`` reports ``VECTOR(n)``
        (MySQL) or the MariaDB join-table column; the shared schema reader
        parses the width. The table/column target is a class attribute so
        MariaDB can point the same read at ``memory_embeddings``.
        """
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        table, column = self._embedding_column_target
        return await read_mysql_embedding_column_dim(tx.conn, table, column)

    def _require_dim(self, embedding: Sequence[float], op: str) -> None:
        expected = self._expected_embedding_dim
        if expected is None:
            return
        actual = len(embedding)
        if actual != expected:
            raise ValueError(
                f"MySQL embedding dim mismatch on {op}: got {actual}-D vector "
                f"but the configured MNEMOS_EMBEDDING_DIM is {expected}. The "
                f"embedding endpoint may have been switched to a different "
                f"model. Verify INFERENCE_EMBED_HOST / model selection and "
                f"either restart with the matching MNEMOS_EMBEDDING_DIM or "
                f"swap the embedding endpoint back to the model the DB was "
                f"sized for."
            )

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
        # Format embedding as MySQL TO_VECTOR literal; NULL when absent.
        # Inlining it in the INSERT keeps the vector co-transactional
        # with the row — semantic_search sees it immediately.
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
                        embedding, created, updated
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        TO_VECTOR(%s),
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
                        vec_literal,
                        created,
                        updated,
                    ),
                )
                inserted = bool(cursor.rowcount)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        if not inserted:
            return "INSERT 0 0"
        await self._snapshot_created_memory(tx, memory_id=memory_id, content=content)
        return "INSERT 0 1"

    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, content, content_hash, category, subcategory, metadata, quality_rating,
                       compressed_content, verbatim_content, owner_id, namespace,
                       permission_mode, source_model, source_provider, source_session,
                       source_agent, group_id, created, updated, archived_at, deleted_at,
                       (SELECT MAX(v.version_num) FROM memory_versions v
                         WHERE v.memory_id = memories.id AND v.branch = 'main'
                           AND v.deleted_at IS NULL) AS pinakes_version
                  FROM memories
                 WHERE id = %s AND deleted_at IS NULL
                """,
                (memory_id,),
            )
            return await _fetchone_dict(cursor)

    async def replace_memory_tags(
        self,
        tx: Transaction,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        async with tx.conn.cursor() as cursor:
            where = ["m.id = %s", "m.deleted_at IS NULL"]
            params: list[Any] = [memory_id]
            if visibility is not None:
                clause, vis_params = _render_visibility(visibility, table_alias="m")
                if clause:
                    where.append(clause)
                    params.extend(vis_params)
            await cursor.execute(
                "SELECT m.id FROM memories m WHERE " + " AND ".join(where) + " FOR UPDATE",
                tuple(params),
            )
            if await cursor.fetchone() is None:
                return False
            await cursor.execute("DELETE FROM memory_tags WHERE memory_id = %s", (memory_id,))
            if tags:
                await cursor.executemany(
                    "INSERT INTO memory_tags (memory_id, tag) VALUES (%s, %s)",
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
        placeholders = ", ".join(["%s"] * len(memory_ids))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT memory_id, tag FROM memory_tags WHERE memory_id IN ({placeholders}) ORDER BY memory_id, tag",
                list(memory_ids),
            )
            rows = await _fetch_all_dicts(cursor)
        result = {memory_id: [] for memory_id in memory_ids}
        for row in rows:
            result.setdefault(row["memory_id"], []).append(row["tag"])
        return result

    #: Version snapshots are written in-repository (no trigger on MySQL or
    #: MariaDB); see ``mnemos.persistence.version_snapshot``.
    _version_snapshot_dialect = "mysql"

    async def set_suppress_version_snapshot(self, tx: Transaction) -> None:
        # Tx-object scope (Postgres SET LOCAL semantics): dies with the
        # transaction, so suppression can never leak into later writes.
        # ``insert_memory`` and ``update_memory`` consult the flag before
        # writing a version snapshot, so import flows share one contract
        # on every engine.
        # Savepoint-scoped too — see ``_MysqlTransaction.savepoint``.
        tx._suppress_version_snapshot = True

    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = tx.conn
        async with conn.cursor() as cursor:
            placeholders = ", ".join(["%s"] * len(memory_ids))
            await cursor.execute(
                "SELECT DISTINCT memory_id FROM memory_versions "
                f"WHERE memory_id IN ({placeholders}) AND deleted_at IS NULL",
                list(memory_ids),
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_memory_head_checks(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = tx.conn
        async with conn.cursor() as cursor:
            placeholders = ", ".join(["%s"] * len(memory_ids))
            await cursor.execute(
                "SELECT m.id, m.content AS memory_content, "
                "mv.content AS head_content "
                "FROM memories m "
                "LEFT JOIN memory_branches b ON b.memory_id = m.id AND b.name = 'main' "
                "AND b.deleted_at IS NULL "
                "LEFT JOIN memory_versions mv ON mv.id = b.head_version_id AND mv.memory_id = m.id "
                "AND mv.deleted_at IS NULL "
                f"WHERE m.id IN ({placeholders}) AND m.deleted_at IS NULL",
                list(memory_ids),
            )
            return await _fetch_all_dicts(cursor)

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        if not embedding:
            return
        self._require_dim(embedding, "upsert_memory_embedding")
        vec_literal = _validate_and_format_vector(embedding)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE memories SET embedding = TO_VECTOR(%s) WHERE id = %s",
                (vec_literal, memory_id),
            )

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13)."""
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE memories SET embedding = NULL WHERE id = %s",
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

        MySQL stores the vector inline in ``memories.embedding``; the
        conditional UPDATE fences on the committed ``content_hash`` and
        ``deleted_at IS NULL``. ``update_memory`` keeps ``content_hash``
        current on every content write so the fence reflects the live
        revision.

        The result is taken from a locking probe of the fence predicate,
        not from ``cursor.rowcount``: MySQL/MariaDB report
        affected-rows 0 when an ``UPDATE`` assigns the identical value
        (the common re-apply case), which would misreport "already
        current" as "fenced out". The probe reflects WHERE-match
        semantics, and the row lock keeps the revision stable until the
        update finishes.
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
            if not await cursor.fetchone():
                return False
            await cursor.execute(
                "UPDATE memories SET embedding = TO_VECTOR(%s) "
                "WHERE id = %s AND content_hash = %s AND deleted_at IS NULL",
                (vec_literal, memory_id, expected_revision),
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

        The result is taken from a locking probe of the fence predicate,
        not from the ``UPDATE`` rowcount: MySQL reports 0
        affected rows when ``embedding`` is already NULL (the
        already-cleared case), which must still report ``True`` under the
        ABC contract.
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
            # Two bind parameters (id, content_hash) for the two ``%s``
            # markers; ``deleted_at IS NULL`` is a literal predicate, not a
            # placeholder. MySQL stores the vector inline (nullable), so the
            # clear NULLs ``memories.embedding`` directly.
            await cursor.execute(
                "UPDATE memories SET embedding = NULL WHERE id = %s AND content_hash = %s AND deleted_at IS NULL",
                (memory_id, expected_revision),
            )
            return True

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
        conn = tx.conn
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
        if category is not None:
            where.append("m.category = %s")
            params.append(category)
        if subcategory is not None:
            where.append("m.subcategory = %s")
            params.append(subcategory)
        if tags:
            placeholders = ", ".join(["%s"] * len(tags))
            where.append(
                f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
            )
            params.extend(tags)
        for meta_key, meta_value in normalize_metadata_eq(metadata_eq).items():
            # FB103: MySQL and MariaDB both accept the JSON *path* as a bind
            # parameter, so nothing is interpolated here at all — the path
            # comes from metadata_json_path (validated) purely so the same
            # predicate shape is used everywhere. JSON_UNQUOTE is what turns
            # a JSON string into a comparable SQL string.
            where.append("JSON_UNQUOTE(JSON_EXTRACT(m.metadata, %s)) = %s")
            params.extend((metadata_json_path(meta_key), meta_value))
        where_sql = " AND ".join(where)

        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT COUNT(*) AS cnt FROM memories m WHERE {where_sql}",
                params,
            )
            row = await cursor.fetchone()
            total = int(row[0]) if row else 0

        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                       m.quality_rating, m.compressed_content, m.verbatim_content,
                       m.owner_id, m.namespace, m.permission_mode, m.source_model,
                       m.source_provider, m.source_session, m.source_agent,
                       m.group_id, m.created, m.updated, m.archived_at,
                       m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at
                  FROM memories m
                 WHERE {where_sql}
                 ORDER BY m.created DESC, m.id ASC
                 LIMIT %s OFFSET %s
                """,
                params + [limit, offset],
            )
            rows = await _fetch_all_dicts(cursor)
        return rows, total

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
        lock_clause = "FOR UPDATE" if for_update else ""
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s"]
        if not include_deleted:
            where.append("m.deleted_at IS NULL")
        params: list[Any] = [memory_id]
        if not include_archived:
            where.append("m.archived_at IS NULL")
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                       m.quality_rating, m.compressed_content, m.verbatim_content,
                       m.owner_id, m.namespace, m.permission_mode, m.source_model,
                       m.source_provider, m.source_session, m.source_agent,
                       m.group_id, m.created, m.updated, m.archived_at,
                       m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at
                  FROM memories m
                 WHERE {" AND ".join(where)} {lock_clause}
                """,
                params,
            )
            return await _fetchone_dict(cursor)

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
        ``SHA2(id, 256)`` compared with the bound key; ``SHA2`` returns its
        digest as a 64-character hex string, so the slice is 32 characters
        and is un-hexed with ``UNHEX`` for a byte comparison. MariaDB uses
        the same functions, so this one implementation serves both. The same
        visibility predicate ``get_memory`` applies narrows the candidates,
        each id is re-hashed in Python, and only a confirmed match is read
        back through ``get_memory``.
        """
        key = audit_key_bytes(audit_key)
        if not key:
            return None
        conn = tx.conn
        where = [
            "deleted_at IS NULL",
            f"UNHEX(LEFT(SHA2(id, 256), {AUDIT_KEY_WIDTH * 2})) = UNHEX(%s)",
        ]
        # The key is bound as hex text and un-hexed server-side: raw ``bytes``
        # parameters are not portable across MySQL driver releases.
        params: list[Any] = [key.hex()]
        if not include_archived:
            where.append("archived_at IS NULL")
        vis_clause, vis_params = _render_visibility(visibility)
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT id FROM memories WHERE {' AND '.join(where)}",
                params,
            )
            rows = await cursor.fetchall()
        for row in rows:
            memory_id = row.get("id") if isinstance(row, dict) else row[0]
            if memory_id_audit_key(memory_id) != key:
                continue
            found = await self.get_memory(tx, str(memory_id), visibility=visibility, include_archived=include_archived)
            if found is not None:
                return found
        return None

    _UPDATABLE_FIELDS = frozenset(
        {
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
    )

    @track_source_mutation("source-change")
    async def update_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        fields: dict[str, Any],
    ) -> Row | None:
        if (timestamp := fields.get("consolidated_at")) is not None:
            fields = {**fields, "consolidated_at": timestamp.replace(tzinfo=None)}
        if not fields:
            return await self.get_memory(
                tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields
            )
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s", "m.deleted_at IS NULL"]
        params: list[Any] = [memory_id]
        if vis_clause:
            where.append(vis_clause)
            params += vis_params

        safe_fields = {k: v for k, v in fields.items() if k in self._UPDATABLE_FIELDS and k != "updated"}
        if not safe_fields:
            if "updated" not in fields or fields.get("updated") is None:
                return await self.get_memory(
                    tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields
                )
        set_cols = ", ".join(f"{col} = %s" for col in safe_fields)
        set_vals = list(safe_fields.values())
        if "content" in safe_fields:
            # CROSS-T02: a content write must keep ``content_hash`` current so
            # the committed revision read back below is THIS write's revision
            # and never a stale hash from an earlier revision of the row. The
            # column is deliberately NOT in ``_UPDATABLE_FIELDS`` (it is
            # application-maintained, mirroring Oracle and Db2), so it is not
            # in ``safe_fields`` above — this explicit append is its SOLE
            # assignment. It must run exactly once: the pre-fix code also
            # injected ``content_hash`` into ``safe_fields``, which put the
            # column in the SET clause twice (``content_hash = %s,
            # content_hash = %s``) with a redundant bind — this is the single
            # assignment.
            set_cols += ", content_hash = %s"
            set_vals.append(_content_hash(safe_fields["content"]))
        if "updated" in fields and fields.get("updated") is not None:
            set_cols = f"{set_cols}, updated = %s" if set_cols else "updated = %s"
            set_vals.append(fields["updated"])
        else:
            set_cols = f"{set_cols}, updated = NOW(6)" if set_cols else "updated = NOW(6)"

        # Version history: read the versioned columns before the write so
        # the snapshot below is taken only when a stored value changes.
        touched = await self._version_snapshot_gate(tx, safe_fields, fields)
        before = await self._read_versioned_image(tx, memory_id, lock=True) if touched else None

        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE memories m SET {set_cols} WHERE {' AND '.join(where)}",
                set_vals + params,
            )
            if not cursor.rowcount:
                return None
        if touched:
            await self._snapshot_updated_memory(tx, memory_id=memory_id, touched=touched, before=before)
        if "namespace" in fields:
            # The UPDATE above already checked the caller's access. The row it
            # moved is returned as RETURNING would, wherever it is now.
            visibility = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields)
        if row is not None and "content" in safe_fields:
            # CROSS-T02: ``get_memory`` projects a fixed SELECT list that does
            # not carry ``content_hash`` (unlike the ``MEMORY_COLS`` backends),
            # so inject the committed revision read back in THIS SAME
            # transaction. The route captures the post-write revision from this
            # row; without the injection every MySQL/MariaDB content PATCH
            # would fall back to an extra read (and a bare ``get_memory`` row
            # would expose no revision at all). MariaDB inherits this method,
            # so both engines return the committed revision here.
            async with conn.cursor() as cursor:
                await cursor.execute(
                    "SELECT content_hash FROM memories WHERE id = %s AND deleted_at IS NULL",
                    (memory_id,),
                )
                fetched = await cursor.fetchone()
            value = None
            if fetched is not None:
                # Safe across both cursor shapes (dict rows and sequence rows):
                # never subscript blindly, never trust an empty row to have an
                # element.
                if isinstance(fetched, dict):
                    value = fetched.get("content_hash")
                elif hasattr(fetched, "__getitem__") and len(fetched) > 0:
                    value = fetched[0]
            if value is not None:
                row["content_hash"] = value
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
        conn = tx.conn
        where = ["content_hash = %s", "deleted_at IS NULL", "archived_at IS NULL"]
        params: list[Any] = [content_hash]
        if cross_namespace:
            where.append("owner_id = %s")
            params.append(owner_id)
        else:
            where += ["owner_id = %s", "namespace = %s"]
            params += [owner_id, namespace]
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT id FROM memories WHERE {' AND '.join(where)} LIMIT 1",
                params,
            )
            return await _fetchone_dict(cursor)

    async def bump_recall_and_get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s", "m.deleted_at IS NULL", "m.archived_at IS NULL"]
        params: list[Any] = [memory_id]
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                UPDATE memories m
                   SET recall_count = recall_count + 1,
                       last_recalled_at = NOW(6)
                 WHERE {" AND ".join(where)}
                """,
                params,
            )
            if not cursor.rowcount:
                return None
        return await self.get_memory(tx, memory_id, visibility=visibility)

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
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
        if row is None:
            return None
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s", "m.deleted_at IS NULL"]
        params: list[Any] = [memory_id]
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE memories m SET deleted_at = COALESCE(deleted_at, NOW(6)), updated = NOW(6) WHERE {' AND '.join(where)}",
                params,
            )
            return row if cursor.rowcount else None

    @track_source_mutation("soft-delete")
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
        # Source tracking can establish a read view before an importing
        # transaction releases this identity. The subsequent locking reads
        # must see the committed row and its current referrers on MariaDB.
        from mnemos.audit.route_helper import _is_mariadb

        if _is_mariadb(tx):
            from mnemos.persistence.worker_lifecycle import _Ops

            await self._standard_snapshot_reads(tx, _Ops(tx, "mysql"))
        await lock_memory_identities(tx, [memory_id])
        # The deletion record is built from this image, so it is read under
        # the row lock, as committed now, and holds until commit. A change of
        # the memory's scope or designation either finished first, and is in
        # the image, or waits for this transaction.
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
        if row is None:
            return None
        source = await prepare_direct_removal(tx, memory_id, removes_row=False, source=source, image=row)
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s", "m.deleted_at IS NULL"]
        params: list[Any] = [memory_id]
        if vis_clause:
            where.append(vis_clause)
            params += vis_params
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE memories m SET deleted_at = NOW(6) WHERE {' AND '.join(where)}",
                params,
            )
        if not cursor.rowcount:
            return None
        await release_attached_graph_rows(tx, memory_id)
        await record_direct_deletion(
            tx,
            row,
            requested_by=requested_by,
            requested_at=requested_at,
            request_kind=request_kind,
            reason=reason,
            source=source,
        )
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
    ) -> list[Row]:
        global _VEC_DISTANCE_UNAVAILABLE
        if not embedding:
            return []
        self._require_dim(embedding, "semantic_search")
        vec_literal = _validate_and_format_vector(embedding)
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.deleted_at IS NULL", "m.embedding IS NOT NULL"]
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

        # MySQL 9.0 VECTOR_DISTANCE returns 0 for identical vectors and grows
        # with dissimilarity. Keep the SQL rank/order expression as the bare
        # distance so the native vector index can serve top-K; recency boost is
        # applied in Python after over-fetching candidates.
        rank_expr = "VECTOR_DISTANCE(m.embedding, TO_VECTOR(%s), 'COSINE')"
        candidate_limit = max(limit, min(limit * 4, 200)) if boost_recency else limit

        # Bind the TO_VECTOR placeholder before the rest of the params.
        # ORDER BY uses the selected alias so the vector is bound once.
        vec_params = [vec_literal] + params + [candidate_limit]

        conn = tx.conn
        # Read the memo. When the capability is not yet recorded, probe
        # natively; on a confirmed 1305 record it below so later searches
        # take the fast path. See the memo's comment for why no lock is
        # held here.
        use_fallback = _VEC_DISTANCE_UNAVAILABLE
        rows: list[Row] = []
        if not use_fallback:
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
                         WHERE {" AND ".join(where)}
                         ORDER BY rank_score ASC
                         LIMIT %s
                        """,
                        vec_params,
                    )
                    rows = await _fetch_all_dicts(cursor)
            except Exception as exc:
                if not _is_vec_distance_unsupported(exc):
                    raise
                # MySQL Community Edition lacks VECTOR_DISTANCE (it ships
                # the VECTOR type but no distance function); remember the
                # capability once, then serve the Python-side cosine
                # fallback for this and every later search in this
                # process. Only a confirmed 1305 reaches here.
                _LOG.warning(
                    "[MYSQL] VECTOR_DISTANCE is unavailable on this server (%s); "
                    "semantic search will use the Python-side cosine fallback. "
                    "For native vector search use the mariadb backend or MySQL "
                    "Enterprise / HeatWave.",
                    str(exc).splitlines()[0] if str(exc) else exc,
                )
                _VEC_DISTANCE_UNAVAILABLE = True
                use_fallback = True

        # A memo hit skips the native probe entirely; the 1305 handler
        # above records the same capability on the first confirmed miss.
        # Both routes converge here. The fallback call is deliberately
        # outside the except block: a failure of the fallback itself (a
        # dead pool mid-fallback, a malformed stored vector) must surface
        # to the caller as a real error, not be re-caught as another
        # missing function and silently re-memoized.
        if use_fallback:
            rows = await self._python_cosine_search(
                tx,
                vec_literal=vec_literal,
                where=where,
                params=params,
                limit=limit,
                boost_recency=boost_recency,
                recency_weight=recency_weight,
            )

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
        """Exact fallback with keyset pages and a bounded top-K accumulator.

        Native vectors remain preferable. This path still does O(N*D)
        work, but only one 500-row page plus K results resides in Python.
        Ranking runs off the event loop. The historical MAX_ROWS setting
        is a warning threshold, not permission to truncate recall.
        """
        import heapq

        query_vec = json.loads(vec_literal)
        conn = tx.conn
        threshold = _mysql_py_cosine_max_rows()
        total = 0
        after: str | None = None
        best: list[Row] = []
        today = datetime.now(timezone.utc).date()
        weight = float(recency_weight)
        loop = asyncio.get_running_loop()

        def rank_page(rows: list[Row], previous: list[Row]) -> list[Row]:
            distances = self._cosine_rank_rows(
                query_vec,
                rows,
                "embedding_json",
                extract_embedding=lambda value: json.loads(value) if value else None,
            )
            for row, distance in zip(rows, distances):
                row.pop("embedding_json", None)
                row["rank_score"] = distance
            if boost_recency:
                return heapq.nsmallest(
                    limit,
                    [*previous, *rows],
                    key=lambda row: (
                        _boosted_rank_supersession_sort_key(row, today=today, recency_weight=weight),
                        _fallback_rank_sort_key(row),
                    ),
                )
            # heapq.nsmallest breaks ties by input order; for ranking we need
            # deterministic tie-breaking on id so the exact-match row (lowest id
            # among identical vectors) ranks first.
            return heapq.nsmallest(limit, [*previous, *rows], key=_fallback_rank_sort_key)

        while True:
            page_where = [*where]
            page_params = list(params)
            if after is not None:
                page_where.append("m.id > %s")
                page_params.append(after)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                           m.quality_rating, m.compressed_content, m.verbatim_content,
                           m.owner_id, m.namespace, m.permission_mode, m.source_model,
                           m.source_provider, m.source_session, m.source_agent,
                           m.group_id, m.created, m.updated, m.archived_at,
                           m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at,
                           FROM_VECTOR(m.embedding) AS embedding_json
                      FROM memories m
                     WHERE {" AND ".join(page_where)}
                     ORDER BY m.id ASC LIMIT 500
                    """,
                    page_params,
                )
                rows = await _fetch_all_dicts(cursor)
            if not rows:
                break
            next_id = str(rows[-1]["id"])
            if after is not None and next_id == after:
                raise RuntimeError("MySQL vector fallback page did not advance")
            after = next_id
            total += len(rows)
            if threshold > 0 and total > threshold:
                _warn_python_cosine_scale_once(eligible_count=total, threshold=threshold)
            best = await loop.run_in_executor(None, rank_page, rows, best)
            if len(rows) < 500:
                break
        return best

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
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        # Q03 continuation (2026-12-11): the user text is turned into a safe
        # BOOLEAN MODE expression instead of being bound raw. Raw binding let
        # the input's operator characters (+ - < > ( ) ~ * " @) change the
        # meaning of the search — a hyphenated identifier was parsed as
        # operators and matched nothing, and unbalanced quotes or parentheses
        # raised a syntax error instead of returning results.
        # ``None`` means nothing indexable remains (empty / whitespace /
        # punctuation-only input, or tokens dropped by the length bound): the
        # query is then served by a LIKE match on the ORIGINAL text, which is
        # also where the InnoDB minimum-token-size and stopword behaviors
        # land (a query made only of sub-threshold or stopword words produces
        # no boolean term here but still substring-matches the row).
        fts_expression = _boolean_fts_expression(query)
        # Filter/visibility params shared by the FTS and LIKE statements.
        # The FTS statement binds the expression first ($ position 1), then
        # these, then the limit; the LIKE statement binds its pattern first.
        params: list[Any] = []
        conditions: list[str] = ["m.deleted_at IS NULL"]
        if not include_archived:
            conditions.append("m.archived_at IS NULL")
        if exclude_superseded:
            conditions.append("m.consolidated_into IS NULL")
        if vis_clause:
            conditions.append(vis_clause)
            params += vis_params
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                conditions.append(f"m.{col} = %s")
                params.append(val)
        if tags:
            placeholders = ", ".join(["%s"] * len(tags))
            conditions.append(
                f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
            )
            params.extend(tags)

        conn = tx.conn

        async def _like_search() -> list[Row]:
            # LIKE fallback on the ORIGINAL text: matches the exact substring
            # even when the fulltext expression would be empty (short tokens,
            # stopwords) or when the expression matched nothing. LIKE
            # metacharacters in the user text are escaped so ``%``/``_`` match
            # literally. Rank is 0 (no fulltext relevance); the handler never
            # reads a rank off lexical rows, and the FTS path already ordered
            # by relevance when it served rows.
            like_params: list[Any] = [_like_contains_pattern_mysql(query)]
            like_conditions = ["m.deleted_at IS NULL", "m.content LIKE %s ESCAPE '\\\\'"]
            if not include_archived:
                like_conditions.append("m.archived_at IS NULL")
            if exclude_superseded:
                like_conditions.append("m.consolidated_into IS NULL")
            if vis_clause:
                like_conditions.append(vis_clause)
                like_params += vis_params
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    like_conditions.append(f"m.{col} = %s")
                    like_params.append(val)
            if tags:
                placeholders = ", ".join(["%s"] * len(tags))
                like_conditions.append(
                    f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
                )
                like_params.extend(tags)
            like_params.append(limit)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                           m.quality_rating, m.compressed_content, m.verbatim_content,
                           m.owner_id, m.namespace, m.permission_mode, m.source_model,
                           m.source_provider, m.source_session, m.source_agent,
                           m.group_id, m.created, m.updated, m.archived_at,
                           m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at,
                           0 AS rank_score
                      FROM memories m
                     WHERE {" AND ".join(like_conditions)}
                     ORDER BY m.created DESC, m.id ASC
                     LIMIT %s
                    """,
                    like_params,
                )
                return await _fetch_all_dicts(cursor)

        if fts_expression is None:
            return await _like_search()

        # The FTS attempt runs under a savepoint: in MySQL a failed statement
        # leaves the transaction usable only if it is rolled back to a savepoint
        # (the Postgres arm runs its FTS attempt under ``conn.transaction()``
        # for the same reason). Without it, a fulltext error would abort the
        # caller's transaction and the LIKE rescue below could not run.
        #
        # A fulltext failure (missing/stale index, engine-specific error) must
        # not empty the request: the LIKE match on the original text serves it
        # instead. The failure is RECORDED (``fts_failed``) and nothing else —
        # the cursor context and the savepoint context both unwind first, so
        # the failed statement's cursor closes and the savepoint scope is
        # released before the rescue starts. Running ``_like_search()`` from
        # inside the ``except`` would open the rescue cursor before the failed
        # statement has finished unwinding. MySQL rolls the failed statement
        # back itself for most errors, so the transaction is usable once the
        # cursor has closed and the savepoint scope has been released. The
        # rows-served and zero-hit paths are unchanged.
        fts_failed = False
        rows: list[Row] = []
        try:
            async with _mysql_tx(tx).savepoint():
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        f"""
                        SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                               m.quality_rating, m.compressed_content, m.verbatim_content,
                               m.owner_id, m.namespace, m.permission_mode, m.source_model,
                               m.source_provider, m.source_session, m.source_agent,
                               m.group_id, m.created, m.updated, m.archived_at,
                               m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at,
                               MATCH (m.content) AGAINST (%s IN BOOLEAN MODE) AS rank_score
                          FROM memories m
                         WHERE {" AND ".join(["MATCH (m.content) AGAINST (%s IN BOOLEAN MODE)", *conditions])}
                         ORDER BY rank_score DESC, m.id ASC
                         LIMIT %s
                        """,
                        [fts_expression, fts_expression] + params + [limit],
                    )
                    rows = await _fetch_all_dicts(cursor)
        except Exception:
            # The failure is recorded and nothing else: the cursor context and
            # the savepoint context above are already unwound by the time this
            # handler runs, so the failed statement's cursor has closed and the
            # savepoint scope has been released.
            fts_failed = True
        # Both contexts above have exited and the savepoint scope has been
        # released, so the transaction is usable again. The rescue runs here,
        # outside both contexts.
        if fts_failed:
            return await _like_search()
        if rows:
            return rows
        # Zero fulltext hits: the exact substring may still be present (a word
        # below the InnoDB minimum token size, a stopword, or text the
        # tokenizer split differently). Serve the LIKE match on the original
        # text so an exact-token query still finds its row.
        return await _like_search()

    async def gather_stats(self, tx: Transaction) -> Any:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT
                    COUNT(*) AS total_memories,
                    SUM(CASE WHEN federation_source IS NULL THEN 1 ELSE 0 END) AS native_memories,
                    SUM(CASE WHEN federation_source IS NOT NULL THEN 1 ELSE 0 END) AS federated_memories,
                    AVG(quality_rating) AS avg_quality_rating
                FROM memories
                WHERE deleted_at IS NULL
                """
            )
            row = await _fetchone_dict(cursor)

        from mnemos.persistence.base import MemoryStatsRow

        return MemoryStatsRow(
            total_memories=int(row["total_memories"] or 0),
            native_memories=int(row["native_memories"] or 0),
            federated_memories=int(row["federated_memories"] or 0),
            avg_quality_rating=float(row["avg_quality_rating"]) if row.get("avg_quality_rating") is not None else None,
        )

    async def fetch_memory_context(
        self,
        tx: Transaction,
        query: str,
        user: Any,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        from mnemos.core.lifecycle import _get_embedding

        embedding = await _get_embedding(query)
        if not embedding:
            return []

        from mnemos.persistence.visibility import VisibilityFilter

        # ``for_caller`` owns the "has a user?" decision and the non-root
        # default-namespace fallback, so this backend cannot drift from
        # Oracle/Db2/Postgres on either.
        vis = VisibilityFilter.for_caller(user)
        rows = await self.semantic_search(tx, embedding=embedding, limit=limit, visibility=vis)
        return [{"id": row["id"], "content": redact_recall_text(row), "namespace": row["namespace"]} for row in rows]

    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: UserContext) -> None:
        visibility = VisibilityFilter.for_history(user)
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
        if row is None:
            raise PermissionError("Access denied")

    async def fetch_memory_log(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        limit: int,
        user: UserContext,
    ) -> list[Row]:
        commit_ids = await branch_commit_ids(tx, memory_id, branch)
        if not commit_ids:
            return []
        scope, scope_params = _version_user_clause(user)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT {LOG_COLUMNS} FROM memory_versions WHERE memory_id = %s AND deleted_at IS NULL{scope}",
                (memory_id, *scope_params),
            )
            rows = await _fetch_all_dicts(cursor)
        return commits_in_walk_order(commit_ids, rows, limit)

    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: UserContext,
    ) -> tuple[Row | None, Row | None]:
        scope, scope_params = _version_user_clause(user)
        sql = (
            "SELECT content, metadata, version_num, verbatim_content FROM memory_versions "
            f"WHERE memory_id = %s AND commit_hash = %s AND deleted_at IS NULL{scope}"
        )
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, (memory_id, commit_a, *scope_params))
            row_a = await _fetchone_dict(cursor)
            await cursor.execute(sql, (memory_id, commit_b, *scope_params))
            row_b = await _fetchone_dict(cursor)
            return row_a, row_b

    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: UserContext,
    ) -> Row | None:
        scope, scope_params = _version_user_clause(user)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT commit_hash, version_num, branch, category, subcategory,
                       content, metadata, change_type, snapshot_at, snapshot_by, verbatim_content
                  FROM memory_versions
                 WHERE memory_id = %s AND commit_hash = %s AND deleted_at IS NULL{scope}
                """,
                (memory_id, commit_hash, *scope_params),
            )
            return await _fetchone_dict(cursor)

    async def fetch_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: UserContext,
    ) -> list[Row]:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions (oldest
        # first), with the same per-snapshot predicate.
        scope, scope_params = _version_user_clause(user)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT version_num, snapshot_at, snapshot_by, change_type,
                       content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content,
                       permission_mode, group_id
                  FROM memory_versions
                 WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL{scope}
                 ORDER BY version_num ASC
                """,
                (memory_id, branch, *scope_params),
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions/{n}.
        scope, scope_params = _version_user_clause(user)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT id, memory_id, version_num, content, category,
                       subcategory, metadata, verbatim_content, owner_id,
                       namespace, permission_mode, source_model,
                       source_provider, source_session, source_agent,
                       snapshot_at, snapshot_by, change_type, commit_hash,
                       branch, group_id
                  FROM memory_versions
                 WHERE memory_id = %s AND version_num = %s AND branch = %s
                   AND deleted_at IS NULL{scope}
                """,
                (memory_id, version_num, branch, *scope_params),
            )
            return await _fetchone_dict(cursor)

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
        conn = tx.conn
        where = ["deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            where.append("(namespace IS NULL OR namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            where.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            where.append("namespace = CAST(%s AS BINARY)")
            params.append(effective_ns)
        if category:
            where.append("category = %s")
            params.append(category)
        if record_cursor is not None:
            # MySQL/MariaDB support row-value comparison, but the expanded
            # form is spelled out so the keyset semantics do not depend on
            # optimiser support for tuple predicates on either fork.
            where.append("(created > %s OR (created = %s AND id > %s))")
            params.extend([record_cursor[0], record_cursor[0], record_cursor[1]])
        sql = (
            "SELECT id, content, category, subcategory, created, updated, "
            "owner_id, group_id, namespace, permission_mode, quality_rating, "
            "source_model, source_provider, source_session, source_agent, "
            "metadata, verbatim_content, archived_at, consolidated_into, consolidated_at, FROM_VECTOR(embedding) AS embedding, "
            "provenance AS prov_kind, morpheus_run_id, "
            "source_memories, federation_source "
            "FROM memories WHERE " + " AND ".join(where) + " "
            "ORDER BY created ASC, id ASC LIMIT %s OFFSET %s"
        )
        params.extend([limit, offset])
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            return await _fetch_all_dicts(cursor)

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
        ids = list(memory_ids)
        if not ids:
            return set()
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(ids))
        conditions = [f"id IN ({placeholders})", "deleted_at IS NULL"]
        params: list[Any] = list(ids)
        if effective_owner:
            conditions.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = CAST(%s AS BINARY)")
            params.append(effective_ns)
        if category:
            conditions.append("category = %s")
            params.append(category)
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id FROM memories WHERE " + " AND ".join(conditions),
                tuple(params),
            )
            rows = await _fetch_all_dicts(cursor)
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
        # The time columns are DATETIME(6) holding a UTC wall clock (the
        # session time zone is pinned to UTC), so every bound is normalized
        # to that domain before comparison.
        conn = tx.conn
        conditions: list[str] = []
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
            conditions.append("(source IS NULL OR LOCATE(%s, CAST(source AS CHAR)) = 0)")
            params.append(VAULT_DELETION_SOURCE)
        if effective_owner:
            conditions.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = CAST(%s AS BINARY)")
            params.append(effective_ns)
        if from_executed_at:
            conditions.append("executed_at >= %s")
            params.append(naive_utc_timestamp(from_executed_at))
        if to_executed_at:
            conditions.append("executed_at <= %s")
            params.append(naive_utc_timestamp(to_executed_at))
        if cursor_executed_at and cursor_id:
            conditions.append("(executed_at > %s OR (executed_at = %s AND id > %s))")
            cursor_time = naive_utc_timestamp(cursor_executed_at)
            params.extend([cursor_time, cursor_time, cursor_id])
        if export_as_of:
            conditions.append("executed_at <= %s")
            params.append(naive_utc_timestamp(export_as_of))
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(int(hard_limit) + 1)
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, memory_id, content_hash, owner_id, namespace, "
                "requested_by, requested_at, executed_at, request_kind, reason, source "
                f"FROM deletion_log {where} "
                "ORDER BY executed_at ASC, id ASC LIMIT %s",
                tuple(params),
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_referenced_memory_allowlist(
        self,
        tx: Transaction,
        *,
        referenced_ids: Sequence[str],
        scope_owner: str | None = None,
        scope_namespace: str | None = None,
    ) -> list[Row]:
        ids = list(referenced_ids)
        if not ids:
            return []
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(ids))
        where = [f"id IN ({placeholders})", "deleted_at IS NULL"]
        params: list[Any] = list(ids)
        if scope_owner is not None:
            where.append("owner_id = %s")
            params.append(scope_owner)
        if scope_namespace is not None:
            where.append("namespace = %s")
            params.append(scope_namespace)
        sql = "SELECT id, owner_id, namespace FROM memories WHERE " + " AND ".join(where)
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            return await _fetch_all_dicts(cursor)

    async def bump_recall_counts(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> int:
        ids = [str(memory_id) for memory_id in memory_ids]
        if not ids:
            return 0
        placeholders = ", ".join(["%s"] * len(ids))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE memories SET "
                "recall_count = COALESCE(recall_count, 0) + 1, "
                "last_recalled_at = NOW(6) "
                f"WHERE id IN ({placeholders}) "
                "AND deleted_at IS NULL "
                "AND archived_at IS NULL",
                ids,
            )
            return int(getattr(cursor, "rowcount", 0) or 0)

    async def backfill_missing_content_hashes(
        self,
        tx: Transaction,
        *,
        batch_size: int = 500,
        apply: bool = False,
    ) -> int:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        conn = tx.conn
        async with conn.cursor() as cursor:
            if not apply:
                await cursor.execute("SELECT COUNT(*) AS cnt FROM memories WHERE content_hash IS NULL")
                row = await _fetchone_dict(cursor)
                return int((row or {}).get("cnt") or 0)
            await cursor.execute(
                """
                UPDATE memories m
                JOIN (
                    SELECT id
                      FROM memories
                     WHERE content_hash IS NULL
                     ORDER BY created ASC, id ASC
                     LIMIT %s
                ) candidates ON candidates.id = m.id
                   SET m.content_hash = SHA2(
                           REPLACE(REPLACE(COALESCE(m.content, ''), '\\r\\n', '\\n'), '\\r', '\\n'),
                           256
                       ),
                       m.updated = NOW(6)
                 WHERE m.content_hash IS NULL
                """,
                (int(batch_size),),
            )
            return int(cursor.rowcount or 0)

    async def fetch_duplicate_content_groups(self, *args: Any, **kwargs: Any) -> list[Row]:
        return await self.find_duplicate_content_groups(*args, **kwargs)

    async def find_duplicate_content_groups(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
    ) -> list[Row]:
        conn = tx.conn
        where = [
            "deleted_at IS NULL",
            "archived_at IS NULL",
            "consolidated_into IS NULL",
            "content_hash IS NOT NULL",
        ]
        fence = _eligibility.local_sweep_predicate("")
        if fence:
            where.append(fence)
        params: list[Any] = []
        if namespace is not None:
            where.append("namespace = %s")
            params.append(namespace)
        async with conn.cursor() as cursor:
            # S3: GROUP_CONCAT caps its result at group_concat_max_len (1024 by
            # default) and truncates silently, so the ids past the cap were
            # dropped -- and the duplicates they belonged to were never
            # consolidated. The cap is per session, so raise it on this
            # connection before the statement that depends on it.
            await cursor.execute(f"SET SESSION group_concat_max_len = {_GROUP_CONCAT_MAX_LEN}")
            await cursor.execute(
                f"""
                SELECT owner_id, namespace, content_hash,
                       COUNT(*) AS duplicate_count,
                       GROUP_CONCAT(id ORDER BY created DESC, quality_rating DESC, id DESC SEPARATOR CHAR(31)) AS memory_ids,
                       SUBSTRING_INDEX(GROUP_CONCAT(id ORDER BY created DESC, quality_rating DESC, id DESC SEPARATOR CHAR(31)), CHAR(31), 1) AS keep_id,
                       SUBSTRING_INDEX(GROUP_CONCAT(id ORDER BY created DESC, quality_rating DESC, id DESC SEPARATOR CHAR(31)), CHAR(31), 1) AS canonical_id
                  FROM (
                    SELECT id, owner_id, namespace, content_hash, created, quality_rating,
                           REPLACE(REPLACE(COALESCE(content, ''), '\\r\\n', '\\n'), '\\r', '\\n') AS normalized_content
                      FROM memories
                     WHERE {" AND ".join(where)}
                  ) candidates
                 GROUP BY owner_id, namespace, content_hash, normalized_content
                HAVING COUNT(*) > 1
                 ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC
                """,
                params,
            )
            rows = await _fetch_all_dicts(cursor)
        for row in rows:
            raw = row.get("memory_ids") or ""
            row["memory_ids"] = [part for part in str(raw).split("\x1f") if part]
            row["duplicate_count"] = int(row.get("duplicate_count") or 0)
        return rows

    async def consolidate_duplicate_memories(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        ids = list(duplicate_ids)
        if not ids:
            return 0
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(ids))
        async with conn.cursor() as cursor:
            # Canonical must exist and be active. Mirrors the Postgres EXISTS
            # guard; MySQL forbids referencing the UPDATE target table in a
            # subquery (error 1093), so the canonical check runs as its own SELECT.
            # F-3: a replica is never a consolidation target, and never
            # redirected into a local canonical row.
            fence = _eligibility.local_sweep_predicate("")
            canonical_guard = (
                "SELECT 1 FROM memories WHERE id = %s AND deleted_at IS NULL "
                "AND archived_at IS NULL AND consolidated_into IS NULL"
            )
            if fence:
                canonical_guard += f" AND {fence}"
            await cursor.execute(canonical_guard, (canonical_id,))
            if await cursor.fetchone() is None:
                return 0
            duplicate_guard = f"AND {fence}" if fence else ""
            # Redirect duplicates to the canonical id + soft-delete, matching
            # Postgres/SQLite so federation consolidation tombstones can emit.
            await cursor.execute(
                f"""
                UPDATE memories
                   SET consolidated_into = %s,
                       consolidated_at = CURRENT_TIMESTAMP(6),
                       deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP(6)),
                       updated = CURRENT_TIMESTAMP(6)
                 WHERE id IN ({placeholders})
                   AND id <> %s
                   AND deleted_at IS NULL
                   AND archived_at IS NULL
                   AND consolidated_into IS NULL
                   {duplicate_guard}
                """,
                (canonical_id, *ids, canonical_id),
            )
            return int(getattr(cursor, "rowcount", 0) or 0)


# ── KG, Version, Branch, Compression, Webhook, ConsultationAudit,
#    Federation, State — all stubbed; implementation follows M4 cadence.


class MysqlKGRepository(KGRepository):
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
        conditions: list[str] = ["deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
        if memory_ids:
            placeholders = ", ".join(["%s"] * len(memory_ids))
            if include_unattached:
                conditions.append(f"(memory_id IS NULL OR memory_id IN ({placeholders}))")
            else:
                conditions.append(f"memory_id IN ({placeholders})")
            params.extend(memory_ids)
        elif include_unattached:
            conditions.append("memory_id IS NULL")
        else:
            return []
        if effective_owner:
            conditions.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = CAST(%s AS BINARY)")
            params.append(effective_ns)
        params.append(hard_limit + 1)

        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, subject, predicate, object, subject_type, object_type, "
                "valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
                f"FROM kg_triples WHERE {' AND '.join(conditions)} LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)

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
        conn = tx.conn
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    INSERT INTO kg_triples (
                        id, subject, predicate, object,
                        subject_type, object_type,
                        valid_from, valid_until,
                        memory_id, confidence, created,
                        owner_id, namespace
                    )
                    VALUES (
                        %s, %s, %s, %s,
                        %s, %s,
                        COALESCE(%s, CURRENT_TIMESTAMP(6)), %s,
                        %s, COALESCE(%s, 1.0),
                        COALESCE(%s, CURRENT_TIMESTAMP(6)),
                        %s, COALESCE(%s, 'default')
                    )
                    ON DUPLICATE KEY UPDATE
                        id = id
                    """,
                    (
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
                    ),
                )
                return "INSERT 0 1" if cursor.rowcount else "INSERT 0 0"
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise

    async def fetch_kg_triple_by_id(self, tx: Transaction, triple_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT subject, predicate, object, subject_type, object_type, memory_id,
                       confidence, owner_id, namespace, valid_from, valid_until, created
                  FROM kg_triples
                 WHERE id = %s AND deleted_at IS NULL
                """,
                (triple_id,),
            )
            return await _fetchone_dict(cursor)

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
        conditions = ["deleted_at IS NULL"]
        params: list[Any] = []
        if subject is not None:
            conditions.append("subject = %s")
            params.append(subject)
        if obj is not None:
            conditions.append("object = %s")
            params.append(obj)
        if predicates:
            placeholders = ", ".join(["%s"] * len(predicates))
            conditions.append(f"predicate IN ({placeholders})")
            params.extend(predicates)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        where = " AND ".join(conditions)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT COUNT(*) FROM kg_triples WHERE {where}",
                params,
            )
            row = await cursor.fetchone()
            total = int(row[0]) if row else 0
            page_params = list(params) + [limit, offset]
            await cursor.execute(
                f"SELECT id, subject, predicate, object, subject_type, object_type, "
                f"valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
                f"FROM kg_triples WHERE {where} "
                f"ORDER BY valid_from ASC, created ASC, id ASC "
                f"LIMIT %s OFFSET %s",
                page_params,
            )
            rows = await _fetch_all_dicts(cursor)
        return rows, int(total or 0)

    async def fetch_kg_triple(
        self,
        tx: Transaction,
        *,
        subject: str,
        predicate: str,
        obj: str,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> Row | None:
        conditions = ["subject = %s", "predicate = %s", "object = %s", "deleted_at IS NULL"]
        params: list[Any] = [subject, predicate, obj]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT * FROM kg_triples WHERE {' AND '.join(conditions)} "
                "ORDER BY valid_from ASC, created ASC, id ASC LIMIT 1",
                params,
            )
            return await _fetchone_dict(cursor)

    async def fetch_kg_triples_for_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
        limit: int = 100,
    ) -> list[Row]:
        conditions = ["memory_id = %s", "deleted_at IS NULL"]
        params: list[Any] = [memory_id]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        params.append(limit)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT * FROM kg_triples WHERE {' AND '.join(conditions)} "
                "ORDER BY valid_from ASC, created ASC, id ASC LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def delete_kg_triple(
        self,
        tx: Transaction,
        triple_id: str,
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> bool:
        conditions = ["id = %s", "deleted_at IS NULL"]
        params: list[Any] = [triple_id]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE kg_triples SET deleted_at = CURRENT_TIMESTAMP(6) WHERE {' AND '.join(conditions)}",
                params,
            )
            return int(cursor.rowcount or 0) > 0

    async def update_kg_triple(
        self,
        tx: Transaction,
        triple_id: str,
        *,
        fields: dict[str, Any],
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> Row | None:
        allowed = {
            "subject",
            "predicate",
            "object",
            "subject_type",
            "object_type",
            "valid_from",
            "valid_until",
            "memory_id",
            "confidence",
        }
        safe_fields = {key: value for key, value in fields.items() if key in allowed}
        if not safe_fields:
            return await self.fetch_kg_triple_by_id(tx, triple_id)

        set_sql = ", ".join(f"{column} = %s" for column in safe_fields)
        conditions = ["id = %s", "deleted_at IS NULL"]
        params: list[Any] = list(safe_fields.values()) + [triple_id]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)

        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE kg_triples SET {set_sql} WHERE {' AND '.join(conditions)}",
                params,
            )
            if not cursor.rowcount:
                return None
        return await self.fetch_kg_triple_by_id(tx, triple_id)

    async def list_kg_triples(
        self,
        tx: Transaction,
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
        memory_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Row]:
        conditions = ["deleted_at IS NULL"]
        params: list[Any] = []
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        if memory_id is not None:
            conditions.append("memory_id = %s")
            params.append(memory_id)
        params.extend([limit, offset])
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT *
                  FROM kg_triples
                 WHERE {" AND ".join(conditions)}
                 ORDER BY valid_from ASC, created ASC, id ASC
                 LIMIT %s OFFSET %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def assert_memory_ownership_for_kg(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        owner_id: str,
        namespace: str | None = None,
    ) -> Row | None:
        conditions = ["id = %s", "owner_id = %s", "deleted_at IS NULL"]
        params: list[Any] = [memory_id, owner_id]
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT id, owner_id, namespace FROM memories WHERE {' AND '.join(conditions)}",
                params,
            )
            return await _fetchone_dict(cursor)

    async def fetch_kg_triple_timeline(
        self,
        tx: Transaction,
        *,
        subject: str | None = None,
        predicate: str | None = None,
        obj: str | None = None,
        owner_id: str | None = None,
        namespace: str | None = None,
        limit: int = 100,
    ) -> list[Row]:
        conditions = ["deleted_at IS NULL"]
        params: list[Any] = []
        if subject is not None:
            conditions.append("subject = %s")
            params.append(subject)
        if predicate is not None:
            conditions.append("predicate = %s")
            params.append(predicate)
        if obj is not None:
            conditions.append("object = %s")
            params.append(obj)
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        params.append(limit)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT * FROM kg_triples WHERE {' AND '.join(conditions)} "
                "ORDER BY valid_from ASC, created ASC, id ASC LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def search_triples(
        self,
        tx: Transaction,
        query: str,
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
        limit: int = 20,
    ) -> list[Row]:
        params: list[Any] = [f"%{query}%", f"%{query}%", f"%{query}%"]
        conditions = [
            "(LOWER(subject) LIKE LOWER(%s) OR LOWER(predicate) LIKE LOWER(%s) OR LOWER(object) LIKE LOWER(%s))",
            "deleted_at IS NULL",
        ]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        params.append(limit)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT * FROM kg_triples WHERE {' AND '.join(conditions)} "
                "ORDER BY valid_from ASC, created ASC, id ASC LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)


class MysqlVersionRepository(VersionRepository):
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
        if not memory_ids:
            return []
        conditions = ["deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> CAST(%s AS BINARY))")
            params.append(VAULT_NAMESPACE)
        placeholders = ", ".join(["%s"] * len(memory_ids))
        conditions.append(f"memory_id IN ({placeholders})")
        params.extend(memory_ids)
        if effective_owner:
            conditions.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = CAST(%s AS BINARY)")
            params.append(effective_ns)
        params.append(hard_limit + 1)

        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, source_provider, "
                "source_session, source_agent, snapshot_at, snapshot_by, "
                "change_type, commit_hash, parent_version_id, branch, merge_parents, group_id "
                f"FROM memory_versions WHERE {' AND '.join(conditions)} "
                "ORDER BY memory_id ASC, branch ASC, version_num ASC "
                "LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_memory_versions_by_ids(self, tx: Transaction, version_ids: Sequence[str]) -> list[Row]:
        if not version_ids:
            return []
        placeholders = ", ".join(["%s"] * len(version_ids))
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT id, memory_id, owner_id, namespace
                  FROM memory_versions
                 WHERE id IN ({placeholders})
                   AND deleted_at IS NULL
                """,
                list(version_ids),
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        """Fetch one version snapshot with per-snapshot tenancy applied."""
        from mnemos.core.security import is_root
        from mnemos.persistence.visibility import VisibilityFilter

        conn = tx.conn
        cols = (
            "id, memory_id, version_num, content, category, subcategory, metadata, "
            "verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "snapshot_at, snapshot_by, change_type, commit_hash"
        )
        async with conn.cursor() as cursor:
            if is_root(user):
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    "WHERE memory_id = %s AND version_num = %s AND branch = %s "
                    "AND deleted_at IS NULL",
                    (memory_id, version_num, branch),
                )
                return await _fetchone_dict(cursor)
            ns = getattr(user, "namespace", None)
            if ns is None:
                # Uniform fail-closed contract (all six backends, every
                # version-read path): namespace-None non-root principals
                # never reach SQL — list/fetch return [], get returns None,
                # and PermissionError raises only at the shared facade
                # boundary (`_visibility_to_user`) where exception handling
                # is explicit. No default-namespace widening is ever applied.
                raise PermissionError("Access denied: namespace required")
            visibility = VisibilityFilter.for_read(user, namespace=ns)
            clause, vis_params = _version_visibility_clause(
                visibility.user_id,
                visibility.group_ids,
                namespace=ns,
                exclude_namespaces=visibility.exclude_namespaces,
            )
            where = "memory_id = %s AND version_num = %s AND branch = %s AND deleted_at IS NULL"
            params: list[Any] = [memory_id, version_num, branch]
            if clause:
                where += f" AND ({clause})"
                params += list(vis_params)
            await cursor.execute(f"SELECT {cols} FROM memory_versions WHERE {where}", params)
            return await _fetchone_dict(cursor)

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
        # MySQL stores version JSON fields as JSON text; normalize Python
        # list/dict inputs internally so importers can pass backend-neutral
        # values just like they do for SQLite/Postgres/Oracle/Db2.
        # A version written without a group takes the group of its memory,
        # which is what the ``memory_versions`` insert trigger does on the
        # other engines.
        merge_parents_json = _json_list_text(merge_parents)
        metadata_text = _json_text(metadata_json, {})
        conn = tx.conn
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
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
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, COALESCE(%s, 'default'), COALESCE(%s, 600),
                        %s, %s, %s, %s,
                        COALESCE(%s, CURRENT_TIMESTAMP(6)), %s, COALESCE(%s, 'create'),
                        %s, %s, COALESCE(%s, 'main'), %s,
                        COALESCE(%s, (SELECT m.group_id FROM memories m WHERE m.id = %s))
                    )
                    ON DUPLICATE KEY UPDATE
                        id = id
                    """,
                    (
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
                        branch,
                        merge_parents_json,
                        group_id,
                        memory_id,
                    ),
                )
                return "INSERT 0 1" if cursor.rowcount else "INSERT 0 0"
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise

    async def fetch_memory_version_by_id(self, tx: Transaction, version_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT memory_id, owner_id, namespace, version_num, content, commit_hash,
                       parent_version_id, branch, merge_parents, category, subcategory,
                       metadata, verbatim_content, permission_mode, source_model,
                       source_provider, source_session, source_agent, snapshot_at,
                       snapshot_by, change_type
                  FROM memory_versions
                 WHERE id = %s
                   AND deleted_at IS NULL
                """,
                (version_id,),
            )
            return await _fetchone_dict(cursor)

    async def list_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """List version summaries for ``memory_id`` on ``branch`` (oldest first).

        ABC surface: per-snapshot tenancy via ``_version_visibility_clause``
        (owner / world / group / ACL + namespace pin + vault subtraction
        from ``visibility.exclude_namespaces``).
        """
        cols = "version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content"
        conn = tx.conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            excl, excl_params = _version_root_exclusion(visibility)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    "WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL"
                    f"{excl} ORDER BY version_num ASC",
                    (memory_id, branch, *excl_params),
                )
                return await _fetch_all_dicts(cursor)
        if visibility.namespace is None:
            # Uniform fail-closed contract (all six backends, every
            # version-read path): namespace-None non-root principals never
            # reach SQL — list/fetch return [], get returns None, and
            # PermissionError raises only at the shared facade boundary
            # (`_visibility_to_user`). No default-namespace widening.
            return []
        ns = visibility.namespace
        clause, vis_params = _version_visibility_clause(
            visibility.user_id,
            visibility.group_ids,
            namespace=ns,
            exclude_namespaces=visibility.exclude_namespaces,
        )
        where = "memory_id = %s AND branch = %s AND deleted_at IS NULL"
        params: list[Any] = [memory_id, branch]
        if clause:
            where += f" AND ({clause})"
            params += list(vis_params)
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def get_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """Fetch one version snapshot with per-snapshot tenancy applied.

        ABC surface: mirrors :meth:`list_memory_versions` for a single
        ``version_num``.
        """
        cols = (
            "id, memory_id, version_num, content, category, subcategory, metadata, "
            "verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "snapshot_at, snapshot_by, change_type, commit_hash"
        )
        conn = tx.conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            excl, excl_params = _version_root_exclusion(visibility)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    "WHERE memory_id = %s AND version_num = %s AND branch = %s "
                    f"AND deleted_at IS NULL{excl}",
                    (memory_id, version_num, branch, *excl_params),
                )
                return await _fetchone_dict(cursor)
        if visibility.namespace is None:
            # Uniform fail-closed contract (all six backends, every
            # version-read path): namespace-None non-root principals never
            # reach SQL — list/fetch return [], get returns None, and
            # PermissionError raises only at the shared facade boundary
            # (`_visibility_to_user`). No default-namespace widening.
            return None
        ns = visibility.namespace
        clause, vis_params = _version_visibility_clause(
            visibility.user_id,
            visibility.group_ids,
            namespace=ns,
            exclude_namespaces=visibility.exclude_namespaces,
        )
        where = "memory_id = %s AND version_num = %s AND branch = %s AND deleted_at IS NULL"
        params: list[Any] = [memory_id, version_num, branch]
        if clause:
            where += f" AND ({clause})"
            params += list(vis_params)
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT {cols} FROM memory_versions WHERE {where}",
                params,
            )
            return await _fetchone_dict(cursor)

    async def fetch_version_contents(
        self,
        tx: Transaction,
        memory_id: str,
        version_nums: Sequence[int],
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """Return ``(version_num, content)`` rows for ``version_nums``.

        ABC-first delivery (was ``NotImplementedError`` -> route 503 on
        MySQL / MariaDB): same per-snapshot tenancy as
        :meth:`list_memory_versions` — root bypass, namespace-None
        fail-closed, then the visibility clause plus the namespace pin.
        """
        cols = "version_num, content, metadata, namespace, verbatim_content"
        conn = tx.conn
        nums = list(version_nums)
        if not nums:
            return []
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            ph = ", ".join(["%s"] * len(nums))
            excl, excl_params = _version_root_exclusion(visibility)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    f"WHERE memory_id = %s AND branch = %s "
                    f"AND version_num IN ({ph}) AND deleted_at IS NULL{excl} "
                    "ORDER BY version_num ASC",
                    (memory_id, branch, *nums, *excl_params),
                )
                return await _fetch_all_dicts(cursor)
        if visibility.namespace is None:
            # Uniform fail-closed contract (all six backends, every
            # version-read path): namespace-None non-root principals
            # never reach SQL — list/fetch return [], get returns None,
            # and PermissionError raises only at the shared facade
            # boundary (`_visibility_to_user`). No default-namespace
            # widening is ever applied.
            return []
        ns = visibility.namespace
        clause, vis_params = _version_visibility_clause(
            visibility.user_id,
            visibility.group_ids,
            namespace=ns,
            exclude_namespaces=visibility.exclude_namespaces,
        )
        ph = ", ".join(["%s"] * len(nums))
        where = f"memory_id = %s AND branch = %s AND version_num IN ({ph}) AND deleted_at IS NULL"
        params: list[Any] = [memory_id, branch, *nums]
        if clause:
            where += f" AND ({clause})"
            params += list(vis_params)
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                params,
            )
            return await _fetch_all_dicts(cursor)


class MysqlBranchRepository(BranchPortabilityMixin, BranchRepository):
    async def create_memory_branch(
        self,
        tx: Transaction,
        memory_id: str,
        name: str,
        from_commit: str | None,
        user: Any,
    ) -> dict[str, Any]:
        if not name:
            return {"success": False, "error": "Branch name required"}
        conn = tx.conn
        async with conn.cursor() as cursor:
            if self._is_root(user):
                await cursor.execute(
                    "SELECT 1 FROM memories WHERE id = %s AND deleted_at IS NULL LOCK IN SHARE MODE",
                    (memory_id,),
                )
            else:
                await cursor.execute(
                    "SELECT 1 FROM memories WHERE id = %s AND deleted_at IS NULL "
                    "AND owner_id = CAST(%s AS BINARY) AND namespace = CAST(%s AS BINARY) "
                    f"AND {ordinary_history_sql('mysql')} LOCK IN SHARE MODE",
                    (memory_id, user.user_id, user.namespace),
                )
            live = await cursor.fetchone()
            if not live:
                return {"success": False, "error": f"Memory {memory_id} not found"}

            # Read branch points from the same current view as the locked memory.
            if from_commit:
                start = await self._fetch_branch_start_by_commit(cursor, memory_id, from_commit, user)
                if not start:
                    return {"success": False, "error": "Commit not found"}
            else:
                start = await self._fetch_main_branch_start(cursor, memory_id, user)
                if not start:
                    return {"success": False, "error": "main branch not found"}

            await cursor.execute(
                """
                INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE memory_id = memory_id
                """,
                (memory_id, name, start["id"], user.user_id),
            )
            inserted = cursor.rowcount
            existing = await self._fetch_existing_branch(cursor, memory_id, name, user)
            if existing is None:
                return {
                    "success": False,
                    "error": (
                        "branch exists but its head is not visible or points at a foreign memory version; "
                        "reconciliation required"
                    ),
                }
            if existing["head_version_id"] == start["id"]:
                return {
                    "success": True,
                    "memory_id": memory_id,
                    "branch": name,
                    "commit_hash": existing["commit_hash"],
                    "created_by": user.user_id,
                    "idempotent": inserted == 0,
                }
            return {
                "success": False,
                "error": f"branch '{name}' already exists at a different head; refusing to silently move it",
            }

    @staticmethod
    def _is_root(user: Any) -> bool:
        return getattr(user, "role", None) == "root"

    async def _fetch_branch_start_by_commit(
        self,
        cursor: Any,
        memory_id: str,
        from_commit: str,
        user: Any,
    ) -> Row | None:
        scope, scope_params = _version_user_clause(user)
        await cursor.execute(
            "SELECT id, commit_hash FROM memory_versions "
            f"WHERE memory_id = %s AND commit_hash = %s AND deleted_at IS NULL{scope} LOCK IN SHARE MODE",
            (memory_id, from_commit, *scope_params),
        )
        return await _fetchone_dict(cursor)

    async def _fetch_main_branch_start(self, cursor: Any, memory_id: str, user: Any) -> Row | None:
        scope, scope_params = _version_user_clause(user, table_alias="mv")
        await cursor.execute(
            f"""
            SELECT mv.id, mv.commit_hash
              FROM memory_versions mv
              INNER JOIN memory_branches mb
                      ON mb.memory_id = mv.memory_id
                     AND mb.head_version_id = mv.id
             WHERE mv.memory_id = %s
               AND mb.name = 'main'
               AND mv.deleted_at IS NULL
               AND mb.deleted_at IS NULL{scope}
             LOCK IN SHARE MODE
            """,
            (memory_id, *scope_params),
        )
        return await _fetchone_dict(cursor)

    async def _fetch_existing_branch(
        self,
        cursor: Any,
        memory_id: str,
        name: str,
        user: Any,
    ) -> Row | None:
        scope, scope_params = _version_user_clause(user, table_alias="mv")
        await cursor.execute(
            f"""
            SELECT mb.head_version_id, mv.commit_hash
              FROM memory_branches mb
              INNER JOIN memory_versions mv
                      ON mv.id = mb.head_version_id
                     AND mv.memory_id = mb.memory_id
             WHERE mb.memory_id = %s
               AND mb.name = %s
               AND mb.deleted_at IS NULL
               AND mv.deleted_at IS NULL{scope}
             LOCK IN SHARE MODE
            """,
            (memory_id, name, *scope_params),
        )
        return await _fetchone_dict(cursor)

    async def delete_memory_branches_for_memories(self, tx: Transaction, memory_ids: Sequence[str]) -> None:
        if not memory_ids:
            return
        placeholders = ", ".join(["%s"] * len(memory_ids))
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"DELETE FROM memory_branches WHERE memory_id IN ({placeholders})",
                list(memory_ids),
            )

    async def fetch_memory_branch_heads(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]:
        if not memory_ids:
            return []
        params: list[Any] = list(memory_ids)
        # Exclude soft-deleted versions so a tombstoned higher version_num cannot
        # become the branch head (matches log/export/fetch paths; MariaDB inherits).
        conditions = [
            "deleted_at IS NULL", "version_num IS NOT NULL", f"memory_id IN ({', '.join(['%s'] * len(memory_ids))})"
        ]
        if authorized_version_uuids is not None:
            if not authorized_version_uuids:
                return []
            conditions.append(f"id IN ({', '.join(['%s'] * len(authorized_version_uuids))})")
            params.extend(authorized_version_uuids)
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT memory_id, branch, id AS head_version_id "
                "FROM ("
                "  SELECT memory_id, branch, id, version_num, "
                "         ROW_NUMBER() OVER (PARTITION BY memory_id, branch ORDER BY version_num DESC) AS rn "
                "  FROM memory_versions "
                f"  WHERE {' AND '.join(conditions)}"
                ") ranked WHERE rn = 1",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def upsert_memory_branch_head(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        head_version_id: Any,
    ) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
                VALUES (%s, %s, %s, NULL)
                ON DUPLICATE KEY UPDATE
                    head_version_id = VALUES(head_version_id),
                    deleted_at = IF(
                        EXISTS (SELECT 1 FROM memories m WHERE m.id = %s AND m.deleted_at IS NULL),
                        NULL,
                        deleted_at
                    )
                """,
                (memory_id, branch, head_version_id, memory_id),
            )


class MysqlCompressionRepository(CompressionRepository):
    async def fetch_compressed_variants_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        hard_limit: int,
    ) -> list[Row]:
        if not memory_ids:
            return []
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(memory_ids))
        where = [f"memory_id IN ({placeholders})"]
        params: list[Any] = list(memory_ids)
        if effective_owner:
            where.append("owner_id = CAST(%s AS BINARY)")
            params.append(effective_owner)
        params.append(hard_limit + 1)
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT memory_id, owner_id, winner_candidate_id, engine_id, "
                "engine_version, compressed_content, compressed_tokens, "
                "compression_ratio, quality_score, composite_score, "
                "scoring_profile, judge_model, selected_at "
                "FROM memory_compressed_variants "
                f"WHERE {' AND '.join(where)} "
                "LIMIT %s",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def compression_candidate_exists(
        self,
        tx: Transaction,
        *,
        candidate_id: str,
        memory_id: str,
        owner_id: str,
    ) -> bool:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT 1
                  FROM memory_compression_candidates
                 WHERE id = %s
                   AND memory_id = %s
                   AND owner_id = %s
                """,
                (candidate_id, memory_id, owner_id),
            )
            return await cursor.fetchone() is not None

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
        conn = tx.conn
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    INSERT INTO memory_compressed_variants (
                        memory_id, owner_id, winner_candidate_id,
                        engine_id, engine_version, compressed_content,
                        compressed_tokens, compression_ratio,
                        quality_score, composite_score,
                        scoring_profile, judge_model, selected_at
                    )
                    VALUES (
                        %s, %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        %s, %s,
                        COALESCE(%s, 'balanced'), %s,
                        COALESCE(%s, CURRENT_TIMESTAMP(6))
                    )
                    ON DUPLICATE KEY UPDATE memory_id = memory_id
                    """,
                    (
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
                    ),
                )
                return "INSERT 0 1" if cursor.rowcount else "INSERT 0 0"
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise

    async def fetch_compressed_variant_by_memory_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT owner_id, winner_candidate_id, engine_id, engine_version,
                       compressed_content, compressed_tokens, compression_ratio,
                       quality_score, composite_score, scoring_profile, judge_model,
                       selected_at
                  FROM memory_compressed_variants
                 WHERE memory_id = %s
                """,
                (memory_id,),
            )
            return await _fetchone_dict(cursor)

    async def gather_stats(self, tx: Transaction) -> CompressionStatsRow:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT COUNT(*), AVG(compression_ratio),
                       SUM(CASE WHEN quality_score IS NULL THEN 1 ELSE 0 END)
                  FROM memory_compressed_variants
                """,
            )
            row = await cursor.fetchone() or (0, None, 0)
        total, avg_ratio, unreviewed = row
        return CompressionStatsRow(
            total_compressions=int(total or 0),
            average_compression_ratio=float(avg_ratio) if avg_ratio is not None else None,
            unreviewed_compressions=int(unreviewed or 0),
        )


class MysqlMorpheusRepository(MorpheusRepository):
    """MySQL 9.0+ impl of :class:`MorpheusRepository` (item 11a).

    Translates the Postgres canonical SQL to MySQL's dialect. Notable
    differences vs. the Postgres ABC:

    * **UUID id generation**: MySQL stores ``id`` as ``CHAR(36)`` —
      the migration creates the column with ``DEFAULT (UUID())``; the
      Python impl never omits the id and lets the DB default kick in.
    * **JSON operators**: ``memories.metadata`` is a ``JSON`` column
      on MySQL 9.0+ — extraction uses ``JSON_EXTRACT`` /
      ``JSON_UNQUOTE``; key-existence uses ``JSON_CONTAINS_PATH``;
      key-deletion uses ``JSON_REMOVE`` (the inverse of the Postgres
      ``COALESCE(metadata, '{}'::jsonb) - $1`` operator).
    * **Multi-CTE UPDATE**: MySQL doesn't support writable CTEs
      feeding an UPDATE, so ``rollback_run`` decomposes into
      sequential statements inside the same ``tx`` (same pattern
      SQLite / Oracle / Db2 use; consistent with item 7's
      ``claim_due_deliveries`` decomposition).
    * **Item 11c phase writes**: cluster ids expand to ``IN (%s, ...)``;
      CONSOLIDATE uses ``JSON_CONTAINS_PATH`` / ``JSON_SET`` and EXTRACT
      uses ``ON DUPLICATE KEY UPDATE``.  Every multi-statement phase
      operation remains inside the caller's transaction.
    * **Queued execution (lease-based)**: ``supports_queue`` is ``True``.
      The claim reads candidates with ``FOR UPDATE SKIP LOCKED`` (MySQL 8+ /
      MariaDB 10.6+ InnoDB) and gates the win on a conditional phase
      ``UPDATE``, because InnoDB locking reads do not honour ``LIMIT`` under
      ``SKIP LOCKED``; the lease table is ``morpheus_run_leases`` (migration
      0079). See the queued-execution section below for the full contract.

    MariaDB overrides only writes that require MySQL's native JSON
    ``CAST`` since MariaDB stores JSON as LONGTEXT.
    """

    _ORPHAN_TIMEOUT_ERROR = "orphan_timeout_sweep"
    _PRE_CONSOLIDATE_PERMISSION_KEY = "pre_consolidate_permission_mode"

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
            # ``id`` is omitted: the table's DEFAULT UUID() populates it.
            # After the INSERT, MySQL has no RETURNING clause — fetch the
            # freshly-inserted row back via started_at + triggered_by +
            # window_hours. Single-writer semantics inside the caller's
            # ``transactional()`` make the race window benign (a
            # concurrent sweep/update would have already committed
            # before we entered this tx).
            await cursor.execute(
                """
                INSERT INTO morpheus_runs
                    (triggered_by, started_at, window_started_at, window_ended_at,
                     window_hours, cluster_min_size, config, namespace, status)
                VALUES (%s, %s, %s, %s, %s, %s, CAST(%s AS JSON), %s, 'running')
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
            raise RuntimeError("MySQL begin_run: failed to fetch inserted row id")
        return str(row[0])

    async def set_phase(self, tx: Transaction, run_id: str, phase: str) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_runs SET phase = %s WHERE id = %s",
                (phase, run_id),
            )

    # ── Queued execution (lease-based) ───────────────────────────────────
    #
    # The same lease contract SQLite serves
    # (:mod:`mnemos.persistence.morpheus_queue`): one live lease at a time,
    # an expired lease surfaces for inspection instead of being replayed,
    # and every write a claimed run makes is fenced by the token.
    #
    # Concurrency, stated once: the claim first takes the single
    # ``morpheus_claim_gate`` row ``FOR UPDATE`` and holds it until this
    # transaction commits, so the liveness read ("is another lease live?")
    # and the lease insert that follows are one serialized unit across
    # processes — a second claimer waits for the first claim's lease to
    # become visible and then sees it, instead of both observing "no live
    # lease" and each taking a different queued run. Candidate selection then
    # takes the write lock with ``FOR UPDATE SKIP LOCKED`` (MySQL 8+ /
    # MariaDB 10.6+ InnoDB) so claimers walk the queue without blocking each
    # other, but the lock is not the win condition — InnoDB locking reads do
    # not honour ``LIMIT`` under ``SKIP LOCKED``. The atomic gate is a
    # conditional phase ``UPDATE ... WHERE phase = 'queued'``: the winner's
    # flip moves the run out of ``queued`` and every other caller's flip
    # matches zero rows. The fence reads (``verify_execution_lease``,
    # ``rollback_blocked_by_lease``) lock the lease row with ``FOR UPDATE``
    # so a release or re-claim cannot commit between the check and the writes
    # it guards, and liveness is judged with the database clock inside the
    # comparing statement.

    #: This engine implements the queued-execution methods below.
    supports_queue = True

    #: Bounded pass count for the claim loop, matching the SQLite engine.
    _CLAIM_MAX_PASSES = 64

    async def fetch_run(self, tx: Transaction, run_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT "
                "id, started_at, finished_at, status, phase, triggered_by, "
                "window_started_at, window_ended_at, window_hours, cluster_min_size, "
                "memories_scanned, clusters_found, summaries_created, "
                "memories_consolidated, clusters_consolidated, triples_extracted, "
                "memories_processed_for_extraction, error, config, namespace "
                "FROM morpheus_runs WHERE id = %s",
                (run_id,),
            )
            return await _fetchone_dict(cursor)

    async def list_outstanding_runs(self, tx: Transaction) -> list[OutstandingRun]:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, config, namespace FROM morpheus_runs WHERE status = 'running' AND phase IS NOT NULL"
            )
            rows = await _fetch_all_dicts(cursor)
        out: list[OutstandingRun] = []
        for row in rows:
            out.append(
                OutstandingRun(
                    run_id=str(row["id"]),
                    namespace=row["namespace"],
                    durable_queue=parse_durable_queue_flag(row["config"]),
                )
            )
        return out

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
        self,
        tx: Transaction,
        *,
        owner: str,
        lease_seconds: float,
    ) -> tuple[str, dict, str] | None:
        conn = tx.conn
        token = uuid.uuid4().hex
        # One execution at a time, across processes: a second worker may
        # claim only when no other lease is still live. An expired lease
        # does not free the slot — its run stays ``claimed`` for operator
        # inspection, and the operator releases it. The liveness read is
        # taken against the database clock at the check.
        async with conn.cursor() as cursor:
            # The claim gate, taken first: one row, X-locked until this
            # transaction ends. The liveness read below and the lease insert
            # that follows are then one serialized unit across processes —
            # without the gate, two concurrent claimers can both observe
            # "no live lease" (the read is not a lock) and each take a
            # different queued run with SKIP LOCKED, leaving two live leases
            # at once. A second claimer blocks here until the first
            # claim's transaction commits, so its liveness read sees the
            # committed lease and stands down.
            # The gate row is created when the schema is provisioned, so the
            # claim path takes the exclusive lock directly. An INSERT IGNORE
            # here would first take a shared lock on the existing row and then
            # upgrade it, which deadlocks (error 1213) under concurrent
            # claimers. Only a missing row (hand-edited database) is repaired,
            # and then locked again.
            await cursor.execute("SELECT gate_id FROM morpheus_claim_gate WHERE gate_id = 1 FOR UPDATE")
            if await cursor.fetchone() is None:
                await cursor.execute("INSERT IGNORE INTO morpheus_claim_gate (gate_id) VALUES (1)")
                await cursor.execute("SELECT gate_id FROM morpheus_claim_gate WHERE gate_id = 1 FOR UPDATE")
                await cursor.fetchone()
            await cursor.execute(f"SELECT 1 FROM morpheus_run_leases WHERE expires_at > {_lease_clock_sql()} LIMIT 1")
            busy = await cursor.fetchone()
            if busy is not None:
                return None
            # Every pass either claims a run, parks a non-queue run, or
            # hits a write the conditional statement rejected; the counter
            # bounds the work so a row that cannot be advanced cannot spin.
            # ``skipped`` accumulates the runs this transaction has already
            # been refused: this transaction holds their ``FOR UPDATE`` locks
            # and they are still ``queued``, and SKIP LOCKED does not skip
            # locks held by the same transaction, so a plain re-read would
            # hand back the same row forever. Excluding them is what lets the
            # loop look further down the queue.
            skipped: list[str] = []
            for _ in range(self._CLAIM_MAX_PASSES):
                # Candidate selection takes the write lock with
                # ``FOR UPDATE SKIP LOCKED`` (MySQL 8+ / MariaDB 10.6+
                # InnoDB): rows another claimer holds are skipped, so the
                # two claimers walk the queue without blocking each other.
                # The lock is NOT the win condition — InnoDB locking reads
                # do not honour ``LIMIT`` under ``SKIP LOCKED`` (a skipped
                # row can still be returned by the next read), so the
                # atomic gate is the conditional ``UPDATE`` below: the
                # winner's phase flip is what moves the run out of
                # ``queued``, and every other caller's flip matches zero
                # rows and falls through to the next pass.
                candidate_sql = "SELECT id, config FROM morpheus_runs "
                candidate_sql += "WHERE status = 'running' AND phase = %s "
                if skipped:
                    candidate_sql += "AND id NOT IN (" + ", ".join(["%s"] * len(skipped)) + ") "
                candidate_sql += "ORDER BY started_at, id LIMIT 1 FOR UPDATE SKIP LOCKED"
                candidate_params: tuple[Any, ...] = (QUEUED_PHASE, *skipped)
                await cursor.execute(candidate_sql, candidate_params)
                row = await _fetchone_dict(cursor)
                if row is None:
                    return None
                run_id = str(row["id"])
                config = parsed_run_config(row["config"])
                if not config.get(DURABLE_QUEUE_KEY):
                    # Only queued API jobs are claimable. A run parked in
                    # the queued phase without the marker would be selected
                    # again on the next pass, so it is promoted to
                    # ``claimed`` (lifting it out of the queued set for
                    # operator inspection) rather than skipped. Parking is
                    # a one-way promotion, so such rows are consumed a
                    # batch at a time; the pass counter bounds the work.
                    await cursor.execute(
                        "UPDATE morpheus_runs SET phase = %s WHERE id = %s AND phase = %s",
                        (CLAIMED_PHASE, run_id, QUEUED_PHASE),
                    )
                    continue
                # Ticket first: the lease row is the claim. The expiry is
                # the server clock plus the lease interval, computed inside
                # the statement. ``ON DUPLICATE KEY UPDATE run_id = run_id``
                # means a run that still has a lease row (a stale row from
                # an expired lease) is not taken; the phase flip below is
                # the second half and only the winner reaches it.
                await cursor.execute(
                    "INSERT INTO morpheus_run_leases (run_id, owner, token, expires_at) "
                    f"VALUES (%s, %s, %s, {_lease_expiry_sql(lease_seconds)}) "
                    "ON DUPLICATE KEY UPDATE run_id = run_id",
                    (run_id, owner, token),
                )
                if int(cursor.rowcount or 0) != 1:
                    # A lease row we did not expect owns this run; treat it
                    # as taken and let the next pass look further down the
                    # queue. The run joins ``skipped`` because this
                    # transaction already holds its row lock and it is still
                    # ``queued``: SKIP LOCKED does not skip locks held by the
                    # same transaction, so without the exclusion every pass
                    # would re-select this same row until the counter ran out
                    # and the claim answered None with runs still waiting.
                    skipped.append(run_id)
                    continue
                await cursor.execute(
                    "UPDATE morpheus_runs SET phase = %s WHERE id = %s AND phase = %s",
                    (CLAIMED_PHASE, run_id, QUEUED_PHASE),
                )
                if int(cursor.rowcount or 0) != 1:
                    # Someone moved the run out of ``queued`` between the
                    # select and here; the lease we wrote describes no live
                    # claim, so drop it and try the next candidate.
                    await cursor.execute(
                        "DELETE FROM morpheus_run_leases WHERE run_id = %s AND owner = %s AND token = %s",
                        (run_id, owner, token),
                    )
                    continue
                return run_id, config, token
        return None

    async def heartbeat_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        owner: str,
        token: str,
        lease_seconds: float,
    ) -> bool:
        conn = tx.conn
        # ``expires_at > now`` is part of the WHERE clause, not a read that
        # precedes the write: a lease that already expired cannot be revived
        # by the worker that slept through its renewal window, so the fence
        # closes at the deadline rather than whenever the worker notices.
        # Both the new deadline and the comparison read the server clock
        # inside this one statement.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_run_leases "
                f"   SET expires_at = {_lease_expiry_sql(lease_seconds)} "
                " WHERE run_id = %s AND owner = %s AND token = %s "
                f"   AND expires_at > {_lease_clock_sql()}",
                (run_id, owner, token),
            )
            return int(cursor.rowcount or 0) > 0

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        conn = tx.conn
        # An expired lease is recovery evidence, not something its former
        # owner may delete: only a live lease is released.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM morpheus_run_leases "
                " WHERE run_id = %s AND owner = %s AND token = %s "
                f"   AND expires_at > {_lease_clock_sql()}",
                (run_id, owner, token),
            )
            return int(cursor.rowcount or 0) > 0

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Whether ``owner``/``token`` hold a live lease on ``run_id`` right now.

        The lease row is read under ``FOR UPDATE`` — the exclusive row lock
        is held until the caller's transaction ends, so a concurrent release
        or re-claim cannot commit between this check and the writes it
        guards (the same ordering the Postgres fence takes). Liveness is
        judged with the database clock at the check itself, not a value
        captured when the transaction began: a transaction that waited on a
        lock past the deadline sees the expiry, not the instant it began.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT owner, token FROM morpheus_run_leases "
                f" WHERE run_id = %s AND expires_at > {_lease_clock_sql()} "
                " FOR UPDATE",
                (run_id,),
            )
            row = await _fetchone_dict(cursor)
        if row is None:
            return False
        return str(row["owner"]) == str(owner) and str(row["token"]) == str(token)

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        conn = tx.conn
        # The lease rows are read under ``FOR UPDATE`` inside the same
        # transaction that performs the rollback, so a concurrent claim
        # cannot pass its own guard and commit a lease between this read
        # and the rollback that follows. An expired lease does not block:
        # its holder can no longer heartbeat and its writes are already
        # fenced off by the failed heartbeat.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT 1 AS live FROM morpheus_run_leases "
                f" WHERE run_id = %s AND expires_at > {_lease_clock_sql()} "
                " FOR UPDATE",
                (run_id,),
            )
            row = await cursor.fetchone()
        return row is not None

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
                sets.append(f"{column} = %s")
        if not sets:
            return
        args.append(run_id)
        sql = f"UPDATE morpheus_runs SET {', '.join(sets)} WHERE id = %s"
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(args))

    async def increment_extract_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        triples_extracted: int,
        memories_processed: int,
    ) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE morpheus_runs
                   SET triples_extracted = COALESCE(triples_extracted, 0) + %s,
                       memories_processed_for_extraction =
                           COALESCE(memories_processed_for_extraction, 0) + %s
                 WHERE id = %s
                """,
                (int(triples_extracted), int(memories_processed), run_id),
            )

    async def finish_run(self, tx: Transaction, run_id: str) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_runs SET status = 'success', finished_at = CURRENT_TIMESTAMP WHERE id = %s",
                (run_id,),
            )

    async def fail_run(self, tx: Transaction, run_id: str, error: str) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_runs SET status = 'failed', finished_at = CURRENT_TIMESTAMP, error = %s WHERE id = %s",
                (str(error)[:4000], run_id),
            )

    async def sweep_orphan_runs(
        self,
        tx: Transaction,
        *,
        threshold_hours: float,
    ) -> list[Row]:
        conn = tx.conn
        async with conn.cursor() as cursor:
            # MySQL has no UPDATE ... RETURNING; emulate via SELECT after
            # UPDATE inside the same tx (single-writer guarantees no race).
            await cursor.execute(
                """
                UPDATE morpheus_runs
                   SET status = 'failed',
                       error = %s,
                       finished_at = CURRENT_TIMESTAMP
                 WHERE status = 'running'
                   AND started_at < (CURRENT_TIMESTAMP - INTERVAL %s SECOND)
                """,
                (
                    self._ORPHAN_TIMEOUT_ERROR,
                    int(float(threshold_hours) * 3600),
                ),
            )
            await cursor.execute(
                """
                SELECT id, started_at FROM morpheus_runs
                 WHERE status = 'failed'
                   AND error = %s
                   AND finished_at >= CURRENT_TIMESTAMP
                """,
                (self._ORPHAN_TIMEOUT_ERROR,),
            )
            rows = await cursor.fetchall() or []
        # mysql backend returns tuples; convert to dict-shaped rows.
        return [{"id": r[0], "started_at": r[1]} for r in rows]

    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """MySQL impl of MORPHEUS rollback — see :class:`MorpheusRepository`."""
        # Rows this run created are removed and recorded below.
        await lock_memory_identities(tx, None)
        conn = tx.conn
        # Step 1: delete kg_triples tagged with this run; collect memory_ids.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM kg_triples WHERE extracted_by_run_id = %s",
                (run_id,),
            )
            await cursor.execute(
                "SELECT memory_id FROM kg_triples WHERE extracted_by_run_id = %s",
                (run_id,),
            )
        # The first DELETE actually removed them; we need to track from
        # morpheus_extract_run_memories instead (the second SELECT will
        # be empty). Let's fetch from morpheus_extract_run_memories
        # BEFORE deleting it.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT memory_id FROM morpheus_extract_run_memories WHERE run_id = %s",
                (run_id,),
            )
            run_mem_rows = await cursor.fetchall() or []
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM morpheus_extract_run_memories WHERE run_id = %s",
                (run_id,),
            )
        affected_ids = {str(r[0]) for r in run_mem_rows if r and r[0] is not None}
        # Step 3: clear triples_extracted_at on affected memories.
        if affected_ids:
            placeholders = ", ".join(["%s"] * len(affected_ids))
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"UPDATE memories SET triples_extracted_at = NULL WHERE id IN ({placeholders})",
                    tuple(affected_ids),
                )
        n_extract_reset = len(affected_ids)
        # Step 4: restore consolidated originals from metadata audit key.
        # MySQL JSON operators: JSON_UNQUOTE(JSON_EXTRACT(...)) for
        # value extraction, JSON_CONTAINS_PATH for key-existence,
        # JSON_REMOVE for key deletion. The key path is the literal
        # string with quotes: '$.pre_consolidate_permission_mode'.
        key_path = f"$.{self._PRE_CONSOLIDATE_PERMISSION_KEY}"
        memory_repo = MysqlMemoryRepository()
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id FROM memories WHERE morpheus_run_id = %s AND deleted_at IS NULL "
                "AND JSON_CONTAINS_PATH(metadata, 'one', %s) FOR UPDATE",
                (run_id, key_path),
            )
            restored = await cursor.fetchall()
            before = {
                mid: await memory_repo._read_versioned_image(tx, mid, lock=True)
                for (mid,) in restored
            }
            await cursor.execute(
                """
                UPDATE memories
                   SET consolidated_into = NULL,
                       consolidated_at = NULL,
                       permission_mode = COALESCE(
                           CAST(JSON_UNQUOTE(JSON_EXTRACT(metadata, %s)) AS UNSIGNED),
                           permission_mode
                       ),
                       metadata = JSON_REMOVE(metadata, %s),
                       morpheus_run_id = NULL
                 WHERE morpheus_run_id = %s
                   AND deleted_at IS NULL
                   AND JSON_CONTAINS_PATH(metadata, 'one', %s)
                """,
                (key_path, key_path, run_id, key_path),
            )
        for (memory_id,) in restored:
            await memory_repo._snapshot_consolidation_update(tx, memory_id, before[memory_id])
        # Step 5: audit-log the run-created memories about to be deleted.
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, owner_id, namespace
                  FROM memories
                 WHERE morpheus_run_id = %s
                   AND provenance = 'morpheus_local'
                   AND deleted_at IS NULL
                """,
                (run_id,),
            )
            run_created = await cursor.fetchall() or []
        designated = await vault_designated_run_ids(tx, run_id)
        for row in run_created:
            mid, _owner_id, _namespace = row[0], row[1], row[2]
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    INSERT INTO deletion_log (
                        id, memory_id, content_hash, owner_id, namespace,
                        requested_by, requested_at, request_kind, reason, source
                    )
                    SELECT UUID(), id,
                           'not-recorded',
                           owner_id, namespace,
                           %s, CURRENT_TIMESTAMP, 'admin_purge', %s, %s
                      FROM memories
                     WHERE id = %s
                       AND provenance = 'morpheus_local'
                       AND deleted_at IS NULL
                    """,
                    (
                        str(requested_by),
                        f"MORPHEUS rollback {run_id}",
                        json.dumps(rollback_source(run_id, mid in designated)),
                        mid,
                    ),
                )
        # Step 6: delete run-created memories.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM memories WHERE morpheus_run_id = %s "
                "AND provenance = 'morpheus_local' "
                "AND deleted_at IS NULL",
                (run_id,),
            )
            n_deleted = int(cursor.rowcount or 0)
        # Step 7: flip the run row.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE morpheus_runs SET status = 'rolled_back', "
                "finished_at = COALESCE(finished_at, CURRENT_TIMESTAMP) "
                "WHERE id = %s",
                (run_id,),
            )
            n_run = int(cursor.rowcount or 0)
        _LOG.warning(
            "[MORPHEUS] run %s rolled back: %d memories deleted, %d extract markers reset",
            run_id,
            n_deleted,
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
        """MySQL impl of MORPHEUS fetch_cluster_candidates — item 11b.

        Returns the run's cluster-window config + the candidate rows
        pre-materialised to ``list[float]`` in a single transaction.
        MySQL 9.0+ stores embeddings as a ``VECTOR`` column; we pull
        them through ``FROM_VECTOR(m.embedding)`` (the same helper
        ``_python_cosine_search`` and the federation ``feed_query``
        path use) which returns a JSON-encoded string on the wire,
        ``json.loads``'d into a ``list[float]`` here.

        ``IS DISTINCT FROM`` is not portable to MySQL/MariaDB — use
        the ``<=>`` null-safe equality operator: ``NOT (provenance
        <=> 'morpheus_local')``. MariaDB's :class:`MariadbMorpheusRepository`
        inherits this method unchanged (its override only touches
        ``begin_run`` for the JSON CAST workaround).
        """
        conn = tx.conn
        eligibility_clause = _eligibility.eligible_for_morpheus("")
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
                SELECT id, FROM_VECTOR(embedding) AS embedding_json
                  FROM memories
                 WHERE created BETWEEN %s AND %s
                   AND NOT (provenance <=> 'morpheus_local')
                   AND morpheus_run_id IS NULL
                   AND embedding IS NOT NULL
                   AND {eligibility_clause}
                   AND (%s IS NULL OR namespace = %s)
                 ORDER BY created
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
                # Some driver versions already materialise the VECTOR
                # column as an array.array('f', ...) — accept that
                # shape too rather than silently skipping the row.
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

    async def replay_scan_count(
        self,
        tx: Transaction,
        *,
        run_id: str,
    ) -> int:
        """MySQL implementation of the MORPHEUS REPLAY count — item 11d.

        MySQL/MariaDB do not support ``IS DISTINCT FROM``.  ``NOT
        (provenance <=> 'morpheus_local')`` is its null-safe equivalent:
        a NULL provenance remains eligible, exactly as it does under the
        Postgres predicate.  MariaDB inherits this count unchanged; unlike
        CLUSTER it does not touch MariaDB's separate embedding table.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT COUNT(*)
                  FROM memories m
                  JOIN morpheus_runs r ON r.id = %s
                 WHERE m.created BETWEEN r.window_started_at AND r.window_ended_at
                   AND NOT (m.provenance <=> 'morpheus_local')
                   AND m.morpheus_run_id IS NULL
                   AND {_eligibility.eligible_for_morpheus("m")}
                   AND (r.namespace IS NULL OR m.namespace = r.namespace)
                """,
                (run_id,),
            )
            row = await cursor.fetchone()
        return int((row or (0,))[0] or 0)

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """MySQL impl of MORPHEUS merge_run_config — item 11b.

        Read-modify-write on the ``config`` column. MySQL's
        ``JSON_MERGE_PATCH`` is whole-document-level and would
        clobber sibling keys the runner has been carrying (e.g. the
        ``clusters`` payload survives subsequent re-cluster calls —
        patching with a single key must not erase the rest). RMW is
        safe here because the patch is bounded to
        ``{"clusters": [...]}`` once per CLUSTER phase. ``MariadbMorpheusRepository``
        inherits this method unchanged.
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
                "UPDATE morpheus_runs SET config = CAST(%s AS JSON) WHERE id = %s",
                (json.dumps(merged), run_id),
            )

    async def phase_consolidate(
        self,
        tx: Transaction,
        *,
        run_id: str,
        consolidated_permission_mode: int,
    ) -> MorpheusConsolidationResult | None:
        """MySQL JSON/expanded-``IN`` CONSOLIDATE implementation."""
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT config, cluster_min_size, namespace FROM morpheus_runs WHERE id = %s FOR UPDATE",
                (run_id,),
            )
            run_row = await cursor.fetchone()
        if run_row is None:
            return None
        try:
            config = run_row[0] if isinstance(run_row[0], dict) else json.loads(run_row[0] or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        from mnemos.persistence.morpheus_isolation import partition_consolidation_clusters

        clusters = await partition_consolidation_clusters(tx, clusters, dialect="mysql")
        min_size = int(run_row[1])
        namespace = run_row[2]
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        audit_path = "$.pre_consolidate_permission_mode"
        memories_consolidated = 0
        clusters_consolidated = 0
        changed_memories: list[MorpheusConsolidationMemory] = []
        memory_repo = MysqlMemoryRepository()
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if len(member_ids) < min_size:
                continue
            placeholders = ",".join("%s" for _ in member_ids)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT id, recall_count, created, permission_mode,
                           consolidated_into, morpheus_run_id, metadata,
                           content, category, subcategory
                      FROM memories
                     WHERE id IN ({placeholders}) AND {eligibility_clause}
                       AND (%s IS NULL OR namespace = %s)
                     FOR UPDATE
                    """,
                    (*member_ids, namespace, namespace),
                )
                rows = await cursor.fetchall() or []
            if not rows:
                continue
            canonical = sorted(
                rows,
                key=lambda row: (-int(row[1] or 0), row[2], str(row[0])),
            )[0]
            canonical_id = str(canonical[0])
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT COUNT(*) FROM memories
                     WHERE id IN ({placeholders})
                       AND deleted_at IS NULL AND archived_at IS NULL
                       AND consolidated_into = %s AND morpheus_run_id = %s
                       AND JSON_CONTAINS_PATH(COALESCE(metadata, JSON_OBJECT()), 'one', %s)
                       AND (%s IS NULL OR namespace = %s)
                    """,
                    (*member_ids, canonical_id, run_id, audit_path, namespace, namespace),
                )
                count_row = await cursor.fetchone()
            cluster_count = int(count_row[0] if count_row else 0)
            if len(rows) + cluster_count < min_size:
                continue
            changed_ids_in_cluster: list[str] = []
            for row in rows:
                member_id = str(row[0])
                if member_id == canonical_id:
                    continue
                before = await memory_repo._read_versioned_image(tx, member_id, lock=True)
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE memories
                           SET consolidated_into = %s, consolidated_at = NOW(6),
                               permission_mode = %s, morpheus_run_id = %s,
                               metadata = JSON_SET(
                                   COALESCE(metadata, JSON_OBJECT()), %s, %s)
                         WHERE id = %s AND deleted_at IS NULL AND archived_at IS NULL
                           AND consolidated_into IS NULL AND morpheus_run_id IS NULL
                           AND (%s IS NULL OR namespace = %s)
                        """,
                        (
                            canonical_id,
                            int(consolidated_permission_mode),
                            run_id,
                            audit_path,
                            int(row[3] or 0),
                            member_id,
                            namespace,
                            namespace,
                        ),
                    )
                    updated = int(cursor.rowcount or 0)
                    cluster_count += updated
                if updated:
                    await memory_repo._snapshot_consolidation_update(tx, member_id, before)
                    changed_ids_in_cluster.append(member_id)
            if cluster_count:
                memories_consolidated += cluster_count
                clusters_consolidated += 1
                # Fetch post-change data for the memories this cluster changed
                # so the runner can write one per-memory audit entry. Bounded
                # by the cluster's own member list, so one round trip per
                # cluster keeps large runs from accumulating unbounded state.
                if changed_ids_in_cluster:
                    placeholders = ",".join("%s" for _ in changed_ids_in_cluster)
                    async with conn.cursor() as cursor:
                        await cursor.execute(
                            f"""
                            SELECT id, content, category, subcategory, metadata
                              FROM memories
                             WHERE id IN ({placeholders})
                            """,
                            tuple(changed_ids_in_cluster),
                        )
                        changed_rows = await cursor.fetchall() or []
                    for r in changed_rows:
                        changed_memories.append(
                            MorpheusConsolidationMemory(
                                id=str(r[0]),
                                content=str(r[1] or ""),
                                category=r[2],
                                subcategory=r[3],
                                metadata=_mysql_json_object(r[4]),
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
        """MySQL impl of MORPHEUS phase_synthesise_load (item 11c + F01).

        Returns ``(cluster_min_size, clusters)`` so the runner can apply
        the per-(owner_id, namespace) partition while still honoring the
        run's ``cluster_min_size`` (F01 cross-owner privacy isolation,
        b5ca7829). The ``cluster_min_size`` lives on ``morpheus_runs``
        and is read in the same SELECT as ``config`` to avoid an extra
        round-trip.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT cluster_min_size, config FROM morpheus_runs WHERE id = %s",
                (run_id,),
            )
            row = await cursor.fetchone()
        if row is None:
            return None
        cluster_min_size = int(row[0])
        try:
            config = row[1] if isinstance(row[1], dict) else json.loads(row[1] or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        loaded: list[MorpheusSynthesisCluster] = []
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if not member_ids:
                continue
            placeholders = ",".join("%s" for _ in member_ids)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT id, content, category, owner_id, namespace FROM memories "
                    f"WHERE id IN ({placeholders}) AND {eligibility_clause}",
                    tuple(member_ids),
                )
                rows = await cursor.fetchall() or []
            members = tuple(
                MorpheusSynthesisMember(
                    id=str(item[0]),
                    content=str(item[1] or ""),
                    category=item[2],
                    owner_id=item[3],
                    namespace=item[4],
                )
                for item in rows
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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memories
                    (id, content, content_hash, category, subcategory, metadata,
                     quality_rating, verbatim_content, owner_id, namespace,
                     permission_mode, morpheus_run_id, source_memories, provenance)
                VALUES (%s, %s, SHA2(%s, 256), %s, 'morpheus-synthesis', %s,
                        75, %s, %s, %s, 600, %s, CAST(%s AS JSON), 'morpheus_local')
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

    async def phase_extract_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
        min_chars: int,
        max_input_count: int,
    ) -> MorpheusExtractBatch | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT config, namespace, window_ended_at FROM morpheus_runs WHERE id = %s",
                (run_id,),
            )
            run_row = await cursor.fetchone()
        if run_row is None:
            return None
        try:
            config = run_row[0] if isinstance(run_row[0], dict) else json.loads(run_row[0] or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        if not isinstance(config, dict):
            config = {}
        eligibility_clause = _eligibility.eligible_for_morpheus("m")
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id, m.verbatim_content, m.owner_id, m.namespace
                  FROM memories m
                  LEFT JOIN morpheus_extract_failures failure ON failure.memory_id = m.id
                 WHERE {eligibility_clause}
                   AND m.created <= %s AND m.triples_extracted_at IS NULL
                   AND m.verbatim_content IS NOT NULL
                   AND CHAR_LENGTH(m.verbatim_content) >= %s
                   AND (%s IS NULL OR m.namespace = %s)
                   AND (failure.status IS NULL OR failure.status <> 'dead_letter')
                 ORDER BY m.created, m.id LIMIT %s
                """,
                (run_row[2], int(min_chars), run_row[1], run_row[1], int(max_input_count)),
            )
            rows = await cursor.fetchall() or []
        return MorpheusExtractBatch(
            config,
            run_row[1],
            tuple(
                MorpheusExtractCandidate(
                    id=str(item[0]),
                    verbatim_content=str(item[1] or ""),
                    owner_id=str(item[2]),
                    namespace=str(item[3]),
                )
                for item in rows
            ),
        )

    async def phase_extract_failure(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        max_failures: int,
        error: str,
    ) -> MorpheusExtractFailure | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id FROM memories WHERE id = %s AND triples_extracted_at IS NULL FOR UPDATE",
                (memory_id,),
            )
            if await cursor.fetchone() is None:
                return None
            await cursor.execute(
                """
                INSERT INTO morpheus_extract_failures
                    (memory_id, attempts, status, last_error, last_failed_at)
                VALUES (%s, 1,
                        CASE WHEN %s <= 1 THEN 'dead_letter' ELSE 'retryable' END,
                        %s, NOW(6))
                ON DUPLICATE KEY UPDATE
                    status = CASE WHEN attempts + 1 >= %s
                                  THEN 'dead_letter' ELSE 'retryable' END,
                    attempts = attempts + 1,
                    last_error = VALUES(last_error),
                    last_failed_at = VALUES(last_failed_at)
                """,
                (memory_id, int(max_failures), str(error)[:2000], int(max_failures)),
            )
            await cursor.execute(
                "SELECT attempts, status FROM morpheus_extract_failures WHERE memory_id = %s",
                (memory_id,),
            )
            row = await cursor.fetchone()
        return MorpheusExtractFailure(int(row[0]), str(row[1]))

    async def phase_extract_store(
        self,
        tx: Transaction,
        *,
        run_id: str,
        candidate: MorpheusExtractCandidate,
        triples: Sequence[tuple[str, str, str, str, float]],
    ) -> bool:
        conn = tx.conn
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                UPDATE memories SET triples_extracted_at = NOW(6)
                 WHERE id = %s AND triples_extracted_at IS NULL
                   AND {eligibility_clause}
                   AND (%s IS NULL OR namespace = %s)
                """,
                (candidate.id, candidate.namespace, candidate.namespace),
            )
            if int(cursor.rowcount or 0) == 0:
                return False
            await cursor.execute(
                "DELETE FROM morpheus_extract_failures WHERE memory_id = %s",
                (candidate.id,),
            )
            await cursor.execute(
                """
                INSERT INTO morpheus_extract_run_memories (run_id, memory_id)
                VALUES (%s, %s)
                ON DUPLICATE KEY UPDATE processed_at = NOW(6)
                """,
                (run_id, candidate.id),
            )
            for triple_id, subject, predicate, object_, confidence in triples:
                await cursor.execute(
                    """
                    INSERT INTO kg_triples
                        (id, subject, predicate, object, memory_id, confidence,
                         extracted_by_run_id, owner_id, namespace)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        triple_id,
                        subject,
                        predicate,
                        object_,
                        candidate.id,
                        float(confidence),
                        run_id,
                        candidate.owner_id,
                        candidate.namespace,
                    ),
                )
        await self.increment_extract_counters(
            tx,
            run_id,
            triples_extracted=len(triples),
            memories_processed=1,
        )
        return True


class MysqlCompressionQueueRepository(CompressionQueueRepository):
    """MySQL implementation of the v3.1 compression work queue."""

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
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(memory_ids))
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT id, owner_id
                  FROM memories
                 WHERE id IN ({placeholders}) AND deleted_at IS NULL
                """,
                list(memory_ids),
            )
            known = await _fetch_all_dicts(cursor)

        owner_by_id = {row["id"]: row["owner_id"] for row in known}
        enqueued: list[str] = []
        async with conn.cursor() as cursor:
            for mid in memory_ids:
                if mid not in owner_by_id:
                    continue
                await cursor.execute(
                    """
                    INSERT INTO memory_compression_queue
                        (memory_id, owner_id, reason, priority, scoring_profile)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (mid, owner_by_id[mid], reason, priority, scoring_profile),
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
        if limit <= 0:
            return 0
        where_parts: list[str] = ["m.deleted_at IS NULL"]
        params: list[Any] = [reason, priority, scoring_profile]
        if only_uncompressed:
            where_parts.append("NOT EXISTS (SELECT 1 FROM memory_compressed_variants v WHERE v.memory_id = m.id)")
        if category is not None:
            where_parts.append("m.category = %s")
            params.append(category)
        params.append(limit)

        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                f"""
                INSERT INTO memory_compression_queue
                    (memory_id, owner_id, reason, priority, scoring_profile)
                SELECT m.id, m.owner_id, %s, %s, %s
                  FROM memories m
                 WHERE {" AND ".join(where_parts)}
                 ORDER BY LENGTH(m.content) DESC
                 LIMIT %s
                """,
                params,
            )
            return int(cursor.rowcount or 0)

    async def dequeue_compression(
        self,
        tx: Transaction,
        *,
        limit: int,
    ) -> list[Row]:
        if limit <= 0:
            return []
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id
                  FROM memory_compression_queue
                 WHERE status = 'pending'
                 ORDER BY priority DESC, enqueued_at
                 LIMIT %s
                 FOR UPDATE SKIP LOCKED
                """,
                (int(limit),),
            )
            locked = await cursor.fetchall()
            queue_ids = [row[0] for row in locked]
            if not queue_ids:
                return []

            placeholders = ", ".join(["%s"] * len(queue_ids))
            await cursor.execute(
                f"""
                UPDATE memory_compression_queue
                   SET status = 'running',
                       started_at = NOW(6),
                       attempts = attempts + 1
                 WHERE id IN ({placeholders})
                """,
                queue_ids,
            )
            await cursor.execute(
                f"""
                SELECT id, memory_id, owner_id, reason, scoring_profile, attempts
                  FROM memory_compression_queue
                 WHERE id IN ({placeholders})
                """,
                queue_ids,
            )
            rows = await _fetch_all_dicts(cursor)

        by_id = {str(row["id"]): row for row in rows}
        out: list[Row] = []
        for queue_id in queue_ids:
            row = by_id.get(str(queue_id))
            if row is not None:
                row["id"] = str(row["id"])
                out.append(row)
        return out

    async def mark_compression_done(
        self,
        tx: Transaction,
        *,
        queue_id: str,
    ) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memory_compression_queue
                   SET status = 'done',
                       finished_at = NOW(6),
                       error = NULL
                 WHERE id = %s
                """,
                (queue_id,),
            )

    async def mark_compression_failed(
        self,
        tx: Transaction,
        *,
        queue_id: str,
        error: str,
    ) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memory_compression_queue
                   SET status = 'failed',
                       finished_at = NOW(6),
                       error = %s
                 WHERE id = %s
                """,
                (error, queue_id),
            )

    async def sweep_stale_compression(
        self,
        tx: Transaction,
        *,
        stale_threshold_secs: int,
        max_attempts: int,
    ) -> int:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, attempts, error
                  FROM memory_compression_queue
                 WHERE status = 'running'
                   AND (started_at IS NULL
                        OR started_at < DATE_SUB(NOW(6), INTERVAL %s SECOND))
                 FOR UPDATE SKIP LOCKED
                """,
                (int(stale_threshold_secs),),
            )
            stale_rows = await _fetch_all_dicts(cursor)
            for row in stale_rows:
                attempts = int(row["attempts"] or 0)
                error = row.get("error")
                terminalize = (
                    attempts >= max_attempts and error is not None and not str(error).startswith("infra_retry:")
                )
                if terminalize:
                    await cursor.execute(
                        """
                        UPDATE memory_compression_queue
                           SET status = 'failed',
                               finished_at = NOW(6),
                               error = %s
                         WHERE id = %s
                        """,
                        (
                            f"stranded_running: exceeded stale threshold after {attempts} attempts",
                            row["id"],
                        ),
                    )
                elif attempts >= max_attempts:
                    await cursor.execute(
                        """
                        UPDATE memory_compression_queue
                           SET status = 'pending',
                               started_at = NULL,
                               finished_at = NULL,
                               attempts = %s,
                               error = 'infra_retry: stale-recovered without content-failure breadcrumb'
                         WHERE id = %s
                        """,
                        (max(attempts - 1, 0), row["id"]),
                    )
                else:
                    await cursor.execute(
                        """
                        UPDATE memory_compression_queue
                           SET status = 'pending',
                               started_at = NULL,
                               finished_at = NULL,
                               error = NULL
                         WHERE id = %s
                        """,
                        (row["id"],),
                    )
        return len(stale_rows)

    async def _count_compressed_variants(self, conn: Any) -> int:
        """Shared read-only COUNT over ``memory_compressed_variants``.

        ``-1`` when the table is absent (pre-v3.1 schema) — the ABC
        contract says report inability, never a fabricated zero.
        Only the missing-table condition (MySQL/MariaDB errno 1146)
        maps to the sentinel; every other error (connection loss,
        timeout, syntax) propagates so the caller sees a genuine
        infrastructure failure, not a silently-returned "missing
        table".
        """
        try:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT COUNT(*) AS variants FROM memory_compressed_variants")
                row = await _fetchone_dict(cursor)
        except Exception as exc:
            # aiomysql/pymysql errors carry the numeric server errno as
            # args[0]; 1146 = ER_NO_SUCH_TABLE. Match on that alone: a text
            # match on "doesn't exist" would also swallow unrelated errors
            # (unknown column, unknown database) as an absent table.
            args = getattr(exc, "args", ())
            errno = args[0] if args and isinstance(args[0], int) else None
            if errno != 1146:
                raise
            return -1
        return int((row or {}).get("variants") or 0)

    async def get_queue_stats(self, tx: Transaction) -> dict[str, int]:
        """MySQL/MariaDB stats snapshot for the v3.5 distillation worker.

        Two SELECTs inside the supplied ``tx`` (one for the queue status
        aggregates, one for the variant count). MariaDB inherits this
        implementation via ``MariadbCompressionQueueRepository`` —
        identical SQL on both dialects. The dialect uses
        ``SUM(CASE WHEN ... THEN 1 ELSE 0 END)`` to match the existing
        ``MysqlCompressionRepository.get_stats`` aggregate style; both
        backends also accept the ``COUNT(CASE WHEN ... THEN 1 END)``
        pattern but the SUM form is the in-file convention here.
        """
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
                    SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running,
                    SUM(CASE WHEN status = 'done'    THEN 1 ELSE 0 END) AS done,
                    SUM(CASE WHEN status = 'failed'  THEN 1 ELSE 0 END) AS failed
                FROM memory_compression_queue
                """
            )
            row = await _fetchone_dict(cursor)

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
            "total": int(row.get("total") or 0),
            "pending": int(row.get("pending") or 0),
            "running": int(row.get("running") or 0),
            "done": int(row.get("done") or 0),
            "failed": int(row.get("failed") or 0),
            "variants": variants,
        }

    async def get_compressed_variants_count(self, tx: Transaction) -> int:
        """F-15 read-only variant count for the admin status route.

        Single SELECT; no write path. MariaDB inherits this
        implementation via ``MariadbCompressionQueueRepository`` —
        identical SQL on both dialects (same as ``get_queue_stats``).
        Returns ``-1`` when the ``memory_compressed_variants`` table is
        absent (pre-v3.1 schema) instead of fabricating a zero — the
        route maps that to ``null`` with a reason per the ABC contract.
        """
        return await self._count_compressed_variants(tx.conn)


class MysqlWebhookRepository(WebhookRepository):
    """MySQL/MariaDB WebhookRepository implementation.

    Implements the full 13-method ABC contract (item 5 of 12) by mirroring
    ``PostgresWebhookRepository``'s row-per-attempt semantics.  Notable
    dialect adaptations vs Postgres / SQLite:

    * ``RETURNING`` is not available in MySQL/MariaDB UPDATE statements;
      the repository SELECTs the affected rows separately after the
      ``UPDATE`` rather than relying on ``RETURNING``.
    * Partial unique indexes ``WHERE status IN (...)`` are emulated with
      generated columns whose value is NULL for terminal rows; MySQL and
      MariaDB unique indexes both permit multiple NULLs, so terminal rows
      may repeat while live rows still enforce one-attempt-per-chain.
    * ``SELECT ... FOR UPDATE SKIP LOCKED`` is supported by both MySQL
      8.0+ and MariaDB 10.6+ on InnoDB - the recovery claim query uses
      that primitive directly.
    * The Postgres advisory lock ``pg_advisory_xact_lock`` is replaced
      with a MySQL session-scoped named lock (``GET_LOCK`` /
      ``RELEASE_LOCK``); the transaction's ``_release_named_locks`` hook
      releases any lock acquired during finalize/guard.

    ``MysqlBackend.webhooks`` exposes this repository for subscription CRUD
    and delivery-history reads. ``supports_webhooks`` remains false because
    that flag advertises end-to-end event delivery, not repository access.
    The 13-method implementation is verified by the conformance gate +
    a live MariaDB integration test (``tests/test_mysql_webhook_repository.py``).
    """

    # ── helpers ──────────────────────────────────────────────────────────────

    async def _row_count(self, cursor: Any) -> int:
        """Read the affected-row count from an aiomysql cursor.

        aiomysql exposes ``cursor.rowcount`` as a synchronous attribute set
        after the most recent ``execute()``; ``UPDATE ... ON DUPLICATE KEY
        UPDATE id=id`` returns 0 for matched-but-unchanged rows and 1 for
        a fresh insert, which is exactly what the ABC expects.
        """
        return int(getattr(cursor, "rowcount", 0) or 0)

    @staticmethod
    async def _db_now(conn: Any) -> datetime:
        """Read the database clock as a tz-aware UTC ``datetime``.

        MySQL ``NOW(6)`` is session-time-zone-relative; ``MysqlBackend.open``
        pins ``SET time_zone='+00:00'`` so the value is already UTC, but we
        still call ``astimezone(UTC)`` to defend against sessions that drift.
        Aliased to ``db_now`` so the shared ``_fetchone_dict`` (which
        lowercases column names) does not collide with the function name.
        """
        async with conn.cursor() as cursor:
            await cursor.execute("SELECT NOW(6) AS db_now")
            row = await _fetchone_dict(cursor)
        value = row["db_now"] if row else None
        if not isinstance(value, datetime):
            raise RuntimeError(f"mysql: expected NOW(6) datetime from SELECT, got {value!r}")
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    # ── subscription surface ─────────────────────────────────────────────────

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
        conn = _mysql_tx(tx).conn
        events_json = json.dumps(list(events))
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO webhook_subscriptions
                    (id, url, events, secret, description, owner_id, namespace)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    subscription_id,
                    url,
                    events_json,
                    secret,
                    description,
                    owner_id,
                    namespace,
                ),
            )
            await cursor.execute(
                """
                SELECT id, url, events, description, owner_id, namespace,
                       created, revoked, revoked_at
                FROM webhook_subscriptions
                WHERE id = %s
                """,
                (subscription_id,),
            )
            row = await _fetchone_dict(cursor)
        if row is None:
            raise RuntimeError("mysql: webhook subscription insert returned no row")
        return _mysql_webhook_subscription(row)

    async def list_subscriptions(
        self,
        tx: Transaction,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
    ) -> list[WebhookSubscriptionRecord]:
        _validate_webhook_scope(owner_id, namespace, "list_subscriptions")
        conn = _mysql_tx(tx).conn
        conditions: list[str] = []
        params: list[Any] = []
        if not include_revoked:
            conditions.append("revoked = 0")
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
            conditions.append("namespace = %s")
            params.append(namespace)
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(int(limit))
        sql = (
            "SELECT id, url, events, description, owner_id, namespace, "
            "created, revoked, revoked_at "
            "FROM webhook_subscriptions "
            f"{where} ORDER BY created DESC, id ASC LIMIT %s"
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            rows = await _fetch_all_dicts(cursor)
        return [_mysql_webhook_subscription(row) for row in rows]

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

        ``created`` is a ``DATETIME(6)`` column here and the session time
        zone is pinned to UTC by ``MysqlBackend.open``, so the cursor's
        instant is bound as a naive UTC datetime — the same domain the
        column stores.

        The listing order is ``created DESC, id ASC``; "strictly after
        the cursor" therefore means an older ``created``, or the same
        ``created`` with a greater ``id``.
        """
        _validate_webhook_scope(owner_id, namespace, "list_subscriptions_page")
        conn = _mysql_tx(tx).conn
        conditions: list[str] = []
        params: list[Any] = []
        if not include_revoked:
            conditions.append("revoked = 0")
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
            conditions.append("namespace = %s")
            params.append(namespace)
        if after is not None:
            cursor_ts = _mysql_webhook_cursor_naive_utc(after.created)
            conditions.append("(created < %s OR (created = %s AND id > %s))")
            params.extend((cursor_ts, cursor_ts, after.id))
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(int(limit))
        sql = (
            "SELECT id, url, events, description, owner_id, namespace, "
            "created, revoked, revoked_at "
            "FROM webhook_subscriptions "
            f"{where} ORDER BY created DESC, id ASC LIMIT %s"
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            rows = await _fetch_all_dicts(cursor)
        return [_mysql_webhook_subscription(row) for row in rows]

    async def get_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> WebhookSubscriptionRecord | None:
        _validate_webhook_scope(owner_id, namespace, "get_subscription")
        conn = _mysql_tx(tx).conn
        conditions = ["id = %s"]
        params: list[Any] = [subscription_id]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
            conditions.append("namespace = %s")
            params.append(namespace)
        sql = (
            "SELECT id, url, events, description, owner_id, namespace, "
            "created, revoked, revoked_at FROM webhook_subscriptions WHERE " + " AND ".join(conditions)
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            row = await _fetchone_dict(cursor)
        return _mysql_webhook_subscription(row) if row is not None else None

    async def revoke_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> bool:
        _validate_webhook_scope(owner_id, namespace, "revoke_subscription")
        conn = _mysql_tx(tx).conn
        conditions = ["id = %s", "revoked = 0"]
        params: list[Any] = [subscription_id]
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
            conditions.append("namespace = %s")
            params.append(namespace)
        sql = "UPDATE webhook_subscriptions SET revoked = 1, revoked_at = NOW(6) WHERE " + " AND ".join(conditions)
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            return (await self._row_count(cursor)) > 0

    async def list_deliveries(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
        limit: int,
    ) -> list[WebhookDeliveryRecord]:
        _validate_webhook_scope(owner_id, namespace, "list_deliveries")
        conn = _mysql_tx(tx).conn
        params: list[Any] = [subscription_id]
        scope = ""
        if owner_id is not None:
            scope = " AND s.owner_id = %s AND s.namespace = %s"
            params.extend((owner_id, namespace))
        params.append(int(limit))
        sql = (
            "SELECT d.id, d.subscription_id, d.event_type, d.payload, d.payload_hash, "
            "d.attempt_num, d.status, d.response_status, d.response_body, d.error, "
            "d.scheduled_at, d.delivered_at, d.created, d.status_updated_at, "
            "d.superseded, d.lease_token, d.lease_expires_at, d.writer_revision "
            "FROM webhook_deliveries d "
            "JOIN webhook_subscriptions s ON s.id = d.subscription_id "
            f"WHERE d.subscription_id = %s{scope} "
            "ORDER BY d.created DESC, d.id ASC LIMIT %s"
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            rows = await _fetch_all_dicts(cursor)
        return [_mysql_webhook_delivery(row) for row in rows]

    # ── dispatch (outbox enqueue) ────────────────────────────────────────────

    async def dispatch_event(
        self,
        tx: Transaction,
        event_type: str,
        payload: dict[str, Any],
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> list[WebhookDeliveryIntent]:
        conn = _mysql_tx(tx).conn
        conditions = ["revoked = 0"]
        params: list[Any] = []
        if owner_id is not None:
            conditions.append("owner_id = %s")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = %s")
            params.append(namespace)
        sql_sub = "SELECT id, url, owner_id, namespace, events FROM webhook_subscriptions WHERE " + " AND ".join(
            conditions
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql_sub, tuple(params))
            subscriptions = await _fetch_all_dicts(cursor)
        body = json.dumps(
            {
                "event": event_type,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "data": payload,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        body_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()
        intents: list[WebhookDeliveryIntent] = []
        async with conn.cursor() as cursor:
            for sub in subscriptions:
                raw_events = sub.get("events")
                if isinstance(raw_events, (bytes, bytearray)):
                    raw_events = raw_events.decode("utf-8")
                if isinstance(raw_events, str):
                    try:
                        sub_events = json.loads(raw_events)
                    except (TypeError, ValueError):
                        sub_events = []
                elif isinstance(raw_events, list):
                    sub_events = raw_events
                else:
                    sub_events = []
                if event_type not in sub_events:
                    continue
                delivery_id = str(uuid.uuid4())
                await cursor.execute(
                    """
                    INSERT INTO webhook_deliveries
                      (id, subscription_id, event_type, payload, payload_hash,
                       status, scheduled_at, writer_revision)
                    VALUES (%s, %s, %s, %s, %s, 'pending', NOW(6), %s)
                    """,
                    (
                        delivery_id,
                        sub["id"],
                        event_type,
                        body,
                        body_hash,
                        webhook_constants.NEW_CODE_WRITER_REVISION,
                    ),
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

    # ── claim (one row) ──────────────────────────────────────────────────────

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
        """Mirror of ``PostgresWebhookRepository.claim_delivery``.

        MySQL/MariaDB have no ``UPDATE ... RETURNING`` so we perform the
        conditional UPDATE first, then SELECT the row back to assemble the
        ``WebhookDeliveryClaim`` (the live worker needs the subscription
        URL/secret alongside the delivery row to actually POST).

        The UPDATE uses ``NOW(6) + INTERVAL n SECOND`` for the lease
        expiry so the lease clock is the database clock - same as the
        Postgres ``clock_timestamp() + n INTERVAL`` form.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _mysql_tx(tx).conn
        # We can't reference NOW(6) in two places consistently without a
        # CTE-like construct (MySQL CTEs cannot be SELECTed in UPDATE for
        # multi-row use). Capture the current DB time once and pass it in.
        claim_now = await self._db_now(conn)
        update_sql = """
            UPDATE webhook_deliveries
            SET lease_token = %s,
                lease_expires_at = %s + INTERVAL %s SECOND,
                status = CASE WHEN status = 'pending' THEN 'retrying' ELSE status END
            WHERE id = %s
              AND scheduled_at <= %s
              AND attempt_num <= %s
              AND superseded = 0
              AND status IN ('pending', 'retrying')
              AND (lease_token IS NULL OR lease_expires_at < %s)
              AND writer_revision = %s
              AND (
                status = 'pending'
                OR NOT EXISTS (
                  -- Wrapped as a materialized derived table, not a bare
                  -- self-reference: MySQL forbids selecting directly from
                  -- the table being updated (errno 1093), even in a
                  -- correlated subquery. Postgres has no such restriction.
                  SELECT 1 FROM (SELECT * FROM webhook_deliveries) AS newer
                  WHERE newer.subscription_id = webhook_deliveries.subscription_id
                    AND newer.event_type = webhook_deliveries.event_type
                    AND newer.payload_hash = webhook_deliveries.payload_hash
                    AND newer.attempt_num > webhook_deliveries.attempt_num
                )
              )
            """
        params = (
            lease_token,
            claim_now,
            int(lease_seconds),
            delivery_id,
            claim_now,
            int(max_attempts),
            claim_now,
            int(writer_revision),
        )
        async with conn.cursor() as cursor:
            await cursor.execute(update_sql, params)
            if (await self._row_count(cursor)) == 0:
                return None
            await cursor.execute(
                _MYSQL_WEBHOOK_CLAIM_SELECT + " WHERE d.id = %s",
                (delivery_id,),
            )
            row = await _fetchone_dict(cursor)
        if row is None:
            return None
        return _mysql_webhook_claim(row, lease_token, claim_now)

    # ── claim due (recovery) ─────────────────────────────────────────────────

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
        """Recovery-side batch claim.  Uses ``SELECT ... FOR UPDATE SKIP
        LOCKED`` (MySQL 8.0+/MariaDB 10.6+ on InnoDB) inside a derived
        table joined into the UPDATE, so competing workers can grab
        different rows without coordination.
        """
        if limit <= 0:
            return []
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _mysql_tx(tx).conn
        claim_now = await self._db_now(conn)
        # The ``FOR UPDATE SKIP LOCKED`` goes inside the derived table -
        # MySQL/MariaDB accept that pattern (the subquery is the locking
        # read; the outer UPDATE then takes row locks on the chosen ids).
        # We also force the optimizer to materialize the derived table via
        # ``STRAIGHT_JOIN`` so the SKIP LOCKED scope is exactly the
        # candidate set. The inner SELECT is a self-contained subquery
        # (it filters by the column values on its own rows); the
        # correlated ``peer`` / ``newer`` checks reference the same
        # ``webhook_deliveries`` table inside EXISTS clauses.
        update_sql = """
            UPDATE webhook_deliveries d
            STRAIGHT_JOIN (
                SELECT w_inner.id, w_inner.subscription_id, w_inner.event_type,
                       w_inner.payload_hash, w_inner.attempt_num
                FROM webhook_deliveries w_inner
                WHERE w_inner.scheduled_at <= %s
                  AND w_inner.attempt_num <= %s
                  AND w_inner.status NOT IN ('succeeded', 'abandoned')
                  AND w_inner.superseded = 0
                  AND w_inner.status IN ('pending', 'retrying')
                  AND (w_inner.lease_token IS NULL OR w_inner.lease_expires_at < %s)
                  AND w_inner.writer_revision = %s
                  AND NOT EXISTS (
                    SELECT 1 FROM webhook_deliveries peer
                    WHERE peer.subscription_id = w_inner.subscription_id
                      AND peer.event_type = w_inner.event_type
                      AND peer.payload_hash = w_inner.payload_hash
                      AND peer.status = 'succeeded'
                  )
                  AND (
                    w_inner.status = 'pending'
                    OR NOT EXISTS (
                      SELECT 1 FROM webhook_deliveries newer
                      WHERE newer.subscription_id = w_inner.subscription_id
                        AND newer.event_type = w_inner.event_type
                        AND newer.payload_hash = w_inner.payload_hash
                        AND newer.attempt_num > w_inner.attempt_num
                    )
                  )
                ORDER BY w_inner.scheduled_at
                LIMIT %s
                FOR UPDATE SKIP LOCKED
            ) AS cand ON cand.id = d.id
            SET d.lease_token = %s,
                d.lease_expires_at = %s + INTERVAL %s SECOND,
                d.status = CASE WHEN d.status = 'pending' THEN 'retrying' ELSE d.status END
            """
        params = (
            claim_now,
            int(max_attempts),
            claim_now,
            int(writer_revision),
            int(limit),
            lease_token,
            claim_now,
            int(lease_seconds),
        )
        async with conn.cursor() as cursor:
            await cursor.execute(update_sql, params)
            # After the UPDATE, SELECT back the rows we now own so we
            # can build WebhookDeliveryClaim objects. The lease_token
            # projection in the SELECT lets us sanity-check that the
            # token we wrote round-tripped.
            await cursor.execute(
                _MYSQL_WEBHOOK_CLAIM_SELECT
                + """
                WHERE d.id IN (
                    SELECT id FROM webhook_deliveries
                    WHERE lease_token = %s AND lease_expires_at >= %s
                )
                ORDER BY d.scheduled_at
                """,
                (lease_token, claim_now),
            )
            rows = await _fetch_all_dicts(cursor)
        return [_mysql_webhook_claim(row, lease_token, claim_now) for row in rows]

    # ── guard (pre-send fence) ───────────────────────────────────────────────

    async def guard_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, subscription_id, event_type, payload_hash, attempt_num "
                "FROM webhook_deliveries WHERE id = %s",
                (delivery_id,),
            )
            delivery = await _fetchone_dict(cursor)
            if delivery is None:
                return False
        # Capture the database clock once so lease comparisons across
        # SELECT and UPDATE are consistent.
        now = await self._db_now(conn)
        # Acquire a chain-scoped MySQL session lock so finalize/guard serialize
        # per (subscription, event_type, payload_hash).  The transaction's
        # ``_release_named_locks`` hook releases it on commit/rollback.
        lock_name = _mysql_webhook_chain_lock_name(delivery)
        tx_obj = _mysql_tx(tx)
        held = tx_obj.named_lock_held(lock_name)
        if not held:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT GET_LOCK(%s, %s)", (lock_name, 10))
                got = await cursor.fetchone()
            got_value = got[0] if got else 0
            if int(got_value or 0) != 1:
                return False
            tx_obj.hold_named_lock(lock_name)

        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT EXISTS (
                  SELECT 1 FROM webhook_deliveries
                  WHERE id = %s
                    AND lease_token = %s
                    AND lease_expires_at > %s
                    AND status IN ('pending', 'retrying')
                    AND superseded = 0
                )
                """,
                (delivery_id, lease_token, now),
            )
            row = await cursor.fetchone()
        is_live = bool(row[0]) if row else False
        if not is_live:
            return False

        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT EXISTS (
                  SELECT 1 FROM webhook_deliveries peer
                  WHERE peer.subscription_id = %s
                    AND peer.event_type = %s
                    AND peer.payload_hash = %s
                    AND peer.status = 'succeeded'
                    AND peer.id <> %s
                )
                """,
                (
                    delivery["subscription_id"],
                    delivery["event_type"],
                    delivery["payload_hash"],
                    delivery_id,
                ),
            )
            row = await cursor.fetchone()
        peer_succeeded = bool(row[0]) if row else False
        if peer_succeeded:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'abandoned',
                        superseded = 1,
                        response_status = NULL,
                        response_body = NULL,
                        error = 'succeeded-chain-peer-before-send',
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND lease_expires_at > %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (delivery_id, lease_token, now),
                )
            return False

        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT EXISTS (
                  SELECT 1 FROM webhook_deliveries newer
                  WHERE newer.subscription_id = %s
                    AND newer.event_type = %s
                    AND newer.payload_hash = %s
                    AND newer.attempt_num > %s
                    AND newer.status IN ('pending', 'retrying')
                    AND newer.superseded = 0
                )
                """,
                (
                    delivery["subscription_id"],
                    delivery["event_type"],
                    delivery["payload_hash"],
                    delivery["attempt_num"],
                ),
            )
            row = await cursor.fetchone()
        live_successor = bool(row[0]) if row else False
        if live_successor:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'abandoned',
                        superseded = 1,
                        status_updated_at = NOW(6),
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND lease_expires_at > %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (delivery_id, lease_token, now),
                )
            return False
        return True

    # ── release (pre-send cancel) ─────────────────────────────────────────────

    async def release_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE webhook_deliveries
                SET lease_token = NULL,
                    lease_expires_at = NULL
                WHERE id = %s
                  AND lease_token = %s
                """,
                (delivery_id, lease_token),
            )
            updated = (await self._row_count(cursor)) > 0
            if not updated:
                return False
            await cursor.execute(
                "SELECT status, superseded FROM webhook_deliveries WHERE id = %s",
                (delivery_id,),
            )
            row = await _fetchone_dict(cursor)
        if row is None:
            return False
        if row["status"] not in ("pending", "retrying"):
            return False
        if bool(row["superseded"]):
            return False
        return True

    # ── finalize (atomic per-attempt terminalization) ─────────────────────────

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

        conn = _mysql_tx(tx).conn
        # Load the row under the chain lock so concurrent finalize calls
        # serialize per (subscription, event_type, payload_hash).
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT d.id, d.subscription_id, d.event_type, d.payload,
                       d.payload_hash, d.attempt_num, d.status,
                       s.url, s.secret, s.revoked, s.owner_id, s.namespace
                FROM webhook_deliveries d
                JOIN webhook_subscriptions s ON s.id = d.subscription_id
                WHERE d.id = %s
                """,
                (delivery_id,),
            )
            delivery = await _fetchone_dict(cursor)
        if delivery is None:
            return WebhookFinalizationResult(applied=False)
        lock_name = _mysql_webhook_chain_lock_name(delivery)
        tx_obj = _mysql_tx(tx)
        held = tx_obj.named_lock_held(lock_name)
        if not held:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT GET_LOCK(%s, %s)", (lock_name, 10))
                got = await cursor.fetchone()
            got_value = got[0] if got else 0
            if int(got_value or 0) != 1:
                # Same chain is currently being finalized by another
                # worker; we lose the race and converge as no-op.
                return WebhookFinalizationResult(applied=False)
            tx_obj.hold_named_lock(lock_name)

        # Capture the database clock once so the success / failure /
        # exhaustion branches all compare against the same "now".
        now = await self._db_now(conn)

        # ── Success path ────────────────────────────────────────────────────
        if outcome.succeeded:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT EXISTS (
                      SELECT 1 FROM webhook_deliveries peer
                      WHERE peer.subscription_id = %s
                        AND peer.event_type = %s
                        AND peer.payload_hash = %s
                        AND peer.status = 'succeeded'
                        AND peer.id <> %s
                    )
                    """,
                    (
                        delivery["subscription_id"],
                        delivery["event_type"],
                        delivery["payload_hash"],
                        delivery_id,
                    ),
                )
                row = await cursor.fetchone()
            peer_succeeded = bool(row[0]) if row else False
            if peer_succeeded:
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE webhook_deliveries
                        SET status = 'abandoned',
                            superseded = 1,
                            response_status = %s,
                            response_body = %s,
                            error = %s,
                            lease_token = NULL,
                            lease_expires_at = NULL
                        WHERE id = %s
                          AND lease_token = %s
                          AND status IN ('pending', 'retrying')
                          AND superseded = 0
                        """,
                        (
                            outcome.response_status,
                            outcome.response_body,
                            outcome.error,
                            delivery_id,
                            lease_token,
                        ),
                    )
                    applied = (await self._row_count(cursor)) > 0
                return WebhookFinalizationResult(applied=applied, status="abandoned")

            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'succeeded',
                        superseded = 0,
                        response_status = %s,
                        response_body = %s,
                        error = NULL,
                        delivered_at = NOW(6),
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (
                        outcome.response_status,
                        outcome.response_body,
                        delivery_id,
                        lease_token,
                    ),
                )
                applied = (await self._row_count(cursor)) > 0
            if not applied:
                # The lease/token did not match (someone else already
                # terminalized this attempt).  Converge via the same
                # peer-succeeded abandonment, otherwise clear the stale
                # lease so recovery can pick it up.
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE webhook_deliveries
                        SET status = 'abandoned',
                            superseded = 1,
                            response_status = %s,
                            response_body = %s,
                            error = %s,
                            lease_token = NULL,
                            lease_expires_at = NULL
                        WHERE id = %s
                          AND lease_token = %s
                          AND status IN ('pending', 'retrying')
                          AND superseded = 0
                        """,
                        (
                            outcome.response_status,
                            outcome.response_body,
                            outcome.error,
                            delivery_id,
                            lease_token,
                        ),
                    )
                    abandoned = (await self._row_count(cursor)) > 0
                if abandoned:
                    return WebhookFinalizationResult(
                        applied=True,
                        status="abandoned",
                    )
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE webhook_deliveries
                        SET lease_token = NULL,
                            lease_expires_at = NULL
                        WHERE id = %s AND lease_token = %s
                        """,
                        (delivery_id, lease_token),
                    )
                return WebhookFinalizationResult(applied=False)

            # Abandon free live successors that this success makes obsolete.
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT newer.id FROM webhook_deliveries newer
                    WHERE newer.subscription_id = %s
                      AND newer.event_type = %s
                      AND newer.payload_hash = %s
                      AND newer.attempt_num > %s
                      AND newer.status IN ('pending', 'retrying')
                      AND newer.superseded = 0
                      AND (newer.lease_token IS NULL OR newer.lease_expires_at < NOW(6))
                    ORDER BY newer.attempt_num ASC
                    """,
                    (
                        delivery["subscription_id"],
                        delivery["event_type"],
                        delivery["payload_hash"],
                        delivery["attempt_num"],
                    ),
                )
                successors = await _fetch_all_dicts(cursor)
            for successor in successors:
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE webhook_deliveries
                        SET status = 'abandoned',
                            superseded = 1,
                            status_updated_at = NOW(6),
                            lease_token = NULL,
                            lease_expires_at = NULL
                        WHERE id = %s
                          AND status IN ('pending', 'retrying')
                          AND superseded = 0
                          AND (lease_token IS NULL OR lease_expires_at < NOW(6))
                        """,
                        (successor["id"],),
                    )
            return WebhookFinalizationResult(applied=True, status="succeeded")

        # ── Failure path ────────────────────────────────────────────────────
        # Revoked subscription -> abandoned, no successor.
        if delivery["revoked"]:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'abandoned',
                        superseded = 0,
                        error = 'subscription revoked',
                        delivered_at = NOW(6),
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND lease_expires_at >= %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (delivery_id, lease_token, now),
                )
                applied = (await self._row_count(cursor)) > 0
            return WebhookFinalizationResult(
                applied=applied,
                status="abandoned" if applied else None,
            )

        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT EXISTS (
                  SELECT 1 FROM webhook_deliveries peer
                  WHERE peer.subscription_id = %s
                    AND peer.event_type = %s
                    AND peer.payload_hash = %s
                    AND peer.status = 'succeeded'
                    AND peer.id <> %s
                )
                """,
                (
                    delivery["subscription_id"],
                    delivery["event_type"],
                    delivery["payload_hash"],
                    delivery_id,
                ),
            )
            row = await cursor.fetchone()
        peer_succeeded = bool(row[0]) if row else False
        if peer_succeeded:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'abandoned',
                        superseded = 1,
                        response_status = %s,
                        response_body = %s,
                        error = %s,
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND lease_expires_at >= %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (
                        outcome.response_status,
                        outcome.response_body,
                        outcome.error,
                        delivery_id,
                        lease_token,
                        now,
                    ),
                )
                applied = (await self._row_count(cursor)) > 0
            return WebhookFinalizationResult(applied=applied, status="abandoned")

        next_attempt = int(delivery["attempt_num"]) + 1
        if next_attempt > max_attempts:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'abandoned',
                        superseded = 0,
                        response_status = %s,
                        response_body = %s,
                        error = %s,
                        delivered_at = NOW(6),
                        lease_token = NULL,
                        lease_expires_at = NULL
                    WHERE id = %s
                      AND lease_token = %s
                      AND lease_expires_at >= %s
                      AND status IN ('pending', 'retrying')
                      AND superseded = 0
                    """,
                    (
                        outcome.response_status,
                        outcome.response_body,
                        outcome.error,
                        delivery_id,
                        lease_token,
                        now,
                    ),
                )
                applied = (await self._row_count(cursor)) > 0
            return WebhookFinalizationResult(
                applied=applied,
                status="abandoned" if applied else None,
            )

        # Retryable failure: terminalize owned attempt, then enqueue
        # at most one successor at the configured backoff time.
        backoff_seconds = backoff_list[int(delivery["attempt_num"]) - 1]
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT EXISTS (
                  SELECT 1 FROM webhook_deliveries newer
                  WHERE newer.subscription_id = %s
                    AND newer.event_type = %s
                    AND newer.payload_hash = %s
                    AND newer.attempt_num > %s
                )
                """,
                (
                    delivery["subscription_id"],
                    delivery["event_type"],
                    delivery["payload_hash"],
                    delivery["attempt_num"],
                ),
            )
            row = await cursor.fetchone()
        successor_exists = bool(row[0]) if row else False

        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE webhook_deliveries
                SET status = 'abandoned',
                    superseded = 1,
                    response_status = %s,
                    response_body = %s,
                    error = %s,
                    lease_token = NULL,
                    lease_expires_at = NULL
                WHERE id = %s
                  AND lease_token = %s
                  AND lease_expires_at >= %s
                  AND status IN ('pending', 'retrying')
                  AND superseded = 0
                """,
                (
                    outcome.response_status,
                    outcome.response_body,
                    outcome.error,
                    delivery_id,
                    lease_token,
                    now,
                ),
            )
            applied = (await self._row_count(cursor)) > 0
        if not applied:
            return WebhookFinalizationResult(applied=False)
        successor_id: str | None = None
        if not successor_exists:
            # Compute scheduled_at via Python so the backoff is honored
            # even when the DB clock differs from the worker clock.
            scheduled_at = datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
            # Convert to naive UTC for binding to DATETIME(6) under the
            # session UTC time_zone.
            if scheduled_at.tzinfo is not None:
                scheduled_at_naive = scheduled_at.astimezone(timezone.utc).replace(tzinfo=None)
            else:
                scheduled_at_naive = scheduled_at
            new_id = str(uuid.uuid4())
            # MySQL has no partial unique indexes; we emulate with the
            # live_chain_key generated column. ``ON DUPLICATE KEY UPDATE
            # id=id`` is the standard idiom for "insert if absent" and
            # works here because the generated column is NULL for all
            # terminal rows (the unique index allows multiple NULLs).
            try:
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        INSERT INTO webhook_deliveries
                          (id, subscription_id, event_type, payload, payload_hash,
                           attempt_num, status, scheduled_at, writer_revision)
                        VALUES (%s, %s, %s, %s, %s, %s, 'pending', %s, %s)
                        """,
                        (
                            new_id,
                            delivery["subscription_id"],
                            delivery["event_type"],
                            delivery["payload"],
                            delivery["payload_hash"],
                            next_attempt,
                            scheduled_at_naive,
                            webhook_constants.NEW_CODE_WRITER_REVISION,
                        ),
                    )
                    successor_id = new_id
            except Exception as exc:
                # 1062 (duplicate key) means another writer raced us to
                # insert this chain's next attempt. That's fine — the
                # other writer's row owns the forward direction.
                if not _is_unique_violation(exc):
                    raise
                successor_id = None
        return WebhookFinalizationResult(
            applied=True,
            status="abandoned",
            successor_delivery_id=successor_id,
        )

    # ── audit-only response body capture ─────────────────────────────────────

    async def store_delivery_response_body(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        response_body: str,
    ) -> bool:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE webhook_deliveries SET response_body = %s WHERE id = %s",
                (response_body, delivery_id),
            )
            return (await self._row_count(cursor)) > 0

    # ── chain repair sweep ───────────────────────────────────────────────────

    async def repair_delivery_chains(self, tx: Transaction) -> int:
        """Idempotent sweep: terminalize live attempts that have been made
        obsolete by a newer attempt or a succeeded peer.  Mirrors the
        Postgres ``repair_delivery_chains`` / ``repair.WEBHOOK_RETRY_
        SUCCESSOR_REPAIR_SQL`` (repair.py:10-37) shape, adapted for
        MySQL/MariaDB.

        The ``(lease_token IS NULL OR lease_expires_at < NOW(6))`` clause
        preserves the live-worker invariant: never steal an unexpired
        lease; only terminalize rows that are safe to abandon.
        """
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE webhook_deliveries d
                SET status = 'abandoned',
                    superseded = 1,
                    status_updated_at = NOW(6),
                    lease_token = NULL,
                    lease_expires_at = NULL
                WHERE d.status IN ('pending', 'retrying')
                  AND d.superseded = 0
                  AND (d.lease_token IS NULL OR d.lease_expires_at < NOW(6))
                  AND (
                    EXISTS (
                      -- Materialized derived table, not a bare self-reference
                      -- to the table being updated (errno 1093).
                      SELECT 1 FROM (SELECT * FROM webhook_deliveries) AS newer
                      WHERE newer.subscription_id = d.subscription_id
                        AND newer.event_type = d.event_type
                        AND newer.payload_hash = d.payload_hash
                        AND newer.attempt_num > d.attempt_num
                    )
                    OR EXISTS (
                      SELECT 1 FROM (SELECT * FROM webhook_deliveries) AS peer
                      WHERE peer.subscription_id = d.subscription_id
                        AND peer.event_type = d.event_type
                        AND peer.payload_hash = d.payload_hash
                        AND peer.status = 'succeeded'
                    )
                  )
                """
            )
            return await self._row_count(cursor)

    # ── legacy dispatcher support (insert_subscription / fetch_deliveries) ──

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
        await self.create_subscription(
            tx,
            subscription_id=subscription_id,
            url=url,
            events=events,
            secret=secret or "",
            description=None,
            owner_id=owner_id,
            namespace=namespace,
        )
        return subscription_id

    async def fetch_deliveries(self, tx: Transaction, subscription_id: str | None = None) -> list[Row]:
        conn = _mysql_tx(tx).conn
        if subscription_id is None:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT * FROM webhook_deliveries ORDER BY created ASC, id ASC")
                return await _fetch_all_dicts(cursor)
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT * FROM webhook_deliveries WHERE subscription_id = %s ORDER BY created ASC, id ASC",
                (subscription_id,),
            )
            return await _fetch_all_dicts(cursor)


# ── row normalizers ──────────────────────────────────────────────────────────


_MYSQL_WEBHOOK_CLAIM_SELECT = (
    "SELECT d.id, d.subscription_id, d.event_type, d.payload, d.payload_hash, "
    "d.attempt_num, d.status, d.response_status, d.response_body, d.error, "
    "d.scheduled_at, d.delivered_at, d.created, d.status_updated_at, "
    "d.superseded, d.lease_token, d.lease_expires_at, d.writer_revision, "
    "d.lease_token AS lease_token_echo, "
    "s.url, s.secret, s.revoked, s.owner_id, s.namespace "
    "FROM webhook_deliveries d "
    "JOIN webhook_subscriptions s ON s.id = d.subscription_id"
)


def _validate_webhook_scope(owner_id: str | None, namespace: str | None, method: str) -> None:
    if (owner_id is None) != (namespace is None):
        raise ValueError(
            f"{method} requires both owner_id and namespace to be set, or both to be None for a root/operator view"
        )


def _mysql_webhook_datetime(value: Any) -> datetime:
    """Promote a MySQL DATETIME(6) value into a tz-aware UTC datetime.

    MySQL DATETIME(6) is session-time-zone-relative; MysqlBackend.open
    pins ``SET time_zone = '+00:00'`` so the value comes back as a
    naive datetime already in UTC.  Anything else (TIMESTAMP, string
    from a backfill, etc.) is normalized to UTC for callers.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (bytes, bytearray)):
        parsed = datetime.fromisoformat(value.decode("utf-8"))
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"mysql: expected datetime, got {type(value).__name__}")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _mysql_webhook_cursor_naive_utc(value: datetime | str) -> datetime:
    """Normalize a webhook listing cursor position to a naive UTC datetime.

    ``created`` is a ``DATETIME(6)`` column and the MySQL/MariaDB
    session time zone is pinned to UTC, so the column stores a naive
    UTC wall clock. The cursor position is normalized to that same
    domain so the keyset comparison happens in one unit. An aware
    value is converted to UTC first; a naive value is taken as UTC
    already, never as a local wall clock.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (bytes, bytearray)):
        parsed = datetime.fromisoformat(value.decode("utf-8"))
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"mysql: expected datetime, got {type(value).__name__}")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


def _mysql_webhook_subscription(row: Any) -> WebhookSubscriptionRecord:
    raw_events = row.get("events") if isinstance(row, dict) else None
    if raw_events is None:
        events: tuple[str, ...] = ()
    elif isinstance(raw_events, (bytes, bytearray)):
        events = tuple(json.loads(raw_events.decode("utf-8")))
    elif isinstance(raw_events, str):
        events = tuple(json.loads(raw_events))
    elif isinstance(raw_events, (list, tuple)):
        events = tuple(str(e) for e in raw_events)
    else:
        events = ()
    return WebhookSubscriptionRecord(
        id=str(row["id"]),
        url=row["url"],
        events=events,
        description=row.get("description"),
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        created=_mysql_webhook_datetime(row["created"]),
        revoked=bool(row["revoked"]),
        revoked_at=(_mysql_webhook_datetime(row["revoked_at"]) if row.get("revoked_at") is not None else None),
    )


def _mysql_webhook_delivery(row: Any) -> WebhookDeliveryRecord:
    status = row["status"]
    if status not in ("pending", "retrying", "succeeded", "abandoned"):
        raise ValueError(f"unexpected webhook_deliveries status {status!r}")
    return WebhookDeliveryRecord(
        id=str(row["id"]),
        subscription_id=str(row["subscription_id"]),
        event_type=row["event_type"],
        payload=row["payload"],
        payload_hash=row["payload_hash"],
        attempt_num=int(row["attempt_num"]),
        status=status,  # type: ignore[arg-type]
        response_status=row.get("response_status"),
        response_body=row.get("response_body"),
        error=row.get("error"),
        scheduled_at=_mysql_webhook_datetime(row["scheduled_at"]),
        delivered_at=(_mysql_webhook_datetime(row["delivered_at"]) if row.get("delivered_at") is not None else None),
        created=_mysql_webhook_datetime(row["created"]),
        status_updated_at=_mysql_webhook_datetime(row["status_updated_at"]),
        superseded=bool(row["superseded"]),
        lease_token=str(row["lease_token"]) if row.get("lease_token") is not None else None,
        lease_expires_at=(
            _mysql_webhook_datetime(row["lease_expires_at"]) if row.get("lease_expires_at") is not None else None
        ),
        writer_revision=int(row["writer_revision"] or 0),
    )


def _mysql_webhook_claim(row: Any, lease_token: str, claim_now: datetime) -> WebhookDeliveryClaim:
    # ``claim_due_deliveries`` projects ``lease_token`` as
    # ``lease_token_echo`` for a sanity check that the token we wrote
    # round-tripped; ``claim_delivery`` does not because we never wrote
    # the value via a separate RETURNING projection.  We accept both.
    row_token = row.get("lease_token")
    if row_token is None:
        row_token = row.get("lease_token_echo")
    if row_token is not None and str(row_token) != lease_token:
        raise ValueError("mysql: lease_token returned by UPDATE does not match caller-supplied token")
    delivery = _mysql_webhook_delivery(row)
    return WebhookDeliveryClaim(
        delivery=delivery,
        lease_token=lease_token,
        lease_expires_at=_mysql_webhook_datetime(row["lease_expires_at"]),
        claim_db_now=claim_now,
        url=row["url"],
        secret=row.get("secret") or "",
        subscription_revoked=bool(row["revoked"]),
        owner_id=row["owner_id"],
        namespace=row["namespace"],
    )


def _mysql_webhook_chain_lock_name(delivery: Any) -> str:
    """Stable MySQL session-lock name for one webhook retry chain.

    Mirrors ``webhook_chain._delivery_chain_lock_key`` semantics.  MySQL
    named locks are scoped to the connection (``GET_LOCK`` returns the
    same handle for the same name on the same connection), so we hash
    the (subscription, event_type, payload_hash) triple and prefix it
    with a deterministic, short namespace tag to keep the lock name
    inside MySQL's 64-character limit.
    """
    key = f"mnemos:webhook:chain:{delivery['subscription_id']}:{delivery['event_type']}:{delivery['payload_hash']}"
    # MySQL 5.7+ accepts up to 64 chars; the chain triple is well under.
    return key[:64]


class MysqlConsultationAuditRepository(ConsultationAuditRepository):
    _AUDIT_CHAIN_LOCK_NAME = "mnemos_audit_global"
    _AUDIT_CHAIN_LOCK_TIMEOUT_SECS = 10

    async def _insert_audit_link_locked(
        self,
        tx: Transaction,
        cursor: Any,
        *,
        audit_id: str,
        consultation_id: str | None,
        prompt: str,
        prompt_hash: str,
        provider: str | None,
        model: str | None = None,
        response_text: str,
        response_hash: str,
        task_type: str | None,
        quality_score: Any | None,
        latency_ms: Any | None = None,
        cost_usd: Any | None = None,
        genesis_hash: str = "",
    ) -> str:
        lock_name = self._AUDIT_CHAIN_LOCK_NAME
        named_lock_held = getattr(tx, "named_lock_held", None)
        hold_named_lock = getattr(tx, "hold_named_lock", None)
        release_immediately = hold_named_lock is None

        if not (callable(named_lock_held) and named_lock_held(lock_name)):
            await cursor.execute(
                "SELECT GET_LOCK(%s, %s)",
                (lock_name, self._AUDIT_CHAIN_LOCK_TIMEOUT_SECS),
            )
            lock_row = await cursor.fetchone()
            if isinstance(lock_row, dict):
                lock_value = next(iter(lock_row.values()), 0)
            else:
                lock_value = lock_row[0] if lock_row else 0
            if int(lock_value or 0) != 1:
                raise TimeoutError(f"Timed out acquiring MySQL audit chain lock {lock_name!r}")
            if callable(hold_named_lock):
                hold_named_lock(lock_name)

        try:
            await cursor.execute(
                """
                SELECT id, chain_hash
                  FROM graeae_audit_log
                 WHERE deleted_at IS NULL
                 ORDER BY sequence_num DESC
                 LIMIT 1
                """
            )
            prev = await _fetchone_dict(cursor)
            prev_id = prev["id"] if prev else None
            prev_chain_hash = prev["chain_hash"] if prev else genesis_hash
            chain_hash = hashlib.sha256((prev_chain_hash + prompt_hash + response_hash).encode()).hexdigest()
            await cursor.execute(
                """
                INSERT INTO graeae_audit_log (
                    id, consultation_id, prompt, prompt_hash, provider, model, response_text,
                    response_hash, chain_hash, prev_id, prev_chain_hash, task_type, quality_score,
                    latency_ms, cost_usd
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s
                )
                """,
                (
                    audit_id,
                    consultation_id,
                    prompt,
                    prompt_hash,
                    provider,
                    model,
                    response_text,
                    response_hash,
                    chain_hash,
                    prev_id,
                    prev_chain_hash,
                    task_type or "reasoning",
                    quality_score,
                    latency_ms,
                    cost_usd,
                ),
            )
        finally:
            if release_immediately:
                await cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
        return audit_id

    async def fetch_recommended_model(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        from mnemos.core.recommendation import choose_recommended_model

        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT provider, model_id, display_name, input_cost_per_mtok, output_cost_per_mtok,
                       capabilities, COALESCE(graeae_weight, 0) AS graeae_weight, context_window
                  FROM model_registry
                 WHERE available = TRUE
                   AND deprecated = FALSE
                """
            )
            rows = await _fetch_all_dicts(cursor)
        return choose_recommended_model(rows, task_type, cost_budget, quality_floor)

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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT provider
                  FROM model_registry
                 WHERE model_id = %s
                   AND available = TRUE
                   AND deprecated = FALSE
                """,
                (model,),
            )
            row = await _fetchone_dict(cursor)
            if row is not None:
                return row["provider"]

            if "/" not in model:
                return None

            head, tail = model.split("/", 1)
            await cursor.execute(
                """
                SELECT provider
                  FROM model_registry
                 WHERE provider = %s
                   AND model_id = %s
                   AND available = TRUE
                   AND deprecated = FALSE
                """,
                (head, tail),
            )
            row = await _fetchone_dict(cursor)
            return row["provider"] if row is not None else None

    async def fetch_available_models(self, tx: Transaction) -> list[Row]:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT provider, model_id, display_name
                  FROM model_registry
                 WHERE available = TRUE
                   AND deprecated = FALSE
                 ORDER BY graeae_weight IS NULL, graeae_weight DESC, model_id ASC
                """
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_model_provider(self, tx: Transaction, model_id: str) -> str | None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT provider
                  FROM model_registry
                 WHERE model_id = %s
                   AND available = TRUE
                   AND deprecated = FALSE
                 LIMIT 1
                """,
                (model_id,),
            )
            row = await _fetchone_dict(cursor)
            return row["provider"] if row is not None else None

    async def insert_consultation_audit(self, tx: Transaction, **kwargs: Any) -> str:
        audit_id = str(kwargs.get("id") or uuid.uuid4().hex)
        prompt = kwargs.get("prompt") or ""
        response_text = kwargs.get("response_text") or kwargs.get("response") or ""
        prompt_hash = kwargs.get("prompt_hash") or hashlib.sha256(prompt.encode()).hexdigest()
        response_hash = kwargs.get("response_hash") or hashlib.sha256(response_text.encode()).hexdigest()

        async with tx.conn.cursor() as cursor:
            await self._insert_audit_link_locked(
                tx,
                cursor,
                audit_id=audit_id,
                consultation_id=kwargs.get("consultation_id"),
                prompt=prompt,
                prompt_hash=prompt_hash,
                provider=kwargs.get("provider"),
                model=kwargs.get("model"),
                response_text=response_text,
                response_hash=response_hash,
                task_type=kwargs.get("task_type"),
                quality_score=kwargs.get("quality_score"),
                latency_ms=kwargs.get("latency_ms"),
                cost_usd=kwargs.get("cost_usd"),
                genesis_hash=kwargs.get("genesis_hash") or "",
            )
        return audit_id

    async def fetch_consultation_audits(
        self,
        tx: Transaction,
        *,
        consultation_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Row]:
        sql = """
            SELECT id, sequence_num, consultation_id, prompt, prompt_hash, provider, model,
                   response_text, response_hash, chain_hash, prev_id, prev_chain_hash,
                   task_type, quality_score, latency_ms, cost_usd, created_at
              FROM graeae_audit_log
             WHERE deleted_at IS NULL
        """
        params: list[Any] = []
        if consultation_id is not None:
            sql += " AND consultation_id = %s"
            params.append(consultation_id)
        sql += " ORDER BY sequence_num DESC LIMIT %s OFFSET %s"
        params.extend([limit, offset])
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def fetch_consultation_audit(self, tx: Transaction, audit_id: str) -> Row | None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, sequence_num, consultation_id, prompt, prompt_hash, provider, model,
                       response_text, response_hash, chain_hash, prev_id, prev_chain_hash,
                       task_type, quality_score, latency_ms, cost_usd, created_at
                  FROM graeae_audit_log
                 WHERE id = %s
                   AND deleted_at IS NULL
                """,
                (audit_id,),
            )
            return await _fetchone_dict(cursor)

    async def fetch_consultation_by_id(self, tx: Transaction, consultation_id: str) -> Row | None:
        return await self.get_consultation(
            tx,
            consultation_id=consultation_id,
            root=True,
            user_id="",
            namespace=None,
        )

    async def fetch_consultations(
        self,
        tx: Transaction,
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[Row]:
        sql = """
            SELECT id, prompt, task_type, consensus_response, consensus_score,
                   winning_muse, cost, latency_ms, mode, owner_id, namespace, created
              FROM graeae_consultations
             WHERE deleted_at IS NULL
        """
        params: list[Any] = []
        if owner_id is not None:
            sql += " AND owner_id = %s"
            params.append(owner_id)
        if namespace is not None:
            sql += " AND namespace = %s"
            params.append(namespace)
        sql += " ORDER BY created DESC, id ASC LIMIT %s OFFSET %s"
        params.extend([limit, offset])
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def create_consultation_with_audit(self, tx: Transaction, **kwargs: Any) -> Any:
        consultation_id = uuid.uuid4().hex
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO graeae_consultations (
                    id, prompt, task_type, consensus_response, consensus_score, winning_muse,
                    cost, latency_ms, mode, owner_id, namespace
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    consultation_id,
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
                ),
            )

            prompt_hash = hashlib.sha256(kwargs["prompt"].encode()).hexdigest()
            response_hash = hashlib.sha256(kwargs["consensus_response"].encode()).hexdigest()
            await self._insert_audit_link_locked(
                tx,
                cursor,
                audit_id=uuid.uuid4().hex,
                consultation_id=consultation_id,
                prompt=kwargs["prompt"],
                prompt_hash=prompt_hash,
                provider=kwargs["winning_muse"],
                response_text=kwargs["consensus_response"],
                response_hash=response_hash,
                task_type=kwargs["task_type"],
                quality_score=kwargs["consensus_score"],
                genesis_hash=kwargs["genesis_hash"],
            )
            for memory_id in kwargs["memory_ids"]:
                await cursor.execute(
                    """
                    INSERT INTO consultation_memory_refs (consultation_id, memory_id, injected_at)
                    VALUES (%s, %s, CURRENT_TIMESTAMP(6))
                    ON DUPLICATE KEY UPDATE consultation_id = consultation_id
                    """,
                    (consultation_id, memory_id),
                )
        return consultation_id

    async def list_audit_log(
        self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None, limit: int, offset: int
    ) -> list[Row]:
        if root and namespace is None:
            async with tx.conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT id, sequence_num, consultation_id, prompt_hash, response_hash,
                           chain_hash, prev_id, task_type, provider, quality_score, created_at
                      FROM graeae_audit_log
                     WHERE deleted_at IS NULL
                     ORDER BY sequence_num DESC
                     LIMIT %s OFFSET %s
                    """,
                    (limit, offset),
                )
                return await _fetch_all_dicts(cursor)

        if root:
            sql = """
                SELECT al.id, al.sequence_num, al.consultation_id, al.prompt_hash,
                       al.response_hash, al.chain_hash, al.prev_id, al.task_type,
                       al.provider, al.quality_score, al.created_at
                  FROM graeae_audit_log al
                  JOIN graeae_consultations c ON c.id = al.consultation_id
                 WHERE c.namespace = %s
                   AND c.deleted_at IS NULL
                   AND al.deleted_at IS NULL
                 ORDER BY al.sequence_num DESC
                 LIMIT %s OFFSET %s
            """
            params = (namespace, limit, offset)
        else:
            sql = """
                WITH visible AS (
                    SELECT al.id, al.sequence_num AS global_sequence_num, al.consultation_id,
                           al.prompt_hash, al.response_hash, al.task_type, al.provider,
                           al.quality_score, al.created_at,
                           ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num,
                           LAG(al.id) OVER (ORDER BY al.sequence_num ASC) AS scoped_prev_id
                      FROM graeae_audit_log al
                      JOIN graeae_consultations c ON c.id = al.consultation_id
                     WHERE c.owner_id = %s
                       AND c.namespace = %s
                       AND c.deleted_at IS NULL
                       AND al.deleted_at IS NULL
                )
                SELECT id, scoped_sequence_num AS sequence_num, consultation_id, prompt_hash,
                       response_hash, NULL AS chain_hash, scoped_prev_id AS prev_id,
                       task_type, provider, quality_score, created_at
                  FROM visible
                 ORDER BY global_sequence_num DESC
                 LIMIT %s OFFSET %s
            """
            params = (user_id, namespace, limit, offset)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def fetch_audit_chain(self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None) -> list[Row]:
        if root and namespace is None:
            async with tx.conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT sequence_num, prompt_hash, response_hash, chain_hash, prev_id
                      FROM graeae_audit_log
                     WHERE deleted_at IS NULL
                     ORDER BY sequence_num ASC
                    """
                )
                return await _fetch_all_dicts(cursor)
        owner_sql = "" if root else "c.owner_id = %s AND "
        params = (namespace,) if root else (user_id, namespace)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT al.sequence_num, ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
                "al.prompt_hash, al.response_hash, al.chain_hash, al.prev_id, al.prev_chain_hash, "
                "(SELECT prev.chain_hash FROM graeae_audit_log prev WHERE prev.sequence_num < al.sequence_num "
                "ORDER BY prev.sequence_num DESC LIMIT 1) AS expected_prev_hash "
                "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id = al.consultation_id "
                f"WHERE {owner_sql}c.namespace = %s AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
                "ORDER BY al.sequence_num ASC",
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def get_consultation(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> Row | None:
        if root and namespace is None:
            sql = """
                SELECT id, prompt, task_type, consensus_response, consensus_score,
                       winning_muse, cost, latency_ms, mode, created
                  FROM graeae_consultations
                 WHERE id = %s
                   AND deleted_at IS NULL
            """
            params = (consultation_id,)
        elif root:
            sql = """
                SELECT id, prompt, task_type, consensus_response, consensus_score,
                       winning_muse, cost, latency_ms, mode, created
                  FROM graeae_consultations
                 WHERE id = %s
                   AND namespace = %s
                   AND deleted_at IS NULL
            """
            params = (consultation_id, namespace)
        else:
            sql = """
                SELECT id, prompt, task_type, consensus_response, consensus_score,
                       winning_muse, cost, latency_ms, mode, created
                  FROM graeae_consultations
                 WHERE id = %s
                   AND owner_id = %s
                   AND namespace = %s
                   AND deleted_at IS NULL
            """
            params = (consultation_id, user_id, namespace)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetchone_dict(cursor)

    async def get_consultation_artifacts(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> tuple[Row | None, list[Row]]:
        consultation = await self.get_consultation(
            tx,
            consultation_id=consultation_id,
            root=root,
            user_id=user_id,
            namespace=namespace,
        )
        if not consultation:
            return None, []
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT memory_id, injected_at
                  FROM consultation_memory_refs
                 WHERE consultation_id = %s
                 ORDER BY injected_at
                """,
                (consultation_id,),
            )
            refs = await _fetch_all_dicts(cursor)
        return consultation, refs


class MysqlConsultationsRepository(ConsultationsRepository):
    """MySQL GRAEAE consultation persistence (the user-facing surface).

    This is the ``ConsultationsRepository`` ABC — tier lineup and explicit
    model resolution against the seeded ``model_registry``, the
    write-with-audit path, and the owner/namespace-scoped read paths
    (audit log, audit chain, one consultation, its memory refs, and the
    assembled view). It is deliberately distinct from
    ``MysqlConsultationAuditRepository`` (``backend.consultations_audit``),
    which owns the audit-chain writes and the registry-backed model
    recommendation surface; neither inherits from the other.

    The SQL, the audit-chain link insert and the scoping rules mirror the
    Postgres implementation one-for-one, with Postgres ``$n`` binds rendered
    as ``%s`` and ``LIMIT``/``OFFSET`` kept as MySQL's native clauses.
    """

    async def resolve_tier_lineup(self, tx: Transaction, tier: str) -> list[Row]:
        from mnemos.persistence.consultation_selection import select_tier_lineup

        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT provider, model_id, input_cost_per_mtok, output_cost_per_mtok,
                       graeae_weight, arena_rank
                  FROM model_registry
                 WHERE available = 1 AND deprecated = 0
                """
            )
            rows = await _fetch_all_dicts(cursor)
        return select_tier_lineup(rows, tier)

    async def resolve_models(self, tx: Transaction, model_ids: Sequence[str]) -> list[Row]:
        if not model_ids:
            # No ids requested: nothing to resolve. Every backend shares this
            # empty-input contract; it is not a backend stub.
            return []
        placeholders = ", ".join("%s" for _ in model_ids)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT provider, model_id FROM model_registry "
                f"WHERE model_id IN ({placeholders}) AND available = 1 AND deprecated = 0 "
                "ORDER BY provider, model_id",
                tuple(model_ids),
            )
            return await _fetch_all_dicts(cursor)

    async def create_consultation_with_audit(self, tx: Transaction, **kwargs: Any) -> Any:
        consultation_id = uuid.uuid4().hex
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO graeae_consultations (
                    id, prompt, task_type, consensus_response, consensus_score, winning_muse,
                    cost, latency_ms, mode, owner_id, namespace
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    consultation_id,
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
                ),
            )

            prompt_hash = hashlib.sha256(kwargs["prompt"].encode()).hexdigest()
            response_hash = hashlib.sha256(kwargs["consensus_response"].encode()).hexdigest()
            await MysqlConsultationAuditRepository()._insert_audit_link_locked(
                tx,
                cursor,
                audit_id=uuid.uuid4().hex,
                consultation_id=consultation_id,
                prompt=kwargs["prompt"],
                prompt_hash=prompt_hash,
                provider=kwargs["winning_muse"],
                response_text=kwargs["consensus_response"],
                response_hash=response_hash,
                task_type=kwargs["task_type"],
                quality_score=kwargs["consensus_score"],
                genesis_hash=kwargs["genesis_hash"],
            )
            for memory_id in kwargs["memory_ids"]:
                await cursor.execute(
                    """
                    INSERT INTO consultation_memory_refs (consultation_id, memory_id, injected_at)
                    VALUES (%s, %s, CURRENT_TIMESTAMP(6))
                    ON DUPLICATE KEY UPDATE consultation_id = consultation_id
                    """,
                    (consultation_id, memory_id),
                )
        return consultation_id

    async def list_audit_log(
        self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None, limit: int, offset: int
    ) -> list[Row]:
        if root and namespace is None:
            sql = """
                SELECT id, sequence_num, consultation_id, prompt_hash, response_hash,
                       chain_hash, prev_id, task_type, provider, quality_score, created_at
                  FROM graeae_audit_log
                 WHERE deleted_at IS NULL
                 ORDER BY sequence_num DESC
                 LIMIT %s OFFSET %s
            """
            params: tuple[Any, ...] = (limit, offset)
        elif root:
            sql = """
                SELECT al.id, al.sequence_num, al.consultation_id, al.prompt_hash,
                       al.response_hash, al.chain_hash, al.prev_id, al.task_type,
                       al.provider, al.quality_score, al.created_at
                  FROM graeae_audit_log al
                  JOIN graeae_consultations c ON c.id = al.consultation_id
                 WHERE c.namespace = %s
                   AND c.deleted_at IS NULL
                   AND al.deleted_at IS NULL
                 ORDER BY al.sequence_num DESC
                 LIMIT %s OFFSET %s
            """
            params = (namespace, limit, offset)
        else:
            sql = """
                WITH visible AS (
                    SELECT al.id, al.sequence_num AS global_sequence_num, al.consultation_id,
                           al.prompt_hash, al.response_hash, al.task_type, al.provider,
                           al.quality_score, al.created_at,
                           ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num,
                           LAG(al.id) OVER (ORDER BY al.sequence_num ASC) AS scoped_prev_id
                      FROM graeae_audit_log al
                      JOIN graeae_consultations c ON c.id = al.consultation_id
                     WHERE c.owner_id = %s
                       AND c.namespace = %s
                       AND c.deleted_at IS NULL
                       AND al.deleted_at IS NULL
                )
                SELECT id, scoped_sequence_num AS sequence_num, consultation_id, prompt_hash,
                       response_hash, NULL AS chain_hash, scoped_prev_id AS prev_id,
                       task_type, provider, quality_score, created_at
                  FROM visible
                 ORDER BY global_sequence_num DESC
                 LIMIT %s OFFSET %s
            """
            params = (user_id, namespace, limit, offset)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def fetch_audit_chain(self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None) -> list[Row]:
        if root and namespace is None:
            sql = """
                SELECT sequence_num, prompt_hash, response_hash, chain_hash, prev_id
                  FROM graeae_audit_log
                 WHERE deleted_at IS NULL
                 ORDER BY sequence_num ASC
            """
            params: tuple[Any, ...] = ()
        else:
            owner_sql = "" if root else "c.owner_id = %s AND "
            params = (namespace,) if root else (user_id, namespace)
            sql = (
                "SELECT al.sequence_num, ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
                "al.prompt_hash, al.response_hash, al.chain_hash, al.prev_id, al.prev_chain_hash, "
                "(SELECT prev.chain_hash FROM graeae_audit_log prev WHERE prev.sequence_num < al.sequence_num "
                "ORDER BY prev.sequence_num DESC LIMIT 1) AS expected_prev_hash "
                "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id = al.consultation_id "
                f"WHERE {owner_sql}c.namespace = %s AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
                "ORDER BY al.sequence_num ASC"
            )
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def get_consultation(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> Row | None:
        select = """
                SELECT id, prompt, task_type, consensus_response, consensus_score,
                       winning_muse, cost, latency_ms, mode, created
                  FROM graeae_consultations
                 WHERE id = %s
        """
        if root and namespace is None:
            sql = select + " AND deleted_at IS NULL"
            params: tuple[Any, ...] = (consultation_id,)
        elif root:
            sql = select + "   AND namespace = %s\n                   AND deleted_at IS NULL"
            params = (consultation_id, namespace)
        else:
            sql = (
                select
                + "   AND owner_id = %s\n                   AND namespace = %s\n                   AND deleted_at IS NULL"
            )
            params = (consultation_id, user_id, namespace)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetchone_dict(cursor)

    async def get_consultation_artifacts(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> tuple[Row | None, list[Row]]:
        consultation = await self.get_consultation(
            tx,
            consultation_id=consultation_id,
            root=root,
            user_id=user_id,
            namespace=namespace,
        )
        if not consultation:
            return None, []
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT memory_id, injected_at
                  FROM consultation_memory_refs
                 WHERE consultation_id = %s
                 ORDER BY injected_at
                """,
                (consultation_id,),
            )
            refs = await _fetch_all_dicts(cursor)
        return consultation, refs

    async def fetch_consultation_full(
        self,
        tx: Transaction,
        consultation_id: str,
        *,
        root: bool = False,
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any] | None:
        """MySQL implementation of ``fetch_consultation_full``.

        The MySQL ``graeae_consultations`` DDL carries the local column set
        only (no ``context_uncompressed`` / ``context_compressed`` /
        ``model_variants``), so those surface as ``None`` in the assembled
        view — read-path only, no schema change. Owner-scoped like the
        Postgres implementation: a non-root caller only resolves its own
        consultations; an invisible or unknown id returns ``None``.
        """
        where = "id = %s AND deleted_at IS NULL"
        params: list[Any] = [consultation_id]
        if not root:
            where += " AND owner_id = %s"
            params.append(user_id)
        if namespace is not None:
            where += " AND namespace = %s"
            params.append(namespace)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, prompt, task_type, consensus_response, consensus_score, "
                "winning_muse, cost, latency_ms, mode, created "
                "FROM graeae_consultations WHERE " + where,
                tuple(params),
            )
            consultation = await _fetchone_dict(cursor)
            if not consultation:
                return None
            await cursor.execute(
                "SELECT provider, model, response_text, response_hash, quality_score, "
                "latency_ms, sequence_num "
                "FROM graeae_audit_log WHERE consultation_id = %s AND deleted_at IS NULL "
                "ORDER BY sequence_num ASC",
                (consultation_id,),
            )
            audit_rows = await _fetch_all_dicts(cursor)
        return assemble_consultation_full(consultation, audit_rows)


class MysqlFederationRepository(FederationRepository):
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

    _journal_embedding_sql = "FROM_VECTOR(m.embedding)"
    _journal_embedding_join = ""

    #: How a JSON-typed column is bound in an INSERT/UPDATE.
    #:
    #: MySQL has a real JSON type and wants the explicit cast. MariaDB does
    #: NOT support ``CAST(x AS JSON)`` at all -- its JSON is an alias for
    #: LONGTEXT with a json_valid() CHECK -- and raises
    #: ``(1064, "You have an error in your SQL syntax ... near 'JSON)'")``.
    #: MariadbFederationRepository overrides this to a plain placeholder.
    #:
    #: Found creating a federation peer on a live MariaDB host: every
    #: POST /v1/federation/peers returned 500, so a MariaDB node could not be
    #: given a peer and therefore could never federate.
    _JSON_BIND = "CAST(%s AS JSON)"

    #: How an existing TEXT/JSON column is read back as JSON in an expression.
    #: Same MariaDB limitation as _JSON_BIND: the cast is unsupported there,
    #: and the column is already LONGTEXT holding JSON, so it needs no cast.
    _JSON_METADATA_EXPR = "COALESCE(CAST(NULLIF(metadata, '') AS JSON), JSON_OBJECT())"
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
        if row is None:
            return None
        out = dict(row)
        out["enabled"] = bool(out.get("enabled"))
        out["copy_embeddings"] = bool(out.get("copy_embeddings", False))
        # Sleeping-peer state (docs/federation-sleeping-peers.md).
        out["power_managed"] = _peer_flag(out.get("power_managed"))
        out["namespace_filter"] = _json_list(out.get("namespace_filter")) or None
        out["category_filter"] = _json_list(out.get("category_filter")) or None
        out["created"] = out.get("created") or out.get("created_at")
        out["updated"] = out.get("updated") or out.get("updated_at")
        out["last_sync_cursor"] = out.get("last_sync_cursor") or out.get("cursor_updated")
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
        where = ["deleted_at IS NULL"]
        params: list[Any] = []
        if updated_after is not None and id_after is not None:
            where.append("(updated > %s OR (updated = %s AND id > %s))")
            params.extend([updated_after, updated_after, id_after])
        params.append(limit)
        columns = "id, content, category, subcategory, metadata, owner_id, namespace, updated"
        if include_content_hash:
            columns += ", content_hash"
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT {columns}
                  FROM memories
                 WHERE {" AND ".join(where)}
                 ORDER BY updated ASC, id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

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
        peer_id = str(uuid.uuid4())
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO federation_peers
                  (id, name, base_url, auth_token, api_key, namespace_filter,
                   category_filter, enabled, sync_interval_secs, compat_mode,
                   power_managed, created, updated)
                VALUES
                  (%s, %s, %s, %s, %s, {json_bind},
                   {json_bind}, %s, %s, %s, %s,
                   CURRENT_TIMESTAMP(6), CURRENT_TIMESTAMP(6))
                """.format(json_bind=self._JSON_BIND),
                (
                    peer_id,
                    name,
                    base_url,
                    auth_token,
                    auth_token,
                    _json_array_text(namespace_filter),
                    _json_array_text(category_filter),
                    bool(enabled),
                    sync_interval_secs,
                    compat_mode,
                    bool(power_managed),
                ),
            )
        row = await self.get_peer(tx, peer_id)
        assert row is not None
        return row

    async def list_peers(self, tx: Transaction) -> list[Row]:
        async with tx.conn.cursor() as cursor:
            await cursor.execute("SELECT * FROM federation_peers ORDER BY name")
            rows = await _fetch_all_dicts(cursor)
        return [self._peer_row(row) for row in rows]  # type: ignore[list-item]

    async def get_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute("SELECT * FROM federation_peers WHERE id = %s", (peer_id,))
            return self._peer_row(await _fetchone_dict(cursor))

    async def update_peer(self, tx: Transaction, peer_id: str, updates: dict[str, Any]) -> Row | None:
        bad = set(updates) - self._ALLOWED_PEER_COLS
        if bad:
            raise ValueError(f"unknown federation peer fields: {sorted(bad)}")
        if not updates:
            return await self.get_peer(tx, peer_id)
        assignments: list[str] = []
        params: list[Any] = []
        for col, value in updates.items():
            if col in {"namespace_filter", "category_filter"}:
                assignments.append(f"{col} = {self._JSON_BIND}")
                params.append(_json_array_text(value))
            elif col in {"enabled", "power_managed"}:
                assignments.append(f"{col} = %s")
                params.append(bool(value))
            else:
                assignments.append(f"{col} = %s")
                params.append(value)
        assignments.append("updated = CURRENT_TIMESTAMP(6)")
        params.append(peer_id)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE federation_peers SET {', '.join(assignments)} WHERE id = %s",
                params,
            )
            if not cursor.rowcount:
                return None
        return await self.get_peer(tx, peer_id)

    async def upsert_peer(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        base_url: str,
        name: str | None = None,
        enabled: bool = True,
    ) -> None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO federation_peers (id, base_url, name, auth_token, enabled)
                VALUES (%s, %s, %s, '', %s)
                ON DUPLICATE KEY UPDATE
                    base_url = VALUES(base_url),
                    name = VALUES(name),
                    enabled = VALUES(enabled),
                    updated = CURRENT_TIMESTAMP(6)
                """,
                (peer_id, base_url, name, bool(enabled)),
            )

    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        """Fence a sync against a concurrent deletion of the same peer.

        ``FOR UPDATE`` takes the peer's row lock for the rest of the
        transaction, so a deletion either committed before this call (the
        peer is gone) or waits for this transaction and then purges what
        it wrote.
        """
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id FROM federation_peers WHERE id = %s FOR UPDATE",
                (peer_id,),
            )
            row = await _fetchone_dict(cursor)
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

        MySQL records consolidation in-place on the row
        (``memories.consolidated_into``), so it has no
        ``federation_consolidation_tombstones`` table and nothing to delete
        there. The key is still reported -- ``0`` -- so every backend returns
        the same set of state kinds and the engines stay parity-equivalent.
        """
        removed: dict[str, int] = {}
        statements = (
            ("sync_log", "DELETE FROM federation_sync_log WHERE peer_id = %s", (peer_id,)),
            ("peer_cursors", "DELETE FROM federation_peer_cursors WHERE peer_id = %s", (peer_id,)),
            (
                "receive_state",
                "DELETE FROM federation_receive_state WHERE peer_name = %s",
                (peer_name,),
            ),
        )
        for key, sql, params in statements:
            async with tx.conn.cursor() as cursor:
                await cursor.execute(sql, params)
                removed[key] = int(getattr(cursor, "rowcount", 0) or 0)
        async with tx.conn.cursor() as cursor:
            await cursor.execute("DELETE FROM federation_receive_legacy WHERE peer_name = %s", (peer_name,))
            removed["receive_state"] += int(cursor.rowcount or 0)
        removed["consolidation_tombstones"] = 0
        return removed

    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        """Remove one peer and its durable sync state, holding the peer lock.

        The peer row is selected ``FOR UPDATE`` on a cursor that stays open
        for the whole method: MySQL holds the row lock until that cursor is
        closed (not just for the statement), so the cursor is reused for the
        purge and the peer DELETE and is closed exactly once in the
        ``finally`` block -- only after the DELETE has run. This keeps the
        lock held through the entire removal while guaranteeing the cursor
        is released on every path, including the early return when the peer
        is unknown.
        """
        cursor = await tx.conn.cursor()
        removed = False
        try:
            await cursor.execute(
                "SELECT id, name FROM federation_peers WHERE id = %s FOR UPDATE",
                (peer_id,),
            )
            peer = await _fetchone_dict(cursor)
            if peer is not None:
                await self.purge_peer_state(tx, peer_id=peer_id, peer_name=peer["name"])
                await cursor.execute("DELETE FROM federation_peers WHERE id = %s", (peer_id,))
                removed = int(cursor.rowcount or 0) > 0
            return removed
        finally:
            await cursor.close()

    async def fetch_sync_log(self, tx: Transaction, peer_id: str, limit: int) -> list[Row]:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, started_at, finished_at, memories_pulled,
                       memories_new, memories_updated, error,
                       cursor_before, cursor_after,
                       events_received, rows_without_embedding,
                       skipped_deleted
                  FROM federation_sync_log
                 WHERE peer_id = %s
                 ORDER BY started_at DESC
                 LIMIT %s
                """,
                (peer_id, limit),
            )
            return await _fetch_all_dicts(cursor)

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
        memory_where = [_eligibility.eligible_for_federation("m", dialect="mysql")]
        tombstone_where = [
            _eligibility.eligible_for_federation_tombstone("m", dialect='mysql'),
            "m.consolidated_at IS NOT NULL",
        ]
        # F07: explicit withdrawal branch — rows that USED TO BE federated
        # but have left the live feed (soft-delete / archive / permission
        # narrowed offsite / moved into the secret vault namespace). The
        # NATS path already handles deletion correctly; this is the HTTP
        # counterpart so a polling replica gets an actionable tombstone
        # instead of silently losing the row on the next poll.
        withdrawal_where = [_eligibility.eligible_for_federation_withdrawal("m", dialect="mysql")]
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
            from mnemos.core.config import get_settings as _gs
            from mnemos.core.config import embed_http_model_override

            try:
                http_model = embed_http_model_override()
                embed_model = http_model or (_gs().providers.inference_embed_model or "").strip() or "unknown"
            except Exception:
                embed_model = "unknown"
            embed_select_memory = "FROM_VECTOR(m.embedding) AS embedding, %s AS embedding_model,"
            embed_select_tombstone = "NULL AS embedding, NULL AS embedding_model,"
            select_params = [embed_model]
        else:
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
        where = [_eligibility.eligible_for_federation("m", dialect="mysql"), "m.id = %s"]
        params: list[Any] = [memory_id]
        if namespaces:
            where.append(f"m.namespace IN ({', '.join(['%s'] * len(namespaces))})")
            params.extend(namespaces)
        if categories:
            where.append(f"m.category IN ({', '.join(['%s'] * len(categories))})")
            params.extend(categories)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT id, content, category, subcategory, metadata, quality_rating,
                       verbatim_content, owner_id, namespace, permission_mode,
                       source_model, source_provider, source_session, source_agent,
                       created, updated, archived_at
                  FROM memories m
                 WHERE {" AND ".join(where)}
                """,
                params,
            )
            return await _fetchone_dict(cursor)

    async def get_sync_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, name, base_url, auth_token, namespace_filter,
                       category_filter, enabled, last_sync_cursor, compat_mode,
                       COALESCE(copy_embeddings, 0) AS copy_embeddings,
                       COALESCE(power_managed, 0) AS power_managed,
                       last_sync_at, last_unreachable_at, last_unreachable_reason
                  FROM federation_peers
                 WHERE id = %s
                """,
                (peer_id,),
            )
            return self._peer_row(await _fetchone_dict(cursor))

    async def update_peer_schema_check(
        self,
        tx: Transaction,
        peer_id: str,
        peer_version: str | None,
        embed_model: str | None = None,
        embed_dim: int | None = None,
    ) -> None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE federation_peers
                   SET peer_mnemos_version = %s,
                       last_schema_check_at = CURRENT_TIMESTAMP(6),
                       peer_embed_model = %s,
                       peer_embed_dim = %s
                 WHERE id = %s
                """,
                (peer_version, embed_model, embed_dim, peer_id),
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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE federation_peers
                   SET last_cursor_ts = %s,
                       lag_seconds = %s,
                       rows_last_sync = %s,
                       embedding_status = %s
                 WHERE id = %s
                """,
                (
                    last_cursor_ts,
                    lag_seconds,
                    rows_pulled if rows_pulled is not None else rows_last_sync,
                    embedding_status,
                    peer_id,
                ),
            )

    async def record_consecutive_failures(self, tx: Transaction, peer_id: str, value: int) -> None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE federation_peers SET consecutive_failures = %s WHERE id = %s",
                (int(value), peer_id),
            )

    # ── Sleeping-peer state (docs/federation-sleeping-peers.md) ───────────

    async def record_unreachable_peer(self, tx: Transaction, peer_id: str, *, reason: str) -> None:
        """Record a pass that never reached the peer. See the ABC docstring."""
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE federation_peers
                   SET last_unreachable_at = CURRENT_TIMESTAMP(6),
                       last_unreachable_reason = %s
                 WHERE id = %s
                """,
                (reason, peer_id),
            )

    async def list_peer_reachability(self, tx: Transaction) -> list[Row]:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, name, sync_interval_secs, last_sync_at,
                       last_unreachable_at, last_unreachable_reason,
                       COALESCE(power_managed, 0) AS power_managed
                  FROM federation_peers
                 WHERE enabled = 1
                 ORDER BY name
                """
            )
            rows = await _fetch_all_dicts(cursor)
        return [{**row, "power_managed": _peer_flag(row.get("power_managed"))} for row in rows]

    async def list_federated_memory_hashes(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        namespace: str | None = None,
    ) -> list[Row]:
        sql = [
            """
            SELECT id, content, updated, federation_remote_updated
              FROM memories
             WHERE id LIKE CONCAT(%s, '%')
               AND federation_source = %s
               AND deleted_at IS NULL
               AND archived_at IS NULL
               AND consolidated_into IS NULL
            """
        ]
        params: list[Any] = [f"fed:{peer_name}:", peer_name]
        if namespace:
            sql.append("AND namespace = %s")
            params.append(namespace)
        async with tx.conn.cursor() as cursor:
            await cursor.execute("".join(sql), tuple(params))
            rows = await _fetch_all_dicts(cursor)
        out: list[Row] = []
        for record in rows:
            content = record.get("content") or ""
            if isinstance(content, (bytes, bytearray)):
                content = content.decode("utf-8", "replace")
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
        await self.update_peer_schema_check(tx, peer_id, peer_version)
        log_id = await self.create_sync_log(tx, peer_id, cursor_before)
        await self.finish_sync_log(
            tx,
            log_id=log_id,
            memories_pulled=0,
            memories_new=0,
            memories_updated=0,
            error=error,
            cursor_after=cursor_before,
        )
        async with tx.conn.cursor() as cursor:
            if is_transient:
                await cursor.execute(
                    """
                    UPDATE federation_peers
                       SET last_sync_at = DATE_ADD(
                               DATE_SUB(CURRENT_TIMESTAMP(6), INTERVAL sync_interval_secs SECOND),
                               INTERVAL 60 SECOND
                           ),
                           last_error = %s,
                           last_error_at = CURRENT_TIMESTAMP(6)
                     WHERE id = %s
                    """,
                    (error, peer_id),
                )
            else:
                await cursor.execute(
                    """
                    UPDATE federation_peers
                       SET last_sync_at = CURRENT_TIMESTAMP(6),
                           last_error = %s,
                           last_error_at = CURRENT_TIMESTAMP(6)
                     WHERE id = %s
                    """,
                    (error, peer_id),
                )

    async def create_sync_log(self, tx: Transaction, peer_id: str, cursor_before: Any) -> Any:
        log_id = str(uuid.uuid4())
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO federation_sync_log
                  (id, peer_id, direction, status, started_at, cursor_before)
                VALUES (%s, %s, 'pull', 'started', CURRENT_TIMESTAMP(6), %s)
                """,
                (log_id, peer_id, cursor_before),
            )
        return log_id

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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE federation_sync_log
                   SET finished_at = CURRENT_TIMESTAMP(6),
                       memories_pulled = %s,
                       memories_new = %s,
                       memories_updated = %s,
                       records_seen = %s,
                       records_written = %s,
                       events_received = %s,
                       rows_without_embedding = %s,
                       skipped_deleted = %s,
                       status = %s,
                       error = %s,
                       cursor_after = %s
                 WHERE id = %s
                """,
                (
                    memories_pulled,
                    memories_new,
                    memories_updated,
                    # ``records_seen`` is the historical column for the
                    # WIRE count and ``records_written`` the historical
                    # column for the APPLIED count. Both are written
                    # alongside the F-1/F-5 columns for continuity with
                    # pre-0067 rows; nothing reads them, but dropping
                    # them would silently change what an operator sees
                    # in an existing federation_sync_log.
                    #
                    # The APPLIED count is memories_new + memories_updated
                    # — the same value memories_pulled carries, because
                    # the sync only counts rows the fence actually
                    # applied.
                    events_received,
                    memories_new + memories_updated,
                    events_received,
                    rows_without_embedding,
                    skipped_deleted,
                    "error" if error else "ok",
                    error,
                    cursor_after,
                    str(log_id),
                ),
            )

    async def record_sync_error(self, tx: Transaction, peer_id: str, error: str) -> None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE federation_peers
                   SET last_sync_at = CURRENT_TIMESTAMP(6),
                       last_error = %s,
                       last_error_at = CURRENT_TIMESTAMP(6)
                 WHERE id = %s
                """,
                (error, peer_id),
            )

    async def record_sync_success(
        self,
        tx: Transaction,
        peer_id: str,
        cursor: Any,
        total_pulled: int,
    ) -> None:
        async with tx.conn.cursor() as cur:
            await cur.execute(
                """
                UPDATE federation_peers
                   SET last_sync_at = CURRENT_TIMESTAMP(6),
                       last_sync_cursor = %s,
                       cursor_updated = %s,
                       last_error = NULL,
                       last_error_at = NULL,
                       last_unreachable_at = NULL,
                       last_unreachable_reason = NULL,
                       total_pulled = total_pulled + %s
                 WHERE id = %s
                """,
                (cursor, cursor, total_pulled, peer_id),
            )

    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        MySQL keeps the vector in the inline ``memories.embedding``
        VECTOR column, so a NULL there is the missing-vector signal.
        MariaDB has no such column (it uses the ``memory_embeddings``
        join table) and overrides this method.
        """
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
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
            rows = await _fetch_all_dicts(cursor)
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

        MySQL keeps the vector in the inline ``memories.embedding``
        VECTOR column, so a NULL there is the missing-vector signal.
        MariaDB has no such column (it uses the ``memory_embeddings``
        join table) and overrides this method.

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
            clauses.append("id > %s")
            params.append(after_id)
        if peer_name is not None:
            clauses.append("federation_source = %s")
            params.append(peer_name)
        params.append(max(1, min(int(limit), 1000)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id AS id, content AS content, metadata AS metadata, content_hash AS content_hash "
                "FROM memories "
                f"WHERE {' AND '.join(clauses)} "
                "ORDER BY id LIMIT %s",
                tuple(params),
            )
            return await _fetch_all_dicts(cursor)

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
            clauses.append("federation_source = %s")
            params.append(peer_name)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"SELECT COUNT(*) AS n FROM memories WHERE {' AND '.join(clauses)}",
                tuple(params),
            )
            rows = await _fetch_all_dicts(cursor)
        if not rows:
            return 0
        return int(next(iter(rows[0].values())))

    async def list_due_peers(self, tx: Transaction, *, limit: int = 10) -> list[Row]:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, name, sync_interval_secs, last_sync_at
                  FROM federation_peers
                 WHERE enabled = TRUE
                   AND (
                        last_sync_at IS NULL
                        OR DATE_ADD(last_sync_at, INTERVAL sync_interval_secs SECOND) <= CURRENT_TIMESTAMP(6)
                   )
                 ORDER BY COALESCE(
                     DATE_ADD(last_sync_at, INTERVAL sync_interval_secs SECOND),
                     TIMESTAMP('1970-01-01 00:00:00')
                 )
                 LIMIT %s
                """,
                (limit,),
            )
            return await _fetch_all_dicts(cursor)

    async def list_namespace_digest_rows(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        where = "m.namespace = %s" if namespace else "1 = 1"
        params: list[Any] = [namespace] if namespace else []
        params.append(limit)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id, m.content, m.updated
                  FROM memories m
                 WHERE {where}
                   AND {_eligibility.eligible_for_federation("m", dialect="mysql")}
                 ORDER BY m.updated ASC, m.id ASC
                 LIMIT %s
                """,
                tuple(params),
            )
            rows = await _fetch_all_dicts(cursor)
        out: list[Row] = []
        for row in rows:
            content = row.get("content") or ""
            if hasattr(content, "read"):
                content = content.read()
            if isinstance(content, (bytes, bytearray)):
                content = content.decode("utf-8", "replace")
            out.append(
                {
                    "id": row["id"],
                    "content_hash": hashlib.sha256(str(content).encode("utf-8")).hexdigest(),
                    "updated": row.get("updated"),
                }
            )
        return out

    async def fetch_federated_memory_marker(self, tx: Transaction, local_id: str) -> Row | None:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "SELECT federation_remote_updated, deleted_at, id, federation_source FROM memories WHERE id = %s FOR UPDATE",
                (local_id,),
            )
            return await _fetchone_dict(cursor)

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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memories
                   SET content = %s,
                       content_hash = %s,
                       verbatim_content = %s,
                       category = %s,
                       subcategory = %s,
                       metadata = %s,
                       namespace = %s,
                       deleted_at = NULL,
                       archived_at = NULL,
                       consolidated_into = NULL,
                       consolidated_at = NULL
                 WHERE id = %s
                   AND federation_source = CAST(%s AS BINARY)
                   AND (deleted_at IS NOT NULL
                        OR archived_at IS NOT NULL
                        OR consolidated_into IS NOT NULL)
                   AND (deleted_at IS NULL OR NOT EXISTS (
                       SELECT 1 FROM deletion_log d WHERE d.memory_id = memories.id
                   ))
                """,
                (
                    content,
                    _content_hash(content),
                    verbatim_content,
                    category,
                    subcategory,
                    metadata_json,
                    namespace,
                    local_id,
                    peer_name,
                ),
            )
            if int(getattr(cursor, "rowcount", 0) or 0) <= 0:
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
            async with tx.conn.cursor() as cursor:
                await cursor.execute(
                    """
                    INSERT INTO memories
                      (id, content, content_hash, category, subcategory, metadata,
                       verbatim_content, quality_rating, owner_id, namespace,
                       permission_mode, source_model, source_provider,
                       source_session, source_agent, federation_source,
                       federation_remote_updated, created, updated)
                    VALUES
                      (%s, %s, %s, %s, %s, %s,
                       %s, %s, 'federation', %s,
                       644, %s, %s,
                       %s, %s, %s,
                       %s, CURRENT_TIMESTAMP(6), COALESCE(%s, CURRENT_TIMESTAMP(6)))
                    """,
                    (
                        local_id,
                        content,
                        _content_hash(content),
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
                        remote_updated,
                    ),
                )
            return True
        except Exception as exc:
            if _is_unique_violation(exc):
                return False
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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memories
                   SET content = %s,
                       content_hash = %s,
                       category = %s,
                       subcategory = %s,
                       metadata = %s,
                       verbatim_content = %s,
                       quality_rating = %s,
                       namespace = %s,
                       federation_remote_updated = %s,
                       updated = COALESCE(%s, CURRENT_TIMESTAMP(6))
                 WHERE id = %s
                   AND federation_source = CAST(%s AS BINARY)
                   AND deleted_at IS NULL
                   AND (
                        federation_remote_updated IS NULL
                        OR federation_remote_updated < %s
                   )
                """,
                (
                    content,
                    _content_hash(content),
                    category,
                    subcategory,
                    metadata_json,
                    verbatim_content,
                    quality_rating,
                    namespace,
                    remote_updated,
                    remote_updated,
                    local_id,
                    peer_name,
                    remote_updated,
                ),
            )
            return int(cursor.rowcount or 0) > 0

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
        memory_repo = MysqlMemoryRepository()
        before = await memory_repo._read_versioned_image(tx, local_id, lock=True)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memories AS target
                  JOIN memories AS canonical ON canonical.id = %s AND canonical.deleted_at IS NULL
                   AND canonical.federation_source = CAST(%s AS BINARY)
                   SET target.consolidated_into = %s,
                       target.consolidated_at = COALESCE(%s, CURRENT_TIMESTAMP(6)),
                       target.permission_mode = 400,
                       target.metadata = JSON_SET(
                           {json_metadata},
                           '$.federation_consolidation',
                           JSON_OBJECT(
                               'remote_id', %s,
                               'remote_consolidated_into', %s,
                               'peer', %s
                           )
                       )
                 WHERE target.id = %s
                   AND target.federation_source = CAST(%s AS BINARY)
                   AND target.deleted_at IS NULL
                   AND (target.consolidated_into IS NULL OR target.consolidated_into <> %s)
                """.format(json_metadata=self._JSON_METADATA_EXPR.replace("metadata", "target.metadata")),
                (
                    local_canonical_id,
                    peer_name,
                    local_canonical_id,
                    consolidated_at,
                    remote_id,
                    canonical_remote_id,
                    peer_name,
                    local_id,
                    peer_name,
                    local_canonical_id,
                ),
            )
            updated = int(cursor.rowcount or 0) > 0
        if updated:
            await memory_repo._snapshot_consolidation_update(tx, local_id, before)
        return updated

    async def _delete_replica_row(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        local_id = f"fed:{peer_name}:{memory_id}"
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                DELETE FROM memories
                 WHERE id = %s
                   AND federation_source = CAST(%s AS BINARY)
                """,
                (local_id, peer_name),
            )
            return int(cursor.rowcount or 0)

    # ── MN-24: repair rows fenced before the replica fence existed ───────

    async def fetch_fenced_damaged_replicas(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        params: list[Any] = [peer_name]
        where = (
            "WHERE m.federation_source = %s "
            "AND (m.deleted_at IS NOT NULL "
            "OR m.archived_at IS NOT NULL "
            "OR m.consolidated_into IS NOT NULL)"
        )
        if after_id is not None:
            where += " AND m.id > %s"
            params.append(after_id)
        params.append(max(1, int(limit)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id AS local_id,
                       SUBSTRING(m.id, CHAR_LENGTH(m.federation_source) + 6) AS remote_id,
                       m.deleted_at AS deleted_at, m.archived_at AS archived_at,
                       m.consolidated_into AS consolidated_into, m.metadata AS metadata,
                       COALESCE(frs.withdrawn, CASE WHEN pending.peer_name IS NOT NULL THEN 1 END) AS withdrawn
                  FROM memories m
                  LEFT JOIN federation_receive_state frs
                    ON frs.peer_name = m.federation_source
                   AND frs.remote_id = SUBSTRING(m.id, CHAR_LENGTH(m.federation_source) + 6)
                  LEFT JOIN federation_receive_legacy pending
                    ON frs.peer_name IS NULL AND pending.peer_name = m.federation_source
                   AND pending.remote_id = CONVERT(SUBSTRING(m.id, CHAR_LENGTH(m.federation_source) + 6) USING utf8mb4)
                       COLLATE utf8mb4_unicode_ci
                 {where}
                 ORDER BY m.id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def clear_federation_receive_fence(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        remote_id: str,
    ) -> int:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM federation_receive_state WHERE peer_name = %s AND remote_id = %s",
                (peer_name, remote_id),
            )
            return int(cursor.rowcount or 0)

    async def clear_federation_peer_cursors(
        self,
        tx: Transaction,
        *,
        peer_id: str,
    ) -> int:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM federation_peer_cursors WHERE peer_id = %s",
                (peer_id,),
            )
            return int(cursor.rowcount or 0)

    async def delete_federated_archive_blob(
        self,
        tx: Transaction,
        *,
        local_id: str,
    ) -> int:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM memory_archive WHERE id = %s",
                (local_id,),
            )
            return int(cursor.rowcount or 0)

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
        # compares ``peer_name`` after the page).
        where = ["m.federation_source IS NOT NULL"]
        params: list[Any] = []
        if after_id is not None:
            where.append("m.id > %s")
            params.append(after_id)
        params.append(max(1, int(limit)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id AS local_id, m.federation_source AS peer_name,
                       SUBSTRING(m.id, CHAR_LENGTH(m.federation_source) + 6) AS remote_id,
                       m.content_hash AS content_hash,
                       CASE WHEN me.memory_id IS NULL THEN 0 ELSE 1 END AS has_embedding
                  FROM memories m
                  LEFT JOIN memory_embeddings me ON me.memory_id = m.id
                 WHERE {" AND ".join(where)}
                 ORDER BY m.id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_source_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        where = [_eligibility.eligible_for_federation("m", dialect="mysql")]
        params: list[Any] = []
        if after_id is not None:
            where.append("m.id > %s")
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where.append(f"m.{column} IN ({', '.join(['%s'] * len(values))})")
                params.extend(values)
        params.append(max(1, int(limit)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {" AND ".join(where)}
                 ORDER BY m.id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_source_charon_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        where = [_eligibility.eligible_for_federation_export("m", dialect='mysql')]
        params: list[Any] = []
        if after_id is not None:
            where.append("m.id > %s")
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where.append(f"m.{column} IN ({', '.join(['%s'] * len(values))})")
                params.extend(values)
        params.append(max(1, int(limit)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {" AND ".join(where)}
                 ORDER BY m.id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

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
        where = [_eligibility.eligible_for_federation("m", dialect="mysql")]
        params: list[Any] = []
        if after_id is not None:
            where.append("m.id > %s")
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where.append(f"m.{column} IN ({', '.join(['%s'] * len(values))})")
                params.extend(values)
        params.append(max(1, int(limit)))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {" AND ".join(where)}
                 ORDER BY m.id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def count_exportable_rows(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
    ) -> int:
        where = [_eligibility.eligible_for_federation("m", dialect="mysql")]
        params: list[Any] = []
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where.append(f"m.{column} IN ({', '.join(['%s'] * len(values))})")
                params.extend(values)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(f"SELECT COUNT(*) FROM memories m WHERE {' AND '.join(where)}", params)
            row = await cursor.fetchone()
            if row is None:
                return 0
            return int((row[0] if not isinstance(row, dict) else next(iter(row.values()))) or 0)

    async def redispatch_federation_journal(self, tx: Transaction, *, memory_ids: Sequence[str]) -> int:
        from mnemos.persistence.federation_journal import redispatch_memory_ids

        return await redispatch_memory_ids(tx, memory_ids)

    async def upsert_federated_memory(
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
        peer_name: str,
        remote_updated: Any,
        source_model: str | None = None,
        source_provider: str | None = None,
        source_session: str | None = None,
        source_agent: str | None = None,
    ) -> bool:
        inserted = await self.insert_federated_memory(
            tx,
            local_id=local_id,
            content=content,
            category=category,
            subcategory=subcategory,
            metadata_json=metadata_json,
            verbatim_content=verbatim_content,
            quality_rating=quality_rating,
            namespace=namespace,
            source_model=source_model,
            source_provider=source_provider,
            source_session=source_session,
            source_agent=source_agent,
            peer_name=peer_name,
            remote_updated=remote_updated,
        )
        if inserted:
            return True
        return await self.update_federated_memory_if_newer(
            tx,
            local_id=local_id,
            peer_name=peer_name,
            content=content,
            category=category,
            subcategory=subcategory,
            metadata_json=metadata_json,
            verbatim_content=verbatim_content,
            quality_rating=quality_rating,
            namespace=namespace,
            remote_updated=remote_updated,
        )

    async def fetch_federation_peers(self, tx: Transaction) -> list[Row]:
        return await self.list_peers(tx)

    async def upsert_federation_peer(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        base_url: str,
        name: str | None = None,
        enabled: bool = True,
    ) -> None:
        await self.upsert_peer(tx, peer_id=peer_id, base_url=base_url, name=name, enabled=enabled)

    async def delete_federation_peer(self, tx: Transaction, peer_id: str) -> bool:
        return await self.delete_peer(tx, peer_id)

    async def fetch_local_memories_for_push(
        self,
        tx: Transaction,
        *,
        peer_name: str | None = None,
        since_updated: Any | None = None,
        limit: int = 100,
    ) -> list[Row]:
        # Use the canonical federation-eligibility predicate (unaliased): it is
        # trusted-scope aware (world-read gate is opt-out via
        # MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE), always excludes the secret
        # vault, and always enforces the federation_source loop-guard — keeping
        # this push path consistent with feed_query/get_feed_memory.
        where = [_eligibility.eligible_for_federation("", dialect='mysql')]
        params: list[Any] = []
        if peer_name is not None:
            where.append("(federation_push_peer IS NULL OR federation_push_peer = %s)")
            params.append(peer_name)
        if since_updated is not None:
            where.append("updated > %s")
            params.append(since_updated)
        params.append(limit)
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT id, content, category, subcategory, metadata, owner_id,
                       namespace, permission_mode, created, updated
                  FROM memories
                 WHERE {" AND ".join(where)}
                 ORDER BY updated ASC, id ASC
                 LIMIT %s
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)

    async def mark_memories_pushed(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        memory_ids: Sequence[str],
    ) -> int:
        if not memory_ids:
            return 0
        placeholders = ", ".join(["%s"] * len(memory_ids))
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                f"""
                UPDATE memories
                   SET federation_last_pushed_at = CURRENT_TIMESTAMP(6),
                       federation_push_peer = %s
                 WHERE id IN ({placeholders})
                   AND federation_source IS NULL
                   AND deleted_at IS NULL
                """,
                [peer_name, *memory_ids],
            )
            return int(cursor.rowcount or 0)


class MysqlStateRepository(StateRepository):
    async def get(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT `key`, value, updated, version, owner_id, namespace
                  FROM state
                 WHERE owner_id = %s
                   AND namespace = %s
                   AND `key` = %s
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace, key),
            )
            return await _fetchone_dict(cursor)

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
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO state (owner_id, namespace, `key`, value, updated)
                VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP(6))
                ON DUPLICATE KEY UPDATE
                    value = VALUES(value),
                    updated = CURRENT_TIMESTAMP(6),
                    version = version + 1,
                    deleted_at = NULL
                """,
                (owner_id, namespace, key, value),
            )
        return await self.get(tx, key, owner_id=owner_id, namespace=namespace)

    async def delete(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> bool:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE state
                   SET deleted_at = CURRENT_TIMESTAMP(6)
                 WHERE owner_id = %s
                   AND namespace = %s
                   AND `key` = %s
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace, key),
            )
            return int(cursor.rowcount or 0) > 0

    async def list_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Row]:
        conn = tx.conn
        params: list[Any] = [owner_id, namespace]
        sql = """
            SELECT `key`, updated, version, owner_id, namespace
              FROM state
             WHERE owner_id = %s
               AND namespace = %s
               AND deleted_at IS NULL
             ORDER BY `key`
        """
        if limit is not None:
            sql += " LIMIT %s OFFSET %s"
            params.extend([limit, offset])
        async with conn.cursor() as cursor:
            await cursor.execute(sql, params)
            return await _fetch_all_dicts(cursor)

    async def delete_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> int:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE state
                   SET deleted_at = CURRENT_TIMESTAMP(6)
                 WHERE owner_id = %s
                   AND namespace = %s
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace),
            )
            return int(cursor.rowcount or 0)

    get_state = get
    set_state = set
    delete_state = delete
    list_state_keys = list_namespace
    get_state_value = get
    set_state_value = set
    delete_state_value = delete
    list_state_namespace = list_namespace
    delete_state_namespace = delete_namespace


# ── Backend facade ────────────────────────────────────────────────────────────


class MysqlOAuthRepository(MysqlBrowserOAuthMixin, MCPOAuthRepositoryMixin, OAuthRepository):
    """Native MySQL/MariaDB OAuth persistence; identifiers compare case-sensitively."""

    _mcp_insert_key_suffix = " ON DUPLICATE KEY UPDATE key_id = key_id"
    # The rotation reads, waits for the family lock and reads again. Under
    # REPEATABLE READ, MariaDB (innodb_snapshot_isolation, on by default from
    # 11.6) refuses the second read with error 1020 when another rotation
    # committed in between; the loser must see that commit instead.
    mcp_rotation_isolation = "read_committed"
    _oauth_duplicate = staticmethod(_is_unique_violation)

    def _mcp_timestamp(self, value: Any) -> datetime:
        return oauth_utc(value).replace(tzinfo=None)

    async def _mcp_fetch(self, tx: Transaction, sql: str, params: tuple = ()) -> Row | None:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            row = await _fetchone_dict(cursor)
            # Opaque MCP identifiers use VARBINARY so PAD SPACE collations
            # cannot turn an altered client/code/token into a valid credential.
            if row is not None:
                row = {key: value.decode("utf-8") if isinstance(value, bytes) else value for key, value in row.items()}
            return row

    async def _mcp_execute(self, tx: Transaction, sql: str, params: tuple = ()) -> int:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            return int(cursor.rowcount or 0)

    async def _oauth_fetch_all(self, tx: Transaction, sql: str, params: tuple = ()) -> list[Row]:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(sql.replace("?", "%s"), params)
            return await _fetch_all_dicts(cursor)


class MysqlNatsDispatchLogRepository(NatsDispatchLogRepository):
    """MySQL/MariaDB impl of :class:`NatsDispatchLogRepository` (item 9/12).

    Uses ``INSERT IGNORE INTO nats_dispatch_log ...`` and translates
    ``cursor.rowcount`` (1 on a fresh insert, 0 on a duplicate) into
    the bool the ABC contract demands. The migration
    ``migrations_mysql/0054_nats_dispatch_log.sql`` (and the MariaDB
    mirror in ``migrations_mariadb/0054_nats_dispatch_log.sql``)
    creates the table with the canonical ``(event_id, subject)``
    primary key so the dedupe is race-safe against concurrent
    redeliveries. MariaDB inherits this implementation via
    ``MariadbBackend(MysqlBackend)``.

    We deliberately use ``INSERT IGNORE`` rather than ``INSERT ... ON
    DUPLICATE KEY UPDATE id = id`` because the latter's
    ``rows_affected`` returns 2 on update (when the row was actually
    changed) which would corrupt the "is this a fresh insert" check;
    ``INSERT IGNORE`` returns 0 cleanly on duplicate.
    """

    async def record_if_new(
        self,
        tx: Transaction,
        event_id: str,
        subject: str,
    ) -> bool:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                "INSERT IGNORE INTO nats_dispatch_log (event_id, subject) VALUES (%s, %s)",
                (event_id, subject),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0


_AUDIT_ENTRY_COLUMNS = (
    "entry_id, memory_id, prev_entry_id, prev_entry_hash, op, payload_hash, "
    "writer_id, writer_pubkey, signature, signed_at, global_root, global_seq, actor"
)


def _audit_ts_text(value: Any) -> Any:
    """Render a timestamp bind for a ``DATETIME(6)`` UTC column.

    The backend pins the session time zone to UTC, so a ``datetime`` (aware
    or naive) and an ISO 8601 string both mean UTC wall-clock. Aware values
    are converted to UTC first; the offset is dropped because the column
    has no zone component.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.strftime("%Y-%m-%d %H:%M:%S.%f")
    text = str(value).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed.strftime("%Y-%m-%d %H:%M:%S.%f")


def _audit_ts_out(value: Any) -> Any:
    """Normalize a stored ``signed_at`` / ``sealed_at`` for the audit layer.

    The audit layer compares and re-derives ISO 8601 strings (the sealer
    sorts claimed ``signed_at`` values as text), so a driver-returned
    naive ``datetime`` is rendered with an explicit UTC offset rather than
    returned as a bare ``datetime`` that would sort differently from the
    string stored by other backends.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return str(value)


def _audit_row_out(row: Row | None, ts_columns: tuple[str, ...] = ("signed_at",)) -> Row | None:
    if row is None:
        return None
    for column in ts_columns:
        if column in row:
            row[column] = _audit_ts_out(row[column])
    if "actor" in row and row["actor"] is None:
        row["actor"] = ""
    return row


class MysqlAclRepository(AclRepository):
    """MySQL/MariaDB per-principal memory ACL grants.

    Upsert via ``INSERT ... ON DUPLICATE KEY UPDATE`` on the
    ``(memory_id, principal)`` primary key so a repeated grant updates
    ``perm``/``granted_by`` rather than violating the unique constraint.
    There is no ``RETURNING``, so the row is read back with a SELECT.
    ``MariadbBackend`` inherits this class: the SQL is identical on both
    engines. Tables: ``memory_acl`` (``migrations_mysql/0073``; the inline
    DDL in ``_DDL_MEMORY_ACL`` is the path ``MysqlBackend.open()``
    actually takes).
    """

    async def grant_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
        perm: int,
        granted_by: str | None,
    ) -> Row:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO memory_acl (memory_id, principal, perm, granted_by) "
                "VALUES (%s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE perm = VALUES(perm), granted_by = VALUES(granted_by)",
                (memory_id, principal, perm, granted_by),
            )
            await cursor.execute(
                "SELECT memory_id, principal, perm, granted_by, created_at AS created_at "
                "FROM memory_acl WHERE memory_id = %s AND principal = %s",
                (memory_id, principal),
            )
            return await _fetchone_dict(cursor)

    async def revoke_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
    ) -> bool:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM memory_acl WHERE memory_id = %s AND principal = %s",
                (memory_id, principal),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0

    async def list_acl(self, tx: Transaction, memory_id: str) -> list[Row]:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT memory_id, principal, perm, granted_by, created_at AS created_at "
                "FROM memory_acl WHERE memory_id = %s ORDER BY principal",
                (memory_id,),
            )
            return await _fetch_all_dicts(cursor)

    async def is_group_admin(
        self,
        tx: Transaction,
        *,
        user_id: str,
        group_id: str,
    ) -> bool:
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT 1 FROM user_groups WHERE user_id = %s AND group_id = %s AND is_admin = 1",
                (user_id, group_id),
            )
            return await _fetchone_dict(cursor) is not None


class MysqlAuditChainRepository(AuditChainRepository):
    """MySQL 9.0+ impl of the v6.2 M-2.2.1 audit chain.

    Tables: ``memory_audit_chain`` + ``memory_audit_roots``
    (``migrations_mysql/0075_memory_audit_chain.sql``; the inline DDL in
    ``_DDL_MEMORY_AUDIT_CHAIN`` is the path ``MysqlBackend.open()``
    actually takes). ``MariadbBackend`` inherits this class: the SQL is
    identical on both engines.

    Chain semantics are the backend-agnostic ones from
    ``mnemos/audit/``: the repository only persists bytes and keeps two
    guarantees:

    * ``insert_audit_entry`` runs in the caller's transaction, so a
      memory row and its audit entry commit or roll back together;
    * ``claim_unsealed_window`` takes a row lock (``FOR UPDATE SKIP
      LOCKED``) on the entries it returns, so two sealers racing on one
      server never claim the same entry and each unsealed entry ends up
      under exactly one Merkle root.

    Dialect notes:

    * InnoDB accepts ``LIMIT`` before ``FOR UPDATE SKIP LOCKED``; the
      ``FOR UPDATE OF <table>`` form is not available on MariaDB, so the
      plain table-level ``FOR UPDATE`` is used on both engines.
    * ``signed_at`` is ``DATETIME(6)`` in UTC (the connection pins
      ``time_zone = '+00:00'``); ``UTC_TIMESTAMP(6)`` is the cutoff
      anchor so the window does not depend on the process clock.
    * Every INSERT/UPDATE/DELETE that changes a row verifies the
      affected-row count and raises when it is zero, so a no-op bind
      cannot be mistaken for a successful chain append.
    """

    async def get_latest_audit_entry(
        self,
        tx: Transaction,
        memory_id: bytes,
    ) -> Row | None:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT {_AUDIT_ENTRY_COLUMNS}
                  FROM memory_audit_chain
                 WHERE memory_id = %s
                 ORDER BY signed_at DESC, entry_id DESC
                 LIMIT 1 FOR UPDATE
                """,
                (memory_id,),
            )
            return _audit_row_out(await _fetchone_dict(cursor))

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
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memory_audit_chain (
                    entry_id, memory_id, prev_entry_id, prev_entry_hash,
                    op, payload_hash, writer_id, writer_pubkey,
                    signature, signed_at, actor
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    entry_id,
                    memory_id,
                    prev_entry_id,
                    prev_entry_hash,
                    op,
                    payload_hash,
                    writer_id,
                    writer_pubkey,
                    signature,
                    _audit_ts_text(signed_at),
                    actor,
                ),
            )
            if int(getattr(cursor, "rowcount", 1) or 0) != 1:
                raise RuntimeError(f"memory_audit_chain insert for entry {entry_id.hex()} affected no row")

    async def claim_unsealed_window(
        self,
        tx: Transaction,
        *,
        max_window_seconds: int,
        limit: int,
    ) -> list[Row]:
        """Claim the oldest unsealed entries past the window cutoff.

        The rows returned are locked until the caller's transaction ends,
        so a second sealer's ``SKIP LOCKED`` read steps over them and
        claims a different window.
        """
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT entry_id, signature, signed_at
                  FROM memory_audit_chain
                 WHERE global_root IS NULL
                   AND signed_at <= UTC_TIMESTAMP(6) - INTERVAL %s SECOND
                 ORDER BY signed_at ASC, entry_id ASC
                 LIMIT %s
                 FOR UPDATE SKIP LOCKED
                """,
                (int(max_window_seconds), int(limit)),
            )
            rows = await _fetch_all_dicts(cursor)
            for row in rows:
                row["signed_at"] = _audit_ts_out(row["signed_at"])
            return rows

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
        async with _mysql_tx(tx).conn.cursor() as cursor:
            for offset, eid in enumerate(entry_ids):
                await cursor.execute(
                    """
                    UPDATE memory_audit_chain
                       SET global_root = %s, global_seq = %s
                     WHERE entry_id = %s
                    """,
                    (global_root, starting_seq + offset, eid),
                )
                if int(getattr(cursor, "rowcount", 1) or 0) != 1:
                    raise RuntimeError(
                        f"stamping audit entry {eid.hex()} affected no row; "
                        "the claimed window is inconsistent with the chain table"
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
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memory_audit_roots (
                    global_root, window_start, window_end, entry_count,
                    root_signature, signer_pubkey, sealed_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    global_root,
                    _audit_ts_text(window_start),
                    _audit_ts_text(window_end),
                    int(entry_count),
                    root_signature,
                    signer_pubkey,
                    _audit_ts_text(sealed_at),
                ),
            )
            if int(getattr(cursor, "rowcount", 1) or 0) != 1:
                raise RuntimeError(f"memory_audit_roots insert for root {global_root.hex()} affected no row")

    async def list_window_entries(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> list[Row]:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT entry_id, memory_id, signature, signed_at,
                       global_seq, payload_hash, op
                  FROM memory_audit_chain
                 WHERE global_root = %s
                 ORDER BY signed_at ASC, entry_id ASC
                """,
                (global_root,),
            )
            rows = await _fetch_all_dicts(cursor)
            for row in rows:
                row["signed_at"] = _audit_ts_out(row["signed_at"])
            return rows

    async def get_audit_root(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> Row | None:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT global_root, entry_count, root_signature, signer_pubkey, sealed_at
                  FROM memory_audit_roots
                 WHERE global_root = %s
                """,
                (global_root,),
            )
            return _audit_row_out(await _fetchone_dict(cursor), ("sealed_at",))

    async def get_audit_entry_by_id(
        self,
        tx: Transaction,
        entry_id: bytes,
    ) -> Row | None:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                f"""
                SELECT {_AUDIT_ENTRY_COLUMNS}
                  FROM memory_audit_chain
                 WHERE entry_id = %s
                """,
                (entry_id,),
            )
            return _audit_row_out(await _fetchone_dict(cursor))

    async def get_chain_stats(self, tx: Transaction) -> dict:
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT COUNT(*) AS total_entries,
                       COALESCE(SUM(CASE WHEN global_root IS NULL THEN 1 ELSE 0 END), 0) AS unsealed_count,
                       MIN(CASE WHEN global_root IS NULL THEN signed_at END) AS oldest_unsealed_signed_at
                  FROM memory_audit_chain
                """
            )
            chain = (await _fetchone_dict(cursor)) or {}
            await cursor.execute(
                """
                SELECT COUNT(*) AS sealed_root_count,
                       MAX(sealed_at) AS last_sealed_at
                  FROM memory_audit_roots
                """
            )
            root = (await _fetchone_dict(cursor)) or {}
        return {
            "total_entries": int(chain.get("total_entries") or 0),
            "unsealed_count": int(chain.get("unsealed_count") or 0),
            "oldest_unsealed_signed_at": _audit_ts_out(chain.get("oldest_unsealed_signed_at")),
            "sealed_root_count": int(root.get("sealed_root_count") or 0),
            "last_sealed_at": _audit_ts_out(root.get("last_sealed_at")),
        }

    async def get_latest_audit_entries_batch(
        self,
        tx: Transaction,
        memory_ids: list[bytes],
    ) -> dict[bytes, Row]:
        """Lock heads in sorted order to avoid deadlocks under REPEATABLE READ."""
        if not memory_ids:
            return {}
        # Lock in deterministic order to avoid deadlocks when multiple
        # transactions append to overlapping sets.
        sorted_ids = sorted(set(memory_ids))
        result: dict[bytes, Row] = {}
        async with _mysql_tx(tx).conn.cursor() as cursor:
            for memory_id in sorted_ids:
                await cursor.execute(
                    f"""
                    SELECT {_AUDIT_ENTRY_COLUMNS}
                      FROM memory_audit_chain
                     WHERE memory_id = %s
                     ORDER BY signed_at DESC, entry_id DESC
                     LIMIT 1 FOR UPDATE
                    """,
                    (memory_id,),
                )
                row = await _fetchone_dict(cursor)
                if row:
                    result[memory_id] = _audit_row_out(row)
        return result


class MysqlKronosRepository(KronosRepository):
    """Bounded recall-series read for KRONOS over MySQL/MariaDB.

    Two stages, one shape: the read prefers the per-recall event log
    (``memory_recall_log``) — one observation per recall, newest first, so
    recalls on different days are never collapsed into one bucket — and
    falls back to the per-memory counters on ``memories`` only when that
    table is absent or empty for the window. The result reports which stage
    served it (``source``).

    Both statements are bounded three ways: namespace, the mandatory
    half-open window, and ``limit + 1`` rows so a hit cap is detectable.
    The window compares the stored DATETIME columns directly against
    parameters at microsecond precision. No function wraps the columns,
    so the comparison stays SARGable and an index on ``recalled_at`` /
    ``last_recalled_at`` can satisfy the range. ``observations_from_rows``
    re-checks the exact window in Python. Ordering normalises the comparison
    so a same-instant tie is a true tie, broken by row id. Non-positive
    counts are filtered in SQL *before* the cap, so an all-zero tail never
    pushes a real observation past the limit.

    The counter fallback reads ``COALESCE(last_recalled_at, created)``:
    recall bookkeeping is optional, so a row without a recall instant is
    attributed to the day it was created. That ``COALESCE`` — like the
    event log's ``recalled_at`` — is compared as a DATETIME against a
    window bound; the *range predicate* wraps no column in a function, so
    a ``last_recalled_at`` range predicate on a recall-bearing row is
    eligible for ``idx_memories_last_recalled_at``.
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
        event_rows = await self._read_event_rows(tx, namespace=namespace, start=start, end=end, cap=cap)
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
        rows = await self._read_counter_rows(tx, namespace=namespace, start=start, end=end, cap=cap)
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
        self, tx: Transaction, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row] | None:
        """Read the event log, or ``None`` when it is absent or empty there."""
        conn = tx.conn
        try:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    "SELECT 1 FROM information_schema.TABLES "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'memory_recall_log'"
                )
                table = await cursor.fetchone()
        except Exception:
            table = None
        if not table:
            return None
        # Compare the stored DATETIME(6) directly against bounds. No function
        # wraps the column, so the range predicate stays SARGable and an index
        # on ``recalled_at`` can satisfy it; the exact window is re-checked in
        # Python by ``observations_from_rows``.
        #
        # ORDER BY normalises the comparison: raw DATETIME ordering is already
        # correct, but we break ties by row id so a capped read always keeps
        # the newest instants and never drops a later row for an earlier one.
        # Non-positive counts are filtered before the cap.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT memory_id, recalled_at, 1 AS recall_count "
                "FROM memory_recall_log "
                "WHERE namespace = %s "
                "AND recalled_at >= %s "
                "AND recalled_at < %s "
                "ORDER BY recalled_at DESC, id DESC "
                "LIMIT %s",
                (namespace, start, end, cap + 1),
            )
            rows = await _fetch_all_dicts(cursor)
        return rows or None

    async def _read_counter_rows(
        self, tx: Transaction, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row]:
        """The per-memory counter fallback, bounded identically."""
        conn = tx.conn
        # Same window comparison as the event read — raw column against
        # full-precision bounds, predicate SARGable. The ORDER BY breaks ties
        # by row id rather than a same-instant ordering artefact.
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id AS memory_id, "
                "COALESCE(last_recalled_at, created) AS recalled_at, "
                "COALESCE(recall_count, 0) AS recall_count "
                "FROM memories "
                "WHERE namespace = %s "
                "AND deleted_at IS NULL "
                "AND COALESCE(recall_count, 0) > 0 "
                "AND COALESCE(last_recalled_at, created) IS NOT NULL "
                "AND COALESCE(last_recalled_at, created) >= %s "
                "AND COALESCE(last_recalled_at, created) < %s "
                "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC "
                "LIMIT %s",
                (namespace, start, end, cap + 1),
            )
            return await _fetch_all_dicts(cursor)


class MysqlBackend:  # P14: PersistenceBackend is now a Union type alias; align with SqliteBackend/OracleBackend/Db2Backend/PostgresBackend bare-class pattern
    """MySQL 9.0+ persistence facade backed by an aiomysql connection pool.

    Core memory, FTS, VECTOR search, and state key-value surfaces are
    implemented.
    All other repository surfaces (KG triples, versioning, compression,
    federation) are stubbed - ``NotImplementedError`` is raised at call time.
    Webhook delivery uses the backend-neutral repository lifecycle.

    The pool is managed externally (via ``create_mysql_pool``); callers
    must call ``await backend.close()`` at shutdown to drain the pool.
    """

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    supports_mysql_vector = True  # MySQL 9.0 native VECTOR
    lock_dialect = "mysql"
    # Claim/send/finalize has not yet been verified against this engine.
    supports_webhooks = False
    supports_nats_dispatch_log = True  # backed by MysqlNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  MySQL implements the queue predicate
    # against the inline memories.embedding column.
    supports_federation_local_embed = True
    _supports_core_persistence = True
    _supports_oauth_persistence = True
    # Chat-session persistence (``.sessions``), implemented in
    # ``mysql_sessions``; MariaDB inherits the same repository.
    _supports_sessions_persistence = True
    # GRAEAE consultation persistence (``.consultations``), distinct from the
    # audit-chain surface (``.consultations_audit``). MySQL and MariaDB share
    # the implementation; MariaDB inherits both this flag and the facade.
    _supports_consultations_persistence = True
    _supports_pinakes_review_persistence = True
    # PINAKES compiled-record layer (``pinakes_records``), served by the
    # neutral adapter; MariaDB inherits both this flag and the facade.
    _supports_pinakes_records_persistence = True
    _supports_export_snapshot_persistence = True
    # Per-principal ACL management (``.acl``), implemented in
    # ``MysqlAclRepository``; MariaDB inherits both this flag and the facade.
    _supports_acl_persistence = True
    # Signed agent identity persistence (``.agent_identities``), implemented
    # in ``MysqlAgentIdentityRepository`` on the 0084 tables; MariaDB
    # inherits both this flag and the facade.
    _supports_agent_identities_persistence = True
    # Source-intake registration and content-hash index (``.source_intake``),
    # implemented in ``MysqlSourceIntakeRepository`` on the 0089 tables;
    # MariaDB inherits the flag and swaps in its own subclass.
    _supports_source_intake_persistence = True
    _supports_retrieval_weight_persistence = True
    # PINAKES scheduler schedule store (``.schedule_store``), implemented in
    # ``schedule_store``/``schedule_oracle`` and provisioned by migration 0093;
    # MariaDB inherits the flag and the repository.
    _supports_schedule_store_persistence = True
    # (table, column) the M8 startup dimension check inspects. MySQL keeps
    # embeddings inline on memories; MariaDB overrides this to its join table.
    _embedding_column_target = ("memories", "embedding")

    def __init__(self, pool: Any, settings: Any, *, embedding_dim: int | None = None) -> None:
        self._pool = pool
        self._settings = settings
        self._closed = False
        self._schedule_store = MysqlScheduleStoreRepository(self._pool)
        # Explicit provisioned width. ``open()`` provisions the embedding
        # column at ``self._resolve_embedding_dim()``, so a caller that wants
        # a NON-memo width on a schema it provisions itself (a contract test
        # that seeds its own fixture vectors at the width it asks the backend
        # to provision) passes it here. ``None`` keeps the historical
        # behavior: the width comes from the live settings memo.
        self._explicit_embedding_dim = embedding_dim
        self._memories_repo = MysqlMemoryRepository()
        # The memories repository reads its expected width from this
        # attribute (``_require_dim``); the explicit provisioned width has to
        # reach it too, or a width-8 fixture backend would reject its own
        # seeded vectors against the memo width. With no explicit width the
        # historical path stands: read the live settings, fall back to the
        # fleet default.
        if embedding_dim is not None:
            self._memories_repo._expected_embedding_dim = int(embedding_dim)
        else:
            try:
                self._memories_repo._expected_embedding_dim = int(
                    getattr(settings.database, "embedding_dim", _DEFAULT_EMBEDDING_DIM)
                )
            except (AttributeError, TypeError, ValueError):
                self._memories_repo._expected_embedding_dim = _DEFAULT_EMBEDDING_DIM
        self._kg_triples_repo = MysqlKGRepository()
        self._memory_versions_repo = MysqlVersionRepository()
        self._memory_branches_repo = MysqlBranchRepository()
        self._memories_repo._supersession_versions = self._memory_versions_repo
        self._memories_repo._supersession_branches = self._memory_branches_repo
        self._compression_repo = MysqlCompressionRepository()
        self._compression_queue_repo = MysqlCompressionQueueRepository()
        self._morpheus_repo = MysqlMorpheusRepository()
        self._webhooks_repo = MysqlWebhookRepository()
        self._nats_dispatch_log_repo = MysqlNatsDispatchLogRepository()
        self._consultations_audit_repo = MysqlConsultationAuditRepository()
        self._consultations_repo = MysqlConsultationsRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories_repo)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._pinakes_records = CompiledRecordAdapter()
        self._memories_repo._source_records = self._pinakes_records
        self._export_snapshots = ExportSnapshotAdapter()
        self._model_registry_repo = MysqlModelRegistryRepository()
        self._sessions_repo = MysqlSessionsRepository()
        self._federation_repo = MysqlFederationRepository(self)
        self._state_kv_repo = MysqlStateRepository()
        self._replica_consistency_repo = UnsupportedReplicaConsistencyRepository()
        self._oauth_repo = MysqlOAuthRepository()
        self._audit_chain_repo = MysqlAuditChainRepository()
        self._pinakes_records._audit_chain = self._audit_chain_repo
        self._admin_lifecycle._source_records = self._pinakes_records
        self._kronos_repo = MysqlKronosRepository()
        self._acl_repo = MysqlAclRepository()
        self._retention = MysqlRetentionRepository(self)
        self._agent_identities = MysqlAgentIdentityRepository(self._pool)
        self._source_intake = MysqlSourceIntakeRepository(self._pool)
        _rw_settings = getattr(self._settings, "retrieval_weight", None)
        _rw_default = getattr(_rw_settings, "default_weight", None)
        self._retrieval_weights = MysqlRetrievalWeightRepository(
            self._pool,
            default_weight="1.0000" if _rw_default is None else str(_rw_default),
        )

    @property
    def settings(self) -> Any:
        return self._settings

    @property
    def pool(self) -> Any:
        return self._pool

    def _resolve_embedding_dim(self) -> int:
        """Configured embedder width for DDL sizing and the startup check.

        Reads the live settings (config.toml included) so a TOML-only
        ``database.embedding_dim`` reaches the DDL; falls back to the
        environment when no settings object was supplied (lite/test paths).
        An explicit ``embedding_dim`` supplied to ``__init__`` wins: a
        contract test that provisions its own schema and seeds its own
        fixture vectors must be able to provision the width it tests at,
        independently of whatever the process-wide settings memo says.
        """
        if self._explicit_embedding_dim is not None:
            return int(self._explicit_embedding_dim)
        return resolve_embedding_dim(self._settings)

    @property
    def capabilities(self) -> set[str]:
        # ``pinakes_review`` is served by the neutral adapter on this engine
        # and its tables ship in 0076_pinakes_review_lifecycle.sql, so the
        # facade must advertise it or ``require_pinakes_review`` answers 503
        # on a backend that can in fact serve the capability.
        # ``pinakes_records`` is served the same way (the neutral
        # ``CompiledRecordAdapter`` on the 0082 tables, advertised here and
        # through ``PinakesRecordsPersistence`` below).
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
    def agent_identities(self) -> AgentIdentityRepository:
        # Signed agent identity and replay-nonce persistence (V8-O08 J3).
        # The repository serves the 0084 tables with the MySQL dialect;
        # MariaDB inherits the same accessor.
        return self._agent_identities

    @property
    def source_intake(self) -> SourceIntakeRepository:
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
    def audit_chain(self) -> AuditChainRepository:
        """Per-memory append-only audit chain (MySQL family).

        ``memory_audit_chain`` + ``memory_audit_roots`` are provisioned by
        ``_DDL_MEMORY_AUDIT_CHAIN`` / ``_DDL_MEMORY_AUDIT_ROOTS`` during
        ``open()`` (mirrored by ``migrations_mysql/0075``), so the accessor
        always returns a live repository. ``MariadbBackend`` inherits both
        the tables and this accessor. Whether the chain is actually
        written and sealed is the runtime ``MNEMOS_AUDIT_CHAIN`` switch,
        not a property of the backend.
        """
        return self._audit_chain_repo

    @property
    def kronos_series(self) -> KronosRepository:
        """KRONOS bounded recall-series repository."""
        return self._kronos_repo

    @property
    def capability_details(self) -> set[str]:
        return {*MYSQL_CAPABILITY_DETAILS, KG_CAPABILITY, STATE_DETAIL_CAPABILITY, "oauth", KRONOS_SERIES_CAPABILITY}

    async def record_usage_ledger(self, tx: Transaction, record: Any) -> Any:
        """Record model-token usage (KNEMON), mirroring the Postgres recorder.

        est_cost_usd is taken from the record when provided, else computed from
        ``model_registry`` MTok prices (reasoning tokens billed at the output
        rate). Subscription-plan rows zero the cost and set subscription_amortized.
        A missing model_registry match (non-subscription) logs price drift and
        defaults cost to 0 so the usage row is still recorded (fail-open on price).
        """
        from decimal import Decimal

        from mnemos.persistence.base import UsageLedgerResult

        conn = tx.conn
        async with conn.cursor() as cursor:
            # Resolve the plan's auth_method; subscription_plans may be absent on
            # MySQL (not in the init schema) — treat any lookup failure as 'api'.
            auth_method = "api"
            try:
                await cursor.execute(
                    "SELECT auth_method FROM subscription_plans "
                    "WHERE provider = %s AND plan_name = %s "
                    "AND effective_from <= CURRENT_DATE "
                    "AND (effective_until IS NULL OR effective_until >= CURRENT_DATE)",
                    (record.provider, record.tier),
                )
                plan_row = await _fetchone_dict(cursor)
                if plan_row and plan_row.get("auth_method"):
                    auth_method = str(plan_row["auth_method"]).lower()
            except Exception as exc:  # noqa: BLE001
                # subscription_plans isn't in the MySQL/MariaDB schema (KNEMON
                # subscription tracking isn't ported), so a missing-table lookup
                # falls back to api pricing. Re-raise any other error.
                errno = getattr(getattr(exc, "args", (None,))[0], "errno", None)
                msg = str(exc)
                if errno != 1146 and "1146" not in msg and "doesn't exist" not in msg:
                    raise
                auth_method = "api"
            is_subscription = auth_method == "subscription"

            registry_match = True
            if record.est_cost_usd is not None:
                cost = Decimal(0) if is_subscription else Decimal(record.est_cost_usd)
            elif is_subscription:
                cost = Decimal(0)
            else:
                await cursor.execute(
                    "SELECT input_cost_per_mtok, output_cost_per_mtok FROM model_registry "
                    "WHERE provider = %s AND model_id = %s",
                    (record.provider, record.model),
                )
                price = await _fetchone_dict(cursor)
                registry_match = price is not None
                in_rate = Decimal(str((price or {}).get("input_cost_per_mtok") or 0))
                out_rate = Decimal(str((price or {}).get("output_cost_per_mtok") or 0))
                cost = (
                    Decimal(record.tokens_in) * in_rate
                    + Decimal(record.tokens_out) * out_rate
                    + Decimal(record.tokens_reasoning) * out_rate
                ) / Decimal(1_000_000)

            if not is_subscription and not registry_match:
                _LOG.warning(
                    "usage_ledger model_registry price missing for provider=%s model=%s; recording est_cost_usd=0",
                    record.provider,
                    record.model,
                )

            await cursor.execute(
                """
                INSERT INTO usage_ledger (
                    provider, model, task_kind, tokens_in, tokens_out, tokens_reasoning,
                    est_cost_usd, latency_ms, outcome, caller_subsystem, tier,
                    session_id, request_count, plan_window_id, path_kind, subscription_amortized
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    record.provider,
                    record.model,
                    record.task_kind,
                    record.tokens_in,
                    record.tokens_out,
                    record.tokens_reasoning,
                    cost,
                    record.latency_ms,
                    record.outcome,
                    record.caller_subsystem,
                    record.tier,
                    record.session_id,
                    record.request_count,
                    record.plan_window_id,
                    record.path_kind or "api",
                    1 if is_subscription else 0,
                ),
            )
            new_id = getattr(cursor, "lastrowid", None)
            if not new_id:
                await cursor.execute("SELECT LAST_INSERT_ID() AS id")
                row = await _fetchone_dict(cursor)
                new_id = (row or {}).get("id")
            # Return the value as stored (DECIMAL(12,6) rounding), matching the
            # Postgres/Oracle recorders which return the inserted column value.
            await cursor.execute("SELECT est_cost_usd FROM usage_ledger WHERE id = %s", (new_id,))
            stored = await _fetchone_dict(cursor)
        stored_cost = (stored or {}).get("est_cost_usd")
        return UsageLedgerResult(
            id=int(new_id),
            est_cost_usd=Decimal(str(stored_cost)) if stored_cost is not None else cost,
        )

    async def fetch_category_decay_rows(self, tx: Transaction) -> list[Row]:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute("SELECT category, half_life_days, decay_kind, floor FROM memory_category_decay")
            return await _fetch_all_dicts(cursor)

    async def upsert_category_decay(
        self,
        tx: Transaction,
        *,
        category: str,
        half_life_days: float,
        decay_kind: str,
        floor: float,
    ) -> None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO memory_category_decay (category, half_life_days, decay_kind, floor)
                VALUES (%s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    half_life_days = VALUES(half_life_days),
                    decay_kind = VALUES(decay_kind),
                    floor = VALUES(floor)
                """,
                (category, half_life_days, decay_kind, floor),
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
        conn = tx.conn
        metadata_json = json.dumps(metadata or {})
        async with conn.cursor() as cursor:
            if entry_date is None:
                await cursor.execute(
                    "INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata) "
                    "VALUES (%s, %s, %s, CURRENT_DATE, %s, %s, %s)",
                    (entry_id, owner_id, namespace, topic, content, metadata_json),
                )
            else:
                await cursor.execute(
                    "INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (entry_id, owner_id, namespace, entry_date, topic, content, metadata_json),
                )
            await cursor.execute(
                "SELECT id, entry_date, topic, content, metadata, created FROM journal WHERE id = %s",
                (entry_id,),
            )
            row = await _fetchone_dict(cursor)
        if row is None:
            raise RuntimeError("journal insert returned no row")
        return row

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
        conn = tx.conn
        sql = (
            "SELECT id, entry_date, topic, content, metadata, created FROM journal "
            "WHERE owner_id = %s AND namespace = %s AND deleted_at IS NULL"
        )
        params: list[Any] = [owner_id, namespace]
        if entry_date is not None:
            sql += " AND entry_date = %s"
            params.append(entry_date)
        elif topic:
            sql += " AND topic = %s"
            params.append(topic)
        elif search:
            sql += " AND (LOWER(content) LIKE LOWER(%s) OR LOWER(topic) LIKE LOWER(%s))"
            params.extend([f"%{search}%", f"%{search}%"])
        sql += " ORDER BY created DESC LIMIT %s"
        params.append(limit)
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            return await _fetch_all_dicts(cursor)

    async def delete_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
    ) -> bool:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM journal WHERE id = %s AND owner_id = %s AND namespace = %s AND deleted_at IS NULL",
                (entry_id, owner_id, namespace),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0

    async def embedding_column_dim(self, tx: Transaction | None = None) -> int | None:
        """Facade exposure of the repository ABC method.

        The F-6 startup contract (``verify_startup_embedding_contract``)
        asks the *backend* for the live column width; when called without a
        transaction it acquires its own connection. Inherited by MariaDB,
        whose repository read targets the ``memory_embeddings`` join table.
        """
        if tx is not None:
            return await self._memories_repo.embedding_column_dim(tx)
        if self._pool is None:
            return None
        async with self._pool.acquire() as conn:
            from mnemos.persistence.schema import read_mysql_embedding_column_dim

            table, column = self._embedding_column_target
            return await read_mysql_embedding_column_dim(conn, table, column)

    async def recall_series(
        self, *, namespace: str, since: datetime, until: datetime, limit: int = DEFAULT_RECALL_SERIES_LIMIT
    ) -> RecallSeries:
        """Facade exposure of the KRONOS recall-series ABC (own read tx)."""
        async with self.transactional(readonly=True) as tx:
            return await self._kronos_repo.recall_series(tx, namespace=namespace, since=since, until=until, limit=limit)

    @asynccontextmanager
    async def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncIterator[Transaction]:
        """Open a transaction, optionally pinning isolation and read-only mode.

        MySQL/MariaDB configure both on the NEXT transaction via
        ``SET TRANSACTION ...``, which must therefore be issued BEFORE the
        BEGIN -- issuing it after would silently apply to the transaction
        after this one. aiomysql's ``conn.begin()`` emits a plain BEGIN, so
        when ``readonly`` is requested we emit ``START TRANSACTION READ ONLY``
        ourselves (BEGIN has no READ ONLY variant) and drive commit/rollback
        through the same connection object.

        InnoDB's REPEATABLE READ establishes a consistent read view at the
        first read and holds it for the transaction -- the same snapshot
        guarantee Postgres gives. READ ONLY is server-enforced: a write
        raises ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION.
        """
        async with self._pool.acquire() as conn:
            if isolation is not None:
                level = _MYSQL_ISOLATION_SQL.get(isolation)
                if level is None:
                    raise ValueError(f"unsupported isolation level for MySQL: {isolation!r}")
                async with conn.cursor() as cursor:
                    await cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {level}")
            if readonly:
                async with conn.cursor() as cursor:
                    await cursor.execute("START TRANSACTION READ ONLY")
            else:
                await conn.begin()
            tx = _MysqlTransaction(conn)
            try:
                yield tx
            except BaseException:
                if not tx.closed:
                    await tx.rollback()
                raise
            else:
                if not tx.closed:
                    await tx.commit()
            finally:
                # The mark names this object by id, which a later transaction may reuse.
                clear_savepoint_fatal(tx)
                if tx.restore_snapshot_isolation:
                    try:
                        async with conn.cursor() as cursor:
                            await cursor.execute("SET SESSION innodb_snapshot_isolation = ON")
                    except Exception:
                        conn.close()  # the pool drops a closed connection

    async def fetch_server_now(self, tx: Transaction) -> datetime:
        # UTC_TIMESTAMP(6) rather than NOW(): NOW() is session-timezone
        # dependent, so two connections with different time_zone settings
        # would anchor the export at different instants. Microsecond
        # precision matters -- a second-resolution anchor would drop every
        # tombstone written later in the same second.
        async with _mysql_tx(tx).conn.cursor() as cursor:
            await cursor.execute("SELECT UTC_TIMESTAMP(6)")
            row = await cursor.fetchone()
        raw = row[0] if isinstance(row, (tuple, list)) else list(row.values())[0]
        if isinstance(raw, datetime):
            return raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)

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

        Served by the neutral ``CompiledRecordAdapter`` (the same class
        SQLite and PostgreSQL use) on the 0082 tables; the MySQL-family
        ``INSERT IGNORE`` conflict-safe rendering keeps the first-creation
        race a zero-row statement rather than an exception.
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
    def sessions(self) -> SessionsRepository:
        # Stateful chat sessions (``mysql_sessions``). The session tables are
        # provisioned in ``open()`` and the statements carry the MySQL/MariaDB
        # dialect, so the same repository serves both engines.
        return self._sessions_repo

    @property
    def model_registry(self) -> ModelRegistryRepository:
        # Model-registry contract (phase 2), implemented in
        # ``mysql_model_registry`` with the same semantics as the SQLite
        # reference.
        return self._model_registry_repo

    @property
    def federation(self) -> FederationRepository:
        return self._federation_repo

    @property
    def oauth(self) -> OAuthRepository:
        return self._oauth_repo

    @property
    def state_kv(self) -> StateRepository:
        return self._state_kv_repo

    @property
    def replica_consistency(self) -> ReplicaConsistencyRepository:
        return self._replica_consistency_repo

    @property
    def acl(self) -> AclRepository:
        """Per-principal memory ACL grant/revoke/list (``memory_acl``).

        The table is provisioned by ``_DDL_MEMORY_ACL`` during ``open()``
        (mirrored by ``migrations_mysql/0073``), and ``MariadbBackend``
        inherits both the table and this accessor.
        """
        return self._acl_repo

    async def open_existing(self) -> None:
        """Open without creating or upgrading the schema, for reports and maintenance."""
        if self._closed or self._pool is None:
            return
        async with self._pool.acquire() as conn:
            async with conn.cursor() as cursor:
                await cursor.execute("SELECT 1")
                await cursor.fetchall()

    async def open(self) -> None:
        """Validate pool connectivity and apply UTC + init DDL.

        Runs ``SET time_zone = '+00:00'`` and creates the inline schema tables
        if they do not exist (idempotent).
        """
        if self._closed or self._pool is None:
            return
        try:
            async with self._pool.acquire() as conn, _mysql_schema_lock(conn):
                # PINAKES source trust: the review adapter's column list names
                # ``source_metadata``, so a node provisioned before the column
                # existed fails every review read until it is added. MySQL has
                # no ADD COLUMN IF NOT EXISTS, so this probe-and-ALTER is the
                # path that guarantees it on every open (fresh installs get it
                # from _DDL_PINAKES_REVIEW, upgraded ones from 0080). It runs
                # before the init DDL: ``CREATE TABLE IF NOT EXISTS`` cannot add
                # a column to a table that already exists.
                await _ensure_mysql_columns(
                    conn,
                    "pinakes_review",
                    {"source_metadata": "source_metadata JSON NULL"},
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
                )
                await _ensure_mysql_oauth_schema(conn)
                await _ensure_mysql_webhook_schema(conn)
                await _ensure_mysql_acl_schema(conn)
                await _ensure_mysql_journal_tables(conn)
                await _ensure_mysql_federation_replica_health(conn)
                await _ensure_mysql_federation_power_managed(conn)
                await _ensure_mysql_model_registry_schema(conn)
                await _ensure_mysql_agent_identity_schema(conn)
                await _ensure_mysql_source_intake_schema(conn)
                await _ensure_mysql_retrieval_weight_schema(conn)
                await _ensure_mysql_schedule_store_schema(conn)
                await _ensure_mysql_embedding_space_schema(conn)
                await _ensure_mysql_compiled_audit_schema(conn)
                await _ensure_mysql_audit_actor_schema(conn)
                await _ensure_mysql_version_group_schema(conn)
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
                        "source_memories": "source_memories JSON",
                        "provenance": "provenance VARCHAR(64) COLLATE utf8mb4_unicode_ci",
                        "triples_extracted_at": "triples_extracted_at DATETIME(6)",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "kg_triples",
                    {"extracted_by_run_id": "extracted_by_run_id CHAR(36) COLLATE utf8mb4_unicode_ci"},
                )
                # F-1/F-5: wire events vs applied rows, and the embedding gap.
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
                        # The session repository writes/reads these on every
                        # turn; a database created before they were declared
                        # gains them here (replay-safe, MySQL has no
                        # ADD COLUMN IF NOT EXISTS).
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
                        "message_id": "message_id VARCHAR(64) COLLATE utf8mb4_unicode_ci NULL",
                        "relevance_score": "relevance_score DOUBLE NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "federation_peers",
                    {
                        "auth_token": "auth_token TEXT COLLATE utf8mb4_unicode_ci",
                        "api_key": "api_key TEXT COLLATE utf8mb4_unicode_ci",
                        "namespace_filter": "namespace_filter JSON",
                        "category_filter": "category_filter JSON",
                        "sync_interval_secs": "sync_interval_secs INT NOT NULL DEFAULT 300",
                        "last_sync_cursor": "last_sync_cursor TEXT COLLATE utf8mb4_unicode_ci",
                        "cursor_updated": "cursor_updated TEXT COLLATE utf8mb4_unicode_ci",
                        "last_error": "last_error TEXT COLLATE utf8mb4_unicode_ci",
                        "last_error_at": "last_error_at TIMESTAMP(6) NULL",
                        "total_pulled": "total_pulled INT NOT NULL DEFAULT 0",
                        "compat_mode": "compat_mode VARCHAR(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'strict'",
                        "peer_mnemos_version": "peer_mnemos_version VARCHAR(128) COLLATE utf8mb4_unicode_ci",
                        "last_schema_check_at": "last_schema_check_at TIMESTAMP(6) NULL",
                        "copy_embeddings": "copy_embeddings BOOLEAN NOT NULL DEFAULT FALSE",
                        "created": "created TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        "updated": "updated TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        # M12 items 1/2 — replica health + peer embedder
                        # fingerprint. MySQL 8.0 has no ADD COLUMN IF NOT
                        # EXISTS, so the inline ensure below (not the
                        # migrations_mysql file) is the path that actually
                        # guarantees these on every open.
                        "last_cursor_ts": "last_cursor_ts TIMESTAMP(6) NULL",
                        "lag_seconds": "lag_seconds DOUBLE NULL",
                        "rows_last_sync": "rows_last_sync INT NULL",
                        "consecutive_failures": "consecutive_failures INT NOT NULL DEFAULT 0",
                        "peer_embed_model": "peer_embed_model VARCHAR(256) COLLATE utf8mb4_unicode_ci NULL",
                        "peer_embed_dim": "peer_embed_dim INT NULL",
                        "embedding_status": "embedding_status TEXT COLLATE utf8mb4_unicode_ci NULL",
                        # Sleeping-peer state (docs/federation-sleeping-peers.md):
                        # the per-peer flag plus the reachability sample the
                        # bounded-backoff gate reads. Same inline-ensure path as
                        # the health columns above.
                        "power_managed": "power_managed TINYINT(1) NOT NULL DEFAULT 0",
                        "last_unreachable_at": "last_unreachable_at TIMESTAMP(6) NULL",
                        "last_unreachable_reason": "last_unreachable_reason TEXT COLLATE utf8mb4_unicode_ci NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "federation_sync_log",
                    {
                        "direction": "direction VARCHAR(16) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'pull'",
                        "status": "status VARCHAR(32) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'started'",
                        "started_at": "started_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        "finished_at": "finished_at TIMESTAMP(6) NULL",
                        "memories_pulled": "memories_pulled INT NOT NULL DEFAULT 0",
                        "memories_new": "memories_new INT NOT NULL DEFAULT 0",
                        "memories_updated": "memories_updated INT NOT NULL DEFAULT 0",
                        "records_seen": "records_seen INT NOT NULL DEFAULT 0",
                        "records_written": "records_written INT NOT NULL DEFAULT 0",
                        "cursor_before": "cursor_before TEXT COLLATE utf8mb4_unicode_ci",
                        "cursor_after": "cursor_after TEXT COLLATE utf8mb4_unicode_ci",
                    },
                )
                # Last, so columns added above are covered too.
                await _recover_mysql_replica_conversion(conn, self._settings)
                await _ensure_mysql_identifier_collation(conn)
                await _ensure_mysql_key_collation(conn)
                await _ensure_mysql_federation_journal(conn)
                from mnemos.persistence.mcp_audit import ensure_mysql_mcp_audit_schema

                await ensure_mysql_mcp_audit_schema(conn, "migrations_mysql")
            from mnemos.persistence.version_snapshot import backfill_initial_versions

            await backfill_initial_versions(self)
        except Exception:
            _LOG.exception("MysqlBackend.open failed while provisioning the required schema")
            raise

    async def close(self) -> None:
        if self._closed:
            return
        if self._pool is not None:
            self._pool.close()
            await self._pool.wait_closed()
        self._closed = True

    async def ping(self) -> bool:
        if self._closed or self._pool is None:
            return False
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cursor:
                    await cursor.execute("SELECT 1")
                    await cursor.fetchone()
            return True
        except Exception:
            return False

    supports_mcp_audit = True

    @property
    def mcp_audit(self):
        from mnemos.persistence.mcp_audit import MCPAuditWriter

        return MCPAuditWriter(self, "mysql")


__all__ = [
    "MysqlBackend",
    "MysqlBranchRepository",
    "MysqlCompressionQueueRepository",
    "MysqlCompressionRepository",
    "MysqlConsultationAuditRepository",
    "MysqlFederationRepository",
    "MysqlKGRepository",
    "MysqlMemoryRepository",
    "MysqlStateRepository",
    "MysqlVersionRepository",
    "MysqlWebhookRepository",
    "create_mysql_pool",
]
