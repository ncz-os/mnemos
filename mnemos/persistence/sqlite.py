"""SQLite persistence backend for the MNEMOS persistence interface.

Requires SQLite 3.35.0 or newer for UPDATE ... RETURNING support.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib

from mnemos.core.eligibility import ordinary_history_sql, unmarked_vault_sql
from mnemos.persistence.branch_log import LOG_COLUMNS, USABLE_HEAD_SQL, branch_commit_ids, commits_in_walk_order
from mnemos.persistence.deletion_log import record_direct_deletion
from mnemos.core import audit_chain
import inspect
import json
import logging
import math
import re
import sqlite3
import struct
import threading
import uuid
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

try:  # pragma: no cover - exercised when the sqlite extra is installed.
    import aiosqlite
except ImportError:  # pragma: no cover - local CI can run without optional extra.
    aiosqlite = None

from mnemos.core.auth_context import UserContext
from mnemos.core.config import embed_http_model_override, hot_rs_enabled
from mnemos.core.native_accel import load_hot_rs
from mnemos.core.oauth import _mint_user_id
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_recall_text
from mnemos.persistence.embedding_models import EmbeddingModelMixin
from mnemos.persistence.memory_references import (
    VAULT_DELETION_SOURCE,
    prepare_direct_removal,
    vault_designated_run_ids,
)
from mnemos.persistence.stored_width import SQLITE_STORED_WIDTHS, one_stored_width
from mnemos.persistence.portability_state import BranchPortabilityMixin, MemoryLineagePortabilityMixin
from mnemos.persistence.pinakes_source_impact import track_source_mutation
from mnemos.persistence.supersession import SupersessionMixin
from mnemos.persistence.agent_identity_sql import (
    IDENTITY_COLUMNS,
    IDENTITY_TABLE,
    AgentIdentityRepository,
    AgentIdentitySqlRepository,
    SqliteAgentIdentityOps,
)
from mnemos.persistence.source_intake_sql import (
    SOURCE_COLUMNS,
    SourceIntakeSqlRepository,
    SqliteSourceIntakeOps,
)
from mnemos.persistence.retrieval_weight_sql import (
    SqliteRetrievalWeightRepository,
    retrieval_weight_default_from,
)
from mnemos.persistence.base import AgentIdentityConflict
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
    ensure_sqlite_lock_schema,
)
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    OutstandingRun,
    parse_durable_queue_flag,
    parsed_run_config,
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
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.version_snapshot import VERSIONED_COLUMNS, _versioned_value_changed, new_version_id
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import CompiledRecordRepository, ExportSnapshotRepository, PinakesReviewRepository
from mnemos.persistence.pinakes_records import CompiledRecordAdapter
from mnemos.persistence.schedule_store import (
    ScheduleStoreRepository,
    SqliteScheduleStoreRepository,
)
from mnemos.persistence.base import (
    DeletionFenceRepository,
    RetrievalWeightRepository,
    SourceIntakeError,
    SourceIntakeRepository,
)
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.mcp_oauth import MCPOAuthRepositoryMixin, oauth_utc
from mnemos.persistence.sqlite_retention import SqliteRetentionRepository
from mnemos.db_migrations import read_manifest

_CLAIM_MAX_PASSES = 64
from mnemos.persistence.base import (
    AuditChainRepository,
    audit_key_bytes,
    build_api_key_row,
    BranchRepository,
    ClusterCandidateRow,
    CompressionQueueRepository,
    CompressionRepository,
    CompressionStatsRow,
    ConsultationAuditRepository,
    ConsultationsRepository,
    DuplicateMemoryError,
    FederationRepository,
    IsolationLevel,
    FULL_STORAGE_CAPABILITY_DETAILS,
    KGRepository,
    MemoryRepository,
    MemoryStatsRow,
    ModelFilter,
    ModelRecord,
    ModelRegistryHealth,
    ModelRegistryRepository,
    memory_id_audit_key,
    canonical_registry_number,
    FieldObservation,
    CuratedRouting,
    PriceBand,
    SyncLogEntry,
    PRICE_BANDS,
    PRICING_MODELS,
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
    UnsupportedReplicaConsistencyRepository,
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
from mnemos.persistence.types import (
    MEMORY_COLS as _MEMORY_COLS,
    Row,
    assemble_consultation_full,
    metadata_json_path,
    normalize_metadata_eq,
)
from mnemos.core.visibility import ACL_READ_BIT, acl_principals
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.core import eligibility as _eligibility
from mnemos.core import webhook_constants
from mnemos.persistence.schema import (
    EmbeddingDimMismatch,
    embedding_dim_mismatch_error,
    warn_embedding_dimension_mismatch,
)

logger = logging.getLogger(__name__)

MIN_SQLITE_VERSION = (3, 35, 0)

_RECENCY_E_FOLD_SECONDS = 7 * 24 * 60 * 60


_SQLITE_MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_sqlite"
SQLITE_MIGRATION_FILES = read_manifest(_SQLITE_MIGRATIONS_DIR / "manifest.txt")
_UPGRADE_COMPLETE = "complete:" + SQLITE_MIGRATION_FILES[-1]


class SchemaNotUpgradedError(RuntimeError):
    """The store has migrations of this version still to run."""


def _dict_factory(cursor: sqlite3.Cursor, row: tuple[Any, ...]) -> dict[str, Any]:
    return {column[0]: row[index] for index, column in enumerate(cursor.description)}


def _is_root(user: UserContext) -> bool:
    return user.role == "root"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sqlite_value(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def _deletion_timestamp(value: Any) -> str:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _kg_sort_timestamp(value: str | None) -> str | None:
    """Normalize timestamps from existing triples to one UTC sort key."""
    if not isinstance(value, str):
        return None
    try:
        return _deletion_timestamp(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _isoformat_for_compare(value: Any) -> str:
    """Normalise a timestamp-like value to an ISO-8601 string for comparison.

    SQLite stores ``expires_at`` as text, so the comparison against a
    Python ``datetime.now(tz=UTC)`` value has to happen as ISO strings on
    a single code path that every backend shares.
    """
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _json_text(value: Any, *, default: Any = None) -> str:
    if value is None:
        value = default
    if isinstance(value, str):
        return value
    return json.dumps(value if value is not None else default)


# Model-registry field observations map 1:1 onto model_registry columns.
# Anything not listed here is stored as an observation but never projected by
# ``merge_fields`` (benchmarks keep their own table).
_MODEL_FIELD_TYPES: dict[str, str] = {
    "display_name": "text",
    "family": "text",
    "context_window": "int",
    "max_output_tokens": "int",
    "arena_score": "float",
    "arena_rank": "int",
    "graeae_weight": "float",
    "alias_of": "text",
}


def _coerce_field_value(field: str, value: str | None) -> Any:
    """Coerce a stored observation value to the column's Python type.

    ``None`` (a known-unknown observation) stays ``None``; it never becomes 0.
    """
    if value is None:
        return None
    kind = _MODEL_FIELD_TYPES.get(field)
    if kind == "int":
        return int(float(value))
    if kind == "float":
        return float(value)
    return value


#: Canonical numeric form for the registry export. Defined in
#: :mod:`mnemos.persistence.base` so every backend hashes identical values
#: identically.
_canonical_number = canonical_registry_number


def _json_array_text(value: Sequence[Any] | None) -> str | None:
    if value is None:
        return None
    return json.dumps(list(value))


def _json_list(value: Any) -> list[Any]:
    if value in (None, ""):
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except json.JSONDecodeError:
            return []
        return decoded if isinstance(decoded, list) else []
    return []


def _json_value(value: Any, default: Any = None) -> Any:
    if value in (None, ""):
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    try:
        return json.loads(str(value))
    except (TypeError, ValueError):
        return default


def _uuid_to_blob(value: str | bytes | uuid.UUID | None) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        if len(value) != 16:
            raise ValueError("UUID BLOB values must be exactly 16 bytes")
        return value
    if isinstance(value, uuid.UUID):
        return value.bytes
    return uuid.UUID(str(value)).bytes


def _blob_to_uuid(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, uuid.UUID):
        return str(value)
    return str(uuid.UUID(bytes=bytes(value)))


def _token_blob(value: str | bytes, *, length: int = 32) -> bytes:
    if isinstance(value, bytes):
        if len(value) != length:
            raise ValueError(f"token BLOB values must be exactly {length} bytes")
        return value
    text = str(value)
    try:
        raw = bytes.fromhex(text)
    except ValueError:
        raw = text.encode("utf-8")
    if len(raw) != length:
        raise ValueError(f"token BLOB values must be exactly {length} bytes")
    return raw


def _placeholders(values: Sequence[Any]) -> str:
    return ", ".join("?" for _ in values)


def _in_clause(column: str, values: Sequence[Any], params: list[Any]) -> str:
    if not values:
        return "0"
    params.extend(values)
    return f"{column} IN ({_placeholders(values)})"


_FTS5_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


def _fts5_plain_query(query: str) -> str | None:
    """Build a safe FTS5 MATCH expression from raw user input.

    Mirrors the Postgres arm, which binds ``plainto_tsquery`` instead of
    the raw text (audit M7): every whitespace-separated token is
    phrase-quoted, so FTS5 operators (AND/OR/NEAR, column filters such
    as ``content:x``, NOT via ``-``) and malformed inputs (unbalanced
    quotes) become literal text instead of live operators or MATCH
    syntax errors. Interior double quotes are doubled per the FTS5
    string-literal escape rule. Control characters are stripped (a raw
    NUL would otherwise truncate the argument in sqlite's C layer).
    A single trailing ``*`` on a token is preserved as the FTS5 prefix
    operator — the one structured feature the raw pass-through served
    that has an FTS5 representation under plain semantics.

    Returns the MATCH expression, or None when nothing indexable
    remains (empty / whitespace / punctuation-only input); callers fall
    back to the LIKE path, which is where those inputs already ended
    through the sqlite3-error and no-hit rescues.
    """
    if not isinstance(query, str):
        return None
    terms: list[str] = []
    for raw_token in query.split():
        if raw_token.endswith("*"):
            token_body, is_prefix = raw_token[:-1], True
        else:
            token_body, is_prefix = raw_token, False
        # Only the trailing prefix marker is an operator; every other star
        # is punctuation inside the token and must not survive into the
        # phrase (a token of stars alone would otherwise keep matching
        # nothing instead of reducing away entirely).
        token_body = token_body.rstrip("*")
        token_body = _FTS5_CONTROL_RE.sub("", token_body)
        if not token_body:
            continue
        escaped = token_body.replace('"', '""')
        term = '"' + escaped + '"'
        if is_prefix:
            term += "*"
        terms.append(term)
    if not terms:
        return None
    return " ".join(terms)


def _like_contains_pattern(text: str) -> str:
    """``%text%`` with LIKE metacharacters escaped (use with ESCAPE '\\').

    A user query of ``%`` or ``_`` must match those characters literally,
    not every row (audit F7).
    """
    escaped = str(text).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%"


def _acl_exists_clause(
    principals: Sequence[str],
    params: list[Any],
    *,
    table_alias: str = "",
) -> str:
    """SQLite per-principal ACL read disjunct (qmark style).

    Returns a leading-``" OR EXISTS (…)"`` fragment when ``principals``
    is non-empty (appending the principal binds to ``params`` in
    placeholder order), or ``""`` when there is nothing to match — an
    unauthenticated caller with no groups can never satisfy an ACL.
    """
    if not principals:
        return ""
    p = f"{table_alias}." if table_alias else ""
    params.extend(principals)
    return (
        f" OR EXISTS (SELECT 1 FROM memory_acl macl "
        f"WHERE macl.memory_id = {p}id "
        f"AND macl.principal IN ({_placeholders(principals)}) "
        f"AND (macl.perm & {ACL_READ_BIT}) <> 0)"
    )


def _version_visibility_clause(
    user: UserContext,
    params: list[Any],
    *,
    table_alias: str = "",
) -> str:
    """Per-snapshot tenancy predicate for ``memory_versions`` rows (SQLite).

    Mirrors the Postgres ``version_visibility_predicate`` (``$N`` form) and
    the MySQL / Oracle / Db2 ``_version_visibility_clause`` builders:
    tenancy is evaluated against THE SNAPSHOT's own ``owner_id`` /
    ``permission_mode`` / ``group_id`` columns, with the ACL escape hatch
    joined on the parent ``memory_id`` (not the snapshot row id).

    The namespace pin is rendered INSIDE this clause (``AND namespace = ?``
    appended to ``params``) — exactly like the MySQL / Oracle / Db2
    builders — so a call site renders one predicate and binds each value
    exactly once. Call sites must not append a second ``namespace = ?``
    after building the clause (that was a duplicated-bind defect caught in
    review: two ``?`` placeholders bound to the same logical value, with
    the trailing bind no longer aligned to the placeholder it was meant
    for). NULL namespaces never reach this builder: every call site
    fails closed (empty result / PermissionError) for namespace-None
    non-root principals, so the bind is always a concrete value and the
    pin never degenerates to a NULL comparison.

    ``permission_mode`` comparisons are wrapped in ``COALESCE(..., 0)`` to
    match the Db2 builder (and the MySQL / Oracle live-memory renderers):
    a snapshot with NULL ``permission_mode`` evaluates the world/group
    bits as 0, so it is reachable through the owner / ACL disjuncts but
    never through a NULL arithmetic comparison.
    """
    # Without an alias the columns are qualified by the table name: inside the
    # ACL subquery a bare ``memory_id`` would resolve to the grant row itself.
    p = f"{table_alias}." if table_alias else "memory_versions."
    params.append(user.user_id)
    group_ids = list(user.group_ids)
    if group_ids:
        group_clause = f"{p}group_id IN ({_placeholders(group_ids)})"
        params.extend(group_ids)
    else:
        group_clause = "0=1"
    # Unlike live-memory ACL matching, versions join by memory_id, not row id.
    principals = acl_principals(user.user_id, group_ids)
    acl_clause = ""
    if principals:
        params.extend(principals)
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = {p}memory_id "
            f"AND macl.principal IN ({_placeholders(principals)}) "
            f"AND (macl.perm & {ACL_READ_BIT}) <> 0)"
        )
    clause = (
        f"({p}owner_id = ? OR COALESCE({p}permission_mode, 0) % 10 >= 4 "
        f"OR (COALESCE({p}permission_mode, 0) / 10 % 10 >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause})"
    )
    # The namespace pin is part of this clause — appended here so the
    # placeholder and its bind travel together (see docstring).
    clause = f"{clause} AND {unmarked_vault_sql(p + 'metadata')} AND {p}namespace = ?"
    params.append(user.namespace)
    return clause


def _version_user_clause(user: UserContext, params: list[Any], *, table_alias: str = "") -> str:
    """`` AND …`` fragment scoping one ``memory_versions`` read to ``user``.

    Empty for root, which reads every undeleted snapshot. Everyone else is
    limited to the snapshots their own tenancy admits, never the vault, and a
    caller without a namespace reads nothing.
    """
    if _is_root(user):
        return ""
    if user.namespace is None:
        return " AND 0=1"
    p = f"{table_alias}." if table_alias else "memory_versions."
    clause = _version_visibility_clause(user, params, table_alias=table_alias)
    params.append(VAULT_NAMESPACE)
    return f" AND {clause} AND {p}namespace <> ?"


def _version_exclude_namespaces_clause(
    visibility: VisibilityFilter,
) -> tuple[str, list[Any]]:
    """``namespace NOT IN (...)`` subtraction for version-history reads.

    The SQLite mirror of the ``exclude_namespaces`` arm of the MySQL /
    Oracle / Db2 ``_version_visibility_clause`` builders. Applies to every
    scope, including ``ROOT_BYPASS`` with ``namespace=None``: that is how
    the secret vault stays out of a cross-tenant history read. A NULL
    namespace is never a secret (vault rows always carry the literal
    ``vault``), so it is preserved rather than dropped by the ``NOT IN``.

    Returns ``("", [])`` when nothing is excluded and the fragment plus
    its positional binds (qmark order) otherwise. The fragment is ONE
    parenthesized group holding its own ``OR`` alternatives, so joining it
    with ``AND`` keeps ``AND`` (not ``OR``) as the binding operator at the
    top level: a bare ``namespace IS NULL OR namespace NOT IN (...)` would
    let the ``OR`` swallow every preceding conjunct.
    """
    excluded = tuple(visibility.exclude_namespaces or ())
    # A namespace pin narrows the read independently of the exclusions.
    # When both name the same namespace, the version cannot match both.
    # Explicit vault reads use a filter without the vault exclusion, as
    # established by the caller's visibility factory.
    if not excluded:
        return "", []
    clause = f"(namespace IS NULL OR namespace NOT IN ({_placeholders(excluded)}))"
    if VAULT_NAMESPACE in excluded:
        # A marked snapshot is vault data wherever the vault is left out.
        clause += f" AND {unmarked_vault_sql('metadata')}"
    return clause, list(excluded)


def _snapshot_vault_hidden(row: Row, user: UserContext) -> bool:
    """Vault subtraction for SQLite history reads (NG2-MN-020).

    The SQL ``_version_visibility_clause`` already covers owner /
    world / group / ACL plus the namespace pin — exactly the
    ``version_visibility_predicate`` the REST route applies. This
    re-check adds only the vault subtraction
    (``VisibilityFilter.exclude_namespaces``): a vault-namespace
    snapshot row is never returned to a non-root caller even if it
    carries a permissive permission_mode. Observable behaviour
    matches REST everywhere (the tool-level assert gate and the
    namespace pin already exclude vault rows for non-root callers),
    so this is fail-closed defense in depth, not a behaviour split:
    root callers always see the row, non-root callers never see a
    vault row.
    """
    if _is_root(user):
        return False
    return row.get("namespace") == VAULT_NAMESPACE


def _sqlite_memory_cols(table_alias: str = "") -> str:
    """Return ``_MEMORY_COLS``-equivalent SELECT list for SQLite.

    The SQLite ``memories`` table lacks the Postgres-only
    ``compressed_content`` column, so emit ``NULL AS compressed_content``
    in its place. Timestamp columns are normalized to ISO-shaped TEXT
    so handler serialization sees the same wire shape as Postgres
    ``datetime.isoformat()`` output. Other ``_MEMORY_COLS`` columns are
    present on both backends and pass through with the optional
    ``table_alias.`` prefix so the result is safe to JOIN.
    """
    p = f"{table_alias}." if table_alias else ""
    out: list[str] = []
    for raw in _MEMORY_COLS.split(","):
        col = raw.strip()
        if col == "compressed_content":
            out.append("NULL AS compressed_content")
        elif col in {"created", "updated"}:
            out.append(f"replace(datetime({p}{col}), ' ', 'T') AS {col}")
        else:
            out.append(f"{p}{col}")
    return ", ".join(out)


def _render_sqlite_visibility(
    visibility: VisibilityFilter,
    params: list[Any],
    *,
    table_alias: str = "",
) -> str:
    """SQLite analog of ``mnemos.persistence.postgres._render_postgres_visibility``.

    Appends parameters to ``params`` (qmark style — SQLite has no ``$N``)
    and returns the WHERE fragment. Returns an empty string for
    ``ROOT_BYPASS`` with no namespace pin so callers can omit the WHERE
    entirely.

    This is the v1_multiuser read predicate, expanded inline because SQLite
    has no row-level security.
    """
    p = f"{table_alias}." if table_alias else ""

    # Secret vault (release-blocking 2026-06-13): exclude_namespaces is
    # subtracted for EVERY scope, incl. ROOT_BYPASS with namespace=None —
    # mirrors the Oracle _render_visibility contract. NULL namespace is
    # never a secret (vault rows always carry a non-NULL "vault"), so it is
    # preserved. Without this a root default search on SQLite returned the
    # whole vault (the same bug already fixed in the Oracle backend).
    def _excl_clause() -> str:
        excl = tuple(visibility.exclude_namespaces or ())
        if not excl:
            return ""
        ph = _placeholders(excl)
        params.extend(excl)
        clause = f"({p}namespace IS NULL OR {p}namespace NOT IN ({ph}))"
        if VAULT_NAMESPACE in excl:
            # The vault is the namespace or the marker; both are left out together.
            clause = f"({clause} AND {unmarked_vault_sql(p + 'metadata')})"
        return clause

    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return _excl_clause()
        params.append(visibility.namespace)
        base = f"{p}namespace = ?"
        excl = _excl_clause()
        return f"{base} AND {excl}" if excl else base

    if visibility.namespace is None:
        return "1=0"

    if visibility.scope == VisibilityScope.OWN_ONLY:
        # Mutation path: strict owner_id + namespace, with the same
        # namespace subtraction applied to every visibility scope.
        clauses: list[str] = [f"{p}owner_id = ?", f"{p}namespace = ?"]
        params.append(visibility.user_id)
        params.append(visibility.namespace)
        excl = _excl_clause()
        if excl:
            clauses.append(excl)
        return " AND ".join(clauses)

    # READABLE: full v1_multiuser predicate (own / federation / world /
    # group), namespace pin appended after.
    user_id = visibility.user_id or ""
    group_ids = list(visibility.group_ids)
    params.append(user_id)
    if group_ids:
        group_clause = f"{p}group_id IN ({_placeholders(group_ids)})"
        params.extend(group_ids)
    else:
        group_clause = "0"
    acl_clause = _acl_exists_clause(acl_principals(user_id, group_ids), params, table_alias=table_alias)
    clause = (
        "("
        f"{p}owner_id = ?"
        f" OR {p}federation_source IS NOT NULL"
        f" OR ({p}permission_mode % 10) >= 4"
        f" OR ((({p}permission_mode / 10) % 10) >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause}"
        ")"
    )
    clause = f"{clause} AND {p}namespace = ?"
    params.append(visibility.namespace)
    excl = _excl_clause()
    if excl:
        clause = f"{clause} AND {excl}"
    return clause


def _parse_embedding(raw: Any) -> list[float]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            raw = [part for part in raw.strip("[]").split(",") if part]
    if isinstance(raw, Iterable):
        out: list[float] = []
        for item in raw:
            try:
                out.append(float(item))
            except (TypeError, ValueError):
                return []
        return out
    return []


# Optional Rust hot-path accelerator. Loaded lazily so the absence of
# the wheel on a given build host does NOT break the import — the
# Python implementation below stays the source of truth.
# Opt-in via env var MNEMOS_HOT_RS_ENABLED=1; default off until soak.
_HOT_RS = None
_HOT_RS_ENABLED = hot_rs_enabled()
if _HOT_RS_ENABLED:
    _HOT_RS = load_hot_rs(logger, "SQLite cosine UDF")


async def _sqlite_vec_aux_columns(conn: Any, table_name: str) -> list[str]:
    """Return the named auxiliary columns declared on a vec0 virtual table.

    sqlite-vec auxiliary columns come back from ``PRAGMA table_info`` as
    ordinary columns (the index column is still the implicit ``rowid``).
    Used by the SQLite semantic-search candidate path to confirm that a
    legacy ``memory_embedding_vec`` (created before the aux column was
    added) has been migrated to the new shape that exposes ``memory_id``.
    """
    rows = await _fetch_all(conn, f"PRAGMA table_info({table_name})")
    cols: list[str] = []
    for row in rows:
        name = row.get("name") if isinstance(row, dict) else row[1]
        # Skip the implicit rowid pseudo-column reported at index 0.
        if name and name != "rowid":
            cols.append(str(name))
    return cols


async def _vec_candidate_path_enabled(conn: Any) -> bool:
    """Return True iff vec0 is reachable on this connection AND the
    ``memory_embedding_vec`` table is at the post-fix schema.

    Cheap probe (``PRAGMA table_info`` is O(1) on sqlite-vec virtual
    tables). Returns False on the missing-table OperationalError so a
    connection without the vec0 module never sees a hard failure.
    """
    try:
        aux = await _sqlite_vec_aux_columns(conn, "memory_embedding_vec")
    except sqlite3.OperationalError:
        return False
    return "memory_id" in aux


def _cosine_similarity(left: Any, right: Any) -> float:
    if _HOT_RS is not None:
        # Rust path: ~12× faster on 384-dim batches per
        # /private/tmp/mnemos-hot-rs/bench_vs_python.py. The Rust
        # parse_embedding mirrors the Python semantics 1:1 (None →
        # [], list → float-extract, str → JSON-array hand-parse,
        # length mismatch → 0.0, zero norm → 0.0).
        try:
            a = _HOT_RS.parse_embedding(left)
            b = _HOT_RS.parse_embedding(right)
        except Exception:
            # Defensive: an unexpected input shape (e.g., bytes) would
            # raise ValueError out of pyo3. Fall back to Python.
            a = _parse_embedding(left)
            b = _parse_embedding(right)
        return _HOT_RS.cosine(a, b)
    a = _parse_embedding(left)
    b = _parse_embedding(right)
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(y * y for y in b))
    if norm_a == 0.0 or norm_b == 0.0:
        return 0.0
    return dot / (norm_a * norm_b)


def _content_hash_for_sqlite(content: Any) -> str:
    normalized = str(content or "").replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _audit_key_for_sqlite(memory_id: Any) -> str:
    """The audit key of a memory id as lower-case hex, for SQLite.

    SQLite's core build has no SHA-256 function, so the first 16 bytes of
    ``sha256(memory_id)`` are computed here and stored on the row; the audit
    route then binds the key against one indexed column instead of hashing
    ids in the application. Mirrors :func:`mnemos.persistence.base.memory_id_audit_key`.
    """
    return memory_id_audit_key(str(memory_id)).hex()


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _call(method: Any, *args: Any) -> Any:
    return await _maybe_await(method(*args))


async def _execute(conn: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    normalized = tuple(_sqlite_value(value) for value in params)
    return await _maybe_await(conn.execute(sql, normalized))


async def _execute_count(conn: Any, sql: str, params: Sequence[Any] = ()) -> int:
    cursor = await _execute(conn, sql, params)
    count = int(getattr(cursor, "rowcount", 0) or 0)
    close = getattr(cursor, "close", None)
    if close is not None:
        await _maybe_await(close())
    return count


# #184: removed `_executemany` — dead. No call sites; SQLite
# multi-row writes go through individual `await conn.execute(...)`
# calls in the migration runner and test helpers. The sibling
# `_executescript` IS still used (migration script application).


async def _executescript(conn: Any, sql: str) -> Any:
    return await _maybe_await(conn.executescript(sql))


async def _fetch_all(conn: Any, sql: str, params: Sequence[Any] = ()) -> list[Row]:
    cursor = await _execute(conn, sql, params)
    try:
        rows = await _maybe_await(cursor.fetchall())
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            await _maybe_await(close())
    return list(rows)


async def _fetch_one(conn: Any, sql: str, params: Sequence[Any] = ()) -> Row | None:
    cursor = await _execute(conn, sql, params)
    try:
        row = await _maybe_await(cursor.fetchone())
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            await _maybe_await(close())
    return row


async def _fetch_val(conn: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    row = await _fetch_one(conn, sql, params)
    if row is None:
        return None
    if isinstance(row, dict):
        return next(iter(row.values()))
    return row[0]


async def _commit(conn: Any) -> None:
    await _maybe_await(conn.commit())


async def _rollback(conn: Any) -> None:
    await _maybe_await(conn.rollback())


class SqliteTransaction:
    """Transaction wrapper that keeps SQLite connection details private."""

    def __init__(self, conn: Any):
        self._conn = conn
        self._closed = False
        self._savepoint_seq = 0
        # Import-scoped version-snapshot suppression (NG2-MN-019). Tx
        # object scope == Postgres SET LOCAL scope: it dies with the
        # transaction, so a CHARON import can never leak suppression
        # into later writes on the shared connection.
        self._suppress_version_snapshot = False

    @property
    def conn(self) -> Any:
        return self._conn

    def raw_connection(self) -> Any:
        """Driver-level connection for capabilities with no repository
        surface yet (NestableTransaction contract, F-06)."""
        return self._conn

    @property
    def closed(self) -> bool:
        return self._closed

    async def commit(self) -> None:
        if self._closed:
            return
        await _commit(self._conn)
        self._closed = True

    async def rollback(self) -> None:
        if self._closed:
            return
        await _rollback(self._conn)
        self._closed = True

    @asynccontextmanager
    async def savepoint(self) -> AsyncIterator["SqliteTransaction"]:
        """Nested savepoint scope. SQLite supports SAVEPOINT natively.

        Names are sequenced per transaction rather than reused, because
        ``ROLLBACK TO <name>`` targets the MOST RECENT savepoint of that name;
        with a single shared name, an inner scope's rollback would silently
        unwind an outer one too.
        """
        if self._closed:
            raise RuntimeError("cannot open a savepoint on a closed transaction")
        self._savepoint_seq += 1
        name = f"mnemos_sp_{self._savepoint_seq}"
        await _execute(self._conn, f"SAVEPOINT {name}")
        # Suppression is savepoint-scoped too: a seed helper can
        # suppress-then-insert inside a savepoint and the RELEASE
        # re-arms snapshots automatically, mirroring the Postgres
        # SAVEPOINT + RESET pairing in the parity seed helper.
        saved_suppress = self._suppress_version_snapshot
        try:
            yield self
        except BaseException:
            self._suppress_version_snapshot = saved_suppress
            # ROLLBACK TO rewinds but leaves the savepoint on the stack;
            # RELEASE then pops it so the outer transaction stays clean.
            await _execute(self._conn, f"ROLLBACK TO {name}")
            await _execute(self._conn, f"RELEASE {name}")
            raise
        else:
            self._suppress_version_snapshot = saved_suppress
            await _execute(self._conn, f"RELEASE {name}")


def _sqlite_tx(tx: Transaction) -> SqliteTransaction:
    if not isinstance(tx, SqliteTransaction):
        raise TypeError("SQLite repositories require a SqliteTransaction")
    return tx


#: "This model row carries a known price." Any non-NULL price column counts --
#: ``price_cached`` included, because a cache-only price is still a price. The
#: complement is emitted as ``NOT (...)`` rather than hand-written ``IS NULL``
#: chains so ``priced=True`` and ``priced=False`` can never drift apart. Every
#: repository that answers a ``priced`` question uses this one constant.
_PRICED_SQL = "(price_in IS NOT NULL OR price_out IS NOT NULL OR price_cached IS NOT NULL)"


async def _native_index_complete(conn: Any) -> bool:
    try:
        return bool(await _fetch_val(conn, "SELECT complete FROM memory_embedding_index_state WHERE id=1"))
    except sqlite3.OperationalError:
        return False


async def _drop_native_vectors(conn: Any, memory_ids: Sequence[str], *, was_complete: bool) -> None:
    """Finish a hard deletion in the same transaction as the canonical rows."""
    if not memory_ids or not await _fetch_val(conn, "SELECT 1 FROM sqlite_master WHERE name='memory_embedding_vec'"):
        return
    try:
        for memory_id in memory_ids:
            await _execute(conn, "DELETE FROM memory_embedding_vec WHERE memory_id = ?", (memory_id,))
    except sqlite3.OperationalError as exc:
        # All connections check this flag before using the native index.
        await _execute(conn, "UPDATE memory_embedding_index_state SET complete=0 WHERE id=1")
        logger.warning("SQLite native vector cleanup incomplete. Index repair required for this store: %s", exc)
        return
    if was_complete:
        await _execute(conn, "UPDATE memory_embedding_index_state SET complete=1 WHERE id=1")


class _SqliteRepository:
    @staticmethod
    def _conn(tx: Transaction) -> Any:
        return _sqlite_tx(tx).conn


def _vec_cosine_safe(values: Sequence[float]) -> bool:
    """vec0 ranks zero/non-finite float32 norms as NULL, unlike our UDF.

    Abstain for underflow/overflow-prone norms too. The canonical JSON vector
    remains searchable through the authoritative fallback.
    """
    try:
        packed = [struct.unpack("f", struct.pack("f", float(value)))[0] for value in values]
        if not packed or not all(math.isfinite(value) for value in packed):
            return False
        norm_squared = math.fsum(value * value for value in packed)
        return 1.17549435e-38 <= norm_squared <= 1.70141173e38
    except (TypeError, ValueError, OverflowError, struct.error):
        return False


class SqliteMemoryRepository(
    EmbeddingModelMixin, MemoryLineagePortabilityMixin, SupersessionMixin, _SqliteRepository, MemoryRepository
):
    # Search reads the join table first and the inline mirror when it has no row.
    # Semantic search reads the join table; ``memories.embedding`` mirrors it.
    _VECTOR_FROM = "memories m JOIN memory_embeddings me ON me.memory_id = m.id"
    _VECTOR_COLUMN = "me.embedding"
    _VECTOR_TEXT = "me.embedding"
    _PENDING_FROM = "memories m LEFT JOIN memory_embeddings me ON me.memory_id = m.id"
    _PENDING_CONDITION = "me.embedding IS NULL"

    async def embedding_column_dim(self, tx: Transaction) -> int | None:
        """The live width of SQLite's embedding storage.

        SQLite keeps vectors in a ``vec0`` virtual table declared as
        ``embedding float[<N>]`` — that DDL is the live column width. When
        sqlite-vec is unavailable there is no fixed-width column at all, so
        this answers ``None`` (the F-6 startup contract treats that as "no
        evidence", never a guess).
        """
        from mnemos.persistence.schema import read_sqlite_embedding_column_dim

        return await read_sqlite_embedding_column_dim(self._conn(tx))

    # semantic_search emits ``similarity`` = mnemos_cosine_similarity (already
    # cosine similarity in [0,1], higher = better).
    SEMANTIC_SCORE_COLUMN = "similarity"
    SEMANTIC_SCORE_METRIC = "cosine_similarity"

    # Set by SqliteBackend on construction so search/upsert paths can
    # enforce the configured embedding dim end-to-end. None disables the
    # check (e.g. tests that bypass the backend).
    _expected_embedding_dim: int | None = None

    def _require_dim(self, embedding: Sequence[float], op: str) -> None:
        """Fail loudly if the embedding length doesn't match the configured dim.

        Without this guard, mnemos_cosine_similarity would return 0.0 on every
        length mismatch, silently degrading search to "rank by recency" and
        letting wrong-dim writes poison the table until the next restart-time
        guard fires. We want loud failure on every call.
        """
        expected = self._expected_embedding_dim
        if expected is None:
            return
        actual = len(embedding)
        if actual != expected:
            raise ValueError(
                f"SQLite embedding dim mismatch on {op}: got {actual}-D vector "
                f"but the configured MNEMOS_EMBEDDING_DIM is {expected}. The "
                f"embedding endpoint may have been switched to a different "
                f"model. Verify `INFERENCE_EMBED_HOST` / model selection and "
                f"either restart with the matching MNEMOS_EMBEDDING_DIM or "
                f"swap the embedding endpoint back to the model the DB was "
                f"sized for."
            )

    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: UserContext) -> None:
        conn = self._conn(tx)
        if _is_root(user):
            row = await _fetch_one(
                conn,
                "SELECT 1 FROM memory_versions WHERE memory_id = ? AND deleted_at IS NULL LIMIT 1",
                (memory_id,),
            )
        else:
            params: list[Any] = [memory_id]
            vis_clause = _render_sqlite_visibility(VisibilityFilter.for_history(user), params)
            row = await _fetch_one(
                conn,
                "SELECT 1 FROM memories WHERE id = ? AND deleted_at IS NULL "
                f"AND {vis_clause} LIMIT 1",
                params,
            )
        if not row:
            raise PermissionError(f"Memory {memory_id} not found")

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
        params: list[Any] = [memory_id]
        scope = _version_user_clause(user, params)
        rows = await _fetch_all(
            self._conn(tx),
            f"SELECT {LOG_COLUMNS} FROM memory_versions WHERE memory_id = ? AND deleted_at IS NULL{scope}",
            params,
        )
        return commits_in_walk_order(commit_ids, rows, limit)

    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: UserContext,
    ) -> tuple[Row | None, Row | None]:
        conn = self._conn(tx)
        scope_params: list[Any] = []
        scope = _version_user_clause(user, scope_params)
        sql = (
            "SELECT content, metadata, version_num, verbatim_content FROM memory_versions "
            f"WHERE memory_id = ? AND commit_hash = ? AND deleted_at IS NULL{scope}"
        )
        return (
            await _fetch_one(conn, sql, [memory_id, commit_a, *scope_params]),
            await _fetch_one(conn, sql, [memory_id, commit_b, *scope_params]),
        )

    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: UserContext,
    ) -> Row | None:
        params: list[Any] = [memory_id, commit_hash]
        scope = _version_user_clause(user, params)
        return await _fetch_one(
            self._conn(tx),
            "SELECT commit_hash, version_num, branch, category, subcategory, "
            "content, metadata, change_type, snapshot_at, snapshot_by, verbatim_content "
            f"FROM memory_versions WHERE memory_id = ? AND commit_hash = ? AND deleted_at IS NULL{scope}",
            params,
        )

    async def fetch_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: UserContext,
    ) -> list[Row]:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions (oldest
        # first). Root sees every non-deleted row; everyone else goes
        # through the same SQL gate as fetch_checkout_commit (owner /
        # world / group / ACL + namespace pin), with the vault
        # subtraction applied as a Python re-check (see
        # _snapshot_vault_hidden).
        if _is_root(user):
            return await _fetch_all(
                self._conn(tx),
                "SELECT version_num, snapshot_at, snapshot_by, change_type, "
                "content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content, "
                "permission_mode, group_id "
                "FROM memory_versions "
                "WHERE memory_id = ? AND branch = ? AND deleted_at IS NULL "
                "ORDER BY version_num ASC",
                (memory_id, branch),
            )
        params: list[Any] = [memory_id, branch]
        # Clause renders the namespace pin internally — no second bind.
        vis_clause = _version_visibility_clause(user, params)
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT version_num, snapshot_at, snapshot_by, change_type, "
            "content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content, "
            "permission_mode, group_id "
            "FROM memory_versions "
            "WHERE memory_id = ? AND branch = ? AND deleted_at IS NULL "
            f"AND {vis_clause} "
            "ORDER BY version_num ASC",
            params,
        )
        return [row for row in rows if not _snapshot_vault_hidden(row, user)]

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions/{n}.
        # Prefer a SQL-side gate (same shape as fetch_checkout_commit)
        # so cross-tenant rows never leave the DB; the Python-side
        # _snapshot_vault_hidden re-check below closes the vault
        # subtraction the SQL predicate cannot express.
        conn = self._conn(tx)
        select = (
            "SELECT id, memory_id, version_num, content, category, "
            "subcategory, metadata, verbatim_content, owner_id, "
            "namespace, permission_mode, source_model, source_provider, "
            "source_session, source_agent, snapshot_at, snapshot_by, "
            "change_type, commit_hash, branch "
            "FROM memory_versions "
        )
        if _is_root(user):
            return await _fetch_one(
                conn,
                select + "WHERE memory_id = ? AND version_num = ? AND branch = ? AND deleted_at IS NULL",
                (memory_id, version_num, branch),
            )
        params: list[Any] = [memory_id, version_num, branch]
        # Clause renders the namespace pin internally — no second bind.
        vis_clause = _version_visibility_clause(user, params)
        row = await _fetch_one(
            conn,
            select + f"WHERE memory_id = ? AND version_num = ? AND branch = ? AND deleted_at IS NULL AND {vis_clause}",
            params,
        )
        if row is None or _snapshot_vault_hidden(row, user):
            return None
        return row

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
        # Exclude soft-deleted rows (matches oracle/postgres/db2/mysql and the
        # normal read paths) so export never resurrects tombstoned memories.
        conditions: list[str] = ["deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> ?)")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            conditions.append("owner_id = ?")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = ?")
            params.append(effective_ns)
        if category:
            conditions.append("category = ?")
            params.append(category)
        if record_cursor is not None:
            # Expanded lexicographic form of `(created, id) > (?, ?)`.
            # SQLite has supported row values since 3.15, but writing the
            # comparison out keeps the keyset correct on any build and makes
            # the total ordering explicit rather than implied.
            conditions.append("(created > ? OR (created = ? AND id > ?))")
            params.extend([record_cursor[0], record_cursor[0], record_cursor[1]])
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.extend([limit, offset])
        return await _fetch_all(
            self._conn(tx),
            # Provenance columns for MPF v0.2 emission. SQLite uses
            # `source_memory_ids` and `provenance` (JSON-text) where
            # postgres uses `source_memories` (text[]) and `provenance`
            # (text). The serializer reads either key with fallback —
            # we still alias `provenance` to `prov_kind` so it doesn't
            # collide with the v0.2 record-level `provenance` field
            # name in serializer logic.
            "SELECT id, content, category, subcategory, created, updated, "
            "owner_id, group_id, namespace, permission_mode, quality_rating, "
            "source_model, source_provider, source_session, source_agent, "
            "metadata, verbatim_content, archived_at, consolidated_into, consolidated_at, embedding, "
            "provenance AS prov_kind, morpheus_run_id, "
            # MORPHEUS writes source_memories; older rows use source_memory_ids.
            "COALESCE(source_memories, source_memory_ids) AS source_memory_ids, federation_source "
            f"FROM memories {where} ORDER BY created ASC, id ASC LIMIT ? OFFSET ?",
            params,
        )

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
        params: list[Any] = []
        conditions = [_in_clause("id", list(memory_ids), params), "deleted_at IS NULL"]
        if effective_owner:
            conditions.append("owner_id = ?")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = ?")
            params.append(effective_ns)
        if category:
            conditions.append("category = ?")
            params.append(category)
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> ?)")
            params.append(VAULT_NAMESPACE)
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT id FROM memories WHERE " + " AND ".join(conditions),
            params,
        )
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
        conditions: list[str] = []
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> ?)")
            params.append(VAULT_NAMESPACE)
            conditions.append("(source IS NULL OR instr(source, ?) = 0)")
            params.append(VAULT_DELETION_SOURCE)
        if effective_owner:
            conditions.append("owner_id = ?")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = ?")
            params.append(effective_ns)
        stamp = "mnemos_deletion_timestamp(executed_at)"
        if from_executed_at:
            conditions.append(f"{stamp} >= ?")
            params.append(_deletion_timestamp(from_executed_at))
        if to_executed_at:
            conditions.append(f"{stamp} <= ?")
            params.append(_deletion_timestamp(to_executed_at))
        if cursor_executed_at and cursor_id:
            conditions.append(f"({stamp} > ? OR ({stamp} = ? AND id > ?))")
            cursor_time = _deletion_timestamp(cursor_executed_at)
            params.extend([cursor_time, cursor_time, cursor_id])
        if export_as_of:
            conditions.append(f"{stamp} <= ?")
            params.append(_deletion_timestamp(export_as_of))
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(int(hard_limit) + 1)
        return await _fetch_all(
            self._conn(tx),
            "SELECT id, memory_id, content_hash, owner_id, namespace, "
            "requested_by, requested_at, executed_at, request_kind, reason, source "
            f"FROM deletion_log {where} "
            f"ORDER BY {stamp} ASC, id ASC LIMIT ?",
            params,
        )

    async def fetch_referenced_memory_allowlist(
        self,
        tx: Transaction,
        *,
        referenced_ids: Sequence[str],
        scope_owner: str | None = None,
        scope_namespace: str | None = None,
    ) -> list[Row]:
        if not referenced_ids:
            return []
        params: list[Any] = []
        conditions = [_in_clause("id", list(referenced_ids), params), "deleted_at IS NULL"]
        if scope_owner is not None:
            conditions.append("owner_id = ?")
            params.append(scope_owner)
        if scope_namespace is not None:
            conditions.append("namespace = ?")
            params.append(scope_namespace)
        return await _fetch_all(
            self._conn(tx),
            f"SELECT id, owner_id, namespace FROM memories WHERE {' AND '.join(conditions)}",
            params,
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
        # Format embedding as JSON text for SQLite; NULL when absent.
        # Inlining it in the INSERT keeps the vector co-transactional
        # with the row so semantic_search sees it immediately.
        embedding_json: str | None = None
        if embedding:
            self._require_dim(embedding, "insert_memory")
            embedding_json = json.dumps([float(value) for value in embedding])
        inserted = await _fetch_one(
            self._conn(tx),
            """
            INSERT INTO memories (
                id, content, category, subcategory, metadata,
                content_hash, quality_rating, verbatim_content, owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                embedding, created, updated, audit_key
            )
            VALUES (
                ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, COALESCE(?, CURRENT_TIMESTAMP), COALESCE(?, CURRENT_TIMESTAMP), ?
            )
            ON CONFLICT(id) DO NOTHING
            RETURNING id
            """,
            (
                memory_id,
                content,
                category,
                subcategory,
                metadata_json,
                _content_hash_for_sqlite(content),
                quality_rating,
                verbatim_content,
                owner_id,
                namespace,
                permission_mode,
                source_model,
                source_provider,
                source_session,
                source_agent,
                embedding_json,
                created,
                updated,
                _audit_key_for_sqlite(memory_id),
            ),
        )
        if inserted is None:
            raise DuplicateMemoryError(f"memory id already exists: {memory_id}")
        if embedding:
            # Semantic search reads the join table and the KNN index, not the
            # inline column, so all three are written together.
            await self._sync_embedding_side_tables(self._conn(tx), memory_id, embedding_json, embedding)
        await self._write_version_snapshot(
            tx,
            memory_id=memory_id,
            branch="main",
            change_type="create",
            snapshot_by=None,
        )
        return "INSERT 0 1"

    async def _version_snapshot_suppressed(self, tx: Transaction) -> bool:
        """Return True when the import path asked to skip snapshots this tx.

        Mirrors the Postgres ``mnemos.suppress_version_snapshot`` GUC on
        the transaction object: MPF imports restore authoritative history
        via ``memory_versions`` rows of their own, so the synthesized
        v1 row would collide on the natural key.

        Defensive by design: only the expected shapes (a
        non-SQLite transaction raising ``TypeError`` from ``_sqlite_tx``,
        or a transaction object without the flag raising
        ``AttributeError``) default to "not suppressed". Anything else
        propagates — silently converting a genuine tx-object bug into a
        snapshot write would hide it.
        """
        try:
            return bool(_sqlite_tx(tx)._suppress_version_snapshot)
        except (TypeError, AttributeError):
            return False

    async def _read_versioned_image(self, tx: Transaction, memory_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT content, category, subcategory, metadata, verbatim_content, "
            "owner_id, namespace, permission_mode, source_model, source_provider, "
            "source_session, source_agent, group_id FROM memories WHERE id = ?",
            (memory_id,),
        )

    async def _write_baseline_snapshot(self, tx: Transaction, *, memory_id: str, before: Row) -> None:
        """Start empty main history before an explicit supersession commit."""
        conn = self._conn(tx)
        if not await _fetch_val(
            conn, "SELECT 1 FROM memory_versions WHERE memory_id = ? AND branch = 'main' LIMIT 1", (memory_id,)
        ):
            await self._append_version_snapshot(conn, memory_id, "main", "create", None, before, 1, None)

    async def _write_version_snapshot(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        change_type: str,
        snapshot_by: str | None,
        before: Row | None = None,
    ) -> None:
        """Write one ``memory_versions`` row + advance the branch HEAD.

        SQLite analog of the Postgres ``mnemos_version_snapshot()``
        trigger (INSERT/UPDATE branches): each version row captures the
        post-write state (``NEW.*``), numbered one past the branch max,
        parented to the previous HEAD. A versioned change with a pre-write
        image starts empty history with that image.

        Per-write cost (NG2-MN-019, pinned by
        ``tests/test_ng2_mn_019_sqlite_versions.py``): a versioned-field
        update with existing history emits 7 statements (1 pre-write SELECT
        for the IS DISTINCT FROM gate + 1 UPDATE + 3 SELECTs + 1 version
        INSERT + 1 branch UPSERT). An empty main history adds a version
        INSERT and a branch UPSERT for the pre-write image, plus a group
        correction if the insert inherits a new group. A non-versioned
        update emits 1 statement. The create path emits 6 — the same 3 snapshot SELECTs,
        1 version INSERT and 1 branch UPSERT behind the caller's 1
        INSERT, with no gate SELECT because the trigger's INSERT branch
        snapshots unconditionally. Unlike Postgres, where the
        trigger fires server-side, this cost is visible to any recorder
        wrapping ``insert_memory``/``update_memory`` — seed helpers that
        assert exact emitted SQL should suppress via
        ``set_suppress_version_snapshot`` in a savepoint scope.
        """
        if await self._version_snapshot_suppressed(tx):
            return
        conn = self._conn(tx)
        live = await self._read_versioned_image(tx, memory_id)
        if live is None:
            return
        if before is not None and not any(
            _versioned_value_changed(before.get(column), live.get(column), column) for column in VERSIONED_COLUMNS
        ):
            return
        next_num = await _fetch_val(
            conn,
            "SELECT COALESCE(MAX(version_num), 0) + 1 FROM memory_versions WHERE memory_id = ? AND branch = ?",
            (memory_id, branch),
        )
        parent_id = await _fetch_val(conn, USABLE_HEAD_SQL, (branch, memory_id, branch))
        if before is not None and next_num == 1:
            parent_id = await self._append_version_snapshot(
                conn, memory_id, branch, "create", snapshot_by, before, 1, None,
            )
            if before.get("group_id") is None and live.get("group_id") is not None:
                # The insert trigger inherits the current group when the
                # pre-edit image has no group. Restore the original value.
                await _execute(conn, "UPDATE memory_versions SET group_id = NULL WHERE id = ?", (parent_id,))
            next_num = 2
        await self._append_version_snapshot(
            conn, memory_id, branch, change_type, snapshot_by, live, next_num, parent_id,
        )

    async def _append_version_snapshot(
        self,
        conn: Any,
        memory_id: str,
        branch: str,
        change_type: str,
        snapshot_by: str | None,
        live: Row,
        next_num: int,
        parent_id: str | None,
    ) -> str:
        version_id = new_version_id()
        # KNOWN LIMITATION (documented in KNOWN_LIMITATIONS.md): the
        # ``MAX(version_num)`` read above and the INSERT below are two
        # separate statements inside the caller's transaction, so two
        # concurrent writers can both observe the same MAX and attempt the
        # same ``version_num``; the conflict surfaces as a unique
        # constraint error on ``(memory_id, branch, version_num)`` rather
        # than a retry. The Postgres analog computes the number inside the
        # trigger under the row lock; SQLite serializes writers only at
        # commit granularity, so atomic derivation is not available here
        # without a branch-level lock.
        commit_hash = hashlib.sha256(f"{memory_id}|{next_num}|{live['content']}".encode("utf-8")).hexdigest()
        # Explicit snapshot_at (Postgres trigger sets NOW()): the SQLite
        # column has a CURRENT_TIMESTAMP default, but an explicit value
        # keeps the row self-describing and never NULL to readers.
        snapshot_at = _now_iso()
        await _execute(
            conn,
            """
            INSERT INTO memory_versions (
                id, memory_id, version_num, content,
                category, subcategory, metadata, verbatim_content,
                owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                snapshot_at, snapshot_by, change_type, commit_hash, parent_version_id, branch, group_id
            )
            VALUES (
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                version_id,
                memory_id,
                next_num,
                live["content"],
                live["category"],
                live["subcategory"],
                live["metadata"],
                live["verbatim_content"],
                live["owner_id"],
                live["namespace"],
                live["permission_mode"],
                live["source_model"],
                live["source_provider"],
                live["source_session"],
                live["source_agent"],
                snapshot_at,
                snapshot_by,
                change_type,
                commit_hash,
                parent_id,
                branch,
                live.get("group_id"),
            ),
        )
        await _execute(
            conn,
            "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(memory_id, name) DO UPDATE SET head_version_id = excluded.head_version_id, deleted_at = NULL",
            (memory_id, branch, version_id, snapshot_by),
        )
        return version_id

    async def replace_memory_tags(
        self,
        tx: Transaction,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        conn = self._conn(tx)
        params: list[Any] = [memory_id]
        where = ["id = ?", "deleted_at IS NULL"]
        if visibility is not None:
            clause = _render_sqlite_visibility(visibility, params)
            if clause:
                where.append(clause)
        # SqliteBackend.transactional() has already acquired BEGIN IMMEDIATE,
        # the backend-equivalent parent-row write lock.
        locked = await _fetch_one(
            conn,
            "SELECT id FROM memories WHERE " + " AND ".join(where),
            params,
        )
        if locked is None:
            return False
        await _execute(conn, "DELETE FROM memory_tags WHERE memory_id = ?", (memory_id,))
        if tags:
            await _call(
                conn.executemany,
                "INSERT INTO memory_tags (memory_id, tag) VALUES (?, ?)",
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
        params: list[Any] = []
        condition = _in_clause("memory_id", list(memory_ids), params)
        rows = await _fetch_all(
            self._conn(tx),
            f"SELECT memory_id, tag FROM memory_tags WHERE {condition} ORDER BY memory_id, tag",
            params,
        )
        result = {memory_id: [] for memory_id in memory_ids}
        for row in rows:
            result.setdefault(row["memory_id"], []).append(row["tag"])
        return result

    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            # `verbatim_content` matches the mysql/oracle/db2 projection.
            # `deleted_at IS NULL` matches all five other backends: without it
            # this was the only backend that would hand back a soft-deleted
            # row, so an importer comparing against it would "find" a
            # tombstoned memory and reject a legitimate insert.
            # `group_id` joins the projection on every engine (mysql/oracle/db2
            # already carried it): the PINAKES compiler assembles a source's
            # permission document from the real permission columns, and a
            # projection that omits group_id would leave that document
            # undeterminable on this engine.
            "SELECT id, content, content_hash, category, subcategory, metadata, quality_rating, "
            "verbatim_content, owner_id, "
            "namespace, permission_mode, group_id, source_model, source_provider, source_session, "
            "source_agent, created, updated, archived_at, "
            "(SELECT MAX(v.version_num) FROM memory_versions v "
            "WHERE v.memory_id = memories.id AND v.branch = 'main' AND v.deleted_at IS NULL) AS pinakes_version "
            "FROM memories "
            "WHERE id = ? AND deleted_at IS NULL",
            (memory_id,),
        )

    async def set_suppress_version_snapshot(self, tx: Transaction) -> None:
        # Tx-object scope (Postgres SET LOCAL semantics): dies with the
        # transaction, so suppression can never leak into later writes
        # on SQLite's shared connection. Savepoint-scoped too — see
        # SqliteTransaction.savepoint.
        _sqlite_tx(tx)._suppress_version_snapshot = True

    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        params: list[Any] = []
        condition = _in_clause("memory_id", list(memory_ids), params)
        return await _fetch_all(
            self._conn(tx),
            f"SELECT DISTINCT memory_id FROM memory_versions WHERE {condition}",
            params,
        )

    async def fetch_memory_head_checks(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        params: list[Any] = []
        condition = _in_clause("m.id", list(memory_ids), params)
        return await _fetch_all(
            self._conn(tx),
            "SELECT m.id, m.content AS memory_content, mv.content AS head_content "
            "FROM memories m "
            "LEFT JOIN memory_branches b ON b.memory_id = m.id AND b.name = 'main' "
            "AND b.deleted_at IS NULL "
            "LEFT JOIN memory_versions mv ON mv.id = b.head_version_id AND mv.memory_id = m.id "
            "AND mv.deleted_at IS NULL "
            f"WHERE {condition} AND m.deleted_at IS NULL",
            params,
        )

    async def fetch_memory_context(
        self,
        tx: Transaction,
        query: str,
        user: Any,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        conn = self._conn(tx)
        categories = ("solutions", "patterns", "decisions", "infrastructure")
        category_placeholders = _placeholders(categories)
        like_q = f"%{query}%"
        # One VisibilityFilter for every scope: ``for_caller`` routes a user
        # through ``for_read`` (pinning non-root to its namespace and
        # subtracting the secret vault for root too) and a userless caller
        # through ``for_system``. The vault subtraction previously lived in
        # the gateway's SQL and disappeared when the read moved behind the ABC.
        visibility = VisibilityFilter.for_caller(user)
        params: list[Any] = []
        # ``_render_sqlite_visibility`` returns "" or a complete boolean
        # expression, never a dangling ``AND``; only join it when present so
        # the WHERE clause is built from parts rather than string-concatenated.
        clauses: list[str] = ["m.deleted_at IS NULL", "m.archived_at IS NULL"]
        vis_clause = _render_sqlite_visibility(visibility, params, table_alias="m")
        if vis_clause:
            clauses.append(vis_clause)
        clauses.append(f"(lower(m.content) LIKE lower(?) OR m.category IN ({category_placeholders}))")
        params.extend([like_q, *categories, limit])
        rows = await _fetch_all(
            conn,
            "SELECT m.id, m.namespace, m.metadata, m.verbatim_content, m.content AS raw_content, "
            "NULL AS stored_compressed_content, "
            "v.compressed_content IS NOT NULL AS variant_used, COALESCE(v.compressed_content, m.content) AS content "
            "FROM memories m "
            "LEFT JOIN memory_compressed_variants v ON v.memory_id = m.id "
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY m.updated DESC LIMIT ?",
            params,
        )
        return [{"id": row["id"], "content": redact_recall_text(row), "namespace": row["namespace"]} for row in rows]

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        self._require_dim(embedding, "upsert_memory_embedding")
        embedding_json = json.dumps([float(value) for value in embedding])
        conn = self._conn(tx)
        # The mirror UPDATE is the existence guard: only when a memories
        # row actually matched do the side tables get synced, so an upsert
        # for an absent memory id cannot leave a dangling memory_embeddings
        # row (or vec0 entry) behind. Both writes run on the caller's single
        # transaction connection, so a rollback undoes them together.
        matched = await _execute_count(
            conn, "UPDATE memories SET embedding = ? WHERE id = ?", (embedding_json, memory_id)
        )
        if not matched:
            return
        await self._sync_embedding_side_tables(conn, memory_id, embedding_json, embedding)

    async def _sync_embedding_side_tables(
        self,
        conn: Any,
        memory_id: str,
        embedding_json: str | None,
        embedding: Sequence[float] | None,
    ) -> None:
        """Sync the ``memory_embeddings`` join row and the vec0 KNN index.

        ``embedding_json`` / ``embedding`` are ``None`` for a clear: the
        join row (NOT NULL column) and the vec0 entry are then dropped
        rather than rewritten. The join-row DELETE is HARD (an
        ``sqlite3.OperationalError`` propagates): the join table is the
        canonical vector source ``semantic_search`` reads, and a failed
        delete would leave a join row for a memory whose mirror embedding
        is now NULL — the row would then count as embedded for
        ``count_federated_rows_without_embedding_per_peer`` and be skipped
        by ``list_federated_missing_embeddings`` (both require
        ``me.embedding IS NULL`` on the join side), so it would never be
        re-embedded and the stale vector would keep being served. The
        vec0 DELETE below stays best-effort: a missing vec0 module only
        degrades the candidate path (the UDF scan still serves results)
        and flips ``_vec_index_complete`` so boot-time backfill recovers.

        Shared by the unconditional upsert, the revision-fenced set, and
        the unconditional clear so the vector side tables stay atomic
        with the ``memories.embedding`` mirror write (both run inside
        the caller's single write transaction). Callers invoke this only AFTER their mirror UPDATE
        matched a live memories row, so no side-table row can be created
        for an absent memory. On conflict, bump updated_at too — without
        it, an embedding refresh (federation re-pull, re-embed worker,
        manual backfill) leaves updated_at stale + the only signal that
        the row was touched is the embedding column itself, which is hard
        to diff. Surfaced 2026-05-24 during F-1 e2e verification.
        """
        if embedding is None or embedding_json is None:
            # Clear: the join column is NOT NULL, so drop the join row;
            # drop the vec0 KNN entry in the best-effort block below so
            # the candidate path stops returning the stale vector.
            #
            # The join-row DELETE is hard: a failed delete leaves a join
            # row for a memory whose mirror embedding is now NULL, and
            # that row is then treated as embedded by
            # ``count_federated_rows_without_embedding_per_peer`` and
            # skipped by ``list_federated_missing_embeddings`` (which
            # requires ``me.embedding IS NULL`` on the join side), so the
            # row would never be re-embedded and the stale vector would
            # keep being served — the opposite of the clear's promise.
            await _execute(
                conn,
                "DELETE FROM memory_embeddings WHERE memory_id = ?",
                (memory_id,),
            )
            try:
                await _execute(
                    conn,
                    "DELETE FROM memory_embedding_vec WHERE memory_id = ?",
                    (memory_id,),
                )
            except sqlite3.OperationalError as exc:
                self._vec_index_complete = False
                logger.debug(
                    "sqlite-vec clear skipped on embedding side-table sync memory_id=%s: %s",
                    memory_id,
                    exc,
                )
            return
        index_was_complete = bool(
            await _fetch_val(conn, "SELECT complete FROM memory_embedding_index_state WHERE id=1")
        )
        await _execute(
            conn,
            "INSERT INTO memory_embeddings(memory_id, embedding) VALUES (?, ?) "
            "ON CONFLICT(memory_id) DO UPDATE SET "
            "  embedding = excluded.embedding, "
            "  updated_at = strftime('%s', 'now')",
            (memory_id, embedding_json),
        )
        # Sync the vec0 KNN index so the candidate-path semantic_search
        # sees the row immediately on the next call. vec0 virtual tables
        # have no per-column unique constraint on auxiliary columns, so
        # the idempotent upsert dance is DELETE WHERE memory_id = ? +
        # INSERT. Wrapped in a best-effort try/except so a transient
        # sqlite-vec outage can't poison the canonical
        # memory_embeddings write — semantic_search will fall back to
        # the UDF scan until the next upsert or boot-time backfill
        # recovers parity. The OperationalError branch also covers the
        # "no vec0 module loaded" deployment so a bare sqlite-vec-less
        # build keeps the legacy fallback path active.
        try:
            await _execute(
                conn,
                "DELETE FROM memory_embedding_vec WHERE memory_id = ?",
                (memory_id,),
            )
            await _execute(
                conn,
                "INSERT INTO memory_embedding_vec(embedding, memory_id) VALUES (?, ?)",
                (embedding_json, memory_id),
            )
            if index_was_complete and _vec_cosine_safe(embedding):
                await _execute(conn, "UPDATE memory_embedding_index_state SET complete=1 WHERE id=1")
        except sqlite3.OperationalError as exc:
            self._vec_index_complete = False
            logger.debug(
                "sqlite-vec sync skipped on embedding write memory_id=%s: %s",
                memory_id,
                exc,
            )

    async def fetch_memory_content_revision(self, tx: Transaction, memory_id: str) -> str | None:
        """Read the committed content revision (stored ``content_hash``). See the ABC.

        Reads the persisted hash directly so the fence guards the exact
        committed value — no hashing is recomputed from content here.
        """
        conn = self._conn(tx)
        value = await _fetch_val(
            conn,
            "SELECT content_hash FROM memories WHERE id = ? AND deleted_at IS NULL",
            (memory_id,),
        )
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

        The fenced ``memories.embedding`` mirror UPDATE is the atomic
        guard: only when it matches the committed content revision do the
        join table and vec0 index get synced, all in this one write
        transaction. A non-matching revision leaves every side table
        untouched.
        """
        if not embedding:
            return False
        self._require_dim(embedding, "set_memory_embedding_if_revision")
        embedding_json = json.dumps([float(value) for value in embedding])
        conn = self._conn(tx)
        matched = await _execute_count(
            conn,
            "UPDATE memories SET embedding = ? WHERE id = ? AND content_hash = ? AND deleted_at IS NULL",
            (embedding_json, memory_id, expected_revision),
        )
        if not matched:
            return False
        await self._sync_embedding_side_tables(conn, memory_id, embedding_json, embedding)
        return True

    async def clear_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector clear (CROSS-T02). See the ABC contract.

        Fences the mirror NULL write on the committed content revision;
        only a matching row has its join row NULLed and its vec0 entry
        dropped, so an older failure cannot clear a newer revision's
        vector.
        """
        conn = self._conn(tx)
        # Two bind parameters (id, content_hash) for the two ``?`` markers;
        # ``deleted_at IS NULL`` is a literal predicate, not a placeholder.
        # The mirror UPDATE is the fenced source of truth and runs on the
        # caller's transaction connection, so a rollback undoes it together
        # with the side-table writes below.
        matched = await _execute_count(
            conn,
            "UPDATE memories SET embedding = NULL WHERE id = ? AND content_hash = ? AND deleted_at IS NULL",
            (memory_id, expected_revision),
        )
        if not matched:
            return False
        # Side-table cleanup on the same transaction connection — the same
        # shared clear path the unconditional :meth:`clear_memory_embedding`
        # uses, so both clears drop the join row and the vec0 entry
        # together (hard for the join row, best-effort for vec0).
        await self._sync_embedding_side_tables(conn, memory_id, None, None)
        return True

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13).

        NULLs the inline ``memories.embedding`` mirror, removes the
        ``memory_embeddings`` join row (the table semantic_search reads
        first), and drops the vec0 KNN entry so the candidate path stops
        returning the stale vector. The join column is NOT NULL, so the
        clear deletes the join row; the backfill detects the absence via
        ``LEFT JOIN memory_embeddings ... me.embedding IS NULL`` and
        re-embeds the row on its next pass.
        """
        conn = self._conn(tx)
        await _execute(conn, "UPDATE memories SET embedding = NULL WHERE id = ?", (memory_id,))
        # Route the side-table cleanup through the shared clear path so the
        # join-row and vec0 removal stay atomic with the mirror NULL write
        # on this same transaction connection — the fenced clear does the
        # same, so the two paths can never drift (NG-MN-13).
        await self._sync_embedding_side_tables(conn, memory_id, None, None)

    async def _sqlite_vec_candidate_ids(
        self,
        conn: Any,
        embedding_json: str,
        *,
        k: int,
    ) -> list[str]:
        """Return up to ``k`` memory_ids ordered by vec0 KNN distance.

        Module-level helper: the candidate-path semantic_search passes a
        parameterised embedding JSON tuple + ``k``. Empty list means
        vec0 isn't reachable on this connection (sqlite-vec missing or
        memory_embedding_vec at legacy schema) — callers fall back to
        the UDF scan in that case.
        """
        if not await _vec_candidate_path_enabled(conn):
            return []
        try:
            rows = await _fetch_all(
                conn,
                "SELECT memory_id FROM memory_embedding_vec WHERE embedding MATCH ? AND k = ? ORDER BY distance",
                (embedding_json, k),
            )
        except sqlite3.OperationalError as exc:
            # vec0 may report the table as present but fail the MATCH
            # (e.g. mismatched dim, sqlite-vec extension not loaded on
            # the current connection thread). Degrade silently to the
            # UDF scan — the candidate-path finding asks for this not
            # to leak, not for this to be a hard failure.
            logger.debug(
                "sqlite-vec candidate query failed; falling back to UDF scan: %s",
                exc,
            )
            return []
        out: list[str] = []
        for row in rows:
            mid = row.get("memory_id") if isinstance(row, dict) else row[0]
            if mid:
                out.append(str(mid))
        return out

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
        self._require_dim(embedding, "semantic_search")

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

            return (
                _coerce_date(row.get("last_recalled_at"))
                or _coerce_date(row.get("updated"))
                or _coerce_date(row.get("created"))
                or date.min
            )

        embedding_json = json.dumps([float(value) for value in embedding])
        conn = self._conn(tx)

        # Build the authoritative-row filter conditions shared by both
        # the candidate-path and the UDF-fallback paths. The vec0 KNN
        # result only delivers a candidate pool; visibility / ACL
        # filtering happens against the JOIN with ``memories`` so an
        # unauthorized row that scores well in vec0 cannot leak into
        # the final result. This is the correctness-critical split:
        # vec0 knows vectors, NOT row-level access control.
        filter_conditions: list[str] = ["me.embedding IS NOT NULL", "m.deleted_at IS NULL"]
        filter_params: list[Any] = []
        tag_params: list[Any] = []
        if not include_archived:
            filter_conditions.append("m.archived_at IS NULL")
        if exclude_superseded:
            filter_conditions.append("m.consolidated_into IS NULL")
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                filter_conditions.append(f"m.{col} = ?")
                filter_params.append(val)
        space_condition, space_params = await self._vector_space_condition(tx, embedding)
        if space_condition:
            filter_conditions.append(space_condition)
            filter_params.extend(space_params)
        if tags:
            tag_condition = _in_clause("mt.tag", list(tags), tag_params)
            filter_conditions.append(
                f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND {tag_condition})"
            )
        # Visibility rendering — render once so the candidate-path and
        # the UDF fallback share the exact same WHERE clause.
        vis_params: list[Any] = []
        vis_clause = _render_sqlite_visibility(visibility, vis_params, table_alias="m")
        if vis_clause:
            filter_conditions.append(vis_clause)

        select_cols = _sqlite_memory_cols("m")
        base_select = (
            f"SELECT {select_cols}, "
            "replace(datetime(m.last_recalled_at), ' ', 'T') AS last_recalled_at, "
            "mnemos_cosine_similarity(me.embedding, ?) AS similarity "
            "FROM memory_embeddings me "
            "JOIN memories m ON m.id = me.memory_id"
        )

        async def _fetch_authorized_rows(memory_ids: list[str]) -> list[Row]:
            """Run the authoritative-row fetch + cosine re-rank.

            Returns the ``memory_embeddings`` JSON + ``memories`` row
            plus ``similarity`` for each surviving row after the shared
            filter passes. Empty when ``memory_ids`` is empty.
            """
            if not memory_ids:
                return []
            # Use a slightly relaxed cap here (``limit * 2``) so the
            # final Python ``rows = rows[:limit]`` below can preserve
            # the natural cosine ordering without losing legitimate
            # hits to an over-tight candidate cap.
            bound = max(limit, min(limit * 4, 200)) if boost_recency else limit
            query_params: list[Any] = [embedding_json]
            id_placeholders: list[Any] = []
            id_condition = _in_clause("m.id", list(memory_ids), id_placeholders)
            where_sql = " AND ".join([id_condition, *filter_conditions])
            query_params.extend(id_placeholders)
            query_params.extend(filter_params)
            query_params.extend(tag_params)
            query_params.extend(vis_params)
            query_params.append(bound)
            sql = f"{base_select} WHERE {where_sql} ORDER BY similarity DESC, m.updated DESC LIMIT ?"
            try:
                return await _fetch_all(conn, sql, query_params)
            except sqlite3.OperationalError as exc:
                # Should never happen for non-dim reasons, but a
                # poisoned memory_embeddings row (NULL embedding /
                # wrong-dim / malformed JSON) would surface here. Drop
                # the candidate pool and fall back to the UDF scan
                # below — better to log + retry slowly than to 500.
                logger.debug(
                    "sqlite candidate-path fetch failed; falling back to UDF scan: %s",
                    exc,
                )
                return []

        # ---------- Candidate path (native exact cosine top-K) ----------
        #
        # Probe vec0 availability per call: a fresh transaction uses a
        # new sqlite connection, so a backend that does or does not
        # have the vec0 module loaded is decided on the spot. The probe
        # costs one cheap ``PRAGMA table_info`` call when sqlite-vec is
        # present and ``memory_embedding_vec`` exists, and a no-op
        # ``OperationalError`` when it doesn't — both fast. The actual
        # KNN query is what fails loud on dim errors / missing module,
        # at which point we drop to the UDF fallback below.
        rows: list[Row] = []
        used_candidate_path = False
        vec0_available = (
            getattr(self, "_vec_index_complete", False)
            and bool(await _fetch_val(conn, "SELECT complete FROM memory_embedding_index_state WHERE id=1"))
            and _vec_cosine_safe(embedding)
            and await _vec_candidate_path_enabled(conn)
        )

        if vec0_available:
            # Initial candidate window: 10x the requested ``limit`` with
            # an absolute floor so a small ``limit`` still sees enough
            # candidates for visibility filtering to have something to
            # select from. The hard cap protects against pathological
            # small ``limit`` on huge corpora — bounding the read
            # regardless of operator config keeps one slow query from
            # pinning a worker.
            multiplier = getattr(self, "_vec_candidate_multiplier", 10)
            floor = getattr(self, "_vec_candidate_floor", 100)
            cap = getattr(self, "_vec_candidate_cap", 2000)
            base_window = max(limit * multiplier, floor)
            candidate_k = min(base_window, cap)
            candidate_ids = await self._sqlite_vec_candidate_ids(conn, embedding_json, k=candidate_k)
            if candidate_ids:
                rows = await _fetch_authorized_rows(candidate_ids)
                used_candidate_path = True
                # If too few rows survived visibility / ACL filtering
                # (e.g. the candidate pool is dominated by rows in
                # other namespaces / owned by other users), retry once
                # with a larger window — visibility might be reachable
                # just outside the original k. Hard-bounded by the
                # _CAP so we don't unboundedly chase a full ``limit``
                # that visibility rules render impossible.
                target = min(limit, 50)
                if len(rows) < target and candidate_k < cap:
                    grown_k = min(candidate_k * 4, cap)
                    if grown_k > candidate_k:
                        grown_ids = await self._sqlite_vec_candidate_ids(conn, embedding_json, k=grown_k)
                        if grown_ids:
                            rows = await _fetch_authorized_rows(grown_ids)
                            candidate_k = grown_k

                # A global nearest-neighbour window may contain no rows
                # visible to this caller. Never interpret that as an empty
                # authorized corpus. Fall back to the authoritative filtered
                # scan whenever the bounded window cannot fill the request.
                target = max(limit, min(limit * 4, 200)) if boost_recency else limit
                if len(rows) < target:
                    used_candidate_path = False
                    rows = []

        # ---------- UDF fallback -----------------------------------------
        # Engaged when vec0 isn't available (sqlite-vec wheel missing /
        # legacy DB before the aux-column migration) OR the
        # candidate-path threw unexpectedly above. Semantically the
        # pre-fix behaviour: linear cosine scan over
        # ``memory_embeddings`` with the full filter set, ordered and
        # limited in SQL. Slow but correct.
        if not rows and not used_candidate_path:
            conditions = list(filter_conditions)
            params: list[Any] = [embedding_json]
            params.extend(filter_params)
            params.extend(tag_params)
            params.extend(vis_params)
            # Bounded approximation matching PostgresMemoryRepository: recency
            # reranks only within this native similarity candidate window.
            candidate_limit = max(limit, min(limit * 4, 200)) if boost_recency else limit
            params.append(candidate_limit)
            rows = await _fetch_all(
                conn,
                f"{base_select} WHERE {' AND '.join(conditions)} ORDER BY similarity DESC, m.updated DESC LIMIT ?",
                params,
            )

        if boost_recency and rows:
            today = datetime.now(timezone.utc).date()

            def _recency_score(row: Row) -> float:
                try:
                    similarity = float(row.get("similarity"))
                except (TypeError, ValueError):
                    return -math.inf
                if not math.isfinite(similarity):
                    return -math.inf
                recency_date = _recency_date(row)
                age_days = max(0, (today - recency_date).days)
                # Align with Postgres' exponential recency signal. This is
                # an ordering key only; the raw ``similarity`` column remains
                # untouched for route-level min_score/OOD gates.
                recency = math.exp(-age_days * 86400.0 / float(_RECENCY_E_FOLD_SECONDS))
                if row.get("superseded_by") or row.get("consolidated_into"):
                    recency = 0.0
                return similarity + recency_weight * recency

            rows.sort(
                key=lambda row: (
                    bool(row.get("superseded_by") or row.get("consolidated_into")),
                    -_recency_score(row),
                )
            )
            rows = rows[:limit]
        # Cap the final return to ``limit`` regardless of which path
        # produced the rows. The candidate-path query already bounded
        # to ``limit * 2`` for boost-recency headroom, but callers
        # asked for ``limit`` and any extra rows are leak risk.
        if not boost_recency:
            rows = rows[:limit]
        return rows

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
        conn = self._conn(tx)
        # FTS path: $1=query (MATCH), filter+visibility params in the
        # middle, $LAST=limit. Mirrors the legacy shape but with the
        # full _MEMORY_COLS row so the handler can pass results
        # straight to row_to_memory.
        # $1 is a sanitised MATCH expression (audit M7, parity with the
        # Postgres arm's plainto posture), never the raw user input.
        params: list[Any] = []
        plain_query = _fts5_plain_query(query)
        # M6 parity with postgres: soft-deleted rows are invisible to search.
        conditions: list[str] = ["m.deleted_at IS NULL"]
        if not include_archived:
            conditions.append("m.archived_at IS NULL")
        if exclude_superseded:
            conditions.append("m.consolidated_into IS NULL")
        for col, val in (
            ("category", category),
            ("subcategory", subcategory),
            ("source_provider", source_provider),
            ("source_model", source_model),
            ("source_agent", source_agent),
        ):
            if val is not None:
                conditions.append(f"m.{col} = ?")
                params.append(val)
        if tags:
            tag_condition = _in_clause("mt.tag", list(tags), params)
            conditions.append(f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND {tag_condition})")
        vis_clause = _render_sqlite_visibility(visibility, params, table_alias="m")
        if vis_clause:
            conditions.append(vis_clause)
        where_extra = f" AND {' AND '.join(conditions)}" if conditions else ""
        params.append(limit)
        select_cols = _sqlite_memory_cols("m")

        async def _like_search() -> list[Row]:
            like_params: list[Any] = [_like_contains_pattern(query)]
            like_conditions: list[str] = [
                "m.deleted_at IS NULL",
                "lower(m.content) LIKE lower(?) ESCAPE '\\'",
            ]
            if not include_archived:
                like_conditions.append("m.archived_at IS NULL")
            if exclude_superseded:
                like_conditions.append("m.consolidated_into IS NULL")
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    like_conditions.append(f"m.{col} = ?")
                    like_params.append(val)
            if tags:
                tag_condition = _in_clause("mt.tag", list(tags), like_params)
                like_conditions.append(
                    f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND {tag_condition})"
                )
            like_vis_clause = _render_sqlite_visibility(
                visibility,
                like_params,
                table_alias="m",
            )
            if like_vis_clause:
                like_conditions.append(like_vis_clause)
            like_params.append(limit)
            return await _fetch_all(
                conn,
                f"SELECT {select_cols} FROM memories m "
                f"WHERE {' AND '.join(like_conditions)} "
                "ORDER BY m.created DESC, m.id ASC LIMIT ?",
                like_params,
            )

        try:
            if plain_query is None:
                # Nothing indexable (empty/whitespace/punctuation-only
                # input). The FTS attempt would end in the same rescue
                # either way — take _like_search directly.
                return await _like_search()
            rows = await _fetch_all(
                conn,
                f"SELECT {select_cols}, bm25(memories_fts) AS rank "
                "FROM memories_fts "
                "JOIN memories m ON m.id = memories_fts.id "
                f"WHERE memories_fts MATCH ?{where_extra} "
                "ORDER BY rank ASC, m.updated DESC, m.id ASC LIMIT ?",
                [plain_query, *params],
            )
            if rows:
                return rows
            return await _like_search()
        except sqlite3.Error:
            # ILIKE-equivalent fallback when FTS5 isn't available or
            # the query is malformed for tsquery purposes. We also use
            # the same rescue when FTS returns no rows, which can happen
            # after legacy installs with a stale/missing FTS trigger.
            return await _like_search()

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
        conn = self._conn(tx)
        # M6 parity with postgres: soft-deleted rows are invisible to list.
        where_parts: list[str] = ["deleted_at IS NULL"]
        if not include_archived:
            where_parts.append("archived_at IS NULL")
        if exclude_superseded:
            where_parts.append("consolidated_into IS NULL")
        params: list[Any] = []
        for meta_key, meta_value in normalize_metadata_eq(metadata_eq).items():
            # FB103: exact match on one top-level metadata field. The path is
            # a literal so the json_extract expression index the migration
            # creates can serve it; metadata_json_path validates the key, and
            # the value stays bound. NULL / absent / non-string metadata
            # yields NULL from json_extract, which never compares equal.
            where_parts.append(f"json_extract(metadata, '{metadata_json_path(meta_key)}') = ?")
            params.append(meta_value)
        if category is not None:
            where_parts.append("category = ?")
            params.append(category)
        if subcategory is not None:
            where_parts.append("subcategory = ?")
            params.append(subcategory)
        if tags:
            tag_condition = _in_clause("mt.tag", list(tags), params)
            where_parts.append(
                f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = memories.id AND {tag_condition})"
            )
        vis_clause = _render_sqlite_visibility(visibility, params)
        if vis_clause:
            where_parts.append(vis_clause)
        where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
        select_sql = (
            f"SELECT {_sqlite_memory_cols()} FROM memories{where_sql} ORDER BY created DESC, id ASC LIMIT ? OFFSET ?"
        )
        # COUNT(*) first (without limit/offset params), then paged
        # SELECT with the same predicate params plus limit/offset.
        count_sql = f"SELECT COUNT(*) FROM memories{where_sql}"
        total = await _fetch_val(conn, count_sql, params)
        rows = await _fetch_all(conn, select_sql, [*params, limit, offset])
        return rows, int(total or 0)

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
        conn = self._conn(tx)
        deleted_clause = "" if include_deleted else " AND deleted_at IS NULL"
        archived_clause = "" if include_archived else " AND archived_at IS NULL"
        # M6 parity with postgres: a soft-deleted row is invisible to get.
        if (
            visibility.scope == VisibilityScope.ROOT_BYPASS
            and visibility.namespace is None
            and not visibility.exclude_namespaces
        ):
            return await _fetch_one(
                conn,
                f"SELECT {_sqlite_memory_cols()} FROM memories WHERE id = ?{deleted_clause}{archived_clause}",
                (memory_id,),
            )
        params: list[Any] = [memory_id]
        vis_clause = _render_sqlite_visibility(visibility, params)
        sql = f"SELECT {_sqlite_memory_cols()} FROM memories WHERE id = ?{deleted_clause}{archived_clause} AND {vis_clause}"
        return await _fetch_one(conn, sql, params)

    async def get_memory_by_audit_key(
        self,
        tx: Transaction,
        audit_key: bytes,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
    ) -> Row | None:
        """Bounded audit-key lookup.

        SQLite's core build has no SHA-256 function, so the first
        ``AUDIT_KEY_WIDTH`` bytes of ``sha256(id)`` are stored on the row as
        ``audit_key`` (see ``0083_memory_audit_key.sql``): the predicate is
        that column compared with the bound key, on an index, and the same
        visibility predicate ``get_memory`` applies narrows the candidate set
        in the same statement. Each candidate id is re-hashed in Python, and
        only a confirmed match is read back through ``get_memory``.
        """
        key = audit_key_bytes(audit_key)
        if not key:
            return None
        conn = self._conn(tx)
        params: list[Any] = [key.hex()]
        vis_clause = _render_sqlite_visibility(visibility, params)
        sql = "SELECT id FROM memories WHERE deleted_at IS NULL AND audit_key = ?"
        if not include_archived:
            sql += " AND archived_at IS NULL"
        if vis_clause:
            sql += f" AND {vis_clause}"
        for row in await _fetch_all(conn, sql, params):
            memory_id = row["id"] if isinstance(row, dict) else row[0]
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
        if (timestamp := fields.get("consolidated_at")) is not None:
            fields = {**fields, "consolidated_at": timestamp.isoformat()}
        if not fields:
            return None
        conn = self._conn(tx)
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
        # Pre-write image of the eight trigger-versioned columns, read
        # inside the same transaction BEFORE the UPDATE (the trigger's
        # OLD row). Needed for the IS DISTINCT FROM gate below; fetched
        # only when a versioned column is touched so non-versioned
        # writes stay single-statement.
        touched = [c for c in VERSIONED_COLUMNS if c in keys]
        pre = await self._read_versioned_image(tx, memory_id) if touched else None
        set_clauses = [f"{col} = ?" for col in keys if col != "updated"]
        values: list[Any] = [fields[k] for k in keys if k != "updated"]
        if "content" in fields:
            set_clauses.append("content_hash = ?")
            values.append(_content_hash_for_sqlite(fields["content"]))
        if "updated" in keys and fields.get("updated") is not None:
            set_clauses.append("updated = ?")
            values.append(fields["updated"])
        else:
            set_clauses.append("updated = CURRENT_TIMESTAMP")
        set_sql = ", ".join(set_clauses)
        # WHERE id=? + visibility predicate. Authorization folded into
        # the same UPDATE/RETURNING — same TOCTOU-safe shape as the
        # Postgres impl.
        params: list[Any] = [*values, memory_id]
        vis_clause = _render_sqlite_visibility(visibility, params)
        where = "id = ? AND deleted_at IS NULL" + (f" AND {vis_clause}" if vis_clause else "")
        sql = f"UPDATE memories SET {set_sql} WHERE {where} RETURNING {_sqlite_memory_cols()}"
        row = await _fetch_one(conn, sql, params)
        # SQLite analog of the trigger's UPDATE branch: snapshot only
        # when a versioned field's VALUE actually changes (content,
        # category, subcategory, metadata, verbatim_content,
        # permission_mode, namespace, owner_id) — the Postgres trigger
        # guards every column with ``OLD.x IS DISTINCT FROM NEW.x``
        # (migrations_v3_2_2_version_snapshot_new_values.sql:59-66), so
        # gating on field PRESENCE diverges: a PATCH that resends
        # unchanged content would mint a spurious version row on SQLite
        # while Postgres writes nothing. Compare the RETURNING image
        # against the pre-write row fetched inside the same transaction
        # (same atomicity as the trigger's row lock). group_id is
        # deliberately NOT in the set: the Postgres trigger's UPDATE
        # branch does not list it either, so matching the trigger keeps
        # the backends in parity. Recall bumps, re-embeds and tag edits
        # leave history alone, exactly like the Postgres trigger.
        # KEY-NAME CONTRACT: the Postgres trigger fires on a write to the
        # COLUMNS named above, regardless of the client field alias, but
        # this SQLite gate can only see the column via the exact alias
        # used in ``fields``. Callers must therefore address metadata
        # through ``fields["metadata"]`` (never via an alias such as
        # ``metadata_json``); an aliased write would bypass the gate and
        # skip history that the Postgres trigger records. The repository
        # surface exposes only ``metadata``, so direct callers match;
        # this contract is pinned by
        # ``tests/test_ng2_mn_019_sqlite_versions.py``.
        if (
            row is not None
            and touched
            and "consolidated_at" not in fields
            and not await self._version_snapshot_suppressed(tx)
        ):
            # The UPDATE was RETURNING-matched (visibility passed), so
            # the row still exists; if it vanished under us (pre is
            # None), fail toward writing history rather than dropping it.
            if pre is None or any(_versioned_value_changed(pre.get(c), row.get(c), c) for c in touched):
                await self._write_version_snapshot(
                    tx,
                    memory_id=memory_id,
                    branch="main",
                    change_type="update",
                    snapshot_by=None,
                    before=pre,
                )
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
        conditions = [
            "owner_id = ?",
            "deleted_at IS NULL",
            "archived_at IS NULL",
            "consolidated_into IS NULL",
            "content_hash = ?",
        ]
        params: list[Any] = [owner_id, content_hash]
        if not cross_namespace:
            conditions.insert(1, "namespace = ?")
            params.insert(1, namespace)
        return await _fetch_one(
            self._conn(tx),
            "SELECT id, last_recalled_at FROM memories "
            f"WHERE {' AND '.join(conditions)} "
            "ORDER BY created ASC, id ASC LIMIT 1",
            params,
        )

    async def bump_recall_and_get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        conn = self._conn(tx)
        params: list[Any] = [memory_id]
        vis_clause = _render_sqlite_visibility(visibility, params)
        if vis_clause:
            sql = (
                "UPDATE memories "
                "SET recall_count = recall_count + 1, last_recalled_at = CURRENT_TIMESTAMP "
                f"WHERE id = ? AND deleted_at IS NULL AND archived_at IS NULL AND {vis_clause} "
                f"RETURNING {_sqlite_memory_cols()}"
            )
        else:
            sql = (
                "UPDATE memories "
                "SET recall_count = recall_count + 1, last_recalled_at = CURRENT_TIMESTAMP "
                "WHERE id = ? AND deleted_at IS NULL AND archived_at IS NULL "
                f"RETURNING {_sqlite_memory_cols()}"
            )
        return await _fetch_one(conn, sql, params)

    async def bump_recall_counts(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> int:
        ids = [str(memory_id) for memory_id in memory_ids]
        if not ids:
            return 0
        placeholders = ", ".join(["?"] * len(ids))
        return await _execute_count(
            self._conn(tx),
            "UPDATE memories "
            "SET recall_count = COALESCE(recall_count, 0) + 1, "
            "last_recalled_at = CURRENT_TIMESTAMP "
            f"WHERE id IN ({placeholders}) "
            "AND deleted_at IS NULL "
            "AND archived_at IS NULL",
            tuple(ids),
        )

    async def backfill_missing_content_hashes(
        self,
        tx: Transaction,
        *,
        batch_size: int = 500,
        apply: bool = False,
    ) -> int:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        conn = self._conn(tx)
        if not apply:
            return int(await _fetch_val(conn, "SELECT COUNT(*) FROM memories WHERE content_hash IS NULL") or 0)
        return await _execute_count(
            conn,
            """
            UPDATE memories
               SET content_hash = mnemos_content_sha256(content),
                   updated = CURRENT_TIMESTAMP
             WHERE id IN (
                SELECT id
                  FROM memories
                 WHERE content_hash IS NULL
                 ORDER BY created ASC, id ASC
                 LIMIT ?
             )
               AND content_hash IS NULL
            """,
            [int(batch_size)],
        )

    async def find_duplicate_content_groups(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
    ) -> list[Row]:
        params: list[Any] = []
        namespace_clause = ""
        if namespace is not None:
            namespace_clause = "AND namespace = ?"
            params.append(namespace)
        fence = _eligibility.local_sweep_predicate("")
        fence_clause = f"AND {fence}" if fence else ""
        rows = await _fetch_all(
            self._conn(tx),
            """
            SELECT
                owner_id,
                namespace,
                content_hash,
                COUNT(*) AS duplicate_count,
                GROUP_CONCAT(id, char(31)) AS memory_ids,
                substr(GROUP_CONCAT(id, char(31)), 1, instr(GROUP_CONCAT(id, char(31)) || char(31), char(31)) - 1)
                    AS keep_id,
                substr(GROUP_CONCAT(id, char(31)), 1, instr(GROUP_CONCAT(id, char(31)) || char(31), char(31)) - 1)
                    AS canonical_id
            FROM (
                SELECT id, owner_id, namespace, content_hash, created, quality_rating,
                       replace(replace(COALESCE(content, ''), char(13) || char(10), char(10)), char(13), char(10))
                           AS normalized_content
                FROM memories
                WHERE deleted_at IS NULL
                  AND archived_at IS NULL
                  AND consolidated_into IS NULL
                  AND content_hash IS NOT NULL
                  {namespace_clause}
                  {fence_clause}
                ORDER BY owner_id ASC, namespace ASC, content_hash ASC,
                         created DESC, quality_rating DESC, id DESC
            )
            GROUP BY owner_id, namespace, content_hash, normalized_content
            HAVING COUNT(*) > 1
            ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC
            """.format(namespace_clause=namespace_clause, fence_clause=fence_clause),
            params,
        )
        normalized: list[dict[str, Any]] = []
        for row in rows:
            values = dict(row)
            raw_ids = values.get("memory_ids") or ""
            values["memory_ids"] = [part for part in str(raw_ids).split("\x1f") if part]
            values["duplicate_count"] = int(values.get("duplicate_count") or 0)
            normalized.append(values)
        return normalized

    async def consolidate_duplicate_memories(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        if not duplicate_ids:
            return 0
        params: list[Any] = [canonical_id, *duplicate_ids, canonical_id, canonical_id]
        placeholders = _placeholders(duplicate_ids)
        # F-3: a replica is never a consolidation target, and never redirected
        # into a local canonical row -- its lifecycle belongs to its source.
        fence = _eligibility.local_sweep_predicate("")
        fence_clause = f"AND {fence}" if fence else ""
        return await _execute_count(
            self._conn(tx),
            f"""
            UPDATE memories
            SET consolidated_into = ?,
                consolidated_at = CURRENT_TIMESTAMP,
                deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP),
                updated = CURRENT_TIMESTAMP
            WHERE id IN ({placeholders})
              AND id <> ?
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
              {fence_clause}
              AND EXISTS (
                  SELECT 1 FROM memories
                  WHERE id = ?
                    AND deleted_at IS NULL
                    AND archived_at IS NULL
                    AND consolidated_into IS NULL
                    {fence_clause}
              )
            """,
            params,
        )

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
        conn = self._conn(tx)
        params: list[Any] = [memory_id]
        vis_clause = _render_sqlite_visibility(visibility, params)
        if vis_clause:
            sql = (
                "UPDATE memories SET deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP), updated = CURRENT_TIMESTAMP "
                f"WHERE id = ? AND deleted_at IS NULL AND {vis_clause} "
                "RETURNING owner_id, namespace, id, content, category, subcategory"
            )
        else:
            sql = (
                "UPDATE memories SET deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP), updated = CURRENT_TIMESTAMP "
                "WHERE id = ? AND deleted_at IS NULL RETURNING owner_id, namespace, id, content, category, subcategory"
            )
        return await _fetch_one(conn, sql, params)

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
        conn = self._conn(tx)
        params: list[Any] = [memory_id]
        vis_clause = _render_sqlite_visibility(visibility, params)
        target_where = "id = ? AND deleted_at IS NULL"
        if vis_clause:
            target_where = f"{target_where} AND {vis_clause}"
        if await _fetch_one(conn, f"SELECT id FROM memories WHERE {target_where}", params) is None:
            return None
        source = await prepare_direct_removal(tx, memory_id, removes_row=True, source=source)
        # Graph rows attached to the memory go with it. The foreign key would
        # otherwise null their memory_id, leaving them indistinguishable from
        # rows that were created standalone.
        await _execute(
            conn,
            f"DELETE FROM kg_triples WHERE memory_id IN (SELECT id FROM memories WHERE {target_where})",
            params,
        )
        sql = (
            f"DELETE FROM memories WHERE {target_where} "
            "RETURNING owner_id, namespace, id, content, category, subcategory, "
            "metadata, verbatim_content, NULL AS compressed_content"
        )
        was_complete = await _native_index_complete(conn)
        row = await _fetch_one(conn, sql, params)
        if row is not None:
            await _drop_native_vectors(conn, [memory_id], was_complete=was_complete)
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

    async def gather_stats(self, tx: Transaction) -> MemoryStatsRow:
        # Every count is limited to live rows: a soft-deleted memory is not part
        # of the corpus, and every other backend already filters it here.
        conn = self._conn(tx)
        total = await _fetch_val(conn, "SELECT COUNT(*) FROM memories WHERE deleted_at IS NULL")
        native = await _fetch_val(
            conn,
            "SELECT COUNT(*) FROM memories WHERE deleted_at IS NULL AND federation_source IS NULL",
        )
        federated = await _fetch_val(
            conn,
            "SELECT COUNT(*) FROM memories WHERE deleted_at IS NULL AND federation_source IS NOT NULL",
        )
        peer_rows = await _fetch_all(
            conn,
            "SELECT federation_source, COUNT(*) AS cnt FROM memories "
            "WHERE deleted_at IS NULL AND federation_source IS NOT NULL "
            "GROUP BY federation_source ORDER BY cnt DESC",
        )
        cat_rows = await _fetch_all(
            conn,
            "SELECT category, COUNT(*) AS cnt FROM memories WHERE deleted_at IS NULL GROUP BY category",
        )
        sub_rows = await _fetch_all(
            conn,
            "SELECT category, subcategory, COUNT(*) AS cnt FROM memories "
            "WHERE deleted_at IS NULL AND subcategory IS NOT NULL "
            "GROUP BY category, subcategory ORDER BY cnt DESC",
        )
        avg_quality = await _fetch_val(
            conn,
            "SELECT AVG(quality_rating) FROM memories WHERE deleted_at IS NULL AND quality_rating IS NOT NULL",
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


class SqliteKGRepository(_SqliteRepository, KGRepository):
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
        conditions: list[str] = []
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> ?)")
            params.append(VAULT_NAMESPACE)
        if memory_ids:
            memory_condition = _in_clause("memory_id", list(memory_ids), params)
            if include_unattached:
                conditions.append(f"(memory_id IS NULL OR {memory_condition})")
            else:
                conditions.append(memory_condition)
        elif include_unattached:
            conditions.append("memory_id IS NULL")
        else:
            return []
        conditions.append("deleted_at IS NULL")
        conditions.append("(memory_id IS NULL OR memory_id IN (SELECT id FROM memories WHERE deleted_at IS NULL))")
        if effective_owner:
            conditions.append("owner_id = ?")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = ?")
            params.append(effective_ns)
        params.append(hard_limit + 1)
        return await _fetch_all(
            self._conn(tx),
            "SELECT id, subject, predicate, object, subject_type, object_type, "
            "valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
            f"FROM kg_triples WHERE {' AND '.join(conditions)} LIMIT ?",
            params,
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
        affected = await _execute_count(
            self._conn(tx),
            """
            INSERT OR IGNORE INTO kg_triples (
                id, subject, predicate, object,
                subject_type, object_type,
                valid_from, valid_until,
                memory_id, confidence, created,
                owner_id, namespace
            )
            VALUES (
                ?, ?, ?, ?,
                ?, ?,
                COALESCE(?, CURRENT_TIMESTAMP), ?,
                ?, COALESCE(?, 1.0),
                COALESCE(?, CURRENT_TIMESTAMP),
                ?, COALESCE(?, 'default')
            )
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
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_kg_triple_by_id(self, tx: Transaction, triple_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT subject, predicate, object, subject_type, object_type, memory_id, "
            "confidence, owner_id, namespace, valid_from, valid_until, created "
            "FROM kg_triples WHERE id = ?",
            (triple_id,),
        )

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
        conditions = ["(lower(subject) LIKE lower(?) OR lower(predicate) LIKE lower(?) OR lower(object) LIKE lower(?))"]
        if owner_id is not None:
            conditions.append("owner_id = ?")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = ?")
            params.append(namespace)
        params.append(limit)
        return await _fetch_all(
            self._conn(tx),
            f"SELECT * FROM kg_triples WHERE {' AND '.join(conditions)} ORDER BY valid_from ASC, created ASC, id ASC LIMIT ?",
            params,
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
        conditions: list[str] = []
        params: list[Any] = []
        if subject is not None:
            conditions.append("subject = ?")
            params.append(subject)
        if obj is not None:
            conditions.append("object = ?")
            params.append(obj)
        if predicates:
            conditions.append(_in_clause("predicate", list(predicates), params))
        if namespace is not None:
            conditions.append("namespace = ?")
            params.append(namespace)
        if owner_id is not None:
            conditions.append("owner_id = ?")
            params.append(owner_id)
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        conn = self._conn(tx)
        # SQLite's kg_triples carries no ``deleted_at`` column (the
        # deletion-requests soft-delete migration targets the server
        # engines only), so the live-row predicate the other backends
        # apply is simply absent here.
        total = await _fetch_val(
            conn,
            f"SELECT COUNT(*) FROM kg_triples {where}",
            params,
        )
        page_params = list(params)
        page_params.extend([limit, offset])
        rows = await _fetch_all(
            conn,
            f"SELECT id, subject, predicate, object, subject_type, object_type, "
            f"valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
            f"FROM kg_triples {where} ORDER BY valid_from ASC, created ASC, id ASC LIMIT ? OFFSET ?",
            page_params,
        )
        return rows, int(total or 0)


async def _fetch_sidecar(
    conn: Any,
    *,
    table: str,
    columns: str,
    memory_id_column: str,
    memory_ids: Sequence[str],
    effective_owner: str | None,
    effective_ns: str | None,
    bound_to_memories: bool,
    hard_limit: int,
    order_by: str | None = None,
    include_secrets: bool = False,
) -> list[Row]:
    conditions: list[str] = []
    params: list[Any] = []
    # Vault exclusion applies only to tables carrying their own namespace
    # column; memory_compressed_variants has none and is owner-scoped.
    if not include_secrets and table in {"kg_triples", "memory_versions"}:
        conditions.append("(namespace IS NULL OR namespace <> ?)")
        params.append(VAULT_NAMESPACE)
    if bound_to_memories:
        if not memory_ids:
            return []
        conditions.append(_in_clause(memory_id_column, list(memory_ids), params))
        conditions.append(f"{memory_id_column} IN (SELECT id FROM memories WHERE deleted_at IS NULL)")
    # Rows that carry their own tombstone are excluded whatever the parent's
    # state; memory_compressed_variants has no such column.
    if table in {"kg_triples", "memory_versions"}:
        conditions.append("deleted_at IS NULL")
    if effective_owner:
        conditions.append("owner_id = ?")
        params.append(effective_owner)
    if effective_ns:
        conditions.append("namespace = ?")
        params.append(effective_ns)
    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    order = f"ORDER BY {order_by}" if order_by else ""
    params.append(hard_limit + 1)
    return await _fetch_all(conn, f"SELECT {columns} FROM {table} {where} {order} LIMIT ?", params)


class SqliteVersionRepository(_SqliteRepository, VersionRepository):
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
        return await _fetch_sidecar(
            self._conn(tx),
            include_secrets=include_secrets,
            table="memory_versions",
            columns=(
                "id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, source_provider, "
                "source_session, source_agent, snapshot_at, snapshot_by, "
                "change_type, commit_hash, parent_version_id, branch, merge_parents, group_id"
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
        if not version_ids:
            return []
        params: list[Any] = []
        condition = _in_clause("id", list(version_ids), params)
        return await _fetch_all(
            self._conn(tx),
            f"SELECT id, memory_id, owner_id, namespace FROM memory_versions WHERE {condition}",
            params,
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
        affected = await _execute_count(
            self._conn(tx),
            """
            INSERT OR IGNORE INTO memory_versions (
                id, memory_id, version_num, content,
                category, subcategory, metadata, verbatim_content,
                owner_id, namespace, permission_mode,
                source_model, source_provider, source_session, source_agent,
                snapshot_at, snapshot_by, change_type,
                commit_hash, parent_version_id, branch, merge_parents, group_id
            )
            VALUES (
                ?, ?, ?, ?,
                ?, ?, ?, ?,
                ?, ?, COALESCE(?, 600),
                ?, ?, ?, ?,
                COALESCE(?, CURRENT_TIMESTAMP), ?, COALESCE(?, 'create'),
                ?, ?, COALESCE(?, 'main'), ?, ?
            )
            """,
            (
                version_id,
                memory_id,
                version_num,
                content,
                category,
                subcategory,
                metadata_json,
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
                _json_text(merge_parents, default=[]),
                group_id,
            ),
        )
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_memory_version_by_id(self, tx: Transaction, version_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT memory_id, owner_id, namespace, version_num, content, commit_hash, "
            "parent_version_id, branch, merge_parents, category, subcategory, metadata, "
            "verbatim_content, permission_mode, source_model, source_provider, source_session, "
            "source_agent, snapshot_at, snapshot_by, change_type "
            "FROM memory_versions WHERE id = ?",
            (version_id,),
        )

    async def _version_read_clause(
        self,
        visibility: VisibilityFilter,
    ) -> tuple[str, list[Any], UserContext | bool | None]:
        """Render the per-snapshot envelope for one history read.

        Returns ``(clause, params, principal)``. ``clause`` is always a
        string — ``""`` when no predicate applies — so callers never
        interpolate the literal ``None`` into SQL.

        * ``principal is None`` — no SQL may run: a ``READABLE`` filter
          with ``namespace is None`` has no tenant to scope the read to,
          so the caller must fail closed (``[]`` / ``None``).
        * ``principal is False`` — root: the query runs, but the
          in-Python vault backstop is skipped (root reads every snapshot
          the SQL envelope still permits).
        * ``principal`` a ``UserContext`` — the vault backstop
          (:func:`_snapshot_vault_hidden`) runs over the returned rows.

        * ``ROOT_BYPASS`` — skips the tenancy predicate, but an explicit
          ``namespace`` pin and the ``exclude_namespaces`` subtraction
          still apply. Version history never unlocks a vault snapshot
          through the root bypass: the explicit credential fetch is
          ``GET /v1/memories/{id}``, not the history routes, so a
          vault-namespace snapshot stays out of the root history read
          unless the caller pins the vault namespace. ``principal`` is
          ``False`` (never run the in-Python vault backstop for root).
        * ``READABLE`` with a namespace — ``clause`` is the per-snapshot
          tenancy predicate (``_version_visibility_clause``) plus the
          ``exclude_namespaces`` subtraction; ``principal`` is the
          ``UserContext`` the vault backstop (:func:`_snapshot_vault_hidden`)
          evaluates.
        * ``READABLE`` with ``namespace is None`` — ``("", [], None)``:
          the caller must fail closed. This is a distinct signal from the
          empty clause a root read can produce, so the fail-closed branch
          is keyed on ``principal is None``, never on the clause text.
        """
        excl_clause, excl_params = _version_exclude_namespaces_clause(visibility)
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            parts: list[str] = []
            params: list[Any] = []
            if visibility.namespace is not None:
                parts.append("namespace = ?")
                params.append(visibility.namespace)
            if excl_clause:
                parts.append(excl_clause)
                params.extend(excl_params)
            return " AND ".join(parts), params, False
        if visibility.namespace is None:
            return "", [], None
        parts = []
        params = []
        user = UserContext(
            user_id=visibility.user_id or "",
            group_ids=list(visibility.group_ids),
            role="user",
            namespace=visibility.namespace,
            authenticated=True,
        )
        # The clause builder appends its own binds — including the namespace
        # pin — in placeholder order; the call site adds nothing after it.
        parts.append(_version_visibility_clause(user, params))
        if excl_clause:
            parts.append(excl_clause)
            params.extend(excl_params)
        return " AND ".join(parts), params, user

    async def list_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """List version summaries for ``memory_id`` on ``branch`` (oldest first).

        Mirrors the Postgres route query: per-snapshot tenancy on the row
        itself — a memory that was private at v1 and public at v2 must not
        expose v1 to readers authorized only after the permission flip.

        The read envelope is the one the MySQL / Oracle / Db2 repositories
        already implement: root bypass reads every snapshot (minus
        ``exclude_namespaces``), a namespace-None non-root caller fails
        closed, and vault-namespace snapshots never reach a non-root caller.
        """
        clause, params, principal = await self._version_read_clause(visibility)
        if principal is None:
            # namespace-None non-root caller: fail closed before any SQL.
            return []
        conn = self._conn(tx)
        cols = "version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content"
        where = "memory_id = ? AND branch = ? AND deleted_at IS NULL"
        if clause:
            where = f"{where} AND ({clause})"
        rows = await _fetch_all(
            conn,
            f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
            [memory_id, branch, *params],
        )
        if principal is not False:
            rows = [r for r in rows if not _snapshot_vault_hidden(r, principal)]
        return rows

    async def get_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """Fetch one version snapshot with per-snapshot tenancy applied.

        Same read envelope as :meth:`list_memory_versions`: root bypass,
        namespace-None fail-closed, then the per-snapshot predicate and the
        ``exclude_namespaces`` subtraction (a vault snapshot is ``None`` for
        a non-root caller, never a row).
        """
        clause, params, principal = await self._version_read_clause(visibility)
        if principal is None:
            return None
        conn = self._conn(tx)
        cols = (
            "id, memory_id, version_num, content, category, subcategory, metadata, "
            "verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "snapshot_at, snapshot_by, change_type, commit_hash"
        )
        where = "memory_id = ? AND version_num = ? AND branch = ? AND deleted_at IS NULL"
        if clause:
            where = f"{where} AND ({clause})"
        row = await _fetch_one(
            conn,
            f"SELECT {cols} FROM memory_versions WHERE {where}",
            [memory_id, version_num, branch, *params],
        )
        if row is not None and principal is not False and _snapshot_vault_hidden(row, principal):
            return None
        return row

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
        non-Postgres backends): same per-snapshot tenancy as
        :meth:`list_memory_versions` — root bypass, namespace-None
        fail-closed, then the visibility clause plus the namespace pin and
        the ``exclude_namespaces`` subtraction. Snapshots the caller cannot
        read are omitted, so the diff route 404s instead of diffing text the
        caller must never see.
        """
        nums = list(version_nums)
        if not nums:
            return []
        clause, params, principal = await self._version_read_clause(visibility)
        if principal is None:
            return []
        conn = self._conn(tx)
        cols = "version_num, content, metadata, namespace, verbatim_content"
        # ``_placeholders`` emits only ``?`` tokens (one per element, no
        # values), so ``ph`` carries no user data into the SQL text; every
        # value below travels through the positional bind list. The clause
        # is likewise static SQL from ``_version_visibility_clause`` (its
        # values are binds). Parameter order matches placeholder order
        # exactly: base (memory_id, branch, nums...), then the clause binds.
        ph = _placeholders(nums)
        where = f"memory_id = ? AND branch = ? AND version_num IN ({ph}) AND deleted_at IS NULL"
        if clause:
            where = f"{where} AND ({clause})"
        rows = await _fetch_all(
            conn,
            f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
            [memory_id, branch, *nums, *params],
        )
        if principal is not False:
            rows = [r for r in rows if not _snapshot_vault_hidden(r, principal)]
        return rows


class SqliteBranchRepository(BranchPortabilityMixin, _SqliteRepository, BranchRepository):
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
        conn = self._conn(tx)
        if _is_root(user):
            live = await _fetch_one(conn, "SELECT 1 FROM memories WHERE id = ? AND deleted_at IS NULL", (memory_id,))
        else:
            live = await _fetch_one(
                conn,
                "SELECT 1 FROM memories WHERE id = ? AND deleted_at IS NULL AND owner_id = ? AND namespace = ? "
                f"AND {ordinary_history_sql('sqlite')}",
                (memory_id, user.user_id, user.namespace),
            )
        if not live:
            return {"success": False, "error": f"Memory {memory_id} not found"}

        if from_commit:
            start = await self._fetch_branch_start_by_commit(conn, memory_id, from_commit, user)
            if not start:
                return {"success": False, "error": "Commit not found"}
        else:
            start = await self._fetch_main_branch_start(conn, memory_id, user)
            if not start:
                return {"success": False, "error": "main branch not found"}

        inserted = await _execute_count(
            conn,
            "INSERT OR IGNORE INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?)",
            (memory_id, name, start["id"], user.user_id),
        )
        existing = await self._fetch_existing_branch(conn, memory_id, name, user)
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

    async def _fetch_branch_start_by_commit(
        self,
        conn: Any,
        memory_id: str,
        from_commit: str,
        user: UserContext,
    ) -> Row | None:
        params: list[Any] = [memory_id, from_commit]
        scope = _version_user_clause(user, params)
        return await _fetch_one(
            conn,
            "SELECT id, commit_hash FROM memory_versions "
            f"WHERE memory_id = ? AND commit_hash = ? AND deleted_at IS NULL{scope}",
            params,
        )

    async def _fetch_main_branch_start(self, conn: Any, memory_id: str, user: UserContext) -> Row | None:
        params: list[Any] = [memory_id]
        scope = _version_user_clause(user, params, table_alias="mv")
        return await _fetch_one(
            conn,
            "SELECT mv.id, mv.commit_hash FROM memory_versions mv "
            "INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id "
            "WHERE mv.memory_id = ? AND mb.name = 'main' "
            f"AND mv.deleted_at IS NULL AND mb.deleted_at IS NULL{scope}",
            params,
        )

    async def _fetch_existing_branch(
        self,
        conn: Any,
        memory_id: str,
        name: str,
        user: UserContext,
    ) -> Row | None:
        params: list[Any] = [memory_id, name]
        scope = _version_user_clause(user, params, table_alias="mv")
        return await _fetch_one(
            conn,
            "SELECT mb.head_version_id, mv.commit_hash FROM memory_branches mb "
            "INNER JOIN memory_versions mv ON mv.id = mb.head_version_id AND mv.memory_id = mb.memory_id "
            "WHERE mb.memory_id = ? AND mb.name = ? "
            f"AND mb.deleted_at IS NULL AND mv.deleted_at IS NULL{scope}",
            params,
        )

    async def delete_memory_branches_for_memories(self, tx: Transaction, memory_ids: Sequence[str]) -> None:
        if not memory_ids:
            return
        params: list[Any] = []
        condition = _in_clause("memory_id", list(memory_ids), params)
        await _execute(self._conn(tx), f"DELETE FROM memory_branches WHERE {condition}", params)

    async def fetch_memory_branch_heads(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]:
        if not memory_ids:
            return []
        params: list[Any] = []
        conditions = ["deleted_at IS NULL", "version_num IS NOT NULL", _in_clause("memory_id", list(memory_ids), params)]
        if authorized_version_uuids is not None:
            conditions.append(_in_clause("id", list(authorized_version_uuids), params))
        return await _fetch_all(
            self._conn(tx),
            "SELECT memory_id, branch, id AS head_version_id "
            "FROM ("
            "  SELECT memory_id, branch, id, version_num, "
            "         ROW_NUMBER() OVER (PARTITION BY memory_id, branch ORDER BY version_num DESC) AS rn "
            "  FROM memory_versions "
            f"  WHERE {' AND '.join(conditions)}"
            ") ranked WHERE rn = 1",
            params,
        )

    async def upsert_memory_branch_head(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        head_version_id: Any,
    ) -> None:
        await _execute(
            self._conn(tx),
            "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, NULL) "
            "ON CONFLICT(memory_id, name) DO UPDATE SET head_version_id = excluded.head_version_id, "
            "deleted_at = CASE WHEN EXISTS (SELECT 1 FROM memories m WHERE m.id = excluded.memory_id "
            "AND m.deleted_at IS NULL) THEN NULL ELSE memory_branches.deleted_at END",
            (memory_id, branch, head_version_id),
        )


class SqliteCompressionRepository(_SqliteRepository, CompressionRepository):
    async def fetch_compressed_variants_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        hard_limit: int,
    ) -> list[Row]:
        return await _fetch_sidecar(
            self._conn(tx),
            table="memory_compressed_variants",
            columns=(
                "memory_id, owner_id, winner_candidate_id, engine_id, engine_version, "
                "compressed_content, compressed_tokens, compression_ratio, quality_score, "
                "composite_score, scoring_profile, judge_model, selected_at"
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
        exists = await _fetch_val(
            self._conn(tx),
            "SELECT 1 FROM memory_compression_candidates WHERE id = ? AND memory_id = ? AND owner_id = ?",
            (candidate_id, memory_id, owner_id),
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
        affected = await _execute_count(
            self._conn(tx),
            """
            INSERT OR IGNORE INTO memory_compressed_variants (
                memory_id, owner_id, winner_candidate_id,
                engine_id, engine_version, compressed_content,
                compressed_tokens, compression_ratio,
                quality_score, composite_score,
                scoring_profile, judge_model, selected_at
            )
            VALUES (
                ?, ?, ?,
                ?, ?, ?,
                ?, ?,
                ?, ?,
                COALESCE(?, 'balanced'), ?,
                COALESCE(?, CURRENT_TIMESTAMP)
            )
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
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_compressed_variant_by_memory_id(self, tx: Transaction, memory_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT owner_id, winner_candidate_id, engine_id, engine_version, compressed_content, "
            "compressed_tokens, compression_ratio, quality_score, composite_score, scoring_profile, "
            "judge_model, selected_at FROM memory_compressed_variants WHERE memory_id = ?",
            (memory_id,),
        )

    async def gather_stats(self, tx: Transaction) -> CompressionStatsRow:
        conn = self._conn(tx)
        total = await _fetch_val(
            conn,
            "SELECT COUNT(*) FROM memory_compressed_variants",
        )
        avg_ratio = await _fetch_val(
            conn,
            "SELECT AVG(compression_ratio) FROM memory_compressed_variants",
        )
        unreviewed = await _fetch_val(
            conn,
            "SELECT COUNT(*) FROM memory_compressed_variants WHERE quality_score IS NULL",
        )
        return CompressionStatsRow(
            total_compressions=int(total or 0),
            average_compression_ratio=float(avg_ratio) if avg_ratio is not None else None,
            unreviewed_compressions=int(unreviewed or 0),
        )


class SqliteMorpheusRepository(_SqliteRepository, MorpheusRepository):
    """SQLite impl of :class:`MorpheusRepository` (item 11a).

    SQLite's pre-11a ``morpheus_runs`` was a stub table with 8 columns
    versus Postgres's canonical 19. Item 11a's
    ``migrations_v6_3_morpheus_runs_parity_sqlite.sql`` adds the
    missing columns and allows a NULL ``namespace``. The repository
    writes the initial ``status`` explicitly.

    SQLite uses ``BEGIN IMMEDIATE`` (single-writer) via
    ``SqliteBackend.transactional()``, so all 8 methods are already
    serialised against peers — no ``FOR UPDATE SKIP LOCKED`` claim is
    required for ``sweep_orphan_runs``. ``rollback_run`` decomposes
    the Postgres multi-CTE pattern into portable sequential statements
    inside the supplied ``tx`` (SQLite's UPDATE ... FROM supports a
    CTE but it's brittle across versions, and the multi-table DELETE
    is cleaner as separate statements in a single transaction).

    JSON operators on ``memories.metadata`` use SQLite's JSON1
    extension (``json_extract``, ``json_remove``, ``json_type``) —
    SQLite ≥3.35 ships ``json_remove`` and is the minimum the
    backend already enforces (``_check_sqlite_version``).

    Item 11c uses ``json_set`` for the CONSOLIDATE audit value and
    expanded ``IN (?, ...)`` binds in place of Postgres arrays.  The
    existing ``BEGIN IMMEDIATE`` transaction also serialises EXTRACT's
    source claim, retry upsert, triples, and counters.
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
        conn = self._conn(tx)
        # SQLite stores datetimes as ISO-8601 strings; ``CURRENT_TIMESTAMP``
        # returns the local UTC offset as "YYYY-MM-DD HH:MM:SS" which is
        # fine for the comparator columns. Compute the window in Python
        # so we control the exact arithmetic — the runner uses UTC
        # throughout.
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        window_start = now - timedelta(hours=int(window_hours))
        row = await _fetch_one(
            conn,
            """
            INSERT INTO morpheus_runs
                (triggered_by, started_at, window_started_at, window_ended_at,
                 window_hours, cluster_min_size, config, namespace, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'running')
            RETURNING id
            """,
            (
                triggered_by,
                now.isoformat(sep=" "),
                window_start.isoformat(sep=" "),
                now.isoformat(sep=" "),
                int(window_hours),
                int(cluster_min_size),
                json.dumps(config or {}),
                namespace,
            ),
        )
        if row is None or "id" not in row:
            raise RuntimeError("SQLite begin_run: missing RETURNING id")
        return str(row["id"])

    async def set_phase(self, tx: Transaction, run_id: str, phase: str) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE morpheus_runs SET phase = ? WHERE id = ?",
            (phase, run_id),
        )

    supports_queue = True

    async def fetch_run(self, tx: Transaction, run_id: str) -> Row | None:
        row = await _fetch_one(
            self._conn(tx),
            "SELECT "
            "id, started_at, finished_at, status, phase, triggered_by, "
            "window_started_at, window_ended_at, window_hours, cluster_min_size, "
            "memories_scanned, clusters_found, summaries_created, "
            "memories_consolidated, clusters_consolidated, triples_extracted, "
            "memories_processed_for_extraction, error, config, namespace "
            "FROM morpheus_runs WHERE id = ?",
            (run_id,),
        )
        return dict(row) if row is not None else None

    async def list_outstanding_runs(self, tx: Transaction) -> list[OutstandingRun]:
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT id, config, namespace FROM morpheus_runs WHERE status = 'running' AND phase IS NOT NULL",
            (),
        )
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
        conn = self._conn(tx)
        expiry = _lease_expiry(lease_seconds)
        token = uuid.uuid4().hex
        now = _utc_now()
        # One execution at a time, across processes: a second worker may
        # claim only when no other lease is still live. An expired lease
        # does not free the slot -- its run stays ``claimed`` for operator
        # inspection, and the operator releases it.
        busy = await _fetch_val(
            conn,
            "SELECT 1 FROM morpheus_run_leases WHERE expires_at > ? LIMIT 1",
            (now,),
        )
        if busy:
            return None
        # Every pass of the loop either claims a run, parks a non-queue run
        # (a state change that removes it from the next select), or hits a
        # write that the conditional UPDATE rejected. The counter bounds the
        # work so a row that cannot be advanced can never spin this loop.
        for _ in range(_CLAIM_MAX_PASSES):
            row = await _fetch_one(
                conn,
                "SELECT id, config FROM morpheus_runs "
                " WHERE status = 'running' AND phase = ? "
                " ORDER BY started_at, id LIMIT 1",
                (QUEUED_PHASE,),
            )
            if row is None:
                return None
            run_id = str(row["id"])
            config = parsed_run_config(row["config"])
            if not config.get(DURABLE_QUEUE_KEY):
                # Only queued API jobs are claimable. A run parked in the
                # queued phase without the marker would be selected again
                # on the next pass, so it is promoted to ``claimed`` (which
                # lifts it out of the queued set for operator inspection)
                # rather than skipped. Parking is a one-way promotion, so a
                # run of such rows is consumed a batch at a time and cannot
                # spin the loop; the pass counter bounds the total work.
                # This is a deliberate trade-off: filtering on the JSON
                # marker in the SELECT would avoid touching these rows, but
                # the marker lives in a JSON/text config column and portable
                # filtering across all six engines would fragment this
                # facade. If the transition did not apply the row is already
                # being changed by someone else; the next pass re-reads it
                # instead of looping on the same row.
                await _execute_count(
                    conn,
                    "UPDATE morpheus_runs SET phase = ? WHERE id = ? AND phase = ?",
                    (CLAIMED_PHASE, run_id, QUEUED_PHASE),
                )
                continue
            # Ticket first: the lease row is the claim. ``ON CONFLICT DO
            # NOTHING`` means a run that still has a lease row (a live one
            # was ruled out above, but a stale row from an expired lease is
            # possible) is not taken; the phase flip below is the second
            # half and only the winner reaches it.
            taken = await _execute_count(
                conn,
                "INSERT INTO morpheus_run_leases (run_id, owner, token, expires_at) "
                "VALUES (?, ?, ?, ?) "
                "ON CONFLICT (run_id) DO NOTHING",
                (run_id, owner, token, expiry),
            )
            if taken != 1:
                # A lease row we did not expect owns this run; treat it as
                # taken and let the next pass look further down the queue.
                continue
            claimed = await _execute_count(
                conn,
                "UPDATE morpheus_runs SET phase = ? WHERE id = ? AND phase = ?",
                (CLAIMED_PHASE, run_id, QUEUED_PHASE),
            )
            if claimed != 1:
                # Someone moved the run out of ``queued`` between the select
                # and here; the lease we wrote describes no live claim, so
                # drop it and try the next candidate.
                await _execute(
                    conn,
                    "DELETE FROM morpheus_run_leases WHERE run_id = ? AND owner = ? AND token = ?",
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
        # ``expires_at > now`` is part of the WHERE clause, not a read that
        # precedes the write: a lease that already expired cannot be revived
        # by the worker that slept through its renewal window, so the fence
        # closes at the deadline rather than whenever the worker notices.
        now = _utc_now()
        changed = await _execute_count(
            self._conn(tx),
            "UPDATE morpheus_run_leases SET expires_at = ? "
            " WHERE run_id = ? AND owner = ? AND token = ? AND expires_at > ?",
            (_lease_expiry(lease_seconds), run_id, owner, token, now),
        )
        return changed > 0

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        # An expired lease is recovery evidence, not something its former
        # owner may delete: only a live lease is released.
        deleted = await _execute_count(
            self._conn(tx),
            "DELETE FROM morpheus_run_leases WHERE run_id = ? AND owner = ? AND token = ? AND expires_at > ?",
            (run_id, owner, token, _utc_now()),
        )
        return deleted > 0

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Whether ``owner``/``token`` hold a live lease on ``run_id`` right now.

        Liveness is read against the process clock at the check. The guarantee
        is non-overlap with another owner (the caller's ``BEGIN IMMEDIATE``
        transaction excludes every competing claim), not a wall-clock commit
        deadline.
        """
        # The caller's transaction is ``BEGIN IMMEDIATE`` on SQLite's single
        # serialized connection, so its reserved write lock already excludes
        # a concurrent release or claim for the life of this transaction; the
        # read only has to establish ownership and liveness. ``_utc_now`` is
        # read here, at the check, after any lock wait, and at microsecond
        # precision, so a transaction that queued past the deadline sees the
        # expiry rather than the instant it began.
        row = await _fetch_one(
            self._conn(tx),
            "SELECT owner, token FROM morpheus_run_leases WHERE run_id = ? AND expires_at > ?",
            (run_id, _utc_now()),
        )
        if row is None:
            return False
        return str(row["owner"]) == str(owner) and str(row["token"]) == str(token)

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        row = await _fetch_one(
            self._conn(tx),
            "SELECT 1 AS live FROM morpheus_run_leases WHERE run_id = ? AND expires_at > ?",
            (run_id, _utc_now()),
        )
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
                sets.append(f"{column} = ?")
        if not sets:
            return
        args.append(run_id)
        await _execute(
            self._conn(tx),
            f"UPDATE morpheus_runs SET {', '.join(sets)} WHERE id = ?",
            tuple(args),
        )

    async def increment_extract_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        triples_extracted: int,
        memories_processed: int,
    ) -> None:
        await _execute(
            self._conn(tx),
            """
            UPDATE morpheus_runs
               SET triples_extracted = COALESCE(triples_extracted, 0) + ?,
                   memories_processed_for_extraction =
                       COALESCE(memories_processed_for_extraction, 0) + ?
             WHERE id = ?
            """,
            (int(triples_extracted), int(memories_processed), run_id),
        )

    async def finish_run(self, tx: Transaction, run_id: str) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE morpheus_runs SET status = 'success', finished_at = CURRENT_TIMESTAMP WHERE id = ?",
            (run_id,),
        )

    async def fail_run(self, tx: Transaction, run_id: str, error: str) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE morpheus_runs SET status = 'failed', finished_at = CURRENT_TIMESTAMP, error = ? WHERE id = ?",
            (str(error)[:4000], run_id),
        )

    async def sweep_orphan_runs(
        self,
        tx: Transaction,
        *,
        threshold_hours: float,
    ) -> list[Row]:
        # Durable-queue runs are never swept (same as PostgreSQL): a queued run
        # may legitimately wait longer than the threshold, a leased run is
        # executing, and an expired-lease run surfaces for operator rollback
        # rather than being failed automatically.
        # SQLite stores datetimes as text; ``datetime(started_at, '-N hours')``
        # does the cutoff comparison natively. SQLite's single-writer
        # ``BEGIN IMMEDIATE`` (taken by ``SqliteBackend.transactional()``)
        # is the row-lock analogue — concurrent sweepers serialise on the
        # write lock rather than SKIP-LOCKED.
        conn = self._conn(tx)
        rows = await _fetch_all(
            conn,
            """
            UPDATE morpheus_runs
               SET status      = 'failed',
                   error       = ?,
                   finished_at = CURRENT_TIMESTAMP
             WHERE status = 'running'
               AND datetime(started_at) < datetime('now', ?)
               AND COALESCE(json_extract(config, '$.durable_queue'), 0) NOT IN (1, 'true')
            RETURNING id, started_at
            """,
            (
                self._ORPHAN_TIMEOUT_ERROR,
                f"-{float(threshold_hours)} hours",
            ),
        )
        return list(rows)

    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """SQLite impl of MORPHEUS rollback — see :class:`MorpheusRepository`.

        Decomposes the Postgres multi-CTE pattern into portable
        sequential statements inside the supplied ``tx``:

        1. Delete ``kg_triples`` tagged with this run and collect the
           affected ``memory_id`` set.
        2. Delete ``morpheus_extract_run_memories`` rows.
        3. Clear ``memories.triples_extracted_at`` on the union.
        4. Restore consolidated originals from the metadata audit
           key (``pre_consolidate_permission_mode``) using SQLite's
           ``json_extract`` + ``json_remove``.
        5. Insert deletion-log audit rows for the run-created memories.
        6. ``DELETE`` run-created synthesised memories.
        7. Flip ``morpheus_runs.status = 'rolled_back'``.

        Every step runs inside the same ``tx`` so a partial rollback
        cannot leak.
        """
        conn = self._conn(tx)
        # Step 1: delete kg_triples tagged with this run; collect memory_ids
        # before the DELETE so we can clear triples_extracted_at next.
        deleted_triples = await _fetch_all(
            conn,
            "DELETE FROM kg_triples WHERE extracted_by_run_id = ? RETURNING memory_id",
            (run_id,),
        )
        # Step 2: drop the run_memories join table rows.
        run_memories = await _fetch_all(
            conn,
            "DELETE FROM morpheus_extract_run_memories WHERE run_id = ? RETURNING memory_id",
            (run_id,),
        )
        affected_ids: set[str] = set()
        for row in deleted_triples + run_memories:
            mid = row["memory_id"] if isinstance(row, dict) else row[0]
            if mid is not None:
                affected_ids.add(str(mid))
        # Step 3: clear the triples_extracted_at marker on every affected
        # memory.
        if affected_ids:
            placeholders = ",".join("?" for _ in affected_ids)
            await _execute(
                conn,
                f"UPDATE memories SET triples_extracted_at = NULL WHERE id IN ({placeholders})",
                tuple(affected_ids),
            )
        # Step 4: restore consolidated originals from the metadata audit
        # key. SQLite's JSON1 extension supports ``json_remove`` which
        # deletes a top-level key from a JSON object; ``json_extract``
        # pulls the value as text (we coerce to integer for the
        # permission_mode recovery). Rows without the audit key are
        # skipped by the ``json_type`` check.
        n_extract_reset = len(affected_ids)
        memory_repo = SqliteMemoryRepository()
        key = self._PRE_CONSOLIDATE_PERMISSION_KEY
        members = await _fetch_all(
            conn,
            "SELECT id FROM memories WHERE morpheus_run_id = ? AND deleted_at IS NULL "
            "AND json_type(metadata, ?) IS NOT NULL",
            (run_id, f'$."{key}"'),
        )
        before = {row["id"]: await memory_repo._read_versioned_image(tx, row["id"]) for row in members}
        restored = await _fetch_all(
            conn,
            """
            UPDATE memories
               SET consolidated_into = NULL,
                   consolidated_at = NULL,
                   permission_mode = COALESCE(
                       CAST(json_extract(metadata, '$."' || ? || '"') AS INTEGER),
                       permission_mode
                   ),
                   metadata = CASE
                       WHEN json_type(metadata, '$."' || ? || '"') IS NOT NULL
                           THEN json_remove(metadata, '$."' || ? || '"')
                       ELSE metadata
                   END,
                   morpheus_run_id = NULL
             WHERE morpheus_run_id = ?
               AND deleted_at IS NULL
               AND json_type(metadata, '$."' || ? || '"') IS NOT NULL
            RETURNING id
            """,
            (
                self._PRE_CONSOLIDATE_PERMISSION_KEY,
                self._PRE_CONSOLIDATE_PERMISSION_KEY,
                self._PRE_CONSOLIDATE_PERMISSION_KEY,
                run_id,
                self._PRE_CONSOLIDATE_PERMISSION_KEY,
            ),
        )
        for row in restored:
            await memory_repo._write_version_snapshot(
                tx, memory_id=row["id"], branch="main", change_type="update", snapshot_by=None,
                before=before[row["id"]],
            )
        # Step 5: audit-log the run-created memories about to be deleted.
        # SQLite's hex+length for SHA-256 (no ``encode(digest(...))`` UDF
        # like Postgres), so we use the lower(hex(...)) emulation that
        # mnemos_cosine_similarity's sibling functions use — but the
        # simplest portable substitute is sha256 via SQLite's hex builtin
        # + the ``mnemos_content_sha256`` UDF registered in
        # ``_register_functions``. That UDF returns the lowercase hex
        # digest, matching the Postgres ``encode(...,'hex')`` result.
        run_created = await _fetch_all(
            conn,
            "SELECT id, owner_id, namespace FROM memories "
            "WHERE morpheus_run_id = ? "
            "  AND provenance = 'morpheus_local' "
            "  AND deleted_at IS NULL",
            (run_id,),
        )
        if run_created:
            designated = await vault_designated_run_ids(tx, run_id)
            for row in run_created:
                if isinstance(row, dict):
                    mid, _owner_id, _namespace = (
                        row["id"],
                        row["owner_id"],
                        row["namespace"],
                    )
                else:
                    mid, _owner_id, _namespace = row[0], row[1], row[2]
                await _execute(
                    conn,
                    """
                    INSERT INTO deletion_log (
                        id, memory_id, content_hash, owner_id, namespace,
                        requested_by, requested_at, request_kind, reason, source
                    )
                    SELECT ?, id,
                           'not-recorded',
                           owner_id, namespace,
                           ?, CURRENT_TIMESTAMP, 'admin_purge', ?,
                           ?
                      FROM memories
                     WHERE id = ?
                       AND provenance = 'morpheus_local'
                       AND deleted_at IS NULL
                    """,
                    (
                        str(uuid.uuid4()),
                        str(requested_by),
                        f"MORPHEUS rollback {run_id}",
                        f"morpheus.rollback,{run_id}" + (f",{VAULT_DELETION_SOURCE}" if mid in designated else ""),
                        mid,
                    ),
                )
        # Step 6: delete the run-created memories.
        was_complete = await _native_index_complete(conn)
        n_deleted = await _execute_count(
            conn,
            "DELETE FROM memories WHERE morpheus_run_id = ? AND provenance = 'morpheus_local' AND deleted_at IS NULL",
            (run_id,),
        )
        if n_deleted:
            ids = [row["id"] if isinstance(row, dict) else row[0] for row in run_created]
            await _drop_native_vectors(conn, ids, was_complete=was_complete)
        # Step 7: flip the run row.
        n_run = await _execute_count(
            conn,
            "UPDATE morpheus_runs SET status = 'rolled_back', "
            "finished_at = COALESCE(finished_at, CURRENT_TIMESTAMP) "
            "WHERE id = ?",
            (run_id,),
        )
        logger.warning(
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
        """SQLite impl of MORPHEUS fetch_cluster_candidates — item 11b.

        Returns the run's cluster-window config + the candidate rows
        pre-materialised to ``list[float]`` in a single transaction.
        Embeddings live on ``memories.embedding`` as TEXT (JSON
        encoded), so ``_parse_embedding`` (the helper shared with
        SQLite's ``semantic_search`` fallback path) handles every
        shape the row may take — string, list, ``Iterable``.

        SQLite uses ``?`` placeholders; ``IS DISTINCT FROM`` works in
        SQLite ≥3.35 (the version ``_check_sqlite_version`` already
        enforces), so the eligibility predicate stays a 1:1 copy of
        the canonical Postgres shape.
        """
        conn = self._conn(tx)
        run_row = await _fetch_one(
            conn,
            """
            SELECT cluster_min_size, window_started_at, window_ended_at, namespace
              FROM morpheus_runs WHERE id = ?
            """,
            (run_id,),
        )
        if run_row is None:
            return None
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        rows = await _fetch_all(
            conn,
            f"""
            SELECT id, embedding
              FROM memories
             WHERE created BETWEEN ? AND ?
               AND provenance IS DISTINCT FROM 'morpheus_local'
               AND morpheus_run_id IS NULL
               AND embedding IS NOT NULL
               AND {eligibility_clause}
               AND (? IS NULL OR namespace = ?)
             ORDER BY created
             LIMIT ?
            """,
            (
                run_row["window_started_at"],
                run_row["window_ended_at"],
                run_row["namespace"],
                run_row["namespace"],
                int(max_input_count),
            ),
        )
        candidates: list[tuple[str, list[float]]] = []
        for row in rows:
            if isinstance(row, dict):
                mid = row["id"]
                raw_embed = row["embedding"]
            else:
                mid, raw_embed = row[0], row[1]
            vec = _parse_embedding(raw_embed)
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
        """SQLite implementation of the MORPHEUS REPLAY count — item 11d.

        SQLite 3.35+ supports ``IS DISTINCT FROM`` (the minimum version
        enforced by this backend), so the canonical provenance predicate
        carries over unchanged.  ``BETWEEN`` is inclusive on both ends,
        matching the original Postgres query.
        """
        conn = self._conn(tx)
        count = await _fetch_val(
            conn,
            f"""
            SELECT COUNT(*)
              FROM memories m
              JOIN morpheus_runs r ON r.id = ?
             WHERE m.created BETWEEN r.window_started_at AND r.window_ended_at
               AND m.provenance IS DISTINCT FROM 'morpheus_local'
               AND m.morpheus_run_id IS NULL
               AND {_eligibility.eligible_for_morpheus("m")}
               AND (r.namespace IS NULL OR m.namespace = r.namespace)
            """,
            (run_id,),
        )
        return int(count or 0)

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """SQLite impl of MORPHEUS merge_run_config — item 11b.

        Read-modify-write on the ``config`` column (SQLite stores
        it as TEXT, not JSONB). The pre-11b runner-side ``UPDATE ...
        config || jsonb_build_object(...)`` path is Postgres-only;
        SQLite has no native JSONB ``||`` operator, so we read the
        existing config, merge ``patch`` keys in Python, and write it
        back. Both the SELECT and UPDATE live inside the supplied
        ``tx`` so a partial write cannot leak.

        ``cluster_payload`` is the only writer in item 11b; the patch
        size is bounded by ``cluster_min_size`` survivors so RMW is
        not a hot-path concern.
        """
        if not patch:
            return
        conn = self._conn(tx)
        existing = await _fetch_one(
            conn,
            "SELECT config FROM morpheus_runs WHERE id = ?",
            (run_id,),
        )
        if existing is None:
            return
        if isinstance(existing, dict):
            raw_config = existing.get("config")
        else:
            raw_config = existing[0]
        if raw_config is None or raw_config == "":
            merged: dict[str, Any] = {}
        elif isinstance(raw_config, dict):
            merged = dict(raw_config)
        elif isinstance(raw_config, str):
            try:
                parsed = json.loads(raw_config)
            except json.JSONDecodeError:
                parsed = {}
            merged = parsed if isinstance(parsed, dict) else {}
        else:
            merged = {}
        merged.update(patch)
        await _execute(
            conn,
            "UPDATE morpheus_runs SET config = ? WHERE id = ?",
            (json.dumps(merged), run_id),
        )

    async def phase_consolidate(
        self,
        tx: Transaction,
        *,
        run_id: str,
        consolidated_permission_mode: int,
    ) -> MorpheusConsolidationResult | None:
        """SQLite JSON1/expanded-``IN`` CONSOLIDATE implementation."""
        conn = self._conn(tx)
        run_row = await _fetch_one(
            conn,
            "SELECT config, cluster_min_size, namespace FROM morpheus_runs WHERE id = ?",
            (run_id,),
        )
        if run_row is None:
            return None
        try:
            config = json.loads(run_row["config"] or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        from mnemos.persistence.morpheus_isolation import partition_consolidation_clusters

        clusters = await partition_consolidation_clusters(tx, clusters, dialect="sqlite")
        min_size = int(run_row["cluster_min_size"])
        namespace = run_row["namespace"]
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        # F-3: MORPHEUS rewrites permission_mode and metadata -- a local,
        # derived decision -- so it must never touch a replica.
        sweep_fence = _eligibility.local_sweep_predicate("")
        fence_clause = f"AND {sweep_fence}" if sweep_fence else ""
        audit_path = '$."pre_consolidate_permission_mode"'
        memory_repo = SqliteMemoryRepository()
        memories_consolidated = 0
        clusters_consolidated = 0
        from mnemos.persistence.base import MorpheusConsolidationMemory

        changed_memories: list[MorpheusConsolidationMemory] = []
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if len(member_ids) < min_size:
                continue
            placeholders = ",".join("?" for _ in member_ids)
            rows = await _fetch_all(
                conn,
                f"""
                SELECT id, recall_count, created, permission_mode,
                       consolidated_into, morpheus_run_id, metadata
                  FROM memories
                 WHERE id IN ({placeholders})
                   AND {eligibility_clause}
                   {fence_clause}
                   AND (? IS NULL OR namespace = ?)
                """,
                (*member_ids, namespace, namespace),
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
                await _fetch_val(
                    conn,
                    f"""
                    SELECT COUNT(*) FROM memories
                     WHERE id IN ({placeholders})
                       AND deleted_at IS NULL AND archived_at IS NULL
                       AND consolidated_into = ? AND morpheus_run_id = ?
                       AND json_type(COALESCE(metadata, '{{}}'), ?) IS NOT NULL
                       AND (? IS NULL OR namespace = ?)
                    """,
                    (*member_ids, canonical_id, run_id, audit_path, namespace, namespace),
                )
                or 0
            )
            if len(rows) + cluster_count < min_size:
                continue
            changed_ids_in_cluster: list[str] = []
            for row in rows:
                member_id = str(row["id"])
                if member_id == canonical_id:
                    continue
                before = await memory_repo._read_versioned_image(tx, member_id)
                updated = await _execute_count(
                    conn,
                    f"""
                    UPDATE memories
                       SET consolidated_into = ?, consolidated_at = CURRENT_TIMESTAMP,
                           permission_mode = ?, morpheus_run_id = ?,
                           metadata = json_set(COALESCE(metadata, '{{}}'), ?, permission_mode)
                     WHERE id = ? AND deleted_at IS NULL AND archived_at IS NULL
                       AND consolidated_into IS NULL AND morpheus_run_id IS NULL
                       {fence_clause}
                       AND (? IS NULL OR namespace = ?)
                    """,
                    (
                        canonical_id,
                        int(consolidated_permission_mode),
                        run_id,
                        audit_path,
                        member_id,
                        namespace,
                        namespace,
                    ),
                )
                if updated:
                    await memory_repo._write_version_snapshot(
                        tx, memory_id=member_id, branch="main", change_type="update", snapshot_by=None, before=before,
                    )
                    changed_ids_in_cluster.append(member_id)
                cluster_count += updated
            if cluster_count:
                memories_consolidated += cluster_count
                clusters_consolidated += 1
                if changed_ids_in_cluster:
                    placeholders = ",".join("?" for _ in changed_ids_in_cluster)
                    changed_rows = await _fetch_all(
                        conn,
                        f"SELECT id, content, category, subcategory, metadata FROM memories WHERE id IN ({placeholders})",
                        tuple(changed_ids_in_cluster),
                    )
                    for r in changed_rows:
                        changed_memories.append(
                            MorpheusConsolidationMemory(
                                id=str(r["id"]),
                                content=str(r["content"] or ""),
                                category=r["category"],
                                subcategory=r["subcategory"],
                                metadata=json.loads(r["metadata"]) if r["metadata"] else None,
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
        """SQLite impl of MORPHEUS phase_synthesise_load (item 11c + F01).

        Returns ``(cluster_min_size, clusters)`` so the runner can
        partition clusters per-(owner_id, namespace) for the F01
        cross-owner privacy isolation fix (b5ca7829) while still
        surfacing the run's ``cluster_min_size`` for audit logging.
        The ``cluster_min_size`` lives on ``morpheus_runs`` and is read
        in the same SELECT as ``config`` to avoid an extra round-trip.
        """
        conn = self._conn(tx)
        run_row = await _fetch_one(
            conn,
            "SELECT cluster_min_size, config FROM morpheus_runs WHERE id = ?",
            (run_id,),
        )
        if run_row is None:
            return None
        if isinstance(run_row, dict):
            cluster_min_size = int(run_row["cluster_min_size"])
            raw_config = run_row["config"]
        else:
            cluster_min_size = int(run_row[0])
            raw_config = run_row[1]
        try:
            config = json.loads(raw_config or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        loaded: list[MorpheusSynthesisCluster] = []
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if not member_ids:
                continue
            placeholders = ",".join("?" for _ in member_ids)
            rows = await _fetch_all(
                conn,
                f"SELECT id, content, category, owner_id, namespace FROM memories "
                f"WHERE id IN ({placeholders}) AND {eligibility_clause}",
                tuple(member_ids),
            )
            members = tuple(
                MorpheusSynthesisMember(
                    id=str(item["id"]),
                    content=str(item["content"] or ""),
                    category=item["category"],
                    owner_id=item["owner_id"],
                    namespace=item["namespace"],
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
        await _execute(
            self._conn(tx),
            """
            INSERT INTO memories
                (id, content, category, subcategory, metadata, quality_rating,
                 verbatim_content, owner_id, namespace, permission_mode,
                 morpheus_run_id, source_memories, provenance)
            VALUES (?, ?, ?, 'morpheus-synthesis', ?, 75, ?, ?, ?, 600, ?, ?,
                    'morpheus_local')
            """,
            (
                memory_id,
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
        conn = self._conn(tx)
        run_row = await _fetch_one(
            conn,
            "SELECT config, namespace, window_ended_at FROM morpheus_runs WHERE id = ?",
            (run_id,),
        )
        if run_row is None:
            return None
        try:
            config = json.loads(run_row["config"] or "{}")
        except (json.JSONDecodeError, TypeError):
            config = {}
        if not isinstance(config, dict):
            config = {}
        eligibility_clause = _eligibility.eligible_for_morpheus("m")
        rows = await _fetch_all(
            conn,
            f"""
            SELECT m.id, m.verbatim_content, m.owner_id, m.namespace
              FROM memories m
              LEFT JOIN morpheus_extract_failures failure ON failure.memory_id = m.id
             WHERE {eligibility_clause}
               AND m.created <= ? AND m.triples_extracted_at IS NULL
               AND m.verbatim_content IS NOT NULL AND length(m.verbatim_content) >= ?
               AND (? IS NULL OR m.namespace = ?)
               AND (failure.status IS NULL OR failure.status <> 'dead_letter')
             ORDER BY m.created, m.id LIMIT ?
            """,
            (
                run_row["window_ended_at"],
                int(min_chars),
                run_row["namespace"],
                run_row["namespace"],
                int(max_input_count),
            ),
        )
        return MorpheusExtractBatch(
            config,
            run_row["namespace"],
            tuple(
                MorpheusExtractCandidate(
                    id=str(item["id"]),
                    verbatim_content=str(item["verbatim_content"] or ""),
                    owner_id=str(item["owner_id"]),
                    namespace=str(item["namespace"]),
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
        conn = self._conn(tx)
        pending = await _fetch_val(
            conn,
            "SELECT id FROM memories WHERE id = ? AND triples_extracted_at IS NULL",
            (memory_id,),
        )
        if pending is None:
            return None
        row = await _fetch_one(
            conn,
            """
            INSERT INTO morpheus_extract_failures
                (memory_id, attempts, status, last_error, last_failed_at)
            VALUES (?, 1, CASE WHEN ? <= 1 THEN 'dead_letter' ELSE 'retryable' END,
                    ?, CURRENT_TIMESTAMP)
            ON CONFLICT(memory_id) DO UPDATE SET
                attempts = morpheus_extract_failures.attempts + 1,
                status = CASE
                    WHEN morpheus_extract_failures.attempts + 1 >= ?
                    THEN 'dead_letter' ELSE 'retryable' END,
                last_error = excluded.last_error,
                last_failed_at = excluded.last_failed_at
            RETURNING attempts, status
            """,
            (memory_id, int(max_failures), str(error)[:2000], int(max_failures)),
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
        conn = self._conn(tx)
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        marked = await _execute_count(
            conn,
            f"""
            UPDATE memories SET triples_extracted_at = CURRENT_TIMESTAMP
             WHERE id = ? AND triples_extracted_at IS NULL
               AND {eligibility_clause}
               AND (? IS NULL OR namespace = ?)
            """,
            (candidate.id, candidate.namespace, candidate.namespace),
        )
        if not marked:
            return False
        await _execute(
            conn,
            "DELETE FROM morpheus_extract_failures WHERE memory_id = ?",
            (candidate.id,),
        )
        await _execute(
            conn,
            """
            INSERT INTO morpheus_extract_run_memories (run_id, memory_id)
            VALUES (?, ?)
            ON CONFLICT(run_id, memory_id) DO UPDATE SET processed_at = CURRENT_TIMESTAMP
            """,
            (run_id, candidate.id),
        )
        for triple_id, subject, predicate, object_, confidence in triples:
            await _execute(
                conn,
                """
                INSERT INTO kg_triples
                    (id, subject, predicate, object, memory_id, confidence,
                     extracted_by_run_id, owner_id, namespace)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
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


def _utc_now() -> str:
    """Current UTC instant at microsecond precision.

    Naive UTC in ``YYYY-MM-DD HH:MM:SS.ffffff`` order, which sorts the same
    way the clock does, so a lexicographic comparison against
    ``expires_at`` is a time comparison. The fraction is kept: truncating to
    whole seconds made a sub-second lease expire the instant it was written,
    and made a heartbeat that ran moments after the claim look late. Stored
    strings from an older build without a fraction still compare correctly —
    ``'...:00' < '...:00.000001'`` and ``'...:00.5' < '...:01'`` both hold
    lexicographically — so no migration is needed.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(sep=" ")


def _lease_expiry(lease_seconds: float) -> str:
    """Lease deadline in the same shape as :func:`_utc_now` (microseconds kept).

    Both ends of every lease comparison are produced here (and in
    :func:`_utc_now`), so comparisons never mix precisions within one lease.
    """
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    deadline = now + timedelta(seconds=float(lease_seconds))
    return deadline.isoformat(sep=" ")


class SqliteCompressionQueueRepository(_SqliteRepository, CompressionQueueRepository):
    """SQLite impl of the v3.1 compression queue (job 019e7049 CHILD E).

    ABC-completeness only — SQLite is not a hive contest target. SQLite has
    no ``FOR UPDATE SKIP LOCKED``; the backend's ``transactional()`` opens
    ``BEGIN IMMEDIATE`` (a reserved write lock) and SQLite is single-writer,
    so the dequeue select+claim is already serialised against peers. Same
    schema + feature set + terminalization semantics as the other backends.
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
        conn = self._conn(tx)
        placeholders = ",".join("?" for _ in memory_ids)
        known = await _fetch_all(
            conn,
            f"SELECT id, owner_id FROM memories WHERE id IN ({placeholders}) AND deleted_at IS NULL",
            tuple(memory_ids),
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
            existing = await _fetch_val(
                conn,
                "SELECT 1 FROM memory_compression_queue WHERE memory_id = ? AND status = 'pending' LIMIT 1",
                (mid,),
            )
            if existing:
                continue
            await _execute(
                conn,
                "INSERT INTO memory_compression_queue "
                "(memory_id, owner_id, reason, priority, scoring_profile) "
                "VALUES (?, ?, ?, ?, ?)",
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
        conn = self._conn(tx)
        where_parts = ["m.deleted_at IS NULL"]
        params: list[Any] = [reason, priority, scoring_profile]
        if only_uncompressed:
            where_parts.append("NOT EXISTS (SELECT 1 FROM memory_compressed_variants v WHERE v.memory_id = m.id)")
        if category is not None:
            where_parts.append("m.category = ?")
            params.append(category)
        params.append(int(limit))
        sql = (
            "INSERT INTO memory_compression_queue "
            "(memory_id, owner_id, reason, priority, scoring_profile) "
            "SELECT m.id, m.owner_id, ?, ?, ? "
            f"FROM memories m WHERE {' AND '.join(where_parts)} "
            "ORDER BY length(m.content) DESC "
            "LIMIT ?"
        )
        return await _execute_count(conn, sql, tuple(params))

    async def dequeue_compression(
        self,
        tx: Transaction,
        *,
        limit: int,
    ) -> list[Row]:
        if limit <= 0:
            return []
        conn = self._conn(tx)
        claimed = await _fetch_all(
            conn,
            "SELECT id, memory_id, owner_id, reason, scoring_profile, attempts "
            "FROM memory_compression_queue "
            "WHERE status = 'pending' "
            "ORDER BY priority DESC, enqueued_at "
            "LIMIT ?",
            (int(limit),),
        )
        if not claimed:
            return []
        ids = [row["id"] for row in claimed]
        placeholders = ",".join("?" for _ in ids)
        await _execute(
            conn,
            "UPDATE memory_compression_queue "
            "SET status = 'running', started_at = CURRENT_TIMESTAMP, "
            "    attempts = attempts + 1 "
            f"WHERE id IN ({placeholders})",
            tuple(ids),
        )
        for row in claimed:
            row["attempts"] = int(row.get("attempts") or 0) + 1
        return claimed

    async def mark_compression_done(
        self,
        tx: Transaction,
        *,
        queue_id: str,
    ) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE memory_compression_queue "
            "SET status = 'done', finished_at = CURRENT_TIMESTAMP, error = NULL "
            "WHERE id = ?",
            (queue_id,),
        )

    async def mark_compression_failed(
        self,
        tx: Transaction,
        *,
        queue_id: str,
        error: str,
    ) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE memory_compression_queue "
            "SET status = 'failed', finished_at = CURRENT_TIMESTAMP, error = ? "
            "WHERE id = ?",
            (error, queue_id),
        )

    async def sweep_stale_compression(
        self,
        tx: Transaction,
        *,
        stale_threshold_secs: int,
        max_attempts: int,
    ) -> int:
        conn = self._conn(tx)
        # Single-writer transaction makes the read+classify+update atomic vs
        # peers; no SKIP LOCKED needed. Epoch-seconds comparison avoids
        # SQLite text-datetime pitfalls.
        stale = await _fetch_all(
            conn,
            "SELECT id, attempts, error FROM memory_compression_queue "
            "WHERE status = 'running' "
            "  AND (started_at IS NULL "
            "       OR CAST(strftime('%s', started_at) AS INTEGER) "
            "          < CAST(strftime('%s', 'now') AS INTEGER) - ?)",
            (int(stale_threshold_secs),),
        )
        swept = 0
        for row in stale:
            qid = row["id"]
            attempts = int(row.get("attempts") or 0)
            err = row.get("error")
            terminalize = attempts >= max_attempts and err is not None and not str(err).startswith("infra_retry:")
            if terminalize:
                await _execute(
                    conn,
                    "UPDATE memory_compression_queue "
                    "SET status = 'failed', finished_at = CURRENT_TIMESTAMP, error = ? "
                    "WHERE id = ?",
                    (
                        f"stranded_running: exceeded stale threshold after {attempts} attempts",
                        qid,
                    ),
                )
            elif attempts >= max_attempts:
                await _execute(
                    conn,
                    "UPDATE memory_compression_queue "
                    "SET status = 'pending', started_at = NULL, finished_at = NULL, "
                    "    attempts = MAX(attempts - 1, 0), "
                    "    error = 'infra_retry: stale-recovered without content-failure breadcrumb' "
                    "WHERE id = ?",
                    (qid,),
                )
            else:
                await _execute(
                    conn,
                    "UPDATE memory_compression_queue "
                    "SET status = 'pending', started_at = NULL, finished_at = NULL, error = NULL "
                    "WHERE id = ?",
                    (qid,),
                )
            swept += 1
        return swept

    async def _count_compressed_variants(self, conn: Any) -> int:
        """Shared read-only COUNT over ``memory_compressed_variants``.

        ``-1`` when the table is absent (pre-v3.1 schema) — the ABC
        contract says report inability, never a fabricated zero.

        Detection: catch ``sqlite3.OperationalError`` specifically
        (the driver's type for "no such table", constraint violations,
        lock timeouts, etc.), then confirm the message contains
        "no such table" to distinguish the missing-table condition
        from other OperationalErrors (e.g. "database is locked").
        Both conditions must hold; a bare string match on an untyped
        Exception would swallow unrelated errors.
        """
        try:
            count = await _fetch_val(conn, "SELECT COUNT(*) FROM memory_compressed_variants")
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc):
                raise
            return -1
        return int(count or 0)

    async def get_queue_stats(self, tx: Transaction) -> dict[str, int]:
        """SQLite stats snapshot for the v3.5 distillation worker.

        Single round-trip pair: one SELECT aggregates the queue status
        counts and a second SELECT grabs the variant count. SQLite is a
        single-writer backend, so both reads inside ``tx`` see the same
        writer-serialised snapshot. Returns the dict the ABC contract
        promises; ``log_stats()`` consumes every key.
        """
        conn = self._conn(tx)
        row = (
            await _fetch_one(
                conn,
                """
            SELECT
                COUNT(*) AS total,
                COUNT(CASE WHEN status = 'pending' THEN 1 END) AS pending,
                COUNT(CASE WHEN status = 'running' THEN 1 END) AS running,
                COUNT(CASE WHEN status = 'done' THEN 1 END) AS done,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) AS failed
            FROM memory_compression_queue
            """,
            )
            or {}
        )
        # The snapshot's ``variants`` field keeps the pre-F-15 contract:
        # a non-negative int that distillation-worker monitoring and the
        # admin dashboard consume as a depth number. A missing
        # ``memory_compressed_variants`` table (pre-v3.1 schema) is
        # indistinguishable from an empty one for monitoring purposes,
        # so it reports 0 here. The ``-1`` absence sentinel is reserved
        # for the dedicated ``get_compressed_variants_count`` ABC read
        # (F-15), which MUST report inability instead of fabricating a
        # zero.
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

        Single SELECT; no write path. Returns ``-1`` when the
        ``memory_compressed_variants`` table is absent (pre-v3.1
        schema) instead of fabricating a zero — the route maps that
        to ``null`` with a reason per the ABC contract.
        """
        return await self._count_compressed_variants(self._conn(tx))


def _recall_window_text(value: datetime) -> str:
    """Render a window bound in the exact textual form SQLite stores.

    SQLite writes ``CURRENT_TIMESTAMP`` and ``isoformat(sep=' ')`` output as
    ``YYYY-MM-DD HH:MM:SS`` (space-separated, UTC, no offset). Formatting the
    bound the same way keeps the range comparison against the raw column —
    no ``strftime`` wrapping — so it stays SARGable and can use an index on
    the timestamp column.

    The bound keeps full microsecond precision, because TEXT comparison is
    lexicographic and a truncated bound would silently move the window edge:
    flooring the lower bound to a whole second admits rows stamped
    microseconds *before* the intended start (``'…:01'`` sorts before
    ``'…:01.123'``), and flooring the upper bound excludes rows stamped
    microseconds *before* the intended end that the half-open window
    ``[start, end)`` must include. A fraction-bearing bound compares against
    every stored precision correctly — a second-precision row at the bound's
    own second sorts before a ``'.500000'`` fraction and after a bare
    ``'…:00'`` — so one format serves whole-second and fractional writers
    alike.

    A zero fraction is dropped, not written as ``'.000000'``: TEXT ordering
    puts ``'…:00'`` *before* ``'…:00.000000'``, so a lower bound rendered
    with a zero fraction would exclude a row stamped exactly at that whole
    second — the very row a ``>=`` bound must admit. Omitting the fraction
    makes a whole-second bound compare equal to the bare stored text, which
    is exactly the instant it names. Exact-window membership is additionally
    re-checked in Python by ``observations_from_rows``.
    """
    utc = value.astimezone(timezone.utc)
    if utc.microsecond:
        return utc.strftime("%Y-%m-%d %H:%M:%S.%f")
    return utc.strftime("%Y-%m-%d %H:%M:%S")


class SqliteKronosRepository(_SqliteRepository, KronosRepository):
    """Bounded recall-series read for KRONOS over SQLite.

    Two stages, one shape: the read prefers the per-recall event log
    (``memory_recall_log``) — one observation per recall, newest first, so
    recalls on different days are never collapsed into one bucket — and
    falls back to the per-memory counters on ``memories`` only when that
    table is absent or empty for the window. The result reports which stage
    served it (``source``).

    Both statements are bounded three ways: namespace, the mandatory
    half-open window, and ``limit + 1`` rows so a hit cap is detectable.
    The window compares the stored timestamp columns directly against
    parameters in SQLite's own storage form — space-separated
    ``YYYY-MM-DD HH:MM:SS`` text at full microsecond precision (a zero
    fraction is omitted, so a whole-second bound compares equal to the bare
    stored text). No function wraps the columns, so the comparison stays
    SARGable and an index on ``recalled_at`` / ``last_recalled_at`` can
    satisfy the range. A fraction-bearing bound brackets fractional-second
    rows correctly (``'…:01.5'`` sorts after ``'…:01'`` and before
    ``'…:02'``), and ``observations_from_rows`` re-checks the exact window
    in Python. Ordering normalises the comparison text so a same-instant
    tie is a true tie: a whole-second stored value (``CURRENT_TIMESTAMP``)
    and a fraction-bearing one (``isoformat``) are the same instant, but raw
    TEXT would order ``'…:01'`` *before* ``'…:01.5'`` — and ``'…:01.10'``
    before ``'…:01.2'`` — which is not the instant ordering the contract
    requires. The sort expression normalises to a fixed-width UTC instant
    text and breaks remaining ties by row id, so a capped read always keeps
    the newest instants and never drops a later-fraction row for an earlier
    one. Non-positive counts are filtered in SQL *before* the cap, so an
    all-zero tail never pushes a real observation past the limit.

    The counter fallback reads ``COALESCE(last_recalled_at, created)``:
    recall bookkeeping is optional on SQLite, so a row without a recall
    instant is attributed to the day it was created, matching the pool-based
    anomaly path's event-day bucketing. That ``COALESCE`` — like the event
    log's ``recalled_at`` — is compared as raw text against a window bound in
    SQLite's storage form; the *range predicate* wraps no column in
    ``strftime``, so a ``last_recalled_at`` range predicate on a
    recall-bearing row is eligible for ``idx_memories_last_recalled_at``.
    (The ``ORDER BY`` does normalise the comparison text — an ordering-only
    expression, never part of the predicate — for the mixed-precision
    instant ordering described above. Rows whose only timestamp is
    ``created`` are evaluated through the ``COALESCE`` branch, which SQLite
    folds into the same scan — an unavoidable cost of the fallback
    semantics, not an index-blocking ``strftime`` call.)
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
        conn = self._conn(tx)
        try:
            table = await _fetch_val(
                conn,
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'memory_recall_log'",
            )
        except Exception:
            table = None
        if not table:
            return None
        # Compare the stored timestamp text directly against bounds rendered
        # in SQLite's own storage form at full precision. No function wraps
        # the column, so the range predicate stays SARGable and an index on
        # ``recalled_at`` can satisfy it; the exact window is re-checked in
        # Python by ``observations_from_rows``.
        #
        # The ORDER BY, by contrast, normalises the comparison text: raw TEXT
        # orders a whole-second stored instant ('…:01') before any
        # fraction-bearing one ('…:01.5'), and '…:01.10' before '…:01.2', so
        # a capped read could drop the newest row. Rendering both sides at a
        # fixed width makes a same-instant tie a true tie, broken by row id.
        # The expression applies only to the sort, never to the predicate.
        rows = await _fetch_all(
            conn,
            "SELECT memory_id, recalled_at, 1 AS recall_count "
            "FROM memory_recall_log "
            "WHERE namespace = ? "
            "AND recalled_at >= ? "
            "AND recalled_at < ? "
            "ORDER BY strftime('%Y-%m-%d %H:%M:%f', recalled_at, "
            "CASE WHEN substr(recalled_at, 20, 1) IN ('-', '+') "
            "OR substr(recalled_at, 19, 1) IN ('Z', 'z') THEN 'utc' ELSE '+00:00' END) DESC, "
            "id DESC "
            "LIMIT ?",
            (namespace, _recall_window_text(start), _recall_window_text(end), cap + 1),
        )
        return rows or None

    async def _read_counter_rows(
        self, tx: Transaction, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row]:
        """The per-memory counter fallback, bounded identically."""
        # Same window comparison as the event read — raw column text against
        # full-precision bounds, predicate SARGable — and the same
        # normalised sort expression so a same-instant tie is a true tie
        # broken by row id rather than a mixed-precision TEXT artefact.
        instant = "COALESCE(last_recalled_at, created)"
        return await _fetch_all(
            self._conn(tx),
            "SELECT id AS memory_id, "
            "COALESCE(last_recalled_at, created) AS recalled_at, "
            "COALESCE(recall_count, 0) AS recall_count "
            "FROM memories "
            "WHERE namespace = ? "
            "AND deleted_at IS NULL "
            "AND COALESCE(recall_count, 0) > 0 "
            "AND COALESCE(last_recalled_at, created) IS NOT NULL "
            f"AND {instant} >= ? "
            f"AND {instant} < ? "
            "ORDER BY strftime('%Y-%m-%d %H:%M:%f', "
            f"{instant}, "
            "CASE WHEN substr(" + instant + ", 20, 1) IN ('-', '+') "
            "OR substr(" + instant + ", 19, 1) IN ('Z', 'z') THEN 'utc' ELSE '+00:00' END) DESC, "
            "id DESC "
            "LIMIT ?",
            (namespace, _recall_window_text(start), _recall_window_text(end), cap + 1),
        )


class SqliteWebhookRepository(_SqliteRepository, WebhookRepository):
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
        await _execute(
            self._conn(tx),
            "INSERT INTO webhook_subscriptions "
            "(id, url, events, secret, description, owner_id, namespace) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (subscription_id, url, json.dumps(list(events)), secret, description, owner_id, namespace),
        )
        row = await _fetch_one(
            self._conn(tx),
            "SELECT id, url, events, description, owner_id, namespace, "
            "created_at AS created, revoked, revoked_at "
            "FROM webhook_subscriptions WHERE id = ?",
            (subscription_id,),
        )
        if row is None:
            raise RuntimeError("SQLite webhook subscription insert returned no row")
        return _sqlite_webhook_subscription(row)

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
        conditions: list[str] = []
        params: list[Any] = []
        if not include_revoked:
            conditions.append("revoked = 0")
        if owner_id is not None:
            conditions.extend(("owner_id = ?", "namespace = ?"))
            params.extend((owner_id, namespace))
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(int(limit))
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT id, url, events, description, owner_id, namespace, "
            "created_at AS created, revoked, revoked_at "
            "FROM webhook_subscriptions"
            f"{where} ORDER BY julianday(created_at) DESC, created_at DESC, id ASC LIMIT ?",
            params,
        )
        return [_sqlite_webhook_subscription(row) for row in rows]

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

        SQLite stores ``created_at`` as TEXT, and the column has been
        populated by more than one writer over time: the schema default
        writes ``CURRENT_TIMESTAMP`` (``YYYY-MM-DD HH:MM:SS``, UTC, no
        offset) while the repository writes ISO-8601 with an explicit
        ``+00:00`` offset. A plain text comparison would order those two
        spellings inconsistently, so the ordering and the keyset both go
        through ``julianday(created_at)`` — the same normalization the
        unbounded listing already uses, which makes the page boundary
        agree with the list order.

        ``julianday()`` truncates to millisecond resolution, so rows
        sharing a millisecond are ordered by the ``id`` tiebreaker. The
        keyset comparison therefore tests ``(created, id)`` as a pair
        and never compares the raw text.

        The listing order is ``created DESC, id ASC``: newest first, and
        *ascending* ``id`` within one instant. "Strictly after the
        cursor" therefore means an older ``created``, or the same
        ``created`` with a *greater* ``id``.

        The cursor bound goes through ``julianday(?)`` inside the SQL
        rather than being pre-converted in Python. SQLite applies the
        column's affinity to a bound parameter differently in ``<`` and
        ``=`` comparisons, so a TEXT-bound cursor made the ``=`` branch
        compare as text while the ``<`` branch compared as a number —
        the two branches then disagreed about the same instant. Letting
        SQLite derive both sides keeps one comparison domain.
        """
        _validate_webhook_scope(owner_id, namespace, "list_subscriptions_page")
        conditions: list[str] = []
        params: list[Any] = []
        if not include_revoked:
            conditions.append("revoked = 0")
        if owner_id is not None:
            conditions.extend(("owner_id = ?", "namespace = ?"))
            params.extend((owner_id, namespace))
        if after is not None:
            # Expanded lexicographic form of "strictly after the cursor"
            # in the listing order ``(created DESC, id ASC)``: an older
            # ``created``, or the same ``created`` with a greater ``id``.
            cursor_ts = _sqlite_webhook_cursor_text(after.created)
            conditions.append(
                "(julianday(created_at) < julianday(?) OR (julianday(created_at) = julianday(?) AND id > ?))"
            )
            params.extend((cursor_ts, cursor_ts, after.id))
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        params.append(int(limit))
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT id, url, events, description, owner_id, namespace, "
            "created_at AS created, revoked, revoked_at "
            "FROM webhook_subscriptions"
            f"{where} ORDER BY julianday(created_at) DESC, id ASC LIMIT ?",
            params,
        )
        return [_sqlite_webhook_subscription(row) for row in rows]

    async def get_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> WebhookSubscriptionRecord | None:
        _validate_webhook_scope(owner_id, namespace, "get_subscription")
        conditions = ["id = ?"]
        params: list[Any] = [subscription_id]
        if owner_id is not None:
            conditions.extend(("owner_id = ?", "namespace = ?"))
            params.extend((owner_id, namespace))
        row = await _fetch_one(
            self._conn(tx),
            "SELECT id, url, events, description, owner_id, namespace, "
            "created_at AS created, revoked, revoked_at "
            "FROM webhook_subscriptions WHERE " + " AND ".join(conditions),
            params,
        )
        return _sqlite_webhook_subscription(row) if row is not None else None

    async def revoke_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> bool:
        _validate_webhook_scope(owner_id, namespace, "revoke_subscription")
        conditions = ["id = ?", "revoked = 0"]
        params: list[Any] = [subscription_id]
        if owner_id is not None:
            conditions.extend(("owner_id = ?", "namespace = ?"))
            params.extend((owner_id, namespace))
        params.append(_now_iso())
        return (
            await _execute_count(
                self._conn(tx),
                "UPDATE webhook_subscriptions SET revoked = 1, revoked_at = ? WHERE " + " AND ".join(conditions),
                (params[-1], *params[:-1]),
            )
            > 0
        )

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
        params: list[Any] = [subscription_id]
        scope = ""
        if owner_id is not None:
            scope = " AND s.owner_id = ? AND s.namespace = ?"
            params.extend((owner_id, namespace))
        params.append(int(limit))
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT d.id, d.subscription_id, d.event_type, d.payload, d.payload_hash, "
            "d.attempt_num, d.status, d.response_status, d.response_body, d.error, "
            "d.scheduled_at, d.delivered_at, d.created_at AS created, "
            "d.status_updated_at, d.superseded, d.lease_token, d.lease_expires_at, "
            "d.writer_revision FROM webhook_deliveries d "
            "JOIN webhook_subscriptions s ON s.id = d.subscription_id "
            "WHERE d.subscription_id = ?"
            f"{scope} ORDER BY julianday(d.created_at) DESC, d.created_at DESC, d.id ASC LIMIT ?",
            params,
        )
        return [_sqlite_webhook_delivery(row) for row in rows]

    async def dispatch_event(
        self,
        tx: Transaction,
        event_type: str,
        payload: dict[str, Any],
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> list[WebhookDeliveryIntent]:
        conn = self._conn(tx)
        conditions = ["revoked = 0"]
        params: list[Any] = []
        if owner_id is not None:
            conditions.append("owner_id = ?")
            params.append(owner_id)
        if namespace is not None:
            conditions.append("namespace = ?")
            params.append(namespace)
        subscriptions = await _fetch_all(
            conn,
            f"SELECT id, events, url, owner_id, namespace FROM webhook_subscriptions WHERE {' AND '.join(conditions)}",
            params,
        )
        body = json.dumps(
            {"event": event_type, "timestamp": _now_iso(), "data": payload},
            separators=(",", ":"),
            sort_keys=True,
        )
        body_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()
        intents: list[WebhookDeliveryIntent] = []
        for sub in subscriptions:
            if event_type not in _json_list(sub["events"]):
                continue
            delivery_id = str(uuid.uuid4())
            await _execute(
                conn,
                "INSERT INTO webhook_deliveries "
                "(id, subscription_id, event_type, payload, payload_hash, status, writer_revision) "
                "VALUES (?, ?, ?, ?, ?, 'pending', ?)",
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

    async def _abandon_owned(
        self,
        conn: Any,
        delivery_id: str,
        lease_token: str,
        now: datetime,
        error: str | None,
        superseded: bool,
        response_status: int | None = None,
        response_body: str | None = None,
        *,
        require_unexpired: bool = False,
        delivered_at: datetime | None = None,
    ) -> bool:
        """Terminalize one owned row while preserving SQLite's fence."""
        expiry_clause = " AND julianday(lease_expires_at) >= julianday(?)" if require_unexpired else ""
        params: list[Any] = [
            1 if superseded else 0,
            response_status,
            response_body,
            error,
            now.isoformat(),
            now.isoformat() if delivered_at is not None else None,
            delivery_id,
            lease_token,
        ]
        if delivered_at is None:
            params.pop(5)
        params.extend((now.isoformat(),) if require_unexpired else ())
        return (
            await _execute_count(
                conn,
                "UPDATE webhook_deliveries SET status = 'abandoned', superseded = ?, "
                "response_status = ?, response_body = ?, error = ?, status_updated_at = ?, "
                + ("delivered_at = ?, " if delivered_at is not None else "")
                + "lease_token = NULL, lease_expires_at = NULL WHERE id = ? "
                "AND lease_token = ? AND status IN ('pending', 'retrying') AND superseded = 0" + expiry_clause,
                tuple(params),
            )
            > 0
        )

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
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = self._conn(tx)
        claim_now = await _sqlite_webhook_clock(conn)
        lease_expires = claim_now + timedelta(seconds=lease_seconds)
        updated = await _execute_count(
            conn,
            "UPDATE webhook_deliveries SET lease_token = ?, lease_expires_at = ?, "
            "status = CASE WHEN status = 'pending' THEN 'retrying' ELSE status END, "
            "status_updated_at = CASE WHEN status = 'pending' THEN ? ELSE status_updated_at END "
            "WHERE id = ? AND julianday(scheduled_at) <= julianday(?) "
            "AND attempt_num <= ? AND superseded = 0 "
            "AND status IN ('pending', 'retrying') "
            "AND (lease_token IS NULL OR julianday(lease_expires_at) < julianday(?)) "
            "AND writer_revision = ? "
            "AND (status = 'pending' OR NOT EXISTS ("
            "SELECT 1 FROM webhook_deliveries newer WHERE "
            "newer.subscription_id = webhook_deliveries.subscription_id "
            "AND newer.event_type = webhook_deliveries.event_type "
            "AND newer.payload_hash = webhook_deliveries.payload_hash "
            "AND newer.attempt_num > webhook_deliveries.attempt_num))",
            (
                lease_token,
                lease_expires.isoformat(),
                claim_now.isoformat(),
                delivery_id,
                claim_now.isoformat(),
                max_attempts,
                claim_now.isoformat(),
                writer_revision,
            ),
        )
        if updated == 0:
            return None
        row = await _fetch_one(conn, _SQLITE_WEBHOOK_CLAIM_SELECT + " WHERE d.id = ?", (delivery_id,))
        if row is None:
            return None
        return _sqlite_webhook_claim(row, lease_token, claim_now)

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
        if limit <= 0:
            return []
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = self._conn(tx)
        claim_now = await _sqlite_webhook_clock(conn)
        lease_expires = claim_now + timedelta(seconds=lease_seconds)
        ids = await _fetch_all(
            conn,
            "SELECT d.id FROM webhook_deliveries d WHERE "
            "julianday(d.scheduled_at) <= julianday(?) AND d.attempt_num <= ? "
            "AND d.status IN ('pending', 'retrying') AND d.superseded = 0 "
            "AND (d.lease_token IS NULL OR julianday(d.lease_expires_at) < julianday(?)) "
            "AND d.writer_revision = ? "
            "AND NOT EXISTS (SELECT 1 FROM webhook_deliveries peer WHERE "
            "peer.subscription_id = d.subscription_id AND peer.event_type = d.event_type "
            "AND peer.payload_hash = d.payload_hash AND peer.status = 'succeeded') "
            "AND (d.status = 'pending' OR NOT EXISTS (SELECT 1 FROM webhook_deliveries newer WHERE "
            "newer.subscription_id = d.subscription_id AND newer.event_type = d.event_type "
            "AND newer.payload_hash = d.payload_hash AND newer.attempt_num > d.attempt_num)) "
            "ORDER BY julianday(d.scheduled_at), julianday(d.created_at), d.id LIMIT ?",
            (claim_now.isoformat(), max_attempts, claim_now.isoformat(), writer_revision, int(limit)),
        )
        claimed: list[WebhookDeliveryClaim] = []
        for row in ids:
            delivery_id = row["id"]
            updated = await _execute_count(
                conn,
                "UPDATE webhook_deliveries SET lease_token = ?, lease_expires_at = ?, "
                "status = CASE WHEN status = 'pending' THEN 'retrying' ELSE status END, "
                "status_updated_at = CASE WHEN status = 'pending' THEN ? ELSE status_updated_at END "
                "WHERE id = ? AND julianday(scheduled_at) <= julianday(?) "
                "AND attempt_num <= ? AND superseded = 0 AND status IN ('pending', 'retrying') "
                "AND (lease_token IS NULL OR julianday(lease_expires_at) < julianday(?)) "
                "AND writer_revision = ?",
                (
                    lease_token,
                    lease_expires.isoformat(),
                    claim_now.isoformat(),
                    delivery_id,
                    claim_now.isoformat(),
                    max_attempts,
                    claim_now.isoformat(),
                    writer_revision,
                ),
            )
            if updated:
                detail = await _fetch_one(conn, _SQLITE_WEBHOOK_CLAIM_SELECT + " WHERE d.id = ?", (delivery_id,))
                if detail is not None:
                    claimed.append(_sqlite_webhook_claim(detail, lease_token, claim_now))
        return claimed

    async def guard_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        conn = self._conn(tx)
        delivery = await _fetch_one(
            conn,
            "SELECT id, subscription_id, event_type, payload_hash, attempt_num FROM webhook_deliveries WHERE id = ?",
            (delivery_id,),
        )
        if delivery is None:
            return False
        now = await _sqlite_webhook_clock(conn)
        live = await _fetch_val(
            conn,
            "SELECT EXISTS (SELECT 1 FROM webhook_deliveries WHERE id = ? "
            "AND lease_token = ? AND julianday(lease_expires_at) > julianday(?) "
            "AND status IN ('pending', 'retrying') AND superseded = 0)",
            (delivery_id, lease_token, now.isoformat()),
        )
        if not live:
            return False
        peer_succeeded = await _fetch_val(
            conn,
            "SELECT EXISTS (SELECT 1 FROM webhook_deliveries peer WHERE "
            "peer.subscription_id = ? AND peer.event_type = ? AND peer.payload_hash = ? "
            "AND peer.status = 'succeeded' AND peer.id <> ?)",
            (delivery["subscription_id"], delivery["event_type"], delivery["payload_hash"], delivery_id),
        )
        if peer_succeeded:
            await self._abandon_owned(conn, delivery_id, lease_token, now, "succeeded-chain-peer-before-send", True)
            return False
        live_successor = await _fetch_val(
            conn,
            "SELECT EXISTS (SELECT 1 FROM webhook_deliveries newer WHERE "
            "newer.subscription_id = ? AND newer.event_type = ? AND newer.payload_hash = ? "
            "AND newer.attempt_num > ? AND newer.status IN ('pending', 'retrying') "
            "AND newer.superseded = 0)",
            (
                delivery["subscription_id"],
                delivery["event_type"],
                delivery["payload_hash"],
                delivery["attempt_num"],
            ),
        )
        if live_successor:
            await self._abandon_owned(conn, delivery_id, lease_token, now, None, True)
            return False
        return True

    async def release_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        conn = self._conn(tx)
        updated = await _execute_count(
            conn,
            "UPDATE webhook_deliveries SET lease_token = NULL, lease_expires_at = NULL "
            "WHERE id = ? AND lease_token = ?",
            (delivery_id, lease_token),
        )
        if not updated:
            return False
        row = await _fetch_one(
            conn,
            "SELECT status, superseded FROM webhook_deliveries WHERE id = ?",
            (delivery_id,),
        )
        return row is not None and row["status"] in ("pending", "retrying") and not row["superseded"]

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

        conn = self._conn(tx)
        delivery = await _fetch_one(
            conn,
            "SELECT d.id, d.subscription_id, d.event_type, d.payload, d.payload_hash, "
            "d.attempt_num, d.status, s.revoked FROM webhook_deliveries d "
            "JOIN webhook_subscriptions s ON s.id = d.subscription_id WHERE d.id = ?",
            (delivery_id,),
        )
        if delivery is None:
            return WebhookFinalizationResult(applied=False)
        now = await _sqlite_webhook_clock(conn)
        chain = (
            delivery["subscription_id"],
            delivery["event_type"],
            delivery["payload_hash"],
        )

        if outcome.succeeded:
            peer_succeeded = await _fetch_val(
                conn,
                "SELECT EXISTS (SELECT 1 FROM webhook_deliveries peer WHERE "
                "peer.subscription_id = ? AND peer.event_type = ? AND peer.payload_hash = ? "
                "AND peer.status = 'succeeded' AND peer.id <> ?)",
                (*chain, delivery_id),
            )
            if peer_succeeded:
                applied = await self._abandon_owned(
                    conn,
                    delivery_id,
                    lease_token,
                    now,
                    outcome.error,
                    True,
                    outcome.response_status,
                    outcome.response_body,
                )
                return WebhookFinalizationResult(applied=applied, status="abandoned")
            updated = await _execute_count(
                conn,
                "UPDATE webhook_deliveries SET status = 'succeeded', superseded = 0, "
                "response_status = ?, response_body = ?, error = NULL, delivered_at = ?, "
                "status_updated_at = ?, lease_token = NULL, lease_expires_at = NULL "
                "WHERE id = ? AND lease_token = ? AND status IN ('pending', 'retrying') "
                "AND superseded = 0",
                (
                    outcome.response_status,
                    outcome.response_body,
                    now.isoformat(),
                    now.isoformat(),
                    delivery_id,
                    lease_token,
                ),
            )
            if not updated:
                abandoned = await self._abandon_owned(
                    conn,
                    delivery_id,
                    lease_token,
                    now,
                    outcome.error,
                    True,
                    outcome.response_status,
                    outcome.response_body,
                )
                if abandoned:
                    return WebhookFinalizationResult(applied=True, status="abandoned")
                await _execute(
                    conn,
                    "UPDATE webhook_deliveries SET lease_token = NULL, lease_expires_at = NULL "
                    "WHERE id = ? AND lease_token = ?",
                    (delivery_id, lease_token),
                )
                return WebhookFinalizationResult(applied=False)
            successors = await _fetch_all(
                conn,
                "SELECT id FROM webhook_deliveries WHERE subscription_id = ? AND event_type = ? "
                "AND payload_hash = ? AND attempt_num > ? AND status IN ('pending', 'retrying') "
                "AND superseded = 0 AND (lease_token IS NULL OR julianday(lease_expires_at) < julianday(?))",
                (*chain, delivery["attempt_num"], now.isoformat()),
            )
            for successor in successors:
                await _execute(
                    conn,
                    "UPDATE webhook_deliveries SET status = 'abandoned', superseded = 1, "
                    "status_updated_at = ?, lease_token = NULL, lease_expires_at = NULL "
                    "WHERE id = ? AND status IN ('pending', 'retrying') AND superseded = 0 "
                    "AND (lease_token IS NULL OR julianday(lease_expires_at) < julianday(?))",
                    (now.isoformat(), successor["id"], now.isoformat()),
                )
            return WebhookFinalizationResult(applied=True, status="succeeded")

        if delivery["revoked"]:
            applied = await self._abandon_owned(
                conn,
                delivery_id,
                lease_token,
                now,
                "subscription revoked",
                False,
                outcome.response_status,
                outcome.response_body,
                require_unexpired=True,
                delivered_at=now,
            )
            return WebhookFinalizationResult(applied=applied, status="abandoned" if applied else None)

        peer_succeeded = await _fetch_val(
            conn,
            "SELECT EXISTS (SELECT 1 FROM webhook_deliveries peer WHERE "
            "peer.subscription_id = ? AND peer.event_type = ? AND peer.payload_hash = ? "
            "AND peer.status = 'succeeded' AND peer.id <> ?)",
            (*chain, delivery_id),
        )
        if peer_succeeded:
            applied = await self._abandon_owned(
                conn,
                delivery_id,
                lease_token,
                now,
                outcome.error,
                True,
                outcome.response_status,
                outcome.response_body,
                require_unexpired=True,
            )
            return WebhookFinalizationResult(applied=applied, status="abandoned")

        next_attempt = int(delivery["attempt_num"]) + 1
        if next_attempt > max_attempts:
            applied = await self._abandon_owned(
                conn,
                delivery_id,
                lease_token,
                now,
                outcome.error,
                False,
                outcome.response_status,
                outcome.response_body,
                require_unexpired=True,
                delivered_at=now,
            )
            return WebhookFinalizationResult(applied=applied, status="abandoned" if applied else None)

        successor_exists = await _fetch_val(
            conn,
            "SELECT EXISTS (SELECT 1 FROM webhook_deliveries newer WHERE "
            "newer.subscription_id = ? AND newer.event_type = ? AND newer.payload_hash = ? "
            "AND newer.attempt_num > ?)",
            (*chain, delivery["attempt_num"]),
        )
        applied = await self._abandon_owned(
            conn,
            delivery_id,
            lease_token,
            now,
            outcome.error,
            True,
            outcome.response_status,
            outcome.response_body,
            require_unexpired=True,
        )
        if not applied:
            return WebhookFinalizationResult(applied=False)
        successor_id: str | None = None
        if not successor_exists:
            scheduled_at = now + timedelta(seconds=backoff_list[int(delivery["attempt_num"]) - 1])
            candidate_id = str(uuid.uuid4())
            await _execute(
                conn,
                "INSERT OR IGNORE INTO webhook_deliveries "
                "(id, subscription_id, event_type, payload, payload_hash, attempt_num, "
                "status, scheduled_at, writer_revision, status_updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)",
                (
                    candidate_id,
                    delivery["subscription_id"],
                    delivery["event_type"],
                    delivery["payload"],
                    delivery["payload_hash"],
                    next_attempt,
                    scheduled_at.isoformat(),
                    webhook_constants.NEW_CODE_WRITER_REVISION,
                    now.isoformat(),
                ),
            )
            inserted = await _fetch_val(
                conn,
                "SELECT id FROM webhook_deliveries WHERE subscription_id = ? AND event_type = ? "
                "AND payload_hash = ? AND attempt_num = ? AND status IN ('pending', 'retrying') "
                "AND superseded = 0",
                (*chain, next_attempt),
            )
            successor_id = str(inserted) if inserted is not None else None
        return WebhookFinalizationResult(applied=True, status="abandoned", successor_delivery_id=successor_id)

    async def store_delivery_response_body(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        response_body: str,
    ) -> bool:
        return (
            await _execute_count(
                self._conn(tx),
                "UPDATE webhook_deliveries SET response_body = ? WHERE id = ?",
                (response_body, delivery_id),
            )
            > 0
        )

    async def repair_delivery_chains(self, tx: Transaction) -> int:
        now = await _sqlite_webhook_clock(self._conn(tx))
        return await _execute_count(
            self._conn(tx),
            "UPDATE webhook_deliveries AS d SET status = 'abandoned', superseded = 1, "
            "status_updated_at = ?, lease_token = NULL, lease_expires_at = NULL "
            "WHERE d.status IN ('pending', 'retrying') AND d.superseded = 0 "
            "AND (d.lease_token IS NULL OR julianday(d.lease_expires_at) < julianday(?)) "
            "AND (EXISTS (SELECT 1 FROM webhook_deliveries newer WHERE "
            "newer.subscription_id = d.subscription_id AND newer.event_type = d.event_type "
            "AND newer.payload_hash = d.payload_hash AND newer.attempt_num > d.attempt_num) "
            "OR EXISTS (SELECT 1 FROM webhook_deliveries peer WHERE "
            "peer.subscription_id = d.subscription_id AND peer.event_type = d.event_type "
            "AND peer.payload_hash = d.payload_hash AND peer.status = 'succeeded'))",
            (now.isoformat(), now.isoformat()),
        )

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
        if subscription_id is None:
            return await _fetch_all(self._conn(tx), "SELECT * FROM webhook_deliveries ORDER BY created_at ASC, id ASC")
        return await _fetch_all(
            self._conn(tx),
            "SELECT * FROM webhook_deliveries WHERE subscription_id = ? ORDER BY created_at ASC, id ASC",
            (subscription_id,),
        )


_SQLITE_WEBHOOK_CLAIM_SELECT = (
    "SELECT d.id, d.subscription_id, d.event_type, d.payload, d.payload_hash, "
    "d.attempt_num, d.status, d.response_status, d.response_body, d.error, "
    "d.scheduled_at, d.delivered_at, d.created_at AS created, d.status_updated_at, "
    "d.superseded, d.lease_token, d.lease_expires_at, d.writer_revision, "
    "s.url, s.secret, s.revoked, s.owner_id, s.namespace "
    "FROM webhook_deliveries d JOIN webhook_subscriptions s ON s.id = d.subscription_id"
)


def _validate_webhook_scope(owner_id: str | None, namespace: str | None, method: str) -> None:
    if (owner_id is None) != (namespace is None):
        raise ValueError(
            f"{method} requires both owner_id and namespace to be set, or both to be None for a root/operator view"
        )


async def _sqlite_webhook_clock(conn: Any) -> datetime:
    value = await _fetch_val(conn, "SELECT strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now')")
    return _sqlite_webhook_datetime(value)


def _sqlite_webhook_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip().replace("Z", "+00:00")
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _sqlite_webhook_cursor_text(value: Any) -> str:
    """Render a webhook listing cursor position as a SQLite-comparable text.

    The cursor position arrives either as a ``datetime`` (the value the
    row mapper returns) or as the raw column text (a row that was read
    straight from the table). Both must compare equal to the stored
    ``created_at`` under ``julianday()``, so the position is normalized
    to a canonical UTC ISO-8601 string first — ``julianday()`` parses
    that spelling and the ``+00:00`` offset keeps it on the same instant
    as the ``CURRENT_TIMESTAMP`` spelling the schema default writes.
    """
    if isinstance(value, datetime):
        parsed = value
    else:
        text = str(value).strip().replace("Z", "+00:00")
        parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


def _sqlite_webhook_subscription(row: Any) -> WebhookSubscriptionRecord:
    events = _json_list(row["events"])
    return WebhookSubscriptionRecord(
        id=str(row["id"]),
        url=row["url"],
        events=tuple(str(event) for event in events),
        # FB1008: ``description`` must map for every row type the mapper
        # receives — live SQLite queries return ``dict`` rows, but
        # ``sqlite3.Row`` objects support ``row["col"]`` access just the
        # same (a genuinely absent column yields ``None``). The old
        # ``isinstance(row, dict)`` guard dropped the value for Row inputs,
        # breaking parity with postgres/mysql/oracle, which read the column
        # regardless of row type.
        description=(row.get("description") if isinstance(row, dict) else row["description"]),
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        created=_sqlite_webhook_datetime(row["created"]),
        revoked=bool(row["revoked"]),
        revoked_at=(_sqlite_webhook_datetime(row["revoked_at"]) if row["revoked_at"] is not None else None),
    )


def _sqlite_webhook_delivery(row: Any) -> WebhookDeliveryRecord:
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
        status=status,
        response_status=row["response_status"],
        response_body=row["response_body"],
        error=row["error"],
        scheduled_at=_sqlite_webhook_datetime(row["scheduled_at"]),
        delivered_at=(_sqlite_webhook_datetime(row["delivered_at"]) if row["delivered_at"] is not None else None),
        created=_sqlite_webhook_datetime(row["created"]),
        status_updated_at=_sqlite_webhook_datetime(row["status_updated_at"]),
        superseded=bool(row["superseded"]),
        lease_token=str(row["lease_token"]) if row["lease_token"] is not None else None,
        lease_expires_at=(
            _sqlite_webhook_datetime(row["lease_expires_at"]) if row["lease_expires_at"] is not None else None
        ),
        writer_revision=int(row["writer_revision"] or 0),
    )


def _sqlite_webhook_claim(
    row: Any,
    lease_token: str,
    claim_now: datetime,
) -> WebhookDeliveryClaim:
    row_token = row["lease_token"]
    if row_token is not None and str(row_token) != lease_token:
        raise ValueError("lease_token returned by SQLite does not match caller-supplied token")
    delivery = _sqlite_webhook_delivery(row)
    return WebhookDeliveryClaim(
        delivery=delivery,
        lease_token=lease_token,
        lease_expires_at=_sqlite_webhook_datetime(row["lease_expires_at"]),
        claim_db_now=claim_now,
        url=row["url"],
        secret=row["secret"] or "",
        subscription_revoked=bool(row["revoked"]),
        owner_id=row["owner_id"],
        namespace=row["namespace"],
    )


class SqliteConsultationAuditRepository(_SqliteRepository, ConsultationAuditRepository):
    async def fetch_recommended_model(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        from mnemos.core.recommendation import choose_recommended_model

        rows = await _fetch_all(
            self._conn(tx),
            "SELECT provider, model_id, display_name, input_cost_per_mtok, output_cost_per_mtok, "
            "capabilities, graeae_weight, context_window "
            "FROM model_registry WHERE available = 1 AND deprecated = 0",
        )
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
        row = await _fetch_one(
            self._conn(tx),
            "SELECT provider FROM model_registry WHERE model_id = ? AND available = 1 AND deprecated = 0",
            (model,),
        )
        if row is not None:
            return row["provider"]
        if "/" not in model:
            return None
        head, tail = model.split("/", 1)
        row = await _fetch_one(
            self._conn(tx),
            "SELECT provider FROM model_registry WHERE provider = ? AND model_id = ? "
            "AND available = 1 AND deprecated = 0",
            (head, tail),
        )
        return row["provider"] if row is not None else None

    async def fetch_available_models(self, tx: Transaction) -> list[Row]:
        return await _fetch_all(
            self._conn(tx),
            "SELECT provider, model_id, display_name FROM model_registry "
            "WHERE available = 1 AND deprecated = 0 "
            "ORDER BY graeae_weight IS NULL, graeae_weight DESC, model_id ASC",
        )

    async def fetch_model_provider(self, tx: Transaction, model_id: str) -> str | None:
        # Null-with-reason contract (ABC): a missing row or a failed query
        # both report None with a logged reason; only Postgres raises.
        try:
            row = await _fetch_one(
                self._conn(tx),
                "SELECT provider FROM model_registry WHERE model_id = ? AND available = 1 AND deprecated = 0 LIMIT 1",
                (model_id,),
            )
        except (sqlite3.Error, OSError) as exc:
            logger.warning("[/v1/models/%s] registry lookup failed: %s", model_id, exc)
            return None
        return row["provider"] if row is not None else None


class SqliteModelRegistryRepository(_SqliteRepository, ModelRegistryRepository):
    """SQLite implementation of the model-registry contract (phase 1.5).

    This is the CI reference implementation. Postgres, Oracle, DB2, MySQL and
    MariaDB do not implement the ABC yet; their repository classes carry
    ``backend_name`` and raise :class:`ModelRegistryNotSupported` naming
    themselves and ``phase 2``.

    Conventions pinned here (the contract suite asserts all of them):

    * ``NULL`` means unpriced. Every read returns ``None`` for an absent price
      and never coerces to ``0``; ``upsert_price`` stores ``None`` as SQL
      ``NULL``.
    * Observations are per FIELD (``model_field_obs``), not per row.
    * Price rows live in ``model_prices`` keyed by
      (provider, model_id, pricing_model, band).
    * ``curated_routing`` is append-only and version-numbered.
    * ``export_snapshot`` canonicalises rows before they are returned and
      ``snapshot_digest`` hashes exactly that document, so both are independent
      of insertion order and of physical column layout.
    * A model is priced when ANY of the three price columns is ``NOT NULL``.
      ``price_cached`` counts: a cache-only price row (``price_in``/``price_out``
      unknown) is still a known price, and reading it as unpriced was the
      defect this predicate exists to prevent.
    """

    backend_name = "sqlite"

    # Canonical export order: (provider, model_id) for models and prices,
    # (provider, model_id, benchmark) for benchmarks. See ``export_snapshot``.
    _MODEL_ORDER = " ORDER BY provider ASC, model_id ASC"
    _PRICE_ORDER = " ORDER BY provider ASC, model_id ASC, pricing_model ASC, band ASC"
    _BENCH_ORDER = " ORDER BY provider ASC, model_id ASC, benchmark ASC"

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

    @staticmethod
    def _normalise_alias_candidate(value: str) -> str:
        return re.sub(r"[^a-z0-9]", "", value.lower())

    @staticmethod
    def _row_to_model(row: Row) -> ModelRecord:
        caps_raw = row.get("capabilities")
        if isinstance(caps_raw, str):
            try:
                parsed = json.loads(caps_raw)
            except (TypeError, ValueError):
                parsed = []
            capabilities = tuple(str(c) for c in parsed) if isinstance(parsed, list) else ()
        elif isinstance(caps_raw, (list, tuple)):
            capabilities = tuple(str(c) for c in caps_raw)
        else:
            capabilities = ()

        def _price(column: str) -> float | None:
            # NULL stays None: ``0.0`` is a distinct, meaningful value.
            value = row.get(column)
            return None if value is None else float(value)

        return ModelRecord(
            provider=str(row["provider"]),
            model_id=str(row["model_id"]),
            display_name=row.get("display_name"),
            family=row.get("family"),
            context_window=None if row.get("context_window") is None else int(row["context_window"]),
            max_output_tokens=(None if row.get("max_output_tokens") is None else int(row["max_output_tokens"])),
            capabilities=capabilities,
            price_in=_price("price_in"),
            price_out=_price("price_out"),
            price_cached=_price("price_cached"),
            pricing_model=row.get("pricing_model") or "unknown",
            band=row.get("band") or "standard",
            available=bool(row.get("available", 1)),
            deprecated=bool(row.get("deprecated", 0)),
            alias_of=row.get("alias_of"),
            price_updated_at=row.get("price_updated_at"),
        )

    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        conn = self._conn(tx)
        existing = await _fetch_one(
            conn,
            "SELECT provider FROM model_registry WHERE provider = ? AND model_id = ?",
            (model.provider, model.model_id),
        )
        caps_json = json.dumps(list(model.capabilities))
        if existing is None:
            await _execute(
                conn,
                # The legacy NOT NULL columns ``input_cost_per_mtok`` /
                # ``output_cost_per_mtok`` are deliberately NOT in this column
                # list. They are not part of the ABC contract and are never
                # read by it (reads go through price_* below). Omitting them
                # lets the table's own ``DEFAULT 0`` fill them, so the
                # repository never asserts a price it does not have — writing
                # an explicit 0 here would look like "this model is free".
                # The authoritative price columns (price_in/price_out/
                # price_cached) stay NULL until ``upsert_price`` sets them.
                "INSERT INTO model_registry "
                "(provider, model_id, display_name, family, capabilities, "
                "context_window, max_output_tokens, pricing_model, band, "
                "available, deprecated, alias_of, last_synced) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)",
                (
                    model.provider,
                    model.model_id,
                    model.display_name,
                    model.family,
                    caps_json,
                    model.context_window,
                    model.max_output_tokens,
                    self._validate_pricing_model(model.pricing_model),
                    self._validate_band(model.band),
                    1 if model.available else 0,
                    1 if model.deprecated else 0,
                    model.alias_of,
                ),
            )
            return True
        # Update: never overwrite alias_of with NULL, and never touch prices
        # (upsert_price owns those).
        await _execute(
            conn,
            "UPDATE model_registry SET display_name = ?, family = ?, capabilities = ?, "
            "context_window = COALESCE(?, context_window), "
            "max_output_tokens = COALESCE(?, max_output_tokens), "
            "available = ?, deprecated = ?, "
            "alias_of = COALESCE(?, alias_of), "
            "last_synced = CURRENT_TIMESTAMP "
            "WHERE provider = ? AND model_id = ?",
            (
                model.display_name,
                model.family,
                caps_json,
                model.context_window,
                model.max_output_tokens,
                1 if model.available else 0,
                1 if model.deprecated else 0,
                model.alias_of,
                model.provider,
                model.model_id,
            ),
        )
        return False

    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        conn = self._conn(tx)
        # Alias rows are registry rows too, but they are not "models" for
        # catalog purposes — list_models never surfaces them.
        where: list[str] = ["alias_of IS NULL"]
        params: list[Any] = []
        if filters is not None:
            if filters.provider is not None:
                where.append("provider = ?")
                params.append(filters.provider)
            if filters.family is not None:
                where.append("family = ?")
                params.append(filters.family)
            if filters.available is not None:
                where.append("available = ?")
                params.append(1 if filters.available else 0)
            if filters.deprecated is not None:
                where.append("deprecated = ?")
                params.append(1 if filters.deprecated else 0)
            if filters.priced is not None:
                priced_sql = _PRICED_SQL
                where.append(priced_sql if filters.priced else f"NOT {priced_sql}")
        sql = "SELECT * FROM model_registry WHERE " + " AND ".join(where)
        sql += self._MODEL_ORDER
        rows = await _fetch_all(conn, sql, tuple(params))
        models = [self._row_to_model(row) for row in rows]
        if filters is not None and filters.capability is not None:
            models = [m for m in models if filters.capability in m.capabilities]
        return models

    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        row = await _fetch_one(
            self._conn(tx),
            "SELECT * FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, model_id),
        )
        return None if row is None else self._row_to_model(row)

    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        if alias == target_model_id:
            raise ValueError(f"alias {alias!r} may not point at itself")
        conn = self._conn(tx)
        target = await _fetch_one(
            conn,
            "SELECT provider, model_id, alias_of FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, target_model_id),
        )
        if target is None:
            raise ValueError(
                f"alias {alias!r}: target model {target_model_id!r} does not exist in provider {provider!r}"
            )
        if target.get("alias_of"):
            raise ValueError(
                f"alias {alias!r}: target {target_model_id!r} is itself an alias "
                f"(-> {target['alias_of']!r}); aliases resolve one hop only"
            )
        # Lookalike rejection: an alias that differs from a real id (or an
        # existing alias) only in case or separator is ambiguous, so refuse it
        # rather than let two "same-looking" names resolve differently.
        wanted = self._normalise_alias_candidate(alias)
        siblings = await _fetch_all(
            conn,
            "SELECT model_id, alias_of FROM model_registry WHERE provider = ?",
            (provider,),
        )
        for row in siblings:
            if row["model_id"] == alias:
                raise ValueError(f"alias {alias!r} collides with an existing model id")
            if row.get("alias_of") == alias:
                # Re-pointing the same alias is allowed.
                continue
            for candidate in (row["model_id"], row.get("alias_of")):
                if not candidate or candidate == alias:
                    continue
                if self._normalise_alias_candidate(str(candidate)) == wanted:
                    raise ValueError(
                        f"alias {alias!r} is a lookalike of existing id {candidate!r} "
                        f"(same after case/separator normalisation)"
                    )
        # An alias is itself a registry row whose model_id is the alias and
        # whose alias_of names the target. The unique index on
        # (provider, alias_of) plus this pre-check make duplicates impossible.
        existing = await _fetch_one(
            conn,
            "SELECT provider FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, alias),
        )
        if existing is None:
            await _execute(
                conn,
                "INSERT INTO model_registry "
                "(provider, model_id, display_name, capabilities, pricing_model, band, "
                "available, deprecated, alias_of, last_synced) "
                "VALUES (?, ?, ?, '[]', 'unknown', 'standard', 1, 0, ?, CURRENT_TIMESTAMP)",
                (provider, alias, alias, target_model_id),
            )
        else:
            await _execute(
                conn,
                "UPDATE model_registry SET alias_of = ? WHERE provider = ? AND model_id = ?",
                (target_model_id, provider, alias),
            )

    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        conn = self._conn(tx)
        row = await _fetch_one(
            conn,
            "SELECT alias_of FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, alias),
        )
        if row is None:
            return None
        target_id = row.get("alias_of")
        if target_id is None:
            # Not an alias: a real id resolves to itself.
            direct = await _fetch_one(
                conn,
                "SELECT * FROM model_registry WHERE provider = ? AND model_id = ?",
                (provider, alias),
            )
            return None if direct is None else self._row_to_model(direct)
        target = await _fetch_one(
            conn,
            "SELECT * FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, target_id),
        )
        return None if target is None else self._row_to_model(target)

    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        self._validate_pricing_model(band.pricing_model)
        self._validate_band(band.band)
        conn = self._conn(tx)
        await _execute(
            conn,
            "INSERT INTO model_prices "
            "(provider, model_id, pricing_model, band, price_in, price_out, price_cached, observed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, COALESCE(?, CURRENT_TIMESTAMP)) "
            "ON CONFLICT (provider, model_id, pricing_model, band) DO UPDATE SET "
            "price_in = excluded.price_in, price_out = excluded.price_out, "
            "price_cached = excluded.price_cached, observed_at = excluded.observed_at",
            (
                band.provider,
                band.model_id,
                band.pricing_model,
                band.band,
                band.price_in,
                band.price_out,
                band.price_cached,
                band.observed_at,
            ),
        )
        # The model row mirrors its standard band in the legacy price columns;
        # this is what the existing GET /v1/models and recommendation paths
        # read. Rules that keep the contract's NULL-vs-0 distinction honest:
        #
        # * only ``band == 'standard'`` mirrors, so peak/off-peak rows never
        #   overwrite the headline price;
        # * a ``payg`` row is authoritative: it always applies, and it wins
        #   over every other pricing model (a model can be both API-priced and
        #   free-tier eligible);
        # * any other pricing model only fills in a row that carries no price
        #   yet. It must NOT displace a price someone else already mirrored --
        #   otherwise a later ``subscription`` row would silently clobber the
        #   ``free_tier``/``local`` 0.0 that says the model is free;
        # * a row with no prices at all (``unknown``) mirrors nothing, so an
        #   unpriced model stays NULL and never looks free.
        #
        # The guard is therefore: payg always, OR (not already priced). The
        # "already priced" test reads the row being updated, which is why the
        # three IS NULL checks are ANDed together and ANDed with the non-payg
        # branch -- an OR there would let any non-payg row through.
        carries_price = band.price_in is not None or band.price_out is not None or band.price_cached is not None
        if band.band == "standard" and carries_price:
            await _execute(
                conn,
                "UPDATE model_registry SET price_in = ?, price_out = ?, price_cached = ?, "
                "price_updated_at = COALESCE(?, CURRENT_TIMESTAMP), "
                "pricing_model = ?, band = ? "
                "WHERE provider = ? AND model_id = ? "
                "AND (? = 'payg' OR ("
                "price_in IS NULL AND price_out IS NULL AND price_cached IS NULL"
                "))",
                (
                    band.price_in,
                    band.price_out,
                    band.price_cached,
                    band.observed_at,
                    band.pricing_model,
                    band.band,
                    band.provider,
                    band.model_id,
                    band.pricing_model,
                ),
            )

    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        await _execute(
            self._conn(tx),
            "INSERT INTO model_field_obs (provider, model_id, field, value, source, fetched_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (provider, model_id, field) DO UPDATE SET "
            "value = excluded.value, source = excluded.source, fetched_at = excluded.fetched_at",
            (obs.provider, obs.model_id, obs.field, obs.value, obs.source, obs.fetched_at),
        )

    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        conn = self._conn(tx)
        model_row = await _fetch_one(
            conn,
            "SELECT * FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, model_id),
        )
        if model_row is None:
            return None
        sql = "SELECT field, value, source, fetched_at FROM model_field_obs WHERE provider = ? AND model_id = ?"
        params: tuple[Any, ...] = (provider, model_id)
        if authoritative_source is not None:
            sql += " AND source = ?"
            params = (provider, model_id, authoritative_source)
        observations = await _fetch_all(conn, sql, params)

        updates: dict[str, Any] = {}
        for obs in observations:
            field_name = obs["field"]
            if field_name not in _MODEL_FIELD_TYPES:
                continue
            updates[field_name] = _coerce_field_value(field_name, obs["value"])
        if updates:
            assignments = ", ".join(f"{column} = ?" for column in updates)
            await _execute(
                conn,
                f"UPDATE model_registry SET {assignments} WHERE provider = ? AND model_id = ?",
                (*updates.values(), provider, model_id),
            )
        merged = await _fetch_one(
            conn,
            "SELECT * FROM model_registry WHERE provider = ? AND model_id = ?",
            (provider, model_id),
        )
        assert merged is not None
        return self._row_to_model(merged)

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
        await _execute(
            self._conn(tx),
            "INSERT INTO model_benchmarks (provider, model_id, benchmark, score, source, fetched_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT (provider, model_id, benchmark) DO UPDATE SET "
            "score = excluded.score, source = excluded.source, fetched_at = excluded.fetched_at",
            (provider, model_id, benchmark, score, source, fetched_at),
        )

    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        row = await _fetch_one(
            self._conn(tx),
            "SELECT version, rules, note, created_at FROM curated_routing ORDER BY version DESC LIMIT 1",
        )
        if row is None:
            return None
        rules_raw = row.get("rules")
        try:
            parsed = json.loads(rules_raw) if isinstance(rules_raw, str) else (rules_raw or [])
        except (TypeError, ValueError):
            parsed = []
        rules = tuple(dict(rule) for rule in parsed if isinstance(rule, Mapping))
        return CuratedRouting(
            version=int(row["version"]),
            rules=rules,
            created_at=str(row["created_at"]),
            note=row.get("note"),
        )

    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        conn = self._conn(tx)
        current = await _fetch_val(conn, "SELECT MAX(version) FROM curated_routing")
        next_version = (int(current) if current is not None else 0) + 1
        payload = json.dumps([dict(rule) for rule in rules], sort_keys=True, separators=(",", ":"))
        await _execute(
            conn,
            "INSERT INTO curated_routing (version, rules, note, created_at) VALUES (?, ?, ?, CURRENT_TIMESTAMP)",
            (next_version, payload, note),
        )
        row = await _fetch_one(
            conn,
            "SELECT version, rules, note, created_at FROM curated_routing WHERE version = ?",
            (next_version,),
        )
        assert row is not None
        return CuratedRouting(
            version=int(row["version"]),
            rules=tuple(dict(rule) for rule in json.loads(row["rules"])),
            created_at=str(row["created_at"]),
            note=row.get("note"),
        )

    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        await _execute(
            self._conn(tx),
            "INSERT INTO model_registry_sync_log "
            "(provider, models_seen, models_upserted, status, error, synced_at, "
            "models_found, models_added, models_updated, models_deprecated, duration_ms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                entry.provider,
                entry.models_found,
                entry.models_added + entry.models_updated,
                "error" if entry.error else "ok",
                entry.error,
                entry.synced_at,
                entry.models_found,
                entry.models_added,
                entry.models_updated,
                entry.models_deprecated,
                entry.duration_ms,
            ),
        )

    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        """Canonical export document for the registry's logical contents.

        Rows are canonicalised into fixed key order with ``repr``-stable
        scalars, so the document is identical for the same inputs regardless
        of insert order, table layout, or backend. Floats go through ``repr``
        (shortest round-trip form) so an identical ``0.000001`` on every
        backend encodes identically. Row ordering comes from
        ``self._MODEL_ORDER`` / ``_PRICE_ORDER`` / ``_BENCH_ORDER``, which sort
        on the logical key of each row.
        """
        conn = self._conn(tx)
        # Alias rows are pointers, not models: they must not contribute to the
        # digest or any count, or adding an alias would change the export hash
        # and inflate model_count.
        models = await _fetch_all(conn, "SELECT * FROM model_registry WHERE alias_of IS NULL" + self._MODEL_ORDER)
        prices = await _fetch_all(conn, "SELECT * FROM model_prices" + self._PRICE_ORDER)
        benchmarks = await _fetch_all(conn, "SELECT * FROM model_benchmarks" + self._BENCH_ORDER)
        curated_version = await _fetch_val(conn, "SELECT MAX(version) FROM curated_routing")

        canonical_models = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "display_name": row.get("display_name"),
                "family": row.get("family"),
                "context_window": row.get("context_window"),
                "max_output_tokens": row.get("max_output_tokens"),
                "capabilities": sorted(json.loads(row["capabilities"]) if row.get("capabilities") else []),
                "price_in": _canonical_number(row.get("price_in")),
                "price_out": _canonical_number(row.get("price_out")),
                "price_cached": _canonical_number(row.get("price_cached")),
                "pricing_model": row.get("pricing_model") or "unknown",
                "band": row.get("band") or "standard",
                "available": bool(row.get("available", 1)),
                "deprecated": bool(row.get("deprecated", 0)),
                "alias_of": row.get("alias_of"),
            }
            for row in models
        ]
        canonical_prices = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "pricing_model": str(row["pricing_model"]),
                "band": str(row["band"]),
                "price_in": _canonical_number(row.get("price_in")),
                "price_out": _canonical_number(row.get("price_out")),
                "price_cached": _canonical_number(row.get("price_cached")),
            }
            for row in prices
        ]
        canonical_benchmarks = [
            {
                "provider": str(row["provider"]),
                "model_id": str(row["model_id"]),
                "benchmark": str(row["benchmark"]),
                "score": _canonical_number(row.get("score")),
            }
            for row in benchmarks
        ]
        payload = {
            "models": canonical_models,
            "prices": canonical_prices,
            "benchmarks": canonical_benchmarks,
            "curated_version": int(curated_version) if curated_version is not None else 0,
        }
        return payload

    async def snapshot_digest(self, tx: Transaction) -> str:
        """Stable SHA-256 over :meth:`export_snapshot`'s canonical encoding.

        The digest is derived from the exported document rather than assembled
        separately, so an export and its digest can never disagree.
        """
        payload = await self.export_snapshot(tx)
        return model_registry_snapshot_digest(payload)

    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        conn = self._conn(tx)
        # Count models, not alias rows: an alias is a pointer to a model, so
        # including it would inflate model_count and make
        # priced + unpriced == model_count meaningless.
        model_count = int(await _fetch_val(conn, "SELECT COUNT(*) FROM model_registry WHERE alias_of IS NULL") or 0)
        priced_count = int(
            await _fetch_val(
                conn,
                f"SELECT COUNT(*) FROM model_registry WHERE alias_of IS NULL AND {_PRICED_SQL}",
            )
            or 0
        )
        curated_version = int(await _fetch_val(conn, "SELECT MAX(version) FROM curated_routing") or 0)
        last_sync_at = await _fetch_val(conn, "SELECT MAX(synced_at) FROM model_registry_sync_log")
        return ModelRegistryHealth(
            backend=self.backend_name,
            model_count=model_count,
            priced_count=priced_count,
            # unpriced + priced == model_count: NULL and 0 are distinct, so a
            # free (0.0) model counts as priced.
            unpriced_count=model_count - priced_count,
            curated_version=curated_version,
            last_sync_at=last_sync_at,
        )

    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        await _execute(
            self._conn(tx),
            "INSERT INTO model_registry_health "
            "(backend, model_count, priced_count, unpriced_count, curated_version, last_sync_at, recorded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP) "
            "ON CONFLICT (backend) DO UPDATE SET "
            "model_count = excluded.model_count, priced_count = excluded.priced_count, "
            "unpriced_count = excluded.unpriced_count, curated_version = excluded.curated_version, "
            "last_sync_at = excluded.last_sync_at, recorded_at = CURRENT_TIMESTAMP",
            (
                health.backend,
                health.model_count,
                health.priced_count,
                health.unpriced_count,
                health.curated_version,
                health.last_sync_at,
            ),
        )


class SqliteOAuthRepository(_SqliteRepository, MCPOAuthRepositoryMixin, OAuthRepository):
    _mcp_lock_suffix = ""

    def _mcp_timestamp(self, value: Any) -> str:
        return oauth_utc(value).isoformat()

    async def _mcp_fetch(self, tx: Transaction, sql: str, params: tuple = ()) -> Row | None:
        return await _fetch_one(self._conn(tx), sql, params)

    async def _mcp_execute(self, tx: Transaction, sql: str, params: tuple = ()) -> int:
        return await _execute_count(self._conn(tx), sql, params)

    async def list_enabled_providers(self, tx: Transaction) -> list[Row]:
        return await _fetch_all(
            self._conn(tx),
            "SELECT COALESCE(name, id) AS name, COALESCE(display_name, name, id) AS display_name, "
            "kind, enabled FROM oauth_providers WHERE enabled=1 ORDER BY display_name",
        )

    async def get_provider(self, tx: Transaction, name: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT COALESCE(name, id) AS name, kind, issuer_url, client_id, client_secret, scope, "
            "authorize_url, token_url, userinfo_url, enabled FROM oauth_providers "
            "WHERE COALESCE(name, id) = ?",
            (name,),
        )

    async def provision_or_link_user(
        self,
        tx: Transaction,
        *,
        provider: str,
        external_id: str,
        claims: dict[str, Any],
    ) -> tuple[str, str]:
        conn = self._conn(tx)
        raw_claims = json.dumps(claims)
        existing = await _fetch_one(
            conn,
            "SELECT id, user_id FROM oauth_identities WHERE provider=? AND external_id=?",
            (provider, external_id),
        )
        if existing:
            await _execute(
                conn,
                "UPDATE oauth_identities SET last_login_at=CURRENT_TIMESTAMP, raw_claims=? WHERE id=?",
                (raw_claims, existing["id"]),
            )
            return existing["user_id"], str(existing["id"])

        email = claims.get("email")
        display_name = claims.get("name") or claims.get("preferred_username")
        email_verified_claim = claims.get("email_verified")
        email_verified = (
            email_verified_claim
            if isinstance(email_verified_claim, bool)
            else isinstance(email_verified_claim, str) and email_verified_claim.strip().lower() == "true"
        )
        user_id = None
        if email and email_verified:
            link_target = await _fetch_one(conn, "SELECT id FROM users WHERE email=?", (email,))
            if link_target:
                user_id = link_target["id"]
        if user_id is None:
            user_id = _mint_user_id(provider, external_id)
            inserted = await _execute_count(
                conn,
                "INSERT OR IGNORE INTO users (id, display_name, email, role) VALUES (?, ?, ?, 'user')",
                (user_id, display_name, email),
            )
            if inserted == 0:
                existing = await _fetch_one(
                    conn,
                    "SELECT id, user_id FROM oauth_identities WHERE provider=? AND external_id=?",
                    (provider, external_id),
                )
                if existing:
                    return existing["user_id"], str(existing["id"])
                raise ValueError("OAuth user id collision during provisioning")
        identity_id = uuid.uuid4().hex
        await _execute(
            conn,
            "INSERT INTO oauth_identities "
            "(id, provider_id, user_id, subject, provider, external_id, email, display_name, raw_claims, last_login_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)",
            (identity_id, provider, user_id, external_id, provider, external_id, email, display_name, raw_claims),
        )
        return user_id, identity_id

    async def create_session(self, tx: Transaction, **kwargs: Any) -> str:
        await _execute(
            self._conn(tx),
            "INSERT INTO oauth_sessions "
            "(id, session_id, user_id, provider_id, identity_id, expires_at, user_agent, ip_address) "
            "VALUES (?, ?, ?, COALESCE(?, 'oauth'), ?, ?, ?, ?)",
            (
                kwargs["session_id"],
                kwargs["session_id"],
                kwargs["user_id"],
                kwargs["identity_id"],
                kwargs["identity_id"],
                kwargs["expires_at"].isoformat()
                if hasattr(kwargs["expires_at"], "isoformat")
                else kwargs["expires_at"],
                kwargs["user_agent"],
                kwargs["ip_address"],
            ),
        )
        return kwargs["session_id"]

    async def revoke_session(self, tx: Transaction, session_id: str) -> bool:
        return (
            await _execute_count(
                self._conn(tx),
                "UPDATE oauth_sessions SET revoked=1, revoked_at=CURRENT_TIMESTAMP WHERE session_id=? AND revoked=0",
                (session_id,),
            )
            > 0
        )

    async def revoke_all_sessions(self, tx: Transaction, user_id: str) -> int:
        return await _execute_count(
            self._conn(tx),
            "UPDATE oauth_sessions SET revoked=1, revoked_at=CURRENT_TIMESTAMP WHERE user_id=? AND revoked=0",
            (user_id,),
        )

    async def get_identity_for_session(self, tx: Transaction, session_id: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT i.id, i.user_id, COALESCE(i.provider, i.provider_id) AS provider, "
            "COALESCE(i.external_id, i.subject) AS external_id, i.email, i.display_name, "
            "i.last_login_at, i.created FROM oauth_sessions s "
            "JOIN oauth_identities i ON i.id = s.identity_id "
            "WHERE s.session_id=? AND s.revoked=0",
            (session_id,),
        )

    async def lookup_api_key(self, tx: Transaction, key_hash: str) -> Row | None:
        # SQLite has no array_agg, so resolve groups in a second round-trip
        # rather than trying to emulate LATERAL.
        conn = self._conn(tx)
        row = await _fetch_one(
            conn,
            "SELECT ak.id, ak.user_id, ak.revoked, u.role, u.namespace "
            "FROM api_keys ak JOIN users u ON u.id = ak.user_id "
            "WHERE ak.key_hash = ?",
            (key_hash,),
        )
        if row is None:
            return None
        group_rows = await _fetch_all(
            conn,
            "SELECT group_id FROM user_groups WHERE user_id = ?",
            (row["user_id"],),
        )
        # Materialise into the same shape as the Postgres branch so the
        # auth caller does not need a backend discriminator.
        merged = dict(row)
        merged["group_ids"] = [gr["group_id"] for gr in group_rows]
        return merged

    async def lookup_principal(self, tx: Transaction, user_id: str) -> Row | None:
        """The principal row a signed agent request acts for (V8-O08 J6).

        Same shape as :meth:`lookup_api_key`'s row minus the key fields: the
        agent branch resolves the enrolled principal's role, namespace and
        group memberships through this one read. A missing user is ``None``.
        """
        conn = self._conn(tx)
        row = await _fetch_one(
            conn,
            "SELECT id AS user_id, role, namespace FROM users WHERE id = ?",
            (user_id,),
        )
        if row is None:
            return None
        group_rows = await _fetch_all(
            conn,
            "SELECT group_id FROM user_groups WHERE user_id = ?",
            (user_id,),
        )
        merged = dict(row)
        merged["group_ids"] = [gr["group_id"] for gr in group_rows]
        return merged

    async def touch_api_key(self, tx: Transaction, key_id: Any) -> None:
        await _execute_count(
            self._conn(tx),
            "UPDATE api_keys SET last_used=CURRENT_TIMESTAMP WHERE id=?",
            (key_id,),
        )

    async def user_exists(self, tx: Transaction, user_id: str) -> bool:
        value = await _fetch_val(self._conn(tx), "SELECT 1 FROM users WHERE id=?", (user_id,))
        return value is not None

    async def count_active_api_keys(self, tx: Transaction, user_id: str) -> int:
        value = await _fetch_val(
            self._conn(tx),
            "SELECT COUNT(*) FROM api_keys WHERE user_id=? AND revoked=0",
            (user_id,),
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
        # ``key_prefix`` arrives via migrations_v7_0_api_keys_key_prefix_sqlite.sql
        # — the same additive-column pattern the ``last_used`` parity
        # migration used — so the edge profile returns the identical Row
        # as Postgres instead of a None the response model would reject.
        # The id is generated here rather than left to the table default
        # so the row can be read back without relying on RETURNING.
        conn = self._conn(tx)
        key_id = uuid.uuid4().hex
        await _execute_count(
            conn,
            "INSERT INTO api_keys (id, user_id, key_hash, key_prefix, label, revoked, created_at) "
            "VALUES (?, ?, ?, ?, ?, 0, ?)",
            (key_id, user_id, key_hash, key_prefix, label, _now_iso()),
        )
        row = await _fetch_one(
            conn,
            "SELECT id, user_id, key_prefix, label, created_at, last_used, revoked FROM api_keys WHERE id=?",
            (key_id,),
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
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT id, user_id, key_prefix, label, created_at, last_used, revoked "
            "FROM api_keys WHERE user_id=? ORDER BY created_at",
            (user_id,),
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
        changed = await _execute_count(
            self._conn(tx),
            "UPDATE api_keys SET revoked=1, revoked_at=? WHERE id=? AND revoked=0",
            (_now_iso(), str(key_id)),
        )
        return changed > 0

    async def resolve_active_session(self, tx: Transaction, session_id: str, *, now: Any) -> Row | None:
        conn = self._conn(tx)
        row = await _fetch_one(
            conn,
            "SELECT user_id, identity_id, revoked, expires_at FROM oauth_sessions WHERE session_id=?",
            (session_id,),
        )
        if row is None:
            return None
        if row["revoked"]:
            return None
        expires_at = row["expires_at"]
        # Compare as ISO-8601 strings so the same caller code works on every
        # backend regardless of whether the driver returns datetime or text.
        if expires_at is not None and now is not None and str(expires_at) <= _isoformat_for_compare(now):
            return None
        await _execute_count(
            conn,
            "UPDATE oauth_sessions SET last_used_at=CURRENT_TIMESTAMP WHERE session_id=?",
            (session_id,),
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

        SQLite's ``oauth_sessions`` table tracks ``expires_at`` (TEXT) and
        ``revoked`` (INTEGER) but does not carry a ``revoked_at`` column on
        this canonical shape, so a revoked row has no timestamp of its own
        to compare against ``revoked_grace``. This mirrors Postgres's
        NULL-``revoked_at`` fallback branch exactly: a revoked row is only
        deleted once its ``expires_at`` is stale by ``revoked_grace`` (NOT
        immediately on ``revoked = 1`` — an unconditional immediate delete
        would discard a just-revoked, not-yet-expired session's audit row
        the instant it's revoked, which does not match Postgres's actual
        behavior despite the two paths intending to be equivalent).
        """
        expired_seconds = int(expired_grace.total_seconds())
        revoked_seconds = int(revoked_grace.total_seconds())
        conn = self._conn(tx)
        cursor = await _execute(
            conn,
            "DELETE FROM oauth_sessions "
            "WHERE datetime(expires_at) < datetime('now', printf('-%d seconds', ?)) "
            "   OR (revoked = 1 AND datetime(expires_at) < datetime('now', printf('-%d seconds', ?)))",
            (expired_seconds, revoked_seconds),
        )
        return int(getattr(cursor, "rowcount", 0) or 0)


class SqliteSessionsRepository(_SqliteRepository, SessionsRepository):
    async def create_session(
        self, tx: Transaction, *, user_id: str, namespace: str, model: str, initial_context: str | None
    ) -> Row:
        conn = self._conn(tx)
        session_id = uuid.uuid4().hex
        await _execute(
            conn,
            "INSERT INTO sessions (id, user_id, namespace, model, last_activity) "
            "VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)",
            (session_id, user_id, namespace, model),
        )
        if initial_context:
            await _execute(
                conn,
                "INSERT INTO session_messages (session_id, role, content) VALUES (?, 'system', ?)",
                (session_id, initial_context),
            )
        return await _fetch_one(
            conn,
            "SELECT id, created_at, model FROM sessions WHERE id=? AND user_id=? AND namespace=? AND deleted_at IS NULL",
            (session_id, user_id, namespace),
        )

    async def get_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT * FROM sessions WHERE id=? AND user_id=? AND namespace=? AND deleted_at IS NULL",
            (session_id, user_id, namespace),
        )

    async def list_injected_memory_ids(self, tx: Transaction, session_id: str, limit: int = 10) -> list[str]:
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT memory_id FROM session_memory_injections WHERE session_id=? AND deleted_at IS NULL "
            "GROUP BY memory_id ORDER BY MAX(COALESCE(injection_timestamp, injected_at)) DESC LIMIT ?",
            (session_id, limit),
        )
        return [row["memory_id"] for row in rows]

    async def add_message(self, tx: Transaction, **kwargs: Any) -> Any:
        message_id = uuid.uuid4().hex
        await _execute(
            self._conn(tx),
            "INSERT INTO session_messages (id, session_id, role, content, model, tokens_used, memories_injected) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                message_id,
                kwargs["session_id"],
                kwargs["role"],
                kwargs["content"],
                kwargs.get("model"),
                kwargs.get("tokens_used"),
                kwargs.get("memories_injected"),
            ),
        )
        return message_id

    async def fetch_provider_history(self, tx: Transaction, session_id: str) -> list[Row]:
        # timestamp is CURRENT_TIMESTAMP (one-second resolution) and id is
        # random hex, so turns stored in the same second have no meaningful
        # order on (timestamp, id). rowid is the insertion sequence of this
        # rowid table: it is the tiebreak (audit F3).
        return await _fetch_all(
            self._conn(tx),
            """
            WITH first_system AS (
                SELECT id, rowid AS seq, role, content, timestamp FROM session_messages
                WHERE session_id=? AND role='system' AND deleted_at IS NULL
                ORDER BY timestamp ASC, rowid ASC LIMIT 1
            ), later_system AS (
                SELECT s.id, s.rowid AS seq, s.role, s.content, s.timestamp FROM session_messages s
                WHERE s.session_id=? AND s.role='system' AND s.deleted_at IS NULL
                AND s.id <> (SELECT id FROM first_system)
                ORDER BY s.timestamp DESC, s.rowid DESC LIMIT 4
            ), pinned AS (
                SELECT id, seq, role, content, timestamp, 0 AS k FROM first_system
                UNION ALL SELECT id, seq, role, content, timestamp, 0 AS k FROM later_system
            ), recent AS (
                SELECT id, rowid AS seq, role, content, timestamp, 1 AS k FROM session_messages
                WHERE session_id=? AND role <> 'system' AND deleted_at IS NULL
                ORDER BY timestamp DESC, rowid DESC LIMIT 10
            )
            SELECT role, content FROM (SELECT * FROM pinned UNION ALL SELECT * FROM recent)
            ORDER BY k, timestamp ASC, seq ASC
            """,
            (session_id, session_id, session_id),
        )

    @staticmethod
    def _session_scope_fence(user_id: str | None, namespace: str | None) -> tuple[str, list]:
        sql = "id=? AND deleted_at IS NULL"
        params: list = []
        if user_id is not None:
            sql += " AND user_id=?"
            params.append(user_id)
        if namespace is not None:
            sql += " AND namespace=?"
            params.append(namespace)
        return sql, params

    @staticmethod
    async def _close_cursor(cursor: Any) -> None:
        close = getattr(cursor, "close", None)
        if close is not None:
            await _maybe_await(close())

    async def _scoped_session_present(
        self, conn: Any, session_id: str, user_id: str | None, namespace: str | None
    ) -> bool:
        fence, scope = self._session_scope_fence(user_id, namespace)
        cursor = await _execute(conn, f"SELECT 1 FROM sessions WHERE {fence}", (session_id, *scope))
        try:
            return await _maybe_await(cursor.fetchone()) is not None
        finally:
            await self._close_cursor(cursor)

    async def _raise_unless_affected(
        self, conn: Any, cursor: Any, session_id: str, user_id: str | None, namespace: str | None
    ) -> None:
        # sqlite3 populates cursor.rowcount synchronously after execute(); for
        # INSERT/UPDATE it is the exact affected-row count (>= 0). Zero is a
        # definitive global/scoped miss; a negative (unreported) count falls
        # back to an explicit scoped existence check so a miss is never lost.
        # The DML cursor is closed BEFORE any verification SELECT so a new
        # statement never runs on the connection while it is still open.
        affected = int(getattr(cursor, "rowcount", -1))
        await self._close_cursor(cursor)
        if affected > 0:
            return
        if affected == 0 or not await self._scoped_session_present(conn, session_id, user_id, namespace):
            raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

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
        conn = self._conn(tx)
        fence, scope = self._session_scope_fence(user_id, namespace)
        # The batch is all-or-nothing: each row is a fenced INSERT ... SELECT
        # reading the live (scoped) session in the same statement, and a
        # SessionNotFound raised below propagates out of the caller's
        # transactional() block, which rolls back every insert in the batch.
        saw_zero = False
        reported = True
        for i, memory_id in enumerate(memory_ids):
            cursor = await _execute(
                conn,
                "INSERT INTO session_memory_injections (session_id, message_id, memory_id, relevance_score) "
                f"SELECT ?, ?, ?, ? FROM sessions WHERE {fence}",
                (session_id, message_id, memory_id, 0.9 - (i * 0.1), session_id, *scope),
            )
            rowcount = int(getattr(cursor, "rowcount", -1))
            await self._close_cursor(cursor)
            if rowcount < 0:
                reported = False
            elif rowcount == 0:
                saw_zero = True
        # One check for the whole batch — no per-row SELECT, and every DML
        # cursor is already closed. A fenced insert affects zero rows iff the
        # live scoped session is absent, so any reported zero is a definitive
        # global/scoped miss; this does not assume a successful insert reports
        # exactly one row. An unreported rowcount falls back to a single scoped
        # existence check.
        if reported:
            if saw_zero:
                raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")
        elif not await self._scoped_session_present(conn, session_id, user_id, namespace):
            raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

    async def update_metrics(
        self, tx: Transaction, *, session_id: str, user_id: str, namespace: str, tokens_used: int
    ) -> None:
        conn = self._conn(tx)
        cursor = await _execute(
            conn,
            "UPDATE sessions SET message_count=message_count+2, total_tokens=total_tokens+?, "
            "last_activity=CURRENT_TIMESTAMP WHERE id=? AND user_id=? AND namespace=? AND deleted_at IS NULL",
            (tokens_used, session_id, user_id, namespace),
        )
        await self._raise_unless_affected(conn, cursor, session_id, user_id, namespace)

    async def fetch_history(self, tx: Transaction, session_id: str, limit: int, offset: int) -> tuple[list[Row], int]:
        conn = self._conn(tx)
        rows = await _fetch_all(
            conn,
            "SELECT role, content, timestamp, model FROM session_messages "
            "WHERE session_id=? AND deleted_at IS NULL ORDER BY timestamp ASC, rowid ASC LIMIT ? OFFSET ?",
            (session_id, limit, offset),
        )
        total = await _fetch_val(
            conn,
            "SELECT COUNT(*) FROM session_messages WHERE session_id=? AND deleted_at IS NULL",
            (session_id,),
        )
        return rows, int(total or 0)

    async def delete_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> bool:
        return (
            await _execute_count(
                self._conn(tx),
                "DELETE FROM sessions WHERE id=? AND user_id=? AND namespace=? AND deleted_at IS NULL",
                (session_id, user_id, namespace),
            )
            > 0
        )


class SqliteConsultationsRepository(_SqliteRepository, ConsultationsRepository):
    async def resolve_tier_lineup(self, tx: Transaction, tier: str) -> list[Row]:
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT provider, model_id, input_cost_per_mtok, output_cost_per_mtok, graeae_weight, arena_rank "
            "FROM model_registry WHERE available=1 AND deprecated=0",
        )
        from mnemos.persistence.consultation_selection import select_tier_lineup

        return select_tier_lineup(rows, tier)

    async def resolve_models(self, tx: Transaction, model_ids: Sequence[str]) -> list[Row]:
        if not model_ids:
            return []
        placeholders = ",".join("?" for _ in model_ids)
        return await _fetch_all(
            self._conn(tx),
            f"SELECT provider, model_id FROM model_registry WHERE model_id IN ({placeholders}) "
            "AND available=1 AND deprecated=0",
            tuple(model_ids),
        )

    async def create_consultation_with_audit(self, tx: Transaction, **kwargs: Any) -> Any:
        conn = self._conn(tx)
        consultation_id = uuid.uuid4().hex
        await _execute(
            conn,
            "INSERT INTO graeae_consultations "
            "(id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, owner_id, namespace) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
        prev = await _fetch_one(conn, "SELECT id, chain_hash FROM graeae_audit_log ORDER BY sequence_num DESC LIMIT 1")
        prev_chain = prev["chain_hash"] if prev else kwargs["genesis_hash"]
        # sequence_num is assigned on insert and is bound into the v2 hash, so
        # write the row first and sign it once the number exists. SQLite writers
        # are serialised by the connection, so no other write interleaves.
        task_type = kwargs["task_type"] or "reasoning"
        quality_score = kwargs["consensus_score"]
        await _execute(
            conn,
            "INSERT INTO graeae_audit_log "
            "(consultation_id, prompt, prompt_hash, provider, response_text, response_hash, chain_hash, "
            "prev_id, prev_chain_hash, task_type, quality_score, chain_algo) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                consultation_id,
                kwargs["prompt"],
                prompt_hash,
                kwargs["winning_muse"],
                kwargs["consensus_response"],
                response_hash,
                "",  # placeholder, replaced below once sequence_num is known
                prev["id"] if prev else None,
                prev_chain,
                task_type,
                quality_score,
                audit_chain.CURRENT_ALGO,
            ),
        )
        inserted = await _fetch_one(
            conn, "SELECT sequence_num FROM graeae_audit_log ORDER BY sequence_num DESC LIMIT 1"
        )
        chain_hash = audit_chain.compute_v2(
            key=kwargs.get("audit_key"),
            prev_chain_hash=prev_chain,
            prompt_hash=prompt_hash,
            response_hash=response_hash,
            sequence_num=inserted["sequence_num"] if inserted else None,
            consultation_id=consultation_id,
            task_type=task_type,
            provider=kwargs["winning_muse"],
            quality_score=quality_score,
        )
        await _execute(
            conn,
            "UPDATE graeae_audit_log SET chain_hash=? WHERE sequence_num=?",
            (chain_hash, inserted["sequence_num"] if inserted else None),
        )
        for memory_id in kwargs["memory_ids"]:
            await _execute(
                conn,
                "INSERT OR IGNORE INTO consultation_memory_refs (consultation_id, memory_id, injected_at) "
                "VALUES (?, ?, CURRENT_TIMESTAMP)",
                (consultation_id, memory_id),
            )
        return consultation_id

    async def list_audit_log(
        self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None, limit: int, offset: int
    ) -> list[Row]:
        conn = self._conn(tx)
        if root and namespace is None:
            return await _fetch_all(
                conn,
                "SELECT id, sequence_num, consultation_id, prompt_hash, response_hash, chain_hash, prev_id, "
                "task_type, provider, quality_score, created_at FROM graeae_audit_log WHERE deleted_at IS NULL "
                "ORDER BY sequence_num DESC LIMIT ? OFFSET ?",
                (limit, offset),
            )
        owner_sql = "" if root else "c.owner_id=? AND "
        params = (namespace, limit, offset) if root else (user_id, namespace, limit, offset)
        return await _fetch_all(
            conn,
            "SELECT al.id, al.sequence_num, al.consultation_id, al.prompt_hash, al.response_hash, "
            + ("al.chain_hash" if root else "NULL AS chain_hash")
            + ", al.prev_id, al.task_type, al.provider, al.quality_score, al.created_at "
            "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id=al.consultation_id "
            f"WHERE {owner_sql}c.namespace=? AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
            "ORDER BY al.sequence_num DESC LIMIT ? OFFSET ?",
            params,
        )

    async def fetch_audit_chain(self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None) -> list[Row]:
        conn = self._conn(tx)
        if root and namespace is None:
            return await _fetch_all(
                conn,
                "SELECT sequence_num, prompt_hash, response_hash, chain_hash, prev_id FROM graeae_audit_log ORDER BY sequence_num ASC",
            )
        owner_sql = "" if root else "c.owner_id=? AND "
        params = (namespace,) if root else (user_id, namespace)
        return await _fetch_all(
            conn,
            "SELECT al.sequence_num, ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
            "al.prompt_hash, al.response_hash, al.chain_hash, al.prev_id, al.prev_chain_hash, "
            "(SELECT prev.chain_hash FROM graeae_audit_log prev WHERE prev.sequence_num < al.sequence_num "
            "ORDER BY prev.sequence_num DESC LIMIT 1) AS expected_prev_hash "
            "FROM graeae_audit_log al JOIN graeae_consultations c ON c.id=al.consultation_id "
            f"WHERE {owner_sql}c.namespace=? AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
            "ORDER BY al.sequence_num ASC",
            params,
        )

    async def get_consultation(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> Row | None:
        conn = self._conn(tx)
        if root and namespace is None:
            return await _fetch_one(
                conn,
                "SELECT id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, created "
                "FROM graeae_consultations WHERE id=? AND deleted_at IS NULL",
                (consultation_id,),
            )
        owner_sql = "" if root else "owner_id=? AND "
        params = (consultation_id, namespace) if root else (consultation_id, user_id, namespace)
        return await _fetch_one(
            conn,
            "SELECT id, prompt, task_type, consensus_response, consensus_score, winning_muse, cost, latency_ms, mode, created "
            f"FROM graeae_consultations WHERE id=? AND {owner_sql}namespace=? AND deleted_at IS NULL",
            params,
        )

    async def get_consultation_artifacts(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> tuple[Row | None, list[Row]]:
        consultation = await self.get_consultation(
            tx, consultation_id=consultation_id, root=root, user_id=user_id, namespace=namespace
        )
        if not consultation:
            return None, []
        refs = await _fetch_all(
            self._conn(tx),
            "SELECT memory_id, injected_at FROM consultation_memory_refs WHERE consultation_id=? ORDER BY injected_at",
            (consultation_id,),
        )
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
        """SQLite implementation of fetch_consultation_full.

        The SQLite ``graeae_consultations`` schema does not carry the
        optional ``context_uncompressed`` / ``context_compressed`` /
        ``model_variants`` columns that the Postgres profile has, so we
        select only the columns guaranteed by the local DDL and surface
        the optional ones as ``None`` when absent — read-path only, no
        schema migration per the brief.

        Owner-scoped: a non-root caller only resolves its own consultations
        (``owner_id = user_id``); an invisible/unknown id returns ``None``.
        Mirrors ``list_audit_log`` scoping.
        """
        conn = self._conn(tx)
        where = "id=? AND deleted_at IS NULL"
        params: list[Any] = [consultation_id]
        if not root:
            where += " AND owner_id=?"
            params.append(user_id)
        if namespace is not None:
            where += " AND namespace=?"
            params.append(namespace)
        consultation = await _fetch_one(
            conn,
            "SELECT id, prompt, task_type, consensus_response, consensus_score, "
            "winning_muse, cost, latency_ms, mode, created "
            "FROM graeae_consultations WHERE " + where,
            tuple(params),
        )
        if not consultation:
            return None
        audit_rows = await _fetch_all(
            conn,
            "SELECT provider, model, response_text, response_hash, quality_score, "
            "latency_ms, sequence_num "
            "FROM graeae_audit_log WHERE consultation_id=? AND deleted_at IS NULL "
            "ORDER BY sequence_num ASC",
            (consultation_id,),
        )
        return assemble_consultation_full(consultation, audit_rows)


class SqliteFederationRepository(_SqliteRepository, FederationRepository):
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
        if row is None:
            return None
        out = dict(row)
        out["enabled"] = bool(out.get("enabled"))
        # Sleeping-peer state (docs/federation-sleeping-peers.md): a peer the
        # operator marked power-managed. Defaults False for a row that predates
        # migration 0081 or a double that never carried the column.
        out["power_managed"] = _peer_flag(out.get("power_managed"))
        out["namespace_filter"] = _json_list(out.get("namespace_filter")) or None
        out["category_filter"] = _json_list(out.get("category_filter")) or None
        out["created"] = out.get("created") or out.get("created_at")
        out["updated"] = out.get("updated") or out.get("updated_at")
        out["last_sync_cursor"] = out.get("last_sync_cursor") or out.get("cursor_updated")
        return out

    def _conn(self, tx: Transaction) -> Any:
        return super()._conn(tx)

    async def fetch_memory_page(
        self,
        tx: Transaction,
        *,
        updated_after: str | None = None,
        id_after: str | None = None,
        limit: int = 100,
        include_content_hash: bool = False,
    ) -> list[Row]:
        params: list[Any] = []
        where = ""
        if updated_after is not None and id_after is not None:
            where = "WHERE updated > ? OR (updated = ? AND id > ?)"
            params.extend([updated_after, updated_after, id_after])
        params.append(limit)
        # M12 item 4: SQLite has no stored content_hash column on memories, so
        # the digest falls back to hashing ``content`` (which this projection
        # already selects). The flag is accepted for ABC parity and changes no
        # column here — see FederationRepository.fetch_memory_page.
        return await _fetch_all(
            self._conn(tx),
            "SELECT id, content, category, subcategory, metadata, owner_id, namespace, updated "
            f"FROM memories {where} ORDER BY updated ASC, id ASC LIMIT ?",
            params,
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
        peer_id = str(uuid.uuid4())
        await _execute(
            self._conn(tx),
            """
            INSERT INTO federation_peers
              (id, name, base_url, auth_token, api_key, namespace_filter,
               category_filter, enabled, sync_interval_secs, compat_mode,
               power_managed, created, updated)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            (
                peer_id,
                name,
                base_url,
                auth_token,
                auth_token,
                _json_array_text(namespace_filter),
                _json_array_text(category_filter),
                int(enabled),
                sync_interval_secs,
                compat_mode,
                int(bool(power_managed)),
            ),
        )
        row = await self.get_peer(tx, peer_id)
        assert row is not None
        return row

    async def list_peers(self, tx: Transaction) -> list[Row]:
        rows = await _fetch_all(self._conn(tx), "SELECT * FROM federation_peers ORDER BY name")
        return [self._peer_row(row) for row in rows]  # type: ignore[list-item]

    async def get_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        return self._peer_row(
            await _fetch_one(
                self._conn(tx),
                "SELECT * FROM federation_peers WHERE id = ?",
                (peer_id,),
            )
        )

    async def update_peer(self, tx: Transaction, peer_id: str, updates: dict[str, Any]) -> Row | None:
        bad = set(updates) - self._ALLOWED_PEER_COLS
        if bad:
            raise ValueError(f"unknown federation peer fields: {sorted(bad)}")
        if not updates:
            return await self.get_peer(tx, peer_id)
        assignments: list[str] = []
        params: list[Any] = []
        for col, value in updates.items():
            assignments.append(f"{col} = ?")
            if col in {"namespace_filter", "category_filter"}:
                params.append(_json_array_text(value))
            elif col in {"enabled", "power_managed"}:
                params.append(int(bool(value)))
            else:
                params.append(value)
        assignments.append("updated = CURRENT_TIMESTAMP")
        params.append(peer_id)
        await _execute(
            self._conn(tx),
            f"UPDATE federation_peers SET {', '.join(assignments)} WHERE id = ?",
            params,
        )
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
        await _execute(
            self._conn(tx),
            "INSERT INTO federation_peers (id, base_url, name, enabled) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET base_url = excluded.base_url, "
            "name = excluded.name, enabled = excluded.enabled",
            (peer_id, base_url, name, int(enabled)),
        )

    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        """Fence a sync against a concurrent deletion of the same peer.

        SQLite serialises writers (``BEGIN IMMEDIATE``), so the write
        transaction that calls this already holds the database write lock
        for its whole duration. Reading the peer row inside that
        transaction is therefore enough: a deletion that committed before
        it is visible here, and a deletion that starts later waits for
        this transaction and then purges whatever it wrote.
        """
        row = await _fetch_one(
            self._conn(tx),
            "SELECT id FROM federation_peers WHERE id = ?",
            (peer_id,),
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

        SQLite records consolidation in-place on the row
        (``memories.consolidated_into``), so it has no
        ``federation_consolidation_tombstones`` table and nothing to delete
        there. The key is still reported -- ``0`` -- so every backend returns
        the same set of state kinds and the engines stay parity-equivalent.
        """
        conn = self._conn(tx)
        removed: dict[str, int] = {}
        removed["sync_log"] = await _execute_count(
            conn,
            "DELETE FROM federation_sync_log WHERE peer_id = ?",
            (peer_id,),
        )
        removed["peer_cursors"] = await _execute_count(
            conn,
            "DELETE FROM federation_peer_cursors WHERE peer_id = ?",
            (peer_id,),
        )
        removed["receive_state"] = await _execute_count(
            conn,
            "DELETE FROM federation_receive_state WHERE peer_name = ?",
            (peer_name,),
        )
        removed["consolidation_tombstones"] = 0
        return removed

    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        conn = self._conn(tx)
        peer = await _fetch_one(
            conn,
            "SELECT id, name FROM federation_peers WHERE id = ?",
            (peer_id,),
        )
        if peer is None:
            return False
        await self.purge_peer_state(tx, peer_id=peer_id, peer_name=peer["name"])
        return (
            await _execute_count(
                conn,
                "DELETE FROM federation_peers WHERE id = ?",
                (peer_id,),
            )
            > 0
        )

    async def fetch_sync_log(self, tx: Transaction, peer_id: str, limit: int) -> list[Row]:
        return await _fetch_all(
            self._conn(tx),
            """
            SELECT id, started_at, finished_at, memories_pulled,
                   memories_new, memories_updated, error,
                   cursor_before, cursor_after,
                   events_received, rows_without_embedding,
                   skipped_deleted
            FROM federation_sync_log
            WHERE peer_id = ?
            ORDER BY started_at DESC
            LIMIT ?
            """,
            (peer_id, limit),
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
        if prefer_compressed:
            raise NotImplementedError(
                "SQLite federation feed does not support prefer_compressed; "
                "use the Postgres server profile for compressed federation feeds."
            )
        memory_query_parts = [_eligibility.eligible_for_federation("m")]
        tombstone_query_parts = [
            _eligibility.eligible_for_federation_tombstone("m"),
            "m.consolidated_at IS NOT NULL",
        ]
        # F07: explicit withdrawal branch — rows that USED TO BE federated
        # but have left the live feed (soft-delete / archive / permission
        # narrowed offsite / moved into the secret vault namespace). The
        # NATS path already handles deletion correctly; this is the HTTP
        # counterpart so a polling replica gets an actionable tombstone
        # instead of silently losing the row on the next poll.
        withdrawal_query_parts = [_eligibility.eligible_for_federation_withdrawal("m")]
        memory_params: list[Any] = []
        tombstone_params: list[Any] = []
        withdrawal_params: list[Any] = []
        if since_updated is not None:
            memory_query_parts.append("(m.updated > ? OR (m.updated = ? AND m.id > ?))")
            memory_params.extend([since_updated, since_updated, since_id])
            tombstone_query_parts.append("(m.consolidated_at > ? OR (m.consolidated_at = ? AND m.id > ?))")
            tombstone_params.extend([since_updated, since_updated, since_id])
            withdrawal_query_parts.append("(m.updated > ? OR (m.updated = ? AND m.id > ?))")
            withdrawal_params.extend([since_updated, since_updated, since_id])
        if namespaces:
            placeholders = _placeholders(namespaces)
            memory_query_parts.append(f"m.namespace IN ({placeholders})")
            tombstone_query_parts.append(f"m.namespace IN ({placeholders})")
            withdrawal_query_parts.append(f"m.namespace IN ({placeholders})")
            memory_params.extend(namespaces)
            tombstone_params.extend(namespaces)
            withdrawal_params.extend(namespaces)
        if categories:
            placeholders = _placeholders(categories)
            memory_query_parts.append(f"m.category IN ({placeholders})")
            tombstone_query_parts.append(f"m.category IN ({placeholders})")
            withdrawal_query_parts.append(f"m.category IN ({placeholders})")
            memory_params.extend(categories)
            tombstone_params.extend(categories)
            withdrawal_params.extend(categories)

        memory_where_clause = " AND ".join(memory_query_parts)
        tombstone_where_clause = " AND ".join(tombstone_query_parts)
        withdrawal_where_clause = " AND ".join(withdrawal_query_parts)
        # v6.1 F-1.2: optional embedding + embedding_model literal columns.
        # See docs/v6.1-federation-embeddings-copy.md. SQLite reads
        # embeddings from memory_embeddings join table (not memories.embedding
        # which is a synced backup) — LEFT JOIN so rows with no embedding
        # still appear.
        if include_embedding:
            from mnemos.core.config import get_settings as _gs

            try:
                _http_model = embed_http_model_override()
                _model = _http_model or (_gs().providers.inference_embed_model or "").strip() or "unknown"
            except Exception:
                _model = "unknown"
            _model_escaped = _model.replace("'", "''")
            mem_embed = f", me.embedding AS embedding, '{_model_escaped}' AS embedding_model"
            mem_embed_join = "LEFT JOIN memory_embeddings me ON me.memory_id = m.id"
            tomb_embed = ", NULL AS embedding, NULL AS embedding_model"
            # Withdrawal rows don't carry embedding bytes; only the tombstone
            # payload travels. Same NULL shape as consolidation.
        else:
            mem_embed = ""
            mem_embed_join = ""
            tomb_embed = ""
        return await _fetch_all(
            self._conn(tx),
            f"""
            SELECT *
            FROM (
                SELECT NULL AS type,
                       m.id,
                       m.content,
                       m.category,
                       m.subcategory,
                       m.metadata,
                       m.quality_rating,
                       m.verbatim_content,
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
                       NULL AS compressed_content
                       {mem_embed}
                FROM memories m
                {mem_embed_join}
                WHERE {memory_where_clause}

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
                       NULL AS compressed_content
                       {tomb_embed}
                FROM memories m
                WHERE {tombstone_where_clause}

                UNION ALL

                -- F07: explicit withdrawal/tombstone for rows that left
                -- the live feed (deleted/archived/permission_narrowed/
                -- moved-to-vault). Receivers must drop their local copy
                -- on receipt; superseded by a later upsert for the same id.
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
                       NULL AS compressed_content
                       {tomb_embed}
                FROM memories m
                WHERE {withdrawal_where_clause}
            ) feed
            ORDER BY updated ASC, id ASC
            LIMIT ?
            """,
            [*memory_params, *tombstone_params, *withdrawal_params, limit],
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
        query_parts = [_eligibility.eligible_for_federation("m"), "m.id = ?"]
        params: list[Any] = [memory_id]
        if namespaces:
            query_parts.append(f"m.namespace IN ({_placeholders(namespaces)})")
            params.extend(namespaces)
        if categories:
            query_parts.append(f"m.category IN ({_placeholders(categories)})")
            params.extend(categories)
        return await _fetch_one(
            self._conn(tx),
            f"""
            SELECT id, content, category, subcategory, metadata, quality_rating,
                   verbatim_content, owner_id, namespace, permission_mode,
                   source_model, source_provider, source_session, source_agent,
                   created, updated, archived_at
            FROM memories m
            WHERE {" AND ".join(query_parts)}
            """,
            params,
        )

    async def get_sync_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        # v6.1 F-1: copy_embeddings flag (migration 0028) — COALESCE so
        # DB rows that pre-date the migration still return 0 instead of
        # KeyError on the consumer-side .get('copy_embeddings').
        return self._peer_row(
            await _fetch_one(
                self._conn(tx),
                """
            SELECT id, name, base_url, auth_token, namespace_filter,
                   category_filter, enabled, last_sync_cursor,
                   compat_mode,
                   COALESCE(copy_embeddings, 0) AS copy_embeddings,
                   COALESCE(power_managed, 0) AS power_managed,
                   last_sync_at, last_unreachable_at, last_unreachable_reason
            FROM federation_peers WHERE id = ?
            """,
                (peer_id,),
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
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_peers
            SET peer_mnemos_version = ?,
                last_schema_check_at = CURRENT_TIMESTAMP,
                peer_embed_model = ?,
                peer_embed_dim = ?
            WHERE id = ?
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
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_peers
            SET last_cursor_ts = ?,
                lag_seconds = ?,
                rows_last_sync = ?,
                embedding_status = ?
            WHERE id = ?
            """,
            (
                _sqlite_value(last_cursor_ts),
                lag_seconds,
                rows_pulled if rows_pulled is not None else rows_last_sync,
                embedding_status,
                peer_id,
            ),
        )

    async def record_consecutive_failures(self, tx: Transaction, peer_id: str, value: int) -> None:
        await _execute(
            self._conn(tx),
            "UPDATE federation_peers SET consecutive_failures = ? WHERE id = ?",
            (int(value), peer_id),
        )

    # ── Sleeping-peer state (docs/federation-sleeping-peers.md) ───────────

    async def record_unreachable_peer(self, tx: Transaction, peer_id: str, *, reason: str) -> None:
        """Record a pass that never reached the peer. See the ABC docstring."""
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_peers
               SET last_unreachable_at = CURRENT_TIMESTAMP,
                   last_unreachable_reason = ?
             WHERE id = ?
            """,
            (reason, peer_id),
        )

    async def list_peer_reachability(self, tx: Transaction) -> list[Row]:
        rows = await _fetch_all(
            self._conn(tx),
            """
            SELECT id, name, sync_interval_secs, last_sync_at,
                   last_unreachable_at, last_unreachable_reason,
                   COALESCE(power_managed, 0) AS power_managed
              FROM federation_peers
             WHERE enabled = 1
             ORDER BY name
            """,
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
            WHERE id LIKE ?
              AND federation_source = ?
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
            """
        ]
        if namespace:
            sql.append("AND namespace = ?")
            params.append(namespace)
        rows = await _fetch_all(self._conn(tx), "".join(sql), tuple(params))
        out: list[Row] = []
        for row in rows:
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
        if is_transient:
            await _execute(
                self._conn(tx),
                """
                UPDATE federation_peers
                SET last_sync_at = datetime(
                        CURRENT_TIMESTAMP,
                        printf('-%d seconds', sync_interval_secs),
                        '+60 seconds'
                    ),
                    last_error = ?,
                    last_error_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """,
                (error, peer_id),
            )
        else:
            await self.record_sync_error(tx, peer_id, error)

    async def create_sync_log(self, tx: Transaction, peer_id: str, cursor_before: Any) -> Any:
        log_id = str(uuid.uuid4())
        await _execute(
            self._conn(tx),
            """
            INSERT INTO federation_sync_log
              (id, peer_id, direction, status, started_at, cursor_before)
            VALUES (?, ?, 'pull', 'started', CURRENT_TIMESTAMP, ?)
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
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_sync_log
            SET finished_at = CURRENT_TIMESTAMP,
                memories_pulled = ?,
                memories_new = ?,
                memories_updated = ?,
                records_seen = ?,
                records_written = ?,
                events_received = ?,
                rows_without_embedding = ?,
                skipped_deleted = ?,
                status = ?,
                error = ?,
                cursor_after = ?
            WHERE id = ?
            """,
            (
                memories_pulled,
                memories_new,
                memories_updated,
                # ``records_seen`` is the historical column for the WIRE
                # count and ``records_written`` the historical column for
                # the APPLIED count. Both are written alongside the
                # F-1/F-5 columns for continuity with pre-0067 rows;
                # nothing reads them, but dropping them would silently
                # change what an operator sees in an existing
                # federation_sync_log.
                #
                # The APPLIED count is memories_new + memories_updated —
                # the same value memories_pulled carries, because the
                # sync only counts rows the fence actually applied.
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

    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        SQLite stores the vector in ``memories.embedding`` (JSON text) and
        mirrors it into ``memory_embeddings``. A row counts as embedded
        when either carries a value, because the canonical read path
        falls back between them.
        """
        rows = await _fetch_all(
            self._conn(tx),
            """
            SELECT federation_source AS peer_name, COUNT(*) AS n
            FROM memories
            WHERE federation_source IS NOT NULL
              AND deleted_at IS NULL
              AND archived_at IS NULL
              AND consolidated_into IS NULL
              AND embedding IS NULL
              AND id NOT IN (
                  SELECT memory_id FROM memory_embeddings
                  WHERE embedding IS NOT NULL
              )
            GROUP BY federation_source
            """,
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

        SQLite keeps the vector in the ``memory_embeddings`` join table
        (that is what ``semantic_search`` reads) and MIRRORS it into
        ``memories.embedding``. A row therefore counts as embedded when
        EITHER carries a value -- the same rule
        :meth:`count_federated_rows_without_embedding_per_peer` applies --
        so a row the embedder has already written to one of the two
        columns never sits in the queue again.

        Keyset-paginated by ``id`` so a pass can walk the whole queue
        without holding it in memory.
        """
        clauses = [
            "m.federation_source IS NOT NULL",
            "m.deleted_at IS NULL",
            "m.archived_at IS NULL",
            "m.consolidated_into IS NULL",
        ]
        params: list[Any] = []
        if after_id is not None:
            clauses.append("m.id > ?")
            params.append(after_id)
        if peer_name is not None:
            clauses.append("m.federation_source = ?")
            params.append(peer_name)
        params.append(max(1, min(int(limit), 1000)))
        return await _fetch_all(
            self._conn(tx),
            "SELECT m.id AS id, m.content AS content, m.metadata AS metadata, m.content_hash AS content_hash "
            "FROM memories m "
            "LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            f"WHERE {' AND '.join(clauses)} "
            "AND me.embedding IS NULL "
            "ORDER BY m.id LIMIT ?",
            tuple(params),
        )

    async def count_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        peer_name: str | None = None,
    ) -> int:
        """F-3: depth of the local-embed queue, optionally for one peer."""
        clauses = [
            "m.federation_source IS NOT NULL",
            "m.deleted_at IS NULL",
            "m.archived_at IS NULL",
            "m.consolidated_into IS NULL",
        ]
        params: list[Any] = []
        if peer_name is not None:
            clauses.append("m.federation_source = ?")
            params.append(peer_name)
        rows = await _fetch_all(
            self._conn(tx),
            "SELECT COUNT(*) AS n "
            "FROM memories m "
            "LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            f"WHERE {' AND '.join(clauses)} "
            "AND me.embedding IS NULL",
            tuple(params),
        )
        if not rows:
            return 0
        return int(next(iter(rows[0].values())))

    async def record_sync_error(self, tx: Transaction, peer_id: str, error: str) -> None:
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_peers
            SET last_sync_at = CURRENT_TIMESTAMP,
                last_error = ?,
                last_error_at = CURRENT_TIMESTAMP
            WHERE id = ?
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
        await _execute(
            self._conn(tx),
            """
            UPDATE federation_peers
            SET last_sync_at = CURRENT_TIMESTAMP,
                last_sync_cursor = ?,
                cursor_updated = ?,
                last_error = NULL,
                last_error_at = NULL,
                last_unreachable_at = NULL,
                last_unreachable_reason = NULL,
                total_pulled = total_pulled + ?
            WHERE id = ?
            """,
            (cursor, cursor, total_pulled, peer_id),
        )

    async def list_due_peers(self, tx: Transaction, *, limit: int = 10) -> list[Row]:
        return await _fetch_all(
            self._conn(tx),
            """
            SELECT id, name, sync_interval_secs, last_sync_at
            FROM federation_peers
            WHERE enabled = 1
              AND (
                last_sync_at IS NULL
                OR datetime(last_sync_at, printf('+%d seconds', sync_interval_secs)) <= CURRENT_TIMESTAMP
              )
            ORDER BY COALESCE(
                datetime(last_sync_at, printf('+%d seconds', sync_interval_secs)),
                '1970-01-01T00:00:00'
            )
            LIMIT ?
            """,
            (limit,),
        )

    async def list_namespace_digest_rows(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        params: list[Any] = []
        if namespace:
            where = "m.namespace = ?"
            params.append(namespace)
        else:
            where = "1 = 1"
        params.append(limit)
        rows = await _fetch_all(
            self._conn(tx),
            f"""
            SELECT m.id, m.content, m.updated
            FROM memories m
            WHERE {where}
              AND {_eligibility.eligible_for_federation("m")}
            ORDER BY m.updated ASC, m.id ASC
            LIMIT ?
            """,
            tuple(params),
        )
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
        return await _fetch_one(
            self._conn(tx),
            "SELECT federation_remote_updated, deleted_at, id, federation_source FROM memories WHERE id = ?",
            (local_id,),
        )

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
        """F-3: restore a replica that a LOCAL sweep damaged, in place.

        Update a damaged row owned by the peer, then discard its obsolete archive.
        """
        restored = await _execute_count(
            self._conn(tx),
            """
            UPDATE memories
               SET content = ?,
                   content_hash = ?,
                   verbatim_content = ?,
                   category = ?,
                   subcategory = ?,
                   metadata = ?,
                   namespace = ?,
                   deleted_at = NULL,
                   archived_at = NULL,
                   consolidated_into = NULL,
                   consolidated_at = NULL
             WHERE id = ?
               AND federation_source = ?
               AND (deleted_at IS NOT NULL
                    OR archived_at IS NOT NULL
                    OR consolidated_into IS NOT NULL)
               AND (deleted_at IS NULL OR NOT EXISTS (
                   SELECT 1 FROM deletion_log d WHERE d.memory_id = memories.id
               ))
            """,
            (
                content,
                _content_hash_for_sqlite(content),
                verbatim_content,
                category,
                subcategory,
                metadata_json,
                namespace,
                local_id,
                peer_name,
            ),
        )
        if not restored:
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
            await _execute(
                self._conn(tx),
                """
                INSERT INTO memories
                  (id, content, category, subcategory, metadata, verbatim_content,
                   quality_rating, owner_id, namespace, permission_mode,
                   source_model, source_provider, source_session, source_agent,
                   federation_source, federation_remote_updated, created, updated)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'federation', ?, 644,
                        ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, COALESCE(?, CURRENT_TIMESTAMP))
                """,
                (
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
                    remote_updated,
                ),
            )
            return True
        except sqlite3.IntegrityError:
            return False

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
        return (
            await _execute_count(
                self._conn(tx),
                """
            UPDATE memories SET
              content = ?,
              category = ?,
              subcategory = ?,
              metadata = ?,
              verbatim_content = ?,
              quality_rating = ?,
              namespace = ?,
              federation_remote_updated = ?,
              updated = COALESCE(?, CURRENT_TIMESTAMP)
            WHERE id = ?
              AND federation_source = ?
              -- Parity with Postgres/MySQL/Oracle/Db2: a replica this node
              -- has soft-deleted is never written back by a sync. The
              -- receiver counts the skip (``skipped_deleted``) and does not
              -- undelete; that is a policy decision, not a sync side effect.
              AND deleted_at IS NULL
              AND (
                  federation_remote_updated IS NULL
                  OR federation_remote_updated < ?
              )
            """,
                (
                    content,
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
            > 0
        )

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
        memory_repo = SqliteMemoryRepository()
        before = await memory_repo._read_versioned_image(tx, local_id)
        updated = (
            await _execute_count(
                self._conn(tx),
                """
            UPDATE memories
            SET consolidated_into = ?,
                consolidated_at = COALESCE(?, CURRENT_TIMESTAMP),
                permission_mode = 400,
                metadata = json_set(
                    COALESCE(NULLIF(metadata, ''), '{}'),
                    '$.federation_consolidation',
                    json_object(
                        'remote_id', ?,
                        'remote_consolidated_into', ?,
                        'peer', ?
                    )
                )
            WHERE id = ?
              AND federation_source = ?
              AND deleted_at IS NULL
              AND (consolidated_into IS NULL OR consolidated_into <> ?)
              AND EXISTS (
                  SELECT 1 FROM memories
                  WHERE id = ? AND deleted_at IS NULL AND federation_source = ?
              )
            """,
                (
                    local_canonical_id,
                    consolidated_at,
                    remote_id,
                    canonical_remote_id,
                    peer_name,
                    local_id,
                    peer_name,
                    local_canonical_id,
                    local_canonical_id,
                    peer_name,
                ),
            )
            > 0
        )
        if updated:
            await memory_repo._write_version_snapshot(
                tx, memory_id=local_id, branch="main", change_type="update", snapshot_by=None, before=before,
            )
        return updated

    async def _delete_replica_row(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        local_id = f"fed:{peer_name}:{memory_id}"
        conn = self._conn(tx)
        was_complete = await _native_index_complete(conn)
        deleted = await _execute_count(
            conn,
            """
            DELETE FROM memories
            WHERE id = ?
              AND federation_source = ?
            """,
            (local_id, peer_name),
        )
        if deleted:
            await _drop_native_vectors(conn, [local_id], was_complete=was_complete)
        return deleted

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
            "WHERE m.federation_source = ? "
            "AND (m.deleted_at IS NOT NULL "
            "OR m.archived_at IS NOT NULL "
            "OR m.consolidated_into IS NOT NULL)"
        )
        if after_id is not None:
            where += " AND m.id > ?"
            params.append(after_id)
        params.append(max(1, int(limit)))
        return await _fetch_all(
            self._conn(tx),
            "SELECT m.id AS local_id, "
            "substr(m.id, length(m.federation_source) + 6) AS remote_id, "
            "m.deleted_at AS deleted_at, m.archived_at AS archived_at, "
            "m.consolidated_into AS consolidated_into, m.metadata AS metadata, "
            "frs.withdrawn AS withdrawn "
            "FROM memories m "
            "LEFT JOIN federation_receive_state frs "
            "ON frs.peer_name = m.federation_source "
            "AND frs.remote_id = substr(m.id, length(m.federation_source) + 6) "
            f"{where} ORDER BY m.id ASC LIMIT ?",
            params,
        )

    async def clear_federation_receive_fence(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        remote_id: str,
    ) -> int:
        return await _execute_count(
            self._conn(tx),
            "DELETE FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?",
            (peer_name, remote_id),
        )

    async def clear_federation_peer_cursors(
        self,
        tx: Transaction,
        *,
        peer_id: str,
    ) -> int:
        return await _execute_count(
            self._conn(tx),
            "DELETE FROM federation_peer_cursors WHERE peer_id = ?",
            (peer_id,),
        )

    async def delete_federated_archive_blob(
        self,
        tx: Transaction,
        *,
        local_id: str,
    ) -> int:
        return await _execute_count(
            self._conn(tx),
            "DELETE FROM memory_archive WHERE id = ?",
            (local_id,),
        )

    # ── F-15 parity / reconcile ───────────────────────────────────────────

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
        where = "WHERE federation_source IS NOT NULL"
        params: list[Any] = []
        if after_id is not None:
            where += " AND id > ?"
            params.append(after_id)
        params.append(max(1, int(limit)))
        return await _fetch_all(
            self._conn(tx),
            "SELECT m.id AS local_id, m.federation_source AS peer_name, "
            "substr(m.id, length(m.federation_source) + 6) AS remote_id, "
            "m.content_hash AS content_hash, "
            "CASE WHEN me.memory_id IS NULL THEN 0 ELSE 1 END AS has_embedding "
            "FROM memories m "
            "LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            f"{where} ORDER BY m.id ASC LIMIT ?",
            params,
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
        where = "WHERE " + _eligibility.eligible_for_federation("m")
        params: list[Any] = []
        if after_id is not None:
            where += " AND m.id > ?"
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where += f" AND m.{column} IN ({_placeholders(values)})"
                params.extend(values)
        params.append(max(1, int(limit)))
        return await _fetch_all(
            self._conn(tx),
            f"SELECT m.id AS id, m.content_hash AS content_hash FROM memories m {where} ORDER BY m.id ASC LIMIT ?",
            params,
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
        where = "WHERE " + _eligibility.eligible_for_federation_export("m")
        params: list[Any] = []
        if after_id is not None:
            where += " AND m.id > ?"
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where += f" AND m.{column} IN ({_placeholders(values)})"
                params.extend(values)
        params.append(max(1, int(limit)))
        return await _fetch_all(
            self._conn(tx),
            f"SELECT m.id AS id, m.content_hash AS content_hash FROM memories m {where} ORDER BY m.id ASC LIMIT ?",
            params,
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
        # The PULLABLE population: the rows the live feed serves and the by-id
        # route answers for. It is the feed's own predicate
        # (``eligible_for_federation``) -- the same one
        # ``fetch_source_export_keyset_page`` applies -- so the two pages agree
        # by construction. Comparing it with the CHARON page
        # (``fetch_source_charon_export_keyset_page``) is what makes the F-2
        # "exportable but unservable" population observable.
        where = "WHERE " + _eligibility.eligible_for_federation("m")
        params: list[Any] = []
        if after_id is not None:
            where += " AND m.id > ?"
            params.append(after_id)
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where += f" AND m.{column} IN ({_placeholders(values)})"
                params.extend(values)
        params.append(max(1, int(limit)))
        return await _fetch_all(
            self._conn(tx),
            f"SELECT m.id AS id, m.content_hash AS content_hash FROM memories m {where} ORDER BY m.id ASC LIMIT ?",
            params,
        )

    async def count_exportable_rows(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
    ) -> int:
        where = "WHERE " + _eligibility.eligible_for_federation("m")
        params: list[Any] = []
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                where += f" AND m.{column} IN ({_placeholders(values)})"
                params.extend(values)
        return int(await _fetch_val(self._conn(tx), f"SELECT COUNT(*) FROM memories m {where}", params) or 0)

    async def redispatch_federation_journal(self, tx: Transaction, *, memory_ids: Sequence[str]) -> int:
        from mnemos.persistence.federation_journal import redispatch_memory_ids

        return await redispatch_memory_ids(tx, memory_ids)


class SqliteStateRepository(_SqliteRepository, StateRepository):
    async def get(
        self, tx: Transaction, key: str, *, owner_id: str = "default", namespace: str = "default"
    ) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            "SELECT key, value, updated, version, owner_id, namespace FROM state "
            "WHERE owner_id = ? AND namespace = ? AND key = ? AND deleted_at IS NULL",
            (owner_id, namespace, key),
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
        return await _fetch_one(
            self._conn(tx),
            "INSERT INTO state (owner_id, namespace, key, value, updated) VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP) "
            "ON CONFLICT(owner_id, namespace, key) DO UPDATE SET "
            "value = excluded.value, updated = CURRENT_TIMESTAMP, version = state.version + 1 "
            "WHERE state.deleted_at IS NULL "
            "RETURNING key, value, updated, version, owner_id, namespace",
            (owner_id, namespace, key, value),
        )

    async def delete(self, tx: Transaction, key: str, *, owner_id: str = "default", namespace: str = "default") -> bool:
        return (
            await _execute_count(
                self._conn(tx),
                "DELETE FROM state WHERE owner_id = ? AND namespace = ? AND key = ? AND deleted_at IS NULL",
                (owner_id, namespace, key),
            )
            > 0
        )

    async def list_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Row]:
        params: list[Any] = [owner_id, namespace]
        sql = (
            "SELECT key, updated, version, owner_id, namespace FROM state "
            "WHERE owner_id = ? AND namespace = ? AND deleted_at IS NULL ORDER BY key"
        )
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            params.extend([limit, offset])
        return await _fetch_all(self._conn(tx), sql, params)

    async def delete_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> int:
        return await _execute_count(
            self._conn(tx),
            "DELETE FROM state WHERE owner_id = ? AND namespace = ? AND deleted_at IS NULL",
            (owner_id, namespace),
        )


class SqliteAuditChainRepository(_SqliteRepository, AuditChainRepository):
    """SQLite impl of v6.2 M-2.2.1 audit chain.

    Tables: ``memory_audit_chain`` + ``memory_audit_roots``
    (migration ``migrations_v6_2_audit_chain_sqlite.sql`` shipped
    alongside the protocol scaffold).

    No SKIP LOCKED in SQLite — the single-writer pattern (one
    serialized connection per backend) makes concurrent-sealer
    isolation unnecessary. Multiple sealer instances against the
    same DB would deadlock anyway; deploy at most one sealer per
    SQLite node.
    """

    async def get_latest_audit_entry(
        self,
        tx: Transaction,
        memory_id: bytes,
    ) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            """
            SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM memory_audit_chain
            WHERE memory_id = ?
            ORDER BY signed_at DESC
            LIMIT 1
            """,
            (memory_id,),
        )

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
        await _execute(
            self._conn(tx),
            """
            INSERT INTO memory_audit_chain (
                entry_id, memory_id, prev_entry_id, prev_entry_hash,
                op, payload_hash, writer_id, writer_pubkey,
                signature, signed_at, actor
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                signed_at,
                actor,
            ),
        )

    async def claim_unsealed_window(
        self,
        tx: Transaction,
        *,
        max_window_seconds: int,
        limit: int,
    ) -> list[Row]:
        """Claim oldest unsealed entries. No row lock — single-writer
        SQLite makes the SKIP-LOCKED dance moot.

        ``signed_at`` is stored as TEXT (ISO 8601); compare against
        ``datetime('now', '-N seconds')`` to pick rows older than the
        window cutoff.
        """
        # signed_at is stored as ISO 8601 TEXT. Route handler may emit
        # "2026-05-24T16:00:00+00:00" (Python datetime.isoformat()) or
        # the SQL-style "2026-05-24 16:00:00". Wrap both sides in
        # datetime() so SQLite normalizes the format before comparing.
        cutoff_expr = f"datetime('now', '-{int(max_window_seconds)} seconds')"
        return await _fetch_all(
            self._conn(tx),
            f"""
            SELECT entry_id, signature, signed_at
            FROM memory_audit_chain
            WHERE global_root IS NULL
              AND datetime(signed_at) <= {cutoff_expr}
            ORDER BY datetime(signed_at) ASC, entry_id ASC
            LIMIT ?
            """,
            (limit,),
        )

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
        conn = self._conn(tx)
        for offset, eid in enumerate(entry_ids):
            await _execute(
                conn,
                """
                UPDATE memory_audit_chain
                SET global_root = ?, global_seq = ?
                WHERE entry_id = ?
                """,
                (global_root, starting_seq + offset, eid),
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
        await _execute(
            self._conn(tx),
            """
            INSERT INTO memory_audit_roots (
                global_root, window_start, window_end, entry_count,
                root_signature, signer_pubkey, sealed_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                global_root,
                window_start,
                window_end,
                entry_count,
                root_signature,
                signer_pubkey,
                sealed_at,
            ),
        )

    async def get_audit_root(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> Row | None:
        row = await _fetch_one(
            self._conn(tx),
            """
            SELECT global_root, entry_count, root_signature, signer_pubkey, sealed_at
            FROM memory_audit_roots
            WHERE global_root = ?
            """,
            (global_root,),
        )
        return dict(row) if row is not None else None

    async def list_window_entries(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> list[Row]:
        return await _fetch_all(
            self._conn(tx),
            """
            SELECT entry_id, memory_id, signature, signed_at,
                   global_seq, payload_hash, op
            FROM memory_audit_chain
            WHERE global_root = ?
            ORDER BY datetime(signed_at) ASC, entry_id ASC
            """,
            (global_root,),
        )

    async def get_audit_entry_by_id(
        self,
        tx: Transaction,
        entry_id: bytes,
    ) -> Row | None:
        return await _fetch_one(
            self._conn(tx),
            """
            SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM memory_audit_chain
            WHERE entry_id = ?
            """,
            (entry_id,),
        )

    async def get_chain_stats(self, tx: Transaction) -> dict:
        conn = self._conn(tx)
        chain = await _fetch_one(
            conn,
            """
            SELECT
                COUNT(*) AS total_entries,
                SUM(CASE WHEN global_root IS NULL THEN 1 ELSE 0 END) AS unsealed_count,
                MIN(CASE WHEN global_root IS NULL THEN signed_at END) AS oldest_unsealed_signed_at
            FROM memory_audit_chain
            """,
            (),
        )
        root = await _fetch_one(
            conn,
            """
            SELECT
                COUNT(*) AS sealed_root_count,
                MAX(sealed_at) AS last_sealed_at
            FROM memory_audit_roots
            """,
            (),
        )
        chain = chain or {}
        root = root or {}
        return {
            "total_entries": int(chain.get("total_entries") or 0),
            "unsealed_count": int(chain.get("unsealed_count") or 0),
            "oldest_unsealed_signed_at": chain.get("oldest_unsealed_signed_at") or None,
            "sealed_root_count": int(root.get("sealed_root_count") or 0),
            "last_sealed_at": root.get("last_sealed_at") or None,
        }

    async def get_latest_audit_entries_batch(
        self,
        tx: Transaction,
        memory_ids: list[bytes],
    ) -> dict[bytes, Row]:
        """Batch via CTE with ROW_NUMBER() OVER (PARTITION BY memory_id
        ORDER BY signed_at DESC). SQLite 3.25+ supports window
        functions. Single round-trip beats N+1 serial reads.
        """
        if not memory_ids:
            return {}
        placeholders = ",".join("?" for _ in memory_ids)
        rows = await _fetch_all(
            self._conn(tx),
            f"""
            WITH ranked AS (
              SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                     op, payload_hash, writer_id, writer_pubkey,
                     signature, signed_at, global_root, global_seq, actor,
                     ROW_NUMBER() OVER (
                       PARTITION BY memory_id
                       ORDER BY datetime(signed_at) DESC, entry_id DESC
                     ) AS rn
              FROM memory_audit_chain
              WHERE memory_id IN ({placeholders})
            )
            SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                   op, payload_hash, writer_id, writer_pubkey,
                   signature, signed_at, global_root, global_seq, actor
            FROM ranked
            WHERE rn = 1
            """,
            tuple(memory_ids),
        )
        return {r["memory_id"]: r for r in rows}


class SqliteNatsDispatchLogRepository(_SqliteRepository, NatsDispatchLogRepository):
    """SQLite impl of :class:`NatsDispatchLogRepository` (item 9/12).

    Uses ``INSERT OR IGNORE INTO nats_dispatch_log ...`` and translates
    ``cursor.rowcount`` (1 on a fresh insert, 0 on a duplicate) into
    the bool the ABC contract demands. The migration
    ``migrations_v5_2_0_nats_outbox_idempotency_sqlite.sql`` creates the
    table with the canonical ``(event_id, subject)`` primary key so
    the dedupe is race-safe under the same SQLite BEGIN IMMEDIATE
    transaction contract used by the rest of this backend.
    """

    async def record_if_new(
        self,
        tx: Transaction,
        event_id: str,
        subject: str,
    ) -> bool:
        cursor = await _execute(
            self._conn(tx),
            "INSERT OR IGNORE INTO nats_dispatch_log (event_id, subject) VALUES (?, ?)",
            (event_id, subject),
        )
        try:
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await _maybe_await(close())


class SqliteAgentIdentityRepository(AgentIdentitySqlRepository):
    """SQLite rendering of the agent-identity and replay-nonce contract.

    The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this
    class supplies the dialect: SQLite binds ``?`` markers, aiosqlite reports a
    statement's affected rows as ``rowcount``, and every instant is stored as
    TEXT in the one canonical form the contract pins. The tables come from
    ``migrations_sqlite/0084_agent_identities.sql``.

    The connection is the backend's own, so every statement runs inside the
    transaction the caller opened through
    :meth:`SqliteBackend.transactional` — there is no pool and no second
    connection, which is what keeps the cap check and the insert in one
    serialized write transaction.
    """

    def __init__(self, backend_or_db_path: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        # Accept either a backend (the production path) or a db_path (the
        # test-arm path). The arm constructs with a db_path directly; the
        # backend constructs with self. Detect which by checking for the
        # backend's attributes.
        if hasattr(backend_or_db_path, "_lock") and hasattr(backend_or_db_path, "_conn"):
            self._backend = backend_or_db_path
            self._db_path = None
        else:
            # Test-arm path: a db_path. The scope below serializes its own
            # critical section across loops and threads, so no backend shim
            # is needed.
            self._db_path = backend_or_db_path
            self._backend = None
        # The one writer lock for handle-less calls on the test-arm path. It
        # is a THREADING lock, not an asyncio lock: the race cases drive the
        # repository from several event loops in several threads at once, and
        # an asyncio lock would be bound to whichever loop first held it.
        # Holding it across a whole ``BEGIN IMMEDIATE`` ... COMMIT makes one
        # writer at a time per database file, which is the serialization
        # SQLite's own write lock gives the production path for free.
        self._writer_gate = threading.Lock()
        self._closed = False

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            if self._backend is not None:
                # Production path: use the backend's open connection.
                conn = self._backend._conn
            else:
                # Test-arm path: open a connection to the db_path.
                import sqlite3

                conn = sqlite3.connect(str(self._db_path))
        return SqliteAgentIdentityOps(conn)

    async def close(self) -> None:
        """Refuse later work and mark the repository closed.

        The test-arm path holds no persistent connection — every scope opens
        and closes its own — so there is nothing to tear down here. The flag
        makes a late call after teardown fail loudly instead of writing to a
        database the suite has already removed.
        """
        self._closed = True

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one serialized write transaction and yield its ops.

        The contract suite passes ``None`` for a handle-less call. This scope
        opens ``BEGIN IMMEDIATE`` on a connection, yields the ops, and commits
        (or rolls back) when the call returns.

        Production path: the backend's serialized connection, guarded by the
        backend's own asyncio lock, so the call shares the backend's single
        writer. Test-arm path: a dedicated aiosqlite connection guarded by
        the repository's threading lock, so calls arriving from several event
        loops in several threads still serialize one writer at a time.
        """
        import aiosqlite

        from mnemos.persistence.sqlite import _dict_factory, _execute, SqliteTransaction

        if self._closed:
            raise AgentIdentityConflict("the repository is closed")
        if self._backend is not None:
            # Production path: use the backend's serialized connection.
            async with self._backend._lock:
                await self._backend.open()
                assert self._backend._conn is not None
                await _execute(self._backend._conn, "BEGIN IMMEDIATE")
                tx = SqliteTransaction(self._backend._conn)
                try:
                    yield SqliteAgentIdentityOps(tx.conn)
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise
                else:
                    if not tx.closed:
                        await tx.commit()
        else:
            # Test-arm path: one dedicated connection per scope, serialized
            # across loops and threads by the repository's writer gate. The
            # gate is held for the whole scope — connect through commit — so
            # no second writer can interleave between this call's statements.
            self._writer_gate.acquire()
            conn = None
            try:
                conn = await aiosqlite.connect(str(self._db_path))
                conn.row_factory = _dict_factory
                await _execute(conn, "BEGIN IMMEDIATE")
                tx = SqliteTransaction(conn)
                try:
                    yield SqliteAgentIdentityOps(tx.conn)
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise
                else:
                    if not tx.closed:
                        await tx.commit()
            finally:
                try:
                    if conn is not None:
                        await conn.close()
                finally:
                    self._writer_gate.release()

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-creation write; the unique index decides the conflict.

        ``ON CONFLICT (agent_id) DO NOTHING`` makes a duplicate a zero-row
        statement, so the rowcount IS the decision — a single atomic statement
        rather than a check followed by a write. Naming the target scopes the
        no-op to the row-key race this insert exists to resolve, so a
        different uniqueness defect still surfaces.
        """
        placeholders = ", ".join("?" for _ in IDENTITY_COLUMNS)
        rowcount = await ops.execute(
            f"INSERT INTO {IDENTITY_TABLE} ({', '.join(IDENTITY_COLUMNS)})"
            f" VALUES ({placeholders}) ON CONFLICT (agent_id) DO NOTHING",
            *(params[column] for column in IDENTITY_COLUMNS),
        )
        return rowcount > 0


class _WriterGateAcquire:
    """Acquire a ``threading.Lock`` without blocking the event loop.

    Bridges the synchronous cross-thread writer gate into a coroutine
    deterministically. The gate is a ``threading.Lock`` and may be held
    by a caller on another event loop (another thread), so a plain
    ``acquire()`` would park this loop's thread; the blocking acquire
    therefore runs in an executor.

    Ownership is tracked by an explicit state machine guarded by a
    private ``threading.Lock`` (not by the writer gate itself), so the
    normal path and the cancellation callback cannot race each other:

    * ``I`` idle — nothing acquired;
    * ``P`` pending — a worker thread is blocked in ``acquire``;
    * ``H`` held — this object owns the writer gate and ``release()``
      will return it exactly once;
    * ``R`` released — the gate was returned (terminal).

    ``acquire()`` moves ``I -> P``; the worker's result (delivered by
    the await or the late-callback, never both) moves ``P -> H``. A
    cancellation while ``P`` marks the acquisition abandoned but leaves
    the worker's result to move ``P -> H`` and immediately release to
    ``H -> R``, so the gate can neither leak nor be double-released.
    """

    _IDLE = "idle"
    _PENDING = "pending"
    _HELD = "held"
    _RELEASED = "released"

    def __init__(self, gate: Any) -> None:
        import threading

        self._gate = gate
        self._lock = threading.Lock()
        self._state = self._IDLE
        self._abandoned = False

    def _take(self, took: bool) -> None:
        """Record an acquisition result; release at once if abandoned."""
        if not took:
            return
        with self._lock:
            self._state = self._HELD
            abandoned = self._abandoned
        if abandoned:
            self.release()

    async def acquire(self) -> None:
        import asyncio
        import concurrent.futures
        import threading

        loop = asyncio.get_running_loop()
        with self._lock:
            self._state = self._PENDING
        # A plain concurrent future (not the asyncio wrapper that
        # ``run_in_executor`` returns) so the late callback can still read
        # the worker's result after the awaiting task is cancelled.
        raw: concurrent.futures.Future = concurrent.futures.Future()

        def _work() -> None:
            # If the waiter was cancelled before the worker started, the
            # future is already cancelled: do not take the gate at all.
            if not raw.set_running_or_notify_cancel():
                return
            try:
                raw.set_result(self._gate.acquire())
            except BaseException as exc:  # noqa: BLE001 - relayed to the waiter
                raw.set_exception(exc)

        threading.Thread(target=_work, name="writer-gate-acquire", daemon=True).start()
        future = asyncio.wrap_future(raw, loop=loop)
        try:
            took = await future
        except BaseException:
            # Cancelled (or otherwise interrupted) while the worker is
            # still blocked. Mark the acquisition abandoned and let the
            # worker's eventual result release the gate through
            # ``_take``. The callback is attached to the underlying
            # concurrent future, which keeps its result after the asyncio
            # wrapper is cancelled, so an abandoned waiter still releases.
            with self._lock:
                self._abandoned = True
            raw.add_done_callback(self._on_late_acquire)
            raise
        self._take(bool(took))
        with self._lock:
            held = self._state == self._HELD
        if not took:
            raise RuntimeError("writer gate acquire returned False")
        if not held:
            raise RuntimeError("writer gate acquisition was superseded")

    def _on_late_acquire(self, future: Any) -> None:
        try:
            took = future.result()
        except BaseException:  # noqa: BLE001 - cancelled/failed: gate not taken
            return
        self._take(bool(took))

    def release(self) -> None:
        with self._lock:
            if self._state != self._HELD:
                return
            self._state = self._RELEASED
        try:
            self._gate.release()
        except RuntimeError:
            pass


class SqliteSourceIntakeRepository(SourceIntakeSqlRepository):
    """SQLite rendering of the source-intake contract.

    The semantics live in :mod:`mnemos.persistence.source_intake_sql`;
    this class supplies the dialect: SQLite binds ``?`` markers, the
    rowcount of an ``ON CONFLICT DO NOTHING`` insert decides a lost
    race, a seen hash moves only ``last_seen_at`` forward under a
    strictly-newer guard, and every instant is stored as TEXT in the
    one canonical form the contract pins. The tables come from
    ``migrations_sqlite/0086_source_intake.sql``.

    The connection is the backend's own, so every statement runs
    inside the transaction the caller opened through
    :meth:`SqliteBackend.transactional` — there is no pool and no
    second connection, which is what keeps the ceiling count and the
    insert in one serialized write transaction.
    """

    def __init__(self, backend_or_db_path: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        # Accept either a backend (the production path) or a db_path
        # (the test-arm path). The arm constructs with a db_path
        # directly; the backend constructs with self. Detect which by
        # checking for the backend's attributes.
        if hasattr(backend_or_db_path, "_lock") and hasattr(backend_or_db_path, "_conn"):
            self._backend = backend_or_db_path
            self._db_path = None
        else:
            self._db_path = backend_or_db_path
            self._backend = None
        # The one writer lock for handle-less calls on the test-arm
        # path. It is a THREADING lock, deliberately loop-independent:
        # the race cases drive the repository from several event loops
        # in several threads at once, and an asyncio lock would bind
        # itself to whichever loop first held it. Holding it across a
        # whole ``BEGIN IMMEDIATE`` ... COMMIT makes one writer at a
        # time per database file, which is the serialization SQLite's
        # own write lock gives the production path for free. Two tasks
        # on ONE loop must still never block the loop thread inside
        # ``threading.Lock.acquire`` while a same-loop holder waits on
        # the loop to release it — so each loop keeps its own async
        # gate (keyed by the running loop) and only its holder may
        # enter the threading gate.
        self._writer_gate = threading.Lock()
        self._loop_gates: dict[Any, asyncio.Lock] = {}
        self._closed = False

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            if self._backend is not None:
                conn = self._backend._conn
            if conn is None:
                raise SourceIntakeError("the source intake repository needs an open transaction")
        return SqliteSourceIntakeOps(conn)

    async def close(self) -> None:
        """Refuse later work and mark the repository closed."""
        self._closed = True

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one serialized write transaction and yield its ops."""
        import aiosqlite

        from mnemos.persistence.sqlite import _dict_factory, _execute, SqliteTransaction

        if self._closed:
            raise SourceIntakeError("the repository is closed")
        if self._backend is not None:
            async with self._backend._lock:
                await self._backend.open()
                assert self._backend._conn is not None
                await _execute(self._backend._conn, "BEGIN IMMEDIATE")
                tx = SqliteTransaction(self._backend._conn)
                try:
                    yield SqliteSourceIntakeOps(tx.conn)
                except BaseException:
                    if not tx.closed:
                        await tx.rollback()
                    raise
                else:
                    if not tx.closed:
                        await tx.commit()
        else:
            loop = asyncio.get_running_loop()
            loop_gate = self._loop_gates.setdefault(loop, asyncio.Lock())
            async with loop_gate:
                # Acquire the cross-thread gate off the event loop: a
                # plain acquire() here would park the loop thread while
                # a holder on another loop finishes. The helper owns
                # the cancellation handoff so a cancelled waiter can
                # neither release a gate it does not own nor leak one
                # its worker thread takes after cancellation.
                gate = _WriterGateAcquire(self._writer_gate)
                await gate.acquire()
                conn = None
                try:
                    conn = await aiosqlite.connect(str(self._db_path))
                    conn.row_factory = _dict_factory
                    await _execute(conn, "BEGIN IMMEDIATE")
                    tx = SqliteTransaction(conn)
                    try:
                        yield SqliteSourceIntakeOps(tx.conn)
                    except BaseException:
                        if not tx.closed:
                            await tx.rollback()
                        raise
                    else:
                        if not tx.closed:
                            await tx.commit()
                finally:
                    try:
                        if conn is not None:
                            await conn.close()
                    finally:
                        gate.release()

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First registration; the unique index decides the conflict."""
        placeholders = ", ".join("?" for _ in SOURCE_COLUMNS)
        rowcount = await ops.execute(
            f"INSERT INTO intake_sources ({', '.join(SOURCE_COLUMNS)})"
            f" VALUES ({placeholders}) ON CONFLICT (source_id) DO NOTHING",
            *(params[column] for column in SOURCE_COLUMNS),
        )
        return rowcount > 0

    async def _claim_hash(self, ops: Any, params: dict[str, Any]) -> bool:
        """First sighting wins; a repeat refreshes only ``last_seen_at``.

        The first write is a create-or-nothing whose rowcount is the
        whole ``inserted`` decision: only the caller whose insert
        landed reports True. A repeat then moves ``last_seen_at``
        forward only when strictly newer. The two writes are one
        ``BEGIN IMMEDIATE`` transaction on this engine, so the
        create-or-nothing and the refresh can never interleave with
        another writer's; the origin columns and ``recorded_at`` are
        never rewritten.
        """
        created = await ops.execute(
            "INSERT INTO intake_hashes (content_hash, memory_id, source_id, recorded_at, last_seen_at)"
            " VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT (content_hash) DO NOTHING",
            params["content_hash"],
            params["memory_id"],
            params["source_id"],
            params["recorded_at"],
            params["last_seen_at"],
        )
        if created:
            return True
        await ops.execute(
            "UPDATE intake_hashes SET last_seen_at = ? WHERE content_hash = ? AND ? > last_seen_at",
            params["last_seen_at"],
            params["content_hash"],
            params["last_seen_at"],
        )
        return False


class SqliteBackend:
    """SQLite persistence facade backed by one serialized connection."""

    lock_dialect = "sqlite"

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
    # PINAKES scheduler schedule store (``.schedule_store``), served by the
    # SQLite reference repository; MariaDB inherits the flag and the accessor.
    _supports_schedule_store_persistence = True

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    # The webhook repository implements the complete claim/send/finalize
    # lifecycle, including lease fencing and retry-chain repair.
    supports_webhooks = True
    supports_nats_dispatch_log = True  # backed by SqliteNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  SQLite implements the queue predicate
    # against the memory_embeddings join table.
    supports_federation_local_embed = True
    uses_sqlite_vec = True
    uses_fts5 = True
    # insert_memory writes the vector to memories.embedding and to the
    # memory_embeddings table (with its KNN index) that semantic_search reads,
    # in one transaction, so an inline-embedded row is searchable at once.
    inline_embedding_searchable = True

    def __init__(self, db_path: Path | str, settings: Any):
        self._db_path = Path(db_path)
        self._settings = settings
        self._conn: Any | None = None
        self._lock = asyncio.Lock()
        self._closed = False
        self._vec_loaded = False
        self._memories = SqliteMemoryRepository()
        self._kg_triples = SqliteKGRepository()
        self._memory_versions = SqliteVersionRepository()
        self._memory_branches = SqliteBranchRepository()
        self._memories._supersession_versions = self._memory_versions
        self._memories._supersession_branches = self._memory_branches
        self._compression = SqliteCompressionRepository()
        self._compression_queue = SqliteCompressionQueueRepository()
        self._morpheus = SqliteMorpheusRepository()
        self._webhooks = SqliteWebhookRepository()
        self._nats_dispatch_log = SqliteNatsDispatchLogRepository()
        self._consultations_audit = SqliteConsultationAuditRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._export_snapshots = ExportSnapshotAdapter()
        self._pinakes_records = CompiledRecordAdapter()
        self._memories._source_records = self._pinakes_records
        self._agent_identities = SqliteAgentIdentityRepository(self)
        self._source_intake = SqliteSourceIntakeRepository(self)
        self._retrieval_weights = SqliteRetrievalWeightRepository(retrieval_weight_default_from(settings))
        self._schedule_store = SqliteScheduleStoreRepository(self)
        self._model_registry = SqliteModelRegistryRepository()
        self._oauth = SqliteOAuthRepository()
        self._sessions = SqliteSessionsRepository()
        self._consultations = SqliteConsultationsRepository()
        self._federation = SqliteFederationRepository(self)
        self._state_kv = SqliteStateRepository()
        self._replica_consistency = UnsupportedReplicaConsistencyRepository()
        self._audit_chain = SqliteAuditChainRepository()
        self._pinakes_records._audit_chain = self._audit_chain
        self._admin_lifecycle._source_records = self._pinakes_records
        self._retention = SqliteRetentionRepository(self)
        self._kronos = SqliteKronosRepository()

    @property
    def settings(self) -> Any:
        return self._settings

    @property
    def vec_loaded(self) -> bool:
        return self._vec_loaded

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
            "pinakes_review",
            "export_snapshot",
            "pinakes_records",
            "agent_identities",
            "source_intake",
            "retrieval_weight",
        }

    @property
    def capability_details(self) -> set[str]:
        return set(FULL_STORAGE_CAPABILITY_DETAILS)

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

    async def fetch_category_decay_rows(self, tx: Transaction) -> list[Row]:
        return await _fetch_all(
            _sqlite_tx(tx).conn,
            "SELECT category, half_life_days, decay_kind, floor FROM memory_category_decay",
            (),
        )

    async def upsert_category_decay(
        self,
        tx: Transaction,
        *,
        category: str,
        half_life_days: float,
        decay_kind: str,
        floor: float,
    ) -> None:
        await _execute(
            _sqlite_tx(tx).conn,
            """
            INSERT INTO memory_category_decay (category, half_life_days, decay_kind, floor)
            VALUES (?, ?, ?, ?)
            ON CONFLICT (category) DO UPDATE SET
                half_life_days = excluded.half_life_days,
                decay_kind = excluded.decay_kind,
                floor = excluded.floor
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
        conn = _sqlite_tx(tx).conn
        if entry_date is None:
            await _execute(
                conn,
                """
                INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata)
                VALUES (?, ?, ?, date('now'), ?, ?, ?)
                """,
                (entry_id, owner_id, namespace, topic, content, _json_text(metadata, default={})),
            )
        else:
            await _execute(
                conn,
                """
                INSERT INTO journal (id, owner_id, namespace, entry_date, topic, content, metadata)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (entry_id, owner_id, namespace, str(entry_date), topic, content, _json_text(metadata, default={})),
            )
        row = await _fetch_one(
            conn,
            """
            SELECT id, entry_date, topic, content, metadata, created
            FROM journal WHERE id = ?
            """,
            (entry_id,),
        )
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
        conn = _sqlite_tx(tx).conn
        if entry_date is not None:
            return await _fetch_all(
                conn,
                """
                SELECT id, entry_date, topic, content, metadata, created
                FROM journal WHERE owner_id = ? AND namespace = ? AND entry_date = ?
                ORDER BY created DESC LIMIT ?
                """,
                (owner_id, namespace, str(entry_date), limit),
            )
        if topic:
            return await _fetch_all(
                conn,
                """
                SELECT id, entry_date, topic, content, metadata, created
                FROM journal WHERE owner_id = ? AND namespace = ? AND topic = ?
                ORDER BY created DESC LIMIT ?
                """,
                (owner_id, namespace, topic, limit),
            )
        if search:
            return await _fetch_all(
                conn,
                """
                SELECT id, entry_date, topic, content, metadata, created
                FROM journal
                WHERE owner_id = ? AND namespace = ?
                  AND (lower(content) LIKE lower(?) OR lower(topic) LIKE lower(?))
                ORDER BY created DESC LIMIT ?
                """,
                (owner_id, namespace, f"%{search}%", f"%{search}%", limit),
            )
        return await _fetch_all(
            conn,
            """
            SELECT id, entry_date, topic, content, metadata, created
            FROM journal WHERE owner_id = ? AND namespace = ?
            ORDER BY created DESC LIMIT ?
            """,
            (owner_id, namespace, limit),
        )

    async def delete_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
    ) -> bool:
        cursor = await _execute(
            _sqlite_tx(tx).conn,
            "DELETE FROM journal WHERE id = ? AND owner_id = ? AND namespace = ?",
            (entry_id, owner_id, namespace),
        )
        return int(getattr(cursor, "rowcount", 0) or 0) > 0

    async def register_oauth_token(
        self,
        tx: Transaction,
        *,
        token: str | bytes,
        user_id: str,
        provider: str,
        scopes: Sequence[str] | dict[str, Any] | None = None,
        expires_at: Any = None,
        refresh_token: str | None = None,
    ) -> Row:
        conn = _sqlite_tx(tx).conn
        await _execute(
            conn,
            "INSERT INTO oauth_tokens "
            "(token, user_id, provider, scopes, expires_at, refresh_token, created_at, last_used_at) "
            "VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, NULL)",
            (_token_blob(token), user_id, provider, _json_text(scopes, default=[]), expires_at, refresh_token),
        )
        row = await self.lookup_oauth_token(tx, token=token, touch=False)
        assert row is not None
        return row

    async def lookup_oauth_token(self, tx: Transaction, *, token: str | bytes, touch: bool = True) -> Row | None:
        conn = _sqlite_tx(tx).conn
        raw = _token_blob(token)
        if touch:
            await _execute(conn, "UPDATE oauth_tokens SET last_used_at = CURRENT_TIMESTAMP WHERE token = ?", (raw,))
        row = await _fetch_one(
            conn,
            "SELECT token, user_id, provider, scopes, expires_at, refresh_token, created_at, last_used_at "
            "FROM oauth_tokens WHERE token = ?",
            (raw,),
        )
        if row is None:
            return None
        out = dict(row)
        out["token"] = bytes(out["token"]).hex()
        out["scopes"] = _json_value(out.get("scopes"), [])
        return out

    async def revoke_oauth_token(self, tx: Transaction, *, token: str | bytes) -> bool:
        return (
            await _execute_count(_sqlite_tx(tx).conn, "DELETE FROM oauth_tokens WHERE token = ?", (_token_blob(token),))
            > 0
        )

    async def start_oauth_flow(
        self,
        tx: Transaction,
        *,
        state: str | bytes,
        provider: str,
        csrf_token: str,
        return_url: str | None,
        expires_at: Any,
    ) -> Row:
        conn = _sqlite_tx(tx).conn
        await _execute(
            conn,
            "INSERT INTO oauth_state (state, provider, csrf_token, return_url, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, ?)",
            (_token_blob(state), provider, csrf_token, return_url, expires_at),
        )
        row = await _fetch_one(conn, "SELECT * FROM oauth_state WHERE state = ?", (_token_blob(state),))
        assert row is not None
        out = dict(row)
        out["state"] = bytes(out["state"]).hex()
        return out

    async def redeem_oauth_state(self, tx: Transaction, *, state: str | bytes) -> Row | None:
        conn = _sqlite_tx(tx).conn
        raw = _token_blob(state)
        row = await _fetch_one(
            conn,
            "SELECT state, provider, csrf_token, return_url, created_at, expires_at "
            "FROM oauth_state WHERE state = ? AND datetime(expires_at) > datetime('now')",
            (raw,),
        )
        await _execute(conn, "DELETE FROM oauth_state WHERE state = ?", (raw,))
        if row is None:
            return None
        out = dict(row)
        out["state"] = bytes(out["state"]).hex()
        return out

    async def create_session(
        self,
        tx: Transaction,
        *,
        session_id: str | bytes | uuid.UUID | None = None,
        user_id: str,
        expires_at: Any,
        metadata: dict[str, Any] | None = None,
    ) -> Row:
        sid = session_id or uuid.uuid4()
        conn = _sqlite_tx(tx).conn
        await _execute(
            conn,
            "INSERT INTO sessions (session_id, user_id, started_at, last_active_at, expires_at, metadata) "
            "VALUES (?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?, ?)",
            (_uuid_to_blob(sid), user_id, expires_at, _json_text(metadata, default={})),
        )
        row = await self.lookup_session(tx, session_id=sid)
        assert row is not None
        return row

    async def lookup_session(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> Row | None:
        row = await _fetch_one(
            _sqlite_tx(tx).conn,
            "SELECT session_id, user_id, started_at, last_active_at, expires_at, metadata "
            "FROM sessions WHERE session_id = ? AND datetime(expires_at) > datetime('now')",
            (_uuid_to_blob(session_id),),
        )
        if row is None:
            return None
        out = dict(row)
        out["session_id"] = _blob_to_uuid(out.get("session_id"))
        out["metadata"] = _json_value(out.get("metadata"), {})
        return out

    async def update_session_active(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> bool:
        return (
            await _execute_count(
                _sqlite_tx(tx).conn,
                "UPDATE sessions SET last_active_at = CURRENT_TIMESTAMP WHERE session_id = ?",
                (_uuid_to_blob(session_id),),
            )
            > 0
        )

    async def expire_session(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> bool:
        return (
            await _execute_count(
                _sqlite_tx(tx).conn,
                "UPDATE sessions SET expires_at = CURRENT_TIMESTAMP WHERE session_id = ?",
                (_uuid_to_blob(session_id),),
            )
            > 0
        )

    async def log_session_event(
        self,
        tx: Transaction,
        *,
        session_id: str | bytes | uuid.UUID,
        event_kind: str,
        payload: dict[str, Any] | None = None,
    ) -> Row:
        row = await _fetch_one(
            _sqlite_tx(tx).conn,
            "INSERT INTO session_logs (session_id, event_kind, payload, ts) "
            "VALUES (?, ?, ?, CURRENT_TIMESTAMP) RETURNING id, session_id, event_kind, payload, ts",
            (_uuid_to_blob(session_id), event_kind, _json_text(payload, default={})),
        )
        assert row is not None
        out = dict(row)
        out["session_id"] = _blob_to_uuid(out.get("session_id"))
        out["payload"] = _json_value(out.get("payload"), {})
        return out

    async def create_consultation(
        self,
        tx: Transaction,
        *,
        consultation_id: str | bytes | uuid.UUID | None = None,
        user_id: str,
        prompt: str,
        task_type: str | None,
        mode: str | None,
        status: str = "pending",
    ) -> Row:
        cid = consultation_id or uuid.uuid4()
        conn = _sqlite_tx(tx).conn
        await _execute(
            conn,
            "INSERT INTO consultations (id, user_id, prompt, task_type, mode, status, created_at, completed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, NULL)",
            (_uuid_to_blob(cid), user_id, prompt, task_type, mode, status),
        )
        row = await self.fetch_consultation(tx, consultation_id=cid)
        assert row is not None
        return row

    async def append_consultation_response(
        self,
        tx: Transaction,
        *,
        consultation_id: str | bytes | uuid.UUID,
        provider: str,
        model_id: str,
        response: str,
        final_score: float | None = None,
        tokens_in: int | None = None,
        tokens_out: int | None = None,
        latency_ms: int | None = None,
    ) -> Row:
        row = await _fetch_one(
            _sqlite_tx(tx).conn,
            "INSERT INTO consultation_responses "
            "(consultation_id, provider, model_id, response, final_score, tokens_in, tokens_out, latency_ms, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP) RETURNING *",
            (
                _uuid_to_blob(consultation_id),
                provider,
                model_id,
                response,
                final_score,
                tokens_in,
                tokens_out,
                latency_ms,
            ),
        )
        assert row is not None
        out = dict(row)
        out["consultation_id"] = _blob_to_uuid(out.get("consultation_id"))
        return out

    async def fetch_consultation(self, tx: Transaction, *, consultation_id: str | bytes | uuid.UUID) -> Row | None:
        conn = _sqlite_tx(tx).conn
        row = await _fetch_one(
            conn,
            "SELECT id, user_id, prompt, task_type, mode, status, created_at, completed_at "
            "FROM consultations WHERE id = ?",
            (_uuid_to_blob(consultation_id),),
        )
        if row is None:
            return None
        out = dict(row)
        out["id"] = _blob_to_uuid(out.get("id"))
        responses = await _fetch_all(
            conn,
            "SELECT id, consultation_id, provider, model_id, response, final_score, tokens_in, tokens_out, latency_ms, created_at "
            "FROM consultation_responses WHERE consultation_id = ? ORDER BY id",
            (_uuid_to_blob(consultation_id),),
        )
        out["responses"] = [dict(r, consultation_id=_blob_to_uuid(r["consultation_id"])) for r in responses]
        return out

    async def list_consultations(
        self,
        tx: Transaction,
        *,
        user_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Row]:
        where: list[str] = []
        params: list[Any] = []
        if user_id is not None:
            where.append("user_id = ?")
            params.append(user_id)
        if status is not None:
            where.append("status = ?")
            params.append(status)
        sql = "SELECT id, user_id, prompt, task_type, mode, status, created_at, completed_at FROM consultations"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC, id ASC LIMIT ? OFFSET ?"
        rows = await _fetch_all(_sqlite_tx(tx).conn, sql, [*params, limit, offset])
        out: list[Row] = []
        for row in rows:
            item = dict(row)
            item["id"] = _blob_to_uuid(item.get("id"))
            out.append(item)
        return out

    async def record_usage_ledger(
        self,
        tx: Transaction,
        record: UsageLedgerRecord,
    ) -> UsageLedgerResult:
        conn = _sqlite_tx(tx).conn
        auth_method = "api"
        try:
            row = await _fetch_one(
                conn,
                "SELECT auth_method FROM subscription_plans WHERE provider = ? AND plan_name = ?",
                (record.provider, record.tier),
            )
            if row:
                auth_method = str(row["auth_method"] if isinstance(row, dict) else row[0]).lower()
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc).lower():
                raise

        registry_row: Row | None = None
        if auth_method != "subscription" and record.est_cost_usd is None:
            try:
                registry_row = await _fetch_one(
                    conn,
                    """
                    SELECT input_cost_per_mtok, output_cost_per_mtok, metadata AS raw
                    FROM model_registry
                    WHERE provider = ? AND model_id = ?
                    """,
                    (record.provider, record.model),
                )
            except sqlite3.OperationalError as exc:
                if "no such table" not in str(exc).lower():
                    raise
                logger.warning(
                    "usage_ledger model_registry table missing for provider=%s model=%s; recording est_cost_usd=0",
                    record.provider,
                    record.model,
                )
        if auth_method == "subscription":
            est_cost = Decimal("0")
        elif record.est_cost_usd is not None:
            est_cost = Decimal(str(record.est_cost_usd))
        elif registry_row is None:
            logger.warning(
                "usage_ledger model_registry price missing for provider=%s model=%s; recording est_cost_usd=0",
                record.provider,
                record.model,
            )
            est_cost = Decimal("0")
        else:
            input_cost = Decimal(str(registry_row["input_cost_per_mtok"] or 0))
            output_cost = Decimal(str(registry_row["output_cost_per_mtok"] or 0))
            reasoning_cost = output_cost
            raw = registry_row["raw"] if isinstance(registry_row, dict) else None
            if raw:
                try:
                    parsed = json.loads(str(raw))
                    reasoning_cost = Decimal(str(parsed.get("reasoning_cost_per_mtok") or output_cost))
                except (TypeError, ValueError):
                    reasoning_cost = output_cost
            est_cost = (
                Decimal(record.tokens_in) * input_cost
                + Decimal(record.tokens_out) * output_cost
                + Decimal(record.tokens_reasoning) * reasoning_cost
            ) / Decimal(1000000)

        cursor = await _execute(
            conn,
            """
            INSERT INTO usage_ledger (
                provider, model, task_kind, tokens_in, tokens_out,
                tokens_reasoning, est_cost_usd, latency_ms, outcome,
                caller_subsystem, tier, session_id, request_count,
                plan_window_id, path_kind, subscription_amortized
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING id, est_cost_usd
            """,
            (
                record.provider,
                record.model,
                record.task_kind,
                record.tokens_in,
                record.tokens_out,
                record.tokens_reasoning,
                str(est_cost),
                record.latency_ms,
                record.outcome,
                record.caller_subsystem,
                record.tier,
                record.session_id,
                record.request_count,
                record.plan_window_id,
                record.path_kind or "api",
                1 if auth_method == "subscription" else 0,
            ),
        )
        try:
            row = await _maybe_await(cursor.fetchone())
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await _maybe_await(close())
        if row is None:
            raise RuntimeError("usage_ledger insert returned no row")
        return UsageLedgerResult(
            id=int(row["id"] if isinstance(row, dict) else row[0]),
            est_cost_usd=Decimal(str(row["est_cost_usd"] if isinstance(row, dict) else row[1])),
        )

    async def open_existing(self) -> None:
        """Open without creating or upgrading the schema, for reports and maintenance."""
        if self._conn is not None:
            return
        if not self._db_path.is_file():
            raise RuntimeError(f"there is no SQLite database at {self._db_path}")
        conn = await aiosqlite.connect(str(self._db_path)) if aiosqlite is not None else sqlite3.connect(self._db_path)
        try:
            conn.row_factory = _dict_factory
            await self._check_sqlite_version(conn)
            await _execute(conn, "PRAGMA foreign_keys=ON")
            await self._register_functions(conn)
            await self._load_sqlite_vec(conn)
        except BaseException:
            self._vec_loaded = False
            await _call(conn.close)
            raise
        self._memories._expected_embedding_dim = self._resolve_embedding_dim()
        self._conn = conn

    async def require_current_schema(self) -> None:
        """Refuse a store this version has not upgraded, without changing it.

        Check the completed replay, the one-time history conversion and the
        claim schema in the same snapshot as the inline vector copy.
        """
        async with self.transactional(isolation="repeatable_read", readonly=True) as tx:
            try:
                applied = await _fetch_val(
                    tx.conn,
                    """SELECT 1 FROM schema_marker WHERE name = ? AND applied = 1
                       AND EXISTS (SELECT 1 FROM schema_marker WHERE applied = 1
                                   AND name = '0101_memory_version_groups_cleared.sql')""",
                    (_UPGRADE_COMPLETE,),
                )
                if applied:
                    applied = await _fetch_one(
                        tx.conn,
                        "SELECT claim_id, vector_space, claimed_at FROM embedding_store_claim WHERE claim_id = 1",
                    )
                if applied and await _fetch_val(
                    tx.conn,
                    "SELECT 1 FROM memories m WHERE m.embedding IS NOT NULL "
                    "AND NOT EXISTS (SELECT 1 FROM memory_embeddings me WHERE me.memory_id = m.id) LIMIT 1",
                ):
                    applied = None  # the copy of its stored vectors has not finished
            except sqlite3.OperationalError as exc:
                if not any(reason in str(exc).lower() for reason in ("no such table", "no such column")):
                    raise
                applied = None
        if not applied:
            raise SchemaNotUpgradedError(
                f"the database at {self._db_path} has not been upgraded by this version. Back it up with the "
                "version that wrote it, or copy it with `sqlite3 <database> '.backup <copy>'`, then start the "
                "server once to upgrade it. Nothing was changed"
            )

    async def open(self) -> None:
        self._validate_migration_manifest()
        if self._conn is not None:
            return
        if self._db_path != Path(":memory:"):
            self._db_path.parent.mkdir(parents=True, exist_ok=True)
        if aiosqlite is not None:
            conn = await aiosqlite.connect(str(self._db_path))
        else:
            conn = sqlite3.connect(str(self._db_path))
        try:
            await self._initialize_connection(conn)
        except BaseException:
            self._vec_loaded = False
            await _call(conn.close)
            raise
        self._conn = conn

    async def _initialize_connection(self, conn: Any) -> None:
        conn.row_factory = _dict_factory
        await self._check_sqlite_version(conn)
        # Check the existing declaration before changing the upgrade marker.
        await self._check_vec_table_dim(conn)
        await _execute(conn, "PRAGMA journal_mode=WAL")
        await _execute(conn, "PRAGMA foreign_keys=ON")
        await self._register_functions(conn)
        await self._load_sqlite_vec(conn)
        # A distinct key leaves replayable migrations eligible on every open.
        if await _fetch_val(conn, "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_marker'"):
            await _execute(conn, "DELETE FROM schema_marker WHERE name = ?", (_UPGRADE_COMPLETE,))
            await _commit(conn)
        await self._apply_migrations(conn)
        await ensure_sqlite_lock_schema(conn)
        await self._ensure_repository_columns(conn)
        await self._repair_inline_only_embeddings(conn)
        await _execute(conn, "INSERT OR REPLACE INTO schema_marker(name, applied) VALUES (?, 1)", (_UPGRADE_COMPLETE,))
        await _commit(conn)
        await self._create_vec_virtual_table(conn)
        # Wire the configured dim into the memory repository so the runtime
        # search + upsert paths can enforce the same invariant the startup
        # checks established. Without this, a misconfigured embedding
        # endpoint after open() could poison the table or silently degrade
        # search until the next restart.
        self._memories._expected_embedding_dim = self._resolve_embedding_dim()
        # Mirror the vec0 candidate-path tuning onto the repo so
        # ``semantic_search`` (called from the repo) can size the KNN
        # K without reaching back into the backend. The values are
        # constants on the class, but copying them here keeps the repo
        # testable in isolation (SqliteMemoryRepository() can be
        # constructed without a backend and still see consistent
        # tuning).
        self._memories._vec_candidate_multiplier = self._SQLITE_VEC_CANDIDATE_MULTIPLIER
        self._memories._vec_candidate_floor = self._SQLITE_VEC_CANDIDATE_FLOOR
        self._memories._vec_candidate_cap = self._SQLITE_VEC_CANDIDATE_CAP
        await _commit(conn)

    _INLINE_REPAIR_BATCH = 1000
    _VEC_REPAIR_BATCH = 500

    async def _repair_inline_only_embeddings(self, conn: Any) -> None:
        """Copy vectors that only the inline column holds into the table search reads.

        Earlier versions stored the vector of a single created memory inline
        only. The width of the inline column is checked first, with the
        other schema checks.
        """
        await self._check_embedding_dimension(conn)
        repaired = 0
        after = ""
        # One bounded transaction per batch: an interrupted copy keeps what it
        # did and continues at the next open.
        while True:
            copied = await _fetch_all(
                conn,
                "INSERT INTO memory_embeddings(memory_id, embedding) "
                "SELECT m.id, m.embedding FROM memories m WHERE m.id >= ? AND m.embedding IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM memory_embeddings me WHERE me.memory_id = m.id) "
                "ORDER BY m.id LIMIT ? RETURNING memory_id",
                (after, self._INLINE_REPAIR_BATCH),
            )
            # Also after the last, empty pass: it must not leave a transaction open.
            await _commit(conn)
            if not copied:
                break
            after = max(row["memory_id"] for row in copied)
            repaired += len(copied)
        if repaired:
            logger.info("made %d stored vectors available to semantic search", repaired)

    async def _check_sqlite_version(self, conn: Any) -> None:
        raw_version = await _fetch_val(conn, "SELECT sqlite_version()")
        version = tuple(int(part) for part in str(raw_version).split(".")[:3])
        if version < MIN_SQLITE_VERSION:
            required = ".".join(str(part) for part in MIN_SQLITE_VERSION)
            raise RuntimeError(f"SQLite {required}+ is required for UPDATE ... RETURNING support; found {raw_version}")

    async def _register_functions(self, conn: Any) -> None:
        await _call(conn.create_function, "mnemos_cosine_similarity", 2, _cosine_similarity)
        await _call(conn.create_function, "mnemos_content_sha256", 1, _content_hash_for_sqlite)
        await _call(conn.create_function, "mnemos_deletion_timestamp", 1, _deletion_timestamp)
        await _call(conn.create_function, "mnemos_kg_sort_timestamp", 1, _kg_sort_timestamp)
        await _call(conn.create_function, "mnemos_audit_key", 1, _audit_key_for_sqlite)

    async def _load_sqlite_vec(self, conn: Any) -> None:
        try:
            await _call(conn.enable_load_extension, True)
            try:
                await _call(conn.load_extension, "vec0")
            finally:
                await _call(conn.enable_load_extension, False)
            self._vec_loaded = True
            return
        except Exception as exc:
            logger.debug("sqlite-vec load_extension('vec0') unavailable: %s", exc)

        try:  # pragma: no cover - depends on optional sqlite-vec wheel.
            import sqlite_vec

            # The Python wheel calls ``conn.load_extension(...)`` itself,
            # which requires load-extension auth to still be on. The
            # ``enable_load_extension(False)`` in the ``finally`` above
            # turned auth back off, so re-enable it for the duration of
            # the python-loader attempt only.
            await _call(conn.enable_load_extension, True)
            try:
                # aiosqlite owns its raw sqlite3 connection on a worker
                # thread. Use its async API rather than crossing threads.
                await _call(conn.load_extension, sqlite_vec.loadable_path())
            finally:
                await _call(conn.enable_load_extension, False)
            self._vec_loaded = True
        except Exception as exc:  # pragma: no cover - optional path.
            logger.debug("sqlite-vec Python loader unavailable; using cosine UDF fallback: %s", exc)

    @staticmethod
    def _validate_migration_manifest() -> Path:
        migrations_dir = _SQLITE_MIGRATIONS_DIR
        missing = [name for name in SQLITE_MIGRATION_FILES if not (migrations_dir / name).is_file()]
        if missing:
            raise RuntimeError("Missing SQLite migration artifacts: " + ", ".join(missing))
        return migrations_dir

    async def _apply_migrations(self, conn: Any) -> None:
        migrations_dir = self._validate_migration_manifest()
        # Older runs could stop immediately after renaming this column.
        # The first manifest entry indexes it under its original name.
        run_columns = {
            row["name"]: row["notnull"] for row in await _fetch_all(conn, "PRAGMA table_info(morpheus_runs)")
        }
        if "namespace_legacy" in run_columns and "namespace" not in run_columns:
            await _execute(conn, "ALTER TABLE morpheus_runs RENAME COLUMN namespace_legacy TO namespace")
            run_columns["namespace"] = run_columns.pop("namespace_legacy")
        # An existing journal already captures writes. Keep its definitions
        # until 0105 replaces the full set in one transaction. In particular,
        # 0072 split the update trigger into content and metadata triggers.
        installed_journal = await _fetch_val(
            conn, "SELECT 1 FROM sqlite_master WHERE type = 'trigger' "
            "AND name = 'fed_journal_insert'",
        )
        for migration_name in SQLITE_MIGRATION_FILES:
            migration_path = migrations_dir / migration_name
            # Item 11/11a: idempotency marker — destructive migrations
            # (e.g. ``migrations_v6_3_morpheus_runs_parity_sqlite.sql``
            # with its RENAME COLUMN + DROP COLUMN body) need a
            # once-per-DB gate so they don't re-fire on every open().
            # The migration body inserts a row into ``schema_marker``
            # with key = filename and applied = 1 at the end. We skip
            # the file when that row is already present. Pre-marker
            # migrations can resume after existing columns below.
            marker_key = migration_name
            try:
                already_applied = await _fetch_val(
                    conn,
                    "SELECT 1 FROM schema_marker WHERE name = ? AND applied = 1",
                    (marker_key,),
                )
            except sqlite3.OperationalError:
                # schema_marker table doesn't exist yet — this is the
                # first time we've seen the marker machinery. The
                # migration itself will create it if it's the new
                # parity migration. Pre-marker migrations don't care.
                already_applied = None
            if already_applied:
                logger.debug(
                    "sqlite migration %s: schema_marker shows applied=1, skipping",
                    migration_name,
                )
                continue
            try:
                sql = migration_path.read_text()
                if migration_name == "migrations_v6_3_morpheus_runs_parity_sqlite.sql" and run_columns:
                    # Resume the copy if both columns exist. A store with the
                    # nullable column alone has already completed that step.
                    rename = "ALTER TABLE morpheus_runs RENAME COLUMN namespace TO namespace_legacy;"
                    drop = "ALTER TABLE morpheus_runs DROP COLUMN namespace_legacy;"
                    if "namespace_legacy" in run_columns:
                        sql = sql.replace(rename, "").replace("ALTER TABLE morpheus_runs ADD COLUMN namespace TEXT;", "")
                    elif run_columns.get("namespace") == 0:
                        sql = sql[: sql.index(rename)] + sql[sql.index(drop) + len(drop) :]
                    sql = re.sub(
                        r"^ALTER TABLE morpheus_runs ADD COLUMN (\w+) [^;]+;",
                        lambda m: "" if m[1] != "namespace" and m[1] in run_columns else m[0],
                        sql, flags=re.MULTILINE,
                    )
                if installed_journal and migration_name in {
                    "0062_federation_journal.sql",
                    "0064_federation_journal_dialects.sql",
                    "migrations_v7_2_federation_journal_narrow_trigger_sqlite.sql",
                    "migrations_v7_5_federation_journal_metadata_only_sqlite.sql",
                }:
                    sql = re.sub(
                        r"^DROP TRIGGER IF EXISTS fed_journal_\w+;\n"
                        r"|^CREATE TRIGGER (?:IF NOT EXISTS )?fed_journal_\w+\b.*?^END;\n",
                        "", sql, flags=re.MULTILINE | re.DOTALL,
                    )
                await _executescript(conn, sql)
            except sqlite3.OperationalError as exc:
                # SQLite ``ALTER TABLE ADD COLUMN`` cannot be wrapped
                # in IF NOT EXISTS and re-running it on a column that
                # already exists raises ``duplicate column name``.
                if "duplicate column name" not in str(exc).lower():
                    raise
                # executescript may have started an explicit transaction.
                await _rollback(conn)
                if migration_name == "migrations_v6_3_morpheus_runs_parity_sqlite.sql":
                    # A concurrent conversion may have completed after our
                    # initial probe. Only its committed marker proves success.
                    if not await _fetch_val(
                        conn, "SELECT 1 FROM schema_marker WHERE name = ? AND applied = 1", (migration_name,),
                    ):
                        raise
                    continue
                if migration_name in {
                    "0038_oauth_sessions_consultations.sql",
                    "0048_memory_versions_visibility.sql",
                    "0067_federation_sync_counters.sql",
                    "0069_federation_sync_skipped_deleted.sql",
                    "0081_federation_peer_power_managed.sql",
                    "0083_memory_audit_key.sql",
                    "0087_retrieval_weight.sql",
                    "0092_embedding_vector_space.sql",
                    "migrations_v4_2_morpheus_consolidate_sqlite.sql",
                    "migrations_v4_2_morpheus_extract_sqlite.sql",
                    "migrations_v4_2_persephone.sql",
                    "migrations_v5_0_consolidated_at_sqlite.sql",
                    "migrations_v5_0_2_artemis_dedup_sqlite.sql",
                    "migrations_v7_1_model_registry_repository_sqlite.sql",
                    "migrations_v7_4_federation_replica_health_sqlite.sql",
                    "migrations_v7_5_federation_journal_metadata_only_sqlite.sql",
                }:
                    # These additive scripts have more work after ADD COLUMN.
                    # Keep the remaining columns, indexes, triggers and backfills.
                    # The separate rename/drop migration uses its own marker.
                    additions = re.compile(r"^ALTER TABLE (\w+)\s+ADD COLUMN (\w+) [^;]+;", re.MULTILINE)
                    for match in additions.finditer(sql):
                        if await _fetch_val(
                            conn, "SELECT 1 FROM pragma_table_info(?) WHERE name = ? COLLATE NOCASE", match.groups(),
                        ):
                            sql = sql.replace(match.group(), "", 1)
                    # These scripts create their final index after backfill.
                    # Keep completed upgrades free of full-table updates.
                    completed_index = {
                        "migrations_v5_0_consolidated_at_sqlite.sql": "idx_memories_consolidated_at",
                        "migrations_v5_0_2_artemis_dedup_sqlite.sql": "idx_memories_owner_namespace_content_hash_active",
                        "0083_memory_audit_key.sql": "idx_memories_audit_key",
                    }.get(migration_name)
                    if completed_index and await _fetch_val(
                        conn, "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?", (completed_index,),
                    ):
                        sql = re.sub(r"^UPDATE memories\b[^;]+;", "", sql, count=1, flags=re.MULTILINE)
                    await _executescript(conn, sql)
                else:
                    logger.debug("sqlite migration %s: column already present (%s)", migration_name, exc)

    async def _ensure_repository_columns(self, conn: Any) -> None:
        # PINAKES source trust: the review adapter's column list names
        # ``source_metadata``, so a database whose review table predates the
        # column fails every read until it is added. The migration manifest
        # adds it on an upgraded database, but a database created after the
        # table existed (or opened with a manifest that ran a swallowed
        # duplicate-column migration) must not depend on that alone; the probe
        # is idempotent and cheap.
        await self._ensure_columns(conn, "pinakes_review", {"source_metadata": "source_metadata TEXT"})
        # Verify the full 0092 contract even on a database with a marker.
        await self._ensure_columns(
            conn,
            "memory_embedding_models",
            {
                "vector_space": "vector_space TEXT",
                "vector_dimension": "vector_dimension INTEGER",
                "attribution": "attribution TEXT NOT NULL DEFAULT 'recorded'",
            },
        )
        await _execute(
            conn,
            "CREATE INDEX IF NOT EXISTS ix_memory_embedding_models_space ON memory_embedding_models (vector_space)",
        )
        for name, event in (
            ("update", "UPDATE OF embedding ON memory_embeddings WHEN OLD.embedding IS NOT NEW.embedding"),
            ("delete", "DELETE ON memory_embeddings"),
            # INSERT OR REPLACE removes the old row without a delete trigger.
            ("insert", "INSERT ON memory_embeddings"),
        ):
            row = "NEW" if name == "insert" else "OLD"
            await _execute(
                conn,
                f"CREATE TRIGGER IF NOT EXISTS embedding_model_forget_{name} AFTER {event} BEGIN "
                f"DELETE FROM memory_embedding_models WHERE memory_id = {row}.memory_id; END",
            )
        for table in (
            "memory_versions",
            "kg_triples",
            "graeae_consultations",
            "memory_branches",
            "session_messages",
            "session_memory_injections",
            "graeae_audit_log",
            "journal",
            "entities",
        ):
            await self._ensure_columns(conn, table, {"deleted_at": "deleted_at TEXT"})
        await self._ensure_columns(conn, "webhook_subscriptions", {"description": "description TEXT"})
        # Existing databases predate chain_algo. Backfill it as sha256-v1: those
        # rows were signed by the legacy unkeyed hash, and labelling them is what
        # lets the verifier check them WITHOUT re-signing a tamper-evident log.
        await self._ensure_columns(conn, "graeae_audit_log", {"chain_algo": "chain_algo TEXT"})
        await _execute(
            conn,
            "UPDATE graeae_audit_log SET chain_algo='sha256-v1' WHERE chain_algo IS NULL",
        )
        await self._ensure_columns(
            conn,
            "sessions",
            {
                "model": "model TEXT NOT NULL DEFAULT 'gpt-4o'",
                "last_activity": "last_activity TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP",
                "message_count": "message_count INTEGER NOT NULL DEFAULT 0",
                "total_tokens": "total_tokens INTEGER NOT NULL DEFAULT 0",
                "deleted_at": "deleted_at TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "session_messages",
            {
                "model": "model TEXT",
                "tokens_used": "tokens_used INTEGER",
                "memories_injected": "memories_injected INTEGER",
                "deleted_at": "deleted_at TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "session_memory_injections",
            {
                "message_id": "message_id TEXT",
                "injection_timestamp": "injection_timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP",
                "deleted_at": "deleted_at TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "oauth_providers",
            {
                "name": "name TEXT",
                "display_name": "display_name TEXT",
                "kind": "kind TEXT NOT NULL DEFAULT 'oidc'",
                "enabled": "enabled INTEGER NOT NULL DEFAULT 1",
                "issuer_url": "issuer_url TEXT",
                "scope": "scope TEXT NOT NULL DEFAULT 'openid email profile'",
                "authorize_url": "authorize_url TEXT",
                "token_url": "token_url TEXT",
                "userinfo_url": "userinfo_url TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "oauth_identities",
            {
                "provider": "provider TEXT",
                "external_id": "external_id TEXT",
                "display_name": "display_name TEXT",
                "raw_claims": "raw_claims TEXT NOT NULL DEFAULT '{}'",
                "last_login_at": "last_login_at TEXT",
                "created": "created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP",
            },
        )
        await self._ensure_columns(
            conn,
            "oauth_sessions",
            {
                "session_id": "session_id TEXT",
                "identity_id": "identity_id TEXT",
                "user_agent": "user_agent TEXT",
                "ip_address": "ip_address TEXT",
                "last_used_at": "last_used_at TEXT",
                "revoked_at": "revoked_at TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "state",
            {
                "updated_by": "updated_by TEXT",
                "version": "version INTEGER NOT NULL DEFAULT 1",
                "deleted_at": "deleted_at TEXT",
            },
        )
        await self._ensure_columns(
            conn,
            "memories",
            {
                "federation_remote_updated": "federation_remote_updated TEXT",
                "archived_at": "archived_at TEXT",
                "consolidated_into": "consolidated_into TEXT",
                "consolidated_at": "consolidated_at TEXT",
                "deleted_at": "deleted_at TEXT",
                "content_hash": "content_hash TEXT",
            },
        )
        await _execute(
            conn,
            "UPDATE memories SET content_hash = mnemos_content_sha256(content) WHERE content_hash IS NULL",
        )
        await self._ensure_columns(
            conn,
            "federation_peers",
            {
                "auth_token": "auth_token TEXT",
                "namespace_filter": "namespace_filter TEXT",
                "category_filter": "category_filter TEXT",
                "sync_interval_secs": "sync_interval_secs INTEGER NOT NULL DEFAULT 300",
                "last_sync_cursor": "last_sync_cursor TEXT",
                "last_error": "last_error TEXT",
                "last_error_at": "last_error_at TEXT",
                "total_pulled": "total_pulled INTEGER NOT NULL DEFAULT 0",
                "compat_mode": "compat_mode TEXT NOT NULL DEFAULT 'strict'",
                "peer_mnemos_version": "peer_mnemos_version TEXT",
                # Sleeping-peer state (docs/federation-sleeping-peers.md):
                # the operator's per-peer flag and the reachability sample the
                # backoff gate reads. Probe-gated so a database that already
                # carries them is untouched.
                "power_managed": "power_managed INTEGER NOT NULL DEFAULT 0",
                "last_unreachable_at": "last_unreachable_at TEXT",
                "last_unreachable_reason": "last_unreachable_reason TEXT",
                "last_schema_check_at": "last_schema_check_at TEXT",
                "created": "created TEXT",
                "updated": "updated TEXT",
                "copy_embeddings": "copy_embeddings INTEGER NOT NULL DEFAULT 0",
            },
        )
        await self._ensure_columns(
            conn,
            "federation_sync_log",
            {
                "started_at": "started_at TEXT",
                "finished_at": "finished_at TEXT",
                "memories_pulled": "memories_pulled INTEGER NOT NULL DEFAULT 0",
                "memories_new": "memories_new INTEGER NOT NULL DEFAULT 0",
                "memories_updated": "memories_updated INTEGER NOT NULL DEFAULT 0",
                "cursor_before": "cursor_before TEXT",
                "cursor_after": "cursor_after TEXT",
                # F-1: wire events vs applied rows, and the F-5 embedding gap.
                "events_received": "events_received INTEGER NOT NULL DEFAULT 0",
                "rows_without_embedding": "rows_without_embedding INTEGER NOT NULL DEFAULT 0",
                # F-2: inbound events a locally soft-deleted replica skipped.
                "skipped_deleted": "skipped_deleted INTEGER NOT NULL DEFAULT 0",
            },
        )

    async def _ensure_columns(self, conn: Any, table: str, definitions: dict[str, str]) -> None:
        rows = await _fetch_all(conn, f"PRAGMA table_info({table})")
        existing = {row["name"] for row in rows}
        for column, definition in definitions.items():
            if column not in existing:
                await _execute(conn, f"ALTER TABLE {table} ADD COLUMN {definition}")

    # SQLite vec0 native candidate-path tuning (constants are class-scope
    # so a test that wires up a backend without ``open()`` still sees
    # the published tuning values). Multiplier / floor / cap together
    # define the bounded re-query budget used by ``semantic_search``.
    _SQLITE_VEC_CANDIDATE_MULTIPLIER = 10
    _SQLITE_VEC_CANDIDATE_FLOOR = 100
    _SQLITE_VEC_CANDIDATE_CAP = 2000

    async def _create_vec_virtual_table(self, conn: Any) -> None:
        self._memories._vec_index_complete = False
        # M8: the inline ``memories.embedding`` JSON column is what a
        # non-vec0 install searches, and nothing else re-checks it — the
        # guards below only cover the vec0 table and memory_embeddings.
        await self._check_embedding_dimension(conn)
        # This health flag is shared by every connection/process. Canonical
        # writes invalidate it even when they bypass the embedding repository.
        await _execute(
            conn,
            "CREATE TABLE IF NOT EXISTS memory_embedding_index_state "
            "(id INTEGER PRIMARY KEY CHECK(id=1), complete INTEGER NOT NULL)",
        )
        await _execute(conn, "INSERT OR IGNORE INTO memory_embedding_index_state VALUES (1,0)")
        await _execute(conn, "UPDATE memory_embedding_index_state SET complete=0 WHERE id=1")
        for operation in ("INSERT", "UPDATE", "DELETE"):
            await _execute(
                conn,
                f"CREATE TRIGGER IF NOT EXISTS vec_dirty_{operation.lower()} "
                f"AFTER {operation} ON memory_embeddings BEGIN "
                "UPDATE memory_embedding_index_state SET complete=0 WHERE id=1; END",
            )
        await _commit(conn)
        dim = self._resolve_embedding_dim()
        existing_vec_dim = await self._check_vec_table_dim(conn)
        # Rebuild legacy metadata-only/L2 vec0 schemas with an indexed text
        # identity and cosine distance. Keep canonical embeddings for backfill.
        if existing_vec_dim is not None and self._vec_loaded:
            aux = await _sqlite_vec_aux_columns(conn, "memory_embedding_vec")
            definition = await _fetch_val(conn, "SELECT sql FROM sqlite_master WHERE name = 'memory_embedding_vec'")
            normalized_definition = str(definition).lower().replace(" ", "")
            if (
                "memory_id" not in aux
                or "distance_metric=cosine" not in normalized_definition
                or "memory_idtextprimarykey" not in normalized_definition
            ):
                logger.warning(
                    "Rebuilding legacy sqlite vec0 table with a text primary key "
                    "and cosine distance. Canonical memory_embeddings remain intact; "
                    "search uses them until backfill completes."
                )
                await _execute(conn, "DROP TABLE memory_embedding_vec")
                existing_vec_dim = None
        # Guard 2: scan ALL fallback memory_embeddings rows. Stale-dim rows
        # would silently score 0.0 in cosine similarity against new-dim
        # queries — search degrades to "rank by recency" with no warning.
        # We can't trust a single-row sample because a DB poisoned before
        # the runtime dim guard landed (c9007dd) can have mixed-dim rows.
        fb_histogram = await self._scan_fallback_embedding_dims(conn)
        bad_dims = {d: c for d, c in fb_histogram.items() if d != dim}
        if bad_dims:
            shape = ", ".join(f"dim={d} x{c}" for d, c in sorted(bad_dims.items()))
            raise RuntimeError(
                f"SQLite fallback embedding dimension mismatch: "
                f"memory_embeddings has {sum(bad_dims.values())} rows at "
                f"non-configured dims ({shape}); MNEMOS_EMBEDDING_DIM "
                f"resolves to {dim}. Keep the existing width or stop writers, back up the database, "
                "export a full bundle and import it into a new store (docs/EMBEDDING_MODEL.md)."
            )
        if not self._vec_loaded:
            return
        try:
            await _execute(
                conn,
                # Text identity supports targeted updates and bounded backfill
                # lookups. Authorization still comes from canonical memories.
                f"CREATE VIRTUAL TABLE IF NOT EXISTS memory_embedding_vec "
                f"USING vec0(memory_id TEXT PRIMARY KEY, embedding float[{dim}] distance_metric=cosine)",
            )
            await _commit(conn)
            self._memories._vec_index_complete = await self._repair_vec_index(conn)
        except Exception as exc:
            await _rollback(conn)
            self._vec_loaded = False
            logger.debug("sqlite-vec virtual table creation failed; using fallback memory_embeddings table: %s", exc)

    @staticmethod
    async def _begin_vec_batch(conn: Any, version: int) -> bool:
        """Hold the writer slot only for a batch selected from an unchanged store."""
        await _execute(conn, "BEGIN IMMEDIATE")
        # data_version changes on commits from other connections only.
        if await _fetch_val(conn, "PRAGMA data_version") != version:
            await _rollback(conn)
            return False
        return True

    async def _repair_vec_index(self, conn: Any) -> bool:
        """Commit each repair page with native search disabled until verification."""
        version = await _fetch_val(conn, "PRAGMA data_version")
        stale_sql = """
            SELECT v.memory_id AS memory_id FROM memory_embedding_vec v
            WHERE NOT EXISTS (SELECT 1 FROM memory_embeddings m WHERE m.memory_id = v.memory_id)
            LIMIT ?
        """
        while stale := await _fetch_all(conn, stale_sql, (self._VEC_REPAIR_BATCH,)):
            if not await self._begin_vec_batch(conn, version):
                return False
            for row in stale:
                await _execute(conn, "DELETE FROM memory_embedding_vec WHERE memory_id = ?", (row["memory_id"],))
            await _commit(conn)
        if not await self._backfill_vec_table(conn, version=version):
            return False
        # Check both directions before taking the final, short publication lock.
        if await _fetch_one(conn, stale_sql, (1,)) or await _fetch_one(
            conn,
            """SELECT 1 FROM memory_embeddings m WHERE NOT EXISTS (
                   SELECT 1 FROM memory_embedding_vec v
                   WHERE v.memory_id = m.memory_id AND v.embedding = vec_f32(m.embedding))
               LIMIT 1""",
        ):
            return False
        if not await self._begin_vec_batch(conn, version):
            return False
        await _execute(conn, "UPDATE memory_embedding_index_state SET complete=1 WHERE id=1")
        await _commit(conn)
        return True

    async def _backfill_vec_table(self, conn: Any, *, version: int | None = None) -> bool:
        """Repair missing/stale vectors in bounded pages; preserve unchanged rows.

        Any failure keeps native candidates disabled until a complete rebuild.
        Canonical embeddings remain the fallback search authority.
        """
        # Bound Python memory during upgrades. Unchanged rows need no write;
        # comparing packed vectors also repairs stale indexes with equal row
        # counts. A partial rebuild must never become the search authority.
        # Validate even unchanged indexed vectors: a single NULL cosine
        # distance can fill the native window ahead of legitimate matches.
        after_checked = ""
        while True:
            canonical = await _fetch_all(
                conn,
                "SELECT memory_id,embedding FROM memory_embeddings WHERE memory_id > ? ORDER BY memory_id LIMIT 500",
                (after_checked,),
            )
            if not canonical:
                break
            for row in canonical:
                try:
                    vector = json.loads(row["embedding"])
                except (TypeError, ValueError):
                    vector = []
                if not _vec_cosine_safe(vector):
                    logger.warning("sqlite-vec cosine-unsafe canonical vector; using authoritative scan")
                    return False
            after_checked = canonical[-1]["memory_id"]
        synced = 0
        complete = True
        after = ""
        while True:
            try:
                rows = await _fetch_all(
                    conn,
                    "SELECT me.memory_id, me.embedding FROM memory_embeddings me "
                    "WHERE me.memory_id > ? AND NOT EXISTS ("
                    "SELECT 1 FROM memory_embedding_vec v WHERE v.memory_id = me.memory_id "
                    "AND v.embedding = vec_f32(me.embedding)) "
                    "ORDER BY me.memory_id LIMIT ?",
                    (after, self._VEC_REPAIR_BATCH),
                )
            except sqlite3.OperationalError as exc:
                logger.warning("sqlite-vec backfill unavailable; using authoritative scan: %s", exc)
                return False
            if not rows:
                break
            if version is not None and not await self._begin_vec_batch(conn, version):
                return False
            for row in rows:
                memory_id = row["memory_id"] if isinstance(row, dict) else row[0]
                embedding = row["embedding"] if isinstance(row, dict) else row[1]
                after = memory_id
                if not memory_id or embedding is None:
                    complete = False
                    continue
                try:
                    await _execute(conn, "DELETE FROM memory_embedding_vec WHERE memory_id = ?", (memory_id,))
                    await _execute(
                        conn,
                        "INSERT INTO memory_embedding_vec(embedding, memory_id) VALUES (?, ?)",
                        (embedding, memory_id),
                    )
                    synced += 1
                except sqlite3.OperationalError as exc:
                    complete = False
                    logger.warning("sqlite-vec backfill skipped %s; using authoritative scan: %s", memory_id, exc)
            if version is not None:
                await _commit(conn)
                if not complete:
                    return False
        if synced:
            logger.debug(
                "sqlite-vec backfill complete: synced=%d rows into memory_embedding_vec",
                synced,
            )
        return complete

    async def _check_vec_table_dim(self, conn: Any) -> int | None:
        """A vec0 declaration fixes the width even when it holds no vectors."""
        existing = await self._existing_vec_table_dim(conn)
        dim = self._resolve_embedding_dim()
        if existing is not None and existing != dim:
            raise RuntimeError(
                f"SQLite vec0 dimension mismatch: memory_embedding_vec exists "
                f"at dim={existing} but MNEMOS_EMBEDDING_DIM resolves "
                f"to {dim}. Keep the existing width or stop writers, back up the database, "
                "export a full bundle and import it into a new store (docs/EMBEDDING_MODEL.md)."
            )
        return existing

    async def _existing_vec_table_dim(self, conn: Any) -> Optional[int]:
        """Return the embedded float[N] dim of memory_embedding_vec if it exists.

        Returns None if the table doesn't exist (fresh install) or if the DDL
        can't be parsed. Parses the DDL string from sqlite_master.sql; format is
        ``CREATE VIRTUAL TABLE ... USING vec0(embedding float[<N>])`` where N
        is a positive integer.
        """
        row = await _fetch_one(
            conn,
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='memory_embedding_vec'",
        )
        if not row:
            return None
        ddl = row.get("sql") if isinstance(row, dict) else row[0]
        if not ddl:
            return None
        match = re.search(r"float\[(\d+)\]", ddl, re.IGNORECASE)
        if not match:
            return None
        try:
            return int(match.group(1))
        except ValueError:
            return None

    async def _scan_fallback_embedding_dims(self, conn: Any) -> dict[int, int]:
        """Return a histogram of {dim: row_count} across all memory_embeddings.

        A DB that was running BEFORE the runtime dim guard landed could have
        accumulated mixed-dim rows from a misconfigured embedding endpoint
        (e.g. the model was switched mid-flight). Sampling a single row could
        miss this — if the sample happened to match the configured dim,
        startup would succeed while stale-dim rows lurked in the table and
        silently scored 0.0 in cosine similarity.

        This scans every row. The query uses sqlite's json_array_length
        which is O(1) per row given the stored format. For the the production host fleet
        (~9k memories) this is millisecond-scale at boot. Returns empty
        dict if the table is absent or has no rows.
        """
        row_meta = await _fetch_one(
            conn,
            "SELECT name FROM sqlite_master WHERE type='table' AND name='memory_embeddings'",
        )
        if not row_meta:
            return {}
        rows = await _fetch_all(
            conn,
            "SELECT json_array_length(embedding) AS dim, COUNT(*) AS cnt "
            "FROM memory_embeddings WHERE embedding IS NOT NULL "
            "GROUP BY json_array_length(embedding)",
        )
        histogram: dict[int, int] = {}
        for r in rows:
            dim = r.get("dim") if isinstance(r, dict) else r[0]
            cnt = r.get("cnt") if isinstance(r, dict) else r[1]
            if dim is None:
                continue
            try:
                histogram[int(dim)] = int(cnt)
            except (TypeError, ValueError):
                continue
        return histogram

    async def _check_embedding_dimension(self, conn: Any) -> None:
        """Cross-check the configured dim against the live SQLite embedding tables.

        M8: the vec0 guards in :meth:`_create_vec_virtual_table` cover the
        virtual table and the canonical fallback rows, but not the plain
        ``memories.embedding`` JSON column another writer may have filled at
        a different width (a federation copy, a backfill script, an older
        process). With sqlite-vec loaded the vec0 table is the search
        authority; without it the JSON column is. Either way a width that
        disagrees with the configuration is reported loudly at startup
        instead of degrading search silently.
        """
        configured = self._resolve_embedding_dim()
        table = await _fetch_one(
            conn,
            "SELECT name FROM sqlite_master WHERE type='table' AND name='memories'",
        )
        if not table:
            return
        columns = await _fetch_all(conn, "PRAGMA table_info(memories)")
        names = {(row.get("name") if isinstance(row, dict) else row[1]) for row in columns}
        if "embedding" not in names:
            return
        rows = await _fetch_all(conn, SQLITE_STORED_WIDTHS.format(table="memories"))
        width = one_stored_width({-1 if row["width"] is None else int(row["width"]) for row in rows})
        if width is None:
            return
        if warn_embedding_dimension_mismatch(configured, width):
            # M8: a structured mismatch on EVERY engine, not a plain
            # RuntimeError here. The shared constructor carries
            # configured_dim, column_dim, engine and code; the message never
            # carries a DSN, password or host.
            error = embedding_dim_mismatch_error(configured, width, engine="sqlite")
            if error is not None:
                raise error
            # Unreachable: width is an int, so
            # embedding_dim_mismatch_error will return non-None. The fallback
            # is removed to satisfy the requirement that ALL engines raise
            # EmbeddingDimMismatch.
            raise EmbeddingDimMismatch(  # pragma: no cover - defensive
                f"SQLite embedding dimension mismatch: memories.embedding stores "
                f"{width}-dimensional vectors but MNEMOS_EMBEDDING_DIM resolves to "
                f"{configured}. Refusing to start; re-embed the rows at the "
                f"configured dimension or set MNEMOS_EMBEDDING_DIM to {width}.",
                configured_dim=configured,
                column_dim=width,
                engine="sqlite",
            )

    def _resolve_embedding_dim(self) -> int:
        # Settings can be None in tests + lite-CLI paths. Fall back to 768
        # (nomic-embed-text default) when no override is available.
        try:
            dim = self._settings.database.embedding_dim
        except AttributeError:
            return 768
        # sqlite-vec's SQLITE_VEC_VEC0_MAX_DIMENSIONS upstream caps at 8192;
        # values above silently fail the CREATE VIRTUAL TABLE and drop us to
        # the slower JSON/UDF path. Reject those before they bite.
        if not isinstance(dim, int) or dim < 1 or dim > 8192:
            logger.warning(
                "MNEMOS_EMBEDDING_DIM=%r out of supported range [1, 8192] "
                "(sqlite-vec SQLITE_VEC_VEC0_MAX_DIMENSIONS); falling back to "
                "768. Set the env var to your model's actual dim.",
                dim,
            )
            return 768
        return dim

    async def embedding_column_dim(self, tx: Transaction | None = None) -> int | None:
        """Facade exposure of the repository ABC method.

        The F-6 startup contract (``verify_startup_embedding_contract``)
        asks the *backend* for the live column width; when called without a
        transaction it reads through the backend's own live connection.
        """
        if tx is not None:
            return await self._memories.embedding_column_dim(tx)
        if self._conn is None:
            return None
        from mnemos.persistence.schema import read_sqlite_embedding_column_dim

        return await read_sqlite_embedding_column_dim(self._conn)

    @asynccontextmanager
    async def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncIterator[Transaction]:
        """Open a SQLite transaction.

        Isolation, honestly: SQLite has no READ COMMITTED / REPEATABLE READ /
        SERIALIZABLE vocabulary. It has DEFERRED / IMMEDIATE / EXCLUSIVE
        *locking* modes. Rather than pretend the names map, this method
        provides the CONSISTENCY GUARANTEE each level names, using the
        mechanism SQLite actually has, and refuses anything it cannot honor.

        * Default (``isolation=None``) keeps the historical ``BEGIN IMMEDIATE``
          -- a write transaction that takes the reserved lock up front. Every
          existing caller is therefore byte-for-byte unchanged.

        * ``repeatable_read`` / ``serializable`` with ``readonly=True`` uses
          ``BEGIN DEFERRED`` plus an immediate probe read. In WAL mode (which
          this backend enables: ``PRAGMA journal_mode=WAL``) a read
          transaction observes the database as of its first read and sees
          nothing any writer commits afterwards, for its whole lifetime. That
          IS a snapshot -- the same consistency property the other five
          backends give under REPEATABLE READ, reached by a different route.

          The probe read is load-bearing, not decoration. ``BEGIN DEFERRED``
          acquires nothing until the first statement touches the database, so
          without it the snapshot would be pinned at the first *real* query
          and anything committed in between would leak in. ``SELECT 1 FROM
          sqlite_schema LIMIT 1`` pins it at entry, matching the other
          backends' behaviour of establishing the snapshot at BEGIN.

          SERIALIZABLE is accepted as an alias here because, for a READ-ONLY
          transaction, a stable snapshot IS serializable with respect to
          concurrent writers -- there are no writes of our own to order.

        * A write-intent transaction at ``repeatable_read`` is refused rather
          than silently downgraded, because DEFERRED + writes would escalate
          mid-transaction and could abort with SQLITE_BUSY partway through --
          strictly worse than telling the caller up front.

        What ``readonly=True`` IS enforced (backlog F-01):

        * SQLite has no ``START TRANSACTION READ ONLY`` keyword, so the
          prohibition is enforced with the mechanism SQLite actually has:
          ``PRAGMA query_only=1`` is set immediately after BEGIN and restored
          to the connection's prior value in a ``finally`` block -- on commit,
          on rollback, on any exception, and when the body is abandoned
          (GeneratorExit) -- so a write or DDL statement issued inside a
          ``readonly=True`` scope raises ``sqlite3.OperationalError`` ("attempt
          to write a readonly database") and the transaction is rolled back,
          matching what the other five backends' servers reject natively.
          Nested savepoint scopes stay safe under it (a savepoint's ROLLBACK
          TO/RELEASE are not write operations).
        * The restore is unconditional: the single serialized connection this
          backend funnels every statement through is never left with
          ``query_only`` set after the transaction ends, in any exit path.
        """
        if self._closed:
            raise RuntimeError("SQLite backend is closed")
        if isolation is not None and isolation not in (
            "read_committed",
            "repeatable_read",
            "serializable",
        ):
            raise ValueError(f"unsupported isolation level for SQLite: {isolation!r}")
        snapshot_read = readonly and isolation in ("repeatable_read", "serializable")
        if isolation in ("repeatable_read", "serializable") and not readonly:
            raise ValueError(
                f"SQLite can only provide {isolation!r} semantics for a "
                "read-only transaction (readonly=True). A write transaction "
                "under BEGIN DEFERRED would escalate its lock mid-flight and "
                "can fail with SQLITE_BUSY after partial work; use the "
                "default isolation (BEGIN IMMEDIATE) for writes."
            )
        async with self._lock:
            if self._conn is None:
                await self.open()
            assert self._conn is not None
            conn = self._conn
            tx = SqliteTransaction(conn)
            prior_query_only = None
            try:
                await _execute(conn, "BEGIN DEFERRED" if snapshot_read else "BEGIN IMMEDIATE")
                if snapshot_read:
                    # Pin the WAL read snapshot now.
                    await _fetch_val(conn, "SELECT 1 FROM sqlite_schema LIMIT 1")
                if readonly:
                    prior_query_only = int(await _fetch_val(conn, "PRAGMA query_only") or 0)
                    await _execute(conn, "PRAGMA query_only=1")
                yield tx
                if not tx.closed:
                    await tx.commit()
            except BaseException:
                if not tx.closed:
                    try:
                        await tx.rollback()
                    except BaseException:
                        await self._discard_connection(conn)
                        raise
                raise
            finally:
                if prior_query_only is not None and self._conn is conn:
                    try:
                        await _execute(conn, f"PRAGMA query_only={prior_query_only}")
                    except BaseException:
                        await self._discard_connection(conn)
                        raise

    async def _discard_connection(self, conn: Any) -> None:
        self._conn = None
        self._vec_loaded = False
        await _call(conn.close)

    async def fetch_server_now(self, tx: Transaction) -> datetime:
        """SQLite's clock is the same process clock this code runs on.

        There is no separate database server, so "DB time" and "app time" are
        by definition identical here and the skew this accessor guards against
        on client/server backends cannot occur. The process clock is read
        directly, at microsecond precision: ``CURRENT_TIMESTAMP`` resolves to
        whole seconds, and an anchor coarser than the timestamps the rows
        carry would leave out rows written earlier in the same second.
        """
        _ = tx
        return datetime.now(timezone.utc)

    async def insert_pantheon_routing_audit(
        self,
        tx: Transaction,
        record: Mapping[str, Any],
    ) -> None:
        cost_usd = record.get("cost_usd")
        if isinstance(cost_usd, Decimal):
            cost_usd = float(cost_usd)
        await _execute(
            _sqlite_tx(tx).conn,
            """
            INSERT INTO pantheon_routing_audit
                   (request_id, tenant_user_id, alias_or_model, resolved_to, outcome,
                    latency_ms, tokens_in, tokens_out, cost_usd, error_class, payload)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
    def pinakes_records(self) -> CompiledRecordRepository:
        """PINAKES compiled-record storage contract (ID_EGO_ARCHITECTURE section 3)."""
        return self._pinakes_records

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

    async def ping(self) -> bool:
        try:
            await self.open()
            assert self._conn is not None
            await _fetch_val(self._conn, "SELECT 1")
            return True
        except Exception:
            return False

    async def close(self) -> None:
        if self._closed:
            return
        if self._conn is not None:
            await _call(self._conn.close)
        self._conn = None
        self._closed = True

    supports_mcp_audit = True

    @property
    def mcp_audit(self):
        from mnemos.persistence.mcp_audit import MCPAuditWriter

        path = None if self._db_path == Path(":memory:") else self._db_path
        return MCPAuditWriter(self, "sqlite", sqlite_path=path)
