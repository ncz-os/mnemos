"""Oracle persistence backend for MNEMOS.

Wraps a ``python-oracledb`` async connection pool and exposes
ABC-conformant subclasses for every repository surface
(``memories``, ``kg_triples``, ``memory_versions``, ``memory_branches``,
``compression``, ``webhooks``, ``consultations_audit``, ``federation``,
``state_kv``) plus :class:`OracleBackend` and a transactional context.

Each repo instantiates with full :class:`~abc.ABC` coverage. Methods
that have real implementations against the Oracle schema land in this
module; method bodies awaiting the Oracle 26ai VECTOR / Text rollout
or the namespace-policy visibility predicate raise
:class:`NotImplementedError` at call time (not attribute access), so
attribute lookups remain safe across the whole backend graph.

See ``docs/oracle-port-status.md`` for the running M7 plan.
"""

from __future__ import annotations

import hashlib

from mnemos.core.identity_sql import identity_comparison as _identity_match
from mnemos.persistence.base import require_one_per_number
from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.core.embedding_identity import float32_text
from mnemos.persistence.branch_log import LOG_COLUMNS, branch_commit_ids, checked_branch_heads, commits_in_walk_order
from mnemos.persistence.deletion_log import CONTENT_NOT_RECORDED, naive_utc_timestamp, record_direct_deletion
from mnemos.persistence.embedding_models import EmbeddingModelMixin
from mnemos.persistence.memory_references import (
    VAULT_DELETION_SOURCE,
    prepare_direct_removal,
    release_attached_graph_rows,
    rollback_source,
    vault_designated_run_ids,
)
from mnemos.persistence.portability_state import BranchPortabilityMixin, MemoryLineagePortabilityMixin
from mnemos.persistence.pinakes_source_impact import track_source_mutation
from mnemos.persistence.identity_lock import ensure_dbapi_identity_lock_schema, lock_memory_identities
from mnemos.persistence.supersession import SupersessionMixin
from mnemos.persistence.version_snapshot import (
    MISSING_CONTENT,
    UNRESOLVED_IDENTITY,
    _ROW_LOCK,
    VersionSnapshotMixin,
    branch_row_id,
    report_repeated_version_numbers,
    resolved_version_scope,
)
from mnemos.persistence.worker_lifecycle import _Ops
from mnemos.persistence.oracle_helpers import (
    _call,
    clob_filter_value,
    _conn_from_tx,
    _materialize_value,
    _row_to_dict,
    _fetch_all_dicts,
)
from mnemos.persistence.oracle_audit import OracleAuditChainRepository, OracleAuditJournalMixin
from mnemos.persistence.source_intake_oracle import OracleSourceIntakeRepository

from mnemos.core import audit_chain
import inspect
import json
import logging
import math
import re
import uuid
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from typing import Any, AsyncIterator
from urllib.parse import unquote, urlparse

from mnemos.core.config import (
    oracle_pdb_env,
    runtime_env_bool,
    runtime_env_float,
    runtime_env_int,
    runtime_env_value_stripped,
    vector_dim_max_env,
)
from mnemos.core.oauth import _mint_user_id
from mnemos.core import eligibility as _eligibility
from mnemos.core.visibility import ACL_READ_BIT, acl_principals
from mnemos.persistence.kronos_repository import (
    DEFAULT_RECALL_SERIES_LIMIT,
    KronosRepository,
    RecallSeries,
    observations_from_rows,
    require_recall_series_limit,
    require_recall_series_window,
    source_from_event_rows,
)
from mnemos.persistence.mcp_oauth import MCPOAuthRepositoryMixin, oauth_utc
from mnemos.persistence.base import (
    AUDIT_KEY_WIDTH,
    AgentIdentityRepository,
    AclRepository,
    audit_key_bytes,
    build_api_key_row,
    AuditChainRepository,
    BranchRepository,
    ClusterCandidateRow,
    CompressionQueueRepository,
    CompressionRepository,
    ConsultationAuditRepository,
    ModelRegistryRepository,
    ConsultationsRepository,
    FederationRepository,
    FULL_STORAGE_CAPABILITY_DETAILS,
    IsolationLevel,
    KGRepository,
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
    OAuthRepository,
    peer_flag_is_true as _peer_flag,
    SessionNotFound,
    SessionsRepository,
    SourceIntakeRepository,
    ReplicaConsistencyRepository,
    RETRIEVAL_WEIGHT_CAPABILITY,
    RetrievalWeightRepository,
    UnsupportedReplicaConsistencyRepository,
    StateRepository,
    Transaction,
    VersionRepository,
    WebhookRepository,
)
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
    ensure_oracle_lock_schema,
)
from mnemos.persistence.base import DeletionFenceRepository
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    OutstandingRun,
    parse_durable_queue_flag,
    parsed_run_config,
)
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import CompiledRecordRepository, ExportSnapshotRepository, PinakesReviewRepository
from mnemos.persistence.pinakes_records import CompiledRecordAdapter
from mnemos.persistence.oracle_agent_identity import OracleAgentIdentityRepository
from mnemos.persistence.oracle_retrieval_weight import OracleRetrievalWeightRepository
from mnemos.persistence.schedule_oracle import (
    Db2ScheduleStoreRepository,
    OracleScheduleStoreRepository,
)
from mnemos.persistence.schedule_store import ScheduleStoreRepository
from mnemos.persistence.oracle_model_registry import OracleModelRegistryRepository
from mnemos.persistence.oracle_retention import OracleRetentionRepository
from mnemos.persistence.types import (
    Row,
    assemble_consultation_full,
    metadata_json_path,
    normalize_metadata_eq,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_recall_text
from mnemos.persistence.schema import ensure_oracle_schema, resolve_embedding_dim

_LOG = logging.getLogger(__name__)

# Vector input validation caps. Per Oracle eng review O5: the
# vector literal sent to ``TO_VECTOR`` must be bounded (NaN/Inf
# rejected, dimensionality capped) to keep the cursor buffer
# predictable and to fail loud on caller bugs (e.g., a routing
# typo that hands the search call a tokenized text array).
_DEFAULT_VECTOR_DIM_MAX = 4096


def _vector_dim_max() -> int:
    """Resolve the per-call vector-dimensionality cap.

    Reads ``MNEMOS_VECTOR_DIM_MAX`` from the environment so operators
    can raise the cap for unusual embedding stacks without a code
    change. Falls back to :data:`_DEFAULT_VECTOR_DIM_MAX` if the env
    var is missing or unparsable.
    """
    return vector_dim_max_env()


def _validate_and_format_vector(
    embedding: Sequence[float],
    expected_dim: int | None = None,
) -> str:
    """Validate ``embedding`` and emit the Oracle ``TO_VECTOR`` literal.

    The result is the bracketed comma-joined float string consumed by
    ``TO_VECTOR(:q)`` on Oracle 26ai and ``TO_VECTOR(:q)`` on Db2
    12.1.x (Oracle-compat mode). Reuses the same helper from
    :mod:`mnemos.persistence.db2` so both backends share one
    rejection contract.

    Raises:
        ValueError: if ``embedding`` is empty, contains NaN/Inf, has
            a length mismatching ``expected_dim``, or exceeds the
            ``MNEMOS_VECTOR_DIM_MAX`` cap.
    """
    if embedding is None:
        raise ValueError("embedding must not be None")
    # Materialize once — Sequence may be a generator-like view in
    # tests; the loop below would silently truncate otherwise.
    values = list(embedding)
    if not values:
        raise ValueError("embedding must not be empty")
    dim = len(values)
    cap = _vector_dim_max()
    if dim > cap:
        raise ValueError(
            f"embedding dimensionality {dim} exceeds MNEMOS_VECTOR_DIM_MAX "
            f"cap of {cap}; bump the env var if this is intentional."
        )
    if expected_dim is not None and dim != expected_dim:
        raise ValueError(f"embedding dimensionality mismatch: got {dim}, expected {expected_dim}.")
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


def _rank_score_sort_key(row: Row) -> float:
    rank = row.get("rank_score") if isinstance(row, dict) else None
    try:
        score = float(rank)
    except (TypeError, ValueError):
        return math.inf
    return score if math.isfinite(score) else math.inf


def _timestamp_tz_bind(cursor: Any, value: Any) -> Any:
    """Bind a datetime for a TIMESTAMP WITH TIME ZONE column at full precision.

    The driver sends an untyped datetime as DATE, which has whole seconds, so
    a restored ``created`` or ``updated`` lost its fraction. A typed bind
    keeps it. An aware value is sent as its UTC instant; a naive value and
    anything that is not a datetime are bound as before.
    """
    if not isinstance(value, datetime):
        return value
    import oracledb

    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc)
    bind = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
    bind.setvalue(0, value)
    return bind


def _export_cursor_instant(value: Any) -> Any:
    """Normalize a keyset cursor timestamp to a bindable value.

    The export keyset compares the cursor against the `created` column
    (TIMESTAMP WITH TIME ZONE). The cursor arrives as the RAW `created`
    value the previous page's row carried. This normalizer guarantees the
    DB_TYPE_TIMESTAMP_TZ bind always receives a *datetime* for a
    well-formed cursor (the thin driver rejects a raw string for a typed
    TZ bind) while staying **domain-preserving** — it never invents an
    offset for a value that carried none:

    * aware datetime  -> UTC instant (astimezone preserves the instant;
      the lossless fast path — Oracle's TIMESTAMPTZ column always
      round-trips as an aware datetime, so this is the normal path);
    * naive datetime  -> bound verbatim (naive). A naive value means the
      backend stored/returned naive timestamps; binding it verbatim keeps
      the comparison in the stored domain. (Oracle's TIMESTAMPTZ column
      does not in practice return naive values, so this is a defensive
      path — but coercing it to UTC here would be exactly the domain
      shift this fix removes.)
    * ISO string      -> parsed, domain preserved: a naive ISO string
      stays naive, an aware ISO string becomes its instant. Parsing
      (rather than passing the string through) keeps the bind
      driver-safe while still never coercing a naive-text row to an
      aware instant by a guessed offset.

    A cursor that is neither a datetime nor a parseable ISO string is
    returned as-is so a genuinely foreign type fails loudly at bind time
    rather than being silently mutated here.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value  # naive stays naive — no offset is guessed
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
        # Domain preserved: naive string -> naive, aware string -> its instant.
        return parsed
    return value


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


#: Strict identifier check for table aliases interpolated into rendered
#: SQL fragments (``table_alias``). Only bare SQL identifiers are allowed;
#: anything with spaces, quotes, or special characters is rejected with a
#: ``ValueError`` rather than being spliced into a query string.
_TABLE_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: Named binds (``:name``) in a rendered predicate, in order of appearance.
_NAMED_BIND_RE = re.compile(r":([A-Za-z_][A-Za-z0-9_]*)")


def _version_visibility_clause(
    user_id: str | None,
    group_ids: Sequence[str],
    *,
    table_alias: str = "",
    param_prefix: str = "vis",
    namespace: str | None = None,
    exclude_namespaces: Sequence[str] = (),
) -> tuple[str, dict[str, Any]]:
    """Per-snapshot tenancy predicate for ``memory_versions`` rows (Oracle).

    Mirrors ``mnemos.core.visibility.version_visibility_predicate``
    (Postgres ``$N`` form) and the SQLite ``_version_visibility_clause``
    in named-bind form: tenancy is evaluated against THE SNAPSHOT's own
    ``owner_id`` / ``namespace`` / ``permission_mode`` / ``group_id``
    columns, with the ACL escape hatch joined on the parent
    ``memory_id``. Deliberately NOT the generic ``_render_visibility``
    live-memory predicate: ``memory_versions`` has no
    ``federation_source`` column (a federation term would 500), and the
    ACL join must use ``memory_id`` (not the snapshot row id), otherwise
    per-principal grants on the parent memory would never match a
    version row.
    """
    # Validate the table alias (bare SQL identifier) before interpolation.
    if table_alias:
        if not _TABLE_ALIAS_RE.match(table_alias):
            raise ValueError(
                f"Invalid table alias {table_alias!r}: must match ^[A-Za-z_][A-Za-z0-9_]*$ (bare SQL identifier only)"
            )
        p = f"{table_alias}."
    else:
        p = "memory_versions."
    params: dict[str, Any] = {}
    # Namespace exclusion comes from the caller filter (the vault for a
    # default non-root read, plus any caller-supplied namespaces) — the
    # same contract SQLite / MySQL / Db2 apply; vault is never baked in.
    excl = tuple(exclude_namespaces or ())
    if excl:
        excl_placeholders = ",".join(f":{param_prefix}_xns{i}" for i in range(len(excl)))
        for i, ns in enumerate(excl):
            params[f"{param_prefix}_xns{i}"] = ns
        excl_clause = f"({p}namespace IS NULL OR {p}namespace NOT IN ({excl_placeholders}))"
    else:
        excl_clause = ""
    params[f"{param_prefix}_ns"] = namespace
    ns_clause = f"{p}namespace = :{param_prefix}_ns AND {unmarked_vault_sql(p + 'metadata', dialect='oracle')}"
    if excl_clause:
        ns_clause = f"{ns_clause} AND {excl_clause}"

    params[f"{param_prefix}_owner"] = user_id
    owner_clause = f"{p}owner_id = :{param_prefix}_owner"

    group_list = list(group_ids or [])
    if group_list:
        group_placeholders, group_params = _in_placeholders(group_list, f"{param_prefix}_group")
        group_clause = f"{p}group_id IN ({group_placeholders})"
        params.update(group_params)
    else:
        group_clause = "0=1"

    principals = acl_principals(user_id or "", group_list)
    if principals:
        acl_placeholders, acl_params = _in_placeholders(principals, f"{param_prefix}_acl")
        params.update(acl_params)
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = {p}memory_id "
            f"AND macl.principal IN ({acl_placeholders}) "
            f"AND BITAND(macl.perm, {ACL_READ_BIT}) > 0)"
        )
    else:
        acl_clause = ""

    # ``permission_mode`` comparisons are wrapped in
    # ``COALESCE(..., 0)`` to match the Db2 / MySQL / SQLite builders:
    # a snapshot with NULL ``permission_mode`` evaluates the world/group
    # bits as 0, so it is reachable through the owner / ACL disjuncts but
    # never through a NULL arithmetic comparison. Oracle has no ``%``
    # operator and ``/`` is not integer division, so the digits are taken
    # with ``MOD`` / ``TRUNC`` as ``_render_visibility`` does.
    clause = (
        "("
        f"{owner_clause}"
        f" OR MOD(COALESCE({p}permission_mode, 0), 10) >= 4"
        f" OR (MOD(TRUNC(COALESCE({p}permission_mode, 0) / 10), 10) >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause})"
        f" AND {ns_clause} AND {resolved_version_scope(p)}"
    )
    return clause, params


def _vault_backstop_hidden(row: Mapping[str, Any] | None, user: Any) -> bool:
    """Defense-in-depth vault subtraction for Oracle/Db2 history reads.

    The SQL ``_version_visibility_clause`` already carries the
    ``exclude_namespaces`` subtraction, so this should be unreachable in
    the normal path. It exists so a NULL-namespace or otherwise
    mis-evaluated SQL predicate cannot hand a non-root caller a
    vault-namespace snapshot: the row is dropped here regardless of what
    the query returned. Root (``role == "root"``) always sees the row —
    root history reads still apply the SQL subtraction, which is the
    documented behaviour, not this backstop.

    Mirrors :func:`mnemos.persistence.sqlite._snapshot_vault_hidden` so
    every engine answers the same question the same way.
    """
    if row is None:
        return False
    if getattr(user, "role", None) == "root":
        return False
    return row.get("namespace") == VAULT_NAMESPACE


def _vault_backstop_many(rows: list[Row], user: Any) -> list[Row]:
    return [r for r in rows if not _vault_backstop_hidden(r, user)]


def _vault_backstop_one(row: Row | None, user: Any) -> Row | None:
    if _vault_backstop_hidden(row, user):
        return None
    return row


def _version_root_exclusion(
    visibility: VisibilityFilter | None,
    *,
    param_prefix: str = "rex",
) -> tuple[str, dict[str, Any]]:
    """Root-bypass vault subtraction for version-history reads (Oracle / Db2).

    Root skips the tenancy predicate but still honors an explicit
    ``namespace`` pin and ``exclude_namespaces``: version history never
    unlocks a vault snapshot through the root bypass.

    Returns ``(conjunct, params)``. ``conjunct`` is a bare SQL fragment
    with NO leading ``AND`` — callers splice it into the WHERE clause with
    their own separator, so they never have to slice a fixed-width prefix
    off the result. ``("", {})`` means nothing applies; the empty string
    is the single "no condition" sentinel for every caller.
    """
    if visibility is None:
        return "", {}
    parts: list[str] = []
    params: dict[str, Any] = {}
    if visibility.namespace is not None:
        parts.append(f"namespace = :{param_prefix}_ns")
        params[f"{param_prefix}_ns"] = visibility.namespace
    excl = tuple(visibility.exclude_namespaces or ())
    # A namespace pin narrows the read independently of the exclusions.
    # A row must satisfy both when they are present. Explicit vault reads
    # clear the vault exclusion before reaching this predicate.
    if excl:
        placeholders = ",".join(f":{param_prefix}_xns{i}" for i in range(len(excl)))
        for i, ns in enumerate(excl):
            params[f"{param_prefix}_xns{i}"] = ns
        parts.append(f"(namespace IS NULL OR namespace NOT IN ({placeholders}))")
        if VAULT_NAMESPACE in excl:
            parts.append(unmarked_vault_sql("metadata", dialect='oracle'))
    return " AND ".join(parts), params


def _version_user_clause(user: Any) -> tuple[str, dict[str, Any]]:
    """`` AND …`` fragment scoping one ``memory_versions`` read to ``user``.

    Empty for root, which reads every undeleted snapshot. Everyone else is
    limited to the snapshots their own tenancy admits, never the vault, and a
    caller without a namespace reads nothing.
    """
    from mnemos.core.security import is_root

    if is_root(user):
        return "", {}
    namespace = getattr(user, "namespace", None)
    if namespace is None:
        return " AND 0=1", {}
    visibility = VisibilityFilter.for_read(user, namespace=namespace)
    clause, params = _version_visibility_clause(
        visibility.user_id,
        visibility.group_ids,
        namespace=namespace,
        exclude_namespaces=visibility.exclude_namespaces,
    )
    return f" AND {clause}", params


def _identity_in(column: str, binds: Sequence[str], dialect: str, *, exclude: bool = False) -> str:
    if dialect == "db2":
        column = f"HEX({column})"
        binds = [f"HEX(CAST({bind} AS VARCHAR(4000)))" for bind in binds]
    operator = "NOT IN" if exclude else "IN"
    return f"{column} {operator} ({','.join(binds)})"


def _render_visibility(
    visibility: VisibilityFilter,
    *,
    table_alias: str = "",
    param_prefix: str = "vis",
    dialect: str = "oracle",
) -> tuple[str, dict[str, Any]]:
    """Render a :class:`VisibilityFilter` into an Oracle WHERE clause.

    Mirrors the Postgres helper but emits named binds instead of $N.
    READABLE mirrors the v1_multiuser policy used by Postgres and
    SQLite: own rows, federation rows, world-readable rows, and
    group-readable rows, all namespace-pinned.

    On top of the tenancy predicate this also subtracts any namespaces
    in ``visibility.exclude_namespaces`` (the secret vault on the
    default path). The subtraction is rendered as a separate
    ``namespace NOT IN (...)`` term ANDed with the scope predicate, so
    it applies even to ROOT_BYPASS (which otherwise yields no tenancy
    filter and would expose vault rows to the root token).
    """
    clause, params = _render_visibility_core(
        visibility, table_alias=table_alias, param_prefix=param_prefix, dialect=dialect
    )
    excl = tuple(visibility.exclude_namespaces or ())
    if excl:
        p = f"{table_alias}." if table_alias else ""
        names = []
        for i, ns in enumerate(excl):
            key = f"{param_prefix}_xns_{i}"
            names.append(f":{key}")
            params[key] = ns
        # SQL NULL semantics: `namespace NOT IN (...)` evaluates to
        # UNKNOWN (not TRUE) for rows where namespace IS NULL, which
        # would silently DROP legitimate non-vault NULL-namespace
        # memories from default/root search. Vault rows always carry a
        # non-NULL namespace ("vault"), so NULL is never a secret —
        # preserve it explicitly. (release-blocking 2026-06-13)
        excluded = _identity_in(p + "namespace", names, dialect, exclude=True)
        excl_clause = f"({p}namespace IS NULL OR {excluded})"
        if VAULT_NAMESPACE in excl:
            # The vault is the namespace or the marker; both are left out together.
            excl_clause = f"({excl_clause} AND {unmarked_vault_sql(p + 'metadata', dialect=dialect)})"
        clause = f"({clause}) AND {excl_clause}" if clause else excl_clause
    return clause, params


def _render_visibility_core(
    visibility: VisibilityFilter,
    *,
    table_alias: str = "",
    param_prefix: str = "vis",
    dialect: str = "oracle",
) -> tuple[str, dict[str, Any]]:
    """Tenancy-only render (no vault subtraction); see _render_visibility."""
    p = f"{table_alias}." if table_alias else ""

    ns = _identity_match(p + "namespace", f":{param_prefix}_ns", dialect)
    owner = _identity_match(p + "owner_id", f":{param_prefix}_owner", dialect)
    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return "", {}
        return ns, {f"{param_prefix}_ns": visibility.namespace}

    if visibility.namespace is None:
        return "1=0", {}

    if visibility.scope == VisibilityScope.OWN_ONLY:
        return (
            f"{owner} AND {ns}",
            {
                f"{param_prefix}_owner": visibility.user_id,
                f"{param_prefix}_ns": visibility.namespace,
            },
        )

    group_ids = list(visibility.group_ids)
    params: dict[str, Any] = {
        f"{param_prefix}_owner": visibility.user_id,
        f"{param_prefix}_ns": visibility.namespace,
    }
    if group_ids:
        group_placeholders, group_params = _in_placeholders(group_ids, f"{param_prefix}_group")
        group_clause = _identity_in(p + "group_id", group_placeholders.split(","), dialect)
        params.update(group_params)
    else:
        group_clause = "0=1"

    acl_clause = ""
    principals = acl_principals(visibility.user_id or "", group_ids)
    if principals:
        acl_placeholders, acl_params = _in_placeholders(principals, f"{param_prefix}_acl")
        params.update(acl_params)
        principal_clause = _identity_in("macl.principal", acl_placeholders.split(","), dialect)
        acl_clause = (
            f" OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = {p}id "
            f"AND {principal_clause} "
            f"AND BITAND(macl.perm, {ACL_READ_BIT}) > 0)"
        )

    return (
        "("
        f"{owner}"
        f" OR {p}federation_source IS NOT NULL"
        f" OR MOD(NVL({p}permission_mode, 0), 10) >= 4"
        f" OR (MOD(TRUNC(NVL({p}permission_mode, 0) / 10), 10) >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause}"
        f") AND {ns}",
        params,
    )


def _content_hash(content: Any) -> str:
    normalized = ("" if content is None else str(content)).replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


from mnemos.persistence.duplicate_errors import (  # noqa: E402
    is_oracle_db2_unique_violation as _is_unique_violation,
)


def _uuid_to_raw(value: str | bytes | uuid.UUID | None) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        if len(value) != 16:
            raise ValueError("RAW UUID values must be exactly 16 bytes")
        return value
    if isinstance(value, uuid.UUID):
        return value.bytes
    return uuid.UUID(str(value)).bytes


def _raw_to_uuid(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, uuid.UUID):
        return str(value)
    return str(uuid.UUID(bytes=bytes(value)))


def _raw_token(value: str | bytes, *, length: int = 32) -> bytes:
    if isinstance(value, bytes):
        if len(value) != length:
            raise ValueError(f"RAW token values must be exactly {length} bytes")
        return value
    text = str(value)
    try:
        raw = bytes.fromhex(text)
    except ValueError:
        raw = text.encode("utf-8")
    if len(raw) != length:
        raise ValueError(f"RAW token values must be exactly {length} bytes")
    return raw


def _raw_token_text(value: Any) -> str | None:
    if value is None:
        return None
    return bytes(value).hex()


def _json_text(value: Any, default: Any = None) -> str:
    if value is None:
        value = default
    return json.dumps(value, separators=(",", ":"))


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


def _json_list_text(value: Any) -> str:
    parsed = _json_value(value, [])
    if not isinstance(parsed, list):
        parsed = []
    return json.dumps(parsed, separators=(",", ":"))


def _ts_for_oracle(value: Any) -> Any:
    if value is None or isinstance(value, datetime):
        return value
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return value


def _parse_oracle_dsn(dsn: str) -> dict[str, Any]:
    """Parse oracle://user:pass@host:port/service into oracledb kwargs.

    Accepts ``oracle://`` and ``oracle+oracledb://``. Returns a dict
    suitable for ``oracledb.create_pool_async(**kwargs)``.
    """
    if "://" not in dsn:
        return {"dsn": dsn}
    scheme, rest = dsn.split("://", 1)
    parsed = urlparse(f"oracle://{rest}")
    host = parsed.hostname or "localhost"
    port = parsed.port or 1521
    service = (parsed.path or "/").lstrip("/") or "FREEPDB1"
    kwargs: dict[str, Any] = {
        "dsn": f"{host}:{port}/{service}",
    }
    if parsed.username:
        kwargs["user"] = unquote(parsed.username)
    if parsed.password:
        kwargs["password"] = unquote(parsed.password)
    return kwargs


# Oracle eng review (2026-05-21, finding R1 "production pool posture"):
# bare ``create_pool_async`` leaves statement_cache_size unset, no
# session callback for NLS/PDB pinning, no DRCP support, no thick-mode
# init hook. Defaults here follow
# https://python-oracledb.readthedocs.io/en/latest/user_guide/connection_handling.html#connection-pooling
# and let operators override every knob via env vars without code change.

_DEFAULT_ORACLE_POOL_MIN = 2
_DEFAULT_ORACLE_POOL_MAX = 10
_DEFAULT_ORACLE_POOL_INCREMENT = 1
_DEFAULT_ORACLE_STMT_CACHE_SIZE = 20
_DEFAULT_ORACLE_POOL_ACQUIRE_TIMEOUT = 60.0


def _env_int(name: str, default: int) -> int:
    """Read a pool knob through the shared typed runtime reader.

    M7: this, ``mysql._env_int`` and ``mnemos.core.config.runtime_env_int``
    were three copies of one parser. The shared reader is the only one that
    stays in sync with the rest of the process; the warning stays here so the
    operator sees which pool knob fell back.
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


def _env_flag(name: str) -> bool:
    """Return True if the env var is truthy (one vocabulary: ``runtime_env_bool``)."""
    return runtime_env_bool(name)


def _build_oracle_session_callback(settings: Any) -> Any:
    """Build a session callback that pins NLS + optionally switches PDB.

    Runs on every new physical session checkout. Both ALTER SESSION
    statements are best-effort: benign errors (e.g. ORA-65049 when
    already inside the target PDB) are logged at DEBUG and the session
    continues. This keeps the pool usable in mixed PDB/CDB topologies
    while still giving operators a defensive locale + container pin.
    """
    pdb_target = oracle_pdb_env()

    async def _session_callback(conn: Any, requested_tag: Any) -> None:
        cur = None
        try:
            cur = conn.cursor()
            # Defensive NLS pinning: prevents locale-dependent decimal
            # parsing of vector literals + numeric binds.
            try:
                await cur.execute("ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '. '")
            except Exception as exc:  # pragma: no cover - driver-dependent
                _LOG.debug("ALTER SESSION SET NLS_NUMERIC_CHARACTERS failed: %s", exc)
            # Pin session time zone to UTC. Without this, SYSTIMESTAMP (and
            # any CAST(... AS TIMESTAMP WITH TIME ZONE) built from it) is
            # expressed in whatever local zone the DB client/server host is
            # in (SESSIONTIMEZONE), not DBTIMEZONE. python-oracledb also
            # returns TIMESTAMP WITH TIME ZONE column/bind values as NAIVE
            # Python datetimes (tzinfo dropped) -- so a naive "now" fetched
            # under a non-UTC session, then re-bound as a comparison
            # parameter, silently compares wall-clock times across two
            # different implicit offsets. Confirmed on a real instance with
            # SESSIONTIMEZONE=-04:00/DBTIMEZONE=+00:00: a delivery row
            # scheduled a full hour in the FUTURE matched a
            # "scheduled_at <= :claim_now" due-recovery filter. Pinning UTC
            # here makes every SYSTIMESTAMP-derived value in this session
            # naive-but-unambiguously-UTC, matching the convention already
            # used by every other backend (Postgres/MySQL/SQLite are all
            # UTC internally).
            #
            # MUST be a fixed offset ('+00:00'), never the named zone
            # string 'UTC': Oracle records SESSIONTIMEZONE exactly as
            # entered, and python-oracledb's thin driver (no Oracle Client
            # libs) can only decode TIMESTAMP WITH TIME ZONE values tagged
            # with a fixed offset -- a value tagged with the named region
            # 'UTC' raises `DPY-3022: named time zones are not supported
            # in thin mode` the moment ANY later query fetches a TSTZ
            # column in this session. Found live in production (2026-09-13):
            # every GET /v1/memories 500'd the instant this session
            # callback ran, and any capability-probe query that hit the
            # same error was silently swallowed elsewhere as "capability
            # absent" (e.g. `webhooks` vanishing from
            # persistence_capability_details) rather than surfacing loudly.
            try:
                await cur.execute("ALTER SESSION SET TIME_ZONE = '+00:00'")
            except Exception as exc:  # pragma: no cover - driver-dependent
                _LOG.debug("ALTER SESSION SET TIME_ZONE failed: %s", exc)
            if pdb_target:
                try:
                    await cur.execute(f"ALTER SESSION SET CONTAINER = {pdb_target}")
                except Exception as exc:  # pragma: no cover - driver-dependent
                    # ORA-65049 = already in the requested PDB; benign.
                    _LOG.debug(
                        "ALTER SESSION SET CONTAINER=%s failed (continuing): %s",
                        pdb_target,
                        exc,
                    )
        finally:
            if cur is not None:
                try:
                    await _call(cur.close)
                except Exception:  # pragma: no cover
                    pass

    return _session_callback


async def create_oracle_pool(
    dsn: str,
    *,
    min_size: int | None = None,
    max_size: int | None = None,
    increment: int | None = None,
    statement_cache_size: int | None = None,
    acquire_timeout: float | None = None,
    settings: Any | None = None,
) -> Any:
    """Create an oracledb async connection pool with production-grade defaults.

    Knobs (env-overridable; see ``docs/INSTALL.md`` Oracle section):

    * ``MNEMOS_ORACLE_POOL_MIN`` / ``MNEMOS_ORACLE_POOL_MAX`` /
      ``MNEMOS_ORACLE_POOL_INCREMENT`` — pool sizing.
    * ``MNEMOS_ORACLE_STMT_CACHE_SIZE`` — cursor cache per session
      (defaults to 20; raise for hot statement sites).
    * ``MNEMOS_ORACLE_POOL_ACQUIRE_TIMEOUT`` — seconds before an
      ``acquire()`` call gives up waiting (defaults to 60s; oracledb's
      built-in wait mode would otherwise block indefinitely).
    * ``MNEMOS_ORACLE_PDB`` — when set + DSN points at CDB$ROOT,
      session callback issues ``ALTER SESSION SET CONTAINER = <pdb>``.
    * ``MNEMOS_ORACLE_DRCP=YES`` — enable Database Resident Connection
      Pooling: pool advertises ``cclass='MNEMOS'`` + ``purity=SELF``;
      operator must also configure DRCP on the server side
      (``EXECUTE DBMS_CONNECTION_POOL.START_POOL``).
    * ``MNEMOS_ORACLE_THICK=YES`` — call ``oracledb.init_oracle_client``
      before pool creation. Requires Oracle Instant Client on the host;
      fails loud if unavailable so operators don't silently fall back
      to thin mode and lose thick-only features.

    See:
    https://python-oracledb.readthedocs.io/en/latest/user_guide/connection_handling.html#connection-pooling
    """
    import oracledb  # local import: optional dependency

    # Thick-mode init must happen before any pool creation; fail loud if
    # the operator asked for it but the Instant Client isn't present.
    if _env_flag("MNEMOS_ORACLE_THICK"):
        try:
            oracledb.init_oracle_client()
        except Exception as exc:
            raise RuntimeError(
                "MNEMOS_ORACLE_THICK=YES but oracledb.init_oracle_client() "
                "failed; install Oracle Instant Client or unset the env var."
            ) from exc

    pool_min = min_size if min_size is not None else _env_int("MNEMOS_ORACLE_POOL_MIN", _DEFAULT_ORACLE_POOL_MIN)
    pool_max = max_size if max_size is not None else _env_int("MNEMOS_ORACLE_POOL_MAX", _DEFAULT_ORACLE_POOL_MAX)
    pool_increment = (
        increment if increment is not None else _env_int("MNEMOS_ORACLE_POOL_INCREMENT", _DEFAULT_ORACLE_POOL_INCREMENT)
    )
    stmt_cache = (
        statement_cache_size
        if statement_cache_size is not None
        else _env_int("MNEMOS_ORACLE_STMT_CACHE_SIZE", _DEFAULT_ORACLE_STMT_CACHE_SIZE)
    )
    pool_acquire_timeout = (
        acquire_timeout
        if acquire_timeout is not None
        else _env_float(
            "MNEMOS_ORACLE_POOL_ACQUIRE_TIMEOUT",
            _DEFAULT_ORACLE_POOL_ACQUIRE_TIMEOUT,
        )
    )

    kwargs = _parse_oracle_dsn(dsn)
    kwargs.setdefault("min", pool_min)
    kwargs.setdefault("max", pool_max)
    kwargs.setdefault("increment", pool_increment)
    create_pool_params = inspect.signature(oracledb.create_pool_async).parameters
    if "statement_cache_size" in create_pool_params:
        kwargs.setdefault("statement_cache_size", stmt_cache)
    else:
        kwargs.setdefault("stmtcachesize", stmt_cache)
    # Bounded acquire: plain WAIT mode blocks forever when the pool is
    # saturated, and python-oracledb only honours ``wait_timeout``
    # (milliseconds) in TIMEDWAIT mode. ``timeout`` is NOT an acquire
    # timeout: it is the idle time (seconds) after which pooled connections
    # are closed, so setting it here both left acquire() unbounded and
    # tore down warm connections after a minute of idleness.
    kwargs.setdefault("getmode", oracledb.POOL_GETMODE_TIMEDWAIT)
    kwargs.setdefault("wait_timeout", max(1, int(pool_acquire_timeout * 1000)))
    kwargs.setdefault("session_callback", _build_oracle_session_callback(settings))

    # DRCP support: server must also be configured with
    # ``EXECUTE DBMS_CONNECTION_POOL.START_POOL`` for these to take effect.
    if _env_flag("MNEMOS_ORACLE_DRCP"):
        kwargs.setdefault("cclass", "MNEMOS")
        purity_self = getattr(oracledb, "PURITY_SELF", None)
        if purity_self is not None:
            kwargs.setdefault("purity", purity_self)

    return oracledb.create_pool_async(**kwargs)


class _OracleTransaction:
    """Backend-neutral transaction handle wrapping an oracledb connection."""

    # Appended to SAVEPOINT; Db2 requires ON ROLLBACK RETAIN CURSORS.
    _SAVEPOINT_CLAUSE = ""

    def __init__(self, conn: Any):
        self._conn = conn
        self._closed = False
        self._savepoint_seq = 0
        # Import-scoped version-snapshot suppression (tx-object scope,
        # Postgres SET LOCAL semantics): dies with the transaction so a
        # CHARON import can never leak suppression into later writes.
        self._suppress_version_snapshot = False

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

    async def commit(self) -> None:
        if self._closed:
            return
        result = self._conn.commit()
        if inspect.isawaitable(result):
            await result
        self._closed = True

    async def rollback(self) -> None:
        if self._closed:
            return
        result = self._conn.rollback()
        if inspect.isawaitable(result):
            await result
        self._closed = True

    def _savepoint_rollback_marked(self) -> bool:
        """Whether a writer marked this transaction's savepoints fatal.

        Mirrors the MySQL transaction: imported lazily so the persistence
        layer carries no domain-layer import at module load.
        """
        from mnemos.persistence.savepoint_state import savepoint_rollback_marked

        return savepoint_rollback_marked(self)

    @asynccontextmanager
    async def savepoint(self) -> AsyncIterator["_OracleTransaction"]:
        """Nested savepoint scope.

        Oracle has SAVEPOINT and ROLLBACK TO SAVEPOINT but NO
        ``RELEASE SAVEPOINT`` -- there is nothing to release, a savepoint
        simply becomes unreachable when the transaction ends. The success
        path is therefore a no-op, which is correct rather than a shortcut:
        leaving the marker in place changes nothing about what commits.

        Db2 in Oracle-compat mode inherits this and behaves the same way.
        """
        if self._closed:
            raise RuntimeError("cannot open a savepoint on a closed transaction")
        self._savepoint_seq += 1
        name = f"mnemos_sp_{self._savepoint_seq}"
        cursor = await _call(self._conn.cursor)
        try:
            await _call(cursor.execute, f"SAVEPOINT {name}{self._SAVEPOINT_CLAUSE}")
        finally:
            await _call(cursor.close)
        # Suppression is savepoint-scoped too, mirroring SQLite/MySQL.
        saved_suppress = self._suppress_version_snapshot
        try:
            yield self
        except BaseException:
            self._suppress_version_snapshot = saved_suppress
            # A transaction-fatal audit error (Db2 SQL0911N, Oracle ORA-00060)
            # was marked by the writer: on Db2 the server already rolled the
            # whole transaction back, so the savepoint no longer exists and
            # ``ROLLBACK TO SAVEPOINT`` would fail (SQL0880N), REPLACING the
            # original error the caller must surface. Skip the rollback-to
            # step and let the original exception propagate untouched; the
            # enclosing transaction rolls back and fails cleanly.
            if self._savepoint_rollback_marked():
                raise
            cursor = await _call(self._conn.cursor)
            try:
                await _call(cursor.execute, f"ROLLBACK TO SAVEPOINT {name}")
            finally:
                await _call(cursor.close)
            raise
        else:
            self._suppress_version_snapshot = saved_suppress


def _stub_method(method_name: str):
    """Build a coroutine stub that raises NotImplementedError on call."""

    async def _stub(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError(
            f"{type(self).__name__}.{method_name} is not implemented yet — "
            "P1 of the Oracle port. See docs/oracle-port-status.md."
        )

    _stub.__name__ = method_name
    return _stub


class OracleKGRepository(KGRepository):
    """Oracle KG triples repo — minimal coverage for insert + fetch-by-id."""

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        affected = 0
        try:
            import oracledb

            cursor.setinputsizes(object=oracledb.DB_TYPE_CLOB)
            await _call(
                cursor.execute,
                """
                INSERT INTO kg_triples (
                    id, subject, predicate, subject_type, object_type,
                    valid_from, valid_until, memory_id, confidence, created,
                    owner_id, namespace, object
                )
                VALUES (
                    :id, :subject, :predicate, :subject_type, :object_type,
                    NVL(CAST(:valid_from AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP),
                    CAST(:valid_until AS TIMESTAMP WITH TIME ZONE),
                    :memory_id,
                    NVL(CAST(:confidence AS NUMBER), 1.0),
                    NVL(CAST(:created AS DATE), SYSDATE),
                    :owner_id, NVL(:namespace, 'default'), :object
                )
                """,
                {
                    "id": triple_id,
                    "subject": subject,
                    "predicate": predicate,
                    "subject_type": subject_type,
                    "object_type": object_type,
                    "valid_from": _timestamp_tz_bind(cursor, valid_from),
                    "valid_until": _timestamp_tz_bind(cursor, valid_until),
                    "memory_id": memory_id,
                    "confidence": confidence,
                    "created": created,
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "object": obj,
                },
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)

        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_kg_triple_by_id(self, tx: Transaction, triple_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, subject, predicate, object, subject_type, object_type,
                       valid_from, valid_until, memory_id, confidence,
                       owner_id, namespace, metadata,
                       created, deleted_at
                  FROM kg_triples
                 WHERE id = :id AND deleted_at IS NULL
                """,
                {"id": triple_id},
            )
            row = await _call(cursor.fetchone)
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where: list[str] = ["deleted_at IS NULL"]
            params: dict[str, Any] = {}
            if subject is not None:
                where.append("subject = :subject")
                params["subject"] = subject
            if predicates:
                placeholders, pred_params = _in_placeholders(list(predicates), "pred")
                where.append(f"predicate IN ({placeholders})")
                params.update(pred_params)
            if namespace is not None:
                where.append("namespace = :namespace")
                params["namespace"] = namespace
            if owner_id is not None:
                where.append("owner_id = :owner_id")
                params["owner_id"] = owner_id
            if obj is not None:
                import oracledb

                cursor.setinputsizes(obj=oracledb.DB_TYPE_CLOB)
                where.append("DBMS_LOB.COMPARE(object, :obj) = 0")
                params["obj"] = await clob_filter_value(conn, obj)
            where_sql = " AND ".join(where)
            await _call(
                cursor.execute,
                f"SELECT COUNT(*) FROM kg_triples WHERE {where_sql}",
                params,
            )
            row = await _call(cursor.fetchone)
            total = int(row[0]) if row else 0
            page_params = dict(params, limit=limit, offset=offset)
            if obj is not None:
                # The page query is a different statement: declare the bind again.
                cursor.setinputsizes(obj=oracledb.DB_TYPE_CLOB)
            await _call(
                cursor.execute,
                f"SELECT id, subject, predicate, object, subject_type, object_type, "
                f"valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
                f"FROM kg_triples WHERE {where_sql} "
                f"ORDER BY valid_from ASC, created ASC, id ASC "
                f"OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY",
                page_params,
            )
            rows = await _fetch_all_dicts(cursor)
            return rows, int(total or 0)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where: list[str] = ["deleted_at IS NULL"]
            params: dict[str, Any] = {}
            if not include_secrets:
                where.append("(namespace IS NULL OR namespace <> :vault_ns)")
                params["vault_ns"] = VAULT_NAMESPACE
            if memory_ids:
                placeholders, mid_params = _in_placeholders(memory_ids, "mid")
                if include_unattached:
                    where.append(f"(memory_id IS NULL OR memory_id IN ({placeholders}))")
                else:
                    where.append(f"memory_id IN ({placeholders})")
                params.update(mid_params)
            elif include_unattached:
                where.append("memory_id IS NULL")
            else:
                return []
            if effective_owner:
                where.append("owner_id = :owner_id")
                params["owner_id"] = effective_owner
            if effective_ns:
                where.append("namespace = :ns")
                params["ns"] = effective_ns
            sql = (
                "SELECT id, subject, predicate, object, subject_type, object_type, "
                "valid_from, valid_until, memory_id, confidence, created, owner_id, "
                "namespace FROM kg_triples WHERE " + " AND ".join(where) + " "
                f"FETCH FIRST {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


class OracleVersionRepository(VersionRepository):
    """Oracle memory_versions repo — minimal coverage for insert + fetch-by-id."""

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
        # Repository contract: callers pass JSON-like values (for example a
        # Python list for merge_parents). Oracle stores this column as JSON
        # text/CLOB, so normalize at the dialect boundary.
        merge_parents_json = _json_list_text(merge_parents)
        metadata_text = metadata_json if isinstance(metadata_json, str) else _json_text(metadata_json, {})
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        affected = 0
        try:
            # Automatic snapshots number a branch under the memory's row lock.
            # An explicit write takes the same lock, so the two cannot settle
            # on one number, and a number already in use is not written twice.
            await _call(
                cursor.execute,
                "SELECT id FROM memories WHERE id = :memory_id" + _ROW_LOCK["oracle"],
                {"memory_id": memory_id},
            )
            await _call(cursor.fetchone)
            await _call(
                cursor.execute,
                """
                SELECT 1 FROM memory_versions
                 WHERE id = :id
                    OR (memory_id = :memory_id AND branch = NVL(:branch, 'main') AND version_num = :version_num)
                 FETCH FIRST 1 ROWS ONLY
                """,
                {"id": version_id, "memory_id": memory_id, "branch": branch, "version_num": version_num},
            )
            if await _call(cursor.fetchone) is not None:
                return "INSERT 0 0"
            # Plain VALUES with the CLOB columns bound last, for the reasons
            # given in ``insert_memory``: long text cannot be selected from
            # dual, and no other bind may follow it.
            await _call(
                cursor.execute,
                """
                INSERT INTO memory_versions (
                    id, memory_id, version_num, category, subcategory,
                    owner_id, namespace, permission_mode,
                    source_model, source_provider, source_session, source_agent,
                    snapshot_at, snapshot_by, change_type,
                    commit_hash, parent_version_id, branch, group_id,
                    content, metadata, verbatim_content, merge_parents
                )
                VALUES (
                    :id, :memory_id, :version_num, :category, :subcategory,
                    :owner_id, :namespace,
                    NVL(CAST(:permission_mode AS NUMBER), 600),
                    :source_model, :source_provider, :source_session, :source_agent,
                    NVL(CAST(:snapshot_at AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP),
                    :snapshot_by, NVL(:change_type, 'create'),
                    :commit_hash, :parent_version_id, NVL(:branch, 'main'), :group_id,
                    :content, :metadata, :verbatim_content, :merge_parents
                )
                """,
                {
                    "id": version_id,
                    "memory_id": memory_id,
                    "version_num": version_num,
                    "content": MISSING_CONTENT if content is None else content,
                    "category": category,
                    "subcategory": subcategory,
                    "metadata": metadata_text,
                    "verbatim_content": verbatim_content,
                    "owner_id": owner_id or UNRESOLVED_IDENTITY,
                    "namespace": namespace or UNRESOLVED_IDENTITY,
                    "permission_mode": permission_mode,
                    "source_model": source_model,
                    "source_provider": source_provider,
                    "source_session": source_session,
                    "source_agent": source_agent,
                    "snapshot_at": _timestamp_tz_bind(cursor, snapshot_at),
                    "snapshot_by": snapshot_by,
                    "change_type": change_type,
                    "commit_hash": commit_hash,
                    "parent_version_id": parent_version_id,
                    "branch": branch,
                    "merge_parents": merge_parents_json,
                    "group_id": group_id,
                },
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_memory_version_by_id(self, tx: Transaction, version_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, memory_id, version_num, content, category, subcategory,
                       metadata, verbatim_content, owner_id, namespace,
                       permission_mode, source_model, source_provider,
                       source_session, source_agent, snapshot_at, snapshot_by,
                       change_type, commit_hash, parent_version_id, branch,
                       merge_parents, deleted_at
                  FROM memory_versions
                 WHERE id = :id AND deleted_at IS NULL
                """,
                {"id": version_id},
            )
            row = await _call(cursor.fetchone)
            out = await _row_to_dict(cursor, row)
            if out is not None and isinstance(out.get("merge_parents"), str):
                try:
                    out["merge_parents"] = json.loads(out["merge_parents"])
                except json.JSONDecodeError:
                    pass
            return out
        finally:
            await _call(cursor.close)

    @staticmethod
    def _visibility_to_user(visibility: VisibilityFilter) -> Any:
        """Build the UserContext for an ABC version-read call.

        Contract (matches Postgres / SQLite / MySQL / Db2):

        * ``ROOT_BYPASS`` — the facade's root-bypass path fires (no SQL
          visibility clause is rendered at all). ``visibility.namespace``
          is carried through for API-shape consistency but is NOT used to
          filter the root query; root access is cross-namespace by design.
        * ``READABLE`` — the facade renders the per-snapshot clause using
          the user's identity and ``visibility.exclude_namespaces``
          (vault subtraction, plus any caller-supplied exclusions).

        This helper is shared between :meth:`list_memory_versions` and
        :meth:`get_memory_version` so the context construction cannot
        diverge.
        """
        from mnemos.core.auth_context import UserContext

        role = "root" if visibility.scope == VisibilityScope.ROOT_BYPASS else "user"
        ns = visibility.namespace
        if role != "root" and ns is None:
            # Fail closed for namespace-less principals
            raise PermissionError("Access denied: namespace required")
        return UserContext(
            user_id="" if visibility.scope == VisibilityScope.ROOT_BYPASS else (visibility.user_id or ""),
            group_ids=[] if visibility.scope == VisibilityScope.ROOT_BYPASS else list(visibility.group_ids),
            role=role,
            namespace=ns,
            authenticated=True,
        )

    async def list_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """ABC surface: per-snapshot tenancy for version-history listing.

        Delegates to the facade-level ``_list_memory_versions_facade`` which
        renders ``_version_visibility_clause`` with ``exclude_namespaces``
        applied from the caller filter (vault subtraction included for
        non-root). Root callers bypass the clause entirely (global access).
        """
        user = self._visibility_to_user(visibility)
        return await self._list_memory_versions_facade(tx, memory_id, branch, user, visibility)

    async def get_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """ABC surface: per-snapshot tenancy for a single version fetch.

        Root callers bypass the clause entirely (global access); non-root
        callers are filtered by the per-snapshot predicate with
        ``exclude_namespaces`` applied.
        """
        user = self._visibility_to_user(visibility)
        return await self._fetch_memory_version_facade(tx, memory_id, version_num, branch, user, visibility)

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
        Oracle / Db2): delegates to the facade with the shared
        ``_version_visibility_clause`` (named binds), the namespace pin,
        and ``exclude_namespaces`` subtraction — exactly the contract
        :meth:`list_memory_versions` applies.
        """
        user = self._visibility_to_user(visibility)
        from mnemos.core.auth_context import UserContext

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            cols = "version_num, content, metadata, namespace, verbatim_content"
            nums = list(version_nums)
            if not nums:
                return []
            # Build the named-bind dict ONCE — base binds plus any clause
            # params appended below — then render the final SQL in a single
            # f-string. No incremental string concatenation of clause
            # fragments into the WHERE structure; the clause is static SQL
            # from ``_version_visibility_clause`` (all values travel
            # through named binds in ``vis_params``).
            params: dict[str, Any] = {"memory_id": memory_id, "branch": branch}
            for i, n in enumerate(nums):
                params[f"vn{i}"] = n
            placeholders = ", ".join(f":vn{i}" for i in range(len(nums)))
            clause = ""
            vis_params: dict[str, Any] = {}
            if isinstance(user, UserContext) and user.role == "root":
                # Root skips tenancy but still honours the vault
                # subtraction and an explicit namespace pin.
                clause, root_params = _version_root_exclusion(visibility)
                params.update(root_params)
            else:
                ns = getattr(user, "namespace", None)
                if ns is None:
                    # Uniform fail-closed contract (all six backends, every
                    # version-read path): namespace-None non-root principals
                    # never reach SQL — list/fetch return [], get returns None,
                    # and PermissionError raises only at the shared facade
                    # boundary (`_visibility_to_user`). No default-namespace
                    # widening is ever applied.
                    return []
                clause, vis_params = _version_visibility_clause(
                    visibility.user_id,
                    visibility.group_ids,
                    namespace=ns,
                    exclude_namespaces=tuple(dict.fromkeys((*visibility.exclude_namespaces, VAULT_NAMESPACE))),
                )
                if clause:
                    params.update(vis_params)
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions "
                f"WHERE memory_id = :memory_id AND branch = :branch "
                f"AND version_num IN ({placeholders}) AND deleted_at IS NULL"
                + (f" AND ({clause})" if clause else "")
                + " ORDER BY version_num ASC",
                params,
            )
            return _vault_backstop_many(require_one_per_number(await _fetch_all_dicts(cursor), memory_id, branch), user)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(memory_ids, "mid")
            where = ["deleted_at IS NULL", resolved_version_scope(), f"memory_id IN ({placeholders})"]
            if not include_secrets:
                where.append("(namespace IS NULL OR namespace <> :vault_ns)")
                params["vault_ns"] = VAULT_NAMESPACE
            if effective_owner:
                where.append("owner_id = :owner_id")
                params["owner_id"] = effective_owner
            if effective_ns:
                where.append("namespace = :ns")
                params["ns"] = effective_ns
            sql = (
                "SELECT id, memory_id, version_num, content, category, subcategory, "
                "metadata, verbatim_content, owner_id, namespace, permission_mode, "
                "source_model, source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type, commit_hash, parent_version_id, "
                "branch, merge_parents, group_id "
                "FROM memory_versions WHERE " + " AND ".join(where) + " "
                "ORDER BY memory_id ASC, branch ASC, version_num ASC "
                f"FETCH FIRST {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_memory_versions_by_ids(self, tx: Transaction, version_ids: Sequence[str]) -> list[Row]:
        if not version_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(version_ids, "vid")
            sql = (
                f"SELECT id, memory_id, owner_id, namespace FROM memory_versions "
                f"WHERE id IN ({placeholders}) AND deleted_at IS NULL"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def _list_memory_versions_facade(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: Any,
        visibility: VisibilityFilter | None = None,
    ) -> list[Row]:
        """List version summaries for ``memory_id`` on ``branch`` (oldest first)."""
        from mnemos.core.auth_context import UserContext

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            cols = "version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content"
            if isinstance(user, UserContext) and user.role == "root":
                # Root skips the tenancy predicate but still honors an
                # explicit namespace pin and the ``exclude_namespaces``
                # subtraction: version history never unlocks a vault
                # snapshot through the root bypass.
                excl, excl_params = _version_root_exclusion(visibility)
                params: dict[str, Any] = {"memory_id": memory_id, "branch": branch}
                params.update(excl_params)
                where = "memory_id = :memory_id AND branch = :branch AND deleted_at IS NULL AND version_num IS NOT NULL"
                if excl:
                    where += f" AND ({excl})"
                await _call(
                    cursor.execute,
                    f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                    params,
                )
                return await _fetch_all_dicts(cursor)
            ns = getattr(user, "namespace", None)
            if ns is None:
                # Uniform fail-closed contract (all six backends, every
                # version-read path): namespace-None non-root principals
                # never reach SQL — list/fetch return [], get returns None,
                # and PermissionError raises only at the shared facade
                # boundary (`_visibility_to_user`). No default-namespace
                # widening is ever applied.
                return []
            excluded = visibility.exclude_namespaces if visibility is not None else ()
            clause, vis_params = _version_visibility_clause(
                user.user_id,
                user.group_ids,
                namespace=ns,
                exclude_namespaces=tuple(dict.fromkeys((*excluded, VAULT_NAMESPACE))),
            )
            where = "memory_id = :memory_id AND branch = :branch AND deleted_at IS NULL AND version_num IS NOT NULL"
            params: dict[str, Any] = {"memory_id": memory_id, "branch": branch}
            if clause:
                where += f" AND ({clause})"
                params.update(vis_params)
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                params,
            )
            return _vault_backstop_many(await _fetch_all_dicts(cursor), user)
        finally:
            await _call(cursor.close)

    async def _fetch_memory_version_facade(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: Any,
        visibility: VisibilityFilter | None = None,
    ) -> Row | None:
        """Fetch one version snapshot with per-snapshot tenancy applied."""
        from mnemos.core.auth_context import UserContext

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            cols = (
                "id, memory_id, version_num, content, category, subcategory, metadata, "
                "verbatim_content, owner_id, namespace, permission_mode, "
                "source_model, source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type, commit_hash"
            )
            if isinstance(user, UserContext) and user.role == "root":
                excl, excl_params = _version_root_exclusion(visibility)
                params: dict[str, Any] = {
                    "memory_id": memory_id,
                    "version_num": version_num,
                    "branch": branch,
                }
                params.update(excl_params)
                where = (
                    "memory_id = :memory_id AND version_num = :version_num AND branch = :branch AND deleted_at IS NULL"
                )
                if excl:
                    where += f" AND ({excl})"
                await _call(
                    cursor.execute,
                    f"SELECT {cols} FROM memory_versions WHERE {where}",
                    params,
                )
                return _only(await _fetch_all_dicts(cursor), memory_id, branch)
            ns = getattr(user, "namespace", None)
            if ns is None:
                # Uniform fail-closed contract (all six backends, every
                # version-read path): namespace-None non-root principals
                # never reach SQL — list/fetch return [], get returns None,
                # and PermissionError raises only at the shared facade
                # boundary (`_visibility_to_user`). No default-namespace
                # widening is ever applied.
                return None
            excluded = visibility.exclude_namespaces if visibility is not None else ()
            clause, vis_params = _version_visibility_clause(
                user.user_id,
                user.group_ids,
                namespace=ns,
                exclude_namespaces=tuple(dict.fromkeys((*excluded, VAULT_NAMESPACE))),
            )
            where = "memory_id = :memory_id AND version_num = :version_num AND branch = :branch AND deleted_at IS NULL"
            params: dict[str, Any] = {
                "memory_id": memory_id,
                "version_num": version_num,
                "branch": branch,
            }
            if clause:
                where += f" AND ({clause})"
                params.update(vis_params)
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions WHERE {where}",
                params,
            )
            return _vault_backstop_one(_only(await _fetch_all_dicts(cursor), memory_id, branch), user)
        finally:
            await _call(cursor.close)


class OracleBranchRepository(BranchPortabilityMixin, BranchRepository):
    """Oracle memory_branches repo — supports upsert head, stubs others."""

    async def upsert_memory_branch_head(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        head_version_id: Any,
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO memory_branches m
                USING (SELECT :memory_id AS memory_id, :name AS name FROM dual) s
                   ON (m.memory_id = s.memory_id AND m.name = s.name)
                WHEN MATCHED THEN
                    UPDATE SET head_version_id = :head_version_id
                WHEN NOT MATCHED THEN
                    INSERT (id, memory_id, name, head_version_id)
                    VALUES (:branch_id, :memory_id, :name, :head_version_id)
                """,
                {
                    "memory_id": memory_id,
                    "name": branch,
                    "branch_id": branch_row_id(memory_id, branch),
                    "head_version_id": head_version_id,
                },
            )
            # A separate statement: Db2, which also runs this repository,
            # takes no subquery in the CASE of a MERGE assignment.
            await _call(
                cursor.execute,
                "UPDATE memory_branches SET deleted_at = NULL WHERE memory_id = :memory_id AND name = :name "
                "AND deleted_at IS NOT NULL AND EXISTS "
                "(SELECT 1 FROM memories x WHERE x.id = memory_branches.memory_id AND x.deleted_at IS NULL)",
                {"memory_id": memory_id, "name": branch},
            )
        finally:
            await _call(cursor.close)

    async def fetch_memory_branch_heads(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            mid_ph, params = _in_placeholders(memory_ids, "mid")
            where = [f"memory_id IN ({mid_ph})", "deleted_at IS NULL", "version_num IS NOT NULL"]
            if authorized_version_uuids is not None:
                vid_ph, vid_params = _in_placeholders(authorized_version_uuids, "vid")
                if not vid_ph:
                    return []
                where.append(f"id IN ({vid_ph})")
                params.update(vid_params)
            sql = (
                "SELECT memory_id, branch, head_version_id, version_num, holders FROM ("
                "  SELECT memory_id, branch, id AS head_version_id, version_num, "
                "         COUNT(*) OVER (PARTITION BY memory_id, branch, version_num) AS holders, "
                "         ROW_NUMBER() OVER ("
                "             PARTITION BY memory_id, branch "
                "             ORDER BY version_num DESC"
                "         ) AS rn "
                "  FROM memory_versions "
                f"  WHERE {' AND '.join(where)}"
                ") ranked WHERE rn = 1"
            )
            await _call(cursor.execute, sql, params)
            return checked_branch_heads(await _fetch_all_dicts(cursor))
        finally:
            await _call(cursor.close)

    async def delete_memory_branches_for_memories(self, tx: Transaction, memory_ids: Sequence[str]) -> None:
        if not memory_ids:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(memory_ids, "mid")
            await _call(
                cursor.execute,
                f"DELETE FROM memory_branches WHERE memory_id IN ({placeholders})",
                params,
            )
        finally:
            await _call(cursor.close)
        return None

    #: ``_Ops`` dialect of the repository; selects bind style and row-lock clause.
    _branch_dialect: str = "oracle"

    def _branch_version_scope(self, user: Any) -> tuple[str, list[Any]]:
        """`` AND …`` predicate on ``memory_versions`` with positional markers."""
        scope, params = _version_user_clause(user)
        ordered = [params[name] for name in _NAMED_BIND_RE.findall(scope)]
        return _NAMED_BIND_RE.sub("?", scope), ordered

    async def create_memory_branch(
        self,
        tx: Transaction,
        memory_id: str,
        name: str,
        from_commit: str | None,
        user: Any,
    ) -> dict[str, Any]:
        """Create a branch at ``from_commit``, or at the head of ``main``.

        Only the owner of the undeleted memory, in their own namespace, or
        root may branch it, and only from a version they may read. The memory
        row stays locked until the transaction ends, so the check and the
        insert see the same row and two creators of one branch take turns.
        """
        from mnemos.core.security import is_root

        if not name:
            return {"success": False, "error": "Branch name required"}
        ops = _Ops(tx, self._branch_dialect)
        lock = _ROW_LOCK[self._branch_dialect]
        user_id = getattr(user, "user_id", None)
        if is_root(user):
            live = await ops.fetchone(f"SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL{lock}", memory_id)
        else:
            namespace = getattr(user, "namespace", None)
            live = None
            if user_id is not None and namespace is not None:
                owner = _identity_match("owner_id", "?", self._branch_dialect)
                ns = _identity_match("namespace", "?", self._branch_dialect)
                live = await ops.fetchone(
                    "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL "
                    f"AND {owner} AND {ns} "
                    f"AND {_eligibility.ordinary_history_sql(self._branch_dialect)}{lock}",
                    memory_id,
                    user_id,
                    namespace,
                )
        if not live:
            return {"success": False, "error": f"Memory {memory_id} not found"}

        scope, scope_params = self._branch_version_scope(user)
        if from_commit:
            start = await ops.fetchone(
                "SELECT id, commit_hash FROM memory_versions "
                f"WHERE memory_id = ? AND commit_hash = ? AND deleted_at IS NULL{scope} "
                "FETCH FIRST 1 ROWS ONLY",
                memory_id,
                from_commit,
                *scope_params,
            )
            if not start:
                return {"success": False, "error": "Commit not found"}
        else:
            start = await self._fetch_branch_head(ops, memory_id, "main", scope, scope_params)
            if not start:
                return {"success": False, "error": "main branch not found"}

        existing = await ops.fetchone(
            "SELECT id FROM memory_branches WHERE memory_id = ? AND name = ?",
            memory_id,
            name,
        )
        if existing:
            head = await self._fetch_branch_head(ops, memory_id, name, scope, scope_params)
            if head is None:
                return {
                    "success": False,
                    "error": (
                        "branch exists but its head is not visible or points at a foreign memory version; "
                        "reconciliation required"
                    ),
                }
            if head["id"] != start["id"]:
                return {
                    "success": False,
                    "error": f"branch '{name}' already exists at a different head; refusing to silently move it",
                }
        else:
            await ops.execute(
                "INSERT INTO memory_branches (id, memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?, ?)",
                branch_row_id(memory_id, name),
                memory_id,
                name,
                start["id"],
                user_id,
            )
        return {
            "success": True,
            "memory_id": memory_id,
            "branch": name,
            "commit_hash": start["commit_hash"],
            "created_by": user_id,
            "idempotent": bool(existing),
        }

    @staticmethod
    async def _fetch_branch_head(
        ops: Any,
        memory_id: str,
        name: str,
        scope: str,
        scope_params: list[Any],
    ) -> Row | None:
        """Head version of a live branch, when ``scope`` admits it."""
        return await ops.fetchone(
            "SELECT id, commit_hash FROM memory_versions "
            "WHERE memory_id = ? AND id = (SELECT mb.head_version_id FROM memory_branches mb "
            "WHERE mb.memory_id = ? AND mb.name = ? AND mb.deleted_at IS NULL) "
            f"AND deleted_at IS NULL{scope}",
            memory_id,
            memory_id,
            name,
            *scope_params,
        )


def _in_placeholders(ids: Sequence[str], prefix: str = "id") -> tuple[str, dict[str, Any]]:
    """Build Oracle ``IN (:id0, :id1, ...)`` placeholders + params dict.

    Oracle has no array bind in the thin client; expand to named binds.
    Returns ``("", {})`` for empty input so callers can short-circuit
    to ``[]`` rather than emit ``IN ()`` (Oracle syntax error).
    """
    if not ids:
        return "", {}
    placeholders = ",".join(f":{prefix}{i}" for i in range(len(ids)))
    params = {f"{prefix}{i}": value for i, value in enumerate(ids)}
    return placeholders, params


def _only(rows: list, memory_id: str, branch: str):
    """The one snapshot a version number names, or nothing."""
    require_one_per_number(rows, memory_id, branch)
    return rows[0] if rows else None


def _oracle_version_where_nonroot(user: Any) -> tuple[str, dict[str, Any]]:
    """Per-version owner/world/group/ACL predicate for Oracle (NG2-MN-020).

    Mirrors the Postgres ``version_visibility_predicate`` shape with
    named binds: owner, world-readable, group-readable (``group_id``
    exists via migration 0048), plus the ACL EXISTS disjunct joining
    through ``memory_acl.memory_id`` (table exists via 0043). The
    namespace pin and vault subtraction are applied by the caller
    alongside this fragment.
    """
    from mnemos.core.visibility import ACL_READ_BIT, acl_principals

    group_ids = list(getattr(user, "group_ids", []) or [])
    params: dict[str, Any] = {"vis_owner": getattr(user, "user_id", None)}
    if group_ids:
        placeholders = ", ".join(f":vis_group{i}" for i in range(len(group_ids)))
        for i, g in enumerate(group_ids):
            params[f"vis_group{i}"] = g
        group_clause = f"group_id IN ({placeholders})"
    else:
        group_clause = "0=1"
    principals = acl_principals(getattr(user, "user_id", "") or "", group_ids)
    acl_clause = ""
    if principals:
        placeholders = ", ".join(f":vis_acl{i}" for i in range(len(principals)))
        for i, pr in enumerate(principals):
            params[f"vis_acl{i}"] = pr
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            f"WHERE macl.memory_id = memory_versions.memory_id "
            f"AND macl.principal IN ({placeholders}) "
            f"AND BITAND(macl.perm, {ACL_READ_BIT}) > 0)"
        )
    clause = (
        "(owner_id = :vis_owner"
        " OR MOD(NVL(permission_mode, 0), 10) >= 4"
        " OR (MOD(TRUNC(NVL(permission_mode, 0) / 10), 10) >= 4"
        f" AND group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause})"
        f" AND {resolved_version_scope()}"
        f" AND {unmarked_vault_sql('metadata', dialect='oracle')}"
    )
    return clause, params


class OracleMemoryRepository(
    EmbeddingModelMixin, VersionSnapshotMixin, MemoryLineagePortabilityMixin, SupersessionMixin, MemoryRepository
):
    """Oracle memories repo — ABC-conformant.

    Implements the lightweight CRUD surface that maps cleanly to the
    Oracle schema in ``mnemos/db_migrations/migrations_oracle/0001_core_schema.sql``.
    Visibility-filtered, vector, and FTS paths are stubbed pending
    Oracle 26ai VECTOR setup and a namespace-policy translation of the
    Postgres ``read_visibility_predicate`` helper (P1 follow-up).
    """

    supports_null_category = True
    supports_empty_category = False

    #: The configured embedding width (the ``MNEMOS_EMBEDDING_DIM`` the
    #: schema was sized at), mirrored from the backend's settings by
    #: ``OracleBackend.__init__``. Oracle's VECTOR column width is fixed
    #: at CREATE TABLE time and the repository applies no client-side
    #: dimension guard, so this slot is the repository's single answer
    #: to "how wide must a vector be?" — the same shape MariaDB and
    #: MySQL carry. ``None`` when unknown (no settings), which callers
    #: must resolve from the live catalog instead of guessing.
    _expected_embedding_dim: int | None = None

    def unstorable_vector(self, vector: Sequence[float]) -> str | None:
        """The limits every write applies, the dimension cap among them (Db2 too)."""
        try:
            _validate_and_format_vector(vector)
        except ValueError as exc:
            return str(exc)
        return super().unstorable_vector(vector)

    async def embedding_column_dim(self, tx: Transaction) -> int | None:
        """The live width of Oracle's ``memories.embedding`` column.

        ``ALL_TAB_COLUMNS.DATA_TYPE`` reports ``VECTOR(1024, FLOAT32)``;
        the shared schema reader parses the width out of the type string.
        """
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        return await read_oracle_embedding_column_dim(_conn_from_tx(tx))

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        affected = 0
        vec_literal: str | None = None
        if embedding:
            vec_literal = _validate_and_format_vector(embedding)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO memories (
                    id, category, subcategory, content_hash,
                    quality_rating, owner_id, namespace, permission_mode,
                    source_model, source_provider, source_session, source_agent,
                    embedding, created, updated,
                    content, metadata, verbatim_content
                )
                VALUES (
                    :id, :category, :subcategory, :content_hash,
                    :quality_rating, :owner_id, :namespace, :permission_mode,
                    :source_model, :source_provider, :source_session, :source_agent,
                    TO_VECTOR(:embedding),
                    NVL(CAST(:created AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP),
                    NVL(CAST(:updated AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP),
                    :content, :metadata, :verbatim_content
                )
                """,
                # Two Oracle LOB-binding constraints shape this statement:
                #  1. Plain VALUES (not `INSERT ... SELECT :content FROM dual`) so
                #     oracledb binds the CLOB columns against their known target
                #     type — the SELECT form transmits a str as VARCHAR2 and
                #     raises ORA-01461 past 32767 bytes (large memories exceed it).
                #  2. The CLOB columns (content, metadata, verbatim_content) are
                #     bound LAST — Oracle raises ORA-24816 if non-LOB bind data
                #     follows a LOB bind in the same statement.
                # Idempotency is preserved by the unique-violation catch below
                # instead of the old WHERE NOT EXISTS guard.
                {
                    "id": memory_id,
                    "content": content,
                    "category": category,
                    "subcategory": subcategory,
                    "metadata": metadata_json,
                    "content_hash": _content_hash(content),
                    "quality_rating": quality_rating,
                    "verbatim_content": verbatim_content,
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "permission_mode": permission_mode,
                    "source_model": source_model,
                    "source_provider": source_provider,
                    "source_session": source_session,
                    "source_agent": source_agent,
                    "embedding": vec_literal,
                    "created": _timestamp_tz_bind(cursor, created),
                    "updated": _timestamp_tz_bind(cursor, updated),
                },
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        if not affected:
            return "INSERT 0 0"
        await self._snapshot_created_memory(tx, memory_id=memory_id, content=content)
        return "INSERT 0 1"

    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, content, content_hash, category, subcategory, metadata, quality_rating,
                       compressed_content, verbatim_content, owner_id, namespace,
                       permission_mode, source_model, source_provider, source_session,
                       source_agent, group_id, created, updated, archived_at, deleted_at,
                       (SELECT MAX(v.version_num) FROM memory_versions v
                         WHERE v.memory_id = memories.id AND v.branch = 'main'
                           AND v.deleted_at IS NULL) AS pinakes_version
                  FROM memories
                 WHERE id = :id AND deleted_at IS NULL
                """,
                {"id": memory_id},
            )
            row = await _call(cursor.fetchone)
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

    async def replace_memory_tags(
        self,
        tx: Transaction,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            where = ["m.id = :memory_id", "m.deleted_at IS NULL"]
            params: dict[str, Any] = {"memory_id": memory_id}
            if visibility is not None:
                clause, vis_params = _render_visibility(
                    visibility,
                    table_alias="m",
                )
                if clause:
                    where.append(clause)
                    params.update(vis_params)
            await _call(
                cursor.execute,
                "SELECT m.id FROM memories m WHERE " + " AND ".join(where) + " FOR UPDATE",
                params,
            )
            if await _call(cursor.fetchone) is None:
                return False
            await _call(
                cursor.execute,
                "DELETE FROM memory_tags WHERE memory_id = :memory_id",
                {"memory_id": memory_id},
            )
            if tags:
                await _call(
                    cursor.executemany,
                    "INSERT INTO memory_tags (memory_id, tag) VALUES (:memory_id, :tag)",
                    [{"memory_id": memory_id, "tag": tag} for tag in tags],
                )
            return True
        finally:
            await _call(cursor.close)

    async def fetch_memory_tags(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, list[str]]:
        if not memory_ids:
            return {}
        binds = {f"memory_id_{i}": value for i, value in enumerate(memory_ids)}
        placeholders = ", ".join(f":memory_id_{i}" for i in range(len(memory_ids)))
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT memory_id, tag FROM memory_tags WHERE memory_id IN ({placeholders}) ORDER BY memory_id, tag",
                binds,
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        result = {memory_id: [] for memory_id in memory_ids}
        for row in rows:
            result.setdefault(row["memory_id"], []).append(row["tag"])
        return result

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        """Write a precomputed embedding to memories.embedding.

        Idempotent UPDATE; no-op when embedding is empty. Used by
        create_memory inline embed-on-write path (mnemos/api/routes/
        memories.py:946) + federation F-1.4 copy_embeddings consumer.
        2026-05-24: added so Oracle backend new-write rows actually
        land with vectors instead of NULL.
        """
        if not embedding:
            return
        vec_literal = _validate_and_format_vector(embedding)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE memories SET embedding = TO_VECTOR(:vec) WHERE id = :id",
                {"vec": vec_literal, "id": memory_id},
            )
        finally:
            await _call(cursor.close)

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13)."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE memories SET embedding = NULL WHERE id = :id",
                {"id": memory_id},
            )
        finally:
            await _call(cursor.close)

    async def fetch_memory_content_revision(self, tx: Transaction, memory_id: str) -> str | None:
        """Read the committed content revision (stored ``content_hash``). See the ABC."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT content_hash FROM memories WHERE id = :id AND deleted_at IS NULL",
                {"id": memory_id},
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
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

        Oracle stores the vector inline in ``memories.embedding``;
        ``update_memory`` keeps ``content_hash`` current on every content
        write, so the conditional UPDATE fences on the live committed
        revision and ``deleted_at IS NULL``.

        The fence match is read with ``SELECT ... FOR UPDATE`` — the
        exclusive row lock is held across the vector write, so a
        concurrent content update cannot commit between the match check
        and the update (no TOCTOU window). The result comes from that
        probe, not from ``cursor.rowcount``: re-applying an identical
        vector affects 0 rows, which must still report ``True`` when the
        fence matched. The ``UPDATE`` carries the same fence predicate in
        its ``WHERE`` clause as defense-in-depth.
        """
        if not embedding:
            return False
        vec_literal = _validate_and_format_vector(embedding)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM memories WHERE id = :id AND content_hash = :rev AND deleted_at IS NULL FOR UPDATE",
                {"id": memory_id, "rev": expected_revision},
            )
            if await _call(cursor.fetchone) is None:
                return False
            await _call(
                cursor.execute,
                "UPDATE memories SET embedding = TO_VECTOR(:vec) "
                "WHERE id = :id AND content_hash = :rev AND deleted_at IS NULL",
                {"vec": vec_literal, "id": memory_id, "rev": expected_revision},
            )
            return True
        finally:
            await _call(cursor.close)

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
        from that probe, not from ``cursor.rowcount``: clearing an
        already-NULL vector affects 0 rows, which must still report
        ``True`` when the fence matched. The ``UPDATE`` carries the same
        fence predicate in its ``WHERE`` clause.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM memories WHERE id = :id AND content_hash = :rev AND deleted_at IS NULL FOR UPDATE",
                {"id": memory_id, "rev": expected_revision},
            )
            if await _call(cursor.fetchone) is None:
                return False
            await _call(
                cursor.execute,
                "UPDATE memories SET embedding = NULL WHERE id = :id AND content_hash = :rev AND deleted_at IS NULL",
                {"id": memory_id, "rev": expected_revision},
            )
            return True
        finally:
            await _call(cursor.close)

    #: Version snapshots are written in-repository (no trigger on Oracle);
    #: see ``mnemos.persistence.version_snapshot``.
    _version_snapshot_dialect = "oracle"

    async def set_suppress_version_snapshot(self, tx: Transaction) -> None:
        # Tx-object scope (Postgres SET LOCAL semantics): dies with the
        # transaction, so suppression can never leak into later writes.
        # ``insert_memory`` and ``update_memory`` consult the flag before
        # writing a version snapshot, so import flows share one contract
        # on every engine.
        # Savepoint-scoped too — see ``_OracleTransaction.savepoint``.
        tx._suppress_version_snapshot = True

    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ",".join(f":id{i}" for i in range(len(memory_ids)))
            params = {f"id{i}": mid for i, mid in enumerate(memory_ids)}
            await _call(
                cursor.execute,
                f"""
                SELECT DISTINCT memory_id
                  FROM memory_versions
                 WHERE memory_id IN ({placeholders})
                   AND deleted_at IS NULL
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_memory_head_checks(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ",".join(f":id{i}" for i in range(len(memory_ids)))
            params = {f"id{i}": mid for i, mid in enumerate(memory_ids)}
            await _call(
                cursor.execute,
                f"""
                SELECT m.id, m.content AS memory_content, mv.content AS head_content
                  FROM memories m
                  LEFT JOIN memory_branches b
                    ON b.memory_id = m.id
                   AND b.name = 'main'
                   AND b.deleted_at IS NULL
                  LEFT JOIN memory_versions mv
                    ON mv.id = b.head_version_id AND mv.memory_id = m.id
                   AND mv.deleted_at IS NULL
                 WHERE m.id IN ({placeholders})
                   AND m.deleted_at IS NULL
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def gather_stats(self, tx: Transaction):
        from mnemos.persistence.base import MemoryStatsRow

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # A replica is identified by its federation_source column. Nothing
            # writes a "federation_origin" metadata key, so the previous
            # DBMS_LOB search counted every replica as native.
            await _call(
                cursor.execute,
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN federation_source IS NULL THEN 1 ELSE 0 END) AS native_count,
                    SUM(CASE WHEN federation_source IS NOT NULL THEN 1 ELSE 0 END) AS federated_count,
                    AVG(quality_rating) AS avg_quality
                  FROM memories
                 WHERE deleted_at IS NULL
                """,
            )
            row = await _call(cursor.fetchone) or (0, 0, 0, None)
            total, native, federated, avg_q = row
            await _call(
                cursor.execute,
                """
                SELECT category, COUNT(*)
                  FROM memories
                 WHERE deleted_at IS NULL AND category IS NOT NULL
                 GROUP BY category
                """,
            )
            by_cat: dict[str, int] = {}
            for cat, n in await _call(cursor.fetchall) or []:
                by_cat[str(cat)] = int(n)
            return MemoryStatsRow(
                total_memories=int(total or 0),
                native_memories=int(native or 0),
                federated_memories=int(federated or 0),
                memories_by_category=by_cat,
                avg_quality_rating=float(avg_q) if avg_q is not None else None,
            )
        finally:
            await _call(cursor.close)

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
        ``STANDARD_HASH(id, 'SHA256')`` compared with the bound key.
        ``STANDARD_HASH`` returns a 32-byte ``RAW`` for SHA-256, and
        ``UTL_RAW.SUBSTR(raw, 1, 16)`` slices its leading 16 bytes. The bind
        is the key as ``bytes`` — the same shape ``_raw_token`` and the OAuth
        token columns already bind to ``RAW`` columns — so the comparison is
        ``RAW`` to ``RAW``. The same visibility predicate ``get_memory``
        applies narrows the candidates, each id is re-hashed in Python, and
        only a confirmed match is read back through ``get_memory``.
        """
        key = audit_key_bytes(audit_key)
        if not key:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, params = _render_visibility(visibility, table_alias="m")
            where = [
                "m.deleted_at IS NULL",
                f"UTL_RAW.SUBSTR(STANDARD_HASH(m.id, 'SHA256'), 1, {AUDIT_KEY_WIDTH}) = :audit_key",
            ]
            params["audit_key"] = key
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if clause:
                where.append(clause)
            sql = "SELECT m.id FROM memories m WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, params)
            rows = await _call(cursor.fetchall)
        finally:
            await _call(cursor.close)
        for row in rows:
            memory_id = row[0] if not isinstance(row, dict) else row["id"]
            if memory_id_audit_key(memory_id) != key:
                continue
            found = await self.get_memory(tx, str(memory_id), visibility=visibility, include_archived=include_archived)
            if found is not None:
                return found
        return None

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
        lock_clause = " FOR UPDATE" if for_update else ""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, params = _render_visibility(visibility, table_alias="m")
            where = ["m.id = :id"]
            if not include_deleted:
                where.append("m.deleted_at IS NULL")
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if clause:
                where.append(clause)
            params["id"] = memory_id
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.compressed_content, m.verbatim_content, "
                "m.owner_id, m.namespace, m.permission_mode, m.source_model, "
                "m.source_provider, m.source_session, m.source_agent, m.group_id, "
                "m.created, m.updated, m.archived_at, m.deleted_at, "
                "m.recall_count, m.last_recalled_at, m.content_hash, "
                "m.federation_source, m.federation_remote_updated, m.consolidated_into, m.consolidated_at "
                "FROM memories m WHERE " + " AND ".join(where) + lock_clause
            )
            await _call(cursor.execute, sql, params)
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL"]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if exclude_superseded:
                where.append("m.consolidated_into IS NULL")
            if clause:
                where.append(clause)
            if category is not None:
                where.append("m.category = :cat")
                params["cat"] = category
            if subcategory is not None:
                where.append("m.subcategory = :sub")
                params["sub"] = subcategory
            if tags:
                placeholders = []
                for i, tag in enumerate(tags):
                    key = f"tag_{i}"
                    placeholders.append(f":{key}")
                    params[key] = tag
                where.append(
                    "EXISTS (SELECT 1 FROM memory_tags mt "
                    f"WHERE mt.memory_id = m.id AND mt.tag IN ({', '.join(placeholders)}))"
                )
            for index, (meta_key, meta_value) in enumerate(normalize_metadata_eq(metadata_eq).items()):
                # FB103: Oracle takes a JSON path as literal text (a bind for
                # the path raises ORA-40454), and the metadata column carries
                # CHECK (... IS JSON), so JSON_VALUE is safe here. The path
                # comes from metadata_json_path (validated); the value is a
                # bind. Db2 inherits this method and its cursor layer
                # rewrites the named binds to positional ones.
                param_name = f"meta_{index}"
                where.append(f"JSON_VALUE(m.metadata, '{metadata_json_path(meta_key)}') = :{param_name}")
                params[param_name] = meta_value
            where_sql = " AND ".join(where)

            await _call(
                cursor.execute,
                f"SELECT COUNT(*) FROM memories m WHERE {where_sql}",
                params,
            )
            (total,) = await _call(cursor.fetchone) or (0,)

            page_params = dict(params, limit=limit, offset=offset)
            await _call(
                cursor.execute,
                f"""
                SELECT m.id, m.content, m.category, m.subcategory, m.metadata,
                       m.quality_rating, m.compressed_content, m.verbatim_content,
                       m.owner_id, m.namespace, m.permission_mode, m.source_model,
                       m.source_provider, m.source_session, m.source_agent,
                       m.group_id, m.created, m.updated, m.archived_at,
                       m.consolidated_into, m.consolidated_at, m.deleted_at
                  FROM memories m
                 WHERE {where_sql}
                 ORDER BY m.created DESC, m.id ASC
                 OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY
                """,
                page_params,
            )
            rows = await _fetch_all_dicts(cursor)
            return rows, int(total or 0)
        finally:
            await _call(cursor.close)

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
        if not fields:
            return await self.get_memory(
                tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields
            )
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sets: list[str] = []
            lob_sets: list[str] = []
            params: dict[str, Any] = {}
            for key, value in fields.items():
                if key not in self._UPDATABLE_FIELDS:
                    continue
                if key == "updated":
                    continue
                lob = key in ("content", "metadata", "verbatim_content", "compressed_content")
                (lob_sets if lob else sets).append(f"{key} = :f_{key}")
                params[f"f_{key}"] = value
            if "content" in fields and "content" in self._UPDATABLE_FIELDS:
                sets.append("content_hash = :f_content_hash")
                params["f_content_hash"] = _content_hash(fields["content"])
            if not sets and not lob_sets and fields.get("updated") is None:
                return await self.get_memory(
                    tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields
                )
            if "updated" in fields and fields.get("updated") is not None:
                if isinstance(fields["updated"], datetime):
                    sets.append("updated = :f_updated")
                else:
                    sets.append("updated = CAST(:f_updated AS TIMESTAMP WITH TIME ZONE)")
                params["f_updated"] = _timestamp_tz_bind(cursor, fields["updated"])
            else:
                sets.append("updated = SYSTIMESTAMP")
            # ORA-24816: a LOB bind must follow every other bind.
            sets += lob_sets

            clause, vis_params = _render_visibility(visibility)
            where = ["id = :id", "deleted_at IS NULL"]
            if clause:
                where.append(clause)
            params.update(vis_params)
            params["id"] = memory_id

            # Version history: read the versioned columns before the write so
            # the snapshot below is taken only when a stored value changes.
            touched = await self._version_snapshot_gate(
                tx, (key for key in fields if key in self._UPDATABLE_FIELDS), fields
            )
            before = await self._read_versioned_image(tx, memory_id, lock=True) if touched else None

            sql = f"UPDATE memories SET {', '.join(sets)} WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, params)
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        if touched:
            await self._snapshot_updated_memory(tx, memory_id=memory_id, touched=touched, before=before)
        if "namespace" in fields:
            # The UPDATE above already checked the caller's access. The row it
            # moved is returned as RETURNING would, wherever it is now.
            visibility = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
        return await self.get_memory(tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields)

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
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
        if row is None:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = :id", "deleted_at IS NULL"]
            if clause:
                where.append(clause)
            vis_params["id"] = memory_id
            await _call(
                cursor.execute,
                "UPDATE memories SET deleted_at = SYSTIMESTAMP, updated = SYSTIMESTAMP WHERE " + " AND ".join(where),
                vis_params,
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        return row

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
        await lock_memory_identities(tx, [memory_id])
        # The deletion record is built from this image, so it is read under
        # the row lock, as committed now, and holds until commit. A change of
        # the memory's scope or designation either finished first, and is in
        # the image, or waits for this transaction.
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
        if row is None:
            return None
        source = await prepare_direct_removal(tx, memory_id, removes_row=False, source=source, image=row)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = :id", "deleted_at IS NULL"]
            if clause:
                where.append(clause)
            vis_params["id"] = memory_id
            await _call(
                cursor.execute,
                "UPDATE memories SET deleted_at = SYSTIMESTAMP WHERE " + " AND ".join(where),
                vis_params,
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL"]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if exclude_superseded:
                where.append("m.consolidated_into IS NULL")
            if clause:
                where.append(clause)
            # DBMS_LOB.INSTR is a substring locator, not a LIKE pattern —
            # no wildcards. Strip them defensively in case the caller
            # passes a LIKE-shaped query from a sqlite-targeted helper.
            params["q"] = query.strip().strip("%")
            where.append("DBMS_LOB.INSTR(m.content, :q) > 0")
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    where.append(f"m.{col} = :flt_{col}")
                    params[f"flt_{col}"] = val
            if tags:
                placeholders = []
                for i, tag in enumerate(tags):
                    key = f"tag_{i}"
                    placeholders.append(f":{key}")
                    params[key] = tag
                where.append(
                    "EXISTS (SELECT 1 FROM memory_tags mt "
                    f"WHERE mt.memory_id = m.id AND mt.tag IN ({', '.join(placeholders)}))"
                )
            params["limit"] = limit
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.owner_id, m.namespace, m.created, m.updated, "
                "m.consolidated_into, m.consolidated_at "
                "FROM memories m WHERE " + " AND ".join(where) + " "
                "ORDER BY m.updated DESC FETCH FIRST :limit ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: Any) -> None:
        visibility = VisibilityFilter.for_history(user)
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
        if row is None:
            raise PermissionError("Access denied")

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where = ["deleted_at IS NULL"]
            params: dict[str, Any] = {"limit": limit, "offset": offset}
            if not include_secrets:
                where.append("(namespace IS NULL OR namespace <> :vault_ns)")
                params["vault_ns"] = VAULT_NAMESPACE
            if effective_owner:
                where.append("owner_id = :owner_id")
                params["owner_id"] = effective_owner
            if effective_ns:
                where.append("namespace = :ns")
                params["ns"] = effective_ns
            if category:
                where.append("category = :cat")
                params["cat"] = category
            if record_cursor is not None:
                # Oracle supports row-value comparison only in restricted
                # forms, so the keyset is expressed as its expanded
                # lexicographic equivalent.
                where.append("(created > :cur_created OR (created = :cur_created_eq AND id > :cur_id))")
                # Bind the cursor timestamp with an EXPLICIT
                # DB_TYPE_TIMESTAMP_TZ type (same pattern the federation feed
                # keyset uses at _legacy_feed_query's :upd bind): in
                # thin mode, binding a Python datetime without an explicit
                # type lets the driver coerce it (the 2026-05-23 feed
                # infinite-loop pull was exactly that, to VARCHAR). The
                # `created` column is TIMESTAMP WITH TIME ZONE (see
                # migrations_oracle/0001_core_schema.sql), so an aware
                # instant binds back exactly.
                #
                # `_export_cursor_instant` is the SINGLE normalization point
                # for this keyset's cursor (the only fetch_*_export method
                # here binds a (created, id) keyset). It normalizes the
                # cursor to a bindable value while preserving the domain:
                # aware datetime -> its UTC instant (the normal path —
                # Oracle's TIMESTAMPTZ column round-trips as aware), naive
                # datetime / naive ISO string -> bound verbatim (naive, so a
                # naive-storage domain is never coerced to an aware instant),
                # aware ISO string -> its instant. An unparseable / foreign
                # value passes through to fail loudly at bind time.
                import oracledb

                cursor_ts = _export_cursor_instant(record_cursor[0])
                for _bind_name in ("cur_created", "cur_created_eq"):
                    bind = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                    bind.setvalue(0, cursor_ts)
                    params[_bind_name] = bind
                params["cur_id"] = record_cursor[1]
            sql = (
                "SELECT id, content, category, subcategory, created, updated, "
                "owner_id, group_id, namespace, permission_mode, quality_rating, "
                "source_model, source_provider, source_session, source_agent, "
                "metadata, verbatim_content, archived_at, consolidated_into, consolidated_at, embedding, "
                "provenance AS prov_kind, morpheus_run_id, "
                "source_memories, federation_source "
                "FROM memories WHERE " + " AND ".join(where) + " "
                "ORDER BY created ASC, id ASC "
                "OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(memory_ids, "vis")
            where = [f"id IN ({placeholders})", "deleted_at IS NULL"]
            if effective_owner:
                where.append(_identity_match("owner_id", ":owner_id", self._version_snapshot_dialect))
                params["owner_id"] = effective_owner
            if effective_ns:
                where.append(_identity_match("namespace", ":ns", self._version_snapshot_dialect))
                params["ns"] = effective_ns
            if category:
                where.append("category = :category")
                params["category"] = category
            if not include_secrets:
                outside_vault = _identity_match("namespace", ":vault_ns", self._version_snapshot_dialect, operator="<>")
                where.append(f"(namespace IS NULL OR {outside_vault})")
                params["vault_ns"] = VAULT_NAMESPACE
            sql = "SELECT id FROM memories WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, params)
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return {row["id"] for row in rows}

    #: Whether a midnight time in deletion_log can stand for the whole day.
    _deletion_log_midnight_is_day_only = False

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where: list[str] = []
            params: dict[str, Any] = {}
            if not include_secrets:
                outside_vault = _identity_match("namespace", ":vault_ns", self._version_snapshot_dialect, operator="<>")
                where.append(f"(namespace IS NULL OR {outside_vault})")
                params["vault_ns"] = VAULT_NAMESPACE
                where.append("(source IS NULL OR INSTR(source, :vault_mark) = 0)")
                params["vault_mark"] = VAULT_DELETION_SOURCE
            if effective_owner:
                where.append(_identity_match("owner_id", ":owner_id", self._version_snapshot_dialect))
                params["owner_id"] = effective_owner
            if effective_ns:
                where.append(_identity_match("namespace", ":ns", self._version_snapshot_dialect))
                params["ns"] = effective_ns
            if from_executed_at:
                start = naive_utc_timestamp(from_executed_at)
                params["dl_from"] = start
                if self._deletion_log_midnight_is_day_only:
                    # Made some time during that day, so possibly after the
                    # bound: repeat the record rather than miss it.
                    where.append("(executed_at >= :dl_from OR executed_at = :dl_from_day)")
                    params["dl_from_day"] = start.replace(hour=0, minute=0, second=0, microsecond=0)
                else:
                    where.append("executed_at >= :dl_from")
            if to_executed_at:
                where.append("executed_at <= :dl_to")
                params["dl_to"] = naive_utc_timestamp(to_executed_at)
            if cursor_executed_at and cursor_id:
                where.append("(executed_at > :cur_exec OR (executed_at = :cur_exec_eq AND id > :cur_id))")
                cursor_time = naive_utc_timestamp(cursor_executed_at)
                params["cur_exec"] = cursor_time
                params["cur_exec_eq"] = cursor_time
                # The key is a numeric identity here; compare it as a number.
                params["cur_id"] = int(cursor_id) if str(cursor_id).isdigit() else cursor_id
            if export_as_of:
                where.append("executed_at <= :as_of")
                params["as_of"] = naive_utc_timestamp(export_as_of)
            clause = ("WHERE " + " AND ".join(where)) if where else ""
            sql = (
                "SELECT id, memory_id, content_hash, owner_id, namespace, "
                "requested_by, requested_at, executed_at, request_kind, reason, source "
                f"FROM deletion_log {clause} "
                "ORDER BY executed_at ASC, id ASC "
                f"FETCH FIRST {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(referenced_ids, "ref")
            where = [f"id IN ({placeholders})", "deleted_at IS NULL"]
            if scope_owner is not None:
                where.append("owner_id = :scope_owner")
                params["scope_owner"] = scope_owner
            if scope_namespace is not None:
                where.append("namespace = :scope_ns")
                params["scope_ns"] = scope_namespace
            sql = "SELECT id, owner_id, namespace FROM memories WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def find_active_duplicate_by_content_hash(
        self,
        tx: Transaction,
        *,
        owner_id: str,
        namespace: str,
        content_hash: str,
        cross_namespace: bool = False,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where = [
                "deleted_at IS NULL",
                "archived_at IS NULL",
                "content_hash = :h",
                "owner_id = :owner_id",
            ]
            params = {"h": content_hash, "owner_id": owner_id}
            if not cross_namespace:
                where.append("namespace = :ns")
                params["ns"] = namespace
            sql = (
                "SELECT id, content, category, subcategory, owner_id, namespace, "
                "created, updated FROM memories WHERE " + " AND ".join(where) + " "
                "FETCH FIRST 1 ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def fetch_memory_log(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        limit: int,
        user: Any,
    ) -> list[Row]:
        commit_ids = await branch_commit_ids(tx, memory_id, branch)
        if not commit_ids:
            return []
        scope, scope_params = _version_user_clause(user)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT {LOG_COLUMNS} FROM memory_versions WHERE memory_id = :memory_id AND deleted_at IS NULL{scope}",
                {"memory_id": memory_id, **scope_params},
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return commits_in_walk_order(commit_ids, rows, limit)

    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: Any,
    ) -> tuple[Row | None, Row | None]:
        scope, scope_params = _version_user_clause(user)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sql = (
                "SELECT content, metadata, version_num, verbatim_content FROM memory_versions "
                "WHERE memory_id = :memory_id AND commit_hash = :commit "
                f"AND deleted_at IS NULL{scope}"
            )
            await _call(cursor.execute, sql, {"memory_id": memory_id, "commit": commit_a, **scope_params})
            row_a = await _row_to_dict(cursor, await _call(cursor.fetchone))
            await _call(cursor.execute, sql, {"memory_id": memory_id, "commit": commit_b, **scope_params})
            row_b = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return row_a, row_b
        finally:
            await _call(cursor.close)

    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: Any,
    ) -> Row | None:
        scope, scope_params = _version_user_clause(user)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT commit_hash, version_num, branch, category, subcategory,
                       content, metadata, change_type, snapshot_at, snapshot_by, verbatim_content
                  FROM memory_versions
                 WHERE memory_id = :memory_id
                   AND commit_hash = :commit
                   AND deleted_at IS NULL{scope}
                """,
                {"memory_id": memory_id, "commit": commit_hash, **scope_params},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def fetch_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: Any,
    ) -> list[Row]:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions (oldest
        # first). Root sees every non-deleted row; everyone else goes
        # through the owner/world/group/ACL + namespace-pin SQL gate
        # (same shape as the REST route's version_visibility_predicate),
        # with the vault subtraction as a Python re-check.
        from mnemos.core.security import is_root
        from mnemos.core.secret_detection import VAULT_NAMESPACE

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if is_root(user):
                await _call(
                    cursor.execute,
                    """
                    SELECT version_num, snapshot_at, snapshot_by, change_type,
                           content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content,
                           permission_mode, group_id
                      FROM memory_versions
                     WHERE memory_id = :memory_id
                       AND branch = :branch
                       AND deleted_at IS NULL AND version_num IS NOT NULL
                     ORDER BY version_num ASC
                    """,
                    {"memory_id": memory_id, "branch": branch},
                )
                return await _fetch_all_dicts(cursor)
            vis_clause, vis_params = _oracle_version_where_nonroot(user)
            params = {
                "memory_id": memory_id,
                "branch": branch,
                "vis_ns": getattr(user, "namespace", None),
                **vis_params,
            }
            await _call(
                cursor.execute,
                """
                SELECT version_num, snapshot_at, snapshot_by, change_type,
                       content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content,
                       permission_mode, group_id
                  FROM memory_versions
                 WHERE memory_id = :memory_id
                   AND branch = :branch
                   AND deleted_at IS NULL AND version_num IS NOT NULL
                """
                f"AND {vis_clause} AND namespace = :vis_ns "
                """
                 ORDER BY version_num ASC
                """,
                params,
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return [r for r in rows if r.get("namespace") != VAULT_NAMESPACE]

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: Any,
    ) -> Row | None:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions/{n}.
        from mnemos.core.security import is_root
        from mnemos.core.secret_detection import VAULT_NAMESPACE

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if is_root(user):
                await _call(
                    cursor.execute,
                    """
                    SELECT id, memory_id, version_num, content, category,
                           subcategory, metadata, verbatim_content, owner_id,
                           namespace, permission_mode, source_model,
                           source_provider, source_session, source_agent,
                           snapshot_at, snapshot_by, change_type, commit_hash,
                           branch, group_id
                      FROM memory_versions
                     WHERE memory_id = :memory_id
                       AND version_num = :version_num
                       AND branch = :branch
                       AND deleted_at IS NULL
                    """,
                    {"memory_id": memory_id, "version_num": version_num, "branch": branch},
                )
                return _only(await _fetch_all_dicts(cursor), memory_id, branch)
            vis_clause, vis_params = _oracle_version_where_nonroot(user)
            params = {
                "memory_id": memory_id,
                "version_num": version_num,
                "branch": branch,
                "vis_ns": getattr(user, "namespace", None),
                **vis_params,
            }
            await _call(
                cursor.execute,
                """
                SELECT id, memory_id, version_num, content, category,
                       subcategory, metadata, verbatim_content, owner_id,
                       namespace, permission_mode, source_model,
                       source_provider, source_session, source_agent,
                       snapshot_at, snapshot_by, change_type, commit_hash,
                       branch, group_id
                  FROM memory_versions
                 WHERE memory_id = :memory_id
                   AND version_num = :version_num
                   AND branch = :branch
                   AND deleted_at IS NULL
                """
                f"AND {vis_clause} AND namespace = :vis_ns",
                params,
            )
            row = _only(await _fetch_all_dicts(cursor), memory_id, branch)
        finally:
            await _call(cursor.close)
        if row is None or row.get("namespace") == VAULT_NAMESPACE:
            return None
        return row

    async def bump_recall_and_get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = :id", "deleted_at IS NULL"]
            if clause:
                where.append(clause)
            vis_params["id"] = memory_id
            await _call(
                cursor.execute,
                """
                UPDATE memories SET
                    recall_count = NVL(recall_count, 0) + 1,
                    last_recalled_at = SYSTIMESTAMP
                 WHERE """
                + " AND ".join(where),
                vis_params,
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        return await self.get_memory(tx, memory_id, visibility=visibility)

    async def bump_recall_counts(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> int:
        ids = [str(memory_id) for memory_id in memory_ids]
        if not ids:
            return 0
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Positional binds: an id set is variable-length, so the named
            # :id bind the single-row path uses cannot express it.
            placeholders = ", ".join([":id0", *[f":id{n}" for n in range(1, len(ids))]])
            await _call(
                cursor.execute,
                "UPDATE memories SET "
                "recall_count = NVL(recall_count, 0) + 1, "
                "last_recalled_at = SYSTIMESTAMP "
                f"WHERE id IN ({placeholders}) "
                "AND deleted_at IS NULL "
                "AND archived_at IS NULL",
                [*ids],
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def backfill_missing_content_hashes(
        self,
        tx: Transaction,
        *,
        batch_size: int = 500,
        apply: bool = False,
    ) -> int:
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if not apply:
                await _call(cursor.execute, "SELECT COUNT(*) AS cnt FROM memories WHERE content_hash IS NULL")
                row = await _row_to_dict(cursor, await _call(cursor.fetchone))
                return int((row or {}).get("cnt") or 0)
            await _call(
                cursor.execute,
                """
                UPDATE memories
                   SET content_hash = LOWER(RAWTOHEX(STANDARD_HASH(
                           REPLACE(REPLACE(NVL(content, ''), CHR(13) || CHR(10), CHR(10)), CHR(13), CHR(10)),
                           'SHA256'
                       ))),
                       updated = SYSTIMESTAMP
                 WHERE id IN (
                    SELECT id
                      FROM memories
                     WHERE content_hash IS NULL
                     ORDER BY created ASC, id ASC
                     FETCH FIRST :batch_size ROWS ONLY
                 )
                   AND content_hash IS NULL
                """,
                {"batch_size": int(batch_size)},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def find_duplicate_content_groups(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
    ) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where = [
                "deleted_at IS NULL",
                "archived_at IS NULL",
                "consolidated_into IS NULL",
                "content_hash IS NOT NULL",
            ]
            fence = _eligibility.local_sweep_predicate("")
            if fence:
                where.append(fence)
            params: dict[str, Any] = {}
            if namespace is not None:
                where.append("namespace = :ns")
                params["ns"] = namespace
            # S2: the group key has to be a digest of the normalized body, never
            # the CLOB itself -- GROUP BY on a LOB is ORA-00932, so this sweep
            # could not run at all. The digest is the expression the content_hash
            # backfill already writes ("LOWER(RAWTOHEX(STANDARD_HASH(...))) ") , so the
            # key keeps the newline-folding meaning it has on the text backends.
            #
            # S2: the id list is aggregated as a CLOB. LISTAGG returns VARCHAR2 and
            # dies with ORA-01489 at 4000 bytes. FB115: instead of the former
            # XMLAGG + getClobVal chain, aggregate the ids as a JSON ARRAY --
            # an XML serializer cannot be relied on to pass a delimiter
            # through: U+001F is not a legal XML character (XML 1.0 §2.2,
            # Characters), so CHR(31) fed to XMLELEMENT is not guaranteed to
            # come back through getClobVal() verbatim and the Python side's
            # \x1f split garbles the id list. JSON_ARRAYAGG is a documented
            # ordered list-of-values constructor that preserves its inputs
            # exactly and, unlike ON OVERFLOW TRUNCATE, cannot silently drop
            # ids whose duplicates would then never be consolidated.
            #
            # `RETURNING CLOB` is mandatory here, not cosmetic. Oracle's
            # JSON_ARRAYAGG documentation (JSON_agg_returning_clause) states
            # that omitting the returning clause -- or naming VARCHAR2 without
            # a size -- returns the array as VARCHAR2(4000). A duplicate group
            # of ~100 40-char ids plus JSON quoting/commas crosses 4000 bytes,
            # and the sweep would then fail with ORA-40478 (output value too
            # large), reintroducing exactly the LISTAGG cap this change exists
            # to remove. `CLOB` is an accepted returning type on the vertical
            # aggregate, so ask for it explicitly. The Python handler parses
            # the JSON text, not the declared type, so materialising a CLOB is
            # all it needs.
            sql = (
                "SELECT owner_id, namespace, content_hash, COUNT(*) AS duplicate_count, "
                "JSON_ARRAYAGG(id ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC RETURNING CLOB) "
                "AS memory_ids, "
                "MIN(id) KEEP (DENSE_RANK FIRST ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC) AS keep_id, "
                "MIN(id) KEEP (DENSE_RANK FIRST ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC) AS canonical_id "
                "FROM (SELECT id, owner_id, namespace, content_hash, created, quality_rating, "
                "REPLACE(REPLACE(NVL(content, ''), CHR(13) || CHR(10), CHR(10)), CHR(13), CHR(10)) AS normalized_content "
                "FROM memories WHERE " + " AND ".join(where) + ") candidates "
                "GROUP BY owner_id, namespace, content_hash, "
                "LOWER(RAWTOHEX(STANDARD_HASH(normalized_content, 'SHA256'))) HAVING COUNT(*) > 1 "
                "ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC"
            )
            await _call(cursor.execute, sql, params)
            rows = await _fetch_all_dicts(cursor)
            for row in rows:
                raw = row.get("memory_ids")
                # The CLOB is materialized by _materialize_value before it
                # reaches this handler, so the JSON array normally arrives as
                # a str, e.g. '["a", "b"]'. A pre-FB115 build stored the raw
                # \x1f-delimited list instead, so the old split fallback is
                # kept -- and it must also cope with the driver shapes that
                # are not str (bytes from a BLOB-style read, a native list),
                # which used to crash json.dumps or collapse to one junk id.
                # Bytes are decoded first so a JSON array read as bytes is
                # parsed as JSON too, not split as one legacy id.
                if isinstance(raw, (bytes, bytearray, memoryview)):
                    raw = bytes(raw).decode("utf-8", errors="replace")
                parsed = None
                if isinstance(raw, str) and raw.lstrip().startswith("["):
                    try:
                        loaded = json.loads(raw)
                    except ValueError:
                        loaded = None
                    if isinstance(loaded, list) and all(isinstance(part, str) and part for part in loaded):
                        parsed = loaded
                elif isinstance(raw, (list, tuple)):
                    # An empty native sequence is an empty id list, never the
                    # str() of it.
                    if all(isinstance(part, str) and part for part in raw):
                        parsed = list(raw)
                if parsed is None:
                    text = "" if raw is None else str(raw)
                    parsed = [part for part in text.split("\x1f") if part]
                row["memory_ids"] = parsed
                row["duplicate_count"] = int(row.get("duplicate_count") or 0)
            return rows
        finally:
            await _call(cursor.close)

    async def consolidate_duplicate_memories(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        if not duplicate_ids:
            return 0
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(duplicate_ids, "dup")
            params["canonical_id"] = canonical_id
            # F-3: a replica is never a consolidation target, and never
            # redirected into a local canonical row -- its lifecycle belongs to
            # its source. The canonical EXISTS mirrors Postgres: it must be a
            # live, local row, or a local duplicate would be dropped in favour
            # of a replica (or of a row that is already gone).
            fence = _eligibility.local_sweep_predicate("")
            fence_clause = f"AND {fence}" if fence else ""
            canonical_fence = _eligibility.local_sweep_predicate("cm")
            canonical_clause = f"AND {canonical_fence}" if canonical_fence else ""
            await _call(
                cursor.execute,
                f"""
                UPDATE memories
                   SET deleted_at = SYSTIMESTAMP
                 WHERE id IN ({placeholders})
                   AND id != :canonical_id
                   AND deleted_at IS NULL
                   {fence_clause}
                   AND EXISTS (
                       SELECT 1 FROM memories cm
                        WHERE cm.id = :canonical_id
                          AND cm.deleted_at IS NULL
                          AND cm.archived_at IS NULL
                          AND cm.consolidated_into IS NULL
                          {canonical_clause}
                   )
                """,
                params,
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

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
        # F-8 (2026-10-31): the pgvector HNSW tuning (ef_search /
        # iterative_scan / m / ef_construction) does NOT apply here.
        # Oracle has no vector index DDL in this codebase -- there is no
        # ``CREATE INDEX ... USING hnsw`` equivalent -- so every Oracle
        # semantic search is an exact scan over the corpus. The
        # ``VECTOR_DISTANCE(...)`` ordering below is kept bare so that
        # Oracle 26ai CAN serve top-K from its own native vector index
        # if the operator creates one out of band, but MNEMOS does not
        # create or tune one. See
        # ``mnemos/persistence/vector_tuning.py``
        # (``ORACLE_HAS_VECTOR_INDEX_DDL``).
        if not embedding:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Validate + format via the shared helper (Oracle eng O5).
            vec_literal = _validate_and_format_vector(embedding)
            clause, params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL", "m.embedding IS NOT NULL"]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if exclude_superseded:
                where.append("m.consolidated_into IS NULL")
            if clause:
                where.append(clause)
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    where.append(f"m.{col} = :flt_{col}")
                    params[f"flt_{col}"] = val
            space_condition, space_params = await self._vector_space_condition(tx, embedding)
            if space_condition:
                where.append(space_condition.replace("?", ":q_space"))
                if space_params:
                    params["q_space"] = space_params[0]
            if tags:
                placeholders = []
                for i, tag in enumerate(tags):
                    key = f"tag_{i}"
                    placeholders.append(f":{key}")
                    params[key] = tag
                where.append(
                    "EXISTS (SELECT 1 FROM memory_tags mt "
                    f"WHERE mt.memory_id = m.id AND mt.tag IN ({', '.join(placeholders)}))"
                )
            params["q"] = vec_literal
            params["limit"] = max(limit, min(limit * 4, 200)) if boost_recency else limit
            # Oracle 26ai VECTOR_DISTANCE returns 0 for identical vectors
            # and grows with dissimilarity, so ORDER BY ASC matches the
            # Postgres pgvector ``<=>`` ordering. Keep ORDER BY as the
            # bare distance so Oracle 26ai can serve top-K from the
            # native vector index; recency boost is applied after fetch.
            rank = "VECTOR_DISTANCE(m.embedding, TO_VECTOR(:q), COSINE)"
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.compressed_content, m.verbatim_content, "
                "m.owner_id, m.namespace, m.permission_mode, m.source_model, "
                "m.source_provider, m.source_session, m.source_agent, "
                "m.group_id, m.created, m.updated, m.archived_at, "
                "m.consolidated_into, m.consolidated_at, m.recall_count, m.last_recalled_at, "
                f"({rank}) AS rank_score "
                "FROM memories m WHERE " + " AND ".join(where) + " "
                f"ORDER BY {rank} ASC "
                "FETCH FIRST :limit ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

        if boost_recency and rows:
            w = float(recency_weight)
            today = datetime.now(timezone.utc).date()
            rows.sort(key=lambda row: _boosted_rank_supersession_sort_key(row, today=today, recency_weight=w))
            rows = rows[:limit]

        return rows

    async def fetch_memory_context(
        self,
        tx: Transaction,
        query: str,
        user: Any,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        # Resolve an embedding via the lifecycle-owned embedder. Import
        # is local to avoid a hard top-level cycle on lifecycle.
        from mnemos.core.lifecycle import _get_embedding

        embedding = await _get_embedding(query)
        if not embedding:
            return []

        # One factory decides both shapes: ``for_caller`` uses ``for_read``
        # for a real user and ``for_system`` for a userless caller, and
        # both carry the secret-vault subtraction (a hand-built ROOT_BYPASS
        # left ``exclude_namespaces`` empty and leaked vault rows).
        visibility = VisibilityFilter.for_caller(user)

        rows = await self.semantic_search(tx, embedding=embedding, limit=limit, visibility=visibility)
        return [{"id": row["id"], "content": redact_recall_text(row), "namespace": row["namespace"]} for row in rows]


class OracleCompressionRepository(CompressionRepository):
    """Oracle compression repo — schema present, basic CRUD wired."""

    async def compression_candidate_exists(
        self,
        tx: Transaction,
        *,
        candidate_id: str,
        memory_id: str,
        owner_id: str,
    ) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT 1 FROM memory_compression_candidates
                 WHERE id = :candidate_id
                   AND memory_id = :memory_id
                   AND owner_id = :owner_id
                """,
                {
                    "candidate_id": candidate_id,
                    "memory_id": memory_id,
                    "owner_id": owner_id,
                },
            )
            row = await _call(cursor.fetchone)
            return row is not None
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        affected = 0
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO memory_compressed_variants (
                    memory_id, owner_id, winner_candidate_id, engine_id, engine_version,
                    compressed_content, compressed_tokens, compression_ratio,
                    quality_score, composite_score, scoring_profile, judge_model,
                    selected_at
                )
                SELECT
                    :memory_id, :owner_id, :winner_candidate_id, :engine_id, :engine_version,
                    :compressed_content, :compressed_tokens, :compression_ratio,
                    :quality_score, :composite_score,
                    COALESCE(:scoring_profile, 'balanced'), :judge_model,
                    COALESCE(CAST(:selected_at AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP)
                FROM dual
                WHERE NOT EXISTS (
                    SELECT 1 FROM memory_compressed_variants WHERE memory_id = :memory_id
                )
                """,
                {
                    "memory_id": memory_id,
                    "owner_id": owner_id,
                    "winner_candidate_id": winner_candidate_id,
                    "engine_id": engine_id,
                    "engine_version": engine_version,
                    "compressed_content": compressed_content,
                    "compressed_tokens": compressed_tokens,
                    "compression_ratio": compression_ratio,
                    "quality_score": quality_score,
                    "composite_score": composite_score,
                    "scoring_profile": scoring_profile,
                    "judge_model": judge_model,
                    "selected_at": selected_at,
                },
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_compressed_variant_by_memory_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT memory_id, owner_id, winner_candidate_id, engine_id, engine_version,
                       compressed_content, compressed_tokens, compression_ratio,
                       quality_score, composite_score, scoring_profile, judge_model,
                       selected_at
                  FROM memory_compressed_variants
                 WHERE memory_id = :memory_id
                """,
                {"memory_id": memory_id},
            )
            row = await _call(cursor.fetchone)
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

    async def gather_stats(self, tx: Transaction):
        from mnemos.persistence.base import CompressionStatsRow

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT COUNT(*), AVG(compression_ratio),
                       SUM(CASE WHEN quality_score IS NULL THEN 1 ELSE 0 END)
                  FROM memory_compressed_variants
                """,
            )
            row = await _call(cursor.fetchone) or (0, None, 0)
            total, avg_ratio, unreviewed = row
            return CompressionStatsRow(
                total_compressions=int(total or 0),
                average_compression_ratio=float(avg_ratio) if avg_ratio is not None else None,
                unreviewed_compressions=int(unreviewed or 0),
            )
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders, params = _in_placeholders(memory_ids, "mid")
            where = [f"memory_id IN ({placeholders})"]
            if effective_owner:
                where.append("owner_id = :owner_id")
                params["owner_id"] = effective_owner
            sql = (
                "SELECT memory_id, owner_id, winner_candidate_id, engine_id, "
                "engine_version, compressed_content, compressed_tokens, "
                "compression_ratio, quality_score, composite_score, "
                "scoring_profile, judge_model, selected_at "
                "FROM memory_compressed_variants WHERE " + " AND ".join(where) + " "
                f"FETCH FIRST {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


class OracleMorpheusRepository(MorpheusRepository):
    """Oracle 26ai impl of :class:`MorpheusRepository` (item 11a).

    Schema is the result of item 11a's
    ``0061c_morpheus_runs_parity.sql`` — the canonical 19-column
    Postgres shape retconned onto Oracle (dropping the legacy
    ``run_type`` / ``metrics`` columns, adding the v3.3 + namespace +
    consolidate + extract columns, CHECK-constrained ``status`` /
    ``triggered_by``).

    Notable dialect differences vs. the Postgres ABC:

    * **id generation**: ``id`` is ``VARCHAR2(36)`` — the Python
      repository layer generates the UUID on ``begin_run`` via
      ``uuid.uuid4()`` (Oracle has no ``gen_random_uuid()`` builtin
      in the same way Postgres does; we keep parity with Postgres by
      generating client-side).
    * **JSON operators**: ``memories.metadata`` is a ``CLOB`` with a
      ``CHECK (metadata IS JSON)`` constraint on Oracle 26ai — the
      repository uses ``JSON_VALUE`` / ``JSON_EXISTS`` for
      extraction/check and ``JSON_TRANSFORM`` (or read-modify-write
      fallback) for key deletion.
    * **Multi-CTE UPDATE**: Oracle supports multi-CTE UPDATE since
      12c but not the writable CTE-feeding-UPDATE pattern Postgres
      uses; we decompose ``rollback_run`` into portable sequential
      statements inside the supplied ``tx``.
    * **Item 11c phase writes**: member lists expand to named ``IN``
      binds and EXTRACT upserts use ``MERGE``.  CONSOLIDATE uses the
      established locked read-modify-write CLOB fallback so its audit
      key is byte-for-byte compatible with ``rollback_run``.
    """

    _ORPHAN_TIMEOUT_ERROR = "orphan_timeout_sweep"

    @staticmethod
    def _set_morpheus_clob_inputs(cursor: Any, **names: Any) -> None:
        """Force Oracle CLOB binds; Db2 overrides this driver-only hook."""
        import oracledb

        cursor.setinputsizes(**{name: oracledb.DB_TYPE_CLOB for name in names})

    _PRE_CONSOLIDATE_PERMISSION_KEY = "pre_consolidate_permission_mode"
    _memory_repository = OracleMemoryRepository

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            window_start = now - timedelta(hours=int(window_hours))
            run_id = str(uuid.uuid4())
            config_json = json.dumps(config or {})
            await _call(
                cursor.execute,
                """
                INSERT INTO morpheus_runs (
                    id, triggered_by, started_at, window_started_at, window_ended_at,
                    window_hours, cluster_min_size, config, namespace, status
                ) VALUES (
                    :id, :triggered_by, :started_at, :window_started_at, :window_ended_at,
                    :window_hours, :cluster_min_size,
                    :config, :namespace, 'running'
                )
                """,
                {
                    "id": run_id,
                    "triggered_by": triggered_by,
                    "started_at": now,
                    "window_started_at": window_start,
                    "window_ended_at": now,
                    "window_hours": int(window_hours),
                    "cluster_min_size": int(cluster_min_size),
                    "config": config_json,
                    "namespace": namespace,
                },
            )
            return run_id
        finally:
            await _call(cursor.close)

    async def set_phase(self, tx: Transaction, run_id: str, phase: str) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET phase = :phase WHERE id = :id",
                {"phase": phase, "id": run_id},
            )
        finally:
            await _call(cursor.close)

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
        binds: dict[str, Any] = {"id": run_id}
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
                bind_key = f"v_{column}"
                sets.append(f"{column} = :{bind_key}")
                binds[bind_key] = int(value)
        if not sets:
            return
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"UPDATE morpheus_runs SET {', '.join(sets)} WHERE id = :id",
                binds,
            )
        finally:
            await _call(cursor.close)

    async def increment_extract_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        triples_extracted: int,
        memories_processed: int,
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE morpheus_runs
                   SET triples_extracted = COALESCE(triples_extracted, 0) + :te,
                       memories_processed_for_extraction =
                           COALESCE(memories_processed_for_extraction, 0) + :mp
                 WHERE id = :id
                """,
                {
                    "te": int(triples_extracted),
                    "mp": int(memories_processed),
                    "id": run_id,
                },
            )
        finally:
            await _call(cursor.close)

    async def finish_run(self, tx: Transaction, run_id: str) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET status = 'success', finished_at = SYSTIMESTAMP WHERE id = :id",
                {"id": run_id},
            )
        finally:
            await _call(cursor.close)

    async def fail_run(self, tx: Transaction, run_id: str, error: str) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET status = 'failed', finished_at = SYSTIMESTAMP, error = :err WHERE id = :id",
                {"err": str(error)[:4000], "id": run_id},
            )
        finally:
            await _call(cursor.close)

    async def sweep_orphan_runs(
        self,
        tx: Transaction,
        *,
        threshold_hours: float,
    ) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Oracle has no UPDATE...RETURNING; emulate via SELECT after
            # UPDATE inside the same tx (single-writer guarantees no race).
            await _call(
                cursor.execute,
                """
                UPDATE morpheus_runs
                   SET status = 'failed',
                       error = :err,
                       finished_at = SYSTIMESTAMP
                 WHERE status = 'running'
                   AND started_at < (SYSTIMESTAMP - NUMTODSINTERVAL(:hours, 'HOUR'))
                """,
                {"err": self._ORPHAN_TIMEOUT_ERROR, "hours": float(threshold_hours)},
            )
            await _call(
                cursor.execute,
                """
                SELECT id, started_at FROM morpheus_runs
                 WHERE status = 'failed'
                   AND error = :err
                   AND finished_at >= SYSTIMESTAMP - NUMTODSINTERVAL(:hours, 'HOUR')
                """,
                {"err": self._ORPHAN_TIMEOUT_ERROR, "hours": float(threshold_hours)},
            )
            rows = await _call(cursor.fetchall) or []
            return [{"id": r[0], "started_at": r[1]} for r in rows]
        finally:
            await _call(cursor.close)

    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """Oracle impl of MORPHEUS rollback — see :class:`MorpheusRepository`."""
        # Rows this run created are removed and recorded below.
        await lock_memory_identities(tx, None)
        conn = _conn_from_tx(tx)
        # Step 1: delete kg_triples tagged with this run; collect memory_ids
        # from morpheus_extract_run_memories first (the order matters —
        # once we delete the join table the memory_ids are gone).
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id FROM morpheus_extract_run_memories WHERE run_id = :id",
                {"id": run_id},
            )
            run_mem_rows = await _call(cursor.fetchall) or []
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_extract_run_memories WHERE run_id = :id",
                {"id": run_id},
            )
            await _call(
                cursor.execute,
                "DELETE FROM kg_triples WHERE extracted_by_run_id = :id",
                {"id": run_id},
            )
        finally:
            await _call(cursor.close)
        affected_ids = {str(r[0]) for r in run_mem_rows if r and r[0] is not None}
        # Step 3: clear triples_extracted_at on affected memories.
        if affected_ids:
            binds = {f"m{i}": mid for i, mid in enumerate(affected_ids)}
            placeholders = ",".join(f":m{i}" for i in range(len(affected_ids)))
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"UPDATE memories SET triples_extracted_at = NULL WHERE id IN ({placeholders})",
                    binds,
                )
            finally:
                await _call(cursor.close)
        n_extract_reset = len(affected_ids)
        # Step 4: restore consolidated originals from the metadata audit key.
        # Oracle 26ai supports JSON_TRANSFORM but only in PL/SQL or in the
        # JSON data-guide update syntax — neither is clean here. Fall back
        # to read-modify-write: SELECT id, metadata WHERE JSON_EXISTS, then
        # UPDATE id=:id SET metadata = JSON_MERGEPATCH(...). The admin
        # rollback is not a hot path so the read-modify-write pattern is
        # acceptable as long as both writes live inside the same tx.
        cursor = await _call(conn.cursor)
        try:
            # JSON_EXISTS's path expression MUST be a literal — Oracle
            # rejects a bind variable there with ORA-40454 ("path
            # expression not a literal"). _PRE_CONSOLIDATE_PERMISSION_KEY
            # is a fixed class constant (never user input), so inlining
            # it directly into the SQL text is safe.
            await _call(
                cursor.execute,
                f"""
                SELECT id, metadata FROM memories
                 WHERE morpheus_run_id = :rid
                   AND deleted_at IS NULL
                   AND JSON_EXISTS(metadata, '$.{self._PRE_CONSOLIDATE_PERMISSION_KEY}')
                 FOR UPDATE
                """,
                {"rid": run_id},
            )
            restore_rows = await _call(cursor.fetchall) or []
        finally:
            await _call(cursor.close)
        n_restored = 0
        memory_repo = self._memory_repository()
        for row in restore_rows:
            mid = row[0]
            metadata_raw = await _materialize_value(row[1])
            # Reconstruct the metadata as a Python dict minus the audit key.
            try:
                metadata_dict = json.loads(metadata_raw) if metadata_raw else {}
            except json.JSONDecodeError:
                continue
            if not isinstance(metadata_dict, dict):
                continue
            pre_mode = metadata_dict.pop(self._PRE_CONSOLIDATE_PERMISSION_KEY, None)
            if pre_mode is None:
                continue
            before = await memory_repo._read_versioned_image(tx, mid, lock=True)
            cursor = await _call(conn.cursor)
            try:
                import oracledb

                # oracledb's default bind-type inference for a Python str
                # picks CHAR/VARCHAR2, which mismatches the CLOB
                # ``metadata`` column (ORA-00932) — force it explicitly,
                # same pattern as the other CLOB binds in this file.
                cursor.setinputsizes(new_meta=oracledb.DB_TYPE_CLOB)
                await _call(
                    cursor.execute,
                    """
                    UPDATE memories
                       SET consolidated_into = NULL,
                           consolidated_at = NULL,
                           permission_mode = COALESCE(:pre_mode, permission_mode),
                           metadata = :new_meta,
                           morpheus_run_id = NULL
                     WHERE id = :id
                       AND deleted_at IS NULL
                    """,
                    {
                        "pre_mode": int(pre_mode) if pre_mode is not None else None,
                        "new_meta": json.dumps(metadata_dict),
                        "id": mid,
                    },
                )
                restored = int(getattr(cursor, "rowcount", 0) or 0)
            finally:
                await _call(cursor.close)
            if restored:
                await memory_repo._snapshot_consolidation_update(tx, mid, before)
                n_restored += restored
        # Step 5: audit-log the run-created memories about to be deleted.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, owner_id, namespace, content
                  FROM memories
                 WHERE morpheus_run_id = :rid
                   AND provenance = 'morpheus_local'
                   AND deleted_at IS NULL
                """,
                {"rid": run_id},
            )
            run_created = await _call(cursor.fetchall) or []
        finally:
            await _call(cursor.close)
        designated = await vault_designated_run_ids(tx, run_id)
        for row in run_created:
            mid, _owner_id, _namespace = row[0], row[1], row[2]
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    """
                    INSERT INTO deletion_log (
                        memory_id, content_hash, owner_id, namespace,
                        requested_by, requested_at, executed_at, request_kind, reason, source
                    )
                    SELECT id,
                           :content_digest,
                           owner_id, namespace,
                           :req_by, SYSTIMESTAMP, SYSTIMESTAMP, 'admin_purge', :reason, :source
                      FROM memories
                     WHERE id = :mid
                       AND provenance = 'morpheus_local'
                       AND deleted_at IS NULL
                    """,
                    {
                        "content_digest": CONTENT_NOT_RECORDED,
                        "req_by": str(requested_by),
                        "reason": f"MORPHEUS rollback {run_id}",
                        "source": json.dumps(rollback_source(run_id, mid in designated)),
                        "mid": mid,
                    },
                )
            finally:
                await _call(cursor.close)
        # Step 6: versions cascade with the memory. Branches have their own keys.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM memory_branches WHERE memory_id IN ("
                "SELECT id FROM memories WHERE morpheus_run_id = :rid "
                "AND provenance = 'morpheus_local' AND deleted_at IS NULL)",
                {"rid": run_id},
            )
            await _call(
                cursor.execute,
                "DELETE FROM memories WHERE morpheus_run_id = :rid "
                "AND provenance = 'morpheus_local' "
                "AND deleted_at IS NULL",
                {"rid": run_id},
            )
            n_deleted = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)
        # Step 7: flip the run row.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET status = 'rolled_back', "
                "finished_at = COALESCE(finished_at, SYSTIMESTAMP) "
                "WHERE id = :id",
                {"id": run_id},
            )
            n_run = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)
        _LOG.warning(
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
        """Oracle 26ai impl of MORPHEUS fetch_cluster_candidates — item 11b.

        Returns the run's cluster-window config + the candidate rows
        pre-materialised to ``list[float]`` in a single transaction.
        Oracle 26ai stores embeddings as ``VECTOR(*, FLOAT32)``;
        ``oracledb`` returns the column as an
        ``array.array('f', [...])`` (verified live on a real
        ``gvenzl/oracle-free:23-slim`` instance on a test host — see
        ``OracleMorpheusRepository.begin_run`` docstring), which
        trivially becomes a ``list[float]`` via ``list(...)``.

        ``IS DISTINCT FROM`` is not portable to Oracle — we use
        ``(provenance <> 'morpheus_local' OR provenance IS NULL)``
        which is the canonical Oracle null-safe equality form.

        Db2 inherits this whole method via ``_Db2OraCompatMixin``
        because Db2 in ORA-compat mode uses the same ``IS [NOT] NULL`` /
        equality SQL surface.
        """
        conn = _conn_from_tx(tx)
        eligibility_clause = _eligibility.eligible_for_morpheus("")
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT cluster_min_size, window_started_at, window_ended_at, namespace
                  FROM morpheus_runs WHERE id = :id
                """,
                {"id": run_id},
            )
            run_row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if run_row is None:
                return None
            await _call(
                cursor.execute,
                f"""
                SELECT id, embedding
                  FROM memories
                 WHERE created BETWEEN :window_start AND :window_end
                   AND (provenance <> 'morpheus_local' OR provenance IS NULL)
                   AND morpheus_run_id IS NULL
                   AND embedding IS NOT NULL
                   AND {eligibility_clause}
                   AND (:ns IS NULL OR namespace = :ns)
                 ORDER BY created
                 FETCH FIRST :max_rows ROWS ONLY
                """,
                {
                    "window_start": run_row["window_started_at"],
                    "window_end": run_row["window_ended_at"],
                    "ns": run_row["namespace"],
                    "max_rows": int(max_input_count),
                },
            )
            raw_rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        candidates: list[tuple[str, list[float]]] = []
        for row in raw_rows:
            mid = row.get("id")
            raw_embed = row.get("embedding")
            if mid is None or raw_embed is None:
                continue
            # oracledb returns VECTOR columns as array.array('f', [...])
            # on the wire. ``list(...)`` materialises the typed array
            # into a plain ``list[float]`` for the clustering algorithm.
            # Fall back to an explicit iteration if a future driver
            # version returns a different shape (string JSON, list, etc.).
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
        """Oracle implementation of the MORPHEUS REPLAY count — item 11d.

        Oracle lacks ``IS DISTINCT FROM``. The explicit inequality-plus-
        ``IS NULL`` predicate includes ordinary NULL-provenance memories and
        excludes only rows whose provenance is exactly ``morpheus_local``.
        Db2 inherits this method through its Oracle-compatibility cursor
        layer; the count needs no vector or backend-specific column handling.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT COUNT(*) AS count
                  FROM memories m
                  JOIN morpheus_runs r ON r.id = :run_id
                 WHERE m.created BETWEEN r.window_started_at AND r.window_ended_at
                   AND (m.provenance <> 'morpheus_local' OR m.provenance IS NULL)
                   AND m.morpheus_run_id IS NULL
                   AND {_eligibility.eligible_for_morpheus("m")}
                   AND (r.namespace IS NULL OR m.namespace = r.namespace)
                """,
                {"run_id": run_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)
        return int((row or {}).get("count") or 0)

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """Oracle 26ai impl of MORPHEUS merge_run_config — item 11b.

        Read-modify-write on the ``config`` column (Oracle 26ai
        stores it as ``CLOB`` with a ``CHECK (config IS JSON)``
        constraint). Oracle's ``JSON_MERGEPATCH`` accepts path
        expressions only as literals (ORA-40454 rejects bind
        variables there) — same trap ``OracleMorpheusRepository.rollback_run``
        step-4 worked around with RMW. ``JSON_TRANSFORM`` is also
        PL/SQL-only on this Oracle version.

        RMW lives inside the supplied ``tx`` so the SELECT and
        UPDATE both commit/fail together. The patch is bounded to
        ``{"clusters": [...]}`` per CLUSTER phase so the read+write
        is a single round trip per phase call. Db2 inherits this
        method via ``_Db2OraCompatMixin`` — Db2 in ORA-compat mode
        has no JSON update function so RMW is the only option there
        too.
        """
        if not patch:
            return
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT config FROM morpheus_runs WHERE id = :id",
                {"id": run_id},
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        if row is None:
            return
        raw_config = await _materialize_value(row[0])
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
        cursor = await _call(conn.cursor)
        try:
            import oracledb

            # ``config`` is a CLOB on Oracle 26ai — oracledb's default
            # bind-type inference for a Python str picks CHAR/VARCHAR2,
            # which ORA-00932 mismatches the CLOB column. Force it
            # explicitly, same pattern as the metadata rollback step.
            cursor.setinputsizes(new_config=oracledb.DB_TYPE_CLOB)
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET config = :new_config WHERE id = :id",
                {"new_config": json.dumps(merged), "id": run_id},
            )
        finally:
            await _call(cursor.close)

    async def phase_consolidate(
        self,
        tx: Transaction,
        *,
        run_id: str,
        consolidated_permission_mode: int,
    ) -> MorpheusConsolidationResult | None:
        """Oracle locked metadata read-modify-write CONSOLIDATE path."""
        conn = _conn_from_tx(tx)
        memory_repo = self._memory_repository()
        dialect = memory_repo._version_snapshot_dialect
        lock = _ROW_LOCK[dialect]
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT config, cluster_min_size, namespace FROM morpheus_runs WHERE id = :id{lock}",
                {"id": run_id},
            )
            run_row = await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)
        if run_row is None:
            return None
        try:
            config = _json_value(run_row["config"], {})
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        from mnemos.persistence.morpheus_isolation import partition_consolidation_clusters

        clusters = await partition_consolidation_clusters(tx, clusters, dialect=dialect)
        min_size = int(run_row["cluster_min_size"])
        namespace = run_row["namespace"]
        eligible = _eligibility.eligible_for_morpheus("")
        memories_consolidated = clusters_consolidated = 0
        changed_memories: list[MorpheusConsolidationMemory] = []
        for cluster in clusters:
            ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if len(ids) < min_size:
                continue
            placeholders, params = _in_placeholders(ids, "member")
            params["ns"] = namespace
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"SELECT id, recall_count, created, permission_mode, metadata, "
                    f"content, category, subcategory "
                    f"FROM memories WHERE id IN ({placeholders}) AND {eligible} "
                    f"AND (:ns IS NULL OR namespace = :ns){lock}",
                    params,
                )
                rows = await _fetch_all_dicts(cursor)
            finally:
                await _call(cursor.close)
            if not rows:
                continue
            canonical_id = str(
                sorted(rows, key=lambda r: (-int(r["recall_count"] or 0), r["created"], str(r["id"])))[0]["id"]
            )
            count_params = {**params, "canonical": canonical_id, "run_id": run_id}
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"SELECT metadata FROM memories WHERE id IN ({placeholders}) "
                    "AND deleted_at IS NULL AND archived_at IS NULL "
                    "AND consolidated_into = :canonical AND morpheus_run_id = :run_id "
                    "AND (:ns IS NULL OR namespace = :ns)",
                    count_params,
                )
                prior_rows = await _call(cursor.fetchall) or []
            finally:
                await _call(cursor.close)
            cluster_count = 0
            for prior in prior_rows:
                raw = await _materialize_value(prior[0])
                try:
                    prior_metadata = json.loads(raw or "{}")
                except (json.JSONDecodeError, TypeError):
                    prior_metadata = {}
                cluster_count += int(
                    isinstance(prior_metadata, dict) and "pre_consolidate_permission_mode" in prior_metadata
                )
            if len(rows) + cluster_count < min_size:
                continue
            changed_ids_in_cluster: list[str] = []
            for row in rows:
                member_id = str(row["id"])
                if member_id == canonical_id:
                    continue
                before = await memory_repo._read_versioned_image(tx, member_id, lock=True)
                try:
                    metadata = _json_value(row["metadata"], {})
                except (json.JSONDecodeError, TypeError):
                    metadata = {}
                if not isinstance(metadata, dict):
                    metadata = {}
                # The mode the row has now, whatever an earlier value says.
                metadata["pre_consolidate_permission_mode"] = int(row["permission_mode"] or 0)
                cursor = await _call(conn.cursor)
                try:
                    self._set_morpheus_clob_inputs(cursor, metadata=True)
                    await _call(
                        cursor.execute,
                        """
                        UPDATE memories SET consolidated_into = :canonical,
                            consolidated_at = SYSTIMESTAMP, permission_mode = :permission_mode_value,
                            morpheus_run_id = :run_id, metadata = :metadata
                        WHERE id = :id AND deleted_at IS NULL AND archived_at IS NULL
                          AND consolidated_into IS NULL AND morpheus_run_id IS NULL
                          AND (:ns IS NULL OR namespace = :ns)
                        """,
                        {
                            "canonical": canonical_id,
                            "permission_mode_value": int(consolidated_permission_mode),
                            "run_id": run_id,
                            "metadata": json.dumps(metadata),
                            "id": member_id,
                            "ns": namespace,
                        },
                    )
                    updated = int(getattr(cursor, "rowcount", 0) or 0)
                    cluster_count += updated
                finally:
                    await _call(cursor.close)
                if updated:
                    await memory_repo._snapshot_consolidation_update(tx, member_id, before)
                    changed_ids_in_cluster.append(member_id)
            if cluster_count:
                memories_consolidated += cluster_count
                clusters_consolidated += 1
                # Fetch post-change data for the memories this cluster changed
                # so the runner can write one per-memory audit entry. Bounded
                # by the cluster's own member list (expanded named binds), so
                # one round trip per cluster keeps large runs bounded.
                if changed_ids_in_cluster:
                    changed_placeholders, changed_params = _in_placeholders(changed_ids_in_cluster, "changed")
                    cursor = await _call(conn.cursor)
                    try:
                        await _call(
                            cursor.execute,
                            f"SELECT id, content, category, subcategory, metadata "
                            f"FROM memories WHERE id IN ({changed_placeholders})",
                            changed_params,
                        )
                        changed_rows = await _fetch_all_dicts(cursor)
                    finally:
                        await _call(cursor.close)
                    for r in changed_rows:
                        try:
                            meta = _json_value(r["metadata"], None)
                        except (json.JSONDecodeError, TypeError):
                            meta = None
                        if not isinstance(meta, dict):
                            meta = None
                        changed_memories.append(
                            MorpheusConsolidationMemory(
                                id=str(r["id"]),
                                content=str(r["content"] or ""),
                                category=r["category"],
                                subcategory=r["subcategory"],
                                metadata=meta,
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
        """Oracle/Db2-compat impl of MORPHEUS phase_synthesise_load (item 11c + F01).

        Returns ``(cluster_min_size, clusters)`` so the runner can apply
        the per-(owner_id, namespace) partition while still honoring the
        run's ``cluster_min_size`` (F01 cross-owner privacy isolation,
        b5ca7829). The ``cluster_min_size`` lives on ``morpheus_runs``
        and is read in the same SELECT as ``config`` to avoid an extra
        round-trip. Db2 inherits this implementation.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT cluster_min_size, config FROM morpheus_runs WHERE id = :id",
                {"id": run_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)
        if row is None:
            return None
        cluster_min_size = int(row["cluster_min_size"])
        try:
            config = _json_value(row["config"], {})
        except (json.JSONDecodeError, TypeError):
            config = {}
        clusters = config.get("clusters", []) if isinstance(config, dict) else []
        eligible = _eligibility.eligible_for_morpheus("")
        loaded: list[MorpheusSynthesisCluster] = []
        for cluster in clusters:
            ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if not ids:
                continue
            placeholders, params = _in_placeholders(ids, "member")
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"SELECT id, content, category, owner_id, namespace FROM memories "
                    f"WHERE id IN ({placeholders}) AND {eligible}",
                    params,
                )
                rows = await _fetch_all_dicts(cursor)
            finally:
                await _call(cursor.close)
            members = tuple(
                MorpheusSynthesisMember(
                    str(item["id"]),
                    str(item["content"] or ""),
                    item["category"],
                    item["owner_id"],
                    item["namespace"],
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
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            self._set_morpheus_clob_inputs(cursor, content=True, metadata=True, source_memories=True)
            await _call(
                cursor.execute,
                """
                INSERT INTO memories
                    (id, content, category, subcategory, metadata, quality_rating,
                     verbatim_content, owner_id, namespace, permission_mode,
                     morpheus_run_id, source_memories, provenance)
                VALUES (:id, :content, :category, 'morpheus-synthesis', :metadata,
                        75, :content, :owner_id, :namespace, 600,
                        :run_id, :source_memories, 'morpheus_local')
                """,
                {
                    "id": memory_id,
                    "content": content,
                    "category": category,
                    "metadata": json.dumps(dict(metadata)),
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "run_id": run_id,
                    "source_memories": json.dumps(list(source_memory_ids)),
                },
            )
        finally:
            await _call(cursor.close)

    async def phase_extract_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
        min_chars: int,
        max_input_count: int,
    ) -> MorpheusExtractBatch | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT config, namespace, window_ended_at FROM morpheus_runs WHERE id = :id",
                {"id": run_id},
            )
            run_row = await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)
        if run_row is None:
            return None
        try:
            config = _json_value(run_row["config"], {})
        except (json.JSONDecodeError, TypeError):
            config = {}
        if not isinstance(config, dict):
            config = {}
        eligible = _eligibility.eligible_for_morpheus("m")
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id, m.verbatim_content, m.owner_id, m.namespace
                FROM memories m
                LEFT JOIN morpheus_extract_failures failure ON failure.memory_id = m.id
                WHERE {eligible} AND m.created <= :window_end
                  AND m.triples_extracted_at IS NULL AND m.verbatim_content IS NOT NULL
                  AND LENGTH(m.verbatim_content) >= :min_chars
                  AND (:ns IS NULL OR m.namespace = :ns)
                  AND (failure.status IS NULL OR failure.status <> 'dead_letter')
                ORDER BY m.created, m.id FETCH FIRST :max_rows ROWS ONLY
                """,
                {
                    "window_end": run_row["window_ended_at"],
                    "min_chars": int(min_chars),
                    "ns": run_row["namespace"],
                    "max_rows": int(max_input_count),
                },
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        candidates = tuple(
            MorpheusExtractCandidate(
                str(item["id"]),
                str(item["verbatim_content"] or ""),
                str(item["owner_id"]),
                str(item["namespace"]),
            )
            for item in rows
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM memories WHERE id = :id AND triples_extracted_at IS NULL FOR UPDATE",
                {"id": memory_id},
            )
            if await _call(cursor.fetchone) is None:
                return None
            await _call(
                cursor.execute,
                """
                MERGE INTO morpheus_extract_failures failure
                USING (SELECT :memory_id AS memory_id FROM dual) source
                ON (failure.memory_id = source.memory_id)
                WHEN MATCHED THEN UPDATE SET attempts = failure.attempts + 1,
                    status = CASE WHEN failure.attempts + 1 >= :max_failures
                                  THEN 'dead_letter' ELSE 'retryable' END,
                    last_error = :error, last_failed_at = SYSTIMESTAMP
                WHEN NOT MATCHED THEN INSERT
                    (memory_id, attempts, status, last_error, last_failed_at)
                VALUES (:memory_id, 1,
                    CASE WHEN :max_failures <= 1 THEN 'dead_letter' ELSE 'retryable' END,
                    :error, SYSTIMESTAMP)
                """,
                {
                    "memory_id": memory_id,
                    "max_failures": int(max_failures),
                    "error": str(error)[:2000],
                },
            )
            await _call(
                cursor.execute,
                "SELECT attempts, status FROM morpheus_extract_failures WHERE memory_id = :id",
                {"id": memory_id},
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        return MorpheusExtractFailure(int(row[0]), str(row[1]))

    async def phase_extract_store(
        self,
        tx: Transaction,
        *,
        run_id: str,
        candidate: MorpheusExtractCandidate,
        triples: Sequence[tuple[str, str, str, str, float]],
    ) -> bool:
        conn = _conn_from_tx(tx)
        eligible = _eligibility.eligible_for_morpheus("")
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"UPDATE memories SET triples_extracted_at = SYSTIMESTAMP "
                f"WHERE id = :id AND triples_extracted_at IS NULL AND {eligible} "
                "AND (:ns IS NULL OR namespace = :ns)",
                {"id": candidate.id, "ns": candidate.namespace},
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return False
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_extract_failures WHERE memory_id = :id",
                {"id": candidate.id},
            )
            await _call(
                cursor.execute,
                """
                MERGE INTO morpheus_extract_run_memories target
                USING (SELECT :run_id AS run_id, :memory_id AS memory_id FROM dual) source
                ON (target.run_id = source.run_id AND target.memory_id = source.memory_id)
                WHEN MATCHED THEN UPDATE SET extracted_at = SYSTIMESTAMP
                WHEN NOT MATCHED THEN INSERT (run_id, memory_id, extracted_at)
                VALUES (source.run_id, source.memory_id, SYSTIMESTAMP)
                """,
                {"run_id": run_id, "memory_id": candidate.id},
            )
            for triple_id, subject, predicate, object_, confidence in triples:
                await _call(
                    cursor.execute,
                    """
                    INSERT INTO kg_triples
                        (id, subject, predicate, object, memory_id, confidence,
                         extracted_by_run_id, owner_id, namespace)
                    VALUES (:id, :subject, :predicate, :object, :memory_id,
                            :confidence, :run_id, :owner_id, :namespace)
                    """,
                    {
                        "id": triple_id,
                        "subject": subject,
                        "predicate": predicate,
                        "object": object_,
                        "memory_id": candidate.id,
                        "confidence": float(confidence),
                        "run_id": run_id,
                        "owner_id": candidate.owner_id,
                        "namespace": candidate.namespace,
                    },
                )
        finally:
            await _call(cursor.close)
        await self.increment_extract_counters(
            tx,
            run_id,
            triples_extracted=len(triples),
            memories_processed=1,
        )
        return True

    # ── Queued execution (lease-based) ─────────────────────────────────
    #
    # Oracle implementation of the MORPHEUS lease queue contract.
    # Mirrors the SQLite semantics (see SqliteMorpheusRepository) with
    # Oracle-correct locking and bind conventions.

    supports_queue = True

    #: Bound on claim loop passes (mirrors SQLite's _CLAIM_MAX_PASSES).
    _CLAIM_MAX_PASSES = 64

    #: The single clock frame every lease statement reads: the database
    #: clock normalized to UTC as a naive TIMESTAMP. ``expires_at`` is
    #: stored in this frame (the session time zone is pinned to UTC at
    #: connection checkout), and every expiry computation and liveness
    #: comparison uses this same expression — never a Python-side
    #: ``datetime.now`` bind — so a worker clock that differs from the
    #: database clock can never make the busy probe and the liveness
    #: checks disagree and admit a second execution.
    _LEASE_DB_UTC_NOW = "CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)"

    async def fetch_run(self, tx: Transaction, run_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT "
                "id, started_at, finished_at, status, phase, triggered_by, "
                "window_started_at, window_ended_at, window_hours, cluster_min_size, "
                "memories_scanned, clusters_found, summaries_created, "
                "memories_consolidated, clusters_consolidated, triples_extracted, "
                "memories_processed_for_extraction, error, config, namespace "
                "FROM morpheus_runs WHERE id = :id",
                {"id": run_id},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def list_outstanding_runs(self, tx: Transaction) -> list[OutstandingRun]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id, config, namespace FROM morpheus_runs WHERE status = 'running' AND phase IS NOT NULL",
                {},
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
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
        """Lease the oldest queued run using Oracle-correct locking.

        The claim first takes ``LOCK TABLE morpheus_run_leases IN EXCLUSIVE
        MODE`` on this transaction's connection (held until commit/rollback)
        so the liveness read and the lease insert that follows are one
        serialized unit across processes — without it, two concurrent
        claimants could both observe "no live lease" and each take a
        different queued run, breaking the one-execution-at-a-time invariant
        the SQLite template gets from BEGIN IMMEDIATE. The candidate SELECT
        then takes the write lock with ``FOR UPDATE SKIP LOCKED``; the lock
        is not the win condition, the atomic gate is the conditional phase
        ``UPDATE ... WHERE phase = 'queued'``. Only the winner's flip moves
        the run out of ``queued``.

        Cursor lifecycle: the busy-probe cursor is closed immediately after
        the liveness check (its ``finally`` guarantees this on every exit
        path). A fresh cursor is opened per claim-loop pass so that a unique
        violation on the lease INSERT (which can leave the cursor in a failed
        state) never poisons the next pass. Each pass's cursor is closed in
        its own ``finally``.

        Every instant in this method comes from the database clock: the
        busy probe compares ``expires_at`` against the UTC-normalized
        ``SYSTIMESTAMP`` and the lease row's expiry is computed in SQL, so
        a worker clock that differs from the database clock cannot make
        the probe and the liveness checks disagree.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        conn = _conn_from_tx(tx)
        token = uuid.uuid4().hex

        # Serialize concurrent claimants. The busy probe below is a plain
        # read: without a lock, two workers could both observe an empty
        # lease table and each insert a lease for a different run, breaking
        # the one-execution-at-a-time invariant. The table lock is issued
        # on this same pooled connection (``conn`` is the transaction's own
        # connection; commit/rollback happen at scope exit, not at cursor
        # close), so it is held until this transaction commits or rolls
        # back: a second claimant blocks, then sees the first claimant's
        # live lease and backs off. Claims are rare and the locked section
        # is short, so heartbeats and releases only briefly wait out a claim.
        #
        # Cursor lifecycle for the busy probe: opened, used for the LOCK
        # TABLE and the liveness SELECT, then closed in the ``finally``
        # below. This cursor is NOT reused for the claim loop — it serves
        # only the pre-flight check. The table lock it takes persists for
        # the transaction lifetime regardless of cursor close.
        probe = await _call(conn.cursor)
        try:
            await _call(
                probe.execute,
                "LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE",
            )
            await _call(
                probe.execute,
                f"SELECT 1 FROM morpheus_run_leases WHERE expires_at > {self._LEASE_DB_UTC_NOW} FETCH FIRST 1 ROW ONLY",
                {},
            )
            busy = await _call(probe.fetchone)
            if busy:
                return None
        finally:
            await _call(probe.close)

        # Every pass of the loop either claims a run, parks a non-queue
        # run (a state change that removes it from the next select), drops a
        # lease whose phase flip was rejected, or skips a candidate whose
        # lease INSERT was uniquely violated. Each outcome removes the
        # candidate from the next select — by phase promotion, by a rival's
        # phase change, or by the NOT EXISTS lease predicate — so no pass
        # can re-select a run this pass already rejected, and the counter
        # bounds the total work even if that invariant were ever broken.
        # A fresh cursor is opened per pass: after a failed INSERT
        # (ORA-00001 unique violation) the cursor may be left in a failed
        # state, so the next pass must not reuse it.
        for _ in range(self._CLAIM_MAX_PASSES):
            # Select the oldest queued run. Oracle 26ai supports FOR UPDATE
            # with a top-level row_limiting_clause (row limiting is applied
            # before the selected rows are locked), so this is a plain
            # ``... ORDER BY started_at, id FETCH FIRST 1 ROW ONLY FOR UPDATE
            # SKIP LOCKED`` — no ROWNUM subquery (FOR UPDATE over an inline
            # view that cannot be merged raises ORA-02014).
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    "SELECT id, config FROM morpheus_runs "
                    "WHERE status = 'running' AND phase = :phase "
                    # A run that still owns a lease row is not a candidate.
                    # The busy probe above ruled out live leases, so any row
                    # matched here is stale (an expired lease whose run was
                    # never released). Selecting such a run anyway would make
                    # its INSERT fail with a unique violation and ``continue``
                    # — and SKIP LOCKED does not skip locks held by this
                    # transaction, so every pass would re-select the same head
                    # run, exhaust the pass budget and return None, starving
                    # every claimable run queued behind it. NOT EXISTS drops
                    # those runs from the candidate set at the source, so the
                    # pass below moves to the next run instead of spinning.
                    "AND NOT EXISTS ("
                    "SELECT 1 FROM morpheus_run_leases stale_lease "
                    "WHERE stale_lease.run_id = morpheus_runs.id"
                    ") "
                    "ORDER BY started_at, id "
                    "FETCH FIRST 1 ROW ONLY FOR UPDATE SKIP LOCKED",
                    {"phase": QUEUED_PHASE},
                )
                row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            finally:
                await _call(cursor.close)
            if row is None:
                return None

            run_id = str(row["id"])
            config = parsed_run_config(row["config"])

            if not config.get(DURABLE_QUEUE_KEY):
                # Only queued API jobs are claimable. A run parked in the
                # queued phase without the marker is promoted to ``claimed``
                # (which lifts it out of the queued set for operator
                # inspection) rather than skipped. Parking is a one-way
                # promotion, so a run of such rows is consumed a batch at a
                # time and cannot spin the loop; the pass counter bounds the
                # total work.
                cursor = await _call(conn.cursor)
                try:
                    await _call(
                        cursor.execute,
                        "UPDATE morpheus_runs SET phase = :new_phase WHERE id = :id AND phase = :old_phase",
                        {"new_phase": CLAIMED_PHASE, "id": run_id, "old_phase": QUEUED_PHASE},
                    )
                finally:
                    await _call(cursor.close)
                continue

            # Ticket first: the lease row is the claim. The candidate
            # SELECT above already excludes runs that own a lease row,
            # and the exclusive lock on the lease table rules out a
            # concurrent insert for the life of this transaction, so a
            # unique violation here is defense in depth rather than an
            # expected path. If it ever fires, ``continue`` cannot spin
            # the loop: the leased run is excluded from every later pass
            # by the same NOT EXISTS predicate, so the scan moves to the
            # next candidate. Nothing has been written for this candidate
            # yet at this point, so ``continue`` leaves no partial state.
            # Only the duplicate-key error is swallowed — any other
            # failure (bind/type error, missing table, permissions)
            # propagates instead of masquerading as an empty queue.
            #
            # A unique violation may leave the cursor in a failed state,
            # so it is closed immediately by the ``finally`` below and
            # never reused. The next iteration of the loop opens a fresh
            # cursor for its SELECT.
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    "INSERT INTO morpheus_run_leases "
                    "(run_id, owner, token, expires_at) "
                    "VALUES (:run_id, :owner, :token, "
                    f"{self._LEASE_DB_UTC_NOW} + NUMTODSINTERVAL(:lease, 'SECOND'))",
                    {"run_id": run_id, "owner": owner, "token": token, "lease": float(lease_seconds)},
                )
            except Exception as exc:
                if not _is_unique_violation(exc):
                    raise
                continue
            finally:
                await _call(cursor.close)

            # Flip the phase. Only the winner of this conditional UPDATE
            # reaches the return.
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    "UPDATE morpheus_runs SET phase = :new_phase WHERE id = :id AND phase = :old_phase",
                    {"new_phase": CLAIMED_PHASE, "id": run_id, "old_phase": QUEUED_PHASE},
                )
                claimed = int(getattr(cursor, "rowcount", 0) or 0)
            finally:
                await _call(cursor.close)

            if claimed != 1:
                # Someone moved the run out of queued between select and
                # here. Delete the lease we wrote and try the next
                # candidate.
                cursor = await _call(conn.cursor)
                try:
                    await _call(
                        cursor.execute,
                        "DELETE FROM morpheus_run_leases WHERE run_id = :run_id AND owner = :owner AND token = :token",
                        {"run_id": run_id, "owner": owner, "token": token},
                    )
                finally:
                    await _call(cursor.close)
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
        """Extend the lease. Returns False when the lease is gone.

        The new expiry and the liveness comparison are both computed in
        SQL from the database clock, so an expired lease is never revived
        by a worker whose own clock disagrees with the database's.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_run_leases SET expires_at = "
                f"{self._LEASE_DB_UTC_NOW} + NUMTODSINTERVAL(:lease, 'SECOND') "
                "WHERE run_id = :run_id AND owner = :owner AND token = :token "
                f"AND expires_at > {self._LEASE_DB_UTC_NOW}",
                {
                    "lease": float(lease_seconds),
                    "run_id": run_id,
                    "owner": owner,
                    "token": token,
                },
            )
            changed = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)
        return changed > 0

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Delete the lease row when (owner, token) still holds it.

        Only a lease that is still live on the database clock is released:
        an expired lease is recovery evidence for the operator, not
        something its former owner may delete.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_run_leases "
                "WHERE run_id = :run_id AND owner = :owner AND token = :token "
                f"AND expires_at > {self._LEASE_DB_UTC_NOW}",
                {"run_id": run_id, "owner": owner, "token": token},
            )
            deleted = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)
        return deleted > 0

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Lock the lease row and report whether (owner, token) holds it live.

        Uses FOR UPDATE to lock the row until the caller's transaction ends.
        Liveness is judged against the database clock at the check itself.

        ``SYSTIMESTAMP AT TIME ZONE 'UTC'`` normalises the session-timezone
        database clock to a UTC-offset TSTZ before casting to naive TIMESTAMP,
        so the comparison with the naive-UTC ``expires_at`` column is correct
        even if the pool session callback's ``ALTER SESSION SET TIME_ZONE =
        '+00:00'`` pin ever failed to apply on a given connection.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Read against the database clock (SYSTIMESTAMP normalized to
            # UTC) at the check itself, not a value captured when the
            # transaction began and never a worker-side instant.
            await _call(
                cursor.execute,
                "SELECT owner, token FROM morpheus_run_leases "
                f"WHERE run_id = :run_id AND expires_at > {self._LEASE_DB_UTC_NOW} "
                "FOR UPDATE",
                {"run_id": run_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)
        if row is None:
            return False
        return str(row["owner"]) == str(owner) and str(row["token"]) == str(token)

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        """Whether a live, unexpired lease still owns run_id.

        Locks the rows it inspects so a concurrent claim cannot pass its own
        guard and commit a lease between this read and the rollback that follows.
        Liveness is judged against the same UTC-normalized database clock
        frame as every other lease comparison.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Lock the run row first to prevent a concurrent claim from
            # committing a new lease between this check and the rollback.
            await _call(
                cursor.execute,
                "SELECT 1 FROM morpheus_runs WHERE id = :id FOR UPDATE",
                {"id": run_id},
            )
            await _call(cursor.fetchone)

            # Check for a live lease. ``AT TIME ZONE 'UTC'`` + CAST to
            # TIMESTAMP normalises the session-timezone SYSTIMESTAMP to
            # naive UTC, matching the ``expires_at`` column convention, so
            # the guard stays correct even if the session-zone pin did not
            # apply on this connection.
            await _call(
                cursor.execute,
                "SELECT 1 FROM morpheus_run_leases "
                f"WHERE run_id = :run_id AND expires_at > {self._LEASE_DB_UTC_NOW} "
                "FOR UPDATE",
                {"run_id": run_id},
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        return row is not None


class OracleCompressionQueueRepository(CompressionQueueRepository):
    """Oracle 26ai impl of the v3.1 compression work queue (job 019e7049
    CHILD A). Mirrors the canonical Postgres semantics
    (mnemos/domain/compression/worker_contest.py) so the distillation
    contest behaves identically on Oracle.

    Concurrency: ``dequeue`` and ``sweep_stale`` claim rows with
    ``FOR UPDATE SKIP LOCKED`` (proven in OracleAuditChainRepository).
    Oracle cannot combine ``FOR UPDATE`` with ``FETCH FIRST`` (ORA-02014)
    and applies ``ROWNUM`` before ``ORDER BY``, so the ordered claim
    opens the cursor unbounded and fetches only ``limit`` rows — Oracle
    locks rows incrementally as the SKIP-LOCKED cursor reads them, so
    only the fetched rows are locked.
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            binds = {f"id{i}": mid for i, mid in enumerate(memory_ids)}
            placeholders = ",".join(f":id{i}" for i in range(len(memory_ids)))
            await _call(
                cursor.execute,
                f"SELECT id, owner_id FROM memories WHERE id IN ({placeholders}) AND deleted_at IS NULL",
                binds,
            )
            rows = await _call(cursor.fetchall) or []
            owner_by_id = {r[0]: r[1] for r in rows}
            enqueued: list[str] = []
            for mid in memory_ids:
                if mid not in owner_by_id:
                    continue
                # Dup-pending dedup: skip if this memory already has a
                # 'pending' queue row — avoids flooding the queue with
                # duplicate work for the same memory across multiple
                # enqueue calls (e.g. rapid on_write triggers).
                await _call(
                    cursor.execute,
                    "SELECT 1 FROM memory_compression_queue "
                    "WHERE memory_id = :mid AND status = 'pending' "
                    "FETCH FIRST 1 ROW ONLY",
                    {"mid": mid},
                )
                if await _call(cursor.fetchone):
                    continue
                await _call(
                    cursor.execute,
                    "INSERT INTO memory_compression_queue "
                    "(memory_id, owner_id, reason, priority, scoring_profile) "
                    "VALUES (:memory_id, :owner_id, :reason, :priority, :scoring_profile)",
                    {
                        "memory_id": mid,
                        "owner_id": owner_by_id[mid],
                        "reason": reason,
                        "priority": priority,
                        "scoring_profile": scoring_profile,
                    },
                )
                enqueued.append(mid)
            return enqueued
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where_parts = ["m.deleted_at IS NULL"]
            params: dict[str, Any] = {
                "reason": reason,
                "priority": priority,
                "scoring_profile": scoring_profile,
                "row_limit": int(limit),
            }
            if only_uncompressed:
                where_parts.append("NOT EXISTS (SELECT 1 FROM memory_compressed_variants v WHERE v.memory_id = m.id)")
            if category is not None:
                where_parts.append("m.category = :category")
                params["category"] = category
            where_sql = " AND ".join(where_parts)
            sql = (
                "INSERT INTO memory_compression_queue "
                "(memory_id, owner_id, reason, priority, scoring_profile) "
                "SELECT m.id, m.owner_id, :reason, :priority, :scoring_profile "
                f"FROM memories m WHERE {where_sql} "
                "ORDER BY LENGTH(m.content) DESC "
                "FETCH FIRST :row_limit ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def dequeue_compression(
        self,
        tx: Transaction,
        *,
        limit: int,
    ) -> list[Row]:
        if limit <= 0:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Ordered SKIP-LOCKED claim bounded to `limit`. Oracle rejects
            # FOR UPDATE on an inline view that carries ORDER BY/ROWNUM
            # (ORA-02014), so the claim is two steps per round: pick the
            # ordered candidate ids with FETCH FIRST (no lock), then lock
            # exactly those rows that are still pending and not held by a
            # peer worker. Rows a peer held are skipped, so up to three
            # rounds refill the batch from the next candidates (ids already
            # tried are excluded), keeping the batch near `limit` under
            # contention instead of returning short.
            raw: list[Any] = []
            cols: list[str] = []
            tried: list[Any] = []
            for _round in range(3):
                want = int(limit) - len(raw)
                if want <= 0:
                    break
                exclude = ""
                pick_binds: dict[str, Any] = {"row_cap": want}
                if tried:
                    pick_binds.update({f"t{i}": tid for i, tid in enumerate(tried)})
                    exclude = f"AND id NOT IN ({','.join(f':t{i}' for i in range(len(tried)))}) "
                await _call(
                    cursor.execute,
                    "SELECT id FROM memory_compression_queue "
                    f"WHERE status = 'pending' {exclude}"
                    "ORDER BY priority DESC, enqueued_at "
                    "FETCH FIRST :row_cap ROWS ONLY",
                    pick_binds,
                )
                candidate_ids = [r[0] for r in (await _call(cursor.fetchall) or [])]
                if not candidate_ids:
                    break
                tried.extend(candidate_ids)
                cand_binds = {f"c{i}": cid for i, cid in enumerate(candidate_ids)}
                cand_placeholders = ",".join(f":c{i}" for i in range(len(candidate_ids)))
                await _call(
                    cursor.execute,
                    "SELECT id, memory_id, owner_id, reason, scoring_profile, attempts "
                    "FROM memory_compression_queue "
                    f"WHERE id IN ({cand_placeholders}) AND status = 'pending' "
                    "ORDER BY priority DESC, enqueued_at "
                    "FOR UPDATE SKIP LOCKED",
                    cand_binds,
                )
                locked = await _call(cursor.fetchall) or []
                if locked:
                    cols = [d[0].lower() for d in cursor.description]
                    raw.extend(locked)
            if not raw:
                return []
            claimed = [dict(zip(cols, r)) for r in raw]
            ids = [row["id"] for row in claimed]
            binds = {f"id{i}": qid for i, qid in enumerate(ids)}
            placeholders = ",".join(f":id{i}" for i in range(len(ids)))
            await _call(
                cursor.execute,
                "UPDATE memory_compression_queue "
                "SET status = 'running', started_at = SYSTIMESTAMP, "
                "    attempts = attempts + 1 "
                f"WHERE id IN ({placeholders})",
                binds,
            )
            # Reflect the post-claim attempts count the contest worker
            # captured via PG's RETURNING.
            for row in claimed:
                row["attempts"] = int(row.get("attempts") or 0) + 1
            return claimed
        finally:
            await _call(cursor.close)

    async def mark_compression_done(
        self,
        tx: Transaction,
        *,
        queue_id: str,
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE memory_compression_queue "
                "SET status = 'done', finished_at = SYSTIMESTAMP, error = NULL "
                "WHERE id = :id",
                {"id": queue_id},
            )
        finally:
            await _call(cursor.close)

    async def mark_compression_failed(
        self,
        tx: Transaction,
        *,
        queue_id: str,
        error: str,
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE memory_compression_queue "
                "SET status = 'failed', finished_at = SYSTIMESTAMP, error = :error "
                "WHERE id = :id",
                {"id": queue_id, "error": error},
            )
        finally:
            await _call(cursor.close)

    async def sweep_stale_compression(
        self,
        tx: Transaction,
        *,
        stale_threshold_secs: int,
        max_attempts: int,
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Claim stale 'running' rows under SKIP-LOCKED. Oracle has no
            # UPDATE..FROM/RETURNING, so classify in Python over the
            # locked set + UPDATE per row — identical terminalization
            # rules to the PG _SWEEP_STALE_SQL. Sweep touches few rows
            # per batch, so the per-row UPDATE is acceptable.
            await _call(
                cursor.execute,
                "SELECT id, attempts, error FROM memory_compression_queue "
                "WHERE status = 'running' "
                "  AND (started_at IS NULL "
                "       OR started_at < SYSTIMESTAMP "
                "           - NUMTODSINTERVAL(:secs, 'SECOND')) "
                "FOR UPDATE SKIP LOCKED",
                {"secs": int(stale_threshold_secs)},
            )
            cols = [d[0].lower() for d in cursor.description]
            stale = [dict(zip(cols, r)) for r in (await _call(cursor.fetchall) or [])]
            swept = 0
            for row in stale:
                qid = row["id"]
                attempts = int(row.get("attempts") or 0)
                err = row.get("error")
                terminalize = attempts >= max_attempts and err is not None and not str(err).startswith("infra_retry:")
                if terminalize:
                    await _call(
                        cursor.execute,
                        "UPDATE memory_compression_queue "
                        "SET status = 'failed', finished_at = SYSTIMESTAMP, "
                        "    error = :error WHERE id = :id",
                        {
                            "id": qid,
                            "error": (f"stranded_running: exceeded stale threshold after {attempts} attempts"),
                        },
                    )
                elif attempts >= max_attempts:
                    # infra-stranded: reset + decrement so genuine
                    # retries still observe the attempts budget.
                    await _call(
                        cursor.execute,
                        "UPDATE memory_compression_queue "
                        "SET status = 'pending', started_at = NULL, "
                        "    finished_at = NULL, attempts = GREATEST(attempts - 1, 0), "
                        "    error = 'infra_retry: stale-recovered without "
                        "content-failure breadcrumb' WHERE id = :id",
                        {"id": qid},
                    )
                else:
                    await _call(
                        cursor.execute,
                        "UPDATE memory_compression_queue "
                        "SET status = 'pending', started_at = NULL, "
                        "    finished_at = NULL, error = NULL WHERE id = :id",
                        {"id": qid},
                    )
                swept += 1
            return swept
        finally:
            await _call(cursor.close)

    async def _count_compressed_variants(self, tx: Transaction) -> int:
        """Shared read-only COUNT over ``memory_compressed_variants``.

        Opens its own cursor (the caller's may be in flight) so the
        helper is reusable from ``get_queue_stats`` and
        ``get_compressed_variants_count``. ``-1`` when the table is
        absent (pre-v3.1 schema) — the ABC contract says report
        inability, never a fabricated zero.
        Only ORA-00942 ("table or view does not exist") maps to the
        sentinel; every other error (connection loss, timeout)
        propagates so the caller sees a genuine infrastructure
        failure, not a silently-returned "missing table".
        """
        conn = _conn_from_tx(tx)
        cur = None
        try:
            cur = await _call(conn.cursor)
            await _call(
                cur.execute,
                "SELECT COUNT(*) AS variants FROM memory_compressed_variants",
            )
            raw = await _call(cur.fetchone)
            cols = [d[0].lower() for d in cur.description]
            row = dict(zip(cols, raw)) if raw is not None else {}
        except Exception as exc:
            if "ORA-00942" not in str(exc):
                raise
            return -1
        finally:
            if cur is not None:
                await _call(cur.close)
        return int(row.get("variants") or 0)

    async def get_queue_stats(self, tx: Transaction) -> dict[str, int]:
        """Oracle 26ai stats snapshot for the v3.5 distillation worker.

        Two SELECTs inside the supplied ``tx`` (one for the queue
        status aggregates, one for the variant count). Oracle cannot
        combine ``FOR UPDATE`` with ``FETCH FIRST`` and applies
        ``ROWNUM`` before ``ORDER BY``, but a plain aggregate SELECT
        (no row-locking, no ordering) needs none of those workarounds
        so the dialect shape matches Postgres / SQLite directly.
        Db2 inherits this implementation via the
        ``_Db2AsyncCursor.execute`` rewrite hook (``SYSTIMESTAMP`` →
        ``CURRENT TIMESTAMP``, ``:name`` named binds → ``?`` positional
        binds) — Db2 has no Db2CompressionQueueRepository of its own
        and never needed one because Oracle's aggregate SELECTs are
        dialect-clean enough to round-trip through the rewrite.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT
                    COUNT(*) AS total,
                    COUNT(CASE WHEN status = 'pending' THEN 1 END) AS pending,
                    COUNT(CASE WHEN status = 'running' THEN 1 END) AS running,
                    COUNT(CASE WHEN status = 'done'    THEN 1 END) AS done,
                    COUNT(CASE WHEN status = 'failed'  THEN 1 END) AS failed
                FROM memory_compression_queue
                """,
            )
            raw = await _call(cursor.fetchone)
            cols = [d[0].lower() for d in cursor.description]
            row = dict(zip(cols, raw)) if raw is not None else {}
        finally:
            await _call(cursor.close)

        # The snapshot's ``variants`` field keeps the pre-F-15 contract:
        # a non-negative int consumed by distillation-worker monitoring.
        # A missing ``memory_compressed_variants`` table (pre-v3.1
        # schema) is indistinguishable from an empty one for monitoring
        # purposes, so it reports 0 here. The ``-1`` absence sentinel is
        # reserved for the dedicated ``get_compressed_variants_count``
        # ABC read (F-15), which MUST report inability instead of
        # fabricating a zero.
        variants = max(await self._count_compressed_variants(tx), 0)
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

        Single SELECT; no write path. Oracle's aggregate SELECT is
        dialect-clean for the ``_Db2AsyncCursor.execute`` rewrite hook,
        so Db2 inherits this implementation unchanged (same as
        ``get_queue_stats``). Returns ``-1`` when the
        ``memory_compressed_variants`` table is absent (pre-v3.1
        schema) instead of fabricating a zero — the route maps that
        to ``null`` with a reason per the ABC contract.
        """
        return await self._count_compressed_variants(tx)


class OracleConsultationAuditRepository(ConsultationAuditRepository):
    """Oracle consultations-audit repo — safe-default returns.

    The Postgres implementation delegates to the ``mcp_repo`` /
    ``openai_compat_repo`` modules which read from the model registry
    (model_registry / model_recommendations / provider_routing tables).
    Those tables have not yet been ported to Oracle, so every call here
    returns the empty / None value that signals "no Oracle-side audit
    data" to the GRAEAE engine. The engine falls back to its built-in
    provider defaults (see lifecycle docstring), which is the same
    posture as a fresh Postgres install before model_registry seeding.
    """

    async def _registry_rows(self, tx: Transaction) -> list[dict[str, Any]]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider, model_id, display_name, family, input_cost_per_mtok, "
                "output_cost_per_mtok, capabilities, arena_score, arena_rank, "
                "graeae_weight, context_window "
                "FROM model_registry "
                "WHERE available = 1 AND NVL(deprecated, 0) = 0",
            )
            raw_rows = await _fetch_all_dicts(cursor)
        except Exception:
            return []
        finally:
            await _call(cursor.close)

        # model_registry has an authoritative `provider` column (part of the
        # (provider, model_id) unique key). Prefer it. The model_id-prefix /
        # family derivation below is only a fallback for legacy rows whose
        # provider column is NULL/blank — without it, seeded rows like
        # provider="deepseek-direct", model_id="deepseek-v4-flash" would be
        # mis-surfaced as "deepseek-v4" (derived from family).
        normalized: list[dict[str, Any]] = []
        for row in raw_rows:
            mid = str(row.get("model_id") or "")
            family = str(row.get("family") or "")
            real_provider = str(row.get("provider") or "").strip()
            if "/" in mid:
                derived_provider, model_local = mid.split("/", 1)
            elif "/" in family:
                derived_provider = family.split("/", 1)[0]
                model_local = mid
            else:
                # Heuristic: try gemini/openai/anthropic family prefixes
                low = mid.lower()
                if low.startswith("gemini-"):
                    derived_provider = "gemini"
                elif low.startswith("gpt-") or low.startswith("o3") or low.startswith("o4"):
                    derived_provider = "openai"
                elif low.startswith("claude-"):
                    derived_provider = "anthropic"
                elif low.startswith("grok-"):
                    derived_provider = "xai"
                elif low.startswith("llama-") or low.startswith("kimi-"):
                    derived_provider = "groq"
                else:
                    derived_provider = family or "unknown"
                model_local = mid
            row["provider"] = real_provider or derived_provider
            row["model_id"] = model_local if model_local else mid
            normalized.append(row)
        return normalized

    async def fetch_recommended_model(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        from mnemos.core.recommendation import choose_recommended_model

        rows = await self._registry_rows(tx)
        if not rows:
            return None, []
        return choose_recommended_model(rows, task_type, cost_budget, quality_floor)

    async def fetch_model_recommendation(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float = 10.0,
        quality_floor: float = 0.85,
    ) -> dict[str, Any] | None:
        model, _ = await self.fetch_recommended_model(tx, task_type, cost_budget, quality_floor)
        return model

    async def lookup_provider_for_model(self, tx: Transaction, model: str) -> str | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider FROM model_registry WHERE model_id = :m AND ROWNUM = 1",
                {"m": model},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return row.get("provider") if row else None
        except Exception:
            return None
        finally:
            await _call(cursor.close)

    async def fetch_available_models(self, tx: Transaction) -> list[Row]:
        return await self._registry_rows(tx)

    async def fetch_model_provider(self, tx: Transaction, model_id: str) -> str | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider FROM model_registry WHERE model_id = :m "
                "AND available = 1 AND deprecated = 0 AND ROWNUM = 1",
                {"m": model_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return row.get("provider") if row else None
        finally:
            await _call(cursor.close)

    # ── model-registry WRITES (Oracle MERGE; daily provider sync) ──────────────
    async def upsert_model(self, tx: Transaction, model: dict[str, Any]) -> bool:
        """Insert-or-update one model_registry row. Returns True if inserted."""
        import json as _json

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM model_registry WHERE provider = :p AND model_id = :m",
                {"p": model["provider"], "m": model["model_id"]},
            )
            existing = await _call(cursor.fetchone)
            binds = {
                "p": model["provider"],
                "m": model["model_id"],
                "dn": (model.get("display_name") or model["model_id"])[:400],
                "fam": (model.get("family") or "")[:200] or None,
                "cw": model.get("context_window"),
                "mot": model.get("max_output_tokens"),
                "caps": _json.dumps(model.get("capabilities", [])),
                "ic": model.get("input_cost_per_mtok", 0) or 0,
                "oc": model.get("output_cost_per_mtok", 0) or 0,
                "cr": model.get("cache_read_per_mtok", 0) or 0,
                "cwr": model.get("cache_write_per_mtok", 0) or 0,
                "rawp": _json.dumps(model.get("raw", {})),
            }
            if existing is None:
                await _call(
                    cursor.execute,
                    "INSERT INTO model_registry (id, provider, model_id, display_name, "
                    "family, context_window, max_output_tokens, capabilities, "
                    "input_cost_per_mtok, output_cost_per_mtok, cache_read_per_mtok, "
                    "cache_write_per_mtok, available, deprecated, first_seen, last_seen, "
                    "last_synced, raw_payload) VALUES (:id, :p, :m, :dn, :fam, :cw, :mot, "
                    ":caps, :ic, :oc, :cr, :cwr, 1, 0, SYSTIMESTAMP, SYSTIMESTAMP, "
                    "SYSTIMESTAMP, :rawp)",
                    {**binds, "id": f"{model['provider']}:{model['model_id']}"[:100]},
                )
                return True
            await _call(
                cursor.execute,
                "UPDATE model_registry SET display_name = :dn, family = :fam, "
                "context_window = NVL(:cw, context_window), "
                "max_output_tokens = NVL(:mot, max_output_tokens), "
                "capabilities = :caps, input_cost_per_mtok = :ic, "
                "output_cost_per_mtok = :oc, cache_read_per_mtok = :cr, "
                "cache_write_per_mtok = :cwr, available = 1, deprecated = 0, "
                "last_seen = SYSTIMESTAMP, last_synced = SYSTIMESTAMP, raw_payload = :rawp "
                "WHERE provider = :p AND model_id = :m",
                binds,
            )
            return False
        finally:
            await _call(cursor.close)

    async def mark_models_unavailable(self, tx: Transaction, provider: str, seen_model_ids: Sequence[str]) -> int:
        """Mark this provider's models NOT seen in the latest sync as unavailable."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            binds: dict[str, Any] = {"p": provider}
            if seen_model_ids:
                placeholders = ", ".join(f":s{i}" for i in range(len(seen_model_ids)))
                for i, mid in enumerate(seen_model_ids):
                    binds[f"s{i}"] = mid
                sql = (
                    "UPDATE model_registry SET available = 0, deprecated = 1, "
                    "last_synced = SYSTIMESTAMP WHERE provider = :p AND available = 1 "
                    f"AND model_id NOT IN ({placeholders})"
                )
            else:
                sql = (
                    "UPDATE model_registry SET available = 0, deprecated = 1, "
                    "last_synced = SYSTIMESTAMP WHERE provider = :p AND available = 1"
                )
            await _call(cursor.execute, sql, binds)
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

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
        _ = duration_ms  # Oracle model_registry_sync_log has no duration column
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "INSERT INTO model_registry_sync_log (id, provider, synced_at, "
                "models_found, models_added, models_updated, models_deprecated, error) "
                "VALUES (:id, :p, SYSTIMESTAMP, :f, :a, :u, :d, :e)",
                {
                    "id": uuid.uuid4().bytes,
                    "p": provider,
                    "f": models_found,
                    "a": added,
                    "u": updated,
                    "d": deprecated,
                    "e": (error or None) and str(error)[:4000],
                },
            )
        finally:
            await _call(cursor.close)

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
        """Apply arena score by exact model_id, else by family. Returns rows updated."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            score_binds = {"sc": arena_score, "rk": arena_rank, "w": graeae_weight}
            await _call(
                cursor.execute,
                "UPDATE model_registry SET arena_score = :sc, arena_rank = :rk, "
                "graeae_weight = :w WHERE provider = :p AND model_id = :m",
                {**score_binds, "p": provider, "m": model_id},
            )
            n = int(getattr(cursor, "rowcount", 0) or 0)
            if n == 0:
                await _call(
                    cursor.execute,
                    "UPDATE model_registry SET arena_score = :sc, arena_rank = :rk, "
                    "graeae_weight = :w WHERE provider = :p AND family = :fam",
                    {**score_binds, "p": provider, "fam": family},
                )
                n = int(getattr(cursor, "rowcount", 0) or 0)
            return n
        finally:
            await _call(cursor.close)

    # ── KNEMON Step 2: pricing ingest from llm_provider_registry.json ──────────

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Read current prices to detect change
            await _call(
                cursor.execute,
                "SELECT price_in, price_out, price_cached FROM model_registry WHERE provider = :p AND model_id = :m",
                {"p": provider, "m": model_id},
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return 0, None

            old = {
                "price_in": float(row[0] or 0),
                "price_out": float(row[1] or 0),
                "price_cached": float(row[2] or 0),
            }
            # Only update if pricing actually changed
            if (
                abs(old["price_in"] - price_in) < 0.000001
                and abs(old["price_out"] - price_out) < 0.000001
                and abs(old["price_cached"] - price_cached) < 0.000001
            ):
                return 0, None

            await _call(
                cursor.execute,
                "UPDATE model_registry SET price_in = :pi, price_out = :po, "
                "price_cached = :pc, price_updated_at = SYSTIMESTAMP "
                "WHERE provider = :p AND model_id = :m",
                {
                    "pi": price_in,
                    "po": price_out,
                    "pc": price_cached,
                    "p": provider,
                    "m": model_id,
                },
            )
            n = int(getattr(cursor, "rowcount", 0) or 0)
            return n, old
        finally:
            await _call(cursor.close)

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
        """Write a price_history row."""
        import json as _json

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            prices_json = _json.dumps(prices or {})
            await _call(
                cursor.execute,
                "INSERT INTO price_history (id, provider, model_id, price_in, "
                "price_out, price_cached, prices, recorded_at) "
                "VALUES (:id, :p, :m, :pi, :po, :pc, :pj, SYSTIMESTAMP)",
                {
                    "id": uuid.uuid4().bytes,
                    "p": provider,
                    "m": model_id,
                    "pi": price_in,
                    "po": price_out,
                    "pc": price_cached,
                    "pj": prices_json,
                },
            )
        finally:
            await _call(cursor.close)


class OracleOAuthRepository(MCPOAuthRepositoryMixin, OAuthRepository):
    _mcp_insert_key_suffix = ""

    @staticmethod
    def _mcp_bind(sql: str, params: tuple) -> tuple[str, dict[str, Any]]:
        parts = sql.split("?")
        bound = "".join(part + (f":p{i}" if i < len(parts) - 1 else "") for i, part in enumerate(parts))
        return bound, {f"p{i}": value for i, value in enumerate(params)}

    def _mcp_timestamp(self, value: Any) -> datetime:
        # MCP columns are UTC TIMESTAMP without a session-timezone dependency.
        return oauth_utc(value).replace(tzinfo=None)

    async def _mcp_fetch(self, tx: Transaction, sql: str, params: tuple = ()) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            sql, bindings = self._mcp_bind(sql, params)
            await _call(cursor.execute, sql, bindings)
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def _mcp_execute(self, tx: Transaction, sql: str, params: tuple = ()) -> int:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            sql, bindings = self._mcp_bind(sql, params)
            await _call(cursor.execute, sql, bindings)
            return int(cursor.rowcount or 0)
        finally:
            await _call(cursor.close)

    async def mcp_save_signing_key(self, tx: Transaction, *, key_id: str, signing_key: str) -> None:
        try:
            await super().mcp_save_signing_key(tx, key_id=key_id, signing_key=signing_key)
        except Exception as exc:
            # INSERT enforces the unique key even when two empty-store first
            # boots race. Oracle/Db2 roll back this statement, not the transaction.
            if not _is_unique_violation(exc):
                raise

    async def list_enabled_providers(self, tx: Transaction) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT name, display_name, kind, enabled FROM oauth_providers WHERE enabled = 1 ORDER BY display_name",
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def get_provider(self, tx: Transaction, name: str) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT name, kind, issuer_url, client_id, client_secret, scope, "
                "authorize_url, token_url, userinfo_url, enabled "
                "FROM oauth_providers WHERE name = :name",
                {"name": name},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def provision_or_link_user(
        self,
        tx: Transaction,
        *,
        provider: str,
        external_id: str,
        claims: dict[str, Any],
    ) -> tuple[str, str]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            raw_claims = json.dumps(claims)

            async def _touch_existing() -> tuple[str, str] | None:
                """Load the (provider, external_id) identity if present, refresh
                its last_login_at/raw_claims, and return (user_id, id)."""
                await _call(
                    cursor.execute,
                    "SELECT id, user_id FROM oauth_identities "
                    "WHERE provider = :provider AND external_id = :external_id",
                    {"provider": provider, "external_id": external_id},
                )
                row = await _row_to_dict(cursor, await _call(cursor.fetchone))
                if not row:
                    return None
                await _call(
                    cursor.execute,
                    "UPDATE oauth_identities SET last_login_at = SYSTIMESTAMP, raw_claims = :raw_claims WHERE id = :id",
                    {"raw_claims": raw_claims, "id": row["id"]},
                )
                return str(row["user_id"]), str(row["id"])

            existing = await _touch_existing()
            if existing:
                return existing

            email = claims.get("email")
            display_name = claims.get("name") or claims.get("preferred_username")
            email_verified_claim = claims.get("email_verified")
            if isinstance(email_verified_claim, bool):
                email_verified = email_verified_claim
            elif isinstance(email_verified_claim, str):
                email_verified = email_verified_claim.strip().lower() == "true"
            else:
                email_verified = False

            user_id: str | None = None
            if email and email_verified:
                await _call(cursor.execute, "SELECT id FROM users WHERE email = :email", {"email": email})
                link_target = await _row_to_dict(cursor, await _call(cursor.fetchone))
                if link_target:
                    user_id = str(link_target["id"])
            if user_id is None:
                user_id = _mint_user_id(provider, external_id)
                try:
                    await _call(
                        cursor.execute,
                        "INSERT INTO users (id, display_name, email, role) VALUES (:id, :display_name, :email, 'user')",
                        {"id": user_id, "display_name": display_name, "email": email},
                    )
                except Exception as exc:  # noqa: BLE001 — re-raised unless it's the dup race
                    if not _is_unique_violation(exc):
                        raise
                    await _call(
                        cursor.execute,
                        "SELECT id, user_id FROM oauth_identities "
                        "WHERE provider = :provider AND external_id = :external_id",
                        {"provider": provider, "external_id": external_id},
                    )
                    existing = await _row_to_dict(cursor, await _call(cursor.fetchone))
                    if existing:
                        return str(existing["user_id"]), str(existing["id"])
                    raise ValueError("OAuth user id collision during provisioning") from exc
            identity_id = uuid.uuid4().hex
            insert_sql = (
                "INSERT INTO oauth_identities "
                "(id, user_id, provider, external_id, email, display_name, raw_claims, last_login_at) "
                "VALUES (:id, :user_id, :provider, :external_id, :email, :display_name, :raw_claims, SYSTIMESTAMP)"
            )
            insert_binds = {
                "id": identity_id,
                "user_id": user_id,
                "provider": provider,
                "external_id": external_id,
                "email": email,
                "display_name": display_name,
                "raw_claims": raw_claims,
            }
            try:
                await _call(cursor.execute, insert_sql, insert_binds)
            except Exception as exc:  # noqa: BLE001 — re-raised unless it's the first-login race
                if not _is_unique_violation(exc):
                    raise
                # A concurrent first login inserted this (provider, external_id)
                # between our initial check and INSERT (uq_oauth_identity_provider_external).
                # Adopt the winning identity instead of surfacing ORA-00001/23505.
                existing = await _touch_existing()
                if existing is None:
                    raise
                return existing
            return user_id, identity_id
        finally:
            await _call(cursor.close)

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
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "INSERT INTO oauth_sessions "
                "(session_id, user_id, identity_id, expires_at, user_agent, ip_address) "
                "VALUES (:session_id, :user_id, :identity_id, :expires_at, :user_agent, :ip_address)",
                {
                    "session_id": session_id,
                    "user_id": user_id,
                    "identity_id": identity_id,
                    "expires_at": expires_at,
                    "user_agent": user_agent,
                    "ip_address": ip_address,
                },
            )
            return session_id
        finally:
            await _call(cursor.close)

    async def revoke_session(self, tx: Transaction, session_id: str) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE oauth_sessions SET revoked = 1, revoked_at = SYSTIMESTAMP "
                "WHERE session_id = :session_id AND revoked = 0",
                {"session_id": session_id},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def revoke_all_sessions(self, tx: Transaction, user_id: str) -> int:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE oauth_sessions SET revoked = 1, revoked_at = SYSTIMESTAMP "
                "WHERE user_id = :user_id AND revoked = 0",
                {"user_id": user_id},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def get_identity_for_session(self, tx: Transaction, session_id: str) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT i.id, i.user_id, i.provider, i.external_id, i.email, i.display_name, "
                "i.last_login_at, i.created FROM oauth_sessions s "
                "JOIN oauth_identities i ON i.id = s.identity_id "
                "WHERE s.session_id = :session_id AND s.revoked = 0",
                {"session_id": session_id},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def lookup_api_key(self, tx: Transaction, key_hash: str) -> Row | None:
        # Oracle's api_keys schema differs from the Postgres canonical:
        # it stores last_used_at + revoked_at rather than last_used/revoked,
        # and tracks ownership via owner_id+namespace rather than user_id.
        # Translate to the backend-neutral Row shape the auth caller expects.
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT ak.id, ak.owner_id AS user_id, "
                "       CASE WHEN ak.revoked_at IS NULL THEN 0 ELSE 1 END AS revoked, "
                "       u.role, u.namespace "
                "FROM api_keys ak JOIN users u ON u.id = ak.owner_id "
                "WHERE ak.key_hash = :key_hash",
                {"key_hash": key_hash},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if not row:
                return None
            await _call(
                cursor.execute,
                "SELECT group_id FROM user_groups WHERE user_id = :user_id",
                {"user_id": row["user_id"]},
            )
            group_rows = await _fetch_all_dicts(cursor)
            row["group_ids"] = [gr["group_id"] for gr in group_rows]
            return row
        finally:
            await _call(cursor.close)

    async def touch_api_key(self, tx: Transaction, key_id: Any) -> None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE api_keys SET last_used_at = SYSTIMESTAMP WHERE id = :id",
                {"id": key_id},
            )
        finally:
            await _call(cursor.close)

    # ── admin API-key management (backend-neutral contract) ──────────────
    #
    # Oracle's api_keys predates the Postgres multiuser shape: the label
    # lives in NOT NULL ``name``, ownership in ``owner_id`` (not
    # ``user_id``), creation time in ``created`` (not ``created_at``),
    # last use in ``last_used_at``, and revocation is the presence of
    # ``revoked_at`` rather than a boolean flag. ``provider`` is NOT NULL
    # and carries no meaning for a MNEMOS-issued key, so it is stamped
    # with a constant. ``key_prefix`` arrives via
    # migrations_oracle/0065_api_keys_key_prefix.sql. Db2 inherits the
    # SQL shape but re-implements with positional binds.
    #
    # Known width constraint, deliberately not papered over: ``name`` is
    # VARCHAR2(100) here (VARCHAR(255) on MySQL, TEXT on Postgres) while
    # ApiKeyCreateRequest.label is unbounded, so a label longer than the
    # column raises rather than being silently truncated. Truncating a
    # caller's label without saying so is the worse failure; bounding the
    # request model is the real fix and belongs with the users/label
    # follow-up tracked in the audit, not here.

    async def user_exists(self, tx: Transaction, user_id: str) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT 1 AS present FROM users WHERE id = :user_id",
                {"user_id": user_id},
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)

    async def count_active_api_keys(self, tx: Transaction, user_id: str) -> int:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT COUNT(*) AS active FROM api_keys WHERE owner_id = :user_id AND revoked_at IS NULL",
                {"user_id": user_id},
            )
            row = await _call(cursor.fetchone)
            return int(row[0]) if row else 0
        finally:
            await _call(cursor.close)

    async def create_api_key(
        self,
        tx: Transaction,
        *,
        user_id: str,
        key_hash: str,
        key_prefix: str,
        label: str | None,
    ) -> Row:
        key_id = uuid.uuid4().hex
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "INSERT INTO api_keys (id, name, provider, key_hash, key_prefix, owner_id) "
                "VALUES (:id, :name, 'mnemos', :key_hash, :key_prefix, :owner_id)",
                {
                    "id": key_id,
                    "name": label or "api-key",
                    "key_hash": key_hash,
                    "key_prefix": key_prefix,
                    "owner_id": user_id,
                },
            )
            await _call(
                cursor.execute,
                self._API_KEY_SELECT + " WHERE id = :id",
                {"id": key_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return self._api_key_row(row)
        finally:
            await _call(cursor.close)

    async def list_api_keys(self, tx: Transaction, user_id: str) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                self._API_KEY_SELECT + " WHERE owner_id = :user_id ORDER BY created",
                {"user_id": user_id},
            )
            rows = await _fetch_all_dicts(cursor)
            return [self._api_key_row(row) for row in rows]
        finally:
            await _call(cursor.close)

    async def revoke_api_key(self, tx: Transaction, key_id: Any) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE api_keys SET revoked_at = SYSTIMESTAMP WHERE id = :id AND revoked_at IS NULL",
                {"id": str(key_id)},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    _API_KEY_SELECT = (
        "SELECT id, owner_id AS user_id, key_prefix, name AS label, "
        "created AS created_at, last_used_at AS last_used, "
        "CASE WHEN revoked_at IS NULL THEN 0 ELSE 1 END AS revoked "
        "FROM api_keys"
    )

    @staticmethod
    def _api_key_row(row: Row) -> Row:
        return build_api_key_row(
            key_id=row["id"],
            user_id=row["user_id"],
            key_prefix=row["key_prefix"],
            label=row["label"],
            created_at=row["created_at"],
            last_used=row["last_used"],
            revoked=row["revoked"],
        )

    async def resolve_active_session(self, tx: Transaction, session_id: str, *, now: Any) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT user_id, identity_id, revoked, expires_at FROM oauth_sessions WHERE session_id = :session_id",
                {"session_id": session_id},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if not row:
                return None
            if row["revoked"]:
                return None
            # Oracle returns TIMESTAMP objects; compare via Python so the
            # caller can pass datetime.now(tz=UTC) the same way for every
            # backend.
            expires_at = row["expires_at"]
            if expires_at is not None and now is not None and expires_at <= now:
                return None
            await _call(
                cursor.execute,
                "UPDATE oauth_sessions SET last_used_at = SYSTIMESTAMP WHERE session_id = :session_id",
                {"session_id": session_id},
            )
            return row
        finally:
            await _call(cursor.close)

    async def gc_expired_sessions(
        self,
        tx: Transaction,
        *,
        now: Any,
        expired_grace: timedelta,
        revoked_grace: timedelta,
    ) -> int:
        """Delete oauth_sessions past their grace windows (item 13).

        Matches the original Postgres path: expires_at < now - expired_grace
        OR (revoked AND revoked_at < now - revoked_grace) OR (revoked AND
        revoked_at IS NULL AND expires_at < now - revoked_grace). Oracle
        stores ``revoked`` as NUMBER(1) (0/1) and ``expires_at`` /
        ``revoked_at`` as TIMESTAMP WITH TIME ZONE; bound parameters
        substitute SYSTIMESTAMP, NUMTODSINTERVAL-style math, and the
        caller-supplied ``now`` so the same code path works on Oracle
        26ai and Db2 12.1.5 (Db2 OAuth inherits from this method).
        """
        _ = now  # Oracle uses SYSTIMESTAMP directly; accepted for ABC parity
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM oauth_sessions "
                "WHERE expires_at < SYSTIMESTAMP - NUMTODSINTERVAL(:expired_seconds, 'SECOND') "
                "   OR (revoked = 1 AND revoked_at IS NOT NULL "
                "       AND revoked_at < SYSTIMESTAMP - NUMTODSINTERVAL(:revoked_seconds, 'SECOND')) "
                "   OR (revoked = 1 AND revoked_at IS NULL "
                "       AND expires_at < SYSTIMESTAMP - NUMTODSINTERVAL(:revoked_seconds, 'SECOND'))",
                {
                    "expired_seconds": int(expired_grace.total_seconds()),
                    "revoked_seconds": int(revoked_grace.total_seconds()),
                },
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)


class OracleAclRepository(AclRepository):
    """Oracle per-principal memory ACL grants.

    Upsert via MERGE on the ``(memory_id, principal)`` natural key so a
    repeated grant updates ``perm``/``granted_by`` rather than violating
    the unique constraint.
    """

    async def grant_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
        perm: int,
        granted_by: str,
    ) -> Row:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            binds = {
                "memory_id": memory_id,
                "principal": principal,
                "perm": perm,
                "granted_by": granted_by,
            }
            merge_sql = (
                "MERGE INTO memory_acl t "
                "USING (SELECT :memory_id AS memory_id, :principal AS principal FROM dual) s "
                "ON (t.memory_id = s.memory_id AND t.principal = s.principal) "
                "WHEN MATCHED THEN UPDATE SET t.perm = :perm, t.granted_by = :granted_by "
                "WHEN NOT MATCHED THEN INSERT (memory_id, principal, perm, granted_by) "
                "VALUES (:memory_id, :principal, :perm, :granted_by)"
            )
            # MERGE is not atomic against a concurrent first INSERT of the
            # same (memory_id, principal): both sessions can take the
            # NOT MATCHED branch and one hits ORA-00001. The ABC contract
            # (mirroring Postgres ON CONFLICT) is that a repeat grant must
            # never duplicate-key — so on a unique violation we retry once,
            # where the row now exists and the MATCHED/UPDATE branch wins.
            try:
                await _call(cursor.execute, merge_sql, binds)
            except Exception as exc:  # noqa: BLE001 — re-raised unless it's the dup race
                if not _is_unique_violation(exc):
                    raise
                await _call(cursor.execute, merge_sql, binds)
            await _call(
                cursor.execute,
                "SELECT memory_id, principal, perm, granted_by, created AS created_at "
                "FROM memory_acl WHERE memory_id = :memory_id AND principal = :principal",
                {"memory_id": memory_id, "principal": principal},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def revoke_acl(self, tx: Transaction, *, memory_id: str, principal: str) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM memory_acl WHERE memory_id = :memory_id AND principal = :principal",
                {"memory_id": memory_id, "principal": principal},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def list_acl(self, tx: Transaction, memory_id: str) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id, principal, perm, granted_by, created AS created_at "
                "FROM memory_acl WHERE memory_id = :memory_id ORDER BY principal",
                {"memory_id": memory_id},
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def is_group_admin(
        self,
        tx: Transaction,
        *,
        user_id: str,
        group_id: str,
    ) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT 1 FROM user_groups WHERE user_id = :user_id AND group_id = :group_id AND is_admin = 1",
                {"user_id": user_id, "group_id": group_id},
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)


class OracleSessionsRepository(SessionsRepository):
    async def create_session(
        self,
        tx: Transaction,
        *,
        user_id: str,
        namespace: str,
        model: str,
        initial_context: str | None,
    ) -> Row:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            session_id = uuid.uuid4().hex
            await _call(
                cursor.execute,
                "INSERT INTO sessions (id, user_id, namespace, model, last_activity) "
                "VALUES (:id, :user_id, :namespace, :model, SYSTIMESTAMP)",
                {"id": session_id, "user_id": user_id, "namespace": namespace, "model": model},
            )
            if initial_context:
                await _call(
                    cursor.execute,
                    "INSERT INTO session_messages (session_id, role, content, message_id) "
                    "VALUES (:session_id, 'system', :content, :message_id)",
                    {"session_id": session_id, "content": initial_context, "message_id": uuid.uuid4().hex},
                )
            await _call(
                cursor.execute,
                "SELECT id, TO_CHAR(created_at) AS created_at, model FROM sessions "
                "WHERE id = :id AND user_id = :user_id AND namespace = :namespace AND deleted_at IS NULL",
                {"id": session_id, "user_id": user_id, "namespace": namespace},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def get_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT * FROM sessions WHERE id = :id AND user_id = :user_id "
                "AND namespace = :namespace AND deleted_at IS NULL",
                {"id": session_id, "user_id": user_id, "namespace": namespace},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def _session_rows(self, tx: Transaction, sql: str, params: dict) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def list_injected_memory_ids(self, tx: Transaction, session_id: str, limit: int = 10) -> list[str]:
        rows = await self._session_rows(
            tx,
            "SELECT memory_id FROM session_memory_injections WHERE session_id=:sid AND deleted_at IS NULL "
            "AND EXISTS (SELECT 1 FROM sessions WHERE id=:sid AND deleted_at IS NULL) "
            "GROUP BY memory_id ORDER BY MAX(injected_at) DESC, memory_id "
            "FETCH FIRST :row_limit ROWS ONLY",
            {"sid": session_id, "row_limit": max(0, limit)},
        )
        return [row["memory_id"] for row in rows]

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
        # session_messages.id is a NUMBER identity column on Oracle; the
        # message_id (canonical TEXT handle, mirrored from Postgres) is generated
        # client-side and returned so the method stays Db2-translatable (no
        # Oracle RETURNING ... INTO, which the Db2 adapter cannot rewrite).
        message_id = uuid.uuid4().hex
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "INSERT INTO session_messages "
                "(session_id, role, content, model, tokens_used, memories_injected, message_id) "
                "VALUES (:session_id, :role, :content, :model, :tokens_used, :memories_injected, :message_id)",
                {
                    "session_id": session_id,
                    "role": role,
                    "content": content,
                    "model": model,
                    "tokens_used": tokens_used,
                    "memories_injected": memories_injected,
                    "message_id": message_id,
                },
            )
            return message_id
        finally:
            await _call(cursor.close)

    async def fetch_provider_history(self, tx: Transaction, session_id: str) -> list[Row]:
        return await self._session_rows(
            tx,
            "WITH ranked AS (SELECT id, role, content, created_at, "
            "ROW_NUMBER() OVER (PARTITION BY role ORDER BY created_at, id) AS first_rank, "
            "ROW_NUMBER() OVER (PARTITION BY CASE WHEN role='system' THEN 0 ELSE 1 END "
            "ORDER BY created_at DESC, id DESC) AS recent_rank FROM session_messages "
            "WHERE session_id=:sid AND deleted_at IS NULL "
            "AND EXISTS (SELECT 1 FROM sessions WHERE id=:sid AND deleted_at IS NULL)) "
            "SELECT role, content FROM ranked WHERE "
            "(role='system' AND (first_rank=1 OR recent_rank<=4)) OR "
            "(role<>'system' AND recent_rank<=10) "
            "ORDER BY CASE WHEN role='system' THEN 0 ELSE 1 END, created_at, id",
            {"sid": session_id},
        )

    @staticmethod
    def _session_scope_fence(user_id: str | None, namespace: str | None) -> tuple[str, dict]:
        """Build the live-session fence and its bind params.

        Always fences on ``id`` + ``deleted_at IS NULL``; adds the owner and
        namespace predicates only when supplied, so an unscoped caller keeps
        the session-id-only fence (backwards compatible). The returned SQL
        fragment interpolates only fixed column names and bind placeholders
        (``:sid``/``:session_user``/``:ns``) — never caller values, which are
        always passed separately as bound parameters.
        """
        sql = "id=:sid AND deleted_at IS NULL"
        params: dict = {}
        if user_id is not None:
            sql += " AND user_id=:session_user"
            params["session_user"] = user_id
        if namespace is not None:
            sql += " AND namespace=:ns"
            params["ns"] = namespace
        return sql, params

    async def _scoped_session_present(
        self, tx: Transaction, session_id: str, user_id: str | None, namespace: str | None
    ) -> bool:
        # Verification runs on its own cursor over the transaction connection
        # and is always closed. It is only reached after the preceding DML
        # execute() has completed (no active fetch on that cursor), and
        # oracledb/ibm_db_dbi permit multiple cursors on one connection, so the
        # independent SELECT cannot desync the driver. The fence interpolates
        # only bind placeholders; caller values are bound parameters.
        fence, scope = self._session_scope_fence(user_id, namespace)
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute, f"SELECT 1 AS present FROM sessions WHERE {fence}", {"sid": session_id, **scope}
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)

    async def _raise_unless_affected(
        self, cursor: Any, tx: Transaction, session_id: str, user_id: str | None, namespace: str | None
    ) -> None:
        """Surface a global/scoped miss after a single fenced write.

        oracledb and ibm_db_dbi populate ``cursor.rowcount`` synchronously
        once the awaited ``execute()`` completes; for INSERT/UPDATE it is the
        exact affected-row count (>= 0). Zero is a definitive miss. A
        negative value means the driver did not report a count, so confirm
        the scoped live session explicitly rather than guessing — a miss is
        never silently swallowed regardless of driver rowcount behavior.
        """
        affected = int(getattr(cursor, "rowcount", -1))
        if affected > 0:
            return
        if affected == 0 or not await self._scoped_session_present(tx, session_id, user_id, namespace):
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
        fence, scope = self._session_scope_fence(user_id, namespace)
        # The cursor is created on the transaction's own connection
        # (_conn_from_tx resolves tx.conn), so every statement participates in
        # tx. The batch is all-or-nothing: each row is a fenced INSERT ... SELECT
        # that reads the live (scoped) session row in the same statement, and a
        # SessionNotFound raised below propagates out of the caller's
        # transactional() block, which rolls back every insert in the batch.
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            saw_zero = False
            reported = True
            for index, memory_id in enumerate(memory_ids):
                params = {
                    "sid": session_id,
                    **scope,
                    "iid": uuid.uuid4().hex,
                    "mid": memory_id,
                    "weight": 0.9 - index * 0.1,
                }
                await _call(
                    cursor.execute,
                    "INSERT INTO session_memory_injections (id, session_id, memory_id, weight) "
                    "SELECT CAST(:iid AS VARCHAR(36)), id, CAST(:mid AS VARCHAR(4000)), CAST(:weight AS FLOAT) "
                    f"FROM sessions WHERE {fence}",
                    params,
                )
                rowcount = int(getattr(cursor, "rowcount", -1))
                if rowcount < 0:
                    reported = False
                elif rowcount == 0:
                    saw_zero = True
            # One check for the whole batch — no per-row SELECT. A fenced
            # insert affects zero rows iff the live scoped session is absent,
            # so any zero is a definitive global/scoped miss. This does not
            # assume a successful insert reports exactly one row (a trigger
            # could report more); it only treats a reported zero as a miss.
            # When the driver does not report rowcount, fall back to a single
            # scoped existence check on a separate, always-closed cursor.
            if reported:
                if saw_zero:
                    raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")
            elif not await self._scoped_session_present(tx, session_id, user_id, namespace):
                raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")
        finally:
            await _call(cursor.close)

    async def update_metrics(
        self, tx: Transaction, *, session_id: str, user_id: str, namespace: str, tokens_used: int
    ) -> None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE sessions SET message_count=message_count+2, total_tokens=total_tokens+:tokens, "
                "last_activity=SYSTIMESTAMP WHERE id=:sid AND user_id=:session_user AND namespace=:ns AND deleted_at IS NULL",
                {"tokens": tokens_used, "sid": session_id, "session_user": user_id, "ns": namespace},
            )
            # A scoped miss (concurrent delete or out-of-scope caller) must not
            # be reported as a successful turn: surface it explicitly.
            await self._raise_unless_affected(cursor, tx, session_id, user_id, namespace)
        finally:
            await _call(cursor.close)

    async def fetch_history(self, tx: Transaction, session_id: str, limit: int, offset: int) -> tuple[list[Row], int]:
        where = (
            " FROM session_messages WHERE session_id=:sid AND deleted_at IS NULL "
            "AND EXISTS (SELECT 1 FROM sessions WHERE id=:sid AND deleted_at IS NULL)"
        )
        totals = await self._session_rows(tx, "SELECT COUNT(*) AS total" + where, {"sid": session_id})
        rows = await self._session_rows(
            tx,
            "SELECT role, content, created_at AS timestamp, model"
            + where
            + " ORDER BY created_at, id OFFSET :row_offset ROWS FETCH NEXT :row_limit ROWS ONLY",
            {"sid": session_id, "row_offset": max(0, offset), "row_limit": max(0, limit)},
        )
        return rows, int(totals[0]["total"])

    async def delete_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            # Scope and lock the session by marking it deleted before purging its children.
            await _call(
                cursor.execute,
                "UPDATE sessions SET deleted_at=SYSTIMESTAMP WHERE id=:sid AND user_id=:session_user "
                "AND namespace=:ns AND deleted_at IS NULL",
                {"sid": session_id, "session_user": user_id, "ns": namespace},
            )
            if cursor.rowcount <= 0:
                return False
            for table in ("session_memory_injections", "session_messages"):
                await _call(cursor.execute, f"DELETE FROM {table} WHERE session_id=:sid", {"sid": session_id})
            return True
        finally:
            await _call(cursor.close)


class OracleConsultationsRepository(ConsultationsRepository):
    """Oracle GRAEAE consultation persistence.

    Lineup/model resolution reads the seeded ``model_registry`` table, so a
    populated Oracle registry resolves a tier lineup exactly like SQLite and
    Postgres: the backend filter (``available`` / ``deprecated``) runs in SQL
    and the tier rules plus the one-model-per-provider pick run in the shared
    ``select_tier_lineup`` helper. A missing or empty registry resolves to an
    empty lineup because there is nothing seeded, not because the method is a
    stub.

    Row keys are lowercased by ``_row_to_dict``; the tier helper accepts
    either casing, and this class normalises to the lowercase shape SQLite
    and Postgres return so callers see one contract on every backend.
    """

    @staticmethod
    def _lower_keys(rows: Sequence[Row]) -> list[Row]:
        return [{str(key).lower(): value for key, value in dict(row).items()} for row in rows]

    async def resolve_tier_lineup(self, tx: Transaction, tier: str) -> list[Row]:
        from mnemos.persistence.consultation_selection import select_tier_lineup

        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider, model_id, input_cost_per_mtok, output_cost_per_mtok, "
                "graeae_weight, arena_rank FROM model_registry "
                "WHERE available = 1 AND deprecated = 0",
            )
            rows = self._lower_keys(await _fetch_all_dicts(cursor))
        finally:
            await _call(cursor.close)
        return select_tier_lineup(rows, tier)

    async def resolve_models(self, tx: Transaction, model_ids: Sequence[str]) -> list[Row]:
        if not model_ids:
            # No ids requested: nothing to resolve. This is the empty-input
            # contract every backend shares, not a backend stub.
            return []
        params = {f"model_{i}": mid for i, mid in enumerate(model_ids)}
        placeholders = ", ".join(":" + key for key in params)
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT provider, model_id FROM model_registry WHERE model_id IN ({placeholders}) "
                "AND available = 1 AND deprecated = 0 ORDER BY provider, model_id",
                params,
            )
            return self._lower_keys(await _fetch_all_dicts(cursor))
        finally:
            await _call(cursor.close)

    async def create_consultation_with_audit(self, tx: Transaction, **kwargs: Any) -> Any:
        """Insert a consultation + audit-chain link + memory refs in one tx.

        Mirrors SqliteConsultationsRepository.create_consultation_with_audit
        (mnemos/persistence/sqlite.py); Oracle 26ai schema at
        db/migrations_oracle/0002_graeae.sql defines graeae_consultations,
        graeae_audit_log, consultation_memory_refs with VARCHAR2(36) PKs and
        app-side UUIDs.
        """
        conn = _conn_from_tx(tx)
        consultation_id = uuid.uuid4().hex
        cursor = await _call(conn.cursor)
        try:
            # graeae_consultations insert. Note: "mode" is a reserved word
            # in Oracle; the DDL quotes the column, so the SQL must too.
            # NOTE: bind var names cannot be Oracle reserved words (ORA-01745).
            # The "mode" column is reserved → rename the bind to mode_val while
            # keeping the column name "mode" (quoted) on the INSERT.
            await _call(
                cursor.execute,
                "INSERT INTO graeae_consultations "
                "(id, prompt, task_type, consensus_response, consensus_score, "
                'winning_muse, cost, latency_ms, "mode", owner_id, namespace) '
                "VALUES (:id, :prompt, :task_type, :consensus_response, :consensus_score, "
                ":winning_muse, :cost, :latency_ms, :mode_val, :owner_id, :namespace)",
                {
                    "id": consultation_id,
                    "prompt": kwargs["prompt"],
                    "task_type": kwargs["task_type"],
                    "consensus_response": kwargs["consensus_response"],
                    "consensus_score": kwargs["consensus_score"],
                    "winning_muse": kwargs["winning_muse"],
                    "cost": kwargs["cost"],
                    "latency_ms": kwargs["latency_ms"],
                    "mode_val": kwargs["mode"],
                    "owner_id": kwargs["owner_id"],
                    "namespace": kwargs["namespace"],
                },
            )

            # Audit chain — fetch latest link, hash forward, insert next.
            prompt_hash = hashlib.sha256(kwargs["prompt"].encode()).hexdigest()
            response_hash = hashlib.sha256(kwargs["consensus_response"].encode()).hexdigest()
            await _call(
                cursor.execute,
                "SELECT id, chain_hash FROM graeae_audit_log ORDER BY sequence_num DESC FETCH FIRST 1 ROWS ONLY",
            )
            prev_row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            prev_chain = prev_row["chain_hash"] if prev_row else kwargs["genesis_hash"]
            # Signed after the insert, once sequence_num exists -- it is bound
            # into the v2 hash. See mnemos/core/audit_chain.py. Postgres/
            # SQLite use "" as the pre-sign placeholder (both distinguish ""
            # from NULL), but Oracle famously coerces an empty VARCHAR2 bind
            # to NULL -- chain_hash is NOT NULL, so "" raised ORA-01400
            # "cannot insert NULL into CHAIN_HASH" on every consultation
            # against real production Oracle (2026-09-14). Use a same-length
            # (64 hex chars, matching a real SHA-256 hex digest) non-empty
            # sentinel instead; it's overwritten by the UPDATE below inside
            # the same transaction and never visible outside it.
            chain_hash = "0" * 64
            audit_id = uuid.uuid4().hex
            # provider is NOT NULL on Oracle but winning_muse can be None on
            # all-muses-failed consensus path (route at consultations.py L361
            # documents this safe-degradation). Coerce to sentinel "[none]"
            # so the audit chain still records the event.
            provider_val = kwargs["winning_muse"] or "[none]"
            # response_text + consensus_response can be "" → Oracle treats as
            # NULL; that's now allowed (we ALTERed CONSENSUS_RESPONSE NULL),
            # but RESPONSE_TEXT on audit_log might still be NOT NULL. The
            # MODIFY ... NULL migration applied to consensus_response only;
            # if audit_log.response_text fails NOT NULL, coerce "" to None
            # so the SQL drops the bind and Oracle stores NULL (which is
            # itself a violation if NOT NULL set, but the table allows it).
            await _call(
                cursor.execute,
                "INSERT INTO graeae_audit_log "
                "(id, consultation_id, prompt, prompt_hash, provider, response_text, "
                "response_hash, chain_hash, prev_id, prev_chain_hash, task_type, quality_score, chain_algo) "
                "VALUES (:id, :consultation_id, :prompt, :prompt_hash, :provider, :response_text, "
                ":response_hash, :chain_hash, :prev_id, :prev_chain_hash, :task_type, :quality_score, :chain_algo)",
                {
                    "chain_algo": audit_chain.CURRENT_ALGO,
                    "id": audit_id,
                    "consultation_id": consultation_id,
                    "prompt": kwargs["prompt"],
                    "prompt_hash": prompt_hash,
                    "provider": provider_val,
                    "response_text": kwargs["consensus_response"] or "[empty]",
                    "response_hash": response_hash,
                    "chain_hash": chain_hash,
                    "prev_id": prev_row["id"] if prev_row else None,
                    "prev_chain_hash": prev_chain,
                    "task_type": kwargs["task_type"] or "reasoning",
                    "quality_score": kwargs["consensus_score"],
                },
            )

            # Sign the link now that sequence_num exists. Both statements run in
            # this transaction, so the placeholder hash is never visible to
            # another session.
            await _call(
                cursor.execute,
                "SELECT sequence_num FROM graeae_audit_log WHERE id = :id",
                {"id": audit_id},
            )
            seq_row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            chain_hash = audit_chain.compute_v2(
                key=kwargs.get("audit_key"),
                prev_chain_hash=prev_chain,
                prompt_hash=prompt_hash,
                response_hash=response_hash,
                sequence_num=seq_row["sequence_num"] if seq_row else None,
                consultation_id=consultation_id,
                task_type=kwargs["task_type"] or "reasoning",
                provider=provider_val,
                quality_score=kwargs["consensus_score"],
            )
            await _call(
                cursor.execute,
                "UPDATE graeae_audit_log SET chain_hash = :chain_hash WHERE id = :id",
                {"chain_hash": chain_hash, "id": audit_id},
            )

            # Memory refs — Oracle has no INSERT OR IGNORE; the UNIQUE
            # constraint unique_consultation_memory raises ORA-00001 on
            # duplicate, so we swallow that one error code only.
            for memory_id in kwargs["memory_ids"]:
                ref_id = uuid.uuid4().hex
                try:
                    await _call(
                        cursor.execute,
                        "INSERT INTO consultation_memory_refs "
                        "(id, consultation_id, memory_id) "
                        "VALUES (:id, :consultation_id, :memory_id)",
                        {
                            "id": ref_id,
                            "consultation_id": consultation_id,
                            "memory_id": memory_id,
                        },
                    )
                except Exception as exc:
                    # ORA-00001 unique violation — duplicate ref, safe to skip.
                    msg = str(exc)
                    if "ORA-00001" not in msg:
                        raise
        finally:
            await _call(cursor.close)
        return consultation_id

    async def list_audit_log(
        self,
        tx: Transaction,
        *,
        root: bool,
        user_id: str,
        namespace: str | None,
        limit: int,
        offset: int,
    ) -> list[Row]:
        """Oracle port of PostgresConsultationsRepository.list_audit_log.

        Dialect deltas vs Postgres: ``$n`` → ``:name`` binds,
        ``LIMIT/OFFSET`` → ``OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY``,
        ``NULL::text`` → ``CAST(NULL AS VARCHAR2(64))``. Row keys are
        lowercased by ``_row_to_dict`` so the route's ``r["created_at"]``
        access matches.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if root and namespace is None:
                await _call(
                    cursor.execute,
                    "SELECT id, sequence_num, consultation_id, prompt_hash, response_hash, "
                    "chain_hash, prev_id, task_type, provider, quality_score, created_at "
                    "FROM graeae_audit_log WHERE deleted_at IS NULL "
                    "ORDER BY sequence_num DESC OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY",
                    {"off": offset, "lim": limit},
                )
            elif root:
                await _call(
                    cursor.execute,
                    "SELECT al.id, al.sequence_num, al.consultation_id, al.prompt_hash, "
                    "al.response_hash, al.chain_hash, al.prev_id, al.task_type, al.provider, "
                    "al.quality_score, al.created_at "
                    "FROM graeae_audit_log al "
                    "JOIN graeae_consultations c ON c.id = al.consultation_id "
                    "WHERE c.namespace = :ns AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
                    "ORDER BY al.sequence_num DESC OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY",
                    {"ns": namespace, "off": offset, "lim": limit},
                )
            else:
                await _call(
                    cursor.execute,
                    "WITH visible AS (SELECT al.id, al.sequence_num AS global_sequence_num, "
                    "al.consultation_id, al.prompt_hash, al.response_hash, al.task_type, "
                    "al.provider, al.quality_score, al.created_at, "
                    "ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
                    "LAG(al.id) OVER (ORDER BY al.sequence_num ASC) AS scoped_prev_id "
                    "FROM graeae_audit_log al "
                    "JOIN graeae_consultations c ON c.id = al.consultation_id "
                    "WHERE c.owner_id = :owner_uid AND c.namespace = :ns "
                    "AND c.deleted_at IS NULL AND al.deleted_at IS NULL) "
                    "SELECT id, scoped_sequence_num AS sequence_num, consultation_id, prompt_hash, "
                    "response_hash, CAST(NULL AS VARCHAR2(64)) AS chain_hash, "
                    "scoped_prev_id AS prev_id, task_type, provider, quality_score, created_at "
                    "FROM visible ORDER BY global_sequence_num DESC "
                    "OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY",
                    {"owner_uid": user_id, "ns": namespace, "off": offset, "lim": limit},
                )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_audit_chain(self, tx: Transaction, *, root: bool, user_id: str, namespace: str | None) -> list[Row]:
        """Oracle port of PostgresConsultationsRepository.fetch_audit_chain.

        The Postgres ``LEFT JOIN LATERAL (... LIMIT 1) ON TRUE`` becomes a
        correlated scalar subquery with ``FETCH FIRST 1 ROWS ONLY`` — Oracle
        supports LATERAL on 12c+ but the scalar form is portable and clearer.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if root and namespace is None:
                await _call(
                    cursor.execute,
                    "SELECT sequence_num, prompt_hash, response_hash, chain_hash, prev_id "
                    "FROM graeae_audit_log ORDER BY sequence_num ASC",
                )
            else:
                binds: dict[str, Any] = {"ns": namespace}
                owner_clause = ""
                if not root:
                    owner_clause = "c.owner_id = :uid AND "
                    binds["uid"] = user_id
                await _call(
                    cursor.execute,
                    "SELECT al.sequence_num, "
                    "ROW_NUMBER() OVER (ORDER BY al.sequence_num ASC) AS scoped_sequence_num, "
                    "al.prompt_hash, al.response_hash, al.chain_hash, al.prev_id, al.prev_chain_hash, "
                    "(SELECT p.chain_hash FROM graeae_audit_log p "
                    "WHERE p.sequence_num < al.sequence_num "
                    "ORDER BY p.sequence_num DESC FETCH FIRST 1 ROWS ONLY) AS expected_prev_hash "
                    "FROM graeae_audit_log al "
                    "JOIN graeae_consultations c ON c.id = al.consultation_id "
                    f"WHERE {owner_clause}c.namespace = :ns "
                    "AND c.deleted_at IS NULL AND al.deleted_at IS NULL "
                    "ORDER BY al.sequence_num ASC",
                    binds,
                )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def get_consultation(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> Row | None:
        """Oracle port of PostgresConsultationsRepository.get_consultation.

        ``mode`` is an Oracle reserved word; the column is quoted in the DDL
        so it must be quoted here too (``_row_to_dict`` lowercases the key
        back to ``mode`` for the route).
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            base = (
                "SELECT id, prompt, task_type, consensus_response, consensus_score, "
                'winning_muse, cost, latency_ms, "mode", created '
                "FROM graeae_consultations WHERE id = :cid AND deleted_at IS NULL"
            )
            if root and namespace is None:
                await _call(cursor.execute, base, {"cid": consultation_id})
            elif root:
                await _call(
                    cursor.execute,
                    base + " AND namespace = :ns",
                    {"cid": consultation_id, "ns": namespace},
                )
            else:
                await _call(
                    cursor.execute,
                    base + " AND owner_id = :uid AND namespace = :ns",
                    {"cid": consultation_id, "uid": user_id, "ns": namespace},
                )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def get_consultation_artifacts(
        self, tx: Transaction, *, consultation_id: str, root: bool, user_id: str, namespace: str | None
    ) -> tuple[Row | None, list[Row]]:
        """Oracle port of PostgresConsultationsRepository.get_consultation_artifacts."""
        consultation = await self.get_consultation(
            tx, consultation_id=consultation_id, root=root, user_id=user_id, namespace=namespace
        )
        if not consultation:
            return None, []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id, injected_at FROM consultation_memory_refs "
                "WHERE consultation_id = :cid ORDER BY injected_at",
                {"cid": consultation_id},
            )
            refs = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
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
        """Oracle port of PostgresConsultationsRepository.fetch_consultation_full.

        ``mode`` is an Oracle reserved word and must stay quoted in the
        SELECT list; ``_row_to_dict`` lowercases the column name back to
        ``mode`` for the assembler. Async CLOB columns are resolved by
        ``_row_to_dict`` → ``_materialize_value`` before the dict reaches
        the assembler, so the LOB handles never leak to the caller.

        Owner-scoped: a non-root caller only resolves its own consultations
        (``owner_id = user_id``); an invisible/unknown id returns ``None``
        (the route surfaces 404). Mirrors ``list_audit_log`` scoping.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where = "id = :cid AND deleted_at IS NULL"
            binds: dict[str, Any] = {"cid": consultation_id}
            if not root:
                where += " AND owner_id = :uid"
                binds["uid"] = user_id
            if namespace is not None:
                where += " AND namespace = :ns"
                binds["ns"] = namespace
            await _call(
                cursor.execute,
                "SELECT id, prompt, context_uncompressed, context_compressed, "
                "task_type, consensus_response, consensus_score, winning_muse, "
                'cost, latency_ms, "mode", model_variants, created '
                "FROM graeae_consultations WHERE " + where,
                binds,
            )
            consultation = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if consultation is None:
                return None
            await _call(
                cursor.execute,
                "SELECT provider, model, response_text, response_hash, quality_score, "
                "latency_ms, sequence_num "
                "FROM graeae_audit_log WHERE consultation_id = :cid AND deleted_at IS NULL "
                "ORDER BY sequence_num ASC",
                {"cid": consultation_id},
            )
            audit_rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return assemble_consultation_full(consultation, audit_rows)


class OracleFederationRepository(FederationRepository):
    """Oracle federation repo — peer CRUD wired, sync paths stubbed."""

    _eligibility_dialect = "oracle"

    def __init__(self, backend: Any | None = None) -> None:
        # The backend handle lets ``compact_journal_all`` open one bounded
        # transaction per batch. Repository methods that take a ``tx`` never
        # touch it, so a repository built without one (test doubles, direct
        # construction) still serves every per-transaction call.
        self._backend = backend

    @staticmethod
    def _peer_row(row: Row | None) -> Row | None:
        """Normalise one ``federation_peers`` row for every caller.

        Oracle returns NUMBER(1) as int, so coerce ``enabled`` and
        ``power_managed`` to bool for consistency with the other engines.
        """
        if row is None:
            return None
        out = dict(row)
        out["enabled"] = bool(out.get("enabled"))
        out["power_managed"] = _peer_flag(out.get("power_managed"))
        return out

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

    async def list_peers(self, tx: Transaction) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT * FROM federation_peers ORDER BY created",
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def get_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT * FROM federation_peers WHERE id = :id",
                {"id": peer_id},
            )
            return self._peer_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        """Fence a sync against a concurrent deletion of the same peer.

        ``FOR UPDATE`` takes the peer's row lock for the rest of the
        transaction, so a deletion either committed before this call (the
        peer is gone) or waits for this transaction and then purges what
        it wrote.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM federation_peers WHERE id = :id FOR UPDATE",
                {"id": peer_id},
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)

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

        The sync-log rows are deleted explicitly here: the backends that
        declare a foreign key remove them by cascade, and this keeps the
        engines that declare no foreign key at parity with them.
        """
        conn = _conn_from_tx(tx)
        removed: dict[str, int] = {}
        statements = (
            ("sync_log", "DELETE FROM federation_sync_log WHERE peer_id = :peer_id", {"peer_id": peer_id}),
            (
                "peer_cursors",
                "DELETE FROM federation_peer_cursors WHERE peer_id = :peer_id",
                {"peer_id": peer_id},
            ),
            (
                "receive_state",
                "DELETE FROM federation_receive_state WHERE peer_name = :peer_name",
                {"peer_name": peer_name},
            ),
            (
                "consolidation_tombstones",
                "DELETE FROM federation_consolidation_tombstones WHERE peer_name = :peer_name",
                {"peer_name": peer_name},
            ),
        )
        for key, sql, params in statements:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, sql, params)
                removed[key] = int(getattr(cursor, "rowcount", 0) or 0)
            finally:
                await _call(cursor.close)
        return removed

    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        """Remove one peer and its durable sync state, holding the peer lock.

        The peer row is selected ``FOR UPDATE`` on a cursor that stays open
        for the whole method. Oracle holds the row lock until that cursor is
        closed, so the cursor is reused for the purge and the peer DELETE and
        is closed exactly once in the ``finally`` block -- only after the
        DELETE has run. This keeps the lock held through the entire removal
        while guaranteeing the cursor is released on every path, including
        the early return when the peer is unknown.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        removed = False
        try:
            await _call(
                cursor.execute,
                "SELECT id, name FROM federation_peers WHERE id = :id FOR UPDATE",
                {"id": peer_id},
            )
            peer = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if peer is not None:
                await self.purge_peer_state(tx, peer_id=peer_id, peer_name=peer["name"])
                await _call(
                    cursor.execute,
                    "DELETE FROM federation_peers WHERE id = :id",
                    {"id": peer_id},
                )
                removed = int(getattr(cursor, "rowcount", 0) or 0) > 0
            return removed
        finally:
            await _call(cursor.close)

    async def list_due_peers(self, tx: Transaction, *, limit: int = 10) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT * FROM federation_peers
                 WHERE enabled = 1
                   AND (last_sync_at IS NULL
                        OR last_sync_at < SYSTIMESTAMP - NUMTODSINTERVAL(sync_interval_secs, 'SECOND'))
                 ORDER BY COALESCE(last_sync_at, TIMESTAMP '1970-01-01 00:00:00')
                 FETCH FIRST :limit ROWS ONLY
                """,
                {"limit": limit},
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    _ALLOWED_PEER_COLS = frozenset(
        {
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
    )

    async def fetch_memory_page(
        self,
        tx: Transaction,
        *,
        updated_after: Any | None = None,
        id_after: str | None = None,
        limit: int = 100,
        include_content_hash: bool = False,
    ) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        columns = "id, content, category, subcategory, metadata, owner_id, namespace, updated" + (
            ", content_hash" if include_content_hash else ""
        )
        try:
            if updated_after is not None and id_after is not None:
                sql = (
                    f"SELECT {columns} FROM memories "
                    "WHERE deleted_at IS NULL "
                    "AND (updated > :upd OR (updated = :upd AND id > :id_after)) "
                    "ORDER BY updated ASC, id ASC "
                    "FETCH FIRST :limit ROWS ONLY"
                )
                params = {"upd": updated_after, "id_after": id_after, "limit": limit}
            else:
                sql = (
                    f"SELECT {columns} FROM memories "
                    "WHERE deleted_at IS NULL "
                    "ORDER BY updated ASC, id ASC "
                    "FETCH FIRST :limit ROWS ONLY"
                )
                params = {"limit": limit}
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        import json
        import uuid as _uuid

        peer_id = str(_uuid.uuid4())
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO federation_peers (
                    id, name, base_url, auth_token, namespace_filter,
                    category_filter, enabled, sync_interval_secs, compat_mode,
                    power_managed
                ) VALUES (
                    :id, :name, :base_url, :auth_token, :ns_filter,
                    :cat_filter, :enabled, :sync_interval, :compat_mode,
                    :power_managed
                )
                """,
                {
                    "id": peer_id,
                    "name": name,
                    "base_url": base_url,
                    "auth_token": auth_token,
                    "ns_filter": json.dumps(list(namespace_filter)) if namespace_filter is not None else None,
                    "cat_filter": json.dumps(list(category_filter)) if category_filter is not None else None,
                    "enabled": 1 if enabled else 0,
                    "sync_interval": sync_interval_secs,
                    "compat_mode": compat_mode or "strict",
                    "power_managed": 1 if power_managed else 0,
                },
            )
        finally:
            await _call(cursor.close)
        return await self.get_peer(tx, peer_id)

    async def update_peer(self, tx: Transaction, peer_id: str, updates: dict[str, Any]) -> Row | None:
        bad = set(updates) - self._ALLOWED_PEER_COLS
        if bad:
            raise ValueError(f"unknown federation peer fields: {sorted(bad)}")
        if not updates:
            return await self.get_peer(tx, peer_id)
        import json

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sets: list[str] = []
            params: dict[str, Any] = {"id": peer_id}
            for col, value in updates.items():
                if col in ("enabled", "power_managed"):
                    sets.append(f"{col} = :{col}")
                    params[col] = 1 if value else 0
                elif col in ("namespace_filter", "category_filter"):
                    sets.append(f"{col} = :{col}")
                    params[col] = json.dumps(list(value)) if value is not None else None
                else:
                    sets.append(f"{col} = :{col}")
                    params[col] = value
            if not sets:
                return await self.get_peer(tx, peer_id)
            sets.append("updated = SYSTIMESTAMP")
            sql = f"UPDATE federation_peers SET {', '.join(sets)} WHERE id = :id"
            await _call(cursor.execute, sql, params)
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO federation_peers p
                USING (SELECT :id AS id FROM dual) s
                   ON (p.id = s.id)
                WHEN MATCHED THEN UPDATE SET
                    base_url = :base_url,
                    name = NVL(:name, p.name),
                    enabled = :enabled,
                    updated = SYSTIMESTAMP
                WHEN NOT MATCHED THEN INSERT (
                    id, name, base_url, auth_token, enabled
                ) VALUES (
                    :id, NVL(:name, :id), :base_url, '', :enabled
                )
                """,
                {
                    "id": peer_id,
                    "name": name,
                    "base_url": base_url,
                    "enabled": 1 if enabled else 0,
                },
            )
        finally:
            await _call(cursor.close)

    async def get_sync_peer(self, tx: Transaction, peer_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, name, base_url, auth_token, namespace_filter,
                       category_filter, enabled, last_sync_cursor,
                       compat_mode,
                       COALESCE(copy_embeddings, 0) AS copy_embeddings,
                       sync_interval_secs,
                       COALESCE(power_managed, 0) AS power_managed,
                       last_sync_at, last_unreachable_at, last_unreachable_reason
                  FROM federation_peers
                 WHERE id = :id
                """,
                {"id": peer_id},
            )
            return self._peer_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def fetch_sync_log(self, tx: Transaction, peer_id: str, limit: int) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, started_at, finished_at, memories_pulled,
                       memories_new, memories_updated, error,
                       cursor_before, cursor_after,
                       events_received, rows_without_embedding,
                       skipped_deleted
                  FROM federation_sync_log
                 WHERE peer_id = :peer_id
                 ORDER BY started_at DESC
                 FETCH FIRST :limit ROWS ONLY
                """,
                {"peer_id": peer_id, "limit": limit},
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def create_sync_log(self, tx: Transaction, peer_id: str, cursor_before: Any) -> Any:
        import uuid as _uuid

        log_id = str(_uuid.uuid4())
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO federation_sync_log (id, peer_id, cursor_before)
                VALUES (:id, :peer_id, :cursor_before)
                """,
                {"id": log_id, "peer_id": peer_id, "cursor_before": cursor_before},
            )
        finally:
            await _call(cursor.close)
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE federation_sync_log SET
                    finished_at = SYSTIMESTAMP,
                    memories_pulled = :pulled,
                    memories_new = :new_count,
                    memories_updated = :upd_count,
                    error = :err,
                    cursor_after = :cur_after,
                    events_received = :events,
                    rows_without_embedding = :no_embedding,
                    skipped_deleted = :skipped
                 WHERE id = :id
                """,
                {
                    "id": log_id,
                    "pulled": memories_pulled,
                    "new_count": memories_new,
                    "upd_count": memories_updated,
                    "err": error,
                    "cur_after": cursor_after,
                    "events": events_received,
                    "no_embedding": rows_without_embedding,
                    "skipped": skipped_deleted,
                },
            )
        finally:
            await _call(cursor.close)

    async def record_sync_error(self, tx: Transaction, peer_id: str, error: str) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers SET
                    last_sync_at = SYSTIMESTAMP,
                    last_error = :err,
                    last_error_at = SYSTIMESTAMP
                 WHERE id = :id
                """,
                {"id": peer_id, "err": error},
            )
        finally:
            await _call(cursor.close)

    async def record_sync_success(
        self,
        tx: Transaction,
        peer_id: str,
        cursor: Any,
        total_pulled: int,
    ) -> None:
        conn = _conn_from_tx(tx)
        cur = await _call(conn.cursor)
        try:
            await _call(
                cur.execute,
                """
                UPDATE federation_peers SET
                    last_sync_at = SYSTIMESTAMP,
                    last_sync_cursor = :cursor,
                    last_error = NULL,
                    last_error_at = NULL,
                    last_unreachable_at = NULL,
                    last_unreachable_reason = NULL,
                    total_pulled = total_pulled + :delta
                 WHERE id = :id
                """,
                {"id": peer_id, "cursor": cursor, "delta": total_pulled},
            )
        finally:
            await _call(cur.close)

    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        Oracle stores the vector in the ``memories.embedding`` column
        (VECTOR), so a NULL there is the missing-vector signal.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT federation_source AS peer_name, COUNT(*) AS n
                  FROM memories
                 WHERE federation_source IS NOT NULL
                   AND deleted_at IS NULL
                   AND archived_at IS NULL
                   AND consolidated_into IS NULL
                   AND embedding IS NULL
                 GROUP BY federation_source
                """,
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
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

        Oracle stores the vector in the inline ``memories.embedding``
        column (VECTOR), so a NULL there is the missing-vector signal.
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
        params: dict[str, Any] = {}
        if after_id is not None:
            clauses.append("id > :after_id")
            params["after_id"] = after_id
        if peer_name is not None:
            clauses.append("federation_source = :peer_name")
            params["peer_name"] = peer_name
        params["row_limit"] = max(1, min(int(limit), 1000))
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id AS id, content AS content, metadata AS metadata, content_hash AS content_hash "
                "FROM memories "
                f"WHERE {' AND '.join(clauses)} "
                "ORDER BY id FETCH FIRST :row_limit ROWS ONLY",
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        params: dict[str, Any] = {}
        if peer_name is not None:
            clauses.append("federation_source = :peer_name")
            params["peer_name"] = peer_name
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT COUNT(*) AS n FROM memories WHERE {' AND '.join(clauses)}",
                params,
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        if not rows:
            return 0
        return int(next(iter(rows[0].values())))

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
        _ = (peer_version, is_transient)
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
        await self.record_sync_error(tx, peer_id, error)

    async def update_peer_schema_check(
        self,
        tx: Transaction,
        peer_id: str,
        peer_version: str | None,
        embed_model: str | None = None,
        embed_dim: int | None = None,
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers SET
                    peer_mnemos_version = :pv,
                    last_schema_check_at = SYSTIMESTAMP,
                    peer_embed_model = :em,
                    peer_embed_dim = :ed
                 WHERE id = :id
                """,
                {"id": peer_id, "pv": peer_version, "em": embed_model, "ed": embed_dim},
            )
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers SET
                    last_cursor_ts = :cts,
                    lag_seconds = :lag_s,
                    rows_last_sync = :rows_n,
                    embedding_status = :emb_status
                 WHERE id = :id
                """,
                {
                    "id": peer_id,
                    "cts": last_cursor_ts,
                    "lag_s": lag_seconds,
                    "rows_n": rows_pulled if rows_pulled is not None else rows_last_sync,
                    "emb_status": embedding_status,
                },
            )
        finally:
            await _call(cursor.close)

    async def record_consecutive_failures(self, tx: Transaction, peer_id: str, value: int) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE federation_peers SET consecutive_failures = :v WHERE id = :id",
                {"id": peer_id, "v": int(value)},
            )
        finally:
            await _call(cursor.close)

    async def record_unreachable_peer(self, tx: Transaction, peer_id: str, *, reason: str) -> None:
        """Record a pass that never reached the peer. See the ABC docstring."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # last_unreachable_reason is VARCHAR2(2000); enforce the same
            # character limit before binding so a long exception cannot cause
            # a SQL length error.
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers
                   SET last_unreachable_at = SYSTIMESTAMP,
                       last_unreachable_reason = :reason
                 WHERE id = :id
                """,
                {"reason": reason[:2000], "id": peer_id},
            )
        finally:
            await _call(cursor.close)

    async def list_peer_reachability(self, tx: Transaction) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, name, sync_interval_secs, last_sync_at,
                       last_unreachable_at, last_unreachable_reason,
                       COALESCE(power_managed, 0) AS power_managed
                  FROM federation_peers
                 WHERE enabled = 1
                 ORDER BY name
                """,
            )
            rows = await _fetch_all_dicts(cursor)
            return [{**dict(row), "power_managed": _peer_flag(row.get("power_managed"))} for row in rows]
        finally:
            await _call(cursor.close)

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
             WHERE id LIKE :prefix ESCAPE '\\'
               AND federation_source = :peer
               AND deleted_at IS NULL
               AND archived_at IS NULL
               AND consolidated_into IS NULL
            """
        ]
        params: dict[str, Any] = {"prefix": f"fed:{peer_name}:%", "peer": peer_name}
        if namespace:
            sql.append("AND namespace = :ns")
            params["ns"] = namespace
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, "".join(sql), params)
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        out: list[Row] = []
        for record in rows:
            content = record.get("content") or ""
            if hasattr(content, "read"):
                content = content.read()
            out.append(
                {
                    "id": record["id"],
                    "content_hash": hashlib.sha256(str(content).encode("utf-8")).hexdigest(),
                    "updated": record.get("federation_remote_updated") or record.get("updated"),
                }
            )
        return out

    async def list_namespace_digest_rows(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        where = "m.namespace = :ns" if namespace else "1 = 1"
        params: dict[str, Any] = {"limit": limit}
        if namespace:
            params["ns"] = namespace
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id, m.content, m.updated
                  FROM memories m
                 WHERE {where}
                   AND {_eligibility.eligible_for_federation("m", dialect=self._eligibility_dialect)}
                 ORDER BY m.updated ASC, m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT federation_remote_updated, deleted_at, id, federation_source
                  FROM memories
                 WHERE id = :id FOR UPDATE
                """,
                {"id": local_id},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE memories
                   SET content = :content,
                       content_hash = :content_hash,
                       verbatim_content = :verbatim,
                       category = :category,
                       subcategory = :subcategory,
                       metadata = :metadata,
                       namespace = :namespace,
                       deleted_at = NULL,
                       archived_at = NULL,
                       consolidated_into = NULL,
                       consolidated_at = NULL
                 WHERE id = :id
                   AND federation_source = :peer
                   AND (deleted_at IS NOT NULL
                        OR archived_at IS NOT NULL
                        OR consolidated_into IS NOT NULL)
                   AND (deleted_at IS NULL OR NOT EXISTS (
                       SELECT 1 FROM deletion_log d WHERE d.memory_id = memories.id
                   ))
                """,
                {
                    "content": content,
                    "content_hash": _content_hash(content),
                    "verbatim": verbatim_content,
                    "category": category,
                    "subcategory": subcategory,
                    "metadata": metadata_json,
                    "namespace": namespace,
                    "id": local_id,
                    "peer": peer_name,
                },
            )
            if int(getattr(cursor, "rowcount", 0) or 0) <= 0:
                return False
        finally:
            await _call(cursor.close)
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(
                    cursor.execute,
                    """
                    INSERT INTO memories (
                        id, content, content_hash, category, subcategory, metadata,
                        verbatim_content, quality_rating, owner_id, namespace,
                        permission_mode, source_model, source_provider,
                        source_session, source_agent, federation_source,
                        federation_remote_updated, created, updated
                    ) VALUES (
                        :id, :content, :content_hash, :category, :subcategory, :metadata,
                        :verbatim, :quality, 'federation', :namespace,
                        644, :s_model, :s_provider, :s_session, :s_agent,
                        :peer_name,
                        CAST(:remote_updated AS TIMESTAMP WITH TIME ZONE),
                        SYSTIMESTAMP,
                        NVL(CAST(:remote_updated AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP)
                    )
                    """,
                    {
                        "id": local_id,
                        "content": content,
                        "content_hash": _content_hash(content),
                        "category": category,
                        "subcategory": subcategory,
                        "metadata": metadata_json,
                        "verbatim": verbatim_content,
                        "quality": quality_rating,
                        "namespace": namespace,
                        "s_model": source_model,
                        "s_provider": source_provider,
                        "s_session": source_session,
                        "s_agent": source_agent,
                        "peer_name": peer_name,
                        "remote_updated": _timestamp_tz_bind(cursor, remote_updated),
                    },
                )
                return True
            except Exception as e:
                # ORA-00001 unique constraint violated -> already imported
                if "ORA-00001" in str(e):
                    return False
                raise
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE memories SET
                    content = :content,
                    content_hash = :content_hash,
                    category = :category,
                    subcategory = :subcategory,
                    metadata = :metadata,
                    verbatim_content = :verbatim,
                    quality_rating = :quality,
                    namespace = :namespace,
                    federation_remote_updated = CAST(:remote_updated AS TIMESTAMP WITH TIME ZONE),
                    updated = NVL(CAST(:remote_updated AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP)
                 WHERE id = :id
                   AND federation_source = :peer
                   AND deleted_at IS NULL
                   AND (
                        federation_remote_updated IS NULL
                        OR federation_remote_updated <
                            CAST(:remote_updated AS TIMESTAMP WITH TIME ZONE)
                   )
                """,
                {
                    "id": local_id,
                    "peer": peer_name,
                    "content": content,
                    "content_hash": _content_hash(content),
                    "category": category,
                    "subcategory": subcategory,
                    "metadata": metadata_json,
                    "verbatim": verbatim_content,
                    "quality": quality_rating,
                    "namespace": namespace,
                    "remote_updated": _timestamp_tz_bind(cursor, remote_updated),
                },
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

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
        # The side table keeps the remote pointers for the audit trail, and the
        # canonical pointer lives on the row itself, exactly as on Postgres:
        # memories.consolidated_into has existed since
        # migrations_oracle/0045_consolidated_into.sql. Soft-deleting the loser
        # instead re-exported every Oracle consolidation as a withdrawal, so
        # downstream peers deleted the row rather than consolidating it.
        conn = _conn_from_tx(tx)
        memory_repo = OracleMemoryRepository()
        before = await memory_repo._read_versioned_image(tx, local_id, lock=True)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO federation_consolidation_tombstones t
                USING (SELECT :peer_name AS peer_name, :remote_id AS remote_id FROM dual
                        WHERE EXISTS (SELECT 1 FROM memories WHERE id = :local_id AND federation_source = :peer_name)
                          AND EXISTS (SELECT 1 FROM memories WHERE id = :local_canonical_id AND federation_source = :peer_name)) s
                   ON (t.peer_name = s.peer_name AND t.remote_id = s.remote_id)
                WHEN MATCHED THEN UPDATE SET
                    local_id = :local_id,
                    local_canonical_id = :local_canonical_id,
                    canonical_remote_id = :canonical_remote_id,
                    consolidated_at = NVL(
                        CAST(:consolidated_at AS TIMESTAMP WITH TIME ZONE),
                        SYSTIMESTAMP
                    )
                WHEN NOT MATCHED THEN INSERT (
                    peer_name, remote_id, local_id, local_canonical_id,
                    canonical_remote_id, consolidated_at
                ) VALUES (
                    :peer_name, :remote_id, :local_id, :local_canonical_id,
                    :canonical_remote_id,
                    NVL(CAST(:consolidated_at AS TIMESTAMP WITH TIME ZONE), SYSTIMESTAMP)
                )
                """,
                {
                    "peer_name": peer_name,
                    "remote_id": remote_id,
                    "local_id": local_id,
                    "local_canonical_id": local_canonical_id,
                    "canonical_remote_id": canonical_remote_id,
                    "consolidated_at": _timestamp_tz_bind(cursor, consolidated_at),
                },
            )
            await _call(
                cursor.execute,
                """
                UPDATE memories
                   SET consolidated_into = :canonical_id,
                       consolidated_at = NVL(
                           CAST(:consolidated_at AS TIMESTAMP WITH TIME ZONE),
                           SYSTIMESTAMP
                       ),
                       permission_mode = 400
                 WHERE id = :id
                   AND federation_source = :peer
                   AND deleted_at IS NULL
                   AND (consolidated_into IS NULL OR consolidated_into <> :canonical_id)
                   AND EXISTS (
                       SELECT 1 FROM memories c
                        WHERE c.id = :canonical_id AND c.deleted_at IS NULL AND c.federation_source = :peer
                   )
                """,
                {
                    "id": local_id,
                    "peer": peer_name,
                    "canonical_id": local_canonical_id,
                    "consolidated_at": _timestamp_tz_bind(cursor, consolidated_at),
                },
            )
            updated = int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)
        if updated:
            await memory_repo._snapshot_consolidation_update(tx, local_id, before)
        return updated

    async def _delete_replica_row(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                DELETE FROM memories
                 WHERE id = :local_id
                   AND federation_source = :peer
                """,
                {"local_id": f"fed:{peer_name}:{memory_id}", "peer": peer_name},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    # ── MN-24: repair rows fenced before the replica fence existed ───────

    async def fetch_fenced_damaged_replicas(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        where = (
            "WHERE m.federation_source = :peer "
            "AND (m.deleted_at IS NOT NULL "
            "OR m.archived_at IS NOT NULL "
            "OR m.consolidated_into IS NOT NULL)"
        )
        params: dict[str, Any] = {"peer": peer_name, "limit": max(1, int(limit))}
        if after_id is not None:
            where += " AND m.id > :after_id"
            params["after_id"] = after_id
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id AS local_id,
                       SUBSTR(m.id, LENGTH(m.federation_source) + 6) AS remote_id,
                       m.deleted_at AS deleted_at, m.archived_at AS archived_at,
                       m.consolidated_into AS consolidated_into, m.metadata AS metadata,
                       frs.withdrawn AS withdrawn
                  FROM memories m
                  LEFT JOIN federation_receive_state frs
                    ON frs.peer_name = m.federation_source
                   AND frs.remote_id = SUBSTR(m.id, LENGTH(m.federation_source) + 6)
                  {where}
                 ORDER BY m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def clear_federation_receive_fence(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        remote_id: str,
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM federation_receive_state WHERE peer_name = :peer AND remote_id = :rid",
                {"peer": peer_name, "rid": remote_id},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def clear_federation_peer_cursors(
        self,
        tx: Transaction,
        *,
        peer_id: str,
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM federation_peer_cursors WHERE peer_id = :pid",
                {"pid": peer_id},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def delete_federated_archive_blob(
        self,
        tx: Transaction,
        *,
        local_id: str,
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM memory_archive WHERE id = :lid",
                {"lid": local_id},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def feed_query(self, tx, **kwargs):
        from mnemos.persistence.federation_journal import feed_query

        return await feed_query(self, tx, **kwargs)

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
        where = "WHERE m.federation_source IS NOT NULL"
        params: dict[str, Any] = {"limit": max(1, int(limit))}
        if after_id is not None:
            where += " AND m.id > :after_id"
            params["after_id"] = after_id
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id AS local_id, m.federation_source AS peer_name,
                       SUBSTR(m.id, LENGTH(m.federation_source) + 6) AS remote_id,
                       m.content_hash AS content_hash,
                       CASE WHEN me.memory_id IS NULL THEN 0 ELSE 1 END AS has_embedding
                  FROM memories m
                  LEFT JOIN memory_embeddings me ON me.memory_id = m.id
                  {where}
                 ORDER BY m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_source_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        query_parts = [_eligibility.eligible_for_federation("m", dialect=self._eligibility_dialect)]
        params: dict[str, Any] = {"limit": max(1, int(limit))}
        if after_id is not None:
            query_parts.append("m.id > :after_id")
            params["after_id"] = after_id
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                bind_names = []
                for index, value in enumerate(values):
                    name = f"{column}_{index}"
                    bind_names.append(f":{name}")
                    params[name] = value
                query_parts.append(f"m.{column} IN ({', '.join(bind_names)})")
        where_clause = " AND ".join(query_parts)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {where_clause}
                 ORDER BY m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_source_charon_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        query_parts = [_eligibility.eligible_for_federation_export("m", dialect=self._eligibility_dialect)]
        params: dict[str, Any] = {"limit": max(1, int(limit))}
        if after_id is not None:
            query_parts.append("m.id > :after_id")
            params["after_id"] = after_id
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                bind_names = []
                for index, value in enumerate(values):
                    name = f"{column}_{index}"
                    bind_names.append(f":{name}")
                    params[name] = value
                query_parts.append(f"m.{column} IN ({', '.join(bind_names)})")
        where_clause = " AND ".join(query_parts)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {where_clause}
                 ORDER BY m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        query_parts = [_eligibility.eligible_for_federation("m", dialect=self._eligibility_dialect)]
        params: dict[str, Any] = {"limit": max(1, int(limit))}
        if after_id is not None:
            query_parts.append("m.id > :after_id")
            params["after_id"] = after_id
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                bind_names = []
                for index, value in enumerate(values):
                    name = f"{column}_{index}"
                    bind_names.append(f":{name}")
                    params[name] = value
                query_parts.append(f"m.{column} IN ({', '.join(bind_names)})")
        where_clause = " AND ".join(query_parts)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id AS id, m.content_hash AS content_hash
                  FROM memories m
                 WHERE {where_clause}
                 ORDER BY m.id ASC
                 FETCH FIRST :limit ROWS ONLY
                """,
                params,
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def count_exportable_rows(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
    ) -> int:
        query_parts = [_eligibility.eligible_for_federation("m", dialect=self._eligibility_dialect)]
        params: dict[str, Any] = {}
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                bind_names = []
                for index, value in enumerate(values):
                    name = f"{column}_{index}"
                    bind_names.append(f":{name}")
                    params[name] = value
                query_parts.append(f"m.{column} IN ({', '.join(bind_names)})")
        where_clause = " AND ".join(query_parts)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, f"SELECT COUNT(*) FROM memories m WHERE {where_clause}", params)
            row = await _call(cursor.fetchone)
            return int((row[0] if row else 0) or 0)
        finally:
            await _call(cursor.close)

    async def redispatch_federation_journal(self, tx: Transaction, *, memory_ids: Sequence[str]) -> int:
        from mnemos.persistence.federation_journal import redispatch_memory_ids

        return await redispatch_memory_ids(tx, memory_ids)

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
        _ = prefer_compressed
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            from mnemos.core.config import federation_feed_include_private

            # World-read gate is opt-out on trusted feed servers. Keep the
            # original clause ORDER (right after federation_source) so the
            # default-mode SQL stays byte-identical to pre-flag behavior.
            # Trusted fleet peers set MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=1
            # to replicate the full corpus; the vault exclusion + loop-guard
            # below ALWAYS hold regardless of the flag.
            world_read = [] if federation_feed_include_private() else ["MOD(m.permission_mode, 10) >= 4"]
            where = [
                "m.federation_source IS NULL",
                *world_read,
                "m.deleted_at IS NULL",
                "m.archived_at IS NULL",
                "m.consolidated_into IS NULL",
                "(m.namespace IS NULL OR m.namespace <> :vault_ns)",
            ]
            # F07: explicit withdrawal branch — rows that USED TO BE
            # federated but have left the live feed (soft-delete /
            # archive / permission narrowed offsite). The vault
            # credential boundary is honored as an OUTER exclusion (NOT
            # a withdrawal trigger — vault rows stay excluded entirely
            # so a never-federated vault row can't leak as a withdrawal
            # signal). The trigger conditions are dead/archived (always)
            # plus the offsite-posture world-read flip.
            trigger = "m.deleted_at IS NOT NULL OR m.archived_at IS NOT NULL"
            if not federation_feed_include_private():
                trigger = f"{trigger} OR MOD(m.permission_mode, 10) < 4"
            withdrawal_where = [
                "m.federation_source IS NULL",
                "m.consolidated_into IS NULL",
                "(m.namespace IS NULL OR m.namespace <> :vault_ns)",
                f"({trigger})",
            ]
            params: dict[str, Any] = {"limit": limit, "vault_ns": VAULT_NAMESPACE}
            if since_updated is not None and since_id is not None:
                where.append("(m.updated > :upd OR (m.updated = :upd AND m.id > :since_id))")
                # Explicit TIMESTAMP_TZ bind to avoid thin-mode coercion to VARCHAR
                # which was causing infinite-loop pulls on an edge host (id < since_id).
                import oracledb

                upd_var = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                upd_var.setvalue(0, since_updated)
                params["upd"] = upd_var
                params["since_id"] = since_id
                withdrawal_where.append("(m.updated > :upd OR (m.updated = :upd AND m.id > :since_id))")
            if namespaces:
                ns_ph, ns_params = _in_placeholders(namespaces, "ns")
                where.append(f"m.namespace IN ({ns_ph})")
                params.update(ns_params)
                ns_ph_w, ns_params_w = _in_placeholders(namespaces, "nsw")
                withdrawal_where.append(f"m.namespace IN ({ns_ph_w})")
                params.update(ns_params_w)
            if categories:
                cat_ph, cat_params = _in_placeholders(categories, "cat")
                where.append(f"m.category IN ({cat_ph})")
                params.update(cat_params)
                cat_ph_w, cat_params_w = _in_placeholders(categories, "catw")
                withdrawal_where.append(f"m.category IN ({cat_ph_w})")
                params.update(cat_params_w)
            # v6.1 F-1.2: optional embedding + embedding_model literal columns.
            # See docs/v6.1-federation-embeddings-copy.md.
            embed_cols = ""
            if include_embedding:
                from mnemos.core.config import embed_http_model_override, get_settings as _gs

                try:
                    _http_model = embed_http_model_override()
                    _model = _http_model or (_gs().providers.inference_embed_model or "").strip() or "unknown"
                except Exception:
                    _model = "unknown"
                # Single-quote escape for embedded literal.
                _model_escaped = _model.replace("'", "''")
                embed_cols = f", m.embedding AS embedding, '{_model_escaped}' AS embedding_model"
            sql = (
                "SELECT * FROM ("
                # Live branch — emits a NULL `type` so receivers that branch on
                # `row["type"]` (sqlite / postgres / mysql / mariadb parity
                # consumers) treat it as a plain MemoryItem.
                "SELECT NULL AS type, m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.verbatim_content, m.owner_id, m.namespace, "
                "m.permission_mode, m.source_model, m.source_provider, "
                "m.source_session, m.source_agent, m.created, m.updated, "
                "m.archived_at" + embed_cols + " FROM memories m WHERE " + " AND ".join(where) + " "
                "UNION ALL "
                # F07: explicit withdrawal branch. The literal 'withdrawal' as
                # `type` is what makes `_feed_item_from_row` emit a
                # FederationWithdrawalEvent instead of falling through to the
                # live MemoryItem path with content=NULL (which would be a
                # garbage row on the receiver).
                "SELECT 'withdrawal' AS type, m.id, NULL AS content, NULL AS category, NULL AS subcategory, NULL AS metadata, "
                "NULL AS quality_rating, NULL AS verbatim_content, NULL AS owner_id, m.namespace, "
                "NULL AS permission_mode, NULL AS source_model, NULL AS source_provider, "
                "NULL AS source_session, NULL AS source_agent, m.created, m.updated AS updated, "
                "m.archived_at, NULL AS embedding, NULL AS embedding_model "
                "FROM memories m WHERE " + " AND ".join(withdrawal_where) + ") feed "
                "ORDER BY updated ASC, id ASC "
                "FETCH FIRST :limit ROWS ONLY"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            from mnemos.core.config import federation_feed_include_private

            # Mirrors feed_query: world-read gate opt-out, original order kept.
            world_read = [] if federation_feed_include_private() else ["MOD(m.permission_mode, 10) >= 4"]
            where = [
                "m.id = :id",
                "m.federation_source IS NULL",
                *world_read,
                "m.deleted_at IS NULL",
                "m.archived_at IS NULL",
                "m.consolidated_into IS NULL",
                "(m.namespace IS NULL OR m.namespace <> :vault_ns)",
            ]
            params: dict[str, Any] = {"id": memory_id, "vault_ns": VAULT_NAMESPACE}
            if namespaces:
                ns_ph, ns_params = _in_placeholders(namespaces, "ns")
                where.append(f"m.namespace IN ({ns_ph})")
                params.update(ns_params)
            if categories:
                cat_ph, cat_params = _in_placeholders(categories, "cat")
                where.append(f"m.category IN ({cat_ph})")
                params.update(cat_params)
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.verbatim_content, m.owner_id, m.namespace, "
                "m.permission_mode, m.source_model, m.source_provider, "
                "m.source_session, m.source_agent, m.created, m.updated, "
                "m.archived_at "
                "FROM memories m WHERE " + " AND ".join(where)
            )
            await _call(cursor.execute, sql, params)
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)


class OracleStateRepository(StateRepository):
    """Oracle key/value state repo — full CRUD over the ``state`` table."""

    async def get(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT key, value, TO_CHAR(updated) AS updated, version, owner_id, namespace
                  FROM state
                 WHERE owner_id = :owner_id
                   AND namespace = :namespace
                   AND key = :key
                   AND deleted_at IS NULL
                """,
                {"owner_id": owner_id, "namespace": namespace, "key": key},
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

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
        _ = expires_at  # TTL not yet modelled in the Oracle schema
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO state s
                USING (SELECT :owner_id AS owner_id, :namespace AS namespace,
                              :key AS key FROM dual) src
                   ON (s.owner_id = src.owner_id
                       AND s.namespace = src.namespace
                       AND s.key = src.key)
                WHEN MATCHED THEN UPDATE SET
                    value = :value,
                    updated = SYSTIMESTAMP,
                    version = s.version + 1,
                    deleted_at = NULL
                WHEN NOT MATCHED THEN INSERT (
                    owner_id, namespace, key, value, updated, version
                ) VALUES (
                    :owner_id, :namespace, :key, :value, SYSTIMESTAMP, 1
                )
                """,
                {
                    "owner_id": owner_id,
                    "namespace": namespace,
                    "key": key,
                    "value": value,
                },
            )
        finally:
            await _call(cursor.close)
        return await self.get(tx, key, owner_id=owner_id, namespace=namespace)

    async def delete(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE state
                   SET deleted_at = SYSTIMESTAMP
                 WHERE owner_id = :owner_id
                   AND namespace = :namespace
                   AND key = :key
                   AND deleted_at IS NULL
                """,
                {"owner_id": owner_id, "namespace": namespace, "key": key},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def list_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            if limit is None:
                await _call(
                    cursor.execute,
                    """
                    SELECT key, value, TO_CHAR(updated) AS updated, version, owner_id, namespace
                      FROM state
                     WHERE owner_id = :owner_id
                       AND namespace = :namespace
                       AND deleted_at IS NULL
                     ORDER BY key
                     OFFSET :offset ROWS
                    """,
                    {"owner_id": owner_id, "namespace": namespace, "offset": offset},
                )
            else:
                await _call(
                    cursor.execute,
                    """
                    SELECT key, value, TO_CHAR(updated) AS updated, version, owner_id, namespace
                      FROM state
                     WHERE owner_id = :owner_id
                       AND namespace = :namespace
                       AND deleted_at IS NULL
                     ORDER BY key
                     OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY
                    """,
                    {
                        "owner_id": owner_id,
                        "namespace": namespace,
                        "offset": offset,
                        "limit": limit,
                    },
                )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def delete_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE state
                   SET deleted_at = SYSTIMESTAMP
                 WHERE owner_id = :owner_id
                   AND namespace = :namespace
                   AND deleted_at IS NULL
                """,
                {"owner_id": owner_id, "namespace": namespace},
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)


class OracleNatsDispatchLogRepository(NatsDispatchLogRepository):
    """Oracle impl of :class:`NatsDispatchLogRepository` (item 9/12).

    Uses ``INSERT ... WHEN NOT MATCHED THEN INSERT`` is not available on
    Oracle for a single-table idempotent dedupe; the canonical pattern
    is a guarded INSERT that catches the unique-key violation and
    reports the conflict as ``rowcount == 0``. We rely on the primary
    key constraint on ``(event_id, subject)`` created by
    ``migrations_oracle/0013_nats_dispatch_log.sql`` (item 9 retcon
    from the legacy ``(id, subject, payload, published_at, acked_at)``
    shape) so concurrent redeliveries cannot both insert.

    The Db2 backend inherits this implementation via
    ``Db2Backend(OracleBackend)`` and the
    ``_Db2OraCompatMixin`` — see :class:`Db2NatsDispatchLogRepository`.
    """

    async def record_if_new(
        self,
        tx: Transaction,
        event_id: str,
        subject: str,
    ) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(
                    cursor.execute,
                    """
                    INSERT INTO nats_dispatch_log (event_id, subject)
                    VALUES (:event_id, :subject)
                    """,
                    {"event_id": event_id, "subject": subject},
                )
            except Exception as exc:
                if _is_unique_violation(exc):
                    return False
                raise
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)


class OracleKronosRepository(KronosRepository):
    """Bounded recall-series read for KRONOS over Oracle.

    Same two-stage contract as
    :class:`mnemos.persistence.sqlite.SqliteKronosRepository`: the read
    prefers the per-recall event log (``memory_recall_log``) -- one
    observation per recall, newest first -- and falls back to the
    per-memory counters on ``memories`` only when that table is absent
    or holds nothing for the window. The result reports which stage
    served it (``source``).

    Oracle dialect notes (read from sibling Oracle repository code):

    * named ``:name`` binds (the oracledb style every method in this
      module uses); the window bounds are ``:window_start`` /
      ``:window_end``, not ``:start`` / ``:end`` — ``START`` is an
      Oracle reserved word and a bind named after one fails with
      ORA-01745 (the same rename ``record_sync_lag`` needed);
    * timestamps are ``TIMESTAMP WITH TIME ZONE`` compared directly
      against aware-UTC ``datetime`` binds -- no ``TRUNC`` /
      ``AT TIME ZONE`` / string formatting wraps the columns, so the
      range predicate stays SARGable on ``recalled_at`` /
      ``last_recalled_at`` indexes;
    * the cap is ``FETCH FIRST :cap_plus_one ROWS ONLY`` with the cap
      computed in Python (Oracle binds in row-limit clauses are used
      elsewhere in this module);
    * the event-table probe catches only ORA-00942 ("table or view
      does not exist") and returns ``None`` so the caller falls back
      to counters; every other error propagates. An empty window in
      a present table also falls back, matching the ABC.
    * newest-first ordering is by the stored instant, tie-broken by
      row id -- no ``date_trunc`` bucketing in SQL; bucketing is the
      domain layer's job.

    Db2 inherits this implementation through
    :class:`mnemos.persistence.db2.Db2Backend` (Oracle compatibility
    mode rewrites ``TIMESTAMP WITH TIME ZONE`` to ``TIMESTAMP``,
    named binds to positional ``?``, and ``FROM dual`` to
    ``FROM SYSIBM.SYSDUMMY1``).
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(
                    cursor.execute,
                    "SELECT memory_id, recalled_at, 1 AS recall_count "
                    "FROM memory_recall_log "
                    "WHERE namespace = :namespace "
                    "AND recalled_at >= :window_start "
                    "AND recalled_at < :window_end "
                    "ORDER BY recalled_at DESC, id DESC "
                    "FETCH FIRST :cap_plus_one ROWS ONLY",
                    {
                        "namespace": namespace,
                        "window_start": start,
                        "window_end": end,
                        "cap_plus_one": cap + 1,
                    },
                )
            except Exception as exc:
                if "ORA-00942" not in str(exc):
                    raise
                return None
            return await _fetch_all_dicts(cursor) or None
        finally:
            await _call(cursor.close)

    async def _read_counter_rows(
        self, tx: Transaction, *, namespace: str, start: datetime, end: datetime, cap: int
    ) -> list[Row]:
        """The per-memory counter fallback, bounded identically.

        The COALESCE expression is fixed SQL text; only the window
        bounds and cap travel as bind values.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id AS memory_id, "
                "COALESCE(last_recalled_at, created) AS recalled_at, "
                "COALESCE(recall_count, 0) AS recall_count "
                "FROM memories "
                "WHERE namespace = :namespace "
                "AND deleted_at IS NULL "
                "AND COALESCE(recall_count, 0) > 0 "
                "AND COALESCE(last_recalled_at, created) IS NOT NULL "
                "AND COALESCE(last_recalled_at, created) >= :window_start "
                "AND COALESCE(last_recalled_at, created) < :window_end "
                "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC "
                "FETCH FIRST :cap_plus_one ROWS ONLY",
                {
                    "namespace": namespace,
                    "window_start": start,
                    "window_end": end,
                    "cap_plus_one": cap + 1,
                },
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


class OracleBackend(OracleAuditJournalMixin):
    """Oracle persistence facade backed by a python-oracledb async pool."""

    lock_dialect = "oracle"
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
    _supports_acl_persistence = True
    # Signed agent identity (V8-O08 J4): served by
    # OracleAgentIdentityRepository over the 0085 agent-identity tables,
    # advertised like every other storage capability. Db2 inherits this flag
    # and rebinds the repository instance to its own Db2 rendering.
    _supports_agent_identities_persistence = True
    _supports_source_intake_persistence = True
    _supports_retrieval_weight_persistence = True
    # PINAKES scheduler schedule store (``.schedule_store``), served by the
    # Oracle rendering in ``schedule_oracle``; Db2 inherits the flag and the
    # repository.
    _supports_schedule_store_persistence = True
    # Claim/send/finalize has not yet been verified against this engine.
    # Db2 inherits this fail-closed value.
    supports_webhooks = False
    supports_nats_dispatch_log = True  # backed by OracleNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  Oracle implements the queue predicate
    # against the inline memories.embedding column.
    supports_federation_local_embed = True

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False

    # Dialect-specific single-row liveness probe used by open()/ping().
    # Oracle (and the Db2 *compat* cursor, which translates DUAL->Db2) use
    # ``DUAL``; the Db2 *native* cursor rejects ``FROM DUAL`` outright, so
    # Db2BackendNative overrides this with ``SYSIBM.SYSDUMMY1``.
    _LIVENESS_PROBE_SQL = "SELECT 1 FROM DUAL"

    def __init__(self, pool: Any, settings: Any):
        self._pool = pool
        self._settings = settings
        self._closed = False
        self._schema_ensured = False
        self._memories_repo = OracleMemoryRepository()
        # Mirror the configured embedding width onto the memory repo so
        # callers asking the repository "how wide must a vector be?" get
        # the same answer the schema was sized at. Oracle applies no
        # client-side dimension guard (the VECTOR column is fixed at
        # CREATE TABLE time), so this slot is informational: ``None``
        # when the settings carry no width, and callers then resolve the
        # width from the live catalog. ``resolve_embedding_dim`` reads
        # ``settings.database.embedding_dim`` and falls back to the
        # environment's configured width (``MNEMOS_EMBEDDING_DIM``, else
        # the embedding model's width) — never a guess.
        try:
            self._memories_repo._expected_embedding_dim = int(resolve_embedding_dim(settings))
        except (TypeError, ValueError):
            self._memories_repo._expected_embedding_dim = None
        self._kg_triples_repo = OracleKGRepository()
        self._memory_versions_repo = OracleVersionRepository()
        self._memory_branches_repo = OracleBranchRepository()
        self._memories_repo._supersession_versions = self._memory_versions_repo
        self._memories_repo._supersession_branches = self._memory_branches_repo
        self._compression_repo = OracleCompressionRepository()
        self._compression_queue_repo = OracleCompressionQueueRepository()
        self._morpheus_repo = OracleMorpheusRepository()
        self._nats_dispatch_log_repo = OracleNatsDispatchLogRepository()
        self._webhooks_repo = OracleWebhookRepository()
        self._consultations_audit_repo = OracleConsultationAuditRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories_repo)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._export_snapshots = ExportSnapshotAdapter()
        self._pinakes_records = CompiledRecordAdapter()
        self._memories_repo._source_records = self._pinakes_records
        self._model_registry_repo = OracleModelRegistryRepository()
        self._oauth_repo = OracleOAuthRepository()
        self._sessions_repo = OracleSessionsRepository()
        self._source_intake = OracleSourceIntakeRepository(self._pool)
        # Opt-in per engine: a subclass that opts out (Db2) must not be handed
        # an Oracle repository wired to its own pool.
        self._retrieval_weights_repo = (
            OracleRetrievalWeightRepository(self._pool, default_weight=self._retrieval_weight_default())
            if self._supports_retrieval_weight_persistence
            else None
        )
        # Db2 inherits the Oracle facade and swaps in its native rendering.
        self._schedule_store = (
            (
                Db2ScheduleStoreRepository(self._pool)
                if not self._supports_retrieval_weight_persistence
                else OracleScheduleStoreRepository(self._pool)
            )
            if self._supports_schedule_store_persistence
            else None
        )
        self._consultations_repo = OracleConsultationsRepository()
        self._federation_repo = OracleFederationRepository(self)
        self._state_kv_repo = OracleStateRepository()
        self._replica_consistency_repo = UnsupportedReplicaConsistencyRepository()
        self._audit_chain_repo = OracleAuditChainRepository()
        self._pinakes_records._audit_chain = self._audit_chain_repo
        self._admin_lifecycle._source_records = self._pinakes_records
        self._acl_repo = OracleAclRepository()
        self._kronos_repo = OracleKronosRepository()
        self._agent_identities_repo = OracleAgentIdentityRepository(self._pool)
        self._retention = OracleRetentionRepository(self)

    @property
    def settings(self) -> Any:
        return self._settings

    @property
    def pool(self) -> Any:
        return self._pool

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
        return set(FULL_STORAGE_CAPABILITY_DETAILS) | {RETRIEVAL_WEIGHT_CAPABILITY}

    async def embedding_column_dim(self, tx: Transaction | None = None) -> int | None:
        """Facade exposure of the repository ABC method.

        The F-6 startup contract (``verify_startup_embedding_contract``)
        asks the *backend* for the live column width; when called without a
        transaction it acquires its own connection. Inherited by Db2, which
        overrides nothing here because its repository read already handles
        the Db2 catalog (``SYSCAT.COLUMNS``).
        """
        if tx is not None:
            return await self._memories_repo.embedding_column_dim(tx)
        if self._pool is None:
            return None
        async with self._pool.acquire() as conn:
            from mnemos.persistence.schema import read_oracle_embedding_column_dim

            return await read_oracle_embedding_column_dim(conn)

    @asynccontextmanager
    async def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncIterator[Transaction]:
        """Open a transaction, optionally pinning isolation and read-only mode.

        Oracle's isolation vocabulary is deliberately narrower than the SQL
        standard's: it offers READ COMMITTED and SERIALIZABLE, and has no
        REPEATABLE READ keyword at all. What it *does* have is
        ``SET TRANSACTION READ ONLY``, which pins every statement in the
        transaction to one SCN -- statement-set read consistency, which is
        precisely the guarantee REPEATABLE READ names on the other backends.

        So ``repeatable_read`` maps to READ ONLY when the caller asked for
        read-only (the export's case) and to SERIALIZABLE otherwise, since a
        read-write transaction needing repeatable reads on Oracle must use
        SERIALIZABLE. Neither is a downgrade.

        ``SET TRANSACTION`` must be the FIRST statement of the transaction,
        so it is issued before anything else touches the connection.
        """
        if isolation not in (None, "read_committed", "repeatable_read", "serializable"):
            raise ValueError(f"unsupported isolation level for Oracle: {isolation!r}")
        async with self._pool.acquire() as conn:
            if isolation is not None or readonly:
                if readonly:
                    stmt = "SET TRANSACTION READ ONLY"
                elif isolation == "read_committed":
                    stmt = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
                elif isolation == "serializable":
                    stmt = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                elif isolation == "repeatable_read":
                    stmt = "SET TRANSACTION READ ONLY" if readonly else "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
                elif isolation is None:
                    stmt = "SET TRANSACTION READ ONLY"
                else:
                    raise ValueError(f"unsupported isolation level for Oracle: {isolation!r}")
                cursor = await _call(conn.cursor)
                try:
                    await _call(cursor.execute, stmt)
                finally:
                    await _call(cursor.close)
            tx = _OracleTransaction(conn)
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
        # SYSTIMESTAMP is the DB host's clock WITH a timezone offset;
        # CURRENT_TIMESTAMP would be the session timezone and SYSDATE has no
        # sub-second precision. Normalise to UTC so the anchor is comparable
        # regardless of where the database sits.
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, "SELECT SYSTIMESTAMP FROM dual")
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        raw = row[0] if row else None
        if isinstance(raw, datetime):
            return raw.astimezone(timezone.utc) if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
        parsed = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)

    async def insert_pantheon_routing_audit(
        self,
        tx: Transaction,
        record: Mapping[str, Any],
    ) -> None:
        conn = _conn_from_tx(tx)
        cursor = conn.cursor()
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO pantheon_routing_audit
                       (request_id, tenant_user_id, alias_or_model, resolved_to, outcome,
                        latency_ms, tokens_in, tokens_out, cost_usd, error_class, payload)
                VALUES (:request_id, :tenant_user_id, :alias_or_model, :resolved_to, :outcome,
                        :latency_ms, :tokens_in, :tokens_out, :cost_usd, :error_class, :payload)
                """,
                {
                    "request_id": record.get("request_id"),
                    "tenant_user_id": record.get("tenant_user_id"),
                    "alias_or_model": record.get("alias_or_model"),
                    "resolved_to": record.get("resolved_to"),
                    "outcome": record.get("outcome"),
                    "latency_ms": record.get("latency_ms"),
                    "tokens_in": record.get("tokens_in"),
                    "tokens_out": record.get("tokens_out"),
                    "cost_usd": record.get("cost_usd"),
                    "error_class": record.get("error_class"),
                    "payload": record.get("payload_json"),
                },
            )
        finally:
            await _call(cursor.close)

    async def record_usage_ledger(
        self,
        tx: Transaction,
        record: Any,
    ) -> Any:
        """Record model-token usage (KNEMON MVP step 5 — Oracle backend).

        Mirrors the Postgres recorder. est_cost_usd is computed server-side
        from ``model_registry`` (reasoning tokens fall back to the output
        rate, as Oracle ``model_registry`` has no reasoning-cost column).
        When the model is absent from the registry, log price drift and
        default the cost to 0 so the usage row is still recorded (fail-open
        on price, never lose the usage record). Oracle has no
        ``INSERT ... SELECT ... RETURNING`` so the cost is a scalar subquery
        in ``VALUES`` and id/cost come back via ``RETURNING ... INTO``.
        """
        import oracledb
        from decimal import Decimal

        from mnemos.persistence.base import UsageLedgerResult

        def _is_missing_table(exc: BaseException) -> bool:
            return "ORA-00942" in str(exc)

        def _scalar(var: Any) -> Any:
            value = var.getvalue()
            if isinstance(value, (list, tuple)):
                return value[0] if value else None
            return value

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            auth_method = "api"
            try:
                await _call(
                    cursor.execute,
                    """
                    SELECT auth_method
                    FROM subscription_plans
                    WHERE provider = :provider
                      AND plan_name = :plan_name
                      AND effective_from <= TRUNC(SYSTIMESTAMP)
                      AND (effective_until IS NULL OR effective_until >= TRUNC(SYSTIMESTAMP))
                    """,
                    {"provider": record.provider, "plan_name": record.tier},
                )
                row = await _call(cursor.fetchone)
                if row:
                    auth_method = str(row[0]).lower()
            except Exception as exc:
                if not _is_missing_table(exc):
                    raise

            rid = cursor.var(oracledb.DB_TYPE_NUMBER)
            rcost = cursor.var(oracledb.DB_TYPE_NUMBER)
            params = {
                "provider": record.provider,
                "model": record.model,
                "task_kind": record.task_kind,
                "tokens_in": record.tokens_in,
                "tokens_out": record.tokens_out,
                "tokens_reasoning": record.tokens_reasoning,
                "latency_ms": record.latency_ms,
                "outcome": record.outcome,
                "caller_subsystem": record.caller_subsystem,
                "tier": record.tier,
                "session_id": record.session_id,
                "request_count": record.request_count,
                "plan_window_id": record.plan_window_id,
                "path_kind": record.path_kind or "api",
                "subscription_amortized": 1 if auth_method == "subscription" else 0,
                "rid": rid,
                "rcost": rcost,
            }
            if auth_method == "subscription":
                await _call(
                    cursor.execute,
                    """
                INSERT INTO usage_ledger (
                    provider, model, task_kind, tokens_in, tokens_out,
                    tokens_reasoning, est_cost_usd, latency_ms, outcome,
                    caller_subsystem, tier, session_id, request_count,
                    plan_window_id, path_kind, subscription_amortized
                )
                VALUES (
                    :provider, :model, :task_kind, :tokens_in, :tokens_out,
                    :tokens_reasoning, 0, :latency_ms, :outcome,
                    :caller_subsystem, :tier, :session_id, :request_count,
                    :plan_window_id, :path_kind, :subscription_amortized
                )
                RETURNING id, est_cost_usd INTO :rid, :rcost
                """,
                    params,
                )
            elif record.est_cost_usd is not None:
                params["est_cost_usd"] = Decimal(str(record.est_cost_usd))
                await _call(
                    cursor.execute,
                    """
                INSERT INTO usage_ledger (
                    provider, model, task_kind, tokens_in, tokens_out,
                    tokens_reasoning, est_cost_usd, latency_ms, outcome,
                    caller_subsystem, tier, session_id, request_count,
                    plan_window_id, path_kind, subscription_amortized
                )
                VALUES (
                    :provider, :model, :task_kind, :tokens_in, :tokens_out,
                    :tokens_reasoning, :est_cost_usd, :latency_ms, :outcome,
                    :caller_subsystem, :tier, :session_id, :request_count,
                    :plan_window_id, :path_kind, :subscription_amortized
                )
                RETURNING id, est_cost_usd INTO :rid, :rcost
                """,
                    params,
                )
            else:
                try:
                    await _call(
                        cursor.execute,
                        """
                    INSERT INTO usage_ledger (
                        provider, model, task_kind, tokens_in, tokens_out,
                        tokens_reasoning, est_cost_usd, latency_ms, outcome,
                        caller_subsystem, tier, session_id, request_count,
                        plan_window_id, path_kind, subscription_amortized
                    )
                    VALUES (
                        :provider, :model, :task_kind, :tokens_in, :tokens_out,
                        :tokens_reasoning,
                        NVL((
                            SELECT (:tokens_in * NVL(input_cost_per_mtok, 0)
                                  + :tokens_out * NVL(output_cost_per_mtok, 0)
                                  + :tokens_reasoning * NVL(output_cost_per_mtok, 0))
                                  / 1000000
                            FROM model_registry
                            WHERE provider = :provider AND model_id = :model
                        ), 0),
                        :latency_ms, :outcome, :caller_subsystem, :tier,
                        :session_id, :request_count, :plan_window_id,
                        :path_kind, :subscription_amortized
                    )
                    RETURNING id, est_cost_usd INTO :rid, :rcost
                    """,
                        params,
                    )
                except Exception as exc:
                    if not _is_missing_table(exc):
                        raise
                    _LOG.warning(
                        "usage_ledger model_registry table missing for provider=%s model=%s; recording est_cost_usd=0",
                        record.provider,
                        record.model,
                    )
                    await _call(
                        cursor.execute,
                        """
                    INSERT INTO usage_ledger (
                        provider, model, task_kind, tokens_in, tokens_out,
                        tokens_reasoning, est_cost_usd, latency_ms, outcome,
                        caller_subsystem, tier, session_id, request_count,
                        plan_window_id, path_kind, subscription_amortized
                    )
                    VALUES (
                        :provider, :model, :task_kind, :tokens_in, :tokens_out,
                        :tokens_reasoning, 0, :latency_ms, :outcome,
                        :caller_subsystem, :tier, :session_id, :request_count,
                        :plan_window_id, :path_kind, :subscription_amortized
                    )
                    RETURNING id, est_cost_usd INTO :rid, :rcost
                    """,
                        params,
                    )
            if auth_method != "subscription" and _scalar(rcost) == 0:
                _LOG.warning(
                    "usage_ledger model_registry price missing for provider=%s model=%s; recording est_cost_usd=0",
                    record.provider,
                    record.model,
                )
        finally:
            await _call(cursor.close)

        new_id = _scalar(rid)
        cost = _scalar(rcost)
        return UsageLedgerResult(
            id=int(new_id),
            est_cost_usd=Decimal(str(cost)) if cost is not None else Decimal("0"),
        )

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO oauth_tokens
                  (token, user_id, provider, scopes, expires_at, refresh_token, created_at, last_used_at)
                VALUES (:token, :user_id, :provider, :scopes, :expires_at, :refresh_token, SYSTIMESTAMP, NULL)
                """,
                {
                    "token": _raw_token(token),
                    "user_id": user_id,
                    "provider": provider,
                    "scopes": _json_text(scopes, []),
                    "expires_at": _ts_for_oracle(expires_at),
                    "refresh_token": refresh_token,
                },
            )
        finally:
            await _call(cursor.close)
        row = await self.lookup_oauth_token(tx, token=token, touch=False)
        assert row is not None
        return row

    async def lookup_oauth_token(self, tx: Transaction, *, token: str | bytes, touch: bool = True) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        raw = _raw_token(token)
        try:
            if touch:
                await _call(
                    cursor.execute,
                    "UPDATE oauth_tokens SET last_used_at = SYSTIMESTAMP WHERE token = :token",
                    {"token": raw},
                )
            await _call(
                cursor.execute,
                """
                SELECT token, user_id, provider, scopes, expires_at, refresh_token, created_at, last_used_at
                FROM oauth_tokens
                WHERE token = :token
                """,
                {"token": raw},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return self._normalize_oauth_token_row(row)
        finally:
            await _call(cursor.close)

    async def revoke_oauth_token(self, tx: Transaction, *, token: str | bytes) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, "DELETE FROM oauth_tokens WHERE token = :token", {"token": _raw_token(token)})
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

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
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO oauth_state (state, provider, csrf_token, return_url, created_at, expires_at)
                VALUES (:state, :provider, :csrf_token, :return_url, SYSTIMESTAMP, :expires_at)
                """,
                {
                    "state": _raw_token(state),
                    "provider": provider,
                    "csrf_token": csrf_token,
                    "return_url": return_url,
                    "expires_at": _ts_for_oracle(expires_at),
                },
            )
        finally:
            await _call(cursor.close)
        row = await self._fetch_oauth_state(tx, state=state)
        assert row is not None
        return row

    async def redeem_oauth_state(self, tx: Transaction, *, state: str | bytes) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        raw = _raw_token(state)
        try:
            await _call(
                cursor.execute,
                """
                SELECT state, provider, csrf_token, return_url, created_at, expires_at
                FROM oauth_state
                WHERE state = :state AND expires_at > SYSTIMESTAMP
                """,
                {"state": raw},
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            await _call(cursor.execute, "DELETE FROM oauth_state WHERE state = :state", {"state": raw})
            return self._normalize_oauth_state_row(row)
        finally:
            await _call(cursor.close)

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
        sid_raw = _uuid_to_raw(sid)
        assert sid_raw is not None
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO sessions (id, session_id, user_id, started_at, last_active_at, expires_at, metadata)
                VALUES (:id, :session_id, :user_id, SYSTIMESTAMP, SYSTIMESTAMP, :expires_at, :metadata)
                """,
                {
                    "id": str(uuid.UUID(bytes=sid_raw)),
                    "session_id": sid_raw,
                    "user_id": user_id,
                    "expires_at": _ts_for_oracle(expires_at),
                    "metadata": _json_text(metadata, {}),
                },
            )
        finally:
            await _call(cursor.close)
        row = await self.lookup_session(tx, session_id=sid)
        assert row is not None
        return row

    async def lookup_session(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT session_id, user_id, started_at, last_active_at, expires_at, metadata
                FROM sessions
                WHERE session_id = :session_id AND expires_at > SYSTIMESTAMP
                """,
                {"session_id": _uuid_to_raw(session_id)},
            )
            return self._normalize_session_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def update_session_active(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE sessions SET last_active_at = SYSTIMESTAMP WHERE session_id = :session_id",
                {"session_id": _uuid_to_raw(session_id)},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def expire_session(self, tx: Transaction, *, session_id: str | bytes | uuid.UUID) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE sessions SET expires_at = SYSTIMESTAMP WHERE session_id = :session_id",
                {"session_id": _uuid_to_raw(session_id)},
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def log_session_event(
        self,
        tx: Transaction,
        *,
        session_id: str | bytes | uuid.UUID,
        event_kind: str,
        payload: dict[str, Any] | None = None,
    ) -> Row:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            rid = cursor.var(int)
            await _call(
                cursor.execute,
                """
                INSERT INTO session_logs (session_id, event_kind, payload, ts)
                VALUES (:session_id, :event_kind, :payload, SYSTIMESTAMP)
                RETURNING id INTO :id
                """,
                {
                    "session_id": _uuid_to_raw(session_id),
                    "event_kind": event_kind,
                    "payload": _json_text(payload, {}),
                    "id": rid,
                },
            )
            new_id = rid.getvalue()
            if isinstance(new_id, (list, tuple)):
                new_id = new_id[0]
            await _call(
                cursor.execute,
                "SELECT id, session_id, event_kind, payload, ts FROM session_logs WHERE id = :id",
                {"id": new_id},
            )
            return self._normalize_session_log_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))  # type: ignore[return-value]
        finally:
            await _call(cursor.close)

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
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO consultations (id, user_id, prompt, task_type, "mode", status, created_at, completed_at)
                VALUES (:id, :user_id, :prompt, :task_type, :mode_val, :status, SYSTIMESTAMP, NULL)
                """,
                {
                    "id": _uuid_to_raw(cid),
                    "user_id": user_id,
                    "prompt": prompt,
                    "task_type": task_type,
                    "mode_val": mode,
                    "status": status,
                },
            )
        finally:
            await _call(cursor.close)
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
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            rid = cursor.var(int)
            await _call(
                cursor.execute,
                """
                INSERT INTO consultation_responses
                  (consultation_id, provider, model_id, response, final_score,
                   tokens_in, tokens_out, latency_ms, created_at)
                VALUES (:consultation_id, :provider, :model_id, :response, :final_score,
                        :tokens_in, :tokens_out, :latency_ms, SYSTIMESTAMP)
                RETURNING id INTO :id
                """,
                {
                    "consultation_id": _uuid_to_raw(consultation_id),
                    "provider": provider,
                    "model_id": model_id,
                    "response": response,
                    "final_score": final_score,
                    "tokens_in": tokens_in,
                    "tokens_out": tokens_out,
                    "latency_ms": latency_ms,
                    "id": rid,
                },
            )
            new_id = rid.getvalue()
            if isinstance(new_id, (list, tuple)):
                new_id = new_id[0]
            await _call(cursor.execute, "SELECT * FROM consultation_responses WHERE id = :id", {"id": new_id})
            return self._normalize_consultation_response_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))  # type: ignore[return-value]
        finally:
            await _call(cursor.close)

    async def fetch_consultation(self, tx: Transaction, *, consultation_id: str | bytes | uuid.UUID) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, user_id, prompt, task_type, "mode", status, created_at, completed_at
                FROM consultations
                WHERE id = :id
                """,
                {"id": _uuid_to_raw(consultation_id)},
            )
            row = self._normalize_consultation_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
            if row is None:
                return None
            row["responses"] = await self._fetch_consultation_responses(tx, consultation_id=consultation_id)
            return row
        finally:
            await _call(cursor.close)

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
        params: dict[str, Any] = {"limit": int(limit), "offset": int(offset)}
        if user_id is not None:
            where.append("user_id = :user_id")
            params["user_id"] = user_id
        if status is not None:
            where.append("status = :status")
            params["status"] = status
        sql = 'SELECT id, user_id, prompt, task_type, "mode", status, created_at, completed_at FROM consultations'
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY"
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, sql, params)
            return [self._normalize_consultation_row(row) for row in await _fetch_all_dicts(cursor)]  # type: ignore[list-item]
        finally:
            await _call(cursor.close)

    async def _fetch_oauth_state(self, tx: Transaction, *, state: str | bytes) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT state, provider, csrf_token, return_url, created_at, expires_at FROM oauth_state WHERE state = :state",
                {"state": _raw_token(state)},
            )
            return self._normalize_oauth_state_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def _fetch_consultation_responses(
        self, tx: Transaction, *, consultation_id: str | bytes | uuid.UUID
    ) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, consultation_id, provider, model_id, response, final_score,
                       tokens_in, tokens_out, latency_ms, created_at
                FROM consultation_responses
                WHERE consultation_id = :consultation_id
                ORDER BY id
                """,
                {"consultation_id": _uuid_to_raw(consultation_id)},
            )
            return [self._normalize_consultation_response_row(row) for row in await _fetch_all_dicts(cursor)]  # type: ignore[list-item]
        finally:
            await _call(cursor.close)

    @staticmethod
    def _normalize_oauth_token_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["token"] = _raw_token_text(out.get("token"))
        out["scopes"] = _json_value(out.get("scopes"), [])
        return out

    @staticmethod
    def _normalize_oauth_state_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["state"] = _raw_token_text(out.get("state"))
        return out

    @staticmethod
    def _normalize_session_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["session_id"] = _raw_to_uuid(out.get("session_id"))
        out["metadata"] = _json_value(out.get("metadata"), {})
        return out

    @staticmethod
    def _normalize_session_log_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["session_id"] = _raw_to_uuid(out.get("session_id"))
        out["payload"] = _json_value(out.get("payload"), {})
        return out

    @staticmethod
    def _normalize_consultation_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["id"] = _raw_to_uuid(out.get("id"))
        return out

    @staticmethod
    def _normalize_consultation_response_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["consultation_id"] = _raw_to_uuid(out.get("consultation_id"))
        return out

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
    def export_snapshots(self) -> ExportSnapshotRepository:
        """Resumable MPF v0.3 export snapshots (CROSS-T29)."""
        return self._export_snapshots

    @property
    def pinakes_records(self) -> CompiledRecordRepository:
        """PINAKES compiled-record storage contract (ID_EGO_ARCHITECTURE section 3)."""
        return self._pinakes_records

    @property
    def consultations_audit(self) -> ConsultationAuditRepository:
        return self._consultations_audit_repo

    @property
    def model_registry(self) -> ModelRegistryRepository:
        """The model-registry contract, implemented on the Oracle phase-2 shape.

        See :mod:`mnemos.persistence.oracle_model_registry`; the write path it
        shares with :class:`OracleConsultationAuditRepository` keeps the
        legacy sync behaviour identical.
        """
        return self._model_registry_repo

    @property
    def agent_identities(self) -> AgentIdentityRepository:
        """Signed agent identity and replay-nonce persistence (V8-O08 J4).

        See :mod:`mnemos.persistence.oracle_agent_identity`; the tables come
        from ``migrations_oracle/0085_agent_identities.sql``. Db2 inherits
        this accessor and rebinds the instance to its own Db2 rendering.
        """
        return self._agent_identities_repo

    @property
    def source_intake(self) -> SourceIntakeRepository:
        return self._source_intake

    @property
    def schedule_store(self) -> ScheduleStoreRepository:
        """PINAKES scheduler schedule store (run history, token ledger,
        due-window claims and bounded audit trail)."""
        if not self._supports_schedule_store_persistence:
            raise AttributeError("schedule_store is not supported by this backend")
        return self._schedule_store

    def _retrieval_weight_default(self) -> str:
        rw_settings = getattr(self._settings, "retrieval_weight", None)
        configured = getattr(rw_settings, "default_weight", None)
        return "1.0000" if configured is None else str(configured)

    @property
    def retrieval_weights(self) -> RetrievalWeightRepository:
        """Signed retrieval-weight transitions stored by Oracle.

        Engines that opt out via ``_supports_retrieval_weight_persistence =
        False`` (Db2) raise ``AttributeError`` so ``hasattr`` reports the
        accessor absent and ``require_retrieval_weights`` raises the
        503-mapped ``BackendCapabilityMissing``.
        """
        if not self._supports_retrieval_weight_persistence:
            raise AttributeError("retrieval_weights is not supported by this backend")
        assert self._retrieval_weights_repo is not None
        return self._retrieval_weights_repo

    @property
    def oauth(self) -> OAuthRepository:
        return self._oauth_repo

    @property
    def sessions(self) -> SessionsRepository:
        return self._sessions_repo

    @property
    def consultations(self) -> ConsultationsRepository:
        return self._consultations_repo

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
    def audit_chain(self) -> AuditChainRepository:
        return self._audit_chain_repo

    @property
    def acl(self) -> AclRepository:
        return self._acl_repo

    @property
    def kronos_series(self) -> KronosRepository:
        """KRONOS bounded recall-series repository."""
        return self._kronos_repo

    async def recall_series(
        self,
        *,
        namespace: str,
        since: datetime,
        until: datetime,
        limit: int = DEFAULT_RECALL_SERIES_LIMIT,
    ) -> RecallSeries:
        """Facade exposure of the KRONOS recall-series ABC (own read tx)."""
        async with self.transactional(readonly=True) as tx:
            return await self._kronos_repo.recall_series(tx, namespace=namespace, since=since, until=until, limit=limit)

    async def ping(self) -> bool:
        try:
            async with self._pool.acquire() as conn:
                cursor = await _call(conn.cursor)
                try:
                    await _call(cursor.execute, self._LIVENESS_PROBE_SQL)
                    await _call(cursor.fetchone)
                finally:
                    await _call(cursor.close)
            return True
        except Exception:
            return False

    async def fetch_category_decay_rows(self, tx: Transaction) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT category, half_life_days, decay_kind, floor FROM memory_category_decay",
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def upsert_category_decay(
        self,
        tx: Transaction,
        *,
        category: str,
        half_life_days: float,
        decay_kind: str,
        floor: float,
    ) -> None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO memory_category_decay tgt
                USING (SELECT :category AS category FROM dual) src
                ON (tgt.category = src.category)
                WHEN MATCHED THEN UPDATE SET
                    half_life_days = :half_life_days,
                    decay_kind = :decay_kind,
                    floor = :floor
                WHEN NOT MATCHED THEN
                    INSERT (category, half_life_days, decay_kind, floor)
                    VALUES (:category, :half_life_days, :decay_kind, :floor)
                """,
                {
                    "category": category,
                    "half_life_days": half_life_days,
                    "decay_kind": decay_kind,
                    "floor": floor,
                },
            )
        finally:
            await _call(cursor.close)

    async def open_existing(self) -> None:
        """Open without creating or upgrading the schema, for reports and maintenance."""
        self._schema_ensured = True
        await self.open()

    async def open(self) -> None:
        """Lifecycle hook — self-provisions schema and validates checkout.

        Per Oracle eng review O9 / R3: ``lifecycle._build_oracle_backend``
        and ``lifecycle._build_db2_backend`` both call ``backend.open()``
        immediately after construction so the production-posture knobs
        added in ``create_oracle_pool`` (statement_cache_size,
        session_callback, NLS pinning, optional PDB switch) are
        validated at startup rather than first-use. Idempotent. The
        Db2 subclass extends this with its own
        ``DB2_VECTOR_INDEXING`` registry probe.

        Implementation note: oracledb's async pool defers physical
        connect until ``acquire()``, so this hook performs a cheap
        round-trip (``SELECT 1 FROM DUAL``) to surface auth / NLS /
        PDB failures before the first request hits the pool.
        """
        if self._closed:
            return
        if self._pool is None:
            return
        if not self._schema_ensured:
            await self.ensure_schema()
        try:
            async with self._pool.acquire() as conn:
                cursor = await _call(conn.cursor)
                try:
                    await _call(cursor.execute, self._LIVENESS_PROBE_SQL)
                    await _call(cursor.fetchone)
                finally:
                    await _call(cursor.close)
        except Exception as exc:
            _LOG.warning(
                "OracleBackend.open probe failed (%s); backend remains open but first acquire() may also fail.",
                exc,
            )

    async def ensure_schema(self) -> None:
        """Create or upgrade the configured Oracle schema idempotently."""
        if self._closed or self._pool is None:
            return
        await ensure_oracle_schema(self._pool, self._settings)
        await ensure_oracle_lock_schema(self._pool)
        await ensure_dbapi_identity_lock_schema(self._pool, dialect="oracle")
        await report_repeated_version_numbers(self._pool, _call)
        from mnemos.persistence.version_snapshot import backfill_initial_versions

        await backfill_initial_versions(self)
        self._schema_ensured = True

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

        return MCPAuditWriter(self, "oracle")


__all__ = [
    "OracleAuditChainRepository",
    "OracleAuditJournalMixin",
    "OracleBackend",
    "OracleBranchRepository",
    "OracleCompressionRepository",
    "OracleCompressionQueueRepository",
    "OracleConsultationAuditRepository",
    "OracleFederationRepository",
    "OracleKGRepository",
    "OracleMemoryRepository",
    "OracleStateRepository",
    "OracleVersionRepository",
    "OracleWebhookRepository",
    "create_oracle_pool",
    "_validate_and_format_vector",
]
from .oracle_webhooks import OracleWebhookRepository

from .oracle_webhooks import (
    oracle_webhook_delivery_select_clause,  # noqa: F401
    _oracle_out_scalar,  # noqa: F401
    _oracle_webhook_datetime,  # noqa: F401
    _oracle_webhook_cursor_instant,  # noqa: F401
    _oracle_webhook_json_events,  # noqa: F401
    _oracle_webhook_subscription,  # noqa: F401
    _oracle_webhook_delivery,  # noqa: F401
    _oracle_webhook_claim,  # noqa: F401
    _in_placeholders,  # noqa: F401
)
