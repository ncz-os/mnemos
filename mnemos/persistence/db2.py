"""IBM Db2 12.1.x persistence backend for MNEMOS.

Piggybacks on the Oracle backend's SQL via Db2's Oracle Compatibility
Mode (``DB2_COMPATIBILITY_VECTOR=ORA`` or container env
``ENABLE_ORACLE_COMPATIBILITY=true``).

The ``_Db2AsyncConnectionPool`` wraps the sync ``ibm_db_dbi`` driver
with ``asyncio.to_thread`` so the connection surface matches the
async ``oracledb`` pool shape consumed by ``OracleBackend``. The
``ibm_db_dbi`` import is deferred to first ``_open()`` so this module
imports cleanly on hosts without the driver installed.

References:
- IBM Db2 12.1.x VECTOR docs: https://www.ibm.com/docs/en/db2/12.1.x?topic=list-vector-values
- VECTOR_DISTANCE function: https://www.ibm.com/docs/en/db2/12.1.x?topic=functions-vector-distance
- Oracle compat mode: https://www.ibm.com/docs/en/db2/12.1?topic=compatibility-oracle-application-development
- DiskANN vector index: https://www.ibm.com/docs/en/db2/12.1?topic=indexes-vector
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import re
import uuid
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache, wraps
from typing import Any, AsyncIterator
from urllib.parse import unquote, urlparse

from mnemos.core.identity_sql import identity_comparison as _identity_match
from mnemos.persistence.base import require_one_per_number
from mnemos.persistence.oracle import _only
from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.persistence.branch_log import LOG_COLUMNS, branch_commit_ids, checked_branch_heads, commits_in_walk_order
from mnemos.persistence.deletion_log import CONTENT_NOT_RECORDED, record_direct_deletion
from mnemos.persistence.identity_lock import ensure_dbapi_identity_lock_schema, lock_memory_identities
from mnemos.core import eligibility as _eligibility
from mnemos.core.config import db2_text_search_override, db2_vector_index_override
from mnemos.core import webhook_constants
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_recall_text
from mnemos.persistence.memory_references import (
    prepare_direct_removal,
    release_attached_graph_rows,
    rollback_source,
    vault_designated_run_ids,
)
from mnemos.persistence.pinakes_source_impact import track_source_mutation
from mnemos.persistence.oracle import (
    OracleAclRepository,
    OracleAuditChainRepository,
    OracleBackend,
    OracleBranchRepository,
    OracleCompressionRepository,
    OracleConsultationAuditRepository,
    OracleConsultationsRepository,
    OracleFederationRepository,
    OracleKGRepository,
    OracleKronosRepository,
    OracleMemoryRepository,
    OracleMorpheusRepository,
    OracleNatsDispatchLogRepository,
    OracleOAuthRepository,
    OracleSessionsRepository,
    OracleStateRepository,
    OracleVersionRepository,
    OracleWebhookRepository,
    _OracleTransaction,
    _call,
    _conn_from_tx,
    _content_hash,
    _fetch_all_dicts,
    _identity_in,
    _json_list_text,
    _is_unique_violation,
    _json_text,
    _json_value,
    _oracle_webhook_subscription,
    _raw_to_uuid,
    _raw_token,
    _raw_token_text,
    _render_visibility as _render_oracle_visibility,
    _row_to_dict,
    _ts_for_oracle,
    _uuid_to_raw,
    _validate_and_format_vector,
)
from mnemos.persistence.source_intake_oracle import Db2SourceIntakeRepository
from mnemos.persistence.base import (
    AgentIdentityRepository,
    IsolationLevel,
    ModelRegistryRepository,
    peer_flag_is_true as _peer_flag,
    Transaction,
)
from mnemos.persistence.base import (
    AUDIT_KEY_WIDTH,
    audit_key_bytes,
    memory_id_audit_key,
)
from mnemos.persistence.admin_lifecycle import AdminLifecycleRepository
from mnemos.persistence.pinakes_lock import (
    SharedLockRepository,
    ensure_db2_lock_schema,
)
from mnemos.persistence.export_snapshot import ExportSnapshotAdapter
from mnemos.persistence.base import DeletionFenceRepository, DeletionLogTimesUnavailable
from mnemos.persistence.deletion_fence import DeletionFenceAdapter
from mnemos.persistence.oracle_retention import Db2RetentionRepository
from mnemos.persistence.pinakes_review import PinakesReviewAdapter
from mnemos.persistence.base import CompiledRecordRepository, ExportSnapshotRepository, PinakesReviewRepository
from mnemos.persistence.db2_agent_identity import Db2AgentIdentityRepository
from mnemos.persistence.db2_model_registry import Db2ModelRegistryRepository
from mnemos.persistence.db2_pinakes_records import Db2CompiledRecordRepository
from mnemos.persistence.schema import ensure_db2_schema, resolve_embedding_dim
from mnemos.persistence.types import Row, metadata_json_path, normalize_metadata_eq
from mnemos.persistence.version_snapshot import (
    MISSING_CONTENT,
    UNRESOLVED_IDENTITY,
    _ROW_LOCK,
    branch_row_id,
    report_repeated_version_numbers,
    resolved_version_scope,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.base import WebhookDeliveryIntent
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    OutstandingRun,
    parse_durable_queue_flag,
    parsed_run_config,
)

_LOG = logging.getLogger(__name__)


_DB2_QUEUE_MAX_PASSES = 64


def _render_visibility(visibility, *, table_alias="", param_prefix="vis"):
    return _render_oracle_visibility(
        visibility, table_alias=table_alias, param_prefix=param_prefix, dialect="db2"
    )


def _rank_score_sort_key(row: Row) -> float:
    rank = row.get("rank_score") if isinstance(row, dict) else None
    try:
        score = float(rank)
    except (TypeError, ValueError):
        return math.inf
    return score if math.isfinite(score) else math.inf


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


def _version_root_predicate(visibility: Any) -> tuple[str, list[Any]]:
    """Root-bypass version-read predicate for Db2 (``?`` positional).

    Root skips the per-snapshot tenancy predicate but still honors an
    explicit ``namespace`` pin and the ``exclude_namespaces``
    subtraction: version history never unlocks a vault snapshot through
    the root bypass. This is the Db2 counterpart of the SQLite
    ``_version_read_clause`` root arm and the Oracle/MySQL
    ``_version_root_exclusion``.

    Returns ``(conjunct, params)`` where ``conjunct`` is a bare SQL
    fragment with NO leading ``AND`` (callers add their own separator)
    and ``("", [])`` means nothing applies. Single source of truth for
    BOTH Db2 root paths (``list_memory_versions`` and
    ``fetch_version_contents``); keeping the logic here means a fix to
    the exclusion rule lands in one place.
    """
    parts: list[str] = []
    params: list[Any] = []
    namespace = getattr(visibility, "namespace", None)
    if namespace is not None:
        parts.append(_identity_match("namespace", "?", "db2"))
        params.append(namespace)
    excl = tuple(getattr(visibility, "exclude_namespaces", ()) or ())
    # A namespace pin narrows the read independently of the exclusions.
    # A row must satisfy both when they are present. Explicit vault reads
    # clear the vault exclusion before reaching this predicate.
    if excl:
        excluded = _identity_in("namespace", ["?"] * len(excl), "db2", exclude=True)
        parts.append(f"(namespace IS NULL OR {excluded})")
        params += list(excl)
        if VAULT_NAMESPACE in excl:
            parts.append(unmarked_vault_sql("metadata", dialect='db2'))
    return " AND ".join(parts), params


def _version_visibility_clause(
    user_id: str | None,
    group_ids: Sequence[str],
    *,
    namespace: str | None = None,
    exclude_namespaces: Sequence[str] = (),
) -> tuple[str, list[Any]]:
    """Per-snapshot tenancy predicate for ``memory_versions`` rows (Db2).

    Mirrors ``mnemos.core.visibility.version_visibility_predicate``
    (Postgres ``$N`` form), the SQLite ``_version_visibility_clause``,
    the Oracle ``_version_visibility_clause``, and the MySQL
    ``_version_visibility_clause`` in Db2 ``?`` positional form: tenancy
    is evaluated against THE SNAPSHOT's own ``owner_id`` /
    ``namespace`` / ``permission_mode`` / ``group_id`` columns, with the
    ACL escape hatch joined on the parent ``memory_id``. Deliberately
    NOT the generic ``_render_visibility`` live-memory predicate
    (imported from the Oracle module): ``memory_versions`` has no
    ``federation_source`` column (a federation term would 500), the ACL
    join must use ``memory_id`` (not the snapshot row id), and the
    Oracle ``:name`` binds need a finditer→``?`` rewrite whose ordering
    is only safe when the clause is built positionally from the start.
    """
    from mnemos.core.visibility import ACL_READ_BIT, acl_principals

    params: list[Any] = [user_id]
    group_list = list(group_ids or [])
    if group_list:
        group_clause = _identity_in("group_id", ["?"] * len(group_list), "db2")
        params += group_list
    else:
        group_clause = "0=1"
    principals = acl_principals(user_id or "", group_list)
    if principals:
        params += principals
        principal_clause = _identity_in("macl.principal", ["?"] * len(principals), "db2")
        acl_clause = (
            " OR EXISTS (SELECT 1 FROM memory_acl macl "
            "WHERE macl.memory_id = memory_versions.memory_id "
            f"AND {principal_clause} "
            f"AND BITAND(macl.perm, {ACL_READ_BIT}) > 0)"
        )
    else:
        acl_clause = ""
    clause = (
        "("
        f"{_identity_match('owner_id', '?', 'db2')}"
        " OR (MOD(COALESCE(permission_mode, 0), 10)) >= 4"
        " OR ((MOD(TRUNC(COALESCE(permission_mode, 0) / 10), 10)) >= 4 "
        "AND group_id IS NOT NULL AND " + group_clause + ")" + acl_clause + ")"
    )
    # The caller filter's namespace pin is applied alongside this
    # fragment (see ``list_memory_versions`` / ``fetch_memory_version``):
    # a NULL namespace in the filter never reaches the SQL layer —
    # non-root callers with an unresolved namespace fail closed before
    # execution, so the bind here is always a concrete value and
    # ``namespace = ?`` never degenerates to a NULL comparison
    # (``= NULL`` evaluates UNKNOWN on every backend and hides rows
    # that should match).
    clause = (
        f"{clause} AND {resolved_version_scope()} "
        f"AND {unmarked_vault_sql('metadata', dialect='db2')} AND {_identity_match('namespace', '?', 'db2')}"
    )
    params.append(namespace)
    excl = tuple(exclude_namespaces or ())
    if excl:
        excluded = _identity_in("namespace", ["?"] * len(excl), "db2", exclude=True)
        clause = f"{clause} AND (namespace IS NULL OR {excluded})"
        params += list(excl)
    return clause, params


def _version_user_clause(user: Any) -> tuple[str, list[Any]]:
    """`` AND …`` fragment scoping one ``memory_versions`` read to ``user``.

    Empty for root, which reads every undeleted snapshot. Everyone else is
    limited to the snapshots their own tenancy admits, never the vault, and a
    caller without a namespace reads nothing.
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
        namespace=namespace,
        exclude_namespaces=visibility.exclude_namespaces,
    )
    return f" AND {clause}", params


# ────────────────────────────────────────────────────────────────────────────
# Oracle → Db2 SQL translation helpers
# ────────────────────────────────────────────────────────────────────────────

# Tokens that must be rewritten for Db2 even though ORA-compat is enabled.
# Db2 12.1.x ORA-compat covers VARCHAR2, NUMBER, NVL, dual, and basic Oracle
# syntax — but NOT TIMESTAMP WITH TIME ZONE casts, NOT the SYSTIMESTAMP
# pseudocolumn, and NOT Oracle's ``:name`` named-bind style.
_ORA_TO_DB2_PAIRS: tuple[tuple[str, str], ...] = (
    ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP"),
    ("SYSTIMESTAMP", "CURRENT TIMESTAMP"),
    ("SYSDATE", "CURRENT DATE"),
    (
        "WITH WRAPPER NULL ON ERROR EMPTY ARRAY ON EMPTY",
        "RETURNING VARCHAR(4000) WITH UNCONDITIONAL ARRAY WRAPPER EMPTY ARRAY ON EMPTY NULL ON ERROR",
    ),
)

# Word-boundary regex for TO_VECTOR (A3). Must be applied *after* masking
# so that it only matches the keyword, never inside literals or comments.
_TO_VECTOR_RE = re.compile(r"\bTO_VECTOR\b")
_BIND_RE = re.compile(r":([a-zA-Z_][a-zA-Z0-9_]*)")
_VECTOR_CALL_RE = re.compile(r"VECTOR\(\?\)")
_NATIVE_FORBIDDEN_ORACLE_TOKENS: tuple[tuple[str, str], ...] = (
    ("SYSTIMESTAMP", "Oracle SYSTIMESTAMP token"),
    ("SYSDATE", "Oracle SYSDATE token"),
    ("FROM DUAL", "Oracle DUAL table"),
    ("TO_VECTOR(", "Oracle TO_VECTOR call"),
)
# Db2's ``NVL(?, 'literal')`` infers the result column type from the
# literal width (e.g. VARCHAR(7) from 'default'), then truncates any
# longer bound value with CLI0109E SQLSTATE=22001. Widen the literal
# side with an explicit cast so the type unifier picks VARCHAR(4000).
_NVL_LITERAL_RE = re.compile(r"NVL\(\s*(:[a-zA-Z_][a-zA-Z0-9_]*)\s*,\s*'([^']*)'\s*\)")


def _mask_sql_literals_and_comments(
    sql: str,
) -> tuple[str, dict[str, str]]:
    """Mask literals, identifiers, and comments to protect them from rewrites.

    Returns (masked_sql, restore_map) where restore_map maps placeholder
    ``\x00N\x00`` back to original content.

    This addresses A1 (tokens inside strings/comments), A2 (false-positive
    :name binds inside literals), and A3 (TO_VECTOR substring in identifiers).

    **Safety guarantees:**
    - Single-quoted strings ('...') and double-quoted identifiers ("...")
      are fully protected (including embedded :name or SYSTIMESTAMP).
    - -- comments to end-of-line and /* ... */ block comments are protected.
    - Masking is done with NUL-delimited numeric placeholders that cannot
      appear in valid SQL, guaranteeing no false-positive matches during
      subsequent regex/substitution passes.
    - All transformations run on the masked string; unmask is the final step.
    - Existing behavior for normal SQL (no literals/comments with keywords)
      is 100% preserved.
    - Dim detection on bound parameters (not in SQL text) is untouched.
    """
    restore_map: dict[str, str] = {}
    counter = 0

    def replacer(match: re.Match[str]) -> str:
        nonlocal counter
        content = match.group(0)
        placeholder = f"\x00{counter}\x00"
        restore_map[placeholder] = content
        counter += 1
        return placeholder

    # 1. Mask block comments /* ... */
    sql = re.sub(r"/\*[\s\S]*?\*/", replacer, sql)

    # 2. Mask line comments -- ... (to end of line or \n)
    # Use non-greedy match that stops at newline or end, but preserve the newline
    sql = re.sub(r"--.*?(?=\n|$)", replacer, sql)

    # 3. Mask single-quoted string literals (handles '' escaping)
    sql = re.sub(
        r"'(?:''|[^'])*'",
        replacer,
        sql,
    )

    # 4. Mask double-quoted identifiers (standard SQL)
    sql = re.sub(
        r'"(?:[^"]|"")*"',
        replacer,
        sql,
    )

    return sql, restore_map


def _unmask_sql(masked_sql: str, restore_map: dict[str, str]) -> str:
    """Restore masked literals/comments using the map from
    :func:`_mask_sql_literals_and_comments`.

    Iteration order is irrelevant (Opus review O13). Placeholders are
    ``\x00<digits>\x00`` with NUL byte delimiters at both ends — no
    placeholder can substring-match another because the NUL bytes form
    unique boundaries. The prior reverse-sort was cargo cult; flat
    iteration is correct.
    """
    result = masked_sql
    for ph, content in restore_map.items():
        result = result.replace(ph, content)
    return result


@lru_cache(maxsize=512)
def _translate_sql_cached(sql: str) -> tuple[str, tuple[str, ...]]:
    """Pure SQL→SQL translation, cached on SQL string identity (O11).

    Returns ``(template_sql, bind_name_order)`` where ``template_sql``
    still contains the unexpanded ``VECTOR(?)`` placeholder (dim is
    per-call). MNEMOS Oracle repo SQL strings are module-level
    constants so identity caching is highly effective — same string
    passed millions of times across a long-running process.

    All A1/A2/A3 mask invariants from the unmemoized implementation
    are preserved:
    1. NVL widening on raw SQL before masking
    2. Mask literals + comments to NUL-delimited placeholders
    3. ORA_TO_DB2_PAIRS keyword swaps on masked SQL
    4. TO_VECTOR word-boundary regex on masked SQL
    5. Extract bind name order, substitute `:name` → `?` on masked SQL
    6. Unmask to get final template
    """
    pre_masked = _NVL_LITERAL_RE.sub(r"NVL(CAST(\1 AS VARCHAR(4000)), '\2')", sql)
    masked_sql, restore_map = _mask_sql_literals_and_comments(pre_masked)
    adapted = masked_sql
    for oracle_tok, db2_tok in _ORA_TO_DB2_PAIRS:
        adapted = adapted.replace(oracle_tok, db2_tok)
    adapted = re.sub(r"\bFROM\s+DUAL\b", "FROM SYSIBM.SYSDUMMY1", adapted, flags=re.IGNORECASE)
    adapted = _TO_VECTOR_RE.sub("VECTOR", adapted)
    # In the optional MORPHEUS namespace predicate, each occurrence of :ns
    # becomes a separate marker. Supply the type for the null check.
    adapted = adapted.replace(
        "(:ns IS NULL OR namespace = :ns)",
        "(CAST(:ns AS VARCHAR(256)) IS NULL OR namespace = :ns)",
    )
    # Db2 rejects a bare FOR UPDATE on a join (SQL0511N: read-only cursor).
    # The equivalent row-lock request on a join is a read-only cursor that
    # keeps update locks.
    if re.search(r"\bJOIN\b", adapted, flags=re.IGNORECASE):
        adapted = re.sub(
            r"\bFOR\s+UPDATE\s*$",
            "FOR READ ONLY WITH RS USE AND KEEP UPDATE LOCKS",
            adapted.rstrip(),
            flags=re.IGNORECASE,
        )
    names = tuple(_BIND_RE.findall(adapted))
    adapted = _BIND_RE.sub("?", adapted)
    return _unmask_sql(adapted, restore_map), names


def _adapt_oracle_to_db2(sql: str, params: dict | tuple | None) -> tuple[str, tuple]:
    """Rewrite Oracle-flavoured SQL + params to Db2-compatible forms.

    Wraps :func:`_translate_sql_cached` (which is pure on ``sql``) and
    appends per-call bind ordering + VECTOR dimension expansion.

    The NVL-before-mask invariant is preserved inside the cached
    helper. See O11 (Opus review) for caching rationale and A1/A2/A3
    for the mask architecture.
    """
    template, names = _translate_sql_cached(sql)

    if params is None:
        # NB: template still contains VECTOR(?) placeholder if any.
        # Without positional binds we leave it as-is — caller must
        # not have a TO_VECTOR call in a no-bind SQL form.
        return template, ()

    if isinstance(params, dict):
        positional = tuple(params[name] for name in names)
    else:
        positional = tuple(params)

    dim = 3
    for p in positional:
        if isinstance(p, str) and p.startswith("["):
            dim = p.count(",") + 1
            break

    final_sql = _VECTOR_CALL_RE.sub(f"VECTOR(?, {dim}, FLOAT32)", template)
    return final_sql, positional


# ────────────────────────────────────────────────────────────────────────────
# Driver wrapper — bridges sync ibm_db to the async pool shape oracledb gives
# ────────────────────────────────────────────────────────────────────────────


class _Db2AsyncCursor:
    """Async wrapper over ``ibm_db_dbi`` cursor — translates Oracle SQL to Db2.

    The ``execute`` method transparently rewrites ``TIMESTAMP WITH TIME ZONE``,
    ``SYSTIMESTAMP``, ``SYSDATE``, and converts ``:name`` named binds to ``?``
    positional binds so that the complete :class:`OracleMemoryRepository`,
    :class:`OracleStateRepository`, and other oracle.py code works against Db2
    without per-method forks.
    """

    def __init__(self, sync_cursor: Any):
        self._cur = sync_cursor
        self.description = None
        self.rowcount = -1

    def setinputsizes(self, *args: Any, **kwargs: Any) -> None:
        """No-op: the oracledb-specific bind-type hints some inherited
        OracleWebhookRepository methods pass here (e.g.
        ``oracledb.DB_TYPE_TIMESTAMP_TZ``, used to force correct
        TIMESTAMP WITH TIME ZONE comparison semantics against the
        oracledb driver) are meaningless to ibm_db_dbi, which also uses
        positional ``?`` binds after ``_adapt_oracle_to_db2`` rewrites
        named ``:name`` binds -- a keyword-based hint couldn't apply
        even if the type constants matched. Without this method, those
        shared/inherited calls raise AttributeError against a real Db2
        connection. Db2/ibm_db_dbi has NOT been verified to have the
        same naive-datetime-vs-TIMESTAMP-comparison bug that motivated
        the oracledb-side fix; if it does, it needs its own explicit
        Db2-native fix here, not a translation of the Oracle one.
        """

    async def execute(self, sql: str, params: dict | tuple | None = None) -> None:
        adapted_sql, adapted_params = _adapt_oracle_to_db2(sql, params)

        def _go():
            if adapted_params:
                self._cur.execute(adapted_sql, adapted_params)
            else:
                self._cur.execute(adapted_sql)
            self.description = self._cur.description
            self.rowcount = self._cur.rowcount

        await asyncio.to_thread(_go)

    async def fetchone(self) -> tuple | None:
        return await asyncio.to_thread(self._cur.fetchone)

    async def fetchall(self) -> list[tuple]:
        return await asyncio.to_thread(self._cur.fetchall)

    async def executemany(self, sql: str, params_seq: list[tuple]) -> None:
        if not params_seq:
            return
        adapted_sql, _ = _adapt_oracle_to_db2(sql, params_seq[0])

        def _go() -> None:
            self._cur.executemany(adapted_sql, params_seq)
            self.rowcount = self._cur.rowcount

        await asyncio.to_thread(_go)

    async def close(self) -> None:
        await asyncio.to_thread(self._cur.close)


class _Db2AsyncConnection:
    """Async-flavoured ibm_db_dbi connection."""

    def __init__(self, sync_conn: Any):
        self._conn = sync_conn

    def cursor(self) -> _Db2AsyncCursor:
        return _Db2AsyncCursor(self._conn.cursor())

    async def commit(self) -> None:
        await asyncio.to_thread(self._conn.commit)

    async def rollback(self) -> None:
        await asyncio.to_thread(self._conn.rollback)

    async def close(self) -> None:
        await asyncio.to_thread(self._conn.close)


class _Db2AsyncConnectionPool:
    """Bounded pool of ``_Db2AsyncConnection`` wrappers over ``ibm_db_dbi``.

    Design notes (post-2026-05-20 Opus review O4/O5/O9/O19):

    * **Slot reservation, not lock-during-open (O4).** The pool reserves
      an "in-use slot" under ``_lock``, opens the physical connection
      OUTSIDE the lock, then re-acquires the lock to register the conn.
      Other coroutines releasing or acquiring during the slow connect
      are not blocked.
    * **Wait-don't-raise on exhaustion (O5).** When ``max_size`` is hit
      and no idle conn is available, callers wait on
      ``_not_full`` (asyncio.Condition) with ``acquire_timeout``.
      Old behaviour was an instant ``RuntimeError`` — burst-load failures
      that would have succeeded with a 100ms wait.
    * **Real warmup (O9).** ``min_size`` connections are pre-opened by
      ``warmup()`` — invoked from :func:`create_db2_pool`. Prior version
      stored ``_min_size`` but never read it.
    * **Diagnostic exhaustion error (O19).** Timeout message includes
      in_use / idle / max counters so operators see saturation state.
    """

    def __init__(
        self,
        dsn_kwargs: dict,
        *,
        min_size: int = 1,
        max_size: int = 8,
        acquire_timeout: float = 30.0,
    ):
        self._dsn_kwargs = dsn_kwargs
        self._max_size = max(1, max_size)
        self._min_size = min(max(0, min_size), self._max_size)
        self._acquire_timeout = acquire_timeout
        self._idle: list[_Db2AsyncConnection] = []
        self._in_use: set[_Db2AsyncConnection] = set()
        self._reserved: int = 0  # slots reserved but not yet opened
        self._lock = asyncio.Lock()
        self._not_full = asyncio.Condition(self._lock)
        self._closed = False
        self._pending_cleanup: set[asyncio.Task] = set()

    async def _open(self) -> _Db2AsyncConnection:
        import ibm_db_dbi  # type: ignore

        # Reject characters that could inject DSN attributes (O10). The DSN
        # is built by ``;`` join + ``key=value`` segments, so a literal
        # ``;`` or ``=`` in UID/PWD/DATABASE could synthesize an
        # arbitrary CLI attribute (AUTHENTICATION=, etc).
        for k, v in self._dsn_kwargs.items():
            if not isinstance(v, str):
                continue
            if ";" in v or "=" in v and k != "PORT":
                raise ValueError(
                    f"DSN attribute {k} contains forbidden char (; or =); would allow CLI attribute injection."
                )
        dsn_string = ";".join(f"{k}={v}" for k, v in self._dsn_kwargs.items()) + ";"
        raw = await asyncio.to_thread(ibm_db_dbi.connect, dsn_string, "", "")
        return _Db2AsyncConnection(raw)

    async def warmup(self) -> None:
        """Pre-open ``min_size`` connections so first ``min_size`` acquires
        avoid full TCP+auth handshake latency. Errors are non-fatal —
        if Db2 is briefly unreachable during startup, acquire() will
        retry the open lazily.
        """
        opened: list[_Db2AsyncConnection] = []
        for _ in range(self._min_size):
            try:
                opened.append(await self._open())
            except Exception:
                break
        async with self._lock:
            self._idle.extend(opened)

    async def _release_reservation(self, opening: asyncio.Task, conn: _Db2AsyncConnection | None = None) -> None:
        """Undo the slot reservation taken by a failed/cancelled ``acquire``.

        Called from the ``except`` arm of :meth:`acquire` while the reserved
        slot has not yet been turned into an ``_in_use`` connection. The
        reservation is always dropped, and a connection that the shielded
        ``opening`` task still produces is closed exactly once.

        ``conn`` is the connection the failed ``acquire`` had received from
        ``opening`` but not yet adopted, if any. Ownership is decided by
        handoff, not by ``opening.done()``: once the shield has returned a
        connection to this task the open task is done by construction, so
        only the caller can say whether it still owns the connection.
        Deciding from ``opening.done()`` alone races the success path that
        adds the connection to ``_in_use``.
        """
        close_inline: _Db2AsyncConnection | None = None
        detach = False
        async with self._lock:
            self._reserved -= 1
            self._not_full.notify_all()
            if conn is not None:
                # Received from the open but never added to ``_in_use``: it is
                # ours to close. Safe even when the pool is closed.
                close_inline = conn
            elif not opening.done():
                detach = True
            elif not opening.cancelled():
                try:
                    close_inline = opening.result()
                except BaseException:
                    close_inline = None

        if close_inline is not None:
            await close_inline.close()
            return

        if not detach:
            return

        async def reclaim():
            try:
                opened = await opening
            except BaseException:
                return
            async with self._lock:
                if opened in self._in_use:
                    # The open won the race against the failure and the
                    # connection is live; the caller owns closing it.
                    return
                await opened.close()

        def cleanup_done(task):
            self._pending_cleanup.discard(task)
            if not task.cancelled() and task.exception() is not None:
                _LOG.warning("Db2 connection cleanup failed")

        cleanup = asyncio.create_task(reclaim())
        self._pending_cleanup.add(cleanup)
        cleanup.add_done_callback(cleanup_done)

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[_Db2AsyncConnection]:
        loop = asyncio.get_event_loop()
        deadline = loop.time() + self._acquire_timeout
        conn: _Db2AsyncConnection | None = None
        need_open = False

        # Reserve a slot under the lock; open OUTSIDE the lock (O4).
        async with self._lock:
            while True:
                if self._closed:
                    raise RuntimeError("DB2 pool is closed")
                if self._idle:
                    conn = self._idle.pop()
                    self._in_use.add(conn)
                    break
                if len(self._in_use) + self._reserved < self._max_size:
                    self._reserved += 1
                    need_open = True
                    break
                # Pool full — wait for a release (O5).
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError(
                        f"DB2 pool acquire timeout after {self._acquire_timeout:.1f}s "
                        f"(in_use={len(self._in_use)} idle={len(self._idle)} "
                        f"reserved={self._reserved} max_size={self._max_size})"
                    )
                try:
                    await asyncio.wait_for(self._not_full.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    raise TimeoutError(
                        f"DB2 pool acquire timeout after {self._acquire_timeout:.1f}s "
                        f"(in_use={len(self._in_use)} idle={len(self._idle)} "
                        f"reserved={self._reserved} max_size={self._max_size})"
                    )

        # Heavy connect happens OUTSIDE the lock; readers/releasers progress freely.
        if need_open:
            opening = asyncio.create_task(self._open())
            reserved = True
            try:
                conn = await asyncio.shield(opening)
                async with self._lock:
                    if self._closed:
                        raise RuntimeError("DB2 pool is closed")
                    self._reserved -= 1
                    reserved = False
                    self._in_use.add(conn)
                    self._not_full.notify_all()
            except BaseException:
                # Release the reservation inside the lock BEFORE any shielded
                # wait: a cancellation of this task during the open would
                # otherwise unwind straight past a reclaim that is still
                # queued behind ``asyncio.shield``, leaving ``_reserved``
                # permanently incremented and shrinking the pool by one slot
                # for the lifetime of the process. The shielded ``opening``
                # task is allowed to finish; a detached reclaim task closes
                # whatever it produced.
                if reserved:
                    await self._release_reservation(opening, conn)
                raise

        try:
            yield conn
        finally:
            async with self._lock:
                self._in_use.discard(conn)
                if self._closed or getattr(conn, "_mnemos_discard", False):
                    await conn.close()
                else:
                    self._idle.append(conn)
                self._not_full.notify()

    async def close(self) -> None:
        async with self._lock:
            self._closed = True
            self._not_full.notify_all()
            while self._idle:
                await self._idle.pop().close()
        if self._pending_cleanup:
            await asyncio.gather(*self._pending_cleanup, return_exceptions=True)


# ────────────────────────────────────────────────────────────────────────────
# Native-cursor pass-through (no Oracle → Db2 translation)
# ────────────────────────────────────────────────────────────────────────────


class _Db2NativeAsyncCursor:
    """Async wrapper over ``ibm_db_dbi`` cursor — NO Oracle token translation.

    This cursor passes SQL and params through to the sync cursor verbatim.
    Use when every repository method emits Db2-native SQL (``?`` positional
    binds, ``CURRENT TIMESTAMP``, ``FROM SYSIBM.SYSDUMMY1``, etc.).

    Defensive guard: if the incoming SQL contains Oracle-style ``:name``
    named binds or Oracle-only tokens the compat cursor would normally
    translate, a ``RuntimeError`` is raised to fail fast rather than silently
    sending the wrong dialect to Db2.
    """

    def __init__(self, sync_cursor: Any):
        self._cur = sync_cursor
        self.description = None
        self.rowcount = -1

    async def execute(self, sql: str, params: tuple | None = None) -> None:
        masked_sql, _ = _mask_sql_literals_and_comments(sql)
        guard_reason = None
        if _BIND_RE.search(masked_sql):
            guard_reason = "Oracle :name bind"
        else:
            upper_sql = masked_sql.upper()
            for token, label in _NATIVE_FORBIDDEN_ORACLE_TOKENS:
                if token in upper_sql:
                    guard_reason = label
                    break
        if guard_reason is not None:
            raise RuntimeError(
                f"native cursor received {guard_reason} — "
                "the native path expects Db2-native SQL only. "
                "Switch back to Db2Backend (compat) or rewrite the "
                "caller to emit ? binds, CURRENT TIMESTAMP/DATE, "
                "SYSIBM.SYSDUMMY1, and VECTOR(...)."
            )

        def _go():
            if params:
                self._cur.execute(sql, params)
            else:
                self._cur.execute(sql)
            self.description = self._cur.description
            self.rowcount = self._cur.rowcount

        await asyncio.to_thread(_go)

    async def fetchone(self) -> tuple | None:
        return await asyncio.to_thread(self._cur.fetchone)

    async def fetchall(self) -> list[tuple]:
        return await asyncio.to_thread(self._cur.fetchall)

    async def close(self) -> None:
        await asyncio.to_thread(self._cur.close)


class _Db2NativeAsyncConnection(_Db2AsyncConnection):
    """Async connection wrapper that produces ``_Db2NativeAsyncCursor``
    cursors instead of the translation-layer ``_Db2AsyncCursor``.
    """

    def cursor(self) -> _Db2NativeAsyncCursor:
        return _Db2NativeAsyncCursor(self._conn.cursor())


class _Db2NativeAsyncConnectionPool(_Db2AsyncConnectionPool):
    """Pool that opens ``_Db2NativeAsyncConnection`` wrappers.

    Shares all acquisition/warmup/timeout logic with
    :class:`_Db2AsyncConnectionPool`; only the connection wrapper
    class differs so the pool always yields native cursors.
    """

    async def _open(self) -> _Db2NativeAsyncConnection:
        import ibm_db_dbi  # type: ignore

        for k, v in self._dsn_kwargs.items():
            if not isinstance(v, str):
                continue
            if ";" in v or "=" in v and k != "PORT":
                raise ValueError(
                    f"DSN attribute {k} contains forbidden char (; or =); would allow CLI attribute injection."
                )
        dsn_string = ";".join(f"{k}={v}" for k, v in self._dsn_kwargs.items()) + ";"
        raw = await asyncio.to_thread(ibm_db_dbi.connect, dsn_string, "", "")
        return _Db2NativeAsyncConnection(raw)


async def create_db2_native_pool(
    dsn: str,
    *,
    min_size: int = 1,
    max_size: int = 8,
    acquire_timeout: float = 30.0,
) -> _Db2NativeAsyncConnectionPool:
    """Create a DB2 native-cursor async pool from a DSN.

    Mirrors :func:`create_db2_pool` but produces
    :class:`_Db2NativeAsyncConnectionPool` so every acquired connection
    yields :class:`_Db2NativeAsyncCursor` (no Oracle→Db2 translation).
    """
    kwargs = _parse_db2_dsn(dsn)
    pool = _Db2NativeAsyncConnectionPool(
        kwargs,
        min_size=min_size,
        max_size=max_size,
        acquire_timeout=acquire_timeout,
    )
    await pool.warmup()
    return pool


# Forbidden chars per O10 — used by _parse_db2_dsn validation.
_DSN_FORBIDDEN_CHARS = (";", "=")


def _parse_db2_dsn(dsn: str) -> dict[str, str]:
    """``db2://user:pass@host:port/database`` → ibm_db_dbi kwargs.

    URL-decoded UID/PWD/DATABASE values are scrubbed for the chars that
    could synthesize extra CLI attributes through the ``key=value;``
    DSN format (O10). Validation also runs at ``_open()`` time as a
    defence-in-depth check for callers that construct the kwargs dict
    directly.
    """
    if "://" not in dsn:
        return {"DSN": dsn}
    _, rest = dsn.split("://", 1)
    parsed = urlparse(f"db2://{rest}")
    return {
        "DATABASE": (parsed.path or "/").lstrip("/") or "MNEMOS",
        "HOSTNAME": parsed.hostname or "localhost",
        "PORT": str(parsed.port or 50000),
        "PROTOCOL": "TCPIP",
        "UID": unquote(parsed.username) if parsed.username else "db2inst1",
        "PWD": unquote(parsed.password) if parsed.password else "",
    }


async def create_db2_pool(
    dsn: str,
    *,
    min_size: int = 1,
    max_size: int = 8,
    acquire_timeout: float = 30.0,
) -> _Db2AsyncConnectionPool:
    """Create a DB2 async-flavoured connection pool from a DSN. Calls
    :meth:`_Db2AsyncConnectionPool.warmup` so ``min_size`` connections
    are pre-opened before the pool is returned (O9).
    """
    kwargs = _parse_db2_dsn(dsn)
    pool = _Db2AsyncConnectionPool(
        kwargs,
        min_size=min_size,
        max_size=max_size,
        acquire_timeout=acquire_timeout,
    )
    await pool.warmup()
    return pool


# ────────────────────────────────────────────────────────────────────────────
# Repositories — extend Oracle counterparts with DB2-specific overrides
# ────────────────────────────────────────────────────────────────────────────
#
# The default is to inherit the Oracle SQL verbatim. The cursor-level
# translation in :class:`_Db2AsyncCursor.execute` transparently rewrites
# Oracle tokens to Db2 equivalents at query time — no per-method fork needed
# for the standard CRUD surface.
#
# Class-level constants document the rewrite mapping so that future
# method-specific overrides (e.g. DiskANN index syntax in 12.1.5) can
# cite the semantic name rather than the bare string:
#
#   sets.append(f"updated = {self._SQL_NOW}")
#
# See ``docs/db2-port-handoff.md`` for the original 2/6 → 6/6 analysis
# and ``docs/handoff-opencode-db2-sql-overrides-2026-05-20.md`` for the
# verified per-probe error mapping.


class _Db2OraCompatMixin:
    """Shared constants for Db2 repos that inherit Oracle SQL.

    Each constant maps one Oracle token that Db2 12.1.x ORA-compat does
    NOT translate, so method overrides can cite the Db2 form by name.
    The cursor layer handles these automatically for inherited methods;
    use the constants directly when you write a new override.
    """

    _SQL_NOW: str = "CURRENT TIMESTAMP"  # Oracle: SYSTIMESTAMP
    _SQL_TSTZ_CAST: str = "TIMESTAMP"  # Oracle: TIMESTAMP WITH TIME ZONE
    _SQL_TODAY: str = "CURRENT DATE"  # Oracle: SYSDATE
    # ibm_db_dbi uses ``?`` positional binds, not ``:name`` named binds.
    # When writing a manual override, the SQL can still use ``:name``
    # binds + dict params — the cursor layer in ``_Db2AsyncCursor.execute``
    # rewrites both to the positional form via ``_adapt_oracle_to_db2``.


# ────────────────────────────────────────────────────────────────────────────
# Db2 vector-index mode (DiskANN engagement toggle)
# ────────────────────────────────────────────────────────────────────────────
#
# ``MNEMOS_DB2_VECTOR_INDEX`` (env var; settings.db2_vector_index also
# checked as a soft fallback) selects how Db2 ``semantic_search`` runs:
#
#   - ``approx`` (default): ``FETCH APPROX FIRST :limit ROWS ONLY``
#     with ``VECTOR_DISTANCE(..., EUCLIDEAN)``. Engages the DiskANN
#     vector index created by ``CREATE VECTOR INDEX ... WITH DISTANCE
#     EUCLIDEAN``. Recall@10 vs exact scan is ~0.95+ for normalized
#     embeddings.
#
#   - ``exact``: ``FETCH FIRST :limit ROWS ONLY`` with the same
#     ``EUCLIDEAN`` metric. Exact scan, no index engagement — used
#     for parity / debugging.
#
# The choice of EUCLIDEAN over COSINE is correctness-preserving for
# normalized embeddings: for unit-norm vectors ``a`` and ``b`` we have
# ``|a-b|^2 = 2 - 2 cos(a,b)`` so EUCLIDEAN and COSINE distance produce
# the same top-K ordering. MNEMOS embeddings are L2-normalized by the
# embedder layer, so this preserves recall semantics. If a future
# embedder ships un-normalized vectors, the ``exact`` mode + COSINE
# rewrite (or normalize-on-read) would be the escape hatch.
_DB2_VEC_INDEX_ENV = "MNEMOS_DB2_VECTOR_INDEX"
_DB2_VEC_INDEX_DEFAULT = "approx"
_DB2_VEC_INDEX_VALID = ("approx", "exact")


def _resolve_db2_vector_index_mode(settings: Any) -> str:
    """Return the effective Db2 vector-index mode (``"approx"`` or
    ``"exact"``). Env var ``MNEMOS_DB2_VECTOR_INDEX`` wins over the
    ``settings.db2_vector_index`` attribute; both default to
    ``"approx"`` so a fresh deployment engages the DiskANN index.
    """
    raw = db2_vector_index_override()
    if raw is None and settings is not None:
        raw = getattr(settings, "db2_vector_index", None)
    if raw is None:
        return _DB2_VEC_INDEX_DEFAULT
    val = str(raw).strip().lower()
    if val not in _DB2_VEC_INDEX_VALID:
        _LOG.warning(
            "Invalid %s=%r; expected one of %s. Falling back to %r.",
            _DB2_VEC_INDEX_ENV,
            raw,
            _DB2_VEC_INDEX_VALID,
            _DB2_VEC_INDEX_DEFAULT,
        )
        return _DB2_VEC_INDEX_DEFAULT
    return val


# ── Db2 full-text-search mode (CONTAINS engagement toggle) ────────────────────
# ``like``     (default) — ``UPPER(content) LIKE '%term%'``. Full-table scan,
#                          but works on stock Db2 with no Text Search server.
# ``contains``           — ``CONTAINS(content, ?) = 1``. Engages a Db2 Text
#                          Search index; requires the Db2 Text Search server +
#                          a text index on ``memories.content``. Opt-in only,
#                          because CONTAINS errors (SQL20424N) when no text
#                          index exists, so it must not be the default.
_DB2_TEXT_SEARCH_ENV = "MNEMOS_DB2_TEXT_SEARCH"
_DB2_TEXT_SEARCH_DEFAULT = "like"
_DB2_TEXT_SEARCH_VALID = ("like", "contains")


def _ordered_unique_ids(ids: "Sequence[str]") -> list[str]:
    """The aggregate's ids, first occurrence wins, duplicates dropped.

    LISTAGG cannot repeat an id inside one group, but dropping duplicates here
    keeps the keeper out of the duplicate list it would consolidate if a group
    ever disagrees with its own aggregate.
    """
    seen: set[str] = set()
    out: list[str] = []
    for memory_id in ids:
        text = str(memory_id)
        if not text or text in seen:
            continue
        seen.add(text)
        out.append(text)
    return out


def _is_listagg_overflow(exc: BaseException) -> bool:
    """True when Db2 refused a LISTAGG because the aggregated list is too long.

    Measured on Db2 12.1.5 LUW community: a group whose ids exceed the 4,000-byte
    VARCHAR result raises SQL0137N / SQLSTATE 54006 / SQLCODE -137. (The FB119
    review reports named SQL0349N; that code does not occur on this build and is
    matched only as a last resort.)
    """
    text = f"{exc}".upper()
    return "SQL0137" in text or "54006" in text or "-137" in text or "SQL0349" in text or "57011" in text


def _resolve_db2_text_search_mode(settings: Any) -> str:
    """Return the effective Db2 FTS mode (``"like"`` or ``"contains"``).

    Env var ``MNEMOS_DB2_TEXT_SEARCH`` wins over the ``settings.db2_text_search``
    attribute. Defaults to ``"like"`` (safe on stock Db2); ``"contains"`` opts
    into the native Db2 Text Search index.
    """
    raw = db2_text_search_override()
    if raw is None and settings is not None:
        raw = getattr(settings, "db2_text_search", None)
    if raw is None:
        return _DB2_TEXT_SEARCH_DEFAULT
    val = str(raw).strip().lower()
    if val not in _DB2_TEXT_SEARCH_VALID:
        _LOG.warning(
            "Invalid %s=%r; expected one of %s. Falling back to %r.",
            _DB2_TEXT_SEARCH_ENV,
            raw,
            _DB2_TEXT_SEARCH_VALID,
            _DB2_TEXT_SEARCH_DEFAULT,
        )
        return _DB2_TEXT_SEARCH_DEFAULT
    return val


async def _deletion_log_day_only_columns(conn: Any) -> tuple[str, ...]:
    """The deletion log's time columns that hold no time of day.

    Raises when the catalog does not describe both columns: what is not known
    must not count as verified.
    """
    cursor = await _call(conn.cursor)
    try:
        await _call(
            cursor.execute,
            "SELECT COLNAME, TYPENAME FROM SYSCAT.COLUMNS "
            "WHERE TABNAME = 'DELETION_LOG' AND TABSCHEMA = CURRENT SCHEMA "
            "AND COLNAME IN ('EXECUTED_AT', 'REQUESTED_AT')",
        )
        rows = await _call(cursor.fetchall) or []
    finally:
        await _call(cursor.close)
    types = {str(row[0]).strip().lower(): str(row[1]).strip().upper() for row in rows}
    if len(types) != 2:
        raise DeletionLogTimesUnavailable("The deletion_log timestamps could not be verified in the Db2 catalog.")
    return tuple(sorted(name for name, kind in types.items() if kind != "TIMESTAMP"))


async def require_deletion_log_times(tx: Transaction) -> None:
    """Verify both deletion timestamps once per writing transaction."""
    if getattr(tx, "_deletion_times_verified", False) is True:
        return
    try:
        day_only = await _deletion_log_day_only_columns(_conn_from_tx(tx))
    except DeletionLogTimesUnavailable:
        raise
    except Exception as exc:
        raise DeletionLogTimesUnavailable("The deletion_log timestamps could not be verified in the Db2 catalog.") from exc
    if day_only:
        raise DeletionLogTimesUnavailable(
            f"Db2 deletion_log requires timestamps for {', '.join(day_only)}. "
            "Apply migration 0095_deletion_log_timestamps."
        )
    if isinstance(tx, _Db2Transaction):
        tx._deletion_times_verified = True


class Db2MemoryRepository(_Db2OraCompatMixin, OracleMemoryRepository):
    """Memory repository — Db2-native overrides for core write/read paths.

    Provides Db2-native SQL for insert, embedding upsert, read, update,
    delete, and semantic-search hot paths while keeping the wider P13
    protocol surface inherited from Oracle repositories and translated
    by the cursor layer.

    ``semantic_search`` is overridden because the inherited Oracle SQL
    uses ``VECTOR_DISTANCE(..., COSINE)`` + ``FETCH FIRST K ROWS ONLY``
    — neither of which engages the Db2 12.1.5 DiskANN vector index.
    The override emits ``VECTOR_DISTANCE(..., EUCLIDEAN)`` +
    ``FETCH APPROX FIRST K ROWS ONLY`` so the vector index created by
    ``mnemos/db_migrations/migrations_db2/0001_core_schema.sql`` is actually used by the
    app path (not only by ``scripts/archive/bench_v4.py``).

    Mode is selected by ``_resolve_db2_vector_index_mode`` — see
    module-level docstring.
    """

    supports_empty_category = True

    # semantic_search emits ``rank_score`` = VECTOR_DISTANCE(..., EUCLIDEAN)
    # on L2-normalized embeddings. NOT a cosine distance — override the
    # Oracle-inherited cosine_distance metric so the route converts it via
    # cos = 1 - d^2/2 (ngc-review BLOCK finding 2026-06-13).
    SEMANTIC_SCORE_COLUMN = "rank_score"
    SEMANTIC_SCORE_METRIC = "euclidean_unit"
    #: True once the catalog has shown that deletion_log holds a time of day.
    _deletion_log_times_verified: bool = False
    #: A record written while the column was a DATE reads as midnight.
    _deletion_log_midnight_is_day_only = True

    # Settings reference, populated by ``Db2Backend.__init__`` so the
    # override can read ``settings.db2_vector_index`` without changing
    # the inherited ``OracleMemoryRepository`` constructor signature.
    _settings: Any = None

    @wraps(OracleMemoryRepository.fetch_deletion_log_for_export)
    async def fetch_deletion_log_for_export(self, tx: Transaction, **kwargs: Any) -> list[Row]:
        # An export anchored to a moment needs the time of day as well: a
        # deletion made later that day would compare as made before it. Paging
        # alone does not, since equal dates are ordered by id.
        bounds = ("from_executed_at", "to_executed_at", "export_as_of")
        if not self._deletion_log_times_verified and any(kwargs.get(name) for name in bounds):
            await require_deletion_log_times(tx)
            self._deletion_log_times_verified = True
        conn = _conn_from_tx(tx)
        if isinstance(conn, _Db2NativeAsyncConnection):
            tx = _Db2Transaction(_Db2AsyncConnection(conn._conn))
        return await super().fetch_deletion_log_for_export(tx, **kwargs)

    @wraps(OracleMemoryRepository.fetch_visible_export_memory_ids)
    async def fetch_visible_export_memory_ids(self, tx: Transaction, **kwargs: Any) -> set[str]:
        # The inherited statement uses named binds; a native connection takes
        # positional ones only, so run it through the translating cursor.
        conn = _conn_from_tx(tx)
        if isinstance(conn, _Db2NativeAsyncConnection):
            tx = _Db2Transaction(_Db2AsyncConnection(conn._conn))
        return await super().fetch_visible_export_memory_ids(tx, **kwargs)

    async def get_memory_by_audit_key(
        self,
        tx: Any,
        audit_key: bytes,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
    ) -> Row | None:
        """Bounded audit-key lookup.

        The predicate is the first ``AUDIT_KEY_WIDTH`` bytes of
        ``HASH(m.id, 2)`` compared with the bound key. The two-argument
        ``HASH`` with algorithm 2 is Db2 LUW's SHA-256 (the ``HASH_*``
        convenience form does not exist on LUW — it raises SQL0440N — and
        ``HASH`` rejects LOBs, but ``id`` is ``VARCHAR(100)`` so no cast is
        needed). ``HASH`` returns the raw 32-byte digest as ``VARBINARY``,
        so the predicate hex-encodes the leading ``AUDIT_KEY_WIDTH`` bytes
        with ``LOWER(HEX(...))`` and compares them with the key's lowercase
        hex form: character to character, so the bind type never depends on
        driver binary handling. The SQL is emitted Db2-native (``?`` binds,
        ``WITH UR``), the same shape as the other overrides here, so it
        passes the native cursor guard unchanged. The same visibility
        predicate ``get_memory`` applies narrows the candidates, each id is
        re-hashed in Python, and only a confirmed match is read back through
        ``get_memory``.
        """
        key = audit_key_bytes(audit_key)
        if not key:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = [
                "m.deleted_at IS NULL",
                f"LOWER(HEX(SUBSTR(HASH(m.id, 2), 1, {AUDIT_KEY_WIDTH}))) = ?",
            ]
            # HASH(m.id, 2) is Db2's SHA-256 over the id text as raw VARBINARY;
            # the first AUDIT_KEY_WIDTH bytes are hex-encoded server-side and
            # compared with the key's lowercase hex form.
            params_list: list[Any] = [key.hex()]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            sql = "SELECT m.id FROM memories m WHERE " + " AND ".join(where) + " WITH UR"
            await _call(cursor.execute, sql, tuple(params_list))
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

    async def embedding_column_dim(self, tx: Any) -> int | None:
        """The live width of Db2's ``memories.embedding`` column.

        Db2 reports ``TYPENAME = 'VECTOR'`` and the width through
        ``SYSCAT.COLUMNS.LENGTH`` — a different catalog from Oracle's
        ``ALL_TAB_COLUMNS`` / DDL read, so the inherited Oracle read would
        query the wrong catalog and answer "unknown" for every Db2 node.
        """
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        return await read_db2_embedding_column_dim(_conn_from_tx(tx))

    async def replace_memory_tags(
        self,
        tx: Any,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            where = ["m.id = ?", "m.deleted_at IS NULL"]
            params: list[Any] = [memory_id]
            if visibility is not None:
                clause, vis_params = _render_visibility(visibility, table_alias="m")
                if clause:
                    where.append(_BIND_RE.sub("?", clause))
                    params.extend(vis_params[match.group(1)] for match in _BIND_RE.finditer(clause))
            await _call(
                cursor.execute,
                "SELECT m.id FROM memories m WHERE " + " AND ".join(where) + " FOR UPDATE",
                tuple(params),
            )
            if await _call(cursor.fetchone) is None:
                return False
            await _call(cursor.execute, "DELETE FROM memory_tags WHERE memory_id = ?", (memory_id,))
            if tags:
                await _call(
                    cursor.executemany,
                    "INSERT INTO memory_tags (memory_id, tag) VALUES (?, ?)",
                    [(memory_id, tag) for tag in tags],
                )
            return True
        finally:
            await _call(cursor.close)

    async def fetch_memory_tags(
        self,
        tx: Any,
        memory_ids: Sequence[str],
    ) -> dict[str, list[str]]:
        if not memory_ids:
            return {}
        placeholders = ", ".join("?" for _ in memory_ids)
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id, tag FROM memory_tags "
                f"WHERE memory_id IN ({placeholders}) ORDER BY memory_id, tag WITH UR",
                tuple(memory_ids),
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        result = {memory_id: [] for memory_id in memory_ids}
        for row in rows:
            result.setdefault(row["memory_id"], []).append(row["tag"])
        return result

    async def semantic_search(
        self,
        tx: Any,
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
        mode = _resolve_db2_vector_index_mode(self._settings)
        # FETCH APPROX FIRST engages the DiskANN index; FETCH FIRST is
        # an exact scan. Both query the same VECTOR_DISTANCE function.
        fetch_clause = "FETCH APPROX FIRST ? ROWS ONLY" if mode == "approx" else "FETCH FIRST ? ROWS ONLY"
        # Over-fetch a wider candidate set when recency-boosting so the Python
        # re-rank below can promote a newer memory ranked just outside the
        # top-`limit` by pure vector distance. Mirrors PostgresBackend's
        # candidate_limit; the native FETCH APPROX FIRST DiskANN scan stays
        # engaged on the larger set, and we re-cap to `limit` after re-ranking.
        fetch_count = max(limit, min(limit * 4, 200)) if boost_recency else limit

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
                where.append(_BIND_RE.sub("?", clause))
            where_params = [params[m.group(1)] for m in _BIND_RE.finditer(clause)] if clause else []
            for col, val in (
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ):
                if val is not None:
                    where.append(f"m.{col} = ?")
                    where_params.append(val)
            space_condition, space_params = await self._vector_space_condition(tx, embedding)
            if space_condition:
                where.append(space_condition)
                where_params.extend(space_params)
            if tags:
                placeholders = ", ".join("?" for _ in tags)
                where.append(
                    f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
                )
                where_params.extend(tags)

            # Db2 12.1.5 EAP: the DiskANN vector index supports EUCLIDEAN
            # distance only. For L2-normalized embeddings (MNEMOS default)
            # this preserves the COSINE top-K ordering exactly — see the
            # module-level note above _resolve_db2_vector_index_mode.
            #
            # Recency boost: the rank-score expression with
            # ``- :w * (1 / (1 + (CURRENT DATE - CAST(m.updated AS DATE))))``
            # is not pushed through the DiskANN index by the optimizer,
            # so we always emit the bare distance for ``ORDER BY`` and
            # apply the recency adjustment in Python after fetch. This
            # keeps ``FETCH APPROX FIRST`` engaging the index even when
            # ``boost_recency=True``.
            rank_sql = f"VECTOR_DISTANCE(m.embedding, VECTOR(?, {len(embedding)}, FLOAT32), EUCLIDEAN)"
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.compressed_content, m.verbatim_content, "
                "m.owner_id, m.namespace, m.permission_mode, m.source_model, "
                "m.source_provider, m.source_session, m.source_agent, "
                "m.group_id, m.created, m.updated, m.archived_at, "
                "m.recall_count, m.last_recalled_at, m.consolidated_into, m.consolidated_at, "
                f"({rank_sql}) AS rank_score "
                "FROM memories m WHERE " + " AND ".join(where) + " "
                f"ORDER BY {rank_sql} ASC "
                f"{fetch_clause}"
            )
            await _call(cursor.execute, sql, (vec_literal, *where_params, vec_literal, fetch_count))
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

        if boost_recency and rows:
            # Match Oracle's recency formula:
            #   adjusted = distance - w * (1.0 / (1.0 + age_days))
            # using COALESCE(last_recalled_at, updated, created). We compute
            # age_days in Python so the SQL ORDER BY stays index-friendly.
            from datetime import timezone

            w = float(recency_weight)
            today = datetime.now(timezone.utc).date()
            # Re-sort ASC on an adjusted ordering key and re-cap to ``limit``.
            # Keep ``rank_score`` as the raw vector distance for route gates.
            rows.sort(key=lambda row: _boosted_rank_supersession_sort_key(row, today=today, recency_weight=w))
            rows = rows[:limit]

        return rows

    async def insert_memory(
        self,
        tx: Any,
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
        # Format embedding as Db2 VECTOR literal; NULL when absent.
        # Inlining it in the MERGE keeps the vector co-transactional
        # with the row — semantic_search sees it immediately.
        vec_literal: str | None = None
        vec_dim: int = 0
        if embedding:
            vec_literal = _validate_and_format_vector(embedding)
            vec_dim = len(embedding)
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"""
                    MERGE INTO memories t USING SYSIBM.SYSDUMMY1
                    ON (t.id = ?)
                    WHEN NOT MATCHED THEN INSERT (
                        id, content, category, subcategory, metadata, content_hash,
                        quality_rating, verbatim_content, owner_id, namespace,
                        permission_mode, source_model, source_provider,
                        source_session, source_agent,
                        embedding, created, updated
                    ) VALUES (
                        ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?,
                        ?, ?, ?, ?,
                        {f"VECTOR(?, {vec_dim}, FLOAT32)" if vec_literal else "NULL"},
                        COALESCE(?, CURRENT TIMESTAMP),
                        COALESCE(?, CURRENT TIMESTAMP)
                    )
                    """,
                    (
                        memory_id,
                        memory_id,
                        content,
                        category,
                        subcategory,
                        metadata_json,
                        _content_hash(content),
                        quality_rating,
                        verbatim_content,
                        owner_id,
                        namespace,
                        permission_mode,
                        source_model,
                        source_provider,
                        source_session,
                        source_agent,
                        *((vec_literal,) if vec_literal else ()),
                        created,
                        updated,
                    ),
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
        sql = (
            "MERGE INTO memories t USING SYSIBM.SYSDUMMY1 "
            "ON (t.id = ?) "
            "WHEN NOT MATCHED THEN INSERT ("
            "id, content, category, subcategory, metadata, content_hash, "
            "quality_rating, verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "embedding, created, updated"
            ") VALUES ("
            "?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
            f"{f'VECTOR(?, {vec_dim}, FLOAT32)' if vec_literal else 'NULL'}, "
            "COALESCE(?, CURRENT TIMESTAMP), COALESCE(?, CURRENT TIMESTAMP)"
            ")"
        )
        params = (
            memory_id,
            memory_id,
            content,
            category,
            subcategory,
            metadata_json,
            _content_hash(content),
            quality_rating,
            verbatim_content,
            owner_id,
            namespace,
            permission_mode,
            source_model,
            source_provider,
            source_session,
            source_agent,
            *((vec_literal,) if vec_literal else ()),
            created,
            updated,
        )
        try:

            def _go() -> int:
                cur = sync_conn.cursor()
                try:
                    cur.execute(sql, params)
                    return int(cur.rowcount or 0)
                finally:
                    cur.close()

            affected = await asyncio.to_thread(_go)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        if not affected:
            return "INSERT 0 0"
        await self._snapshot_created_memory(tx, memory_id=memory_id, content=content)
        return "INSERT 0 1"

    async def fetch_memory_by_id(self, tx: Any, memory_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, content, content_hash, category, subcategory, metadata,
                       quality_rating, compressed_content, verbatim_content,
                       owner_id, namespace, permission_mode, source_model,
                       source_provider, source_session, source_agent,
                       group_id, created, updated, archived_at, deleted_at,
                       (SELECT MAX(v.version_num) FROM memory_versions v
                         WHERE v.memory_id = memories.id AND v.branch = 'main'
                           AND v.deleted_at IS NULL) AS pinakes_version
                  FROM memories
                 WHERE id = ? AND deleted_at IS NULL
                """,
                (memory_id,),
            )
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    async def upsert_memory_embedding(self, tx: Any, memory_id: str, embedding: Sequence[float]) -> None:
        """Db2 override: positional bind (?) vs Oracle :name.

        Same shape as Oracle's variant — VECTOR column accepts
        array.array('f', vec). No-op when embedding is empty.
        2026-05-24: added so Db2 backend create_memory inline-embed
        actually writes the vector.
        """
        if not embedding:
            return
        vec_literal = _validate_and_format_vector(embedding)
        dim = len(embedding)
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        sql = f"UPDATE memories SET embedding = VECTOR(?, {dim}, FLOAT32) WHERE id = ?"
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, sql, (vec_literal, memory_id))
            finally:
                await _call(cursor.close)
            return

        def _go() -> None:
            cur = sync_conn.cursor()
            try:
                cur.execute(sql, (vec_literal, memory_id))
            finally:
                cur.close()

        await asyncio.to_thread(_go)

    async def clear_memory_embedding(self, tx: Any, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (NG-MN-13).

        Db2 override: positional bind (?) vs Oracle :name.
        """
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        sql = "UPDATE memories SET embedding = NULL WHERE id = ?"
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, sql, (memory_id,))
            finally:
                await _call(cursor.close)
            return

        def _go_clear() -> None:
            cur = sync_conn.cursor()
            try:
                cur.execute(sql, (memory_id,))
            finally:
                cur.close()

        await asyncio.to_thread(_go_clear)

    async def fetch_memory_content_revision(self, tx: Any, memory_id: str) -> str | None:
        """Read the committed content revision (stored ``content_hash``). See the ABC.

        Db2 override: positional bind (?) vs Oracle :name, with the same
        sync-connection fast path as the unconditional clear.
        """
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        sql = "SELECT content_hash FROM memories WHERE id = ? AND deleted_at IS NULL"
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, sql, (memory_id,))
                row = await _call(cursor.fetchone)
            finally:
                await _call(cursor.close)
        else:

            def _go_fetch() -> Any:
                cur = sync_conn.cursor()
                try:
                    cur.execute(sql, (memory_id,))
                    return cur.fetchone()
                finally:
                    cur.close()

            row = await asyncio.to_thread(_go_fetch)
        # ``fetchone`` returns None when no live row matches; guard against
        # an empty/None row before subscripting so a driver edge case cannot
        # raise. A present row carries the single ``content_hash`` column.
        if not row:
            return None
        value = row.get("content_hash") if isinstance(row, dict) else row[0]
        return None if value is None else str(value)

    async def set_memory_embedding_if_revision(
        self,
        tx: Any,
        memory_id: str,
        embedding: Sequence[float],
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector write (CROSS-T02). See the ABC contract.

        Db2 override: positional bind (?) vs Oracle :name, and the same
        sync-connection fast path as the unconditional upsert. The fence
        predicates the committed ``content_hash`` (kept current by
        ``update_memory``) and ``deleted_at IS NULL``.

        The match is read with ``SELECT ... FOR UPDATE``: the exclusive
        row lock is held across the write, so a concurrent content update
        cannot commit between the match check and the vector write (no
        TOCTOU window). The result comes from that probe, not from
        ``cursor.rowcount`` — Db2 reports 0 affected rows when the UPDATE
        assigns an identical vector value (the common re-apply case),
        which must still report ``True`` under the ABC contract. The
        ``UPDATE`` carries the same fence predicate in its ``WHERE``
        clause as defense-in-depth.
        """
        if not embedding:
            return False
        vec_literal = _validate_and_format_vector(embedding)
        # Db2's VECTOR constructor requires the dimension as part of the
        # statement structure — it cannot be bound as a parameter. ``dim``
        # is ``len(embedding)``: always a non-negative int by Python
        # semantics, and the empty case already returned above, so the
        # statement is built only from a structurally safe literal (the
        # same ``f"... VECTOR(?, {dim}, ...)"`` form the unconditional
        # upsert in this backend uses). The vector value and the fence
        # revision stay bound parameters (?).
        dim = len(embedding)
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        # The fence probe holds the exclusive row lock; the UPDATE applies
        # the vector under the same fence.
        probe_sql = "SELECT id FROM memories WHERE id = ? AND content_hash = ? AND deleted_at IS NULL FOR UPDATE"
        probe_params = (memory_id, expected_revision)
        # CROSS-T02: bump ``updated`` in the same atomic statement so an
        # embedding refresh does not leave it stale.
        sql = (
            f"UPDATE memories SET embedding = VECTOR(?, {dim}, FLOAT32), "
            "updated = CURRENT TIMESTAMP "
            "WHERE id = ? AND content_hash = ? AND deleted_at IS NULL"
        )
        params = (vec_literal, memory_id, expected_revision)
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, probe_sql, probe_params)
                if await _call(cursor.fetchone) is None:
                    return False
                await _call(cursor.execute, sql, params)
                return True
            finally:
                await _call(cursor.close)

        def _go() -> bool:
            cur = sync_conn.cursor()
            try:
                cur.execute(probe_sql, probe_params)
                if cur.fetchone() is None:
                    return False
                cur.execute(sql, params)
                return True
            finally:
                cur.close()

        return await asyncio.to_thread(_go)

    async def clear_memory_embedding_if_revision(
        self,
        tx: Any,
        memory_id: str,
        *,
        expected_revision: str,
    ) -> bool:
        """Revision-fenced vector clear (CROSS-T02). See the ABC contract.

        Db2 override: positional bind (?) vs Oracle :name. The fence match
        is read with ``SELECT ... FOR UPDATE`` (the exclusive row lock is
        held across the clear). The result comes from the probe, not from
        the ``UPDATE`` rowcount: Db2 reports 0 affected rows when
        ``embedding`` is already NULL (the already-cleared case), which
        must still report ``True``. The ``UPDATE`` carries the same fence
        predicate in its ``WHERE`` clause.
        """
        conn = _conn_from_tx(tx)
        sync_conn = getattr(conn, "_conn", None)
        probe_sql = "SELECT id FROM memories WHERE id = ? AND content_hash = ? AND deleted_at IS NULL FOR UPDATE"
        probe_params = (memory_id, expected_revision)
        sql = "UPDATE memories SET embedding = NULL WHERE id = ? AND content_hash = ? AND deleted_at IS NULL"
        params = (memory_id, expected_revision)
        if sync_conn is None:
            cursor = await _call(conn.cursor)
            try:
                await _call(cursor.execute, probe_sql, probe_params)
                if await _call(cursor.fetchone) is None:
                    return False
                await _call(cursor.execute, sql, params)
                return True
            finally:
                await _call(cursor.close)

        def _go_clear() -> bool:
            cur = sync_conn.cursor()
            try:
                cur.execute(probe_sql, probe_params)
                if cur.fetchone() is None:
                    return False
                cur.execute(sql, params)
                return True
            finally:
                cur.close()

        return await asyncio.to_thread(_go_clear)

    @track_source_mutation("source-change")
    async def update_memory(
        self,
        tx: Any,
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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sets_parts: list[str] = []
            params_list: list[Any] = []
            for key, value in fields.items():
                if key not in self._UPDATABLE_FIELDS:
                    continue
                if key == "updated":
                    continue
                sets_parts.append(f"{key} = ?")
                params_list.append(value)
            if "content" in fields and "content" in self._UPDATABLE_FIELDS:
                sets_parts.append("content_hash = ?")
                params_list.append(_content_hash(fields["content"]))
            if not sets_parts and fields.get("updated") is None:
                return await self.get_memory(
                    tx, memory_id, visibility=visibility, include_archived="consolidated_at" in fields
                )
            if "updated" in fields and fields.get("updated") is not None:
                sets_parts.append("updated = CAST(? AS TIMESTAMP)")
                params_list.append(fields["updated"])
            else:
                sets_parts.append("updated = CURRENT TIMESTAMP")

            clause, vis_params = _render_visibility(visibility)
            where = ["id = ?", "deleted_at IS NULL"]
            params_list.append(memory_id)
            if clause:
                # Convert named binds to positional (?).
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)

            # Version history: read the versioned columns before the write so
            # the snapshot below is taken only when a stored value changes.
            touched = await self._version_snapshot_gate(
                tx, (key for key in fields if key in self._UPDATABLE_FIELDS), fields
            )
            before = await self._read_versioned_image(tx, memory_id, lock=True) if touched else None

            sql = f"UPDATE memories SET {', '.join(sets_parts)} WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, tuple(params_list))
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
        tx: Any,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        requested_by: str | None = None,
        requested_at: Any = None,
        request_kind: str = "admin_purge",
        reason: str | None = None,
        source: Sequence[str] | None = None,
    ) -> Row | None:
        # The deletion record is built from this image, so it is read under
        # the row lock and holds until commit. An unlocked read here is
        # uncommitted read, and could record a value that never committed.
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
        if row is None:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = ?", "deleted_at IS NULL"]
            params_list: list[Any] = [memory_id]
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            await _call(
                cursor.execute,
                "UPDATE memories SET deleted_at = CURRENT TIMESTAMP, updated = CURRENT TIMESTAMP WHERE "
                + " AND ".join(where),
                tuple(params_list),
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        return row

    @track_source_mutation("soft-delete")
    async def delete_memory(
        self,
        tx: Any,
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
        # the row lock and holds until commit. An unlocked read here is
        # uncommitted read, and could record a value that never committed.
        row = await self.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
        if row is None:
            return None
        await require_deletion_log_times(tx)
        source = await prepare_direct_removal(tx, memory_id, removes_row=False, source=source, image=row)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = ?", "deleted_at IS NULL"]
            params_list: list[Any] = [memory_id]
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            await _call(
                cursor.execute,
                "UPDATE memories SET deleted_at = CURRENT TIMESTAMP WHERE " + " AND ".join(where),
                tuple(params_list),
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

    async def list_memories(
        self,
        tx: Any,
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
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL"]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if exclude_superseded:
                where.append("m.consolidated_into IS NULL")
            params_list: list[Any] = []
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            if category is not None:
                where.append("m.category = ?")
                params_list.append(category)
            if subcategory is not None:
                where.append("m.subcategory = ?")
                params_list.append(subcategory)
            if tags:
                placeholders = ", ".join("?" for _ in tags)
                where.append(
                    f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
                )
                params_list.extend(tags)
            for meta_key, meta_value in normalize_metadata_eq(metadata_eq).items():
                # FB103: Db2 writes this method natively (positional binds), so
                # it does not inherit Oracle's named-bind shape. JSON_VALUE
                # over the metadata CLOB is Db2's SQL/JSON reader; the path is
                # the validated literal and the value is bound.
                where.append(f"JSON_VALUE(m.metadata, '{metadata_json_path(meta_key)}') = ?")
                params_list.append(meta_value)
            where_sql = " AND ".join(where)

            await _call(
                cursor.execute,
                f"SELECT COUNT(*) FROM memories m WHERE {where_sql} WITH UR",
                tuple(params_list),
            )
            (total,) = await _call(cursor.fetchone) or (0,)

            page_params = tuple(params_list + [offset, limit])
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
                 OFFSET ? ROWS FETCH NEXT ? ROWS ONLY WITH UR
                """,
                page_params,
            )
            rows = await _fetch_all_dicts(cursor)
            return rows, int(total or 0)
        finally:
            await _call(cursor.close)

    async def count_memories(
        self,
        tx: Any,
        *,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        include_archived: bool = False,
    ) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL"]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            params_list: list[Any] = []
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            if category is not None:
                where.append("m.category = ?")
                params_list.append(category)
            if subcategory is not None:
                where.append("m.subcategory = ?")
                params_list.append(subcategory)
            where_sql = " AND ".join(where)
            await _call(
                cursor.execute,
                f"SELECT COUNT(*) FROM memories m WHERE {where_sql} WITH UR",
                tuple(params_list),
            )
            (total,) = await _call(cursor.fetchone) or (0,)
            return int(total or 0)
        finally:
            await _call(cursor.close)

    async def get_memory(
        self,
        tx: Any,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
        for_update: bool = False,
        include_deleted: bool = False,
    ) -> Row | None:
        lock_clause = " WITH RS USE AND KEEP UPDATE LOCKS" if for_update else ""
        # A consistent history read uses the isolation established by its transaction.
        if not for_update and not getattr(tx, "explicit_isolation", False):
            lock_clause = " WITH UR"
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = ["m.id = ?"]
            if not include_deleted:
                where.append("m.deleted_at IS NULL")
            params_list: list[Any] = [memory_id]
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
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
            await _call(cursor.execute, sql, tuple(params_list))
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    async def assert_memory_readable(self, tx: Any, memory_id: str, user: Any) -> None:
        visibility = VisibilityFilter.for_history(user)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = ["m.id = ?", "m.deleted_at IS NULL"]
            params_list: list[Any] = [memory_id]
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            sql = "SELECT 1 FROM memories m WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, tuple(params_list))
            rows = await _fetch_all_dicts(cursor)
            if not rows:
                raise PermissionError("Access denied")
        finally:
            await _call(cursor.close)

    async def fetch_memory_export(
        self,
        tx: Any,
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
            params_list: list[Any] = []
            if not include_secrets:
                where.append("(namespace IS NULL OR HEX(namespace) <> HEX(CAST(? AS VARCHAR(4000))))")
                params_list.append(VAULT_NAMESPACE)
            for col, val in [
                ("owner_id", effective_owner),
                ("namespace", effective_ns),
                ("category", category),
            ]:
                if val:
                    where.append(f"{col} = ?" if col == "category" else _identity_match(col, "?", "db2"))
                    params_list.append(val)
            if record_cursor is not None:
                where.append("(created > ? OR (created = ? AND id > ?))")
                params_list.extend([record_cursor[0], record_cursor[0], record_cursor[1]])
            params_list.extend([offset, limit])
            sql = (
                "SELECT id, content, category, subcategory, created, updated, "
                "owner_id, group_id, namespace, permission_mode, quality_rating, "
                "source_model, source_provider, source_session, source_agent, "
                "metadata, verbatim_content, archived_at, consolidated_into, consolidated_at, embedding, "
                "provenance AS prov_kind, morpheus_run_id, "
                "source_memories, federation_source "
                "FROM memories WHERE " + " AND ".join(where) + " "
                "ORDER BY created ASC, id ASC "
                "OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple(params_list))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fts_search(
        self,
        tx: Any,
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
        # FTS predicate is mode-gated (MNEMOS_DB2_TEXT_SEARCH):
        #   like     (default) — UPPER(content) LIKE '%term%'. Full-table scan,
        #                        works on stock Db2 with no Text Search server.
        #   contains           — CONTAINS(content, ?) = 1. Engages the Db2 Text
        #                        Search index. Opt-in: CONTAINS raises SQL20424N
        #                        when no text index exists, so it is never the
        #                        default.
        text_mode = _resolve_db2_text_search_mode(self._settings)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility, table_alias="m")
            where = ["m.deleted_at IS NULL"]
            params_list: list[Any] = []
            if not include_archived:
                where.append("m.archived_at IS NULL")
            if exclude_superseded:
                where.append("m.consolidated_into IS NULL")
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            if text_mode == "contains":
                # Native Db2 Text Search index predicate; the search argument is
                # the raw query term passed to CONTAINS.
                where.append("CONTAINS(m.content, ?) = 1")
                params_list.append(query.strip())
            else:
                search_term = query.strip().strip("%")
                where.append("UPPER(m.content) LIKE '%' || UPPER(?) || '%'")
                params_list.append(search_term)
            for col, val in [
                ("category", category),
                ("subcategory", subcategory),
                ("source_provider", source_provider),
                ("source_model", source_model),
                ("source_agent", source_agent),
            ]:
                if val is not None:
                    where.append(f"m.{col} = ?")
                    params_list.append(val)
            if tags:
                placeholders = ", ".join("?" for _ in tags)
                where.append(
                    f"EXISTS (SELECT 1 FROM memory_tags mt WHERE mt.memory_id = m.id AND mt.tag IN ({placeholders}))"
                )
                params_list.extend(tags)
            params_list.append(limit)
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.owner_id, m.namespace, m.created, m.updated, "
                "m.consolidated_into, m.consolidated_at "
                "FROM memories m WHERE " + " AND ".join(where) + " "
                "ORDER BY m.updated DESC FETCH FIRST ? ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple(params_list))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def find_active_duplicate_by_content_hash(
        self,
        tx: Any,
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
                "content_hash = ?",
                "owner_id = ?",
            ]
            params_list: list[Any] = [content_hash, owner_id]
            if not cross_namespace:
                where.append("namespace = ?")
                params_list.append(namespace)
            sql = (
                "SELECT id, content, category, subcategory, owner_id, namespace, "
                "created, updated FROM memories WHERE " + " AND ".join(where) + " FETCH FIRST 1 ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple(params_list))
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    # ── PR #8d: version-snapshot + recall + stats + memory-log (5 methods) ──

    #: Version snapshots are written in-repository (no trigger on Db2); see
    #: ``mnemos.persistence.version_snapshot``.
    _version_snapshot_dialect = "db2"

    async def set_suppress_version_snapshot(self, tx: Any) -> None:
        # Tx-object scope (Postgres SET LOCAL semantics): dies with the
        # transaction, so suppression can never leak into later writes.
        # ``insert_memory`` and ``update_memory`` consult the flag before
        # writing a version snapshot, so import flows share one contract
        # on every engine. Kept as a direct attribute write (no cursor
        # round-trip) so the compat mixin never touches the cursor
        # translator here.
        tx._suppress_version_snapshot = True

    async def fetch_versioned_memory_ids(self, tx: Any, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ",".join("?" for _ in memory_ids)
            await _call(
                cursor.execute,
                f"""
                SELECT DISTINCT memory_id
                  FROM memory_versions
                 WHERE memory_id IN ({placeholders})
                   AND deleted_at IS NULL
                """,
                tuple(memory_ids),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def gather_stats(self, tx: Any):
        from mnemos.persistence.base import MemoryStatsRow

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # A replica is identified by its federation_source column. Nothing
            # writes a "federation_origin" metadata key, so the previous LOCATE
            # search counted every replica as native.
            await _call(
                cursor.execute,
                """
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN federation_source IS NULL
                                THEN 1 ELSE 0 END) AS native_count,
                       SUM(CASE WHEN federation_source IS NOT NULL
                                THEN 1 ELSE 0 END) AS federated_count,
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

    async def bump_recall_and_get_memory(
        self,
        tx: Any,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            clause, vis_params = _render_visibility(visibility)
            where = ["id = ?", "deleted_at IS NULL"]
            params_list: list[Any] = [memory_id]
            if clause:
                pos_clause = _BIND_RE.sub("?", clause)
                for m in _BIND_RE.finditer(clause):
                    params_list.append(vis_params[m.group(1)])
                where.append(pos_clause)
            await _call(
                cursor.execute,
                "UPDATE memories SET "
                "recall_count = COALESCE(recall_count, 0) + 1, "
                "last_recalled_at = CURRENT TIMESTAMP "
                "WHERE " + " AND ".join(where),
                tuple(params_list),
            )
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        return await self.get_memory(tx, memory_id, visibility=visibility)

    async def bump_recall_counts(
        self,
        tx: Any,
        memory_ids: Sequence[str],
    ) -> int:
        ids = [str(memory_id) for memory_id in memory_ids]
        if not ids:
            return 0
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ", ".join(["?"] * len(ids))
            await _call(
                cursor.execute,
                "UPDATE memories SET "
                "recall_count = COALESCE(recall_count, 0) + 1, "
                "last_recalled_at = CURRENT TIMESTAMP "
                f"WHERE id IN ({placeholders}) "
                "AND deleted_at IS NULL "
                "AND archived_at IS NULL",
                tuple(ids),
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def fetch_memory_log(
        self,
        tx: Any,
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
                f"SELECT {LOG_COLUMNS} FROM memory_versions WHERE memory_id = ? AND deleted_at IS NULL{scope}",
                (memory_id, *scope_params),
            )
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return commits_in_walk_order(commit_ids, rows, limit)

    # ── PR #8e: commit-head / diff / checkout / allowlist / dedup / context
    #         (7 methods — closes out Memory repository) ──

    async def fetch_memory_head_checks(self, tx: Any, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ",".join("?" for _ in memory_ids)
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
                tuple(memory_ids),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_diff_commit_pair(
        self,
        tx: Any,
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
                "WHERE memory_id = ? AND commit_hash = ? "
                f"AND deleted_at IS NULL{scope}"
            )
            await _call(cursor.execute, sql, (memory_id, commit_a, *scope_params))
            row_a = await _row_to_dict(cursor, await _call(cursor.fetchone))
            await _call(cursor.execute, sql, (memory_id, commit_b, *scope_params))
            row_b = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return row_a, row_b
        finally:
            await _call(cursor.close)

    async def fetch_checkout_commit(
        self,
        tx: Any,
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
                 WHERE memory_id = ?
                   AND commit_hash = ?
                   AND deleted_at IS NULL{scope}
                """,
                (memory_id, commit_hash, *scope_params),
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def fetch_memory_versions(
        self,
        tx: Any,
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
                     WHERE memory_id = ?
                       AND branch = ?
                       AND deleted_at IS NULL AND version_num IS NOT NULL
                     ORDER BY version_num
                    """,
                    (memory_id, branch),
                )
                return await _fetch_all_dicts(cursor)
            scope, params = _version_user_clause(user)
            sql = (
                "SELECT version_num, snapshot_at, snapshot_by, change_type, "
                "content, metadata, branch, commit_hash, owner_id, namespace, verbatim_content, "
                "permission_mode, group_id "
                "FROM memory_versions "
                "WHERE memory_id = ? AND branch = ? AND deleted_at IS NULL AND version_num IS NOT NULL "
                f"{scope} ORDER BY version_num"
            )
            await _call(cursor.execute, sql, (memory_id, branch, *params))
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        return [r for r in rows if r.get("namespace") != VAULT_NAMESPACE]

    async def fetch_memory_version(
        self,
        tx: Any,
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
                     WHERE memory_id = ?
                       AND version_num = ?
                       AND branch = ?
                       AND deleted_at IS NULL
                    """,
                    (memory_id, version_num, branch),
                )
                return _only(await _fetch_all_dicts(cursor), memory_id, branch)
            scope, params = _version_user_clause(user)
            sql = (
                "SELECT id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, "
                "source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type, commit_hash, "
                "branch, group_id "
                "FROM memory_versions "
                "WHERE memory_id = ? AND version_num = ? AND branch = ? "
                "AND deleted_at IS NULL "
                f"{scope}"
            )
            await _call(cursor.execute, sql, (memory_id, version_num, branch, *params))
            row = _only(await _fetch_all_dicts(cursor), memory_id, branch)
        finally:
            await _call(cursor.close)
        if row is None or row.get("namespace") == VAULT_NAMESPACE:
            return None
        return row

    async def fetch_referenced_memory_allowlist(
        self,
        tx: Any,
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
            placeholders = ",".join("?" for _ in referenced_ids)
            where = [f"id IN ({placeholders})", "deleted_at IS NULL"]
            params_list: list[Any] = list(referenced_ids)
            if scope_owner is not None:
                where.append("owner_id = ?")
                params_list.append(scope_owner)
            if scope_namespace is not None:
                where.append("namespace = ?")
                params_list.append(scope_namespace)
            sql = "SELECT id, owner_id, namespace FROM memories WHERE " + " AND ".join(where)
            await _call(cursor.execute, sql, tuple(params_list))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def backfill_missing_content_hashes(
        self,
        tx: Any,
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
            # Db2 LUW cannot digest a CLOB in SQL: HASH() rejects LOBs (SQL-171)
            # and CAST(... AS VARCHAR(32672)) silently truncates, so a SQL
            # backfill would store a hash that is not the body's SHA-256. Read
            # the batch and hash it in Python with _content_hash -- the exact
            # function the insert and update paths already use -- so a
            # backfilled row and a freshly written row carry the same digest.
            await _call(
                cursor.execute,
                "SELECT id, content FROM memories WHERE content_hash IS NULL "
                "ORDER BY created ASC, id ASC FETCH FIRST ? ROWS ONLY",
                (int(batch_size),),
            )
            batch = await _fetch_all_dicts(cursor)
            updated = 0
            for row in batch:
                await _call(
                    cursor.execute,
                    "UPDATE memories SET content_hash = ?, updated = CURRENT TIMESTAMP "
                    "WHERE id = ? AND content_hash IS NULL",
                    (_content_hash(row.get("content")), row.get("id")),
                )
                updated += int(getattr(cursor, "rowcount", 0) or 0)
            return updated
        finally:
            await _call(cursor.close)

    async def find_duplicate_content_groups(
        self,
        tx: Any,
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
            params_list: list[Any] = []
            if namespace is not None:
                where.append("namespace = ?")
                params_list.append(namespace)
            # S2: the partition cannot include the normalized CLOB -- grouping on
            # a LOB is SQL0134N, so this sweep could not run at all. The identity
            # is content_hash itself: the exact SHA-256 of the newline-normalized
            # body that every insert, update and (now) backfill path writes in
            # Python with _content_hash. This backend cannot digest a CLOB in SQL
            # -- HASH() rejects LOBs (SQL-171) and CAST(... AS VARCHAR(32672))
            # truncates -- and a truncated digest here would group two distinct
            # long documents and consolidate one of them away.
            # S6: NULLS LAST, or an unrated duplicate outranks a rated one and is
            # kept as the canonical row (Postgres and Oracle keep the rated one).
            sql = (
                "WITH ordered AS ("
                "SELECT id, owner_id, namespace, content_hash, created, quality_rating, "
                "ROW_NUMBER() OVER ("
                "PARTITION BY owner_id, namespace, content_hash "
                "ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC"
                ") AS rn "
                "FROM memories WHERE " + " AND ".join(where) + " "
                "), grouped AS ("
                "SELECT owner_id, namespace, content_hash, COUNT(*) AS duplicate_count, "
                "LISTAGG(id, CHR(31)) WITHIN GROUP (ORDER BY rn ASC) AS memory_ids "
                "FROM ordered GROUP BY owner_id, namespace, content_hash HAVING COUNT(*) > 1"
                ") "
                "SELECT owner_id, namespace, content_hash, duplicate_count, memory_ids, "
                "SUBSTR(memory_ids, 1, LOCATE(CHR(31), memory_ids || CHR(31)) - 1) AS keep_id, "
                "SUBSTR(memory_ids, 1, LOCATE(CHR(31), memory_ids || CHR(31)) - 1) AS canonical_id "
                "FROM grouped "
                "ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC"
            )
            try:
                await _call(cursor.execute, sql, tuple(params_list))
                rows = await _fetch_all_dicts(cursor)
            except Exception as exc:  # noqa: BLE001 - classified by _is_listagg_overflow
                if not _is_listagg_overflow(exc):
                    raise
                _LOG.warning(
                    "Db2 LISTAGG overflow in the duplicate sweep (%s); re-reading one group's ids at a time.",
                    exc,
                )
                rows = await self._duplicate_groups_without_listagg(tx, where, params_list)
            for row in rows:
                raw_ids = row.get("memory_ids")
                if isinstance(raw_ids, (bytes, bytearray, memoryview)):
                    raw_ids = bytes(raw_ids).decode("utf-8", errors="replace")
                if isinstance(raw_ids, (list, tuple)):
                    ids = [str(part) for part in raw_ids if part]
                else:
                    ids = [part for part in str(raw_ids or "").split("\x1f") if part]
                if not ids:
                    ids = await self._read_duplicate_ids_by_row(tx, row)
                ids = _ordered_unique_ids(ids)
                row["memory_ids"] = ids
                row["keep_id"] = ids[0] if ids else None
                row["canonical_id"] = row["keep_id"]
                row["duplicate_count"] = int(row.get("duplicate_count") or 0)
            return rows
        finally:
            await _call(cursor.close)

    async def _duplicate_groups_without_listagg(
        self,
        tx: Any,
        where: list[str],
        params_list: list[Any],
    ) -> list[Row]:
        """The same duplicate groups, counted without LISTAGG.

        LISTAGG aborts the whole statement once one group's id list outgrows its
        VARCHAR result, so there are no rows to repair in Python: the sweep is
        re-run counting only, and each group's ids are then re-read in order.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sql = (
                "WITH ordered AS ("
                "SELECT id, owner_id, namespace, content_hash, "
                "ROW_NUMBER() OVER ("
                "PARTITION BY owner_id, namespace, content_hash "
                "ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC"
                ") AS rn "
                "FROM memories WHERE " + " AND ".join(where) + " "
                "), grouped AS ("
                "SELECT owner_id, namespace, content_hash, COUNT(*) AS duplicate_count "
                "FROM ordered GROUP BY owner_id, namespace, content_hash HAVING COUNT(*) > 1"
                ") "
                "SELECT owner_id, namespace, content_hash, duplicate_count FROM grouped "
                "ORDER BY duplicate_count DESC, owner_id ASC, namespace ASC, content_hash ASC"
            )
            await _call(cursor.execute, sql, tuple(params_list))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def _read_duplicate_ids_by_row(self, tx: Any, row: Row) -> list[str]:
        """Re-read one duplicate group's ids in the sweep's own order.

        The namespace match is NULL-safe: ``namespace = ?`` never matches a NULL
        namespace, so a group of memories with no namespace would come back empty
        and lose its keeper (FB119 review, confirmed on Db2).
        """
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
            await _call(
                cursor.execute,
                "SELECT id FROM memories WHERE owner_id = ? "
                "AND (namespace = ? OR (namespace IS NULL AND ? IS NULL)) "
                "AND content_hash = ? AND " + " AND ".join(where) + " "
                "ORDER BY created DESC, quality_rating DESC NULLS LAST, id DESC",
                (row.get("owner_id"), row.get("namespace"), row.get("namespace"), row.get("content_hash")),
            )
            return [str(r["id"]) for r in await _fetch_all_dicts(cursor) if r.get("id")]
        finally:
            await _call(cursor.close)

    async def consolidate_duplicate_memories(
        self,
        tx: Any,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        if not duplicate_ids:
            return 0
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ",".join("?" for _ in duplicate_ids)
            params_list = list(duplicate_ids) + [canonical_id]
            # F-3: a replica's lifecycle belongs to its source.
            fence = _eligibility.local_sweep_predicate("")
            duplicate_guard = f"AND {fence}" if fence else ""
            await _call(
                cursor.execute,
                f"""
                UPDATE memories
                   SET deleted_at = CURRENT TIMESTAMP
                 WHERE id IN ({placeholders})
                   AND id != ?
                   AND deleted_at IS NULL
                   {duplicate_guard}
                """,
                tuple(params_list),
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def fetch_memory_context(
        self,
        tx: Any,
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


class Db2KGRepository(_Db2OraCompatMixin, OracleKGRepository):
    """KG triples repository — Db2-native overrides for insert + fetch.

    All three methods emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` / ``CURRENT DATE`` (no ``SYSTIMESTAMP`` / ``SYSDATE``)
    - ``COALESCE`` (no ``NVL``)
    - ``DECFLOAT`` for confidence floats (no ``NUMBER``)

    ``created`` is a ``DATE`` column. The ibm_db_dbi driver binds a Python
    ``datetime`` to a ``DATE`` target only through an explicit
    ``DATE(CAST(? AS TIMESTAMP))`` chain: a bare ``CAST(? AS DATE)`` over a
    datetime bind fails with CLI0114E (SQLSTATE=22008, "Datetime field
    overflow") because the CLI tries to fit the full timestamp into a date
    field. The ``DATE(...)`` wrapper drops the time component first, which
    is exactly the column's semantics.
    The point lookup projects that date as midnight for timestamp comparison.
    """

    async def insert_kg_triple(
        self,
        tx: Any,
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
            await _call(
                cursor.execute,
                """
                INSERT INTO kg_triples (
                    id, subject, predicate, object, subject_type, object_type,
                    valid_from, valid_until, memory_id, confidence, created,
                    owner_id, namespace
                )
                SELECT
                    ?, ?, ?, ?, ?, ?,
                    COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP),
                    CAST(? AS TIMESTAMP),
                    ?,
                    COALESCE(CAST(? AS DECFLOAT), CAST(1.0 AS DECFLOAT)),
                    COALESCE(CAST(DATE(CAST(? AS TIMESTAMP)) AS DATE), CURRENT DATE),
                    ?, COALESCE(CAST(? AS VARCHAR(100)), 'default')
                FROM SYSIBM.SYSDUMMY1
                WHERE NOT EXISTS (SELECT 1 FROM kg_triples WHERE id = ?)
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
                    triple_id,
                ),
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_kg_triple_by_id(self, tx: Any, triple_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, subject, predicate, object, subject_type, object_type,
                       valid_from, valid_until, memory_id, confidence,
                       owner_id, namespace, metadata,
                       CAST(created AS TIMESTAMP) AS created, deleted_at
                  FROM kg_triples
                 WHERE id = ? AND deleted_at IS NULL
                """,
                (triple_id,),
            )
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    async def fetch_kg_triples_for_export(
        self,
        tx: Any,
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
            params: list[Any] = []
            if not include_secrets:
                where.append("(namespace IS NULL OR HEX(namespace) <> HEX(CAST(? AS VARCHAR(4000))))")
                params.append(VAULT_NAMESPACE)
            if memory_ids:
                placeholders = ",".join("?" for _ in memory_ids)
                if include_unattached:
                    where.append(f"(memory_id IS NULL OR memory_id IN ({placeholders}))")
                else:
                    where.append(f"memory_id IN ({placeholders})")
                params.extend(memory_ids)
            elif include_unattached:
                where.append("memory_id IS NULL")
            else:
                return []
            if effective_owner:
                where.append(_identity_match("owner_id", "?", "db2"))
                params.append(effective_owner)
            if effective_ns:
                where.append(_identity_match("namespace", "?", "db2"))
                params.append(effective_ns)
            sql = (
                "SELECT id, subject, predicate, object, subject_type, object_type, "
                "valid_from, valid_until, memory_id, confidence, created, owner_id, "
                "namespace FROM kg_triples WHERE " + " AND ".join(where) + " "
                f"FETCH FIRST {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple(params))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_kg_triples_for_page(
        self,
        tx: Any,
        *,
        subject: str | None,
        obj: str | None,
        predicates: Sequence[str],
        namespace: str | None,
        owner_id: str | None,
        limit: int,
        offset: int,
    ) -> tuple[list[Row], int]:
        """Db2-native page-edge read: ``?`` positional binds, ``OFFSET``/``FETCH``.

        The Oracle facade renders ``:name`` binds; Db2 executes only
        positional binds, and the native cursor performs no Oracle→Db2
        token translation, so this override emits the Db2 form directly.
        """
        from mnemos.persistence.kg_routes import object_filter

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            where: list[str] = ["deleted_at IS NULL"]
            params: list[Any] = []
            if subject is not None:
                where.append("subject = ?")
                params.append(subject)
            if obj is not None:
                clause, values = object_filter("db2", obj)
                where.append(clause)
                params.extend(values)
            if predicates:
                placeholders = ",".join("?" for _ in predicates)
                where.append(f"predicate IN ({placeholders})")
                params.extend(predicates)
            if namespace is not None:
                where.append("namespace = ?")
                params.append(namespace)
            if owner_id is not None:
                where.append("owner_id = ?")
                params.append(owner_id)
            where_sql = " AND ".join(where)
            await _call(
                cursor.execute,
                f"SELECT COUNT(*) FROM kg_triples WHERE {where_sql}",
                tuple(params),
            )
            row = await _call(cursor.fetchone)
            total = int(row[0]) if row else 0
            # Db2's OFFSET/FETCH clause expects the offset first, then the
            # fetch count; bind in that order so pagination is not inverted.
            page_params = tuple(params) + (offset, limit)
            await _call(
                cursor.execute,
                f"SELECT id, subject, predicate, object, subject_type, object_type, "
                f"valid_from, valid_until, memory_id, confidence, created, owner_id, namespace "
                f"FROM kg_triples WHERE {where_sql} "
                f"ORDER BY valid_from ASC, created ASC, id ASC "
                f"OFFSET ? ROWS FETCH NEXT ? ROWS ONLY",
                page_params,
            )
            rows = await _fetch_all_dicts(cursor)
            return rows, int(total or 0)
        finally:
            await _call(cursor.close)


class Db2VersionRepository(_Db2OraCompatMixin, OracleVersionRepository):
    """Version history repository — Db2-native overrides for insert + fetches.

    All four methods emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` (no ``SYSTIMESTAMP``)
    - ``COALESCE`` (no ``NVL``)
    - ``INTEGER`` for permission_mode (no ``NUMBER``)
    - ``SYSIBM.SYSDUMMY1`` (no ``dual``)
    """

    async def fetch_version_contents(
        self,
        tx: Any,
        memory_id: str,
        version_nums: Sequence[int],
        branch: str,
        visibility: Any,
    ) -> list[Row]:
        """Db2-native ``fetch_version_contents``: ``?`` positional binds.

        The Oracle facade renders ``:name`` binds; Db2 executes only
        positional binds. The Db2 ``_version_visibility_clause`` already
        emits ``?`` placeholders (the ``_BIND_RE`` rewrite applies at
        render time), so this override builds the positional parameter
        tuple — (memory, branch, versions, clause params) — and splices
        the clause directly, matching every other Db2 version-read path.
        """
        from mnemos.core.auth_context import UserContext

        # Convert the ABC VisibilityFilter envelope to the facade's
        # UserContext (shared helper; fails closed for namespace-None).
        user = self._visibility_to_user(visibility)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            cols = "version_num, content, metadata, namespace, verbatim_content"
            nums = list(version_nums)
            if not nums:
                return []
            if isinstance(user, UserContext) and user.role == "root":
                ph = ", ".join(["?"] * len(nums))
                # Root skips tenancy but still honours the vault
                # subtraction and an explicit namespace pin (shared
                # helper; no duplicated root logic here).
                root_pred, root_pred_params = _version_root_predicate(visibility)
                where = f"memory_id = ? AND branch = ? AND version_num IN ({ph}) AND deleted_at IS NULL"
                if root_pred:
                    where += f" AND ({root_pred})"
                root_params: list[Any] = [memory_id, branch, *nums, *root_pred_params]
                await _call(
                    cursor.execute,
                    f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                    tuple(root_params),
                )
                return require_one_per_number(await _fetch_all_dicts(cursor), memory_id, branch)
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
            # The Db2 clause builder already renders ``?`` positional
            # placeholders; the ordered clause params follow the base
            # (memory, branch, versions) binds.
            ph = ", ".join(["?"] * len(nums))
            where = f"memory_id = ? AND branch = ? AND version_num IN ({ph}) AND deleted_at IS NULL"
            if clause:
                where += f" AND ({clause})"
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                tuple([memory_id, branch, *nums, *vis_params]),
            )
            return require_one_per_number(await _fetch_all_dicts(cursor), memory_id, branch)
        finally:
            await _call(cursor.close)

    async def insert_memory_version(
        self,
        tx: Any,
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
        # Db2 stores version JSON fields as text-compatible JSON values;
        # normalize Python lists/dicts here so callers can use one repo
        # contract across SQLite/Postgres/Oracle/Db2/MySQL.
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
                "SELECT id FROM memories WHERE id = ?" + _ROW_LOCK["db2"],
                (memory_id,),
            )
            await _call(cursor.fetchone)
            await _call(
                cursor.execute,
                """
                INSERT INTO memory_versions (
                    id, memory_id, version_num, content, category, subcategory,
                    metadata, verbatim_content, owner_id, namespace,
                    permission_mode, source_model, source_provider, source_session,
                    source_agent, snapshot_at, snapshot_by, change_type,
                    commit_hash, parent_version_id, branch, merge_parents, group_id
                )
                SELECT
                    CAST(? AS VARCHAR(256)), CAST(? AS VARCHAR(256)), CAST(? AS INTEGER),
                    CAST(? AS CLOB(2G)), CAST(? AS VARCHAR(256)), CAST(? AS VARCHAR(256)),
                    CAST(? AS CLOB(2G)), CAST(? AS CLOB(2G)), CAST(? AS VARCHAR(256)),
                    CAST(? AS VARCHAR(256)),
                    COALESCE(CAST(? AS INTEGER), 600),
                    CAST(? AS VARCHAR(256)), CAST(? AS VARCHAR(256)),
                    CAST(? AS VARCHAR(256)), CAST(? AS VARCHAR(256)),
                    COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP),
                    CAST(? AS VARCHAR(256)), COALESCE(CAST(? AS VARCHAR(40)), 'create'),
                    CAST(? AS VARCHAR(256)), CAST(? AS VARCHAR(256)),
                    COALESCE(CAST(? AS VARCHAR(256)), 'main'),
                    CAST(? AS CLOB(2G)), CAST(? AS VARCHAR(256))
                FROM SYSIBM.SYSDUMMY1
                WHERE NOT EXISTS (SELECT 1 FROM memory_versions WHERE id = ?)
                  AND NOT EXISTS (
                      SELECT 1 FROM memory_versions
                       WHERE memory_id = ? AND branch = COALESCE(CAST(? AS VARCHAR(256)), 'main') AND version_num = ?)
                """,
                (
                    version_id,
                    memory_id,
                    version_num,
                    MISSING_CONTENT if content is None else content,
                    category,
                    subcategory,
                    metadata_text,
                    verbatim_content,
                    owner_id if owner_id is not None else UNRESOLVED_IDENTITY,
                    namespace if namespace is not None else UNRESOLVED_IDENTITY,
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
                    version_id,  # for the NOT EXISTS subqueries
                    memory_id,
                    branch,
                    version_num,
                ),
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_memory_version_by_id(self, tx: Any, version_id: str) -> Row | None:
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
                 WHERE id = ? AND deleted_at IS NULL
                """,
                (version_id,),
            )
            rows = await _fetch_all_dicts(cursor)
            if rows:
                out = rows[0]
                if isinstance(out.get("merge_parents"), str):
                    try:
                        import json

                        out["merge_parents"] = json.loads(out["merge_parents"])
                    except Exception:
                        pass
                return out
            return None
        finally:
            await _call(cursor.close)

    async def list_memory_versions(
        self,
        tx: Any,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """List version summaries for ``memory_id`` on ``branch`` (oldest first)."""
        from mnemos.core.auth_context import UserContext

        user = self._visibility_to_user(visibility)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            cols = "version_num, snapshot_at, snapshot_by, change_type, content, branch, metadata, namespace, verbatim_content"
            if isinstance(user, UserContext) and user.role == "root":
                # Root skips tenancy but still honours the vault
                # subtraction and an explicit namespace pin (shared
                # helper; no duplicated root logic here).
                root_pred, root_pred_params = _version_root_predicate(visibility)
                where = "memory_id = ? AND branch = ? AND deleted_at IS NULL AND version_num IS NOT NULL"
                if root_pred:
                    where += f" AND ({root_pred})"
                root_params: list[Any] = [memory_id, branch, *root_pred_params]
                await _call(
                    cursor.execute,
                    f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                    tuple(root_params),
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
            clause, vis_params = _version_visibility_clause(
                visibility.user_id,
                visibility.group_ids,
                namespace=ns,
                exclude_namespaces=tuple(dict.fromkeys((*visibility.exclude_namespaces, VAULT_NAMESPACE))),
            )
            where = "memory_id = ? AND branch = ? AND deleted_at IS NULL AND version_num IS NOT NULL"
            params: list[Any] = [memory_id, branch]
            if clause:
                where += f" AND ({clause})"
                params.extend(vis_params)
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions WHERE {where} ORDER BY version_num ASC",
                tuple(params),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def get_memory_version(
        self,
        tx: Any,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """Fetch one version snapshot with per-snapshot tenancy applied.

        Positional binds, so it runs on the native dialect as well as in
        Oracle compatibility mode. Root skips tenancy but still honors a
        namespace pin and the vault subtraction.
        """
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            clause, params = _version_root_predicate(visibility)
        else:
            if visibility.namespace is None:
                raise PermissionError("Access denied: namespace required")
            clause, params = _version_visibility_clause(
                visibility.user_id,
                visibility.group_ids,
                namespace=visibility.namespace,
                exclude_namespaces=tuple(dict.fromkeys((*visibility.exclude_namespaces, VAULT_NAMESPACE))),
            )
        cols = (
            "id, memory_id, version_num, content, category, subcategory, metadata, "
            "verbatim_content, owner_id, namespace, permission_mode, "
            "source_model, source_provider, source_session, source_agent, "
            "snapshot_at, snapshot_by, change_type, commit_hash"
        )
        where = "memory_id = ? AND version_num = ? AND branch = ? AND deleted_at IS NULL"
        if clause:
            where += f" AND ({clause})"
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                f"SELECT {cols} FROM memory_versions WHERE {where}",
                (memory_id, version_num, branch, *params),
            )
            return _only(await _fetch_all_dicts(cursor), memory_id, branch)
        finally:
            await _call(cursor.close)

    async def fetch_memory_versions_for_export(
        self,
        tx: Any,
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
            placeholders = ", ".join("?" for _ in memory_ids)
            params: list[Any] = list(memory_ids)
            where = ["deleted_at IS NULL", resolved_version_scope(), f"memory_id IN ({placeholders})"]
            if not include_secrets:
                where.append("(namespace IS NULL OR HEX(namespace) <> HEX(CAST(? AS VARCHAR(4000))))")
                params.append(VAULT_NAMESPACE)
            if effective_owner:
                where.append(_identity_match("owner_id", "?", "db2"))
                params.append(effective_owner)
            if effective_ns:
                where.append(_identity_match("namespace", "?", "db2"))
                params.append(effective_ns)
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
            await _call(cursor.execute, sql, tuple(params))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_memory_versions_by_ids(self, tx: Any, version_ids: Sequence[str]) -> list[Row]:
        if not version_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ", ".join("?" for _ in version_ids)
            params = tuple(version_ids)
            sql = (
                f"SELECT id, memory_id, owner_id, namespace FROM memory_versions "
                f"WHERE id IN ({placeholders}) AND deleted_at IS NULL"
            )
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


class Db2BranchRepository(_Db2OraCompatMixin, OracleBranchRepository):
    """Branch management repository — Db2-native overrides (4 methods).

    Second MERGE INTO native (after State PR #3). All emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` (no ``SYSTIMESTAMP``)
    - ``SYSIBM.SYSDUMMY1`` (no ``dual``)
    - ``COALESCE`` where needed; IN-list with ``?``; FETCH FIRST + ROW_NUMBER native.

    ``create_memory_branch`` is inherited: its statements carry no dialect
    beyond the bind style and the row-lock clause selected here.
    """

    _branch_dialect = "db2"

    def _branch_version_scope(self, user: Any) -> tuple[str, list[Any]]:
        return _version_user_clause(user)

    async def upsert_memory_branch_head(
        self,
        tx: Any,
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
                USING (SELECT
                    CAST(? AS VARCHAR(100)) AS memory_id,
                    CAST(? AS VARCHAR(100)) AS name,
                    CAST(? AS VARCHAR(100)) AS head_version_id,
                    CAST(? AS VARCHAR(100)) AS branch_id
                       FROM SYSIBM.SYSDUMMY1) src
                   ON (m.memory_id = src.memory_id AND m.name = src.name)
                WHEN MATCHED THEN UPDATE SET
                    head_version_id = src.head_version_id
                WHEN NOT MATCHED THEN INSERT (
                    id, memory_id, name, head_version_id, created_at
                ) VALUES (
                    src.branch_id,
                    src.memory_id,
                    src.name,
                    src.head_version_id,
                    CURRENT TIMESTAMP
                )
                """,
                (memory_id, branch, head_version_id, branch_row_id(memory_id, branch)),
            )
            # Db2 takes no subquery in the CASE of a MERGE assignment.
            await _call(
                cursor.execute,
                "UPDATE memory_branches SET deleted_at = NULL WHERE memory_id = ? AND name = ? "
                "AND deleted_at IS NOT NULL AND EXISTS "
                "(SELECT 1 FROM memories x WHERE x.id = memory_branches.memory_id AND x.deleted_at IS NULL)",
                (memory_id, branch),
            )
        finally:
            await _call(cursor.close)

    async def fetch_memory_branch_heads(
        self,
        tx: Any,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]:
        if not memory_ids:
            return []
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ", ".join("?" for _ in memory_ids)
            params: list[Any] = list(memory_ids)
            where = [f"memory_id IN ({placeholders})", "deleted_at IS NULL", "version_num IS NOT NULL"]
            if authorized_version_uuids is not None:
                if not authorized_version_uuids:
                    return []
                vid_ph = ", ".join("?" for _ in authorized_version_uuids)
                where.append(f"id IN ({vid_ph})")
                params.extend(authorized_version_uuids)
            sql = (
                "SELECT memory_id, branch, id AS head_version_id, version_num, holders FROM ("
                "  SELECT memory_id, branch, id, version_num, "
                "         COUNT(*) OVER (PARTITION BY memory_id, branch, version_num) AS holders, "
                "         ROW_NUMBER() OVER ("
                "             PARTITION BY memory_id, branch "
                "             ORDER BY version_num DESC"
                "         ) AS rn "
                "  FROM memory_versions "
                f"  WHERE {' AND '.join(where)}"
                ") ranked WHERE rn = 1"
            )
            await _call(cursor.execute, sql, tuple(params))
            return checked_branch_heads(await _fetch_all_dicts(cursor))
        finally:
            await _call(cursor.close)

    async def delete_memory_branches_for_memories(self, tx: Any, memory_ids: Sequence[str]) -> None:
        if not memory_ids:
            return None
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            placeholders = ", ".join("?" for _ in memory_ids)
            await _call(
                cursor.execute,
                f"DELETE FROM memory_branches WHERE memory_id IN ({placeholders})",
                tuple(memory_ids),
            )
        finally:
            await _call(cursor.close)
        return None


class Db2CompressionRepository(_Db2OraCompatMixin, OracleCompressionRepository):
    """Compression statistics repository — Db2-native overrides for candidate checks + variants.

    All five methods emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` (no ``SYSTIMESTAMP``)
    - ``COALESCE`` (no ``NVL``)
    - ``FROM SYSIBM.SYSDUMMY1`` (no ``FROM DUAL``)
    """

    async def compression_candidate_exists(
        self,
        tx: Any,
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
                 WHERE id = ?
                   AND memory_id = ?
                   AND owner_id = ?
                """,
                (candidate_id, memory_id, owner_id),
            )
            row = await _call(cursor.fetchone)
            return row is not None
        finally:
            await _call(cursor.close)

    async def insert_compressed_variant(
        self,
        tx: Any,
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
                    ?, ?, ?, ?, ?,
                    ?, ?, ?,
                    ?, ?, COALESCE(CAST(? AS VARCHAR(40)), 'balanced'), ?,
                    COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP)
                FROM SYSIBM.SYSDUMMY1
                WHERE NOT EXISTS (
                    SELECT 1 FROM memory_compressed_variants WHERE memory_id = ?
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
                    memory_id,
                ),
            )
            affected = int(getattr(cursor, "rowcount", 0) or 0)
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise
        finally:
            await _call(cursor.close)
        return "INSERT 0 1" if affected else "INSERT 0 0"

    async def fetch_compressed_variant_by_memory_id(self, tx: Any, memory_id: str) -> Row | None:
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
                 WHERE memory_id = ?
                """,
                (memory_id,),
            )
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    async def gather_stats(self, tx: Any):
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
        tx: Any,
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
            placeholders = ",".join("?" for _ in memory_ids)
            where = [f"memory_id IN ({placeholders})"]
            params: list[Any] = list(memory_ids)
            if effective_owner:
                where.append(_identity_match("owner_id", "?", "db2"))
                params.append(effective_owner)
            sql = (
                "SELECT memory_id, owner_id, winner_candidate_id, engine_id, "
                "engine_version, compressed_content, compressed_tokens, "
                "compression_ratio, quality_score, composite_score, "
                "scoring_profile, judge_model, selected_at "
                "FROM memory_compressed_variants WHERE " + " AND ".join(where) + " "
                f"OFFSET 0 ROWS FETCH NEXT {int(hard_limit) + 1} ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple(params))
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


class Db2MorpheusRepository(_Db2OraCompatMixin, OracleMorpheusRepository):
    """Db2 12.1.5 (Oracle Compat) impl of :class:`MorpheusRepository` (item 11a).

    Inherits most methods from :class:`OracleMorpheusRepository` because
    the cursor layer in :class:`_Db2AsyncCursor.execute` rewrites
    Oracle→Db2 dialect tokens (``SYSTIMESTAMP``→``CURRENT TIMESTAMP``,
    ``:name``→``?``, ``TIMESTAMP WITH TIME ZONE``→``TIMESTAMP``)
    transparently. Override ``rollback_run`` because Db2 ORA-compat
    mode has no native JSON update function — we use read-modify-write
    on ``memories.metadata`` to delete the
    ``pre_consolidate_permission_mode`` key, exactly as the Oracle
    read-modify-write fallback does. This is an admin rollback path
    so the extra round trip is acceptable.

    Item 11b: ``merge_run_config`` is also overridden because the
    Oracle impl's ``cursor.setinputsizes(new_config=oracledb.DB_TYPE_CLOB)``
    would crash on Db2 — ``oracledb`` is not an installed dependency on
    a Db2 fleet. ``ibm_db_dbi`` handles CLOB parameter binding
    automatically when given a Python ``str``, so the Db2 override
    drops the ``setinputsizes`` call entirely. ``fetch_cluster_candidates``
    inherits unchanged because the only ``import oracledb`` in the
    Oracle impl lives inside ``merge_run_config``.

    The Oracle parent's ``rollback_run`` body is otherwise portable:
    every JSON call (``JSON_EXISTS``, ``JSON_VALUE``) and the
    ``STANDARD_HASH(..., 'SHA256')`` audit hash translate through
    the cursor layer. The one place that breaks is ``JSON_MERGEPATCH``
    which Db2 doesn't support — we replace it with explicit
    read-modify-write.

    Schema is the result of item 11a's
    ``0061c_morpheus_runs_parity.sql`` — the canonical 19-column
    Postgres shape retconned onto Db2 with TIMESTAMP (not TIMESTAMP
    WITH TIME ZONE) and CLOB config/namespace columns.

    Item 11c's Oracle parent already uses locked read-modify-write for
    CONSOLIDATE and ``MERGE`` for EXTRACT, both accepted by Db2's
    compatibility cursor.  The only new driver gap is Oracle CLOB bind
    sizing; ``_set_morpheus_clob_inputs`` is therefore a no-op here
    because ``ibm_db_dbi`` binds Python strings to CLOB directly.
    """

    _memory_repository = Db2MemoryRepository

    @staticmethod
    def _set_morpheus_clob_inputs(cursor: Any, **names: Any) -> None:
        """Db2 binds Python strings to CLOB without python-oracledb hints."""
        _ = cursor, names

    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """Db2 read-modify-write rollback — see :class:`MorpheusRepository`."""
        import json

        # Rows this run created are removed and recorded below.
        await require_deletion_log_times(tx)
        await lock_memory_identities(tx, None)
        conn = _conn_from_tx(tx)
        # Step 1: drop the join table rows FIRST so we still have their
        # memory_ids in the result set; then delete the kg_triples.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id FROM morpheus_extract_run_memories WHERE run_id = ?",
                (run_id,),
            )
            run_mem_rows = await _call(cursor.fetchall) or []
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_extract_run_memories WHERE run_id = ?",
                (run_id,),
            )
            await _call(
                cursor.execute,
                "DELETE FROM kg_triples WHERE extracted_by_run_id = ?",
                (run_id,),
            )
        finally:
            await _call(cursor.close)
        affected_ids = {str(r[0]) for r in run_mem_rows if r and r[0] is not None}
        # Step 3: clear triples_extracted_at.
        if affected_ids:
            placeholders = ",".join("?" for _ in affected_ids)
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"UPDATE memories SET triples_extracted_at = NULL WHERE id IN ({placeholders})",
                    tuple(affected_ids),
                )
            finally:
                await _call(cursor.close)
        n_extract_reset = len(affected_ids)
        # Step 4: read-modify-write to delete the audit key.
        # We need to read the metadata CLOB and parse it (Db2 has no
        # JSON_EXISTS in ORA-compat mode). The Python JSON parser sees
        # plain JSON text. We then re-serialize without the audit key
        # and UPDATE.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, metadata FROM memories
                 WHERE morpheus_run_id = ?
                   AND deleted_at IS NULL
                   AND metadata IS NOT NULL
                 WITH RS USE AND KEEP UPDATE LOCKS
                """,
                (run_id,),
            )
            restore_rows = await _call(cursor.fetchall) or []
        finally:
            await _call(cursor.close)
        n_restored = 0
        memory_repo = self._memory_repository()
        for row in restore_rows:
            mid = row[0]
            metadata_raw = row[1]
            try:
                metadata_dict = json.loads(metadata_raw) if metadata_raw else {}
            except (json.JSONDecodeError, TypeError):
                continue
            if not isinstance(metadata_dict, dict):
                continue
            pre_mode = metadata_dict.pop(self._PRE_CONSOLIDATE_PERMISSION_KEY, None)
            if pre_mode is None:
                continue
            before = await memory_repo._read_versioned_image(tx, mid, lock=True)
            cursor = await _call(conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    """
                    UPDATE memories
                       SET consolidated_into = NULL,
                           consolidated_at = NULL,
                           permission_mode = COALESCE(?, permission_mode),
                           metadata = ?,
                           morpheus_run_id = NULL
                     WHERE id = ?
                       AND deleted_at IS NULL
                    """,
                    (
                        int(pre_mode) if pre_mode is not None else None,
                        json.dumps(metadata_dict),
                        mid,
                    ),
                )
                restored = int(getattr(cursor, "rowcount", 0) or 0)
            finally:
                await _call(cursor.close)
            if restored:
                await memory_repo._snapshot_consolidation_update(tx, mid, before)
                n_restored += restored
        # Step 5: audit the complete content before deletion.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, content FROM memories
                 WHERE morpheus_run_id = ?
                   AND provenance = 'morpheus_local'
                   AND deleted_at IS NULL
                """,
                (run_id,),
            )
            run_created = await _call(cursor.fetchall) or []
        finally:
            await _call(cursor.close)
        designated = await vault_designated_run_ids(tx, run_id)
        for row in run_created:
            mid = row[0]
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
                           CAST(? AS VARCHAR(64)),
                           owner_id, namespace,
                           CAST(? AS VARCHAR(256)),
                           CURRENT TIMESTAMP - CURRENT TIMEZONE, CURRENT TIMESTAMP - CURRENT TIMEZONE,
                           'admin_purge', CAST(? AS CLOB(1M)), CAST(? AS CLOB(1M))
                      FROM memories
                     WHERE id = ?
                       AND provenance = 'morpheus_local'
                       AND deleted_at IS NULL
                    """,
                    (
                        CONTENT_NOT_RECORDED,
                        str(requested_by),
                        f"MORPHEUS rollback {run_id}",
                        json.dumps(rollback_source(run_id, mid in designated)),
                        mid,
                    ),
                )
            finally:
                await _call(cursor.close)
        # Step 6: versions cascade with the memory. Branches have their own keys.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM memory_branches WHERE memory_id IN ("
                "SELECT id FROM memories WHERE morpheus_run_id = ? "
                "AND provenance = 'morpheus_local' AND deleted_at IS NULL)",
                (run_id,),
            )
            await _call(
                cursor.execute,
                "DELETE FROM memories WHERE morpheus_run_id = ? "
                "AND provenance = 'morpheus_local' "
                "AND deleted_at IS NULL",
                (run_id,),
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
                "finished_at = COALESCE(finished_at, CURRENT TIMESTAMP) "
                "WHERE id = ?",
                (run_id,),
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

    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """Db2 override of MORPHEUS merge_run_config — item 11b.

        Same read-modify-write as :class:`OracleMorpheusRepository.merge_run_config`
        but without ``cursor.setinputsizes(oracledb.DB_TYPE_CLOB)``
        — ``oracledb`` is not installed on a Db2 fleet, so the
        Oracle parent's import-oracledb branch would crash on call.
        ``ibm_db_dbi`` binds Python ``str`` values to CLOB columns
        automatically, so the Db2 form is the simpler ``UPDATE ...
        SET config = ?`` without a bind-type hint.

        ``fetch_cluster_candidates`` is inherited unchanged from
        Oracle — its only ``import oracledb`` reference is gated to
        ``merge_run_config`` (which the Db2 override shadows).
        """
        import json

        if not patch:
            return
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT config FROM morpheus_runs WHERE id = ?",
                (run_id,),
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        if row is None:
            return
        # ibm_db_dbi returns CLOB columns as Python str directly when
        # bound parameter autocommit is off — no async LOB .read()
        # dance like oracledb. row[0] is the JSON text (or None).
        raw_config = row[0]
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
            await _call(
                cursor.execute,
                "UPDATE morpheus_runs SET config = ? WHERE id = ?",
                (json.dumps(merged), run_id),
            )
        finally:
            await _call(cursor.close)

    # ── Queued execution (lease-based) ──────────────────────────────────
    #
    # Db2-native port of the SQLite lease queue (semantics) using the
    # 0079 lease table. Db2 selects the candidate with
    # ``FOR UPDATE SKIP LOCKED DATA`` (the trailing ``DATA`` keyword is
    # required on Db2 12.1; the Oracle ``SKIP LOCKED`` form without it
    # does not parse) and inserts the lease row inside the same write
    # transaction, so two workers claiming at once cannot both win.
    # Timestamps ride the database clock (``CURRENT TIMESTAMP``) on both
    # sides of every comparison; a naive UTC ``datetime`` is the bind
    # domain the ``TIMESTAMP(6)`` column already stores.

    supports_queue = True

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
                "FROM morpheus_runs WHERE id = ?",
                (run_id,),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return None
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

    async def list_outstanding_runs(self, tx: Transaction) -> list[OutstandingRun]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id, config, namespace FROM morpheus_runs WHERE status = 'running' AND phase IS NOT NULL",
            )
            out: list[OutstandingRun] = []
            for row in await _fetch_all_dicts(cursor):
                out.append(
                    OutstandingRun(
                        run_id=str(row["id"]),
                        namespace=row["namespace"],
                        durable_queue=parse_durable_queue_flag(row["config"]),
                    )
                )
            return out
        finally:
            await _call(cursor.close)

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
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        conn = _conn_from_tx(tx)
        token = uuid.uuid4().hex
        # Db2 labeled durations take an integer count: bind whole
        # microseconds and scale to seconds in SQL so a sub-second
        # lease keeps its fraction without a DOUBLE bind marker.
        lease_microseconds = int(round(float(lease_seconds) * 1_000_000))
        if lease_microseconds <= 0:
            raise ValueError("lease_seconds must be positive")
        # Claim pipeline, all inside one cursor's try/finally on the caller's
        # transaction (phases in order, each pinned by a fake-suite test):
        #   1. LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE (serialize)
        #   2. busy probe: a live lease means another worker won -> None
        #   3. bounded candidate loop: SELECT queued run with NOT EXISTS
        #      (skip stale-leased heads) -> park non-durable runs ->
        #      INSERT the lease row (the claim) -> conditional phase UPDATE
        #      -> orphan-lease DELETE on phase race -> return (run, config, token)
        # Serialize concurrent claimants. The busy probe below is a plain
        # read: without a lock, two workers could both observe an empty
        # lease table and each insert a lease for a different run, breaking
        # the one-execution-at-a-time invariant the SQLite template gets
        # from BEGIN IMMEDIATE. ``LOCK TABLE ... IN EXCLUSIVE MODE`` is a
        # documented, valid Db2 lock statement. A cursor's ``close()``
        # never releases a table lock: locks taken by a statement belong
        # to the connection's transaction and are held until that
        # transaction commits or rolls back. One cursor therefore serves
        # the lock, the probe and the entire claim loop below, and its
        # ``close()`` runs only when this method returns — the exclusive
        # lock provably covers the lease INSERT for the whole claim, and
        # a second claimant blocks at the LOCK TABLE, then sees the first
        # claimant's live lease and backs off. Claims are rare and the
        # locked section is short, so heartbeats and releases only briefly
        # wait out a claim.
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "LOCK TABLE morpheus_run_leases IN EXCLUSIVE MODE",
            )
            await _call(
                cursor.execute,
                "SELECT 1 FROM morpheus_run_leases WHERE expires_at > CURRENT TIMESTAMP FETCH FIRST 1 ROW ONLY",
            )
            if await _call(cursor.fetchone) is not None:
                return None
            # Every pass of the loop either claims a run, parks a non-queue
            # run, drops a lease whose phase flip was rejected, or skips a
            # candidate whose lease INSERT was uniquely violated. Each
            # outcome removes the candidate from the next select — by phase
            # promotion, by a rival's phase change, or by the NOT EXISTS
            # lease predicate — so no pass can re-select a run this pass
            # already rejected, and the pass counter bounds the total work
            # even if that invariant were ever broken: the loop can never
            # spin past ``_DB2_QUEUE_MAX_PASSES`` statements or return
            # without either a claim or None. Reusing one cursor across
            # passes is safe: a unique-violation INSERT leaves the
            # connection's transaction intact, and every pass issues its
            # own fresh statement set (candidate SELECT, then lease INSERT
            # + phase UPDATE) on it. The exclusive table lock still covers
            # the whole loop, so a failed phase flip (``rowcount != 1``)
            # can only mean a rival moved the run before this transaction
            # started; dropping the just-written lease and trying the next
            # candidate leaves no partial state.
            for _ in range(_DB2_QUEUE_MAX_PASSES):
                await _call(
                    cursor.execute,
                    "SELECT id, config FROM morpheus_runs "
                    "WHERE status = 'running' AND phase = ? "
                    # A run that still owns a lease row is not a candidate.
                    # The busy probe above ruled out live leases, so any row
                    # matched here is stale (an expired lease whose run was
                    # never released). Selecting such a run anyway would make
                    # its INSERT fail with a unique violation and ``continue``
                    # -- and SKIP LOCKED DATA does not skip locks held by this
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
                    # Db2 LUW 12.1 spells this with trailing DATA (unlike
                    # Oracle's SKIP LOCKED); ORA-compat mode does not add it.
                    "FETCH FIRST 1 ROW ONLY FOR UPDATE SKIP LOCKED DATA",
                    (QUEUED_PHASE,),
                )
                cand = await _call(cursor.fetchone)
                if cand is None:
                    return None
                desc = [col[0].lower() for col in cursor.description]
                cand_row = dict(zip(desc, cand))
                run_id = str(cand_row["id"])
                config = parsed_run_config(cand_row["config"])
                if not config.get(DURABLE_QUEUE_KEY):
                    # Only queued API jobs are claimable. A run parked in the
                    # queued phase without the marker would be selected again
                    # on the next pass, so it is promoted to ``claimed`` (which
                    # lifts it out of the queued set for operator inspection)
                    # rather than skipped. Parking is a one-way promotion, so a
                    # run of such rows is consumed a batch at a time and cannot
                    # spin the loop; the pass counter bounds the total work.
                    # This matches the SQLite template: the parked run is
                    # deliberately NOT returned (it has no lease row), and the
                    # loop moves on to the next queued candidate.
                    await _call(
                        cursor.execute,
                        "UPDATE morpheus_runs SET phase = ? WHERE id = ? AND phase = ?",
                        (CLAIMED_PHASE, run_id, QUEUED_PHASE),
                    )
                    continue
                # Ticket first: the lease row is the claim. The candidate
                # SELECT above already excludes runs that own a lease row, and
                # the exclusive lock on the lease table rules out a concurrent
                # insert for the life of this transaction, so a unique
                # violation here is defense in depth rather than an expected
                # path. If it ever fires, ``continue`` cannot spin the loop:
                # the leased run is excluded from every later pass by the same
                # NOT EXISTS predicate, so the scan moves to the next
                # candidate. Nothing has been written for this candidate yet
                # at this point, so ``continue`` leaves no partial state.
                try:
                    await _call(
                        cursor.execute,
                        "INSERT INTO morpheus_run_leases (run_id, owner, token, expires_at) "
                        "VALUES (?, ?, ?, CURRENT TIMESTAMP + CAST(? AS BIGINT) MICROSECONDS)",
                        (run_id, owner, token, lease_microseconds),
                    )
                except Exception as exc:
                    if _is_unique_violation(exc):
                        continue
                    raise
                await _call(
                    cursor.execute,
                    "UPDATE morpheus_runs SET phase = ? WHERE id = ? AND phase = ?",
                    (CLAIMED_PHASE, run_id, QUEUED_PHASE),
                )
                if cursor.rowcount != 1:
                    # Someone moved the run out of ``queued`` between the
                    # select and here; the lease just written describes no live
                    # claim, so drop it and try the next candidate.
                    await _call(
                        cursor.execute,
                        "DELETE FROM morpheus_run_leases WHERE run_id = ? AND owner = ? AND token = ?",
                        (run_id, owner, token),
                    )
                    continue
                return run_id, config, token
        finally:
            await _call(cursor.close)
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
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        lease_microseconds = int(round(float(lease_seconds) * 1_000_000))
        if lease_microseconds <= 0:
            raise ValueError("lease_seconds must be positive")
        # ``expires_at > CURRENT TIMESTAMP`` is part of the WHERE clause,
        # not a read that precedes the write: a lease that already expired
        # cannot be revived by the worker that slept through its renewal
        # window, so the fence closes at the deadline rather than whenever
        # the worker notices. Same contract as sqlite.py heartbeat_run.
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE morpheus_run_leases SET expires_at = CURRENT TIMESTAMP + CAST(? AS BIGINT) MICROSECONDS "
                "WHERE run_id = ? AND owner = ? AND token = ? AND expires_at > CURRENT TIMESTAMP",
                (lease_microseconds, run_id, owner, token),
            )
            return cursor.rowcount > 0
        finally:
            await _call(cursor.close)

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        # An expired lease is recovery evidence, not something its former
        # owner may delete: only a live lease is released. Same contract
        # as sqlite.py release_run.
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_run_leases "
                "WHERE run_id = ? AND owner = ? AND token = ? AND expires_at > CURRENT TIMESTAMP",
                (run_id, owner, token),
            )
            return cursor.rowcount > 0
        finally:
            await _call(cursor.close)

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        # ``FOR UPDATE`` takes the row lock and holds it until the
        # caller's transaction ends, so a concurrent release or claim
        # waits rather than slipping between this check and the writes
        # it guards. Blocking (not skipping) is intentional for a fence.
        # Owner/token are compared in Python after the fetch — this is the
        # SQLite template's shape (sqlite.py verify_execution_lease) and
        # keeps the row locked even for a wrong-token caller, so a fence
        # check cannot leak timing about lease state.
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT owner, token FROM morpheus_run_leases "
                "WHERE run_id = ? AND expires_at > CURRENT TIMESTAMP FOR UPDATE",
                (run_id,),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return False
            desc = [col[0].lower() for col in cursor.description]
            lease = dict(zip(desc, row))
            return str(lease["owner"]) == str(owner) and str(lease["token"]) == str(token)
        finally:
            await _call(cursor.close)

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT 1 FROM morpheus_run_leases "
                "WHERE run_id = ? AND expires_at > CURRENT TIMESTAMP FETCH FIRST 1 ROW ONLY",
                (run_id,),
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)


def _db2_webhook_cursor_naive_utc(value: Any) -> datetime:
    """Normalize a webhook listing cursor position to a naive UTC datetime.

    The Db2 ``webhook_subscriptions.created_at`` column is a plain
    ``TIMESTAMP`` and the Db2 session runs in UTC, so the column stores
    a naive UTC wall clock. The cursor position is normalized to that
    same domain: an aware value is converted to UTC and its offset
    dropped, and a naive value is taken as UTC already — never as a
    local wall clock.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (bytes, bytearray)):
        parsed = datetime.fromisoformat(value.decode("utf-8"))
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"db2: expected datetime, got {type(value).__name__}")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).replace(tzinfo=None)


class Db2WebhookRepository(_Db2OraCompatMixin, OracleWebhookRepository):
    """Webhook dispatch repository — Db2-native overrides for six methods.

    Mirrors :class:`OracleWebhookRepository` for the full 13-method contract
    (item 6 of 12). Six methods have explicit Db2-native overrides —
    ``create_subscription``, ``revoke_subscription``, ``dispatch_event``,
    ``claim_delivery``, ``claim_due_deliveries``, ``repair_delivery_chains``
    — and the other seven inherit verbatim from Oracle.

    The cursor layer in :class:`_Db2AsyncCursor.execute` handles the
    majority of Oracle→Db2 SQL-token differences transparently
    (``SYSTIMESTAMP``→``CURRENT TIMESTAMP``, ``:name``→``?``,
    ``TIMESTAMP WITH TIME ZONE``→``TIMESTAMP``). The places the cursor
    layer cannot help — and the per-method overrides that handle them —
    are documented below.

    Constructs NOT auto-translated, and how each method avoids them:

    * ``DBMS_LOB.INSTR(events, ?)`` (Oracle-only) vs
      ``LOCATE(?, CAST(events AS VARCHAR(32672)))`` (Db2-native). This is
      only in :meth:`dispatch_event` for the subscription-scan step.
      Oracle's ``dispatch_event`` uses ``DBMS_LOB.INSTR`` to find the
      quoted event-name token in the JSON ``events`` array; the cursor
      layer does NOT translate ``DBMS_LOB.INSTR`` to ``LOCATE`` so we
      write the Db2 form explicitly. Same semantic, same results, same
      JSON-array compactness tolerance.

    * ``FOR UPDATE SKIP LOCKED`` (Oracle) vs ``FOR UPDATE SKIP LOCKED
      DATA`` (Db2). The cursor layer does NOT translate this — Db2
      LUW requires the literal ``DATA`` keyword on the row-level
      concurrent-claim hint. The two recovery-claim methods
      (:meth:`claim_delivery` and :meth:`claim_due_deliveries`) compose
      a bulk row-list claim with ``ROWNUM <= ?`` + ``FOR UPDATE SKIP
      LOCKED DATA`` inside an inline-view subquery (the same idiom
      Oracle uses under the hood). The other methods in the contract
      use ``SELECT ... FOR UPDATE`` (no SKIP LOCKED) and inherit
      verbatim.

    * Oracle ``FROM DUAL`` (Db2 has no ``DUAL``). The only place this
      appears is the ``_oracle_now`` helper, which issues
      ``SELECT CAST(SYSTIMESTAMP AS TIMESTAMP WITH TIME ZONE) FROM dual``.
      On Db2 ORA-compat mode (``DB2_COMPATIBILITY_VECTOR=ORA``) the
      pseudo-table is aliased; on bare Db2 it would fail. The helper
      catches any exception and falls back to ``datetime.now(timezone.utc)``
      so lease accounting stays operational regardless of the
      deployment's compatibility settings. ``repair_delivery_chains`` and
      the success-path UPDATE inside :meth:`finalize_delivery` use
      ``SYSTIMESTAMP`` directly in SQL (cursor-layer translated to
      ``CURRENT TIMESTAMP``), so the DB clock drives the cross-process
      drift-sensitive paths.

    * Oracle ``RETURNING ... INTO`` (Db2 has no equivalent). Two
      overrides need the written row back and read it with a targeted
      SELECT in the same transaction instead: ``create_subscription``
      reads ``created_at`` back by the caller-supplied id, and
      ``repair_delivery_chains`` drops the Oracle target-table alias
      (Db2 LUW rejects a correlation name on a searched UPDATE target)
      while keeping the same predicate and SET. The other INSERTs that
      need the new row back follow up with a targeted SELECT in the same
      cursor. Db2 handles ``UPDATE .. WHERE id IN (..)`` natively.

    The net effect: every method on the ABC contract is implemented for
    Db2 — six via explicit Db2-native SQL, seven via cursor-layer
    translation of the Oracle SQL.
    """

    async def create_subscription(
        self,
        tx: Any,
        *,
        subscription_id: str,
        url: str,
        events: Any,
        secret: str,
        description: str | None,
        owner_id: str,
        namespace: str,
    ) -> Any:
        """Db2-native subscription INSERT with a read-back of ``created_at``.

        The Oracle parent's ``INSERT ... RETURNING id, created_at INTO
        :new_id, :new_created`` plus ``cursor.var(...)`` OUT binds have no
        Db2 equivalent — ``ibm_db_dbi`` offers neither a ``RETURNING``
        clause nor a ``var`` method. Db2 does accept ``SELECT FROM FINAL
        TABLE (INSERT ...)`` but the row it returns carries the *bound*
        values, so a defaulted column would still need a follow-up read;
        the id is caller-supplied and unique by primary key, so a plain
        INSERT followed by a targeted ``SELECT created_at ... WHERE id =
        ?`` in the same transaction is the direct read and reports the
        value the column actually stored. The stored naive ``TIMESTAMP``
        is read as the UTC instant that column stores (same normalizer
        family the Oracle parent uses, naive form for Db2's plain
        ``TIMESTAMP``).
        """
        import json as _json

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            events_json = _json.dumps(list(events), separators=(",", ":"))
            await _call(
                cursor.execute,
                """
                INSERT INTO webhook_subscriptions (
                    id, url, events, secret, description, owner_id, namespace
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?
                )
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
            await _call(
                cursor.execute,
                "SELECT created_at FROM webhook_subscriptions WHERE id = ?",
                (subscription_id,),
            )
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
        if row is None or row[0] is None:
            raise RuntimeError(f"db2: webhook subscription {subscription_id!r} has no stored created_at")
        created_raw = row[0]
        if isinstance(created_raw, datetime):
            created = created_raw if created_raw.tzinfo is not None else created_raw.replace(tzinfo=timezone.utc)
        elif isinstance(created_raw, str):
            text = created_raw.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            created = datetime.fromisoformat(text)
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
        else:
            raise RuntimeError(f"db2: webhook subscription {subscription_id!r} has no stored created_at")
        record_dict = {
            "id": subscription_id,
            "url": url,
            "description": description,
            "owner_id": owner_id,
            "namespace": namespace,
            "created": created,
            "revoked": 0,
            "revoked_at": None,
        }
        return _oracle_webhook_subscription(record_dict, events_value=events_json)

    async def revoke_subscription(
        self,
        tx: Any,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> bool:
        """Db2-native revoke: UPDATE then read the row back.

        The Oracle parent's ``UPDATE ... RETURNING id INTO :rid`` plus
        ``cursor.var(str)`` OUT bind has no Db2 equivalent. The UPDATE
        keeps the parent's ``revoked = 0`` fence (ABC: ``True`` only when
        this call flips active to revoked, so a second revoke reports
        ``False``), then a targeted SELECT reads the row back in the same
        transaction: a missing row (never existed, or out of scope) or a
        row that still reads active means this call changed nothing.
        """
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "revoke_subscription requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _conn_from_tx(tx)
        conditions = ["id = ?", "revoked = 0"]
        params: list[Any] = [subscription_id]
        if owner_id is not None:
            assert namespace is not None  # guarded above
            conditions.append("owner_id = ?")
            params.append(owner_id)
            conditions.append("namespace = ?")
            params.append(namespace)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE webhook_subscriptions "
                "SET revoked = 1, revoked_at = CURRENT TIMESTAMP "
                f"WHERE {' AND '.join(conditions)}",
                tuple(params),
            )
            # The flip signal is the UPDATE itself: the fence
            # (``revoked = 0`` plus the scope predicates) means a matched
            # row is a row this call just revoked. A second revoke — or
            # an out-of-scope id — matches nothing and reports False,
            # per the ABC contract.
            flipped = int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)
        return flipped

    async def repair_delivery_chains(self, tx: Any) -> int:
        """Db2-native chain-repair sweep as one searched UPDATE.

        Db2 LUW rejects a correlation name on the target table of a
        searched UPDATE (SQLSTATE 42802 / SQL0206N against an alias like
        ``UPDATE webhook_deliveries d SET ...``), so the Oracle parent's
        aliased UPDATE cannot run here. This override is the same
        predicate and the same terminalizing SET with no target alias —
        plain searched-UPDATE syntax valid on Db2 11.5 LUW. The
        never-steal-an-unexpired-lease guard sits in the WHERE clause,
        and an expired lease row keeps its run claimed until an operator
        releases it (mirrors the merged SQLite behavior).
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE webhook_deliveries
                SET status = 'abandoned', superseded = 1,
                    status_updated_at = CURRENT TIMESTAMP,
                    lease_token = NULL, lease_expires_at = NULL
                WHERE status IN ('pending', 'retrying')
                  AND superseded = 0
                  AND (lease_token IS NULL OR lease_expires_at < CURRENT TIMESTAMP)
                  AND (
                    EXISTS (
                      SELECT 1 FROM webhook_deliveries newer
                      WHERE newer.subscription_id = webhook_deliveries.subscription_id
                        AND newer.event_type = webhook_deliveries.event_type
                        AND newer.payload_hash = webhook_deliveries.payload_hash
                        AND newer.attempt_num > webhook_deliveries.attempt_num
                    )
                    OR EXISTS (
                      SELECT 1 FROM webhook_deliveries peer
                      WHERE peer.subscription_id = webhook_deliveries.subscription_id
                        AND peer.event_type = webhook_deliveries.event_type
                        AND peer.payload_hash = webhook_deliveries.payload_hash
                        AND peer.status = 'succeeded'
                    )
                  )
                """,
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    async def list_subscriptions_page(
        self,
        tx: Any,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
        after: Any = None,
    ) -> list[Any]:
        """Db2-native bounded keyset page of newest subscriptions.

        The Oracle implementation binds the cursor instant with
        ``cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)``. ``ibm_db_dbi``
        has no equivalent OUT-variable type, so this override binds the
        cursor as a plain positional value instead.

        The Db2 ``webhook_subscriptions.created_at`` column is a plain
        ``TIMESTAMP`` (see ``migrations_db2/0001_core_schema.sql``),
        not a TZ column, and the Db2 session runs in UTC, so the cursor
        instant is normalized to a *naive* UTC datetime — the domain
        the column stores. Binding an aware value would compare a
        wall-clock column against an offset-bearing value.

        The listing order is ``created_at DESC, id ASC``; "strictly
        after the cursor" therefore means an older ``created_at``, or
        the same ``created_at`` with a greater ``id``.
        """
        if (owner_id is None) != (namespace is None):
            raise ValueError(
                "list_subscriptions_page requires both owner_id and namespace to be set, "
                "or both to be None for a root/operator view"
            )
        conn = _conn_from_tx(tx)
        conditions: list[str] = []
        params: list[Any] = []
        if not include_revoked:
            conditions.append("revoked = 0")
        if owner_id is not None:
            assert namespace is not None  # guarded above
            conditions.append("owner_id = ?")
            params.append(owner_id)
            conditions.append("namespace = ?")
            params.append(namespace)
        if after is not None:
            conditions.append("(created_at < ? OR (created_at = ? AND id > ?))")
            cursor_ts = _db2_webhook_cursor_naive_utc(after.created)
            params.extend((cursor_ts, cursor_ts, after.id))
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params.append(int(limit))
        sql = (
            "SELECT id, url, events, description, owner_id, namespace, "
            "created_at, revoked, revoked_at "
            f"FROM webhook_subscriptions {where} "
            "ORDER BY created_at DESC, id ASC FETCH FIRST ? ROWS ONLY"
        )
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, sql, tuple(params))
            rows = await _call(cursor.fetchall) or []
            out: list[Any] = []
            for raw in rows:
                d = await _row_to_dict(cursor, raw)
                out.append(_oracle_webhook_subscription(d))
        finally:
            await _call(cursor.close)
        return out

    async def dispatch_event(
        self,
        tx: Any,
        event_type: str,
        payload: dict[str, Any],
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> list[WebhookDeliveryIntent]:
        """Db2-native dispatch event.

        Mirrors :class:`OracleWebhookRepository.dispatch_event` exactly:
        same ``body = {"event", "timestamp", "data"}`` envelope, same
        ``payload_hash = SHA-256(body)``, same ``scheduled_at =
        SYSTIMESTAMP`` (auto-translated to ``CURRENT TIMESTAMP``).
        The only Db2-specific divergence is the subscription-scan
        step: ``LOCATE(?, CAST(events AS VARCHAR(32672)))`` instead of
        ``DBMS_LOB.INSTR`` (no auto-translation of that token).
        """
        import json
        import uuid as _uuid

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            sub_where = ["revoked = 0"]
            sub_params: list[Any] = []
            if owner_id is not None:
                sub_where.append("owner_id = ?")
                sub_params.append(owner_id)
            if namespace is not None:
                sub_where.append("namespace = ?")
                sub_params.append(namespace)
            sub_where.append("LOCATE(?, CAST(events AS VARCHAR(32672))) > 0")
            sub_params.append(f'"{event_type}"')
            sql_sub = (
                "SELECT id, url, COALESCE(owner_id, 'default') AS owner_id, "
                "COALESCE(namespace, 'default') AS namespace "
                "FROM webhook_subscriptions WHERE " + " AND ".join(sub_where)
            )
            await _call(cursor.execute, sql_sub, tuple(sub_params))
            subs = await _fetch_all_dicts(cursor)
            if not subs:
                return []

            now_ts = datetime.now(timezone.utc)
            body = json.dumps(
                {"event": event_type, "timestamp": now_ts.isoformat(), "data": payload},
                separators=(",", ":"),
                sort_keys=True,
            )
            body_hash = hashlib.sha256(body.encode("utf-8")).hexdigest()
            intents: list[WebhookDeliveryIntent] = []
            for sub in subs:
                d_id = _uuid.uuid4().hex
                await _call(
                    cursor.execute,
                    """
                    INSERT INTO webhook_deliveries (
                        id, subscription_id, event_type, payload, payload_hash,
                        attempt_num, status, scheduled_at, writer_revision
                    ) VALUES (
                        ?, ?, ?, ?, ?,
                        1, 'pending', CURRENT TIMESTAMP, ?
                    )
                    """,
                    (
                        d_id,
                        sub["id"],
                        event_type,
                        body,
                        body_hash,
                        webhook_constants.NEW_CODE_WRITER_REVISION,
                    ),
                )
                intents.append(
                    WebhookDeliveryIntent(
                        delivery_id=d_id,
                        subscription_id=str(sub["id"]),
                        url=sub["url"],
                        namespace=sub["namespace"],
                        owner_id=sub["owner_id"],
                    )
                )
            return intents
        finally:
            await _call(cursor.close)

    # ── SKIP LOCKED overrides ─────────────────────────────────────────────────
    #
    # The cursor layer translates ``SYSTIMESTAMP``→``CURRENT TIMESTAMP``,
    # ``TIMESTAMP WITH TIME ZONE``→``TIMESTAMP``, and ``:name``→``?`` but
    # does NOT translate Oracle's ``FOR UPDATE SKIP LOCKED`` to Db2's
    # ``FOR UPDATE SKIP LOCKED DATA`` (the ``DATA`` keyword is required
    # on Db2 LUW; ORA-compat mode alone doesn't add it). The two
    # recovery methods below use ``SKIP LOCKED`` so they get explicit
    # Db2-native overrides; the other 10 inherited methods don't use
    # ``SKIP LOCKED`` and inherit verbatim.

    async def claim_delivery(
        self,
        tx: Any,
        *,
        delivery_id: str,
        lease_token: str,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> Any:
        """Db2-native single-row claim.

        Db2 requires ``SKIP LOCKED DATA`` (not Oracle's ``SKIP LOCKED``);
        the cursor-layer translator does not add the ``DATA`` keyword,
        so the override is necessary.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _conn_from_tx(tx)
        # Use the DB clock (via the shared, fallback-safe _oracle_now,
        # cursor-layer-translated to CURRENT TIMESTAMP for Db2), not the
        # app server's wall clock: computing lease_expires_at from
        # datetime.now() here would silently drift from the DB-side
        # CURRENT TIMESTAMP comparisons above whenever the app host and
        # DB host clocks disagree.
        claim_now = await self._oracle_now(conn)
        lease_expires_at = claim_now + timedelta(seconds=lease_seconds)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT d.id, d.subscription_id, d.event_type, d.payload,
                       d.payload_hash, d.attempt_num, d.status,
                       d.lease_token, d.lease_expires_at, d.writer_revision
                FROM webhook_deliveries d
                WHERE d.id = ?
                  AND d.scheduled_at <= CURRENT TIMESTAMP
                  AND d.attempt_num <= ?
                  AND d.status IN ('pending', 'retrying')
                  AND d.superseded = 0
                  AND (d.lease_token IS NULL OR d.lease_expires_at < CURRENT TIMESTAMP)
                  AND d.writer_revision = ?
                  AND (
                    d.status = 'pending'
                    OR NOT EXISTS (
                      SELECT 1 FROM webhook_deliveries newer
                      WHERE newer.subscription_id = d.subscription_id
                        AND newer.event_type = d.event_type
                        AND newer.payload_hash = d.payload_hash
                        AND newer.attempt_num > d.attempt_num
                    )
                  )
                FOR UPDATE SKIP LOCKED DATA
                """,
                (delivery_id, int(max_attempts), int(writer_revision)),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return None
            await _call(
                cursor.execute,
                """
                UPDATE webhook_deliveries
                SET lease_token = ?,
                    lease_expires_at = ?,
                    status = CASE WHEN status = 'pending' THEN 'retrying' ELSE status END,
                    status_updated_at = CASE
                        WHEN status = 'pending' THEN CURRENT TIMESTAMP
                        ELSE status_updated_at
                    END
                WHERE id = ?
                """,
                (lease_token, lease_expires_at, delivery_id),
            )
            from mnemos.persistence.oracle import (
                _oracle_webhook_claim,
                oracle_webhook_delivery_select_clause,
            )

            await _call(
                cursor.execute,
                f"{oracle_webhook_delivery_select_clause()} WHERE d.id = ?",
                (delivery_id,),
            )
            full_row = await _call(cursor.fetchone)
            # Build the row dict INSIDE the try block: cursor.description
            # is unavailable (or stale) once the cursor is closed below.
            d = dict(zip([c[0].lower() for c in cursor.description], full_row)) if full_row is not None else None
        finally:
            await _call(cursor.close)
        if d is None:
            return None
        return _oracle_webhook_claim(
            d,
            lease_token=lease_token,
            claim_now=claim_now,
        )

    async def claim_due_deliveries(
        self,
        tx: Any,
        *,
        lease_token: str,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> list[Any]:
        """Db2-native batch claim: ``FETCH FIRST`` bounded read with ``SKIP LOCKED DATA``.

        A ``FOR UPDATE`` cursor cannot be declared over this ordered,
        sub-selected query on Db2, so candidates are read without locks and
        the claim is made by a lease-guarded UPDATE; only rows now carrying
        this lease token are returned.
        """
        if limit <= 0:
            return []
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        conn = _conn_from_tx(tx)
        # DB clock, not app-server wall clock -- see claim_delivery for why.
        claim_now = await self._oracle_now(conn)
        lease_expires_at = claim_now + timedelta(seconds=lease_seconds)
        cursor = await _call(conn.cursor)
        claimed_ids: list[str] = []
        try:
            await _call(
                cursor.execute,
                """
                SELECT id FROM webhook_deliveries
                WHERE scheduled_at <= CURRENT TIMESTAMP
                  AND attempt_num <= ?
                  AND status IN ('pending', 'retrying')
                  AND superseded = 0
                  AND (lease_token IS NULL OR lease_expires_at < CURRENT TIMESTAMP)
                  AND writer_revision = ?
                  AND NOT EXISTS (
                    SELECT 1 FROM webhook_deliveries peer
                    WHERE peer.subscription_id = webhook_deliveries.subscription_id
                      AND peer.event_type = webhook_deliveries.event_type
                      AND peer.payload_hash = webhook_deliveries.payload_hash
                      AND peer.status = 'succeeded'
                  )
                  AND (
                    status = 'pending'
                    OR NOT EXISTS (
                      SELECT 1 FROM webhook_deliveries newer
                      WHERE newer.subscription_id = webhook_deliveries.subscription_id
                        AND newer.event_type = webhook_deliveries.event_type
                        AND newer.payload_hash = webhook_deliveries.payload_hash
                        AND newer.attempt_num > webhook_deliveries.attempt_num
                    )
                  )
                ORDER BY scheduled_at, id
                FETCH FIRST ? ROWS ONLY
                FOR READ ONLY WITH CS SKIP LOCKED DATA
                """,
                (int(max_attempts), int(writer_revision), int(limit)),
            )
            id_rows = await _call(cursor.fetchall) or []
            claimed_ids = [str(r[0]) for r in id_rows]
            if not claimed_ids:
                return []
            placeholders = ",".join("?" for _ in claimed_ids)
            await _call(
                cursor.execute,
                f"""
                UPDATE webhook_deliveries
                SET lease_token = ?,
                    lease_expires_at = ?,
                    status = CASE WHEN status = 'pending' THEN 'retrying' ELSE status END,
                    status_updated_at = CASE
                        WHEN status = 'pending' THEN CURRENT TIMESTAMP
                        ELSE status_updated_at
                    END
                WHERE id IN ({placeholders})
                  AND (lease_token IS NULL OR lease_expires_at < CURRENT TIMESTAMP)
                """,
                (lease_token, lease_expires_at, *claimed_ids),
            )
            from mnemos.persistence.oracle import (
                _oracle_webhook_claim,
                oracle_webhook_delivery_select_clause,
            )

            await _call(
                cursor.execute,
                f"""
                {oracle_webhook_delivery_select_clause()}
                WHERE d.id IN ({placeholders}) AND d.lease_token = ?
                ORDER BY d.scheduled_at, d.id
                """,
                (*claimed_ids, lease_token),
            )
            rows = await _call(cursor.fetchall) or []
            # Build row dicts INSIDE the try block: cursor.description is
            # unavailable (or stale) once the cursor is closed below.
            cols = [c[0].lower() for c in cursor.description]
            result = [
                _oracle_webhook_claim(dict(zip(cols, r)), lease_token=lease_token, claim_now=claim_now) for r in rows
            ]
        finally:
            await _call(cursor.close)
        return result


class Db2ConsultationAuditRepository(_Db2OraCompatMixin, OracleConsultationAuditRepository):
    """Consultation audit repository — Db2-native overrides for model_registry queries.

    All five methods use explicit native Db2 SQL (``?`` positional binds,
    ``CURRENT TIMESTAMP`` where timestamps appear, ``COALESCE``) so the
    Db2 optimizer sees canonical dialect without cursor-layer rewrite.
    """

    async def fetch_recommended_model(
        self,
        tx: Any,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        from mnemos.core.recommendation import choose_recommended_model

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # Native Db2: COALESCE + CURRENT TIMESTAMP (no :name, no SYSTIMESTAMP)
            await _call(
                cursor.execute,
                "SELECT provider, model_id, display_name, input_cost_per_mtok, "
                "output_cost_per_mtok, capabilities, graeae_weight, context_window "
                "FROM model_registry WHERE available = 1 AND deprecated = 0",
            )
            rows = await _fetch_all_dicts(cursor)
            return choose_recommended_model(rows, task_type, cost_budget, quality_floor)
        finally:
            await _call(cursor.close)

    async def fetch_model_recommendation(
        self,
        tx: Any,
        task_type: str,
        cost_budget: float = 10.0,
        quality_floor: float = 0.85,
    ) -> dict[str, Any] | None:
        model, _ = await self.fetch_recommended_model(tx, task_type, cost_budget, quality_floor)
        return model

    async def lookup_provider_for_model(self, tx: Any, model: str) -> str | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider FROM model_registry WHERE model_id = ? AND available = 1 AND deprecated = 0",
                (model,),
            )
            rows = await _fetch_all_dicts(cursor)
            if rows:
                return rows[0].get("provider")
            return None
        finally:
            await _call(cursor.close)

    async def fetch_available_models(self, tx: Any) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider, model_id, display_name FROM model_registry "
                "WHERE available = 1 AND deprecated = 0 "
                "ORDER BY model_id ASC",
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def fetch_model_provider(self, tx: Any, model_id: str) -> str | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT provider FROM model_registry WHERE model_id = ? AND available = 1 AND deprecated = 0 "
                "FETCH FIRST 1 ROW ONLY",
                (model_id,),
            )
            row = await _fetch_all_dicts(cursor)
            return row[0].get("provider") if row else None
        finally:
            await _call(cursor.close)


class Db2FederationRepository(_Db2OraCompatMixin, OracleFederationRepository):
    """Federation peer management repository — Db2-native overrides (PR #9a + #9b).

    Eleven methods emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` (no ``SYSTIMESTAMP``)
    - ``SYSIBM.SYSDUMMY1`` for MERGE source (no ``DUAL``)
    - ``COALESCE`` (no ``NVL``)
    - ``CAST(? AS TIMESTAMP)`` (no ``CAST(:x AS TIMESTAMP WITH TIME ZONE)``)
    Pattern reused from PR #3 (State) and PR #6 (Branch).

    PR #9a (6 methods): list_peers, get_peer, delete_peer, list_due_peers,
    fetch_memory_page, create_peer.
    PR #9b (5 methods): fetch_federated_memory_marker, insert_federated_memory,
    update_federated_memory_if_newer, apply_consolidation_tombstone,
    delete_federated_memory.
    """

    _eligibility_dialect = "db2"

    # ── peer CRUD ──────────────────────────────────────────────────────────

    async def list_peers(self, tx: Any) -> list[Row]:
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

    async def get_peer(self, tx: Any, peer_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT * FROM federation_peers WHERE id = ?",
                (peer_id,),
            )
            return self._peer_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def lock_peer_for_sync(self, tx: Any, peer_id: str) -> bool:
        """Fence a sync against a concurrent deletion of the same peer.

        ``FOR UPDATE ... USE AND KEEP UPDATE LOCKS`` holds the peer's row lock
        until the transaction ends even though the cursor is closed here, so a deletion either committed before this call (the
        peer is gone) or waits for this transaction and then purges what
        it wrote.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id FROM federation_peers WHERE id = ? FOR UPDATE WITH RS USE AND KEEP UPDATE LOCKS",
                (peer_id,),
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)

    async def purge_peer_state(
        self,
        tx: Any,
        *,
        peer_id: str,
        peer_name: str,
    ) -> dict[str, int]:
        """Remove every durable sync-state row scoped to one peer.

        See :meth:`mnemos.persistence.base.FederationRepository.purge_peer_state`
        for the retention policy: no peer-scoped row is retained.
        """
        conn = _conn_from_tx(tx)
        removed: dict[str, int] = {}
        statements = (
            ("sync_log", "DELETE FROM federation_sync_log WHERE peer_id = ?", (peer_id,)),
            ("peer_cursors", "DELETE FROM federation_peer_cursors WHERE peer_id = ?", (peer_id,)),
            ("receive_state", "DELETE FROM federation_receive_state WHERE peer_name = ?", (peer_name,)),
            (
                "consolidation_tombstones",
                "DELETE FROM federation_consolidation_tombstones WHERE peer_name = ?",
                (peer_name,),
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

    async def delete_peer(self, tx: Any, peer_id: str) -> bool:
        """Remove one peer and its durable sync state, holding the peer lock.

        The peer row is selected ``FOR UPDATE`` on a cursor that stays open
        for the whole method. Db2 holds the row lock until that cursor is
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
                "SELECT id, name FROM federation_peers WHERE id = ? FOR UPDATE",
                (peer_id,),
            )
            peer = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if peer is not None:
                await self.purge_peer_state(tx, peer_id=peer_id, peer_name=peer["name"])
                await _call(
                    cursor.execute,
                    "DELETE FROM federation_peers WHERE id = ?",
                    (peer_id,),
                )
                removed = int(getattr(cursor, "rowcount", 0) or 0) > 0
            return removed
        finally:
            await _call(cursor.close)

    async def list_due_peers(self, tx: Any, *, limit: int = 10) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT * FROM federation_peers
                 WHERE enabled = 1
                   AND (last_sync_at IS NULL
                        OR last_sync_at < CURRENT TIMESTAMP - sync_interval_secs SECONDS)
                 ORDER BY COALESCE(last_sync_at, TIMESTAMP('1970-01-01 00:00:00'))
                 FETCH FIRST ? ROWS ONLY
                """,
                (limit,),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    # ── sync helpers ───────────────────────────────────────────────────────

    async def fetch_memory_page(
        self,
        tx: Any,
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
                    "AND (updated > ? OR (updated = ? AND id > ?)) "
                    "ORDER BY updated ASC, id ASC "
                    "FETCH FIRST ? ROWS ONLY"
                )
                params = (updated_after, updated_after, id_after, limit)
            else:
                sql = (
                    f"SELECT {columns} FROM memories "
                    "WHERE deleted_at IS NULL "
                    "ORDER BY updated ASC, id ASC "
                    "FETCH FIRST ? ROWS ONLY"
                )
                params = (limit,)
            await _call(cursor.execute, sql, params)
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def create_peer(
        self,
        tx: Any,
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
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?
                )
                """,
                (
                    peer_id,
                    name,
                    base_url,
                    auth_token,
                    json.dumps(list(namespace_filter)) if namespace_filter is not None else None,
                    json.dumps(list(category_filter)) if category_filter is not None else None,
                    1 if enabled else 0,
                    sync_interval_secs,
                    compat_mode or "strict",
                    1 if power_managed else 0,
                ),
            )
        finally:
            await _call(cursor.close)
        return await self.get_peer(tx, peer_id)

    # ── consolidation + tombstone ────────────────────────────────────────

    async def list_namespace_digest_rows(
        self,
        tx: Any,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        where = "m.namespace = ?" if namespace else "1 = 1"
        params: list[Any] = [namespace] if namespace else []
        params.append(limit)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT m.id, m.content, m.updated
                  FROM memories m
                 WHERE {where}
                   AND {_eligibility.eligible_for_federation("m", dialect="db2")}
                 ORDER BY m.updated ASC, m.id ASC
                 FETCH FIRST ? ROWS ONLY
                """,
                tuple(params),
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

    async def fetch_federated_memory_marker(self, tx: Any, local_id: str) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT federation_remote_updated, deleted_at, id, federation_source
                  FROM memories
                 WHERE id = ? WITH RS USE AND KEEP UPDATE LOCKS
                """,
                (local_id,),
            )
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def restore_federated_memory_after_local_damage(
        self,
        tx: Any,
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
        finally:
            await _call(cursor.close)
        from mnemos.persistence.memory_references import remove_replica_archive

        await remove_replica_archive(tx, local_id)
        return True

    async def insert_federated_memory(
        self,
        tx: Any,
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
                        ?, ?, ?, ?, ?, ?,
                        ?, ?, 'federation', ?,
                        644, ?, ?,
                        ?, ?, ?,
                        CAST(? AS TIMESTAMP),
                        CURRENT TIMESTAMP,
                        COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP)
                    )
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
            except Exception as e:
                if _is_unique_violation(e):
                    return False
                raise
        finally:
            await _call(cursor.close)

    async def update_federated_memory_if_newer(
        self,
        tx: Any,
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
                    content = ?,
                    content_hash = ?,
                    category = ?,
                    subcategory = ?,
                    metadata = ?,
                    verbatim_content = ?,
                    quality_rating = ?,
                    namespace = ?,
                    federation_remote_updated = CAST(? AS TIMESTAMP),
                    updated = COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP)
                 WHERE id = ?
                   AND federation_source = ?
                   AND deleted_at IS NULL
                   AND (
                        federation_remote_updated IS NULL
                        OR federation_remote_updated < CAST(? AS TIMESTAMP)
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
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def apply_consolidation_tombstone(
        self,
        tx: Any,
        *,
        local_id: str,
        local_canonical_id: str,
        consolidated_at: Any,
        remote_id: str,
        canonical_remote_id: str,
        peer_name: str,
    ) -> bool:
        # The side table keeps the remote pointers, and the canonical pointer
        # lives on the row itself as it does on Postgres: memories.consolidated_into
        # has existed since migrations_db2/0045_consolidated_into.sql. Soft-deleting
        # the loser instead re-exported every consolidation as a withdrawal, so a
        # downstream peer deleted the row rather than consolidating it.
        conn = _conn_from_tx(tx)
        memory_repo = Db2MemoryRepository()
        before = await memory_repo._read_versioned_image(tx, local_id, lock=True)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                MERGE INTO federation_consolidation_tombstones t
                USING (
                    SELECT CAST(? AS VARCHAR(100)) AS peer_name, CAST(? AS VARCHAR(100)) AS remote_id
                      FROM SYSIBM.SYSDUMMY1
                     WHERE EXISTS (SELECT 1 FROM memories WHERE id = ? AND federation_source = ?)
                       AND EXISTS (SELECT 1 FROM memories WHERE id = ? AND federation_source = ?)
                ) s
                   ON (t.peer_name = s.peer_name AND t.remote_id = s.remote_id)
                WHEN MATCHED THEN UPDATE SET
                    local_id = ?,
                    local_canonical_id = ?,
                    canonical_remote_id = ?,
                    consolidated_at = COALESCE(
                        CAST(? AS TIMESTAMP),
                        CURRENT TIMESTAMP
                    )
                WHEN NOT MATCHED THEN INSERT (
                    peer_name, remote_id, local_id, local_canonical_id,
                    canonical_remote_id, consolidated_at
                ) VALUES (
                    ?, ?, ?, ?,
                    ?,
                    COALESCE(CAST(? AS TIMESTAMP), CURRENT TIMESTAMP)
                )
                """,
                (
                    peer_name,
                    remote_id,
                    local_id,
                    peer_name,
                    local_canonical_id,
                    peer_name,
                    local_id,
                    local_canonical_id,
                    canonical_remote_id,
                    consolidated_at,
                    peer_name,
                    remote_id,
                    local_id,
                    local_canonical_id,
                    canonical_remote_id,
                    consolidated_at,
                ),
            )
            await _call(
                cursor.execute,
                """
                UPDATE memories
                   SET consolidated_into = ?,
                       consolidated_at = COALESCE(
                           CAST(? AS TIMESTAMP),
                           CURRENT TIMESTAMP
                       ),
                       permission_mode = 400
                 WHERE id = ?
                   AND federation_source = ?
                   AND deleted_at IS NULL
                   AND (consolidated_into IS NULL OR consolidated_into <> ?)
                   AND EXISTS (
                       SELECT 1 FROM memories c
                        WHERE c.id = ? AND c.deleted_at IS NULL AND c.federation_source = ?
                   )
                """,
                (
                    local_canonical_id,
                    consolidated_at,
                    local_id,
                    peer_name,
                    local_canonical_id,
                    local_canonical_id,
                    peer_name,
                ),
            )
            updated = int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)
        if updated:
            await memory_repo._snapshot_consolidation_update(tx, local_id, before)
        return updated

    async def _delete_replica_row(self, tx: Any, peer_name: str, memory_id: str) -> int:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                DELETE FROM memories
                 WHERE id = ?
                   AND federation_source = ?
                """,
                (f"fed:{peer_name}:{memory_id}", peer_name),
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)

    # ── peer management (cont) ────────────────────────────────────────────

    async def update_peer(self, tx: Any, peer_id: str, updates: dict[str, Any]) -> Row | None:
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
            params_list: list[Any] = []
            for col, value in updates.items():
                if col in ("enabled", "power_managed"):
                    sets.append(f"{col} = ?")
                    params_list.append(1 if value else 0)
                elif col in ("namespace_filter", "category_filter"):
                    sets.append(f"{col} = ?")
                    params_list.append(json.dumps(list(value)) if value is not None else None)
                else:
                    sets.append(f"{col} = ?")
                    params_list.append(value)
            if not sets:
                return await self.get_peer(tx, peer_id)
            sets.append("updated = CURRENT TIMESTAMP")
            sql = f"UPDATE federation_peers SET {', '.join(sets)} WHERE id = ?"
            params_list.append(peer_id)
            await _call(cursor.execute, sql, tuple(params_list))
            if int(getattr(cursor, "rowcount", 0) or 0) == 0:
                return None
        finally:
            await _call(cursor.close)
        return await self.get_peer(tx, peer_id)

    async def upsert_peer(
        self,
        tx: Any,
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
                USING (
                    SELECT ? AS id FROM SYSIBM.SYSDUMMY1
                ) s
                   ON (p.id = s.id)
                WHEN MATCHED THEN UPDATE SET
                    base_url = ?,
                    name = COALESCE(CAST(? AS VARCHAR(200)), p.name),
                    enabled = ?,
                    updated = CURRENT TIMESTAMP
                WHEN NOT MATCHED THEN INSERT (
                    id, name, base_url, auth_token, enabled
                ) VALUES (
                    ?, COALESCE(CAST(? AS VARCHAR(200)), CAST(? AS VARCHAR(200))), ?, '', ?
                )
                """,
                (
                    peer_id,
                    base_url,
                    name,
                    1 if enabled else 0,
                    peer_id,
                    name,
                    peer_id,
                    base_url,
                    1 if enabled else 0,
                ),
            )
        finally:
            await _call(cursor.close)

    async def get_sync_peer(self, tx: Any, peer_id: str) -> Row | None:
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
                 WHERE id = ?
                """,
                (peer_id,),
            )
            return self._peer_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    # ── sync log CRUD ────────────────────────────────────────────────────

    async def fetch_sync_log(self, tx: Any, peer_id: str, limit: int) -> list[Row]:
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
                 WHERE peer_id = ?
                 ORDER BY started_at DESC
                 FETCH FIRST ? ROWS ONLY
                """,
                (peer_id, limit),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def create_sync_log(self, tx: Any, peer_id: str, cursor_before: Any) -> Any:
        import uuid as _uuid

        log_id = str(_uuid.uuid4())
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO federation_sync_log (id, peer_id, cursor_before)
                VALUES (?, ?, ?)
                """,
                (log_id, peer_id, cursor_before),
            )
        finally:
            await _call(cursor.close)
        return log_id

    async def finish_sync_log(
        self,
        tx: Any,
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
                    finished_at = CURRENT TIMESTAMP,
                    memories_pulled = ?,
                    memories_new = ?,
                    memories_updated = ?,
                    error = ?,
                    cursor_after = ?,
                    events_received = ?,
                    rows_without_embedding = ?,
                    skipped_deleted = ?
                 WHERE id = ?
                """,
                (
                    memories_pulled,
                    memories_new,
                    memories_updated,
                    error,
                    cursor_after,
                    events_received,
                    rows_without_embedding,
                    skipped_deleted,
                    log_id,
                ),
            )
        finally:
            await _call(cursor.close)

    async def record_sync_error(self, tx: Any, peer_id: str, error: str) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers SET
                    last_sync_at = CURRENT TIMESTAMP,
                    last_error = ?,
                    last_error_at = CURRENT TIMESTAMP
                 WHERE id = ?
                """,
                (error, peer_id),
            )
        finally:
            await _call(cursor.close)

    async def record_sync_success(
        self,
        tx: Any,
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
                    last_sync_at = CURRENT TIMESTAMP,
                    last_sync_cursor = ?,
                    last_error = NULL,
                    last_error_at = NULL,
                    last_unreachable_at = NULL,
                    last_unreachable_reason = NULL,
                    total_pulled = total_pulled + ?
                 WHERE id = ?
                """,
                (cursor, total_pulled, peer_id),
            )
        finally:
            await _call(cur.close)

    async def list_federated_missing_embeddings(
        self,
        tx: Any,
        *,
        after_id: str | None = None,
        limit: int = 100,
        peer_name: str | None = None,
    ) -> list[Row]:
        """F-3: the local-embed queue -- pulled rows with no vector.

        Db2 stores the vector in the inline ``memories.embedding`` column
        (VECTOR), so a NULL there is the missing-vector signal.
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
            clauses.append("id > ?")
            params.append(after_id)
        if peer_name is not None:
            clauses.append("federation_source = ?")
            params.append(peer_name)
        params.append(max(1, min(int(limit), 1000)))
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id, content, metadata, content_hash FROM memories "
                f"WHERE {' AND '.join(clauses)} "
                "ORDER BY id FETCH FIRST ? ROWS ONLY",
                tuple(params),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def count_federated_missing_embeddings(
        self,
        tx: Any,
        *,
        peer_name: str | None = None,
    ) -> int:
        """F-3: depth of the local-embed queue, optionally for one peer."""
        from mnemos.persistence.federation_journal import count_federated_missing_embeddings

        return await count_federated_missing_embeddings(
            tx,
            peer_name=peer_name,
            join_table=False,
        )

    async def count_federated_rows_without_embedding_per_peer(self, tx: Any) -> dict[str, int]:
        """Count federated rows with no embedding, grouped by peer name.

        Db2 stores the vector in the ``memories.embedding`` column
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

    async def update_peer_schema_check(
        self,
        tx: Any,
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
                    peer_mnemos_version = ?,
                    last_schema_check_at = CURRENT TIMESTAMP,
                    peer_embed_model = ?,
                    peer_embed_dim = ?
                 WHERE id = ?
                """,
                (peer_version, embed_model, embed_dim, peer_id),
            )
        finally:
            await _call(cursor.close)

    async def record_sync_lag(
        self,
        tx: Any,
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
                    last_cursor_ts = ?,
                    lag_seconds = ?,
                    rows_last_sync = ?,
                    embedding_status = ?
                 WHERE id = ?
                """,
                (
                    last_cursor_ts,
                    lag_seconds,
                    rows_pulled if rows_pulled is not None else rows_last_sync,
                    embedding_status,
                    peer_id,
                ),
            )
        finally:
            await _call(cursor.close)

    async def record_consecutive_failures(self, tx: Any, peer_id: str, value: int) -> None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE federation_peers SET consecutive_failures = ? WHERE id = ?",
                (int(value), peer_id),
            )
        finally:
            await _call(cursor.close)

    async def record_unreachable_peer(self, tx: Any, peer_id: str, *, reason: str) -> None:
        """Record a pass that never reached the peer. See the ABC docstring."""
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            # last_unreachable_reason is VARCHAR(2000); enforce the same
            # character limit before binding so a long exception cannot cause
            # a SQL length error.
            await _call(
                cursor.execute,
                """
                UPDATE federation_peers
                   SET last_unreachable_at = CURRENT TIMESTAMP,
                       last_unreachable_reason = ?
                 WHERE id = ?
                """,
                (reason[:2000], peer_id),
            )
        finally:
            await _call(cursor.close)

    async def list_peer_reachability(self, tx: Any) -> list[Row]:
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
        tx: Any,
        *,
        peer_name: str,
        namespace: str | None = None,
    ) -> list[Row]:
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
        params: list[Any] = [f"fed:{peer_name}:%", peer_name]
        if namespace:
            sql.append("AND namespace = ?")
            params.append(namespace)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, "".join(sql), tuple(params))
            rows = await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)
        out: list[Row] = []
        for record in rows:
            content = record.get("content") or ""
            if hasattr(content, "read"):
                content = content.read()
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

    # ── feed queries ─────────────────────────────────────────────────────

    async def feed_query(self, tx, **kwargs):
        from mnemos.persistence.federation_journal import feed_query

        return await feed_query(self, tx, **kwargs)

    async def _legacy_feed_query(
        self,
        tx: Any,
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

            # World-read gate is opt-out on trusted feed servers; original
            # clause ORDER preserved so default-mode SQL is byte-identical.
            # Trusted fleet peers set MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=1
            # to replicate the full corpus (vault + loop-guard below always hold).
            world_read = [] if federation_feed_include_private() else ["MOD(m.permission_mode, 10) >= 4"]
            where = [
                "m.federation_source IS NULL",
                *world_read,
                "m.deleted_at IS NULL",
                "m.archived_at IS NULL",
                "m.consolidated_into IS NULL",
                # Secret vault: never federate credential-class memories,
                # even when a caller supplies an explicit namespace filter.
                "(m.namespace IS NULL OR m.namespace <> ?)",
            ]
            # F07: explicit withdrawal branch — mirror of the live query,
            # minus the consolidation tombstone. The vault credential
            # boundary is honored as an OUTER exclusion (NOT a withdrawal
            # trigger — vault rows stay excluded entirely so a never-
            # federated vault row can't leak as a withdrawal signal).
            # The trigger conditions are dead/archived (always) plus the
            # offsite-posture world-read flip.
            trigger = "m.deleted_at IS NOT NULL OR m.archived_at IS NOT NULL"
            if not federation_feed_include_private():
                trigger = f"{trigger} OR MOD(m.permission_mode, 10) < 4"
            withdrawal_where = [
                "m.federation_source IS NULL",
                "m.consolidated_into IS NULL",
                "(m.namespace IS NULL OR m.namespace <> ?)",
                f"({trigger})",
            ]
            params_list: list[Any] = [VAULT_NAMESPACE]
            withdrawal_params: list[Any] = [VAULT_NAMESPACE]
            if since_updated is not None and since_id is not None:
                where.append("(m.updated > ? OR (m.updated = ? AND m.id > ?))")
                params_list.extend([since_updated, since_updated, since_id])
                withdrawal_where.append("(m.updated > ? OR (m.updated = ? AND m.id > ?))")
                withdrawal_params.extend([since_updated, since_updated, since_id])
            if namespaces:
                ns_ph = ",".join("?" for _ in namespaces)
                where.append(f"m.namespace IN ({ns_ph})")
                params_list.extend(namespaces)
                ns_ph_w = ",".join("?" for _ in namespaces)
                withdrawal_where.append(f"m.namespace IN ({ns_ph_w})")
                withdrawal_params.extend(namespaces)
            if categories:
                cat_ph = ",".join("?" for _ in categories)
                where.append(f"m.category IN ({cat_ph})")
                params_list.extend(categories)
                cat_ph_w = ",".join("?" for _ in categories)
                withdrawal_where.append(f"m.category IN ({cat_ph_w})")
                withdrawal_params.extend(categories)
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
                _model_escaped = _model.replace("'", "''")
                embed_cols = f", m.embedding AS embedding, '{_model_escaped}' AS embedding_model"
            params_list.append(limit)
            withdrawal_params.append(limit)
            sql = (
                "SELECT * FROM ("
                # Live branch — emits a NULL `type` so the receiver branches
                # on `row["type"]` (sqlite / postgres / mysql / mariadb parity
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
                "FETCH FIRST ? ROWS ONLY"
            )
            await _call(cursor.execute, sql, tuple([*params_list, *withdrawal_params]))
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
        tx: Any,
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
                "m.id = ?",
                "m.federation_source IS NULL",
                *world_read,
                "m.deleted_at IS NULL",
                "m.archived_at IS NULL",
                "m.consolidated_into IS NULL",
                # Secret vault: never serve a vaulted memory over federation.
                "(m.namespace IS NULL OR m.namespace <> ?)",
            ]
            params_list: list[Any] = [memory_id, VAULT_NAMESPACE]
            if namespaces:
                ns_ph = ",".join("?" for _ in namespaces)
                where.append(f"m.namespace IN ({ns_ph})")
                params_list.extend(namespaces)
            if categories:
                cat_ph = ",".join("?" for _ in categories)
                where.append(f"m.category IN ({cat_ph})")
                params_list.extend(categories)
            sql = (
                "SELECT m.id, m.content, m.category, m.subcategory, m.metadata, "
                "m.quality_rating, m.verbatim_content, m.owner_id, m.namespace, "
                "m.permission_mode, m.source_model, m.source_provider, "
                "m.source_session, m.source_agent, m.created, m.updated, "
                "m.archived_at "
                "FROM memories m WHERE " + " AND ".join(where)
            )
            await _call(cursor.execute, sql, tuple(params_list))
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)


class Db2NatsDispatchLogRepository(OracleNatsDispatchLogRepository):
    """NATS dispatch dedupe with Db2-native SQL (``?`` binds, no ``:name``).

    The inherited Oracle statement uses named binds, which the native Db2
    cursor rejects. A duplicate ``(event_id, subject)`` raises SQL0803N, which
    ``_is_unique_violation`` maps to "already dispatched".
    """

    async def record_if_new(self, tx: Any, event_id: str, subject: str) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(
                    cursor.execute,
                    "INSERT INTO nats_dispatch_log (event_id, subject) VALUES (?, ?)",
                    (event_id, subject),
                )
            except Exception as exc:
                if _is_unique_violation(exc):
                    return False
                raise
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)


class Db2StateRepository(_Db2OraCompatMixin, OracleStateRepository):
    """Key/value state repository — Db2-native overrides (first MERGE INTO on branch).

    All five methods emit explicit native Db2 SQL:
    - ``?`` positional binds (no ``:name``)
    - ``CURRENT TIMESTAMP`` (no ``SYSTIMESTAMP``)
    - ``SYSIBM.SYSDUMMY1`` for MERGE source (no ``DUAL``)
    - ``TO_CHAR`` kept for timestamp formatting (native in Db2 12.1.x)
    Pattern reused by PR #6 (Branch) and PR #9 (Federation).
    """

    async def get(
        self,
        tx: Any,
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
                 WHERE owner_id = ?
                   AND namespace = ?
                   AND key = ?
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace, key),
            )
            rows = await _fetch_all_dicts(cursor)
            return rows[0] if rows else None
        finally:
            await _call(cursor.close)

    async def set(
        self,
        tx: Any,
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
                USING (SELECT ? AS owner_id, ? AS namespace,
                              ? AS key, ? AS value FROM SYSIBM.SYSDUMMY1) src
                   ON (s.owner_id = src.owner_id
                       AND s.namespace = src.namespace
                       AND s.key = src.key)
                WHEN MATCHED THEN UPDATE SET
                    value = src.value,
                    updated = CURRENT TIMESTAMP,
                    version = s.version + 1,
                    deleted_at = NULL
                WHEN NOT MATCHED THEN INSERT (
                    owner_id, namespace, key, value, updated, version
                ) VALUES (
                    src.owner_id, src.namespace, src.key, src.value, CURRENT TIMESTAMP, 1
                )
                """,
                (owner_id, namespace, key, value),
            )
        finally:
            await _call(cursor.close)
        return await self.get(tx, key, owner_id=owner_id, namespace=namespace)

    async def delete(
        self,
        tx: Any,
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
                   SET deleted_at = CURRENT TIMESTAMP
                 WHERE owner_id = ?
                   AND namespace = ?
                   AND key = ?
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace, key),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def list_namespace(
        self,
        tx: Any,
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
                     WHERE owner_id = ?
                       AND namespace = ?
                       AND deleted_at IS NULL
                     ORDER BY key
                     OFFSET ? ROWS
                    """,
                    (owner_id, namespace, offset),
                )
            else:
                await _call(
                    cursor.execute,
                    """
                    SELECT key, value, TO_CHAR(updated) AS updated, version, owner_id, namespace
                      FROM state
                     WHERE owner_id = ?
                       AND namespace = ?
                       AND deleted_at IS NULL
                     ORDER BY key
                     OFFSET ? ROWS FETCH NEXT ? ROWS ONLY
                    """,
                    (owner_id, namespace, offset, limit),
                )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def delete_namespace(
        self,
        tx: Any,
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
                   SET deleted_at = CURRENT TIMESTAMP
                 WHERE owner_id = ?
                   AND namespace = ?
                   AND deleted_at IS NULL
                """,
                (owner_id, namespace),
            )
            return int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)


class Db2OAuthRepository(OracleOAuthRepository):
    """Db2-native OAuth token/state persistence."""

    _mcp_lock_suffix = " WITH RS USE AND KEEP UPDATE LOCKS"

    @staticmethod
    def _mcp_bind(sql: str, params: tuple) -> tuple[str, tuple]:
        # Native Db2 uses question-mark binds; never rely on Oracle translation.
        return sql, params

    async def register_oauth_token(
        self,
        tx: Any,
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
                VALUES (?, ?, ?, ?, ?, ?, CURRENT TIMESTAMP, NULL)
                """,
                (
                    _raw_token(token),
                    user_id,
                    provider,
                    _json_text(scopes, []),
                    _ts_for_oracle(expires_at),
                    refresh_token,
                ),
            )
        finally:
            await _call(cursor.close)
        row = await self.lookup_oauth_token(tx, token=token, touch=False)
        assert row is not None
        return row

    async def lookup_oauth_token(self, tx: Any, *, token: str | bytes, touch: bool = True) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        raw = _raw_token(token)
        try:
            if touch:
                await _call(
                    cursor.execute, "UPDATE oauth_tokens SET last_used_at = CURRENT TIMESTAMP WHERE token = ?", (raw,)
                )
            await _call(
                cursor.execute,
                """
                SELECT token, user_id, provider, scopes, expires_at, refresh_token, created_at, last_used_at
                FROM oauth_tokens
                WHERE token = ?
                """,
                (raw,),
            )
            return self._normalize_oauth_token_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def revoke_oauth_token(self, tx: Any, *, token: str | bytes) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, "DELETE FROM oauth_tokens WHERE token = ?", (_raw_token(token),))
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def start_oauth_flow(
        self,
        tx: Any,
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
                VALUES (?, ?, ?, ?, CURRENT TIMESTAMP, ?)
                """,
                (_raw_token(state), provider, csrf_token, return_url, _ts_for_oracle(expires_at)),
            )
        finally:
            await _call(cursor.close)
        row = await self._fetch_oauth_state(tx, state=state)
        assert row is not None
        return row

    async def redeem_oauth_state(self, tx: Any, *, state: str | bytes) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        raw = _raw_token(state)
        try:
            await _call(
                cursor.execute,
                """
                SELECT state, provider, csrf_token, return_url, created_at, expires_at
                FROM oauth_state
                WHERE state = ? AND expires_at > CURRENT TIMESTAMP
                """,
                (raw,),
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            await _call(cursor.execute, "DELETE FROM oauth_state WHERE state = ?", (raw,))
            return self._normalize_oauth_state_row(row)
        finally:
            await _call(cursor.close)

    async def _fetch_oauth_state(self, tx: Any, *, state: str | bytes) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT state, provider, csrf_token, return_url, created_at, expires_at FROM oauth_state WHERE state = ?",
                (_raw_token(state),),
            )
            return self._normalize_oauth_state_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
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

    # ── Auth lookup overrides (Db2 cursor uses positional binds) ────────────
    #
    # The Oracle base class uses named binds (``:name``). Db2 cursors go
    # through ``ibm_db_dbi`` and bind positionally, so we re-implement the
    # auth-lookup methods here. Schema parity with Oracle's
    # ``migrations_db2/0003_api_keys.sql`` and ``0006_oauth_sessions.sql``
    # is what allows the same SQL shape with positional binds.

    async def lookup_api_key(self, tx: Any, key_hash: str) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT ak.id, ak.owner_id AS user_id, "
                "       CASE WHEN ak.revoked_at IS NULL THEN 0 ELSE 1 END AS revoked, "
                "       u.role, u.namespace "
                "FROM api_keys ak JOIN users u ON u.id = ak.owner_id "
                "WHERE ak.key_hash = ?",
                (key_hash,),
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if not row:
                return None
            await _call(
                cursor.execute,
                "SELECT group_id FROM user_groups WHERE user_id = ?",
                (row["user_id"],),
            )
            group_rows = await _fetch_all_dicts(cursor)
            row["group_ids"] = [gr["group_id"] for gr in group_rows]
            return row
        finally:
            await _call(cursor.close)

    async def touch_api_key(self, tx: Any, key_id: Any) -> None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE api_keys SET last_used_at = CURRENT TIMESTAMP WHERE id = ?",
                (key_id,),
            )
        finally:
            await _call(cursor.close)

    # Same column mapping as the Oracle base class (owner_id / name /
    # revoked_at), re-implemented with positional binds because
    # ibm_db_dbi does not accept named parameters.

    async def user_exists(self, tx: Any, user_id: str) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, "SELECT 1 AS present FROM users WHERE id = ?", (user_id,))
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)

    async def count_active_api_keys(self, tx: Any, user_id: str) -> int:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT COUNT(*) AS active FROM api_keys WHERE owner_id = ? AND revoked_at IS NULL",
                (user_id,),
            )
            row = await _call(cursor.fetchone)
            return int(row[0]) if row else 0
        finally:
            await _call(cursor.close)

    async def create_api_key(
        self,
        tx: Any,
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
                "VALUES (?, ?, 'mnemos', ?, ?, ?)",
                (key_id, label or "api-key", key_hash, key_prefix, user_id),
            )
            await _call(cursor.execute, self._API_KEY_SELECT + " WHERE id = ?", (key_id,))
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            return self._api_key_row(row)
        finally:
            await _call(cursor.close)

    async def list_api_keys(self, tx: Any, user_id: str) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                self._API_KEY_SELECT + " WHERE owner_id = ? ORDER BY created",
                (user_id,),
            )
            rows = await _fetch_all_dicts(cursor)
            return [self._api_key_row(row) for row in rows]
        finally:
            await _call(cursor.close)

    async def revoke_api_key(self, tx: Any, key_id: Any) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE api_keys SET revoked_at = CURRENT TIMESTAMP WHERE id = ? AND revoked_at IS NULL",
                (str(key_id),),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def resolve_active_session(self, tx: Any, session_id: str, *, now: Any) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT user_id, identity_id, revoked, expires_at FROM oauth_sessions WHERE session_id = ?",
                (session_id,),
            )
            row = await _row_to_dict(cursor, await _call(cursor.fetchone))
            if not row:
                return None
            if row["revoked"]:
                return None
            expires_at = row["expires_at"]
            if expires_at is not None and now is not None and expires_at <= now:
                return None
            await _call(
                cursor.execute,
                "UPDATE oauth_sessions SET last_used_at = CURRENT TIMESTAMP WHERE session_id = ?",
                (session_id,),
            )
            return row
        finally:
            await _call(cursor.close)


class Db2SessionsRepository(OracleSessionsRepository):
    """Db2-native protocol sessions persistence."""

    pass


class Db2ConsultationsRepository(OracleConsultationsRepository):
    """Db2-native user-facing consultations persistence."""

    async def create_consultation(
        self,
        tx: Any,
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
                INSERT INTO consultations (id, user_id, prompt, task_type, mode, status, created_at, completed_at)
                VALUES (?, ?, ?, ?, ?, ?, CURRENT TIMESTAMP, NULL)
                """,
                (_uuid_to_raw(cid), user_id, prompt, task_type, mode, status),
            )
        finally:
            await _call(cursor.close)
        row = await self.fetch_consultation(tx, consultation_id=cid)
        assert row is not None
        return row

    async def append_consultation_response(
        self,
        tx: Any,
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
            await _call(
                cursor.execute,
                """
                SELECT id, consultation_id, provider, model_id, response, final_score,
                       tokens_in, tokens_out, latency_ms, created_at
                FROM FINAL TABLE (
                    INSERT INTO consultation_responses
                      (consultation_id, provider, model_id, response, final_score,
                       tokens_in, tokens_out, latency_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, CURRENT TIMESTAMP)
                )
                """,
                (
                    _uuid_to_raw(consultation_id),
                    provider,
                    model_id,
                    response,
                    final_score,
                    tokens_in,
                    tokens_out,
                    latency_ms,
                ),
            )
            return self._normalize_consultation_response_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))  # type: ignore[return-value]
        finally:
            await _call(cursor.close)

    async def fetch_consultation(self, tx: Any, *, consultation_id: str | bytes | uuid.UUID) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, user_id, prompt, task_type, mode, status, created_at, completed_at
                FROM consultations
                WHERE id = ?
                """,
                (_uuid_to_raw(consultation_id),),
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
        tx: Any,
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
        sql += " ORDER BY created_at DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
        params.extend([int(offset), int(limit)])
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(cursor.execute, sql, tuple(params))
            return [self._normalize_consultation_row(row) for row in await _fetch_all_dicts(cursor)]  # type: ignore[list-item]
        finally:
            await _call(cursor.close)

    async def _fetch_consultation_responses(self, tx: Any, *, consultation_id: str | bytes | uuid.UUID) -> list[Row]:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, consultation_id, provider, model_id, response, final_score,
                       tokens_in, tokens_out, latency_ms, created_at
                FROM consultation_responses
                WHERE consultation_id = ?
                ORDER BY id
                """,
                (_uuid_to_raw(consultation_id),),
            )
            return [self._normalize_consultation_response_row(row) for row in await _fetch_all_dicts(cursor)]  # type: ignore[list-item]
        finally:
            await _call(cursor.close)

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


def _db2_audit_ts_text(value: Any) -> str:
    """Render an audit timestamp as the Db2 ``CAST(? AS TIMESTAMP)`` string.

    The audit layer signs the entry with the ISO 8601 UTC string
    (``datetime.now(timezone.utc).isoformat()``); the stored column must
    round trip to that exact string so the signature verifies on read.
    Db2's ``CAST(? AS TIMESTAMP)`` accepts the ISO-style string
    ``YYYY-MM-DD HH:MM:SS.ffffff`` (space separator, no zone) — the ISO
    ``T``/``Z``/offset forms are rejected with SQL0180N. Aware values are
    converted to UTC first and the offset is dropped because the column
    has no zone component; a naive value is already UTC wall-clock by the
    audit layer's contract.
    """
    if value is None:
        raise ValueError("signed_at is required for an audit entry")
    if isinstance(value, datetime):
        stamp = value
    else:
        text = str(value).strip()
        try:
            stamp = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"signed_at {value!r} is not an ISO 8601 timestamp") from exc
    if stamp.tzinfo is not None:
        stamp = stamp.astimezone(timezone.utc).replace(tzinfo=None)
    return stamp.strftime("%Y-%m-%d %H:%M:%S.%f")


class Db2AuditChainRepository(OracleAuditChainRepository):
    """Db2 impl of v6.2 M-2.2.1 audit chain.

    Emits Db2-native SQL (``?`` positional binds, ``FETCH FIRST n ROWS
    ONLY``, ``CURRENT TIMESTAMP``, ``SYSIBM.SYSDUMMY1``) so the same
    code works on both :class:`Db2Backend` (compat cursor) and
    :class:`Db2BackendNative` (native cursor).  The compat cursor only
    rewrites ``:name`` → ``?`` and a few Oracle tokens; ``?`` binds
    pass through unchanged.  The native cursor rejects ``:name`` and
    Oracle-only tokens outright.

    Methods overridden here replace Oracle-specific constructs:
    - ``ROWNUM`` → ``FETCH FIRST n ROWS ONLY``
    - ``TO_TIMESTAMP_TZ`` → ``CAST(? AS TIMESTAMP)`` with a
      ``YYYY-MM-DD HH:MM:SS.ffffff`` UTC string (Db2 rejects the ISO 8601
      ``T``/offset form with SQL0180N; the same cast the other Db2
      timestamp write paths use)
    - ``NUMTODSINTERVAL`` → ``BIGINT ?`` (Db2 interval arithmetic)
    - ``SYSTIMESTAMP`` → ``CURRENT TIMESTAMP``
    - ``FOR UPDATE SKIP LOCKED`` → ``FOR UPDATE SKIP LOCKED DATA``
    """

    async def get_latest_audit_entry(
        self,
        tx: Transaction,
        memory_id: bytes,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                       op, payload_hash, writer_id, writer_pubkey,
                       signature, signed_at, global_root, global_seq, actor
                FROM memory_audit_chain
                WHERE memory_id = ?
                ORDER BY signed_at DESC, entry_id DESC
                FETCH FIRST 1 ROWS ONLY
                """,
                (memory_id,),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return None
            cols = [d[0].lower() for d in cursor.description]
            return dict(zip(cols, row))
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO memory_audit_chain (
                    entry_id, memory_id, prev_entry_id, prev_entry_hash,
                    op, payload_hash, writer_id, writer_pubkey,
                    signature, signed_at, actor
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP), ?)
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
                    _db2_audit_ts_text(signed_at),
                    actor,
                ),
            )
        finally:
            await _call(cursor.close)

    async def claim_unsealed_window(
        self,
        tx: Transaction,
        *,
        max_window_seconds: int,
        limit: int,
    ) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT entry_id, signature, signed_at
                FROM memory_audit_chain
                WHERE global_root IS NULL
                  AND signed_at <= CURRENT TIMESTAMP - BIGINT ? SECONDS
                ORDER BY signed_at ASC, entry_id ASC
                FETCH FIRST ? ROWS ONLY
                FOR UPDATE SKIP LOCKED DATA
                """,
                (int(max_window_seconds), int(limit)),
            )
            rows = await _call(cursor.fetchall)
            if not rows:
                return []
            cols = [d[0].lower() for d in cursor.description]
            return [dict(zip(cols, r)) for r in rows]
        finally:
            await _call(cursor.close)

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
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                INSERT INTO memory_audit_roots (
                    global_root, window_start, window_end, entry_count,
                    root_signature, signer_pubkey, sealed_at
                )
                VALUES (?, CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP), ?, ?, ?, CAST(? AS TIMESTAMP))
                """,
                (
                    global_root,
                    _db2_audit_ts_text(window_start),
                    _db2_audit_ts_text(window_end),
                    int(entry_count),
                    root_signature,
                    signer_pubkey,
                    _db2_audit_ts_text(sealed_at),
                ),
            )
        finally:
            await _call(cursor.close)

    async def get_audit_root(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT global_root, entry_count, root_signature, signer_pubkey, sealed_at
                FROM memory_audit_roots
                WHERE global_root = ?
                FETCH FIRST 1 ROWS ONLY
                """,
                (global_root,),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return None
            cols = [d[0].lower() for d in cursor.description]
            return dict(zip(cols, row))
        finally:
            await _call(cursor.close)

    async def get_audit_entry_by_id(
        self,
        tx: Transaction,
        entry_id: bytes,
    ) -> Row | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                       op, payload_hash, writer_id, writer_pubkey,
                       signature, signed_at, global_root, global_seq, actor
                FROM memory_audit_chain
                WHERE entry_id = ?
                FETCH FIRST 1 ROWS ONLY
                """,
                (entry_id,),
            )
            row = await _call(cursor.fetchone)
            if row is None:
                return None
            cols = [d[0].lower() for d in cursor.description]
            return dict(zip(cols, row))
        finally:
            await _call(cursor.close)

    async def get_latest_audit_entries_batch(
        self,
        tx: Transaction,
        memory_ids: list[bytes],
    ) -> dict[bytes, Row]:
        if not memory_ids:
            return {}
        placeholders = ",".join("?" for _ in memory_ids)
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                f"""
                SELECT entry_id, memory_id, prev_entry_id, prev_entry_hash,
                       op, payload_hash, writer_id, writer_pubkey,
                       signature, signed_at, global_root, global_seq, actor
                FROM (
                  SELECT m.*,
                         ROW_NUMBER() OVER (
                           PARTITION BY memory_id
                           ORDER BY signed_at DESC, entry_id DESC
                         ) AS rn
                  FROM memory_audit_chain m
                  WHERE memory_id IN ({placeholders})
                )
                WHERE rn = 1
                """,
                tuple(memory_ids),
            )
            rows = await _call(cursor.fetchall)
            if not rows:
                return {}
            cols = [d[0].lower() for d in cursor.description]
            out: dict[bytes, Row] = {}
            for r in rows:
                d = dict(zip(cols, r))
                out[d["memory_id"]] = d
            return out
        finally:
            await _call(cursor.close)


class Db2AclRepository(OracleAclRepository):
    """Db2-native per-principal memory ACL grants.

    Native MERGE on ``SYSIBM.SYSDUMMY1`` (no ``DUAL``) with ``?``
    positional binds so the grant upsert works under both
    :class:`Db2Backend` (compat cursor) and :class:`Db2BackendNative`
    (which forbids ``FROM DUAL``). ``created_at`` is rendered with
    ``TO_CHAR`` to match the other Db2-native repos.
    """

    async def grant_acl(
        self,
        tx: Any,
        *,
        memory_id: str,
        principal: str,
        perm: int,
        granted_by: str,
    ) -> Row:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        merge_sql = """
                MERGE INTO memory_acl t
                USING (SELECT ? AS memory_id, ? AS principal,
                              ? AS perm, ? AS granted_by FROM SYSIBM.SYSDUMMY1) src
                   ON (t.memory_id = src.memory_id AND t.principal = src.principal)
                WHEN MATCHED THEN UPDATE SET
                    perm = src.perm,
                    granted_by = src.granted_by
                WHEN NOT MATCHED THEN INSERT (memory_id, principal, perm, granted_by)
                VALUES (src.memory_id, src.principal, src.perm, src.granted_by)
                """
        binds = (memory_id, principal, perm, granted_by)
        try:
            try:
                await _call(cursor.execute, merge_sql, binds)
            except Exception as exc:  # noqa: BLE001 — dialect-specific dup-key retry
                if not _is_unique_violation(exc):
                    raise
                # Concurrent first-grant race: the NOT MATCHED INSERT lost to a
                # peer. Re-run the MERGE so it takes the MATCHED UPDATE branch.
                await _call(cursor.execute, merge_sql, binds)
        finally:
            await _call(cursor.close)
        rows = await self.list_acl(tx, memory_id)
        for row in rows:
            if row.get("principal") == principal or row.get("PRINCIPAL") == principal:
                return row
        return None

    async def revoke_acl(self, tx: Any, *, memory_id: str, principal: str) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM memory_acl WHERE memory_id = ? AND principal = ?",
                (memory_id, principal),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def list_acl(self, tx: Any, memory_id: str) -> list[Row]:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT memory_id, principal, perm, granted_by, "
                "TO_CHAR(created) AS created_at "
                "FROM memory_acl WHERE memory_id = ? ORDER BY principal",
                (memory_id,),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)

    async def is_group_admin(
        self,
        tx: Any,
        *,
        user_id: str,
        group_id: str,
    ) -> bool:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT 1 FROM user_groups WHERE user_id = ? AND group_id = ? AND is_admin = 1 FETCH FIRST 1 ROW ONLY",
                (user_id, group_id),
            )
            return await _call(cursor.fetchone) is not None
        finally:
            await _call(cursor.close)


class Db2KronosRepository(OracleKronosRepository):
    """Db2-native spelling of the KRONOS recall-series read.

    Used by :class:`Db2BackendNative` (whose pass-through cursor rejects
    Oracle ``:name`` binds) and by the compat :class:`Db2Backend`
    (whose cursor also rewrites Oracle SQL to Db2 SQL).

    Same two-stage contract: prefer ``memory_recall_log`` events,
    fall back to ``memories`` counters. ``?`` positional binds,
    ``FETCH FIRST ? ROWS ONLY`` for the cap (used elsewhere in this
    module), no timestamp casts -- ``ibm_db_dbi`` binds aware-UTC
    ``datetime`` values against ``TIMESTAMP`` columns directly. A
    missing event table is SQLSTATE 42704 / SQLCODE -204 on Db2
    (not ORA-00942), and only that maps to the counters fallback.
    """

    async def _read_event_rows(self, tx: Any, *, namespace: str, start: Any, end: Any, cap: int) -> list[Row] | None:
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(
                    cursor.execute,
                    "SELECT memory_id, recalled_at, 1 AS recall_count "
                    "FROM memory_recall_log "
                    "WHERE namespace = ? "
                    "AND recalled_at >= ? "
                    "AND recalled_at < ? "
                    "ORDER BY recalled_at DESC, id DESC "
                    "FETCH FIRST ? ROWS ONLY",
                    (namespace, start, end, cap + 1),
                )
            except Exception as exc:
                if not _is_missing_table_db2(exc):
                    raise
                return None
            rows = await _fetch_all_dicts(cursor)
            return rows or None
        finally:
            await _call(cursor.close)

    async def _read_counter_rows(self, tx: Any, *, namespace: str, start: Any, end: Any, cap: int) -> list[Row]:
        # Fixed COALESCE expression as static SQL text; only the
        # bounds and cap travel as bind values.
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT id AS memory_id, "
                "COALESCE(last_recalled_at, created) AS recalled_at, "
                "COALESCE(recall_count, 0) AS recall_count "
                "FROM memories "
                "WHERE namespace = ? "
                "AND deleted_at IS NULL "
                "AND COALESCE(recall_count, 0) > 0 "
                "AND COALESCE(last_recalled_at, created) IS NOT NULL "
                "AND COALESCE(last_recalled_at, created) >= ? "
                "AND COALESCE(last_recalled_at, created) < ? "
                "ORDER BY COALESCE(last_recalled_at, created) DESC, id DESC "
                "FETCH FIRST ? ROWS ONLY",
                (namespace, start, end, cap + 1),
            )
            return await _fetch_all_dicts(cursor)
        finally:
            await _call(cursor.close)


def _is_missing_table_db2(exc: BaseException) -> bool:
    """True when ``exc`` is Db2's missing-table error (SQLSTATE 42704)."""
    sqlstate = str(getattr(exc, "sqlstate", "")).upper()
    sqlcode = str(getattr(exc, "sqlcode", ""))
    msg = str(exc).upper()
    return sqlstate == "42704" or sqlcode == "-204" or "SQLSTATE=42704" in msg or "SQL0204N" in msg


_DB2_ISOLATION_CODE: dict[str, str] = {
    # Db2 names its isolation levels with two-letter codes rather than the
    # SQL-standard phrases. CS (Cursor Stability) is Db2's READ COMMITTED.
    "read_committed": "CS",
    "repeatable_read": "RR",
    "serializable": "RR",
}


class Db2Backend(OracleBackend):
    """IBM Db2 12.1.x backend via Oracle Compatibility Mode.

    **Important — performance posture and roadmap.** This backend ships
    on top of Db2's *Oracle Compatibility Mode* (``DB CFG ORA_COMPATIBILITY ON``
    + ``ENABLE_ORACLE_COMPATIBILITY=true`` in the container env). The
    repository classes :class:`Db2MemoryRepository` etc. still subclass
    their Oracle counterparts, but most hot-path methods now emit native
    Db2 SQL directly. Remaining inherited methods are protected by
    :class:`_Db2AsyncCursor.execute`, which rewrites Oracle tokens
    (``SYSTIMESTAMP``→``CURRENT TIMESTAMP``, ``:name`` named binds →
    ``?`` positional binds, etc.) at query time.

    This hybrid was the fastest path to backend parity while allowing
    native overrides to land incrementally. It still carries a
    maintainability cost: native SQL and Oracle-compat inheritance live
    in one large module, and compat-mode deployments can hide a method
    that would fail under :class:`Db2BackendNative` unless native-cursor
    tests exercise it.

    On ``open()``, probes the ``DB2_VECTOR_INDEXING`` registry variable
    and logs a clear warning if the operator hasn't enabled native
    vector indexing — without it the DiskANN index from
    ``mnemos/db_migrations/migrations_db2/0001_core_schema.sql`` cannot be created, and
    the app-path ``semantic_search`` override silently degrades to
    exact scan even when ``MNEMOS_DB2_VECTOR_INDEX=approx`` is set.
    """

    _LIVENESS_PROBE_SQL = "SELECT 1 FROM SYSIBM.SYSDUMMY1"

    @property
    def deletion_log_times_verified(self) -> bool:
        """Whether both deletion timestamps have verified time-of-day precision."""
        return self._memories_repo._deletion_log_times_verified

    # Oracle's retrieval-weight repository uses Oracle DDL and bind semantics;
    # Db2 has not installed its own repository or migration in this release.
    _supports_retrieval_weight_persistence = False

    @property
    def capability_details(self) -> set[str]:
        from mnemos.persistence.base import FULL_STORAGE_CAPABILITY_DETAILS, RETRIEVAL_WEIGHT_CAPABILITY

        # Oracle advertises the base set plus the retrieval-weight ledger; Db2
        # excludes it explicitly. Expressed against the base constant (not
        # ``super()``) so the static parity resolver can read the claim.
        return set(FULL_STORAGE_CAPABILITY_DETAILS) - {RETRIEVAL_WEIGHT_CAPABILITY}

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    # Db2 12.1.2+ ships native VECTOR data type with VECTOR_DISTANCE
    # functions identical to Oracle 26ai. DiskANN-style ANN index
    # lands in 12.1.5 (GA Jun 9 2026).
    supports_db2_vector = True

    # PINAKES review lifecycle: served by the neutral adapter and delivered
    # by 0075_pinakes_review_lifecycle.sql, so the capability is advertised
    # like it is on the other engines (Db2 otherwise inherits Oracle's set).
    _supports_pinakes_review_persistence = True
    _supports_export_snapshot_persistence = True
    # PINAKES compiled records: served by the native Db2 repository in
    # mnemos/persistence/db2_pinakes_records.py and delivered by
    # migrations_db2/0086_pinakes_compiled_records.sql.
    _supports_pinakes_records_persistence = True

    _UNSUPPORTED_CAPABILITY_MARKERS = frozenset({})

    async def ensure_schema(self) -> None:
        """Create or upgrade the configured Db2 schema idempotently."""
        if self._closed or self._pool is None:
            return
        await ensure_db2_schema(self._pool, self._settings)
        from mnemos.persistence.version_snapshot import backfill_initial_versions

        await backfill_initial_versions(self)
        self._schema_ensured = True

    async def embedding_column_dim(self, tx: Any | None = None) -> int | None:
        """Facade exposure of the Db2 repository's ABC method.

        Db2 reports ``TYPENAME = 'VECTOR'`` and the width through
        ``SYSCAT.COLUMNS.LENGTH`` — a different catalog from Oracle's DDL
        read, so the inherited Oracle facade read would query the wrong
        catalog and answer "unknown" for every Db2 node.
        """
        if tx is not None:
            return await self._memories_repo.embedding_column_dim(tx)
        if self._pool is None:
            return None
        async with self._pool.acquire() as conn:
            from mnemos.persistence.schema import read_db2_embedding_column_dim

            return await read_db2_embedding_column_dim(conn)

    @asynccontextmanager
    async def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncIterator[Transaction]:
        """Open a transaction with Db2's own isolation syntax.

        This must NOT inherit Oracle's version: Db2 has no
        ``SET TRANSACTION ISOLATION LEVEL`` / ``SET TRANSACTION READ ONLY``
        statement, and the Oracle->Db2 token rewriter does not translate
        those (it handles SYSTIMESTAMP, dual and bind style, not DDL/session
        verbs). Inheriting would send Oracle DDL to Db2 and fail at runtime.

        Db2 spells the levels as two-letter codes on a session special
        register, set BEFORE the transaction starts:

            RR = Repeatable Read (Db2's name for it; strictest, range locks)
            RS = Read Stability
            CS = Cursor Stability  (Db2's READ COMMITTED analogue)
            UR = Uncommitted Read

        ``serializable`` maps to RR as well: Db2's RR takes range locks and
        prevents phantoms, which is the property SERIALIZABLE names here.

        ``readonly`` has no session-register equivalent on Db2. It is
        therefore accepted and used only as an intent hint -- the snapshot
        still comes from RR. This is called out rather than silently dropped
        because, unlike Postgres/MySQL, a stray write inside this scope would
        NOT be rejected by the server.
        """
        level = None
        if isolation is not None:
            level = _DB2_ISOLATION_CODE.get(isolation)
            if level is None:
                raise ValueError(f"unsupported isolation level for Db2: {isolation!r}")
        async with self._pool.acquire() as conn:
            previous = None
            tx = _Db2Transaction(conn)
            tx.explicit_isolation = level is not None
            try:
                if level is not None:
                    cursor = await _call(conn.cursor)
                    try:
                        await _call(cursor.execute, "VALUES CURRENT ISOLATION")
                        row = await _call(cursor.fetchone)
                        previous = str(row[0]).strip() if row else ""
                        if previous not in {"", "UR", "CS", "RS", "RR"}:
                            raise ValueError("unsupported current Db2 isolation")
                        try:
                            await _call(conn.commit)
                        except BaseException:
                            conn._mnemos_discard = True
                            raise
                        await _call(cursor.execute, f"SET CURRENT ISOLATION = {level}")
                    finally:
                        await _call(cursor.close)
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
                if previous is not None:
                    try:
                        if not tx.closed:
                            await tx.rollback()
                        cursor = await _call(conn.cursor)
                        try:
                            await _call(cursor.execute, f"SET CURRENT ISOLATION = {previous or 'RESET'}")
                        finally:
                            await _call(cursor.close)
                    except BaseException:
                        conn._mnemos_discard = True
                        raise

    async def fetch_server_now(self, tx: Any) -> datetime:
        """Db2's ``CURRENT TIMESTAMP`` is SERVER-LOCAL and naive.

        Overridden rather than inherited because Oracle's SYSTIMESTAMP
        carries an offset while Db2's CURRENT TIMESTAMP does not. Taking the
        inherited path and stamping UTC onto that naive value would shift the
        export anchor by the server's UTC offset -- silently, and only on
        non-UTC servers. ``- CURRENT TIMEZONE`` converts to real UTC first.
        """
        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            await _call(
                cursor.execute,
                "SELECT CURRENT TIMESTAMP - CURRENT TIMEZONE FROM SYSIBM.SYSDUMMY1",
            )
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
        tx: Any,
        record: Mapping[str, Any],
    ) -> None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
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
                    record.get("cost_usd"),
                    record.get("error_class"),
                    record.get("payload_json"),
                ),
            )
        finally:
            await _call(cursor.close)

    lock_dialect = "db2"

    def __init__(self, pool: Any, settings: Any):
        # Call OracleBackend.__init__ so any new ``_X_repo`` attribute
        # added upstream is initialized (Opus review O15). Then rebind
        # repository instances to Db2 subclasses; everything else (pool,
        # settings, _closed, any future fields) inherits unchanged.
        super().__init__(pool, settings)
        self._memories_repo = Db2MemoryRepository()
        self._source_intake = Db2SourceIntakeRepository(self._pool)
        # Settings reference flows to the override so it can read
        # ``settings.db2_vector_index`` (env var still wins).
        self._memories_repo._settings = settings
        # Mirror the configured embedding width onto the Db2 memory repo
        # (the Oracle facade wired its own repository instance; this is
        # the Db2 subclass instance that actually serves reads). Db2
        # applies no client-side dimension guard — the VECTOR column is
        # fixed at CREATE TABLE time — so this slot is informational and
        # ``None`` means "resolve the width from the live catalog".
        try:
            self._memories_repo._expected_embedding_dim = int(resolve_embedding_dim(settings))
        except (TypeError, ValueError):
            self._memories_repo._expected_embedding_dim = None
        self._kg_triples_repo = Db2KGRepository()
        self._memory_versions_repo = Db2VersionRepository()
        self._memory_branches_repo = Db2BranchRepository()
        self._memories_repo._supersession_versions = self._memory_versions_repo
        self._memories_repo._supersession_branches = self._memory_branches_repo
        self._compression_repo = Db2CompressionRepository()
        self._webhooks_repo = Db2WebhookRepository()
        self._consultations_audit_repo = Db2ConsultationAuditRepository()
        self._admin_lifecycle = AdminLifecycleRepository(self._memories_repo)
        self._deletion_fence = DeletionFenceAdapter()
        self._shared_lock = SharedLockRepository(self)
        self._pinakes_review = PinakesReviewAdapter()
        self._export_snapshots = ExportSnapshotAdapter()
        self._pinakes_records_repo = Db2CompiledRecordRepository()
        self._memories_repo._source_records = self._pinakes_records_repo
        self._model_registry_repo = Db2ModelRegistryRepository()
        # Signed agent identity (V8-O08 J4): Db2-native SQL on BOTH Db2
        # cursors (``?`` binds, no Oracle-only token), over the 0088
        # agent-identity tables.
        self._agent_identities_repo = Db2AgentIdentityRepository(self._pool)
        self._federation_repo = Db2FederationRepository(self)
        self._morpheus_repo = Db2MorpheusRepository()
        self._state_kv_repo = Db2StateRepository()
        self._nats_dispatch_log_repo = Db2NatsDispatchLogRepository()
        # RA-0/5/6: OAuth/Sessions/Consultations repos (the production host Oracle-only
        # uses these in production; Db2 needs them for cross-backend parity
        # so the same code paths exercise both backends in tests).
        self._oauth_repo = Db2OAuthRepository()
        self._sessions_repo = Db2SessionsRepository()
        self._consultations_repo = Db2ConsultationsRepository()
        self._audit_chain_repo = Db2AuditChainRepository()
        self._pinakes_records_repo._audit_chain = self._audit_chain_repo
        self._admin_lifecycle._source_records = self._pinakes_records_repo
        self._acl_repo = Db2AclRepository()
        # Db2 (both compat and native) reports a missing event table as
        # SQLSTATE 42704 / SQLCODE -204, not ORA-00942. Keep the native
        # ``?``-bind spelling for both backend variants; the compat cursor
        # does not need Oracle SQL translation for this repository.
        self._kronos_repo = Db2KronosRepository()
        self._retention = Db2RetentionRepository(self)
        # Startup registry-probe state, populated lazily by ``open()``.
        # ``None`` means "not yet probed"; otherwise stores the raw
        # registry value (``"YES"``, ``"NO"``, ``""``...) for the
        # ``is_vector_indexing_enabled`` property + ``mnemos doctor``.
        self._db2_vector_indexing_value: str | None = None

    def __getattribute__(self, name: str) -> Any:
        if name in object.__getattribute__(self, "_UNSUPPORTED_CAPABILITY_MARKERS"):
            raise AttributeError(name)
        return super().__getattribute__(name)

    @property
    def model_registry(self) -> ModelRegistryRepository:
        """The model-registry contract, implemented on the Db2 phase-2 shape.

        See :mod:`mnemos.persistence.db2_model_registry`; the physical shape
        is the one ``migrations_db2/0073`` + ``0074`` establish.
        This overrides the inherited Oracle accessor's docstring — the Db2
        repository is not the Oracle one.
        """
        return self._model_registry_repo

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
        return self._pinakes_records_repo

    @property
    def agent_identities(self) -> AgentIdentityRepository:
        """Signed agent identity and replay-nonce persistence (V8-O08 J4).

        This overrides the inherited Oracle accessor — the Db2 repository is
        the Db2-native rendering in :mod:`mnemos.persistence.db2_agent_identity`,
        not the Oracle one, and it runs on both Db2 cursors. The tables come
        from ``migrations_db2/0088_agent_identities.sql``.
        """
        return self._agent_identities_repo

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
        }

    async def register_oauth_token(self, tx: Any, **kwargs: Any) -> Row:
        return await self._oauth_repo.register_oauth_token(tx, **kwargs)

    async def lookup_oauth_token(self, tx: Any, **kwargs: Any) -> Row | None:
        return await self._oauth_repo.lookup_oauth_token(tx, **kwargs)

    async def revoke_oauth_token(self, tx: Any, **kwargs: Any) -> bool:
        return await self._oauth_repo.revoke_oauth_token(tx, **kwargs)

    async def start_oauth_flow(self, tx: Any, **kwargs: Any) -> Row:
        return await self._oauth_repo.start_oauth_flow(tx, **kwargs)

    async def redeem_oauth_state(self, tx: Any, **kwargs: Any) -> Row | None:
        return await self._oauth_repo.redeem_oauth_state(tx, **kwargs)

    async def create_session(
        self,
        tx: Any,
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
                VALUES (?, ?, ?, CURRENT TIMESTAMP, CURRENT TIMESTAMP, ?, ?)
                """,
                (str(uuid.UUID(bytes=sid_raw)), sid_raw, user_id, _ts_for_oracle(expires_at), _json_text(metadata, {})),
            )
        finally:
            await _call(cursor.close)
        row = await self.lookup_session(tx, session_id=sid)
        assert row is not None
        return row

    async def lookup_session(self, tx: Any, *, session_id: str | bytes | uuid.UUID) -> Row | None:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT session_id, user_id, started_at, last_active_at, expires_at, metadata
                FROM sessions
                WHERE session_id = ? AND expires_at > CURRENT TIMESTAMP
                """,
                (_uuid_to_raw(session_id),),
            )
            return self._normalize_session_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))
        finally:
            await _call(cursor.close)

    async def update_session_active(self, tx: Any, *, session_id: str | bytes | uuid.UUID) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE sessions SET last_active_at = CURRENT TIMESTAMP WHERE session_id = ?",
                (_uuid_to_raw(session_id),),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def expire_session(self, tx: Any, *, session_id: str | bytes | uuid.UUID) -> bool:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                "UPDATE sessions SET expires_at = CURRENT TIMESTAMP WHERE session_id = ?",
                (_uuid_to_raw(session_id),),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0
        finally:
            await _call(cursor.close)

    async def log_session_event(
        self,
        tx: Any,
        *,
        session_id: str | bytes | uuid.UUID,
        event_kind: str,
        payload: dict[str, Any] | None = None,
    ) -> Row:
        cursor = await _call(_conn_from_tx(tx).cursor)
        try:
            await _call(
                cursor.execute,
                """
                SELECT id, session_id, event_kind, payload, ts
                FROM FINAL TABLE (
                    INSERT INTO session_logs (session_id, event_kind, payload, ts)
                    VALUES (?, ?, ?, CURRENT TIMESTAMP)
                )
                """,
                (_uuid_to_raw(session_id), event_kind, _json_text(payload, {})),
            )
            return self._normalize_session_log_row(await _row_to_dict(cursor, await _call(cursor.fetchone)))  # type: ignore[return-value]
        finally:
            await _call(cursor.close)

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

    async def create_consultation(self, tx: Any, **kwargs: Any) -> Row:
        return await self._consultations_repo.create_consultation(tx, **kwargs)

    async def append_consultation_response(self, tx: Any, **kwargs: Any) -> Row:
        return await self._consultations_repo.append_consultation_response(tx, **kwargs)

    async def fetch_consultation(self, tx: Any, **kwargs: Any) -> Row | None:
        return await self._consultations_repo.fetch_consultation(tx, **kwargs)

    async def list_consultations(self, tx: Any, **kwargs: Any) -> list[Row]:
        return await self._consultations_repo.list_consultations(tx, **kwargs)

    async def record_usage_ledger(
        self,
        tx: Any,
        record: Any,
    ) -> Any:
        """Record model-token usage with Db2-native INSERT/IDENTITY return.

        Db2 does not support Oracle's ``RETURNING ... INTO`` through the
        ibm_db_dbi cursor wrapper, so this uses ``FINAL TABLE`` to return the
        generated identity and computed cost. Unknown registry prices still
        insert the usage row with explicit zero cost and a drift warning.
        """
        from decimal import Decimal

        from mnemos.persistence.base import UsageLedgerResult

        def _is_missing_model_registry(exc: BaseException) -> bool:
            sqlstate = str(getattr(exc, "sqlstate", "")).upper()
            sqlcode = str(getattr(exc, "sqlcode", ""))
            msg = str(exc).upper()
            return (
                sqlstate == "42704"
                or sqlcode == "-204"
                or "SQLSTATE=42704" in msg
                or "SQLSTATE 42704" in msg
                or "SQLCODE=-204" in msg
                or "SQL0204N" in msg
            )

        async def _insert_zero_cost() -> Any:
            await _call(
                cursor.execute,
                """
                SELECT id, est_cost_usd
                FROM FINAL TABLE (
                    INSERT INTO usage_ledger (
                        provider, model, task_kind, tokens_in, tokens_out,
                        tokens_reasoning, est_cost_usd, latency_ms, outcome,
                        caller_subsystem, tier, session_id, request_count,
                        plan_window_id, path_kind, subscription_amortized
                    )
                    VALUES (
                        ?, ?, ?, ?, ?, ?,
                        DECIMAL(0, 12, 6),
                        ?, ?, ?, ?, ?, ?, ?, ?, ?
                    )
                )
                """,
                (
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
                    0,
                ),
            )
            return await _call(cursor.fetchone)

        conn = _conn_from_tx(tx)
        cursor = conn.cursor()
        try:
            auth_method = "api"
            try:
                await _call(
                    cursor.execute,
                    "SELECT auth_method FROM subscription_plans WHERE provider = ? AND plan_name = ?",
                    (record.provider, record.tier),
                )
                plan_row = await _call(cursor.fetchone)
                if plan_row:
                    auth_method = str(plan_row[0]).lower()
            except Exception as exc:
                if not _is_missing_model_registry(exc):
                    raise

            if auth_method == "subscription":
                await _call(
                    cursor.execute,
                    """
                    SELECT id, est_cost_usd
                    FROM FINAL TABLE (
                        INSERT INTO usage_ledger (
                            provider, model, task_kind, tokens_in, tokens_out,
                        tokens_reasoning, est_cost_usd, latency_ms, outcome,
                        caller_subsystem, tier, session_id, request_count,
                        plan_window_id, path_kind, subscription_amortized
                    )
                    VALUES (
                        ?, ?, ?, ?, ?, ?,
                        DECIMAL(0, 12, 6),
                        ?, ?, ?, ?, ?, ?, ?, ?, SMALLINT(1)
                    )
                    )
                    """,
                    (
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
                    ),
                )
                row = await _call(cursor.fetchone)
            elif record.est_cost_usd is not None:
                await _call(
                    cursor.execute,
                    """
                    SELECT id, est_cost_usd
                    FROM FINAL TABLE (
                        INSERT INTO usage_ledger (
                            provider, model, task_kind, tokens_in, tokens_out,
                            tokens_reasoning, est_cost_usd, latency_ms, outcome,
                            caller_subsystem, tier, session_id, request_count,
                            plan_window_id, path_kind, subscription_amortized
                        )
                        VALUES (
                            ?, ?, ?, ?, ?, ?,
                            CAST(? AS DECIMAL(12, 6)),
                            ?, ?, ?, ?, ?, ?, ?, ?, SMALLINT(0)
                        )
                    )
                    """,
                    (
                        record.provider,
                        record.model,
                        record.task_kind,
                        record.tokens_in,
                        record.tokens_out,
                        record.tokens_reasoning,
                        record.est_cost_usd,
                        record.latency_ms,
                        record.outcome,
                        record.caller_subsystem,
                        record.tier,
                        record.session_id,
                        record.request_count,
                        record.plan_window_id,
                        record.path_kind or "api",
                    ),
                )
                row = await _call(cursor.fetchone)
            else:
                try:
                    await _call(
                        cursor.execute,
                        "SELECT 1 FROM model_registry WHERE provider = ? AND model_id = ?",
                        (record.provider, record.model),
                    )
                    if await _call(cursor.fetchone) is None:
                        _LOG.warning(
                            "usage_ledger model_registry price missing for provider=%s model=%s; "
                            "recording est_cost_usd=0",
                            record.provider,
                            record.model,
                        )
                except Exception as exc:
                    if not _is_missing_model_registry(exc):
                        raise
                    _LOG.warning(
                        "usage_ledger model_registry table missing for provider=%s model=%s; recording est_cost_usd=0",
                        record.provider,
                        record.model,
                    )
                    row = await _insert_zero_cost()
                else:
                    try:
                        await _call(
                            cursor.execute,
                            """
                        SELECT id, est_cost_usd
                        FROM FINAL TABLE (
                            INSERT INTO usage_ledger (
                                provider, model, task_kind, tokens_in, tokens_out,
                                tokens_reasoning, est_cost_usd, latency_ms, outcome,
                                caller_subsystem, tier, session_id, request_count,
                                plan_window_id, path_kind, subscription_amortized
                            )
                            VALUES (
                                ?, ?, ?, ?, ?, ?,
                                COALESCE((
                                    SELECT DECIMAL(
                                        (? * COALESCE(input_cost_per_mtok, 0)
                                       + ? * COALESCE(output_cost_per_mtok, 0)
                                       + ? * COALESCE(output_cost_per_mtok, 0))
                                       / 1000000,
                                       12,
                                       6
                                    )
                                    FROM model_registry
                                    WHERE provider = ? AND model_id = ?
                                ), DECIMAL(0, 12, 6)),
                                ?, ?, ?, ?, ?, ?, ?, ?, SMALLINT(0)
                            )
                        )
                        """,
                            (
                                record.provider,
                                record.model,
                                record.task_kind,
                                record.tokens_in,
                                record.tokens_out,
                                record.tokens_reasoning,
                                record.tokens_in,
                                record.tokens_out,
                                record.tokens_reasoning,
                                record.provider,
                                record.model,
                                record.latency_ms,
                                record.outcome,
                                record.caller_subsystem,
                                record.tier,
                                record.session_id,
                                record.request_count,
                                record.plan_window_id,
                                record.path_kind or "api",
                            ),
                        )
                        row = await _call(cursor.fetchone)
                    except Exception as exc:
                        if not _is_missing_model_registry(exc):
                            raise
                        _LOG.warning(
                            "usage_ledger model_registry table missing for provider=%s model=%s; "
                            "recording est_cost_usd=0",
                            record.provider,
                            record.model,
                        )
                        row = await _insert_zero_cost()

        finally:
            await _call(cursor.close)

        if row is None:
            raise RuntimeError("usage_ledger insert returned no row")
        return UsageLedgerResult(
            id=int(row[0]),
            est_cost_usd=Decimal(str(row[1])) if row[1] is not None else Decimal("0"),
        )

    async def open_existing(self) -> None:
        """Open without creating or upgrading the schema, for reports and maintenance."""
        self._schema_ensured = True
        await OracleBackend.open(self)

    async def open(self) -> None:
        """Open hook — probes ``DB2_VECTOR_INDEXING`` registry var.

        Idempotent. Delegates to :meth:`OracleBackend.open` (added in
        the 2026-05-21 Oracle eng pass — runs a ``SELECT 1 FROM DUAL``
        smoke through the pool to validate auth + session callback +
        Oracle-compat ``DUAL`` translation), then runs the Db2-specific
        registry probe. Failure of either step is non-fatal: the
        Oracle parent probe + the Db2 registry probe both log
        WARNINGs rather than raising so a transiently-unreachable Db2
        instance still opens the backend cleanly.
        """
        parent_open = getattr(super(), "open", None)
        if callable(parent_open):
            result = parent_open()
            if hasattr(result, "__await__"):
                await result
        await ensure_db2_lock_schema(self._pool)
        await ensure_dbapi_identity_lock_schema(self._pool, dialect="db2")
        await self._check_deletion_log_time_columns()
        await report_repeated_version_numbers(self._pool, _call)
        await self._probe_vector_indexing_registry()

    async def _check_deletion_log_time_columns(self) -> None:
        """Confirm the deletion log's time columns hold a time of day.

        The migration that widens them leaves a column as it was when the
        server declines the change. Say so at startup rather than let the
        coarser ordering go unnoticed, and let the memory repository refuse to
        select deletion records by time while a column has none.
        """
        self._memories_repo._deletion_log_times_verified = False
        try:
            async with self._pool.acquire() as conn:
                day_only = await _deletion_log_day_only_columns(conn)
        except Exception:
            # Left unverified: a selection by time checks again and is refused
            # while the check fails.
            _LOG.warning("Db2 deletion_log column check could not run", exc_info=True)
            return
        self._memories_repo._deletion_log_times_verified = not day_only
        if day_only:
            _LOG.error(
                "Db2 deletion_log columns %s are still DATE: migration 0095_deletion_log_timestamps did not "
                "take effect. Apply it with a role that may ALTER and REORG the table before "
                "deletion writes and time-bounded reads.",
                ", ".join(day_only),
            )

    async def _probe_vector_indexing_registry(self) -> None:
        """Read ``DB2_VECTOR_INDEXING`` from ``SYSIBMADM.REG_VARIABLES``.

        Records the raw value on ``self._db2_vector_indexing_value`` and
        logs a clear actionable warning if it isn't ``'YES'``. Never
        raises — the backend stays open even if the probe fails.
        """
        if self._pool is None:
            return
        sql = "SELECT REG_VAR_VALUE FROM SYSIBMADM.REG_VARIABLES WHERE REG_VAR_NAME = 'DB2_VECTOR_INDEXING'"
        value: str | None = None
        try:
            async with self._pool.acquire() as conn:
                cursor = conn.cursor()
                try:
                    await cursor.execute(sql, None)
                    row = await cursor.fetchone()
                finally:
                    await cursor.close()
            if row is not None:
                # Row may be tuple-like or dict-like depending on driver.
                value = row[0] if not isinstance(row, dict) else next(iter(row.values()))
                value = "" if value is None else str(value).strip()
        except Exception as exc:  # pragma: no cover — probe is best-effort
            _LOG.warning(
                "Db2 DB2_VECTOR_INDEXING registry probe failed (%s); "
                "operator should verify ``db2set -all | grep DB2_VECTOR_INDEXING`` "
                "is set to YES before vector-index creation.",
                exc,
            )
            return

        self._db2_vector_indexing_value = value or ""
        if (value or "").upper() != "YES":
            _LOG.warning(
                "Db2 registry var DB2_VECTOR_INDEXING is %r (expected 'YES'). "
                "Vector index creation will fail and ``semantic_search`` "
                "FETCH APPROX FIRST will degrade to a sequential scan. "
                "Operator action required: db2set DB2_VECTOR_INDEXING=YES && "
                "db2stop && db2start.",
                value or "<unset>",
            )

    @property
    def is_vector_indexing_enabled(self) -> bool:
        """``True`` when the ``DB2_VECTOR_INDEXING`` registry var was
        observed at ``'YES'`` by the startup probe. ``False`` before
        ``open()`` runs or if the probe failed — health-check / doctor
        surfaces use this to surface the operator-action warning.
        """
        return (self._db2_vector_indexing_value or "").upper() == "YES"

    @property
    def mcp_audit(self):
        from mnemos.persistence.mcp_audit import MCPAuditWriter

        return MCPAuditWriter(self, "db2")


class _Db2Transaction(_OracleTransaction):
    """Oracle transaction with Db2's mandatory SAVEPOINT clause."""

    _SAVEPOINT_CLAUSE = " ON ROLLBACK RETAIN CURSORS"
    _deletion_times_verified = False

    async def commit(self) -> None:
        try:
            await super().commit()
        except BaseException:
            self.conn._mnemos_discard = True
            raise

    async def rollback(self) -> None:
        try:
            await super().rollback()
        except BaseException:
            self.conn._mnemos_discard = True
            raise


class _Db2MorpheusTransaction:
    """Keep the caller's physical transaction while adapting inherited SQL."""

    def __init__(self, tx):
        self._tx = tx
        self.conn = _Db2AsyncConnection(tx.conn._conn)

    def __getattr__(self, name):
        return getattr(self._tx, name)


def _morpheus_native_bridge(method):
    @wraps(method)
    async def call(self, tx, *args, **kwargs):
        if isinstance(tx.conn, _Db2NativeAsyncConnection):
            tx = _Db2MorpheusTransaction(tx)
        return await method(self, tx, *args, **kwargs)

    return call


class Db2MorpheusNativeBridge(Db2MorpheusRepository):
    """Explicit compatibility island for MORPHEUS's inherited Oracle statements.

    This does not open a second connection, commit, or change database mode.
    All other repositories retain the strict native cursor. Removing this bridge
    requires porting and testing the full MORPHEUS SQL surface, rather than
    claiming inheritance has already made that surface native.
    """

    begin_run = _morpheus_native_bridge(Db2MorpheusRepository.begin_run)
    set_phase = _morpheus_native_bridge(Db2MorpheusRepository.set_phase)
    fetch_run = _morpheus_native_bridge(Db2MorpheusRepository.fetch_run)
    list_outstanding_runs = _morpheus_native_bridge(Db2MorpheusRepository.list_outstanding_runs)
    begin_queued_run = _morpheus_native_bridge(Db2MorpheusRepository.begin_queued_run)
    claim_next_run = _morpheus_native_bridge(Db2MorpheusRepository.claim_next_run)
    heartbeat_run = _morpheus_native_bridge(Db2MorpheusRepository.heartbeat_run)
    release_run = _morpheus_native_bridge(Db2MorpheusRepository.release_run)
    verify_execution_lease = _morpheus_native_bridge(Db2MorpheusRepository.verify_execution_lease)
    rollback_blocked_by_lease = _morpheus_native_bridge(Db2MorpheusRepository.rollback_blocked_by_lease)
    update_counters = _morpheus_native_bridge(Db2MorpheusRepository.update_counters)
    increment_extract_counters = _morpheus_native_bridge(Db2MorpheusRepository.increment_extract_counters)
    finish_run = _morpheus_native_bridge(Db2MorpheusRepository.finish_run)
    fail_run = _morpheus_native_bridge(Db2MorpheusRepository.fail_run)
    sweep_orphan_runs = _morpheus_native_bridge(Db2MorpheusRepository.sweep_orphan_runs)
    rollback_run = _morpheus_native_bridge(Db2MorpheusRepository.rollback_run)
    fetch_cluster_candidates = _morpheus_native_bridge(Db2MorpheusRepository.fetch_cluster_candidates)
    replay_scan_count = _morpheus_native_bridge(Db2MorpheusRepository.replay_scan_count)
    merge_run_config = _morpheus_native_bridge(Db2MorpheusRepository.merge_run_config)
    phase_consolidate = _morpheus_native_bridge(Db2MorpheusRepository.phase_consolidate)
    phase_synthesise_load = _morpheus_native_bridge(Db2MorpheusRepository.phase_synthesise_load)
    phase_synthesise_store = _morpheus_native_bridge(Db2MorpheusRepository.phase_synthesise_store)
    phase_extract_load = _morpheus_native_bridge(Db2MorpheusRepository.phase_extract_load)
    phase_extract_failure = _morpheus_native_bridge(Db2MorpheusRepository.phase_extract_failure)
    phase_extract_store = _morpheus_native_bridge(Db2MorpheusRepository.phase_extract_store)


class Db2SessionsNativeBridge(Db2SessionsRepository):
    """Adapt session SQL on the existing native transaction."""

    create_session = _morpheus_native_bridge(Db2SessionsRepository.create_session)
    get_session = _morpheus_native_bridge(Db2SessionsRepository.get_session)
    list_injected_memory_ids = _morpheus_native_bridge(Db2SessionsRepository.list_injected_memory_ids)
    add_message = _morpheus_native_bridge(Db2SessionsRepository.add_message)
    fetch_provider_history = _morpheus_native_bridge(Db2SessionsRepository.fetch_provider_history)
    add_memory_injections = _morpheus_native_bridge(Db2SessionsRepository.add_memory_injections)
    update_metrics = _morpheus_native_bridge(Db2SessionsRepository.update_metrics)
    fetch_history = _morpheus_native_bridge(Db2SessionsRepository.fetch_history)
    delete_session = _morpheus_native_bridge(Db2SessionsRepository.delete_session)


class Db2ConsultationsNativeBridge(Db2ConsultationsRepository):
    """Adapt registry selection on the same native transaction."""

    resolve_models = _morpheus_native_bridge(Db2ConsultationsRepository.resolve_models)
    resolve_tier_lineup = _morpheus_native_bridge(Db2ConsultationsRepository.resolve_tier_lineup)


class Db2BackendNative(Db2Backend):
    """Db2 backend with native-cursor pass-through (no Oracle→Db2 token translation).

    Suitable for deployments where every repository method emits Db2-native
    SQL natively (i.e. uses ``?`` positional binds, ``CURRENT TIMESTAMP``,
    ``FROM SYSIBM.SYSDUMMY1``, etc.). MORPHEUS is an explicit exception: its
    inherited SQL uses Db2MorpheusNativeBridge on the same transaction.

    Operators on older versions OR ones who have customized repositories
    with Oracle-shape SQL should stay on :class:`Db2Backend` (the compat
    default). Toggle via env var ``MNEMOS_DB2_DIALECT={native|compat}``.
    """

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    supports_db2_vector = True
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  Db2 implements the queue predicate
    # against the inline memories.embedding column.
    supports_federation_local_embed = True

    # The native cursor rejects ``FROM DUAL`` (it does no Oracle->Db2 token
    # translation), so the inherited open()/ping() liveness probe must use
    # Db2's one-row catalog view instead of Oracle's DUAL.
    _LIVENESS_PROBE_SQL = "SELECT 1 FROM SYSIBM.SYSDUMMY1"

    def __init__(self, pool: Any, settings: Any):
        # Accept a pre-built _Db2NativeAsyncConnectionPool (built by
        # create_db2_native_pool). Everything else — repo wiring,
        # settings, _closed, vector-indexing probe — inherits from
        # Db2Backend unchanged.
        super().__init__(pool, settings)
        self._morpheus_repo = Db2MorpheusNativeBridge()
        self._sessions_repo = Db2SessionsNativeBridge()
        self._consultations_repo = Db2ConsultationsNativeBridge()
        self._kronos_repo = Db2KronosRepository()


__all__ = [
    "Db2Backend",
    "Db2BackendNative",
    "Db2BranchRepository",
    "Db2CompiledRecordRepository",
    "Db2CompressionRepository",
    "Db2ConsultationAuditRepository",
    "Db2FederationRepository",
    "Db2KGRepository",
    "Db2KronosRepository",
    "Db2MemoryRepository",
    "Db2NatsDispatchLogRepository",
    "Db2StateRepository",
    "Db2VersionRepository",
    "Db2WebhookRepository",
    "create_db2_pool",
    "create_db2_native_pool",
]
