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

from mnemos.core.auth_context import UserContext
from mnemos.core import eligibility as _eligibility
from mnemos.core.config import embedding_dim_env, runtime_env_float, runtime_env_int, runtime_env_value_stripped
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.core.visibility import ACL_READ_BIT, acl_principals
from mnemos.persistence.base import (
    BranchRepository,
    ClusterCandidateRow,
    CompressionStatsRow,
    CompressionQueueRepository,
    CompressionRepository,
    CORE_CAPABILITY,
    FEDERATION_CAPABILITY,
    MYSQL_CAPABILITY_DETAILS,
    ConsultationAuditRepository,
    ModelRegistryRepository,
    FederationRepository,
    KG_CAPABILITY,
    IsolationLevel,
    KGRepository,
    MemoryRepository,
    MorpheusConsolidationResult,
    MorpheusExtractBatch,
    MorpheusExtractCandidate,
    MorpheusExtractFailure,
    MorpheusRepository,
    MorpheusSynthesisCluster,
    MorpheusSynthesisMember,
    NatsDispatchLogRepository,
    OAuthRepository,
    STATE_CAPABILITY,
    STATE_DETAIL_CAPABILITY,
    StateRepository,
    Transaction,
    VersionRepository,
    WebhookDeliveryClaim,
    WebhookDeliveryIntent,
    WebhookDeliveryOutcome,
    WebhookDeliveryRecord,
    WebhookFinalizationResult,
    WebhookRepository,
    WebhookSubscriptionRecord,
)
from mnemos.persistence.model_registry_unsupported import MysqlModelRegistryRepository
from mnemos.core import webhook_constants
from mnemos.persistence.hot_search import HotSearchMixin
from mnemos.persistence.mcp_oauth import MCPOAuthRepositoryMixin, oauth_utc
from mnemos.persistence.mysql_oauth import MysqlBrowserOAuthMixin
from mnemos.persistence.schema import (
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


def _version_where_nonroot(user: Any) -> tuple[str, list[Any]]:
    """Per-version owner/world/group predicate for MySQL (NG2-MN-020).

    MySQL/MariaDB ship no ``memory_acl`` table (unlike postgres /
    sqlite / oracle / db2 via 0043), so there is no ACL disjunct to
    render — ACL history access on this backend follows the live-row
    assert gate only. Owner / world / group mirror the
    ``_render_visibility`` shape; the namespace pin and vault
    subtraction are applied by the caller alongside this fragment.
    """
    group_ids = list(getattr(user, "group_ids", []) or [])
    params: list[Any] = [getattr(user, "user_id", None)]
    if group_ids:
        placeholders = ", ".join(["%s"] * len(group_ids))
        group_clause = f"group_id IN ({placeholders})"
        params += group_ids
    else:
        group_clause = "0=1"
    clause = (
        "(owner_id = %s"
        " OR (MOD(permission_mode, 10) >= 4)"
        " OR (MOD(FLOOR(COALESCE(permission_mode, 0) / 10), 10) >= 4"
        f" AND group_id IS NOT NULL AND {group_clause}))"
    )
    return clause, params


def _snapshot_visible(row: Row, user: Any) -> bool:
    """Python-side re-check of the version-visibility contract (NG2-MN-020).

    The SQL predicate (``_version_where_nonroot``) covers owner / world
    / group plus the namespace pin, but the vault subtraction
    (``namespace <> 'vault'``) lives in
    ``VisibilityFilter.exclude_namespaces`` and must be honoured here
    too so a vault-namespace snapshot row is never returned to a
    non-root caller even if it carries a permissive permission_mode.
    MySQL/MariaDB ship no ``memory_acl`` table, so there is no ACL
    disjunct: ACL history access on this backend follows the live-row
    assert gate only (documented scope limit, not a silent split —
    postgres / sqlite / oracle / db2 render the ACL EXISTS term in
    SQL).
    """
    from mnemos.core.security import is_root
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    if is_root(user):
        return True
    if row.get("namespace") == VAULT_NAMESPACE:
        return False
    try:
        mode = int(row.get("permission_mode") or 0)
    except (TypeError, ValueError):
        return False
    if str(row.get("owner_id")) == str(getattr(user, "user_id", None)):
        return True
    if mode % 10 >= 4:
        return True
    group_ids = {str(g) for g in (list(getattr(user, "group_ids", []) or []))}
    group_id = row.get("group_id")
    tens = (mode // 10) % 10
    return bool(tens >= 4 and group_id is not None and str(group_id) in group_ids)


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
        formatted.append(f"{num:.7f}")
    return "[" + ",".join(formatted) + "]"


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


def _is_vec_distance_unsupported(exc: BaseException) -> bool:
    """True when exc indicates MySQL lacks built-in vector distance functions."""
    msg = str(exc)
    return "1305" in msg and ("VEC_DISTANCE" in msg or "VEC_COSINE" in msg or "VEC_L2" in msg)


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


def _is_unique_violation(exc: BaseException) -> bool:
    """True when exc is a MySQL unique-constraint violation (error 1062)."""
    # aiomysql wraps as pymysql.err.IntegrityError; also check string form
    msg = str(exc)
    if "1062" in msg or "Duplicate entry" in msg:
        return True
    errno = getattr(getattr(exc, "args", (None,))[0], "errno", None)
    return errno == 1062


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
            f"Invalid table alias {table_alias!r}: must match "
            "^[A-Za-z_][A-Za-z0-9_]*$ (bare SQL identifier only)"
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
    p = (
        _validated_table_prefix(table_alias)
        if table_alias
        else "memory_versions."
    )
    params: list[Any] = [user_id]
    group_list = list(group_ids or [])
    if group_list:
        group_clause = f"{p}group_id IN ({', '.join(['%s'] * len(group_list))})"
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
    # The live-memory ``_render_visibility`` path remains ACL-less — a
    # documented parity gap kept separate from history reads.
    principals = acl_principals(user_id or "", group_ids)
    if principals:
        acl_placeholders = ", ".join(["%s"] * len(principals))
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
    # NULL arithmetic comparison that would silently hide it.
    clause = (
        "("
        f"{p}owner_id = %s"
        f" OR COALESCE({p}permission_mode, 0) % 10 >= 4"
        f" OR (COALESCE({p}permission_mode, 0) / 10 % 10 >= 4 "
        f"AND {p}group_id IS NOT NULL AND {group_clause})"
        f"{acl_clause})"
    )
    # The caller filter's namespace pin is applied alongside this
    # fragment (see ``list_memory_versions`` / ``get_memory_version``):
    # a NULL namespace in the filter never reaches the SQL layer —
    # non-root callers with an unresolved namespace fail closed before
    # execution, so the bind here is always a concrete value and
    # ``namespace = %s`` never degenerates to a NULL comparison.
    clause = f"{clause} AND {p}namespace = %s"
    params.append(namespace)
    excl = tuple(exclude_namespaces or ())
    if excl:
        placeholders = ", ".join(["%s"] * len(excl))
        clause = (
            f"{clause} AND ({p}namespace IS NULL "
            f"OR {p}namespace NOT IN ({placeholders}))"
        )
        params += list(excl)
    return clause, params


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
        placeholders = ", ".join(["%s"] * len(excl))
        excl_clause = f"({p}namespace IS NULL OR {p}namespace NOT IN ({placeholders}))"
        clause = f"({clause}) AND {excl_clause}" if clause else excl_clause
        return clause, params + list(excl)

    if visibility.scope == VisibilityScope.ROOT_BYPASS:
        if visibility.namespace is None:
            return _with_exclusions("", [])
        return _with_exclusions(f"{p}namespace = %s", [visibility.namespace])

    if visibility.namespace is None:
        return "1=0", []

    if visibility.scope == VisibilityScope.OWN_ONLY:
        return _with_exclusions(
            f"{p}owner_id = %s AND {p}namespace = %s",
            [visibility.user_id, visibility.namespace],
        )

    group_ids = list(visibility.group_ids)
    params: list[Any] = [visibility.user_id]
    if group_ids:
        placeholders = ", ".join(["%s"] * len(group_ids))
        group_clause = f"{p}group_id IN ({placeholders})"
        params += group_ids
    else:
        group_clause = "0=1"

    return _with_exclusions(
        "("
        f"{p}owner_id = %s"
        f" OR {p}federation_source IS NOT NULL"
        f" OR (MOD({p}permission_mode, 10) >= 4)"
        f" OR (MOD(FLOOR(COALESCE({p}permission_mode, 0) / 10), 10) >= 4"
        f" AND {p}group_id IS NOT NULL AND {group_clause})"
        f") AND {p}namespace = %s",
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
        await cursor.execute(f"ALTER TABLE {table} MODIFY COLUMN {column} {definition}")


async def _ensure_embedding_column_dim(
    conn: Any,
    *,
    table: str,
    column: str,
    embedding_dim: int,
    label: str,
) -> None:
    """M8 startup check: the live VECTOR column must match the configured width.

    An empty column is retyped in place (the same posture Postgres takes in
    ``_ensure_postgres_embedding_shape``); a populated one raises so startup
    fails loudly instead of running searches and writes against a column that
    cannot hold the configured embedder's output.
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
    raise RuntimeError(
        f"{label} is {current} but MNEMOS_EMBEDDING_DIM={int(embedding_dim)}; refusing to "
        "resize a populated column. Re-embed or clear embeddings before changing dims."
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
    created_at        TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at        TIMESTAMP(6) NULL,
    PRIMARY KEY (id),
    INDEX idx_session_messages_session (session_id),
    CONSTRAINT fk_session_messages_session FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""

_DDL_SESSION_MEMORY_INJECTIONS = """\
CREATE TABLE IF NOT EXISTS session_memory_injections (
    id          VARCHAR(64) NOT NULL,
    session_id  VARCHAR(64) NOT NULL,
    memory_id   VARCHAR(64) NOT NULL,
    injected_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    deleted_at  TIMESTAMP(6) NULL,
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


def _init_ddls(embedding_dim: int) -> list[str]:
    """Render the inline schema with the configured vector width."""
    vector_column = _VECTOR_COLUMN_TEMPLATE.format(embedding_dim=int(embedding_dim))
    return [ddl.replace("{vector_column}", vector_column) for ddl in _INIT_DDLS]


_INIT_DDLS = [
    _DDL_MEMORIES,
    _DDL_MEMORY_TAGS,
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
]


async def _ensure_mysql_federation_journal(conn: Any, *, separate_embeddings: bool = False) -> None:
    """Provision the federation journal tables and triggers inline.

    MySQL nodes replay 0062 then 0068 (the narrowed update trigger); MariaDB
    nodes (``separate_embeddings=True``) keep vectors in the
    ``memory_embeddings`` join table, so ``memories`` has no ``embedding``
    column and the final trigger shape comes from
    ``migrations_mariadb/0072`` with that one comparison removed -- applied
    here together with the ``event_kind`` column/index and the shared
    ``memory_embeddings`` trigger helper.

    Every statement is replay-safe (``IF NOT EXISTS`` / ``DROP TRIGGER IF
    EXISTS``). The inline 0072 ALTER uses MariaDB's ``ADD COLUMN IF NOT
    EXISTS`` (supported since 10.1.5), so replaying it on an
    already-provisioned node is a no-op rather than a swallowed error.
    """
    directory = Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_mysql"
    sql = (directory / "0062_federation_journal.sql").read_text()
    if separate_embeddings:
        # MariaDB validates trigger bodies when they are created, so the 0062
        # update trigger must not mention a column memories does not have.
        sql = sql.replace(" OR NOT (OLD.embedding <=> NEW.embedding)", "")
        # MariaDB applies migrations_mysql/0072 only through this provisioning
        # path (the ordered MariaDB runner ships 0074 instead), so the
        # event_kind column and its index must be created inline -- before the
        # triggers below that read and write them. The full 0072 shape (all
        # three triggers) is applied so the journal carries one consistent
        # event_kind on every write path; the ALTER inside 0072 is dropped
        # here because it was just applied inline, and the embedding comparison
        # is removed (memories has no such column on MariaDB). IF NOT EXISTS
        # makes replay safe on MariaDB (supported since 10.1.5) without
        # swallowing 1060/1061.
        sql += (
            "ALTER TABLE federation_changes ADD COLUMN IF NOT EXISTS event_kind VARCHAR(16) DEFAULT 'content';\n"
            "CREATE INDEX IF NOT EXISTS idx_fed_changes_memory_event ON federation_changes(memory_id, event_id);\n"
        )
        metadata_only = (
            Path(__file__).resolve().parents[1] / "db_migrations" / "migrations_mariadb"
            / "0072_federation_journal_metadata_only.sql"
        ).read_text()
        metadata_only = metadata_only.replace(
            "ALTER TABLE federation_changes ADD COLUMN event_kind VARCHAR(16) DEFAULT 'content';\n", ""
        )
        metadata_only = metadata_only.replace(" OR NOT (OLD.embedding <=> NEW.embedding)", "")
        # The 0072 column list includes embedding (it fires on vector writes
        # on MySQL); MariaDB has no such column, so drop it from the scope.
        metadata_only = metadata_only.replace(",embedding,", ",")
        sql += metadata_only
    else:
        # F-4: 0068 re-creates fed_journal_update with the narrowed predicate
        # (no subcategory/updated/source_*). It is replayed here, after 0062,
        # rather than relying on an ordered migration runner -- this
        # provisioning path is the one every MySQL/MariaDB node actually takes.
        narrowed = (directory / "0068_federation_journal_narrow_trigger.sql").read_text()
        sql += narrowed
    if separate_embeddings:
        sql += (directory.parent / "mariadb_helpers" / "federation_journal_mariadb_embeddings.sql").read_text()
    async with conn.cursor() as cursor:
        for statement in _split_mysql_statements(sql):
            statement = _strip_leading_comments(statement)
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
        try:
            yield self
        except BaseException:
            async with self._conn.cursor() as cursor:
                await cursor.execute(f"ROLLBACK TO SAVEPOINT {name}")
                await cursor.execute(f"RELEASE SAVEPOINT {name}")
            raise
        else:
            async with self._conn.cursor() as cursor:
                await cursor.execute(f"RELEASE SAVEPOINT {name}")


def _mysql_tx(tx: Transaction) -> _MysqlTransaction:
    if not isinstance(tx, _MysqlTransaction):
        raise TypeError("MySQL repositories require a _MysqlTransaction")
    return tx


# ── Memory repository ─────────────────────────────────────────────────────────


class MysqlMemoryRepository(HotSearchMixin, MemoryRepository):
    """MySQL 9.0+ implementation of the MNEMOS memory repository.

    Vector search uses ``VEC_DISTANCE_COSINE`` (MySQL 9.0) and requires
    a ``VECTOR(n)`` column on the ``memories`` table.  FTS uses MySQL's
    built-in ``FULLTEXT INDEX`` with ``MATCH … AGAINST … IN BOOLEAN MODE``.
    """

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
                return "INSERT 0 1" if cursor.rowcount else "INSERT 0 0"
        except Exception as exc:
            if _is_unique_violation(exc):
                return "INSERT 0 0"
            raise

    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, content, category, subcategory, metadata, quality_rating,
                       compressed_content, verbatim_content, owner_id, namespace,
                       permission_mode, source_model, source_provider, source_session,
                       source_agent, group_id, created, updated, archived_at, deleted_at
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

    async def set_suppress_version_snapshot(self, tx: Transaction) -> None:
        # MySQL schema has no version-snapshot trigger; suppression is implicit.
        return None

    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        if not memory_ids:
            return []
        conn = tx.conn
        async with conn.cursor() as cursor:
            placeholders = ", ".join(["%s"] * len(memory_ids))
            await cursor.execute(
                f"SELECT id FROM memories WHERE id IN ({placeholders}) AND deleted_at IS NULL",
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
                f"SELECT id FROM memories WHERE id IN ({placeholders}) AND deleted_at IS NULL",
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
                       m.recall_count, m.last_recalled_at, m.consolidated_into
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
    ) -> Row | None:
        conn = tx.conn
        vis_clause, vis_params = _render_visibility(visibility, table_alias="m")
        where = ["m.id = %s", "m.deleted_at IS NULL"]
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
                       m.recall_count, m.last_recalled_at
                  FROM memories m
                 WHERE {" AND ".join(where)}
                """,
                params,
            )
            return await _fetchone_dict(cursor)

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
            "namespace",
            "updated",
        }
    )

    async def update_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        fields: dict[str, Any],
    ) -> Row | None:
        if not fields:
            return await self.get_memory(tx, memory_id, visibility=visibility)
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
                return await self.get_memory(tx, memory_id, visibility=visibility)
        set_cols = ", ".join(f"{col} = %s" for col in safe_fields)
        set_vals = list(safe_fields.values())
        if "updated" in fields and fields.get("updated") is not None:
            set_cols = f"{set_cols}, updated = %s" if set_cols else "updated = %s"
            set_vals.append(fields["updated"])
        else:
            set_cols = f"{set_cols}, updated = NOW(6)" if set_cols else "updated = NOW(6)"

        async with conn.cursor() as cursor:
            await cursor.execute(
                f"UPDATE memories m SET {set_cols} WHERE {' AND '.join(where)}",
                set_vals + params,
            )
            if not cursor.rowcount:
                return None
        return await self.get_memory(tx, memory_id, visibility=visibility)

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
        row = await self.get_memory(tx, memory_id, visibility=visibility)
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
        row = await self.get_memory(tx, memory_id, visibility=visibility)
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
                f"UPDATE memories m SET deleted_at = NOW(6) WHERE {' AND '.join(where)}",
                params,
            )
        return row if cursor.rowcount else None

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
                     WHERE {" AND ".join(where)}
                     ORDER BY rank_score ASC
                     LIMIT %s
                    """,
                    vec_params,
                )
                rows = await _fetch_all_dicts(cursor)
        except Exception as exc:
            if _is_vec_distance_unsupported(exc):
                # MySQL Community Edition lacks VEC_DISTANCE_COSINE; fall back to
                # Python-side cosine computation.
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
            key = (
                (lambda row: _boosted_rank_supersession_sort_key(row, today=today, recency_weight=weight))
                if boost_recency
                else _rank_score_sort_key
            )
            return heapq.nsmallest(limit, [*previous, *rows], key=key)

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
                           m.recall_count, m.last_recalled_at, m.consolidated_into,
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
        where = [
            "m.deleted_at IS NULL",
            "MATCH (m.content) AGAINST (%s IN BOOLEAN MODE)",
        ]
        params: list[Any] = [query]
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
                       MATCH (m.content) AGAINST (%s IN BOOLEAN MODE) AS rank_score
                  FROM memories m
                 WHERE {" AND ".join(where)}
                 ORDER BY rank_score DESC, m.id ASC
                 LIMIT %s
                """,
                [query] + params + [limit],
            )
            return await _fetch_all_dicts(cursor)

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
        return [{"id": row["id"], "content": row["content"], "namespace": row["namespace"]} for row in rows]

    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: UserContext) -> None:
        # Mirror the Oracle backend: re-create the READABLE filter from the
        # user context and delegate to get_memory (which applies _render_visibility).
        from mnemos.core.security import is_root

        namespace = None if is_root(user) else user.namespace
        visibility = VisibilityFilter.for_read(user, namespace=namespace)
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
        # Simplified vs the Postgres recursive-CTE walk, matching the Oracle
        # backend: latest N versions on this branch, version_num DESC. Caller-side
        # assert_memory_readable enforces handler-level visibility.
        _ = user
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, memory_id, version_num, content, commit_hash,
                       parent_version_id, branch, snapshot_at, snapshot_by,
                       change_type, category, subcategory, owner_id, namespace
                  FROM memory_versions
                 WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL
                 ORDER BY version_num DESC
                 LIMIT %s
                """,
                (memory_id, branch, limit),
            )
            return await _fetch_all_dicts(cursor)

    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: UserContext,
    ) -> tuple[Row | None, Row | None]:
        _ = user
        conn = tx.conn
        sql = (
            "SELECT content, version_num FROM memory_versions "
            "WHERE memory_id = %s AND commit_hash = %s AND deleted_at IS NULL"
        )
        async with conn.cursor() as cursor:
            await cursor.execute(sql, (memory_id, commit_a))
            row_a = await _fetchone_dict(cursor)
            await cursor.execute(sql, (memory_id, commit_b))
            row_b = await _fetchone_dict(cursor)
            return row_a, row_b

    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: UserContext,
    ) -> Row | None:
        _ = user
        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT commit_hash, version_num, branch, category, subcategory,
                       content, change_type, snapshot_at, snapshot_by
                  FROM memory_versions
                 WHERE memory_id = %s AND commit_hash = %s AND deleted_at IS NULL
                """,
                (memory_id, commit_hash),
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
        # first). Same simplification as fetch_memory_log on this
        # backend: return the branch rows and rely on the
        # higher-level assert_memory_readable gate; per-version rows
        # carry the same owner/namespace as the live memory.
        from mnemos.core.security import is_root

        conn = tx.conn
        if is_root(user):
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT version_num, snapshot_at, snapshot_by, change_type,
                           content, branch, commit_hash, owner_id, namespace,
                           permission_mode, group_id
                      FROM memory_versions
                     WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL
                     ORDER BY version_num ASC
                    """,
                    (memory_id, branch),
                )
                return await _fetch_all_dicts(cursor)
        vis_clause, vis_params = _version_where_nonroot(user)
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT version_num, snapshot_at, snapshot_by, change_type,
                       content, branch, commit_hash, owner_id, namespace,
                       permission_mode, group_id
                  FROM memory_versions
                 WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL
                """
                f"AND {vis_clause} AND namespace = %s "
                """
                 ORDER BY version_num ASC
                """,
                (memory_id, branch, *vis_params, user.namespace),
            )
            rows = await _fetch_all_dicts(cursor)
        return [row for row in rows if _snapshot_visible(row, user)]

    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        # NG2-MN-020: mirror of GET /v1/memories/{id}/versions/{n}.
        from mnemos.core.security import is_root

        conn = tx.conn
        if is_root(user):
            async with conn.cursor() as cursor:
                await cursor.execute(
                    """
                    SELECT id, memory_id, version_num, content, category,
                           subcategory, metadata, verbatim_content, owner_id,
                           namespace, permission_mode, source_model,
                           source_provider, source_session, source_agent,
                           snapshot_at, snapshot_by, change_type, commit_hash,
                           branch, group_id
                      FROM memory_versions
                     WHERE memory_id = %s AND version_num = %s AND branch = %s
                       AND deleted_at IS NULL
                    """,
                    (memory_id, version_num, branch),
                )
                return await _fetchone_dict(cursor)
        vis_clause, vis_params = _version_where_nonroot(user)
        async with conn.cursor() as cursor:
            await cursor.execute(
                """
                SELECT id, memory_id, version_num, content, category,
                       subcategory, metadata, verbatim_content, owner_id,
                       namespace, permission_mode, source_model,
                       source_provider, source_session, source_agent,
                       snapshot_at, snapshot_by, change_type, commit_hash,
                       branch, group_id
                  FROM memory_versions
                 WHERE memory_id = %s AND version_num = %s AND branch = %s
                   AND deleted_at IS NULL
                """
                f"AND {vis_clause} AND namespace = %s",
                (memory_id, version_num, branch, *vis_params, user.namespace),
            )
            row = await _fetchone_dict(cursor)
        if row is None or not _snapshot_visible(row, user):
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
        conn = tx.conn
        where = ["deleted_at IS NULL"]
        params: list[Any] = []
        if not include_secrets:
            where.append("(namespace IS NULL OR namespace <> %s)")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            where.append("owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            where.append("namespace = %s")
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
            "metadata, verbatim_content, archived_at, consolidated_into, FROM_VECTOR(embedding) AS embedding "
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
    ) -> set[str]:
        ids = list(memory_ids)
        if not ids:
            return set()
        conn = tx.conn
        placeholders = ", ".join(["%s"] * len(ids))
        conditions = [f"id IN ({placeholders})", "deleted_at IS NULL"]
        params: list[Any] = list(ids)
        if effective_owner:
            conditions.append("owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = %s")
            params.append(effective_ns)
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> %s)")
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
        conn = tx.conn
        conditions: list[str] = []
        params: list[Any] = []
        if not include_secrets:
            conditions.append("(namespace IS NULL OR namespace <> %s)")
            params.append(VAULT_NAMESPACE)
        if effective_owner:
            conditions.append("owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = %s")
            params.append(effective_ns)
        if from_executed_at:
            conditions.append("executed_at >= %s")
            params.append(from_executed_at)
        if to_executed_at:
            conditions.append("executed_at <= %s")
            params.append(to_executed_at)
        if cursor_executed_at and cursor_id:
            conditions.append("(executed_at > %s OR (executed_at = %s AND id > %s))")
            params.extend([cursor_executed_at, cursor_executed_at, cursor_id])
        if export_as_of:
            conditions.append("executed_at <= %s")
            params.append(export_as_of)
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
            conditions.append("(namespace IS NULL OR namespace <> %s)")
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
            conditions.append("owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = %s")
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
            conditions.append("(namespace IS NULL OR namespace <> %s)")
            params.append(VAULT_NAMESPACE)
        placeholders = ", ".join(["%s"] * len(memory_ids))
        conditions.append(f"memory_id IN ({placeholders})")
        params.extend(memory_ids)
        if effective_owner:
            conditions.append("owner_id = %s")
            params.append(effective_owner)
        if effective_ns:
            conditions.append("namespace = %s")
            params.append(effective_ns)
        params.append(hard_limit + 1)

        conn = tx.conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "SELECT id, memory_id, version_num, content, category, "
                "subcategory, metadata, verbatim_content, owner_id, "
                "namespace, permission_mode, source_model, source_provider, "
                "source_session, source_agent, snapshot_at, snapshot_by, "
                "change_type, commit_hash, parent_version_id, branch, merge_parents "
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
            "snapshot_at, snapshot_by, change_type"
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
    ) -> str:
        # MySQL stores version JSON fields as JSON text; normalize Python
        # list/dict inputs internally so importers can pass backend-neutral
        # values just like they do for SQLite/Postgres/Oracle/Db2.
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
                        commit_hash, parent_version_id, branch, merge_parents
                    )
                    VALUES (
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, COALESCE(%s, 'default'), COALESCE(%s, 600),
                        %s, %s, %s, %s,
                        COALESCE(%s, CURRENT_TIMESTAMP(6)), %s, COALESCE(%s, 'create'),
                        %s, %s, COALESCE(%s, 'main'), %s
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
        cols = "version_num, snapshot_at, snapshot_by, change_type, content, branch"
        conn = tx.conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    "WHERE memory_id = %s AND branch = %s AND deleted_at IS NULL "
                    "ORDER BY version_num ASC",
                    (memory_id, branch),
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
            "snapshot_at, snapshot_by, change_type"
        )
        conn = tx.conn
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    "WHERE memory_id = %s AND version_num = %s AND branch = %s "
                    "AND deleted_at IS NULL",
                    (memory_id, version_num, branch),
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
        where = (
            "memory_id = %s AND version_num = %s AND branch = %s "
            "AND deleted_at IS NULL"
        )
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
        cols = "version_num, content"
        conn = tx.conn
        nums = list(version_nums)
        if not nums:
            return []
        if visibility.scope == VisibilityScope.ROOT_BYPASS:
            ph = ", ".join(["%s"] * len(nums))
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"SELECT {cols} FROM memory_versions "
                    f"WHERE memory_id = %s AND branch = %s "
                    f"AND version_num IN ({ph}) AND deleted_at IS NULL "
                    "ORDER BY version_num ASC",
                    (memory_id, branch, *nums),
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
        where = (
            "memory_id = %s AND branch = %s "
            f"AND version_num IN ({ph}) AND deleted_at IS NULL"
        )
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


class MysqlBranchRepository(BranchRepository):
    async def create_memory_branch(
        self,
        tx: Transaction,
        memory_id: str,
        name: str,
        from_commit: str | None,
        user: Any,
    ) -> dict[str, Any]:
        conn = tx.conn
        async with conn.cursor() as cursor:
            if self._is_root(user):
                await cursor.execute(
                    "SELECT 1 FROM memories WHERE id = %s",
                    (memory_id,),
                )
            else:
                await cursor.execute(
                    "SELECT 1 FROM memories WHERE id = %s AND owner_id = %s AND namespace = %s",
                    (memory_id, user.user_id, user.namespace),
                )
            live = await cursor.fetchone()
            if not live:
                return {"success": False, "error": f"Memory {memory_id} not found"}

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
                    "idempotent": existing["head_version_id"] != start["id"],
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
        if self._is_root(user):
            await cursor.execute(
                "SELECT id, commit_hash FROM memory_versions WHERE memory_id = %s AND commit_hash = %s",
                (memory_id, from_commit),
            )
        else:
            await cursor.execute(
                """
                SELECT id, commit_hash
                  FROM memory_versions
                 WHERE memory_id = %s
                   AND commit_hash = %s
                   AND (owner_id = %s OR MOD(permission_mode, 10) >= 4)
                   AND namespace = %s
                """,
                (memory_id, from_commit, user.user_id, user.namespace),
            )
        return await _fetchone_dict(cursor)

    async def _fetch_main_branch_start(self, cursor: Any, memory_id: str, user: Any) -> Row | None:
        if self._is_root(user):
            await cursor.execute(
                """
                SELECT mv.id, mv.commit_hash
                  FROM memory_versions mv
                  INNER JOIN memory_branches mb
                          ON mb.memory_id = mv.memory_id
                         AND mb.head_version_id = mv.id
                 WHERE mv.memory_id = %s
                   AND mb.name = 'main'
                """,
                (memory_id,),
            )
        else:
            await cursor.execute(
                """
                SELECT mv.id, mv.commit_hash
                  FROM memory_versions mv
                  INNER JOIN memory_branches mb
                          ON mb.memory_id = mv.memory_id
                         AND mb.head_version_id = mv.id
                 WHERE mv.memory_id = %s
                   AND mb.name = 'main'
                   AND (mv.owner_id = %s OR MOD(mv.permission_mode, 10) >= 4)
                   AND mv.namespace = %s
                """,
                (memory_id, user.user_id, user.namespace),
            )
        return await _fetchone_dict(cursor)

    async def _fetch_existing_branch(
        self,
        cursor: Any,
        memory_id: str,
        name: str,
        user: Any,
    ) -> Row | None:
        if self._is_root(user):
            await cursor.execute(
                """
                SELECT mb.head_version_id, mv.commit_hash
                  FROM memory_branches mb
                  INNER JOIN memory_versions mv
                          ON mv.id = mb.head_version_id
                         AND mv.memory_id = mb.memory_id
                 WHERE mb.memory_id = %s
                   AND mb.name = %s
                """,
                (memory_id, name),
            )
        else:
            await cursor.execute(
                """
                SELECT mb.head_version_id, mv.commit_hash
                  FROM memory_branches mb
                  INNER JOIN memory_versions mv
                          ON mv.id = mb.head_version_id
                         AND mv.memory_id = mb.memory_id
                         AND (mv.owner_id = %s OR MOD(mv.permission_mode, 10) >= 4)
                         AND mv.namespace = %s
                 WHERE mb.memory_id = %s
                   AND mb.name = %s
                """,
                (user.user_id, user.namespace, memory_id, name),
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
        conditions = ["deleted_at IS NULL", f"memory_id IN ({', '.join(['%s'] * len(memory_ids))})"]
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
                ON DUPLICATE KEY UPDATE head_version_id = VALUES(head_version_id)
                """,
                (memory_id, branch, head_version_id),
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
            where.append("owner_id = %s")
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
        async with conn.cursor() as cursor:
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
                           SHA2(COALESCE(content, ''), 256),
                           owner_id, namespace,
                           %s, CURRENT_TIMESTAMP, 'admin_purge', %s, JSON_OBJECT('operation', 'morpheus.rollback', 'run_id', %s)
                      FROM memories
                     WHERE id = %s
                       AND provenance = 'morpheus_local'
                       AND deleted_at IS NULL
                    """,
                    (
                        str(requested_by),
                        f"MORPHEUS rollback {run_id}",
                        run_id,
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
        for cluster in clusters:
            member_ids = [str(mid) for mid in cluster.get("member_memory_ids", []) if mid]
            if len(member_ids) < min_size:
                continue
            placeholders = ",".join("%s" for _ in member_ids)
            async with conn.cursor() as cursor:
                await cursor.execute(
                    f"""
                    SELECT id, recall_count, created, permission_mode,
                           consolidated_into, morpheus_run_id, metadata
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
            for row in rows:
                member_id = str(row[0])
                if member_id == canonical_id:
                    continue
                async with conn.cursor() as cursor:
                    await cursor.execute(
                        """
                        UPDATE memories
                           SET consolidated_into = %s, consolidated_at = NOW(6),
                               permission_mode = %s, morpheus_run_id = %s,
                               metadata = CASE
                                   WHEN JSON_CONTAINS_PATH(
                                       COALESCE(metadata, JSON_OBJECT()), 'one', %s)
                                   THEN COALESCE(metadata, JSON_OBJECT())
                                   ELSE JSON_SET(
                                       COALESCE(metadata, JSON_OBJECT()), %s,
                                       %s)
                               END
                         WHERE id = %s AND deleted_at IS NULL AND archived_at IS NULL
                           AND consolidated_into IS NULL AND morpheus_run_id IS NULL
                           AND (%s IS NULL OR namespace = %s)
                        """,
                        (
                            canonical_id,
                            int(consolidated_permission_mode),
                            run_id,
                            audit_path,
                            audit_path,
                            int(row[3] or 0),
                            member_id,
                            namespace,
                            namespace,
                        ),
                    )
                    cluster_count += int(cursor.rowcount or 0)
            if cluster_count:
                memories_consolidated += cluster_count
                clusters_consolidated += 1
        await self.update_counters(
            tx,
            run_id,
            memories_consolidated=memories_consolidated,
            clusters_consolidated=clusters_consolidated,
        )
        return MorpheusConsolidationResult(memories_consolidated, clusters_consolidated)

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


class MysqlFederationRepository(FederationRepository):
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
    }

    @staticmethod
    def _peer_row(row: Row | None) -> Row | None:
        if row is None:
            return None
        out = dict(row)
        out["enabled"] = bool(out.get("enabled"))
        out["copy_embeddings"] = bool(out.get("copy_embeddings", False))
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
    ) -> Row:
        peer_id = str(uuid.uuid4())
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                INSERT INTO federation_peers
                  (id, name, base_url, auth_token, api_key, namespace_filter,
                   category_filter, enabled, sync_interval_secs, compat_mode,
                   created, updated)
                VALUES
                  (%s, %s, %s, %s, %s, {json_bind},
                   {json_bind}, %s, %s, %s,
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
            elif col == "enabled":
                assignments.append("enabled = %s")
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

    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        async with tx.conn.cursor() as cursor:
            await cursor.execute("DELETE FROM federation_peers WHERE id = %s", (peer_id,))
            return int(cursor.rowcount or 0) > 0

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

    async def compact_journal(self, tx, *, older_than_days: int = 30) -> int:
        from mnemos.persistence.federation_journal import compact

        return await compact(tx, older_than_days=older_than_days)

    async def _legacy_get_feed_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        namespaces: Sequence[str],
        categories: Sequence[str],
    ) -> Row | None:
        where = [_eligibility.eligible_for_federation("m"), "m.id = %s"]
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
                       COALESCE(copy_embeddings, 0) AS copy_embeddings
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
                "SELECT id AS id, content AS content, metadata AS metadata "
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
                   AND {_eligibility.eligible_for_federation("m")}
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
                "SELECT federation_remote_updated, deleted_at FROM memories WHERE id = %s",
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
                   AND federation_source = %s
                   AND (deleted_at IS NOT NULL
                        OR archived_at IS NOT NULL
                        OR consolidated_into IS NOT NULL)
                """,
                (
                    content,
                    verbatim_content,
                    category,
                    subcategory,
                    metadata_json,
                    namespace,
                    local_id,
                    peer_name,
                ),
            )
            return int(getattr(cursor, "rowcount", 0) or 0) > 0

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
                       %s, CURRENT_TIMESTAMP(6), %s)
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
                       updated = %s
                 WHERE id = %s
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
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                UPDATE memories AS target
                  JOIN memories AS canonical ON canonical.id = %s AND canonical.deleted_at IS NULL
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
                   AND target.deleted_at IS NULL
                   AND (target.consolidated_into IS NULL OR target.consolidated_into <> %s)
                """.format(json_metadata=self._JSON_METADATA_EXPR.replace("metadata", "target.metadata")),
                (
                    local_canonical_id,
                    local_canonical_id,
                    consolidated_at,
                    remote_id,
                    canonical_remote_id,
                    peer_name,
                    local_id,
                    local_canonical_id,
                ),
            )
            return int(cursor.rowcount or 0) > 0

    async def delete_federated_memory(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        # A withdrawal owns the replica's whole lifecycle: deleting a row this
        # node already soft-deleted is idempotent, and leaving it behind meant a
        # ghost row that only SQLite did not have.
        local_id = f"fed:{peer_name}:{memory_id}"
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                """
                DELETE FROM memories
                 WHERE id IN (%s, %s)
                   AND federation_source = %s
                """,
                (memory_id, local_id, peer_name),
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
                       frs.withdrawn AS withdrawn
                  FROM memories m
                  LEFT JOIN federation_receive_state frs
                    ON frs.peer_name = m.federation_source
                   AND frs.remote_id = SUBSTRING(m.id, CHAR_LENGTH(m.federation_source) + 6)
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

    async def release_federation_consolidation_targets(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
    ) -> int:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(
                "UPDATE memories SET consolidated_into = NULL, consolidated_at = NULL "
                "WHERE consolidated_into = %s AND federation_source = %s",
                (local_id, peer_name),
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
        where = [_eligibility.eligible_for_federation("m")]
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
        where = [_eligibility.eligible_for_federation_export("m")]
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
        where = [_eligibility.eligible_for_federation("m")]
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
        where = [_eligibility.eligible_for_federation("m")]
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
        where = [_eligibility.eligible_for_federation("")]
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


class MysqlBackend:  # P14: PersistenceBackend is now a Union type alias; align with SqliteBackend/OracleBackend/Db2Backend/PostgresBackend bare-class pattern
    """MySQL 9.0+ persistence facade backed by an aiomysql connection pool.

    Core memory, FTS, VECTOR search, and state key-value surfaces are
    implemented.
    All other repository surfaces (KG triples, versioning, compression,
    federation) are stubbed - ``NotImplementedError`` is raised at call time.
    Webhooks are currently unsupported; callers should use ``supports_webhooks``
    before dispatching.

    The pool is managed externally (via ``create_mysql_pool``); callers
    must call ``await backend.close()`` at shutdown to drain the pool.
    """

    supports_listen_notify = False
    supports_advisory_locks = False
    supports_row_level_security = False
    supports_pgvector = False
    supports_mysql_vector = True  # MySQL 9.0 native VECTOR
    supports_webhooks = False
    supports_nats_dispatch_log = True  # backed by MysqlNatsDispatchLogRepository, see .nats_dispatch_log
    # F-3: the local-embed queue (the durable backfill for pulled rows that
    # arrived without a vector).  MySQL implements the queue predicate
    # against the inline memories.embedding column.
    supports_federation_local_embed = True
    _supports_core_persistence = True
    _supports_oauth_persistence = True
    # (table, column) the M8 startup dimension check inspects. MySQL keeps
    # embeddings inline on memories; MariaDB overrides this to its join table.
    _embedding_column_target = ("memories", "embedding")

    def __init__(self, pool: Any, settings: Any) -> None:
        self._pool = pool
        self._settings = settings
        self._closed = False
        self._memories_repo = MysqlMemoryRepository()
        try:
            self._memories_repo._expected_embedding_dim = int(
                getattr(settings.database, "embedding_dim", _DEFAULT_EMBEDDING_DIM)
            )
        except (AttributeError, TypeError, ValueError):
            self._memories_repo._expected_embedding_dim = _DEFAULT_EMBEDDING_DIM
        self._kg_triples_repo = MysqlKGRepository()
        self._memory_versions_repo = MysqlVersionRepository()
        self._memory_branches_repo = MysqlBranchRepository()
        self._compression_repo = MysqlCompressionRepository()
        self._compression_queue_repo = MysqlCompressionQueueRepository()
        self._morpheus_repo = MysqlMorpheusRepository()
        self._webhooks_repo = MysqlWebhookRepository()
        self._nats_dispatch_log_repo = MysqlNatsDispatchLogRepository()
        self._consultations_audit_repo = MysqlConsultationAuditRepository()
        self._model_registry_repo = MysqlModelRegistryRepository()
        self._federation_repo = MysqlFederationRepository()
        self._state_kv_repo = MysqlStateRepository()
        self._oauth_repo = MysqlOAuthRepository()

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
        """
        return resolve_embedding_dim(self._settings)

    @property
    def capabilities(self) -> set[str]:
        return {CORE_CAPABILITY, STATE_CAPABILITY, FEDERATION_CAPABILITY, "oauth"}

    @property
    def audit_chain(self) -> Any | None:
        """No audit-chain implementation on the MySQL family yet.

        ``None`` is the documented contract for a backend that has not
        shipped the audit-chain rows -- callers treat it as
        ``MNEMOS_AUDIT_CHAIN=off``, and federation already guards with
        ``backend.audit_chain is not None``.

        The property has to exist for that guard to work. The backends are
        bare classes rather than subclasses of the ABC that declares it, so
        SqliteBackend / PostgresBackend / OracleBackend each define their
        own; Db2Backend inherits OracleBackend's. MysqlBackend defined
        neither, so the guard raised

          AttributeError: 'MariadbBackend' object has no attribute 'audit_chain'

        and every federation sync that applied a mutation failed with HTTP
        503. Measured on a live MariaDB host: it could pull nothing at all.
        """
        return None

    @property
    def capability_details(self) -> set[str]:
        return {*MYSQL_CAPABILITY_DETAILS, KG_CAPABILITY, STATE_DETAIL_CAPABILITY, "oauth"}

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
    def consultations_audit(self) -> ConsultationAuditRepository:
        return self._consultations_audit_repo

    @property
    def model_registry(self) -> ModelRegistryRepository:
        # Phase 2: raises ModelRegistryNotSupported("mysql") on every call.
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

    async def open(self) -> None:
        """Validate pool connectivity and apply UTC + init DDL.

        Runs ``SET time_zone = '+00:00'`` and creates the inline schema tables
        if they do not exist (idempotent).
        """
        if self._closed or self._pool is None:
            return
        try:
            async with self._pool.acquire() as conn:
                async with conn.cursor() as cursor:
                    await cursor.execute("SET time_zone = '+00:00'")
                    await cursor.execute("SELECT 1")
                    embedding_dim = self._resolve_embedding_dim()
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
                await _ensure_mysql_federation_journal(conn)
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
                await _ensure_mysql_columns(
                    conn,
                    "federation_peers",
                    {
                        "auth_token": "auth_token TEXT",
                        "api_key": "api_key TEXT",
                        "namespace_filter": "namespace_filter JSON",
                        "category_filter": "category_filter JSON",
                        "sync_interval_secs": "sync_interval_secs INT NOT NULL DEFAULT 300",
                        "last_sync_cursor": "last_sync_cursor TEXT",
                        "cursor_updated": "cursor_updated TEXT",
                        "last_error": "last_error TEXT",
                        "last_error_at": "last_error_at TIMESTAMP(6) NULL",
                        "total_pulled": "total_pulled INT NOT NULL DEFAULT 0",
                        "compat_mode": "compat_mode VARCHAR(32) NOT NULL DEFAULT 'strict'",
                        "peer_mnemos_version": "peer_mnemos_version VARCHAR(128)",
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
                        "peer_embed_model": "peer_embed_model VARCHAR(256) NULL",
                        "peer_embed_dim": "peer_embed_dim INT NULL",
                        "embedding_status": "embedding_status TEXT NULL",
                    },
                )
                await _ensure_mysql_columns(
                    conn,
                    "federation_sync_log",
                    {
                        "direction": "direction VARCHAR(16) NOT NULL DEFAULT 'pull'",
                        "status": "status VARCHAR(32) NOT NULL DEFAULT 'started'",
                        "started_at": "started_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)",
                        "finished_at": "finished_at TIMESTAMP(6) NULL",
                        "memories_pulled": "memories_pulled INT NOT NULL DEFAULT 0",
                        "memories_new": "memories_new INT NOT NULL DEFAULT 0",
                        "memories_updated": "memories_updated INT NOT NULL DEFAULT 0",
                        "records_seen": "records_seen INT NOT NULL DEFAULT 0",
                        "records_written": "records_written INT NOT NULL DEFAULT 0",
                        "cursor_before": "cursor_before TEXT",
                        "cursor_after": "cursor_after TEXT",
                    },
                )
                await conn.commit()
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
