"""Runtime schema provisioning for MNEMOS persistence backends.

These helpers are DSN-aware: they run through the backend's configured pool
instead of the host-only installer ``sudo -u postgres psql`` path.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import logging
import os
import re
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

from mnemos.core.config import db2_vector_indexing_override, embedding_dim_env
from mnemos.db_migrations import postgres_bootstrap_paths, postgres_replay_sql
from mnemos.persistence import _epimone_path  # noqa: F401
from mnemos.persistence.vector_tuning import hnsw_index_options_fragment
from epimone.migrate import split_migration_sql  # noqa: E402

_LOG = logging.getLogger(__name__)
_REPO_ROOT = Path(__file__).resolve().parents[2]
_DB_DIR = _REPO_ROOT / "mnemos" / "db_migrations"
_POSTGRES_OAUTH_MIGRATION = _DB_DIR / "migrations_v5_4_0_mcp_oauth.sql"


# Stable signed-int64 advisory lock key for the schema-migration critical
# section. Every worker process that boots MNEMOS against a Postgres
# backend races on this same fixed key -- a hash of the well-known
# string ``"mnemos_schema_migration"`` -- so only one worker actually
# applies migrations at a time; the others block until the lock is
# released, then either see the schema already at the target state
# (most DDL is idempotent via IF NOT EXISTS + the benign-replay guard)
# or safely re-run (the statements ARE safe to run sequentially -- just
# not concurrently; see round-97 P1 migration race).
#
# Lock scope: SESSION-scoped (``pg_advisory_lock`` / ``pg_advisory_unlock``)
# -- NOT transaction-scoped (``pg_advisory_xact_lock``). Several
# migrations in the runtime set use ``CREATE INDEX CONCURRENTLY`` and
# ``DROP INDEX CONCURRENTLY``, which Postgres refuses to run inside a
# transaction block (mnemos/db_migrations/
# migrations_v4_2_deletion_requests_soft_delete_columns.sql:56,
# mnemos/db_migrations/migrations_v4_2_document_import_chunk_idempotency.sql).
# The runner also tracks its own per-statement BEGIN/COMMIT/ROLLBACK
# state so the migrations cannot be wrapped in one outer transaction
# either.
_POSTGRES_SCHEMA_LOCK_KEY: int = (
    int.from_bytes(hashlib.sha256(b"mnemos_schema_migration").digest()[:8], "big", signed=False) & 0x7FFFFFFFFFFFFFFF
)

_POSTGRES_NUMBERED_DIR = _DB_DIR / "migrations"
_ORACLE_MIGRATIONS_DIR = _DB_DIR / "migrations_oracle"
_DB2_MIGRATIONS_DIR = _DB_DIR / "migrations_db2"

_EARLIER_JOURNAL_MIGRATIONS = {
    "0062_federation_journal.sql",
    "0064_federation_journal_dialects.sql",
    "0068_federation_journal_narrow_trigger.sql",
    "0072_federation_journal_metadata_only.sql",
}

_PG_DUPLICATE_STATES = {"42710", "42P07", "42701"}
_PG_UNDEFINED_STATES = {"42704", "42P01"}
# SQLSTATEs that are benign on (re)provisioning: object/column already exists
# (42710/42P07/42701/42711) and 01550 = SQL0605W "index not created because a
# matching index already exists" (e.g. an explicit CREATE INDEX that duplicates
# the index a UNIQUE/PK constraint already created). Warnings, not failures.
#
# 23505 (unique_violation) used to be in this set on Db2 (and previously
# on Postgres via _PG_DUPLICATE_STATES) because a static seed INSERT was
# replayed on every startup with no migration ledger. That blanket
# suppression also masked genuine uniqueness failures from CREATE INDEX
# and ALTER TABLE ADD CONSTRAINT. The fix in
# ``_is_benign_{postgres,oracle,db2}_error`` now matches 23505 ONLY
# against INSERT INTO <seed_table> statements; constraint / index
# uniqueness failures surface as hard migration failures again.
_DB2_BENIGN_STATES = {"42710", "42P07", "42701", "42711", "01550"}
_DB2_VECTOR_INDEX_BENIGN_CODES = {"42601", "56098", "SQL0104N", "SQL0270N"}


def _is_db2_deadlock_or_timeout(exc: Exception) -> bool:
    """Return True when the exception is a Db2 SQL0911N (deadlock/timeout).

    Db2 raises SQL0911N with SQLSTATE 40001 on deadlock or lock timeout.
    This is NOT benign for a single statement (it means the transaction
    was rolled back server-side), but the whole migration file can be
    retried safely from statement 1 after a rollback.

    Check structured attributes first (sqlstate/pgcode), then fall back to
    string matching only for SQL0911N (the Db2 error code, which is specific
    enough to avoid false positives).
    """
    # Check structured SQLSTATE attribute first
    state = getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", "")
    if state == "40001":
        return True
    # Fall back to string matching for SQL0911N only (not bare '40001' which
    # could appear in other contexts)
    text = str(exc)
    return "SQL0911N" in text


def resolve_embedding_dim(settings: Any | None = None) -> int:
    """Resolve the embedding dimension used for schema DDL."""
    try:
        raw = getattr(getattr(settings, "database", None), "embedding_dim")
    except AttributeError:
        raw = None
    if raw is None:
        return embedding_dim_env()
    try:
        return int(raw)
    except (TypeError, ValueError):
        return embedding_dim_env()


class EmbeddingDimMismatch(RuntimeError):
    """A live embedding column width disagrees with the configured width.

    Subclass of :class:`RuntimeError` so every existing ``except
    RuntimeError`` caller keeps working. The structured fields the review
    asked for — ``configured_dim``, ``column_dim``, ``engine`` and
    ``code='embedding_dim_mismatch'`` — are real attributes on the instance,
    not only fragments of the message. The message itself never carries a
    DSN, a password or a host: it names only the engine, the two widths and
    the configuration variable.
    """

    code = "embedding_dim_mismatch"

    def __init__(
        self,
        message: str,
        *,
        configured_dim: int | None,
        column_dim: int | None,
        engine: str,
    ) -> None:
        super().__init__(message)
        self.configured_dim = configured_dim
        self.column_dim = column_dim
        self.engine = engine


def embedding_dimension_mismatch(
    configured: int | None,
    column: Any,
    label: str = "memories.embedding",
) -> str | None:
    """Return one operator-facing message when a stored column outgrew the config.

    The startup dimension check (M8) compares three numbers: the configured
    ``MNEMOS_EMBEDDING_DIM`` (settings), the live ``memories.embedding`` column
    width, and the embedder's discovered output width. This helper owns the
    config-vs-column half so every backend reports it identically, instead of
    each one growing its own wording (and its own silent path).

    ``column`` is whatever the backend could read: an ``int`` width, a backend
    type string (``"vector(1024)"``, ``"VECTOR(1024, FLOAT32)"``, ``"VECTOR(768)"``,
    ``"float[768]"``) or ``None`` when it could not be determined. The caller
    passes ``None`` for "unknown" and gets no message — a probe that failed is
    not evidence of a mismatch, and refusing startup on an unreadable catalog
    would take a healthy node down for a permissions quirk.

    An unknown config (``None``) still yields a message: the column is then
    sized by something other than the running configuration, which is exactly
    the silent drift the check exists to catch.

    The structured companion :func:`embedding_dimension_mismatch_attributes`
    carries the same finding as machine-readable fields for callers that log
    or route the error (``configured_dim``, ``column_dim``, ``engine``,
    ``code='embedding_dim_mismatch'``).
    """
    width = _column_embed_dim(column)
    if width is None:
        return None
    if configured is None:
        return (
            f"{label} is sized for {width}-dimensional embeddings, but the configured "
            "embedding dimension is unknown. Set MNEMOS_EMBEDDING_DIM to the "
            f"embedder's output width ({width}) so search and writes agree."
        )
    if int(configured) == width:
        return None
    return (
        f"{label} is sized for {width}-dimensional embeddings but "
        f"MNEMOS_EMBEDDING_DIM={configured}; refusing to run a column whose width "
        "disagrees with the configured embedder. Re-embed (or retype) the column "
        "before changing the embedding model or dimension; docs/EMBEDDING_MODEL.md explains how."
    )


def embedding_dimension_mismatch_attributes(
    configured: int | None,
    column: Any,
    *,
    engine: str,
) -> dict[str, Any]:
    """The structured attributes that accompany a dimension-mismatch finding.

    The mismatch message alone is human-facing; these fields let every
    consumer (structured logging, error routing, the startup report) read the
    same three numbers the message carries: the configured dimension, the
    live column dimension, and the engine the read came from. The ``code``
    field is the stable identifier ``'embedding_dim_mismatch'``.
    """
    return {
        "configured_dim": configured,
        "column_dim": _column_embed_dim(column),
        "engine": engine,
        "code": "embedding_dim_mismatch",
    }


#: The inclusive width range a live embedding column may report. Stated once
#: here and enforced by :func:`validate_embedding_width` for EVERY reader
#: (SQLite, Postgres, MySQL, MariaDB, Oracle and Db2): a catalog value below
#: 1 or above the largest vector width the engines accept (Oracle's 16000
#: floats per vector, the ceiling the engines we ship share) is not a width
#: this product can serve, so the readers report it as unreadable instead of
#: passing it through as a live dimension.
EMBEDDING_WIDTH_MIN = 1
EMBEDDING_WIDTH_MAX = 16000

#: Stable reason codes for every unreadable-width outcome. Each reader logs
#: exactly one WARNING carrying ``embedding_dim_unreadable:<reason>`` when it
#: cannot report a width, so a silently-skipped startup check leaves a trace
#: in the log instead of passing with zero lines.
EMBEDDING_DIM_UNREADABLE_REASONS = (
    "no_table",
    "no_column",
    "not_vector",
    "flexible_dimension",
    "ambiguous",
    "out_of_range",
    "probe_error",
    "unreadable",
)


def _log_unreadable_embedding_dim(engine: str, reason: str) -> None:
    """Log one bounded WARNING for an unreadable embedding width.

    ``reason`` is one of :data:`EMBEDDING_DIM_UNREADABLE_REASONS`; the logged
    line carries the stable code ``embedding_dim_unreadable:<reason>`` so a
    reader can grep for the exact outcome. Callers log at most once per
    probe: the readers return ``None`` immediately after this call.
    """
    _LOG.warning(
        "%s embedding column width unreadable: embedding_dim_unreadable:%s",
        engine,
        reason,
    )


#: The digit-run cap for a width read out of a type string or a DDL argument.
#: ``int()`` on a multi-thousand-digit string is refused by CPython's
#: int-string conversion limit (and is quadratic anyway), so the digit run is
#: capped here and anything longer is refused as out of range instead of
#: raising ``ValueError`` from ``int()``.
_WIDTH_DIGIT_CAP = 6


def _width_from_digits(digits: str) -> int | None:
    """``int`` an ASCII digit run, refusing an overlong one instead of raising.

    A digit run longer than :data:`_WIDTH_DIGIT_CAP` (six digits, so up to
    999999 — far above the shared width ceiling of 16000) is refused as
    ``None``; shorter runs convert normally. ``int()`` never sees an
    overlong string, so the reader never raises the int-string-limit
    ``ValueError`` on a malformed DDL.

    The run must be ASCII ``0-9`` ONLY: ``str.isdigit`` also accepts Unicode
    ``No`` category digits (superscripts like ``²``, Arabic-Indic ``١٠٢٤``)
    that ``int()`` then rejects with a ``ValueError``. An ASCII-only check
    (the caller matches ``[0-9]{1,6}`` or this helper re-checks) refuses
    those as typed outcomes instead of raising.
    """
    if not digits or not digits.isascii() or not digits.isdigit():
        return None
    if len(digits) > _WIDTH_DIGIT_CAP:
        return None
    return int(digits)


def _vector_type_width(text: str) -> int | None:
    """The fixed width of one vector type string, or ``None``.

    Accepts exactly the shapes the engines we ship report for a vector
    column: ``vector(N)``, ``VECTOR(N)``, ``VECTOR(N, <element type>)``, the
    vec0-style ``float[N]`` / ``halfvec[N]`` / ``sparsevec[N]`` forms, and a
    bare ``VECTOR`` / ``vector`` with no width at all. Postgres'
    ``format_type`` schema-qualifies the type it reports, so an optional
    ``identifier.`` prefix (``public.vector(33)``) is accepted before the
    type name. Everything else (``varchar(255)``, ``decimal(10,2)``,
    ``bit(8)``, ``tinyint(1)``, an enum, a non-vector string that merely
    contains digits) carries no vector width and reads as ``None``. A digit
    run above :data:`_WIDTH_DIGIT_CAP` reads as ``None`` (out of range)
    instead of raising.

    A flexible declaration (``VECTOR(*)``, ``VECTOR(*, FLOAT32)``,
    ``VECTOR(*, *)``) also reads as ``None`` here: this helper answers
    "fixed width or nothing", and the Oracle DDL reader labels the flexible
    shapes ``flexible_dimension`` separately.
    """
    stripped = text.strip()
    match = re.match(r"^(?:vector|halfvec|sparsevec|float)\s*\[\s*(\d+)\s*\]$", stripped, re.IGNORECASE)
    if match is None:
        # ``format_type`` schema-qualifies the type it reports (``public.vector(33)``),
        # so an optional ``identifier.`` prefix is accepted before the type name.
        match = re.match(
            r"^(?:[A-Za-z_][A-Za-z0-9_$]*\.)?vector\s*\(\s*(\d+)\s*(?:,\s*[^,()]+)?\s*\)$",
            stripped,
            re.IGNORECASE,
        )
    if match is None:
        return None
    return _width_from_digits(match.group(1))


def validate_embedding_width(value: Any, engine: str) -> int | None:
    """One shared validator for every reader's width, or ``None``.

    Accepts an exact ``int`` only — ``type(value) is int``. Hostile inputs
    are refused, never raised: ``bool`` (an int subclass but never a
    width), ``float`` (even an integral one), ``Decimal`` (including
    ``Decimal('Infinity')`` / ``Decimal('sNaN')``, whose conversions raise),
    a digit-string, and any int subclass whose comparison or conversion
    overrides misbehave all read as ``None`` with one WARNING carrying
    ``embedding_dim_unreadable:out_of_range``. The accepted value must fall
    inside ``[EMBEDDING_WIDTH_MIN, EMBEDDING_WIDTH_MAX]`` (see
    :data:`EMBEDDING_WIDTH_MIN` / :data:`EMBEDDING_WIDTH_MAX`); anything
    else returns ``None``.
    """
    if type(value) is not int:
        _log_unreadable_embedding_dim(engine, "out_of_range")
        return None
    if not EMBEDDING_WIDTH_MIN <= value <= EMBEDDING_WIDTH_MAX:
        _log_unreadable_embedding_dim(engine, "out_of_range")
        return None
    return value


def _column_embed_dim(column: Any) -> int | None:
    """The fixed vector width of a column reading, or ``None``.

    Only the vector type strings give a width: an ``int`` column reading is
    accepted through :func:`validate_embedding_width` (exact int, in range),
    and a type string is accepted only through :func:`_vector_type_width`
    (``vector(1024)``, ``VECTOR(1024, FLOAT32)``, ``float[1024]`` and the
    other vector shapes). Everything else — ``varchar(255)``,
    ``decimal(10,2)``, ``bit(8)``, ``tinyint(1)`` — carries no vector width
    and reads as ``None``; the old "first integer anywhere in the string"
    scan read 255, 10, 8 and 1 out of those as if they were embedding
    widths.
    """
    if column is None or isinstance(column, bool):
        return None
    if isinstance(column, int):
        return validate_embedding_width(column, "column")
    return _vector_type_width(str(column))


def warn_embedding_dimension_mismatch(
    configured: int | None,
    column: Any,
    label: str = "memories.embedding",
) -> bool:
    """Log the mismatch and return whether one was found (never raises)."""
    message = embedding_dimension_mismatch(configured, column, label)
    if message is None:
        return False
    _LOG.error("Embedding dimension mismatch: %s", message)
    return True


def postgres_migration_paths() -> list[Path]:
    """Return the full Postgres runtime schema order.

    The legacy (non-numbered) entries of ``postgres_manifest.txt`` run first,
    in manifest order; then every numbered migration under ``migrations/``
    runs in filename order. The manifest also lists some numbered files for
    the installer's required-file check, but that does not move them ahead
    of the numbered sequence.
    """
    paths = [path for path in postgres_bootstrap_paths() if not path.name[:1].isdigit() and path.exists()]
    seen = {path.resolve() for path in paths}
    for path in sorted(_POSTGRES_NUMBERED_DIR.glob("*.sql")):
        resolved = path.resolve()
        if resolved not in seen:
            paths.append(path)
            seen.add(resolved)
    return paths


def oracle_migration_paths() -> list[Path]:
    return sorted(_ORACLE_MIGRATIONS_DIR.glob("*.sql"))


def db2_migration_paths() -> list[Path]:
    return sorted(_DB2_MIGRATIONS_DIR.glob("*.sql"))


def render_migration_sql(path: Path, *, backend: str, embedding_dim: int) -> str:
    """Read a migration and apply backend runtime substitutions."""
    sql = path.read_text(encoding="utf-8")
    if backend == "postgres":
        sql = postgres_replay_sql(path, sql)
    replacements = {
        "{{embedding_dim}}": str(embedding_dim),
        "{{vector_pct_comp}}": "15",
        "{{vector_build_parallelism}}": str(_default_build_parallelism()),
        "{{vector_build_mem_budget}}": "4",
    }
    for needle, value in replacements.items():
        sql = sql.replace(needle, value)
    if backend == "postgres" and path.name == "migrations.sql":
        sql = re.sub(r"embedding\s+vector\(\s*\d+\s*\)", f"embedding vector({embedding_dim})", sql)
        # The ivfflat -> hnsw rewrite (legacy safety net: no shipped
        # migration uses ivfflat any more) must also carry the HNSW
        # build options, otherwise a rewritten index would silently
        # fall back to the extension defaults -- exactly what F-8
        # (2026-10-31) sets out to avoid.
        sql = re.sub(
            r"USING\s+ivfflat\s*\(\s*embedding\s+vector_cosine_ops\s*\)",
            f"USING hnsw (embedding vector_cosine_ops){hnsw_index_options_fragment()}",
            sql,
            flags=re.IGNORECASE,
        )
    return sql


def split_postgres_statements(sql: str) -> list[str]:
    return split_migration_sql(sql, backend="postgres")


def split_oracle_statements(sql: str) -> list[str]:
    return split_migration_sql(sql, backend="oracle")


def split_db2_statements(sql: str) -> list[str]:
    return split_migration_sql(sql, backend="db2")


async def _pg_advisory_session_lock(conn: Any, key: int) -> None:
    """Acquire a session-scoped advisory lock, blocking until free.

    Round-97 P1: ``CREATE INDEX CONCURRENTLY`` cannot run inside a
    transaction, so this MUST be the SESSION-scoped variant, not the
    transaction-scoped ``pg_advisory_xact_lock``. Pair every acquire
    with a matching ``_pg_advisory_session_unlock`` in a try/finally so
    a failed migration attempt doesn't leave the lock permanently held
    and deadlock every subsequent worker startup forever (a worker that
    dies holding a session lock releases it automatically when its
    backend connection is closed by the pool, but we don't want to
    rely on that -- an explicit unlock is the contract).

    NOTE: prefer ``_pg_advisory_session_lock_polling`` for the schema-
    migration lock; see that helper for why.
    """
    await conn.execute("SELECT pg_advisory_lock($1)", key)


async def _pg_advisory_session_unlock(conn: Any, key: int) -> None:
    """Release a session-scoped advisory lock acquired via ``_pg_advisory_session_lock``."""
    await conn.execute("SELECT pg_advisory_unlock($1)", key)


async def _pg_advisory_session_lock_polling(
    conn: Any, key: int, *, poll_interval: float = 0.5, max_wait: float = 600.0
) -> None:
    """Acquire a session-scoped advisory lock WITHOUT blocking the caller.

    Round-97 P1: ``pg_advisory_lock`` blocks at the server side until
    the lock is free. While a connection is blocked at
    ``pg_advisory_lock`` it still holds an open virtual transaction id
    (vxid) -- that backend's connection cannot be reused until the lock
    is granted or the call is cancelled.

    For schema migrations, this creates a second-order deadlock with
    ``CREATE INDEX CONCURRENTLY``: the migration runner holding the
    lock calls ``CREATE INDEX CONCURRENTLY`` on a table (e.g.
    ``memories``), which deliberately waits for every other backend
    with an open vxid to finish before each of its table scans; the
    other workers' connections, blocked at ``pg_advisory_lock``, have
    exactly that open vxid -- so the holder's CONCURRENTLY deadlocks
    against the waiters' lock attempts. Verified on a real cluster
    with N>=2 concurrent workers against a fresh DB; the deadlock
    detector eventually catches the cycle and kills one of the
    participants, but the error is opaque and the migrations abort
    partway through.

    The fix is to NOT block at ``pg_advisory_lock``. Instead, retry
    ``pg_try_advisory_lock`` with a small sleep between attempts. Each
    ``pg_try_advisory_lock`` runs in its own auto-commit transaction,
    so between retries the connection has no open vxid -- and the
    holder's CONCURRENTLY sees no live vxids to wait on. The polling
    cost (a few-ms query every 500 ms) is irrelevant against a cold-
    start migration that takes seconds-to-minutes.

    Raises ``TimeoutError`` after ``max_wait`` seconds; the caller
    should treat that as a hard error (a worker has held the lock for
    10 minutes, something is genuinely wrong).
    """
    deadline = asyncio.get_running_loop().time() + max_wait
    while True:
        got = await conn.fetchval("SELECT pg_try_advisory_lock($1)", key)
        if got:
            return
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError(
                f"timed out after {max_wait}s waiting for Postgres schema "
                f"migration advisory lock (key={key}); another worker is "
                f"still running migrations or has crashed while holding "
                f"the lock. Investigate the holder before retrying."
            )
        await asyncio.sleep(poll_interval)


async def _with_postgres_schema_lock(pool: Any, body):
    """Run ``body(conn)`` inside the schema-migration advisory lock.

    Round-97 P1 design:

    * Lock is SESSION-scoped (``pg_advisory_lock`` /
      ``pg_advisory_unlock``), NOT transaction-scoped -- because
      ``CREATE INDEX CONCURRENTLY`` cannot run inside a transaction
      (mnemos/db_migrations/migrations_v4_2_deletion_requests_soft_
      delete_columns.sql:56 and others).
    * Acquired via ``_pg_advisory_session_lock_polling`` (the
      non-blocking polling variant) NOT the synchronous
      ``_pg_advisory_session_lock`` -- a worker blocked at
      ``pg_advisory_lock`` keeps its connection's virtual transaction
      id open, which ``CREATE INDEX CONCURRENTLY`` then waits for,
      which can deadlock the lock-holder's CONCURRENTLY against the
      waiters' lock attempts (verified on a real cluster with N>=2
      concurrent workers against a fresh DB; the deadlock detector
      eventually catches the cycle but the migrations abort mid-run
      and the next startup re-runs the whole stack from scratch).
      The polling variant keeps the waiter between attempts with no
      open vxid, so CONCURRENTLY's per-scan wait completes
      immediately.
    * Released on success and on failure -- a failed migration attempt
      must not leave the lock permanently held and deadlock every
      subsequent worker startup forever.
    """
    async with pool.acquire() as conn:
        await _pg_advisory_session_lock_polling(conn, _POSTGRES_SCHEMA_LOCK_KEY)
        try:
            await body(conn)
        except BaseException:
            # A failed statement leaves its transaction aborted (or the
            # connection gone), and then the unlock fails too. Report the
            # migration error; the pool resets the connection on release,
            # which rolls back and drops the session's advisory locks.
            try:
                await _pg_advisory_session_unlock(conn, _POSTGRES_SCHEMA_LOCK_KEY)
            except Exception as unlock_error:
                _LOG.warning("schema lock not released after a failed migration: %s", unlock_error)
            raise
        await _pg_advisory_session_unlock(conn, _POSTGRES_SCHEMA_LOCK_KEY)


async def ensure_postgres_schema(pool: Any, settings: Any | None = None) -> None:
    """Apply the full Postgres schema on the configured asyncpg pool.

    Round-97 P1: when ``mnemos serve --workers N`` boots against a
    genuinely fresh Postgres database (N processes, one shared empty
    schema, no coordination), every worker independently decides "the
    schema isn't established yet, let me establish it" and races the
    others into the migration runner. ``CREATE OR REPLACE VIEW`` /
    ``CREATE OR REPLACE FUNCTION`` (and similar "create-if-not-then-
    replace" DDL) are safe to run repeatedly IN SEQUENCE but not
    concurrently -- two sessions racing to create the same catalog
    entry can both attempt the underlying ``pg_type`` insert and one
    loses to ``duplicate key value violates unique constraint
    "pg_type_typname_nsp_index"``.

    The fix is a session-scoped advisory lock around the whole
    migration run -- see ``_POSTGRES_SCHEMA_LOCK_KEY`` and
    ``_with_postgres_schema_lock`` for the rationale on session (not
    transaction) scope, the fixed-key hash, and the polling variant
    (which is required to keep ``CREATE INDEX CONCURRENTLY`` from
    deadlocking against the lock-waiters' open vxids).
    """
    embedding_dim = resolve_embedding_dim(settings)
    if not 1 <= embedding_dim <= 2000:
        raise RuntimeError(
            f"MNEMOS_EMBEDDING_DIM={embedding_dim} is outside the supported pgvector HNSW vector index range [1, 2000]."
        )

    async def _apply(conn: Any) -> None:
        await _apply_postgres_migrations(conn, postgres_migration_paths(), embedding_dim)
        await _ensure_postgres_embedding_shape(conn, embedding_dim)

    await _with_postgres_schema_lock(pool, _apply)


async def ensure_postgres_oauth_schema(pool: Any) -> None:
    """Provision only the tables required by a dedicated OAuth database.

    Round-97 P1: same race exposure as ``ensure_postgres_schema`` -- if
    an operator runs a multi-worker OAuth service against a fresh
    dedicated OAuth Postgres database, every worker would race on the
    same ``CREATE OR REPLACE`` DDL and one would lose to a
    ``pg_type_typname_nsp_index`` unique-key collision. Uses the same
    session-scoped advisory lock so the two callers share one critical
    section.
    """

    async def _apply(conn: Any) -> None:
        # This migration has no vector placeholders; keep the dedicated OAuth
        # database independent of core embedding configuration and pgvector.
        await _apply_postgres_migrations(conn, [_POSTGRES_OAUTH_MIGRATION], embedding_dim=1)

    await _with_postgres_schema_lock(pool, _apply)


async def _apply_postgres_migrations(conn: Any, paths: list[Path], embedding_dim: int) -> None:
    for path in paths:
        sql = render_migration_sql(path, backend="postgres", embedding_dim=embedding_dim)
        in_transaction = False
        for statement in split_postgres_statements(sql):
            head = _statement_head(statement).upper()
            is_tx_control = head in {"BEGIN", "COMMIT", "ROLLBACK"}
            await _execute_postgres_statement(
                conn,
                statement,
                path,
                in_transaction=in_transaction and not is_tx_control,
            )
            if head == "BEGIN":
                in_transaction = True
            elif head in {"COMMIT", "ROLLBACK"}:
                in_transaction = False


_JOURNAL_REPLAY_QUERIES = {
    "oracle": """
        SELECT 1 FROM all_source
        WHERE owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
          AND name = 'FED_JOURNAL_INSERT' AND type = 'TRIGGER'
          AND INSTR(text, '$.secret_vaulted') > 0
        FETCH FIRST 1 ROW ONLY
    """,
    "db2": """
        SELECT 1 FROM SYSCAT.TRIGGERS
        WHERE TRIGSCHEMA = CURRENT SCHEMA AND TRIGNAME = 'FED_JOURNAL_INSERT'
          AND LOCATE('$.secret_vaulted', TEXT) > 0
        FETCH FIRST 1 ROW ONLY
    """,
}


async def _journal_replay_statements(
    conn: Any, path: Path, backend: str, statements: list[str],
) -> list[str]:
    """Keep 0105's journal definitions while replaying earlier setup and backfill."""
    if path.name not in _EARLIER_JOURNAL_MIGRATIONS:
        return statements
    cursor = await _maybe_await(conn.cursor)
    try:
        await _maybe_await(cursor.execute, _JOURNAL_REPLAY_QUERIES[backend])
        current = await _maybe_await(cursor.fetchone)
    finally:
        await _maybe_await(cursor.close)
    if current is None:
        return statements
    return [
        statement for statement in statements
        if not _statement_head(statement).upper().startswith("CREATE OR REPLACE TRIGGER FED_JOURNAL_")
    ]


async def ensure_oracle_schema(pool: Any, settings: Any | None = None) -> None:
    """Apply every Oracle migration through the configured Oracle pool."""
    embedding_dim = resolve_embedding_dim(settings)
    async with pool.acquire() as conn:
        # DDL commits independently. Check existing columns before applying
        # any migration and check the resulting schema on fresh installs too.
        await check_oracle_embedding_dim(conn, embedding_dim)
        cursor = await _maybe_await(conn.cursor)
        try:
            for path in oracle_migration_paths():
                sql = render_migration_sql(path, backend="oracle", embedding_dim=embedding_dim)
                statements = await _journal_replay_statements(conn, path, "oracle", split_oracle_statements(sql))
                for statement in statements:
                    await _execute_cursor_statement(cursor, statement, path, "oracle")
            await _commit_if_available(conn)
        finally:
            await _maybe_await(cursor.close)
        await check_oracle_embedding_dim(conn, embedding_dim)


async def ensure_db2_schema(pool: Any, settings: Any | None = None) -> None:
    """Apply every Db2 migration through the configured Db2 pool.

    On SQL0911N (deadlock or lock timeout, SQLSTATE 40001) the whole
    migration file is rolled back server-side and must be replayed from
    statement 1. Retry up to 3 times with a short backoff. If the file
    still fails after retries, raise RuntimeError.

    Each retry attempt acquires a fresh connection from the pool to ensure
    a clean session state. The connection may be left in an unusable state
    after a deadlock, so reusing it could cause subsequent attempts to fail
    immediately.
    """
    embedding_dim = resolve_embedding_dim(settings)
    async with pool.acquire() as conn:
        await _db2_migration_call(check_db2_embedding_dim, conn, embedding_dim)
    for path in db2_migration_paths():
        await _run_db2_migration_with_retry(pool, path, embedding_dim)
    # M8: same catalog check as Oracle (Db2 reports the width through
    # SYSCAT.COLUMNS.TYPENAME as ``VECTOR(768, FLOAT32)``).
    # Acquire a fresh connection for the final check.
    async with pool.acquire() as conn:
        await _db2_migration_call(check_db2_embedding_dim, conn, embedding_dim)


async def _db2_migration_call(operation: Any, *args: Any) -> Any:
    """Finish the active driver operation before closing its cursor or rolling back."""
    # Db2 runs synchronous calls on worker threads. Canceling an await
    # leaves the thread running on the same physical connection.
    work = asyncio.create_task(_maybe_await(operation, *args))
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        finished = asyncio.gather(work, return_exceptions=True)
        while not finished.done():
            try:
                await asyncio.shield(finished)
            except asyncio.CancelledError:
                continue
        raise


async def _run_db2_migration_with_retry(
    pool: Any,
    path: Path,
    embedding_dim: int,
    max_retries: int = 3,
) -> None:
    """Run one Db2 migration file, retrying up to max_retries on deadlock.

    On SQL0911N (deadlock/timeout), the Db2 server has ALREADY rolled back the
    transaction. The connection may be in an unusable state, so we must:
    1. Acquire a fresh connection from the pool for each attempt
    2. Retry the entire migration file from statement 1
    3. If retries exhausted, raise RuntimeError

    Non-deadlock exceptions (syntax errors, etc.) are not retryable and
    raise immediately. We catch Exception (not just RuntimeError) to ensure
    database-specific exceptions from drivers are properly evaluated by the
    deadlock detector.
    """
    sql = render_migration_sql(path, backend="db2", embedding_dim=embedding_dim)
    statements = split_db2_statements(sql)

    for attempt in range(max_retries + 1):
        # Acquire a fresh connection for each attempt to ensure clean state.
        # After a deadlock, the connection may be unusable or require a reset.
        async with pool.acquire() as conn:
            try:
                pending = await _db2_migration_call(_journal_replay_statements, conn, path, "db2", statements)
                for statement in pending:
                    cursor = conn.cursor()
                    try:
                        await _db2_migration_call(_execute_cursor_statement, cursor, statement, path, "db2")
                    finally:
                        await _db2_migration_call(cursor.close)
                await _db2_migration_call(_commit_if_available, conn)
                return  # success
            except BaseException as exc:
                await _db2_migration_call(_rollback_if_available, conn)
                # Check if this is a deadlock/timeout error and we can retry.
                # The check must be specific: use structured attributes first,
                # string matching only as a last resort.
                if isinstance(exc, Exception) and attempt < max_retries and _is_db2_deadlock_or_timeout(exc):
                    _LOG.warning(
                        "Db2 migration %s hit deadlock/timeout (attempt %d/%d); retrying from statement 1.",
                        path.name,
                        attempt + 1,
                        max_retries + 1,
                    )
                else:
                    raise
        # Short backoff before retry (only reached if we didn't raise)
        await asyncio.sleep(0.1 * (attempt + 1))

    # Should never reach here, but if we do, raise
    raise RuntimeError(
        f"Db2 schema migration {path.name} failed after {max_retries + 1} attempts due to deadlock/timeout."
    )


#: Oracle 23ai reports ``ALL_TAB_COLUMNS.DATA_TYPE`` as the bare string
#: ``VECTOR`` with no width. ``DBMS_METADATA.GET_DDL`` returns the current
#: owner's DDL and requires no privileges beyond access to that owner's own
#: objects. The query calls the metadata function once per owned table row;
#: Python collects the rows and parses the EMBEDDING declaration without
#: wrapping the raw DDL in XML nodes. The alias is ``t``: ``TABLE`` is a
#: reserved word in Oracle SQL and cannot be used as an alias (the live
#: probe failed with ORA-00936 while it was).
_ORACLE_EMBEDDING_DIM_SQL = """
SELECT DBMS_METADATA.GET_DDL('TABLE', t.table_name) AS ddl
  FROM all_tables t
 WHERE t.owner = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')
   AND t.table_name = 'MEMORIES'
"""

#: Db2 exposes the vector width through ``SYSCAT.COLUMNS.LENGTH`` when
#: ``TYPENAME`` is ``'VECTOR'``. Restrict the catalog read to the current
#: schema so a same-named table in another schema cannot be selected.
_DB2_EMBEDDING_DIM_SQL = """
SELECT TYPENAME, LENGTH
  FROM SYSCAT.COLUMNS
 WHERE TABSCHEMA = CURRENT SCHEMA
   AND TABNAME = 'MEMORIES'
   AND COLNAME = 'EMBEDDING'
"""


async def check_oracle_embedding_dim(conn: Any, embedding_dim: int) -> None:
    """M8: fail startup when ``memories.embedding`` disagrees with the config.

    Oracle's ``VECTOR(768, FLOAT32)`` column width is fixed at CREATE TABLE
    time; the idempotent migrations never retype an existing column, so a
    changed ``MNEMOS_EMBEDDING_DIM`` would otherwise run searches and writes
    against a column the embedder cannot fill. An unreadable catalog (no
    privilege, table not yet visible) is treated as "unknown" — a failed probe
    is not evidence of a mismatch, and refusing startup on an unreadable
    catalog would take a healthy node down for a permissions quirk.

    Every unreadable-width outcome (no table, no column, non-vector column,
    flexible ``VECTOR(*, ...)``, ambiguous match, out-of-range width, probe
    error) logs exactly one WARNING carrying the stable reason code
    ``embedding_dim_unreadable:<reason>`` — the fail-open-with-warning policy
    stays, but it is no longer silent. The mismatch RuntimeError carries the
    structured attributes ``configured_dim``, ``column_dim``, ``engine`` and
    ``code='embedding_dim_mismatch'`` besides the message.
    """
    width = await read_oracle_embedding_column_dim(conn)
    if width is None:
        return
    if not warn_embedding_dimension_mismatch(embedding_dim, width, label="memories.embedding"):
        return
    error = embedding_dim_mismatch_error(embedding_dim, width, engine="oracle")
    if error is not None:
        raise error
    raise EmbeddingDimMismatch(
        _mismatch_message("Oracle", embedding_dim, width),
        configured_dim=embedding_dim,
        column_dim=width,
        engine="oracle",
    )


async def check_db2_embedding_dim(conn: Any, embedding_dim: int) -> None:
    """M8: Db2 counterpart of :func:`check_oracle_embedding_dim`.

    Same contract: an unreadable width logs one WARNING with a reason code
    and never raises; a width that disagrees with the configuration raises a
    RuntimeError carrying the structured mismatch attributes.
    """
    width = await read_db2_embedding_column_dim(conn)
    if width is None:
        return
    if not warn_embedding_dimension_mismatch(embedding_dim, width, label="memories.embedding"):
        return
    error = embedding_dim_mismatch_error(embedding_dim, width, engine="db2")
    if error is not None:
        raise error
    raise EmbeddingDimMismatch(
        _mismatch_message("Db2", embedding_dim, width),
        configured_dim=embedding_dim,
        column_dim=width,
        engine="db2",
    )


def _mismatch_message(engine: str, embedding_dim: int, width: int) -> str:
    """The mismatch RuntimeError message, with its structured attributes.

    ``width`` is the already-validated live column width (an exact int from
    the reader), so the structured fields are computed directly from it — no
    re-parse through :func:`_column_embed_dim`, which would run a regex over
    ``str(width)`` and merely return the same number. The attributes
    (``configured_dim``, ``column_dim``, ``engine``,
    ``code='embedding_dim_mismatch'``) are rendered into the message so the
    structured finding survives every consumer that only sees the message
    text (the startup log, a crash report), while
    :func:`embedding_dimension_mismatch_attributes` remains the machine-readable
    form for callers that hold a raw column object and log the error
    themselves.
    """
    attributes = {
        "configured_dim": embedding_dim,
        "column_dim": width,
        "engine": engine,
        "code": "embedding_dim_mismatch",
    }
    return (
        f"{engine} memories.embedding is {width}-dimensional but "
        f"MNEMOS_EMBEDDING_DIM={int(embedding_dim)}; refusing to start against an "
        "embedding column whose width disagrees with the configured embedder. "
        "Re-embed (or retype) the column before changing dims. "
        f"[{attributes['code']}: configured_dim={attributes['configured_dim']}, "
        f"column_dim={attributes['column_dim']}, engine={attributes['engine']}]"
    )


def embedding_dim_mismatch_error(
    configured: int | None,
    column: Any,
    *,
    engine: str,
    label: str = "memories.embedding",
) -> EmbeddingDimMismatch | None:
    """Build the shared :class:`EmbeddingDimMismatch`, or ``None``.

    One constructor for EVERY engine's startup dimension check: SQLite,
    Postgres, MySQL, MariaDB, Oracle and Db2 all raise through it, so the
    exception type and its four structured attributes (``configured_dim``,
    ``column_dim``, ``engine``, ``code='embedding_dim_mismatch'``) are
    identical across engines. ``column`` is whatever the engine could read
    (an ``int`` width or a backend type string); when no width can be
    determined there is nothing to compare and ``None`` is returned — a
    failed probe is not evidence of a mismatch.

    The message is built by :func:`embedding_dimension_mismatch` and names
    only the engine, the two widths and the configuration variable: it never
    carries a DSN, a password or a host.
    """
    width = _column_embed_dim(column)
    if width is None:
        return None
    message = embedding_dimension_mismatch(configured, column, label)
    if message is None:
        return None
    return EmbeddingDimMismatch(
        message,
        configured_dim=configured,
        column_dim=width,
        engine=engine,
    )


#: The catalog reads that answer "how wide is the live embedding column?".
#: Each returns the backend's own type string (``vector(1024)``,
#: ``VECTOR(1024, FLOAT32)``, ``float[1024]``) so one parser serves them all.
_POSTGRES_EMBEDDING_DIM_SQL = """
SELECT format_type(atttypid, atttypmod)
  FROM pg_attribute
 WHERE attrelid = 'memories'::regclass
   AND attname = 'embedding'
   AND NOT attisdropped
"""

_MYSQL_EMBEDDING_DIM_SQL = """
SELECT COLUMN_TYPE
  FROM information_schema.COLUMNS
 WHERE TABLE_SCHEMA = DATABASE()
   AND TABLE_NAME = %s
   AND COLUMN_NAME = %s
"""


#: SQLite keeps its vectors in a ``vec0`` virtual table whose DDL carries
#: the width (``USING vec0(memory_id TEXT PRIMARY KEY, embedding
#: float[1024] distance_metric=cosine)``). The table's own ``sqlite_master``
#: row is the catalog entry that holds it.
_SQLITE_EMBEDDING_DIM_SQL = "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?"

#: The vec0 column-declaration pattern. A vec0 DDL has the shape
#: ``CREATE VIRTUAL TABLE name USING vec0(column TEXT PRIMARY KEY, embedding
#: float[N] ...[, other decls])``; the width lives in the **declared
#: embedding column**, never in an arbitrary ``float[...]`` token. Matching
#: the column declaration exactly means a decoy ``float[512]`` inside a
#: comment, a ``distance_metric`` argument or an unrelated column is not read
#: as the width. The element type is one of the vec0 vector types
#: (``float`` / ``halfvec`` / ``sparsevec``) followed by ``[N]``.
_VEC0_EMBEDDING_COLUMN_RE = re.compile(
    r"(?:^|,|\()\s*\"?[A-Za-z_][A-Za-z0-9_]*\"?\s+(?:float|halfvec|sparsevec)\s*\[\s*(\d+)\s*\]",
    re.IGNORECASE,
)

#: The ``embedding`` column declaration inside a vec0 DDL specifically.
_VEC0_DECLARED_EMBEDDING_RE = re.compile(
    r"(?:^|,|\()\s*\"?embedding\"?\s+(?:float|halfvec|sparsevec)\s*\[\s*(\d+)\s*\]",
    re.IGNORECASE,
)


#: One single-pass DDL tokenizer. It walks the DDL once and classifies every
#: span as one of: plain code, a single-quoted string literal (with ``''``
#: escapes), an Oracle alternative-quote literal (``q'[...]'`` and every
#: ``q<delimiter>...<delimiter>`` form), a double-quoted identifier (with
#: ``""`` escapes), a ``--`` line comment (ends at the next newline), or a
#: ``/* */`` block comment (an unterminated one swallows the remainder).
#: Comment stripping and top-level comma splitting BOTH consume this
#: tokenization, so a comment marker inside a literal or a quoted identifier
#: is inert and a comma inside a literal or a quoted identifier never splits
#: a column entry.
#:
#: The implementation is linear: spans are collected as ``(kind, start,
#: end)`` tuples over the input and joined with ``str.join`` at the end —
#: no per-character Python string concatenation, and every structural region
#: (code, literal, identifier, comment) is jumped with ``str.find`` /
#: compiled-regex ``search`` calls instead of a character loop.
_DDL_NORMAL = 0
_DDL_STRING = 1
_DDL_QUOTED = 2
_DDL_LINE_COMMENT = 3
_DDL_BLOCK_COMMENT = 4

#: The characters that can start a token: ``q``/``Q``/``n``/``N`` may open an
#: Oracle alternative-quote literal (``q'[...]'``), a quote opens a literal
#: or a quoted identifier, ``--`` a line comment, ``/*`` a block comment.
#: The tokenizer jumps normal regions with one ``search`` per region using
#: this class, so the scan never walks the code text character by character.
_DDL_SPECIAL_RE = re.compile(r"['\"\-/qQnN]")

#: The fast-path probe for :func:`_strip_ddl_comments`: a ``--`` or ``/*``
#: marker anywhere in the text. Real ``GET_DDL`` output carries no comments,
#: so one compiled search over the whole text decides whether the slow
#: tokenizing path is needed at all. A marker INSIDE a literal is still
#: caught here (the probe is deliberately over-inclusive); the tokenizer then
#: classifies it as inert and the text is rebuilt unchanged.
_DDL_COMMENT_MARKER_RE = re.compile(r"--|/\*")

#: The structural characters the column-list body scanner jumps between:
#: only the parentheses that open and close the column list. One compiled
#: ``finditer`` per NORMAL region replaces the per-character Python loop.
_DDL_PAREN_RE = re.compile(r"[()]")

#: The structural characters the column-list splitter jumps between: a comma
#: (entry boundary at depth 0), an opening or closing parenthesis (depth
#: change). One compiled ``finditer`` per NORMAL region replaces the
#: per-character Python loop, so a comma-heavy or paren-heavy DDL costs one
#: C-level scan per region instead of one Python iteration per character.
_DDL_STRUCTURE_RE = re.compile(r"[(),]")

#: The Oracle alternative-quote delimiter pairs. A bracket delimiter (``[``,
#: ``{``, ``(``, ``<``) closes with its mirror; every other character closes
#: with itself. ``q'X...X'`` and ``nq'X...X'`` are both recognized, upper or
#: lower case (Oracle accepts ``Q`` and ``q``, and the national form ``N``).
_Q_LIT_MIRROR = {"[": "]", "{": "}", "(": ")", "<": ">"}

#: A word boundary is needed after the optional ``n``/``N``: ``inq'['`` is an
#: identifier, not a national alternative-quote literal. The longest spelling
#: must be tried first (``nq`` before ``n``), or the regex engine would stop
#: at the single-character form and leave the ``q`` to the plain-literal
#: path.
_Q_LIT_START_RE = re.compile(r"(?:n[qQ]|[nN])?[qQ]'", re.IGNORECASE)


def _q_literal_end(ddl: str, open_quote: int) -> int | None:
    """The end index of an Oracle alternative-quote literal, or ``None``.

    ``open_quote`` is the index of the ``'`` that opens the literal (the
    ``q``/``nq`` prefix was already recognized by the caller). The delimiter
    is the character right after the opening quote; a bracket delimiter
    (``[``/``{``/``(``/``<``) closes with its mirror, every other character
    closes with itself.

    Oracle's alternative-quote literal has the shape ``q'<delim>text<close>'``
    — the closing sequence is the closing delimiter IMMEDIATELY FOLLOWED BY a
    single quote (verified against live Oracle 23ai: ``q'[a]b]'`` stores
    ``a]b``, so the first ``]`` does not close the literal; only ``]'`` does).
    The literal therefore ends at the first occurrence of
    ``closing_delimiter + "'"``; the returned index is one past that trailing
    quote. Comment markers, commas, parentheses and quotes INSIDE the literal
    are inert — the scan is a single ``str.find`` jump per closing-delimiter
    candidate, never a character loop. An unterminated literal (no
    ``closing_delimiter + "'"`` before end of input) returns ``None`` so the
    caller can fall back to plain-literal handling.
    """
    n = len(ddl)
    if open_quote + 1 >= n:
        return None
    delimiter = ddl[open_quote + 1]
    closing = _Q_LIT_MIRROR.get(delimiter, delimiter)
    # The terminator is the closing delimiter followed by a single quote.
    terminator = closing + "'"
    search_from = open_quote + 2
    while search_from < n:
        found = ddl.find(terminator, search_from)
        if found == -1:
            return None
        # One past the trailing quote of the terminator.
        return found + len(terminator)
    return None


def _tokenize_ddl(ddl: str) -> list[tuple[int, int, int]]:
    """Classify one DDL text into ``(kind, start, end)`` spans, linear time.

    ``kind`` is one of :data:`_DDL_NORMAL`, :data:`_DDL_STRING`,
    :data:`_DDL_QUOTED`, :data:`_DDL_LINE_COMMENT` or
    :data:`_DDL_BLOCK_COMMENT`. Spans never overlap and cover the whole
    input. The scan is one pass: normal (code) regions are jumped over with
    one compiled-regex ``search`` per region (the regex finds the next quote,
    comment marker or alternative-quote prefix), and literals / identifiers /
    comments are walked with ``str.find`` jumps over their own boundaries.
    The cost is proportional to the number of tokens plus one regex pass
    over the code text — no per-character Python loop over the whole input.

    Oracle alternative-quote literals (``q'[...]'``, ``q'{...}'``,
    ``q'(...)'``, ``q'<...>'``, ``q'!...!'`` and every other
    ``q<delimiter>...<delimiter>`` form, plus the ``nq`` national spelling,
    upper or lower case) are classified as :data:`_DDL_STRING` spans: their
    contents are inert for comment stripping and comma splitting, exactly
    like a plain single-quoted literal.
    """
    spans: list[tuple[int, int, int]] = []
    n = len(ddl)
    i = 0
    code_start = 0
    while i < n:
        # Jump to the next special character inside the normal region.
        special = _DDL_SPECIAL_RE.search(ddl, i)
        if special is None:
            break
        j = special.start()
        ch = ddl[j]
        if ch in ("q", "Q", "n", "N"):
            # Maybe an Oracle alternative-quote literal: q'X...X', nq'X...X',
            # Q'X...X', NQ'X...X'. The prefix must sit at a word boundary so
            # an identifier ending in n (``inq'['``) is not misread.
            qmatch = _Q_LIT_START_RE.match(ddl, j)
            qend: int | None = None
            if qmatch is not None:
                # ``qmatch.end() - 1`` is the index of the opening ``'``;
                # ``_q_literal_end`` reads the delimiter right after it.
                qend = _q_literal_end(ddl, qmatch.end() - 1)
            if qend is not None:
                # A recognized alternative-quote literal: one STRING span
                # from the q/nq prefix through the closing delimiter. The
                # span starts at the q/nq prefix (j), not at the quote.
                end = qend
                kind = _DDL_STRING
            else:
                # Not an alternative-quote literal (or an unterminated one):
                # the q/nq is ordinary code. Advance past it WITHOUT touching
                # code_start, so the region before it is still flushed as one
                # NORMAL span when the next real token or the end is reached.
                i = j + 1
                continue
        elif ch == "'":
            # Single-quoted literal: ``''`` is an escaped quote inside it.
            end = j + 1
            while end < n:
                quote = ddl.find("'", end)
                if quote == -1:
                    end = n  # an unterminated literal swallows the remainder
                    break
                if quote + 1 < n and ddl[quote + 1] == "'":
                    end = quote + 2
                    continue
                end = quote + 1
                break
            kind = _DDL_STRING
        elif ch == '"':
            # Double-quoted identifier: ``""`` is an escaped quote inside it.
            end = j + 1
            while end < n:
                quote = ddl.find('"', end)
                if quote == -1:
                    end = n  # an unterminated identifier swallows the remainder
                    break
                if quote + 1 < n and ddl[quote + 1] == '"':
                    end = quote + 2
                    continue
                end = quote + 1
                break
            kind = _DDL_QUOTED
        elif ch == "-" and ddl.startswith("--", j):
            end = ddl.find("\n", j)
            if end == -1:
                end = n  # an unterminated line comment ends at end of input
            kind = _DDL_LINE_COMMENT
        elif ch == "/" and ddl.startswith("/*", j):
            found = ddl.find("*/", j + 2)
            if found == -1:
                # An unterminated block comment swallows the remainder.
                end = n
                kind = _DDL_BLOCK_COMMENT
            else:
                end = found + 2
                kind = _DDL_BLOCK_COMMENT
        else:  # pragma: no cover - the regex only matches the token starters
            i = j + 1
            continue
        if code_start < j:
            spans.append((_DDL_NORMAL, code_start, j))
        spans.append((kind, j, end))
        i = end
        code_start = end
        if kind == _DDL_BLOCK_COMMENT and end == n:
            break
    if code_start < n:
        spans.append((_DDL_NORMAL, code_start, n))
    return spans


def _strip_ddl_comments(ddl: str) -> str:
    """Remove ``--`` line and ``/* */`` block comments from Oracle DDL.

    Comments can carry digits (``-- width 77``) or the word VECTOR that a
    whole-text scan would read as a column declaration. A ``--`` comment
    ends at the next newline; an unterminated one ends at end of input.
    String literals and quoted identifiers are left in place, and a comment
    marker INSIDE a literal or a quoted identifier is inert: the
    tokenization (:func:`_tokenize_ddl`) classifies every span first, so
    ``DEFAULT '--'`` and ``"A--B"`` keep their contents and never steer
    the parse.

    Fast path: real ``GET_DDL`` output carries no comments, and the common
    case is decided by one compiled-regex search for a comment marker that
    is NOT inside a literal or identifier. When the search finds nothing the
    text is returned unchanged — no tokenization, no span rebuild.
    """
    if _DDL_COMMENT_MARKER_RE.search(ddl) is None:
        return ddl
    parts: list[str] = []
    for kind, start, end in _tokenize_ddl(ddl):
        if kind in (_DDL_LINE_COMMENT, _DDL_BLOCK_COMMENT):
            # Both comment types are removed. A line comment's terminating
            # newline is NOT part of the comment span (the tokenizer ends
            # the span at the newline position), so the newline remains in
            # the following NORMAL span and line structure is preserved
            # without adding an extra character here.
            continue
        parts.append(ddl[start:end])
    return "".join(parts)


def _oracle_ddl_column_list_body(ddl: str, spans: list[tuple[int, int, int]] | None = None) -> str | None:
    """The text inside the ``CREATE TABLE`` column-list parentheses, or None.

    ``DBMS_METADATA.GET_DDL`` returns ``CREATE TABLE "OWNER"."NAME" (...)``
    with storage clauses after the closing parenthesis. The column entries
    live in the FIRST top-level parenthesized group after the table name;
    anything after it (``TABLESPACE``, ``ORGANIZATION INDEX``, ...) is not
    part of the column list and is never scanned for a declaration.

    The scan consumes the same tokenization as the comment stripper, so a
    parenthesis inside a literal or a quoted identifier never opens or
    closes a depth level. When ``spans`` is given (the tokenization of the
    comment-stripped text, precomputed by the caller) it is reused instead of
    re-tokenizing; when ``None`` the function tokenizes ``ddl`` itself.
    """
    if spans is None:
        text = _strip_ddl_comments(ddl)
        spans = _tokenize_ddl(text)
    else:
        # The caller pre-tokenized the comment-stripped text; ``ddl`` here is
        # that same stripped text, so the spans index into it directly.
        text = ddl
    match = re.search(r"\bCREATE\s+(?:GLOBAL\s+|PRIVATE\s+|TEMPORARY\s+)*TABLE\b", text, re.IGNORECASE)
    if match is None:
        return None
    # The column list opens at the first code (non-literal, non-identifier)
    # parenthesis after the table name; a quoted table name that contains a
    # parenthesis cannot open the list. The scan jumps between structural
    # characters with one compiled ``finditer`` per NORMAL region instead of
    # a per-character Python loop.
    #
    # Depth tracking: ``depth`` is the global paren depth carried across
    # regions. A '(' at global depth 0 (before the column list opened) is the
    # column-list opener. A ')' that brings the global depth back to 0 closes
    # the column list. Type-argument parentheses (``VARCHAR2(10)``,
    # ``VECTOR(8, FLOAT32)``) open and close ABOVE depth 0, so they never
    # become the opener or the closer. This works whether the whole column
    # list sits in one region or spans many. ``spans`` is either precomputed
    # by the caller or tokenized above.
    body_start = -1
    depth = 0
    scan_from = match.end()
    for kind, start, end in spans:
        if kind != _DDL_NORMAL:
            continue
        # Scan only the portion of this span at or after the table keyword.
        # A span that starts before the keyword end still contains the '('
        # we need at a later position, so we clamp rather than skip.
        effective_start = max(start, scan_from)
        if effective_start >= end:
            continue
        for smatch in _DDL_PAREN_RE.finditer(text, effective_start, end):
            # ``smatch.start()`` is the ABSOLUTE position in ``text``; the
            # region clamping only decides WHERE to scan, never what position
            # a match reports.
            offset = smatch.start()
            if smatch.group() == "(":
                if depth == 0 and body_start == -1:
                    body_start = offset
                depth += 1
            else:
                depth -= 1
                if depth == 0:
                    if body_start == -1:
                        return None
                    return text[body_start + 1 : offset]
    if body_start != -1:
        # Unbalanced input (a truncated or malformed DDL): the column list
        # opened but never closed. The width is then not determinable — an
        # unclosed ``VECTOR(`` type argument has no reliable end, so the
        # reader reports ``no_table`` instead of guessing a width from a
        # truncated declaration.
        return None
    return None


def _oracle_ddl_column_entries(
    ddl: str,
    text: str | None = None,
    spans: list[tuple[int, int, int]] | None = None,
) -> list[str]:
    """Split a ``CREATE TABLE`` DDL into its top-level column-list entries.

    The split happens on commas that sit OUTSIDE quotes, parentheses and
    string literals — the same tokenization the comment stripper uses — so
    a ``DEFAULT 'a, b'`` value, a ``DEFAULT '--'`` literal, a quoted
    identifier ``"A--B"``, a ``CHECK (x IN (1, 2))`` constraint and a nested
    type argument (``VECTOR(8, FLOAT32)``) never split a single declaration.
    Table-level constraints (``CONSTRAINT ...``, ``PRIMARY KEY``, ``CHECK``,
    ...) remain as entries; the matcher only accepts a column-shaped entry,
    so they never read as a width.

    ``text`` and ``spans`` let the caller pass the comment-stripped text and
    its tokenization (precomputed once) so the body scan and the entry split
    reuse one tokenization instead of re-tokenizing. When omitted the
    function strips comments and tokenizes ``ddl`` itself.
    """
    if text is None:
        text = _strip_ddl_comments(ddl)
        spans = _tokenize_ddl(text)
    body = _oracle_ddl_column_list_body(text, spans)
    if body is None:
        return []
    entries: list[str] = []
    depth = 0
    start = 0
    for kind, seg_start, seg_end in _tokenize_ddl(body):
        if kind == _DDL_NORMAL:
            # Jump between the structural characters (commas and parentheses)
            # with one compiled finditer per region instead of a
            # per-character Python loop.
            for smatch in _DDL_STRUCTURE_RE.finditer(body, seg_start, seg_end):
                # ``smatch.start()`` is the ABSOLUTE position in ``body``.
                offset = smatch.start()
                ch = smatch.group()
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth = max(0, depth - 1)
                elif ch == "," and depth == 0:
                    entries.append(body[start:offset])
                    start = offset + 1
        # _DDL_STRING / _DDL_QUOTED spans never split: their commas are
        # inside a literal or an identifier. Comments were already stripped
        # from the body; a leftover comment span (from a direct call) still
        # never splits.
    tail = body[start:]
    if tail.strip():
        entries.append(tail)
    return [entry for entry in entries if entry.strip()]


#: Table-level constraint keywords that start a column-list entry without
#: declaring a column. Defined before :func:`_oracle_entry_identifier` uses
#: it at runtime (a module-level frozenset referenced inside a function body
#: resolves at call time, so the order here is cosmetic but keeps the
#: reader linear).
_ORACLE_TABLE_CONSTRAINT_KEYWORDS = frozenset(
    {
        "CONSTRAINT",
        "PRIMARY",
        "UNIQUE",
        "FOREIGN",
        "CHECK",
    }
)


def _oracle_entry_identifier(entry: str) -> str | None:
    """The column identifier one ``CREATE TABLE`` entry declares, or None.

    An entry is column-shaped when its first token is an identifier: a
    bare word (``EMBEDDING``) or a double-quoted identifier
    (``"EMBEDDING"``). Table-level constraint entries (``CONSTRAINT``,
    ``PRIMARY``, ``UNIQUE``, ``FOREIGN``, ``CHECK``) are not columns and
    return None. The returned identifier keeps its quotes so the matcher can
    apply the quoted-identifier rule (exact ``"EMBEDDING"``, case-sensitive).
    The quoted form is read through the tokenizer, so an identifier that
    contains a comment marker (``"A--B"``, ``"/*x*/"``) is still one
    identifier and never ends the entry early.
    """
    text = entry.strip()
    if not text:
        return None
    if text.startswith('"'):
        spans = _tokenize_ddl(text)
        for kind, start, end in spans:
            if kind == _DDL_QUOTED and start == 0:
                return text[:end]
            break
        return None
    first = text[0]
    if not (first.isalpha() or first == "_"):
        return None
    match = re.match(r"[A-Za-z_][A-Za-z0-9_$#]*", text)
    if match is None:
        return None
    ident = match.group(0)
    if ident.upper() in _ORACLE_TABLE_CONSTRAINT_KEYWORDS:
        return None
    return ident


def _oracle_entry_vector_width(entry: str) -> tuple[int | None, str | None, bool]:
    """Classify one column entry's VECTOR declaration.

    Returns ``(width, reason, is_vector)``:

    * ``(N, None, True)`` — a fixed-width ``VECTOR(N[, <element type>])``
      declaration. The type prefix decides vector-ness and width; ANY
      trailing tokens inside the same column segment are accepted (the
      segment is already isolated by the tokenizer), so column options such
      as ``ENCRYPT``, ``ENABLE``, ``VISIBLE``, ``COLLATE BINARY``,
      ``REFERENCES t(a)``, ``PRIMARY KEY``, ``UNIQUE``, ``CHECK (1=1)``,
      ``COMMENT 'x'``, ``NO INMEMORY``, ``ENCRYPT USING 'AES256'`` and
      ``ANNOTATIONS (...)`` never hide the width.
    * ``(None, 'flexible_dimension', True)`` — a flexible declaration:
      ``VECTOR(*, *)``, ``VECTOR(*, FLOAT32)``, ``VECTOR(*)`` or a bare
      ``VECTOR`` with no parentheses at all. Flexible shapes are vectors
      with no fixed width, never ``not_vector``.
    * ``(None, 'not_vector', True)`` — the entry is an EMBEDDING column but
      its type is not a VECTOR declaration (a VARCHAR2, a NUMBER, ...).
    * ``(None, None, False)`` — the entry declares no VECTOR type at all.

    The digit run is capped at :data:`_WIDTH_DIGIT_CAP` before ``int()``, so
    an overlong width (4301 digits, 5000 digits, ...) is refused as
    ``out_of_range`` instead of raising the int-string-limit ``ValueError``,
    and a malformed shape (``VECTOR(7(9), FLOAT32)``) is typed-outcome-only:
    it reads as ``not_vector``, never an exception.
    """
    text = entry.strip()
    if not text:
        return None, None, False
    type_match = re.match(r"\s*VECTOR\s*\(", text, re.IGNORECASE)
    if type_match is None:
        # A bare ``VECTOR`` (no parentheses) is the flexible scalar form:
        # flexible_dimension, not not_vector. Only when the entry's type
        # token IS the word VECTOR does this apply; ``VARCHAR2(40)`` and
        # every other type stay not_vector.
        bare = re.match(r"\s*VECTOR\b", text, re.IGNORECASE)
        if bare is not None:
            return None, "flexible_dimension", True
        return None, None, False
    # Walk the argument list of ``VECTOR(...)`` with the tokenizer: the
    # dimension is the first argument, the element type (if any) the second.
    # A nested parenthesis inside an argument (``VECTOR(7(9), FLOAT32)``)
    # makes the shape malformed — typed as not_vector, never raised.
    open_paren = type_match.end() - 1
    depth = 0
    args: list[list[str]] = [[]]
    arg_start = open_paren + 1
    malformed = False
    i = open_paren
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                args[-1].append(text[arg_start:i])
                break
            if depth < 0:
                malformed = True
                break
        elif ch == "," and depth == 1:
            args[-1].append(text[arg_start:i])
            args.append([])
            arg_start = i + 1
        i += 1
    else:
        malformed = True  # the argument list never closed
    if malformed:
        return None, "not_vector", True
    dimension = args[0][0].strip() if args[0] else ""
    if not dimension:
        return None, "not_vector", True
    if "*" in dimension:
        return None, "flexible_dimension", True
    # ASCII-only digit check: ``str.isdigit`` also accepts Unicode ``No``
    # digits (superscript ``²``, Arabic-Indic ``١٠٢٤``) that ``int()`` then
    # rejects with a ``ValueError``. A non-ASCII dimension is a malformed
    # shape, typed-outcome-only (not_vector), never raised.
    if not (dimension.isascii() and dimension.isdigit()):
        return None, "not_vector", True
    width = _width_from_digits(dimension)
    if width is None:
        # An overlong digit run (above the cap): out of range, not a raise.
        return None, "out_of_range", True
    if not EMBEDDING_WIDTH_MIN <= width <= EMBEDDING_WIDTH_MAX:
        return None, "out_of_range", True
    return width, None, True


def _oracle_ddl_embedding_width(ddl: str) -> tuple[int | None, str | None]:
    """The fixed EMBEDDING column width in one ``GET_DDL`` text, or ``(None, reason)``.

    Returns ``(width, None)`` for exactly one fixed-width ``EMBEDDING
    VECTOR(...)`` declaration, and ``(None, reason)`` — never a guess — for
    every shape that is not: a flexible ``VECTOR(*, ...)`` or bare
    ``VECTOR`` (``flexible_dimension``), a non-vector embedding column
    (``not_vector``), no EMBEDDING column at all (``no_column``), two
    matching declarations (``ambiguous``), or a width outside the shared
    range (``out_of_range``). The reader logs the returned reason exactly
    once per unreadable shape.

    The column list is split by the single-pass tokenizer, so a comment
    marker or a comma inside a string literal or a quoted identifier is
    inert; after the ``VECTOR(<digits>[, <element type>])`` type prefix any
    trailing tokens inside the same column segment are accepted (only the
    type prefix decides vector-ness and width). Malformed shapes are
    typed-outcome-only: the parser never raises.
    """
    if not ddl:
        return None, "no_column"
    entries = _oracle_ddl_column_entries(str(ddl))
    if not entries:
        # Not a CREATE TABLE the column-list parser could read (no table,
        # or no column-list parentheses): the width is not determinable.
        return None, "no_table"
    matches: list[int] = []
    embedding_seen = False
    veto_reason: str | None = None
    for entry in entries:
        identifier = _oracle_entry_identifier(entry)
        if identifier is None:
            continue
        if identifier.startswith('"'):
            # A quoted identifier is case-sensitive: only exactly
            # "EMBEDDING" is this column. "Embedding"/"embedding" are not.
            if identifier != '"EMBEDDING"':
                continue
        elif identifier.upper() != "EMBEDDING":
            continue
        embedding_seen = True
        rest = entry.strip()[len(identifier) :]
        width, reason, is_vector = _oracle_entry_vector_width(rest)
        if not is_vector:
            # An EMBEDDING column whose type is not a VECTOR declaration
            # (a VARCHAR2, a NUMBER, ...). Only this column can veto the
            # read; another column's shape never does. The veto is recorded,
            # not raised: a later fixed-width EMBEDDING declaration still
            # wins, and the veto only decides the reason when no match is
            # found.
            veto_reason = "not_vector"
            continue
        if reason is not None:
            if reason == "flexible_dimension":
                return None, "flexible_dimension"
            if reason == "out_of_range":
                return None, "out_of_range"
            veto_reason = reason
            continue
        matches.append(width)
    if not matches:
        return None, veto_reason or ("not_vector" if embedding_seen else "no_column")
    if len(matches) > 1:
        return None, "ambiguous"
    return matches[0], None


async def read_sqlite_embedding_column_dim(conn: Any) -> int | None:
    """The live width of SQLite's ``memory_embedding_vec`` vector table.

    ``None`` means "could not be determined": the vec0 table is absent
    (sqlite-vec unavailable — there is then no fixed-width column to
    report, ``no_table``), the DDL carries no ``float[N]`` declaration
    (``not_vector``), more than one declaration is present (``ambiguous``),
    or the read failed (``probe_error``). Each outcome logs exactly one
    WARNING with its reason code. Never a guess.
    """
    try:
        cursor = await _maybe_await(conn.execute, _SQLITE_EMBEDDING_DIM_SQL, ("memory_embedding_vec",))
        try:
            row = await _maybe_await(cursor.fetchone)
        finally:
            await _maybe_await(cursor.close)
    except Exception:  # pragma: no cover - driver variants vary
        _log_unreadable_embedding_dim("SQLite", "probe_error")
        return None
    if not row:
        _log_unreadable_embedding_dim("SQLite", "no_table")
        return None
    ddl = row.get("sql") if isinstance(row, Mapping) else row[0]
    if not ddl:
        _log_unreadable_embedding_dim("SQLite", "no_table")
        return None
    # The digit run is capped and ASCII-checked before ``int()``: a 5000-digit
    # ``float[N]`` (or any overlong run) is refused as out of range instead of
    # raising the int-string-limit ``ValueError`` the other readers already
    # refuse typed. ``_width_from_digits`` returns None for an overlong or
    # non-ASCII run, so an unreadable width never crashes the reader.
    text = _strip_ddl_comments(str(ddl))
    # Parse the declared embedding column exactly: the vec0 DDL's own
    # ``embedding float[N]`` declaration. If the DDL uses the ``float`` type
    # name on the embedding column under a different column name (some vec0
    # fixtures), fall back to the single vector-typed column declaration;
    # a ``float[N]`` decoy elsewhere in the DDL (a comment, a metric argument)
    # is never a candidate.
    declared = [match.group(1) for match in _VEC0_DECLARED_EMBEDDING_RE.finditer(text)]
    raw_widths = declared if declared else [match.group(1) for match in _VEC0_EMBEDDING_COLUMN_RE.finditer(text)]
    widths: list[int] = []
    refused_overlong = False
    for digits in raw_widths:
        width = _width_from_digits(digits)
        if width is None:
            refused_overlong = True
            continue
        widths.append(width)
    if refused_overlong and not widths:
        # Every ``float[N]`` declaration carried an overlong digit run: the
        # shape is a vector, the width is not reportable.
        _log_unreadable_embedding_dim("SQLite", "out_of_range")
        return None
    if not widths:
        _log_unreadable_embedding_dim("SQLite", "not_vector")
        return None
    if len(widths) > 1:
        _log_unreadable_embedding_dim("SQLite", "ambiguous")
        return None
    return validate_embedding_width(widths[0], "SQLite")


async def read_postgres_embedding_column_dim(conn: Any) -> int | None:
    """The live width of Postgres' ``memories.embedding`` column, or None.

    ``None`` means "could not be determined": the table is absent
    (``no_table``), the column was dropped (``no_column``), the column
    carries no vector width (``not_vector``), or the catalog read failed
    (``probe_error``). Each outcome logs exactly one WARNING with its reason
    code. Never a guess.
    """
    try:
        column_type = await conn.fetchval(_POSTGRES_EMBEDDING_DIM_SQL)
    except Exception:  # pragma: no cover - catalog privileges vary
        _log_unreadable_embedding_dim("Postgres", "probe_error")
        return None
    if column_type is None:
        # The regclass lookup answered: no ``memories`` table, or no
        # ``embedding`` column on it. The statement distinguishes neither,
        # so the table is the common case (a fresh database).
        _log_unreadable_embedding_dim("Postgres", "no_table")
        return None
    return _validated_vector_type_width(column_type, "Postgres")


def _validated_vector_type_width(column_type: Any, engine: str) -> int | None:
    """The width inside a Postgres/MySQL-family type string, validated.

    Accepts the shapes ``format_type`` and ``information_schema`` actually
    report for a vector column — ``vector(N)``, ``VECTOR(N)``,
    ``VECTOR(N, <element type>)`` and the vec0-style ``float[N]`` /
    ``halfvec[N]`` / ``sparsevec[N]`` forms — through the same
    :func:`_vector_type_width` the column-level validator uses. Any other
    type string (``character varying(255)``, ``numeric(10,2)``, ``bit(8)``,
    an enum) carries no vector width and reads as ``not_vector``; a digit
    run above the shared range reads as ``out_of_range``. Each outcome logs
    exactly one WARNING.
    """
    text = str(column_type).strip()
    width = _vector_type_width(text)
    if width is None:
        # ``format_type`` schema-qualifies the type it reports, so the vector
        # shape may carry an optional ``identifier.`` prefix here too.
        if (
            re.match(r"^(?:[A-Za-z_][A-Za-z0-9_$]*\.)?(?:vector|halfvec|sparsevec)\s*[\[(]", text, re.IGNORECASE)
            is not None
        ):
            # A vector declaration whose width is not a plain in-range digit
            # run (a ``*`` dimension, an overlong digit run): the shape is a
            # vector, the width is not reportable.
            _log_unreadable_embedding_dim(engine, "out_of_range")
            return None
        _log_unreadable_embedding_dim(engine, "not_vector")
        return None
    return validate_embedding_width(width, engine)


async def read_mysql_embedding_column_dim(conn: Any, table: str, column: str) -> int | None:
    """The live width of a MySQL/MariaDB VECTOR column, or None.

    ``None`` means "could not be determined": the table is absent from the
    current database (``no_table``), the column is absent (``no_column``),
    the column type carries no vector width (``not_vector``), or the read
    failed (``probe_error``). Each outcome logs exactly one WARNING with its
    reason code. The read is restricted to ``TABLE_SCHEMA = DATABASE()`` so
    a same-named table in another database cannot supply a width.
    """
    try:
        async with conn.cursor() as cursor:
            await cursor.execute(_MYSQL_EMBEDDING_DIM_SQL, (table, column))
            rows = await cursor.fetchall()
    except Exception:  # pragma: no cover - catalog privileges vary
        _log_unreadable_embedding_dim("MySQL", "probe_error")
        return None
    if not rows:
        # One statement answers both "no table in this database" and "no
        # column on it"; the table is the common case for a fresh database.
        _log_unreadable_embedding_dim("MySQL", "no_table")
        return None
    if len(rows) > 1:
        # ``TABLE_SCHEMA = DATABASE()`` plus one table name plus one column
        # name is unique in ``information_schema.COLUMNS``; two rows mean the
        # read is not looking at what it claims to.
        _log_unreadable_embedding_dim("MySQL", "ambiguous")
        return None
    row = rows[0]
    column_type = row.get("COLUMN_TYPE") if isinstance(row, Mapping) else row[0]
    if column_type is None:
        _log_unreadable_embedding_dim("MySQL", "no_column")
        return None
    return _validated_vector_type_width(column_type, "MySQL")


async def read_oracle_embedding_column_dim(conn: Any) -> int | None:
    """The live width of Oracle's ``memories.embedding`` column, or None.

    Oracle 23ai reports ``ALL_TAB_COLUMNS.DATA_TYPE`` as the bare string
    ``VECTOR`` with no width. Read the current owner's DDL through
    ``DBMS_METADATA.GET_DDL``, materialize each returned CLOB, and parse the
    EMBEDDING column declaration as a column list (see
    :func:`_oracle_ddl_column_entries`): only a column whose identifier is
    exactly ``EMBEDDING`` (unquoted, case-insensitive) or exactly
    ``"EMBEDDING"`` (quoted, case-sensitive) with a fixed
    ``VECTOR(<digits>[, <element type>])`` type can supply a width.

    ``None`` means the width could not be determined, and each outcome logs
    exactly one WARNING with its reason code: ``no_table`` (the owner has no
    MEMORIES table), ``not_vector`` (a non-vector embedding column),
    ``flexible_dimension`` (``VECTOR(*, ...)``), ``ambiguous`` (two matching
    declarations), ``out_of_range`` (a width outside the shared range), or
    ``probe_error`` (the catalog read failed). It is never a guessed width.

    The catalog read is owner-scoped: a connection that reaches ``MEMORIES``
    through a grant on another owner's object sees zero rows here. That case
    is logged once (at WARNING) so an operator can tell a disabled guard from
    a passed one.
    """
    from mnemos.persistence.oracle_helpers import _materialize_value

    rows: Any = None
    cursor = None
    try:
        cursor = await _maybe_await(conn.cursor)
        await _maybe_await(cursor.execute, _ORACLE_EMBEDDING_DIM_SQL)
        rows = await _maybe_await(cursor.fetchall)
    except Exception:
        _log_unreadable_embedding_dim("Oracle", "probe_error")
        return None
    finally:
        if cursor is not None:
            await _maybe_await(cursor.close)

    if not rows:
        # The owner-scoped read found no MEMORIES row: either the owner has
        # no MEMORIES table, or the connection reaches it only through a
        # grant on another owner's object (which this scope cannot see).
        # Either way the startup dimension guard is disabled for this
        # connection, so the outcome is logged once with the stable reason
        # code AND the operator-facing explanation.
        _log_unreadable_embedding_dim("Oracle", "no_table")
        _LOG.warning(
            "Oracle embedding column width probe found no MEMORIES table owned by the "
            "current schema (SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')); the startup "
            "dimension guard is disabled for this connection. A MEMORIES table reached "
            "only through a grant on another owner's object is invisible to this "
            "owner-scoped read."
        )
        return None

    for row in rows:
        try:
            if isinstance(row, Mapping):
                ddl = row.get("ddl")
                if ddl is None:
                    ddl = next(iter(row.values()), None)
            else:
                ddl = row[0]
        except (IndexError, TypeError):
            continue

        # The async python-oracledb driver returns LOBs as AsyncLOB values
        # whose read() is a coroutine; the sync driver's read() is synchronous.
        ddl = await _materialize_value(ddl)
        if not ddl:
            continue

        try:
            width, reason = _oracle_ddl_embedding_width(str(ddl))
        except Exception:  # pragma: no cover - the parser is total by construction
            # A probe never raises: an unexpected parser failure is a
            # probe error, reported like every other unreadable outcome.
            _log_unreadable_embedding_dim("Oracle", "probe_error")
            return None
        if width is None:
            _log_unreadable_embedding_dim("Oracle", reason or "no_column")
            return None
        return width

    _log_unreadable_embedding_dim("Oracle", "no_table")
    return None


async def read_db2_embedding_column_dim(conn: Any) -> int | None:
    """The live width of Db2's ``memories.embedding`` column, or None.

    Db2 reports the vector type through ``SYSCAT.COLUMNS.TYPENAME`` and
    the width through ``SYSCAT.COLUMNS.LENGTH``. The catalog query is
    restricted to ``CURRENT SCHEMA``. ``LENGTH`` is accepted only as an
    exact integer (bool and non-integral floats refused, an integral
    ``Decimal`` accepted) inside the shared width range; ``None`` means the
    width could not be determined, and each outcome logs exactly one
    WARNING with its reason code: ``no_table`` (no MEMORIES table in the
    current schema), ``no_column`` (no EMBEDDING column on it),
    ``not_vector`` (TYPENAME is not VECTOR), ``out_of_range`` (LENGTH is
    not an exact integer in range), ``ambiguous`` (two catalog rows), or
    ``probe_error`` (the catalog read failed).
    """
    row: Any = None
    cursor = None
    try:
        cursor = await _maybe_await(conn.cursor)
        await _maybe_await(cursor.execute, _DB2_EMBEDDING_DIM_SQL)
        row = await _maybe_await(cursor.fetchone)
    except Exception:
        _log_unreadable_embedding_dim("Db2", "probe_error")
        return None
    finally:
        if cursor is not None:
            await _maybe_await(cursor.close)

    if row is None:
        # The current schema has no MEMORIES.EMBEDDING catalog row: either
        # the table is absent or the column was dropped. The statement
        # distinguishes neither; the table is the common case.
        _log_unreadable_embedding_dim("Db2", "no_table")
        return None

    try:
        if isinstance(row, Mapping):
            typename = row.get("TYPENAME")
            length = row.get("LENGTH")
        else:
            typename, length = row[0], row[1]
    except (IndexError, TypeError):
        _log_unreadable_embedding_dim("Db2", "no_column")
        return None

    if typename is None or str(typename).strip().upper() != "VECTOR":
        _log_unreadable_embedding_dim("Db2", "not_vector")
        return None

    # The Db2 driver may report ``SYSCAT.COLUMNS.LENGTH`` as a ``Decimal``
    # (the ibm_db_dbi driver returns numeric catalog columns as Decimal). The
    # shared validator refuses every Decimal, so an integral Decimal is
    # converted to an exact int HERE, at the Db2 reader boundary only — the
    # one place that knows the driver's numeric type. A non-integral Decimal
    # (``Decimal('1024.5')``), ``Decimal('Infinity')`` or ``Decimal('sNaN')``
    # is NOT integral and is refused (``out_of_range``), never truncated.
    # Every other engine still hands ``validate_embedding_width`` its raw
    # reading and an integral Decimal there stays refused.
    if isinstance(length, Decimal):
        if length.is_finite() and length == length.to_integral_value():
            length = int(length)
        else:
            _log_unreadable_embedding_dim("Db2", "out_of_range")
            return None

    return validate_embedding_width(length, "Db2")


async def _execute_postgres_statement(conn: Any, statement: str, path: Path, *, in_transaction: bool) -> None:
    if statement.lstrip().upper().startswith("GRANT "):
        _LOG.debug("Skipping runtime GRANT in %s; schema owner DSNs do not require installer role grants.", path.name)
        return
    if in_transaction:
        await conn.execute("SAVEPOINT mnemos_schema_replay")
    try:
        await conn.execute(statement)
    except Exception as exc:
        if _is_benign_postgres_error(statement, exc):
            if in_transaction:
                await conn.execute("ROLLBACK TO SAVEPOINT mnemos_schema_replay")
                await conn.execute("RELEASE SAVEPOINT mnemos_schema_replay")
            _LOG.debug("Skipping idempotent Postgres migration replay in %s: %s", path.name, _first_line(exc))
            return
        raise RuntimeError(
            f"Postgres schema migration {path.name} failed at `{_statement_head(statement)}`: {exc}"
        ) from exc
    else:
        if in_transaction:
            await conn.execute("RELEASE SAVEPOINT mnemos_schema_replay")


async def _resize_empty_postgres_embedding(
    conn: Any, embedding_dim: int, current_type: str | None, target_type: str
) -> None:
    """Resize the embedding column while it holds no vector. The caller holds the table lock."""
    non_null_rows = await conn.fetchval("SELECT COUNT(*) FROM memories WHERE embedding IS NOT NULL")
    if int(non_null_rows or 0) > 0:
        # M8: a populated column at a disagreeing width is a structured
        # mismatch on EVERY engine, not a plain RuntimeError here. The
        # shared constructor carries configured_dim, column_dim, engine
        # and code; the message never carries a DSN, password or host.
        error = embedding_dim_mismatch_error(
            embedding_dim,
            current_type,
            engine="postgres",
        )
        if error is not None:
            raise error
        # Unreachable: current_type is a vector type string (checked by
        # the != comparison above), so embedding_dim_mismatch_error will
        # return non-None. The fallback is removed to satisfy the
        # requirement that ALL engines raise EmbeddingDimMismatch.
        raise EmbeddingDimMismatch(  # pragma: no cover - defensive
            f"memories.embedding is {current_type or 'missing'} but MNEMOS_EMBEDDING_DIM={embedding_dim}; "
            "refusing to resize a populated embedding column. Re-embed or clear embeddings before changing dims.",
            configured_dim=embedding_dim,
            column_dim=0,  # Will never be used; this line is unreachable.
            engine="postgres",
        )
    await conn.execute("DROP INDEX IF EXISTS idx_memories_embedding")
    await conn.execute(f"ALTER TABLE memories ALTER COLUMN embedding TYPE {target_type} USING NULL")


async def _postgres_embedding_type(conn: Any) -> str | None:
    return await conn.fetchval(
        """
        SELECT format_type(atttypid, atttypmod)
        FROM pg_attribute
        WHERE attrelid = 'memories'::regclass
          AND attname = 'embedding'
          AND NOT attisdropped
        """
    )


async def _ensure_postgres_embedding_shape(conn: Any, embedding_dim: int) -> None:
    target_type = f"vector({embedding_dim})"
    if await _postgres_embedding_type(conn) != target_type:
        # Look again and resize under one lock: another process may have
        # resized the column or stored a vector since, and the resize
        # discards what the column holds.
        async with conn.transaction():
            await conn.execute("LOCK TABLE memories IN ACCESS EXCLUSIVE MODE")
            current_type = await _postgres_embedding_type(conn)
            if current_type != target_type:
                await _resize_empty_postgres_embedding(conn, embedding_dim, current_type, target_type)

    index_method = await conn.fetchval(
        """
        SELECT am.amname
        FROM pg_class idx
        JOIN pg_index i ON i.indexrelid = idx.oid
        JOIN pg_am am ON am.oid = idx.relam
        WHERE idx.relname = 'idx_memories_embedding'
        """
    )
    if index_method != "hnsw":
        await conn.execute("DROP INDEX IF EXISTS idx_memories_embedding")
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_memories_embedding "
            f"ON memories USING hnsw (embedding vector_cosine_ops){hnsw_index_options_fragment()}"
        )


#: ``SQL0668N ... reason code "7" on table "SCHEMA.TABLE"`` -- Db2 has put the
#: table in reorg-pending state and refuses further operations on it until a
#: REORG runs.
_DB2_REORG_PENDING_RE = re.compile(
    r'SQL0668N.*?reason code\s*"7".*?on table\s*"([A-Za-z0-9_$#.]+)"',
    re.IGNORECASE | re.DOTALL,
)


def _db2_reorg_pending_table(exc: Exception) -> str | None:
    """Return the table Db2 wants reorganised, if that is what failed."""
    match = _DB2_REORG_PENDING_RE.search(str(exc))
    return match.group(1) if match else None


async def _execute_cursor_statement(cursor: Any, statement: str, path: Path, backend: str) -> None:
    if backend == "db2" and _should_skip_db2_vector_index(statement):
        _LOG.warning("Skipping Db2 vector index creation because DB2_VECTOR_INDEXING is not enabled.")
        return
    try:
        await _maybe_await(cursor.execute, statement)
    except Exception as exc:
        if backend == "oracle" and _is_benign_oracle_error(statement, exc):
            _LOG.debug("Skipping idempotent Oracle migration replay in %s: %s", path.name, _first_line(exc))
            return
        if backend == "db2" and _is_benign_db2_error(statement, exc):
            _LOG.debug("Skipping idempotent Db2 migration replay in %s: %s", path.name, _first_line(exc))
            return
        # Db2 puts a table into reorg-pending after REORG-recommended ALTERs
        # and then refuses everything else on it. 0050_lifecycle_workers.sql
        # issues nine consecutive ALTERs against deletion_requests and then
        # creates an index on it, so a real 6.0.1 database could not migrate
        # to 6.1 at all:
        #
        #   SQL0668N Operation not allowed for reason code "7" on table
        #   "DB2INST1.DELETION_REQUESTS"
        #
        # Reorganise and retry once. This is deliberately handled here rather
        # than by adding a REORG to the .sql: migrations carry no
        # applied-state table and are replayed on every start, so an
        # unconditional REORG would rewrite the table on every boot. Doing it
        # on the error means it runs only when Db2 actually asks for it.
        if backend == "db2":
            table = _db2_reorg_pending_table(exc)
            if table:
                _LOG.warning(
                    "Db2 reports %s in reorg-pending state during %s; reorganising and retrying.",
                    table,
                    path.name,
                )
                await _maybe_await(cursor.execute, f"CALL SYSPROC.ADMIN_CMD('REORG TABLE {table}')")
                await _maybe_await(cursor.execute, statement)
                return
        raise RuntimeError(
            f"{backend.upper()} schema migration {path.name} failed at `{_statement_head(statement)}`: {exc}"
        ) from exc


def _is_benign_postgres_error(statement: str, exc: Exception) -> bool:
    state = getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", "")
    head = _sql_head(statement)
    if state in _PG_UNDEFINED_STATES and head.startswith(("GRANT ", "DROP POLICY ")):
        return True
    # 23505 (unique_violation) is ONLY benign for replay of a static
    # seed INSERT into one of the curated seed tables; never for
    # constraint or index creation. The earlier blanket suppression
    # masked real failures: a CREATE INDEX / ALTER TABLE ADD CONSTRAINT
    # whose unique-index collision was actually a logic bug now surfaces
    # as a hard migration failure instead of being silently swallowed.
    if state == "23505" and head.startswith("INSERT "):
        return _is_idempotent_seed_insert(head)
    return False


def _sql_head(statement: str) -> str:
    """Uppercased statement with leading SQL comments and blank lines removed.

    Migration files open with `--` banner comments, and the splitter hands the
    comment block to the executor along with the statement it precedes. A bare
    `statement.lstrip().upper()` therefore starts with "---", so any guard using
    `startswith("ALTER ")` / `startswith("INSERT ")` silently never matched on a
    real migration -- only in unit tests that passed a bare statement.

    That is how a benign-error guard can pass its own tests and still not fire
    in production: 0050_lifecycle_workers.sql aborted a fresh Oracle 6.1 install
    even with ORA-01451 listed as benign.
    """
    for line in statement.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        return stripped.upper()
    return ""


def _is_benign_oracle_error(statement: str, exc: Exception) -> bool:
    text = str(exc)
    head = _sql_head(statement)
    if any(
        code in text
        for code in (
            "ORA-00955",
            "ORA-01408",
            "ORA-01430",
            "ORA-02260",
            "ORA-02261",
            "ORA-02275",
            "ORA-04081",
        )
    ):
        return True
    # ORA-01451 / ORA-01442: the column is ALREADY in the nullability the
    # statement asks for. Oracle rejects the no-op where Postgres accepts
    # `DROP NOT NULL` idempotently, so a forward-only migration that relaxes a
    # column aborts the moment the column is already relaxed. That is the
    # desired end state, not a failure.
    #
    # Scoped to ALTER, like ORA-00001 is scoped to INSERT below: these codes
    # only describe an already-satisfied nullability change, and blanket
    # forgiveness would hide genuine errors elsewhere.
    #
    # Found by running the 6.1 migrations against Oracle 23.26.1-ee: a FRESH
    # schema failed on 0050_lifecycle_workers.sql at
    # `ALTER TABLE deletion_requests MODIFY (memory_id NULL)`, so a clean
    # Oracle install of 6.1 could not complete provisioning at all.
    if ("ORA-01451" in text or "ORA-01442" in text) and head.startswith("ALTER "):
        return True
    # ORA-00001 (unique constraint violated) is ONLY benign for replay of
    # a static seed INSERT into a curated seed table; never for
    # constraint / index creation.
    if "ORA-00001" in text and head.startswith("INSERT "):
        return _is_idempotent_seed_insert(head)
    return False


def _is_benign_db2_error(statement: str, exc: Exception) -> bool:
    text = str(exc)
    head = _sql_head(statement)
    if any(state in text for state in _DB2_BENIGN_STATES):
        return True
    if "CREATE VECTOR INDEX" in statement.upper() and any(code in text for code in _DB2_VECTOR_INDEX_BENIGN_CODES):
        return True
    # 23505 (unique_violation) on Db2 is only benign for replay of a
    # static seed INSERT; the original blanket suppression let genuine
    # CREATE INDEX / ADD CONSTRAINT failures (e.g. a partial-then-recovered
    # prior run leaving a half-built unique index) silently pass.
    if "23505" in text and head.startswith("INSERT "):
        return _is_idempotent_seed_insert(head)
    return False


#: Seed tables whose static INSERT statements are safe to replay (a
#: unique_violation on these means "this exact row was already inserted
#: by a prior run" and is benign). Restricted to the seeded-reference
#: tables; identity / memory / state / kg rows are inserted by the
#: application, not by migrations, so they are never on this list.
_IDEMPOTENT_SEED_TABLES: frozenset[str] = frozenset(
    {
        "subscription_plans",
        "memory_category_decay",
        "model_registry",
    }
)


def _is_idempotent_seed_insert(head: str) -> bool:
    """True only when ``head`` is an ``INSERT INTO <table> ...`` against
    one of the curated seed tables. The parser is intentionally
    conservative -- it only matches the table identifier immediately
    after ``INSERT INTO`` and rejects anything else (CTEs, ``INSERT
    INTO ... SELECT``, multi-table INSERTs, etc.).
    """
    if not head.startswith("INSERT "):
        return False
    rest = head[len("INSERT ") :].lstrip()
    if not rest.upper().startswith("INTO "):
        return False
    rest = rest[len("INTO ") :].lstrip()
    # Match the bare table identifier; strip trailing characters that
    # belong to a column list or VALUES clause.
    ident_chars = []
    for ch in rest:
        if ch.isalnum() or ch == "_":
            ident_chars.append(ch)
        else:
            break
    if not ident_chars:
        return False
    table = "".join(ident_chars).lower()
    return table in _IDEMPOTENT_SEED_TABLES


def _should_skip_db2_vector_index(statement: str) -> bool:
    if "CREATE VECTOR INDEX" not in statement.upper():
        return False
    raw = db2_vector_indexing_override()
    return raw is not None and raw.strip().upper() not in {"YES", "ON", "TRUE", "1"}


async def _maybe_await(value: Any, *args: Any, **kwargs: Any) -> Any:
    result = value(*args, **kwargs) if callable(value) else value
    return await result if inspect.isawaitable(result) else result


async def _commit_if_available(conn: Any) -> None:
    commit = getattr(conn, "commit", None)
    if commit is not None:
        await _maybe_await(commit)


async def _rollback_if_available(conn: Any) -> None:
    """Attempt to rollback the connection's transaction.

    This is safe to call even if:
    - The connection has no rollback method (some drivers auto-commit)
    - The transaction was already rolled back server-side (SQL0911N)
    - The connection is in an error state

    A failed rollback retires the Db2 pool connection before the next attempt.
    """
    try:
        rollback = getattr(conn, "rollback", None)
        if rollback is not None:
            await _maybe_await(rollback)
    except Exception:
        conn._mnemos_discard = True
        _LOG.warning("Discarding Db2 migration connection after rollback failed", exc_info=True)


def _default_build_parallelism() -> int:
    cores = os.cpu_count() or 4
    return max(2, int(cores * 0.75))


def _statement_head(statement: str) -> str:
    for line in statement.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith("--"):
            return stripped[:120]
    return statement.strip()[:120]


def _first_line(exc: Exception) -> str:
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


__all__ = [
    "EMBEDDING_WIDTH_MAX",
    "EMBEDDING_WIDTH_MIN",
    "db2_migration_paths",
    "ensure_db2_schema",
    "ensure_oracle_schema",
    "ensure_postgres_schema",
    "oracle_migration_paths",
    "postgres_migration_paths",
    "render_migration_sql",
    "check_db2_embedding_dim",
    "check_oracle_embedding_dim",
    "embedding_dimension_mismatch",
    "embedding_dimension_mismatch_attributes",
    "embedding_dim_mismatch_error",
    "read_db2_embedding_column_dim",
    "read_mysql_embedding_column_dim",
    "read_oracle_embedding_column_dim",
    "read_postgres_embedding_column_dim",
    "read_sqlite_embedding_column_dim",
    "resolve_embedding_dim",
    "validate_embedding_width",
    "warn_embedding_dimension_mismatch",
    "split_db2_statements",
    "split_oracle_statements",
    "split_postgres_statements",
]
