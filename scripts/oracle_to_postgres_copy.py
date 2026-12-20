#!/usr/bin/env python3
"""Copy the live Oracle MNEMOS schema (MNEMOS + Hive tables) into postgres, table by table, with row-count parity.

Usage:
  oracle_to_postgres_copy.py --oracle USER/PW@HOST:PORT/SERVICE --pg postgresql://... --target mnemos|hive [--tables a,b] [--dry-run]

* target ``mnemos``: every BASE TABLE of the postgres database whose name exists in Oracle (same name).
* target ``hive``: the hive bus tables; postgres name -> Oracle name via HIVE_MAP (hive.persistence.oracle._TABLE_MAP)
  plus the un-prefixed control tables.
* Columns: intersection of both sides by name; columns only on one side are reported, never guessed.
* Values are converted by the postgres column type (json/jsonb, uuid, bytea, timestamps, numerics, booleans, text).
  ``vector`` columns are skipped (embeddings are regenerated after the copy), and so are generated columns.
* The target table is TRUNCATEd first (the run is a full reload), COPY in batches, then identity/serial sequences
  are set past max(id) and the row count is compared with Oracle's.
* After the copy, every foreign key on the copied tables is checked for orphan rows (row counts alone never
  prove FK validity). With ``--staging-suffix`` the copy lands in staging tables, validation runs there, and
  the live tables are swapped in one transaction only with ``--cutover`` on a clean validation.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import decimal
import json
import os
import re
import sys
import time
import uuid


HIVE_MAP = {
    "agents": "hive_agents",
    "jobs": "hive_jobs",
    "messages": "hive_messages",
    "events": "hive_events",
    "hive_cache": "hive_cache",
    "scheduled_jobs": "hive_scheduled_jobs",
    "worker_kind_stats": "hive_worker_kind_stats",
    "job_audit_log": "hive_job_audit_log",
    "job_result_history": "hive_job_result_history",
    "capacity_ledger": "capacity_ledger",
    "capacity_usage": "capacity_usage",
}
#: (postgres table, postgres column) -> Oracle column, where the two schemas renamed a column
RENAMES = {("model_registry", "raw"): "raw_payload"}
BATCH = 5000
#: (table, column) NOT NULL without a default on the postgres side (Oracle allowed NULL there)
NOT_NULL_NO_DEFAULT: set[tuple[str, str]] = set()
TEXT_TYPES = {"text", "character varying", "character"}
UTC = dt.timezone.utc


def ora_connect(spec: str):
    import oracledb  # imported here so the conversion helpers import (and test) without the driver

    user, rest = spec.split("/", 1)
    pw, dsn = rest.rsplit("@", 1)
    oracledb.defaults.fetch_lobs = False  # CLOB -> str, BLOB -> bytes
    return oracledb.connect(user=user, password=pw, dsn=dsn)


#: lower-cased column name -> the exact Oracle identifier (a reserved word such as ``mode`` was created quoted lower)
ORA_NAMES: dict[tuple[str, str], str] = {}


def ora_columns(cur, table: str) -> dict[str, str]:
    cur.execute("select column_name, data_type from user_tab_columns where table_name = :t", t=table.upper())
    out = {}
    for c, t in cur.fetchall():
        out[c.lower()] = t
        ORA_NAMES[(table.upper(), c.lower())] = c
    return out


def qi(name: str) -> str:
    """A double-quoted SQL identifier (embedded quotes doubled)."""
    return '"' + name.replace('"', '""') + '"'


# A Postgres identifier as accepted by this script everywhere an identifier
# reaches SQL text (unquoted or quoted): letters/digits/underscore (cannot
# start with a digit) plus the $ continuation character Postgres allows.
# Anything else -- a dot, a quoting character, whitespace, ``;`` -- is
# refused rather than quoted, so a typo or a hostile catalog entry cannot
# silently target a different (or a multi-part) name. Shared by
# ``--drop-constraints``, ``--staging-suffix``, and the FK validation path.
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _check_ident(name: str, what: str) -> str:
    """Return ``name`` if it is a safe bare identifier; raise ValueError otherwise.

    Identifiers interpolated into SQL text (via ``qi`` or ``$n::regclass``)
    are checked against :data:`_IDENT_RE` before use. ``qi`` alone already
    makes injection impossible for a well-formed name, but a name that does
    not even look like an identifier signals a bug upstream (or a hostile
    catalog entry), and refusing it loudly is safer than quoting it into a
    query that would then target a relation the operator did not mean.
    """
    if not _IDENT_RE.match(name):
        raise ValueError(f"unsafe {what} name {name!r}: expected an unquoted identifier")
    return name


def sequence_sync_query(table: str, column: str) -> str:
    # ``setval`` takes a ``regclass`` first argument, but the sequence name is
    # bound (never interpolated). Cast through ``text`` so the placeholder's
    # inferred type stays ``text`` -- which every driver can encode -- and the
    # server performs the ``text -> regclass`` coercion. Recasting the sequence
    # name to text at runtime keeps the injection surface at zero while
    # working regardless of the client's type-OID handling. The table and
    # column identifiers are quoted by ``qi``; callers validate them against
    # :data:`_IDENT_RE` first (see ``sync_sequences`` / ``cutover_staging``).
    return f"select setval($1::text::regclass, coalesce((select max({qi(column)}) from {qi(table)}), 0) + 1, false)"


def parse_drop_constraint(spec: str) -> tuple[str, str]:
    """``table.constraint`` -> ``(table, constraint)``; ValueError otherwise.

    ``--drop-constraints`` is operator input, so it is validated as a strict
    two-part ``table.constraint`` pair before either part reaches
    ``ALTER TABLE``. ``qi`` already makes identifier-based injection
    impossible, but it would ALSO happily quote ``"a.b"`` / ``"x y"`` /
    ``"t; DROP"`` as one legal identifier, and ``spec.split(".", 1)`` alone
    turns a missing dot into an unhandled ``ValueError`` from ``main``. Both
    are operator errors that deserve a message naming the offending spec.
    """
    spec = spec.strip()
    table, dot, cname = spec.partition(".")
    if not dot or not table or not cname:
        raise ValueError(f"--drop-constraints entry {spec!r} is not 'table.constraint'")
    for part, label in ((table, "table"), (cname, "constraint")):
        if not _IDENT_RE.match(part):
            raise ValueError(
                f"--drop-constraints entry {spec!r} has an invalid {label} "
                f"name {part!r} (expected an unquoted identifier)"
            )
    return table, cname


def drop_constraint_specs(raw: str) -> list[tuple[str, str]]:
    """Parse the whole ``--drop-constraints`` argument (comma-separated)."""
    return [parse_drop_constraint(s) for s in raw.split(",") if s.strip()]


def to_json_text(v):
    if v is None:
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, default=str, ensure_ascii=False)
    if isinstance(v, bytes):
        v = v.decode()
    return str(v)


def converter(pg_type: str, ora_type: str):
    """Return a value converter for one column (postgres data_type/udt_name vs Oracle data_type)."""
    t = pg_type
    if t in ("json", "jsonb"):

        def f(v):
            s = to_json_text(v)
            if s is None:
                return None
            try:
                json.loads(s)
                return s
            except ValueError:
                return json.dumps(s)  # a non-JSON text in a json column: keep it as a JSON string

        return f
    if t == "uuid":

        def f(v):
            if v is None:
                return None
            if isinstance(v, bytes):
                if len(v) == 16:
                    return uuid.UUID(bytes=v)
                v = v.decode(errors="replace")
            try:
                return uuid.UUID(str(v))
            except ValueError:
                # a hand-written id (e.g. model_registry 'claude-opus-4-8') in a uuid column: deterministic uuid5
                return uuid.uuid5(uuid.NAMESPACE_URL, f"ora2pg:{v}")

        return f
    if t == "bytea":
        return lambda v: None if v is None else (v if isinstance(v, bytes) else str(v).encode())
    if t in ("timestamp with time zone", "timestamptz"):

        def f(v):
            if v is None:
                return None
            if isinstance(v, (int, float, decimal.Decimal)):
                return dt.datetime.fromtimestamp(float(v), UTC)
            if isinstance(v, dt.datetime):
                return v if v.tzinfo else v.replace(tzinfo=UTC)
            return dt.datetime.fromisoformat(str(v))

        return f
    if t in ("timestamp without time zone", "timestamp"):

        def f(v):
            if v is None:
                return None
            if isinstance(v, (int, float, decimal.Decimal)):
                return dt.datetime.fromtimestamp(float(v), UTC).replace(tzinfo=None)
            if not isinstance(v, dt.datetime):
                v = dt.datetime.fromisoformat(str(v))
            return v.astimezone(UTC).replace(tzinfo=None) if v.tzinfo else v

        return f
    if t == "date":
        return lambda v: None if v is None else (v.date() if isinstance(v, dt.datetime) else v)
    if t in ("integer", "bigint", "smallint"):

        def f(v):
            if v is None:
                return None
            if isinstance(v, bool):
                return int(v)
            return int(v)

        return f
    if t in ("double precision", "real"):
        return lambda v: None if v is None else float(v)
    if t == "numeric":
        return lambda v: None if v is None else decimal.Decimal(str(v))
    if t == "boolean":

        def f(v):
            if v is None:
                return None
            if isinstance(v, str):
                return v.strip().lower() in ("1", "t", "true", "y", "yes")
            return bool(v)

        return f
    if t == "ARRAY":

        def f(v):
            if v is None:
                return None
            if isinstance(v, (list, tuple)):
                return [str(x) for x in v]
            try:
                parsed = json.loads(to_json_text(v))
                return [str(x) for x in parsed] if isinstance(parsed, list) else [str(parsed)]
            except ValueError:
                return [str(v)]

        return f

    # text / varchar / anything else: text
    def f(v):
        if v is None:
            return None
        if isinstance(v, (dict, list)):
            return json.dumps(v, default=str, ensure_ascii=False)
        if isinstance(v, bytes):
            return v.hex() if ora_type == "RAW" else v.decode(errors="replace")
        if isinstance(v, dt.datetime):
            return v.isoformat()
        if isinstance(v, decimal.Decimal):
            return str(v)
        return str(v)

    return f


async def pg_columns(conn, table: str) -> list[tuple[str, str, bool]]:
    """Return ``(column, data_type, generated)`` for the visible ``table``.

    ``generated`` is True for stored generated columns and ``GENERATED ALWAYS``
    identity columns: the copy never writes those (known limitation: their Oracle
    values are not carried; MNEMOS schemas use serial/BY DEFAULT keys), and the staging/cutover path
    must not build a ``SELECT *`` insert that postgres would reject for them.
    Serial and ``GENERATED BY DEFAULT`` identity columns are copied. ``information_schema.columns``
    reports stored generated columns via ``is_generated``; identity columns
    are detected through ``is_identity`` and ``identity_generation``; only
    ``GENERATED ALWAYS`` identity is treated as generated. The schema filter matches the rest of the script, which
    always resolves tables through ``current_schema()``.
    """
    rows = await conn.fetch(
        "select column_name, data_type, udt_name, is_generated, is_identity, identity_generation, column_default, is_nullable "
        "from information_schema.columns "
        "where table_schema = current_schema() and table_name = $1 order by ordinal_position",
        table,
    )
    out = []
    for r in rows:
        dtp = r["data_type"]
        if dtp == "USER-DEFINED":
            dtp = r["udt_name"]
        # Only columns postgres refuses to accept values for are skipped: stored generated columns and
        # GENERATED ALWAYS identity columns. Serial and GENERATED BY DEFAULT identity columns take the Oracle
        # values (primary and foreign keys must survive the copy); their sequences are moved past the copied
        # maximum afterwards.
        is_stored_gen = r["is_generated"] == "ALWAYS"
        is_always_identity = r["is_identity"] == "YES" and r["identity_generation"] == "ALWAYS"
        generated = is_stored_gen or is_always_identity
        out.append((r["column_name"], dtp, generated))
        if r["is_nullable"] == "NO" and r["column_default"] is None:
            NOT_NULL_NO_DEFAULT.add((table, r["column_name"]))
    return out


async def validate_fks(conn, tables: list[str], table_map: dict | None = None) -> list[dict]:
    """Check every foreign key on ``tables`` for orphan rows in the target.

    Row counts alone cannot prove a copy is sound: with
    ``session_replication_role = replica`` the load order does not matter, but
    an orphan child (or a composite-FK violation) loads fine and only fails
    later when triggers come back. Each violation is reported as its own
    record; an empty list means every FK on the copied tables resolves.
    A NULL (or partly-NULL composite) FK is not an orphan, only a fully
    specified key with no matching parent row is.

    ``table_map`` translates a logical (base) table name to the physical table
    holding the copied rows (a staging table when ``--staging-suffix`` is
    used); parents resolve through the same map and fall back to the base
    table when the parent was not part of the copy.

    Constraint lookup is restricted to the target schema (``current_schema()``
    for both child and parent): the child's namespace alias ``child_ns`` and
    the parent's namespace alias ``parent_ns`` each must equal
    ``current_schema()``, the same schema every other query in this script
    resolves tables through. Without it, a same-named table in another schema
    of the same database would contribute its FK definitions here and the
    orphan query would run against the wrong relation.

    Every identifier that reaches SQL text (physical table names, key columns)
    is validated against :data:`_IDENT_RE` before interpolation, so a hostile
    or malformed catalog entry is refused loudly instead of being quoted into
    a query that would target a relation the operator did not mean.
    """
    if not tables:
        return []
    table_map = table_map or {}
    # The schema filter names each join alias explicitly: ``child_ns`` for the
    # child's namespace and ``parent_ns`` for the parent's. Both must equal
    # ``current_schema()`` -- the same schema every other query in this script
    # resolves tables through -- so a same-named table in another schema of
    # the same database cannot contribute its FK definitions here and have the
    # orphan query run against the wrong relation.
    rows = await conn.fetch(
        "select c.conname as constraint_name, "
        "child.relname as child_table, parent.relname as parent_table, "
        "(select array_agg(a.attname order by u.ord) from unnest(c.conkey) "
        "with ordinality as u(attnum, ord) join pg_attribute a "
        "on a.attrelid = c.conrelid and a.attnum = u.attnum) as child_cols, "
        "(select array_agg(a.attname order by u.ord) from unnest(c.confkey) "
        "with ordinality as u(attnum, ord) join pg_attribute a "
        "on a.attrelid = c.confrelid and a.attnum = u.attnum) as parent_cols, "
        "c.confmatchtype as match_type, (parent_ns.nspname = current_schema()) as parent_local "
        "from pg_constraint c join pg_class child on child.oid = c.conrelid "
        "join pg_class parent on parent.oid = c.confrelid "
        "join pg_namespace child_ns on child_ns.oid = child.relnamespace "
        "join pg_namespace parent_ns on parent_ns.oid = parent.relnamespace "
        "where c.contype = 'f' and child.relname = any($1) "
        "and child_ns.nspname = current_schema()",
        tables,
    )
    violations = []
    for r in rows:
        child_cols = list(r["child_cols"] or [])
        parent_cols = list(r["parent_cols"] or [])
        if (
            not child_cols
            or len(child_cols) != len(parent_cols)
            or r["match_type"] == "f"  # MATCH FULL treats partly-NULL keys as violations; not modeled here
            or not r["parent_local"]  # parent lives in another schema; the orphan query cannot resolve it
        ):
            # A constraint that cannot be checked is a validation failure, never a pass.
            violations.append(
                {
                    "table": r["child_table"],
                    "status": "FK_UNCHECKABLE",
                    "constraint": r["constraint_name"],
                    "parent": r["parent_table"],
                    "columns": child_cols,
                    "orphan_rows": None,
                }
            )
            continue
        # Constraint definitions come from the base tables; the copied rows
        # live in the physical tables (staging when --staging-suffix is used).
        # Every identifier that reaches SQL text is validated against
        # _IDENT_RE first: a name that does not look like an identifier is a
        # bug upstream (or a hostile catalog entry) and is refused loudly.
        child_phys = _check_ident(table_map.get(r["child_table"], r["child_table"]), "child table")
        parent_phys = _check_ident(table_map.get(r["parent_table"], r["parent_table"]), "parent table")
        for col in child_cols:
            _check_ident(col, "child column")
        for col in parent_cols:
            _check_ident(col, "parent column")
        on = " and ".join(f"p.{qi(p)} = c.{qi(k)}" for k, p in zip(child_cols, parent_cols))
        not_null = " and ".join(f"c.{qi(k)} is not null" for k in child_cols)
        # True anti-join: NOT EXISTS checks for the absence of ANY matching
        # parent row over ALL key columns, so a composite violation (first
        # column matches, later column does not) is caught too. The
        # ``not_null`` guard keeps NULL (or partly-NULL composite) child keys
        # out of the count: a NULL FK is not an orphan, only a fully
        # specified key with no matching parent row is.
        # The ``on`` clause is wrapped in parentheses in the NOT EXISTS WHERE
        # to make the SQL structure explicit and avoid any operator precedence
        # ambiguity (though ``and`` is left-associative and the clause is a
        # simple conjunction, the parens document intent).
        orphan_n = await conn.fetchval(
            f"select count(*) from {qi(child_phys)} c "
            f"where {not_null} and not exists ("
            f"select 1 from {qi(parent_phys)} p where ({on})"
            f")"
        )
        if orphan_n:
            violations.append(
                {
                    "table": r["child_table"],
                    "status": "FK_VIOLATION",
                    "constraint": r["constraint_name"],
                    "parent": r["parent_table"],
                    "columns": child_cols,
                    "orphan_rows": orphan_n,
                }
            )
    return violations


_STAGING_MARKER = "oracle_to_postgres_copy staging"


async def ensure_staging_table(conn, pg_table: str, staging: str) -> None:
    """Create an empty staging table with the base table's shape (no FKs).

    The staging table carries column types and defaults so the copy path is
    unchanged; foreign keys stay on the base table, so validation reads the
    constraint definitions from the base and checks the rows in staging.

    ``INCLUDING DEFAULTS`` deliberately does NOT carry identity or stored
    generated columns: ``copy_table`` skips those columns on both sides, so
    the staging table must not carry them either (a ``GENERATED ALWAYS``
    identity column would otherwise reject the copy's explicit column list,
    and a stored generated column would be recomputed from data that never
    arrives). ``INCLUDING IDENTITY`` / ``INCLUDING GENERATED`` are left off
    on purpose; the cutover INSERT names only the copied columns.
    """
    # Only drop a leftover staging table this script created: a live table that merely
    # shares the staging name must never be destroyed.
    existing = await conn.fetchrow(
        "select obj_description(c.oid, 'pg_class') as note from pg_class c "
        "where c.relname = $1 and c.relnamespace = current_schema()::regnamespace and c.relkind in ('r', 'p')",
        staging,
    )
    if existing is not None and existing["note"] != _STAGING_MARKER:
        raise SystemExit(f"refusing to drop {staging!r}: it exists and is not an {_STAGING_MARKER!r} staging table")
    await conn.execute(f"DROP TABLE IF EXISTS {qi(staging)}")
    await conn.execute(f"CREATE TABLE {qi(staging)} (LIKE {qi(pg_table)} INCLUDING DEFAULTS)")
    await conn.execute(f"COMMENT ON TABLE {qi(staging)} IS '{_STAGING_MARKER}'")
    # INCLUDING DEFAULTS copies serial defaults that call the LIVE table's sequences; a staged load must
    # never advance them, so staging keeps no nextval() defaults (the cutover INSERT applies the live ones).
    for row in await conn.fetch(
        "select column_name from information_schema.columns "
        "where table_schema = current_schema() and table_name = $1 and column_default like 'nextval(%'",
        staging,
    ):
        await conn.execute(f"ALTER TABLE {qi(staging)} ALTER COLUMN {qi(row['column_name'])} DROP DEFAULT")
    # LIKE keeps NOT NULL on GENERATED ALWAYS identity and stored generated columns but not their
    # generation, and the copy never writes them: relax NOT NULL there so the load cannot fail on a
    # column that only the base table can fill.
    skipped = await conn.fetch(
        "select column_name from information_schema.columns "
        "where table_schema = current_schema() and table_name = $1 "
        "and (is_generated = 'ALWAYS' or (is_identity = 'YES' and identity_generation = 'ALWAYS')) "
        "and is_nullable = 'NO'",
        pg_table,
    )
    for row in skipped:
        col = row["column_name"]
        await conn.execute(f"ALTER TABLE {qi(staging)} ALTER COLUMN {qi(col)} DROP NOT NULL")


class CutoverCommittedError(RuntimeError):
    """The swap committed (live tables replaced, staging dropped) but a later step failed."""


async def cutover_staging(conn, pairs: list[tuple[str, str, list[str]]]) -> dict:
    """Move validated staging rows into the base tables atomically.

    One transaction: TRUNCATE each base table, INSERT from its staging table,
    DROP the staging table. Either every table swaps or none does, so an
    interruption never leaves a half-moved schema behind.

    The INSERT names the copied columns explicitly instead of ``SELECT *``:
    ``LIKE ... INCLUDING DEFAULTS`` does not carry identity or stored
    generated columns, so staging and base can have different column sets,
    and postgres rejects ``SELECT *`` into a table with a ``GENERATED ALWAYS``
    column. The caller passes the columns the copy actually loaded; a column
    absent from staging falls back to the base table's default.

    The ``copied_columns`` list is intentionally a SUBSET of the live table's
    columns, not the full set. The copy skips:
    - Generated columns (identity/serial): these get values from sequences
    - Vector columns: no Oracle counterpart
    - Columns with no Oracle source: the Oracle table doesn't have them

    This is correct: the Oracle source does not have values for
    PostgreSQL-specific columns, and the cutover should not fabricate them.
    The skipped columns will use their defaults (from the base table schema)
    (the cutover always truncates every base table first: it is a full reload, so an
    omitted column takes its default).

    Raises ValueError if any table has an empty ``cols`` list: a cutover with
    no columns to copy would TRUNCATE the live table and insert nothing, which
    is never the intended outcome (the caller should not have reached this
    point with an empty column list).
    """
    # Validate BEFORE the transaction opens: an empty column list means the
    # copy loaded nothing, and proceeding would TRUNCATE the live table and
    # insert zero rows -- destroying data for no reason.
    for pg_table, staging, cols in pairs:
        if not cols:
            raise ValueError(
                f"cutover refused for {pg_table!r}: empty copied_columns list "
                f"(the copy loaded no columns; proceeding would truncate the live "
                f"table and insert nothing)"
            )
    # Every identifier below reaches SQL text (quoted by ``qi``), so validate
    # them against _IDENT_RE first -- the same guard validate_fks and
    # sync_sequences apply. Refusing an unsafe name BEFORE the transaction
    # opens means a hostile or malformed entry can never reach a TRUNCATE.
    for pg_table, staging, cols in pairs:
        _check_ident(pg_table, "cutover table")
        _check_ident(staging, "staging table")
        for col in cols:
            _check_ident(col, "cutover column")
    async with conn.transaction():
        # One TRUNCATE over every base table: separate TRUNCATEs would fail on
        # FKs between live tables (same reason the direct copy truncates once).
        await conn.execute("TRUNCATE " + ", ".join(qi(pg_table) for pg_table, _s, _c in pairs))
        for pg_table, staging, cols in pairs:
            col_list = ", ".join(qi(c) for c in cols)
            await conn.execute(f"INSERT INTO {qi(pg_table)} ({col_list}) SELECT {col_list} FROM {qi(staging)}")
        # Drop staging tables as part of the swap transaction. Sequence sync is
        # deliberately post-commit: a sequence failure must not roll back an
        # otherwise valid swap. The caller distinguishes that committed case
        # from an in-transaction failure.
        for _pg_table, staging, _cols in pairs:
            await conn.execute(f"DROP TABLE {qi(staging)}")

    # Probe only copied columns: staging was created with LIKE ... INCLUDING
    # DEFAULTS, so GENERATED ALWAYS and stored generated columns never reached
    # it and cannot be synced from ``cols``.
    try:
        for pg_table, _staging, cols in pairs:
            for column in cols:
                # pg_get_serial_sequence takes table and column names as text;
                # the server coerces the returned sequence name to regclass.
                seq = await conn.fetchval("select pg_get_serial_sequence($1::text, $2)", qi(pg_table), column)
                if seq:
                    await conn.execute(sequence_sync_query(pg_table, column), seq)
    except Exception as exc:
        raise CutoverCommittedError(f"{type(exc).__name__}: {str(exc)[:300]}") from exc

    return {"status": "cutover_ok", "tables": len(pairs)}


async def sync_sequences(conn, pg_table: str, seq_table: str) -> None:
    """Move serial/identity sequences on ``pg_table`` past max(id) in ``seq_table``.

    This function is called by ``copy_table`` with two arguments:
    - ``pg_table``: the logical table name (the live table)
    - ``seq_table``: the physical table that received the copied rows
      (either the live table itself for a direct copy, or a staging table)

    The behavior depends on whether they match:

    **Direct copy** (``seq_table == pg_table``): The copied rows landed
    directly in the live table, so we sync the live table's sequences to
    match the max values now in the live table. This is correct: the
    sequences should advance past the rows we just loaded.

    **Staged copy** (``seq_table != pg_table``): The copied rows landed in
    a staging table, NOT the live table. We must NOT touch the live table's
    sequences -- the whole point of staging is that the live tables stay
    untouched until ``--cutover``. The cutover phase syncs the live
    sequences from the swapped-in rows instead (see ``cutover_staging``).

    The staging table is deliberately NOT a sequence-bearing replica:
    ``ensure_staging_table`` creates it WITHOUT identity/generated columns,
    so it has no sequences to sync. Staging exists to validate row content
    and FK integrity, not to exercise identity defaults; the live sequences
    are the ones that matter, and they are synced at cutover from the
    swapped-in rows. This is a design decision, not an oversight.
    """
    if seq_table != pg_table:
        return
    # The identifiers below reach sequence_sync_query's SQL text (quoted by
    # ``qi``), so validate them against _IDENT_RE first -- the same guard
    # validate_fks applies. A name that does not look like a bare identifier
    # is a bug upstream (or a hostile catalog entry) and is refused loudly.
    _check_ident(pg_table, "sequence table")
    _check_ident(seq_table, "sequence source table")
    pcols = await pg_columns(conn, pg_table)
    for name, _t, _g in pcols:
        _check_ident(name, "sequence column")
        # pg_get_serial_sequence takes the table name as text (a regclass argument has no matching overload)
        seq = await conn.fetchval("select pg_get_serial_sequence($1::text, $2)", qi(pg_table), name)
        if seq:
            await conn.execute(sequence_sync_query(seq_table, name), seq)


async def copy_table(conn, ocur, pg_table: str, ora_table: str, dry: bool, dest_table: str | None = None) -> dict:
    dest_table = dest_table or pg_table
    ocols = ora_columns(ocur, ora_table)
    if not ocols:
        return {"table": pg_table, "status": "no_oracle_table", "oracle": ora_table}
    pcols = await pg_columns(conn, pg_table)
    use, skipped_pg = [], []
    for name, typ, generated in pcols:
        src = RENAMES.get((pg_table, name), name)
        if generated or typ == "vector" or src not in ocols:
            skipped_pg.append(f"{name}:{typ}{':gen' if generated else ''}")
            continue
        use.append((name, typ, src))
    oracle_only = sorted(set(ocols) - {RENAMES.get((pg_table, n), n) for n, _, _ in pcols})
    ocur.execute(f"select count(*) from {ora_table}")
    ora_n = ocur.fetchone()[0]
    res = {
        "table": pg_table,
        "oracle": ora_table,
        "oracle_rows": ora_n,
        "columns": len(use),
        "pg_only_or_skipped": skipped_pg,
        "oracle_only": oracle_only,
    }
    if dry:
        res["status"] = "dry_run"
        return res
    # The columns the copy loads, in table order: the cutover INSERT names
    # these explicitly (see cutover_staging). Recorded even when nothing is
    # copied, so a table whose Oracle side is empty still cuts over cleanly.
    res["copied_columns"] = [n for n, _t, _s in use]
    convs = []
    for n, t, src in use:
        conv = converter(t, ocols[src])
        if (pg_table, n) in NOT_NULL_NO_DEFAULT and t in TEXT_TYPES:
            # Oracle kept NULL (e.g. a failed consultation with no consensus); postgres says NOT NULL: empty text
            conv = (lambda c: lambda v: "" if v is None else c(v))(conv)
        convs.append(conv)
    sel = []
    for _n, _t, src in use:
        ot = ocols[src]
        q = qi(ORA_NAMES.get((ora_table.upper(), src), src.upper()))
        if ot.startswith("TIMESTAMP") and "TIME ZONE" in ot:
            sel.append(f"SYS_EXTRACT_UTC({q})")  # exact instant; oracledb drops the offset otherwise
        elif ot == "JSON":
            sel.append(f"JSON_SERIALIZE({q} RETURNING CLOB)")
        else:
            sel.append(q)
    t0 = time.time()
    # the destination was emptied up front by main() (one TRUNCATE over the whole selection, never CASCADE): a
    # per-table TRUNCATE ... CASCADE silently emptied tables already copied earlier in the run that reference this one
    ocur.arraysize = BATCH
    ocur.prefetchrows = BATCH + 1
    ocur.execute(f"select {', '.join(sel)} from {ora_table}")
    copied = 0
    names = [n for n, _t, _s in use]
    while True:
        rows = ocur.fetchmany(BATCH)
        if not rows:
            break
        recs = [tuple(c(v) for c, v in zip(convs, row)) for row in rows]
        await conn.copy_records_to_table(dest_table, records=recs, columns=names)
        copied += len(recs)
    # serial / identity sequences past max(id): direct copy only. A staged
    # copy must leave the LIVE table's sequences alone until --cutover;
    # sync_sequences is a no-op when dest_table != pg_table. The staging
    # table deliberately has no sequences of its own (ensure_staging_table
    # creates it WITHOUT identity/generated columns), so there is nothing to
    # sync there either -- the cutover syncs the live sequences from the
    # swapped-in rows.
    await sync_sequences(conn, pg_table, dest_table)
    # The row count is taken from dest_table (the table the rows just landed
    # in): for a direct copy that is the live table, for a staged copy the
    # staging table. Comparing it to the Oracle count is correct in both
    # cases -- the copy's job is to land the Oracle rows in dest_table.
    pg_n = await conn.fetchval(f"select count(*) from {qi(dest_table)}")
    res.update(
        status="ok" if pg_n == ora_n else "COUNT_MISMATCH",
        pg_rows=pg_n,
        copied=copied,
        seconds=round(time.time() - t0, 1),
    )
    return res


async def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--oracle", required=True)
    ap.add_argument("--pg", required=True)
    ap.add_argument("--target", choices=["mnemos", "hive"], required=True)
    ap.add_argument("--tables", default="")
    ap.add_argument("--exclude", default="")
    ap.add_argument("--drop-constraints", default="", help="table.constraint,... dropped on the target before loading")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument(
        "--staging-suffix",
        default="",
        help="copy into staging tables named <table><suffix> and validate there; "
        "the live tables are untouched until --cutover swaps them in",
    )
    ap.add_argument(
        "--cutover",
        action="store_true",
        help="after a clean staged copy, atomically swap staging tables into the live tables "
        "(only meaningful with --staging-suffix; refused when validation fails)",
    )
    a = ap.parse_args()
    # The ORA2PG_FAIL_AFTER hook is inert unless an explicit test-only flag is set.
    # Without ORA2PG_TEST_MODE=1 the env var is ignored, so a stray export in a
    # production shell cannot abort a real migration mid-run.
    fail_after = os.environ.get("ORA2PG_FAIL_AFTER", "") if os.environ.get("ORA2PG_TEST_MODE") == "1" else ""
    staging = bool(a.staging_suffix)
    if a.cutover and not staging:
        ap.error("--cutover needs --staging-suffix: there is no staged copy to swap in")
    if staging:
        # Validate the suffix AND the resulting staging table name: the suffix
        # is appended to each base table name, and the combined identifier is
        # what actually reaches CREATE TABLE / TRUNCATE / DROP. A suffix that
        # is safe on its own (e.g. "_test") cannot poison a well-formed base
        # name, but a base table with an unsafe name would produce an unsafe
        # staging name -- so the resulting name is checked where the tables
        # are resolved (see the staging loop below), not just the suffix here.
        if not _IDENT_RE.match(a.staging_suffix):
            ap.error(f"--staging-suffix {a.staging_suffix!r} is not a safe table-name suffix")
    if a.dry_run and (staging or a.cutover):
        # A dry run reports columns and never writes: staging creation and cutover are writes, so refuse them
        # loudly rather than silently doing only half the flags.
        ap.error("--dry-run changes no data: it cannot be combined with --staging-suffix or --cutover")
    # Validate --drop-constraints BEFORE connecting: a malformed entry is an
    # operator error, and finding it mid-run would already have TRUNCATEd the
    # target's first table.
    try:
        drop_specs = drop_constraint_specs(a.drop_constraints)
    except ValueError as exc:
        ap.error(str(exc))
    ocon = ora_connect(a.oracle)
    ocur = ocon.cursor()
    import asyncpg

    conn = await asyncpg.connect(a.pg)
    staged: list[tuple[str, str]] = []
    for table, cname in drop_specs:
        if not a.dry_run:
            await conn.execute(f"ALTER TABLE {qi(table)} DROP CONSTRAINT IF EXISTS {qi(cname)}")
        print(json.dumps({"dropped_constraint": f"{table}.{cname}", "dry_run": a.dry_run}), flush=True)
    await conn.execute("SET session_replication_role = replica")  # bulk load: FK/trigger order does not matter
    if a.target == "hive":
        pairs = list(HIVE_MAP.items())
    else:
        names = [
            r["table_name"]
            for r in await conn.fetch(
                "select table_name from information_schema.tables where table_schema = current_schema() "
                "and table_type = 'BASE TABLE' order by table_name"
            )
        ]
        pairs = [(n, n) for n in names]
    only = {t for t in a.tables.split(",") if t}
    excl = {t for t in a.exclude.split(",") if t}
    pairs = [(p, o) for p, o in pairs if (not only or p in only) and p not in excl]
    # Oracle-side shape of every pair, resolved BEFORE staging is created: a
    # table with no Oracle counterpart gets no staging table and stays out of
    # the cutover, so its live table is never truncated by a 0-row swap.
    # If ora_columns fails for a table, report it immediately and skip the
    # entire run before any TRUNCATE or other write. A pre-check failure means
    # the source shape is unavailable; continuing would either empty a live
    # table without reloading it or produce a misleading staged success.
    ora_shapes: dict[str, dict] = {}
    precheck_failed: set[str] = set()
    for pg_table, ora_table in pairs:
        try:
            ora_shapes[pg_table] = ora_columns(ocur, ora_table)
        except Exception as exc:  # noqa: BLE001 - reported below like any other table error
            ora_shapes[pg_table] = {}
            precheck_failed.add(pg_table)
            print(
                json.dumps(
                    {
                        "table": pg_table,
                        "status": "ERROR",
                        "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                        "note": "Oracle pre-check failed; skipping all copy writes",
                    }
                ),
                flush=True,
            )
    if precheck_failed:
        print(
            json.dumps(
                {
                    "status": "PRECHECK_ERROR",
                    "problems": len(precheck_failed),
                    "tables": sorted(precheck_failed),
                    "note": "Oracle pre-check failed before any copy writes",
                }
            ),
            flush=True,
        )
        await conn.execute("SET session_replication_role = origin")
        await conn.close()
        return 1
    if staging and not a.dry_run and pairs:
        for pg_table, _ora_table in pairs:
            if not ora_shapes.get(pg_table):
                # no_oracle_table: no staging table, no cutover entry, live table untouched
                continue
            # The staging table name is base + suffix; both parts are validated
            # as bare identifiers before either reaches CREATE TABLE. A base
            # table with an unsafe name (or a suffix that produces an unsafe
            # combination) is refused here, before any write happens.
            staging_name = _check_ident(pg_table + a.staging_suffix, "staging table")
            if staging_name in {p for p, _o in pairs}:
                raise SystemExit(
                    f"staging table name {staging_name!r} collides with a selected live table; choose another --staging-suffix"
                )
            await ensure_staging_table(conn, pg_table, staging_name)
            staged.append((pg_table, staging_name))
    table_map = dict(staged)
    dest_of = lambda t: table_map.get(t, t)  # noqa: E731 - one-line local helper
    if not a.dry_run and pairs and not staging:
        # One statement over the whole selection and no CASCADE: if a table outside the selection references one
        # inside it, postgres refuses (and nothing is emptied) instead of silently wiping the referencing table.
        await conn.execute("TRUNCATE " + ", ".join(qi(p) for p, _o in pairs))
    elif not a.dry_run and pairs and staging:
        # Staged mode: empty staging tables before each load so re-runs are idempotent.
        # ensure_staging_table already DROP+CREATE'd them, but a prior run that
        # crashed mid-copy could leave rows behind; TRUNCATE guarantees a clean
        # slate matching the docs ("re-running the same command rebuilds staging
        # from scratch").
        if staged:
            await conn.execute("TRUNCATE " + ", ".join(qi(s) for _p, s in staged))
    bad = 0
    expected: dict[str, int] = {}
    copy_cols: dict[str, list[str]] = {}
    for pg_table, ora_table in pairs:
        if staging and not a.dry_run and pg_table not in table_map:
            # No staging table (the Oracle shape was unavailable and already reported): a staged run must
            # never fall back to writing the live table.
            bad += 1
            continue
        try:
            r = await copy_table(conn, ocur, pg_table, ora_table, a.dry_run, dest_table=dest_of(pg_table))
            # Test hook (env only, never a CLI flag): simulate a mid-run failure
            # to prove completed tables stay recoverable. Only fires when
            # ORA2PG_TEST_MODE=1 is set (fail_after is initialized in main()
            # right after argument parsing; it is "" unless both
            # ORA2PG_TEST_MODE=1 and ORA2PG_FAIL_AFTER=<table> are set).
            if r.get("status") == "ok" and fail_after == pg_table:
                raise RuntimeError(f"injected failure after {pg_table}")
        except Exception as exc:  # noqa: BLE001 - report the table, keep going, exit non-zero
            r = {"table": pg_table, "status": "ERROR", "error": f"{type(exc).__name__}: {str(exc)[:300]}"}
        if r.get("status") not in ("ok", "dry_run", "no_oracle_table"):
            bad += 1
        if r.get("status") == "ok":
            expected[dest_of(pg_table)] = r["pg_rows"]
            copy_cols[pg_table] = r.get("copied_columns") or []
        print(json.dumps(r, default=str), flush=True)
    # final recount after the WHOLE run: a table that changed after its own copy finished is a failure
    for dest, n in expected.items():
        now_n = await conn.fetchval(f"select count(*) from {qi(dest)}")
        if now_n != n:
            bad += 1
            print(json.dumps({"table": dest, "status": "CHANGED_AFTER_COPY", "copied": n, "now": now_n}), flush=True)
    fk_ok: list[str] = sorted({p for p, _o in pairs if dest_of(p) in expected})
    try:
        violations = [] if a.dry_run else await validate_fks(conn, fk_ok, table_map or None)
    except Exception as exc:  # noqa: BLE001 - validation must never report success on an error
        bad += 1
        print(
            json.dumps({"status": "VALIDATION_ERROR", "error": f"{type(exc).__name__}: {str(exc)[:300]}"}), flush=True
        )
        violations = [{"status": "VALIDATION_ERROR"}]
    for v in violations:
        if v.get("status") == "VALIDATION_ERROR":
            continue
        bad += 1
        print(json.dumps(v, default=str), flush=True)
    cutover_done = False
    if staging and pairs and bad == 0 and not a.dry_run:
        if a.cutover:
            # The cutover INSERT must name the columns the copy loaded: the
            # staging table was created with LIKE ... INCLUDING DEFAULTS, so
            # generated and identity columns never reached it. Record them
            # from the copy results (falling back to an empty list for a
            # table whose Oracle side is empty -- nothing to swap in).
            staged_with_cols = [
                (pg_table, staging_name, copy_cols.get(pg_table) or []) for pg_table, staging_name in staged
            ]
            try:
                cut = await cutover_staging(conn, staged_with_cols)
            except CutoverCommittedError as exc:
                # The swap and staging DROP committed before sequence sync
                # failed. Preserve this distinct state so operators know the
                # live tables were replaced but sequences may need manual sync.
                bad += 1
                cutover_done = True
                print(
                    json.dumps(
                        {
                            "status": "CUTOVER_SEQUENCE_SYNC_ERROR",
                            "error": str(exc),
                            "note": "swap COMMITTED (live tables replaced, staging dropped); only the sequence sync "
                            "failed: do not insert new rows until sequences are advanced past max(id) "
                            "(run setval on each serial/identity sequence); rerunning --cutover re-copies everything from Oracle",
                        }
                    ),
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001 - a failed swap must still report and clean up
                bad += 1
                print(
                    json.dumps(
                        {
                            "status": "CUTOVER_ERROR",
                            "error": f"{type(exc).__name__}: {str(exc)[:300]}",
                            "note": "swap failed; live tables unchanged (the transaction rolled back), "
                            "staging tables retained for inspection",
                        }
                    ),
                    flush=True,
                )
            else:
                cutover_done = True
                print(json.dumps(cut), flush=True)
        else:
            print(
                json.dumps(
                    {
                        "status": "staged_ok",
                        "note": "validation passed; live tables untouched (re-run with --cutover to swap staging in)",
                    }
                ),
                flush=True,
            )
    elif staging and pairs and not a.dry_run and bad:
        print(
            json.dumps(
                {
                    "status": "no_cutover",
                    "note": "problems found; live tables untouched, staging tables retained for inspection",
                }
            ),
            flush=True,
        )
    await conn.execute("SET session_replication_role = origin")
    await conn.close()
    ocon.close()
    print(json.dumps({"summary": {"tables": len(pairs), "problems": bad, "cutover": cutover_done}}))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
