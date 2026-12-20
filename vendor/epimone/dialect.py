"""SQL dialect rules for SQLite-reference statements and portable table definitions."""

from __future__ import annotations

import re
from collections.abc import Sequence

from .backends import normalize_backend
from .migrate import _GENERIC, _tokens


def to_numbered(sql: str) -> str:
    """``?`` placeholders -> ``$1..$n`` (postgres/asyncpg).

    A ``?`` inside a single-quoted string literal is data, not a bind: it
    is left alone (so SELECT of the literal a-question-b keeps its literal
    intact) and does not burn a numbered placeholder. An escaped quote is
    two adjacent single quotes; that pair does not close the literal.
    """
    return _number_qmarks(sql, prefix="$", quotes="'")


def _number_qmarks(sql: str, *, prefix: str, quotes: str) -> str:
    out: list[str] = []
    index = 0
    quote = None
    i = 0
    while i < len(sql):
        char = sql[i]
        if quote:
            out.append(char)
            if char == quote:
                if i + 1 < len(sql) and sql[i + 1] == quote:
                    out.append(quote)
                    i += 1
                else:
                    quote = None
        elif char in quotes:
            quote = char
            out.append(char)
        elif char == "?":
            index += 1
            out.append(f"{prefix}{index}")
        else:
            out.append(char)
        i += 1
    return "".join(out)


def to_format(sql: str) -> str:
    """``?`` placeholders -> ``%s`` (mysql). Literal ``%`` is escaped."""
    return sql.replace("%", "%%").replace("?", "%s")


# --------------------------------------------------------------------------- #
# upserts
# --------------------------------------------------------------------------- #

_OC = re.compile(
    r"ON CONFLICT\((?P<key>[^)]+)\) DO UPDATE SET (?P<set>.*?)(?=(?:ON CONFLICT|$))",
    re.IGNORECASE | re.DOTALL,
)


def mysql_upsert(sql: str) -> str:
    """sqlite ``ON CONFLICT(cols) DO UPDATE SET a=excluded.a, ...`` -> mysql
    ``ON DUPLICATE KEY UPDATE a=VALUES(a), ...``."""

    def repl(m: re.Match) -> str:
        set_clause = m.group("set")
        converted = re.sub(
            r"excluded\.(\w+(?:\.\w+)*)",
            lambda mm: "VALUES(" + mm.group(1) + ")",
            set_clause,
        )
        return f"ON DUPLICATE KEY UPDATE {converted}"

    return _OC.sub(repl, sql, count=1)


# --------------------------------------------------------------------------- #
# DDL
# --------------------------------------------------------------------------- #


def postgres_ddl(sqlite_ddl: str) -> str:
    """sqlite DDL -> postgres DDL (types + identity + drop PRAGMAs)."""
    out = []
    for line in sqlite_ddl.splitlines():
        s = line.strip()
        if s.upper().startswith("PRAGMA"):
            continue
        out.append(line)
    ddl = "\n".join(out)
    ddl = re.sub(
        r"\bINTEGER PRIMARY KEY AUTOINCREMENT\b",
        "BIGSERIAL PRIMARY KEY",
        ddl,
        flags=re.IGNORECASE,
    )
    ddl = re.sub(r"\bAUTOINCREMENT\b", "", ddl, flags=re.IGNORECASE)
    ddl = re.sub(r"\bREAL\b", "double precision", ddl)
    ddl = re.sub(r"\bTEXT\b", "text", ddl)
    return ddl


def mysql_ddl(sqlite_ddl: str) -> str:
    """sqlite DDL -> mysql DDL (types + identity; mysql lacks IF NOT EXISTS on
    indexes in older versions, so those become plain CREATEs guarded elsewhere)."""
    ddl = re.sub(
        r"\bINTEGER PRIMARY KEY AUTOINCREMENT\b",
        "BIGINT AUTO_INCREMENT PRIMARY KEY",
        sqlite_ddl,
        flags=re.IGNORECASE,
    )
    ddl = re.sub(r"\bAUTOINCREMENT\b", "", ddl, flags=re.IGNORECASE)
    ddl = re.sub(r"\bREAL\b", "double", ddl)
    ddl = re.sub(r"\bTEXT\b", "text", ddl)
    ddl = re.sub(
        r"CREATE INDEX IF NOT EXISTS", "CREATE INDEX", ddl, flags=re.IGNORECASE
    )
    ddl = re.sub(
        r"CREATE TABLE IF NOT EXISTS",
        "CREATE TABLE IF NOT EXISTS",
        ddl,
        flags=re.IGNORECASE,
    )
    return ddl


def to_oracle_binds(sql: str) -> str:
    """Number qmark binds as :1, :2, ... outside Oracle strings and identifiers."""
    return _number_qmarks(sql, prefix=":", quotes="'\"")


def rewrite_placeholders(backend: str, sql: str) -> str:
    """Apply the source driver's qmark conversion to a reference statement."""
    backend = normalize_backend(backend)
    if backend == "postgres":
        return to_numbered(sql)
    if backend == "mysql":
        return to_format(sql)
    if backend == "oracle":
        return to_oracle_binds(sql)
    # SQLite and ibm_db_dbi bind question marks directly.
    return sql


def rewrite_limit(
    backend: str, sql: str, params: Sequence[object] = ()
) -> tuple[str, tuple[object, ...]]:
    """Translate a trailing LIMIT after applying `rewrite_placeholders`.

    Oracle keeps its numbered bind. Db2's reference adapter converts its
    final bound limit to an integer literal and consumes that parameter.
    """
    backend = normalize_backend(backend)
    values = tuple(params)
    if backend not in {"oracle", "db2"}:
        return sql, values

    # Only the last executable span can end in a LIMIT clause. Leave its
    # surrounding whitespace intact, particularly a newline after a -- comment.
    last_code = None
    offset = 0
    for kind, span in _tokens(sql, _GENERIC):
        if kind not in {"line", "block"} and span.strip():
            last_code = (offset, span) if kind == "text" else None
        offset += len(span)
    if last_code is None:
        return sql, values
    start, span = last_code
    marker = r":\d+|\d+" if backend == "oracle" else r"\?|\d+"
    match = re.search(rf"(?<!\S)LIMIT\s+({marker})\s*\Z", span, flags=re.IGNORECASE)
    if not match:
        return sql, values
    limit = match.group(1)
    if limit == "?":
        if not values:
            raise ValueError("Db2 LIMIT ? translation requires a bound limit value")
        limit = str(int(values[-1]))
        values = values[:-1]
    before = sql[: start + match.start()]
    after = sql[start + match.end(1) :]
    return f"{before}FETCH FIRST {limit} ROWS ONLY{after}", values


_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z_0-9]*")


def _identifiers(names: Sequence[str]) -> tuple[str, ...]:
    if isinstance(names, str) or not names:
        raise ValueError("expected a nonempty sequence of SQL identifiers")
    if any(
        not isinstance(name, str) or not _IDENTIFIER.fullmatch(name) for name in names
    ):
        raise ValueError("expected simple unquoted SQL identifiers")
    if len({name.lower() for name in names}) != len(names):
        raise ValueError("duplicate SQL identifier")
    return tuple(names)


def upsert_sql(
    backend: str,
    table: str,
    columns: Sequence[str],
    conflict_columns: Sequence[str],
    update_columns: Sequence[str],
) -> str:
    """Render a bound single-row upsert. Parameter order follows `columns`.

    Identifiers must be simple, unquoted, and suitable for the target engine.
    Update columns are assigned their incoming values. Callers own native SQL
    for computed updates, literals, extra parameters, or partial indexes.
    """
    backend = normalize_backend(backend)
    _identifiers((table,))
    columns = _identifiers(columns)
    keys = _identifiers(conflict_columns)
    updates = _identifiers(update_columns)
    if not set(keys + updates) <= set(columns):
        raise ValueError("conflict and update columns must occur in the insert columns")
    if set(keys) & set(updates):
        raise ValueError("conflict columns cannot also be update columns")

    column_list = ", ".join(columns)
    values = ", ".join("?" for _ in columns)
    if backend in {"sqlite", "postgres", "mysql"}:
        assignments = ", ".join(f"{col}=excluded.{col}" for col in updates)
        sql = (
            f"INSERT INTO {table} ({column_list}) VALUES ({values}) "
            f"ON CONFLICT({', '.join(keys)}) DO UPDATE SET {assignments}"
        )
        if backend == "mysql":
            sql = mysql_upsert(sql)
        return rewrite_placeholders(backend, sql)

    predicate = " AND ".join(f"t.{col} = s.{col}" for col in keys)
    if backend == "oracle":
        projected = ", ".join(f":{i} {col}" for i, col in enumerate(columns, 1))
        source = f"(SELECT {projected} FROM dual) s"
        predicate = f"({predicate})"
        target_prefix = "t."
    else:
        source = f"(VALUES ({values})) s({column_list})"
        target_prefix = ""

    assignments = ", ".join(f"{target_prefix}{col}=s.{col}" for col in updates)
    inserted = ", ".join(f"s.{col}" for col in columns)
    return (
        f"MERGE INTO {table} t USING {source} ON {predicate} "
        f"WHEN MATCHED THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({column_list}) VALUES ({inserted})"
    )


def table_ddl(backend: str, name: str, columns: str) -> str:
    """Render a CREATE TABLE from trusted column DDL with {real} and {wide} types.

    This is the template language used by the portable Hive table definitions.
    The caller owns the definition, including column constraints and sizes.
    """
    backend = normalize_backend(backend)
    _identifiers((name,))
    real = {"oracle": "BINARY_DOUBLE", "db2": "DOUBLE", "mysql": "DOUBLE"}.get(
        backend, "DOUBLE PRECISION"
    )
    wide = "NUMBER(19)" if backend == "oracle" else "BIGINT"
    pieces = []
    for kind, span in _tokens(columns, _GENERIC):
        if kind == "text":
            span = span.replace("{real}", real).replace("{wide}", wide)
            if backend == "oracle":
                span = re.sub(r"\bVARCHAR\(", "VARCHAR2(", span)
        pieces.append(span)
    guard = " IF NOT EXISTS" if backend in {"sqlite", "postgres", "mysql"} else ""
    return f"CREATE TABLE{guard} {name} ({''.join(pieces)})"
