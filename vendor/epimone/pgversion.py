"""PostgreSQL version gating and the PostgreSQL 19 statements, each with a statement for older servers.

Gates read ``server_version_num`` (190000 is PostgreSQL 19.0). Every helper returns SQL for the
version it is given, so a product asks once at startup and builds statements from the result.
Behavior was checked against PostgreSQL 16.15 and 19.0.
"""

from __future__ import annotations

import re
from typing import Any

PG16 = 160000
PG19 = 190000

#: Feature name -> first server_version_num that has it.
FEATURES: dict[str, int] = {
    # INSERT ... ON CONFLICT (cols) DO SELECT [WHERE ...] RETURNING: returns the existing row on conflict.
    "on_conflict_do_select": PG19,
    # REPACK [(options)] table: rewrites a table; VACUUM FULL is the older equivalent.
    "repack": PG19,
    # WAIT FOR LSN 'x/y' [WITH (...)]: a standby waits until it has replayed up to an LSN.
    "wait_for_lsn": PG19,
}

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LSN = re.compile(r"^[0-9A-Fa-f]+/[0-9A-Fa-f]+$")


async def server_version_num(conn: Any) -> int:
    """``SHOW server_version_num`` on an asyncpg connection."""
    return int(await conn.fetchval("SHOW server_version_num"))


def supports(feature: str, version_num: int) -> bool:
    try:
        return version_num >= FEATURES[feature]
    except KeyError:
        raise ValueError(f"Unknown PostgreSQL feature {feature!r}. Known: {sorted(FEATURES)}.") from None


def _quote_table(name: str) -> str:
    parts = name.split(".")
    if not 1 <= len(parts) <= 2 or not all(_IDENT.match(p) for p in parts):
        raise ValueError("Table must be a name or schema.name made of letters, digits and underscores.")
    return ".".join(f'"{p}"' for p in parts)


def repack_sql(table: str, version_num: int, *, verbose: bool = False, concurrently: bool = False) -> str:
    """``REPACK`` on 19 and newer, ``VACUUM (FULL)`` before. Both rewrite the table and rebuild its indexes.

    Without ``concurrently`` both hold an ACCESS EXCLUSIVE lock for the whole rewrite. ``concurrently=True`` is
    PostgreSQL 19 only (``REPACK (CONCURRENTLY)``, which needs no ``wal_level`` change); it is meant to keep the
    table readable and writable during the rewrite. It raises ``ValueError`` on older servers: there is no
    concurrent form to fall back to.
    """
    quoted = _quote_table(table)
    if concurrently and not supports("repack", version_num):
        raise ValueError("REPACK (CONCURRENTLY) needs PostgreSQL 19 or newer.")
    if supports("repack", version_num):
        options = [o for o, on in (("CONCURRENTLY", concurrently), ("VERBOSE", verbose)) if on]
        return f"REPACK ({', '.join(options)}) {quoted}" if options else f"REPACK {quoted}"
    return f"VACUUM (FULL, VERBOSE) {quoted}" if verbose else f"VACUUM (FULL) {quoted}"


def insert_or_get_sql(
    insert_sql: str,
    conflict_columns: tuple[str, ...],
    version_num: int,
    *,
    returning: str = "*",
) -> str:
    """Insert a row, or return the existing row when the key conflicts.

    ``insert_sql`` is a plain ``INSERT ... VALUES (...)`` with no ON CONFLICT or RETURNING. On 19 and newer the
    row comes back through ``DO SELECT`` and nothing is written. Before 19 a no-op ``DO UPDATE`` returns it, which
    does write the row (a new row version and a row lock), so prefer 19 for hot dedupe paths.
    """
    if not conflict_columns or not all(_IDENT.match(c) for c in conflict_columns):
        raise ValueError("conflict_columns must be plain column names.")
    cols = ", ".join(f'"{c}"' for c in conflict_columns)
    if supports("on_conflict_do_select", version_num):
        action = "DO SELECT"
    else:
        first = conflict_columns[0]
        action = f'DO UPDATE SET "{first}" = EXCLUDED."{first}"'
    return f"{insert_sql.rstrip().rstrip(';')} ON CONFLICT ({cols}) {action} RETURNING {returning}"


def wait_for_lsn_sql(lsn: str, version_num: int, *, timeout_ms: int | None = None) -> str | None:
    """A standby read barrier: waits until ``lsn`` is replayed, without raising on timeout (``NO_THROW``).

    Returns None before PostgreSQL 19, where the caller reads without waiting. Run it only on a standby; a
    primary answers ``not in recovery`` under NO_THROW.
    """
    if not supports("wait_for_lsn", version_num):
        return None
    if not _LSN.match(lsn):
        raise ValueError("lsn must look like 0/16B3748.")
    options = ["NO_THROW"]
    if timeout_ms is not None:
        options.insert(0, f"TIMEOUT '{int(timeout_ms)}ms'")
    return f"WAIT FOR LSN '{lsn}' WITH ({', '.join(options)})"
