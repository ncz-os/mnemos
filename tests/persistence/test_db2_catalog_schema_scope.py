"""Db2 catalog checks in migrations must be scoped to the active schema."""

from __future__ import annotations

import asyncio
import os
import re
from pathlib import Path
from uuid import uuid4

import pytest


_ROOT = Path(__file__).resolve().parents[2]
_DB2_MIGRATIONS = _ROOT / "mnemos/db_migrations/migrations_db2"
_CATALOG_LOOKUP = re.compile(
    r"\b(?:FROM|JOIN)\s+SYSCAT\.(?:COLUMNS|TABLES|INDEXES)\b"
    r"(?:\s+(?:AS\s+)?(?!(?:WHERE|JOIN|ON|INNER|LEFT|RIGHT|FULL|CROSS|GROUP|ORDER|FETCH)\b)([A-Z_]\w*))?",
    re.IGNORECASE,
)
_SCOPE_COLUMN = r"(?:TABSCHEMA|INDSCHEMA)"
_CURRENT_SCHEMA = r"CURRENT\s+SCHEMA\b"


def _lookup_is_scoped(statement: str, alias: str | None) -> bool:
    """True when this catalog relation's own schema column is restricted.

    An unaliased relation needs an unqualified ``TABSCHEMA = CURRENT SCHEMA``.
    An aliased one needs ``alias.TABSCHEMA`` bound to CURRENT SCHEMA, or
    correlated to another relation's schema column in a statement that is
    itself restricted to CURRENT SCHEMA.
    """
    if alias is None:
        return bool(re.search(rf"(?<![.\w]){_SCOPE_COLUMN}\s*=\s*{_CURRENT_SCHEMA}", statement, re.IGNORECASE))
    own = rf"\b{re.escape(alias)}\.{_SCOPE_COLUMN}"
    if re.search(rf"{own}\s*=\s*{_CURRENT_SCHEMA}", statement, re.IGNORECASE):
        return True
    other = rf"\b[A-Z_]\w*\.{_SCOPE_COLUMN}"
    correlated = re.search(rf"{own}\s*=\s*{other}|{other}\s*=\s*{own}", statement, re.IGNORECASE)
    scoped_elsewhere = re.search(rf"\.{_SCOPE_COLUMN}\s*=\s*{_CURRENT_SCHEMA}", statement, re.IGNORECASE)
    return bool(correlated and scoped_elsewhere)


def test_db2_catalog_lookups_are_restricted_to_current_schema() -> None:
    """Every Db2 catalog relation must be scoped to CURRENT SCHEMA."""
    violations: list[str] = []
    for path in sorted(_DB2_MIGRATIONS.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        for match in _CATALOG_LOOKUP.finditer(sql):
            # Judge each lookup against its own statement, never the file.
            start = max(sql.rfind(";", 0, match.start()), sql.rfind("@", 0, match.start())) + 1
            end = sql.find(";", match.end())
            statement = sql[start : end if end >= 0 else len(sql)]
            if not _lookup_is_scoped(statement, match.group(1)):
                line = sql.count("\n", 0, match.start()) + 1
                violations.append(f"{path.relative_to(_ROOT)}:{line}")
    assert not violations, "Db2 catalog lookups missing CURRENT SCHEMA restriction: " + ", ".join(violations)


def test_scope_check_rejects_an_unscoped_joined_relation() -> None:
    """A scoped relation must not vouch for an unscoped one in the same query."""
    statement = (
        "SELECT COUNT(*) FROM SYSCAT.COLUMNS c JOIN SYSCAT.TABLES t ON t.TABNAME = c.TABNAME "
        "WHERE t.TABSCHEMA = CURRENT SCHEMA AND c.COLNAME = 'X'"
    )
    lookups = list(_CATALOG_LOOKUP.finditer(statement))
    assert [m.group(1) for m in lookups] == ["c", "t"]
    assert not _lookup_is_scoped(statement, "c")
    assert _lookup_is_scoped(statement, "t")
    assert not _lookup_is_scoped("SELECT 1 FROM SYSCAT.COLUMNS WHERE TABNAME = 'X'", None)


@pytest.mark.asyncio
async def test_db2_migration_set_applies_in_fresh_schema_with_other_schemas_present() -> None:
    """A fresh schema must not mistake another schema's catalog columns for its own."""
    dsn = os.getenv("MNEMOS_TEST_DB2_DSN")
    if not dsn:
        pytest.skip("requires MNEMOS_TEST_DB2_DSN for live migration replay")

    from mnemos.persistence.db2 import create_db2_pool
    from mnemos.persistence.schema import ensure_db2_schema

    schema = f"MNEMOS_TEST_{uuid4().hex[:20]}".upper()
    rival = f"MNEMOS_TEST_{uuid4().hex[:20]}".upper()
    pool = await create_db2_pool(dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            # A competing schema that already has both guarded columns: an
            # unscoped catalog guard would see them and skip the ALTERs.
            await cursor.execute(f'CREATE SCHEMA "{rival}"')
            await cursor.execute(f'CREATE TABLE "{rival}".MEMORIES (CONSOLIDATED_INTO VARCHAR(64))')
            await cursor.execute(f'CREATE TABLE "{rival}".PINAKES_REVIEW (SOURCE_METADATA CLOB(1M))')
            await cursor.execute(f'CREATE SCHEMA "{schema}"')
            await cursor.execute(f'SET CURRENT SCHEMA = "{schema}"')
            await conn.commit()
        await ensure_db2_schema(pool)
        # The guarded ALTERs in 0045 and 0080 must have run in this schema,
        # even when another schema in the database already has the columns.
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            await cursor.execute(
                "SELECT TABNAME, COLNAME FROM SYSCAT.COLUMNS WHERE TABSCHEMA = ? "
                "AND ((TABNAME = ? AND COLNAME = ?) OR (TABNAME = ? AND COLNAME = ?))",
                (schema, "MEMORIES", "CONSOLIDATED_INTO", "PINAKES_REVIEW", "SOURCE_METADATA"),
            )
            found = {tuple(col.strip() for col in row) for row in await cursor.fetchall()}
        assert found == {("MEMORIES", "CONSOLIDATED_INTO"), ("PINAKES_REVIEW", "SOURCE_METADATA")}
    finally:
        await pool.close()
        await _drop_test_schema(dsn, schema)
        await _drop_test_schema(dsn, rival)


async def _count(cursor, sql: str, *params: str) -> int:
    await cursor.execute(sql, params)
    (value,) = await cursor.fetchone()
    return value


async def _drop_test_schema(dsn: str, schema: str) -> None:
    """Drop the scratch schema from fresh connections.

    The connection that ran the migrations still holds the packages of its
    compound statements, which blocks DROP SCHEMA, so cleanup uses its own
    pool. ADMIN_DROP_SCHEMA drops every object in the schema (tables,
    triggers, sequences, routines); its error-table arguments are INOUT,
    which execute() cannot bind, so it goes through the driver callproc.
    It needs SYSTOOLSPACE, which a new database does not have.

    The connection that calls the procedure in turn holds a few packages
    until it closes, so the procedure's own last step, DROP SCHEMA, can fail
    with SQL0478N. A second connection then finishes the drop.
    """
    from mnemos.persistence.db2 import create_db2_pool

    error_table = f"{schema}_ERR"
    pool = await create_db2_pool(dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            if not await _count(cursor, "SELECT COUNT(*) FROM SYSCAT.TABLESPACES WHERE TBSPACE = 'SYSTOOLSPACE'"):
                await cursor.execute(
                    "CREATE TABLESPACE SYSTOOLSPACE IN IBMCATGROUP MANAGED BY AUTOMATIC STORAGE EXTENTSIZE 4"
                )
                await conn.commit()
            await cursor.execute("SELECT USER FROM SYSIBM.SYSDUMMY1")
            (owner,) = await cursor.fetchone()
            owner = owner.strip()
            await asyncio.to_thread(
                cursor._cur.callproc,
                "SYSPROC.ADMIN_DROP_SCHEMA",
                (schema, None, owner, error_table),
            )
            await conn.commit()
    finally:
        await pool.close()

    in_catalog = "SELECT COUNT(*) FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = ?"
    is_table = "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = ? AND TABNAME = ?"
    pool = await create_db2_pool(dsn, min_size=1, max_size=1)
    try:
        async with pool.acquire() as conn:
            cursor = conn.cursor()
            if await _count(cursor, in_catalog, schema):
                await cursor.execute("SELECT pkgname FROM syscat.packages WHERE pkgschema = ?", (schema,))
                for (package,) in await cursor.fetchall():
                    # The packages of compound statements are removed by the
                    # server on its own schedule, so one listed above can be
                    # gone already (SQL0805N).
                    try:
                        await cursor.execute(f'DROP PACKAGE "{schema}"."{package}"')
                    except Exception as exc:
                        if "SQL0805N" not in str(exc):
                            raise
                await conn.commit()
                await cursor.execute(f'DROP SCHEMA "{schema}" RESTRICT')
            if await _count(cursor, is_table, owner, error_table):
                await cursor.execute(f'DROP TABLE "{owner}"."{error_table}"')
            await conn.commit()
            assert await _count(cursor, in_catalog, schema) == 0, f"test schema {schema} was not dropped"
    finally:
        await pool.close()
