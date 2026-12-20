"""MySQL 9 / MariaDB collation contract: explicit collation everywhere.

On MySQL 9 the server default collation is ``utf8mb4_0900_ai_ci`` while the
MNEMOS schema declares ``utf8mb4_unicode_ci`` (``utf8mb4_bin`` for the OAuth
identity tables). Any table or column that relies on the database default
silently inherits ``utf8mb4_0900_ai_ci`` and then joins and unique keys
against ``utf8mb4_unicode_ci`` tables fail with
``ER_CANT_AGGREGATE_2COLLATIONS``.

Live arms (run only when the matching DSN env var is set, otherwise skip):

* ``mysql`` — ``MNEMOS_TEST_MYSQL_DSN`` (or ``MNEMOS_TEST_MYSQL``);
* ``mariadb`` — ``MNEMOS_TEST_MARIADB_DSN`` (or ``MNEMOS_TEST_MARIADB``).

Each arm provisions a fresh disposable database created with **no**
``CHARACTER SET`` / ``COLLATE`` clause at all — the server default, exactly
the failing shape — opens the backend (whose ``open()`` provisions the inline
DDL plus the migration-file statements), then applies every migration file
from the engine's own directory (``migrations_mysql`` / ``migrations_mariadb``)
in order, and finally:

1. asserts every migrated text table/column resolves to the expected
   collation through ``information_schema`` (``utf8mb4_unicode_ci``,
   ``utf8mb4_bin`` for the OAuth identity tables), and
2. runs joins across the migrated tables (``memories`` / ``memory_tags`` /
   ``federation_changes`` / ``deletion_requests`` / ``memory_archive`` /
   ``deletion_log``) so a collation mismatch would raise instead of
   passing silently.

Fake-based unit tests below run everywhere with no server: they assert the
same invariants against the checked-in migration files and inline DDL
strings directly (every ``CREATE TABLE`` carries an explicit table-level
collation; every ``ADD COLUMN`` of a text type carries an explicit column
collation; JSON/BLOB columns carry none because the engines reject it).
"""

from __future__ import annotations

import os
import re
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest
import pytest_asyncio

_MIGRATION_ROOT = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"

# Tables that intentionally use the binary collation (exact principal and
# token identity); everything else must be utf8mb4_unicode_ci.
_BIN_TABLES = frozenset(
    {
        "users",
        "user_groups",
        "api_keys",
        "oauth_providers",
        "oauth_identities",
        "oauth_sessions",
        "oauth_mcp_clients",
        "oauth_mcp_authorization_codes",
        "oauth_mcp_tokens",
        "oauth_mcp_signing_keys",
    }
)

_EXPECTED_TABLE_COLLATION = "utf8mb4_unicode_ci"
_EXPECTED_BIN_COLLATION = "utf8mb4_bin"

# Collations MySQL/MariaDB report for string columns; BLOB-backed types and
# JSON report NULL / none and must stay collation-free.
_TEXT_TYPES = ("char", "varchar", "text", "longtext", "mediumtext", "tinytext")


# Deliberate per-column collations declared in the DDL (not inherited).
_EXPLICIT_COLUMN_COLLATIONS = {
    ("memory_tags", "tag"): "utf8mb4_bin",
    # Retrieval-weight dedup keys are opaque ids: compared case-sensitively.
    ("memory_retrieval_weight_transitions", "signal_id"): "utf8mb4_bin",
    ("memory_retrieval_weight_transitions", "subject_id"): "utf8mb4_bin",
    # Identity strings compare case-sensitively; the DDL says so explicitly.
    **{
        (table, column): "utf8mb4_bin"
        for table in ("agent_identities", "agent_identity_key_history")
        for column in ("user_id", "label", "owner_id", "enrolled_by", "rotated_by")
    },
    # Namespace is a tenant fence: two names that differ only by case are distinct.
    **{
        (table, "namespace"): "utf8mb4_bin"
        for table in (
            "pinakes_review",
            "pinakes_review_rejections",
            "pinakes_records",
            "pinakes_record_claims",
            "pinakes_record_sources",
        )
    },
    **{
        (table, "slug"): "utf8mb4_bin"
        for table in (
            "pinakes_review",
            "pinakes_review_rejections",
            "pinakes_records",
            "pinakes_record_claims",
            "pinakes_record_sources",
        )
    },
}


def _expected_table_collation(table: str) -> str:
    return _EXPECTED_BIN_COLLATION if table in _BIN_TABLES else _EXPECTED_TABLE_COLLATION


def _id(name: str) -> str:
    """Deterministic id so reruns and sibling tests never collide."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"collation-contract/{name}"))


# ── DSN plumbing ─────────────────────────────────────────────────────────────


def _dsn(engine: str) -> str | None:
    """The configured DSN for ``mysql`` or ``mariadb``, or ``None``."""
    primary = os.environ.get(f"MNEMOS_TEST_{engine.upper()}_DSN")
    if primary:
        return primary
    return os.environ.get(f"MNEMOS_TEST_{engine.upper()}")


def _settings() -> Any:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=3))


async def _sql(pool: Any, sql: str, params: tuple = ()) -> list[tuple]:
    """Run one statement on an aiomysql pool and commit; return rows."""
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(sql, params or None)
            try:
                rows = [tuple(r) for r in await cur.fetchall()]
            except Exception:  # noqa: BLE001 - non-SELECT statements have no rows
                rows = []
        await conn.commit()
        return rows


@pytest_asyncio.fixture(params=["mysql", "mariadb"])
async def collation_db(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    """Provision a disposable database with the SERVER DEFAULT collation.

    No ``CHARACTER SET`` / ``COLLATE`` clause: on MySQL 9 the database
    inherits ``utf8mb4_0900_ai_ci``, the exact shape that used to leak into
    tables created without an explicit collation.
    """
    engine = request.param
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    dsn = _dsn(engine)
    if not dsn:
        pytest.skip(
            f"set MNEMOS_TEST_{engine.upper()}_DSN (or MNEMOS_TEST_{engine.upper()}) for live collation-contract tests"
        )
    import aiomysql

    parsed = urlsplit(dsn)
    name = "mnemos_col_" + uuid.uuid4().hex[:16]
    admin = await aiomysql.connect(
        host=parsed.hostname,
        port=parsed.port or 3306,
        user=parsed.username,
        password=parsed.password or "",
        autocommit=True,
    )
    pool = None
    backend = None
    try:
        async with admin.cursor() as cursor:
            await cursor.execute(f"CREATE DATABASE `{name}`")
        if engine == "mysql":
            from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

            pool = await create_mysql_pool(
                urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=2, settings=_settings()
            )
            backend = MysqlBackend(pool, _settings())
        else:
            from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

            pool = await create_mariadb_pool(
                urlunsplit(parsed._replace(path="/" + name)), min_size=1, max_size=2, settings=_settings()
            )
            backend = MariadbBackend(pool, _settings())
        await backend.open()
        yield backend, pool, engine
    finally:
        if backend is not None:
            await backend.close()
        async with admin.cursor() as cursor:
            await cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
        admin.close()


def _migration_files(engine: str) -> list[Path]:
    directory = _MIGRATION_ROOT / ("migrations_mysql" if engine == "mysql" else "migrations_mariadb")
    return sorted(directory.glob("*.sql"))


def _split_for_test(sql: str) -> list[str]:
    """Split migration text the way the backend does, plus DELIMITER support.

    The shared ``_split_mysql_statements`` helper understands trigger
    ``BEGIN ... END`` bodies but not the ``DELIMITER`` client command used
    by the 0077 phase-2 procedure. That file is rewritten to plain ``;``
    statements here (``DELIMITER`` lines dropped, ``END$$`` restored to
    ``END;``) before the shared splitter runs.
    """
    from mnemos.persistence.mysql import _split_mysql_statements

    lines = [line for line in sql.splitlines() if not line.strip().upper().startswith("DELIMITER")]
    sql = "\n".join(lines).replace("END$$", "END;")
    return _split_mysql_statements(sql)


def _mysql_errno(exc: Exception) -> int | None:
    code = getattr(exc, "args", None)
    if code and isinstance(code[0], int):
        return int(code[0])
    return None  # noqa: TRY300 - errno probe, not a raise path


async def _table_collations(pool: Any) -> dict[str, str]:
    """Map every table in the disposable database to its TABLE_COLLATION."""
    rows = await _sql(
        pool,
        "SELECT TABLE_NAME, TABLE_COLLATION FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'",
    )
    return {str(name): str(collation) for name, collation in rows}


async def _text_column_collations(pool: Any) -> list[tuple[str, str, str]]:
    """List ``(table, column, collation)`` for every text-typed column."""
    like = " OR ".join(f"DATA_TYPE LIKE '{kind}%'" for kind in ("char", "varchar", "text"))
    rows = await _sql(
        pool,
        "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS "
        f"WHERE TABLE_SCHEMA = DATABASE() AND ({like}) AND COLLATION_NAME IS NOT NULL",
    )
    return [(str(t), str(c), str(coll)) for t, c, coll in rows]


async def _apply_all_migrations(pool: Any, engine: str) -> None:
    """Apply every migration file for ``engine`` in order, replay-safe."""
    for path in _migration_files(engine):
        sql = path.read_text(encoding="utf-8")
        for statement in _split_for_test(sql):
            text = statement.strip().rstrip(";").strip()
            if not text or text.startswith("--") and set(text) <= {"-", " ", "\n"}:
                continue
            upper = text.upper()
            # ``AFTER UPDATE OF <cols>`` triggers in the migration files are not
            # valid MySQL/MariaDB syntax; the backend installs the journal
            # triggers from its inline DDL instead, so skip only that shape.
            if re.match(r"CREATE\s+TRIGGER\s+\w+\s+AFTER\s+UPDATE\s+OF\b", upper):
                continue
            try:
                await _sql(pool, text)
            except Exception as exc:  # noqa: BLE001 - replay tolerance mirrors provisioning
                errno = _mysql_errno(exc)
                # 1050 table exists, 1060 duplicate column, 1061 duplicate key,
                # 1068 multiple primary key, 1091 missing index on DROP,
                # 1280 wrong index name on DROP (MariaDB), 1359 trigger exists.
                # 1054 unknown column / 1146 missing table: statements that
                # target pgvector-era objects the MySQL family never creates
                # (the backend does not execute them either).
                if errno in (1054, 1146) and ("CREATE" in upper or "ALTER" in upper):
                    continue
                if errno in (1050, 1060, 1061, 1068, 1091, 1280, 1359) and (
                    "CREATE" in upper or "ALTER" in upper or "DROP" in upper or "CALL" in upper
                ):
                    continue
                raise


async def _reset(pool: Any, engine: str) -> None:
    """Delete every row this module creates so reruns pass."""
    await _sql(pool, "DELETE FROM federation_changes WHERE memory_id = %s", (_id("join-mem"),))
    await _sql(pool, "DELETE FROM memory_tags WHERE memory_id = %s", (_id("join-mem"),))
    await _sql(pool, "DELETE FROM deletion_log WHERE memory_id = %s", (_id("join-mem"),))
    if engine == "mysql":
        await _sql(pool, "DELETE FROM deletion_requests WHERE id = %s", (_id("join-del"),))
        await _sql(pool, "DELETE FROM memory_archive WHERE id = %s", (_id("join-mem"),))
    await _sql(
        pool,
        "DELETE FROM memories WHERE id = %s",
        (_id("join-mem"),),
    )


async def _seed_join_rows(pool: Any, engine: str) -> None:
    mid = _id("join-mem")
    await _sql(
        pool,
        "INSERT INTO memories (id, content, content_hash, category, owner_id, namespace) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (mid, "collation join probe", "hash-join", "cat-join", "owner-join", "ns-join"),
    )
    await _sql(
        pool,
        "INSERT INTO memory_tags (memory_id, tag) VALUES (%s, %s)",
        (mid, "tag-join"),
    )
    if engine == "mysql":
        await _sql(
            pool,
            "INSERT INTO deletion_requests (id, target_user_id, requested_by) VALUES (%s, %s, %s)",
            (_id("join-del"), "owner-join", "owner-join"),
        )
        await _sql(
            pool,
            "INSERT INTO memory_archive (id, compressed_content, original_size_bytes, "
            "compressed_size_bytes) VALUES (%s, UNHEX(%s), %s, %s)",
            (mid, "78", 1, 1),
        )
    await _sql(
        pool,
        "INSERT INTO deletion_log (id, memory_id, content_hash, requested_by, requested_at, "
        "request_kind) VALUES (%s, %s, %s, %s, %s, %s)",
        (_id("join-log"), mid, "hash-join", "owner-join", _naive_utc(), "test"),
    )
    # The journal triggers fire on the memories insert above; one backfill
    # row covers file-only paths that provisioning already applied.
    await _sql(
        pool,
        "INSERT IGNORE INTO federation_changes "
        "(memory_id, changed_at, old_public, old_exportable, new_public, new_exportable) "
        "VALUES (%s, %s, 0, 0, 1, 1)",
        (mid, _naive_utc()),
    )


def _naive_utc() -> Any:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).replace(tzinfo=None)


@pytest.mark.asyncio
async def test_server_default_database_provisions_explicit_collations(
    collation_db: Any,
) -> None:
    """Every migrated table/column resolves to the explicit collation."""
    backend, pool, engine = collation_db
    del backend
    await _apply_all_migrations(pool, engine)
    tables = await _table_collations(pool)
    assert tables, "expected provisioned tables in the disposable database"
    for table, collation in tables.items():
        assert collation == _expected_table_collation(table), (
            f"{table}: collation {collation!r} inherits the database default; "
            f"expected {_expected_table_collation(table)!r}"
        )
    columns = await _text_column_collations(pool)
    assert columns, "expected text columns in the disposable database"
    for table, column, collation in columns:
        expected = _expected_table_collation(table)
        # Columns with an explicit, deliberate override in the DDL: the
        # case-sensitive tag column and ascii id columns (FK-compatible).
        if (table, column) in _EXPLICIT_COLUMN_COLLATIONS:
            assert collation == _EXPLICIT_COLUMN_COLLATIONS[(table, column)]
            continue
        if collation.startswith("ascii_"):
            continue
        assert collation == expected, (
            f"{table}.{column}: collation {collation!r} inherits the database default; expected {expected!r}"
        )


@pytest.mark.asyncio
async def test_joins_across_migrated_tables(collation_db: Any) -> None:
    """Joins across migrated tables run instead of raising collation errors."""
    _, pool, engine = collation_db
    await _apply_all_migrations(pool, engine)
    await _reset(pool, engine)
    try:
        await _seed_join_rows(pool, engine)
        mid = _id("join-mem")
        rows = await _sql(
            pool,
            "SELECT m.id, t.tag, f.memory_id FROM memories m "
            "JOIN memory_tags t ON t.memory_id = m.id "
            "JOIN federation_changes f ON f.memory_id = m.id "
            "WHERE m.id = %s",
            (mid,),
        )
        assert rows, "expected the cross-table join to return the seeded row"
        rows = await _sql(
            pool,
            "SELECT m.id, d.request_kind FROM memories m JOIN deletion_log d ON d.memory_id = m.id WHERE m.id = %s",
            (mid,),
        )
        assert rows, "expected the deletion-log join to return the seeded row"
        if engine == "mysql":
            rows = await _sql(
                pool,
                "SELECT m.id, a.id FROM memories m JOIN memory_archive a ON a.id = m.id WHERE m.id = %s",
                (mid,),
            )
            assert rows, "expected the archive join to return the seeded row"
    finally:
        await _reset(pool, engine)


# ── fake-based unit tests (run everywhere, no server) ────────────────────────


def _strip_sql_comments(sql: str) -> str:
    """Remove ``--`` line comments and ``/* */`` blocks for DDL scanning."""
    sql = re.sub(r"/\*.*?\*/", " ", sql, flags=re.S)
    kept = []
    for line in sql.splitlines():
        out: list[str] = []
        i = 0
        instr: str | None = None
        while i < len(line):
            ch = line[i]
            if instr is not None:
                out.append(ch)
                if ch == "\\" and i + 1 < len(line):
                    # Backslash-escaped quote inside a string literal
                    # (e.g. 'It\'s') must not end the string.
                    out.append(line[i + 1])
                    i += 1
                elif ch == instr:
                    # Doubled-quote escape ('' inside a '...' literal).
                    if instr == "'" and line[i + 1 : i + 2] == "'":
                        out.append("'")
                        i += 1
                    else:
                        instr = None
            elif ch in ("'", '"', "`"):
                instr = ch
                out.append(ch)
            elif ch == "-" and line[i + 1 : i + 2] == "-":
                break
            else:
                out.append(ch)
            i += 1
        kept.append("".join(out))
    return "\n".join(kept)


def _iter_create_tables(sql: str) -> list[tuple[str, str]]:
    """Yield ``(table, table-options-tail)`` for each CREATE TABLE."""
    sql = _strip_sql_comments(sql)
    out = []
    for match in re.finditer(r"CREATE TABLE\s+(?:IF NOT EXISTS\s+)?`?(\w+)", sql, re.I):
        start = match.start()
        end = sql.find(";", match.end())
        stmt = sql[start : end if end > 0 else len(sql)]
        depth = 0
        close = -1
        instr = None
        body = stmt[stmt.find("(") :]
        for i, ch in enumerate(body):
            if instr:
                if ch == instr:
                    instr = None
            elif ch in ("'", '"', "`"):
                instr = ch
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    close = i
                    break
        tail = body[close:] if close > 0 else ""
        out.append((match.group(1), tail))
    return out


def _migration_sql_files() -> list[Path]:
    return sorted(_MIGRATION_ROOT.glob("migrations_mysql/*.sql")) + sorted(
        _MIGRATION_ROOT.glob("migrations_mariadb/*.sql")
    )


def test_every_migration_create_table_is_collation_explicit() -> None:
    """No migration CREATE TABLE may rely on the database default."""
    offenders = []
    for path in _migration_sql_files():
        for table, tail in _iter_create_tables(path.read_text(encoding="utf-8")):
            if not re.search(r"CHARSET|COLLATE", tail, re.I):
                offenders.append(f"{path.name}::{table}")
    assert not offenders, "CREATE TABLE without table-level collation: " + ", ".join(offenders)


def test_every_migration_text_add_column_is_collation_explicit() -> None:
    """No migration ADD COLUMN of a text type may rely on the database default."""
    pattern = re.compile(
        r"ADD\s+(?:COLUMN\s+)?(?:IF NOT EXISTS\s+)?`?\w+`?\s+"
        r"((?:VARCHAR\s*\(\s*\d+\s*\)|CHAR\s*\(\s*\d+\s*\)"
        r"|(?:LONG|MEDIUM|TINY)?TEXT)[^,;\n]*)",
        re.I,
    )
    offenders = []
    for path in _migration_sql_files():
        for match in pattern.finditer(path.read_text(encoding="utf-8")):
            decl = match.group(1)
            if not re.search(r"COLLATE|CHARACTER SET", decl, re.I):
                offenders.append(f"{path.name}::{decl.strip()[:70]}")
    assert not offenders, "ADD COLUMN without explicit collation: " + ", ".join(offenders)


def test_inline_ddl_tables_are_collation_explicit() -> None:
    """The runtime inline DDL must stay collation-explicit too."""
    from mnemos.persistence import mariadb as mariadb_mod
    from mnemos.persistence import mysql as mysql_mod

    offenders = []
    for mod in (mysql_mod, mariadb_mod):
        for name in dir(mod):
            if not name.startswith("_DDL_"):
                continue
            value = getattr(mod, name)
            if not isinstance(value, str) or "CREATE TABLE" not in value:
                continue
            for table, tail in _iter_create_tables(value):
                if not re.search(r"CHARSET|COLLATE", tail, re.I):
                    offenders.append(f"{mod.__name__}.{name}::{table}")
    assert not offenders, "inline DDL without table-level collation: " + ", ".join(offenders)
