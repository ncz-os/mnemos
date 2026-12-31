"""Migration 0101: versions get no group once, and the former values are kept.

SQLite always runs. PostgreSQL runs with ``MNEMOS_TEST_DB`` and Oracle with
``MNEMOS_TEST_ORACLE_DSN``, each naming a server this suite may write to.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest

from mnemos.persistence import schema
from tests.test_portability_fixes_r2_cross_backend import _add, _add_version, _all, _run

NAME = "0101_memory_version_groups_cleared.sql"
MIGRATIONS = Path(schema.__file__).resolve().parents[1] / "db_migrations"
SEED = (
    "INSERT INTO memories (id, group_id) VALUES ('m', 'team-b')",
    "INSERT INTO memory_versions (id, memory_id, group_id) VALUES ('{0}', 'm', 'team-b')",
    "INSERT INTO memory_versions (id, memory_id, group_id) VALUES ('{1}', 'm', NULL)",
)
LATER = "INSERT INTO memory_versions (id, memory_id, group_id) VALUES ('{2}', 'm', 'team-b')"
IDS = tuple(str(uuid.uuid5(uuid.NAMESPACE_URL, name)) for name in ("old", "none", "new"))


def _file(directory: str) -> Path:
    return MIGRATIONS / directory / NAME


@pytest.mark.asyncio
async def test_a_sqlite_store_clears_existing_groups_once(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    path = tmp_path / "store.db"

    async def groups(store, table: str = "memory_versions", key: str = "id") -> dict:
        return {row[key]: row["group_id"] for row in await _all(store, f"SELECT {key}, group_id FROM {table}")}

    store = SqliteBackend(path, settings)
    await store.open()
    await _add(store, "m")
    old = await _add_version(store, "m", 1, group_id="team-b")
    main = next(key for key in await groups(store) if key != old)
    # As a released version leaves it: a filled group and no 0101.
    await _run(store, "DROP TABLE memory_version_groups_cleared")
    await _run(store, "DELETE FROM schema_marker WHERE name = ?", NAME)
    await store.close()

    store = SqliteBackend(path, settings)
    await store.open()
    assert await groups(store) == {main: None, old: None}
    assert await groups(store, "memory_version_groups_cleared", "version_id") == {old: "team-b"}
    new = await _add_version(store, "m", 2, group_id="team-b")
    await store.close()

    store = SqliteBackend(path, settings)
    await store.open()
    assert await groups(store) == {main: None, old: None, new: "team-b"}
    await store.close()


@pytest.mark.asyncio
async def test_postgres_clears_existing_groups_once():
    dsn = os.getenv("MNEMOS_TEST_DB")
    if not dsn:
        pytest.skip("set MNEMOS_TEST_DB for the live PostgreSQL check")
    import asyncpg

    scratch = "mvgroups_" + uuid.uuid4().hex[:12]
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f"CREATE SCHEMA {scratch}")
        await conn.execute(f"SET search_path TO {scratch}")
        await conn.execute("CREATE TABLE memories (id TEXT PRIMARY KEY, group_id TEXT)")
        await conn.execute("CREATE TABLE memory_versions (id UUID PRIMARY KEY, memory_id TEXT, group_id TEXT)")
        for statement in SEED:
            await conn.execute(statement.format(*IDS))

        async def groups() -> dict:
            return {str(r["id"]): r["group_id"] for r in await conn.fetch("SELECT id, group_id FROM memory_versions")}

        await schema._apply_postgres_migrations(conn, [_file("migrations")], 3)
        assert await groups() == {IDS[0]: None, IDS[1]: None}
        kept = await conn.fetch("SELECT version_id, memory_id, group_id FROM memory_version_groups_cleared")
        assert [(str(r[0]), r[1], r[2]) for r in kept] == [(IDS[0], "m", "team-b")]
        await conn.execute(LATER.format(*IDS))
        await schema._apply_postgres_migrations(conn, [_file("migrations")], 3)
        assert await groups() == {IDS[0]: None, IDS[1]: None, IDS[2]: "team-b"}
        await conn.execute("DELETE FROM memory_versions")
        assert await conn.fetchval("SELECT COUNT(*) FROM memory_version_groups_cleared") == 0
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {scratch} CASCADE")
        await conn.close()


@pytest.mark.parametrize("stopped_after_copy", [False, True])
def test_oracle_clears_existing_groups_once(stopped_after_copy):
    admin_dsn = os.getenv("MNEMOS_TEST_ORACLE_ADMIN_DSN")
    if not admin_dsn:
        pytest.skip("set MNEMOS_TEST_ORACLE_ADMIN_DSN (may create a user) for the live Oracle check")
    oracledb = pytest.importorskip("oracledb")
    from urllib.parse import urlsplit

    parts = urlsplit(admin_dsn)
    target = f"{parts.hostname}:{parts.port}{parts.path}"
    user, password = "MVG_" + uuid.uuid4().hex[:10].upper(), "T" + uuid.uuid4().hex[:20]
    admin = oracledb.connect(user=parts.username, password=parts.password, dsn=target)
    try:
        cursor = admin.cursor()
        cursor.execute(f'CREATE USER {user} IDENTIFIED BY "{password}" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users')
        cursor.execute(f"GRANT CREATE SESSION, CREATE TABLE, CREATE TRIGGER TO {user}")
        conn = oracledb.connect(user=user, password=password, dsn=target)
        cursor = conn.cursor()

        def migrate() -> None:
            sql = schema.render_migration_sql(_file("migrations_oracle"), backend="oracle", embedding_dim=3)
            for statement in schema.split_oracle_statements(sql):
                cursor.execute(statement)
            conn.commit()

        def groups() -> dict:
            return dict(cursor.execute("SELECT id, group_id FROM memory_versions").fetchall())

        cursor.execute("CREATE TABLE memories (id VARCHAR2(100) PRIMARY KEY, group_id VARCHAR2(100))")
        cursor.execute(
            "CREATE TABLE memory_versions (id VARCHAR2(100) PRIMARY KEY, memory_id VARCHAR2(100) NOT NULL, "
            "group_id VARCHAR2(100))"
        )
        for statement in SEED:
            cursor.execute(statement.format(*IDS))
        conn.commit()
        if stopped_after_copy:
            cursor.execute(
                "CREATE TABLE memory_version_groups_cleared AS SELECT id AS version_id, memory_id, group_id "
                "FROM memory_versions WHERE group_id IS NOT NULL"
            )
        migrate()
        assert groups() == {IDS[0]: None, IDS[1]: None}
        kept = cursor.execute("SELECT version_id, memory_id, group_id FROM memory_version_groups_cleared").fetchall()
        assert kept == [(IDS[0], "m", "team-b")]
        cursor.execute(LATER.format(*IDS))
        migrate()
        assert groups() == {IDS[0]: None, IDS[1]: None, IDS[2]: "team-b"}
        cursor.execute("DELETE FROM memory_versions")
        assert cursor.execute("SELECT COUNT(*) FROM memory_version_groups_cleared").fetchone() == (0,)
        conn.close()
    finally:
        admin.cursor().execute(f"DROP USER {user} CASCADE")
        admin.close()


def test_db2_changes_groups_only_together_with_the_table():
    statement, constraint = schema.split_db2_statements(_file("migrations_db2").read_text(encoding="utf-8"))
    # A kept value goes when its version is deleted, also on a table made
    # before the constraint was.
    assert "SYSCAT.REFERENCES" in constraint and "ON DELETE CASCADE" in constraint
    guard, body = statement.split("THEN", 1)
    assert "NOT EXISTS" in guard and "MEMORY_VERSION_GROUPS_CLEARED" in guard
    order = [body.index(text) for text in ("CREATE TABLE", "INSERT INTO", "UPDATE memory_versions", "END IF")]
    assert order == sorted(order)
