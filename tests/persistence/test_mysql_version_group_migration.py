"""Upgrade path for the ``memory_versions.group_id`` column (MySQL, MariaDB).

A database created before the column existed gains it on open, through
migration 0097. This runs the migration against a scratch database that has
the older table shape and checks that:

* the column and its index appear, and existing versions carry no group: the
  group they were taken under was never recorded;
* a second run changes nothing, so a version keeps the group it was taken
  under;
* a run that stopped after adding the column (no index yet) is completed by
  the next run, without writing to any version.

Runs on each engine whose DSN variable is set (``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``). The scratch database carries a per-run tag and
is dropped in a ``finally`` block.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from mnemos.persistence.mysql import _ensure_mysql_version_group_schema, _split_mysql_statements

_ENGINES = {
    "mysql": ("MNEMOS_TEST_MYSQL_DSN", "migrations_mysql"),
    "mariadb": ("MNEMOS_TEST_MARIADB_DSN", "migrations_mariadb"),
}
_MIGRATIONS = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"


def _statements(directory: str) -> list[str]:
    sql = (_MIGRATIONS / directory / "0097_memory_versions_group.sql").read_text(encoding="utf-8")
    return [s for s in _split_mysql_statements(sql) if s.strip()]


@pytest.mark.parametrize("directory", ["migrations_mysql", "migrations_mariadb"])
def test_migration_steps_are_guarded_by_catalog_probes(directory: str) -> None:
    """Every change is prepared from a probe, so a replay runs no DDL."""
    statements = _statements(directory)
    text = "\n".join(statements)
    assert "information_schema.COLUMNS" in text and "information_schema.STATISTICS" in text
    for change in (
        "ALTER TABLE memory_versions ADD COLUMN group_id",
        "CREATE INDEX idx_mv_group",
    ):
        guarded = [s for s in statements if change in s]
        assert len(guarded) == 1, change
        assert "IF(" in guarded[0] and "'DO 0'" in guarded[0], change
    assert "UPDATE memory_versions" not in text
    # The two server lines share one file apart from the comment header.
    assert _statements("migrations_mysql")[1:] == _statements("migrations_mariadb")[1:]


async def _pool(engine: str, dsn: str) -> Any:
    if engine == "mysql":
        from mnemos.persistence.mysql import create_mysql_pool as factory
    else:
        from mnemos.persistence.mariadb import create_mariadb_pool as factory
    return await factory(dsn, min_size=1, max_size=1)


async def _close(pool: Any) -> None:
    pool.close()
    await pool.wait_closed()


async def _rows(conn: Any, sql: str) -> list[tuple[Any, ...]]:
    async with conn.cursor() as cursor:
        await cursor.execute(sql)
        return [tuple(row) for row in await cursor.fetchall()]


async def _run(conn: Any, *statements: str) -> None:
    async with conn.cursor() as cursor:
        for statement in statements:
            await cursor.execute(statement)
    await conn.commit()


async def _groups(conn: Any) -> dict[str, str | None]:
    return {row[0]: row[1] for row in await _rows(conn, "SELECT id, group_id FROM memory_versions")}


async def _has_index(conn: Any) -> bool:
    rows = await _rows(
        conn,
        "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() "
        "AND TABLE_NAME = 'memory_versions' AND INDEX_NAME = 'idx_mv_group'",
    )
    return bool(rows[0][0])


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", sorted(_ENGINES))
async def test_existing_database_gains_the_group_column(engine: str) -> None:
    env, directory = _ENGINES[engine]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{engine} backend not configured — set {env} to a live database to run this arm")
    scratch = f"mvgroup_{uuid.uuid4().hex[:12]}"
    parts = urlsplit(dsn)
    scratch_dsn = urlunsplit(parts._replace(path=f"/{scratch}"))

    admin = await _pool(engine, dsn)
    try:
        async with admin.acquire() as conn:
            await _run(conn, f"CREATE DATABASE `{scratch}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        try:
            pool = await _pool(engine, scratch_dsn)
            try:
                async with pool.acquire() as conn:
                    await _run(
                        conn,
                        "CREATE TABLE memories (id VARCHAR(64) NOT NULL PRIMARY KEY, group_id VARCHAR(256))",
                        "CREATE TABLE memory_versions (id VARCHAR(64) NOT NULL PRIMARY KEY, "
                        "memory_id VARCHAR(64) NOT NULL, version_num INT NOT NULL)",
                        "INSERT INTO memories (id, group_id) VALUES ('m-team', 'team-a'), ('m-none', NULL)",
                        "INSERT INTO memory_versions (id, memory_id, version_num) VALUES "
                        "('v1', 'm-team', 1), ('v2', 'm-team', 2), ('v3', 'm-none', 1), ('v4', 'm-gone', 1)",
                    )

                    await _ensure_mysql_version_group_schema(conn, directory_name=directory)
                    await conn.commit()
                    assert await _groups(conn) == {"v1": None, "v2": None, "v3": None, "v4": None}
                    assert await _has_index(conn)

                    # Replay on a migrated database: nothing is recomputed.
                    await _run(
                        conn,
                        "UPDATE memory_versions SET group_id = 'team-a' WHERE id = 'v2'",
                        "UPDATE memories SET group_id = 'team-b' WHERE id = 'm-team'",
                        "UPDATE memories SET group_id = 'team-c' WHERE id = 'm-none'",
                    )
                    await _ensure_mysql_version_group_schema(conn, directory_name=directory)
                    await conn.commit()
                    assert await _groups(conn) == {"v1": None, "v2": "team-a", "v3": None, "v4": None}

                    # A run that stopped before the index is finished by the next one.
                    await _run(
                        conn,
                        "DROP INDEX idx_mv_group ON memory_versions",
                        "INSERT INTO memory_versions (id, memory_id, version_num) VALUES ('v5', 'm-team', 3)",
                    )
                    await _ensure_mysql_version_group_schema(conn, directory_name=directory)
                    await conn.commit()
                    assert await _groups(conn) == {
                        "v1": None,
                        "v2": "team-a",
                        "v3": None,
                        "v4": None,
                        "v5": None,
                    }
                    assert await _has_index(conn)
            finally:
                await _close(pool)
        finally:
            async with admin.acquire() as conn:
                await _run(conn, f"DROP DATABASE IF EXISTS `{scratch}`")
    finally:
        await _close(admin)
