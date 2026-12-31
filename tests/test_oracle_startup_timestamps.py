"""Schema startup keeps stored ``created``/``updated`` values on Oracle.

Every server start replays the Oracle schema files, so the step that fills
``created``/``updated`` from the legacy ``created_at``/``updated_at`` columns
must run once per database and never again.
"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio

from mnemos.persistence.schema import (
    ensure_oracle_schema,
    oracle_migration_paths,
    render_migration_sql,
    split_oracle_statements,
)

CORE_FILE = "0001_core_schema.sql"


def _core_statements() -> list[str]:
    path = next(p for p in oracle_migration_paths() if p.name == CORE_FILE)
    sql = render_migration_sql(path, backend="oracle", embedding_dim=8)
    return split_oracle_statements(sql)


def test_timestamp_fill_is_limited_to_unfilled_columns() -> None:
    fills = [s for s in _core_statements() if "fill_col" in s]
    assert len(fills) == 1
    assert "nullable = 'Y'" in fills[0]
    assert "IS NULL" in fills[0]
    others = [s for s in _core_statements() if "fill_col" not in s]
    assert not [s for s in others if "UPDATE memories" in s]


async def _one(conn, sql: str, **params):
    cursor = conn.cursor()
    try:
        await cursor.execute(sql, params)
        return await cursor.fetchone()
    finally:
        cursor.close()


async def _run(conn, sql: str, **params) -> None:
    cursor = conn.cursor()
    try:
        await cursor.execute(sql, params)
    finally:
        cursor.close()


@pytest_asyncio.fixture
async def pool():
    dsn = os.environ.get("MNEMOS_TEST_ORACLE_DSN")
    if not dsn:
        pytest.skip("MNEMOS_TEST_ORACLE_DSN not set")
    pytest.importorskip("oracledb")
    from mnemos.persistence.oracle import create_oracle_pool

    pool = await create_oracle_pool(dsn)
    try:
        yield pool
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_restart_keeps_stored_timestamps(pool) -> None:
    from tests.persistence._embedding_dim import live_settings

    settings = await live_settings("oracle", pool)
    await ensure_oracle_schema(pool, settings)
    memory_id = f"mem_{uuid.uuid4().hex}"
    created = datetime(2020, 1, 2, 3, 4, 5, 678901, tzinfo=timezone.utc)
    updated = datetime(2021, 6, 7, 8, 9, 10, 123456, tzinfo=timezone.utc)
    select = (
        "SELECT TO_CHAR(SYS_EXTRACT_UTC(created), 'YYYY-MM-DD HH24:MI:SS.FF6'), "
        "TO_CHAR(SYS_EXTRACT_UTC(updated), 'YYYY-MM-DD HH24:MI:SS.FF6') "
        "FROM memories WHERE id = :id"
    )
    async with pool.acquire() as conn:
        await _run(
            conn,
            "INSERT INTO memories (id, content, category, created, updated) "
            "VALUES (:id, 'timestamps', 'facts', "
            "FROM_TZ(CAST(:created AS TIMESTAMP(6)), 'UTC'), "
            "FROM_TZ(CAST(:updated AS TIMESTAMP(6)), 'UTC'))",
            id=memory_id,
            created=created.replace(tzinfo=None),
            updated=updated.replace(tzinfo=None),
        )
        await conn.commit()
        before = await _one(conn, select, id=memory_id)
    try:
        await ensure_oracle_schema(pool, settings)
        await ensure_oracle_schema(pool, settings)
        async with pool.acquire() as conn:
            assert await _one(conn, select, id=memory_id) == before
    finally:
        async with pool.acquire() as conn:
            await _run(conn, "DELETE FROM memories WHERE id = :id", id=memory_id)
            await conn.commit()


@pytest.mark.asyncio
async def test_legacy_table_is_filled_once(pool) -> None:
    table = f"ts_{uuid.uuid4().hex[:20]}"
    blocks = [
        s.replace("'MEMORIES'", f"'{table.upper()}'").replace(" memories ", f" {table} ")
        for s in _core_statements()
        if "add_col(" in s or "fill_col(" in s
    ]
    memory_blocks = [s for s in blocks if "created" in s.lower()]
    assert len(memory_blocks) == 2
    select = (
        "SELECT TO_CHAR(SYS_EXTRACT_UTC(created), 'YYYY'), "
        f"TO_CHAR(SYS_EXTRACT_UTC(updated), 'YYYY') FROM {table} WHERE id = :id"
    )
    async with pool.acquire() as conn:
        await _run(
            conn,
            f"CREATE TABLE {table} (id VARCHAR2(20) PRIMARY KEY, created_at DATE, updated_at DATE)",
        )
        try:
            await _run(
                conn,
                f"INSERT INTO {table} VALUES ('old', DATE '2019-06-15', DATE '2020-06-15')",
            )
            await conn.commit()
            for block in memory_blocks:
                await _run(conn, block)
            await conn.commit()
            assert await _one(conn, select, id="old") == ("2019", "2020")

            await _run(
                conn,
                f"UPDATE {table} SET updated = TIMESTAMP '2024-06-15 12:00:00 +00:00'",
            )
            await conn.commit()
            for block in memory_blocks:
                await _run(conn, block)
            await conn.commit()
            assert await _one(conn, select, id="old") == ("2019", "2024")

            nullable = await _one(
                conn,
                "SELECT COUNT(*) FROM user_tab_columns WHERE table_name = :t "
                "AND column_name IN ('CREATED', 'UPDATED') AND nullable = 'N'",
                t=table.upper(),
            )
            assert nullable[0] == 2
        finally:
            await _run(conn, f"DROP TABLE {table} PURGE")
