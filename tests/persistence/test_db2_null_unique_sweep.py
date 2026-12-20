"""Db2 unique indexes over nullable columns must keep NULL rows distinct.

Db2 treats NULL key parts as equal in a unique index, so a UNIQUE index on a
nullable column (or column pair with a nullable part) allows only one NULL
row unless it is rebuilt (migrations 0084 and 0085). Live Db2 only: skipped
unless MNEMOS_TEST_DB2_DSN is set. Fixtures delete their own rows before and
after each test.
"""

from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio

from mnemos.persistence.oracle_helpers import _call

DSN_ENV = "MNEMOS_TEST_DB2_DSN"
_NS = uuid.UUID("0b0c2c1a-61a3-4c5e-9d55-5a1f2f0b7d11")


def _id(name: str) -> str:
    return str(uuid.uuid5(_NS, f"db2-null-unique/{name}"))


class _Conn:
    """A tiny helper over one pooled Db2 connection."""

    def __init__(self, conn):
        self.conn = conn

    async def run(self, sql: str, params: tuple = ()) -> list[tuple]:
        cursor = await _call(self.conn.cursor)
        try:
            await _call(cursor.execute, sql, params)
            rows = []
            if cursor.description:
                rows = [tuple(r) for r in await _call(cursor.fetchall)]
            return rows
        finally:
            await _call(cursor.close)

    async def commit(self) -> None:
        await _call(self.conn.commit)


@pytest_asyncio.fixture
async def db():
    dsn = os.environ.get(DSN_ENV)
    if not dsn:
        pytest.skip(f"Db2 not configured: set {DSN_ENV} to a disposable Db2 database")
    from mnemos.persistence.db2 import Db2Backend, create_db2_pool
    from mnemos.persistence.schema import read_db2_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_db2_pool(dsn, min_size=1, max_size=2)
    # Read the provisioned width through the PRODUCT reader: the settings
    # mirror must agree with the live column or the loud startup check
    # refuses the backend.
    async with pool.acquire() as conn:
        width = await read_db2_embedding_column_dim(conn)
    backend = Db2Backend(pool, provisioned_settings(width, db2_dialect="compat"))
    await backend.open()
    try:
        async with pool.acquire() as raw:
            yield _Conn(raw)
    finally:
        await backend.close()


async def _wipe(db: _Conn) -> None:
    # Delete only the exact refs this suite seeds: a LIKE prefix on a shared
    # id space can match another job's rows.
    for n in ("ref-1", "ref-2", "ref-3", "ref-4"):
        await db.run("DELETE FROM consultation_memory_refs WHERE id = ?", (_id(n),))
    await db.run("DELETE FROM graeae_consultations WHERE id = ?", (_id("consultation"),))
    for n in ("mem-1", "mem-2"):
        await db.run("DELETE FROM memories WHERE id = ?", (_id(n),))
    for n in ("session-1", "session-2"):
        await db.run("DELETE FROM sessions WHERE id = ?", (_id(n),))
    await db.commit()


@pytest.mark.asyncio
async def test_sessions_allow_several_rows_with_a_null_session_id(db: _Conn) -> None:
    await _wipe(db)
    try:
        for name in ("session-1", "session-2"):
            await db.run("INSERT INTO sessions (id, user_id) VALUES (?, ?)", (_id(name), "null-unique-test"))
        await db.commit()
        rows = await db.run("SELECT COUNT(*) FROM sessions WHERE id IN (?, ?)", (_id("session-1"), _id("session-2")))
        assert rows[0][0] == 2
    finally:
        await _wipe(db)


async def _seed_consultation(db: _Conn) -> None:
    await db.run(
        "INSERT INTO graeae_consultations"
        " (id, prompt, task_type, consensus_response, context_quality_summary,"
        " compression_manifest, context_memory_ids, model_variants)"
        " VALUES (?, ?, ?, ?, '{}', '{}', '{}', '{}')",
        (_id("consultation"), "null-unique-test", "test", "n/a"),
    )


@pytest.mark.asyncio
async def test_consultation_refs_allow_several_null_memory_rows(db: _Conn) -> None:
    await _wipe(db)
    try:
        await _seed_consultation(db)
        for name in ("ref-1", "ref-2"):
            await db.run(
                "INSERT INTO consultation_memory_refs (id, consultation_id, memory_id) VALUES (?, ?, NULL)",
                (_id(name), _id("consultation")),
            )
        await db.commit()
        rows = await db.run(
            "SELECT COUNT(*) FROM consultation_memory_refs WHERE consultation_id = ? AND memory_id IS NULL",
            (_id("consultation"),),
        )
        assert rows[0][0] == 2
    finally:
        await _wipe(db)


@pytest.mark.asyncio
async def test_consultation_refs_still_reject_a_duplicate_memory(db: _Conn) -> None:
    await _wipe(db)
    try:
        await _seed_consultation(db)
        await db.run(
            "INSERT INTO memories (id, content, owner_id, namespace) VALUES (?, ?, ?, ?)",
            (_id("mem-1"), "null-unique-test", "null-unique-test", "default"),
        )
        await db.run(
            "INSERT INTO consultation_memory_refs (id, consultation_id, memory_id) VALUES (?, ?, ?)",
            (_id("ref-1"), _id("consultation"), _id("mem-1")),
        )
        with pytest.raises(Exception, match="SQL0803N"):
            await db.run(
                "INSERT INTO consultation_memory_refs (id, consultation_id, memory_id) VALUES (?, ?, ?)",
                (_id("ref-2"), _id("consultation"), _id("mem-1")),
            )
    finally:
        await db.conn.rollback() if hasattr(db.conn, "rollback") else None
        await _wipe(db)


@pytest.mark.asyncio
async def test_deleting_two_referenced_memories_nulls_both_refs(db: _Conn) -> None:
    """ON DELETE SET NULL on two refs of one consultation must not collide."""
    await _wipe(db)
    try:
        await _seed_consultation(db)
        for i, name in enumerate(("mem-1", "mem-2"), start=1):
            await db.run(
                "INSERT INTO memories (id, content, owner_id, namespace) VALUES (?, ?, ?, ?)",
                (_id(name), "null-unique-test", "null-unique-test", "default"),
            )
            await db.run(
                "INSERT INTO consultation_memory_refs (id, consultation_id, memory_id) VALUES (?, ?, ?)",
                (_id(f"ref-{i}"), _id("consultation"), _id(name)),
            )
        await db.commit()
        await db.run("DELETE FROM memories WHERE id IN (?, ?)", (_id("mem-1"), _id("mem-2")))
        await db.commit()
        rows = await db.run(
            "SELECT COUNT(*) FROM consultation_memory_refs WHERE consultation_id = ? AND memory_id IS NULL",
            (_id("consultation"),),
        )
        assert rows[0][0] == 2
    finally:
        await _wipe(db)
