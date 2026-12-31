"""Live PostgreSQL and MySQL-family checks for upgrades (skip without a test database)."""

from __future__ import annotations

import asyncio
import os

import pytest

from mnemos.core.config import reload_settings

from tests.test_conditional_embedding_mutations_live import _dsn_for
from tests.test_vector_space_cross_backend import BGE, NOMIC, _clear, _defaults, _vector, backend_case, store  # noqa: F401

pytestmark = pytest.mark.asyncio


async def test_lexical_search_still_works_after_a_failed_vector_search(store):  # noqa: F811
    from mnemos.api.routes.memories import _optional_savepoint

    if store.engine != "postgres":
        pytest.skip("only PostgreSQL ends the transaction with the statement")
    async with store.backend.transactional() as tx:
        with pytest.raises(Exception, match="does not exist"):
            async with _optional_savepoint(tx):
                await tx.conn.fetch("SELECT missing_column FROM memory_embedding_models")
        assert await store.backend.memories.count_pending_embeddings(tx) == 0


async def test_the_vector_index_serves_the_filtered_search(store):  # noqa: F811
    if store.engine != "postgres":
        pytest.skip("PostgreSQL plan")
    from mnemos.core.embedding_identity import tag_vector

    try:
        async with store.backend.transactional() as tx:
            sql, params = await store.backend.memories._vector_space_condition(tx, tag_vector(_vector(store.dim), BGE))
            assert params == ["bge-m3"]
            # A few rows are cheaper to sort; ask whether the index can serve the order.
            await tx.conn.execute("SET LOCAL enable_seqscan = off")
            await tx.conn.execute("SET LOCAL enable_sort = off")
            plan = await tx.conn.fetch(
                "EXPLAIN SELECT m.id FROM memories m WHERE m.embedding IS NOT NULL AND NOT EXISTS (SELECT 1 FROM "
                "memory_embedding_models em WHERE em.memory_id = m.id AND em.vector_space <> 'bge-m3') "
                "ORDER BY m.embedding <=> $1::vector LIMIT 5",
                str(_vector(store.dim)),
            )
        assert "idx_memories_embedding" in "\n".join(row[0] for row in plan)
    finally:
        await _clear(store)


@pytest.fixture
def restore_environment():
    """Backends opened concurrently set and restore variables out of order; put them back."""
    before = dict(os.environ)
    yield
    os.environ.clear()
    os.environ.update(before)
    reload_settings()


@pytest.mark.parametrize("engine", ["mysql", "mariadb"])
async def test_two_servers_can_upgrade_one_database_together(engine, restore_environment):
    """Both start against a schema that lacks the newest columns, index and triggers."""
    dsn = _dsn_for(engine)
    if not dsn or os.getenv("MNEMOS_TEST_ALLOW_RESET") != "1":
        pytest.skip(f"{engine}: needs a disposable database that may be reset")
    from tests.persistence._embedding_dim import build_live_backend

    first = await build_live_backend(engine, dsn)
    try:
        async with first.transactional() as tx, tx.conn.cursor() as cursor:
            for trigger in ("embedding_model_forget", "embedding_model_forget_delete"):
                await cursor.execute(f"DROP TRIGGER IF EXISTS {trigger}")
            await cursor.execute("ALTER TABLE memory_embedding_models DROP INDEX ix_memory_embedding_models_space")
            for column in ("vector_space", "vector_dimension", "attribution"):
                await cursor.execute(f"ALTER TABLE memory_embedding_models DROP COLUMN {column}")
        opened = await asyncio.gather(*(build_live_backend(engine, dsn) for _ in range(3)))
        for backend in opened:
            await backend.close()
        async with first.transactional() as tx, tx.conn.cursor() as cursor:
            await cursor.execute("SELECT vector_space, vector_dimension, attribution FROM memory_embedding_models")
            await cursor.fetchall()
            await cursor.execute(
                "SELECT COUNT(*) AS n FROM information_schema.TRIGGERS "
                "WHERE TRIGGER_SCHEMA = DATABASE() AND TRIGGER_NAME LIKE 'embedding_model_forget%%'"
            )
            row = await cursor.fetchone()
        assert int(next(iter(row.values())) if isinstance(row, dict) else row[0]) == (2 if engine == "mariadb" else 1)
    finally:
        await first.close()
