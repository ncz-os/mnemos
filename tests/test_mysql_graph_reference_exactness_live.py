"""Graph rows and consolidation pointers name a memory by its exact id (MySQL, MariaDB)."""

from __future__ import annotations

import os
import uuid

import pytest

from tests.persistence._embedding_dim import live_settings

DSNS = {name: os.environ.get(name) for name in ("MYSQL_DSN", "MARIADB_DSN")}

pytestmark = [pytest.mark.asyncio]


async def _open(name: str):
    pytest.importorskip("aiomysql", reason="aiomysql driver not installed")
    if name == "MYSQL_DSN":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        pool = await create_mysql_pool(DSNS[name])
        backend = MysqlBackend(pool, await live_settings("mysql", pool))
    else:
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

        pool = await create_mariadb_pool(DSNS[name])
        backend = MariadbBackend(pool, await live_settings("mariadb", pool))
    await backend.open()
    return backend


async def _rows(tx, sql: str, *params):
    async with tx.conn.cursor() as cursor:
        await cursor.execute(sql, params)
        return await cursor.fetchall()


async def _collation(tx, table: str, column: str) -> str:
    rows = await _rows(
        tx,
        "SELECT COLLATION_NAME FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = %s",
        table,
        column,
    )
    value = rows[0][0]
    return value.decode() if isinstance(value, bytes) else value


@pytest.mark.parametrize("name", sorted(DSNS))
async def test_graph_rows_follow_the_exact_memory_id(name: str) -> None:
    if not DSNS[name]:
        pytest.skip(f"{name} not set; live probe skipped")
    from mnemos.persistence.memory_references import release_attached_graph_rows
    from mnemos.persistence.mysql import _ensure_mysql_key_collation

    backend = await _open(name)
    run = uuid.uuid4().hex[:10]
    upper, lower = f"mem_{run}_A", f"mem_{run}_a"
    try:
        async with backend.transactional() as tx:
            assert (await _collation(tx, "kg_triples", "memory_id")).endswith("_bin")
            assert (await _collation(tx, "memories", "consolidated_into")).endswith("_bin")
            for memory_id in (upper, lower):
                triple = f"kg_{run}_{'upper' if memory_id == upper else 'lower'}"
                await _rows(
                    tx,
                    "INSERT INTO kg_triples (id, subject, predicate, object, memory_id, owner_id) "
                    "VALUES (%s, 's', 'p', 'o', %s, %s)",
                    triple,
                    memory_id,
                    f"owner_{run}",
                )
            await release_attached_graph_rows(tx, upper)
            kept = await _rows(
                tx, "SELECT id FROM kg_triples WHERE owner_id = %s AND deleted_at IS NULL", f"owner_{run}"
            )
            assert [row[0] for row in kept] == [f"kg_{run}_lower"]

        # A schema from before the conversion: the rule holds, and a start converts it.
        async with backend.transactional() as tx:
            charset = (await _collation(tx, "kg_triples", "memory_id")).split("_")[0]
            await _rows(
                tx,
                f"ALTER TABLE kg_triples MODIFY COLUMN memory_id VARCHAR(64) "
                f"CHARACTER SET {charset} COLLATE {charset}_general_ci",
            )
        async with backend.transactional() as tx:
            await _rows(tx, "UPDATE kg_triples SET deleted_at = NULL WHERE owner_id = %s", f"owner_{run}")
            await release_attached_graph_rows(tx, upper)
            kept = await _rows(
                tx, "SELECT id FROM kg_triples WHERE owner_id = %s AND deleted_at IS NULL", f"owner_{run}"
            )
            assert [row[0] for row in kept] == [f"kg_{run}_lower"]
            await _ensure_mysql_key_collation(tx.conn)
            assert (await _collation(tx, "kg_triples", "memory_id")).endswith("_bin")
    finally:
        async with backend.transactional() as tx:
            await _rows(tx, "DELETE FROM kg_triples WHERE owner_id = %s", f"owner_{run}")
        await backend.close()
