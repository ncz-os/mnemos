"""Live MySQL / MariaDB checks for version history writes and identifier matching."""

from __future__ import annotations

import asyncio
import os
import uuid
from types import SimpleNamespace

import pytest
import pytest_asyncio

pytestmark = pytest.mark.asyncio

_DSNS = {
    "mysql": os.environ.get("MNEMOS_TEST_MYSQL_DSN"),
    "mariadb": os.environ.get("MNEMOS_TEST_MARIADB_DSN"),
}


@pytest_asyncio.fixture(params=sorted(_DSNS))
async def backend(request):
    engine = request.param
    dsn = _DSNS[engine]
    if not dsn:
        pytest.skip(f"MNEMOS_TEST_{engine.upper()}_DSN not set")
    pytest.importorskip("aiomysql")
    if engine == "mysql":
        from mnemos.persistence.mysql import MysqlBackend as Backend
        from mnemos.persistence.mysql import create_mysql_pool as create_pool
    else:
        from mnemos.persistence.mariadb import MariadbBackend as Backend
        from mnemos.persistence.mariadb import create_mariadb_pool as create_pool
    built = Backend(await create_pool(dsn), SimpleNamespace())
    await built.open()
    try:
        yield built
    finally:
        await built.close()


def _visibility():
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    return VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)


async def _insert(backend, memory_id: str, content: str, namespace: str, *, history: bool = True) -> str:
    """Create a memory; ``history=False`` leaves it as a store written before version history has it."""
    async with backend.transactional() as tx:
        if not history:
            await backend.memories.set_suppress_version_snapshot(tx)
        return await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="test",
            subcategory=None,
            metadata_json="{}",
            quality_rating=50,
            owner_id=namespace,
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            created=None,
            updated=None,
        )


async def _edit(backend, memory_id: str, content: str) -> None:
    async with backend.transactional() as tx:
        row = await backend.memories.update_memory(tx, memory_id, visibility=_visibility(), fields={"content": content})
        assert row is not None


async def _sql(backend, statement: str, *params):
    async with backend.transactional() as tx:
        async with tx.conn.cursor() as cursor:
            await cursor.execute(statement, params)
            return list(await cursor.fetchall())


async def _history(backend, memory_id: str):
    return await _sql(
        backend,
        "SELECT version_num, content, change_type, id, parent_version_id FROM memory_versions "
        "WHERE memory_id = %s AND branch = 'main' ORDER BY version_num",
        memory_id,
    )


async def test_concurrent_creates_of_different_memories_all_succeed(backend):
    run = uuid.uuid4().hex[:10]
    for round_number in range(3):
        ids = [f"mem_{run}_{round_number}_{i}" for i in range(8)]
        results = await asyncio.gather(*(_insert(backend, i, "text " + i, run) for i in ids), return_exceptions=True)
        assert results == ["INSERT 0 1"] * len(ids)
        for memory_id in ids:
            assert len(await _history(backend, memory_id)) == 1


async def test_concurrent_first_edits_of_different_memories_all_succeed(backend):
    run = uuid.uuid4().hex[:10]
    for round_number in range(3):
        ids = [f"mem_{run}_{round_number}_{i}" for i in range(8)]
        for memory_id in ids:
            await _insert(backend, memory_id, "before " + memory_id, run, history=False)
        results = await asyncio.gather(*(_edit(backend, i, "after " + i) for i in ids), return_exceptions=True)
        assert results == [None] * len(ids)
        for memory_id in ids:
            assert [row[1] for row in await _history(backend, memory_id)] == [
                "before " + memory_id,
                "after " + memory_id,
            ]


async def test_first_edit_of_a_memory_without_history_keeps_the_earlier_text(backend):
    run = uuid.uuid4().hex[:10]
    memory_id = f"mem_{run}"
    await _insert(backend, memory_id, "earlier text", run, history=False)
    await _edit(backend, memory_id, "later text")
    first, second = await _history(backend, memory_id)
    assert (first[0], first[1], first[2]) == (1, "earlier text", "create")
    assert (second[0], second[1], second[2]) == (2, "later text", "update")
    assert second[4] == first[3]
    head = await _sql(backend, "SELECT head_version_id FROM memory_branches WHERE memory_id = %s", memory_id)
    assert [row[0] for row in head] == [second[3]]


async def test_a_write_that_changes_nothing_adds_no_history(backend):
    run = uuid.uuid4().hex[:10]
    memory_id = f"mem_{run}"
    await _insert(backend, memory_id, "same text", run, history=False)
    await _edit(backend, memory_id, "same text")
    assert await _history(backend, memory_id) == []


async def test_memory_ids_and_branch_names_compare_exactly(backend):
    run = uuid.uuid4().hex[:10]
    lower, upper = f"mem_{run}_a", f"mem_{run}_A"
    assert await _insert(backend, lower, "lower", run) == "INSERT 0 1"
    assert await _insert(backend, upper, "upper", run) == "INSERT 0 1"
    assert [row[1] for row in await _history(backend, lower)] == ["lower"]
    assert [row[1] for row in await _history(backend, upper)] == ["upper"]
    head = (await _history(backend, lower))[0][3]
    for name in ("topic", "Topic"):
        await _sql(
            backend,
            "INSERT INTO memory_branches (memory_id, name, head_version_id) VALUES (%s, %s, %s)",
            lower,
            name,
            head,
        )
    exact = await _sql(backend, "SELECT name FROM memory_branches WHERE memory_id = %s AND name = 'Topic'", lower)
    assert [row[0] for row in exact] == ["Topic"]
    for column in ("memories.id", "memory_versions.memory_id", "memory_versions.branch", "memory_branches.name"):
        table, name = column.split(".")
        rows = await _sql(
            backend,
            "SELECT COLLATION_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s AND COLUMN_NAME = %s",
            table,
            name,
        )
        assert rows[0][0].endswith("_bin"), column
