"""Search parity under filters, index failures, and restrictive audiences."""

import sqlite3
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence import SqliteBackend
from mnemos.persistence import sqlite as storage
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.test_sqlite_vec_candidate_path import _insert_memory, _persist_embedding


@pytest_asyncio.fixture(params=["async", "sync"])
async def backend(request, tmp_path, monkeypatch):
    pytest.importorskip("sqlite_vec")
    if request.param == "sync":
        monkeypatch.setattr(storage, "aiosqlite", None)
    db = SqliteBackend(tmp_path / "search.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await db.open()
    try:
        assert db._vec_loaded
        assert db.memories._vec_index_complete
        yield db
    finally:
        await db.close()


def _visible(owner="alice"):
    return VisibilityFilter(scope=VisibilityScope.OWN_ONLY, user_id=owner, namespace=owner, group_ids=())


async def _add(db, tx, mid, vector, owner="alice"):
    await _insert_memory(db, tx, memory_id=mid, content=mid, owner_id=owner, namespace=owner)
    await _persist_embedding(db, tx, mid, vector)


@pytest.mark.asyncio
async def test_replica_and_scope_deletions_update_the_native_index(backend):
    from mnemos.persistence.worker_lifecycle import _Ops, _hard_delete_scope

    async with backend.transactional() as tx:
        ops = _Ops(tx, "sqlite")
        for mid in ("fed:peer:one", "expired", "kept"):
            await _add(backend, tx, mid, [1, 0, 0])
        await ops.execute("UPDATE memories SET federation_source='peer' WHERE id='fed:peer:one'")
        await ops.execute("UPDATE memories SET deleted_at=CURRENT_TIMESTAMP WHERE id='expired'")
        assert await ops.scalar("SELECT COUNT(*) FROM memory_embedding_vec") == 3
        assert await backend.federation.delete_federated_memory(tx, "peer", "one") == 1
        assert await ops.scalar("SELECT COUNT(*) FROM memory_embedding_vec") == 2
        await _hard_delete_scope(ops, {"id": "req", "target_user_id": "alice", "target_namespace": "alice"})
        assert await ops.fetchall("SELECT memory_id FROM memory_embedding_vec") == [{"memory_id": "kept"}]
        assert await storage._native_index_complete(tx.conn)


@pytest.mark.asyncio
async def test_rollback_removes_native_entries_for_run_created_memories(backend):
    from mnemos.persistence.worker_lifecycle import _Ops

    async with backend.transactional() as tx:
        ops = _Ops(tx, "sqlite")
        await ops.execute(
            "INSERT INTO morpheus_runs (id, triggered_by, started_at, window_started_at, window_ended_at, "
            "window_hours, cluster_min_size, config, namespace, status) VALUES "
            "('run1', 'test', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 168, 2, '{}', 'alice', 'running')"
        )
        await _add(backend, tx, "summary", [1, 0, 0])
        await ops.execute("UPDATE memories SET morpheus_run_id='run1', provenance='morpheus_local' WHERE id='summary'")
        assert await ops.scalar("SELECT memory_id FROM memory_embedding_vec") == "summary"
        assert await backend.morpheus.rollback_run(tx, "run1", requested_by="alice") == (1, 1)
        assert await ops.scalar("SELECT COUNT(*) FROM memory_embedding_vec") == 0
        assert await storage._native_index_complete(tx.conn)


@pytest.mark.asyncio
async def test_native_deletion_reports_an_incomplete_index(backend, monkeypatch, caplog):
    async with backend.transactional() as tx:
        await _add(backend, tx, "fed:peer:one", [1, 0, 0])
        await storage._execute(tx.conn, "UPDATE memories SET federation_source='peer'")
        execute = storage._execute

        async def fail_native_delete(conn, sql, params=()):
            if sql.startswith("DELETE FROM memory_embedding_vec "):
                raise sqlite3.OperationalError("index unavailable")
            return await execute(conn, sql, params)

        monkeypatch.setattr(storage, "_execute", fail_native_delete)
        assert await backend.federation.delete_federated_memory(tx, "peer", "one") == 1
        assert not await storage._native_index_complete(tx.conn)
        assert "Index repair required" in caplog.text


@pytest.mark.asyncio
async def test_filters_bind_consistently_on_native_and_fallback_paths(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "match", [1, 0, 0])
        await storage._execute(
            tx.conn,
            "UPDATE memories SET subcategory='sub', source_provider='provider', "
            "source_model='model', source_agent='agent' WHERE id='match'",
        )
        await storage._execute(tx.conn, "INSERT INTO memory_tags(memory_id,tag) VALUES ('match','needle')")
        await _add(backend, tx, "other", [1, 0, 0])
        filters = dict(
            category="solutions",
            subcategory="sub",
            source_provider="provider",
            source_model="model",
            source_agent="agent",
            tags=["needle"],
        )
        for native in (True, False):
            backend.memories._vec_index_complete = native
            rows = await backend.memories.semantic_search(
                tx, embedding=[1, 0, 0], limit=1, visibility=_visible(), **filters
            )
            assert [r["id"] for r in rows] == ["match"]


@pytest.mark.asyncio
async def test_zero_survivors_and_candidate_cap_do_not_hide_authorized_rows(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "wanted", [0.5, 0.866, 0])
        for i in range(120):
            await _add(backend, tx, f"foreign-{i}", [1, 0, 0], "bob")
        # Even when growth is exhausted, the authoritative scan must find it.
        backend.memories._vec_candidate_cap = 100
        rows = await backend.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
        assert [r["id"] for r in rows] == ["wanted"]


@pytest.mark.asyncio
async def test_failed_index_write_cannot_hide_canonical_update(backend, monkeypatch):
    async with backend.transactional() as tx:
        await _add(backend, tx, "winner", [0, 1, 0])
        await _add(backend, tx, "runner-up", [0.5, 0.866, 0])
        execute = storage._execute

        async def fail_vec_insert(conn, sql, params=()):
            if sql.startswith("INSERT INTO memory_embedding_vec"):
                raise sqlite3.OperationalError("simulated vector index write failure")
            return await execute(conn, sql, params)

        monkeypatch.setattr(storage, "_execute", fail_vec_insert)
        await backend.memories.upsert_memory_embedding(tx, "winner", [1, 0, 0])
        assert not backend.memories._vec_index_complete
        rows = await backend.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
        assert [r["id"] for r in rows] == ["winner"]


@pytest.mark.asyncio
async def test_native_candidates_use_cosine_for_non_unit_vectors(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "same-direction", [100, 0, 0])
        for i in range(120):
            await _add(backend, tx, f"nearby-{i}", [1, 1, 0])
        rows = await backend.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
        assert [r["id"] for r in rows] == ["same-direction"]


@pytest.mark.asyncio
async def test_backfill_repairs_stale_vector_with_same_row_count(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "winner", [1, 0, 0])
        await storage._execute(tx.conn, "UPDATE memory_embedding_vec SET embedding='[0,1,0]' WHERE memory_id='winner'")
        assert await backend._backfill_vec_table(tx.conn)
        packed = await storage._fetch_val(
            tx.conn, "SELECT embedding=vec_f32('[1,0,0]') FROM memory_embedding_vec WHERE memory_id='winner'"
        )
        assert packed == 1


@pytest.mark.asyncio
async def test_native_repair_commits_pages_and_resumes_after_interruption(backend, monkeypatch):
    async with backend.transactional() as tx:
        for n in range(5):
            await _add(backend, tx, f"row-{n}", [1, 0, 0])
        await storage._execute(tx.conn, "UPDATE memory_embeddings SET embedding='[0,1,0]'")
        for n in range(3):
            await storage._execute(
                tx.conn, "INSERT INTO memory_embedding_vec(memory_id,embedding) VALUES (?, '[0,0,1]')", (f"old-{n}",)
            )
    conn = backend._conn
    monkeypatch.setattr(backend, "_VEC_REPAIR_BATCH", 2)
    commit = storage._commit
    pages = []

    async def interrupt(connection):
        await commit(connection)
        assert await storage._fetch_val(connection, "SELECT complete FROM memory_embedding_index_state") == 0
        pages.append(await storage._fetch_val(connection, "SELECT COUNT(*) FROM memory_embedding_vec"))
        if len(pages) == 3:
            raise RuntimeError("stop after first replacement page")

    with monkeypatch.context() as patch:
        patch.setattr(storage, "_commit", interrupt)
        with pytest.raises(RuntimeError, match="first replacement page"):
            await backend._repair_vec_index(conn)
    assert pages == [6, 5, 5]
    assert await storage._fetch_val(
        conn, "SELECT COUNT(*) FROM memory_embedding_vec WHERE embedding=vec_f32('[0,1,0]')"
    ) == 2
    assert await backend._repair_vec_index(conn)
    assert await storage._fetch_val(conn, "SELECT complete FROM memory_embedding_index_state") == 1


@pytest.mark.asyncio
async def test_an_intervening_commit_keeps_native_search_pending(backend, monkeypatch):
    async with backend.transactional() as tx:
        await _add(backend, tx, "row", [1, 0, 0])
        await storage._execute(tx.conn, "UPDATE memory_embedding_index_state SET complete=0")
    begin = backend._begin_vec_batch

    async def change_before_publication(connection, version):
        with sqlite3.connect(backend._db_path) as other:
            other.execute("UPDATE memory_embeddings SET embedding='[0,1,0]'")
        return await begin(connection, version)

    monkeypatch.setattr(backend, "_begin_vec_batch", change_before_publication)
    assert not await backend._repair_vec_index(backend._conn)
    assert await storage._fetch_val(backend._conn, "SELECT complete FROM memory_embedding_index_state") == 0


@pytest.mark.asyncio
async def test_failed_index_write_invalidates_other_backend_reader(backend, monkeypatch):
    async with backend.transactional() as tx:
        await _add(backend, tx, "winner", [0, 1, 0])
        await _add(backend, tx, "runner-up", [0.5, 0.866, 0])
    other = SqliteBackend(backend._db_path, backend._settings)
    await other.open()
    execute = storage._execute

    async def fail_vec_insert(conn, sql, params=()):
        if sql.startswith("INSERT INTO memory_embedding_vec"):
            raise sqlite3.OperationalError("simulated index failure in other process")
        return await execute(conn, sql, params)

    try:
        monkeypatch.setattr(storage, "_execute", fail_vec_insert)
        async with backend.transactional() as tx:
            await backend.memories.upsert_memory_embedding(tx, "winner", [1, 0, 0])
        async with other.transactional() as tx:
            result = await other.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
            assert [row["id"] for row in result] == ["winner"]
    finally:
        await other.close()


@pytest.mark.asyncio
async def test_direct_canonical_embedding_update_invalidates_native_index(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "winner", [0, 1, 0])
        await _add(backend, tx, "runner-up", [0.5, 0.866, 0])
        await storage._execute(tx.conn, "UPDATE memory_embeddings SET embedding='[1,0,0]' WHERE memory_id='winner'")
        result = await backend.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
        assert [row["id"] for row in result] == ["winner"]


@pytest.mark.asyncio
async def test_stored_zero_vectors_cannot_displace_real_cosine_match(backend):
    async with backend.transactional() as tx:
        for i in range(120):
            await _add(backend, tx, f"zero-{i}", [0, 0, 0])
        await _add(backend, tx, "winner", [1, 0, 0])
        result = await backend.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
        assert [row["id"] for row in result] == ["winner"]


@pytest.mark.asyncio
async def test_restart_rejects_unchanged_zero_vector_index(backend):
    async with backend.transactional() as tx:
        await _add(backend, tx, "zero", [0, 0, 0])
        await _add(backend, tx, "winner", [1, 0, 0])
    other = SqliteBackend(backend._db_path, backend._settings)
    await other.open()
    try:
        assert not other.memories._vec_index_complete
        async with other.transactional() as tx:
            result = await other.memories.semantic_search(tx, embedding=[1, 0, 0], limit=1, visibility=_visible())
            assert [row["id"] for row in result] == ["winner"]
    finally:
        await other.close()


@pytest.mark.parametrize(
    "vector", [[0, 0, 0], [float("nan"), 0, 0], [float("inf"), 0, 0], [1e-100, 0, 0], [1e30, 0, 0]]
)
def test_float32_unsafe_cosine_vectors_abstain(vector):
    assert not storage._vec_cosine_safe(vector)
    assert storage._vec_cosine_safe([100, 0, 0])
