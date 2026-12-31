"""Concurrent vector writes, and restores, on a live MySQL or MariaDB.

Needs ``MNEMOS_TEST_MYSQL_DSN`` or ``MNEMOS_TEST_MARIADB_DSN`` and
``MNEMOS_TEST_ALLOW_RESET=1`` on a disposable database: the store is emptied.

The tests that write vectors concurrently leave MariaDB out: its vector index
refuses some concurrent writes with error 1213 whatever else the transaction
does. Its record table is covered on its own.
"""

from __future__ import annotations

import asyncio

import pytest

from mnemos.core.embedding_identity import identity_record
from mnemos.persistence.stored_width import recorded_spaces
from tests.test_conditional_embedding_mutations_live import _ROOT, backend_case  # noqa: F401
from tests.test_embedding_store_admission import NEW, OLD, _vector, store  # noqa: F401

writers = pytest.mark.parametrize("backend_case", ["sqlite", "postgres", "mysql"], indirect=True)
engines = pytest.mark.parametrize("backend_case", ["sqlite", "postgres", "mysql", "mariadb"], indirect=True)
WRITERS = 8


async def _fill(store, memory_id):  # noqa: F811
    async with store.backend.transactional() as tx:
        revision = await store.memories.fetch_memory_content_revision(tx, memory_id)
        return await store.memories.fill_pending_embedding(
            tx, memory_id, _vector(store.dim, OLD), revision=revision, identity=OLD
        )


async def _records(store, ids):  # noqa: F811
    async with store.backend.transactional() as tx:
        return await store.memories.fetch_embedding_models(tx, ids)


@writers
@pytest.mark.asyncio
@pytest.mark.parametrize("claimed", [False, True], ids=["empty-store", "claimed-store"])
async def test_first_vectors_of_different_memories_are_written_together(store, claimed):  # noqa: F811
    if claimed:
        await store.add("seed", OLD)
    for attempt in range(5):
        ids = [await store.row(f"w{attempt}_{n}") for n in range(WRITERS)]
        assert (
            await asyncio.gather(*(store.write(i, _vector(store.dim, OLD), hold=0.05) for i in ids)) == [True] * WRITERS
        )
        assert set(await _records(store, ids)) == set(ids)


@writers
@pytest.mark.asyncio
async def test_backfill_and_replacement_run_together(store):  # noqa: F811
    await store.add("seed", OLD)
    for attempt in range(5):
        ids = [await store.row(f"b{attempt}_{n}") for n in range(WRITERS)]
        assert await asyncio.gather(*(_fill(store, i) for i in ids)) == [True] * WRITERS
        assert all(await asyncio.gather(*(store.write(i, _vector(store.dim, OLD, 2.0), hold=0.05) for i in ids)))
        assert set(await _records(store, ids)) == set(ids)


@writers
@pytest.mark.asyncio
async def test_declarations_run_beside_writers(store):  # noqa: F811
    await store.add("seed", OLD)
    for attempt in range(3):
        legacy = [await store.row(f"l{attempt}_{n}") for n in range(4)]
        async with store.backend.transactional() as tx:
            for memory_id in legacy:  # vectors of an earlier version, without a record
                await store.memories.upsert_memory_embedding(tx, memory_id, _vector(store.dim))
        ids = [await store.row(f"d{attempt}_{n}") for n in range(WRITERS)]

        async def declare(part):
            async with store.backend.transactional() as tx:
                await store.memories.declare_embedding_models(tx, part, OLD.model)
                await asyncio.sleep(0.05)

        await asyncio.gather(
            declare(legacy[:2]),
            declare(legacy[2:]),
            *(store.write(i, _vector(store.dim, OLD), hold=0.05) for i in ids),
        )
        assert set(await _records(store, legacy + ids)) == set(legacy + ids)


@engines
@pytest.mark.asyncio
@pytest.mark.parametrize("returning_from", ["archived_at", "deleted_at"])
async def test_a_returning_memory_of_another_space_loses_its_vector(store, returning_from):  # noqa: F811
    old = await store.add("old", OLD)
    other = await store.add("same", OLD)
    await store.execute(f"UPDATE memories SET {returning_from} = CURRENT_TIMESTAMP WHERE id = ?", old)
    await store.execute(
        "UPDATE memory_embedding_models SET model = ?, vector_space = ? WHERE memory_id = ?",
        NEW.model,
        NEW.model,
        other,
    )
    async with store.backend.transactional() as tx:  # the store was moved to the new model
        assert await store.memories.claim_embedding_space(tx, NEW.model) == OLD.model
    async with store.backend.transactional() as tx:
        assert await store.memories.forget_foreign_vectors(tx, [old, other]) == [old]
    assert old not in await store.vectors()
    assert await _records(store, [old]) == {}
    assert await recorded_spaces(store.backend) == (NEW.model,)


@engines
@pytest.mark.asyncio
async def test_unarchiving_goes_through_the_check(store, monkeypatch):  # noqa: F811
    seen: list[list[str]] = []
    lifecycle = store.backend.admin_lifecycle

    async def forget(tx, ids, *, restored):
        assert restored[memory_id]["content"] == "text of kept"
        seen.append(list(ids))
        return []

    monkeypatch.setattr(store.memories, "forget_foreign_vectors", forget)
    memory_id = await store.add("kept", OLD)
    async with store.backend.transactional() as tx:
        await lifecycle.archive_memory(tx, memory_id, "test")
    async with store.backend.transactional() as tx:
        await lifecycle.restore_memory(tx, memory_id, "test")
    assert seen == [[memory_id]]
    async with store.backend.transactional() as tx:
        await store.memories.delete_memory(tx, memory_id, visibility=_ROOT, request_kind="admin_purge")


@engines
@pytest.mark.asyncio
async def test_first_records_of_different_memories_are_written_together(store):  # noqa: F811
    for attempt in range(5):
        ids = [await store.row(f"r{attempt}_{n}") for n in range(WRITERS)]
        record = identity_record(list(_vector(store.dim)), OLD)

        async def write(memory_id):
            async with store.backend.transactional() as tx:
                assert await store.memories.record_embedding_model(tx, memory_id, record)
                await asyncio.sleep(0.05)

        await asyncio.gather(*(write(i) for i in ids))
        assert set(await _records(store, ids)) == set(ids)


@engines
@pytest.mark.asyncio
async def test_restoring_a_deleted_scope_checks_every_returning_memory(store, monkeypatch):  # noqa: F811
    from datetime import datetime, timezone

    seen: list[list[str]] = []

    async def forget(tx, ids, *, restored=None):
        assert restored is None
        seen.append(sorted(ids))
        return []

    monkeypatch.setattr(store.memories, "forget_foreign_vectors", forget)
    ids = sorted([await store.add("a", OLD), await store.add("b", OLD)])
    stamp = datetime.now(timezone.utc).replace(microsecond=0)
    for memory_id in ids:
        await store.execute(
            "UPDATE memories SET owner_id = ?, deleted_at = ? WHERE id = ?", store.tag, stamp, memory_id
        )
    request = {"target_user_id": store.tag, "target_namespace": None, "soft_deleted_at": stamp}

    from mnemos.persistence.worker_lifecycle import _Ops

    real = _Ops.execute

    async def execute(ops, sql, *params):
        return 1 if sql.startswith("UPDATE deletion_requests") else await real(ops, sql, *params)

    monkeypatch.setattr(_Ops, "execute", execute)
    async with store.backend.transactional() as tx:
        await store.backend.admin_lifecycle.restore_soft_deleted_request(
            tx, request_id="00000000-0000-0000-0000-000000000000", existing=request
        )
    assert seen == [ids]
