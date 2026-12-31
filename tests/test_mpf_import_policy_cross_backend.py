"""MPF import: deletion handling, access mode and dependent-row policy.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set. Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import asyncio
import uuid

import pytest
from fastapi import HTTPException

from mnemos.core.auth_context import UserContext
from mnemos.domain.portability.import_ import import_memories
from mnemos.domain.portability.schemas import MPFEnvelope
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
BOB = UserContext(user_id="bob", group_ids=[], role="user", namespace="work", authenticated=True)
ROOT_USER = UserContext(user_id="root", group_ids=[], role="root", namespace="work", authenticated=True)


def _record(record_id: str, content: str = "plain text", **payload) -> dict:
    return {
        "id": record_id,
        "kind": "memory",
        "payload_version": "mnemos-3.1",
        "payload": {"content": content, "category": "facts", **payload},
    }


def _triple(memory_id: str | None, subject: str = "thing") -> dict:
    return {
        "id": str(uuid.uuid4()),
        "subject_literal": subject,
        "predicate": "relates_to",
        "object_literal": "other",
        "memory_id": memory_id,
    }


def _envelope(records: list[dict], **sidecars) -> MPFEnvelope:
    return MPFEnvelope(
        mpf_version="0.1.1",
        source_system="test",
        records=records,
        **sidecars,
    )


async def _import(store, envelope: MPFEnvelope, *, user=BOB, preserve_owner: bool = False):
    async with store.transactional() as tx:
        return await import_memories(store, tx, envelope=envelope, preserve_owner=preserve_owner, user=user)


async def _all(store, sql: str, *params) -> list[dict]:
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return [dict(row) for row in await ops.fetchall(sql, *params)]


async def _live_ids(store) -> list[str]:
    return [row["id"] for row in await _all(store, "SELECT id FROM memories WHERE deleted_at IS NULL")]


@pytest.mark.asyncio
async def test_reimport_after_deletion_stays_deleted(backend):  # noqa: F811
    _arm, store = backend
    source_id = f"src_{uuid.uuid4().hex[:10]}"
    triple = _triple(source_id)

    first = await _import(store, _envelope([_record(source_id)], kg_triples=[dict(triple)]))
    assert first.imported == 1
    (stored_id,) = await _live_ids(store)
    assert stored_id != source_id

    async with store.transactional() as tx:
        assert await store.memories.delete_memory(tx, stored_id, visibility=ROOT, requested_by="bob") is not None

    again = await _import(store, _envelope([_record(source_id)], kg_triples=[dict(triple)]))
    assert again.imported == 0
    assert again.deleted_skipped == 1
    assert again.failed == 0
    # The dependent row is reported as a deletion skip, not a failed attachment.
    assert again.sidecars_deleted_skipped == {"kg_triples": 1}
    assert again.sidecars_failed == {}
    assert again.sidecars_imported == {}
    assert await _live_ids(store) == []


@pytest.mark.asyncio
async def test_ordinary_import_uses_default_access_mode(backend):  # noqa: F811
    _arm, store = backend
    source_id = f"src_{uuid.uuid4().hex[:10]}"
    stats = await _import(store, _envelope([_record(source_id, permission_mode=644)]))
    assert stats.imported == 1
    rows = await _all(store, "SELECT permission_mode FROM memories")
    assert [int(row["permission_mode"]) for row in rows] == [600]

    # A repeat of the same envelope is still an exact match.
    repeat = await _import(store, _envelope([_record(source_id, permission_mode=644)]))
    assert (repeat.imported, repeat.skipped, repeat.failed) == (0, 1, 0)


@pytest.mark.asyncio
async def test_trusted_restore_keeps_access_mode(backend):  # noqa: F811
    _arm, store = backend
    source_id = f"mem_{uuid.uuid4().hex[:10]}"
    record = _record(source_id, permission_mode=644, owner_id="alice", namespace="work")
    stats = await _import(store, _envelope([record]), user=ROOT_USER, preserve_owner=True)
    assert stats.imported == 1
    rows = await _all(store, "SELECT id, owner_id, permission_mode FROM memories")
    assert [(row["id"], row["owner_id"], int(row["permission_mode"])) for row in rows] == [(source_id, "alice", 644)]


@pytest.mark.asyncio
async def test_ordinary_import_does_not_attach_new_rows_to_existing_memory(backend):  # noqa: F811
    _arm, store = backend
    source_id = f"src_{uuid.uuid4().hex[:10]}"
    kept = _triple(source_id, "kept")
    first = await _import(store, _envelope([_record(source_id)], kg_triples=[dict(kept)]))
    assert first.sidecars_imported == {"kg_triples": 1}
    (stored_id,) = await _live_ids(store)

    # Dependent rows alone, addressed at the stored id of an existing memory.
    only_sidecar = await _import(store, _envelope([], kg_triples=[_triple(stored_id, "extra")]))
    assert only_sidecar.sidecars_imported == {}
    assert only_sidecar.sidecars_failed == {"kg_triples": 1}

    # The record again plus one known and one new dependent row: the known row
    # is an idempotent repeat, the new one is refused.
    mixed = await _import(store, _envelope([_record(source_id)], kg_triples=[dict(kept), _triple(source_id, "extra")]))
    assert (mixed.imported, mixed.skipped) == (0, 1)
    assert mixed.sidecars_imported == {}
    assert mixed.sidecars_skipped == {"kg_triples": 1}
    assert mixed.sidecars_failed == {"kg_triples": 1}

    subjects = sorted(row["subject"] for row in await _all(store, "SELECT subject FROM kg_triples"))
    assert subjects == ["kept"]


@pytest.mark.asyncio
async def test_trusted_restore_may_attach_rows_to_existing_memory(backend):  # noqa: F811
    _arm, store = backend
    source_id = f"mem_{uuid.uuid4().hex[:10]}"
    record = _record(source_id, owner_id="alice", namespace="work")
    await _import(store, _envelope([record]), user=ROOT_USER, preserve_owner=True)

    triple = {**_triple(source_id, "restored"), "owner_id": "alice", "namespace": "work"}
    stats = await _import(store, _envelope([], kg_triples=[triple]), user=ROOT_USER, preserve_owner=True)
    assert stats.sidecars_imported == {"kg_triples": 1}


@pytest.mark.asyncio
async def test_import_rolls_back_when_a_deletion_lands_during_it(backend, monkeypatch):  # noqa: F811
    """A deletion recorded after the first check and before commit wins."""
    _arm, store = backend
    from mnemos.domain.portability import import_ as import_module

    source_id = f"src_{uuid.uuid4().hex[:10]}"
    real = import_module.deleted_memory_ids
    calls: list[bool] = []

    async def scripted(backend_, memory_ids, *, tx=None, current=False):
        calls.append(current)
        if current:
            # Stand in for a deletion committed by another session. It names
            # one identity only, so the final check has to ask about it.
            return {reported} & set(memory_ids)
        return await real(backend_, memory_ids, tx=tx)

    monkeypatch.setattr(import_module, "deleted_memory_ids", scripted)
    reported = source_id
    with pytest.raises(HTTPException) as refused:
        await _import(store, _envelope([_record(source_id)], kg_triples=[_triple(source_id)]))
    assert refused.value.status_code == 409
    assert calls == [False, True]
    assert await _live_ids(store) == []
    assert await _all(store, "SELECT id FROM kg_triples") == []


@pytest.mark.asyncio
async def test_competing_deletion_on_a_second_connection_is_honored(backend, monkeypatch):  # noqa: F811
    """Two real transactions: the deletion commits while the import is open."""
    arm, store = backend
    if arm == "sqlite":
        pytest.skip("SQLite admits one writer at a time, so the two transactions cannot interleave")
    from mnemos.domain.portability import import_ as import_module

    source_id = f"src_{uuid.uuid4().hex[:10]}"
    assert (await _import(store, _envelope([_record(source_id)]))).imported == 1
    (stored_id,) = await _live_ids(store)

    real = import_module.deleted_memory_ids
    fired: list[asyncio.Task] = []

    async def _delete():
        async with store.transactional() as other:
            return await store.memories.delete_memory(other, stored_id, visibility=ROOT, requested_by="bob")

    async def racing(backend_, memory_ids, *, tx=None, current=False):
        found = await real(backend_, memory_ids, tx=tx, current=current)
        if not current and not fired:
            # The import's first check has passed; now the other session
            # starts deleting the memory. Give it time to run if it can.
            fired.append(asyncio.create_task(_delete()))
            await asyncio.sleep(0.5)
        return found

    monkeypatch.setattr(import_module, "deleted_memory_ids", racing)
    try:
        stats = await _import(store, _envelope([_record(source_id)]))
    except HTTPException as refused:
        assert refused.status_code == 409
    else:
        assert stats.imported == 0
    assert len(fired) == 1
    assert await asyncio.wait_for(fired[0], timeout=60)
    assert await _live_ids(store) == []
    logged = await _all(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", stored_id)
    assert len(logged) == 1
