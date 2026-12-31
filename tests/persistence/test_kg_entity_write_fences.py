"""Exercise fenced and unrelated writes through the normal entry points."""

import os
from datetime import datetime, timezone
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException

from mnemos.api.routes import entities, kg
from mnemos.core import lifecycle
from mnemos.core.auth_context import UserContext
from mnemos.domain.deletion_fence import assert_no_active_deletion
from mnemos.domain.memory_categorization.entities import EntityManager
from mnemos.persistence.pool import PoolManager
from mnemos.persistence.postgres import PostgresBackend
from tests.persistence.test_deletion_fence_contract import DSN_ENVS, _open_backend, _seed_active_request, _sql

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def pg_scope(monkeypatch):
    dsn = os.environ.get("MNEMOS_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("MNEMOS_TEST_POSTGRES_DSN is not configured")
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=3)
    backend = PostgresBackend(pool, None)
    monkeypatch.setattr(lifecycle, "_pool", pool)
    monkeypatch.setattr(lifecycle, "_pool_manager", PoolManager(pool))
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend)
    owner = f"e14-{uuid4().hex}"
    try:
        yield backend, owner, pool
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM kg_triples WHERE owner_id=$1", owner)
            await conn.execute("DELETE FROM entities WHERE owner_id=$1", owner)
            await conn.execute("DELETE FROM deletion_requests WHERE target_user_id=$1", owner)
        await pool.close()


def _user(owner, namespace):
    return UserContext(user_id=owner, namespace=namespace, role="user", group_ids=[], authenticated=True)


@pytest.mark.parametrize(
    "path",
    [
        "kg-create",
        "kg-update",
        "entity-create",
        "entity-update",
        "entity-link",
        "manager-create",
        "manager-update",
        "manager-link",
    ],
)
async def test_postgres_kg_entity_write_fence(pg_scope, path):
    backend, owner, pool = pg_scope
    manager = EntityManager(pool)
    users = [_user(owner, namespace) for namespace in ("fenced", "other")]
    ids = {}
    for user in users:
        async with backend.transactional() as tx:
            triple_id = f"kg_{uuid4().hex}"
            await tx.conn.execute(
                "INSERT INTO kg_triples (id, subject, predicate, object, owner_id, namespace) "
                "VALUES ($1, 's', 'p', 'o', $2, $3)",
                triple_id,
                owner,
                user.namespace,
            )
            left, right = uuid4(), uuid4()
            await tx.conn.execute(
                "INSERT INTO entities (id, owner_id, namespace, entity_type, name) "
                "VALUES ($1, $3, $4, 'person', 'left'), ($2, $3, $4, 'person', 'right')",
                left,
                right,
                owner,
                user.namespace,
            )
            ids[user.namespace] = triple_id, str(left), str(right)

    async def write(user):
        triple, left, right = ids[user.namespace]
        match path:
            case "kg-create":
                return await kg.create_triple(kg.KGTripleCreate(subject="new", predicate="p", object="o"), user)
            case "kg-update":
                return await kg.update_triple(triple, kg.KGTripleUpdate(subject="edited"), user)
            case "entity-create":
                return await entities.create_entity(
                    entities.EntityCreateRequest(entity_type="person", name="new"), user
                )
            case "entity-update":
                return await entities.update_entity(left, entities.EntityUpdateRequest(description="edited"), user)
            case "entity-link":
                return await entities.link_entities(left, entities.EntityLinkRequest(related_id=right), user)
            case "manager-create":
                return await manager.create_entity("person", "new", user=user)
            case "manager-update":
                return await manager.update_entity(left, description="edited", user=user)
            case "manager-link":
                return await manager.link_entities(left, right, user=user)

    await _seed_active_request(backend, owner, "fenced")
    with pytest.raises(HTTPException) as expected:
        async with backend.transactional() as tx:
            await assert_no_active_deletion(backend, owner_id=owner, namespace="fenced", tx=tx)
    with pytest.raises(HTTPException) as refused:
        await write(users[0])
    assert (refused.value.status_code, refused.value.detail) == (409, expected.value.detail)
    assert await write(users[1])


@pytest_asyncio.fixture(params=["postgres", "mysql"])
async def sweep_scope(request):
    dialect = request.param
    env = DSN_ENVS[dialect]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{env} is not configured")
    backend = await _open_backend(dialect, dsn)
    owner = f"e14-{uuid4().hex}"
    try:
        yield dialect, backend, owner
    finally:
        await _sql(backend, "DELETE FROM kg_triples WHERE owner_id = ?", (owner,))
        await _sql(backend, "DELETE FROM deletion_requests WHERE target_user_id = ?", (owner,))
        await backend.close()


async def test_kg_write_orders_against_sweep_claim(sweep_scope):
    from mnemos.persistence.worker_lifecycle import _Ops, _claim

    dialect, backend, owner = sweep_scope
    await _seed_active_request(backend, owner, "fenced")
    await _sql(
        backend,
        "UPDATE deletion_requests SET status = 'confirmed', confirmed_at = ?, "
        "soft_deleted_at = NULL, restore_by = NULL WHERE target_user_id = ?",
        (datetime.now(timezone.utc), owner),
    )

    class OwnerOps(_Ops):
        async def fetchone(self, sql, *params):
            # Keep the contract scoped to its own request on a shared engine.
            if sql.startswith("SELECT * FROM deletion_requests"):
                sql = sql.replace(" WHERE ", " WHERE target_user_id = ? AND ", 1)
                params = (owner, *params)
            return await super().fetchone(sql, *params)

    async with backend.transactional() as writer:
        await assert_no_active_deletion(backend, owner_id=owner, namespace="fenced", tx=writer)
        async with backend.transactional() as sweeper:
            assert await _claim(OwnerOps(sweeper, dialect), hard=False) is None
        await _Ops(writer, dialect).execute(
            "INSERT INTO kg_triples (id, subject, predicate, object, owner_id, namespace) "
            "VALUES (?, 's', 'p', 'o', ?, 'fenced')",
            f"kg_{uuid4().hex}",
            owner,
        )
    async with backend.transactional() as sweeper:
        assert (await _claim(OwnerOps(sweeper, dialect), hard=False))["target_user_id"] == owner


async def _seed_confirmed_request(backend, owner):
    from tests.persistence.test_deletion_fence_contract import _request_id_for_dialect
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "DELETE FROM deletion_requests WHERE target_user_id = ? AND target_namespace = ?",
            owner,
            "fenced",
        )
        request_id = _request_id_for_dialect(ops.dialect)
        await ops.execute(
            "INSERT INTO deletion_requests (id, target_user_id, target_namespace, requested_by, "
            "status, confirmed_at, requested_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            request_id,
            owner,
            "fenced",
            "root",
            "confirmed",
            datetime.now(timezone.utc),
            datetime.now(timezone.utc),
        )


async def test_postgres_busy_owner_does_not_block_next_sweep_request(pg_scope):
    from mnemos.persistence.worker_lifecycle import _Ops, _claim

    backend, owner_a, _pool = pg_scope
    owner_b = f"e14-{uuid4().hex}"

    class TwoOwnerOps(_Ops):
        async def fetchone(self, sql, *params):
            # Keep the claim to this test's two requests on a shared engine, so
            # it never claims (and re-statuses) another test's request.
            if sql.startswith("SELECT * FROM deletion_requests"):
                sql = sql.replace(" WHERE ", " WHERE target_user_id IN (?, ?) AND ", 1)
                params = (owner_a, owner_b, *params)
            return await super().fetchone(sql, *params)

    await _seed_confirmed_request(backend, owner_a)
    await _seed_confirmed_request(backend, owner_b)
    try:
        async with backend.transactional() as writer:
            await assert_no_active_deletion(backend, owner_id=owner_a, namespace="fenced", tx=writer)
            async with backend.transactional() as sweeper:
                claimed = await _claim(TwoOwnerOps(sweeper, "postgres"), hard=False)
                assert claimed["target_user_id"] == owner_b
    finally:
        async with backend.transactional() as tx:
            ops = _Ops(tx, "postgres")
            await ops.execute("DELETE FROM deletion_requests WHERE target_user_id = ?", owner_b)


async def test_sqlite_busy_owner_does_not_block_next_sweep_request(sqlite_scope, monkeypatch):
    from mnemos.persistence import worker_lifecycle
    from mnemos.persistence.worker_lifecycle import _Ops, _claim

    backend, owner_a = sqlite_scope
    owner_b = f"e14-{uuid4().hex}"
    await _seed_confirmed_request(backend, owner_a)
    await _seed_confirmed_request(backend, owner_b)
    original_lock = worker_lifecycle.lock_deletion_scope

    async def lock_with_busy_owner(ops, owner, *, for_sweep=False):
        if owner == owner_a and for_sweep:
            return False
        return await original_lock(ops, owner, for_sweep=for_sweep)

    monkeypatch.setattr(worker_lifecycle, "lock_deletion_scope", lock_with_busy_owner)
    try:
        async with backend.transactional() as sweeper:
            claimed = await _claim(_Ops(sweeper, "sqlite"), hard=False)
            assert claimed["target_user_id"] == owner_b
    finally:
        async with backend.transactional() as tx:
            await _Ops(tx, "sqlite").execute("DELETE FROM deletion_requests WHERE target_user_id = ?", owner_b)


@pytest_asyncio.fixture
async def sqlite_scope(tmp_path):
    from tests.persistence.test_deletion_fence_contract import _sqlite_handle

    async for backend in _sqlite_handle(tmp_path):
        owner = "sidecar-owner"
        await _seed_active_request(backend, owner, "fenced")
        yield backend, owner


async def test_mpf_kg_only_import_fences_preserved_scope(sqlite_scope):
    from mnemos.domain.portability.import_ import import_memories
    from mnemos.domain.portability.schemas import MPFEnvelope

    backend, owner = sqlite_scope
    user = UserContext(user_id="operator", namespace="operator", role="root", group_ids=[], authenticated=True)

    async def write(namespace):
        entry = {
            "id": str(uuid4()),
            "subject_literal": "s",
            "predicate": "p",
            "object_literal": "o",
            "owner_id": owner,
            "namespace": namespace,
        }
        async with backend.transactional() as tx:
            return await import_memories(
                backend, tx, envelope=MPFEnvelope(kg_triples=[entry]), preserve_owner=True, user=user
            )

    await _assert_fenced(backend, owner, write)
    assert (await write("other")).sidecars_imported == {"kg_triples": 1}


async def test_charon_kg_only_import_fences_sidecar_scope(sqlite_scope, tmp_path):
    import json

    from mnemos.portability import charon

    backend, owner = sqlite_scope
    sidecar = tmp_path / "triples.jsonl"
    (tmp_path / charon.MANIFEST_NAME).write_text(
        json.dumps(
            {
                "concepts": [],
                "sidecars_included": True,
                "sidecars": {"kg_triples": {"path": sidecar.name, "count": 1}},
            }
        ),
        encoding="utf-8",
    )

    def stage(namespace):
        sidecar.write_text(
            json.dumps(
                {
                    "id": str(uuid4()),
                    "subject": "s",
                    "predicate": "p",
                    "object": "o",
                    "owner_id": owner,
                    "namespace": namespace,
                }
            )
            + "\n",
            encoding="utf-8",
        )

    async def write(namespace):
        stage(namespace)
        # A trusted restore keeps the scope recorded in the file, so that is
        # the scope the fence is asked about.
        return await charon.import_bundle_to_backend(backend, tmp_path, preserve_owner=True)

    await _assert_fenced(backend, owner, write)
    assert (await write("other"))["kg_triples_inserted"] == 1

    async def write_as_caller(namespace):
        # An ordinary import writes into the caller's scope and is fenced there.
        stage("from-file")
        return await charon.import_bundle_to_backend(
            backend, tmp_path, owner_id=owner, namespace=namespace, import_unattached_kg=True
        )

    await _assert_fenced(backend, owner, write_as_caller)
    assert (await write_as_caller("another"))["kg_triples_inserted"] == 1


async def test_morpheus_extract_fences_candidate_scope(sqlite_scope, monkeypatch):
    from unittest.mock import AsyncMock

    from mnemos.domain.morpheus import runner
    from mnemos.persistence.base import MorpheusExtractBatch, MorpheusExtractCandidate

    backend, owner = sqlite_scope
    monkeypatch.setattr(runner, "_get_backend", lambda: backend)
    monkeypatch.setattr(runner, "_extract_verify_enabled", lambda config: False)
    monkeypatch.setattr(
        runner, "_extract_triples_from_prose", AsyncMock(return_value=[runner.ExtractedTriple("s", "p", "o", 1.0)])
    )
    load = AsyncMock()
    store = AsyncMock(return_value=True)
    monkeypatch.setattr(backend.morpheus, "phase_extract_load", load)
    monkeypatch.setattr(backend.morpheus, "phase_extract_store", store)

    async def write(namespace):
        load.return_value = MorpheusExtractBatch(
            {"extract": True}, namespace, (MorpheusExtractCandidate("mem_source", "prose", owner, namespace),)
        )
        return await runner.phase_extract(None, str(uuid4()))

    with pytest.raises(HTTPException) as fenced:
        await assert_no_active_deletion(backend, owner_id=owner, namespace="fenced")
    assert fenced.value.status_code == 409
    assert await write("fenced") == 0
    store.assert_not_awaited()
    assert await write("other") == 1
    store.assert_awaited_once()


@pytest.mark.asyncio
async def test_manager_update_with_no_fields_checks_deletion_fence(monkeypatch):
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from mnemos.domain.memory_categorization import entities as entity_manager

    backend = SimpleNamespace()
    tx = SimpleNamespace(conn=SimpleNamespace(execute=AsyncMock()))
    fence = AsyncMock()

    @asynccontextmanager
    async def transactional():
        yield tx

    backend.transactional = transactional
    manager = EntityManager.__new__(EntityManager)
    manager.db_pool = object()
    manager._backend = backend
    user = UserContext(user_id="owner", namespace="ns", role="user", group_ids=[], authenticated=True)
    monkeypatch.setattr(entity_manager, "assert_no_active_deletion", fence)

    assert await manager.update_entity("entity-id", user=user) is True
    fence.assert_awaited_once_with(
        backend,
        owner_id="owner",
        namespace="ns",
        tx=tx,
    )


async def _assert_fenced(backend, owner, write):
    with pytest.raises(HTTPException) as expected:
        await assert_no_active_deletion(backend, owner_id=owner, namespace="fenced")
    with pytest.raises(HTTPException) as refused:
        await write("fenced")
    assert (refused.value.status_code, refused.value.detail) == (409, expected.value.detail)
