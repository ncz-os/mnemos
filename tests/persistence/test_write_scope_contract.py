"""A write is checked against the scope it is stored under, on every engine.

Classification may move a credential record to the vault namespace. While a
deletion request is active for that scope the write is refused, on every path
that stores memories, and the check runs in the transaction of the write. Also
covered: what one failed item of a bulk create may leave behind, and the vector
of a memory whose text is replaced.

Runs on SQLite always and on each engine whose DSN variable is set (see
``tests/persistence/test_memory_origin_contract.py``). Every row is deleted in
a ``finally`` block.
"""

from __future__ import annotations

import uuid
from typing import Any
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import HTTPException, Response

from mnemos.api.routes import memories
from mnemos.audit.route_helper import fetch_audit_snapshot
from mnemos.core.auth_context import UserContext
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.domain.models import BulkCreateRequest, MemoryCreateRequest, MemoryUpdateRequest
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_deletion_fence_contract import _delete_seeded_request, _seed_active_request
from tests.persistence.test_memory_origin_contract import _memory_kwargs, _sql, live_backend as live_backend
from mnemos.runtime.embedder import reset_embedder
from tests.persistence.test_version_access_contract import _embedding_dim

pytestmark = pytest.mark.asyncio

VAULT_TEXT = "INFRASTRUCTURE CREDENTIALS: WORKER-C root login password is DenylistSelfTest2NotReal99"
ORIGIN = {
    "kind": "document",
    "ref": "notes/a.md",
    "title": "A",
    "retrieved_at": "2026-01-02T03:04:05.000000Z",
    "content_hash": "a" * 64,
}


class _Scope:
    """One run-tagged owner, whose rows and deletion requests are removed."""

    def __init__(self, backend: Any) -> None:
        self.backend = backend
        self.owner = "fence-" + uuid.uuid4().hex[:8]
        self.namespace = "ns-" + uuid.uuid4().hex[:8]
        self.user = UserContext(
            user_id=self.owner, group_ids=[], role="user", namespace=self.namespace, authenticated=True
        )

    async def rows(self) -> list[dict[str, Any]]:
        async with self.backend.transactional() as tx:
            rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
                "SELECT id, namespace, content FROM memories WHERE owner_id = ? ORDER BY id", self.owner
            )
        return [dict(r) for r in rows]

    async def insert(self, content: str = "plain text", *, embedding: list[float] | None = None) -> str:
        memory_id = f"vsn-{uuid.uuid4().hex[:12]}-scope"
        kwargs = {
            **_memory_kwargs(memory_id, {}, content=content),
            "owner_id": self.owner,
            "namespace": self.namespace,
        }
        async with self.backend.transactional() as tx:
            await self.backend.memories.insert_memory(tx, **kwargs, embedding=embedding)
        return memory_id

    async def purge(self) -> None:
        for row in await self.rows():
            for table, column in (
                ("memory_embedding_models", "memory_id"),
                ("memory_versions", "memory_id"),
                ("memory_branches", "memory_id"),
                ("memories", "id"),
            ):
                await _sql(self.backend, f"DELETE FROM {table} WHERE {column} = ?", (row["id"],))
        for namespace in (self.namespace, VAULT_NAMESPACE):
            await _delete_seeded_request(self.backend, self.owner, namespace)


@pytest_asyncio.fixture
async def scope(live_backend: Any, monkeypatch: pytest.MonkeyPatch) -> Any:  # noqa: F811
    import mnemos.core.lifecycle as lc

    monkeypatch.setattr(lc, "_persistence_backend", live_backend)
    if type(live_backend).__name__ == "PostgresBackend":
        monkeypatch.setattr(lc, "_pool", live_backend._pool)
    monkeypatch.setattr(lc, "_cache", None)
    monkeypatch.setattr(memories, "_get_embedding", AsyncMock(return_value=None))
    monkeypatch.setattr(memories, "_get_embeddings_batch", AsyncMock(return_value=[]))
    monkeypatch.setattr("mnemos.nats.publish_event", AsyncMock())
    value = _Scope(live_backend)
    try:
        yield value
    finally:
        monkeypatch.undo()
        await value.purge()
        # A write here may have started the process-wide embedder; a later
        # test reads the node's model from it.
        reset_embedder()


async def _refused(call: Any) -> None:
    with pytest.raises(HTTPException) as refused:
        await call
    assert refused.value.status_code == 409


async def test_create_checks_the_scope_it_stores_under(scope: Any) -> None:
    request = MemoryCreateRequest(content=VAULT_TEXT, category="infrastructure")
    await _seed_active_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await _refused(memories.create_memory(request, Response(), user=scope.user))
    assert await scope.rows() == []
    # The caller's own namespace is not under deletion.
    await memories.create_memory(MemoryCreateRequest(content="plain text"), Response(), user=scope.user)
    await _delete_seeded_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await memories.create_memory(request, Response(), user=scope.user)
    assert sorted(r["namespace"] for r in await scope.rows()) == sorted([scope.namespace, VAULT_NAMESPACE])


async def test_bulk_create_checks_again_with_the_write(scope: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """A deletion that starts while the batch is embedded refuses the batch."""

    async def embed(_texts: list[str]) -> list[list[float]]:
        await _seed_active_request(scope.backend, scope.owner, scope.namespace)
        return []

    monkeypatch.setattr(memories, "_get_embeddings_batch", embed)
    request = BulkCreateRequest(memories=[MemoryCreateRequest(content="one"), MemoryCreateRequest(content="two")])
    await _refused(memories.bulk_create_memories(request, user=scope.user))
    assert await scope.rows() == []


async def test_patch_into_the_vault_checks_the_vault_scope(scope: Any) -> None:
    memory_id = await scope.insert()
    await _seed_active_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await _refused(memories.update_memory(memory_id, MemoryUpdateRequest(content=VAULT_TEXT), user=scope.user))
    (row,) = await scope.rows()
    assert (row["namespace"], row["content"]) == (scope.namespace, "plain text")
    await memories.update_memory(memory_id, MemoryUpdateRequest(content="other text"), user=scope.user)
    await _delete_seeded_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await memories.update_memory(memory_id, MemoryUpdateRequest(content=VAULT_TEXT), user=scope.user)
    assert [r["namespace"] for r in await scope.rows()] == [VAULT_NAMESPACE]


async def test_document_chunks_check_the_scope_they_are_stored_under(scope: Any) -> None:
    from mnemos.domain.document_repo import DocumentRepository

    async def store(memory_id: str, **options: Any) -> Any:
        async with scope.backend.transactional() as tx:
            return await DocumentRepository().import_chunk(
                scope.backend,
                tx,
                memory_id=memory_id,
                content=VAULT_TEXT,
                category="documents",
                subcategory=None,
                metadata_json="{}",
                owner_id=scope.owner,
                namespace=scope.namespace,
                permission_mode=600,
                chunk_key=f"key-{memory_id}",
                legacy_chunk_key=f"legacy-{memory_id}",
                **options,
            )

    memory_id = f"vsn-{uuid.uuid4().hex[:12]}-chunk"
    await _seed_active_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await _refused(store(memory_id))
    assert await scope.rows() == []
    await store(memory_id, check_deletion_scope=False)
    assert [r["namespace"] for r in await scope.rows()] == [VAULT_NAMESPACE]


async def test_source_intake_checks_its_scope(scope: Any) -> None:
    from mnemos.domain.intake.writers import IntakeWriters

    async def store() -> None:
        async with scope.backend.transactional() as tx:
            await IntakeWriters(scope.backend).write_intake_memory(
                tx,
                memory_id=f"vsn-{uuid.uuid4().hex[:12]}-intake".encode(),
                content="notes",
                namespace=scope.namespace,
                owner_id=scope.owner,
                origin=ORIGIN,
            )

    await _seed_active_request(scope.backend, scope.owner, scope.namespace)
    await _refused(store())
    assert await scope.rows() == []
    await _delete_seeded_request(scope.backend, scope.owner, scope.namespace)
    await store()
    assert len(await scope.rows()) == 1


async def test_session_ingest_checks_the_scope_it_stores_under(scope: Any) -> None:
    if type(scope.backend).__name__ != "PostgresBackend":
        pytest.skip("session ingest runs on PostgreSQL")
    from mnemos.api.routes import ingest

    request = ingest.SessionIngestRequest.model_validate(
        {
            "session_id": "s-1",
            "source": "test",
            "agent_id": "agent",
            "machine_id": "machine",
            "raw_data": {"messages": [{"role": "user", "content": VAULT_TEXT}]},
        }
    )
    await _seed_active_request(scope.backend, scope.owner, VAULT_NAMESPACE)
    await _refused(ingest.ingest_session(request, user=scope.user))
    assert await scope.rows() == []


async def test_bulk_create_stores_nothing_when_its_transaction_ends(
    scope: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The items before the failure are not reported as created."""
    repo = type(scope.backend.memories)
    insert = repo.insert_memory
    calls = []

    async def failing(self: Any, tx: Any, **kwargs: Any) -> Any:
        calls.append(kwargs["memory_id"])
        if len(calls) == 2:
            raise RuntimeError(1213, "Deadlock found when trying to get lock; try restarting transaction")
        return await insert(self, tx, **kwargs)

    monkeypatch.setattr(repo, "insert_memory", failing)
    request = BulkCreateRequest(memories=[MemoryCreateRequest(content=text) for text in ("one", "two", "three")])
    with pytest.raises(HTTPException) as refused:
        await memories.bulk_create_memories(request, user=scope.user)
    assert refused.value.status_code == 503 and refused.value.headers["Retry-After"]
    assert len(calls) == 2
    assert await scope.rows() == []


async def test_bulk_create_keeps_the_items_around_a_failed_one(scope: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = type(scope.backend.memories)
    insert = repo.insert_memory
    calls = []

    async def failing(self: Any, tx: Any, **kwargs: Any) -> Any:
        calls.append(kwargs["memory_id"])
        result = await insert(self, tx, **kwargs)
        if len(calls) == 2:
            raise ValueError("this item is refused")
        return result

    monkeypatch.setattr(repo, "insert_memory", failing)
    request = BulkCreateRequest(memories=[MemoryCreateRequest(content=text) for text in ("one", "two", "three")])
    result = await memories.bulk_create_memories(request, user=scope.user)
    assert result.created == 2 and len(result.errors) == 1
    assert sorted(r["content"] for r in await scope.rows()) == ["one", "three"]


async def test_replacing_the_text_removes_its_vector(scope: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """The old vector goes with the old text, whether or not a refresh follows."""
    from mnemos.api import memory_mutations

    memory_id = await scope.insert(embedding=[0.5] * _embedding_dim(scope.backend))
    repo = scope.backend.memories
    async with scope.backend.transactional() as tx:
        await repo.record_embedding_model(tx, memory_id, {"model": "earlier"})
    skipped = AsyncMock(return_value=None)
    monkeypatch.setattr(memory_mutations, "_reembed_memory_after_patch", skipped)
    monkeypatch.setattr(memories, "_reembed_memory_after_patch", skipped)

    async def vector() -> Any:
        async with scope.backend.transactional() as tx:
            return (await fetch_audit_snapshot(tx, memory_id, lock=False))["embedding"]

    await memories.update_memory(memory_id, MemoryUpdateRequest(category="solutions"), user=scope.user)
    assert await vector() is not None
    await memories.update_memory(memory_id, MemoryUpdateRequest(content="other text"), user=scope.user)
    assert await vector() is None
    async with scope.backend.transactional() as tx:
        assert (
            await _Ops(tx, transaction_dialect(tx)).fetchall(
                "SELECT memory_id FROM memory_embedding_models WHERE memory_id = ?", memory_id
            )
            == []
        )
