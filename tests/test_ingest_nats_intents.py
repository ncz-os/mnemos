"""Session ingest uses one transaction for the memory, audit, and webhook."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from mnemos.api import memory_mutations
from mnemos.api.routes import ingest
from mnemos.audit.route_helper import AuditActorUnattestableError
from mnemos.core.auth_context import UserContext
from mnemos.domain.models import SessionIngestRequest
from mnemos.persistence.base import DuplicateMemoryError
from tests.persistence._test_purge import purge_owned_memories
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend

pytestmark = pytest.mark.asyncio


@pytest.fixture
def backend():
    return SimpleNamespace(
        memories=SimpleNamespace(insert_memory=AsyncMock(return_value="INSERT 0 1")),
        supports_webhooks=True,
        webhooks=SimpleNamespace(dispatch_event=AsyncMock()),
    )


async def _insert(backend, tx, **kwargs):
    return await memory_mutations._insert_memory_with_created_webhook(
        backend=backend,
        tx=tx,
        mem_id="mem_ingest",
        category="session_activity",
        content="session body",
        owner_id="alice",
        namespace="alice.ns",
        **kwargs,
    )


async def test_insert_memory_returns_nats_intent_without_publishing_inline(backend, monkeypatch):
    tx = object()
    audit = AsyncMock()
    publish = AsyncMock()
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", audit)
    monkeypatch.setattr("mnemos.nats.publish_event", publish)
    monkeypatch.setattr("mnemos.nats.client.get_node_name", lambda: "test-node")

    intents = await _insert(backend, tx, audit_writer_id="alice")

    assert backend.memories.insert_memory.await_args.args == (tx,)
    assert backend.memories.insert_memory.await_args.kwargs["memory_id"] == "mem_ingest"
    assert audit.await_args.args == (backend, tx)
    assert backend.webhooks.dispatch_event.await_args.args[:2] == (tx, "memory.created")
    publish.assert_not_awaited()
    assert intents == [
        (
            "mnemos.memory.created.alice_ns",
            {
                "memory_id": "mem_ingest",
                "namespace": "alice.ns",
                "category": "session_activity",
                "source_node": "test-node",
            },
            "mem_ingest.created",
        )
    ]


async def test_insert_memory_collects_outbox_ids_for_the_caller(backend, monkeypatch):
    backend.webhooks.dispatch_event.return_value = [SimpleNamespace(delivery_id="delivery-1")]
    monkeypatch.setattr("mnemos.nats.client.get_node_name", lambda: "test-node")
    delivery_ids: list[str] = []

    await _insert(backend, object(), delivery_ids=delivery_ids)

    assert delivery_ids == ["delivery-1"]


async def test_insert_memory_conflict_stops_before_audit_or_webhook(backend, monkeypatch):
    backend.memories.insert_memory.return_value = "INSERT 0 0"
    audit = AsyncMock()
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", audit)
    with pytest.raises(DuplicateMemoryError):
        await _insert(backend, object(), audit_writer_id="alice")
    audit.assert_not_awaited()
    backend.webhooks.dispatch_event.assert_not_awaited()


@pytest.mark.parametrize("mode", ["on", "required"])
async def test_insert_memory_refuses_an_agent_write_it_cannot_attest_in_every_mode(backend, monkeypatch, mode):
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", mode)
    audit = AsyncMock(side_effect=AuditActorUnattestableError("no access fields for the actor"))
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", audit)
    with pytest.raises(AuditActorUnattestableError):
        await _insert(backend, object(), audit_writer_id="alice", audit_actor="agent-01")
    backend.webhooks.dispatch_event.assert_not_awaited()


async def test_ingest_propagates_a_transaction_failure_in_on_mode(backend, monkeypatch):
    class TransactionEnded(Exception):
        sqlstate = "40P01"

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    audit = AsyncMock(side_effect=TransactionEnded)
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", audit)
    with pytest.raises(TransactionEnded):
        await _insert(backend, object(), audit_writer_id="alice")
    backend.webhooks.dispatch_event.assert_not_awaited()


async def test_insert_memory_still_logs_an_ordinary_audit_failure_in_on_mode(backend, monkeypatch, caplog):
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    audit = AsyncMock(side_effect=RuntimeError("audit store down"))
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", audit)

    await _insert(backend, object(), audit_writer_id="alice")

    assert "audit-chain write failed for memory mem_ingest" in caplog.text
    backend.webhooks.dispatch_event.assert_awaited_once()


async def test_session_ingest_persists_with_the_selected_backend(live_backend, monkeypatch):
    run_id = uuid4().hex[:12]
    memory_id = f"ingest-{run_id}-session"
    user = UserContext(user_id=f"user-{run_id}", namespace="work", role="user", group_ids=[], authenticated=True)
    monkeypatch.setattr(ingest._lc, "_persistence_backend", live_backend)
    monkeypatch.setattr(ingest, "new_memory_id", lambda: memory_id)
    monkeypatch.setattr("mnemos.persistence.nats_events.federation_nats_enabled", lambda: False)
    monkeypatch.setattr("mnemos.nats.publish_event", AsyncMock())
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")

    request = SessionIngestRequest(session_id=run_id, raw_data={"messages": [{"content": "session note"}]})
    try:
        reply = await ingest.ingest_session(request, user)
        assert reply.memory_ids == [memory_id]
        async with live_backend.transactional() as tx:
            row = await live_backend.memories.fetch_memory_by_id(tx, memory_id)
        assert row is not None
        assert (row["owner_id"], row["namespace"], row["category"]) == (user.user_id, user.namespace, "session_activity")
        assert "session note" in row["content"]
    finally:
        await purge_owned_memories(_sql, live_backend, ids=[memory_id])
