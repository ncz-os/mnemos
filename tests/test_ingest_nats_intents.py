"""Ingest NATS publish intent regressions."""

from __future__ import annotations

import pytest

from mnemos.api import memory_mutations

pytestmark = pytest.mark.asyncio


class _Conn:
    def __init__(self):
        self.executed = []

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "INSERT 0 1"


async def test_insert_memory_returns_nats_intent_without_publishing_inline(monkeypatch):
    dispatch_calls = []
    publish_calls = []

    async def dispatch(event_type, payload, *, conn, owner_id, namespace):
        dispatch_calls.append((event_type, payload, conn, owner_id, namespace))

    async def publish_event(*args, **kwargs):
        publish_calls.append((args, kwargs))

    monkeypatch.setattr("mnemos.webhooks.dispatcher.dispatch", dispatch)
    monkeypatch.setattr("mnemos.nats.publish_event", publish_event)
    monkeypatch.setattr("mnemos.nats.client.get_node_name", lambda: "test-node")

    conn = _Conn()
    intents = await memory_mutations._insert_memory_with_created_webhook(
        conn=conn,
        mem_id="mem_ingest",
        content="secret session body",
        category="session_activity",
        owner_id="alice",
        namespace="alice.ns",
    )

    assert len(conn.executed) == 1
    assert dispatch_calls[0][0] == "memory.created"
    assert publish_calls == []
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
    assert "secret session body" not in intents[0][1].values()


@pytest.mark.parametrize("mode", ["on", "required"])
async def test_insert_memory_refuses_an_agent_write_it_cannot_attest_in_every_mode(monkeypatch, mode):
    from types import SimpleNamespace

    from mnemos.audit.route_helper import AuditActorUnattestableError

    async def unattestable(*args, **kwargs):
        raise AuditActorUnattestableError("no access fields for the actor")

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", mode)
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", unattestable)
    monkeypatch.setattr(memory_mutations._lc, "get_persistence_backend", lambda: SimpleNamespace())

    conn = _Conn()
    conn._mnemos_transaction = SimpleNamespace()
    with pytest.raises(AuditActorUnattestableError):
        await memory_mutations._insert_memory_with_created_webhook(
            conn=conn,
            mem_id="mem_ingest_actor",
            content="body",
            category="session_activity",
            owner_id="alice",
            namespace="alice.ns",
            audit_writer_id="alice",
            audit_actor="agent-01",
        )


async def test_insert_memory_still_logs_an_ordinary_audit_failure_in_on_mode(monkeypatch):
    from types import SimpleNamespace

    async def broken(*args, **kwargs):
        raise RuntimeError("audit store down")

    async def dispatch(*args, **kwargs):
        return None

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", broken)
    monkeypatch.setattr(memory_mutations._lc, "get_persistence_backend", lambda: SimpleNamespace())
    monkeypatch.setattr("mnemos.webhooks.dispatcher.dispatch", dispatch)
    monkeypatch.setattr("mnemos.nats.client.get_node_name", lambda: "test-node")

    conn = _Conn()
    conn._mnemos_transaction = SimpleNamespace()
    await memory_mutations._insert_memory_with_created_webhook(
        conn=conn,
        mem_id="mem_ingest_best_effort",
        content="body",
        category="session_activity",
        owner_id="alice",
        namespace="alice.ns",
        audit_writer_id="alice",
        audit_actor="agent-01",
    )


async def test_audit_fallback_never_leaks_into_webhook_dispatch(monkeypatch):
    """A raw connection keeps the ``conn=`` dispatch path even when audited.

    The audit helper still needs a transaction-like handle when the caller
    has none, so the helper falls back to a bare wrapper. That fallback is
    scoped to the audit chain: webhook dispatch must receive ``conn=`` (the
    dispatcher opens its own transaction) exactly as it does for an
    unaudited write on the same connection.
    """
    from types import SimpleNamespace

    async def record_audit(backend, tx, **kwargs):
        seen.append(tx)

    seen = []
    dispatch_calls = []
    conns = []

    async def dispatch(event_type, payload, *, conn=None, tx=None, owner_id, namespace):
        dispatch_calls.append((conn, tx))
        conns.append(conn)

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setattr(memory_mutations, "_write_memory_mutation_audit_entry", record_audit)
    monkeypatch.setattr(memory_mutations._lc, "get_persistence_backend", lambda: SimpleNamespace())
    monkeypatch.setattr("mnemos.webhooks.dispatcher.dispatch", dispatch)
    monkeypatch.setattr("mnemos.nats.client.get_node_name", lambda: "test-node")

    await memory_mutations._insert_memory_with_created_webhook(
        conn=_Conn(),
        mem_id="mem_ingest_raw_conn",
        content="body",
        category="session_activity",
        owner_id="alice",
        namespace="alice.ns",
        audit_writer_id="alice",
    )
    assert dispatch_calls == [(conns[0], None)]
    assert conns[0] is not None  # conn=, not the bare audit fallback wrapper

    conn = _Conn()
    marker = SimpleNamespace(name="mnemos_transaction")
    conn._mnemos_transaction = marker
    await memory_mutations._insert_memory_with_created_webhook(
        conn=conn,
        mem_id="mem_ingest_marker",
        content="body",
        category="session_activity",
        owner_id="alice",
        namespace="alice.ns",
        audit_writer_id="alice",
    )
    assert marker in seen  # audit joined the caller's marker transaction
    assert dispatch_calls[-1] == (conn, None)
