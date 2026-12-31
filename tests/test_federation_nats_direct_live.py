"""Direct federation publication from PostgreSQL with a captured publisher or live broker.

PostgreSQL tests require a test DSN. The broker test also needs MNEMOS_NATS_TEST_URL.
"""

import json
import os

import pytest

from mnemos.nats import client as nats_client
from mnemos.persistence import nats_events
from tests.test_portability_fixes_r2_cross_backend import ROOT, TOKEN
from tests.test_portability_fixes_r6 import _add, _mid, backend  # noqa: F401


@pytest.mark.asyncio
@pytest.mark.parametrize("transition", ["private", "vault", "soft-delete", "hard-delete"])
async def test_direct_withdrawal_is_newer_than_the_last_publication(backend, monkeypatch, transition):  # noqa: F811 (imported pytest fixture)
    from datetime import datetime
    from types import SimpleNamespace

    from mnemos.domain.federation import _store_memories
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
    from mnemos.workers.federation_memory_nats_consumer import _memory_from_event, _withdrawal_from_event

    arm, store = backend
    if arm != "postgres":
        pytest.skip("direct federation publication uses PostgreSQL")
    events = []

    async def capture(event):
        events.append(event)

    monkeypatch.setattr(nats_events, "federation_nats_enabled", lambda: True)
    monkeypatch.setattr(nats_events, "federation_feed_include_private", lambda: False)
    monkeypatch.setattr(nats_events, "publish_federation_memory_upsert_event", capture)
    root = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
    memory_id = _mid()
    await _add(store, memory_id, mode=644)

    async with store.transactional() as earlier:
        began = await earlier.conn.fetchval("SELECT CURRENT_TIMESTAMP")
        async with store.transactional() as later:
            row = await store.memories.update_memory(later, memory_id, visibility=root, fields={"content": "new body"})
            assert row["updated"] > began

        if transition == "soft-delete":
            await store.memories.soft_delete_memory(earlier, memory_id, visibility=root)
        elif transition == "hard-delete":
            await store.memories.delete_memory(earlier, memory_id, visibility=root)
        else:
            fields = {"permission_mode": 600} if transition == "private" else {"namespace": "vault"}
            await store.memories.update_memory(earlier, memory_id, visibility=root, fields=fields)

    public, withdrawal = events[-2:]
    assert public["event_type"] == "memory.upsert"
    assert withdrawal["event_type"] == nats_events.FEDERATION_WITHDRAW_EVENT
    assert datetime.fromisoformat(withdrawal["updated"]) > datetime.fromisoformat(public["updated"])
    peer = SimpleNamespace(name="source")
    async with store.transactional() as tx:
        await _store_memories(store.federation, tx, peer.name, [_memory_from_event(public, peer)])
        await _store_memories(store.federation, tx, peer.name, [_withdrawal_from_event(withdrawal, peer)])
        assert await _store_memories(store.federation, tx, peer.name, [_memory_from_event(public, peer)]) == (0, 0)
        assert await store.federation.fetch_federated_memory_marker(tx, f"fed:source:{memory_id}") is None


@pytest.mark.asyncio
async def test_direct_publication_reaches_a_live_broker(backend, monkeypatch):  # noqa: F811
    arm, store = backend
    url = os.environ.get("MNEMOS_NATS_TEST_URL")
    if arm != "postgres" or not url:
        pytest.skip("direct publication needs PostgreSQL and MNEMOS_NATS_TEST_URL")
    monkeypatch.setattr(nats_events, "federation_nats_enabled", lambda: True)
    connection = await nats_client.connect_nats(url, None)
    assert nats_client.get_jetstream() is not None
    listener = None
    try:
        import nats
        from nats.js.api import ConsumerConfig, DeliverPolicy

        listener = await nats.connect(url)
        subscription = await listener.subscribe(f"{nats_events.FEDERATION_MEMORY_SUBJECT_PREFIX}.>")
        state_sub = await listener.jetstream().subscribe(
            f"{nats_events.FEDERATION_STATE_SUBJECT_PREFIX}.work",
            stream=nats_client.FEDERATION_STREAM,
            config=ConsumerConfig(deliver_policy=DeliverPolicy.NEW),
        )
        await listener.flush()
        memory_id = _mid()
        await _add(store, memory_id, content=f"text {TOKEN}", mode=644)
        event = json.loads((await subscription.next_msg(timeout=10)).data)
        assert event["memory_id"] == memory_id
        assert TOKEN not in json.dumps(event)
        async with store.transactional() as tx:
            await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"namespace": "next"})
        moved = json.loads((await subscription.next_msg(timeout=10)).data)
        assert moved["event_type"] == nats_events.FEDERATION_UPSERT_EVENT
        assert moved["namespace"] == "next"
        while True:
            msg = await state_sub.next_msg(timeout=10)
            notice = json.loads(msg.data)
            await msg.ack()
            if notice["memory_id"] == memory_id:
                break
        assert notice == nats_events.federation_memory_scope_change_event(moved, old_namespace="work")
    finally:
        if listener is not None:
            await listener.close()
        monkeypatch.setattr(nats_client, "_publishing_enabled", False)
        monkeypatch.setattr(nats_client, "_jetstream", None)
        await connection._nc.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("write_path", ["namespace", "category", "multiple", "archive", "consolidate", "import-lineage"])
async def test_postgres_direct_events_follow_the_final_row(backend, monkeypatch, write_path):  # noqa: F811 (imported pytest fixture)
    from datetime import datetime

    arm, store = backend
    if arm != "postgres":
        pytest.skip("direct federation publication uses PostgreSQL")
    events = []

    async def capture(event):
        events.append(event)

    monkeypatch.setattr(nats_events, "federation_nats_enabled", lambda: True)
    monkeypatch.setattr(nats_events, "federation_feed_include_private", lambda: False)
    monkeypatch.setattr(nats_events, "publish_federation_memory_upsert_event", capture)
    memory_id = _mid()
    canonical = _mid()
    if write_path == "consolidate":
        await _add(store, canonical, mode=644)
        canonical_publication, = events
        assert canonical_publication["event_type"] == nats_events.FEDERATION_UPSERT_EVENT
        assert canonical_publication["memory_id"] == canonical
        events.clear()
    await _add(store, memory_id, mode=644)
    initial, = events
    assert initial["memory_id"] == memory_id
    events.clear()

    async with store.transactional() as tx:
        if write_path == "archive":
            await store.admin_lifecycle.archive_memory(tx, memory_id, "alice")
        elif write_path == "consolidate":
            assert await store.memories.consolidate_duplicate_memories(
                tx, canonical_id=canonical, duplicate_ids=[memory_id],
            ) == 1
        elif write_path == "import-lineage":
            await store.memories.restore_memory_lineage(
                tx, memory_id, provenance=None, morpheus_run_id=None, source_memory_ids=None,
                federation_source="source",
            )
        else:
            fields = {"category": "new category"} if write_path == "category" else {"namespace": "next"}
            if write_path == "multiple":
                await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"namespace": "intermediate"})
                fields["category"] = "new category"
            await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields=fields)
    if write_path in {"archive", "consolidate", "import-lineage"}:
        assert len(events) == 1
        withdrawal = events.pop()
        assert withdrawal["event_type"] == nats_events.FEDERATION_WITHDRAW_EVENT
        assert withdrawal["memory_id"] == memory_id
        assert withdrawal["namespace"] == "work"
        assert datetime.fromisoformat(withdrawal["updated"]) > datetime.fromisoformat(initial["updated"])
        if write_path == "archive":
            async with store.transactional() as tx:
                await store.admin_lifecycle.restore_memory(tx, memory_id, "alice")
            restored, = events
            assert restored["event_type"] == nats_events.FEDERATION_UPSERT_EVENT
            assert datetime.fromisoformat(restored["updated"]) > datetime.fromisoformat(withdrawal["updated"])
    else:
        upsert, notice = events
        assert upsert["event_type"] == nats_events.FEDERATION_UPSERT_EVENT
        assert notice == nats_events.federation_memory_scope_change_event(upsert, old_namespace="work")
        assert datetime.fromisoformat(notice["updated"]) > datetime.fromisoformat(initial["updated"])
