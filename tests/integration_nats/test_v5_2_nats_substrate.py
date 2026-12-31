"""Live-NATS coverage for the v5.2.0 NATS substrate v0.3 paths."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import os
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.core import config
from mnemos.nats import client as nats_client
from mnemos.persistence import nats_events
from mnemos.workers import federation_memory_nats_consumer as federation_consumer
from mnemos.workers import webhooks_dispatch_nats_consumer as webhook_consumer

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not os.environ.get("MNEMOS_NATS_TEST_URL"),
        reason="MNEMOS_NATS_TEST_URL not set",
    ),
]


async def _add_test_stream(js: Any, stream_name: str, subject: str) -> None:
    from nats.js.api import RetentionPolicy, StorageType, StreamConfig

    await js.add_stream(
        config=StreamConfig(
            name=stream_name,
            subjects=[subject],
            retention=RetentionPolicy.LIMITS,
            storage=StorageType.MEMORY,
            max_age=60,
            max_msgs=100,
        )
    )


@pytest_asyncio.fixture
async def subscribe_live_subject(js, stream_cleanup):
    from nats.js.api import ConsumerConfig, DeliverPolicy
    from nats.js.errors import NotFoundError

    stream = None
    subscription = None
    durable = f"v52_{stream_cleanup.lower()}"

    async def subscribe(subject):
        nonlocal stream, subscription
        try:
            # A provisioned test broker can already have a wildcard stream.
            stream = await js.find_stream_name_by_subject(subject)
        except NotFoundError:
            await _add_test_stream(js, stream_cleanup, subject)
            stream = stream_cleanup
        subscription = await js.subscribe(
            subject, stream=stream, durable=durable,
            config=ConsumerConfig(deliver_policy=DeliverPolicy.NEW),
        )
        return subscription

    try:
        yield subscribe
    finally:
        try:
            if subscription is not None:
                await subscription.unsubscribe()
        finally:
            if stream is not None:
                try:
                    await js.delete_consumer(stream, durable)
                except NotFoundError:
                    pass


async def test_webhooks_outbox_v03_publish_and_consume(
    js,
    subscribe_live_subject,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = f"tenant-{uuid4().hex}"
    delivery_id = str(uuid4())
    subject = f"mnemos.webhooks.outbox.{tenant}.memory.created"
    monkeypatch.setenv("MNEMOS_NATS_WEBHOOKS_ENABLED", "true")
    monkeypatch.setattr(config, "_settings", None)
    monkeypatch.setattr(nats_client, "_jetstream", js)
    monkeypatch.setattr(nats_events.nats_client, "get_node_name", lambda: "publisher-node")
    monkeypatch.setattr(webhook_consumer, "get_node_name", lambda: "consumer-node")

    sub = await subscribe_live_subject(subject)

    await nats_events.publish_webhook_outbox_insert(
        delivery_id=delivery_id,
        subscription_id=str(uuid4()),
        event_type="memory.created",
        url="https://hooks.example.com/mnemos",
        payload_hash="abc123",
        namespace="shared.ns",
        owner_id=tenant,
    )

    msg = await sub.next_msg(timeout=2)
    scheduled: list[asyncio.Task[bool]] = []
    recorded: list[tuple[str, str]] = []
    attempted: list[str] = []

    async def record_dispatch(_pool, event_id: str, msg_subject: str) -> bool:
        recorded.append((event_id, msg_subject))
        return True

    async def attempt(delivery_id: str, *, backend) -> bool:
        attempted.append(delivery_id)
        return True

    def schedule(coro):
        task = asyncio.create_task(coro)
        scheduled.append(task)
        return task

    await webhook_consumer.handle_message(
        None,
        msg,
        schedule=schedule,
        attempt=attempt,
        record_dispatch=record_dispatch,
    )
    await asyncio.gather(*scheduled)
    await msg.ack()

    assert msg.subject == subject
    assert recorded == [(delivery_id, subject)]
    assert attempted == [delivery_id]


@pytest.mark.parametrize("event_type", ["upsert", "scope_change", "withdrawal"])
async def test_federation_memory_v03_publish_and_consume(
    js,
    nats_url: str,
    subscribe_live_subject,
    monkeypatch: pytest.MonkeyPatch,
    event_type: str,
) -> None:
    namespace = f"ns-{uuid4().hex}"
    memory_id = f"mem_{uuid4().hex}"
    family = "memory" if event_type == "upsert" else "state"
    subject = f"mnemos.federation.{family}.{namespace}"
    monkeypatch.setenv("MNEMOS_NATS_FEDERATION_ENABLED", "true")
    monkeypatch.setattr(config, "_settings", None)
    monkeypatch.setattr(nats_client, "_jetstream", js)
    monkeypatch.setattr(nats_events.nats_client, "get_node_name", lambda: "upstream-node")
    monkeypatch.setattr(federation_consumer, "get_node_name", lambda: "local-node")

    sub = await subscribe_live_subject(subject)

    updated = datetime(2026, 5, 4, 12, 0, tzinfo=timezone.utc)
    row = {
        "id": memory_id,
        "content": "remote memory body",
        "verbatim_content": "remote memory body",
        "category": "facts",
        "metadata": {"k": "v"},
        "quality_rating": 88,
        "owner_id": "alice",
        "namespace": namespace,
        "permission_mode": 604,
        "source_agent": "test",
        "created": updated,
        "updated": updated,
    }
    state_keys = {"schema_version", "event_id", "event_type", "memory_id", "namespace", "updated", "source_node"}
    if event_type == "scope_change":
        moved = nats_events.federation_memory_upsert_event({**row, "namespace": f"moved-{uuid4().hex}"})
        assert moved is not None
        event = nats_events.federation_memory_scope_change_event(moved, old_namespace=namespace)
        assert event["event_type"] == "memory.scope_change"
        assert set(event) == state_keys | {"new_namespace_sha256", "new_category_sha256"}
    elif event_type == "withdrawal":
        event = nats_events.federation_memory_withdrawal_event({**row, "deleted_at": updated}, namespace=namespace)
        assert event is not None and event["event_type"] == "memory.withdraw"
        assert set(event) == state_keys | {"id"}
    else:
        event = nats_events.federation_memory_upsert_event(row)
    assert event is not None
    await nats_events.publish_federation_memory_upsert_event(event)

    msg = await sub.next_msg(timeout=2)
    peer = federation_consumer.FederationMemoryPeer(
        name="peer-a",
        nats_url=nats_url,
        namespace_filter=(namespace,),
        category_filter=("facts",),
    )
    recorded: list[tuple[str, str]] = []
    stored: list[dict[str, Any]] = []

    async def record_dispatch(_pool, event_id: str, msg_subject: str) -> bool:
        recorded.append((event_id, msg_subject))
        return True

    async def store_memory(_pool, _peer, memory: dict[str, Any]) -> None:
        stored.append(memory)

    await federation_consumer.handle_message(
        None,
        peer,
        msg,
        record_dispatch=record_dispatch,
        store_memory=store_memory,
    )
    await msg.ack()

    assert msg.subject == subject
    assert json.loads(msg.data) == event
    assert recorded == [(event["event_id"], subject)]
    (received,) = stored
    assert received["id"] == memory_id
    if event_type == "upsert":
        assert received["content"] == "remote memory body"
        assert received["namespace"] == namespace
    else:
        assert received["type"] == "withdrawal"
        assert received["withdrawn_at"] == event["updated"]
