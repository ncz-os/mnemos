"""Direct NATS federation scope changes with fake broker and transaction handles."""

import hashlib
import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mnemos.nats import client
from mnemos.persistence import nats_events as events
from mnemos.workers import federation_memory_nats_consumer as consumer


OLD = "team.old"
NEW = "team_new"
OLD_SUBJECT = events.federation_memory_subject(OLD)
NEW_SUBJECT = events.federation_memory_subject(NEW)
STATE_SUBJECT = f"{events.FEDERATION_STATE_SUBJECT_PREFIX}.team_old"
UPDATED = "2026-12-29T10:01:02.000003Z"


def _notice(**overrides):
    return events.federation_memory_scope_change_event(
        {"memory_id": "memory-1", "updated": UPDATED, "source_node": "upstream", "namespace": NEW,
         "category": "new category", **overrides},
        old_namespace=OLD,
    )


def _msg(subject, payload):
    return SimpleNamespace(subject=subject, data=json.dumps(payload).encode(), ack=AsyncMock())


@pytest.fixture(autouse=True)
def _node(monkeypatch):
    monkeypatch.setattr(consumer, "get_node_name", lambda: "receiver")
    monkeypatch.setattr(events.nats_client, "get_node_name", lambda: "upstream")
    monkeypatch.setattr(events, "federation_nats_enabled", lambda: True)
    monkeypatch.setattr(events, "federation_feed_include_private", lambda: False)


@pytest.mark.asyncio
async def test_scope_notice_contains_only_identifiers_and_destination_digests(monkeypatch):
    publish = AsyncMock()
    monkeypatch.setattr(events, "_publish_event", publish)
    notice = _notice(content="body", metadata={"label": "value"})
    assert notice == {
        "schema_version": "1", "event_type": "memory.scope_change",
        "event_id": f"federation.memory.scope_change.memory-1.{UPDATED}.team_old",
        "memory_id": "memory-1", "updated": UPDATED, "namespace": OLD, "source_node": "upstream",
        "new_namespace_sha256": hashlib.sha256(NEW.encode()).hexdigest(),
        "new_category_sha256": hashlib.sha256(b"new category").hexdigest(),
    }
    await events.publish_federation_memory_upsert_event(notice)
    publish.assert_awaited_once_with(STATE_SUBJECT, notice, msg_id=notice["event_id"])


def test_scope_notice_id_fits_dispatch_log_and_preserves_distinct_events():
    namespace = "org_acme_engineering_production_共有"
    upsert = {"memory_id": "m" * 64, "updated": UPDATED, "source_node": "upstream",
              "namespace": NEW, "category": "facts"}
    notice = events.federation_memory_scope_change_event(upsert, old_namespace=namespace)
    event_id = notice["event_id"]
    assert notice["namespace"] == namespace
    assert len(event_id.encode("utf-8")) <= 128
    assert event_id == events.federation_memory_scope_change_event(upsert, old_namespace=namespace)["event_id"]
    other = events.federation_memory_scope_change_event(upsert, old_namespace=namespace + "2")
    assert event_id != other["event_id"]
    legacy_id = f"federation.memory.scope_change.{upsert['memory_id']}.{UPDATED}.{events.safe_subject_segment(namespace)}"
    subject = f"{events.FEDERATION_STATE_SUBJECT_PREFIX}.{events.safe_subject_segment(namespace)}"
    assert consumer._event_id({**notice, "event_id": legacy_id}, subject, upsert["memory_id"]) == event_id


@pytest.mark.asyncio
@pytest.mark.parametrize("category_only", [False, True])
@pytest.mark.parametrize(
    ("subjects", "namespaces", "categories", "withdraws"),
    [
        ((consumer.SUBJECT,), None, None, (False, False)),
        ((f"{events.FEDERATION_MEMORY_SUBJECT_PREFIX}.*",), None, None, (False, False)),
        ((OLD_SUBJECT,), None, None, (True, False)),
        ((OLD_SUBJECT, NEW_SUBJECT), None, None, (False, False)),
        ((OLD_SUBJECT, events.federation_memory_subject("team.new")), None, None, (True, False)),
        ((NEW_SUBJECT,), None, ("old category",), (False, False)),
        ((consumer.SUBJECT,), (OLD,), None, (True, False)),
        ((consumer.SUBJECT,), (NEW,), ("old category",), (False, False)),
        ((OLD_SUBJECT, NEW_SUBJECT), (OLD, NEW), ("old category",), (True, True)),
        ((OLD_SUBJECT, NEW_SUBJECT), (OLD, NEW), ("new category",), (False, False)),
        ((OLD_SUBJECT, NEW_SUBJECT), (OLD,), ("new category",), (True, False)),
    ],
)
async def test_notice_withdraws_only_for_old_scope_subscribers(
    subjects, namespaces, categories, withdraws, category_only,
):
    peer = consumer.FederationMemoryPeer("peer", "nats://test", subjects=subjects,
                                         namespace_filter=namespaces, category_filter=categories)
    notice = _notice(namespace=OLD if category_only else NEW)
    store = AsyncMock()
    await consumer.handle_message(None, peer, _msg(STATE_SUBJECT, notice), store_memory=store)
    if withdraws[category_only]:
        store.assert_awaited_once_with(None, peer, {
            "id": "memory-1", "type": "withdrawal", "updated": UPDATED,
            "withdrawn_at": UPDATED, "_peer_name": "peer",
        })
    else:
        store.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("event_type", [None, "memory.unrecognized", {}])
@pytest.mark.parametrize("subject", [OLD_SUBJECT, STATE_SUBJECT])
async def test_unknown_event_types_are_acknowledged_without_storage(monkeypatch, event_type, subject):
    msg = _msg(subject, {"event_type": event_type, "memory_id": "memory-1", "namespace": OLD})
    sub = SimpleNamespace(next_msg=AsyncMock(side_effect=[msg, RuntimeError("subscription ended")]))
    store = AsyncMock()
    monkeypatch.setattr(consumer, "_store_memory_upsert", store)
    with pytest.raises(RuntimeError, match="subscription ended"):
        await consumer._consume_subscription(None, consumer.FederationMemoryPeer("peer", "nats://test"), sub)
    msg.ack.assert_awaited_once()
    store.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("event_type", [{}, {"event_type": "memory.upsert"}])
async def test_direct_upserts_accept_released_payload_shapes(event_type):
    peer = consumer.FederationMemoryPeer("peer", "nats://test")
    store = AsyncMock()
    msg = _msg(OLD_SUBJECT, {"memory_id": "memory-1", "namespace": OLD, "content": "body", **event_type})
    await consumer.handle_message(None, peer, msg, store_memory=store)
    assert store.await_args.args[2]["content"] == "body"


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [{"updated": None}, {"new_namespace_sha256": "incomplete"}])
async def test_scope_notices_require_an_ordered_revision_and_destination_digests(fields):
    peer = consumer.FederationMemoryPeer("peer", "nats://test")
    store = AsyncMock()
    with pytest.raises(consumer.PoisonMessageError):
        await consumer.handle_message(None, peer, _msg(STATE_SUBJECT, {**_notice(), **fields}), store_memory=store)
    store.assert_not_awaited()


@pytest.mark.asyncio
async def test_state_event_subjects_are_separate_from_release_806_subscriptions(monkeypatch):
    # 8.0.6 parses each delivered memory event as an upsert. Its wildcard
    # and exact namespace subscriptions continue to select upserts only.
    peer = consumer.FederationMemoryPeer("peer", "nats://test")
    publish = AsyncMock()
    monkeypatch.setattr(events, "_publish_event", publish)
    upsert = {"memory_id": "memory-1", "namespace": OLD, "event_type": "memory.upsert"}
    withdrawal = events.federation_memory_withdrawal_event({"id": "memory-1", "updated": UPDATED, "namespace": OLD})
    for event in (upsert, withdrawal, _notice()):
        await events.publish_federation_memory_upsert_event(event)
    subjects = [call.args[0] for call in publish.await_args_list]
    assert subjects == [OLD_SUBJECT, STATE_SUBJECT, STATE_SUBJECT]
    assert [subject for subject in subjects if subject.startswith(events.FEDERATION_MEMORY_SUBJECT_PREFIX)] == [OLD_SUBJECT]
    store = AsyncMock()
    with pytest.raises(consumer.PoisonMessageError, match="unexpected subject"):
        await consumer.handle_message(None, peer, _msg(OLD_SUBJECT, withdrawal), store_memory=store)
    await consumer.handle_message(None, peer, _msg(STATE_SUBJECT, withdrawal), store_memory=store)
    assert store.await_args.args[2]["type"] == "withdrawal"


@pytest.mark.asyncio
@pytest.mark.parametrize("queue_group", ["", "receivers"])
@pytest.mark.parametrize("has_state_subject", [True, False])
async def test_direct_state_subscriptions_keep_upsert_durables(caplog, queue_group, has_state_subject):
    subjects = ["mnemos.federation.>" if has_state_subject else consumer.SUBJECT]
    subscribe = AsyncMock()
    js = SimpleNamespace(subscribe=subscribe, stream_info=AsyncMock(return_value=SimpleNamespace(
        config=SimpleNamespace(subjects=subjects),
    )))
    peer = consumer.FederationMemoryPeer("peer", "nats://test", subjects=(consumer.SUBJECT, OLD_SUBJECT))
    subscriptions = [await consumer._subscribe(js, peer, subject, queue_group=queue_group) for subject in peer.subjects]
    await consumer._subscribe_state(js, peer, subscriptions, queue_group=queue_group)
    calls = subscribe.await_args_list
    assert calls[0].args == (consumer.SUBJECT,)
    if not queue_group:
        assert calls[0].kwargs["durable"] == "mnemos_federation_memory_upsert_peer_mnemos_federation_memory"
    if not has_state_subject:
        assert len(subscriptions) == 2
        assert "Upsert subscriptions remain active" in caplog.text
        return
    assert [call.args[0] for call in calls[2:]] == [client.FEDERATION_STATE_SUBJECT, STATE_SUBJECT]
    assert len({call.kwargs["durable"] for call in calls}) == 4
    if queue_group:
        assert [call.kwargs["queue"] for call in calls] == [call.kwargs["durable"] for call in calls]


@pytest.mark.asyncio
@pytest.mark.parametrize(("suffix", "subscribes"), [(">", True), ("*", True), ("team_other", False)])
async def test_state_filters_overlap_a_namespace_scoped_stream(suffix, subscribes):
    js = SimpleNamespace(subscribe=AsyncMock(), stream_info=AsyncMock(return_value=SimpleNamespace(
        config=SimpleNamespace(subjects=[OLD_SUBJECT, STATE_SUBJECT]),
    )))
    peer = consumer.FederationMemoryPeer(
        "peer", "nats://test", subjects=(f"{events.FEDERATION_MEMORY_SUBJECT_PREFIX}.{suffix}",),
        namespace_filter=(OLD,),
    )
    subscriptions = []
    await consumer._subscribe_state(js, peer, subscriptions, queue_group="")
    if subscribes:
        assert subscriptions == [js.subscribe.return_value]
        assert js.subscribe.await_args.args == (f"{events.FEDERATION_STATE_SUBJECT_PREFIX}.{suffix}",)
    else:
        assert not subscriptions
        js.subscribe.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("can_update", [True, False])
@pytest.mark.parametrize("memory_subject, state_subject", [(consumer.SUBJECT, client.FEDERATION_STATE_SUBJECT),
                                                            (OLD_SUBJECT, STATE_SUBJECT)])
async def test_stream_startup_extends_a_running_memory_only_stream(caplog, can_update, memory_subject, state_subject):
    pytest.importorskip("nats")
    running = SimpleNamespace(subjects=[memory_subject], max_bytes=1024**3, max_age=172800)
    updated = []

    async def add_stream(config):
        if config.name == consumer.STREAM:
            raise RuntimeError("stream name already in use")

    async def update_stream(config):
        if not can_update:
            raise RuntimeError("stream update permission required")
        updated.append((config.subjects, config.max_bytes, config.max_age))

    js = SimpleNamespace(add_stream=add_stream, update_stream=update_stream,
                         stream_info=AsyncMock(return_value=SimpleNamespace(config=running)))
    assert await client.ensure_streams(js)
    if can_update:
        assert updated == [([memory_subject, state_subject], 1024**3, 172800)]
    else:
        assert "Federation upserts remain enabled" in caplog.text


@pytest.mark.asyncio
async def test_publisher_keeps_upserts_when_state_subject_is_unavailable(monkeypatch, caplog):
    delivered = []

    async def publish(subject, body, headers):
        if subject == STATE_SUBJECT:
            raise RuntimeError("no response from stream")
        delivered.append((subject, json.loads(body), headers))
        return SimpleNamespace(seq=1, stream=client.FEDERATION_STREAM)

    monkeypatch.setattr(client, "_jetstream", SimpleNamespace(publish=publish))
    await events.publish_federation_memory_upsert_event(_notice())
    upsert = {"event_type": "memory.upsert", "memory_id": "memory-1", "namespace": NEW}
    await events.publish_federation_memory_upsert_event(upsert)
    assert delivered == [(NEW_SUBJECT, upsert, {"Nats-Msg-Id": "memory-1"})]
    assert "federation state subject" in caplog.text and "no response from stream" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("transition", ["moved", "same", "inserted"])
async def test_transaction_coalesces_scope_changes_from_initial_to_final(monkeypatch, transition):
    from mnemos.persistence import postgres

    current = {"id": "memory-1", "namespace": OLD, "category": "old category", "permission_mode": 644,
               "content": "body", "updated": datetime.fromisoformat(UPDATED.replace("Z", "+00:00"))}
    commit = AsyncMock()
    conn = SimpleNamespace(fetchrow=AsyncMock(side_effect=lambda *_: dict(current)))
    tx = postgres.PostgresTransaction(conn, SimpleNamespace(commit=commit))
    publish = AsyncMock(side_effect=lambda _: commit.assert_awaited_once())
    monkeypatch.setattr(events, "publish_federation_memory_upsert_event", publish)

    if transition == "inserted":
        tx.note_federation_insert(current["id"])
    for namespace, category in (("intermediate", "temporary"),
                                (OLD, "old category") if transition == "same" else (NEW, "new category")):
        await tx.track_federation_memory_changes([current["id"]])
        current.update(namespace=namespace, category=category, updated=current["updated"] + timedelta(microseconds=1))
    publish.assert_not_awaited()
    await tx.commit()
    sent = [call.args[0] for call in publish.await_args_list]
    assert sent[0]["event_type"] == events.FEDERATION_UPSERT_EVENT
    if transition == "moved":
        assert sent[1:] == [_notice(updated=sent[0]["updated"])]
    else:
        assert len(sent) == 1
