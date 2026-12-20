"""SQLite outbox delivery through the normal webhook sender."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest


@pytest.mark.asyncio
async def test_committed_sqlite_outbox_is_sent_and_finalized(tmp_path, monkeypatch) -> None:
    from mnemos.core import lifecycle
    from mnemos.core.net_validation import ValidatedWebhookURL
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.webhooks.dispatcher import dispatch
    from mnemos.webhooks.sender import _attempt_delivery

    received: list[tuple[dict[str, str], bytes]] = []
    response_sent = asyncio.Event()

    async def handle_request(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        request = await reader.readuntil(b"\r\n\r\n")
        headers = {}
        for line in request.decode("latin-1").split("\r\n")[1:]:
            if not line:
                break
            name, value = line.split(":", 1)
            headers[name.lower()] = value.strip()
        body = await reader.readexactly(int(headers["content-length"]))
        received.append((headers, body))
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        await writer.drain()
        writer.close()
        await writer.wait_closed()
        response_sent.set()

    server = await asyncio.start_server(handle_request, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    monkeypatch.setattr(
        "mnemos.webhooks.validation.validate_webhook_url",
        lambda url: asyncio.sleep(
            0,
            result=ValidatedWebhookURL(url, "delivery.test", port, "127.0.0.1"),
        ),
    )
    backend = SqliteBackend(tmp_path / "delivery.sqlite", SimpleNamespace())
    await backend.open()
    scheduled = []
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend)
    monkeypatch.setattr(lifecycle, "_pool", None)
    monkeypatch.setattr(lifecycle, "_schedule_delivery_attempt", scheduled.append)
    try:
        event_type = f"delivery.test.{uuid4().hex}"
        async with backend.transactional() as tx:
            subscription = await backend.webhooks.create_subscription(
                tx,
                subscription_id=str(uuid4()),
                url=f"http://delivery.test:{port}/hook",
                events=(event_type,),
                secret=uuid4().hex,
                description=None,
                owner_id="test-owner",
                namespace="default",
            )
        delivery_ids = await dispatch(event_type, {"value": "committed"})
        assert len(delivery_ids) == 1
        assert len(scheduled) == 1
        scheduled.pop().close()

        assert await _attempt_delivery(delivery_ids[0]) is True
        await asyncio.wait_for(response_sent.wait(), timeout=3)
        assert len(received) == 1
        headers, body = received[0]
        assert headers["x-mnemos-event"] == event_type
        assert headers["x-mnemos-delivery-id"] == delivery_ids[0]
        assert json.loads(body)["data"] == {"value": "committed"}

        async with backend.transactional() as tx:
            deliveries = await backend.webhooks.fetch_deliveries(tx, subscription.id)
        assert len(deliveries) == 1
        assert deliveries[0]["status"] == "succeeded"
    finally:
        for task in scheduled:
            task.close()
        await backend.close()
        server.close()
        await server.wait_closed()
