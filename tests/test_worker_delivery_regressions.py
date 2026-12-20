import asyncio
import json
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from mnemos.core import lifecycle
from mnemos.core.config import _FederationNatsPeerSettings
from mnemos.webhooks import sender
from mnemos.webhooks.types import _PostHeaderDeliveryResult
from mnemos.workers import audit_sealer, retention
from mnemos.workers import webhooks_dispatch_nats_consumer as dispatch
from mnemos.workers.federation_memory_nats_consumer import configured_peers


@pytest.mark.asyncio
async def test_standalone_delivery_uses_backend(monkeypatch):
    monkeypatch.setattr(lifecycle, "_persistence_backend", None)
    repo = AsyncMock()
    repo.claim_delivery.return_value = SimpleNamespace(
        delivery=SimpleNamespace(id="d"), lease_expires_at=None, claim_db_now=None
    )
    repo.finalize_delivery.return_value = SimpleNamespace(applied=True)
    backend = SimpleNamespace(supports_webhooks=True, transactional=nullcontext, webhooks=repo)
    result = _PostHeaderDeliveryResult(succeeded=True, delivery_id="d")
    monkeypatch.setattr(sender, "_send_claimed_delivery", AsyncMock(return_value=result))
    monkeypatch.setattr(sender, "_capture_response_body_for_audit", AsyncMock(return_value="ok"))
    assert await dispatch._attempt_delivery("d", backend=backend)
    repo.claim_delivery.assert_awaited_once()
    repo.finalize_delivery.assert_awaited_once()
    assert repo.claim_delivery.call_args.kwargs["lease_token"] == repo.finalize_delivery.call_args.kwargs["lease_token"]
    repo.store_delivery_response_body.assert_awaited_once_with(None, delivery_id="d", response_body="ok")


@pytest.mark.asyncio
async def test_dispatch_at_capacity_runs_inline(monkeypatch):
    monkeypatch.setattr(lifecycle, "_MAX_PENDING_DELIVERIES", 0)
    monkeypatch.setattr(dispatch, "get_node_name", lambda: "local")
    payload = dict(event_id="e", delivery_id="d", event_type="t", payload_hash="h", outbox_table="webhook_deliveries")
    order = []

    async def attempt(delivery_id, *, backend):
        order.append(("attempt", delivery_id, backend))
        return True

    async def ack():
        order.append(("ack",))

    msg = SimpleNamespace(data=json.dumps(payload), ack=ack)
    sub = SimpleNamespace(next_msg=AsyncMock(side_effect=[msg, asyncio.CancelledError]))
    monkeypatch.setattr(dispatch, "_record_dispatch_once", AsyncMock(return_value=True))
    monkeypatch.setattr(dispatch, "_attempt_delivery", attempt)
    with pytest.raises(asyncio.CancelledError):
        await dispatch._consume_subscription("backend", sub)
    assert order == [("attempt", "d", "backend"), ("ack",)]


@pytest.mark.asyncio
async def test_dispatch_validation_reports_only_field_names():
    msg = SimpleNamespace(data=json.dumps({"event_id": "sample", "outbox_table": "other"}))
    with pytest.raises(dispatch.PoisonMessageError) as error:
        await dispatch.handle_message(None, msg)
    assert str(error.value) == "invalid required fields: delivery_id, event_type, payload_hash, outbox_table"


def test_peer_diagnostic_names_missing_fields(caplog):
    peer = _FederationNatsPeerSettings(name=" ", nats_url="url", nats_token="sample", auth_token="sample")
    settings = SimpleNamespace(federation=SimpleNamespace(nats_peers=[peer]))
    assert configured_peers(settings) == []
    assert "peer 0 missing name" in caplog.text
    assert "sample" not in caplog.text
    assert "sample" not in repr(peer)


@pytest.mark.asyncio
async def test_sealer_close_reports_completed_error(monkeypatch):
    monkeypatch.setattr(audit_sealer, "load_root_keypair", lambda: (None, None))
    sealer = audit_sealer.AuditSealer(SimpleNamespace(audit_chain=object()))
    monkeypatch.setattr(sealer, "run_forever", AsyncMock(side_effect=RuntimeError("stopped")))
    task = sealer.run()
    await asyncio.wait([task])
    with pytest.raises(RuntimeError, match="stopped"):
        await sealer.aclose()


@pytest.mark.asyncio
async def test_retention_continues_after_policy_error(monkeypatch):
    monkeypatch.setattr(retention, "retention_enabled", lambda: True)
    stop = asyncio.Event()
    repo = AsyncMock()

    async def first(*args):
        stop.set()
        raise RuntimeError

    repo.retain_federation_sync_log.side_effect = first
    await retention.retention_worker(SimpleNamespace(_retention=repo), stop_event=stop)
    repo.retain_webhook_deliveries.assert_awaited_once()
    repo.retain_nats_dispatch_log.assert_awaited_once()
    repo.retain_mcp_oauth_tokens.assert_awaited_once()
    repo.retain_agent_identity_nonces.assert_awaited_once()
