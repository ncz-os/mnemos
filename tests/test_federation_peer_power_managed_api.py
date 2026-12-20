"""``power_managed`` is settable through the peer API (review round 2, finding 4).

The repository layer has accepted the kwarg on all six engines since
migration 0081, and the dashboard projects it — but until this fix the
request models and the route whitelist did not carry it, so the only way
to mark a peer power-managed was a direct DB write or a repo-level call.

These tests pin the API contract against a real SQLite backend behind the
real routes (the same rig ``test_federation_peer_clear_filters_ng2mn017.py``
uses):

* ``POST /v1/federation/peers`` accepts ``power_managed`` and stores it;
* the default stays ``false`` for callers that do not set it;
* ``PATCH /v1/federation/peers/{id}`` sets and clears it;
* a null value stays a 422 (the flag is never silently wiped);
* the flag changes wording only — a power-managed, unreachable peer is
  ``sleeping``, and the fault surface (``error_count``) is untouched.
"""

from __future__ import annotations

from types import SimpleNamespace

import httpx
import pytest
import pytest_asyncio
from fastapi import FastAPI

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.routes.federation import router as federation_router


@pytest_asyncio.fixture
async def peer_client(tmp_path, monkeypatch):
    """Real SQLite backend behind the real federation routes; http URLs allowed."""
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.setenv("FEDERATION_ALLOW_INSECURE", "true")
    monkeypatch.setenv("FEDERATION_ALLOW_PRIVATE", "true")
    from mnemos.api import persistence_helpers
    from mnemos.core import config, net_validation
    from mnemos.persistence.sqlite import SqliteBackend

    monkeypatch.setattr(config, "_settings", None)

    # The peer-registration SSRF guard resolves the base_url host; this rig
    # never contacts a peer, so resolve every host to a TEST-NET-1 address
    # (public, never private, never metadata) instead of touching DNS.
    async def _resolve_test_net(_host):
        return ["192.0.2.67"]

    monkeypatch.setattr(net_validation, "_resolve_addrs", _resolve_test_net)

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    backend = SqliteBackend(tmp_path / "fed-power-managed.db", settings)
    await backend.open()

    app = FastAPI()
    app.include_router(federation_router)

    async def _current_user():
        return UserContext(user_id="root", group_ids=[], role="root", namespace="root-ns", authenticated=True)

    app.dependency_overrides[get_current_user] = _current_user

    real = persistence_helpers.backend_or_503
    monkeypatch.setattr(persistence_helpers, "backend_or_503", lambda *a, **k: backend)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            yield client, backend
    finally:
        monkeypatch.setattr(persistence_helpers, "backend_or_503", real)
        await backend.close()


def _peer_body(**overrides):
    body = {
        "name": "sleepyhost",
        "base_url": "http://192.0.2.67:5002",
        "auth_token": "token-abc",
        "enabled": True,
        "sync_interval_secs": 300,
        "compat_mode": "permissive",
    }
    body.update(overrides)
    return body


@pytest.mark.asyncio
async def test_post_accepts_power_managed_and_stores_it(peer_client):
    client, backend = peer_client

    resp = await client.post("/v1/federation/peers", json=_peer_body(power_managed=True))
    assert resp.status_code == 201, resp.text
    peer = resp.json()
    assert peer["power_managed"] is True
    assert peer["name"] == "sleepyhost"

    async with backend.transactional() as tx:
        row = await backend.federation.get_peer(tx, peer["id"])
    assert bool(row["power_managed"]) is True


@pytest.mark.asyncio
async def test_post_defaults_power_managed_to_false(peer_client):
    """A caller that does not set the flag gets the previous behaviour."""
    client, _backend = peer_client

    resp = await client.post("/v1/federation/peers", json=_peer_body())
    assert resp.status_code == 201, resp.text
    assert resp.json()["power_managed"] is False


@pytest.mark.asyncio
async def test_patch_sets_and_clears_power_managed(peer_client):
    client, backend = peer_client

    resp = await client.post("/v1/federation/peers", json=_peer_body())
    assert resp.status_code == 201, resp.text
    peer_id = resp.json()["id"]

    resp = await client.patch(f"/v1/federation/peers/{peer_id}", json={"power_managed": True})
    assert resp.status_code == 200, resp.text
    assert resp.json()["power_managed"] is True

    async with backend.transactional() as tx:
        row = await backend.federation.get_peer(tx, peer_id)
    assert bool(row["power_managed"]) is True

    resp = await client.patch(f"/v1/federation/peers/{peer_id}", json={"power_managed": False})
    assert resp.status_code == 200, resp.text
    assert resp.json()["power_managed"] is False

    async with backend.transactional() as tx:
        row = await backend.federation.get_peer(tx, peer_id)
    assert bool(row["power_managed"]) is False


@pytest.mark.asyncio
async def test_patch_null_power_managed_stays_422(peer_client):
    """The flag is a required-shaped boolean: an explicit null is a 422."""
    client, _backend = peer_client

    resp = await client.post("/v1/federation/peers", json=_peer_body(power_managed=True))
    assert resp.status_code == 201, resp.text
    peer_id = resp.json()["id"]

    resp = await client.patch(f"/v1/federation/peers/{peer_id}", json={"power_managed": None})
    assert resp.status_code == 422, resp.text
    assert "cannot clear required fields" in resp.text


@pytest.mark.asyncio
async def test_power_managed_changes_wording_not_the_fault_surface(peer_client):
    """A power-managed, unreachable peer reads ``sleeping`` and never inflates
    ``error_count`` — the flag is wording/level only (docs/federation-sleeping-peers.md).
    """
    client, backend = peer_client

    resp = await client.post(
        "/v1/federation/peers",
        json=_peer_body(name="asleephost", power_managed=True),
    )
    assert resp.status_code == 201, resp.text
    peer_id = resp.json()["id"]

    # Simulate the reachability sample an unreachable pass records: the fault
    # surface stays empty, the sleeping state appears.
    async with backend.transactional() as tx:
        await backend.federation.record_unreachable_peer(
            tx,
            peer_id,
            reason="connect refused",
        )

    resp = await client.get("/v1/federation/status")
    assert resp.status_code == 200, resp.text
    status = resp.json()
    assert status["sleeping_count"] == 1
    assert status["error_count"] == 0
    peer = next(p for p in status["peers"] if p["id"] == peer_id)
    assert peer["status"] == "sleeping"
    assert peer["power_managed"] is True
    assert peer["last_unreachable_reason"] == "connect refused"
