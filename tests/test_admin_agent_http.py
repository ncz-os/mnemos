"""HTTP-level tests for the agent admin routes (V8-O08 J7).

These drive the real router through a ``TestClient`` with the auth
dependency overridden, so the ``Depends`` chain on each route is the code
under test (the direct-call tests in ``test_admin_agent_routes.py`` skip it).
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from mnemos.agent_identity.crypto import build_enrollment_proof, build_rotation_proof, public_key_bytes
from mnemos.api import dependencies
from mnemos.api.routes import admin_agents
from mnemos.api.routes.admin_agents import AgentEnrollRequest, AgentRotateRequest, enroll_agent, rotate_agent
from mnemos.core.auth_context import UserContext
from mnemos.persistence.agent_identity_memory import InMemoryAgentIdentityRepository
from tests.test_admin_agent_routes import (
    AUDIENCE,
    FakeBackend,
    FakeIdentities,
    _enroll_request,
    _fresh_pair,
    _now,
    _rotate_request,
    _wire,
)

AGENT = "agent-alpha-01"


def _context(role: str = "root", agent_id: str | None = None) -> UserContext:
    return UserContext(
        user_id="root-user",
        group_ids=[],
        role=role,
        namespace="default",
        authenticated=True,
        agent_id=agent_id,
    )


def _client(monkeypatch: pytest.MonkeyPatch, backend: FakeBackend, context: UserContext) -> TestClient:
    monkeypatch.setattr(admin_agents, "backend_or_503", lambda: backend)
    monkeypatch.setattr(admin_agents, "require_oauth_backend", lambda: backend)
    monkeypatch.setattr(admin_agents, "require_write_allowed", lambda: None)
    monkeypatch.setattr(admin_agents, "_audience", lambda: AUDIENCE)
    app = FastAPI()
    app.include_router(admin_agents.router)
    app.dependency_overrides[dependencies.get_current_user] = lambda: context
    return TestClient(app)


def _calls(client: TestClient, request_body: dict, rotate_body: dict) -> list:
    """One request per route, in a fixed order."""
    return [
        client.post("/admin/agents", json=request_body),
        client.get("/admin/agents", params={"user_id": "alice"}),
        client.delete(f"/admin/agents/{AGENT}"),
        client.put(f"/admin/agents/{AGENT}", json=rotate_body),
    ]


def _bodies() -> tuple[dict, dict]:
    generated, public = _fresh_pair()
    enroll = _enroll_request(AGENT, "alice", generated, public).model_dump()
    rotate = _rotate_request(generated, AGENT, public).model_dump()
    return enroll, rotate


def test_root_bearer_is_allowed_on_every_route(monkeypatch: pytest.MonkeyPatch) -> None:
    repo = InMemoryAgentIdentityRepository()
    client = _client(monkeypatch, FakeBackend(repo, ("alice",)), _context())
    generated, public = _fresh_pair()
    created = client.post("/admin/agents", json=_enroll_request(AGENT, "alice", generated, public).model_dump())
    assert created.status_code == 201
    assert client.get("/admin/agents", params={"user_id": "alice"}).status_code == 200
    fresh_generated, fresh_public = _fresh_pair()
    rotated = client.put(
        f"/admin/agents/{AGENT}",
        json=_rotate_request(fresh_generated, AGENT, fresh_public, version=1).model_dump(),
    )
    assert rotated.status_code == 200
    assert client.delete(f"/admin/agents/{AGENT}").status_code == 204


def test_agent_authenticated_root_is_refused_on_every_route(monkeypatch: pytest.MonkeyPatch) -> None:
    identities = FakeIdentities()
    client = _client(monkeypatch, FakeBackend(identities, ("alice",)), _context(agent_id=AGENT))
    enroll, rotate = _bodies()
    responses = _calls(client, enroll, rotate)
    assert [r.status_code for r in responses] == [403, 403, 403, 403]
    details = {r.json()["detail"] for r in responses}
    assert len(details) == 1, "one fixed message on every route"
    detail = details.pop()
    assert AGENT not in detail and "alice" not in detail and "root-user" not in detail
    assert identities.calls == [], "nothing reaches storage for a refused caller"


def test_non_root_is_refused_on_every_route(monkeypatch: pytest.MonkeyPatch) -> None:
    for role in ("user", "operator", "monitor"):
        identities = FakeIdentities()
        client = _client(monkeypatch, FakeBackend(identities, ("alice",)), _context(role=role))
        enroll, rotate = _bodies()
        responses = _calls(client, enroll, rotate)
        assert [r.status_code for r in responses] == [403, 403, 403, 403], role
        assert identities.calls == [], role


def test_agent_attached_non_root_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    identities = FakeIdentities()
    client = _client(monkeypatch, FakeBackend(identities, ("alice",)), _context(role="user", agent_id=AGENT))
    enroll, rotate = _bodies()
    assert [r.status_code for r in _calls(client, enroll, rotate)] == [403, 403, 403, 403]
    assert identities.calls == []


def test_every_route_declares_the_agent_refusing_root_gate() -> None:
    for route in admin_agents.router.routes:
        dependant = getattr(route, "dependant", None)
        assert dependant is not None
        names = [d.call.__name__ for d in dependant.dependencies if d.call is not None]
        assert "require_root_without_agent" in names, f"{route.path} must refuse agent-authenticated callers"


def test_router_is_mounted_on_the_application() -> None:
    from mnemos.api.main import app

    mounted = {(method.upper(), path) for path, item in app.openapi()["paths"].items() for method in item}
    for method, path in (
        ("POST", "/admin/agents"),
        ("GET", "/admin/agents"),
        ("DELETE", "/admin/agents/{agent_id}"),
        ("PUT", "/admin/agents/{agent_id}"),
    ):
        assert (method, path) in mounted, f"{method} {path} is not mounted"


@pytest.mark.asyncio
async def test_stale_enrollment_timestamp_is_refused_by_the_real_window(fake_window_world) -> None:
    identities, invoke = fake_window_world
    generated, public = _fresh_pair()
    stale = _now() - 10 * 24 * 3600
    proof = build_enrollment_proof(
        agent_id=AGENT,
        user_id="alice",
        public_key=public,
        audience=AUDIENCE,
        timestamp=stale,
        private_key=generated,
    )
    request = AgentEnrollRequest(
        agent_id=AGENT,
        user_id="alice",
        public_key=_wire(public),
        proof=proof,
        timestamp=stale,
    )
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(request, user=invoke)
    assert exc.value.status_code == 400
    assert exc.value.detail == "agent enrollment failed"
    assert identities.calls == []


@pytest.mark.asyncio
async def test_future_and_stale_rotation_timestamps_are_refused_by_the_real_window(fake_window_world) -> None:
    identities, invoke = fake_window_world
    generated, _ = _fresh_pair()
    public = public_key_bytes(generated)
    for offset in (-10 * 24 * 3600, 10 * 24 * 3600):
        stamp = _now() + offset
        proof = build_rotation_proof(
            agent_id=AGENT,
            public_key=public,
            audience=AUDIENCE,
            timestamp=stamp,
            private_key=generated,
            expected_key_version=1,
        )
        request = AgentRotateRequest(
            public_key=_wire(public),
            proof=proof,
            timestamp=stamp,
            expected_key_version=1,
        )
        with pytest.raises(HTTPException) as exc:
            await rotate_agent(AGENT, request, user=invoke)
        assert exc.value.status_code == 400, offset
        assert exc.value.detail == "agent rotation failed"
    assert identities.calls == []


@pytest.fixture
def fake_window_world(monkeypatch: pytest.MonkeyPatch):
    from types import SimpleNamespace

    identities = FakeIdentities()
    backend = FakeBackend(identities, ("alice",))
    monkeypatch.setattr(admin_agents, "backend_or_503", lambda: backend)
    monkeypatch.setattr(admin_agents, "require_oauth_backend", lambda: backend)
    monkeypatch.setattr(admin_agents, "require_write_allowed", lambda: None)
    monkeypatch.setattr(admin_agents, "_audience", lambda: AUDIENCE)
    return identities, SimpleNamespace(user_id="root", role="root")


@pytest.mark.asyncio
async def test_enrollment_timestamp_is_checked_after_canonical_normalization(
    fake_window_world, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The skew window is evaluated on the canonical instant, not the raw value.

    ``canonical_timestamp`` normalizes the timestamp the proof is verified
    against, so the window check must see the same normalized value — a
    timestamp canonicalization rejects is a uniform 400, never a 500.
    """
    identities, invoke = fake_window_world
    generated, public = _fresh_pair()
    huge = 10**25  # more digits than canonical_timestamp accepts
    request = AgentEnrollRequest(
        agent_id=AGENT,
        user_id="alice",
        public_key=_wire(public),
        proof="AAAA",
        timestamp=huge,
    )
    # Record what instant the window check is asked about.
    seen: list[int] = []
    real_window = admin_agents._proof_window_ok

    def _spy(ts: int) -> bool:
        seen.append(ts)
        return real_window(ts)

    monkeypatch.setattr(admin_agents, "_proof_window_ok", _spy)
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(request, user=invoke)
    assert exc.value.status_code == 400
    assert exc.value.detail == "agent enrollment failed"
    assert identities.calls == []
    # The window check either never runs (canonicalization refused first)
    # or sees the normalized value — never the raw oversized int.
    assert all(ts != huge for ts in seen)
