"""HTTP/SSE edge acceptance tests (V8-O08 J8).

The MCP HTTP/SSE edge (``mnemos.mcp.http.BearerAuthMiddleware``) accepts the
``Agent`` scheme through the merged persistence path when the feature flag is
on, and leaves bearer handling unchanged. A verified request attaches the
enrolled principal as the caller; every refusal is the neutral 401 shape.

Every key pair is generated at runtime; nothing here assigns a fixed value
to a name that holds key material.
"""

from __future__ import annotations

import asyncio
import base64
import importlib
import sqlite3
import sys
import time
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from mnemos.agent_identity.crypto import (
    build_signed_request,
    new_nonce,
    public_key_bytes,
    sign_request,
)
from mnemos.api import agent_auth
from mnemos.core import config

T_CREATED = "2026-01-01T00:00:00.000000Z"


def _headers(key, agent_id, method, path, *, query="", body=b"", audience="mnemos"):
    timestamp = int(time.time())
    nonce = new_nonce()
    signed = build_signed_request(
        agent_id=agent_id,
        audience=audience,
        method=method,
        path=path,
        query=query,
        body=body,
        timestamp=timestamp,
        nonce=nonce,
    )
    encoded = base64.urlsafe_b64encode(sign_request(signed, key)).decode().rstrip("=")
    return {
        "Authorization": f"Agent {agent_id}:{encoded}",
        "X-MNEMOS-Timestamp": str(timestamp),
        "X-MNEMOS-Nonce": nonce,
    }


@pytest.fixture
def edge(monkeypatch, tmp_path):
    """A Starlette app behind a fresh ``BearerAuthMiddleware`` + real backend.

    The ``mnemos.mcp.http`` module computes ``MCP_AUTH_ENABLED`` at import, so
    the fixture sets the environment first and imports it fresh, mirroring
    ``test_mcp_http_auth_toggle.py``.
    """
    monkeypatch.setenv("MNEMOS_PROFILE", "server")
    monkeypatch.setenv("MNEMOS_MCP_AUTH_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_AGENT_IDENTITY_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_MCP_TOKENS", "alice:edge-bearer-token")
    monkeypatch.delenv("MNEMOS_MCP_TOKEN", raising=False)
    monkeypatch.delenv("MNEMOS_AGENT_AUTH_FAILURE_LIMIT", raising=False)
    config._reset_settings_for_tests()
    sys.modules.pop("mnemos.mcp.http", None)
    mcp_http = importlib.import_module("mnemos.mcp.http")

    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    settings = config.get_settings()
    agent_auth.configure_agent_auth(settings.auth)

    db_path = tmp_path / "edge.db"

    async def who(request):
        principal = getattr(request.state, "mnemos_mcp_principal", None)
        context = await mcp_http._resolve_mcp_user_context(request)
        return JSONResponse(
            {
                "user_id": context.user_id,
                "role": context.role,
                "namespace": context.namespace,
                "agent_id": getattr(principal, "agent_id", None),
            }
        )

    async def open_backend():
        backend = SqliteBackend(db_path, provisioned_settings())
        await backend.open()
        return backend

    backend = asyncio.run(open_backend())
    # Serial-only fixture: module reload via sys.modules.pop is not safe
    # under parallel runners; this suite runs serially.
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO users (id, username, role, namespace) VALUES (?, ?, ?, ?)",
            ("alice", "alice", "user", "ns-a"),
        )
        conn.commit()

    async def enroll(agent_id, key):
        async with backend.transactional() as tx:
            await backend.agent_identities.enroll(
                tx,
                agent_id=agent_id,
                user_id="alice",
                public_key=public_key_bytes(key),
                label=None,
                scopes=None,
                created_at=T_CREATED,
                expires_at=None,
                owner_id="alice",
                enrolled_by="root",
                max_active=50,
            )

    app = Starlette(
        routes=[Route("/who", who)],
        middleware=[Middleware(mcp_http.BearerAuthMiddleware)],
    )
    app.state.persistence_backend = backend

    client = TestClient(app, raise_server_exceptions=False)
    yield SimpleNamespace(client=client, backend=backend, enroll=enroll, mcp_http=mcp_http)
    client.close()
    asyncio.run(backend.close())
    agent_auth.configure_agent_auth(SimpleNamespace())
    sys.modules.pop("mnemos.mcp.http", None)
    config._reset_settings_for_tests()


def test_verified_agent_reaches_handler_as_enrolled_principal(edge):
    key = Ed25519PrivateKey.generate()
    asyncio.run(edge.enroll("agent-edge-02", key))
    headers = _headers(key, "agent-edge-02", "GET", "/who")
    response = edge.client.get("/who", headers=headers)
    assert response.status_code == 200, response.text
    assert response.json() == {
        "user_id": "alice",
        "role": "user",
        "namespace": "ns-a",
        "agent_id": "agent-edge-02",
    }


def test_bad_signature_is_the_neutral_401(edge):
    key = Ed25519PrivateKey.generate()
    other = Ed25519PrivateKey.generate()
    asyncio.run(edge.enroll("agent-edge-03", key))
    headers = _headers(other, "agent-edge-03", "GET", "/who")
    response = edge.client.get("/who", headers=headers)
    assert response.status_code == 401
    assert response.json() == {"detail": agent_auth.AGENT_AUTH_FAILED_DETAIL}


def test_unknown_agent_is_the_neutral_401(edge):
    key = Ed25519PrivateKey.generate()
    headers = _headers(key, "agent-edge-04", "GET", "/who")
    response = edge.client.get("/who", headers=headers)
    assert response.status_code == 401
    assert response.json() == {"detail": agent_auth.AGENT_AUTH_FAILED_DETAIL}


def test_bearer_path_is_unchanged_when_flag_on(edge):
    response = edge.client.get("/who", headers={"Authorization": "Bearer wrong"})
    assert response.status_code == 401
    assert response.json() == {"error": "invalid bearer token"}


def test_missing_agent_headers_are_the_neutral_401(edge):
    response = edge.client.get("/who", headers={"Authorization": "Agent agent-edge-07:short"})
    assert response.status_code == 401
    assert response.json() == {"detail": agent_auth.AGENT_AUTH_FAILED_DETAIL}


def test_agent_context_short_circuits_the_bearer_lookup(edge):
    """A pre-resolved agent context needs no REST round-trip."""
    from mnemos.mcp.http import MCPClientPrincipal, MCPUserContext

    async def go():
        request = SimpleNamespace(
            state=SimpleNamespace(
                mnemos_mcp_principal=MCPClientPrincipal(user_id="alice", api_key=None, agent_id="agent-edge-05"),
                mnemos_mcp_principal_id="agent:abc",
                mnemos_mcp_agent_context=MCPUserContext(user_id="alice", role="user", namespace="ns-a"),
            )
        )
        return await edge.mcp_http._resolve_mcp_user_context(request)

    context = asyncio.run(go())
    assert (context.user_id, context.role, context.namespace) == ("alice", "user", "ns-a")


def test_flag_off_agent_scheme_gets_bearer_shape_401(monkeypatch):
    """When the flag is off the Agent scheme is not recognized as one."""
    from mnemos.mcp import http as mcp_http_mod

    monkeypatch.setenv("MNEMOS_PROFILE", "server")
    monkeypatch.setenv("MNEMOS_MCP_AUTH_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_AGENT_IDENTITY_ENABLED", "false")
    monkeypatch.setenv("MNEMOS_MCP_TOKENS", "alice:edge-bearer-token")
    monkeypatch.delenv("MNEMOS_MCP_TOKEN", raising=False)
    config._reset_settings_for_tests()
    agent_auth.configure_agent_auth(config.get_settings().auth)
    # The middleware reads the flag per request, so toggle the module
    # constant directly instead of reloading the module.
    monkeypatch.setattr(mcp_http_mod, "MCP_AUTH_ENABLED", True)
    try:
        app = Starlette(
            routes=[Route("/who", lambda request: JSONResponse({"ok": True}))],
            middleware=[Middleware(mcp_http_mod.BearerAuthMiddleware)],
        )
        client = TestClient(app, raise_server_exceptions=False)
        try:
            key = Ed25519PrivateKey.generate()
            headers = _headers(key, "agent-edge-01", "GET", "/who")
            response = client.get("/who", headers=headers)
            assert response.status_code == 401
            assert response.json() == {"error": "invalid bearer token"}
            bearer = client.get("/who", headers={"Authorization": "Bearer edge-bearer-token"})
            assert bearer.status_code == 200
        finally:
            client.close()
    finally:
        agent_auth.configure_agent_auth(SimpleNamespace())
        config._reset_settings_for_tests()


# ---- standalone entry point: no manual configure call ------------------------


@pytest.fixture
def standalone(monkeypatch, tmp_path):
    """The real standalone MCP HTTP app, started through its own lifespan.

    Nothing here calls ``configure_agent_auth`` or attaches a backend: the
    process env is the only input, exactly as for ``mnemos serve mcp-http``.
    """
    from mnemos.core import lifecycle
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    db_path = tmp_path / "standalone.db"
    monkeypatch.setenv("MNEMOS_PROFILE", "server")
    monkeypatch.setenv("MNEMOS_MCP_AUTH_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_AGENT_IDENTITY_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_MCP_TOKENS", "alice:edge-bearer-token")
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", f"sqlite:///{db_path}")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")  # the seeding backend's width
    # A model of unknown width; the default one cannot produce 8 dimensions.
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "agent-edge-test")
    monkeypatch.delenv("MNEMOS_MCP_TOKEN", raising=False)
    monkeypatch.delenv("MNEMOS_OAUTH_ISSUER", raising=False)
    monkeypatch.delenv("MNEMOS_AGENT_AUTH_FAILURE_LIMIT", raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", None)
    agent_auth.configure_agent_auth(SimpleNamespace())  # a fresh process: feature unconfigured
    config._reset_settings_for_tests()
    sys.modules.pop("mnemos.mcp.http", None)
    mcp_http = importlib.import_module("mnemos.mcp.http")

    async def seed(key):
        backend = SqliteBackend(db_path, provisioned_settings(8))
        await backend.open()
        try:
            with sqlite3.connect(db_path) as conn:
                conn.execute(
                    "INSERT INTO users (id, username, role, namespace) VALUES (?, ?, ?, ?)",
                    ("alice", "alice", "user", "ns-a"),
                )
                conn.commit()
            async with backend.transactional() as tx:
                await backend.agent_identities.enroll(
                    tx,
                    agent_id="agent-standalone-01",
                    user_id="alice",
                    public_key=public_key_bytes(key),
                    label=None,
                    scopes=None,
                    created_at=T_CREATED,
                    expires_at=None,
                    owner_id="alice",
                    enrolled_by="root",
                    max_active=50,
                )
        finally:
            await backend.close()

    key = Ed25519PrivateKey.generate()
    asyncio.run(seed(key))
    yield SimpleNamespace(mcp_http=mcp_http, key=key)
    agent_auth.configure_agent_auth(SimpleNamespace())
    sys.modules.pop("mnemos.mcp.http", None)
    config._reset_settings_for_tests()


_INITIALIZE = (
    b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26",'
    b'"capabilities":{},"clientInfo":{"name":"edge-test","version":"1"}}}'
)
_MCP_JSON = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}


def test_standalone_start_configures_agent_auth_itself(standalone):
    """A signed request is accepted and bad ones are refused, with no manual configure call."""
    assert agent_auth._enabled is False  # nothing configured before the app starts
    with TestClient(standalone.mcp_http.starlette_app, raise_server_exceptions=False) as client:
        assert agent_auth._enabled is True, "the standalone start did not enable signed-request verification"
        good = _headers(standalone.key, "agent-standalone-01", "POST", "/mcp", body=_INITIALIZE)
        accepted = client.post("/mcp", content=_INITIALIZE, headers={**_MCP_JSON, **good})
        assert accepted.status_code == 200, accepted.text

        other = Ed25519PrivateKey.generate()
        forged = _headers(other, "agent-standalone-01", "POST", "/mcp", body=_INITIALIZE)
        unknown = _headers(other, "agent-standalone-99", "POST", "/mcp", body=_INITIALIZE)
        refused = [
            client.post("/mcp", content=_INITIALIZE, headers={**_MCP_JSON, **forged}),
            client.post("/mcp", content=_INITIALIZE, headers={**_MCP_JSON, **unknown}),
            client.post(
                "/mcp", content=_INITIALIZE, headers={**_MCP_JSON, "Authorization": "Agent agent-standalone-01:x"}
            ),
        ]
        assert [r.status_code for r in refused] == [401, 401, 401]
        # Uniform refusal: one body for a forged signature, an unknown id and malformed headers.
        assert len({r.text for r in refused}) == 1
        assert refused[0].json() == {"detail": agent_auth.AGENT_AUTH_FAILED_DETAIL}
    assert agent_auth._enabled is False, "the standalone shutdown must restore the feature-off state"


def test_standalone_start_fails_closed_when_no_backend_can_serve_identities(standalone, monkeypatch, caplog):
    """With the flag on and no usable backend the app refuses to start and says why."""
    from mnemos.core import lifecycle

    async def broken(_settings):
        raise OSError("no database")

    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", broken)
    with caplog.at_level("ERROR"):
        with pytest.raises(RuntimeError, match="agent identity is enabled"):
            with TestClient(standalone.mcp_http.starlette_app, raise_server_exceptions=True):
                pass
    assert "MNEMOS_AGENT_IDENTITY_ENABLED is on" in caplog.text
    assert agent_auth._enabled is False
