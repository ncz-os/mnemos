"""Stdio-bridge signing tests (V8-O08 J8).

The MCP stdio bridge calls the REST backend through
``mnemos.mcp.tools._runtime``. When the operator enrolls the bridge
(``MNEMOS_AGENT_ID`` plus the key file named by ``MNEMOS_AGENT_KEY_FILE``)
and the feature flag is on, every REST leg carries an ``Agent``-scheme
credential signed with the enrolled key; otherwise the bridge keeps its
bearer-token headers.

Every key pair is generated at runtime; nothing here assigns a fixed value
to a name that holds key material.
"""

from __future__ import annotations

import asyncio
import base64
import json
import secrets
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.agent_identity import keyfile
from mnemos.agent_identity.crypto import (
    build_signed_request,
    public_key_bytes,
    verify_request,
)
from mnemos.mcp.tools import _runtime


def _install_settings(monkeypatch, *, enabled: bool):
    settings = SimpleNamespace(
        server=SimpleNamespace(base="http://localhost:5002", api_key=""),
        auth=SimpleNamespace(agent_identity_enabled=enabled, agent_audience="mnemos"),
    )
    monkeypatch.setattr(_runtime.get_settings, "__wrapped__", None, raising=False)
    monkeypatch.setattr(_runtime, "get_settings", lambda: settings)
    return settings


def _enroll_bridge(monkeypatch, tmp_path):
    key = Ed25519PrivateKey.generate()
    target = tmp_path / "bridge.key"
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(target))
    monkeypatch.setenv(keyfile.AGENT_ID_ENV_VAR, "agent-bridge-01")
    keyfile.save_private_key(key, target)
    return key


def test_no_signing_without_an_enrolled_id(monkeypatch, tmp_path):
    _install_settings(monkeypatch, enabled=True)
    monkeypatch.delenv(keyfile.AGENT_ID_ENV_VAR, raising=False)
    _ = tmp_path
    assert _runtime._agent_signing_headers(method="GET", path="/v1/memories", query="") is None
    headers = _runtime._signed_backend_headers(method="GET", path="/v1/memories")
    assert "Authorization" not in headers or headers["Authorization"].startswith("Bearer")


def test_flag_off_keeps_bearer_headers(monkeypatch, tmp_path):
    _install_settings(monkeypatch, enabled=False)
    key = _enroll_bridge(monkeypatch, tmp_path)
    _ = key
    assert _runtime._agent_signing_headers(method="GET", path="/v1/memories", query="") is None


def test_enrolled_bridge_signs_every_rest_leg(monkeypatch, tmp_path):
    _install_settings(monkeypatch, enabled=True)
    key = _enroll_bridge(monkeypatch, tmp_path)

    seen: dict[str, dict] = {}

    class FakeResponse:
        content = b"{}"
        status_code = 200

        def raise_for_status(self):
            return None

        def json(self):
            return {}

    class FakeClient:
        async def get(self, url, headers=None, **kwargs):
            seen["get"] = {"url": url, "headers": dict(headers or {})}
            return FakeResponse()

        async def post(self, url, content=None, headers=None, **kwargs):
            seen["post"] = {"url": url, "content": content, "headers": dict(headers or {})}
            return FakeResponse()

        async def patch(self, url, content=None, headers=None, **kwargs):
            seen["patch"] = {"url": url, "content": content, "headers": dict(headers or {})}
            return FakeResponse()

        async def delete(self, url, headers=None, **kwargs):
            seen["delete"] = {"url": url, "headers": dict(headers or {})}
            return FakeResponse()

    async def fake_client():
        return FakeClient()

    monkeypatch.setattr(_runtime, "_get_rest_client", fake_client)
    asyncio.run(_runtime._rest_get("/v1/memories", params={"owner": "alice"}))
    asyncio.run(_runtime._rest_post("/v1/memories", {"text": "hello"}))
    asyncio.run(_runtime._rest_post("/v1/memories/x", {"text": "hi"}, method="PATCH"))
    asyncio.run(_runtime._rest_delete("/v1/memories/x"))

    for name, entry in seen.items():
        auth = entry["headers"].get("Authorization", "")
        assert auth.startswith("Agent agent-bridge-01:"), name
        assert "X-MNEMOS-Timestamp" in entry["headers"]
        assert "X-MNEMOS-Nonce" in entry["headers"]
        assert "Bearer" not in auth

    # The GET signature binds the exact query string sent.
    _, _, credential = seen["get"]["headers"]["Authorization"].partition(" ")
    _, _, encoded = credential.partition(":")
    signature = base64.urlsafe_b64decode(encoded + "==")
    signed = build_signed_request(
        agent_id="agent-bridge-01",
        audience="mnemos",
        method="GET",
        path="/v1/memories",
        query="owner=alice",
        timestamp=seen["get"]["headers"]["X-MNEMOS-Timestamp"],
        nonce=seen["get"]["headers"]["X-MNEMOS-Nonce"],
    )
    assert verify_request(signed, signature, public_key_bytes(key))

    # The POST signature binds the exact body bytes sent.
    _, _, credential = seen["post"]["headers"]["Authorization"].partition(" ")
    _, _, encoded = credential.partition(":")
    signature = base64.urlsafe_b64decode(encoded + "==")
    body = seen["post"]["content"]
    assert json.loads(body) == {"text": "hello"}
    signed = build_signed_request(
        agent_id="agent-bridge-01",
        audience="mnemos",
        method="POST",
        path="/v1/memories",
        body=body,
        timestamp=seen["post"]["headers"]["X-MNEMOS-Timestamp"],
        nonce=seen["post"]["headers"]["X-MNEMOS-Nonce"],
    )
    assert verify_request(signed, signature, public_key_bytes(key))

    # The PATCH leg signs PATCH, not POST.
    _, _, credential = seen["patch"]["headers"]["Authorization"].partition(" ")
    _, _, encoded = credential.partition(":")
    signature = base64.urlsafe_b64decode(encoded + "==")
    signed = build_signed_request(
        agent_id="agent-bridge-01",
        audience="mnemos",
        method="PATCH",
        path="/v1/memories/x",
        body=seen["patch"]["content"],
        timestamp=seen["patch"]["headers"]["X-MNEMOS-Timestamp"],
        nonce=seen["patch"]["headers"]["X-MNEMOS-Nonce"],
    )
    assert verify_request(signed, signature, public_key_bytes(key))


def test_query_string_is_signed_as_sent(monkeypatch, tmp_path):
    """A reordered proxy query still verifies: signing uses the sent bytes."""
    _install_settings(monkeypatch, enabled=True)
    key = _enroll_bridge(monkeypatch, tmp_path)

    url = _runtime._signed_url("/v1/memories", {"b": "2", "a": "1"})
    raw_query = url.query.decode("ascii")
    headers = _runtime._signed_backend_headers(method="GET", path=url.path, query=raw_query)
    _, _, credential = headers["Authorization"].partition(" ")
    _, _, encoded = credential.partition(":")
    signature = base64.urlsafe_b64decode(encoded + "==")
    # The same parameters in another order canonicalize identically.
    reordered = "&".join(sorted(raw_query.split("&")))
    signed = build_signed_request(
        agent_id="agent-bridge-01",
        audience="mnemos",
        method="GET",
        path="/v1/memories",
        query=reordered,
        timestamp=headers["X-MNEMOS-Timestamp"],
        nonce=headers["X-MNEMOS-Nonce"],
    )
    assert verify_request(signed, signature, public_key_bytes(key))


def test_missing_key_file_is_a_plain_startup_failure(monkeypatch, tmp_path):
    """A configured id with no readable key file fails without detail."""
    _install_settings(monkeypatch, enabled=True)
    monkeypatch.setenv(keyfile.AGENT_ID_ENV_VAR, "agent-bridge-02")
    monkeypatch.setenv(keyfile.KEY_FILE_ENV_VAR, str(tmp_path / "absent.key"))
    with pytest.raises(RuntimeError):
        _runtime._agent_signing_headers(method="GET", path="/v1/memories", query="")


def test_signed_request_stands_alone_without_bearer(monkeypatch, tmp_path):
    """A signed leg carries no bearer credential and no user hint."""
    settings = _install_settings(monkeypatch, enabled=True)
    leftover = secrets.token_urlsafe(18)  # runtime value: a bearer that must not leak into the signed leg
    settings.server.api_key = leftover
    _enroll_bridge(monkeypatch, tmp_path)
    headers = _runtime._signed_backend_headers(method="GET", path="/v1/memories")
    assert "Bearer" not in headers.get("Authorization", "")
    assert all(leftover not in value for value in headers.values())
    assert "X-MNEMOS-User-Id" not in headers
