"""Connector setup friction fixes on the MCP HTTP edge.

Covers, over the real Starlette routes:

* protected-resource discovery at a path-suffixed URL (RFC 9728), including
  configured path aliases;
* the consent page after a rejected passphrase: a readable message, the
  authorization request kept for a retry, and the submitted value never
  echoed;
* ``MNEMOS_MCP_EXTRA_PATHS``: aliases are mounted, invalid entries are
  logged and ignored, and the default changes nothing.
"""

# ruff: noqa: F811 - the OAuth integration fixtures are reused by importing them
from __future__ import annotations

import logging
import secrets

import pytest

from mnemos.core.config import mcp_extra_paths_env
from tests.test_mcp_oauth_integration import (  # noqa: F401 - fixtures are imported for use
    FreshApp,
    _client,
    _pkce,
    _register_client,
    mcp_http_app,
)

REJECTED_MESSAGE = "Passphrase not accepted. This is the OAuth admin passphrase, not an access token."
PREFIX = "/.well-known/oauth-protected-resource"


@pytest.fixture
def alias_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Set the alias list before ``mcp_http_app`` imports the edge module."""
    monkeypatch.setenv("MNEMOS_MCP_EXTRA_PATHS", "/connect, /bad path, nope, /oauth/x, /sse, /connect, /mcp")


# ─── path-suffixed discovery ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_unsuffixed_discovery_is_unchanged(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        response = await client.get(PREFIX)
    assert response.status_code == 200
    body = response.json()
    assert body["resource"] == "http://testserver"
    assert body["authorization_servers"] == ["http://testserver/"]


@pytest.mark.asyncio
async def test_suffixed_discovery_names_the_mcp_resource(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        response = await client.get(f"{PREFIX}/mcp")
    assert response.status_code == 200
    assert response.json()["resource"] == "http://testserver/mcp"


@pytest.mark.asyncio
async def test_suffixed_discovery_for_an_unknown_path_still_answers_with_the_origin(
    mcp_http_app: FreshApp,
) -> None:
    async with _client(mcp_http_app) as client:
        response = await client.get(f"{PREFIX}/connect/deeper")
    assert response.status_code == 200
    body = response.json()
    assert body["resource"] == "http://testserver"
    assert body["bearer_methods_supported"] == ["header"]


@pytest.mark.asyncio
async def test_suffixed_discovery_accepts_a_configured_alias(alias_env: None, mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        response = await client.get(f"{PREFIX}/connect")
    assert response.status_code == 200
    assert response.json()["resource"] == "http://testserver/connect"


# ─── consent page ─────────────────────────────────────────────────────────


async def _authorize_form(app: FreshApp, client, **overrides: str) -> dict[str, str]:
    reg = await _register_client(client, app.registration_secret)
    form = {
        "response_type": "code",
        "client_id": reg["client_id"],
        "redirect_uri": "https://client.example/cb",
        "code_challenge": _pkce(secrets.token_urlsafe(32)),
        "code_challenge_method": "S256",
        "state": "state-one",
        "scope": "mcp",
        "resource": "http://testserver/mcp",
    }
    form.update(overrides)
    return form


@pytest.mark.asyncio
async def test_wrong_passphrase_rerenders_the_consent_page_with_a_clear_message(
    mcp_http_app: FreshApp,
) -> None:
    async with _client(mcp_http_app) as client:
        form = await _authorize_form(mcp_http_app, client)
        response = await client.post("/oauth/authorize", data={**form, "passphrase": "not-the-passphrase"})
    assert response.status_code == 403
    text = response.text
    assert REJECTED_MESSAGE in text
    assert "Admin passphrase" in text
    assert "<button type='submit'>Retry</button>" in text
    for name in ("client_id", "redirect_uri", "code_challenge", "state", "scope", "resource"):
        assert f"name='{name}'" in text
    assert f"value='{form['client_id']}'" in text
    assert "value='state-one'" in text


@pytest.mark.asyncio
async def test_a_pasted_access_token_is_never_echoed_back(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        form = await _authorize_form(mcp_http_app, client)
        response = await client.post("/oauth/authorize", data={**form, "passphrase": mcp_http_app.legacy_token})
    assert response.status_code == 403
    assert mcp_http_app.legacy_token not in response.text
    assert "name='passphrase' type='password'" in response.text


@pytest.mark.asyncio
async def test_a_retry_after_a_rejected_passphrase_completes_the_flow(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        form = await _authorize_form(mcp_http_app, client)
        first = await client.post("/oauth/authorize", data={**form, "passphrase": "wrong"})
        assert first.status_code == 403
        second = await client.post(
            "/oauth/authorize",
            data={**form, "passphrase": mcp_http_app.admin_passphrase},
            follow_redirects=False,
        )
    assert second.status_code in (302, 303)
    assert second.headers["location"].startswith("https://client.example/cb?")
    assert "code=" in second.headers["location"]


@pytest.mark.asyncio
async def test_fields_outside_the_authorization_request_are_not_reflected(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        form = await _authorize_form(mcp_http_app, client)
        response = await client.post(
            "/oauth/authorize",
            data={**form, "passphrase": "wrong", "unrelated": "<script>x</script>"},
        )
    assert response.status_code == 403
    assert "unrelated" not in response.text
    assert "<script>" not in response.text


@pytest.mark.asyncio
async def test_the_authorize_page_still_offers_approve(mcp_http_app: FreshApp) -> None:
    async with _client(mcp_http_app) as client:
        form = await _authorize_form(mcp_http_app, client)
        response = await client.get("/oauth/authorize", params=form)
    assert response.status_code == 200
    assert "<button type='submit'>Approve</button>" in response.text
    assert "role='alert'" not in response.text
    assert "Admin passphrase" in response.text


# ─── MNEMOS_MCP_EXTRA_PATHS ───────────────────────────────────────────────


def test_the_alias_list_is_empty_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MNEMOS_MCP_EXTRA_PATHS", raising=False)
    assert mcp_extra_paths_env() == ()


def test_valid_aliases_are_kept_in_order(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MNEMOS_MCP_EXTRA_PATHS", " /connect , /v1/mcp ")
    assert mcp_extra_paths_env() == ("/connect", "/v1/mcp")


@pytest.mark.parametrize(
    ("entry", "reason"),
    [
        ("nope", "must start with '/'"),
        ("/", "root path"),
        ("/mcp", "duplicate"),
        ("/oauth/x", "reserved"),
        ("/oauth", "reserved"),
        ("/.well-known/x", "reserved"),
        ("/sse", "reserved"),
        ("/healthz", "reserved"),
        ("/health/live", "reserved"),
        ("/a?b=1", "must be a path"),
        ("/a#frag", "must be a path"),
        ("/bad path", "whitespace"),
    ],
)
def test_invalid_aliases_are_logged_and_ignored(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, entry: str, reason: str
) -> None:
    monkeypatch.setenv("MNEMOS_MCP_EXTRA_PATHS", f"/ok,{entry}")
    logger = logging.getLogger("test.mcp_extra_paths")
    with caplog.at_level(logging.WARNING, logger=logger.name):
        assert mcp_extra_paths_env(logger) == ("/ok",)
    assert any(reason in record.getMessage() for record in caplog.records)


def test_a_repeated_alias_is_kept_once(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MNEMOS_MCP_EXTRA_PATHS", "/connect,/connect")
    assert mcp_extra_paths_env() == ("/connect",)


@pytest.mark.asyncio
async def test_an_alias_serves_the_same_handler_as_the_canonical_path(alias_env: None, mcp_http_app: FreshApp) -> None:
    assert mcp_http_app.http.MCP_EXTRA_PATHS == ("/connect",)
    paths = {getattr(route, "path", None) for route in mcp_http_app.app.routes}
    assert "/connect" in paths
    assert "/mcp" in paths
    for ignored in ("/bad path", "nope", "/oauth/x"):
        assert ignored not in paths
    headers = {"Authorization": f"Bearer {mcp_http_app.legacy_token}"}
    async with _client(mcp_http_app) as client:
        unauthenticated = await client.post("/connect", json={})
        canonical = await client.post("/mcp", json={}, headers=headers)
        alias = await client.post("/connect", json={}, headers=headers)
    assert unauthenticated.status_code == 401
    assert canonical.status_code != 404
    assert alias.status_code == canonical.status_code


@pytest.mark.asyncio
async def test_no_alias_is_mounted_by_default(mcp_http_app: FreshApp) -> None:
    assert mcp_http_app.http.MCP_EXTRA_PATHS == ()
    headers = {"Authorization": f"Bearer {mcp_http_app.legacy_token}"}
    async with _client(mcp_http_app) as client:
        response = await client.post("/connect", json={}, headers=headers)
    assert response.status_code == 404
