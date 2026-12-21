"""Tests for ``mnemos remote status`` and ``mnemos remote connect-info``.

``mnemos remote status`` is a read-only guided check that tells an operator
what is wrong with a tunnelled MNEMOS connection before they try a client:
the local MCP edge, the configured public URL and its discovery documents,
issuer consistency, and whether the credentials each flow needs are present.
``mnemos remote connect-info <client>`` prints copy-ready steps.

Every HTTP probe is faked here; no test touches the network. Test secrets are
built at runtime from short words so no credential-shaped literal lives in
the tree.
"""

from __future__ import annotations

import json

import httpx
import pytest
from typer.testing import CliRunner

from mnemos.cli import main as cli_main
from mnemos.core import remote_connect as rc

runner = CliRunner()

PUBLIC = "https://mnemos.example.com"
ISSUER = PUBLIC + "/"


def _token(words: str) -> str:
    """Build a throwaway credential at runtime (never a literal in the tree)."""
    return "-".join(words.split())


def _response(status: int = 200, json_body=None, url: str = PUBLIC) -> httpx.Response:
    request = httpx.Request("GET", url)
    if json_body is not None:
        return httpx.Response(status, json=json_body, request=request)
    return httpx.Response(status, text="ok", request=request)


class FakeWorld:
    """Fake HTTP world for the status probes."""

    def __init__(self, *, local_status: int = 200, public_status: int = 200, **overrides):
        self.local_status = local_status
        self.public_status = public_status
        self.authorization = {
            "issuer": ISSUER,
            "authorization_endpoint": ISSUER + "oauth/authorize",
            "token_endpoint": ISSUER + "oauth/token",
            "registration_endpoint": ISSUER + "oauth/register",
        }
        self.resource = {
            "resource": ISSUER.rstrip("/"),
            "authorization_servers": [ISSUER],
            "bearer_methods_supported": ["header"],
            "scopes_supported": ["mcp"],
        }
        for name, value in overrides.items():
            setattr(self, name, value)
        self.urls: list[str] = []

    def __call__(self, url: str) -> httpx.Response:
        self.urls.append(url)
        if url.startswith("http://127.0.0.1:") and url.endswith("/healthz"):
            return _response(self.local_status, url=url)
        if url == PUBLIC + "/healthz":
            return _response(self.public_status, url=url)
        if url == PUBLIC + "/.well-known/oauth-authorization-server":
            if isinstance(self.authorization, int):
                return _response(self.authorization, url=url)
            return _response(self.public_status, json_body=self.authorization, url=url)
        if url == PUBLIC + "/.well-known/oauth-protected-resource":
            if isinstance(self.resource, int):
                return _response(self.resource, url=url)
            return _response(self.public_status, json_body=self.resource, url=url)
        raise AssertionError(f"unexpected URL probed: {url}")


def _env(**overrides: str) -> dict[str, str]:
    env = {
        rc.ENV_ISSUER: PUBLIC,
        rc.ENV_PASSPHRASE: _token("consent word"),
        rc.ENV_MCP_AUTH_ENABLED: "true",
        rc.ENV_MCP_TOKEN: _token("header word"),
    }
    for key, value in overrides.items():
        if value is None:
            env.pop(key, None)
        else:
            env[key] = value
    return env


def _by_name(report: rc.StatusReport) -> dict[str, rc.Check]:
    return {check.name: check for check in report.checks}


# ---------------------------------------------------------------------------
# all ok
# ---------------------------------------------------------------------------


def test_all_ok_report_exits_clean():
    world = FakeWorld()
    report = rc.collect_status(_env(), fetch=world)

    checks = _by_name(report)
    assert report.ok is True
    assert all(check.status == rc.OK for check in report.checks), [(c.name, c.status, c.detail) for c in report.checks]
    assert report.connector_url == PUBLIC + "/mcp"
    assert checks["local_mcp_edge"].status == rc.OK
    assert checks["public_health"].status == rc.OK
    assert checks["public_oauth_authorization_server"].status == rc.OK
    assert checks["public_oauth_protected_resource"].status == rc.OK
    assert checks["issuer_consistency"].status == rc.OK
    assert checks["admin_passphrase"].status == rc.OK
    assert checks["static_bearer_auth"].status == rc.OK
    # only loopback and the configured public URL are probed
    assert all(url.startswith(("http://127.0.0.1:", PUBLIC)) for url in world.urls)


def test_status_cli_exits_zero_when_every_check_is_ok(monkeypatch):
    monkeypatch.setattr(rc, "_default_fetch", FakeWorld())
    monkeypatch.setenv(rc.ENV_ISSUER, PUBLIC)
    monkeypatch.setenv(rc.ENV_PASSPHRASE, _token("consent word"))
    monkeypatch.setenv(rc.ENV_MCP_AUTH_ENABLED, "true")
    monkeypatch.setenv(rc.ENV_MCP_TOKEN, _token("header word"))
    result = runner.invoke(cli_main.app, ["remote", "status"])
    assert result.exit_code == 0, result.output
    assert "verdict: ok" in result.output
    assert PUBLIC + "/mcp" in result.output


def test_status_cli_json_is_machine_readable(monkeypatch):
    monkeypatch.setattr(rc, "_default_fetch", FakeWorld())
    monkeypatch.setenv(rc.ENV_ISSUER, PUBLIC)
    monkeypatch.setenv(rc.ENV_PASSPHRASE, _token("consent word"))
    monkeypatch.setenv(rc.ENV_MCP_AUTH_ENABLED, "true")
    monkeypatch.setenv(rc.ENV_MCP_TOKEN, _token("header word"))
    result = runner.invoke(cli_main.app, ["remote", "status", "--json"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["ok"] is True
    assert payload["connector_url"] == PUBLIC + "/mcp"
    assert payload["public_url_source"] == rc.ENV_ISSUER
    names = [check["name"] for check in payload["checks"]]
    assert "local_mcp_edge" in names and "issuer_consistency" in names


# ---------------------------------------------------------------------------
# tunnel down
# ---------------------------------------------------------------------------


def test_tunnel_down_fails_public_checks_and_exits_nonzero():
    world = FakeWorld(public_status=502)
    report = rc.collect_status(_env(), fetch=world)
    checks = _by_name(report)

    assert report.ok is False
    assert checks["local_mcp_edge"].status == rc.OK
    for name in (
        "public_health",
        "public_oauth_authorization_server",
        "public_oauth_protected_resource",
    ):
        assert checks[name].status == rc.FAIL, name
        assert "PartOf=mnemos-api.service" in checks[name].fix
    assert checks["issuer_consistency"].status == rc.FAIL
    assert report.connector_url == PUBLIC + "/mcp"


def test_tunnel_down_connection_error_is_reported_not_raised():
    def unreachable(url: str) -> httpx.Response:
        if url.startswith("http://127.0.0.1:"):
            return _response(200, url=url)
        raise httpx.ConnectError("tunnel closed", request=httpx.Request("GET", url))

    report = rc.collect_status(_env(), fetch=unreachable)
    checks = _by_name(report)
    assert checks["public_health"].status == rc.FAIL
    assert "did not answer" in checks["public_health"].detail
    assert report.ok is False


def test_local_edge_down_is_a_failure_with_fix():
    world = FakeWorld(local_status=503)
    report = rc.collect_status(_env(), fetch=world)
    check = _by_name(report)["local_mcp_edge"]
    assert check.status == rc.FAIL
    assert "mnemos serve mcp-http --port 5004" in check.fix


# ---------------------------------------------------------------------------
# issuer mismatch and trailing slash
# ---------------------------------------------------------------------------


def test_issuer_mismatch_is_a_failure():
    world = FakeWorld()
    world.authorization = dict(world.authorization, issuer="https://other.example.com/")
    report = rc.collect_status(_env(), fetch=world)
    check = _by_name(report)["issuer_consistency"]
    assert check.status == rc.FAIL
    assert "does not match" in check.detail
    assert report.ok is False


def test_protected_resource_issuer_mismatch_is_a_failure():
    world = FakeWorld()
    world.resource = dict(world.resource, authorization_servers=["https://other.example.com/"])
    report = rc.collect_status(_env(), fetch=world)
    check = _by_name(report)["issuer_consistency"]
    assert check.status == rc.FAIL
    assert "authorization server" in check.detail


def test_trailing_slash_difference_is_not_a_mismatch():
    """The protected-resource document carries the issuer with a trailing
    slash; a client joins issuer + path and is unaffected, so status must not
    call it a failure."""
    world = FakeWorld()
    world.resource = dict(world.resource, authorization_servers=[ISSUER])
    world.authorization = dict(world.authorization, issuer=ISSUER)
    report = rc.collect_status(_env(**{rc.ENV_PUBLIC_URL: PUBLIC}), fetch=world)
    check = _by_name(report)["issuer_consistency"]
    assert check.status == rc.OK


def test_issuer_without_trailing_slash_matches_document_with_one():
    world = FakeWorld()
    # Configured URL has no slash; both documents carry the normalised slash.
    report = rc.collect_status(_env(**{rc.ENV_ISSUER: PUBLIC}), fetch=world)
    assert _by_name(report)["issuer_consistency"].status == rc.OK


# ---------------------------------------------------------------------------
# credentials
# ---------------------------------------------------------------------------


def test_missing_passphrase_is_a_failure():
    world = FakeWorld()
    report = rc.collect_status(_env(**{rc.ENV_PASSPHRASE: None}), fetch=world)
    check = _by_name(report)["admin_passphrase"]
    assert check.status == rc.FAIL
    assert rc.ENV_PASSPHRASE in check.fix
    assert "not the static bearer token" in check.fix
    assert report.ok is False


def test_static_auth_disabled_is_a_warn_and_not_a_pass():
    world = FakeWorld()
    result = rc.collect_status(
        _env(**{rc.ENV_MCP_AUTH_ENABLED: "false", rc.ENV_MCP_TOKEN: None}),
        fetch=world,
    )
    check = _by_name(result)["static_bearer_auth"]
    assert check.status == rc.WARN
    assert rc.ENV_MCP_AUTH_ENABLED in check.fix
    assert result.ok is False, "a warn must not count as all-ok"


def test_static_auth_disabled_with_token_is_warn_not_ok():
    world = FakeWorld()
    result = rc.collect_status(_env(**{rc.ENV_MCP_AUTH_ENABLED: "false"}), fetch=world)
    check = _by_name(result)["static_bearer_auth"]
    assert check.status == rc.WARN
    assert "ignored" in check.detail


def test_status_never_prints_a_secret_value_or_length():
    passphrase = _token("consent word")
    token = _token("header word")
    world = FakeWorld()
    report = rc.collect_status(
        _env(**{rc.ENV_PASSPHRASE: passphrase, rc.ENV_MCP_TOKEN: token}),
        fetch=world,
    )
    blob = json.dumps(report.as_dict()) + rc.render_status(report)
    assert passphrase not in blob
    assert token not in blob
    assert "len(" not in blob


# ---------------------------------------------------------------------------
# public URL precedence and extra paths
# ---------------------------------------------------------------------------


def test_issuer_wins_over_public_url():
    env = _env(**{rc.ENV_PUBLIC_URL: "https://ignored.example.com"})
    url, source = rc.configured_public_url(env)
    assert url == PUBLIC
    assert source == rc.ENV_ISSUER


def test_public_url_used_when_issuer_is_unset():
    env = _env(**{rc.ENV_ISSUER: None, rc.ENV_PUBLIC_URL: PUBLIC})
    url, source = rc.configured_public_url(env)
    assert url == PUBLIC
    assert source == rc.ENV_PUBLIC_URL


def test_public_url_from_public_url_also_probes(monkeypatch):
    monkeypatch.setattr(rc, "_default_fetch", FakeWorld())
    monkeypatch.delenv(rc.ENV_ISSUER, raising=False)
    monkeypatch.setenv(rc.ENV_PUBLIC_URL, PUBLIC)
    monkeypatch.setenv(rc.ENV_PASSPHRASE, _token("consent word"))
    monkeypatch.setenv(rc.ENV_MCP_AUTH_ENABLED, "true")
    monkeypatch.setenv(rc.ENV_MCP_TOKEN, _token("header word"))
    report = rc.collect_status()
    assert report.public_url_source == rc.ENV_PUBLIC_URL
    assert report.connector_url == PUBLIC + "/mcp"


def test_non_https_public_url_is_a_failure():
    world = FakeWorld()
    report = rc.collect_status(_env(**{rc.ENV_ISSUER: "http://mnemos.example.com"}), fetch=world)
    checks = _by_name(report)
    assert checks["public_url"].status == rc.FAIL
    assert "https" in checks["public_url"].fix


def test_extra_paths_are_reported_as_aliases():
    report = rc.collect_status(
        _env(**{rc.ENV_MCP_EXTRA_PATHS: "/connect,/short"}),
        fetch=FakeWorld(),
    )
    assert report.extra_paths == ["/connect", "/short"]
    assert report.connector_url == PUBLIC + "/mcp"
    assert list(rc.alias_connector_urls(PUBLIC, report.extra_paths)) == [
        PUBLIC + "/connect",
        PUBLIC + "/short",
    ]
    assert "https://mnemos.example.com/connect" in rc.render_status(report)


# ---------------------------------------------------------------------------
# connect-info per client
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("client", rc.CLIENTS)
def test_connect_info_renders_each_client(client: str):
    text = rc.connect_info(client, public_url=PUBLIC)
    assert PUBLIC + "/mcp" in text
    assert len(text) > 40


def test_claude_code_uses_claude_mcp_add_transport_http():
    text = rc.connect_info("claude-code", public_url=PUBLIC)
    assert f"claude mcp add --transport http mnemos {PUBLIC}/mcp" in text
    assert rc.ENV_PASSPHRASE in text
    assert "static bearer token" in text


def test_claude_ai_custom_connector_steps():
    text = rc.connect_info("claude-ai", public_url=PUBLIC)
    assert PUBLIC + "/mcp" in text
    assert "Leave client ID and client secret empty" in text
    assert rc.ENV_PASSPHRASE in text
    assert "static bearer token" in text


def test_chatgpt_steps_mention_developer_mode_and_passphrase():
    text = rc.connect_info("chatgpt", public_url=PUBLIC)
    assert "Developer Mode" in text
    assert rc.ENV_PASSPHRASE in text
    assert "Never paste the static bearer token" in text


def test_cursor_steps_use_bearer_header():
    text = rc.connect_info("cursor", public_url=PUBLIC)
    assert "Bearer $MNEMOS_MCP_TOKEN" in text
    assert PUBLIC + "/mcp" in text


def test_generic_steps_cover_both_credentials():
    text = rc.connect_info("generic", public_url=PUBLIC)
    assert rc.ENV_PASSPHRASE in text
    assert "Authorization: Bearer" in text


def test_connect_info_lists_extra_paths():
    text = rc.connect_info("claude-code", public_url=PUBLIC, extra_paths=["/connect"])
    assert PUBLIC + "/connect" in text
    assert rc.ENV_MCP_EXTRA_PATHS in text


def test_connect_info_unknown_client_is_an_error():
    with pytest.raises(ValueError):
        rc.connect_info("not-a-client", public_url=PUBLIC)


def test_connect_info_cli_prints_steps(monkeypatch):
    monkeypatch.setenv(rc.ENV_ISSUER, PUBLIC)
    result = runner.invoke(cli_main.app, ["remote", "connect-info", "claude-code"])
    assert result.exit_code == 0, result.output
    assert "claude mcp add --transport http mnemos" in result.output


def test_connect_info_cli_rejects_unknown_client(monkeypatch):
    monkeypatch.setenv(rc.ENV_ISSUER, PUBLIC)
    result = runner.invoke(cli_main.app, ["remote", "connect-info", "nope"])
    assert result.exit_code != 0


def test_connect_info_requires_a_public_url():
    """No configured URL must not fall back to a placeholder host."""
    with pytest.raises(ValueError):
        rc.connect_info("claude-code")


def test_connect_info_cli_without_public_url_errors(monkeypatch):
    monkeypatch.delenv(rc.ENV_ISSUER, raising=False)
    monkeypatch.delenv(rc.ENV_PUBLIC_URL, raising=False)
    result = runner.invoke(cli_main.app, ["remote", "connect-info", "claude-code"])
    assert result.exit_code == 2, result.output
    assert "no public URL configured" in result.output
    assert "example.com" not in result.output


def test_connect_info_cli_accepts_explicit_public_url(monkeypatch):
    monkeypatch.delenv(rc.ENV_ISSUER, raising=False)
    monkeypatch.delenv(rc.ENV_PUBLIC_URL, raising=False)
    result = runner.invoke(
        cli_main.app,
        ["remote", "connect-info", "claude-code", "--public-url", PUBLIC],
    )
    assert result.exit_code == 0, result.output
    assert PUBLIC + "/mcp" in result.output


def test_codex_steps_use_codex_mcp_add_and_login():
    text = rc.connect_info("codex", public_url=PUBLIC)
    assert f"codex mcp add mnemos --url {PUBLIC}/mcp" in text
    assert "codex mcp login mnemos" in text
    assert "static bearer token" in text


def test_connect_info_ends_with_a_memory_prompt_pointer():
    text = rc.connect_info("codex", public_url=PUBLIC)
    assert "Make it remember" in text
    assert "integrations/codex/install.sh" in text
