"""Pin the operator-facing facts in ``docs/REMOTE_ACCESS.md``.

The remote-access guide is copy-paste material for exposing MNEMOS to
connectors (ChatGPT, Codex) through tunnels, reverse proxies and Tailscale.
Two classes of regression cost operators real debugging time:

* publishing the wrong port — ``mnemos serve mcp-http`` listens on **5004** and
  serves both the MCP transport and the OAuth discovery/authorize/token
  endpoints there, while **5002** is the REST API. A tunnel aimed at 5002
  sends connector traffic to the wrong listener; and
* conflating the OAuth *client* ``redirect_uris`` (callback URLs owned by the
  client) with the tunnel's resource/issuer URL, which leads to spurious
  ``redirect_uri_mismatch`` changes on tunnel rotation.

These assertions keep the guide from drifting back to the pre-fix copy.
"""
from __future__ import annotations

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DOC = REPO / "docs" / "REMOTE_ACCESS.md"


def _text() -> str:
    return DOC.read_text(encoding="utf-8")


def test_mcp_http_listens_on_5004_note_present():
    """The guide must state that ``mnemos serve mcp-http`` listens on 5004."""
    assert "mnemos serve mcp-http" in _text()
    assert "port 5004" in _text(), (
        "docs/REMOTE_ACCESS.md must state that `mnemos serve mcp-http` "
        "listens on port 5004."
    )


def test_tunnel_examples_target_5004_not_5002():
    """Every tunnel/forward command must target the 5004 MCP edge."""
    text = _text()
    # Commands that forward a local port to a tunnel must use 5004.
    forward_cmds = [
        r"ngrok http (\d+)",
        r"cloudflared tunnel --url http://localhost:(\d+)",
        r"service: http://localhost:(\d+)",
        r"tailscale funnel (\d+)",
        r"tailscale serve --bg (\d+)",
    ]
    for pattern in forward_cmds:
        matches = re.findall(pattern, text)
        assert matches, f"expected a tunnel example matching {pattern!r}"
        for port in matches:
            assert port == "5004", (
                f"tunnel example {pattern!r} forwards to {port}; the MCP edge "
                "and its OAuth endpoints are served on 5004."
            )


def test_reverse_proxy_forwards_to_5004():
    """The generic reverse-proxy section forwards TLS traffic to 5004."""
    assert "http://127.0.0.1:5004" in _text()
    assert "http://127.0.0.1:5002" not in _text()


def test_tailscale_serve_syntax_uses_bare_target_port():
    """Tailscale Serve takes the local target as its argument, not 443:5002."""
    text = _text()
    assert "tailscale serve --bg 5004" in text
    assert "443:5002" not in text, (
        "`443:5002` is not a valid Tailscale Serve listen:target form."
    )
    assert "--on-tailnet" not in text


def test_tailscale_hostname_uses_ts_net():
    """Tailscale hostnames are `<machine>.<tailnet>.ts.net`, not `*.tailscale.net`."""
    text = _text()
    assert "<machine>.<tailnet>.ts.net" in text
    # `*.tailscale.net` may appear only as the explicitly-wrong form (prefixed
    # by "not "); it must not be presented as the correct issuer host.
    for match in re.finditer(r"(?<!not )`\*?\.?tailscale\.net`", text):
        raise AssertionError(
            f"docs/REMOTE_ACCESS.md presents `*.tailscale.net` as a hostname "
            f"(at offset {match.start()}); use the `*.ts.net` form."
        )
    # No plain `https://<machine>.tailscale.net` issuer example either.
    assert re.search(r"https://[^\s`]+\.tailscale\.net", text) is None


def test_rotation_distinguishes_redirect_uris_from_resource_url():
    """Rotation guidance must not tell operators to change redirect_uris."""
    text = _text()
    assert "redirect_uris" in text
    # The fix must explain that rotation changes the resource/issuer URL and
    # does not normally change the client's redirect_uris.
    assert "only if the client's own callback" in text or (
        "do not normally change" in text
    ), "rotation guidance must separate resource URL from client redirect_uris"
    assert "redirect_uri_mismatch" in text


def test_tunnel_unit_follows_the_server_with_partof_not_bindsto():
    """A tunnel bound with ``BindsTo=`` stays down after a server restart."""
    text = _text()
    assert "PartOf=mnemos-api.service" in text
    unit = text.split("# /etc/systemd/system/mnemos-tunnel.service", 1)[1].split("```", 1)[0]
    assert "BindsTo=" not in unit
    assert "PartOf=mnemos-api.service" in unit


def test_credentials_are_not_conflated():
    """OAuth clients use the admin passphrase; the static token is for header clients."""
    text = _text()
    assert "Which credential goes where" in text
    assert "MNEMOS_OAUTH_ADMIN_PASSPHRASE" in text
    assert "never use the static bearer token" in text


def test_the_documented_path_alias_variable_exists_in_code():
    """Every environment variable the guide names for the MCP path alias is real."""
    assert "MNEMOS_MCP_EXTRA_PATHS" in _text()
    config = (REPO / "mnemos" / "core" / "config.py").read_text(encoding="utf-8")
    assert "MNEMOS_MCP_EXTRA_PATHS" in config

