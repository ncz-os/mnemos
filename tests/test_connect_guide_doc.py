"""Pin every command and environment variable named in docs/CONNECT_AN_AI_CLIENT.md.

The guide is the operator's entry point for connecting an AI client to a
tunnelled MNEMOS server. A command or environment variable that the guide
tells an operator to run must exist in the code, and the guide must keep its
links from README.md, docs/README.md, docs/REMOTE_ACCESS.md and
docs/connectors/README.md.
"""

from __future__ import annotations

import re
from pathlib import Path

from typer.testing import CliRunner

from mnemos.cli import main as cli_main

REPO = Path(__file__).resolve().parents[1]
GUIDE = REPO / "docs" / "CONNECT_AN_AI_CLIENT.md"

_ENV_RE = re.compile(r"\bMNEMOS_[A-Z0-9_]+\b")
_PLACEHOLDER_ENV = {"MNEMOS_API_KEY"}


def _text() -> str:
    return GUIDE.read_text(encoding="utf-8")


def _config_env_names() -> set[str]:
    src = (REPO / "mnemos" / "core" / "config.py").read_text(encoding="utf-8")
    names = set(re.findall(r'validation_alias(?:=|\s*=\s*)\(?[\'"]([A-Z][A-Z0-9_]+)[\'"]', src))
    names.update(re.findall(r'validation_alias=(?:AliasChoices\()?[\'"]([A-Z][A-Z0-9_]+)[\'"]', src))
    names.update(re.findall(r'runtime_env_value\(\s*[\'"]([A-Z][A-Z0-9_]+)[\'"]', src))
    names.update(re.findall(r'runtime_env_value_stripped\(\s*[\'"]([A-Z][A-Z0-9_]+)[\'"]', src))
    return names


def _code_env_names() -> set[str]:
    """Every MNEMOS_* name that appears in shipped Python."""
    names: set[str] = set()
    for path in (REPO / "mnemos").rglob("*.py"):
        names.update(_ENV_RE.findall(path.read_text(encoding="utf-8", errors="ignore")))
    return names


def test_guide_exists_and_is_linked_from_every_entry_point():
    assert GUIDE.exists()
    links = {
        REPO / "README.md": "CONNECT_AN_AI_CLIENT.md",
        REPO / "docs" / "README.md": "CONNECT_AN_AI_CLIENT.md",
        REPO / "docs" / "REMOTE_ACCESS.md": "CONNECT_AN_AI_CLIENT.md",
        REPO / "docs" / "connectors" / "README.md": "../CONNECT_AN_AI_CLIENT.md",
    }
    for path, target in links.items():
        assert target in path.read_text(encoding="utf-8"), f"{path} must link {target}"


def test_every_named_env_var_exists_in_code():
    known = _config_env_names() | _code_env_names()
    mentioned = sorted(set(_ENV_RE.findall(_text())))
    assert mentioned, "the guide must name environment variables"
    missing = [name for name in mentioned if name not in known]
    assert not missing, f"guide names env vars not in code: {missing}"


def test_guide_names_the_public_url_variables_and_passphrase():
    text = _text()
    for name in ("MNEMOS_OAUTH_ISSUER", "MNEMOS_PUBLIC_URL", "MNEMOS_OAUTH_ADMIN_PASSPHRASE"):
        assert name in text


def test_every_mnemos_cli_command_in_the_guide_exists(monkeypatch):
    runner = CliRunner()
    text = _text()
    for group in ("serve mcp-http", "remote status", "remote connect-info"):
        args = group.split()
        result = runner.invoke(cli_main.app, [*args, "--help"])
        assert result.exit_code == 0, f"`mnemos {group}` is not a CLI command"
    # The guide tells the operator to set MNEMOS_OAUTH_ISSUER first; supply
    # that documented placeholder so connect-info has a URL to render.
    monkeypatch.setenv("MNEMOS_OAUTH_ISSUER", "https://mnemos.example.com")
    for client in re.findall(r"mnemos remote connect-info ([a-z-]+)", text):
        result = runner.invoke(cli_main.app, ["remote", "connect-info", client])
        assert result.exit_code == 0, f"connect-info {client} failed: {result.output}"
    for name in ("mnemos serve mcp-http", "mnemos remote status", "mnemos remote connect-info"):
        assert name in text


def test_guide_tunnel_examples_target_5004():
    text = _text()
    for pattern in (
        r"ngrok http (\d+)",
        r"service: http://localhost:(\d+)",
        r"tailscale funnel (\d+)",
    ):
        matches = re.findall(pattern, text)
        assert matches, f"expected a tunnel example matching {pattern!r}"
        for port in matches:
            assert port == "5004", f"tunnel example {pattern!r} forwards to {port}"


def test_guide_tunnel_units_use_partof_not_bindsto():
    text = _text()
    assert "PartOf=mnemos-api.service" in text
    for block in re.findall(r"```ini\n(.*?)```", text, re.DOTALL):
        if "[Unit]" in block:
            assert "BindsTo=" not in block


def test_guide_distinguishes_passphrase_from_bearer_token():
    text = _text()
    assert "never use the static bearer token" in text
    assert "MNEMOS_OAUTH_ADMIN_PASSPHRASE" in text
    assert "MNEMOS_MCP_TOKEN" in text


def test_guide_uses_placeholder_hosts_only():
    text = _text()
    assert "mnemos.example.com" in text
    assert re.search(r"https?://[a-z0-9-]+\.mnemos\.", text) is None


def test_agents_md_points_agents_at_the_connect_flow():
    """AGENTS.md must send an agent to the guide and the two commands, in order."""
    text = (REPO / "AGENTS.md").read_text(encoding="utf-8")
    assert "### Connecting a remote client" in text
    assert "docs/CONNECT_AN_AI_CLIENT.md" in text
    assert text.index("mnemos remote status") < text.index("mnemos remote connect-info")
    assert "PartOf=mnemos-api.service" in text
    assert "never use the" in text and "static bearer token" in text
