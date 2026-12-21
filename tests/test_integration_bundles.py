"""The agent-memory bundles under integrations/ ship and stay consistent.

Connecting an agent gives it tools; these bundles make it use them. A bundle
that is missing a file, a config that does not parse, or an installer that is
not idempotent would fail an operator at the last step of setup.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tomllib
from pathlib import Path

import pytest

from mnemos.core import remote_connect as rc

REPO = Path(__file__).resolve().parents[1]
INTEG = REPO / "integrations"

BUNDLE_FILES = {
    "codex": ["README.md", "install.sh", "uninstall.sh", "hooks.config.example", "AGENTS.md.snippet"],
    "chatgpt": ["README.md", "custom-instructions.md"],
    "generic-mcp": ["README.md", "mcp.stdio.json", "mcp.remote-http.json", "mcp.toml", "AGENTS.md.snippet"],
}


@pytest.mark.parametrize("bundle", sorted(BUNDLE_FILES))
def test_bundle_files_exist(bundle: str):
    for name in BUNDLE_FILES[bundle]:
        assert (INTEG / bundle / name).is_file(), f"integrations/{bundle}/{name} is missing"


@pytest.mark.parametrize("bundle", sorted(BUNDLE_FILES))
def test_integrations_readme_lists_each_bundle(bundle: str):
    text = (INTEG / "README.md").read_text(encoding="utf-8")
    assert f"`{bundle}/`" in text


def test_json_configs_parse_and_use_the_mnemos_server_name():
    for name in ("mcp.stdio.json", "mcp.remote-http.json"):
        data = json.loads((INTEG / "generic-mcp" / name).read_text(encoding="utf-8"))
        assert "mnemos" in data["mcpServers"]


def test_toml_config_parses():
    data = tomllib.loads((INTEG / "generic-mcp" / "mcp.toml").read_text(encoding="utf-8"))
    assert data["mcp_servers"]["mnemos"]["args"] == ["serve", "mcp-stdio"]


def test_instruction_blocks_name_real_mcp_tools():
    tools_doc = (REPO / "docs" / "MCP_TOOLS.md").read_text(encoding="utf-8")
    for path in (
        INTEG / "codex" / "AGENTS.md.snippet",
        INTEG / "generic-mcp" / "AGENTS.md.snippet",
        INTEG / "chatgpt" / "custom-instructions.md",
    ):
        text = path.read_text(encoding="utf-8")
        for tool in set(re.findall(r"`((?:search|create)_memor\w+)`", text)):
            assert tool in tools_doc, f"{path.name} names {tool}, which docs/MCP_TOOLS.md does not list"


def test_chatgpt_instructions_forbid_saving_secrets():
    text = (INTEG / "chatgpt" / "custom-instructions.md").read_text(encoding="utf-8").lower()
    assert "never save" in text and "api keys" in text


def test_agents_md_asks_which_agent_and_names_every_bundle():
    text = (REPO / "AGENTS.md").read_text(encoding="utf-8")
    assert "## Agent memory (ask the operator)" in text
    for bundle in ("claude-code", "codex", "chatgpt", "generic-mcp", "openclaw", "hermes"):
        assert f"integrations/{bundle}" in text, bundle


def test_connect_info_for_every_client_points_at_its_memory_prompt():
    assert set(rc.MEMORY_HINTS) == set(rc.CLIENTS)
    for client in rc.CLIENTS:
        text = rc.connect_info(client, public_url="https://mnemos.example.com")
        assert "Make it remember" in text
        for ref in re.findall(r"integrations/[\w./-]+", rc.MEMORY_HINTS[client]):
            assert (REPO / ref.rstrip(".,")).exists(), f"{client} hint names {ref}, which does not exist"


@pytest.mark.skipif(shutil.which("jq") is None or shutil.which("bash") is None, reason="needs jq and bash")
class TestCodexInstaller:
    def _run(self, script: str, home: Path) -> subprocess.CompletedProcess:
        env = {**os.environ, "CODEX_HOME": str(home)}
        return subprocess.run(
            ["bash", str(INTEG / "codex" / script)], env=env, capture_output=True, text=True, timeout=60
        )

    def test_install_is_idempotent_and_keeps_existing_hooks(self, tmp_path: Path):
        existing = {"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": "echo mine"}]}]}}
        (tmp_path / "hooks.json").write_text(json.dumps(existing), encoding="utf-8")
        assert self._run("install.sh", tmp_path).returncode == 0
        first = json.loads((tmp_path / "hooks.json").read_text(encoding="utf-8"))
        assert self._run("install.sh", tmp_path).returncode == 0
        second = json.loads((tmp_path / "hooks.json").read_text(encoding="utf-8"))
        assert first == second
        assert len(second["hooks"]["SessionStart"]) == 2  # the user's hook plus ours
        assert len(second["hooks"]["UserPromptSubmit"]) == 1
        commands = [h["command"] for g in second["hooks"]["SessionStart"] for h in g["hooks"]]
        assert "echo mine" in commands
        assert (tmp_path / "mnemos-hooks" / "mnemos-session-start.sh").is_file()
        assert (tmp_path / "mnemos-hooks.config").is_file()

    def test_install_never_overwrites_the_config(self, tmp_path: Path):
        (tmp_path / "mnemos-hooks.config").write_text("export MNEMOS_BASE=http://keep.me\n", encoding="utf-8")
        assert self._run("install.sh", tmp_path).returncode == 0
        assert "keep.me" in (tmp_path / "mnemos-hooks.config").read_text(encoding="utf-8")

    def test_uninstall_removes_only_our_entries(self, tmp_path: Path):
        existing = {"hooks": {"SessionStart": [{"hooks": [{"type": "command", "command": "echo mine"}]}]}}
        (tmp_path / "hooks.json").write_text(json.dumps(existing), encoding="utf-8")
        self._run("install.sh", tmp_path)
        assert self._run("uninstall.sh", tmp_path).returncode == 0
        assert self._run("uninstall.sh", tmp_path).returncode == 0
        data = json.loads((tmp_path / "hooks.json").read_text(encoding="utf-8"))
        assert data == existing

    def test_installed_hooks_do_nothing_without_a_server(self, tmp_path: Path):
        self._run("install.sh", tmp_path)
        data = json.loads((tmp_path / "hooks.json").read_text(encoding="utf-8"))
        cmd = data["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
        env = {k: v for k, v in os.environ.items() if not k.startswith("MNEMOS_")}
        env["CODEX_HOME"] = str(tmp_path)
        out = subprocess.run(
            ["bash", "-c", cmd],
            input=json.dumps({"prompt": "a prompt that is long enough to trigger a search"}),
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert out.returncode == 0
        assert json.loads(out.stdout) == {}
