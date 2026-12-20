"""Fake transport coverage for agent-pack MCP and CLI surfaces."""

from __future__ import annotations

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.mcp.tools import TOOL_REGISTRY
from mnemos.mcp.tools import pinakes


@pytest.mark.asyncio
async def test_export_agent_pack_inlines_small_result(monkeypatch):
    async def fake_get(path, params=None):
        assert path == "/v1/pinakes/packs/export"
        assert params["namespace"] == "team-a"
        return {"manifest": {"tier": 2, "entries": [{"slug": "guide"}]},
                "entries": [{"path": "entries/guide.md", "content": "body"}],
                "accounting": {"truncated": False}}

    monkeypatch.setattr(pinakes, "_rest_get", fake_get)
    user = UserContext(user_id="u1", group_ids=[], role="member", namespace="team-a", authenticated=True)
    result = await pinakes.tool_export_agent_pack(user=user)
    assert result["found"] is True
    assert result["entries"][0]["content"] == "body"
    assert "oversized" not in result


@pytest.mark.asyncio
async def test_export_agent_pack_reports_oversized_without_entries(monkeypatch):
    async def fake_get(_path, params=None):
        return {"manifest": {"entries": [{"slug": "guide"}]},
                "entries": [{"path": "entries/guide.md", "content": "x" * 1_000_001}],
                "accounting": {}}

    monkeypatch.setattr(pinakes, "_rest_get", fake_get)
    user = UserContext(user_id="u1", group_ids=[], role="member", namespace="team-a", authenticated=True)
    result = await pinakes.tool_export_agent_pack(user=user)
    assert result["oversized"] is True
    assert result["measured_bytes"] == 1_000_001
    assert "entries" not in result


@pytest.mark.asyncio
async def test_agent_pack_namespace_fence_precedes_rest(monkeypatch):
    async def unexpected(*_args, **_kwargs):
        raise AssertionError("REST must not be called for a foreign namespace")

    monkeypatch.setattr(pinakes, "_rest_get", unexpected)
    user = UserContext(user_id="u1", group_ids=[], role="member", namespace="team-a", authenticated=True)
    with pytest.raises(PermissionError):
        await pinakes.tool_export_agent_pack(namespace="team-b", user=user)


def test_agent_pack_tools_are_registered_with_expected_write_status():
    from mnemos.mcp.tools import _WRITE_TOOLS

    assert "export_agent_pack" in TOOL_REGISTRY
    assert "import_agent_pack" in TOOL_REGISTRY
    assert "export_agent_pack" not in _WRITE_TOOLS
    assert "import_agent_pack" in _WRITE_TOOLS


def test_cli_offline_verify_checks_manifest_and_files(tmp_path):
    import json

    from mnemos.domain.pinakes.agent_pack import assemble_pack
    from mnemos.tools.agent_pack import main

    root = UserContext(user_id="root", group_ids=[], role="root", namespace="root", authenticated=True)
    pack = assemble_pack([], namespace="team-a", user=root, tier=0)
    (tmp_path / "manifest.json").write_text(pack.manifest_json, encoding="utf-8")
    assert main(["verify", str(tmp_path)]) == 0

    manifest = json.loads(pack.manifest_json)
    manifest["namespace"] = "changed"
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert main(["verify", str(tmp_path)]) == 1


@pytest.mark.asyncio
async def test_import_agent_pack_posts_entries_as_a_list(monkeypatch):
    seen = {}

    async def fake_post(path, body):
        seen["path"], seen["body"] = path, body
        return {"imported": 1}

    class _Ok:
        ok = True
        drift_codes = ()

    monkeypatch.setattr(pinakes, "_rest_post", fake_post)
    monkeypatch.setattr("mnemos.domain.pinakes.agent_pack.verify_pack", lambda manifest, files: _Ok())
    user = UserContext(user_id="u1", group_ids=[], role="member", namespace="team-a", authenticated=True)
    await pinakes.tool_import_agent_pack({"entries": []}, [{"path": "entries/a.md", "content": "body"}], user=user)
    assert seen["body"]["entries"] == [{"path": "entries/a.md", "content": "body"}]


def test_cli_pack_paths_cannot_leave_the_pack_directory(tmp_path):
    from mnemos.tools import agent_pack

    root = tmp_path / "pack"
    root.mkdir()
    assert agent_pack._safe_child(root, "entries/a.md") == (root / "entries" / "a.md").resolve()
    for bad in ("../x.md", "/etc/x", "", "entries/../../x"):
        with pytest.raises(ValueError):
            agent_pack._safe_child(root, bad)
