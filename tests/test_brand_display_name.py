"""The product is displayed as NCZ MNEMOS; machine names stay ``mnemos``."""

from __future__ import annotations

from typer.testing import CliRunner

from mnemos.cli.main import app


def test_cli_banner_and_version_use_the_display_name() -> None:
    runner = CliRunner()
    assert "NCZ MNEMOS" in runner.invoke(app, ["--help"]).output
    for args in (["--version"], ["version"]):
        out = runner.invoke(app, args).output
        assert out.startswith("NCZ MNEMOS "), out


def test_consent_heading_uses_the_display_name() -> None:
    from mnemos.mcp import oauth

    page = oauth._consent_page({})
    assert "<h1>Authorize NCZ MNEMOS MCP</h1>" in page


def test_server_machine_name_is_unchanged() -> None:
    from mnemos.mcp.stdio import app as mcp_app

    assert mcp_app.name == "mnemos"
