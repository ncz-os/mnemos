from __future__ import annotations

import httpx
import pytest

from mnemos.domain.intake.connector import FetchLimits, FetchRefusal
from mnemos.domain.intake.connectors import CONNECTORS
from mnemos.domain.intake.connectors import single_url
from mnemos.domain.intake.connectors.local_directory import LocalDirectoryConnector
from mnemos.domain.intake.connectors.single_url import SingleURLConnector


@pytest.mark.asyncio
async def test_local_connector_orders_files_and_skips_symlinks_and_oversize(tmp_path):
    (tmp_path / "b.md").write_text("# Bravo\ntext")
    (tmp_path / "a.md").write_text("# Alpha\ntext")
    outside = tmp_path.parent / "outside.md"
    outside.write_text("outside")
    (tmp_path / "0.md").symlink_to(outside)
    connector = LocalDirectoryConnector()
    cfg = await connector.validate_config({"path": str(tmp_path), "glob": "*.md"})
    result = await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=100))
    assert result.ref == "a.md"
    assert result.title == "Alpha"
    assert isinstance(CONNECTORS["local_directory"], LocalDirectoryConnector)
    assert isinstance(CONNECTORS["single_url"], SingleURLConnector)


@pytest.mark.asyncio
async def test_local_connector_skips_oversize_and_labels_refusals(tmp_path):
    connector = LocalDirectoryConnector()
    cfg = await connector.validate_config({"path": str(tmp_path), "glob": "*.md"})
    empty = await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=100))
    assert isinstance(empty, FetchRefusal) and empty.reason == "no_match"
    (tmp_path / "big.md").write_text("x" * 500)
    (tmp_path / "small.md").write_text("# Small")
    got = await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=100))
    assert got.ref == "small.md"
    (tmp_path / "small.md").unlink()
    only_big = await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=100))
    assert isinstance(only_big, FetchRefusal) and only_big.reason == "size_bound"


@pytest.mark.asyncio
async def test_local_connector_refuses_unreadable_root_escape(tmp_path):
    outside = tmp_path.parent / "outside.txt"
    outside.write_text("no")
    (tmp_path / "link.txt").symlink_to(outside)
    connector = LocalDirectoryConnector()
    cfg = await connector.validate_config({"path": str(tmp_path), "glob": "*.txt"})
    result = await connector.fetch(cfg, since=None, limits=FetchLimits())
    assert isinstance(result, FetchRefusal)


@pytest.mark.asyncio
async def test_url_connector_uses_safe_factory_and_bounds_response(monkeypatch):
    calls = {}

    async def fake_factory(url, *, policy, timeout):
        calls.update(url=url, policy=policy, timeout=timeout)
        transport = httpx.MockTransport(
            lambda request: httpx.Response(200, headers={"content-type": "text/plain"}, content=b"hello")
        )
        return httpx.AsyncClient(transport=transport, follow_redirects=False), type("V", (), {"url": url})()

    monkeypatch.setattr(single_url, "make_untrusted_client", fake_factory)
    connector = SingleURLConnector()
    cfg = await connector.validate_config({"url": "https://example.test/doc"})
    result = await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=20, timeout_seconds=2))
    assert result.content == b"hello"
    assert calls["policy"].untrusted is True
    assert calls["timeout"] == 2


@pytest.mark.asyncio
async def test_url_connector_returns_content_type_and_redirect_refusals(monkeypatch):
    async def run_response(status, headers):
        async def fake_factory(url, *, policy, timeout):
            transport = httpx.MockTransport(lambda request: httpx.Response(status, headers=headers, content=b"x"))
            return httpx.AsyncClient(transport=transport), type("V", (), {"url": url})()

        monkeypatch.setattr(single_url, "make_untrusted_client", fake_factory)
        connector = SingleURLConnector()
        cfg = await connector.validate_config({"url": "https://example.test/doc"})
        return await connector.fetch(cfg, since=None, limits=FetchLimits())

    assert (await run_response(200, {"content-type": "application/pdf"})).reason == "content_type"
    assert (
        await run_response(302, {"location": "https://elsewhere.test/", "content-type": "text/plain"})
    ).reason == "redirect_cap"
