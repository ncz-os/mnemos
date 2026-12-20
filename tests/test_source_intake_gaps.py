from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from mnemos.domain.intake.writers import IntakeWriters
from mnemos.domain.intake.connector import FetchLimits, FetchedDocument
from mnemos.domain.intake.connectors import single_url
from mnemos.domain.intake.connectors.local_directory import LocalDirectoryConnector
from mnemos.domain.intake.connectors.single_url import SingleURLConnector
from mnemos.domain.intake.pipeline import IntakeEngine


class _DirectoryFiles(LocalDirectoryConnector):
    """Exercise the directory connector through the intake engine."""


@pytest.mark.asyncio
async def test_local_directory_current_single_file_behavior_and_j6c_cases(tmp_path):
    (tmp_path / "a.md").write_text("A")
    (tmp_path / "b.md").write_text("B")
    connector = _DirectoryFiles()
    cfg = await connector.validate_config({"path": str(tmp_path), "glob": "*.md"})
    doc = await connector.fetch(cfg, since=None, limits=FetchLimits())
    assert isinstance(doc, FetchedDocument)
    assert doc.ref == "a.md"


@pytest.mark.asyncio
@pytest.mark.parametrize("pattern", ["*.md"])
async def test_j6c_directory_enumerates_multiple_files(tmp_path, pattern):
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    (tmp_path / "a.md").write_text("A")
    (tmp_path / "b.md").write_text("B")
    repo = InMemorySourceIntakeRepository()
    await repo.register_source(
        None,
        source_id="dir",
        connector="local_directory",
        config={"path": str(tmp_path), "glob": pattern},
        namespace="n",
        owner_id="o",
        created_at="2026-01-01T00:00:00.000000Z",
        enabled=True,
        schedule_minutes=60,
    )

    class Writer:
        memories = []

        async def write_intake_memory(self, tx, **kwargs):
            self.memories.append(kwargs)

    class Audit:
        async def write_intake_audit(self, tx, **kwargs):
            pass

    writer = Writer()
    engine = IntakeEngine(repo, {"local_directory": LocalDirectoryConnector()}, writer, Audit())
    first = await engine.pull(None, "dir")
    assert first.status == "created"
    assert first.processed_count == 2
    assert {item["origin"]["ref"] for item in writer.memories} == {"a.md", "b.md"}
    second = await engine.pull(None, "dir")
    assert second.status == "dedup_hit"
    assert second.processed_count == 2
    assert len(writer.memories) == 2


@pytest.mark.asyncio
async def test_j6c_mixed_refusals_empty_directory_and_unsafe_entries(tmp_path):
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    outside = tmp_path.parent / "outside-j6c.md"
    outside.write_text("outside")
    (tmp_path / "escape.md").symlink_to(outside)
    (tmp_path / "large.md").write_text("x" * 20)
    (tmp_path / "good.md").write_text("good")
    repo = InMemorySourceIntakeRepository()
    await repo.register_source(
        None,
        source_id="dir",
        connector="local_directory",
        config={"path": str(tmp_path), "glob": "*.md"},
        namespace="n",
        owner_id="o",
        created_at="2026-01-01T00:00:00.000000Z",
        enabled=True,
        schedule_minutes=60,
    )

    class Writer:
        memories = []

        async def write_intake_memory(self, tx, **kwargs):
            self.memories.append(kwargs)

    class Audit:
        async def write_intake_audit(self, tx, **kwargs):
            pass

    writer = Writer()
    engine = IntakeEngine(repo, {"local_directory": LocalDirectoryConnector()}, writer, Audit(), max_bytes=10)
    result = await engine.pull(None, "dir")
    assert result.status == "partial" and result.processed_count == 1 and result.refused_count == 2
    assert [row["origin"]["ref"] for row in writer.memories] == ["good.md"]

    empty = tmp_path / "empty"
    empty.mkdir()
    await repo.register_source(
        None,
        source_id="empty",
        connector="local_directory",
        config={"path": str(empty)},
        namespace="n",
        owner_id="o",
        created_at="2026-01-01T00:00:00.000000Z",
        enabled=True,
        schedule_minutes=60,
    )
    before = await repo.get_source(None, "empty")
    assert (await engine.pull(None, "empty")).status == "no_match"
    after = await repo.get_source(None, "empty")
    assert after.last_status == before.last_status and after.last_pull_at == before.last_pull_at


@pytest.mark.asyncio
async def test_j6c_unreadable_file_does_not_abort_following_files(tmp_path, monkeypatch):
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    (tmp_path / "a.md").write_text("A")
    (tmp_path / "b.md").write_text("B")
    original_open = __import__("os").open

    def selective_open(path, flags, *args, **kwargs):
        if str(path).endswith("a.md"):
            raise PermissionError("unreadable")
        return original_open(path, flags, *args, **kwargs)

    monkeypatch.setattr("mnemos.domain.intake.connectors.local_directory.os.open", selective_open)
    repo = InMemorySourceIntakeRepository()
    await repo.register_source(
        None,
        source_id="dir",
        connector="local_directory",
        config={"path": str(tmp_path)},
        namespace="n",
        owner_id="o",
        created_at="2026-01-01T00:00:00.000000Z",
        enabled=True,
        schedule_minutes=60,
    )

    class Writer:
        memories = []

        async def write_intake_memory(self, tx, **kwargs):
            self.memories.append(kwargs)

    class Audit:
        async def write_intake_audit(self, tx, **kwargs):
            pass

    writer = Writer()
    result = await IntakeEngine(repo, {"local_directory": LocalDirectoryConnector()}, writer, Audit()).pull(None, "dir")
    assert result.status == "partial" and result.refused_count == 1
    assert [row["origin"]["ref"] for row in writer.memories] == ["b.md"]


@pytest.mark.asyncio
@pytest.mark.parametrize("url", ["ftp://example.test/a", "file:///etc/passwd", "gopher://example.test/"])
async def test_url_schemes_are_refused_at_registration(url):
    with pytest.raises(ValueError):
        await SingleURLConnector().validate_config({"url": url})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.0.0.2",
        "169.254.1.1",
        "100.64.0.2",
        "224.0.0.1",
        "240.0.0.1",
        "0.0.0.0",
        "::1",
        "fe80::1",
        "ff02::1",
        "2001:db8::1",
        "::ffff:169.254.169.254",
        "169.254.169.254",
    ],
)
async def test_url_address_classes_are_refused(monkeypatch, address):
    from mnemos.core import net_validation

    async def resolve(_host):
        return [address]

    monkeypatch.setattr(net_validation, "_resolve_addrs", resolve)
    with pytest.raises(Exception):
        await single_url.make_untrusted_client("http://peer.example/", policy=single_url.FEDERATION_POLICY, timeout=1)


@pytest.mark.asyncio
async def test_url_resolves_once_and_pins_validated_address(monkeypatch):
    from mnemos.core import net_validation, safe_http

    calls = []

    async def resolve(host):
        calls.append(host)
        return ["8.8.8.8"]

    monkeypatch.setattr(net_validation, "_resolve_addrs", resolve)
    client, validated = await safe_http.make_untrusted_client(
        "https://peer.example/doc", policy=safe_http.FEDERATION_POLICY, timeout=1
    )
    try:
        assert validated.resolved_ip == "8.8.8.8"
        assert calls == ["peer.example"]
        assert client._transport._pool._network_backend is not None
    finally:
        await client.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize("url", ["https://alice:secret@example.test/a", "http://:pass@example.test/"])
async def test_url_userinfo_is_refused(url):
    with pytest.raises(ValueError):
        await SingleURLConnector().validate_config({"url": url})


@pytest.mark.asyncio
async def test_url_redirect_is_not_followed_or_forwarded(monkeypatch):
    seen = []

    async def factory(url, *, policy, timeout):
        def respond(request):
            seen.append(request)
            return httpx.Response(302, headers={"location": "https://other.example/"})

        return httpx.AsyncClient(transport=httpx.MockTransport(respond), follow_redirects=False), type(
            "V", (), {"url": url}
        )()

    monkeypatch.setattr(single_url, "make_untrusted_client", factory)
    connector = SingleURLConnector()
    cfg = await connector.validate_config({"url": "https://example.test/doc"})
    result = await connector.fetch(cfg, since=None, limits=FetchLimits())
    assert result.reason == "redirect_cap"
    assert len(seen) == 1
    assert "authorization" not in seen[0].headers
    assert "cookie" not in seen[0].headers


@pytest.mark.asyncio
async def test_url_content_is_written_without_added_framing(monkeypatch):
    async def factory(url, *, policy, timeout):
        transport = httpx.MockTransport(
            lambda request: httpx.Response(200, headers={"content-type": "text/plain"}, content=b"plain source")
        )
        return httpx.AsyncClient(transport=transport), type("V", (), {"url": url})()

    monkeypatch.setattr(single_url, "make_untrusted_client", factory)
    connector = SingleURLConnector()
    cfg = await connector.validate_config({"url": "https://example.test/doc"})
    fetched = await connector.fetch(cfg, since=None, limits=FetchLimits())
    assert fetched.content == b"plain source"


@pytest.mark.asyncio
async def test_url_size_and_time_bounds(monkeypatch):
    async def factory(url, *, policy, timeout):
        async def respond(request):
            await asyncio.sleep(0.05)
            return httpx.Response(200, headers={"content-type": "text/plain"}, content=b"0123456789")

        return httpx.AsyncClient(transport=httpx.MockTransport(respond)), type("V", (), {"url": url})()

    monkeypatch.setattr(single_url, "make_untrusted_client", factory)
    connector = SingleURLConnector()
    cfg = await connector.validate_config({"url": "https://example.test/doc"})
    assert (await connector.fetch(cfg, since=None, limits=FetchLimits(max_bytes=4))).reason == "size_bound"
    assert (await connector.fetch(cfg, since=None, limits=FetchLimits(timeout_seconds=0.001))).reason == "time_bound"


@pytest.mark.asyncio
async def test_real_sqlite_intake_end_to_end_and_required_audit(tmp_path, monkeypatch):
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.persistence.sqlite import _fetch_all, _fetch_one
    from tests.persistence._embedding_dim import provisioned_settings
    from types import SimpleNamespace

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-session-secret-with-sufficient-entropy")
    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "on")
    from mnemos.core import config

    monkeypatch.setattr(
        config,
        "get_settings",
        lambda: SimpleNamespace(server=SimpleNamespace(session_secret="test-session-secret-with-sufficient-entropy")),
    )
    backend = SqliteBackend(tmp_path / "intake.db", provisioned_settings())
    await backend.open()
    try:
        source_file = tmp_path / "source.md"
        source_file.write_text("first body")
        connector = LocalDirectoryConnector()
        cfg = {"path": str(tmp_path), "glob": "source.md"}
        async with backend.transactional() as tx:
            await backend.source_intake.register_source(
                tx,
                source_id="local-1",
                connector="local_directory",
                config=cfg,
                namespace="intake-test",
                owner_id="owner-1",
                created_at="2026-01-01T00:00:00.000000Z",
                enabled=True,
                schedule_minutes=60,
            )
        engine = IntakeEngine(
            backend.source_intake,
            {"local_directory": connector},
            IntakeWriters(backend),
            IntakeWriters(backend),
        )

        async def pull():
            async with backend.transactional() as tx:
                return await engine.pull(tx, "local-1", manual=True)

        first = await pull()
        async with backend.transactional() as tx:
            rows = await _fetch_all(tx.conn, "SELECT * FROM memories")
            audits = await _fetch_all(tx.conn, "SELECT op FROM memory_audit_chain")
        assert first.status == "created"
        row = rows[0]
        meta = json.loads(row["metadata"])
        assert row["namespace"] == "intake-test" and row["owner_id"] == "owner-1"
        assert row["category"] == "raw"
        assert meta["origin"]["ref"] == "source.md"
        assert meta["origin"]["content_hash"] == first.content_hash
        assert len(audits) == 2
        assert audits[0]["op"] == "create"
        assert (await pull()).status == "unchanged"
        async with backend.transactional() as tx:
            assert (await _fetch_one(tx.conn, "SELECT COUNT(*) AS n FROM memories"))["n"] == 1
            assert (await _fetch_one(tx.conn, "SELECT COUNT(*) AS n FROM memory_audit_chain"))["n"] == 4
        source_file.write_text("edited body")
        assert (await pull()).status == "created"

        class BrokenAudit:
            async def write_intake_audit(self, tx, *, op, payload):
                raise RuntimeError("audit unavailable")

        monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
        failing = IntakeEngine(
            backend.source_intake, {"local_directory": connector}, IntakeWriters(backend), BrokenAudit()
        )
        with pytest.raises(RuntimeError):
            async with backend.transactional() as tx:
                await failing.pull(tx, "local-1")
    finally:
        await backend.close()


def test_intake_disabled_rollout_hooks_manual_and_rest(monkeypatch):
    from mnemos.api import lifecycle_hooks
    from mnemos.api.routes import intake as rest_intake
    from mnemos.domain.intake.pipeline import IntakeEngine
    from mnemos.persistence.intake import InMemorySourceIntakeRepository

    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "off")
    registrations = []
    monkeypatch.setattr(lifecycle_hooks.lifecycle, "register_lifespan_worker", lambda *a, **k: registrations.append(a))
    monkeypatch.setattr(lifecycle_hooks, "_registered", False)
    lifecycle_hooks.register_lifespan_hooks()
    factory = next(args[1] for args in registrations if args[0] == "source intake worker")
    assert factory(None) is None
    engine = IntakeEngine(InMemorySourceIntakeRepository(), {}, object(), object())
    with pytest.raises(RuntimeError, match="disabled"):
        asyncio.run(engine.pull(None, "missing", manual=True))
    monkeypatch.setattr(rest_intake, "intake_enabled", lambda: False)
    from types import SimpleNamespace
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as error:
        asyncio.run(rest_intake.pull_source("missing", SimpleNamespace()))
    assert error.value.status_code == 409
