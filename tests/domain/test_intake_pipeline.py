from __future__ import annotations

import hashlib
from typing import Any

import pytest

from mnemos.domain.intake.connector import FetchedDocument, FetchLimits, FetchRefusal, IntakeConnector
from mnemos.domain.intake.pipeline import IntakeEngine, normalize_content
from mnemos.persistence.intake import InMemorySourceIntakeRepository
from mnemos.workers.intake import IntakeWorker, intake_enabled

AT = "2026-01-02T03:04:05.000000Z"


class Connector(IntakeConnector):
    name = "fake"

    def __init__(self, outcome: Any = None) -> None:
        self.outcome = outcome or FetchedDocument("hello  \n", "fake://doc", retrieved_at=AT)

    async def validate_config(self, config):
        return config

    async def fetch(self, cfg, *, since, limits: FetchLimits):
        assert limits.max_bytes > 0
        return self.outcome


class MemoryWriter:
    def __init__(self):
        self.rows = []

    async def write_intake_memory(self, tx, **kwargs):
        self.rows.append(kwargs)


class AuditWriter:
    def __init__(self):
        self.events = []

    async def write_intake_audit(self, tx, *, op, payload):
        self.events.append((op, payload))


async def source(repo, source_id="source-1"):
    return await repo.register_source(
        None,
        source_id=source_id,
        connector="fake",
        config={},
        namespace="docs",
        owner_id="operator",
        created_at=AT,
        enabled=True,
        schedule_minutes=60,
    )


@pytest.mark.asyncio
async def test_pipeline_creates_origin_then_skips_same_hash():
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo)
    engine = IntakeEngine(repo, {"fake": Connector()}, memory, audit)

    created = await engine.pull(None, "source-1")
    unchanged = await engine.pull(None, "source-1")

    assert created.status == "created"
    assert unchanged.status == "unchanged"
    assert len(memory.rows) == 1
    assert memory.rows[0]["content"] == "hello\n"
    assert memory.rows[0]["origin"]["content_hash"] == created.content_hash
    assert [event[0] for event in audit.events] == [
        "intake_created",
        "intake_pulled",
        "intake_unchanged",
        "intake_pulled",
    ]


@pytest.mark.asyncio
async def test_cross_source_duplicate_reuses_first_memory():
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo, "first")
    await source(repo, "second")
    engine = IntakeEngine(repo, {"fake": Connector()}, memory, audit)

    first = await engine.pull(None, "first")
    second = await engine.pull(None, "second")

    assert first.memory_id == second.memory_id
    assert second.status == "dedup_hit"
    assert len(memory.rows) == 1
    assert audit.events[-2][0] == "intake_dedup_hit"
    assert audit.events[-1][0] == "intake_pulled"


@pytest.mark.asyncio
async def test_refusal_does_not_write_and_transport_error_uses_backoff():
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo)
    engine = IntakeEngine(repo, {"fake": Connector(FetchRefusal("size_bound"))}, memory, audit)
    refused = await engine.pull(None, "source-1")
    assert refused.status == "size_bound"
    assert not memory.rows

    class Broken(Connector):
        async def fetch(self, cfg, *, since, limits):
            raise RuntimeError("sensitive details are not persisted")

    engine.connectors["fake"] = Broken()
    failed = await engine.pull(None, "source-1")
    stored = await repo.get_source(None, "source-1")
    assert failed.status == "retrying"
    assert failed.retry_after_seconds == 3600
    assert stored.last_error == "transport_failure"
    assert audit.events[-1][0] == "intake_failed"


@pytest.mark.asyncio
async def test_memory_write_failure_releases_hash_reservation():
    repo, audit = InMemorySourceIntakeRepository(), AuditWriter()
    await source(repo)

    class FailingMemory:
        async def write_intake_memory(self, tx, **kwargs):
            raise RuntimeError("write failed")

    engine = IntakeEngine(repo, {"fake": Connector()}, FailingMemory(), audit)
    result = await engine.pull(None, "source-1")
    stored = await repo.get_source(None, "source-1")
    assert result.status == "retrying"
    assert stored.last_content_hash is None
    digest = hashlib.sha256(b"hello\n").hexdigest()
    assert await repo.hash_seen(None, content_hash=digest) is None


def test_normalization_uses_nfc_and_one_trailing_newline():
    assert normalize_content("e\u0301  \r\ntext\t") == "é\ntext\n"


def test_worker_kill_switch_defaults_off(monkeypatch):
    monkeypatch.delenv("MNEMOS_SOURCE_INTAKE_ENABLED", raising=False)
    assert intake_enabled() is False
    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "on")
    assert intake_enabled() is True


@pytest.mark.asyncio
async def test_repeated_failures_grow_backoff_then_stop_at_max_attempts():
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo)

    class Broken(Connector):
        async def fetch(self, cfg, *, since, limits):
            raise RuntimeError("boom")

    engine = IntakeEngine(repo, {"fake": Broken()}, memory, audit, max_attempts=3, backoff_ceiling_seconds=5000)
    first = await engine.pull(None, "source-1")
    second = await engine.pull(None, "source-1")
    third = await engine.pull(None, "source-1")
    assert (first.status, second.status, third.status) == ("retrying", "retrying", "failed")
    assert (first.retry_after_seconds, second.retry_after_seconds) == (3600, 5000)
    assert third.retry_after_seconds == 5000


@pytest.mark.asyncio
async def test_oversize_after_normalization_is_refused():
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo)
    doc = FetchedDocument("x" * 10, "fake://doc", retrieved_at=AT)
    engine = IntakeEngine(repo, {"fake": Connector(doc)}, memory, audit, max_bytes=10)
    result = await engine.pull(None, "source-1")
    assert result.status == "size_bound"
    assert not memory.rows


class _Tx:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc):
        return False


@pytest.mark.asyncio
async def test_worker_skips_disabled_sources_and_is_inert_when_off(monkeypatch):
    repo, memory, audit = InMemorySourceIntakeRepository(), MemoryWriter(), AuditWriter()
    await source(repo, "on")
    await repo.register_source(
        None,
        source_id="off",
        connector="fake",
        config={},
        namespace="docs",
        owner_id="operator",
        created_at=AT,
        enabled=False,
        schedule_minutes=60,
    )
    engine = IntakeEngine(repo, {"fake": Connector()}, memory, audit)
    worker = IntakeWorker(engine, _Tx)

    monkeypatch.delenv("MNEMOS_SOURCE_INTAKE_ENABLED", raising=False)
    assert await worker.tick() == []
    assert not audit.events

    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "on")
    results = await worker.tick()
    assert [r.source_id for r in results] == ["on"]
    assert all(e[1]["source_id"] == "on" for e in audit.events)


def test_worker_due_tolerates_naive_timestamps():
    from datetime import datetime, timezone

    class S:
        schedule_minutes = 1
        last_status = "ok"
        failure_count = 0
        last_pull_at = "2026-01-02T03:04:05"

    assert IntakeWorker._due(S(), datetime(2026, 1, 3, tzinfo=timezone.utc)) is True
