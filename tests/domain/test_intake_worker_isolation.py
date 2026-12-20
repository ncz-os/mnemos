from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from mnemos.workers import intake as intake_mod


class _Tx:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, *exc):
        return False


def _source(source_id):
    return SimpleNamespace(
        source_id=source_id, enabled=True, schedule_minutes=1, last_status=None, last_pull_at=None, failure_count=0
    )


@pytest.mark.asyncio
async def test_one_failing_pull_does_not_stop_the_others(monkeypatch):
    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "on")

    class Repo:
        async def list_sources(self, tx, **kw):
            return [_source("bad"), _source("good")]

    class Engine:
        repository = Repo()

        async def pull(self, tx, source_id):
            if source_id == "bad":
                raise RuntimeError("boom")
            return SimpleNamespace(status="created", source_id=source_id)

    worker = intake_mod.IntakeWorker(Engine(), _Tx)
    results = await worker.tick()
    assert [r.source_id for r in results] == ["good"]


@pytest.mark.asyncio
async def test_loop_survives_a_failing_tick_and_stops_on_cancel(monkeypatch):
    monkeypatch.setenv("MNEMOS_SOURCE_INTAKE_ENABLED", "on")
    calls = []

    class FailingWorker:
        def __init__(self, *a, **k):
            pass

        async def tick(self):
            calls.append(1)
            raise RuntimeError("db down")

    monkeypatch.setattr(intake_mod, "IntakeWorker", FailingWorker)
    backend = SimpleNamespace(
        source_intake=object(), intake_memory_writer=object(), intake_audit_writer=object(), transactional=_Tx
    )
    task = asyncio.create_task(intake_mod.intake_worker_loop(backend, interval_seconds=0.01))
    await asyncio.sleep(0.1)
    assert len(calls) >= 2  # kept running after the first failure
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
