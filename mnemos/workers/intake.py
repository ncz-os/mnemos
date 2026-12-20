"""Scheduled source-intake worker with an explicit default-off switch."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

from mnemos.core.config import source_intake_enabled_env

logger = logging.getLogger(__name__)


def intake_enabled() -> bool:
    return source_intake_enabled_env().strip().lower() in {"1", "true", "yes", "on"}


class IntakeWorker:
    def __init__(self, engine: Any, transaction_factory: Any, *, concurrency: int = 4, max_sources: int = 50) -> None:
        if concurrency < 1 or max_sources < 1:
            raise ValueError("worker bounds must be positive")
        self.engine = engine
        self.transaction_factory = transaction_factory
        self.concurrency = concurrency
        self.max_sources = max_sources

    async def tick(self, *, now: datetime | None = None) -> list[Any]:
        if not intake_enabled():
            return []
        now = now or datetime.now(timezone.utc)
        async with self.transaction_factory() as tx:
            sources = await self.engine.repository.list_sources(tx, limit=min(self.max_sources, 500), enabled=True)
        due = [source for source in sources[: self.max_sources] if source.enabled and self._due(source, now)]
        semaphore = asyncio.Semaphore(self.concurrency)

        async def run(source: Any) -> Any:
            async with semaphore:
                async with self.transaction_factory() as tx:
                    return await self.engine.pull(tx, source.source_id)

        results = await asyncio.gather(*(run(source) for source in due), return_exceptions=True)
        for source, result in zip(due, results, strict=True):
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                logger.warning("source intake pull failed for %s: %s", source.source_id, type(result).__name__)
        return [r for r in results if not isinstance(r, BaseException)]

    @staticmethod
    def _due(source: Any, now: datetime) -> bool:
        if source.schedule_minutes is None or source.last_status == "failed":
            return False
        if source.last_pull_at is None:
            return True
        try:
            last = datetime.fromisoformat(source.last_pull_at.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return True
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        interval = source.schedule_minutes * 60 * (2 ** max(source.failure_count - 1, 0))
        interval = min(interval, 24 * 60 * 60)
        return (now - last).total_seconds() >= interval


async def intake_worker_loop(backend: Any, *, interval_seconds: float = 30.0) -> None:
    """Run bounded scheduler ticks until the API lifespan cancels this task."""
    from mnemos.domain.intake.connectors import CONNECTORS
    from mnemos.domain.intake.pipeline import IntakeEngine
    from mnemos.domain.intake.writers import IntakeWriters

    writer = IntakeWriters(backend)
    engine = IntakeEngine(
        backend.source_intake,
        CONNECTORS,
        writer,
        writer,
    )
    worker = IntakeWorker(engine, backend.transactional)
    while True:
        if intake_enabled():
            try:
                await worker.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # one bad tick must not end the worker for the life of the process
                logger.warning("source intake tick failed: %s", type(exc).__name__)
        await asyncio.sleep(interval_seconds)
