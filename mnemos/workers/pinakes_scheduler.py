"""Master scheduler for PINAKES upkeep: one loop, a task registry, shared limits.

The scheduler runs two kinds of work on a timer, both off by default:

* ``morpheus-discovery``: admit one queued MORPHEUS run per namespace through
  the normal admission path, so every existing limit still applies.
* ``compile-new``: compile memories that no record cites yet, with the model
  configured for PINAKES compile.

One loop, one switch set, one daily token budget. A task is a small object
with a name, an interval and an async ``run``; the second kind of upkeep
(refreshing records whose sources changed) is meant to be one more task here.

Run history sits behind :class:`ScheduleStore`. This module ships the
in-memory store: a restart forgets when each task last ran, so a restart can
run a task one window early. A database-backed store can replace it without
touching the tasks.

Safety, in order of how often it matters:

* Off unless the lifecycle flags allow it (``resolve_lifecycle_switch``): the
  global flag AND the scheduler flag on, the kill switch off. The kill switch
  is re-read every tick, so it stops work without a restart.
* A failed task backs off exponentially (capped at 24 hours) and never ends
  the loop.
* Compile stops for the day once the token budget is spent.
* A memory the model produced nothing for is not retried by this process.
* Run the scheduler in ONE API process. Two would both call the model for the
  same sources; the write is still fenced by the record revision, so nothing
  is corrupted, tokens are just wasted.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol

from mnemos.core.config import pinakes_scheduler_settings

logger = logging.getLogger(__name__)

#: Longest wait after repeated failures.
MAX_BACKOFF_SECONDS = 24 * 60 * 60

#: Memories shorter than this carry too little to compile.
MIN_COMPILE_CHARS = 40

#: Pages of recent memories scanned per tick when looking for uncited ones.
MAX_SELECTION_PAGES = 20

#: Text the system writes about itself. Compiling it records noise, and compiling
#: MORPHEUS output feeds the consolidator its own summaries.
_MACHINE_PREFIXES = (
    "MORPHEUS synthesis",
    "Compaction summary",
    "Session context snapshot",
    "AUTO-CAPTURED GIT ACTIVITY",
)
_MACHINE_SUBCATEGORIES = frozenset({"morpheus-synthesis"})


def _machine_generated(content: str, subcategory: str) -> bool:
    if subcategory in _MACHINE_SUBCATEGORIES:
        return True
    head = content.lstrip()
    if head.startswith("[BEGIN UNTRUSTED MEMORY DATA"):
        head = head.split("]", 1)[-1].lstrip()
    return head.startswith(_MACHINE_PREFIXES)


@dataclass(frozen=True)
class SchedulerConfig:
    namespaces: tuple[str, ...] = ()
    tick_seconds: float = 30.0
    morpheus_interval_seconds: float = 0.0
    compile_interval_seconds: float = 0.0
    compile_batch: int = 10
    daily_token_budget: int = 200_000
    morpheus_window_hours: int = 24
    morpheus_cluster_min_size: int = 3

    @classmethod
    def from_settings(cls, values: dict[str, Any] | None = None) -> "SchedulerConfig":
        raw = pinakes_scheduler_settings() if values is None else values
        return cls(**raw)


@dataclass(frozen=True)
class TaskOutcome:
    status: str  # "ok", "skipped", "empty"
    detail: str = ""
    tokens: int = 0


class ScheduleStore(Protocol):
    """Run history and the daily token ledger."""

    def last_run(self, key: str) -> float | None: ...
    def failures(self, key: str) -> int: ...
    def record(self, key: str, *, at: float, ok: bool) -> None: ...
    def tokens_today(self, now: datetime) -> int: ...
    def add_tokens(self, now: datetime, tokens: int) -> None: ...


class InMemoryScheduleStore:
    def __init__(self) -> None:
        self._last: dict[str, float] = {}
        self._failures: dict[str, int] = {}
        self._day: str | None = None
        self._tokens = 0

    def last_run(self, key: str) -> float | None:
        return self._last.get(key)

    def failures(self, key: str) -> int:
        return self._failures.get(key, 0)

    def record(self, key: str, *, at: float, ok: bool) -> None:
        self._last[key] = at
        self._failures[key] = 0 if ok else self._failures.get(key, 0) + 1

    def _roll(self, now: datetime) -> None:
        day = now.astimezone(timezone.utc).strftime("%Y-%m-%d")
        if day != self._day:
            self._day = day
            self._tokens = 0

    def tokens_today(self, now: datetime) -> int:
        self._roll(now)
        return self._tokens

    def add_tokens(self, now: datetime, tokens: int) -> None:
        self._roll(now)
        self._tokens += max(0, int(tokens))


class SchedulerTask(Protocol):
    name: str

    def interval(self, config: SchedulerConfig) -> float: ...

    async def run(self, backend: Any, config: SchedulerConfig, namespace: str, *, budget_left: int) -> TaskOutcome: ...


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return getattr(row, key, default)


class MorpheusDiscoveryTask:
    name = "morpheus-discovery"

    def interval(self, config: SchedulerConfig) -> float:
        return config.morpheus_interval_seconds

    async def run(self, backend: Any, config: SchedulerConfig, namespace: str, *, budget_left: int) -> TaskOutcome:
        from mnemos.core.extras import is_extra_installed
        from mnemos.persistence.morpheus_queue import (
            MorpheusQueue,
            MorpheusQueueConflict,
            MorpheusQueueFull,
            MorpheusQueueUnavailable,
            queue_served_by,
        )

        if not is_extra_installed("morpheus") or not queue_served_by(backend):
            return TaskOutcome("skipped", "morpheus queue not available")
        try:
            admission = await MorpheusQueue(backend).admit_run(
                window_hours=config.morpheus_window_hours,
                cluster_min_size=config.morpheus_cluster_min_size,
                config={"consolidate": False, "extract": False, "extract_verify": False},
                namespace=namespace,
                triggered_by="cron",
            )
        except (MorpheusQueueConflict, MorpheusQueueFull) as exc:
            return TaskOutcome("skipped", str(exc))
        except MorpheusQueueUnavailable as exc:
            return TaskOutcome("skipped", str(exc))
        return TaskOutcome("ok", f"admitted run {admission.run_id}")


class CompileNewTask:
    """Compile memories that no record cites yet."""

    name = "compile-new"

    def __init__(self, model_factory: Any = None) -> None:
        self._model_factory = model_factory
        self._attempted: set[tuple[str, str]] = set()

    def interval(self, config: SchedulerConfig) -> float:
        return config.compile_interval_seconds

    async def _uncited(self, backend: Any, namespace: str, limit: int) -> list[tuple[str, str]]:
        from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

        visibility = VisibilityFilter(
            scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=namespace
        )
        found: list[tuple[str, str]] = []
        page = limit * 5
        async with backend.transactional(readonly=True) as tx:
            for offset in range(0, page * MAX_SELECTION_PAGES, page):
                rows, _total = await backend.memories.list_memories(
                    tx, visibility=visibility, limit=page, offset=offset, exclude_superseded=True
                )
                if not rows:
                    break
                for row in rows:
                    memory_id = str(_row_get(row, "id", ""))
                    content = str(_row_get(row, "content", "") or "")
                    if not memory_id or len(content.strip()) < MIN_COMPILE_CHARS:
                        continue
                    if _machine_generated(content, str(_row_get(row, "subcategory", "") or "")):
                        continue
                    marker = (memory_id, str(_row_get(row, "content_hash", "") or len(content)))
                    if marker in self._attempted:
                        continue
                    cited = await backend.pinakes_records.records_for_source(
                        tx, source_memory_id=memory_id, namespace=namespace
                    )
                    if cited:
                        continue
                    found.append(marker)
                    if len(found) >= limit:
                        return found
        return found

    async def run(self, backend: Any, config: SchedulerConfig, namespace: str, *, budget_left: int) -> TaskOutcome:
        from mnemos.core.config import pinakes_compile_enabled
        from mnemos.domain.pinakes.llm_compiler import model_compiler_from_settings
        from mnemos.persistence.pinakes_compiler import PinakesCompiler

        if budget_left <= 0:
            return TaskOutcome("skipped", "daily token budget spent")
        if not pinakes_compile_enabled():
            return TaskOutcome("skipped", "compile is disabled")
        batch = await self._uncited(backend, namespace, config.compile_batch)
        if not batch:
            return TaskOutcome("empty", "nothing to compile")
        # Mark first: a batch the model cannot use is not retried by this process.
        self._attempted.update(batch)
        factory = self._model_factory or model_compiler_from_settings
        model = factory()
        compiler = PinakesCompiler.from_backend(backend, model)
        plans = await compiler.compile_sources(namespace=namespace, memory_ids=[memory_id for memory_id, _ in batch])
        usage = model.usage
        return TaskOutcome(
            "ok",
            f"compiled {len(plans)} record(s) from {len(batch)} memories",
            tokens=usage.prompt_tokens + usage.completion_tokens,
        )


@dataclass
class PinakesScheduler:
    backend: Any
    config: SchedulerConfig
    store: ScheduleStore = field(default_factory=InMemoryScheduleStore)
    tasks: tuple[Any, ...] = field(default_factory=lambda: (MorpheusDiscoveryTask(), CompileNewTask()))

    @staticmethod
    def allowed() -> bool:
        from mnemos.persistence.base import lifecycle_switch_environment, resolve_lifecycle_switch

        return resolve_lifecycle_switch(**lifecycle_switch_environment())

    def _due(self, task: Any, namespace: str, clock: float) -> bool:
        interval = task.interval(self.config)
        if interval <= 0:
            return False
        key = f"{task.name}:{namespace}"
        last = self.store.last_run(key)
        if last is None:
            return True
        wait = min(interval * (2 ** self.store.failures(key)), MAX_BACKOFF_SECONDS)
        return clock - last >= wait

    async def tick(
        self, *, now: datetime | None = None, clock: float | None = None
    ) -> list[tuple[str, str, TaskOutcome]]:
        """Run every due task once. Returns ``(task, namespace, outcome)`` rows."""
        if not self.allowed():
            return []
        now = now or datetime.now(timezone.utc)
        clock = time.monotonic() if clock is None else clock
        done: list[tuple[str, str, TaskOutcome]] = []
        for task in self.tasks:
            for namespace in self.config.namespaces:
                if not self.allowed():  # the kill switch can flip mid-tick
                    return done
                if not self._due(task, namespace, clock):
                    continue
                key = f"{task.name}:{namespace}"
                budget_left = self.config.daily_token_budget - self.store.tokens_today(now)
                try:
                    outcome = await task.run(self.backend, self.config, namespace, budget_left=budget_left)
                    self.store.record(key, at=clock, ok=True)
                    self.store.add_tokens(now, outcome.tokens)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # one task failing never ends the loop
                    outcome = TaskOutcome("failed", type(exc).__name__)
                    self.store.record(key, at=clock, ok=False)
                    logger.warning(
                        "pinakes scheduler task %s failed for %s: %s %s",
                        task.name,
                        namespace,
                        type(exc).__name__,
                        str(exc)[:200],
                    )
                logger.info(
                    "pinakes scheduler task=%s namespace=%s status=%s tokens=%s detail=%s",
                    task.name,
                    namespace,
                    outcome.status,
                    outcome.tokens,
                    outcome.detail,
                )
                done.append((task.name, namespace, outcome))
        return done


def scheduler_configured(config: SchedulerConfig) -> bool:
    """True when at least one namespace and one task interval are set."""
    return bool(config.namespaces) and (config.morpheus_interval_seconds > 0 or config.compile_interval_seconds > 0)


async def pinakes_scheduler_loop(backend: Any, *, config: SchedulerConfig | None = None) -> None:
    config = config or SchedulerConfig.from_settings()
    scheduler = PinakesScheduler(backend, config)
    while True:
        try:
            await scheduler.tick()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("pinakes scheduler tick failed: %s", type(exc).__name__)
        await asyncio.sleep(config.tick_seconds)
