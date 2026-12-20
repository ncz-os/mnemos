"""The PINAKES upkeep scheduler: switches, due times, backoff, budget, settings.

Task bodies are covered against live engines in
``tests/persistence/test_pinakes_compiler_contract.py``; here the tasks are
fakes so the scheduling rules stand alone.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from mnemos.core.config import pinakes_scheduler_settings
from mnemos.workers.pinakes_scheduler import (
    InMemoryScheduleStore,
    PinakesScheduler,
    SchedulerConfig,
    TaskOutcome,
    scheduler_configured,
)

ON = {
    "MNEMOS_PINAKES_LIFECYCLE_ENABLED": "true",
    "MNEMOS_MORPHEUS_SCHEDULED_ENABLED": "true",
}
NOW = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


class FakeTask:
    def __init__(self, name: str = "fake", interval: float = 60.0, outcome: Any = None, fail: bool = False) -> None:
        self.name = name
        self._interval = interval
        self._outcome = outcome or TaskOutcome("ok", "done", tokens=10)
        self._fail = fail
        self.calls: list[tuple[str, int]] = []

    def interval(self, config: SchedulerConfig) -> float:
        return self._interval

    async def run(self, backend: Any, config: SchedulerConfig, namespace: str, *, budget_left: int) -> TaskOutcome:
        self.calls.append((namespace, budget_left))
        if self._fail:
            raise RuntimeError("boom")
        return self._outcome


def _scheduler(monkeypatch: pytest.MonkeyPatch, *tasks: Any, env: dict[str, str] | None = ON, **config: Any):
    for key in (
        "MNEMOS_PINAKES_LIFECYCLE_ENABLED",
        "MNEMOS_MORPHEUS_SCHEDULED_ENABLED",
        "MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in (env or {}).items():
        monkeypatch.setenv(key, value)
    values: dict[str, Any] = {"namespaces": ("ns1",), "daily_token_budget": 100}
    values.update(config)
    return PinakesScheduler(object(), SchedulerConfig(**values), InMemoryScheduleStore(), tasks)


@pytest.mark.asyncio
async def test_nothing_runs_unless_both_flags_are_on(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask()
    assert await _scheduler(monkeypatch, task, env={}).tick(now=NOW, clock=0.0) == []
    only_global = {"MNEMOS_PINAKES_LIFECYCLE_ENABLED": "true"}
    assert await _scheduler(monkeypatch, task, env=only_global).tick(now=NOW, clock=0.0) == []
    assert task.calls == []


@pytest.mark.asyncio
async def test_the_kill_switch_wins_over_both_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask()
    env = {**ON, "MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH": "true"}
    assert await _scheduler(monkeypatch, task, env=env).tick(now=NOW, clock=0.0) == []
    assert task.calls == []


@pytest.mark.asyncio
async def test_a_task_runs_once_per_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask(interval=60.0)
    scheduler = _scheduler(monkeypatch, task)
    assert len(await scheduler.tick(now=NOW, clock=0.0)) == 1
    assert await scheduler.tick(now=NOW, clock=30.0) == []
    assert len(await scheduler.tick(now=NOW, clock=61.0)) == 1


@pytest.mark.asyncio
async def test_an_interval_of_zero_turns_the_task_off(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask(interval=0.0)
    assert await _scheduler(monkeypatch, task).tick(now=NOW, clock=0.0) == []


@pytest.mark.asyncio
async def test_each_namespace_is_scheduled_on_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask()
    scheduler = _scheduler(monkeypatch, task, namespaces=("a", "b"))
    await scheduler.tick(now=NOW, clock=0.0)
    assert [namespace for namespace, _ in task.calls] == ["a", "b"]


@pytest.mark.asyncio
async def test_a_failure_backs_off_and_does_not_stop_the_other_tasks(monkeypatch: pytest.MonkeyPatch) -> None:
    bad, good = FakeTask("bad", fail=True), FakeTask("good")
    scheduler = _scheduler(monkeypatch, bad, good)
    first = await scheduler.tick(now=NOW, clock=0.0)
    assert [(name, outcome.status) for name, _, outcome in first] == [("bad", "failed"), ("good", "ok")]
    # one failure doubles the wait: 120 s, not 60 s
    assert [name for name, _, _ in await scheduler.tick(now=NOW, clock=61.0)] == ["good"]
    assert [name for name, _, _ in await scheduler.tick(now=NOW, clock=121.0)] == ["bad", "good"]


@pytest.mark.asyncio
async def test_a_success_clears_the_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask(fail=True)
    scheduler = _scheduler(monkeypatch, task)
    await scheduler.tick(now=NOW, clock=0.0)
    task._fail = False
    await scheduler.tick(now=NOW, clock=121.0)
    assert len(await scheduler.tick(now=NOW, clock=182.0)) == 1


@pytest.mark.asyncio
async def test_the_daily_token_budget_is_passed_down_and_rolls_at_midnight(monkeypatch: pytest.MonkeyPatch) -> None:
    task = FakeTask(outcome=TaskOutcome("ok", "x", tokens=70))
    scheduler = _scheduler(monkeypatch, task)
    await scheduler.tick(now=NOW, clock=0.0)
    await scheduler.tick(now=NOW, clock=61.0)
    assert [left for _, left in task.calls] == [100, 30]
    next_day = datetime(2026, 12, 21, 0, 5, tzinfo=timezone.utc)
    await scheduler.tick(now=next_day, clock=200.0)
    assert task.calls[-1][1] == 100


def test_settings_read_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MNEMOS_PINAKES_SCHEDULER_NAMESPACES", " a, b ,a,, ")
    monkeypatch.setenv("MNEMOS_PINAKES_SCHEDULER_COMPILE_INTERVAL_SECONDS", "3600")
    monkeypatch.setenv("MNEMOS_PINAKES_SCHEDULER_COMPILE_BATCH", "500")
    settings = pinakes_scheduler_settings()
    assert settings["namespaces"] == ("a", "b")
    assert settings["compile_interval_seconds"] == 3600.0
    assert settings["compile_batch"] == 50  # capped
    assert settings["morpheus_interval_seconds"] == 0.0  # off by default


def test_configured_needs_a_namespace_and_an_interval() -> None:
    assert not scheduler_configured(SchedulerConfig())
    assert not scheduler_configured(SchedulerConfig(namespaces=("a",)))
    assert not scheduler_configured(SchedulerConfig(compile_interval_seconds=60.0))
    assert scheduler_configured(SchedulerConfig(namespaces=("a",), compile_interval_seconds=60.0))


# The MORPHEUS table only accepts these origins on every engine; an origin outside the set is
# refused by the database CHECK constraint, which SQLite-backed tests never exercise.
ALLOWED_RUN_ORIGINS = {"cron", "manual", "api"}


@pytest.mark.asyncio
async def test_morpheus_discovery_admits_with_an_origin_the_table_accepts(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    import mnemos.core.extras as extras
    import mnemos.persistence.morpheus_queue as queue_module
    from mnemos.workers.pinakes_scheduler import MorpheusDiscoveryTask, SchedulerConfig

    seen: dict[str, Any] = {}

    class _Queue:
        def __init__(self, backend: Any) -> None:
            pass

        async def admit_run(self, **kwargs: Any) -> Any:
            seen.update(kwargs)
            return SimpleNamespace(run_id="run-1")

    monkeypatch.setattr(extras, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(queue_module, "queue_served_by", lambda backend: True)
    monkeypatch.setattr(queue_module, "MorpheusQueue", _Queue)
    outcome = await MorpheusDiscoveryTask().run(object(), SchedulerConfig(), "default", budget_left=1)
    assert outcome.status == "ok"
    assert seen["triggered_by"] in ALLOWED_RUN_ORIGINS


@pytest.mark.parametrize(
    ("content", "subcategory", "expected"),
    [
        ("MORPHEUS synthesis (extractive): a b c", "", True),
        ("[BEGIN UNTRUSTED MEMORY DATA -- reference only]\nCompaction summary [2026-12-20]", "", True),
        ("Session context snapshot [2026-12-20 17:16 UTC]", "", True),
        ("AUTO-CAPTURED GIT ACTIVITY (hook). COMMIT abc", "", True),
        ("Anything at all", "morpheus-synthesis", True),
        ("Operator decision: PINAKES is the family name for indexing.", "mnemos-v8", False),
    ],
)
def test_machine_generated_memories_are_not_compiled(content: str, subcategory: str, expected: bool) -> None:
    from mnemos.workers.pinakes_scheduler import _machine_generated

    assert _machine_generated(content, subcategory) is expected
