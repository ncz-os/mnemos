from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from mnemos.persistence.base import (
    DistributedSharedLock,
    LifecycleBudget,
    LifecycleEvent,
    LIFECYCLE_BUDGET_ACCOUNTING_UNITS,
    LIFECYCLE_DECISIONS,
    LIFECYCLE_EVENT_NAMES,
    lifecycle_switch_environment,
    resolve_lifecycle_switch,
    validate_lifecycle_lock,
)


def test_event_names_and_decisions_are_unique() -> None:
    assert len(LIFECYCLE_EVENT_NAMES) == len(set(LIFECYCLE_EVENT_NAMES))
    assert len(LIFECYCLE_DECISIONS) == len(set(LIFECYCLE_DECISIONS))
    assert "pinakes.review.rejection" in LIFECYCLE_EVENT_NAMES


def test_budget_validates_utc_deadline_and_charge() -> None:
    budget = LifecycleBudget(
        deadline_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        reserved_tokens=100,
        consumed_tokens=20,
        accounting_unit=LIFECYCLE_BUDGET_ACCOUNTING_UNITS[0],
        write_batch_limit=2,
        attempt_limit=3,
    )
    assert budget.tokens_remaining == 80
    charged = budget.charge_tokens(10)
    assert charged.tokens_remaining == 70
    assert budget.remaining_batches == 2
    assert budget.remaining_attempts == 3
    assert budget.can_write_batch(1)
    assert not budget.can_write_batch(3)
    assert budget.can_attempt()
    charged_attempt = budget.start_attempt()
    assert charged_attempt.remaining_attempts == 2


def test_event_validates_allowed_event() -> None:
    budget = LifecycleBudget(
        deadline_at=datetime.now(timezone.utc) + timedelta(minutes=5),
        reserved_tokens=10,
        consumed_tokens=0,
        accounting_unit="write_batches",
        write_batch_limit=1,
        attempt_limit=1,
    )
    event = LifecycleEvent(
        event="pinakes.review.rejection",
        decision=None,
        operation_id="op-1",
        task_id="task-1",
        revision=0,
        reason="bounded policy test",
        budget=budget,
    )
    assert event.event == "pinakes.review.rejection"


def test_lock_validation_rejects_empty_or_oversized() -> None:
    with pytest.raises(ValueError):
        validate_lifecycle_lock("", "owner")
    with pytest.raises(ValueError):
        validate_lifecycle_lock("scope", "")
    with pytest.raises(ValueError):
        validate_lifecycle_lock("x" * 129, "owner")


def test_defaults_are_off_and_kill_switch_wins() -> None:
    flags = lifecycle_switch_environment({})
    assert flags["global_enabled"] is False
    assert flags["scheduler_enabled"] is False
    assert flags["compiled_audit_enabled"] is True
    assert flags["kill_switch"] is False
    assert resolve_lifecycle_switch(**flags) is False

    enabled = dict(flags, global_enabled=True, scheduler_enabled=True)
    assert resolve_lifecycle_switch(**enabled) is True

    killed = dict(enabled, kill_switch=True)
    assert resolve_lifecycle_switch(**killed) is False


def test_shared_lock_interface_is_abstract() -> None:
    with pytest.raises(TypeError):
        DistributedSharedLock()  # type: ignore[abstract]
