"""Every post-DB startup hook is callable the way the lifecycle runner calls it.

``_run_post_db_startup_hooks`` awaits ``hook(db_handle, settings)`` and logs an
exception from a hook without failing startup. A hook registered with a
one-argument signature therefore never ran: the export-snapshot sweep raised
``TypeError`` on every boot and expired snapshots were never swept at startup.
"""

from __future__ import annotations

import asyncio
import inspect
import logging

import pytest

from mnemos.api import lifecycle_hooks
from mnemos.core import lifecycle


@pytest.fixture
def registered_hooks():
    saved = dict(lifecycle._post_db_startup_hooks)
    lifecycle._post_db_startup_hooks.clear()
    flag = getattr(lifecycle_hooks, "_registered", False)
    lifecycle_hooks._registered = False
    try:
        lifecycle_hooks.register_lifespan_hooks()
        yield dict(lifecycle._post_db_startup_hooks)
    finally:
        lifecycle._post_db_startup_hooks.clear()
        lifecycle._post_db_startup_hooks.update(saved)
        lifecycle_hooks._registered = flag


def test_hooks_are_registered(registered_hooks) -> None:
    assert "export snapshot sweep" in registered_hooks


def test_every_hook_accepts_pool_and_settings(registered_hooks) -> None:
    for name, hook in registered_hooks.items():
        try:
            inspect.signature(hook).bind(object(), object())
        except TypeError as exc:  # pragma: no cover - the failure message is the point
            pytest.fail(f"post-DB startup hook {name!r} cannot be called as hook(pool, settings): {exc}")


def test_runner_does_not_log_a_hook_failure_for_the_sweep(registered_hooks, caplog) -> None:
    only = {"export snapshot sweep": registered_hooks["export snapshot sweep"]}
    saved = dict(lifecycle._post_db_startup_hooks)
    lifecycle._post_db_startup_hooks.clear()
    lifecycle._post_db_startup_hooks.update(only)
    try:
        with caplog.at_level(logging.ERROR, logger="mnemos.core.lifecycle"):
            asyncio.run(lifecycle._run_post_db_startup_hooks(object(), object()))
    finally:
        lifecycle._post_db_startup_hooks.clear()
        lifecycle._post_db_startup_hooks.update(saved)
    assert not [r for r in caplog.records if "hook failed" in r.getMessage()]
