"""A transaction-fatal audit error that REALLY rolls the connection back.

The sibling failure-mode contract injects a plain exception on the Nth audit
insert and leaves the connection intact, so the savepoint's ``ROLLBACK TO
SAVEPOINT`` still succeeds and the original error surfaces. A real server
deadlock on MySQL/MariaDB (1213) or Db2 (SQL0911N) rolls the WHOLE
transaction back first: the savepoint no longer exists, ``ROLLBACK TO
SAVEPOINT`` then fails (MySQL/MariaDB 1305 "SAVEPOINT does not exist", Db2
SQL0880N) and that secondary error used to REPLACE the deadlock. The
classifier does not match the secondary error, so mode ``on`` swallowed it
and reported success after the earlier writes were already lost.

This contract injects the failure the way the server does: the connection is
really rolled back (``conn.rollback()``) before the deadlock-shaped error is
raised at the 3rd audit insert. Expected, in BOTH modes and on both write
paths (the MORPHEUS ``phase_consolidate`` and the CHARON bundle import): the
ORIGINAL error surfaces, never reported as success, and zero rows remain
imported or stamped.

Postgres does not need the rollback: a deadlock leaves the transaction
aborted and ``ROLLBACK TO SAVEPOINT`` recovers it. The arm aborts the
transaction with a failing statement instead and asserts the same outcome,
which pins that the fix leaves the Postgres savepoint unaffected.

Every live arm runs when its DSN env var is set (skipped loudly otherwise);
each scenario prefixes every id with a unique per-run string and deletes
exactly those ids in a ``finally``.
"""

# ruff: noqa: F811
from __future__ import annotations

import inspect
import logging
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.persistence.test_morpheus_audit_failure_modes_contract import (
    FATAL_ERROR_FACTORIES,
    ID_PREFIX,
    LIVE_ARMS,
    _arm_of,
    _assert_original_error_surfaced,
    _audit_keys_for,
    _audit_rows_for_ids,
    _begin_run,
    _build_bundle_dir,
    _cleanup_scenario,
    _InjectingAuditRepo,
    _prefix_delta,
    _run_tag,
    _seed_cluster,
    failure_backend,  # noqa: F401  (fixture)
)
from tests.persistence.test_morpheus_consolidation_audit_chain_contract import (
    _chain_env,
    _ops_for,
    _stamped_ids,
    _wire_runner,
)


@pytest.fixture(autouse=True)
def _own_marks():
    """Start without the marks that stand-in transactions of other modules left."""
    from mnemos.persistence.savepoint_state import clear_fatal_savepoint_marks

    clear_fatal_savepoint_marks()


async def _kill_transaction(tx: Any, arm: str) -> None:
    """Make the server-side transaction state match a real fatal error.

    MySQL/MariaDB/Oracle/Db2: roll the connection back, so every earlier
    write of the transaction is gone and the open savepoint no longer exists.
    Postgres: abort the transaction with a failing statement (a deadlock
    leaves it aborted, and the savepoint stays reachable).
    """
    conn = tx.conn
    if arm == "postgres":
        with pytest.raises(Exception):
            await conn.execute("SELECT 1 / 0")
        return
    result = conn.rollback()
    if inspect.isawaitable(result):
        await result


class _RollingBackAuditRepo(_InjectingAuditRepo):
    """Really roll the connection back, then raise the fatal error, at insert N."""

    def __init__(self, inner: Any, fail_at: int, factory: Any, arm: str) -> None:
        super().__init__(inner, fail_at, factory)
        self._arm = arm

    async def insert_audit_entry(self, tx: Any, **kwargs: Any) -> None:
        self.inserts += 1
        if self.inserts == self._fail_at:
            await _kill_transaction(tx, self._arm)
            raise self._factory()
        await self._inner.insert_audit_entry(tx, **kwargs)


def _inject_rollback_error(backend: Any, monkeypatch: pytest.MonkeyPatch, arm: str, fail_at: int) -> None:
    repo_cls = next((k for k in type(backend).__mro__ if isinstance(k.__dict__.get("audit_chain"), property)), None)
    assert repo_cls is not None, "backend must expose an audit_chain property"
    original = backend.audit_chain
    repo = _RollingBackAuditRepo(original, fail_at, FATAL_ERROR_FACTORIES[arm], arm)
    monkeypatch.setattr(repo_cls, "audit_chain", property(lambda self, _r=repo: _r), raising=True)


async def _scenario_morpheus(backend: Any, arm: str, monkeypatch: pytest.MonkeyPatch, *, mode: str) -> None:
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, mode)
    _wire_runner(backend, monkeypatch)
    run_id = ""
    member_ids: list[str] = []
    try:
        member_ids = await _seed_cluster(backend, tag, arm=arm)
        run_id = await _begin_run(backend, member_ids)
        _inject_rollback_error(backend, monkeypatch, arm, fail_at=3)
        from mnemos.domain.morpheus import runner

        with pytest.raises(Exception) as excinfo:
            await runner.phase_consolidate(None, run_id)
        _assert_original_error_surfaced(arm, excinfo.value)
        assert await _stamped_ids(backend, member_ids) == set(), f"{arm}/{mode}: consolidation survived the failure"
        assert await _audit_rows_for_ids(backend, member_ids) == 0, f"{arm}/{mode}: audit rows survived the failure"
        # The mark must not outlive the savepoint it was set for.
        from mnemos.domain.morpheus import runner as _runner

        assert not _runner._FATAL_SAVEPOINT_TXS, f"{arm}/{mode}: a fatal savepoint mark leaked"
    finally:
        delta = await _cleanup_scenario(backend, run_id, member_ids, prefix)
        print(f"[savepoint-fatal] {arm} morpheus/{mode}: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


async def _scenario_charon(
    backend: Any, arm: str, monkeypatch: pytest.MonkeyPatch, *, mode: str, tmp_path: Path, caplog: Any
) -> None:
    tag = _run_tag()
    prefix = f"{ID_PREFIX}-{tag}"
    _chain_env(monkeypatch, mode)
    src = _build_bundle_dir(tmp_path, tag)
    member_ids = [f"{ID_PREFIX}-{tag}-charon-{index}" for index in range(6)]
    try:
        _inject_rollback_error(backend, monkeypatch, arm, fail_at=3)
        from mnemos.domain.morpheus import runner
        from mnemos.portability import charon

        with caplog.at_level(logging.WARNING, logger="mnemos.portability.charon"):
            with pytest.raises(Exception) as excinfo:
                await charon.import_bundle_to_backend(backend, src)
        _assert_original_error_surfaced(arm, excinfo.value)
        assert await _audit_rows_for_ids(backend, member_ids) == 0, f"{arm}/{mode}: audit rows survived the failure"
        async with backend.transactional() as tx:
            ops = await _ops_for(tx)
            placeholders = ",".join("?" for _ in member_ids)
            row = await ops.fetchone(f"SELECT COUNT(*) AS n FROM memories WHERE id IN ({placeholders})", *member_ids)
            left = int(next(iter(row.values()))) if row else 0
        assert left == 0, f"{arm}/{mode}: {left} imported memories survived the failure"
        assert not runner._FATAL_SAVEPOINT_TXS, f"{arm}/{mode}: a fatal savepoint mark leaked"
    finally:
        async with backend.transactional() as tx:
            ops = await _ops_for(tx)
            keys = await _audit_keys_for(backend, member_ids)
            placeholders = ",".join("?" for _ in keys)
            await ops.execute(f"DELETE FROM memory_audit_chain WHERE memory_id IN ({placeholders})", *keys)
            for table, column in (
                ("memory_branches", "memory_id"),
                ("memory_versions", "memory_id"),
                ("memories", "id"),
            ):
                await ops.execute(f"DELETE FROM {table} WHERE {column} IN ({placeholders})", *member_ids)
        delta = await _prefix_delta(backend, prefix)
        print(f"[savepoint-fatal] {arm} charon/{mode}: prefix delta = {delta}", file=sys.stderr)
        assert delta == 0, f"{arm}: {delta} prefixed rows survived cleanup"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ("on", "required"))
@pytest.mark.parametrize("failure_backend", LIVE_ARMS, indirect=True)
async def test_rolled_back_fatal_error_surfaces_from_morpheus_consolidation(
    failure_backend: Any,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """MORPHEUS phase_consolidate: the original fatal error, never success."""
    await _scenario_morpheus(failure_backend, _arm_of(failure_backend), monkeypatch, mode=mode)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ("on", "required"))
@pytest.mark.parametrize("failure_backend", LIVE_ARMS, indirect=True)
async def test_rolled_back_fatal_error_surfaces_from_charon_import(
    failure_backend: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
    mode: str,
) -> None:
    """CHARON bundle import (6 memories, fail at the 3rd audit insert): the original error."""
    await _scenario_charon(
        failure_backend, _arm_of(failure_backend), monkeypatch, mode=mode, tmp_path=tmp_path, caplog=caplog
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True])
async def test_the_mark_ends_with_its_transaction(fails):
    """A later transaction object may get the id of an earlier one."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock

    from mnemos.persistence.mysql import MysqlBackend
    from mnemos.persistence.savepoint_state import mark_savepoint_fatal, savepoint_rollback_marked

    connection = MagicMock(begin=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock())

    @asynccontextmanager
    async def acquire():
        yield connection

    store = MysqlBackend.__new__(MysqlBackend)
    store._pool = SimpleNamespace(acquire=acquire)
    seen = []
    try:
        async with store.transactional() as tx:
            seen.append(tx)
            mark_savepoint_fatal(tx)
            if fails:
                raise RuntimeError("statement")
    except RuntimeError:
        assert fails
    assert not savepoint_rollback_marked(seen[0])
