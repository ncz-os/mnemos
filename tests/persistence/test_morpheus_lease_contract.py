"""Contract suite for the Db2 MORPHEUS lease queue.

Runs against a live Db2 server only when ``MNEMOS_TEST_DB2`` is set
(``db2://user:pass@host:port/database``), and skips otherwise — the
same pattern as ``tests/test_db2_webhook_repository.py``. The
driver-free fake suite in ``tests/test_db2_morpheus_lease_queue.py``
covers the same contract without a server.

The cases mirror the SQLite lease template (claim, heartbeat, release,
execution fence, rollback guard, no silent replay of an expired lease)
plus the Db2 dialect pins: ``SKIP LOCKED DATA``, ``CURRENT TIMESTAMP``
and ``FETCH FIRST``.
"""

from __future__ import annotations

import os
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio

from mnemos.persistence.db2 import Db2Backend, Db2MorpheusRepository

DSN = os.environ.get("MNEMOS_TEST_DB2")

try:
    import ibm_db_dbi  # type: ignore[import-not-found]  # noqa: F401

    _DB2_DRIVER_AVAILABLE = True
except ModuleNotFoundError:
    _DB2_DRIVER_AVAILABLE = False

pytestmark = [
    pytest.mark.skipif(
        not DSN,
        reason=(
            "set MNEMOS_TEST_DB2=db2://user:pass@host:port/database to run "
            "lease-queue integration tests against a live Db2 instance"
        ),
    ),
    pytest.mark.skipif(
        not _DB2_DRIVER_AVAILABLE,
        reason=(
            "ibm_db_dbi driver is not installed in this environment — install via 'pip install ibm_db' to run this test"
        ),
    ),
]


#: Unique per-run namespace prefix: the suite only ever deletes rows it
#: created in this run, never another job's ``lease-contract-ns-*`` rows.
_RUN_PREFIX = f"lease-contract-ns-{uuid.uuid4().hex[:12]}-"


async def _purge_contract_runs(backend: Db2Backend) -> None:
    """Delete only the runs (and their leases) this run created.

    Leases are deleted before their runs so no orphan lease row can survive
    a partial cleanup. Matching is scoped to this run's unique prefix so a
    concurrent job sharing the database is never touched.
    """
    from mnemos.persistence.oracle_helpers import _call

    pattern = f"{_RUN_PREFIX}%"
    async with backend.transactional() as tx:
        cursor = await _call(tx.conn.cursor)
        try:
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_run_leases WHERE run_id IN (SELECT id FROM morpheus_runs WHERE namespace LIKE ?)",
                (pattern,),
            )
            await _call(
                cursor.execute,
                "DELETE FROM morpheus_runs WHERE namespace LIKE ?",
                (pattern,),
            )
        finally:
            await _call(cursor.close)


@pytest_asyncio.fixture
async def db2_backend() -> AsyncIterator[Db2Backend]:
    """Yield an open Db2 backend with a clean lease-queue slice."""
    pytest.importorskip("ibm_db_dbi")
    # Build through the canonical factory so schema ensure and pool setup match
    # production. The embedding width follows the live column through the
    # shared helper (never a pinned literal): the loud startup check refuses
    # a configured width that disagrees with the provisioned column.
    from tests.persistence._embedding_dim import build_live_backend

    assert DSN is not None
    backend = await build_live_backend("db2", DSN)
    await _purge_contract_runs(backend)
    try:
        yield backend
    finally:
        await _purge_contract_runs(backend)
        await backend.close()


_NAMESPACE = "lease-contract-ns"


@asynccontextmanager
async def _admit(backend: Db2Backend, namespace: str | None = None) -> Any:
    from mnemos.persistence.morpheus_queue import MorpheusQueue

    if namespace is None:
        namespace = f"{_RUN_PREFIX}{uuid.uuid4().hex[:8]}"
    queue = MorpheusQueue(backend)
    # Each admission gets a unique namespace so cases are isolated from each
    # other regardless of cleanup or execution order: the fixture purges the
    # whole ``lease-contract-ns%`` prefix before and after, and a leftover
    # ``running`` row in one namespace never trips the
    # one-outstanding-run-per-namespace admission rule for another.
    admission = await queue.admit_run(
        window_hours=24,
        cluster_min_size=3,
        config={},
        namespace=namespace,
        triggered_by="manual",
    )
    assert admission.admitted and admission.run_id
    yield admission.run_id


@pytest.mark.asyncio
async def test_db2_lease_contract_claim_heartbeat_release(db2_backend: Db2Backend) -> None:
    from mnemos.persistence.morpheus_queue import MorpheusQueue

    queue = MorpheusQueue(db2_backend)
    async with _admit(db2_backend) as run_id:
        claim = await queue.claim_next_run(owner="w1", lease_seconds=600.0)
        assert claim is not None and claim.run_id == run_id
        assert queue is not None
        repo: Db2MorpheusRepository = db2_backend.morpheus  # type: ignore[assignment]
        assert repo.supports_queue is True
        async with db2_backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_id, owner="w1", token=claim.token) is True
            assert await repo.rollback_blocked_by_lease(tx, run_id) is True
        assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token, lease_seconds=600.0) is True
        assert await queue.release_run(run_id, owner="w1", token=claim.token) is True
        async with db2_backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_id, owner="w1", token=claim.token) is False
            assert await repo.rollback_blocked_by_lease(tx, run_id) is False


@pytest.mark.asyncio
async def test_db2_lease_contract_no_double_claim(db2_backend: Db2Backend) -> None:
    from mnemos.persistence.morpheus_queue import MorpheusQueue

    queue = MorpheusQueue(db2_backend)
    async with _admit(db2_backend) as run_id:
        first = await queue.claim_next_run(owner="w1", lease_seconds=600.0)
        assert first is not None and first.run_id == run_id
        assert await queue.claim_next_run(owner="w2", lease_seconds=600.0) is None


@pytest.mark.asyncio
async def test_db2_lease_contract_expired_is_not_reclaimed(db2_backend: Db2Backend) -> None:
    """An expired lease is recovery evidence, not a free slot.

    The claim predicate matches only rows still in the ``queued`` phase; a
    claimed run whose lease lapsed keeps its phase and surfaces for operator
    inspection (it may hold partial work), so a second worker must NOT pick
    it up. Same contract as the sqlite template.
    """
    from mnemos.persistence.morpheus_queue import MorpheusQueue

    queue = MorpheusQueue(db2_backend)
    async with _admit(db2_backend) as run_id:
        claim = await queue.claim_next_run(owner="w1", lease_seconds=600.0)
        assert claim is not None
        async with db2_backend.transactional() as tx:
            from mnemos.persistence.oracle_helpers import _call

            cursor = await _call(tx.conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    "UPDATE morpheus_run_leases SET expires_at = CURRENT TIMESTAMP - 1 SECOND WHERE run_id = ?",
                    (run_id,),
                )
            finally:
                await _call(cursor.close)
        repo: Db2MorpheusRepository = db2_backend.morpheus  # type: ignore[assignment]
        async with db2_backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_id, owner="w1", token=claim.token) is False
            assert await repo.heartbeat_run(tx, run_id, owner="w1", token=claim.token, lease_seconds=600.0) is False
        assert await queue.claim_next_run(owner="w2", lease_seconds=600.0) is None
