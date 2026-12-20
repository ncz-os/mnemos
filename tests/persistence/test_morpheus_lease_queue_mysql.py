"""MORPHEUS lease-queue contract on live MySQL / MariaDB servers.

Runs the same contract as the SQLite suite
(``tests/test_morpheus_queue_sqlite.py``) against a real server through the
MySQL-family facades. Every engine whose DSN env var is set runs its arm:

* ``mysql`` — ``MNEMOS_TEST_MYSQL_DSN`` (or ``MNEMOS_TEST_MYSQL``);
* ``mariadb`` — ``MNEMOS_TEST_MARIADB_DSN`` (or ``MNEMOS_TEST_MARIADB``);
* ``postgres`` — ``MNEMOS_TEST_DB``: PostgreSQL keeps its advisory-lock queue,
  so its arm asserts the lease methods stay unsupported and the advisory
  path is what serves admission.

Each arm provisions a fresh disposable database (the same pattern
``tests/test_federation_journal.py`` uses), opens the backend — whose
``open()`` provisions the inline DDL including ``morpheus_run_leases``
and the ``morpheus_claim_gate`` serialization row — and drives the queue
end to end: admission, one-claimer-wins under concurrent claimers, the
expired lease surfacing without replay, heartbeat fencing, and the
rollback guard. Without a DSN the module skips with a reason naming the
variable.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from types import SimpleNamespace
from urllib.parse import urlsplit, urlunsplit

import pytest
import pytest_asyncio

from mnemos.domain.morpheus import runner
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    QUEUED_PHASE,
    LeaseLost,
    MorpheusQueue,
    MorpheusQueueConflict,
    MorpheusQueueFull,
    queue_served_by,
)


# ── DSN plumbing ─────────────────────────────────────────────────────────────


def _mysql_dsn(engine: str) -> str | None:
    """The configured DSN for ``mysql`` or ``mariadb``, or ``None``."""
    primary = os.environ.get(f"MNEMOS_TEST_{engine.upper()}_DSN")
    if primary:
        return primary
    # Older test modules use the un-suffixed variable names; accept them so
    # an operator who set either one gets the arm.
    legacy = os.environ.get(f"MNEMOS_TEST_{engine.upper()}")
    return legacy or None


@pytest_asyncio.fixture(params=["mysql", "mariadb", "postgres"])
async def queue_backend(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch):
    """Yield ``(backend, engine_name)`` for the requested engine, or skip."""
    engine = request.param
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    if engine in ("mysql", "mariadb"):
        dsn = _mysql_dsn(engine)
        if not dsn:
            pytest.skip(
                f"set MNEMOS_TEST_{engine.upper()}_DSN (or MNEMOS_TEST_{engine.upper()}) "
                "for live MySQL-family lease-queue tests"
            )
        import aiomysql
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

        parsed = urlsplit(dsn)
        name = "mnemos_mq_" + uuid.uuid4().hex[:16]
        admin = await aiomysql.connect(
            host=parsed.hostname,
            port=parsed.port or 3306,
            user=parsed.username,
            password=parsed.password or "",
            autocommit=True,
        )
        instance = None
        try:
            async with admin.cursor() as cursor:
                await cursor.execute(f"CREATE DATABASE `{name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
            factory, cls = (
                (create_mysql_pool, MysqlBackend) if engine == "mysql" else (create_mariadb_pool, MariadbBackend)
            )
            pool = await factory(
                urlunsplit(parsed._replace(path="/" + name)), min_size=2, max_size=4, settings=settings
            )
            instance = cls(pool, settings)
            await instance.open()
            yield instance, engine
        finally:
            if instance is not None:
                await instance.close()
            async with admin.cursor() as cursor:
                await cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
            admin.close()
        return
    # postgres: the advisory-lock queue serves admission there; the lease
    # methods must stay unsupported.
    dsn = os.environ.get("MNEMOS_TEST_DB")
    if not dsn:
        pytest.skip("set MNEMOS_TEST_DB for live PostgreSQL lease-queue contract tests")
    import asyncpg
    from mnemos.persistence.postgres import PostgresBackend

    name = "mnemos_mq_" + uuid.uuid4().hex[:16]
    admin = await asyncpg.connect(dsn)
    pool = None
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        target = urlunsplit(urlsplit(dsn)._replace(path="/" + name))
        pool = await asyncpg.create_pool(target, min_size=2, max_size=4)
        instance = PostgresBackend(pool, settings)
        await instance.open()
        yield instance, engine
    finally:
        if pool:
            await pool.close()
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


async def _phase(backend, run_id: str) -> str | None:
    async with backend.transactional() as tx:
        row = await backend.morpheus.fetch_run(tx, run_id)
    return row["phase"] if row else None


async def _admit(queue: MorpheusQueue, namespace: str | None, **config) -> str:
    admission = await queue.admit_run(
        window_hours=24,
        cluster_min_size=3,
        config=dict(config),
        namespace=namespace,
    )
    assert admission.admitted and admission.run_id
    return admission.run_id


# ── the contract ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_engine_serves_or_declines_the_queue(queue_backend) -> None:
    """The capability flag matches what the engine actually serves."""
    backend, engine = queue_backend
    if engine == "postgres":
        # PostgreSQL keeps the advisory-lock path: lease methods unsupported.
        assert queue_served_by(backend) is False
        assert backend.morpheus.supports_queue is False
    else:
        assert queue_served_by(backend) is True
        assert backend.morpheus.supports_queue is True


@pytest.mark.asyncio
async def test_admission_caps_outstanding_jobs(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend, max_outstanding=2)
    await _admit(queue, "a")
    await _admit(queue, "b")
    with pytest.raises(MorpheusQueueFull):
        await _admit(queue, "c")
    # An all-namespace job is refused because it overlaps every namespace,
    # which is reported before the cap is consulted.
    with pytest.raises(MorpheusQueueConflict):
        await _admit(queue, None)


@pytest.mark.asyncio
async def test_per_namespace_conflict_is_distinct_from_full(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend, max_outstanding=16)
    await _admit(queue, "alice")
    with pytest.raises(MorpheusQueueConflict):
        await _admit(queue, "alice")
    # A second namespace still fits: the refusal is a conflict, not a cap.
    await _admit(queue, "bob")


@pytest.mark.asyncio
async def test_claim_exclusivity_under_concurrent_claimers(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    # Two queued runs in different namespaces: the multi-claimer race is
    # only observable when the claimers can be handed DIFFERENT candidates.
    # With a single queued run every claimer's conditional phase flip
    # targets the same row, so the loser always matches zero rows and the
    # race the claim gate exists for (both claimers observing "no live
    # lease", then each taking a different run) never appears.
    queue = MorpheusQueue(backend)
    first = await _admit(queue, "alice")
    second = await _admit(queue, "bob")
    claims = await asyncio.gather(*(MorpheusQueue(backend).claim_next_run(owner=f"worker-{i}") for i in range(8)))
    winners = [claim for claim in claims if claim is not None]
    # One execution at a time across the whole queue: exactly one of the
    # concurrent claimers holds a lease, even though two runs were queued
    # in different namespaces.
    assert len(winners) == 1
    assert winners[0].run_id in (first, second)
    assert winners[0].token, "the claiming statement must hand back a token"
    loser = second if winners[0].run_id == first else first
    # The run the winner did not take stays queued, not claimed.
    assert await _phase(backend, loser) == QUEUED_PHASE
    # While the winning lease is live, no further claim is handed out.
    assert await MorpheusQueue(backend).claim_next_run(owner="late") is None
    assert await _phase(backend, winners[0].run_id) == CLAIMED_PHASE


@pytest.mark.asyncio
async def test_claim_takes_oldest_queued_run(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend)
    first = await _admit(queue, "a")
    claim = await queue.claim_next_run(owner="w1")
    assert claim is not None and claim.run_id == first
    # One execution at a time: while the first lease is live, the next
    # queued job is not handed out even though another worker asks.
    second = await _admit(queue, "b")
    assert await queue.claim_next_run(owner="w2") is None
    # A leased run is not released by a caller that does not hold it.
    assert await queue.release_run(second, owner="w1", token=claim.token) is False
    # Releasing the live lease frees the slot for the next queued job.
    assert await queue.release_run(first, owner="w1", token=claim.token) is True
    claim2 = await queue.claim_next_run(owner="w3")
    assert claim2 is not None and claim2.run_id == second


@pytest.mark.asyncio
async def test_expired_lease_surfaces_without_replay(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend)
    run_id = await _admit(queue, "alice")
    claim = await queue.claim_next_run(owner="w1", lease_seconds=1)
    assert claim is not None

    await asyncio.sleep(1.4)

    # The expired lease is not re-claimed: the run keeps its phase and stays
    # for operator inspection rather than replaying partial work.
    assert await queue.claim_next_run(owner="w2") is None
    assert await _phase(backend, run_id) == CLAIMED_PHASE
    # The stale worker's heartbeat is refused, so it cannot keep writing.
    assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token) is False


@pytest.mark.asyncio
async def test_heartbeat_extends_and_fences_stale_owner(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend)
    run_id = await _admit(queue, "alice")
    claim = await queue.claim_next_run(owner="w1", lease_seconds=30)
    assert claim is not None

    assert await queue.heartbeat_run(run_id, owner="w1", token=claim.token, lease_seconds=60) is True
    # A different token (or owner) does not own the lease.
    assert await queue.heartbeat_run(run_id, owner="w1", token="not-the-token") is False
    assert await queue.heartbeat_run(run_id, owner="w2", token=claim.token) is False
    # Releasing with the wrong token leaves the lease in place.
    assert await queue.release_run(run_id, owner="w2", token=claim.token) is False
    assert await queue.release_run(run_id, owner="w1", token=claim.token) is True


@pytest.mark.asyncio
async def test_rollback_blocked_while_lease_live_then_allowed(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend)
    run_id = await _admit(queue, "alice")
    claim = await queue.claim_next_run(owner="w1", lease_seconds=1)
    assert claim is not None

    assert await queue.rollback_blocked_by_lease(run_id) is True
    await asyncio.sleep(1.4)
    assert await queue.rollback_blocked_by_lease(run_id) is False


@pytest.mark.asyncio
async def test_run_outside_the_queue_consumes_no_slot_and_is_not_claimed(queue_backend) -> None:
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    async with backend.transactional() as tx:
        run_id = await backend.morpheus.begin_run(
            tx,
            triggered_by="cron",
            window_hours=24,
            cluster_min_size=3,
            config={"note": "outside the queue"},
            namespace="alice",
        )
        await backend.morpheus.set_phase(tx, run_id, QUEUED_PHASE)
    # The queued-phase row without the durable-queue marker is never claimed.
    assert await MorpheusQueue(backend).claim_next_run(owner="w1") is None
    # It consumes no admission slot: a single-slot queue still admits one.
    queue = MorpheusQueue(backend, max_outstanding=1)
    await _admit(queue, "bob")
    with pytest.raises(MorpheusQueueFull):
        await _admit(queue, "carol")


@pytest.mark.asyncio
async def test_execution_writes_are_fenced_by_the_lease(queue_backend, monkeypatch) -> None:
    """After the lease is released, the old owner cannot write the run."""
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    monkeypatch.setattr(runner, "_get_backend", lambda: backend)
    queue = MorpheusQueue(backend)
    run_id = await _admit(queue, "alice")
    claim = await queue.claim_next_run(owner="w1")
    assert claim is not None
    assert await queue.release_run(run_id, owner="w1", token=claim.token) is True

    lease = runner._ExecutionLease(run_id=run_id, owner="w1", token=claim.token)
    context = runner._ACTIVE_LEASE.set(lease)
    try:
        with pytest.raises(LeaseLost):
            await runner.set_phase(backend, run_id, "cluster")
        with pytest.raises(LeaseLost):
            await runner.finish_run(backend, run_id)
    finally:
        runner._ACTIVE_LEASE.reset(context)


@pytest.mark.asyncio
async def test_run_config_round_trips_through_the_driver(queue_backend) -> None:
    """The config blob survives the JSON/LONGTEXT column on both engines."""
    backend, engine = queue_backend
    if engine == "postgres":
        pytest.skip("PostgreSQL admission is served by the advisory-lock queue")
    queue = MorpheusQueue(backend)
    run_id = await _admit(queue, "alice", clusters=[{"cluster_id": 0, "member_memory_ids": []}])
    async with backend.transactional() as tx:
        row = await backend.morpheus.fetch_run(tx, run_id)
    assert row is not None
    assert row["config"] is not None
    if isinstance(row["config"], str):
        import json

        config = json.loads(row["config"])
    else:
        config = dict(row["config"])
    assert config[DURABLE_QUEUE_KEY] is True
    assert config["clusters"] == [{"cluster_id": 0, "member_memory_ids": []}]


def test_migration_0079_ships_for_both_engines() -> None:
    """The lease table and the claim gate ship in both numbered migrations."""
    from pathlib import Path

    base = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"
    for engine in ("migrations_mysql", "migrations_mariadb"):
        migration = base / engine / "0079_morpheus_run_leases.sql"
        assert migration.exists(), migration
        text = migration.read_text()
        assert "morpheus_run_leases" in text
        assert "expires_at" in text
        # The claim gate serialises the claim check-and-insert across
        # processes; it ships with the lease table and carries its single
        # seeded row.
        assert "morpheus_claim_gate" in text
        assert "INSERT IGNORE INTO morpheus_claim_gate (gate_id) VALUES (1)" in text
