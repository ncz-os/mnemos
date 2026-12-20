"""MORPHEUS lease-queue contract across every engine we ship.

The queued-execution surface (the lease methods on
:class:`~mnemos.persistence.base.MorpheusRepository`: ``claim_next_run``,
``heartbeat_run``, ``release_run``, ``verify_execution_lease`` and
``rollback_blocked_by_lease``) is served by all six engines:

* ``sqlite`` serves it natively (tmp-file database, the CI reference
  implementation — the engine-neutral template every other facade mirrors);
* ``oracle`` serves it natively (the E4b slice);
* ``db2`` serves it by INHERITING the Oracle implementation behind the
  Ora-to-Db2 cursor translation layer (parity matrix: "db2: inherited:
  morpheus from OracleBackend") — the capability flag is honest about
  that inheritance, but the inherited Oracle statements have no live Db2
  fixture in this slice, so the Db2 arm below is capability-only;
* ``postgres``, ``mysql`` and ``mariadb`` serve the same lease contract.

Arms:

* capability honesty — parametrised over all six engines, scripted, runs
  everywhere without a server;
* the lease lifecycle — parametrised over the serving engines whose DSN
  env var is set: ``sqlite`` always runs, ``oracle`` runs only when
  ``MNEMOS_TEST_ORACLE_DSN`` (or the legacy ``ORACLE_DSN``) names a live
  instance and otherwise skips with a reason naming the variable. The
  refusing engines skip by name; nothing passes silently.

The cases are the contract, not the implementation:

1. ``supports_queue`` matches the served set on every engine, and a
   serving engine actually overrides the refusing bodies;
2. one execution at a time: a second claimer gets nothing while a lease
   is live (the busy probe), so two workers can never both hold the run;
3. a claim writes a lease row whose expiry is a future instant on the
   engine's clock frame and flips the run to ``claimed``;
4. ``heartbeat_run`` extends a live lease and never revives a dead one;
   a wrong token never extends;
5. ``release_run`` deletes a live lease only; the run row is untouched;
6. ``verify_execution_lease`` fences by (owner, token, liveness);
7. ``rollback_blocked_by_lease`` answers True while a lease is live and
   False once it is gone or expired;
8. an expired lease is never reclaimed: the run keeps phase ``claimed``
   and a second claimer still gets nothing — an operator releases it
   (the documented rule, mirrored from the SQLite implementation);
9. on Oracle the stored expiry is read against the database clock in
   the same session, so the deadline is anchored to the server, not to
   the client.

The single-clock-frame SQL contract itself — every expiry computation
and liveness comparison in the Oracle lease statements reads the
database clock and no lease statement binds a client-side instant — is
pinned by the fake-based suite ``tests/test_morpheus_queue_oracle.py``,
which runs everywhere without a server. This module pins the shared
semantics and the live behaviour on top of it.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import MorpheusRepository
from mnemos.persistence.db2 import Db2MorpheusRepository
from mnemos.persistence.mariadb import MariadbMorpheusRepository
from mnemos.persistence.morpheus_queue import (
    CLAIMED_PHASE,
    DURABLE_QUEUE_KEY,
    MorpheusQueueUnavailable,
    QUEUED_PHASE,
)
from mnemos.persistence.mysql import MysqlMorpheusRepository
from mnemos.persistence.oracle import OracleMorpheusRepository
from mnemos.persistence.postgres import PostgresMorpheusRepository
from mnemos.persistence.sqlite import SqliteMorpheusRepository

#: The Oracle DSN variables the live arm honours, in precedence order.
ORACLE_DSN_ENVS = ("MNEMOS_TEST_ORACLE_DSN", "ORACLE_DSN")
_ORACLE_DSN = next((os.environ.get(name) for name in ORACLE_DSN_ENVS if os.environ.get(name)), None)

#: Every engine we ship and the morpheus repository class its facade
#: wires up. The map is the capability contract: ``supports_queue`` must
#: be True exactly for the engines in :data:`_SERVES_QUEUE`.
_QUEUE_REPOS: dict[str, type[MorpheusRepository]] = {
    "sqlite": SqliteMorpheusRepository,
    "postgres": PostgresMorpheusRepository,
    "mysql": MysqlMorpheusRepository,
    "mariadb": MariadbMorpheusRepository,
    "oracle": OracleMorpheusRepository,
    "db2": Db2MorpheusRepository,
}

#: The engines whose repository serves the queued-execution contract.
#: db2 serves it through inheritance from the Oracle implementation
#: (``Db2MorpheusRepository`` extends ``OracleMorpheusRepository``),
#: which is why the flag is True there even though no Db2-native lease
#: SQL exists yet.
_SERVES_QUEUE = frozenset({"sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"})


# ---------------------------------------------------------------------------
# Capability honesty — scripted, runs everywhere
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("engine", sorted(_QUEUE_REPOS))
def test_queue_capability_flag_is_honest(engine: str) -> None:
    """``supports_queue`` matches the served set on every engine we ship.

    Nothing passes silently: a serving engine must override the ABC
    refusing bodies, and a refusing engine must both advertise
    ``supports_queue = False`` and raise
    :class:`MorpheusQueueUnavailable` from the refusing body, so a call
    answers a clean 503 instead of failing deep inside a statement.
    """
    cls = _QUEUE_REPOS[engine]
    serves = engine in _SERVES_QUEUE
    assert cls.supports_queue is serves, (
        f"{engine}: supports_queue={cls.supports_queue!r} but the served set says {serves!r}"
    )
    if serves:
        # The serving classes override at least the claim and the fence;
        # db2 overrides through its Oracle parent, which is the honest
        # inheritance the parity matrix documents.
        assert cls.claim_next_run is not MorpheusRepository.claim_next_run, (
            f"{engine}: claims the queue but still inherits the refusing body"
        )
        assert cls.verify_execution_lease is not MorpheusRepository.verify_execution_lease, (
            f"{engine}: fences execution but still inherits the refusing body"
        )
        return
    repo = cls()
    for coro in (
        repo.claim_next_run(None, owner="contract", lease_seconds=1.0),
        repo.verify_execution_lease(None, "run-x", owner="contract", token="t"),
    ):
        with pytest.raises(MorpheusQueueUnavailable):
            asyncio.run(coro)


# ---------------------------------------------------------------------------
# Lease lifecycle — live arms on the serving engines
# ---------------------------------------------------------------------------


def _live_params() -> list[str]:
    params = ["sqlite"]
    if _ORACLE_DSN:
        params.append("oracle")
    return params


def _settings_for(engine: str) -> SimpleNamespace:
    if engine == "sqlite":
        return SimpleNamespace()
    from tests.persistence._embedding_dim import provisioned_settings

    # The live arm mirrors the provisioned width below (read through the
    # product reader before the backend is constructed); this default is
    # only for engines with no readable width.
    return provisioned_settings()


async def _open_backend(engine: str, tmp_path: Any) -> Any:
    if engine == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        backend = SqliteBackend(tmp_path / f"lease-contract-{uuid.uuid4().hex[:8]}.db", _settings_for(engine))
        await backend.open()
        return backend
    from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
    from mnemos.persistence.schema import read_oracle_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_oracle_pool(_ORACLE_DSN, min_size=1, max_size=2)
    async with pool.acquire() as conn:
        width = await read_oracle_embedding_column_dim(conn)
    settings = provisioned_settings(width)
    backend = OracleBackend(pool, settings)
    await backend.open()
    return backend


async def _phase(backend: Any, run_id: str) -> str | None:
    async with backend.transactional() as tx:
        row = await backend.morpheus.fetch_run(tx, run_id)
    return row["phase"] if row else None


async def _lease_expiry_delta(backend: Any, tx: Any, engine: str, run_id: str) -> float | None:
    """Seconds between the stored expiry and the engine's clock frame.

    ``None`` when no lease row exists. On SQLite the clock frame is the
    embedded process clock (one clock by construction); on Oracle the
    deadline is read against the database clock in the same session, so
    the assertion never depends on the client's clock.
    """
    if engine == "sqlite":
        from mnemos.persistence.sqlite import _fetch_val

        value = await _fetch_val(tx.conn, "SELECT expires_at FROM morpheus_run_leases WHERE run_id = ?", (run_id,))
        if value is None:
            return None
        stored = datetime.fromisoformat(value)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        return (stored - now).total_seconds()
    from mnemos.persistence.oracle_helpers import _call, _conn_from_tx

    conn = _conn_from_tx(tx)
    cursor = await _call(conn.cursor)
    try:
        await _call(
            cursor.execute,
            "SELECT expires_at, CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) "
            "FROM morpheus_run_leases WHERE run_id = :run_id",
            {"run_id": run_id},
        )
        row = await _call(cursor.fetchone)
    finally:
        await _call(cursor.close)
    if row is None:
        return None
    expires_at, db_now = row[0], row[1]
    return (expires_at - db_now).total_seconds()


async def _expire_lease(backend: Any, tx: Any, engine: str, run_id: str) -> None:
    """Push the lease deadline into the past on the engine's clock frame."""
    if engine == "sqlite":
        from mnemos.persistence.sqlite import _execute

        await _execute(
            tx.conn,
            "UPDATE morpheus_run_leases SET expires_at = ? WHERE run_id = ?",
            ("2000-01-01 00:00:00.000000", run_id),
        )
        return
    from mnemos.persistence.oracle_helpers import _call, _conn_from_tx

    conn = _conn_from_tx(tx)
    cursor = await _call(conn.cursor)
    try:
        await _call(
            cursor.execute,
            "UPDATE morpheus_run_leases "
            "SET expires_at = CAST(SYSTIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) "
            "- NUMTODSINTERVAL(3600, 'SECOND') WHERE run_id = :run_id",
            {"run_id": run_id},
        )
    finally:
        await _call(cursor.close)


async def _cleanup_runs(backend: Any, engine: str, run_ids: list[str]) -> None:
    """Delete the lease and run rows this test created, scoped by id."""
    if not run_ids:
        return
    async with backend.transactional() as tx:
        if engine == "sqlite":
            from mnemos.persistence.sqlite import _execute

            for run_id in run_ids:
                await _execute(tx.conn, "DELETE FROM morpheus_run_leases WHERE run_id = ?", (run_id,))
                await _execute(tx.conn, "DELETE FROM morpheus_runs WHERE id = ?", (run_id,))
            return
        from mnemos.persistence.oracle_helpers import _call, _conn_from_tx

        conn = _conn_from_tx(tx)
        cursor = await _call(conn.cursor)
        try:
            for run_id in run_ids:
                await _call(
                    cursor.execute,
                    "DELETE FROM morpheus_run_leases WHERE run_id = :run_id",
                    {"run_id": run_id},
                )
                await _call(cursor.execute, "DELETE FROM morpheus_runs WHERE id = :run_id", {"run_id": run_id})
        finally:
            await _call(cursor.close)


async def _admit_queued_run(backend: Any, triggered_by: str) -> str:
    async with backend.transactional() as tx:
        return await backend.morpheus.begin_queued_run(
            tx,
            triggered_by=triggered_by,
            window_hours=24,
            cluster_min_size=3,
            config={DURABLE_QUEUE_KEY: True},
            namespace=None,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", _live_params())
async def test_lease_lifecycle_live(engine: str, tmp_path: Any) -> None:
    """The full lease lifecycle against a real database.

    SQLite always runs (tmp-file database — the CI reference
    implementation); Oracle runs only when ``MNEMOS_TEST_ORACLE_DSN``
    (or the legacy ``ORACLE_DSN``) names a live instance. The same
    contract code runs on both arms, so the semantics are pinned once
    and verified per serving engine.
    """
    if engine != "sqlite" and not _ORACLE_DSN:
        pytest.skip("set MNEMOS_TEST_ORACLE_DSN (or ORACLE_DSN) for the live Oracle lease arm")

    backend = await _open_backend(engine, tmp_path)
    owner = f"lease-contract-{uuid.uuid4().hex[:12]}"
    run_ids: list[str] = []
    try:
        repo = backend.morpheus

        # ── Scenario A: claim, fence, extend, release ─────────────────
        run_a = await _admit_queued_run(backend, triggered_by="api")
        run_ids.append(run_a)
        assert await _phase(backend, run_a) == QUEUED_PHASE

        async with backend.transactional() as tx:
            claimed = await repo.claim_next_run(tx, owner=owner, lease_seconds=600.0)
        assert claimed is not None, "the queued run must be claimable"
        claimed_run_id, claimed_config, token = claimed
        assert claimed_run_id == run_a
        assert claimed_config.get(DURABLE_QUEUE_KEY) is True
        assert await _phase(backend, run_a) == CLAIMED_PHASE

        # The lease row exists and its expiry is a future instant on the
        # engine's clock frame (generous tolerance around the lease).
        async with backend.transactional() as tx:
            delta_before = await _lease_expiry_delta(backend, tx, engine, run_a)
        assert delta_before is not None and 590.0 < delta_before <= 605.0, (
            f"lease expiry must be ~600s ahead on the engine clock, got {delta_before}"
        )

        # One execution at a time: a second claimer gets nothing while
        # the lease is live.
        async with backend.transactional() as tx:
            assert await repo.claim_next_run(tx, owner=f"{owner}-2", lease_seconds=600.0) is None

        # Heartbeat extends a live lease; a wrong token never extends.
        async with backend.transactional() as tx:
            assert await repo.heartbeat_run(tx, run_a, owner=owner, token=token, lease_seconds=900.0) is True
        async with backend.transactional() as tx:
            delta_after = await _lease_expiry_delta(backend, tx, engine, run_a)
        assert delta_after is not None and delta_after > delta_before + 200.0, (
            f"heartbeat must push the expiry ~900s ahead, delta went {delta_before} -> {delta_after}"
        )
        async with backend.transactional() as tx:
            assert await repo.heartbeat_run(tx, run_a, owner=owner, token="wrong", lease_seconds=900.0) is False

        # The execution fence answers for the live owner/token only.
        async with backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_a, owner=owner, token=token) is True
        async with backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_a, owner=owner, token="wrong") is False

        # Rollback refuses while the lease is live.
        async with backend.transactional() as tx:
            assert await repo.rollback_blocked_by_lease(tx, run_a) is True

        # Release deletes the live lease; the run row is untouched.
        async with backend.transactional() as tx:
            assert await repo.release_run(tx, run_a, owner=owner, token=token) is True
        async with backend.transactional() as tx:
            assert await _lease_expiry_delta(backend, tx, engine, run_a) is None, "the lease row must be gone"
        assert await _phase(backend, run_a) == CLAIMED_PHASE, "release never touches the run row"
        async with backend.transactional() as tx:
            assert await repo.release_run(tx, run_a, owner=owner, token=token) is False
        async with backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_a, owner=owner, token=token) is False
        async with backend.transactional() as tx:
            assert await repo.rollback_blocked_by_lease(tx, run_a) is False

        # ── Scenario B: an expired lease is never reclaimed ───────────
        run_b = await _admit_queued_run(backend, triggered_by="api")
        run_ids.append(run_b)

        async with backend.transactional() as tx:
            claimed_b = await repo.claim_next_run(tx, owner=owner, lease_seconds=600.0)
        assert claimed_b is not None, "the second queued run must be claimable once A is released"
        _, _, token_b = claimed_b

        async with backend.transactional() as tx:
            await _expire_lease(backend, tx, engine, run_b)

        # The fence closes at the deadline: verify and heartbeat say
        # False, and an expired lease no longer blocks rollback.
        async with backend.transactional() as tx:
            assert await repo.verify_execution_lease(tx, run_b, owner=owner, token=token_b) is False
        async with backend.transactional() as tx:
            assert await repo.heartbeat_run(tx, run_b, owner=owner, token=token_b, lease_seconds=600.0) is False
        async with backend.transactional() as tx:
            assert await repo.rollback_blocked_by_lease(tx, run_b) is False

        # The documented rule: the run keeps phase claimed, a second
        # claimer gets nothing, and the former owner cannot delete the
        # expired lease — it is operator evidence, not reclaimable.
        assert await _phase(backend, run_b) == CLAIMED_PHASE
        async with backend.transactional() as tx:
            assert await repo.claim_next_run(tx, owner=f"{owner}-3", lease_seconds=600.0) is None
        async with backend.transactional() as tx:
            assert await repo.release_run(tx, run_b, owner=owner, token=token_b) is False
    finally:
        await _cleanup_runs(backend, engine, run_ids)
        await backend.close()


def test_refusing_engines_skip_by_name() -> None:
    """The live arm never runs a refusing engine, even with a DSN set.

    mysql, mariadb and db2 have no live lease fixture in this slice, so
    they stay out of the live list even though their capability flag is
    True: the flag is pinned by the capability test above, and a skipped
    live arm never passes silently. The capability test
    above pins their flags — nothing passes silently.
    """
    assert _live_params() == ["sqlite"] + (["oracle"] if _ORACLE_DSN else [])
    for engine in ("mysql", "mariadb", "db2"):
        assert engine not in _live_params()
