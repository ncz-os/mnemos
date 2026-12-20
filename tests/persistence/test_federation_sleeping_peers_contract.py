"""Shared contract suite for the sleeping-peer federation surface.

The same two repository methods and the same ``power_managed`` column must
behave identically on every engine MNEMOS ships:

* ``create_peer(..., power_managed=True)`` round-trips through
  ``get_sync_peer`` / ``list_peers``;
* ``update_peer({"power_managed": ...})`` is accepted and stored;
* ``record_unreachable_peer`` moves the reachability sample and leaves the
  fault surface (``last_error``, ``last_error_at``,
  ``consecutive_failures``) exactly where it was;
* ``list_peer_reachability`` reports one row per enabled peer with the flag
  coerced to a bool.

Parametrised over every backend:

* ``sqlite`` — always runs (tmp-file database, the CI reference
  implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set;
* ``mysql`` / ``mariadb`` / ``oracle`` / ``db2`` — run only when their own DSN
  variable is set (``MNEMOS_TEST_MYSQL_DSN``, ``MNEMOS_TEST_MARIADB_DSN``,
  ``MNEMOS_TEST_ORACLE_DSN``, ``MNEMOS_TEST_DB2_DSN``).

The arm that has no server skips with a reason that names the variable, and
the fake-based half of this contract — the statements themselves, by dialect —
runs everywhere in ``tests/test_federation_sleeping_peers_sql.py``. Nothing
passes silently: an unsupported backend fails the run instead of skipping.

The cases are the contract, not the implementation.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

import pytest
import pytest_asyncio

from tests.persistence._test_purge import new_sleeping_peer_run_token, purge_sleeping_peer_rows

from mnemos.domain import federation_peer_state as peer_state

#: Engine -> the environment variable that makes it runnable.
DSN_ENV_BY_BACKEND = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

EVERY_BACKEND = ("sqlite", *DSN_ENV_BY_BACKEND)


@dataclass
class PeerHandle:
    """A backend instance + the transaction factory the contract uses."""

    backend: Any
    transaction: Callable[[], Any]


def _settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # The local default mirrors the historical value; the live engines'
    # provisioned width is read through the shared helper, never pinned.
    return provisioned_settings()


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[PeerHandle]:
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "sleeping-peers-contract.db", _settings())
    await backend.open()
    try:
        yield PeerHandle(backend=backend, transaction=backend.transactional)
    finally:
        await backend.close()


async def _purge_contract_peers(handle: PeerHandle) -> None:
    """Remove only peers created with this process's run token."""
    await purge_sleeping_peer_rows(handle, run_token=_RUN_TOKEN)


async def _live_handle(name: str) -> AsyncIterator[PeerHandle]:
    """Open a backend against the operator's live server for ``name``."""
    dsn = os.environ[DSN_ENV_BY_BACKEND[name]]
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend
        from mnemos.persistence.schema import read_postgres_embedding_column_dim
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
        # Probe the provisioned width FIRST (the pool is open, no backend
        # yet): the settings mirror must agree with the live column or the
        # loud startup check refuses the backend.
        async with pool.acquire() as conn:
            width = await read_postgres_embedding_column_dim(conn)
        width = int(width) if width is not None else None
        backend = PostgresBackend(pool, provisioned_settings(width))
        try:
            await backend.open()
            handle = PeerHandle(backend=backend, transaction=backend.transactional)
            await _purge_contract_peers(handle)
            try:
                yield handle
            finally:
                await _purge_contract_peers(handle)
        finally:
            await backend.close()
            await pool.close()
        return
    # MySQL, MariaDB, Oracle and Db2 are built through the canonical factory so
    # schema ensure and pool setup match production. The embedding width
    # follows the live column through the shared helper (never a pinned
    # literal): the loud startup check refuses a configured width that
    # disagrees with the provisioned column. Oracle and Db2 also carry the
    # per-backend selection shortcut (ORACLE_DSN / DB2_DSN) beside
    # MNEMOS_DATABASE_DSN, so this arm stays on its own engine even when a
    # settings memo is already built.
    from tests.persistence._embedding_dim import build_live_backend, selection_extra_env

    backend = await build_live_backend(name, dsn, extra_env=selection_extra_env(name, dsn))
    handle = PeerHandle(backend=backend, transaction=backend.transactional)
    await _purge_contract_peers(handle)
    try:
        yield handle
    finally:
        try:
            await _purge_contract_peers(handle)
        finally:
            await backend.close()
    return


@pytest_asyncio.fixture
async def peer_handle(request: Any, tmp_path: Any) -> AsyncIterator[PeerHandle]:
    """Yield a live handle for the requested backend, or skip by name."""
    name = request.param
    if name == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
        return
    env = DSN_ENV_BY_BACKEND[name]
    if not os.environ.get(env):
        pytest.skip(f"{name} backend not configured — set {env} to a live database to run this arm")
    async for handle in _live_handle(name):
        yield handle
        return


def _every_engine():
    """Parametrize ``peer_handle`` over all six engines, as an async test."""
    return pytest.mark.parametrize(
        "peer_handle",
        [pytest.param(name, id=name) for name in EVERY_BACKEND],
        indirect=True,
    )


_RUN_TOKEN = new_sleeping_peer_run_token()
_peer_seq = 0


def _peer_kwargs(**overrides: Any) -> dict[str, Any]:
    """Peer registration kwargs.

    ``base_url`` is UNIQUE, so every call gets its own host: two peers in one
    test must not collide on it.
    """
    global _peer_seq
    _peer_seq += 1
    label = overrides.pop("name", str(_peer_seq))
    kwargs = {
        "name": f"sleeping-peer-contract-{_RUN_TOKEN}-{label}",
        "base_url": f"https://sleeping-peer-contract-{_RUN_TOKEN}-{_peer_seq}.invalid",
        "auth_token": "token",
        "namespace_filter": None,
        "category_filter": None,
        "enabled": True,
        "sync_interval_secs": 300,
        "compat_mode": "strict",
    }
    kwargs.update(overrides)
    return kwargs


# ── The contract ─────────────────────────────────────────────────────────────


@_every_engine()
@pytest.mark.asyncio
async def test_power_managed_defaults_false(peer_handle: PeerHandle):
    """A peer created without the flag keeps the previous behaviour."""
    async with peer_handle.transaction() as tx:
        row = await peer_handle.backend.federation.create_peer(tx, **_peer_kwargs())
    assert bool(row["power_managed"]) is False


@_every_engine()
@pytest.mark.asyncio
async def test_power_managed_round_trips(peer_handle: PeerHandle):
    """The flag survives a write and reads back as a bool on every engine."""
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-roundtrip", power_managed=True)
        )
        peer_id = str(created["id"])

    async with peer_handle.transaction() as tx:
        sync_row = await peer_handle.backend.federation.get_sync_peer(tx, peer_id)
        assert sync_row is not None, "get_sync_peer must carry power_managed"
        assert bool(sync_row["power_managed"]) is True

        listed = {str(r["id"]): r for r in await peer_handle.backend.federation.list_peers(tx)}
        assert bool(listed[peer_id]["power_managed"]) is True


@_every_engine()
@pytest.mark.asyncio
async def test_power_managed_is_updatable(peer_handle: PeerHandle):
    """The flag is an allowed peer column on every engine."""
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-update", power_managed=False)
        )
        peer_id = str(created["id"])
        turned_on = await peer_handle.backend.federation.update_peer(tx, peer_id, {"power_managed": True})
        assert bool(turned_on["power_managed"]) is True
        turned_off = await peer_handle.backend.federation.update_peer(tx, peer_id, {"power_managed": False})
        assert bool(turned_off["power_managed"]) is False


@_every_engine()
@pytest.mark.asyncio
async def test_unreachable_pass_preserves_a_previously_recorded_fault(peer_handle: PeerHandle):
    """The contract: asleep is not a fault and does not erase an existing one.

    ``record_unreachable_peer`` writes the reachability sample and leaves
    ``last_error`` / ``last_error_at`` / ``consecutive_failures`` untouched.
    A host that sleeps every night therefore never appears in the status
    endpoint's ``error_count`` because of the sleep itself.
    """
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-unreachable", power_managed=True)
        )
        peer_id = str(created["id"])
        # Record a real fault first, then an unreachable pass.
        await peer_handle.backend.federation.record_sync_error(tx, peer_id, "upstream returned 500")
        await peer_handle.backend.federation.record_consecutive_failures(tx, peer_id, 3)
        await peer_handle.backend.federation.record_unreachable_peer(tx, peer_id, reason="connect refused")

    async with peer_handle.transaction() as tx:
        row = await peer_handle.backend.federation.get_peer(tx, peer_id)
        assert row["last_unreachable_reason"] == "connect refused"
        assert row["last_unreachable_at"] is not None
        # The prior fault sample must survive the unreachable pass.
        assert row["last_error"] == "upstream returned 500"
        assert int(row["consecutive_failures"]) == 3


@_every_engine()
@pytest.mark.asyncio
async def test_reachability_reports_one_row_per_enabled_peer(peer_handle: PeerHandle):
    """The backoff gate reads this; it must be complete and typed."""
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-reachability", power_managed=True)
        )
        peer_id = str(created["id"])
        await peer_handle.backend.federation.record_unreachable_peer(tx, peer_id, reason="no route to host")

        rows = {str(r["id"]): r for r in await peer_handle.backend.federation.list_peer_reachability(tx)}

    row = rows[peer_id]
    assert row["name"] == created["name"]
    assert row["power_managed"] is True, "the flag must be coerced to a bool, not a raw column value"
    assert row["last_unreachable_reason"] == "no route to host"
    assert row["last_unreachable_at"] is not None
    assert row["sync_interval_secs"] == 300


@_every_engine()
@pytest.mark.asyncio
async def test_reachability_is_ordered_and_typed(peer_handle: PeerHandle):
    """Deterministic order across engines, and the flag is a bool either way."""
    async with peer_handle.transaction() as tx:
        await peer_handle.backend.federation.create_peer(tx, **_peer_kwargs(name="pm-zeta"))
        await peer_handle.backend.federation.create_peer(tx, **_peer_kwargs(name="pm-alpha"))
        # base_url is UNIQUE, so the second peer gets its own host.
        rows = await peer_handle.backend.federation.list_peer_reachability(tx)

    names = [r["name"] for r in rows]
    assert names == sorted(names), "list_peer_reachability must be deterministic"
    for row in rows:
        assert isinstance(row["power_managed"], bool)


@_every_engine()
@pytest.mark.asyncio
async def test_a_disabled_peer_is_not_reported(peer_handle: PeerHandle):
    """The gate only ever considers peers the worker would sync."""
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-disabled", enabled=False, power_managed=True)
        )
        rows = {str(r["id"]) for r in await peer_handle.backend.federation.list_peer_reachability(tx)}
    assert str(created["id"]) not in rows


@_every_engine()
@pytest.mark.asyncio
async def test_reachability_sample_reads_as_a_timestamp(peer_handle: PeerHandle):
    """The gate's arithmetic needs a value it can subtract from "now".

    Engines differ in how they hand one back: asyncpg and aiomysql return a
    ``datetime``, oracledb/ibm_db return a ``datetime``, and SQLite hands back
    the TEXT it stored. All of them parse to the same instant, and none of
    them is an epoch placeholder — that is what the gate depends on.
    """
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(tx, **_peer_kwargs(name="pm-ts"))
        peer_id = str(created["id"])
        await peer_handle.backend.federation.record_unreachable_peer(tx, peer_id, reason="timeout")
        row = await peer_handle.backend.federation.get_sync_peer(tx, peer_id)

    moment = peer_state._seconds_since(row["last_unreachable_at"])
    assert moment is not None, f"{type(row['last_unreachable_at']).__name__} does not parse as a timestamp"
    # Near now, not an epoch placeholder.
    assert -60 < moment < 3600


@_every_engine()
@pytest.mark.asyncio
async def test_record_sync_success_clears_sleeping_state(peer_handle: PeerHandle):
    """A successful sync clears the sleeping sample on every engine.

    Without this, a power-managed peer that wakes up and syncs successfully
    would remain permanently ``sleeping`` because ``peer_is_sleeping`` treats
    any non-null ``last_unreachable_at`` as unreachable.
    """
    async with peer_handle.transaction() as tx:
        created = await peer_handle.backend.federation.create_peer(
            tx, **_peer_kwargs(name="pm-clear", power_managed=True)
        )
        peer_id = str(created["id"])
        await peer_handle.backend.federation.record_unreachable_peer(tx, peer_id, reason="timeout")
        row = await peer_handle.backend.federation.get_sync_peer(tx, peer_id)
        assert row["last_unreachable_at"] is not None

    async with peer_handle.transaction() as tx:
        await peer_handle.backend.federation.record_sync_success(
            tx, peer_id, cursor=datetime(2026, 1, 1, tzinfo=timezone.utc), total_pulled=0
        )
        row = await peer_handle.backend.federation.get_sync_peer(tx, peer_id)
        assert row["last_unreachable_at"] is None
        assert row["last_unreachable_reason"] is None
