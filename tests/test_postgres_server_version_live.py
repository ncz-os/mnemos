"""Live PostgreSQL: the backend reads the server version through epimone and borrows connections with it.

Runs against a disposable server named by MNEMOS_TEST_POSTGRES_DSN; skipped otherwise.
"""

from __future__ import annotations

import os

import pytest
import pytest_asyncio

DSN = os.environ.get("MNEMOS_TEST_POSTGRES_DSN") or os.environ.get("MNEMOS_TEST_DB")

pytestmark = pytest.mark.skipif(not DSN, reason="needs MNEMOS_TEST_POSTGRES_DSN")


@pytest_asyncio.fixture
async def backend(monkeypatch):
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "8")
    monkeypatch.setattr(config, "_settings", None, raising=False)
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", DSN)
    _, be = await lifecycle.build_configured_persistence_backend(config.get_settings())
    try:
        yield be
    finally:
        await be.close()


@pytest.mark.asyncio
async def test_open_reads_the_server_version(backend):
    assert backend.server_version_num is not None
    assert backend.server_version_num >= 160000
    assert backend.pg_supports("repack") is (backend.server_version_num >= 190000)
    assert backend.pg_supports("on_conflict_do_select") is (backend.server_version_num >= 190000)


@pytest.mark.asyncio
async def test_transactional_borrows_commits_and_rolls_back(backend):
    async with backend.transactional(readonly=True) as tx:
        assert await tx.conn.fetchval("select 1") == 1
    with pytest.raises(RuntimeError):
        async with backend.transactional() as tx:
            await tx.conn.execute("create temp table if not exists lc_probe (id int)")
            raise RuntimeError("abort")
    # The pool still serves after a failed block.
    assert await backend.ping() is True


@pytest.mark.asyncio
async def test_a_fatal_driver_error_closes_the_connection_instead_of_pooling_it(backend):
    import asyncpg

    raw = None
    with pytest.raises(asyncpg.InterfaceError):
        async with backend.transactional() as tx:
            raw = tx.conn._con  # the underlying asyncpg connection behind the pool proxy
            raise asyncpg.InterfaceError("simulated")
    assert raw is not None and raw.is_closed()
    assert await backend.ping() is True


@pytest.mark.asyncio
async def test_repack_uses_the_concurrent_form_on_19_and_refuses_before(backend):
    if backend.pg_supports("repack"):
        ran = await backend.repack_tables(["memories"])
        assert ran == [("memories", 'REPACK (CONCURRENTLY) "memories"')]
    else:
        with pytest.raises(RuntimeError, match="PostgreSQL 19"):
            await backend.repack_tables(["memories"])
        ran = await backend.repack_tables(["memories"], allow_exclusive_lock=True)
        assert ran == [("memories", 'VACUUM (FULL) "memories"')]


@pytest.mark.asyncio
async def test_repack_skips_missing_tables_and_rejects_odd_names(backend):
    assert await backend.repack_tables(["no_such_table_here"], allow_exclusive_lock=True) == []
    with pytest.raises(ValueError):
        await backend.repack_tables(["memories; drop table memories"], allow_exclusive_lock=True)
