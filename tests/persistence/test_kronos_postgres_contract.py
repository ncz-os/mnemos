"""Live PostgreSQL contract tests for the KRONOS recall-series repository.

Runs only when ``MNEMOS_TEST_POSTGRES_DSN`` names a real server (same
pattern as ``tests/persistence/test_model_registry_contract.py``); every
arm skips with a reason that names the variable otherwise. The fake-based
unit tests in ``test_kronos_postgres_fake.py`` cover the same repository on
every engine host without a server.

The contract the tests pin:

* the repository serves the bounded, namespace-scoped recall series through
  the ``KronosRepository`` ABC on a real PostgreSQL server;
* the event log (``memory_recall_log``) is preferred when it holds rows in
  the window (``source='events'``), and the per-memory counters on
  ``memories`` serve the fallback (``source='counters'``) when the event
  table is absent or empty for the window;
* the window is half-open and mandatory, the cap is a hard row limit
  reported through ``truncated``, and identical rows produce identical
  buckets on every engine that serves the read (the equivalence tests in
  ``tests/test_kronos_event_path_equivalence.py`` cover the analysis side).

The server's schema is established through the ordinary startup path
(``PostgresBackend.open`` -> ``ensure_postgres_schema``); the recall-log
table is operator-provisioned, so the tests create and drop it around
their own fixtures and never assume it exists.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator

import pytest
import pytest_asyncio

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"

UTC = timezone.utc

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
SINCE = NOW - timedelta(days=8)
UNTIL = NOW


def _dsn_or_skip() -> str:
    dsn = os.environ.get(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"postgres backend not configured — set {POSTGRES_DSN_ENV} to a live database to run this arm")
    return dsn


async def _backend() -> AsyncIterator[Any]:
    """A real ``PostgresBackend`` on a live server, schema ensured."""
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend
    from tests.persistence._embedding_dim import live_settings

    dsn = _dsn_or_skip()
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    backend = PostgresBackend(pool, await live_settings("postgres", pool))
    try:
        await backend.open()
        yield backend
    finally:
        await backend.close()
        await pool.close()


async def _drop_recall_log(backend: Any) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute("DROP TABLE IF EXISTS memory_recall_log")


async def _create_recall_log(backend: Any) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "CREATE TABLE memory_recall_log ("
            "id BIGSERIAL PRIMARY KEY, "
            "memory_id TEXT NOT NULL, "
            "namespace TEXT NOT NULL DEFAULT 'default', "
            "recalled_at TIMESTAMPTZ NOT NULL)"
        )


async def _insert_memory(
    backend: Any,
    *,
    memory_id: str,
    namespace: str,
    recalled_at: datetime,
    count: int,
) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "INSERT INTO memories (id, content, category, namespace, created, updated, last_recalled_at, recall_count) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            memory_id,
            f"content for {memory_id}",
            "solutions",
            namespace,
            recalled_at,
            recalled_at,
            recalled_at,
            count,
        )


async def _insert_event(
    backend: Any,
    *,
    memory_id: str,
    namespace: str,
    recalled_at: datetime,
) -> None:
    async with backend.transactional() as tx:
        await tx.conn.execute(
            "INSERT INTO memory_recall_log (memory_id, namespace, recalled_at) VALUES ($1, $2, $3)",
            memory_id,
            namespace,
            recalled_at,
        )


@pytest_asyncio.fixture
async def pg_backend():
    async for backend in _backend():
        yield backend


@pytest.mark.asyncio
async def test_recall_series_prefers_the_event_log(pg_backend):
    """Events in the window serve the series, one observation per recall,
    ``source='events'`` — the per-memory counters are never consulted."""
    await _drop_recall_log(pg_backend)
    await _create_recall_log(pg_backend)
    try:
        await _insert_memory(
            pg_backend, memory_id="pg-mem-a", namespace="pg-kronos", recalled_at=NOW - timedelta(days=1), count=5
        )
        await _insert_event(
            pg_backend, memory_id="pg-mem-a", namespace="pg-kronos", recalled_at=NOW - timedelta(hours=2)
        )
        await _insert_event(
            pg_backend, memory_id="pg-mem-a", namespace="pg-kronos", recalled_at=NOW - timedelta(hours=1)
        )

        series = await pg_backend.recall_series(namespace="pg-kronos", since=SINCE, until=UNTIL)

        assert series.source == "events"
        assert series.namespace == "pg-kronos"
        assert series.truncated is False
        # One observation per event row, count 1 each — the lifetime counter
        # on ``memories`` must not leak into an event-served series.
        assert [row.memory_id for row in series.rows] == ["pg-mem-a", "pg-mem-a"]
        assert [row.recall_count for row in series.rows] == [1, 1]
        assert series.total_recalls == 2
    finally:
        await _drop_recall_log(pg_backend)
        async with pg_backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE namespace = 'pg-kronos'")


@pytest.mark.asyncio
async def test_recall_series_falls_back_to_counters_without_the_event_table(pg_backend):
    """With no event table the fallback reads the per-memory counters and
    reports ``source='counters'`` — never an error, never an empty series."""
    await _drop_recall_log(pg_backend)
    try:
        await _insert_memory(
            pg_backend, memory_id="pg-mem-b", namespace="pg-kronos", recalled_at=NOW - timedelta(days=2), count=9
        )

        series = await pg_backend.recall_series(namespace="pg-kronos", since=SINCE, until=UNTIL)

        assert series.source == "counters"
        assert series.truncated is False
        assert [(row.memory_id, row.recall_count) for row in series.rows] == [("pg-mem-b", 9)]
        assert series.total_recalls == 9
    finally:
        async with pg_backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE namespace = 'pg-kronos'")


@pytest.mark.asyncio
async def test_recall_series_falls_back_when_the_event_window_is_empty(pg_backend):
    """The event table exists but holds no row in the window: the counters
    serve the read, and the events the window does hold are absent by
    construction."""
    await _drop_recall_log(pg_backend)
    await _create_recall_log(pg_backend)
    try:
        await _insert_memory(
            pg_backend, memory_id="pg-mem-c", namespace="pg-kronos", recalled_at=NOW - timedelta(days=3), count=4
        )
        # An event OUTSIDE the window: the window is [SINCE, UNTIL), and the
        # event sits past the upper bound.
        await _insert_event(
            pg_backend, memory_id="pg-mem-c", namespace="pg-kronos", recalled_at=UNTIL + timedelta(hours=1)
        )

        series = await pg_backend.recall_series(namespace="pg-kronos", since=SINCE, until=UNTIL)

        assert series.source == "counters"
        assert [(row.memory_id, row.recall_count) for row in series.rows] == [("pg-mem-c", 4)]
    finally:
        await _drop_recall_log(pg_backend)
        async with pg_backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE namespace = 'pg-kronos'")


@pytest.mark.asyncio
async def test_recall_series_is_namespace_scoped(pg_backend):
    """Rows of another namespace never leak into the read."""
    await _drop_recall_log(pg_backend)
    await _create_recall_log(pg_backend)
    try:
        await _insert_memory(
            pg_backend, memory_id="pg-mem-d", namespace="pg-kronos", recalled_at=NOW - timedelta(days=1), count=2
        )
        await _insert_memory(
            pg_backend,
            memory_id="pg-mem-other",
            namespace="pg-kronos-other",
            recalled_at=NOW - timedelta(days=1),
            count=7,
        )

        series = await pg_backend.recall_series(namespace="pg-kronos", since=SINCE, until=UNTIL)

        assert {row.memory_id for row in series.rows} == {"pg-mem-d"}
        assert series.total_recalls == 2
    finally:
        await _drop_recall_log(pg_backend)
        async with pg_backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE namespace IN ('pg-kronos', 'pg-kronos-other')")


@pytest.mark.asyncio
async def test_recall_series_window_is_half_open_and_the_cap_is_reported(pg_backend):
    """The window excludes its upper bound, and a cap hit is reported
    through ``truncated`` with exactly ``limit`` rows kept."""
    await _drop_recall_log(pg_backend)
    await _create_recall_log(pg_backend)
    try:
        # One event exactly at the upper bound: excluded by [SINCE, UNTIL).
        await _insert_event(pg_backend, memory_id="pg-mem-e", namespace="pg-kronos", recalled_at=UNTIL)
        # Three events inside the window, newest first.
        for hours_ago in (1, 2, 3):
            await _insert_event(
                pg_backend, memory_id="pg-mem-e", namespace="pg-kronos", recalled_at=NOW - timedelta(hours=hours_ago)
            )

        series = await pg_backend.recall_series(namespace="pg-kronos", since=SINCE, until=UNTIL, limit=2)

        assert series.truncated is True
        assert series.limit == 2
        assert len(series.rows) == 2
        assert series.source == "events"
        # The cap kept the newest instants: 1h and 2h ago, not the 3h one.
        assert [row.recalled_at for row in series.rows] == [
            NOW - timedelta(hours=1),
            NOW - timedelta(hours=2),
        ]
    finally:
        await _drop_recall_log(pg_backend)
        async with pg_backend.transactional() as tx:
            await tx.conn.execute("DELETE FROM memories WHERE namespace = 'pg-kronos'")


@pytest.mark.asyncio
async def test_facade_advertises_the_kronos_series_capability(pg_backend):
    """The Postgres facade serves the read through the ABC: it advertises
    ``kronos_series`` and exposes both the repository and the facade method
    (the route/tool selection contract)."""
    from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY
    from mnemos.persistence.kronos_series import backend_serves_kronos_series

    assert KRONOS_SERIES_CAPABILITY in pg_backend.capability_details
    assert backend_serves_kronos_series(pg_backend)
    assert hasattr(pg_backend, "kronos_series")
    assert hasattr(pg_backend, "recall_series")
