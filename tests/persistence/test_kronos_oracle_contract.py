"""KRONOS recall-series contract for Oracle (and Db2 by inheritance).

Runs against every engine whose DSN env var is set:

* ``sqlite`` -- always runs (tmp-file database, the CI reference);
* ``oracle`` -- runs only when ``MNEMOS_TEST_ORACLE_DSN`` points at a
  disposable Oracle service, otherwise skips naming the variable;
* ``db2`` -- runs only when ``MNEMOS_TEST_DB2_DSN`` points at a
  disposable Db2 service (compat mode), otherwise skips;
* ``postgres`` -- its KRONOS reads stay on the legacy pool path and do
  not serve the ABC, so it is skipped *by name* here;
* ``mysql`` / ``mariadb`` -- no repository yet; skipped by name.

The cases are the contract from
:mod:`mnemos.persistence.kronos_repository`:

1. counters fallback serves per-memory rows with ``source='counters'``
   when the event table is absent;
2. namespace fencing -- no cross-namespace rows, ever;
3. the window is half-open ``[since, until)`` and mandatory;
4. the cap reports ``truncated=True`` and keeps the newest rows;
5. non-positive counts never consume the cap;
6. out-of-window rows are dropped defensively.

Fake-cursor suites run everywhere with no server:
``tests/persistence/test_kronos_oracle_fake.py`` covers the Oracle
statement shape (named binds, ``FETCH FIRST``, ORA-00942 fallback)
and the Db2 native spelling (``?`` binds, SQLSTATE 42704 fallback).
"""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.kronos_repository import (
    KronosRepository,
    RecallSeries,
)
from tests.persistence._test_purge import purge_pinakes_namespace

UTC = timezone.utc

ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

CONFORMING_BACKENDS = ("sqlite", "oracle", "db2")
UNSUPPORTED_BACKENDS = ("postgres", "mysql", "mariadb")


def _settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms and engines with no readable width use the local default;
    # live engines mirror the provisioned width (read through the factory's
    # canonical build, which honours MNEMOS_EMBEDDING_DIM for the build).
    return provisioned_settings()


async def _sqlite_handle(tmp_path: Any):  # type: ignore[no-untyped-def]
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "kronos-oracle-contract.db", _settings())
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


async def _purge_contract_rows(backend: Any) -> None:
    """Delete only rows in this contract's explicitly owned namespaces."""
    for namespace in tuple(_OWNED_NAMESPACES):
        suite_prefix = (
            "other-kronos-contract-" if namespace.startswith("other-kronos-contract-") else "kronos-contract-"
        )
        await purge_pinakes_namespace(_sql, backend, suite_prefix=suite_prefix, namespace=namespace)
        _OWNED_NAMESPACES.discard(namespace)


async def _oracle_handle():  # type: ignore[no-untyped-def]
    from tests.persistence._embedding_dim import build_live_backend

    dsn = os.environ[ORACLE_DSN_ENV]

    # Build through the canonical factory with the shared helper: the
    # embedding width follows the live column through the provisioned
    # width (never a pinned literal), and the environment is restored.
    backend = await build_live_backend("oracle", dsn, extra_env={"ORACLE_DSN": dsn})
    try:
        await _purge_contract_rows(backend)
        yield backend
    finally:
        await _purge_contract_rows(backend)
        await backend.close()


async def _db2_handle():  # type: ignore[no-untyped-def]
    from tests.persistence._embedding_dim import build_live_backend

    dsn = os.environ[DB2_DSN_ENV]

    # Build through the canonical factory with the shared helper: the
    # embedding width follows the live column through the provisioned
    # width (never a pinned literal), and the environment is restored.
    backend = await build_live_backend("db2", dsn)
    try:
        await _purge_contract_rows(backend)
        yield backend
    finally:
        await _purge_contract_rows(backend)
        await backend.close()


@pytest_asyncio.fixture
async def kronos_backend(request: Any, tmp_path: Any):  # type: ignore[no-untyped-def]
    """Yield a live backend for the requested engine, or skip by name."""
    name = request.param
    if name == "sqlite":
        async for backend in _sqlite_handle(tmp_path):
            yield backend
        return
    if name == "oracle":
        if not os.environ.get(ORACLE_DSN_ENV):
            pytest.skip(f"oracle backend not configured -- set {ORACLE_DSN_ENV} to a live database to run this arm")
        async for backend in _oracle_handle():
            yield backend
        return
    if name == "db2":
        if not os.environ.get(DB2_DSN_ENV):
            pytest.skip(f"db2 backend not configured -- set {DB2_DSN_ENV} to a live database to run this arm")
        async for backend in _db2_handle():
            yield backend
        return
    if name == "postgres":
        pytest.skip("postgres serves KRONOS through its legacy pool path, not the recall-series ABC")
    pytest.skip(f"unsupported backend: {name} -- no KRONOS recall-series repository yet")


def _conforming():  # type: ignore[no-untyped-def]
    return pytest.mark.parametrize(
        "kronos_backend",
        [pytest.param(name, id=name) for name in CONFORMING_BACKENDS],
        indirect=True,
    )


async def _insert_counter_row(
    backend: Any,
    *,
    memory_id: str,
    namespace: str,
    recalled_at: datetime,
    count: int,
) -> None:
    """Seed one ``memories`` row with per-memory recall counters.

    Goes through raw SQL on the backend's own transaction so the test
    works on every engine without depending on each repository's
    ``insert_memory`` signature. Only widely portable column types are
    used (text id/content, integer count, timestamp instant).
    """
    now = datetime.now(UTC)
    created = recalled_at - timedelta(hours=1)
    columns = "(id, content, namespace, created, updated, last_recalled_at, recall_count)"
    content = f"content for {memory_id}"
    # Oracle takes named ``:name`` binds through a cursor. Every other engine
    # here (sqlite, db2) takes positional ``?`` binds.
    if type(backend).__name__.startswith("Oracle"):
        sql = f"INSERT INTO memories {columns} VALUES (:id, :content, :namespace, :created, :updated, :recalled_at, :recall_count)"
        params: Any = {
            "id": memory_id,
            "content": content,
            "namespace": namespace,
            "created": created,
            "updated": now,
            "recalled_at": recalled_at,
            "recall_count": count,
        }
    else:
        sql = f"INSERT INTO memories {columns} VALUES (?, ?, ?, ?, ?, ?, ?)"
        params = (memory_id, content, namespace, created, now, recalled_at, count)
    async with backend.transactional() as tx:
        conn = getattr(tx, "conn", tx)
        if not type(backend).__name__.startswith("Oracle") and hasattr(conn, "execute"):
            # sqlite/db2 connection executes directly; transactional() owns the commit.
            await conn.execute(sql, params)
            return
        cursor = conn.cursor()
        cursor = await cursor if hasattr(cursor, "__await__") else cursor
        try:
            await _execute_cursor(cursor, sql, params)
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                result = close()
                if asyncio.iscoroutine(result):
                    await result


async def _execute_cursor(cursor: Any, sql: str, params: Any) -> None:
    """Execute a cursor call whether the driver is sync or async."""
    result = cursor.execute(sql, params)
    if asyncio.iscoroutine(result):
        await result


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Execute bound SQL using the supported engine's native bind style."""
    engine = type(backend).__name__.removesuffix("Native").removesuffix("Backend").lower()
    async with backend.transactional() as tx:
        conn = getattr(tx, "conn", tx)
        if engine == "sqlite":
            cursor = await conn.execute(sql, params)
            try:
                return list(await cursor.fetchall()) if fetch else []
            finally:
                await cursor.close()

        from mnemos.persistence.oracle_helpers import _call

        cursor = conn.cursor()
        cursor = await cursor if hasattr(cursor, "__await__") else cursor
        try:
            if engine == "oracle":
                binds = iter(range(1, len(params) + 1))
                query = "".join(f":{next(binds)}" if char == "?" else char for char in sql)
            else:
                query = sql
            await _call(cursor.execute, query, list(params))
            return [tuple(row) for row in await _call(cursor.fetchall)] if fetch else []
        finally:
            await _call(cursor.close)


_OWNED_NAMESPACES: set[str] = set()


def _ns(prefix: str = "kronos-contract-") -> str:
    namespace = prefix + uuid.uuid4().hex[:8]
    _OWNED_NAMESPACES.add(namespace)
    return namespace


# ── contract cases ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_counters_fallback_serves_rows_and_says_so(kronos_backend: Any) -> None:
    """No event table: the counters fallback serves the read and says so."""
    namespace = _ns()
    memory_id = f"{namespace}-c-1"
    base = datetime.now(UTC) - timedelta(hours=2)
    await _insert_counter_row(kronos_backend, memory_id=memory_id, namespace=namespace, recalled_at=base, count=7)

    series = await kronos_backend.recall_series(
        namespace=namespace,
        since=base - timedelta(hours=1),
        until=base + timedelta(hours=1),
    )

    assert isinstance(series, RecallSeries)
    assert series.source == "counters", series.source
    assert [row.memory_id for row in series.rows] == [memory_id]
    assert series.rows[0].recall_count == 7
    assert series.truncated is False


@pytest.mark.asyncio
@_conforming()
async def test_recall_series_is_namespace_scoped(kronos_backend: Any) -> None:
    """No cross-namespace rows, ever."""
    namespace = _ns()
    memory_id = f"{namespace}-n-1"
    base = datetime.now(UTC) - timedelta(hours=2)
    await _insert_counter_row(kronos_backend, memory_id=memory_id, namespace=namespace, recalled_at=base, count=2)
    other_namespace = _ns("other-kronos-contract-")
    await _insert_counter_row(
        kronos_backend, memory_id=f"{other_namespace}-n-2", namespace=other_namespace, recalled_at=base, count=2
    )

    series = await kronos_backend.recall_series(
        namespace=namespace,
        since=base - timedelta(hours=1),
        until=base + timedelta(hours=1),
    )

    assert {row.memory_id for row in series.rows} == {memory_id}


@pytest.mark.asyncio
@_conforming()
async def test_recall_series_window_is_half_open(kronos_backend: Any) -> None:
    """``[since, until)``: the lower bound admits, the upper excludes."""
    namespace = _ns()
    at_since_id, at_until_id = f"{namespace}-at-since", f"{namespace}-at-until"
    base = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
    await _insert_counter_row(kronos_backend, memory_id=at_since_id, namespace=namespace, recalled_at=base, count=1)
    await _insert_counter_row(
        kronos_backend, memory_id=at_until_id, namespace=namespace, recalled_at=base + timedelta(hours=1), count=1
    )

    series = await kronos_backend.recall_series(
        namespace=namespace,
        since=base,
        until=base + timedelta(hours=1),
    )

    assert {row.memory_id for row in series.rows} == {at_since_id}


@pytest.mark.asyncio
@_conforming()
async def test_recall_series_caps_rows_and_reports_truncation(kronos_backend: Any) -> None:
    """The cap keeps the newest rows and reports ``truncated=True``."""
    namespace = _ns()
    base = datetime.now(UTC) - timedelta(hours=6)
    for idx in range(4):
        await _insert_counter_row(
            kronos_backend,
            memory_id=f"{namespace}-cap-{idx}",
            namespace=namespace,
            recalled_at=base + timedelta(hours=idx),
            count=1,
        )

    capped = await kronos_backend.recall_series(
        namespace=namespace,
        since=base - timedelta(hours=1),
        until=base + timedelta(hours=5),
        limit=2,
    )

    assert capped.truncated is True
    assert [row.memory_id for row in capped.rows] == [f"{namespace}-cap-3", f"{namespace}-cap-2"]

    roomy = await kronos_backend.recall_series(
        namespace=namespace,
        since=base - timedelta(hours=1),
        until=base + timedelta(hours=5),
        limit=10,
    )
    assert roomy.truncated is False
    assert len(roomy.rows) == 4


@pytest.mark.asyncio
@_conforming()
async def test_recall_series_ignores_non_positive_counts(kronos_backend: Any) -> None:
    """Zero-count rows never consume the cap or appear in the result."""
    namespace = _ns()
    real_id = f"{namespace}-real"
    base = datetime.now(UTC) - timedelta(hours=2)
    await _insert_counter_row(
        kronos_backend, memory_id=f"{namespace}-zero", namespace=namespace, recalled_at=base, count=0
    )
    await _insert_counter_row(kronos_backend, memory_id=real_id, namespace=namespace, recalled_at=base, count=3)

    series = await kronos_backend.recall_series(
        namespace=namespace,
        since=base - timedelta(hours=1),
        until=base + timedelta(hours=1),
        limit=10,
    )

    assert {row.memory_id for row in series.rows} == {real_id}
    assert series.truncated is False


@pytest.mark.asyncio
@_conforming()
async def test_recall_series_rejects_bad_window_and_limit(kronos_backend: Any) -> None:
    """The window is mandatory and the limit is a positive int."""
    until = datetime.now(UTC)
    since = until - timedelta(hours=1)
    with pytest.raises((TypeError, ValueError)):
        await kronos_backend.recall_series(namespace="root", since=since, until=since)
    with pytest.raises((TypeError, ValueError)):
        await kronos_backend.recall_series(namespace="root", since=until, until=since)
    with pytest.raises((TypeError, ValueError)):
        await kronos_backend.recall_series(namespace="root", since=since, until=until, limit=0)
    naive = datetime.now().replace(tzinfo=None)
    with pytest.raises((TypeError, ValueError)):
        await kronos_backend.recall_series(namespace="root", since=naive, until=until)


# ── structural conformance ───────────────────────────────────────────────────


def test_oracle_kronos_repository_satisfies_the_abc() -> None:
    """``OracleKronosRepository`` leaves no abstract method unimplemented."""
    from mnemos.persistence.oracle import OracleKronosRepository

    assert not OracleKronosRepository.__abstractmethods__, OracleKronosRepository.__abstractmethods__
    assert issubclass(OracleKronosRepository, KronosRepository)


def test_db2_backends_advertise_the_series_capability() -> None:
    """Db2 (compat and native) inherits the advertised capability."""
    from mnemos.persistence.base import KRONOS_SERIES_CAPABILITY, capability_details_for_backend
    from mnemos.persistence.db2 import Db2Backend, Db2BackendNative
    from mnemos.persistence.oracle import OracleBackend

    class _Stub(OracleBackend):
        def __init__(self) -> None:
            pass

    assert KRONOS_SERIES_CAPABILITY in capability_details_for_backend(_Stub())
    assert KRONOS_SERIES_CAPABILITY in capability_details_for_backend(Db2Backend.__new__(Db2Backend))
    assert KRONOS_SERIES_CAPABILITY in capability_details_for_backend(Db2BackendNative.__new__(Db2BackendNative))
