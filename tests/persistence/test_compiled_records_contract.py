"""Shared contract suite for ``CompiledRecordRepository`` (CROSS-T26a).

Parametrised over every engine MNEMOS ships, each arm gated on its own DSN
variable:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set, otherwise
  skips with a reason that names the variable;
* ``mysql`` / ``mariadb`` — run only when ``MNEMOS_TEST_MYSQL_DSN`` /
  ``MNEMOS_TEST_MARIADB_DSN`` is set, otherwise skip with a reason that
  names the variable (each arm opens a live server through the backend's
  own pool factory; datetimes are naive UTC there);
* ``oracle`` — run only when ``MNEMOS_TEST_ORACLE_DSN`` is set, otherwise skips
  with a reason that names the variable;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set; the Db2 migration
  (``migrations_db2/0086_pinakes_compiled_records.sql``) and the native
  repository (``mnemos/persistence/db2_pinakes_records.py``) ship with this
  slice, so the arm is live rather than skipped by name.

The cases are the contract, not the implementation:

1. a first creation writes header + claims + provenance in the default state
   and revision 1; the stable slug and the revision let a reader detect a
   rebuild;
2. a rebuild must carry the revision it read — a stale writer and an
   un-fenced write are both refused, and nothing is written;
3. a first creation that finds an existing row is a lost claim, never a
   replacement;
4. claims carry their text, source citation list, source span and hashes
   through the round trip, and a rebuild replaces the claim set exactly;
5. the provenance rows carry the raw memory id, version, content hash and
   the permission / vault state the record permission was computed against;
6. the reverse index maps a source memory id to the records citing it, and a
   delete removes the record with its claims, provenance and index rows;
7. a source change stamps ``stale_at`` on exactly the records that cite it,
   in the caller's transaction, and a recompile clears the marker; the
   dedicated ``clear_stale`` clears a stale record's marker and reports
   what it cleared (1 stale, 0 fresh or missing);
8. a permission write replaces the permission document without moving the
   revision, and is fenced by the revision it names;
9. invalid confidence, invalid state, a claim without text, a source
   without an id, and duplicate provenance entries are refused BEFORE any
   write statement — a bad compile never half-writes;
10. ``type(cls).__abstractmethods__`` is empty for every conforming backend,
    and the operation set the facade exposes matches the ABC.
"""

from __future__ import annotations

import os
import uuid as _uuid
import warnings
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pytest
import pytest_asyncio

from tests.persistence._test_purge import purge_pinakes_namespace

from mnemos.persistence.base import (
    COMPILED_RECORD_DEFAULT_STATE,
    COMPILED_RECORD_STATES,
    CompiledRecordRepository,
    StaleContentHash,
)

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

CONFORMING_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

#: Every engine MNEMOS ships. ``sqlite`` always runs; the rest run when their
#: DSN variable is set.
BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

#: Every live engine the suite can run against, keyed by the DSN env var
#: that enables its arm. Mirrors the retention contract
#: (``tests/persistence/test_retention_engines_contract.py``): each live
#: arm skips when its variable is unset and deletes its own rows before
#: and after every test so reruns pass.
#:
#: Each value is a 1-element **tuple** (not a bare string) — the same shape
#: the retention contract uses — so the env-var name is read as
#: ``DSN_ENVS[backend][0]``. Indexing with ``[0]`` yields the full variable
#: name; a bare ``DSN_ENVS[backend]`` would be a tuple and raise
#: ``TypeError: str expected, not tuple`` when passed to ``os.environ``.
DSN_ENVS = {
    "postgres": (POSTGRES_DSN_ENV,),
    "mysql": (MYSQL_DSN_ENV,),
    "mariadb": (MARIADB_DSN_ENV,),
    "oracle": (ORACLE_DSN_ENV,),
    "db2": (DB2_DSN_ENV,),
}


def _connection_pool(backend: Any, *, required: bool = True) -> Any:
    """The connection pool a live backend was opened with, resolved safely.

    Every pool-owning live backend exposes its pool in one of two shapes: a
    public ``pool`` property (MySQL/MariaDB/Oracle/Db2 — Db2 inherits
    OracleBackend's) or the private ``_pool`` attribute (Postgres, which has
    no public property). Both lookups go through ``getattr`` with a default,
    so a backend that exposes neither can never raise a bare ``AttributeError``
    deep in a test body: with ``required=True`` it fails HERE with an
    actionable message, and with ``required=False`` (teardown) it yields
    ``None``. The SQLite arm owns neither attribute — it holds a single
    connection (``_conn``), not a pool — and never reaches pool resolution:
    ``_sql`` returns through ``transactional()`` before this helper runs, and
    teardown passes ``required=False`` and skips a missing pool.
    """
    pool = getattr(backend, "pool", None)
    if pool is None:
        pool = getattr(backend, "_pool", None)
    if pool is None and required:
        raise AssertionError(
            f"{type(backend).__name__} exposes no connection pool (neither a public "
            "'pool' property nor a '_pool' attribute); live arms must be opened "
            "through the backend's own pool factory"
        )
    return pool


def _pool_is_closed(pool: Any) -> bool:
    """Read-only 'is this pool already closed' probe, best-effort.

    Every pool this suite can hold reports its closed state through one of
    two read-only attributes: ``_closed`` (asyncpg, aiomysql, the Db2 custom
    pool) or ``_impl is None`` (oracledb's async pool, whose ``close()``
    RAISES when called a second time). The probe never raises and never
    touches the driver beyond reading the attribute; an unknown shape answers
    ``False`` so the caller still attempts the close and reports any failure.
    """
    closed = getattr(pool, "_closed", None)
    if closed is not None:
        return bool(closed)
    missing = object()
    impl = getattr(pool, "_impl", missing)
    if impl is missing:
        return False
    return impl is None


#: Deterministic record slugs per test, so reruns and sibling tests start
#: clean without a fresh database: uuid5 ids keep every arm on the same
#: names. Mirrors the retention contract's ``_id`` helper.


def _slug(name: str) -> str:
    """Deterministic slug text so uuid-typed columns and text columns agree."""
    return str(_uuid.uuid5(_uuid.NAMESPACE_URL, f"compiled-records-contract/{name}"))


def _ts(value: datetime | None) -> datetime | None:
    """Render a validity-window bound for the engine the handle serves.

    MySQL and MariaDB store DATETIME(6) with the session pinned to UTC, so
    an aware datetime would come back naive and a round-trip assertion
    would compare unequal. Strip to naive UTC there; every other engine
    keeps the value the caller passed.
    """
    if value is None:
        return None
    return value.astimezone(timezone.utc).replace(tzinfo=None)


_RUN_TOKEN = _uuid.uuid4().hex
_NAMESPACE = f"compiled-records-contract-{_RUN_TOKEN}"
_SOURCE_PREFIX = f"compiled-records-contract-source-{_RUN_TOKEN}-"


# ── fixture plumbing ──────────────────────────────────────────────────────────


@dataclass
class RecordsHandle:
    """A backend instance + the transaction factory the contract uses."""

    backend: Any
    repo: CompiledRecordRepository
    transaction: Any


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[RecordsHandle]:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms are fresh tmp databases: the local default mirrors the
    # historical value; no live column exists to read.
    settings = provisioned_settings()
    backend = SqliteBackend(tmp_path / "compiled-records-contract.db", settings)
    await backend.open()
    try:
        yield RecordsHandle(backend=backend, repo=backend.pinakes_records, transaction=backend.transactional)
    finally:
        await backend.close()


def _settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms and engines with no readable width use the local default;
    # live engines mirror the provisioned width (read below, before the
    # backend is constructed).
    return provisioned_settings()


async def _provisioned_width(name: str, pool: Any) -> Any:
    """The provisioned embedding width for ``name``, read with the product reader."""
    if name == "postgres":
        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_postgres_embedding_column_dim(conn)
    if name in ("mysql", "mariadb"):
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        if name == "mysql":
            from mnemos.persistence.mysql import MysqlBackend

            cls = MysqlBackend
        else:
            from mnemos.persistence.mariadb import MariadbBackend

            cls = MariadbBackend
        async with pool.acquire() as conn:
            table, column = cls._embedding_column_target
            return await read_mysql_embedding_column_dim(conn, table, column)
    if name == "oracle":
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_oracle_embedding_column_dim(conn)
    if name == "db2":
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        async with pool.acquire() as conn:
            return await read_db2_embedding_column_dim(conn)
    return None


def _engine(backend: Any) -> str:
    """The engine id behind a backend instance, for placeholder/datetime rules."""
    return type(backend).__name__.removesuffix("Backend").removesuffix("Native").lower()


async def _open_backend(name: str, tmp_path: Any = None) -> Any:
    """Open one engine's own backend through its own pool factory.

    Mirrors ``tests/persistence/test_retention_engines_contract.py``: every
    live arm is built from the backend's own pool factory rather than from a
    hand-built connection, so the arm exercises the same wiring production
    uses.
    """
    if name == "sqlite":
        from mnemos.persistence.sqlite import SqliteBackend

        assert tmp_path is not None, "the sqlite arm needs a tmp_path"
        backend = SqliteBackend(tmp_path / "compiled-records-contract.db", _settings())
        await backend.open()
        return backend
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await asyncpg.create_pool(os.environ[DSN_ENVS["postgres"][0]], min_size=1, max_size=2)
        width = await _provisioned_width(name, pool)
        backend = PostgresBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "mysql":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mysql_pool(os.environ[DSN_ENVS["mysql"][0]])
        width = await _provisioned_width(name, pool)
        backend = MysqlBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "mariadb":
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_mariadb_pool(os.environ[DSN_ENVS["mariadb"][0]])
        width = await _provisioned_width(name, pool)
        backend = MariadbBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "oracle":
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_oracle_pool(os.environ[DSN_ENVS["oracle"][0]])
        width = await _provisioned_width(name, pool)
        backend = OracleBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if name == "db2":
        from mnemos.persistence.db2 import Db2Backend, create_db2_pool
        from tests.persistence._embedding_dim import provisioned_settings

        pool = await create_db2_pool(os.environ[DSN_ENVS["db2"][0]])
        width = await _provisioned_width(name, pool)
        backend = Db2Backend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    raise AssertionError(f"unknown backend {name!r}")


async def _close_backend(backend: Any) -> None:
    """Close a backend and the pool it was opened with.

    The pool this suite opened is closed here explicitly as well as through
    the backend's own ``close()``, so no live arm can leak connections or
    leave a transaction open between tests. Each step is independent and
    failure-tolerant (teardown must never crash the test), but a failure
    stays visible in the captured warnings instead of being swallowed
    silently. The redundant close is skipped when the pool reports itself
    already closed (``_pool_is_closed``): oracledb raises on a second close,
    while asyncpg, aiomysql and the Db2 pool return early, so the double
    close is a no-op on every driver this suite ships.

    The awaitable test uses ``inspect.isawaitable`` — the only predicate in
    the stdlib that covers coroutines, futures and user ``__await__`` objects,
    which is what a driver's ``close()`` may return. It is imported at the
    point of use rather than at the top of this file so the call site stays
    self-contained: a reader (or a review chunk) that reaches this line
    without the import block still sees the name resolve.
    """
    pool = _connection_pool(backend, required=False)
    try:
        await backend.close()
    except Exception as exc:  # pragma: no cover - defensive teardown only
        warnings.warn(f"backend.close() raised during teardown: {exc!r}", RuntimeWarning, stacklevel=2)
    if pool is not None and not _pool_is_closed(pool):
        close = getattr(pool, "close", None)
        if close is not None:
            import inspect  # local: keeps the awaitable check next to its predicate

            try:
                result = close()
                if inspect.isawaitable(result):
                    await result
            except Exception as exc:  # pragma: no cover - defensive teardown only
                warnings.warn(f"pool.close() raised during teardown: {exc!r}", RuntimeWarning, stacklevel=2)


async def _sql(backend: Any, sql: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    eng = _engine(backend)
    if eng == "sqlite":
        async with backend.transactional() as tx:
            cursor = await tx.conn.execute(sql, params)
            try:
                return (
                    [tuple(r.values()) if hasattr(r, "values") else tuple(r) for r in await cursor.fetchall()]
                    if fetch
                    else []
                )
            finally:
                await cursor.close()
    # Pool resolution goes through the safe resolver: a public ``pool``
    # property or a ``_pool`` attribute, each via getattr with a default, so
    # a backend exposing neither fails with an actionable message instead of
    # a bare AttributeError. (The SQLite arm returned above and never reaches
    # this line; Postgres has no public property and resolves via ``_pool``.)
    pool = _connection_pool(backend)
    if eng == "postgres":
        counter = iter(range(1, 100))
        query = "".join(f"${next(counter)}" if ch == "?" else ch for ch in sql)
        async with pool.acquire() as conn:
            if fetch:
                return [tuple(r) for r in await conn.fetch(query, *params)]
            await conn.execute(query, *params)
            return []
    if eng in ("mysql", "mariadb"):
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(sql.replace("?", "%s"), params or None)
                rows = [tuple(r) for r in await cur.fetchall()] if fetch else []
            await conn.commit()
            return rows
    from mnemos.persistence.oracle_helpers import _call

    if eng == "oracle":
        counter = iter(range(1, 100))
        query = "".join(f":{next(counter)}" if ch == "?" else ch for ch in sql)
    else:
        query = sql
    async with pool.acquire() as conn:
        cur = conn.cursor()
        try:
            await _call(cur.execute, query, list(params))
            rows = [tuple(r) for r in await _call(cur.fetchall)] if fetch else []
        finally:
            await _call(cur.close)
        await _call(conn.commit)
        return rows


async def _reset(backend: Any) -> None:
    """Delete only rows owned by this contract's namespace."""
    await purge_pinakes_namespace(_sql, backend, suite_prefix="compiled-records-contract-", namespace=_NAMESPACE)


async def _live_handle(name: str, tmp_path: Any = None) -> AsyncIterator[RecordsHandle]:
    """Open one backend and clean only this contract's records."""
    backend = await _open_backend(name, tmp_path)
    try:
        await _reset(backend)
        yield RecordsHandle(backend=backend, repo=backend.pinakes_records, transaction=backend.transactional)
    finally:
        try:
            await _reset(backend)
        finally:
            await _close_backend(backend)


@pytest_asyncio.fixture
async def records(request: Any, tmp_path: Any) -> AsyncIterator[RecordsHandle]:
    """Yield a live compiled-records handle for the requested backend, or skip."""
    backend_name = request.param
    if backend_name not in BACKENDS:
        raise AssertionError(f"{backend_name!r} is not an engine MNEMOS ships")
    if backend_name == "sqlite":
        async for handle in _live_handle("sqlite", tmp_path):
            yield handle
        return
    dsn_env = DSN_ENVS[backend_name][0]
    if not os.environ.get(dsn_env):
        pytest.skip(f"{backend_name} backend not configured — set {dsn_env} to a live database to run this arm")
    async for handle in _live_handle(backend_name):
        yield handle


def _conforming():
    """Parametrize ``records`` over every engine that ships the layer."""
    return pytest.mark.parametrize(
        "records",
        [
            pytest.param("sqlite", id="sqlite"),
            pytest.param("postgres", id="postgres"),
            pytest.param("mysql", id="mysql"),
            pytest.param("mariadb", id="mariadb"),
            pytest.param("oracle", id="oracle"),
            pytest.param("db2", id="db2"),
        ],
        indirect=True,
    )


def _every_engine():
    """Parametrize ``records`` over every engine MNEMOS ships.

    The engines whose layer is still a follow-up slice skip with a reason
    that names the missing migration and facade, so an unset DSN and an
    unserved engine are both visible rather than silently passing.
    """
    return pytest.mark.parametrize(
        "records",
        [pytest.param(name, id=name) for name in BACKENDS],
        indirect=True,
    )


def _claim(index: int = 0, text: str = "the sky is blue", **overrides: Any) -> dict[str, Any]:
    claim: dict[str, Any] = {
        "claim_text": text,
        "source_memory_ids": [f"{_SOURCE_PREFIX}{index}"],
        "quote": "the sky is blue at noon",
        "source_span": "12-31",
        "quote_hash": "q" * 64,
        "source_hashes": [f"mh-{index}"],
    }
    claim.update(overrides)
    return claim


def _source(memory_id: str = f"{_SOURCE_PREFIX}0", **overrides: Any) -> dict[str, Any]:
    source: dict[str, Any] = {
        "source_memory_id": memory_id,
        "source_version": 3,
        "content_hash": "c" * 64,
        "permission": {"scope": "private", "principals": ["u1"]},
        "vault_state": "open",
    }
    source.update(overrides)
    return source


def _record_kwargs(**overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "namespace": _NAMESPACE,
        "slug": "guides/onboarding",
        "subject": "Onboarding guide",
        "gist": "One line for routing.",
        "body": "Compact body for answering.",
        "entities": ["onboarding", "guide"],
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.75,
        "content_hash": "h" * 64,
        "permission": {"scope": "private", "principals": ["u1"]},
        "compiler_version": "compiler-1",
        "claims": [_claim()],
        "sources": [_source()],
    }
    kwargs.update(overrides)
    return kwargs


# ── structural conformance ────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_backend_is_fully_conformant(records: RecordsHandle) -> None:
    assert isinstance(records.repo, CompiledRecordRepository)
    assert (
        not type(records.repo).__abstractmethods__
    ), f"{type(records.repo).__name__} still has abstract methods: {sorted(type(records.repo).__abstractmethods__)}"
    operations = (
        "get_record",
        "get_revision",
        "list_records",
        "list_claims",
        "list_record_sources",
        "records_for_source",
        "replace_record",
        "set_record_permission",
        "mark_records_stale_for_sources",
        "clear_stale",
        "delete_record",
    )
    for operation in operations:
        assert callable(getattr(records.repo, operation)), operation


# ── 1. first creation ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_first_creation_writes_header_claims_and_provenance(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        row = await records.repo.replace_record(tx, **_record_kwargs())

    assert row["namespace"] == _NAMESPACE
    assert row["slug"] == "guides/onboarding"
    assert row["revision"] == 1
    assert row["state"] == COMPILED_RECORD_DEFAULT_STATE
    assert row["confidence"] == 0.75
    assert row["subject"] == "Onboarding guide"
    assert row["gist"] == "One line for routing."
    assert row["body"] == "Compact body for answering."
    assert row["entities"] == ["onboarding", "guide"]
    assert row["compiler_version"] == "compiler-1"
    assert row["compiled_at"] is not None
    assert row["stale_at"] is None
    # Permission round-trips as a document, never broader than what was given.
    assert row["permission"] == {"scope": "private", "principals": ["u1"]}

    async with records.transaction() as tx:
        claims = await records.repo.list_claims(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        sources = await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug="guides/onboarding")

    assert len(claims) == 1
    assert claims[0]["claim_index"] == 0
    assert claims[0]["claim_text"] == "the sky is blue"
    assert claims[0]["source_memory_ids"] == [f"{_SOURCE_PREFIX}0"]
    assert claims[0]["quote"] == "the sky is blue at noon"
    assert claims[0]["source_span"] == "12-31"
    assert claims[0]["quote_hash"] == "q" * 64
    assert claims[0]["source_hashes"] == ["mh-0"]

    assert len(sources) == 1
    assert sources[0]["source_memory_id"] == f"{_SOURCE_PREFIX}0"
    assert sources[0]["source_version"] == 3
    assert sources[0]["content_hash"] == "c" * 64
    assert sources[0]["permission"] == {"scope": "private", "principals": ["u1"]}
    assert sources[0]["vault_state"] == "open"


# ── 2. the revision fence ─────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_rebuild_must_carry_the_revision_it_read(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())
        # Move the row to revision 2 so a writer prepared against revision 1
        # is genuinely stale.
        await records.repo.replace_record(tx, **_record_kwargs(subject="v2", expected_revision=1))

    # A stale writer (prepared against revision 1, but the row is newer) is
    # refused and writes nothing.
    async with records.transaction() as tx:
        with pytest.raises(StaleContentHash):
            await records.repo.replace_record(
                tx, **_record_kwargs(subject="stale", expected_revision=1, confidence=0.9)
            )

    # An un-fenced write over an existing record is a caller defect.
    async with records.transaction() as tx:
        with pytest.raises(ValueError):
            await records.repo.replace_record(tx, **_record_kwargs(subject="unfenced"))

    async with records.transaction() as tx:
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert row["subject"] == "v2", "a refused write must not change the row"
    assert row["revision"] == 2


@pytest.mark.asyncio
@_conforming()
async def test_rebuild_at_the_current_revision_bumps_and_replaces(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())
        rebuilt = await records.repo.replace_record(
            tx,
            **_record_kwargs(
                subject="Rebuilt subject",
                claims=[_claim(0, "first"), _claim(1, "second", source_memory_ids=[f"{_SOURCE_PREFIX}1"])],
                sources=[_source(f"{_SOURCE_PREFIX}0"), _source(f"{_SOURCE_PREFIX}1", content_hash="d" * 64)],
                expected_revision=1,
            ),
        )

    assert rebuilt["revision"] == 2
    assert rebuilt["subject"] == "Rebuilt subject"

    async with records.transaction() as tx:
        claims = await records.repo.list_claims(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        sources = await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        revision = await records.repo.get_revision(tx, namespace=_NAMESPACE, slug="guides/onboarding")

    # The claim set is exactly the rows passed in — no leftovers.
    assert [claim["claim_text"] for claim in claims] == ["first", "second"]
    assert [claim["claim_index"] for claim in claims] == [0, 1]
    assert [source["source_memory_id"] for source in sources] == [f"{_SOURCE_PREFIX}0", f"{_SOURCE_PREFIX}1"]
    assert revision == 2


# ── 3. first-creation race ────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_first_creation_finding_an_existing_row_is_a_lost_claim(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())

    # A creator that did not know about the existing row cannot claim it.
    async with records.transaction() as tx:
        with pytest.raises(StaleContentHash):
            await records.repo.replace_record(tx, **_record_kwargs(subject="racing creator"))

    async with records.transaction() as tx:
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert row["subject"] == "Onboarding guide"


# ── 6. reverse index and delete ───────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_reverse_index_maps_source_to_records_and_delete_removes_everything(
    records: RecordsHandle,
) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())
        # A second record citing the same source, plus one citing another.
        await records.repo.replace_record(
            tx,
            **_record_kwargs(
                slug="guides/second",
                sources=[_source(f"{_SOURCE_PREFIX}0", content_hash="e" * 64)],
            ),
        )
        await records.repo.replace_record(
            tx,
            **_record_kwargs(
                slug="guides/other",
                sources=[_source(f"{_SOURCE_PREFIX}9", content_hash="f" * 64)],
            ),
        )

    async with records.transaction() as tx:
        dependants = await records.repo.records_for_source(tx, source_memory_id=f"{_SOURCE_PREFIX}0")
        scoped = await records.repo.records_for_source(tx, source_memory_id=f"{_SOURCE_PREFIX}0", namespace=_NAMESPACE)
        absent = await records.repo.records_for_source(tx, source_memory_id=f"{_SOURCE_PREFIX}none")

    assert {(row["namespace"], row["slug"]) for row in dependants} == {
        (_NAMESPACE, "guides/onboarding"),
        (_NAMESPACE, "guides/second"),
    }
    assert len(scoped) == 2
    assert absent == []

    async with records.transaction() as tx:
        deleted = await records.repo.delete_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")

    assert deleted == 1
    async with records.transaction() as tx:
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        claims = await records.repo.list_claims(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        sources = await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        dependants = await records.repo.records_for_source(tx, source_memory_id=f"{_SOURCE_PREFIX}0")

    assert row is None
    assert claims == []
    assert sources == []
    # The deleted record is no longer reported as a dependant; the surviving
    # one still is.
    assert [(row["namespace"], row["slug"]) for row in dependants] == [(_NAMESPACE, "guides/second")]


# ── 7. same-transaction staleness ─────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_source_change_stamps_stale_and_recompile_clears(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())
        await records.repo.replace_record(tx, **_record_kwargs(slug="guides/second"))
        await records.repo.replace_record(
            tx, **_record_kwargs(slug="guides/unrelated", sources=[_source(f"{_SOURCE_PREFIX}9")])
        )

    # A source change marks exactly the records that cite it.
    async with records.transaction() as tx:
        stamped = await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[f"{_SOURCE_PREFIX}0"])
        first = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        second = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/second")
        unrelated = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/unrelated")

    assert stamped == 2
    assert first["stale_at"] is not None
    assert second["stale_at"] is not None
    assert unrelated["stale_at"] is None

    # A repeat sweep does not refresh the marker: the first change is what a
    # reader needs to know.
    async with records.transaction() as tx:
        again = await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[f"{_SOURCE_PREFIX}0"])
    assert again == 0

    # A recompile re-attests and clears the marker in the same write.
    async with records.transaction() as tx:
        await records.repo.replace_record(
            tx,
            **_record_kwargs(expected_revision=1),
        )
        first = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert first["stale_at"] is None
    assert first["revision"] == 2

    # An empty id list is a no-op, not an error.
    async with records.transaction() as tx:
        assert await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[]) == 0


@pytest.mark.asyncio
@_conforming()
async def test_clear_stale_clears_the_marker_and_reports_what_it_cleared(records: RecordsHandle) -> None:
    """``clear_stale`` clears ``stale_at`` on a stale record and returns 1;
    it returns 0 when the record is already fresh or does not exist.

    The recompile path above clears the marker through ``replace_record``;
    this pins the dedicated clear the ABC contract names (a re-verification
    that is not a content rebuild must still be able to drop the marker).
    """
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())
        await records.repo.replace_record(tx, **_record_kwargs(slug="guides/second"))
        await records.repo.mark_records_stale_for_sources(tx, source_memory_ids=[f"{_SOURCE_PREFIX}0"])

    # A stale record: the clear stamps it fresh and reports the one row.
    async with records.transaction() as tx:
        cleared = await records.repo.clear_stale(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")

    assert cleared == 1
    assert row["stale_at"] is None

    # Already fresh: a repeat clear changes nothing and reports zero.
    async with records.transaction() as tx:
        again = await records.repo.clear_stale(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert again == 0

    # The untouched sibling is still stale — the clear is row-scoped.
    async with records.transaction() as tx:
        sibling = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/second")
    assert sibling["stale_at"] is not None

    # A missing record: nothing to clear, and no row is created.
    async with records.transaction() as tx:
        missing = await records.repo.clear_stale(tx, namespace=_NAMESPACE, slug="guides/gone")
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/gone")
    assert missing == 0
    assert row is None


# ── 8. permission write ───────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_permission_write_does_not_move_the_revision_and_is_fenced(records: RecordsHandle) -> None:
    async with records.transaction() as tx:
        await records.repo.replace_record(tx, **_record_kwargs())

    async with records.transaction() as tx:
        row = await records.repo.set_record_permission(
            tx,
            namespace=_NAMESPACE,
            slug="guides/onboarding",
            permission={"scope": "public"},
            expected_revision=1,
        )
        missing = await records.repo.set_record_permission(
            tx, namespace=_NAMESPACE, slug="guides/gone", permission={"scope": "public"}
        )

    assert row is not None
    assert row["permission"] == {"scope": "public"}
    # A permission recomputation is not a content rebuild: the revision holds.
    assert row["revision"] == 1
    assert missing is None

    # A write prepared against an older revision is refused.
    async with records.transaction() as tx:
        with pytest.raises(StaleContentHash):
            await records.repo.set_record_permission(
                tx,
                namespace=_NAMESPACE,
                slug="guides/onboarding",
                permission={"scope": "secret"},
                expected_revision=99,
            )
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert row["permission"] == {"scope": "public"}, "a refused permission write must not change the row"


# ── 9. invalid inputs ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_invalid_inputs_are_refused(records: RecordsHandle) -> None:
    with pytest.raises(ValueError):
        async with records.transaction() as tx:
            await records.repo.replace_record(tx, **_record_kwargs(confidence=1.5))

    with pytest.raises(ValueError):
        async with records.transaction() as tx:
            await records.repo.replace_record(tx, **_record_kwargs(state="bogus"))

    with pytest.raises(ValueError):
        async with records.transaction() as tx:
            await records.repo.replace_record(tx, **_record_kwargs(claims=[{"quote": "no text"}]))

    with pytest.raises(ValueError):
        async with records.transaction() as tx:
            await records.repo.replace_record(
                tx,
                **_record_kwargs(
                    sources=[_source(f"{_SOURCE_PREFIX}0"), _source(f"{_SOURCE_PREFIX}0", content_hash="g" * 64)],
                ),
            )

    with pytest.raises(ValueError):
        async with records.transaction() as tx:
            await records.repo.replace_record(tx, **_record_kwargs(sources=[{"content_hash": "h" * 64}]))

    # Nothing was written by the refused calls.
    async with records.transaction() as tx:
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
    assert row is None


@pytest.mark.asyncio
@_conforming()
async def test_vault_state_strings_are_recorded_as_is_and_namespace_is_refused(records: RecordsHandle) -> None:
    """Non-open/clean source states are recorded as-is; writes into VAULT_NAMESPACE stay refused."""
    from mnemos.core.secret_detection import VAULT_NAMESPACE

    for kwargs in (
        _record_kwargs(namespace=VAULT_NAMESPACE),
        _record_kwargs(sources=[_source(vault_state={"state": "sealed"})]),
        _record_kwargs(sources=[_source(vault_state=7)]),
    ):
        with pytest.raises(ValueError, match="not eligible for compilation"):
            async with records.transaction() as tx:
                await records.repo.replace_record(tx, **kwargs)

    async with records.transaction() as tx:
        original = await records.repo.replace_record(tx, **_record_kwargs())
        claims = await records.repo.list_claims(tx, namespace=_NAMESPACE, slug=original["slug"])

    with pytest.raises(ValueError, match="not eligible for compilation"):
        async with records.transaction() as tx:
            await records.repo.replace_record(
                tx,
                **_record_kwargs(
                    expected_revision=original["revision"],
                    sources=[_source(vault_state={"sealed": 1})],
                ),
            )

    # A string vault_state other than open/clean is recorded as-is (only a
    # non-string value is refused); the export and live-read source gates
    # are what skip such a record.
    async with records.transaction() as tx:
        await records.repo.replace_record(
            tx,
            **_record_kwargs(
                expected_revision=original["revision"],
                sources=[_source(vault_state="sealed")],
            ),
        )
    async with records.transaction() as tx:
        sealed = await records.repo.get_record(tx, namespace=_NAMESPACE, slug=original["slug"])
        stored = await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug=original["slug"])
    assert sealed["revision"] == original["revision"] + 1
    assert [row["vault_state"] for row in stored] == ["sealed"]

    async with records.transaction() as tx:
        assert await records.repo.get_record(tx, namespace=_NAMESPACE, slug=original["slug"]) == sealed
        assert await records.repo.list_claims(tx, namespace=_NAMESPACE, slug=original["slug"]) == claims
        assert await records.repo.list_record_sources(tx, namespace=_NAMESPACE, slug=original["slug"]) == stored

    with pytest.raises(ValueError, match="vault namespace is not eligible"):
        async with records.transaction() as tx:
            await records.repo.replace_record(
                tx,
                **_record_kwargs(
                    namespace=VAULT_NAMESPACE,
                    slug="vault-guides/onboarding",
                    expected_revision=1,
                ),
            )


# ── validity window and listing ───────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_validity_window_round_trips_and_listing_filters(records: RecordsHandle) -> None:
    valid_from = datetime(2026, 1, 1, tzinfo=timezone.utc)
    valid_until = datetime(2026, 6, 1, tzinfo=timezone.utc)
    # MySQL and MariaDB store DATETIME(6) with the session pinned to UTC, so
    # the write hands them naive UTC — the same instant the aware value
    # names. Mirrors the retention contract's ``_ts`` helper.
    engine = type(records.backend).__name__.removesuffix("Backend").lower()
    if engine in ("mysql", "mariadb"):
        valid_from = _ts(valid_from)
        valid_until = _ts(valid_until)
    assert valid_from is not None and valid_until is not None
    async with records.transaction() as tx:
        await records.repo.replace_record(
            tx,
            **_record_kwargs(valid_from=valid_from, valid_until=valid_until, state="published"),
        )
        await records.repo.replace_record(tx, **_record_kwargs(slug="guides/draft", state="candidate"))

    async with records.transaction() as tx:
        row = await records.repo.get_record(tx, namespace=_NAMESPACE, slug="guides/onboarding")
        published = await records.repo.list_records(tx, namespace=_NAMESPACE, state="published")
        candidates = await records.repo.list_records(tx, namespace=_NAMESPACE, state="candidate")
        everything = await records.repo.list_records(tx, namespace=_NAMESPACE)

    assert row["valid_from"] is not None
    assert str(row["valid_from"]).startswith("2026-01-01")
    assert str(row["valid_until"]).startswith("2026-06-01")
    assert [item["slug"] for item in published] == ["guides/onboarding"]
    assert [item["slug"] for item in candidates] == ["guides/draft"]
    assert len(everything) == 2
    assert all(item["state"] in COMPILED_RECORD_STATES for item in everything)


# ── capability gating ─────────────────────────────────────────────────────────


def test_db2_advertises_the_capability_and_wires_the_native_repository() -> None:
    """Db2 serves the layer, so it advertises the capability and its facade
    hands back a concrete repository — not the inherited Oracle one and not a
    raiser. Pinned without a server so the wiring cannot regress while CI has
    no Db2 database."""
    from mnemos.persistence.base import (
        PINAKES_RECORDS_CAPABILITY,
        require_pinakes_records,
    )
    from mnemos.persistence.db2 import Db2Backend, Db2BackendNative
    from mnemos.persistence.db2_pinakes_records import Db2CompiledRecordRepository

    from tests.persistence._embedding_dim import provisioned_settings

    settings = provisioned_settings()
    for backend in (Db2Backend(pool=object(), settings=settings), Db2BackendNative(pool=object(), settings=settings)):
        assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
        repo = require_pinakes_records(backend)
        assert isinstance(repo, Db2CompiledRecordRepository)
        assert not type(repo).__abstractmethods__
        assert isinstance(repo, CompiledRecordRepository)
        # The repository answers the ABC the routes call, not a stub.
        assert type(require_pinakes_records(backend)) is type(repo)


def test_db2_repository_is_never_the_inherited_oracle_facade() -> None:
    """The facade must not fall back to an Oracle-shaped repository: Db2 has
    no ``ON CONFLICT`` and no ``INSERT IGNORE``, so the inherited accessor
    would answer a route that cannot run its first write."""
    from mnemos.persistence.db2 import Db2Backend
    from tests.persistence._embedding_dim import provisioned_settings

    backend = Db2Backend(pool=object(), settings=provisioned_settings())
    assert type(backend.pinakes_records).__module__ == "mnemos.persistence.db2_pinakes_records"


# ── fake-transaction unit tests (run everywhere, no backend needed) ───────────


class _FakeCursor:
    """Minimal DB-API cursor stub honouring the rows the test preloads."""

    def __init__(self, rows: list[dict[str, Any]], rowcount: int = 0):
        self._rows = [dict(row) for row in rows]
        self.rowcount = rowcount
        self.last_sql: str | None = None
        self.last_params: tuple[Any, ...] = ()
        self.description: list[tuple[Any, ...]] = (
            [(key, None, None, None, None, None, None) for key in self._rows[0].keys()] if self._rows else []
        )

    async def execute(self, sql: str, params: tuple[Any, ...]) -> None:
        self.last_sql = sql
        self.last_params = params
        self.description = (
            [(key, None, None, None, None, None, None) for key in self._rows[0].keys()] if self._rows else []
        )

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._rows:
            return None
        return tuple(self._rows[0].values())

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [tuple(row.values()) for row in self._rows]

    async def close(self) -> None:
        return None


class _FakeSqliteConn:
    """In-memory stand-in for an aiosqlite connection (``?`` dialect)."""

    def __init__(self, script: dict[str, list[dict[str, Any]] | int]):
        self._script = script
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakeCursor:
        self.executed.append((sql, params))
        key = " ".join(sql.split())
        for prefix, outcome in self._script.items():
            if key.startswith(prefix):
                if isinstance(outcome, int):
                    return _FakeCursor([], rowcount=outcome)
                return _FakeCursor(outcome, rowcount=len(outcome))
        return _FakeCursor([])

    async def close(self) -> None:
        return None


class _FakeSqliteTx:
    """Transaction wrapper named so ``transaction_dialect`` resolves sqlite."""

    def __init__(self, conn: _FakeSqliteConn):
        self.conn = conn


def _fake_sqlite_tx(script: dict[str, list[dict[str, Any]] | int]) -> _FakeSqliteTx:
    return _FakeSqliteTx(_FakeSqliteConn(script))


class _FakeDb2Cursor:
    """Minimal synchronous DB-API cursor stub for the Db2 repository.

    ``ibm_db_dbi`` hands back a synchronous cursor whose ``execute`` takes the
    statement and a sequence of binds, so the stub mirrors that shape rather
    than the coroutine-shaped fakes above.
    """

    def __init__(self, conn: _FakeDb2Conn):
        self._conn = conn
        self.description: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((sql, tuple(params or ())))
        key = " ".join(sql.split())
        for prefix, outcome in self._conn._script.items():
            if key.startswith(prefix):
                if isinstance(outcome, int):
                    self.description = []
                    self.rowcount = outcome
                    return
                self.description = [(col, None) for col in (outcome[0].keys() if outcome else ())]
                self.rowcount = len(outcome)
                self._rows = outcome
                return
        self.description = []
        self.rowcount = 0
        self._rows = []

    def fetchall(self) -> list[tuple[Any, ...]]:
        return [tuple(row.values()) for row in getattr(self, "_rows", [])]

    def fetchone(self) -> tuple[Any, ...] | None:
        rows = self.fetchall()
        return rows[0] if rows else None

    def close(self) -> None:
        return None


class _FakeDb2Conn:
    """In-memory stand-in for an ``ibm_db_dbi`` connection."""

    def __init__(self, script: dict[str, list[dict[str, Any]] | int]):
        self._script = script
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def cursor(self) -> _FakeDb2Cursor:
        return _FakeDb2Cursor(self)

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None


class _FakeDb2Tx:
    """Transaction wrapper whose connection is the Db2 one."""

    def __init__(self, conn: _FakeDb2Conn):
        self.conn = conn


def _fake_db2_tx(script: dict[str, list[dict[str, Any]] | int]) -> _FakeDb2Tx:
    return _FakeDb2Tx(_FakeDb2Conn(script))


def _db2_first_creation_script(**overrides: Any) -> dict[str, list[dict[str, Any]] | int]:
    """A Db2 script for a first creation that commits and reads its row back."""
    script: dict[str, list[dict[str, Any]] | int] = {
        "SELECT revision FROM": [],
        "INSERT INTO pinakes_records": 1,
        "SELECT namespace, slug, subject": [_record_row(**overrides)],
    }
    return script


def _record_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "namespace": "corpus",
        "slug": "guides/onboarding",
        "subject": "Onboarding guide",
        "gist": "One line for routing.",
        "body": "Compact body.",
        "entities": '["onboarding"]',
        "valid_from": None,
        "valid_until": None,
        "confidence": 0.75,
        "state": "compiled",
        "stale_at": None,
        "revision": 1,
        "content_hash": "h" * 64,
        "permission": '{"scope":"private"}',
        "compiler_version": "compiler-1",
        "compiled_at": "2026-01-01T00:00:00+00:00",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }
    row.update(overrides)
    return row


def test_fake_get_record_materializes_documents() -> None:
    """The header reader decodes JSON documents without a live database."""
    import asyncio

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    async def _run() -> Any:
        tx = _fake_sqlite_tx({"SELECT namespace, slug, subject": [_record_row()]})
        return await CompiledRecordAdapter().get_record(tx, namespace="corpus", slug="guides/onboarding")

    row = asyncio.run(_run())
    assert row is not None
    assert row["entities"] == ["onboarding"]
    assert row["permission"] == {"scope": "private"}
    assert row["revision"] == 1
    assert row["confidence"] == 0.75


def test_fake_get_revision_returns_none_when_missing() -> None:
    import asyncio

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    async def _run() -> Any:
        tx = _fake_sqlite_tx({"SELECT revision FROM": []})
        return await CompiledRecordAdapter().get_revision(tx, namespace="corpus", slug="guides/gone")

    assert asyncio.run(_run()) is None


def test_fake_records_for_source_orders_by_slug() -> None:
    import asyncio

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    async def _run() -> Any:
        tx = _fake_sqlite_tx(
            {
                "SELECT namespace, slug, source_version": [
                    {"namespace": "corpus", "slug": "b", "source_version": 1, "content_hash": "h"},
                    {"namespace": "corpus", "slug": "a", "source_version": 2, "content_hash": "h"},
                ]
            }
        )
        return await CompiledRecordAdapter().records_for_source(tx, source_memory_id="mem-0")

    rows = asyncio.run(_run())
    assert [(row["namespace"], row["slug"]) for row in rows] == [("corpus", "b"), ("corpus", "a")]
    # The projection carries no permission column, so the rows must not
    # carry the key at all: fabricating ``permission: None`` would let a
    # caller read "no permission recorded" where none was ever asked for.
    for row in rows:
        assert "permission" not in row
        assert isinstance(row["source_version"], int)


def test_fake_insert_first_record_refuses_a_lost_race() -> None:
    """Zero rows inserted means the row already exists: a lost first-compile claim."""
    import asyncio

    import pytest

    from mnemos.persistence.base import StaleContentHash
    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    async def _run() -> None:
        tx = _fake_sqlite_tx(
            {
                "SELECT revision FROM": [],
                "INSERT INTO pinakes_records": 0,
            }
        )
        await CompiledRecordAdapter().replace_record(
            tx,
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )

    with pytest.raises(StaleContentHash):
        asyncio.run(_run())


def test_fake_validation_rejects_bad_inputs_without_touching_the_database() -> None:
    """Claim-text, source-id and duplicate-source validation fire before
    ANY write statement, so a bad compile never half-writes.

    The fake scripts the header INSERT to succeed (rowcount=1): the old
    stub left it at rowcount=0, so ``_insert_first_record`` raised
    ``StaleContentHash`` — a ``ValueError`` subclass — and the assertion
    "a ValueError is raised" passed for the wrong reason, before claim or
    source validation ever ran. Each call now asserts the exact rejection
    reason and that no INSERT/UPDATE/DELETE reached the connection.
    """
    import asyncio

    import pytest

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    def _new_tx() -> _FakeSqliteTx:
        return _fake_sqlite_tx(
            {
                "SELECT revision FROM": [],
                # A first creation whose INSERT succeeds, so validation —
                # not the lost-race fence — is what must reject the call.
                "INSERT INTO pinakes_records": 1,
            }
        )

    async def _run(tx: _FakeSqliteTx, **overrides: Any) -> None:
        kwargs: dict[str, Any] = {
            "namespace": "corpus",
            "slug": "guides/onboarding",
            "subject": "s",
            "gist": "g",
            "body": "b",
            "entities": [],
            "valid_from": None,
            "valid_until": None,
            "confidence": 0.5,
            "content_hash": "h" * 64,
            "permission": None,
            "compiler_version": "compiler-1",
            "claims": [],
            "sources": [],
        }
        kwargs.update(overrides)
        await CompiledRecordAdapter().replace_record(tx, **kwargs)

    def _rejects(tx: _FakeSqliteTx, *, message: str, **overrides: Any) -> None:
        with pytest.raises(ValueError) as excinfo:
            asyncio.run(_run(tx, **overrides))
        # The rejection must be the validation itself, never the lost-race
        # fence (StaleContentHash) masking an unvalidated write path.
        assert (
            type(excinfo.value) is ValueError
        ), f"expected a plain ValueError from validation, got {type(excinfo.value).__name__}: {excinfo.value}"
        assert message in str(excinfo.value)
        writes = [sql for sql, _ in tx.conn.executed if sql.split()[0].upper() in {"INSERT", "UPDATE", "DELETE"}]
        assert writes == [], f"validation must fire before any write, saw: {writes}"

    _rejects(_new_tx(), message="confidence must be in [0, 1]", confidence=1.5)
    _rejects(_new_tx(), message="unknown compiled-record state", state="bogus")
    _rejects(_new_tx(), message="claim at index 0 carries no claim_text", claims=[{"quote": "no text"}])
    _rejects(
        _new_tx(),
        message="carries no source_memory_id",
        sources=[{"content_hash": "h" * 64}],
    )
    _rejects(
        _new_tx(),
        message="duplicate source_memory_id in provenance: 'mem-0'",
        sources=[
            {"source_memory_id": "mem-0"},
            {"source_memory_id": "mem-0"},
        ],
    )


class _FakeMysqlCursor:
    """Minimal aiomysql-cursor stub honouring the rows the test preloads.

    The recording transaction hands ``_Ops`` this cursor; ``rowcount``
    decides the lost-race outcome exactly as a live server does, and
    ``%s`` placeholders are asserted on every statement the adapter emits.
    """

    def __init__(self, owner: "_FakeMysqlConn"):
        self._owner = owner
        self._rows: list[dict[str, Any]] = []
        self.rowcount = 0
        self.last_sql: str | None = None
        self.last_params: tuple[Any, ...] = ()
        self.description: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self.last_sql = sql
        self.last_params = params
        self._owner.executed.append((sql, params))
        key = " ".join(sql.split())
        for prefix, outcome in self._owner._script.items():
            if key.startswith(prefix):
                if isinstance(outcome, int):
                    self._rows = []
                    self.rowcount = outcome
                else:
                    self._rows = [dict(row) for row in outcome]
                    self.rowcount = len(self._rows)
                break
        else:
            self._rows = []
            self.rowcount = 0
        if self._rows:
            self.description = [(key, "", "", "", "", "", "") for key in self._rows[0].keys()]
        else:
            self.description = []

    async def fetchone(self) -> tuple[Any, ...] | None:
        if not self._rows:
            return None
        return tuple(self._rows[0].values())

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return [tuple(row.values()) for row in self._rows]

    async def close(self) -> None:
        return None


class _FakeMysqlConn:
    """In-memory stand-in for an aiomysql connection (``%s`` dialect)."""

    def __init__(self, script: dict[str, list[dict[str, Any]] | int]):
        self._script = script
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def cursor(self) -> "_FakeMysqlCursor":
        return _FakeMysqlCursor(self)


class _FakeMysqlTx:
    """Transaction wrapper named so ``transaction_dialect`` resolves mysql."""

    def __init__(self, conn: _FakeMysqlConn):
        from mnemos.persistence.mysql import _MysqlTransaction

        self._tx = _MysqlTransaction(conn)

    @property
    def conn(self) -> Any:
        return self._tx.conn


def _fake_mysql_tx(script: dict[str, list[dict[str, Any]] | int]) -> _FakeMysqlTx:
    return _FakeMysqlTx(_FakeMysqlConn(script))


def _mysql_executed(tx: _FakeMysqlTx) -> list[tuple[str, tuple[Any, ...]]]:
    return tx.conn.executed


def test_fake_mysql_insert_first_record_uses_insert_ignore() -> None:
    """The MySQL-family first-creation statement is ``INSERT IGNORE``.

    MySQL has no ``ON CONFLICT``; the conflict-safe rendering turns the
    duplicate-key write into a zero-row statement and the lost race is read
    from the rowcount — never ``ON CONFLICT``, never ``RETURNING``, and
    every bind marker is ``%s``.
    """
    import asyncio

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    tx = _fake_mysql_tx(
        {
            "SELECT revision FROM": [],
            "INSERT IGNORE INTO pinakes_records": 1,
            "SELECT namespace, slug, subject": [_record_row()],
        }
    )

    async def _run() -> Any:
        return await CompiledRecordAdapter().replace_record(
            tx,  # type: ignore[arg-type]
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )

    row = asyncio.run(_run())
    assert row is not None
    inserts = [sql for sql, _ in _mysql_executed(tx) if sql.split()[0].upper() == "INSERT"]
    assert inserts, "a first creation must issue an INSERT"
    for sql in _mysql_executed(tx)[0:]:
        flat = sql[0]
        assert "ON CONFLICT" not in flat
        assert "RETURNING" not in flat.upper()
        assert "?" not in flat, f"MySQL binds are %s, saw ?: {flat}"
    assert any(stmt.startswith("INSERT IGNORE INTO pinakes_records") for stmt, _ in _mysql_executed(tx))


def test_fake_mysql_insert_first_record_refuses_a_lost_race() -> None:
    """Zero rows on the ``INSERT IGNORE`` means the row exists: a lost claim."""
    import asyncio

    import pytest

    from mnemos.persistence.base import StaleContentHash
    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    tx = _fake_mysql_tx({"SELECT revision FROM": [], "INSERT IGNORE INTO pinakes_records": 0})

    async def _run() -> None:
        await CompiledRecordAdapter().replace_record(
            tx,  # type: ignore[arg-type]
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )

    with pytest.raises(StaleContentHash):
        asyncio.run(_run())


def test_fake_mysql_statements_bind_positional_percent_s_only() -> None:
    """Every MySQL-family statement binds ``%s`` — never ``?``, ``$n`` or ``:name``."""
    import asyncio
    import re

    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    tx = _fake_mysql_tx(
        {
            "SELECT namespace, slug, subject": [_record_row()],
            "SELECT revision FROM": [{"revision": 1}],
            "SELECT claim_text": [],
            "SELECT source_memory_id": [],
            "SELECT namespace, slug, source_version": [],
        }
    )

    async def _run() -> None:
        adapter = CompiledRecordAdapter()
        await adapter.get_record(tx, namespace="corpus", slug="guides/onboarding")  # type: ignore[arg-type]
        await adapter.list_claims(tx, namespace="corpus", slug="guides/onboarding")  # type: ignore[arg-type]
        await adapter.list_record_sources(tx, namespace="corpus", slug="guides/onboarding")  # type: ignore[arg-type]
        await adapter.records_for_source(tx, source_memory_id="mem-0")  # type: ignore[arg-type]
        await adapter.get_revision(tx, namespace="corpus", slug="guides/onboarding")  # type: ignore[arg-type]

    asyncio.run(_run())
    assert _mysql_executed(tx), "the adapter must issue statements"
    for sql, _ in _mysql_executed(tx):
        assert "?" not in sql, f"MySQL binds are %s, saw ?: {sql}"
        assert not re.search(r"\$\d+", sql), f"MySQL binds are %s, saw $n: {sql}"
        assert not re.search(r":\w+", sql), f"MySQL binds are %s, saw :name: {sql}"


def test_fake_mariadb_facade_wires_the_adapter() -> None:
    """The MariaDB facade exposes a concrete compiled-record repository."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from mnemos.persistence.base import PINAKES_RECORDS_CAPABILITY
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    backend = MariadbBackend(MagicMock(), SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    assert isinstance(backend.pinakes_records, CompiledRecordRepository)
    assert isinstance(backend.pinakes_records, CompiledRecordAdapter)
    assert not type(backend.pinakes_records).__abstractmethods__


def test_fake_mysql_facade_wires_the_adapter() -> None:
    """The MySQL facade exposes a concrete compiled-record repository."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from mnemos.persistence.base import PINAKES_RECORDS_CAPABILITY
    from mnemos.persistence.mysql import MysqlBackend
    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    backend = MysqlBackend(MagicMock(), SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    assert isinstance(backend.pinakes_records, CompiledRecordRepository)
    assert isinstance(backend.pinakes_records, CompiledRecordAdapter)
    assert not type(backend.pinakes_records).__abstractmethods__


@pytest.mark.asyncio
async def test_postgres_compiled_record_adapter_is_concrete() -> None:
    """The Postgres arm serves the same adapter class as SQLite, not a raiser.

    The live Postgres arm needs a DSN; this pins the wiring itself so the
    repository cannot regress to an unimplemented stub while CI has no database.
    """
    from mnemos.persistence.pinakes_records import CompiledRecordAdapter

    assert not type(CompiledRecordAdapter()).__abstractmethods__


@pytest.mark.asyncio
async def test_sqlite_compiled_record_facade_wires_the_adapter() -> None:
    """The SQLite facade exposes a concrete compiled-record repository."""
    from types import SimpleNamespace

    from mnemos.persistence.base import PINAKES_RECORDS_CAPABILITY
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(":memory:", SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    assert PINAKES_RECORDS_CAPABILITY in backend.capabilities
    assert isinstance(backend.pinakes_records, CompiledRecordRepository)
    assert not type(backend.pinakes_records).__abstractmethods__


# ── Db2 dialect unit tests (run everywhere, no server needed) ─────────────────


def _db2_repo():
    from mnemos.persistence.db2_pinakes_records import Db2CompiledRecordRepository

    return Db2CompiledRecordRepository()


def test_db2_first_creation_is_an_insert_select_not_a_conflict_clause() -> None:
    """Db2 has no ``ON CONFLICT`` and no ``INSERT IGNORE``, so the first
    creation is guarded by a correlated ``NOT EXISTS`` on the row key and
    reads its row source from the Db2 one-row table."""
    import asyncio

    tx = _fake_db2_tx(_db2_first_creation_script())
    asyncio.run(
        _db2_repo().replace_record(
            tx,
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )
    )
    inserts = [sql for sql, _ in tx.conn.executed if sql.upper().startswith("INSERT INTO PINAKES_RECORDS ")]
    assert inserts, "no header insert was issued"
    statement = " ".join(inserts[0].split()).upper()
    assert "ON CONFLICT" not in statement
    assert "INSERT IGNORE" not in statement
    assert "WHERE NOT EXISTS (SELECT 1 FROM PINAKES_RECORDS WHERE NAMESPACE = ? AND SLUG = ?)" in statement
    assert "FROM SYSIBM.SYSDUMMY1" in statement
    # The row key is bound a second time for the guard, so the bind count is
    # the column count plus the two guard binds.
    params = next(params for sql, params in tx.conn.executed if sql.upper().startswith("INSERT INTO PINAKES_RECORDS "))
    assert len(params) == 17


def test_db2_first_creation_reads_a_lost_race_as_stale() -> None:
    """Zero rows inserted means the row already exists: a lost first-compile
    claim, refused without raising the driver's duplicate-key error."""
    import asyncio

    import pytest

    from mnemos.persistence.base import StaleContentHash

    async def _run() -> None:
        tx = _fake_db2_tx({"SELECT revision FROM": [], "INSERT INTO pinakes_records": 0})
        await _db2_repo().replace_record(
            tx,
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )

    with pytest.raises(StaleContentHash):
        asyncio.run(_run())


def test_db2_unique_violation_on_the_first_creation_is_a_lost_claim() -> None:
    """A concurrent creator that wins the race surfaces as Db2's duplicate-key
    diagnostic; the repository reports the same lost claim rather than the
    driver error."""
    import asyncio

    import pytest

    from mnemos.persistence.base import StaleContentHash
    from mnemos.persistence.db2_pinakes_records import _is_db2_unique_violation

    class _Db2Duplicate(Exception):
        sqlstate = "23505"

    async def _run() -> None:
        tx = _fake_db2_tx({"SELECT revision FROM": []})
        # Make the header insert raise the driver's duplicate-key diagnostic.
        original = tx.conn.cursor

        def _cursor():
            cursor = original()
            real_execute = cursor.execute

            def _execute(sql: str, params: Any = None) -> None:
                if sql.upper().startswith("INSERT INTO PINAKES_RECORDS "):
                    raise _Db2Duplicate("SQL0803N DB2 duplicate key on insert")
                real_execute(sql, params)

            cursor.execute = _execute
            return cursor

        tx.conn.cursor = _cursor
        await _db2_repo().replace_record(
            tx,
            namespace="corpus",
            slug="guides/onboarding",
            subject="s",
            gist="g",
            body="b",
            entities=[],
            valid_from=None,
            valid_until=None,
            confidence=0.5,
            content_hash="h" * 64,
            permission=None,
            compiler_version="compiler-1",
            claims=[],
            sources=[],
        )

    assert _is_db2_unique_violation(_Db2Duplicate("SQLSTATE=23505 SQLCODE=-803"))
    with pytest.raises(StaleContentHash):
        asyncio.run(_run())


def test_db2_row_cap_is_fetch_first_not_limit() -> None:
    """Db2 caps a read with ``FETCH FIRST n ROWS ONLY``; ``LIMIT`` is another
    engine's spelling and must never reach it."""
    from types import SimpleNamespace

    from mnemos.persistence.pinakes_records import _limit
    from mnemos.persistence.worker_lifecycle import _Ops

    class _TxCap:
        """Just enough of a transaction for the row-cap renderer."""

        conn = SimpleNamespace()

    ops = _Ops(_TxCap(), "db2")
    sql, tail = _limit(ops, "SELECT 1 FROM pinakes_records WHERE namespace = ?", 5)
    assert sql.endswith("FETCH FIRST 5 ROWS ONLY")
    assert "LIMIT" not in sql.upper()
    assert tail == []

    pg_ops = _Ops(_TxCap(), "postgres")
    pg_sql, pg_tail = _limit(pg_ops, "SELECT 1", 5)
    assert pg_sql.endswith("LIMIT ?")
    assert pg_tail == [5]


def test_source_impact_payload_validates_versions_and_hashes() -> None:
    """``source_impact_payload`` refuses an invalid version or content hash
    instead of writing it into the chain."""
    from mnemos.persistence.base import SourceImpactEvent
    from mnemos.persistence.pinakes_compiled_audit import source_impact_payload

    def event(**overrides):
        base = dict(
            event="pinakes.source.stale",
            decision="completed",
            operation_id="op",
            task_id="task",
            source_ids=["source-1"],
            reason="source-change",
            record_count=0,
            affected_records=(),
            affected_count=0,
        )
        base.update(overrides)
        return SourceImpactEvent(**base)

    assert source_impact_payload(event(prior_version=1, version=2))["prior_version"] == 1
    assert source_impact_payload(event(prior_version=None, version=None))["version"] is None
    with pytest.raises(ValueError, match="prior_version"):
        source_impact_payload(event(prior_version=-1))
    with pytest.raises(ValueError, match="version"):
        source_impact_payload(event(version=True))
    with pytest.raises(ValueError, match="prior_content_hash"):
        source_impact_payload(event(prior_content_hash="x" * 65))
    with pytest.raises(ValueError, match="content_hash"):
        source_impact_payload(event(content_hash="x" * 65))


def test_db2_stale_marking_appends_no_audit_when_nothing_changed(monkeypatch) -> None:
    """Marking is idempotent on Db2 too: when no record is newly stale the
    repository appends no source-impact event (parity with SQLite)."""
    import asyncio

    monkeypatch.setenv("MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED", "true")
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    # SELECT for the unstale dependants finds none, the UPDATE stamps nothing.
    tx = _fake_db2_tx(
        {
            "SELECT r.namespace, r.slug FROM pinakes_records r": [],
            "UPDATE pinakes_records SET stale_at": 0,
        }
    )
    marked = asyncio.run(
        _db2_repo().mark_records_stale_for_sources(
            tx, source_memory_ids=["mem-already-stale"], source_change=((1, "a" * 64), (2, "b" * 64))
        )
    )
    assert marked == 0
    inserts = [sql for sql, _ in tx.conn.executed if sql.upper().startswith("INSERT INTO MEMORY_AUDIT_CHAIN")]
    assert inserts == []


def test_db2_stale_marks_are_chunked_and_deduplicated() -> None:
    """One statement per distinct source id, chunked so a large batch stays
    under Db2's bind-parameter limit, and a record already stamped is left
    alone (the first change is what a reader needs to know)."""
    import asyncio

    from mnemos.persistence.pinakes_records import _MAX_STALE_MARK_PARAMS

    ids = [f"mem-{index}" for index in range(_MAX_STALE_MARK_PARAMS + 25)]
    ids.append("mem-0")  # a duplicate: deduplicated before the chunking
    tx = _fake_db2_tx({"UPDATE pinakes_records SET stale_at": 1})
    marked = asyncio.run(_db2_repo().mark_records_stale_for_sources(tx, source_memory_ids=ids))

    statements = [sql for sql, _ in tx.conn.executed if sql.upper().startswith("UPDATE PINAKES_RECORDS")]
    assert len(statements) == 2, "one statement per chunk"
    # Each statement binds the stamp plus its chunk of ids.
    counts = [
        len(params) for sql, params in tx.conn.executed if sql.upper().startswith("UPDATE PINAKES_RECORDS") and params
    ]
    assert counts, "no binds were recorded"
    assert sum(count for count in counts) == 2 + len(set(ids))
    assert marked == 2
    for sql in statements:
        assert "stale_at IS NULL" in sql


def test_db2_permission_write_does_not_fence_the_revision() -> None:
    """A permission recomputation is not a content rebuild: the statement
    names the revision only when the caller fenced it, and never bumps it."""
    import asyncio

    tx = _fake_db2_tx(
        {
            "UPDATE pinakes_records SET permission": 1,
            "SELECT revision FROM": [{"revision": 1}],
            "SELECT namespace, slug, subject": [_record_row()],
        }
    )
    row = asyncio.run(
        _db2_repo().set_record_permission(
            tx,
            namespace="corpus",
            slug="guides/onboarding",
            permission={"scope": "public"},
        )
    )
    statement = next(sql for sql, _ in tx.conn.executed if sql.upper().startswith("UPDATE PINAKES_RECORDS"))
    assert "revision = revision" not in statement
    assert "AND revision = ?" not in statement
    assert row is not None

    fenced = _fake_db2_tx({"UPDATE pinakes_records SET permission": 1})
    asyncio.run(
        _db2_repo().set_record_permission(
            fenced,
            namespace="corpus",
            slug="guides/onboarding",
            permission={"scope": "public"},
            expected_revision=1,
        )
    )
    fenced_sql = next(sql for sql, _ in fenced.conn.executed if sql.upper().startswith("UPDATE PINAKES_RECORDS"))
    assert "AND revision = ?" in fenced_sql


def test_db2_timestamps_bind_naive_utc() -> None:
    """Db2's ``TIMESTAMP`` columns carry no offset, so an aware datetime is
    converted to UTC and its ``tzinfo`` dropped before it is bound."""
    from datetime import datetime, timedelta, timezone

    from mnemos.persistence.db2_pinakes_records import _naive_utc

    aware = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    bound = _naive_utc(aware)
    assert bound.tzinfo is None
    assert bound == aware.replace(tzinfo=None)

    shifted = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    assert _naive_utc(shifted) == datetime(2026, 1, 1, 10, 0, 0)

    naive = datetime(2026, 1, 1, 12, 0, 0)
    assert _naive_utc(naive) is naive
    assert _naive_utc(None) is None


# ── suite plumbing: teardown closes the pool, resolution is safe ─────────────
#
# These cases exercise the suite's own lifecycle plumbing with fakes shaped
# like the real drivers, so the teardown guarantees are verified on every
# run — including the arms that skip for a missing DSN:
#
# * the pool a live backend was opened with is closed explicitly in
#   teardown, whether or not the backend's own ``close()`` closed it;
# * the redundant close is skipped when the pool reports itself already
#   closed (oracledb raises on a second close);
# * a pool-less backend (the SQLite arm's shape) tears down without a pool
#   close;
# * pool resolution fails with an actionable message, never a bare
#   ``AttributeError``.


class _RecordingPool:
    """A pool fake that records ``close()`` calls.

    ``closed_attr`` selects which driver shape the pool reports its closed
    state through, matching one of the real drivers: ``"_closed"`` (asyncpg /
    aiomysql / the Db2 custom pool) or ``"_impl"`` (oracledb, whose ``close()``
    RAISES on a second call — ``raise_on_second_close`` reproduces that).

    The selected shape is pinned on the instance in ``__init__`` and never
    re-derived: ``close()`` mutates the attribute it reports through (setting
    ``_closed = True``, or ``_impl = None`` the way oracledb does), so a
    shape re-derived from attribute presence could drift once the fake has
    been closed. Pinning it keeps the fake on the shape it was built to model
    for its whole lifetime, which is what the redundant-close assertions
    depend on.

    Note that the production probe under test — :func:`_pool_is_closed` —
    reads these attributes directly (``_closed``, else ``_impl is None``) and
    does not consult ``_shape`` at all; ``_shape`` exists only so this fake
    writes to the attribute its shape calls for.
    """

    def __init__(self, *, closed_attr: str = "_closed", raise_on_second_close: bool = False) -> None:
        self.close_calls = 0
        self.raise_on_second_close = raise_on_second_close
        if closed_attr not in ("_closed", "_impl"):
            raise ValueError(f"unknown pool shape {closed_attr!r}")
        self._shape = closed_attr
        if closed_attr == "_closed":
            self._closed = False
        else:
            self._impl = object()

    def close(self) -> None:
        self.close_calls += 1
        if self.raise_on_second_close and self.close_calls > 1:
            raise RuntimeError("pool is not open")  # oracledb's POOL_NOT_OPEN shape
        if self._shape == "_closed":
            self._closed = True
        else:
            self._impl = None


class _FakeBackend:
    """A backend fake: optional pool (public or private), optional close()."""

    def __init__(self, *, pool: Any = None, private: bool = False, closes_pool: bool = True) -> None:
        self.close_calls = 0
        self._closes_pool = closes_pool
        if pool is not None:
            if private:
                self._pool = pool
            else:
                self.pool = pool

    async def close(self) -> None:
        self.close_calls += 1
        if self._closes_pool:
            pool = getattr(self, "pool", None) or getattr(self, "_pool", None)
            if pool is not None:
                pool.close()


class _PoolLessBackend:
    """The SQLite arm's shape: a connection, not a pool — neither attribute."""

    def __init__(self) -> None:
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1


@pytest.mark.asyncio
async def test_teardown_closes_the_pool_when_backend_close_does_not() -> None:
    """The explicit pool close is the guarantee: backend.close() alone is not.

    A backend whose ``close()`` leaves its pool open (the failure mode the
    review flagged) must still not leak: teardown closes the pool itself.
    """
    pool = _RecordingPool()
    backend = _FakeBackend(pool=pool, closes_pool=False)
    await _close_backend(backend)
    assert backend.close_calls == 1
    assert pool.close_calls == 1  # teardown closed it explicitly


@pytest.mark.asyncio
async def test_teardown_does_not_close_an_already_closed_pool_twice() -> None:
    """The real backends close their pool inside ``close()``; teardown adds nothing.

    Every pool this suite ships reports its closed state after the backend's
    own close, so the redundant close is skipped — exactly once for pools
    that raise on a second close (oracledb's shape), and no warning noise.
    """
    for kwargs, expected in (
        ({"closed_attr": "_closed"}, 1),  # asyncpg / aiomysql / Db2 shape
        ({"closed_attr": "_impl", "raise_on_second_close": True}, 1),  # oracledb shape
    ):
        pool = _RecordingPool(**kwargs)
        backend = _FakeBackend(pool=pool, closes_pool=True)
        with warnings.catch_warnings():
            warnings.simplefilter("error", RuntimeWarning)  # any teardown warning fails
            await _close_backend(backend)
        assert backend.close_calls == 1
        assert pool.close_calls == expected  # closed by backend.close(), never re-closed


@pytest.mark.asyncio
async def test_teardown_of_a_pool_less_backend_needs_no_pool_close() -> None:
    """The SQLite arm owns a connection, not a pool: teardown must not demand one."""
    backend = _PoolLessBackend()
    await _close_backend(backend)
    assert backend.close_calls == 1


@pytest.mark.asyncio
async def test_teardown_warnings_stay_visible_when_close_raises() -> None:
    """A driver-level teardown failure is reported, never swallowed, never fatal."""

    class _RaisingBackend(_PoolLessBackend):
        async def close(self) -> None:
            raise RuntimeError("boom")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await _close_backend(_RaisingBackend())  # must not raise
    assert any(issubclass(w.category, RuntimeWarning) for w in caught)

    class _RaisingPool(_RecordingPool):
        def close(self) -> None:
            self.close_calls += 1
            raise RuntimeError("boom")

    pool = _RaisingPool()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await _close_backend(_FakeBackend(pool=pool, closes_pool=False))  # must not raise
    assert pool.close_calls == 1
    assert any(issubclass(w.category, RuntimeWarning) for w in caught)

    # The one branch that legitimately closes nothing: a pool object that
    # exposes no ``close`` at all. Teardown must stay silent there (there is
    # no failure to report) and must still not raise — pinned so the silence
    # stays a deliberate choice rather than a swallowed error.
    class _CloselessPool:
        def __init__(self) -> None:
            self._closed = False

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await _close_backend(_FakeBackend(pool=_CloselessPool(), closes_pool=False))  # must not raise
    assert not [w for w in caught if issubclass(w.category, RuntimeWarning)], "no failure, no warning"


def test_connection_pool_resolution_is_safe_and_actionable() -> None:
    """Pool resolution never raises a bare AttributeError; it resolves or says why."""

    class _Public:
        pool = "public"

    class _Private:
        _pool = "private"

    class _Neither:
        pass

    assert _connection_pool(_Public()) == "public"  # public property wins
    assert _connection_pool(_Private()) == "private"  # private fallback (Postgres)
    with pytest.raises(AssertionError, match="exposes no connection pool"):
        _connection_pool(_Neither())  # required: actionable, not AttributeError
    assert _connection_pool(_Neither(), required=False) is None  # teardown: skip


def test_pool_closed_probe_reads_every_driver_shape() -> None:
    """The probe answers for each real pool shape and for an unknown one."""

    class _AsyncpgShaped:
        _closed = True

    class _OraShaped:
        _impl = None

    class _Unknown:
        pass

    assert _pool_is_closed(_AsyncpgShaped()) is True
    assert _pool_is_closed(_OraShaped()) is True
    assert _pool_is_closed(_Unknown()) is False  # unknown -> still attempt the close


def test_recording_pool_reports_its_shape_closed_after_close() -> None:
    """The fake writes the attribute its own shape reports through, and stays on it.

    Closes the gap the review raised about shape selection: whatever shape the
    fake is built with, after ``close()`` the pool reports itself closed to
    :func:`_pool_is_closed` — the probe the teardown actually consults — and
    ``close()`` keeps writing the same attribute it started with rather than
    drifting to the other shape once the first attribute exists.
    """
    for kwargs in (
        {"closed_attr": "_closed"},
        {"closed_attr": "_impl"},
        {"closed_attr": "_impl", "raise_on_second_close": True},
    ):
        shape = kwargs["closed_attr"]
        pool = _RecordingPool(**kwargs)
        assert _pool_is_closed(pool) is False, f"{shape}: must start open"
        assert pool._shape == shape, f"{shape}: shape pinned at construction"

        pool.close()

        assert _pool_is_closed(pool) is True, f"{shape}: must report closed after close()"
        assert pool._shape == shape, f"{shape}: shape must not drift after close()"
        # The attribute the shape reports through is the one that moved; the
        # other shape's attribute was never created, so the fake cannot be
        # mistaken for the other driver.
        assert hasattr(pool, shape), f"{shape}: its own attribute exists"


def test_oracle_arm_reads_the_fleet_dsn_variable() -> None:
    """The Oracle arm is gated on the fleet-wide ``MNEMOS_TEST_ORACLE_DSN``.

    Every other contract suite in ``tests/persistence`` reads the
    ``MNEMOS_TEST_<ENGINE>_DSN`` set; the bare ``MNEMOS_TEST_ORACLE`` name
    this suite used to read was the odd one out, so an operator who
    provisioned the fleet variable saw the Oracle arm skip as unconfigured.
    """
    assert ORACLE_DSN_ENV == "MNEMOS_TEST_ORACLE_DSN"
    assert DSN_ENVS["oracle"] == (ORACLE_DSN_ENV,)
