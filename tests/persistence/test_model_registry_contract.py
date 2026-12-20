"""Shared contract suite for ``ModelRegistryRepository`` (provider/pricing DB 1.5).

Parametrised over every backend that owns a registry repository:

* ``sqlite`` — always runs (tmp-file database, the CI reference implementation);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set, otherwise
  skips with a reason that names the variable;
* ``db2`` — no longer skipped by name: ``Db2ModelRegistryRepository`` (in
  ``mnemos.persistence.db2_model_registry``) implements the ABC, so it runs
  through its own stub-based suite
  (``tests/persistence/test_model_registry_db2.py``) and the live arm below
  skips only when ``MNEMOS_TEST_DB2_DSN`` is unset. The named-skip path stays
  covered by ``test_unsupported_backend_arm_is_documented`` against the
  placeholder repository, so nothing silently passes.

Oracle runs the whole suite in ``tests/test_oracle_model_registry.py``
against an in-memory connection stub (no server in CI), the same way MySQL and
MariaDB run theirs in ``tests/persistence/test_model_registry_mysql.py``.

The cases are the contract, not the implementation:

1. ``NULL`` stays ``NULL`` — unpriced is never ``0``, and a free model is
   never reported as unpriced. A cache-only price (only ``price_cached``
   known) is priced, and counts/filters as such.
2. per-field ``source`` / ``fetched_at`` round-trip;
3. price ``band`` round-trip (``standard`` / ``peak`` / ``off_peak``);
4. alias uniqueness and lookalike rejection;
5. the curated layer is immune to refresh;
6. ``export_snapshot`` is the sorted, stable export document and
   ``snapshot_digest`` is exactly its canonical hash — identical for identical
   inputs, regardless of insertion order;
7. ``type(cls).__abstractmethods__`` is empty for every conforming backend,
   and ``MODEL_REGISTRY_OPERATIONS`` names exactly those abstract methods so
   the advertised operation set cannot drift from the ABC.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import os
import re
import sys
import types
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from mnemos.persistence.base import (
    MODEL_REGISTRY_OPERATIONS,
    MODEL_REGISTRY_PHASE2_BACKENDS,
    PRICE_BANDS,
    PRICING_MODELS,
    CuratedRouting,
    FieldObservation,
    ModelFilter,
    ModelRecord,
    ModelRegistryNotSupported,
    ModelRegistryRepository,
    PriceBand,
    model_registry_snapshot_digest,
    SyncLogEntry,
    UnsupportedModelRegistryRepository,
)

# No module-wide ``pytestmark``: the suite mixes coroutines with two sync
# structural checks, and a module-wide mark would stamp ``asyncio`` onto the
# sync tests (pytest-asyncio 1.x warns about that). Every async test is marked
# explicitly instead — the parametrised ones through ``_conforming()`` /
# ``_unsupported()`` below, the rest with ``@pytest.mark.asyncio``.

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"

# Backends whose registry repository is a real implementation. The contract
# suite runs the SQLite and Postgres arms live; the Db2 arm runs when
# ``MNEMOS_TEST_DB2_DSN`` is set and skips otherwise (its stub suite covers
# CI). MySQL/MariaDB/Oracle have their own stub suites.
CONFORMING_BACKENDS = ("sqlite", "postgres", "db2")
UNSUPPORTED_BACKENDS = MODEL_REGISTRY_PHASE2_BACKENDS

# Backends whose repository exists but whose arm of this suite needs a live
# server (their own stub-based suites cover them): the arm skips with a
# configured reason rather than as unsupported. Db2 joins this set — its
# repository is real (``mnemos.persistence.db2_model_registry``) and its stub
# suite is ``tests/persistence/test_model_registry_db2.py``; the live arm runs
# when ``MNEMOS_TEST_DB2_DSN`` is set.
_DSN_BACKENDS = ("mysql", "mariadb", "oracle", "db2")
_DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

_PHASE2_TESTS = {
    "db2": ("upsert_model", "list_models", "get_model", "set_alias", "resolve_alias"),
}


# ── fixture plumbing ──────────────────────────────────────────────────────────


@dataclass
class RegistryHandle:
    """A backend instance + the transaction factory the contract uses."""

    backend: Any
    repo: ModelRegistryRepository
    transaction: Callable[[], Any]


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[RegistryHandle]:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms are fresh tmp databases: the local default mirrors the
    # historical value; no live column exists to read.
    settings = provisioned_settings()
    backend = SqliteBackend(tmp_path / "model-registry-contract.db", settings)
    await backend.open()
    try:
        yield RegistryHandle(backend=backend, repo=backend.model_registry, transaction=backend.transactional)
    finally:
        await backend.close()


async def _postgres_handle() -> AsyncIterator[RegistryHandle]:
    from mnemos.persistence.postgres import PostgresBackend

    dsn = os.environ[POSTGRES_DSN_ENV]
    asyncpg = await _live_asyncpg()

    # Review fixes (r3 findings 1-2). The r2 attempt provisioned the vector
    # extension into ``public`` (poisoning the live arm's owner check) and
    # then — in the first r4 attempt — dropped its throwaway schema in a
    # provisioning ``finally`` BEFORE the backend ever opened, and pinned the
    # search_path on the single provisioning connection only. Both are fixed
    # here:
    #
    # 1. The pool is created with ``server_settings={"search_path": schema}``
    #    so EVERY connection the pool hands out (including the ones
    #    ``PostgresBackend`` borrows for migrations and queries) resolves
    #    objects in the throwaway schema. A session-level ``SET`` on one
    #    connection cannot do this: pooled connections do not inherit it.
    # 2. The schema is created and provisioned INSIDE that pool, stays alive
    #    for the whole lifetime of the backend, and is dropped only in the
    #    handle's own teardown — after the backend and pool are closed.
    #    ``DROP SCHEMA ... CASCADE`` also removes the extension installed
    #    inside it, so the shared database is left exactly as found.
    schema = f"registry_handle_{uuid4().hex}"
    pool = await asyncpg.create_pool(
        dsn,
        min_size=1,
        max_size=2,
        server_settings={"search_path": schema},
    )
    # A bare database has neither the installer roles nor the vector
    # extension; both are provisioned best-effort before ``open()`` replays
    # the migration stack. ``backend.open()`` itself skips runtime GRANTs and
    # runs guarded ``DO $$`` blocks, so missing roles are fine from here on —
    # only a missing pgvector is a hard skip, since the ``memories`` DDL
    # cannot land without the ``vector`` type.
    try:
        async with pool.acquire() as conn:
            # The pool's server setting already pins every connection's
            # search_path; SET it on this session too so the provisioning
            # statements below are independent of pool wiring.
            await conn.execute(f'SET search_path TO "{schema}"')
            await conn.execute(f'CREATE SCHEMA "{schema}"')
            try:
                await _ensure_live_roles(conn)
            except _RolesUnavailableError:
                pass  # unprivileged test users cannot create roles; open() guards its GRANTs
            await _ensure_live_vector(conn, schema)
    except _VectorUnavailableError as exc:
        # Provisioning failed: tear the half-built schema down and close the
        # pool so neither leaks when the arm skips, then skip with the reason.
        try:
            async with pool.acquire() as conn:
                await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        except Exception:  # noqa: BLE001 — cleanup must never mask the skip reason
            pass
        await pool.close()
        pytest.skip(f"live Postgres arm needs pgvector on {POSTGRES_DSN_ENV}: {exc}")
    except BaseException:
        # Any other provisioning failure (roles DDL, connection loss) must
        # not leave the schema or the pool behind either.
        try:
            async with pool.acquire() as conn:
                await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        except Exception:  # noqa: BLE001 — cleanup must never mask the error
            pass
        await pool.close()
        raise

    from tests.persistence._embedding_dim import provisioned_settings

    # Read the provisioned width through the PRODUCT reader before building:
    # the settings mirror must agree with the live column or the loud
    # startup check refuses the backend. The pool is already open here, so
    # the product reader takes the raw connection directly.
    from mnemos.persistence.schema import read_postgres_embedding_column_dim

    async with pool.acquire() as conn:
        width = await read_postgres_embedding_column_dim(conn)
    backend = PostgresBackend(pool, provisioned_settings(width))
    try:
        await backend.open()
        # The sqlite arm gets a fresh tmp file per test; the shared Postgres
        # test database does not. Truncate the registry tables so each
        # parametrized case starts from an empty registry like sqlite does.
        async with backend.transactional() as tx:
            conn = tx.conn
            # Table names are fixed literals (not interpolated): asyncpg
            # cannot parameterise identifiers, so each DELETE names its
            # table directly instead of formatting a variable into SQL.
            await conn.execute("DELETE FROM model_registry_health")
            await conn.execute("DELETE FROM curated_routing")
            await conn.execute("DELETE FROM model_benchmarks")
            await conn.execute("DELETE FROM model_prices")
            await conn.execute("DELETE FROM model_registry_field_obs")
            await conn.execute("DELETE FROM model_registry_sync_log")
            await conn.execute("DELETE FROM model_registry")
        yield RegistryHandle(backend=backend, repo=backend.model_registry, transaction=backend.transactional)
    finally:
        # Teardown order matters: backend first (it may still hold pooled
        # connections), then the pool, and ONLY then the schema — the
        # throwaway schema must outlive every user of it. Best-effort: a
        # cleanup failure must never mask the test result.
        try:
            await backend.close()
        finally:
            try:
                await pool.close()
            finally:
                try:
                    # A closed pool cannot hand out a connection, so drop
                    # the schema on a dedicated connection instead.
                    conn = await asyncpg.connect(dsn)
                    try:
                        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                    finally:
                        await conn.close()
                except Exception:  # noqa: BLE001 — cleanup must never mask the test result
                    pass


async def _db2_handle() -> AsyncIterator[RegistryHandle]:
    """Yield a Db2 registry handle backed by a live Db2 service.

    ``ibm_db`` is not installed in the CI worker, so this arm is only
    reachable when ``MNEMOS_TEST_DB2_DSN`` is set and the Db2 driver is
    importable. The fixture skip in :func:`registry` keeps the arm out of
    the default run.
    """
    import ibm_db  # noqa: F401 — imported for the skip reason to be accurate

    # Build through the canonical factory so schema ensure and pool setup match
    # production. The embedding width follows the live column through the
    # shared helper (never a pinned literal): the loud startup check refuses
    # a configured width that disagrees with the provisioned column.
    from tests.persistence._embedding_dim import build_live_backend

    backend = await build_live_backend("db2", os.environ[_DB2_DSN_ENV])
    try:
        # Each parametrized case starts from an empty registry like sqlite does.
        # Children first; Db2 connections run statements through a cursor.
        async with backend.transactional() as tx:
            from mnemos.persistence.oracle_helpers import _call

            cursor = await _call(tx.conn.cursor)
            try:
                for table in (
                    "model_registry_health",
                    "curated_routing",
                    "model_benchmarks",
                    "model_prices",
                    "model_registry_field_obs",
                    "model_registry_sync_log",
                    "model_registry",
                ):
                    await _call(cursor.execute, f"DELETE FROM {table}")  # noqa: S608 - fixed literal names
            finally:
                await _call(cursor.close)
        yield RegistryHandle(backend=backend, repo=backend.model_registry, transaction=backend.transactional)
    finally:
        await backend.close()


# async fixtures must use pytest_asyncio.fixture: the repo runs pytest-asyncio
# in its default strict mode (no asyncio_mode config), where a plain
# @pytest.fixture wrapping an async generator is never awaited.
@pytest_asyncio.fixture
async def registry(request: Any, tmp_path: Any) -> AsyncIterator[RegistryHandle]:
    """Yield a live registry handle for the requested backend, or skip by name."""
    backend_name = request.param
    if backend_name == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
        return
    if backend_name == "postgres":
        if not os.environ.get(POSTGRES_DSN_ENV):
            pytest.skip(f"postgres backend not configured — set {POSTGRES_DSN_ENV} to a live database to run this arm")
        async for handle in _postgres_handle():
            yield handle
        return
    if backend_name in _DSN_BACKENDS:
        if backend_name == "db2" and os.environ.get(_DB2_DSN_ENV):
            async for handle in _db2_handle():
                yield handle
            return
        if backend_name == "db2":
            pytest.skip(
                f"db2 backend not configured — set {_DB2_DSN_ENV} to a live Db2 "
                "service; the stub suite is tests/persistence/test_model_registry_db2.py"
            )
        pytest.skip(
            f"{backend_name} backend not configured — the contract runs through the "
            "recording transaction stub in tests/persistence/test_model_registry_mysql.py"
        )
    phase2 = f"unsupported backend: {backend_name} — phase 2"
    assert backend_name in UNSUPPORTED_BACKENDS, f"{backend_name!r} has no documented non-conformance"
    pytest.skip(phase2)


def _conforming():
    """Parametrize ``registry`` over the conforming backends, as an async test.

    ``pytest_asyncio`` marks are stacked with the parametrization in order, so
    the coroutine is opted into the plugin and the sync structural tests in
    this module never inherit the ``asyncio`` mark. Db2 is included: its
    repository is real, and the arm skips unless ``MNEMOS_TEST_DB2_DSN`` is
    set (the stub suite covers it in CI).
    """
    return pytest.mark.parametrize(
        "registry",
        [
            pytest.param("sqlite", id="sqlite"),
            pytest.param("postgres", id="postgres"),
            pytest.param("db2", id="db2"),
        ],
        indirect=True,
    )


def _unsupported():
    return pytest.mark.parametrize(
        "registry",
        [pytest.param(name, id=name) for name in UNSUPPORTED_BACKENDS],
        indirect=True,
    )


MODEL = ModelRecord(
    provider="openai",
    model_id="gpt-phase15",
    display_name="GPT Phase 1.5",
    family="gpt-5",
    context_window=128000,
    max_output_tokens=16384,
    capabilities=("chat", "vision"),
)


# ── 7. structural conformance ─────────────────────────────────────────────────


def _dummy_call(method: Any) -> tuple[list[Any], dict[str, Any]]:
    """Return placeholder arguments for ``method``, shaped from its signature.

    ``tx`` gets ``None`` (the guard raises before touching it) and every other
    positional-or-keyword parameter gets ``None`` too, so the call reaches the
    operation body instead of failing on arity. Required keyword-only
    parameters are filled by name for the same reason.
    """
    signature = inspect.signature(method)
    args: list[Any] = []
    kwargs: dict[str, Any] = {}
    for parameter in signature.parameters.values():
        if parameter.kind in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD):
            args.append(None)
        elif parameter.kind is parameter.KEYWORD_ONLY:
            kwargs[parameter.name] = None
    return args, kwargs


@pytest.mark.asyncio
@_conforming()
async def test_backend_is_fully_conformant(registry: RegistryHandle) -> None:
    assert isinstance(registry.repo, ModelRegistryRepository)
    assert (
        not type(registry.repo).__abstractmethods__
    ), f"{type(registry.repo).__name__} still has abstract methods: {sorted(type(registry.repo).__abstractmethods__)}"
    assert registry.repo.backend_name in CONFORMING_BACKENDS
    for operation in MODEL_REGISTRY_OPERATIONS:
        assert callable(getattr(registry.repo, operation)), operation


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", UNSUPPORTED_BACKENDS)
async def test_unsupported_backends_raise_named_errors(backend_name: str) -> None:
    """Non-conformance is a named, documented raise — never a silent empty result.

    Every shipped backend now implements the contract, so this arm is
    parametrised over an empty set and never runs against a live class; the
    placeholder path stays exercised by
    ``test_unsupported_backend_arm_is_documented`` below, which drives the
    base ``UnsupportedModelRegistryRepository`` through the same guard.
    """
    classes: dict[str, Any] = {}
    repo = classes[backend_name]()
    assert repo.backend_name == backend_name
    # It IS structurally complete (so it can be constructed), but every single
    # operation raises the named error rather than pretending to work.
    assert not type(repo).__abstractmethods__
    for operation in MODEL_REGISTRY_OPERATIONS:
        method = getattr(repo, operation)
        # Build the argument list from the real signature instead of guessing
        # arities: every parameter other than ``tx`` gets a throwaway value.
        # The call must fail on the guard, never on TypeError — a TypeError
        # would mean the operation is not actually reachable.
        args, kwargs = _dummy_call(method)
        with pytest.raises(ModelRegistryNotSupported) as excinfo:
            await method(*args, **kwargs)
        assert str(excinfo.value) == f"unsupported backend: {backend_name} — phase 2 (operation: {operation})"


def test_unsupported_backend_arm_is_documented() -> None:
    """The named-skip path still has a class to document, even with no backends.

    Phase 2 landed on every shipped backend, so ``UNSUPPORTED_BACKENDS`` is
    empty and ``test_unsupported_backends_raise_named_errors`` collects
    nothing. The guard contract it pins — a structurally complete repository
    whose every operation raises the named error — is still real, and this
    test keeps it honest by driving the base placeholder through it. A
    future backend that drops out of the contract re-enters the parametrised
    arm through the same class shape. The base placeholder raises through
    ``_unsupported`` for a ``tx`` of ``None`` before any driver is touched,
    and ``asyncio.run`` drives each coroutine to that raise.
    """
    repo = UnsupportedModelRegistryRepository()
    assert repo.backend_name == "unsupported"
    assert not type(repo).__abstractmethods__
    for operation in MODEL_REGISTRY_OPERATIONS:
        method = getattr(repo, operation)
        args, kwargs = _dummy_call(method)
        # ``method(...)`` returns a coroutine; driving it to completion is
        # what triggers the guard raise. ``asyncio.run`` is the synchronous
        # way to do that inside a sync test.
        with pytest.raises(ModelRegistryNotSupported):
            asyncio.run(method(*args, **kwargs))


# ── 1. NULL stays NULL ────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_unpriced_model_keeps_null_prices(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="unknown",
                band="standard",
                price_in=None,
                price_out=None,
                price_cached=None,
            ),
        )
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)

    assert model is not None
    assert model.price_in is None, "an unpriced model must not be reported as 0"
    assert model.price_out is None
    assert model.price_cached is None
    assert model.price_in != 0

    async with registry.transaction() as tx:
        health = await registry.repo.health_read(tx)
    assert health.priced_count == 0
    assert health.unpriced_count == health.model_count


@pytest.mark.asyncio
@_conforming()
async def test_free_model_is_zero_not_null(registry: RegistryHandle) -> None:
    """A demonstrably free model is ``0.0`` and counts as PRICED, not unknown."""
    free = ModelRecord(provider="local", model_id="llama-local", pricing_model="local")
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, free)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider="local",
                model_id="llama-local",
                pricing_model="local",
                band="standard",
                price_in=0.0,
                price_out=0.0,
                price_cached=0.0,
            ),
        )
        model = await registry.repo.get_model(tx, "local", "llama-local")
        health = await registry.repo.health_read(tx)

    assert model is not None
    assert model.price_in == 0.0
    assert model.price_in is not None
    assert health.priced_count == 1
    assert health.unpriced_count == 0


@pytest.mark.asyncio
@_conforming()
async def test_priced_filter_distinguishes_null_from_zero(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_model(tx, ModelRecord(provider="local", model_id="free-one"))
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider="local",
                model_id="free-one",
                pricing_model="local",
                band="standard",
                price_in=0.0,
                price_out=0.0,
            ),
        )
        unpriced = await registry.repo.list_models(tx, ModelFilter(priced=False))
        priced = await registry.repo.list_models(tx, ModelFilter(priced=True))

    assert {m.model_id for m in unpriced} == {MODEL.model_id}
    assert {m.model_id for m in priced} == {"free-one"}


@pytest.mark.asyncio
@_conforming()
@pytest.mark.parametrize("field", ["price_in", "price_out", "price_cached"])
async def test_each_price_column_counts_as_priced(registry: RegistryHandle, field: str) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="payg",
                band="standard",
                **{field: 0.3},
            ),
        )
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)
        health = await registry.repo.health_read(tx)
        priced = await registry.repo.list_models(tx, ModelFilter(priced=True))
        unpriced = await registry.repo.list_models(tx, ModelFilter(priced=False))

    assert model is not None
    assert getattr(model, field) == 0.3
    for other in {"price_in", "price_out", "price_cached"} - {field}:
        assert getattr(model, other) is None
    assert health.model_count == 1
    assert health.priced_count == 1
    assert health.unpriced_count == 0
    assert {m.model_id for m in priced} == {MODEL.model_id}
    assert unpriced == []


# ── 2. per-field provenance ───────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_field_observations_round_trip_with_provenance(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                field="context_window",
                value="200000",
                source="openai-catalog",
                fetched_at="2026-10-01T09:00:00+00:00",
            ),
        )
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                field="display_name",
                value="GPT-5 (renamed)",
                source="arena-leaderboard",
                fetched_at="2026-10-02T11:30:00+00:00",
            ),
        )
        merged = await registry.repo.merge_fields(tx, MODEL.provider, MODEL.model_id)

    assert merged is not None
    assert merged.context_window == 200000
    assert merged.display_name == "GPT-5 (renamed)"


@pytest.mark.asyncio
@_conforming()
async def test_merge_fields_restricted_to_one_source(registry: RegistryHandle) -> None:
    """Refreshing one upstream must not restamp a field owned by another."""
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                field="context_window",
                value="64000",
                source="upstream-a",
                fetched_at="2026-10-01T00:00:00+00:00",
            ),
        )
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                field="display_name",
                value="From B",
                source="upstream-b",
                fetched_at="2026-10-01T00:00:00+00:00",
            ),
        )
        merged = await registry.repo.merge_fields(tx, MODEL.provider, MODEL.model_id, authoritative_source="upstream-a")

    assert merged is not None
    assert merged.context_window == 64000
    # upstream-b's display_name was NOT applied.
    assert merged.display_name == MODEL.display_name


@pytest.mark.asyncio
@_conforming()
async def test_merge_fields_never_creates_a_model(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider="ghost",
                model_id="nope",
                field="context_window",
                value="1",
                source="x",
                fetched_at="2026-10-01T00:00:00+00:00",
            ),
        )
        merged = await registry.repo.merge_fields(tx, "ghost", "nope")
        assert merged is None
        assert await registry.repo.get_model(tx, "ghost", "nope") is None


@pytest.mark.asyncio
@_conforming()
async def test_null_observation_clears_a_field_rather_than_zeroing_it(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.record_field_obs(
            tx,
            FieldObservation(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                field="max_output_tokens",
                value=None,
                source="catalog",
                fetched_at="2026-10-03T00:00:00+00:00",
            ),
        )
        merged = await registry.repo.merge_fields(tx, MODEL.provider, MODEL.model_id)

    assert merged is not None
    assert merged.max_output_tokens is None
    assert merged.max_output_tokens != 0


# ── 3. band round-trip ────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_every_band_round_trips(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        for index, band in enumerate(PRICE_BANDS):
            await registry.repo.upsert_price(
                tx,
                PriceBand(
                    provider=MODEL.provider,
                    model_id=MODEL.model_id,
                    pricing_model="payg",
                    band=band,
                    price_in=1.0 + index,
                    price_out=2.0 + index,
                ),
            )
        # A band must not bleed into a sibling band or another pricing model:
        # write every NON-payg pricing model on the standard band and assert
        # none of them displaces the payg/standard headline price.
        for model in PRICING_MODELS:
            if model == "payg":
                continue
            await registry.repo.upsert_price(
                tx,
                PriceBand(
                    provider=MODEL.provider,
                    model_id=MODEL.model_id,
                    pricing_model=model,
                    band="standard",
                    price_in=None if model == "unknown" else 9.5,
                    price_out=None if model == "unknown" else 19.5,
                ),
            )

    async with registry.transaction() as tx:
        # The standard/payg band is mirrored onto the model row; the other
        # bands and pricing models live only on their own rows and must not
        # overwrite it.
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)
    assert model is not None
    assert model.band == "standard"
    assert model.pricing_model == "payg"
    assert model.price_in == 1.0


@pytest.mark.asyncio
@_conforming()
async def test_non_payg_price_never_displaces_another_pricing_models_price(registry: RegistryHandle) -> None:
    """A second non-payg row must not overwrite a price already mirrored.

    Regression: the mirror guard once read ``payg OR pricing_model <> 'payg'
    OR <all prices NULL>``. The middle disjunct is satisfied for *any*
    non-payg row, so a later ``subscription`` price silently replaced a
    ``free_tier`` 0.0 on the model row and made a free model look paid.
    """
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="free_tier",
                band="standard",
                price_in=0.0,
                price_out=0.0,
            ),
        )
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="subscription",
                band="standard",
                price_in=42.0,
                price_out=84.0,
            ),
        )
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)

    assert model is not None
    assert model.pricing_model == "free_tier"
    assert model.price_in == 0.0


@pytest.mark.asyncio
@_conforming()
async def test_non_payg_price_fills_an_unpriced_model(registry: RegistryHandle) -> None:
    """The same guard must still let the first non-payg price through."""
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="local",
                band="standard",
                price_in=0.0,
                price_out=0.0,
            ),
        )
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)

    assert model is not None
    assert model.pricing_model == "local"
    assert model.price_in == 0.0


@pytest.mark.asyncio
@_conforming()
async def test_payg_price_still_replaces_an_earlier_non_payg_price(registry: RegistryHandle) -> None:
    """payg is authoritative: it overwrites whatever an earlier model mirrored."""
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="free_tier",
                band="standard",
                price_in=0.0,
                price_out=0.0,
            ),
        )
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                pricing_model="payg",
                band="standard",
                price_in=3.0,
                price_out=6.0,
            ),
        )
        model = await registry.repo.get_model(tx, MODEL.provider, MODEL.model_id)

    assert model is not None
    assert model.pricing_model == "payg"
    assert model.price_in == 3.0


@pytest.mark.asyncio
@_conforming()
async def test_invalid_band_is_rejected(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        with pytest.raises(ValueError):
            await registry.repo.upsert_price(
                tx,
                PriceBand(provider=MODEL.provider, model_id=MODEL.model_id, pricing_model="payg", band="surge"),
            )
        with pytest.raises(ValueError):
            await registry.repo.upsert_price(
                tx,
                PriceBand(provider=MODEL.provider, model_id=MODEL.model_id, pricing_model="barter", band="standard"),
            )


# ── 4. aliases ────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_alias_resolves_and_is_unique(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.set_alias(tx, MODEL.provider, "gpt-latest", MODEL.model_id)
        resolved = await registry.repo.resolve_alias(tx, MODEL.provider, "gpt-latest")
        direct = await registry.repo.resolve_alias(tx, MODEL.provider, MODEL.model_id)
        listed = await registry.repo.list_models(tx, ModelFilter(provider=MODEL.provider))

    assert resolved is not None
    assert resolved.model_id == MODEL.model_id
    assert direct is not None and direct.model_id == MODEL.model_id
    # Alias rows are not models.
    assert [m.model_id for m in listed] == [MODEL.model_id]


@pytest.mark.asyncio
@_conforming()
async def test_alias_lookalikes_and_self_pointers_are_rejected(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        with pytest.raises(ValueError, match="self"):
            await registry.repo.set_alias(tx, MODEL.provider, MODEL.model_id, MODEL.model_id)
        # Case + separator twins of a real id.
        with pytest.raises(ValueError, match="lookalike"):
            await registry.repo.set_alias(tx, MODEL.provider, "GPT_PHASE--15", MODEL.model_id)
        # A real-id collision is refused outright.
        await registry.repo.upsert_model(tx, ModelRecord(provider=MODEL.provider, model_id="other-model"))
        with pytest.raises(ValueError):
            await registry.repo.set_alias(tx, MODEL.provider, "other-model", MODEL.model_id)
        # Aliases resolve one hop only.
        await registry.repo.set_alias(tx, MODEL.provider, "alias-one", MODEL.model_id)
        with pytest.raises(ValueError, match="one hop"):
            await registry.repo.set_alias(tx, MODEL.provider, "alias-two", "alias-one")


@pytest.mark.asyncio
@_conforming()
async def test_unknown_alias_resolves_to_none(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        assert await registry.repo.resolve_alias(tx, "nobody", "nothing") is None


# ── 5. curated layer is immune to refresh ────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_curated_routing_is_versioned_and_refresh_safe(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        first = await registry.repo.curated_routing_replace(
            tx,
            rules=[{"task_type": "code", "provider": "openai", "model_id": MODEL.model_id}],
            note="initial",
        )
    assert isinstance(first, CuratedRouting)
    assert first.version == 1

    async with registry.transaction() as tx:
        second = await registry.repo.curated_routing_replace(
            tx,
            rules=[{"task_type": "code", "provider": "openai", "model_id": MODEL.model_id, "weight": 0.9}],
            note="adjusted",
        )
    assert second.version == 2

    # A "refresh" is exactly: read the curated layer, apply it, and re-read.
    # It must not bump or mutate the curated version.
    async with registry.transaction() as tx:
        before = await registry.repo.curated_routing_get(tx)
        await registry.repo.upsert_model(tx, ModelRecord(provider="openai", model_id="fresh-from-catalog"))
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider="openai",
                model_id="fresh-from-catalog",
                pricing_model="payg",
                band="standard",
                price_in=3.0,
                price_out=6.0,
            ),
        )
        after = await registry.repo.curated_routing_get(tx)

    assert before is not None and after is not None
    assert before.version == after.version == 2
    assert before.rules == after.rules
    assert after.note == "adjusted"


# ── 6. deterministic export ──────────────────────────────────────────────────


async def _seed_digest_fixture(repo: ModelRegistryRepository, tx: Any, order: list[int]) -> str:
    """Seed the digest fixture on the caller's transaction and return its digest.

    It takes an already-open ``tx`` on purpose: opening a second transaction
    while one is held deadlocks SQLite, and re-entrant transcations are not
    part of the repository contract.
    """
    models = [
        ModelRecord(provider="openai", model_id="m-b", context_window=1000, capabilities=("chat", "vision")),
        ModelRecord(provider="xai", model_id="m-a", context_window=2000, capabilities=("chat",)),
        ModelRecord(provider="local", model_id="m-c", context_window=None),
    ]
    bands = [
        PriceBand(
            provider="openai", model_id="m-b", pricing_model="payg", band="standard", price_in=1.5, price_out=3.0
        ),
        PriceBand(
            provider="openai", model_id="m-b", pricing_model="payg", band="off_peak", price_in=0.75, price_out=1.5
        ),
        PriceBand(
            provider="local", model_id="m-c", pricing_model="local", band="standard", price_in=0.0, price_out=0.0
        ),
    ]
    for index in order:
        await repo.upsert_model(tx, models[index])
    for index in order:
        await repo.upsert_price(tx, bands[index])
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="m-b",
            field="context_window",
            value="1000",
            source="catalog",
            fetched_at="2026-10-01T00:00:00+00:00",
        ),
    )
    return await repo.snapshot_digest(tx)


@pytest.mark.asyncio
@_conforming()
async def test_snapshot_digest_is_deterministic(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await _seed_digest_fixture(registry.repo, tx, [0, 1, 2])
        digest_a = await registry.repo.snapshot_digest(tx)
        digest_b = await registry.repo.snapshot_digest(tx)

    assert digest_a == digest_b, "the same registry must hash to the same digest on repeat reads"
    assert len(digest_a) == 64


@pytest.mark.asyncio
async def test_snapshot_digest_ignores_insertion_order(tmp_path: Any) -> None:
    """Two fresh databases with the same logical contents hash identically."""
    from mnemos.persistence.sqlite import SqliteBackend

    from tests.persistence._embedding_dim import provisioned_settings

    settings = provisioned_settings()
    digests = []
    for name, order in (("forward.db", [0, 1, 2]), ("reverse.db", [2, 1, 0])):
        backend = SqliteBackend(tmp_path / name, settings)
        await backend.open()
        try:
            async with backend.transactional() as tx:
                digests.append(await _seed_digest_fixture(backend.model_registry, tx, order))
        finally:
            await backend.close()

    assert digests[0] == digests[1], "identical logical contents must hash identically regardless of insert order"


@pytest.mark.asyncio
@_conforming()
async def test_snapshot_digest_tracks_content_changes(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        before = await _seed_digest_fixture(registry.repo, tx, [0, 1, 2])
        await registry.repo.upsert_price(
            tx,
            PriceBand(
                provider="openai",
                model_id="m-b",
                pricing_model="payg",
                band="standard",
                price_in=1.51,
                price_out=3.0,
            ),
        )
        after = await registry.repo.snapshot_digest(tx)
    assert before != after


@pytest.mark.asyncio
@_conforming()
async def test_null_and_zero_produce_different_digests(registry: RegistryHandle) -> None:
    """A digest that conflated unpriced with free would be worthless."""
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, ModelRecord(provider="p", model_id="m"))
        await registry.repo.upsert_price(
            tx,
            PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=None, price_out=None),
        )
        unpriced = await registry.repo.snapshot_digest(tx)
        await registry.repo.upsert_price(
            tx,
            PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=0.0, price_out=0.0),
        )
        free = await registry.repo.snapshot_digest(tx)
    assert unpriced != free


# ── sync log + health ────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_conforming()
async def test_sync_log_append_and_health(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        await registry.repo.sync_log_append(
            tx,
            SyncLogEntry(
                provider=MODEL.provider,
                models_found=1,
                models_added=1,
                models_updated=0,
                models_deprecated=0,
                error=None,
                duration_ms=42,
                synced_at="2026-10-05T12:00:00+00:00",
            ),
        )
        await registry.repo.sync_log_append(
            tx,
            SyncLogEntry(
                provider=MODEL.provider,
                models_found=0,
                models_added=0,
                models_updated=0,
                models_deprecated=0,
                error="upstream 503",
                duration_ms=7,
                synced_at="2026-10-05T13:00:00+00:00",
            ),
        )
        health = await registry.repo.health_read(tx)

    assert health.backend == registry.repo.backend_name
    assert health.model_count == 1
    assert health.last_sync_at is not None


@pytest.mark.asyncio
@_conforming()
async def test_alias_rows_are_not_counted_as_models(registry: RegistryHandle) -> None:
    """An alias is a pointer, not a model: it must not inflate counts or the digest.

    Regression: ``health_read`` and ``snapshot_digest`` once selected every row
    in ``model_registry``, so registering an alias raised ``model_count`` by
    one and changed the export hash even though no model had been added.
    """
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        before = await registry.repo.health_read(tx)
        digest_before = await registry.repo.snapshot_digest(tx)

        await registry.repo.set_alias(tx, MODEL.provider, "gpt-phase15-latest", MODEL.model_id)

        after = await registry.repo.health_read(tx)
        digest_after = await registry.repo.snapshot_digest(tx)
        alias_row = await registry.repo.get_model(tx, MODEL.provider, "gpt-phase15-latest")

    assert after.model_count == before.model_count
    assert after.priced_count == before.priced_count
    assert after.unpriced_count == before.unpriced_count
    assert digest_after == digest_before, "an alias must not change the export digest"
    # The alias row itself carries no price -- it is never NULL-as-zero.
    assert alias_row is not None
    assert alias_row.price_in is None and alias_row.price_out is None


@pytest.mark.asyncio
@_conforming()
async def test_health_write_round_trips(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        snapshot = await registry.repo.health_read(tx)
    async with registry.transaction() as tx:
        await registry.repo.health_write(tx, snapshot)
        reread = await registry.repo.health_read(tx)
    assert reread.model_count == snapshot.model_count
    assert reread.priced_count == snapshot.priced_count


@pytest.mark.asyncio
@_conforming()
async def test_export_snapshot_is_sorted_and_stable(registry: RegistryHandle) -> None:
    """``export_snapshot`` is the export operation: sorted, stable, complete.

    The document itself — not just its hash — is part of the contract, so a
    consumer can compare or ship an export without reaching into a backend.
    """
    async with registry.transaction() as tx:
        await _seed_digest_fixture(registry.repo, tx, [0, 1, 2])
        first = await registry.repo.export_snapshot(tx)
        second = await registry.repo.export_snapshot(tx)

    assert first == second, "the same registry must export identically on repeat reads"
    assert list(first) == ["models", "prices", "benchmarks", "curated_version"]

    model_keys = [(m["provider"], m["model_id"]) for m in first["models"]]
    assert model_keys == sorted(model_keys), "models must be sorted by (provider, model_id)"
    price_keys = [(p["provider"], p["model_id"], p["pricing_model"], p["band"]) for p in first["prices"]]
    assert price_keys == sorted(price_keys), "prices must be sorted by their logical key"
    benchmark_keys = [(b["provider"], b["model_id"], b["benchmark"]) for b in first["benchmarks"]]
    assert benchmark_keys == sorted(benchmark_keys), "benchmarks must be sorted by their logical key"


@pytest.mark.asyncio
@_conforming()
async def test_export_snapshot_is_the_digest_input(registry: RegistryHandle) -> None:
    """``snapshot_digest`` is exactly the canonical hash of ``export_snapshot``.

    Pinning the relationship keeps the two operations from drifting: a backend
    that hashed a payload the export never showed would disagree here.
    """
    async with registry.transaction() as tx:
        await _seed_digest_fixture(registry.repo, tx, [0, 1, 2])
        snapshot = await registry.repo.export_snapshot(tx)
        digest = await registry.repo.snapshot_digest(tx)

    expected = hashlib.sha256(json.dumps(snapshot, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert digest == expected
    assert digest == model_registry_snapshot_digest(snapshot)


@pytest.mark.asyncio
async def test_export_snapshot_ignores_insertion_order(tmp_path: Any) -> None:
    """Identical logical contents export identically in any insertion order."""
    from mnemos.persistence.sqlite import SqliteBackend

    from tests.persistence._embedding_dim import provisioned_settings

    settings = provisioned_settings()
    snapshots = []
    for name, order in (("forward.db", [0, 1, 2]), ("reverse.db", [2, 1, 0])):
        backend = SqliteBackend(tmp_path / name, settings)
        await backend.open()
        try:
            async with backend.transactional() as tx:
                await _seed_digest_fixture(backend.model_registry, tx, order)
                snapshots.append(await backend.model_registry.export_snapshot(tx))
        finally:
            await backend.close()

    assert snapshots[0] == snapshots[1]


@pytest.mark.asyncio
@_conforming()
async def test_export_snapshot_keeps_null_distinct_from_zero(registry: RegistryHandle) -> None:
    """An unpriced row and a free row must not export to the same document."""
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, ModelRecord(provider="p", model_id="m"))
        unpriced = await registry.repo.export_snapshot(tx)
        await registry.repo.upsert_price(
            tx,
            PriceBand(provider="p", model_id="m", pricing_model="payg", band="standard", price_in=0.0, price_out=0.0),
        )
        free = await registry.repo.export_snapshot(tx)

    unpriced_model = unpriced["models"][0]
    free_model = free["models"][0]
    # Prices export in canonical numeric string form: ``None`` for unknown, and
    # ``"0"`` for demonstrably free. The two must never converge on one value.
    assert all(unpriced_model[column] is None for column in ("price_in", "price_out", "price_cached"))
    assert unpriced["prices"] == []
    assert free_model["price_in"] == "0"
    assert unpriced_model != free_model


# ── 7b. the operation set IS the ABC ─────────────────────────────────────────


def test_operation_set_matches_the_abc() -> None:
    """``MODEL_REGISTRY_OPERATIONS`` must name exactly the ABC's abstract methods.

    Regression: the constant advertised ``snapshot_digest`` while the map called
    for ``export_snapshot`` and no such method existed, so a backend could
    conform to the constant and still not export anything. The constant, the
    ABC and every implementation's operation set are now checked as one set.
    """
    abc_operations = set(ModelRegistryRepository.__abstractmethods__)
    assert set(MODEL_REGISTRY_OPERATIONS) == abc_operations
    assert len(MODEL_REGISTRY_OPERATIONS) == len(set(MODEL_REGISTRY_OPERATIONS)), "operations must be unique"
    assert "export_snapshot" in MODEL_REGISTRY_OPERATIONS
    assert "set_alias" in MODEL_REGISTRY_OPERATIONS

    from mnemos.persistence.model_registry_unsupported import UnsupportedModelRegistryRepository
    from mnemos.persistence.sqlite import SqliteModelRegistryRepository

    for cls in (UnsupportedModelRegistryRepository, SqliteModelRegistryRepository):
        for operation in MODEL_REGISTRY_OPERATIONS:
            assert callable(getattr(cls, operation, None)), f"{cls.__name__} is missing {operation}()"


def test_mysql_family_repositories_are_fully_conformant() -> None:
    """MySQL and MariaDB implement the ABC and are exposed on their backends.

    Neither engine is aliased to an unsupported class any more, and the
    facade attribute every other backend exposes (``model_registry``) returns
    the concrete repository. Execution against a live server is covered by
    ``tests/persistence/test_model_registry_mysql.py``.
    """
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend
    from mnemos.persistence.mysql_model_registry import MariadbModelRegistryRepository, MysqlModelRegistryRepository

    for cls, name in ((MysqlModelRegistryRepository, "mysql"), (MariadbModelRegistryRepository, "mariadb")):
        assert not cls.__abstractmethods__, f"{cls.__name__} still has abstract methods: {cls.__abstractmethods__}"
        repo = cls()
        assert repo.backend_name == name
        for operation in MODEL_REGISTRY_OPERATIONS:
            assert callable(getattr(repo, operation)), operation

    assert issubclass(
        MariadbModelRegistryRepository, MysqlModelRegistryRepository
    ), "MariaDB inherits the MySQL SQL where the dialect is identical"
    for backend_cls in (MysqlBackend, MariadbBackend):
        assert isinstance(
            backend_cls.model_registry, property
        ), f"{backend_cls.__name__}.model_registry must be the facade property"


def test_db2_repository_is_fully_conformant() -> None:
    """Db2 implements the ABC and is exposed on its backend.

    Db2 is no longer aliased to the unsupported placeholder, and the facade
    attribute every other backend exposes (``model_registry``) returns the
    concrete repository. Execution against a live server is covered by the
    contract suite's ``db2`` arm when ``MNEMOS_TEST_DB2_DSN`` is set; the
    stub suite is ``tests/persistence/test_model_registry_db2.py``.
    """
    from mnemos.persistence.db2 import Db2Backend
    from mnemos.persistence.db2_model_registry import Db2ModelRegistryRepository

    cls = Db2ModelRegistryRepository
    assert not cls.__abstractmethods__, f"{cls.__name__} still has abstract methods: {cls.__abstractmethods__}"
    repo = cls()
    assert repo.backend_name == "db2"
    for operation in MODEL_REGISTRY_OPERATIONS:
        assert callable(getattr(repo, operation)), operation

    assert isinstance(Db2Backend.model_registry, property), "Db2Backend.model_registry must be the facade property"


def test_export_snapshot_helper_encodes_canonically() -> None:
    """The shared digest helper is key-order and whitespace insensitive."""
    a = {"models": [{"provider": "p", "model_id": "m"}], "prices": [], "benchmarks": [], "curated_version": 0}
    b = {"curated_version": 0, "benchmarks": [], "prices": [], "models": [{"model_id": "m", "provider": "p"}]}
    assert model_registry_snapshot_digest(a) == model_registry_snapshot_digest(b)
    # ``None`` and ``0.0`` are different facts and must hash differently.
    assert model_registry_snapshot_digest({"x": None}) != model_registry_snapshot_digest({"x": 0.0})


def _sql_params(sql: str, args: tuple[Any, ...]) -> dict[int, Any]:
    """Map ``$n`` placeholder positions to bound args.

    asyncpg binds positionally: ``$1`` is ``args[0]``, ``$2`` is ``args[1]``,
    and so on. Parsing the placeholders out of the SQL (rather than slicing
    ``args`` by position or using negative indexing) keeps the mock correct
    even when a WHERE clause gains or reorders parameters.
    """
    placeholders = [int(m) for m in re.findall(r"\$(\d+)", sql)]
    return {number: args[number - 1] for number in placeholders if 1 <= number <= len(args)}


def _fake_postgres_tx(
    rows: list[dict[str, Any]],
    prices: list[dict[str, Any]] | None = None,
    benchmarks: list[dict[str, Any]] | None = None,
    curated_version: int = 0,
):
    """A Postgres transaction stub whose ``conn`` honours the registry SQL.

    Lets the Postgres implementation run in CI without a live database. The
    ``fetch`` stub rejects a model query that does not exclude alias rows or
    does not sort, so a future rewrite that drops either property fails here
    rather than silently producing an unstable digest. Write-path stubs
    (``execute``/``fetchrow``/``fetchval``) replay against in-memory tables so
    the phase-2 operations (price bands, benchmarks, curated routing, health
    writes) can exercise repository inputs and outputs without a server.
    """
    from unittest.mock import MagicMock

    from mnemos.persistence.postgres import PostgresTransaction

    price_rows: list[dict[str, Any]] = [dict(p) for p in (prices or [])]
    bench_rows: list[dict[str, Any]] = [dict(b) for b in (benchmarks or [])]
    curated: list[dict[str, Any]] = []
    health: dict[str, Any] = {}
    model_rows: list[dict[str, Any]] = list(rows)
    version = {"current": int(curated_version)}

    def _project(columns: list[str], row: dict[str, Any]) -> dict[str, Any]:
        """Return only the columns named in the SELECT clause.

        asyncpg ``Record`` objects expose exactly what was selected; returning
        the whole stored dict here would let an implementation read a column
        it never selected (e.g. ``arena_score`` after it was dropped from the
        export SELECT) and pass in CI while raising ``KeyError`` on a real
        database. ``row[column]`` (not ``row.get``) reproduces that behaviour:
        a missing stored key fails loudly instead of masking the bug with
        ``None``.
        """
        if not columns:
            return dict(row)
        return {column: row[column] for column in columns}

    def _model_registry_columns(sql: str) -> list[str]:
        """Parse the top-level column list of a ``SELECT ... FROM`` query.

        Case-insensitive and whitespace-tolerant; stops at the first top-level
        ``FROM`` keyword. Splits on top-level commas only — commas inside
        parentheses (``COALESCE(pricing_model, 'unknown')``, ``CAST(...)``)
        do not start a new item — and resolves an explicit
        ``<expr> AS <name>`` alias (or a bare trailing identifier) to the
        output column name, exactly as Postgres does. Simple column
        references resolve to themselves, so the parser works for both the
        production ``COALESCE(...) AS pricing_model`` projection and flat
        ``SELECT a, b FROM t`` queries.
        """
        match = re.search(r"\bselect\b\s+(.*?)\s+from\b", sql, re.IGNORECASE)
        if match is None:
            return []
        items: list[str] = []
        depth = 0
        current = ""
        for char in match.group(1):
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            elif char == "," and depth == 0:
                items.append(current.strip())
                current = ""
                continue
            current += char
        if current.strip():
            items.append(current.strip())
        names: list[str] = []
        for item in items:
            if not item:
                continue
            alias = re.search(r"\bas\s+([a-z_][a-z0-9_]*)\s*$", item, re.IGNORECASE)
            if alias:
                names.append(alias.group(1))
            elif re.fullmatch(r"[a-z_][a-z0-9_]*", item, re.IGNORECASE):
                names.append(item)
            else:
                raise AssertionError(f"unparseable SELECT item: {item!r}")
        return names

    obs_rows: list[dict[str, Any]] = []

    def _apply_update(column_values: dict[str, Any], provider: str, model_id: str) -> None:
        for model in model_rows:
            if model.get("provider") == provider and model.get("model_id") == model_id:
                model.update(column_values)

    class _Conn:
        async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
            if "FROM model_registry_field_obs" in sql:
                rows = [r for r in obs_rows if r.get("provider") == args[0] and r.get("model_id") == args[1]]
                if "AND source =" in sql:
                    rows = [r for r in rows if r.get("source") == args[-1]]
                return rows
            if "FROM model_registry WHERE alias_of IS NULL" in sql:
                assert "ORDER BY provider ASC, model_id ASC" in sql, "export must be sorted"
                # Filter alias rows out of the data, not just the SQL text, so
                # a stub with an alias present cannot feed it back through.
                canonical = [row for row in model_rows if row.get("alias_of") is None]
                columns = _model_registry_columns(sql)
                coerced_rows = [
                    {
                        **dict(row),
                        "pricing_model": row.get("pricing_model") or "unknown",
                        "band": row.get("band") or "standard",
                    }
                    for row in canonical
                ]
                return sorted(
                    (_project(columns, dict(row)) for row in coerced_rows),
                    key=lambda r: (r["provider"], r["model_id"]),
                )
            if "FROM model_prices" in sql:
                return sorted(
                    price_rows,
                    key=lambda r: (r["provider"], r["model_id"], r["pricing_model"], r["band"]),
                )
            if "FROM model_benchmarks" in sql:
                return sorted(bench_rows, key=lambda r: (r["provider"], r["model_id"], r["benchmark"]))
            raise AssertionError(f"unexpected fetch: {sql[:120]}")

        async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
            if "FROM curated_routing ORDER BY version DESC" in sql:
                if not curated:
                    return None
                return dict(sorted(curated, key=lambda r: r["version"])[-1])
            if "SELECT field, value FROM model_registry_field_obs" in sql:
                return [
                    {"field": r["field"], "value": r["value"]}
                    for r in obs_rows
                    if r.get("provider") == args[0] and r.get("model_id") == args[1]
                ]
            if "INSERT INTO curated_routing" in sql and "RETURNING version" in sql:
                # The atomic production form is
                # ``INSERT INTO curated_routing (version, rules, note,
                # created_at) SELECT COALESCE(MAX(version), 0) + 1,
                # $1::jsonb, $2, NOW() ... RETURNING version, rules, note,
                # created_at`` — so ``args[0]`` is rules ($1) and ``args[1]``
                # is note ($2). Assert the call shape so a change that
                # shifts the parameter order fails loudly here, not with
                # mislaid data later.
                assert (
                    len(args) == 2
                ), f"curated_routing INSERT must bind exactly rules+note; got {len(args)} args: {sql[:120]}"
                # The atomic form computes COALESCE(MAX(version), 0) + 1 inside
                # the INSERT itself; replay that allocation here.
                next_version = max([r["version"] for r in curated] + [version["current"]]) + 1
                row = {
                    "version": next_version,
                    "rules": args[0],
                    "note": args[1],
                    "created_at": "2026-11-18T00:00:00+00:00",
                }
                curated.append(row)
                version["current"] = next_version
                return dict(row)
            if re.search(r"select\s+count\(\*\)\s+as\s+total", sql, re.IGNORECASE):
                total = len([r for r in model_rows if r.get("alias_of") is None])
                priced = len(
                    [
                        r
                        for r in model_rows
                        if r.get("alias_of") is None
                        and (
                            r.get("price_in") is not None
                            or r.get("price_out") is not None
                            or r.get("price_cached") is not None
                        )
                    ]
                )
                return {"total": total, "priced": priced}
            if "SELECT 1 FROM model_registry" in sql:
                return (
                    {"1": 1}
                    if any(r.get("provider") == args[0] and r.get("model_id") == args[1] for r in model_rows)
                    else None
                )
            # merge_fields final read: the full column projection of the
            # matching model row, so ``_row_to_model`` sees every field it
            # needs (including ones not touched by the update).
            if "SELECT provider, model_id, display_name, family, context_window" in sql:
                matches = [dict(r) for r in model_rows if r.get("provider") == args[0] and r.get("model_id") == args[1]]
                return matches[0] if matches else None
            raise AssertionError(f"unexpected fetchrow: {sql[:120]}")

        async def fetchval(self, sql: str, *args: Any) -> Any:
            if "MAX(version)" in sql:
                # Replay the production SQL exactly: health_read runs
                # ``SELECT COALESCE(MAX(version), 0) FROM curated_routing``,
                # which yields ``0`` (never ``None``) for an empty table.
                # A bare ``MAX(...)`` would be ``None``; branch on the text
                # so the two forms behave like real Postgres.
                versions = [r["version"] for r in curated]
                if version["current"]:
                    versions.append(version["current"])
                max_version = max(versions) if versions else None
                if re.search(r"\bcoalesce\(", sql, re.IGNORECASE):
                    # COALESCE(MAX(version), 0): only fall back on NULL, never
                    # via truthiness — a valid version of 0 must survive intact.
                    return 0 if max_version is None else max_version
                return max_version
            if "MAX(synced_at)" in sql:
                return None
            raise AssertionError(f"unexpected fetchval: {sql[:120]}")

        async def execute(self, sql: str, *args: Any) -> str:
            if sql.startswith("LOCK TABLE curated_routing "):
                # Curated writes serialise against concurrent writers with an
                # EXCLUSIVE lock; reads take SHARE so a reader blocks while a
                # replacement holds EXCLUSIVE and then observes the committed
                # layer. No upgrade deadlock: the refresh path only ever reads,
                # and the writer takes EXCLUSIVE directly without a prior SHARE.
                assert sql.strip() in (
                    "LOCK TABLE curated_routing IN EXCLUSIVE MODE",
                    "LOCK TABLE curated_routing IN SHARE MODE",
                ), f"curated routing is written under EXCLUSIVE and read under SHARE; got {sql!r}"
                return "LOCK TABLE"
            if sql.strip().startswith("INSERT INTO model_prices"):
                provider, model_id, pricing_model, band = args[0], args[1], args[2], args[3]
                row = {
                    "provider": provider,
                    "model_id": model_id,
                    "pricing_model": pricing_model,
                    "band": band,
                    "price_in": args[4],
                    "price_out": args[5],
                    "price_cached": args[6],
                }
                for existing in price_rows:
                    if (
                        existing["provider"] == provider
                        and existing["model_id"] == model_id
                        and existing["pricing_model"] == pricing_model
                        and existing["band"] == band
                    ):
                        existing.update(row)
                        break
                else:
                    price_rows.append(row)
                return "INSERT 0 1"
            if sql.strip().startswith("INSERT INTO model_benchmarks"):
                provider, model_id, benchmark = args[0], args[1], args[2]
                row = {
                    "provider": provider,
                    "model_id": model_id,
                    "benchmark": benchmark,
                    "score": args[3],
                }
                for existing in bench_rows:
                    if (
                        existing["provider"] == provider
                        and existing["model_id"] == model_id
                        and existing["benchmark"] == benchmark
                    ):
                        existing.update(row)
                        break
                else:
                    bench_rows.append(row)
                return "INSERT 0 1"
            if sql.strip().startswith("UPDATE model_registry SET price_in"):
                # Mirror the SQLite guard: payg always applies; any other
                # pricing model only fills a row that carries no price yet.
                # args: price_in, price_out, price_cached, observed_at,
                #       pricing_model, band, provider, model_id, pricing_model.
                payg = args[8] == "payg"
                carries_price = args[0] is not None or args[1] is not None or args[2] is not None
                for model in model_rows:
                    if model["provider"] == args[6] and model["model_id"] == args[7]:
                        if args[5] != "standard" or not carries_price:
                            return "UPDATE 0"
                        unpriced = (
                            model.get("price_in") is None
                            and model.get("price_out") is None
                            and model.get("price_cached") is None
                        )
                        if payg or unpriced:
                            model["price_in"] = args[0]
                            model["price_out"] = args[1]
                            model["price_cached"] = args[2]
                            model["pricing_model"] = args[4]
                            model["band"] = args[5]
                            return "UPDATE 1"
                        return "UPDATE 0"
                return "UPDATE 0"
            if sql.strip().startswith("INSERT INTO model_registry_health"):
                health["row"] = {
                    "backend": args[0],
                    "model_count": args[1],
                    "priced_count": args[2],
                    "unpriced_count": args[3],
                    "curated_version": args[4],
                }
                return "INSERT 0 1"
            if sql.strip().startswith("INSERT INTO curated_routing "):
                version["current"] = int(args[0])
                row = {
                    "version": int(args[0]),
                    "rules": args[1],
                    "note": args[2],
                    "created_at": "2026-11-18T00:00:00+00:00",
                }
                curated.append(row)
                return "INSERT 0 1"
            if "INSERT INTO model_registry_field_obs" in sql:
                # Parse the column list straight from the SQL
                # (``INSERT INTO t (c1, c2, ...) VALUES (...)``) and bind
                # ``args`` positionally to it — never assume a hard-coded
                # argument order.
                col_match = re.search(
                    r"insert\s+into\s+model_registry_field_obs\s*\(([^)]*)\)",
                    sql,
                    re.IGNORECASE,
                )
                if col_match is None:
                    raise AssertionError(f"INSERT field_obs missing column list: {sql[:120]}")
                columns = [column.strip() for column in col_match.group(1).split(",")]
                if len(columns) != len(args):
                    raise AssertionError(f"INSERT field_obs column/arg mismatch: {columns} vs {len(args)} args")
                row = dict(zip(columns, args))
                provider, model_id, field = row["provider"], row["model_id"], row["field"]
                for existing in obs_rows:
                    if (
                        existing["provider"] == provider
                        and existing["model_id"] == model_id
                        and existing["field"] == field
                    ):
                        existing.update(row)
                        break
                else:
                    obs_rows.append(row)
                return "INSERT 0 1"
            if sql.strip().startswith("UPDATE model_registry SET "):
                # merge_fields projection: apply the coerced column values to
                # the matching model row(s). The SQL binds SET values and WHERE
                # parameters with explicit ``$n`` placeholders, so resolve each
                # column's value through its own index — never by slicing
                # ``args`` or using negative indexing.
                match = re.match(
                    r"\s*UPDATE\s+model_registry\s+SET\s+(.*?)(?=\s+WHERE\s)",
                    sql,
                    re.IGNORECASE | re.DOTALL,
                )
                if match is None:
                    raise AssertionError(f"unexpected UPDATE shape: {sql[:120]}")
                where_match = re.search(
                    r"\bWHERE\s+provider\s*=\s*\$(\d+)\s+AND\s+model_id\s*=\s*\$(\d+)",
                    sql,
                    re.IGNORECASE,
                )
                if where_match is None:
                    raise AssertionError(f"missing WHERE provider/model_id: {sql[:120]}")
                params = _sql_params(sql, args)
                provider = params.get(int(where_match.group(1)))
                model_id = params.get(int(where_match.group(2)))
                column_values: dict[str, Any] = {}
                for assignment in match.group(1).split(","):
                    column, separator, placeholder = assignment.partition("=")
                    if not separator:
                        raise AssertionError(f"assignment without '=' in UPDATE SET: {assignment!r}")
                    match_placeholder = re.search(r"\$(\d+)", placeholder)
                    if match_placeholder is None:
                        # Non-placeholder assignment (e.g. ``updated_at =
                        # NOW()``): merge_fields never generates these; fail
                        # loudly instead of silently skipping the column.
                        raise AssertionError(f"expected '$n' placeholder in UPDATE SET assignment: {assignment!r}")
                    column_values[column.strip()] = params[int(match_placeholder.group(1))]
                _apply_update(column_values, provider, model_id)
                return "UPDATE 1"
            raise AssertionError(f"unexpected execute: {sql[:120]}")

    tx = MagicMock(spec=PostgresTransaction)
    tx.conn = _Conn()
    return tx


def _registry_row(provider: str, model_id: str, **overrides: Any) -> dict[str, Any]:
    row = {
        "provider": provider,
        "model_id": model_id,
        "display_name": model_id,
        "family": None,
        "context_window": None,
        "max_output_tokens": None,
        "capabilities": None,
        "price_in": None,
        "price_out": None,
        "price_cached": None,
        "pricing_model": "unknown",
        "band": "standard",
        "alias_of": None,
        "price_updated_at": None,
        "arena_score": None,
        "available": True,
        "deprecated": False,
    }
    row.update(overrides)
    return row


@pytest.mark.asyncio
async def test_postgres_export_snapshot_is_concrete_and_sorted() -> None:
    """``export_snapshot`` is implemented on Postgres, not a ``NotSupported``.

    The live Postgres arm needs a DSN; this pins the implementation itself so
    the operation cannot regress to a raiser while CI has no database.
    """
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    assert not type(repo).__abstractmethods__
    assert "export_snapshot" not in repo.MISSING_OPERATIONS
    assert "snapshot_digest" not in repo.MISSING_OPERATIONS
    assert repo.MISSING_OPERATIONS == (), "phase 2 closes every named Postgres gap"

    rows = [
        _registry_row("xai", "grok-4"),
        _registry_row("openai", "gpt-5", price_in=1, price_out=2, pricing_model="payg", band="standard"),
        _registry_row("anthropic", "claude-x", price_cached=0.3, pricing_model="local", band="standard"),
    ]
    prices = [
        {
            "provider": "openai",
            "model_id": "gpt-5",
            "pricing_model": "payg",
            "band": "standard",
            "price_in": 1,
            "price_out": 2,
            "price_cached": None,
        },
        {
            "provider": "openai",
            "model_id": "gpt-5",
            "pricing_model": "payg",
            "band": "peak",
            "price_in": 9,
            "price_out": 9,
            "price_cached": None,
        },
        {
            "provider": "anthropic",
            "model_id": "claude-x",
            "pricing_model": "local",
            "band": "standard",
            "price_in": None,
            "price_out": None,
            "price_cached": 0.3,
        },
    ]
    benchmarks = [
        {"provider": "openai", "model_id": "gpt-5", "benchmark": "arena_score", "score": 1300},
    ]
    snapshot = await repo.export_snapshot(_fake_postgres_tx(rows, prices, benchmarks, curated_version=2))

    assert [m["model_id"] for m in snapshot["models"]] == ["claude-x", "gpt-5", "grok-4"]
    # The document shape matches the SQLite reference.
    assert set(snapshot) == {"models", "prices", "benchmarks", "curated_version"}
    assert snapshot["curated_version"] == 2
    # Per-band rows export (peak no longer collapses into the model row).
    assert [(p["model_id"], p["band"]) for p in snapshot["prices"]] == [
        ("claude-x", "standard"),
        ("gpt-5", "peak"),
        ("gpt-5", "standard"),
    ]
    assert next(p for p in snapshot["prices"] if p["model_id"] == "claude-x")["price_cached"] == "0.3"
    # NULL stays NULL: unpriced is never exported as "0".
    grok = next(m for m in snapshot["models"] if m["model_id"] == "grok-4")
    assert grok["price_in"] is None and grok["price_cached"] is None
    assert [(b["model_id"], b["benchmark"]) for b in snapshot["benchmarks"]] == [("gpt-5", "arena_score")]


@pytest.mark.asyncio
async def test_postgres_phase2_operations_behave_like_sqlite() -> None:
    """Exercise phase-2 repository inputs and outputs with an in-memory connection stub."""
    from mnemos.persistence.base import (
        CuratedRouting,
        ModelRegistryHealth,
        PriceBand,
    )
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    rows = [_registry_row("openai", "gpt-5")]
    tx = _fake_postgres_tx(rows)

    # A free_tier 0.0 mirrors onto the unpriced row ...
    await repo.upsert_price(
        tx,
        PriceBand(
            provider="openai",
            model_id="gpt-5",
            pricing_model="free_tier",
            band="standard",
            price_in=0.0,
            price_out=0.0,
        ),
    )
    assert rows[0]["price_in"] == 0.0
    assert rows[0]["pricing_model"] == "free_tier"
    # ... and a later non-payg row must NOT displace it (SQLite guard parity).
    await repo.upsert_price(
        tx,
        PriceBand(
            provider="openai",
            model_id="gpt-5",
            pricing_model="subscription",
            band="standard",
            price_in=42.0,
            price_out=84.0,
        ),
    )
    assert rows[0]["price_in"] == 0.0, "non-payg must not displace a mirrored price"
    assert rows[0]["pricing_model"] == "free_tier"
    # ... but payg is authoritative and overwrites.
    await repo.upsert_price(
        tx,
        PriceBand(
            provider="openai",
            model_id="gpt-5",
            pricing_model="payg",
            band="standard",
            price_in=1.0,
            price_out=2.0,
        ),
    )
    assert rows[0]["price_in"] == 1.0
    assert rows[0]["pricing_model"] == "payg"
    # A peak band never touches the model row.
    await repo.upsert_price(
        tx,
        PriceBand(
            provider="openai",
            model_id="gpt-5",
            pricing_model="payg",
            band="peak",
            price_in=9.0,
            price_out=9.0,
        ),
    )
    assert rows[0]["price_in"] == 1.0
    # Invalid band / pricing model are rejected, not stored.
    with pytest.raises(ValueError):
        await repo.upsert_price(tx, PriceBand(provider="openai", model_id="gpt-5", pricing_model="payg", band="surge"))
    with pytest.raises(ValueError):
        await repo.upsert_price(
            tx, PriceBand(provider="openai", model_id="gpt-5", pricing_model="barter", band="standard")
        )

    # Benchmarks upsert with provenance.
    await repo.upsert_benchmark(
        tx,
        provider="openai",
        model_id="gpt-5",
        benchmark="arena_score",
        score=1300.5,
        source="arena",
        fetched_at="2026-10-01T00:00:00+00:00",
    )
    snapshot = await repo.export_snapshot(tx)
    assert snapshot["benchmarks"] == [
        {"provider": "openai", "model_id": "gpt-5", "benchmark": "arena_score", "score": "1300.5"}
    ]

    # Curated routing: empty at first, then versioned and append-only.
    assert await repo.curated_routing_get(tx) is None
    first = await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}], note="initial")
    second = await repo.curated_routing_replace(tx, rules=[{"task_type": "chat"}], note="adjusted")
    assert isinstance(first, CuratedRouting) and isinstance(second, CuratedRouting)
    assert (first.version, second.version) == (1, 2)
    current = await repo.curated_routing_get(tx)
    assert current is not None and current.version == 2
    assert current.rules == ({"task_type": "chat"},)
    assert current.note == "adjusted"

    # Health writes land without raising.
    await repo.health_write(
        tx,
        ModelRegistryHealth(
            backend="postgres",
            model_count=1,
            priced_count=1,
            unpriced_count=0,
            curated_version=2,
            last_sync_at=None,
        ),
    )


@pytest.mark.asyncio
async def test_postgres_snapshot_digest_is_the_canonical_export_hash() -> None:
    """``snapshot_digest`` is exactly the shared hash of ``export_snapshot``."""
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    rows = [_registry_row("openai", "gpt-5", price_in=1), _registry_row("xai", "grok-4")]
    tx = _fake_postgres_tx(rows)

    snapshot = await repo.export_snapshot(tx)
    digest = await repo.snapshot_digest(tx)
    assert digest == model_registry_snapshot_digest(snapshot)
    # Stable across identical inputs, independent of call order.
    assert digest == await repo.snapshot_digest(_fake_postgres_tx(list(reversed(rows))))
    # A price change that matters must move the digest.
    repriced = [_registry_row("openai", "gpt-5", price_in=9), _registry_row("xai", "grok-4")]
    assert await repo.snapshot_digest(_fake_postgres_tx(repriced)) != digest


@pytest.mark.asyncio
async def test_postgres_export_snapshot_keeps_legacy_prices_and_arena_scores() -> None:
    """``export_snapshot`` never silently empties prices or benchmarks.

    A registry priced through the legacy path (``upsert_model_pricing``) and a
    model carrying only ``arena_score`` must still export values even when the
    ``model_prices`` / ``model_benchmarks`` tables hold no rows for them.
    """
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    rows = [
        _registry_row("openai", "gpt-legacy", price_in=5.0, price_out=10.0),
        _registry_row("xai", "grok-arena", arena_score=1299.5),
        _registry_row("openai", "gpt-band", price_in=1.0),
    ]
    prices = [
        {
            "provider": "openai",
            "model_id": "gpt-band",
            "pricing_model": "payg",
            "band": "standard",
            "price_in": 1,
            "price_out": None,
            "price_cached": None,
        },
    ]
    tx = _fake_postgres_tx(rows, prices=prices, benchmarks=[], curated_version=0)
    snapshot = await repo.export_snapshot(tx)

    # The legacy-priced model gets a standard-band fallback entry ...
    legacy = [p for p in snapshot["prices"] if p["model_id"] == "gpt-legacy"]
    assert legacy == [
        {
            "provider": "openai",
            "model_id": "gpt-legacy",
            "pricing_model": "unknown",
            "band": "standard",
            "price_in": "5",
            "price_out": "10",
            "price_cached": None,
        }
    ]
    # The benchmark comes from the legacy arena_score column.
    assert [b["benchmark"] for b in snapshot["benchmarks"]] == ["arena_score"]
    arena = snapshot["benchmarks"][0]
    assert arena["model_id"] == "grok-arena"
    assert arena["score"] == "1299.5"
    # No duplicate fallback for the model that already has a band row.
    band_entries = [p for p in snapshot["prices"] if p["model_id"] == "gpt-band"]
    assert len(band_entries) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("registry", ["postgres"], indirect=True)
async def test_postgres_curated_routing_concurrent_writers(registry: RegistryHandle) -> None:
    second_pid = asyncio.get_running_loop().create_future()

    async def replace_second() -> CuratedRouting:
        async with registry.transaction() as tx:
            second_pid.set_result(tx.conn.get_server_pid())
            return await registry.repo.curated_routing_replace(tx, rules=[{"task_type": "chat"}])

    async with asyncio.TaskGroup() as tasks:
        async with registry.transaction() as tx:
            first = await registry.repo.curated_routing_replace(tx, rules=[{"task_type": "code"}])
            second_task = tasks.create_task(replace_second())
            # Let the second writer reach the database while the first write is uncommitted.
            async with asyncio.timeout(5):
                pid = await second_pid
                while not await tx.conn.fetchval("SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))", pid):
                    await asyncio.sleep(0.01)

    second = second_task.result()
    assert (first.version, second.version) == (1, 2)
    async with registry.transaction() as tx:
        assert await registry.repo.curated_routing_get(tx) == second
        assert await tx.conn.fetchval("SELECT COUNT(*) FROM curated_routing") == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("registry", ["postgres"], indirect=True)
async def test_postgres_distinct_aliases_can_share_a_target(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        for alias in ("gpt-latest", "gpt-preview"):
            await registry.repo.set_alias(tx, MODEL.provider, alias, MODEL.model_id)
            resolved = await registry.repo.resolve_alias(tx, MODEL.provider, alias)
            assert resolved is not None and resolved.model_id == MODEL.model_id


@pytest.mark.asyncio
@pytest.mark.parametrize("registry", ["postgres"], indirect=True)
async def test_postgres_legacy_pricing_records_explicit_zero(registry: RegistryHandle) -> None:
    async with registry.transaction() as tx:
        await registry.repo.upsert_model(tx, MODEL)
        updates, old = await registry.backend.consultations_audit.upsert_model_pricing(
            tx,
            provider=MODEL.provider,
            model_id=MODEL.model_id,
            price_in=0,
            price_out=0,
            price_cached=0,
        )
        assert updates == 1
        assert old == {"price_in": None, "price_out": None, "price_cached": None}
        assert [model.model_id for model in await registry.repo.list_models(tx, ModelFilter(priced=True))] == [
            MODEL.model_id
        ]
        snapshot = await registry.repo.export_snapshot(tx)
        assert snapshot["prices"][0]["price_in"] == "0"


@pytest.mark.asyncio
async def test_postgres_migration_0073_backfills_observed_prices_only() -> None:
    dsn = os.environ.get(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} to run this migration test")

    import asyncpg

    migrations = Path(__file__).resolve().parents[2] / "mnemos/db_migrations/migrations"
    schema = f"registry_0073_{uuid4().hex}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        await conn.execute(
            """
            CREATE TABLE model_registry (
                provider VARCHAR(50), model_id TEXT, alias_of TEXT, arena_score NUMERIC,
                PRIMARY KEY (provider, model_id)
            );
            CREATE TABLE model_registry_sync_log (synced_at TIMESTAMPTZ);
            INSERT INTO model_registry (provider, model_id, alias_of) VALUES
                ('example', 'unpriced', NULL), ('example', 'free', NULL),
                ('example', 'alias-one', 'unpriced'), ('example', 'alias-two', 'unpriced');
            """
        )
        await conn.execute((migrations / "0044_model_registry_pricing.sql").read_text())
        await conn.execute(
            """
            UPDATE model_registry
            SET price_updated_at = '2026-01-01T00:00:00Z', arena_score = 1234
            WHERE model_id = 'free'
            """
        )
        migration = (migrations / "0073_model_registry_repository_phase2.sql").read_text()
        await conn.execute(migration)
        await conn.execute(migration)
        await conn.execute("INSERT INTO model_registry (provider, model_id) VALUES ('example', 'new-model')")

        rows = await conn.fetch(
            "SELECT model_id, price_in, price_out, price_cached FROM model_registry ORDER BY model_id"
        )
        assert [tuple(row) for row in rows] == [
            ("alias-one", None, None, None),
            ("alias-two", None, None, None),
            ("free", 0, 0, 0),
            ("new-model", None, None, None),
            ("unpriced", None, None, None),
        ]
        prices = await conn.fetch(
            "SELECT model_id, price_in, observed_at = '2026-01-01T00:00:00Z' AS original_time FROM model_prices"
        )
        assert [tuple(row) for row in prices] == [("free", 0, True)]
        assert await conn.fetchval("SELECT benchmark FROM model_benchmarks") == "arena_score"
    finally:
        try:
            await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        finally:
            await conn.close()


@pytest.mark.asyncio
async def test_postgres_merge_fields_skips_malformed_observations() -> None:
    """One bad observation must not abort the projection of good ones.

    ``context_window = "128k"`` (free-form provider text) is kept as an
    unprojected observation; ``display_name`` is still merged, and no
    ``ValueError`` escapes.
    """
    from mnemos.persistence.base import FieldObservation
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    rows = [_registry_row("openai", "gpt-5")]
    tx = _fake_postgres_tx(rows)
    conn = tx.conn

    # Record observations through the replayed INSERT ...
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="gpt-5",
            field="context_window",
            value="128k",
            source="provider",
            fetched_at="2026-11-01T00:00:00+00:00",
        ),
    )
    await repo.record_field_obs(
        tx,
        FieldObservation(
            provider="openai",
            model_id="gpt-5",
            field="display_name",
            value="GPT-5",
            source="provider",
            fetched_at="2026-11-01T00:00:00+00:00",
        ),
    )
    merged = await repo.merge_fields(tx, "openai", "gpt-5")
    assert merged is not None
    # The good field was projected; the malformed one was not.
    assert merged.display_name == "GPT-5"
    assert merged.context_window is None
    # The malformed observation survives in the table, unprojected. The stub
    # stores full row dicts (as asyncpg Records would), so filter by the
    # columns we care about rather than comparing whole dicts.
    remaining = await conn.fetch(
        "SELECT field, value FROM model_registry_field_obs WHERE provider = $1 AND model_id = $2",
        "openai",
        "gpt-5",
    )
    fields = [r["field"] for r in remaining]
    assert "context_window" in fields


@pytest.mark.asyncio
async def test_postgres_health_read_reports_existing_curated_version() -> None:
    """``health_read`` reports a non-zero curated version after migration.

    The authoritative table is ``curated_routing``; once the operator layer
    has written versions (or 0073 copied them over), the health snapshot
    must carry them, never reset to 0.
    """
    from mnemos.persistence.base import ModelRegistryHealth
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    tx = _fake_postgres_tx([], curated_version=2)
    health = await repo.health_read(tx)
    assert isinstance(health, ModelRegistryHealth)
    assert health.curated_version == 2
    assert health.model_count == 0
    assert health.unpriced_count == 0


# ── 8. curated routing writes: canonical payload and serialization ───────────


def test_curated_routing_payload_is_a_json_array() -> None:
    """The stored ``rules`` document is an array, not a bare object.

    ``json.dumps`` of a mapping produces ``{...}``; the column is an array of
    rules, and the reader — like the SQLite reference — replays it as a tuple
    of rules. A bare object would silently export as an empty curated layer.
    """
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    payload = PostgresModelRegistryRepository._curated_routing_payload([{"task_type": "chat", "weight": 0.25}])
    assert isinstance(json.loads(payload), list)
    assert json.loads(payload) == [{"task_type": "chat", "weight": 0.25}]
    assert PostgresModelRegistryRepository._curated_routing_payload([]) == "[]"


def test_curated_routing_payload_rejects_non_mapping_rules() -> None:
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    with pytest.raises(ValueError):
        PostgresModelRegistryRepository._curated_routing_payload(["not-a-rule"])


@pytest.mark.asyncio
async def test_postgres_curated_routing_serializes_writers_and_readers() -> None:
    """Every replacement takes EXCLUSIVE, every read takes SHARE.

    The stub replays the table-level locks so the locking contract stays
    visible in CI, where no live server is available; the live arms exercise
    the same property against Postgres when ``MNEMOS_TEST_POSTGRES_DSN`` is
    set (``test_live_postgres_curated_routing_waits_for_an_open_writer``).
    Versions allocate monotonically and a read returns the latest one.
    """
    from mnemos.persistence.postgres import PostgresModelRegistryRepository

    repo = PostgresModelRegistryRepository()
    locks: list[str] = []
    tx = _fake_postgres_tx([])
    inner_execute = tx.conn.execute

    async def recording_execute(sql: str, *args: Any) -> str:
        if sql.startswith("LOCK TABLE curated_routing"):
            locks.append(sql.strip())
        return await inner_execute(sql, *args)

    tx.conn.execute = recording_execute  # type: ignore[method-assign]

    first = await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}])
    second = await repo.curated_routing_replace(tx, rules=[{"task_type": "chat"}])
    current = await repo.curated_routing_get(tx)

    assert (first.version, second.version) == (1, 2)
    assert current is not None and current.version == 2
    assert current.rules == ({"task_type": "chat"},)
    assert locks == [
        "LOCK TABLE curated_routing IN EXCLUSIVE MODE",
        "LOCK TABLE curated_routing IN EXCLUSIVE MODE",
        "LOCK TABLE curated_routing IN SHARE MODE",
    ]


# ── 9. phase-2 schema repair (0074) ──────────────────────────────────────────

_MIGRATION_DIR = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / "migrations"


def _phase2_repair_sql() -> str:
    return (_MIGRATION_DIR / "0074_model_registry_phase2_schema_repair.sql").read_text()


def test_phase2_repair_is_a_single_additive_transaction() -> None:
    """The repair creates the phase-2 shape and never removes anything.

    A text-level guard: the script must stay a single ``BEGIN``/``COMMIT``
    block, must not drop or rewrite stored data, and must name every table the
    five phase-2 operations read or write.
    """
    sql = _phase2_repair_sql()
    lowered = sql.lower()
    assert lowered.count("\nbegin;") == 1, "the repair must run as one transaction"
    assert lowered.rstrip().endswith("commit;")
    assert "drop table" not in lowered
    assert "drop column" not in lowered
    assert "truncate" not in lowered
    for table in (
        "model_prices",
        "model_benchmarks",
        "model_registry_field_obs",
        "curated_routing",
        "model_registry_health",
    ):
        assert f"create table if not exists {table}" in lowered, table
    # The DEFAULT must bind a jsonb literal explicitly; the bare '[]' form is
    # not resolvable as jsonb when the script is planned.
    assert "jsonb       not null default '[]'::jsonb" in lowered


def test_phase2_repair_statement_shapes_are_complete() -> None:
    """Every statement of the repair is whole: balanced parens, no dangling split.

    The statements are split on ``;`` by the test harness above, so an
    unbalanced parenthesis here means the split cut a ``CHECK`` constraint in
    half and a runner would send a fragment to the server. This runs without a
    database, which is the only thing available in CI.
    """
    statements = _portable_statements(_phase2_repair_sql())
    assert len(statements) >= 9, statements
    for statement in statements:
        assert statement.count("(") == statement.count(")"), statement[:160]
        assert statement.count("'") % 2 == 0, statement[:160]
        assert statement.upper().startswith(
            ("ALTER TABLE ", "CREATE TABLE ", "CREATE INDEX ", "INSERT INTO ")
        ), statement[:80]


def _portable_statements(sql: str) -> list[str]:
    """Statements of the Postgres repair that SQLite also accepts.

    Comment lines and the transaction wrapper are stripped; the Postgres-only
    ``DO $$`` grant blocks and ``COMMENT ON`` statements are classified out
    (never split mid-block); ``ALTER TABLE ... ADD COLUMN IF NOT EXISTS`` is
    Postgres/MySQL syntax, so those are classified out too, and the JSONB cast
    is dropped so the DEFAULT is a plain JSON-array text literal on SQLite.
    """
    body = "\n".join(line for line in sql.splitlines() if not line.lstrip().startswith("--"))
    body = re.sub(r"DO \$\$.*?END \$\$\s*;", "", body, flags=re.DOTALL)
    statements: list[str] = []
    for chunk in body.split(";"):
        statement = " ".join(chunk.split())
        if not statement or statement.lower() in {"begin", "commit"}:
            continue
        if statement.upper().startswith(("COMMENT ON", "ALTER TABLE")):
            continue
        statements.append(statement.replace("::jsonb", ""))
    return statements


# ── 10. live Postgres: round-trip, digest, atomic routing ────────────────────
#
# The arms below need a real server: they are skipped unless
# ``MNEMOS_TEST_POSTGRES_DSN`` names one that the test user may create schemas
# on (each arm works in a throw-away schema, so nothing in a shared database is
# touched). They prove what the stub cannot: the migration sequence actually
# lands the phase-2 shape, all six kinds of band/observation/benchmark rows
# round-trip through real column types, and a concurrent reader never observes
# a half-applied curated replacement.


async def _live_asyncpg():
    import asyncpg

    return asyncpg


_ROLE_SETUP_DDL = (
    # Postgres roles are cluster-wide, so guard each with a duplicate check
    # for re-runs. The legacy migrations GRANT to ``mnemos``/``mnemos_user``
    # with bare statements (unlike the guarded ``DO $$`` blocks in the
    # numbered series), so a fresh database without these roles fails the
    # whole sequence with ``undefined_object``. The installer and the
    # staging compose create both roles before migrating; an isolated test
    # database has to do it itself.
    "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mnemos') "
    "THEN CREATE ROLE mnemos NOLOGIN; END IF; END $$",
    "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mnemos_user') "
    "THEN CREATE ROLE mnemos_user LOGIN; END IF; END $$",
    "GRANT mnemos TO mnemos_user",
)


async def _ensure_live_roles(conn: Any) -> None:
    """Create the ``mnemos``/``mnemos_user`` roles a fresh database lacks.

    Best-effort: creating roles needs CREATEROLE or superuser. When the test
    user may not create roles the GRANTs below would fail with
    ``undefined_object`` anyway, so the caller falls back to skipping bare
    GRANT statements (they only grant other roles privileges; the connected
    user owns the throwaway schema either way).
    """
    try:
        for ddl in _ROLE_SETUP_DDL:
            try:
                await conn.execute(ddl)
            except Exception as exc:  # noqa: BLE001 — duplicate GRANT on re-runs
                state = getattr(exc, "sqlstate", "") or ""
                message = str(exc).lower()
                if state == "42710" or "already" in message or "duplicate" in message:
                    continue
                raise
    except Exception as exc:  # noqa: BLE001 — caller decides whether roles matter
        state = getattr(exc, "sqlstate", "") or ""
        if state == "42501" or "permission denied" in str(exc).lower():
            raise _RolesUnavailableError from exc
        raise


class _RolesUnavailableError(RuntimeError):
    """The test user may not create the ``mnemos`` roles."""


async def _ensure_live_vector(conn: Any, schema: str) -> None:
    """Make the ``vector`` type visible inside the throwaway schema.

    ``CREATE EXTENSION`` installs into the current schema (the throwaway one
    — never a shared schema, which would leak other tables through the
    search path). When pgvector is already installed elsewhere in the same
    database the type stays invisible here and no reinstall is possible, so
    that is a skip, not a silent partial provisioning. When the binaries are
    missing entirely it is a skip too, with the server named.
    """
    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    except Exception as exc:  # noqa: BLE001 — reported as a skip reason
        raise _VectorUnavailableError(str(exc)) from exc
    row = await conn.fetchrow(
        "SELECT extnamespace::regnamespace::text AS owner FROM pg_extension WHERE extname = 'vector'"
    )
    if row is None or row["owner"] != schema:
        raise _VectorUnavailableError(
            f"pgvector is installed in schema {row['owner'] if row else None!r}, "
            f"not in the throwaway schema {schema!r} — the vector type is not "
            "visible without a shared schema on the search_path, which would "
            "leak other tables. Run this arm against a database where pgvector "
            "is not pre-installed in another schema."
        )


class _VectorUnavailableError(RuntimeError):
    """pgvector cannot be provisioned inside the throwaway schema."""


class _FakeLiveError(Exception):
    """Stand-in for an asyncpg error carrying a ``sqlstate``."""

    def __init__(self, message: str, sqlstate: str = ""):
        super().__init__(message)
        self.sqlstate = sqlstate


class _FakeLiveConn:
    """Recording connection for the live-fixture provisioning helpers.

    ``search_path`` records what the connection inherited from its pool
    (``server_settings``), so the handle tests can prove the throwaway
    schema is pinned for every pooled connection, not just the one used
    for provisioning. ``extension_owner`` doubles as the pgvector owner
    answer: when it is set, ``_ensure_live_vector`` accepts ANY schema
    whose name matches the prefix the fixture generated (the uuid suffix
    differs between the pool setting and the provisioning call's local
    variable, so an exact-equality stub would wrongly reject the happy
    path; the prefix is what the fixture controls).
    """

    def __init__(
        self,
        *,
        fail_extension: Exception | None = None,
        extension_owner: str | None = None,
        fail_roles: Exception | None = None,
        search_path: str | None = None,
    ):
        self.statements: list[str] = []
        self.fail_extension = fail_extension
        self.extension_owner = extension_owner
        self.fail_roles = fail_roles
        self.search_path = search_path

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append(" ".join(sql.split()))
        if sql.startswith("CREATE EXTENSION") and self.fail_extension is not None:
            raise self.fail_extension
        if ("CREATE ROLE" in sql or "GRANT mnemos" in sql) and self.fail_roles is not None:
            raise self.fail_roles
        return "OK"

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        if "pg_extension" in sql:
            if self.extension_owner is None:
                return None
            # Report the owner the connection's own search_path names. The
            # provisioning connection always carries one (the pool setting
            # or its own SET), so the fixture's owner check sees its own
            # throwaway schema; a connection without one falls back to the
            # stub's configured owner for the direct helper tests.
            owner = self.search_path or self.extension_owner
            return {"owner": owner}
        raise AssertionError(f"unexpected fetchrow: {sql[:80]}")


def _run(coro: Any) -> Any:
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


def test_live_vector_provisioned_into_the_throwaway_schema() -> None:
    """The happy path installs the extension where the run can see it."""
    conn = _FakeLiveConn(extension_owner="registry_0074_abc")
    _run(_ensure_live_vector(conn, "registry_0074_abc"))
    assert conn.statements == ["CREATE EXTENSION IF NOT EXISTS vector"]


def test_live_vector_missing_binaries_is_a_skip_not_a_partial_run() -> None:
    """No pgvector on the server surfaces as ``_VectorUnavailableError``."""
    conn = _FakeLiveConn(fail_extension=_FakeLiveError('extension "vector" is not available'))
    with pytest.raises(_VectorUnavailableError, match="not available"):
        _run(_ensure_live_vector(conn, "registry_0074_abc"))


def test_live_vector_in_another_schema_is_a_skip_not_a_shared_search_path() -> None:
    """An extension pre-installed elsewhere cannot be reused without leaking.

    The type would only resolve with that schema on the search path, which
    would also expose its tables — so the fixture skips instead.
    """
    conn = _FakeLiveConn(extension_owner="public")
    with pytest.raises(_VectorUnavailableError, match="public"):
        _run(_ensure_live_vector(conn, "registry_0074_abc"))


class _FakePool:
    """Pool stub for the handle-provisioning tests below.

    ``acquire()`` hands out fresh ``_FakeLiveConn`` instances (one per
    acquisition, like a real pool), records every ``create_pool`` kwarg,
    and tracks close so the tests can assert cleanup ran. A connection
    acquired from a CLOSED pool raises, exactly like asyncpg.
    """

    def __init__(self, fail_extension: Exception | None = None, extension_owner: str | None = None):
        self.conns: list[_FakeLiveConn] = []
        self.closed = False
        self.create_pool_kwargs: dict[str, Any] = {}
        self.fail_extension = fail_extension
        self.extension_owner = extension_owner

    @contextlib.asynccontextmanager
    async def acquire(self):
        if self.closed:
            raise RuntimeError("connection is closed")
        conn = _FakeLiveConn(
            fail_extension=self.fail_extension,
            extension_owner=self.extension_owner,
            search_path=self.create_pool_kwargs.get("server_settings", {}).get("search_path"),
        )
        self.conns.append(conn)
        yield conn

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def _fake_asyncpg(monkeypatch: Any):
    """Route ``_live_asyncpg`` through a recording fake pool factory.

    Also sets ``MNEMOS_TEST_POSTGRES_DSN`` to a dummy value: the handle
    fixture reads it from the environment, and these tests exercise the
    provisioning logic, not a real server. The fake module also stubs
    ``connect`` so the teardown's dedicated drop connection is recorded.
    """

    def _make(fake: _FakePool):
        monkeypatch.setenv("MNEMOS_TEST_POSTGRES_DSN", "postgres://fake/fake")

        async def _create_pool(dsn: str, **kwargs: Any) -> _FakePool:
            fake.create_pool_kwargs = kwargs
            return fake

        async def _connect(dsn: str, **_kwargs: Any) -> Any:
            conn = _FakeLiveConn(
                fail_extension=fake.fail_extension,
                extension_owner=fake.extension_owner,
                search_path=fake.create_pool_kwargs.get("server_settings", {}).get("search_path"),
            )
            fake.conns.append(conn)
            return conn

        async def _fake_asyncpg() -> Any:
            return types.SimpleNamespace(create_pool=_create_pool, connect=_connect)

        module = sys.modules[__name__]
        monkeypatch.setattr(module, "_live_asyncpg", _fake_asyncpg)
        return fake

    return _make


def test_live_handle_provisions_inside_a_live_throwaway_schema(_fake_asyncpg: Any, monkeypatch: Any) -> None:
    """The provisioning schema must outlive provisioning — and be dropped last.

    Review fixes (r3 findings 1-2): the old fixture dropped the schema in a
    ``finally`` BEFORE ``PostgresBackend.open()`` ran, and pinned the search
    path on the one provisioning connection only. This pins the new contract:
    the pool is created with the throwaway schema as a server setting (so
    EVERY pooled connection resolves objects there), the schema is created
    and provisioned inside it, the backend is opened against the live schema,
    and only the handle's own teardown drops it — after the backend closed.
    """
    fake = _fake_asyncpg(_FakePool(extension_owner="registry_handle_abc"))

    opened: dict[str, Any] = {}
    order: list[str] = []

    class _FakeBackend:
        def __init__(self, pool: Any, settings: Any) -> None:
            self.pool = pool
            self.model_registry = object()
            order.append("backend_constructed")

        async def open(self) -> None:
            # open() must run while the schema is still alive: no DROP
            # statement may have been executed on any connection yet.
            assert not any("DROP SCHEMA" in s for c in fake.conns for s in c.statements)
            opened["open"] = True
            order.append("backend_opened")

        def transactional(self, **_kwargs: Any) -> Any:
            @contextlib.asynccontextmanager
            async def _tx():
                yield types.SimpleNamespace(conn=fake.conns[-1])

            return _tx()

        async def close(self) -> None:
            opened["closed"] = True
            order.append("backend_closed")

    # The fixture imports PostgresBackend inside the function, so patch the
    # attribute on the module the import resolves from.
    import mnemos.persistence.postgres as pg_mod

    monkeypatch.setattr(pg_mod, "PostgresBackend", _FakeBackend)

    async def drive() -> None:
        # ``_postgres_handle`` is a bare async generator; drive it through
        # its own protocol instead of ``async with`` (the ``registry``
        # fixture wraps it in ``async for``).
        agen = _postgres_handle()
        yielded = await agen.__anext__()
        assert yielded.backend is not None
        assert yielded.repo is not None
        order.append("yielded")
        with contextlib.suppress(StopAsyncIteration):
            await agen.__anext__()

    _run(drive())

    # The pool carries the throwaway schema for every connection it makes
    # (the server setting travels with each pooled connection, so the
    # backend's own acquisitions resolve objects in the same schema).
    search_path = fake.create_pool_kwargs["server_settings"]["search_path"]
    assert search_path.startswith("registry_handle_")
    assert all(c.search_path == search_path for c in fake.conns)
    # The schema was provisioned (created inside the pinned search_path) and
    # dropped exactly once — by the handle's teardown, after the backend
    # closed. No provisioning connection may drop it.
    assert any(any("CREATE SCHEMA" in s for s in c.statements) for c in fake.conns)
    drops = [s for c in fake.conns for s in c.statements if "DROP SCHEMA" in s]
    assert len(drops) == 1, "the schema must be dropped exactly once, after the backend closed"
    assert order == ["backend_constructed", "backend_opened", "yielded", "backend_closed"]
    # The backend was opened and closed around the yield.
    assert opened.get("open") is True
    assert opened.get("closed") is True


def test_live_handle_drops_the_schema_when_provisioning_fails(_fake_asyncpg: Any, monkeypatch: Any) -> None:
    """A provisioning failure tears the half-built schema down, then skips.

    The schema must not survive a failed provisioning (finding 2 of r3:
    cleanup on the failure path), and the pool must be closed so no
    connection leaks when the arm skips.
    """
    fake = _fake_asyncpg(
        _FakePool(fail_extension=_FakeLiveError('extension "vector" is not available'), extension_owner="public")
    )

    async def drive() -> None:
        with pytest.raises(pytest.skip.Exception):
            agen = _postgres_handle()
            await agen.__anext__()

    _run(drive())

    # The provisioning connection dropped its half-built schema, and the
    # pool was closed before the skip propagated.
    assert any(any("DROP SCHEMA" in s for s in c.statements) for c in fake.conns)
    assert fake.closed is True


def test_live_roles_created_before_the_migration_sequence() -> None:
    """The fixture creates the installer roles a bare database lacks."""
    conn = _FakeLiveConn()
    _run(_ensure_live_roles(conn))
    assert any("CREATE ROLE mnemos NOLOGIN" in s for s in conn.statements)
    assert any("CREATE ROLE mnemos_user LOGIN" in s for s in conn.statements)


def test_live_roles_without_createdb_privilege_raise_for_grant_fallback() -> None:
    """An unprivileged test user surfaces ``_RolesUnavailableError``.

    The caller then skips the bare GRANT statements the legacy migrations
    carry, instead of failing the whole sequence on ``undefined_object``.
    """
    conn = _FakeLiveConn(fail_roles=_FakeLiveError("permission denied to create role", sqlstate="42501"))
    with pytest.raises(_RolesUnavailableError):
        _run(_ensure_live_roles(conn))


async def _fresh_live_schema(dsn: str) -> tuple[Any, str]:
    """Create a throw-away schema from the full Postgres migration sequence.

    A bare database has neither the ``mnemos`` roles nor the ``vector``
    extension, so both are provisioned here before the sequence runs. The
    extension is created with the search path pinned to the throwaway schema
    only — a shared schema on the path would leak other tables into the
    supposedly isolated run. When pgvector cannot be provisioned (binaries
    missing, or pre-installed in another schema of the same database) the
    caller skips with the reason instead of running a partial sequence.
    """
    asyncpg = await _live_asyncpg()
    from mnemos.persistence.schema import postgres_migration_paths, render_migration_sql, split_postgres_statements

    schema = f"registry_0074_{uuid4().hex}"
    conn = await asyncpg.connect(dsn)
    # Review fix (r2 finding 2): every step after the connect is guarded.
    # When provisioning (``_ensure_live_vector``) or a migration statement
    # fails, the throwaway schema AND the connection are torn down here so
    # the caller's skip/failure never leaks a pooled-less connection or a
    # half-built schema into the shared database. On success the connection
    # and schema travel to the caller, which drops them in its own finally.
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}"')
        try:
            await _ensure_live_roles(conn)
        except _RolesUnavailableError:
            roles_ok = False
        else:
            roles_ok = True
        await _ensure_live_vector(conn, schema)
        for path in postgres_migration_paths():
            for statement in split_postgres_statements(render_migration_sql(path, backend="postgres", embedding_dim=8)):
                head = statement.strip().split(None, 1)[0].upper() if statement.strip() else ""
                if "{{" in statement:
                    continue
                if not roles_ok and head == "GRANT":
                    # Without the roles, bare GRANTs fail with undefined_object;
                    # they only grant other roles privileges, so skipping them
                    # keeps the shape assertion while staying honest about it.
                    continue
                try:
                    await conn.execute(statement)
                except Exception as exc:  # noqa: BLE001 — reported verbatim
                    raise AssertionError(f"migration {path.name} failed: {exc}\n{statement[:400]}") from exc
    except BaseException:
        # Tear down what this call created, best-effort: DROP SCHEMA CASCADE
        # also removes the extension provisioned inside the schema, and the
        # connection is closed unconditionally. Cleanup failures are swallowed
        # so the ORIGINAL provisioning/migration error is what propagates.
        try:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        except Exception:  # noqa: BLE001
            pass
        try:
            await conn.close()
        except Exception:  # noqa: BLE001
            pass
        raise
    return conn, schema


async def _drop_live_schema(conn: Any, schema: str) -> None:
    try:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    finally:
        await conn.close()


@pytest.fixture
def live_registry():
    """A repository bound to a fresh, migrated throw-away Postgres schema.

    Kept synchronous on purpose: pytest's default mode has no async fixture
    support, so the coroutine body runs on a private loop that also drives the
    tests through ``run()``. Without a DSN the fixture skips by name.
    """
    dsn = os.environ.get(POSTGRES_DSN_ENV)
    if not dsn:
        pytest.skip(f"set {POSTGRES_DSN_ENV} to run the live Postgres arms")
    loop = asyncio.new_event_loop()
    try:
        handle = loop.run_until_complete(_open_live_schema(dsn))
    except BaseException:
        loop.close()
        raise
    try:
        yield SimpleNamespace(
            repo=handle[0].model_registry,
            pool=handle[1],
            backend=handle[0],
            run=lambda coro, timeout=30: loop.run_until_complete(asyncio.wait_for(coro, timeout=timeout)),
            loop=loop,
        )
    finally:
        backend, pool, conn, schema = handle[0], handle[1], handle[2], handle[3]
        try:
            loop.run_until_complete(backend.close())
            loop.run_until_complete(pool.close())
            loop.run_until_complete(_drop_live_schema(conn, schema))
        finally:
            loop.close()


async def _open_live_schema(dsn: str) -> tuple[Any, Any, Any, str]:
    asyncpg = await _live_asyncpg()
    from mnemos.persistence.postgres import PostgresBackend

    try:
        conn, schema = await _fresh_live_schema(dsn)
    except (_VectorUnavailableError, _RolesUnavailableError) as exc:
        pytest.skip(f"live Postgres arm needs a fresh database with pgvector: {exc}")
    pool = await asyncpg.create_pool(
        dsn,
        min_size=1,
        max_size=8,
        # The throwaway schema only — never a shared schema: with the full
        # migration sequence provisioned above, every table resolves locally
        # and no other test's rows can leak in.
        server_settings={"search_path": schema},
    )
    from mnemos.persistence.schema import read_postgres_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    async with pool.acquire() as conn:
        width = await read_postgres_embedding_column_dim(conn)
    backend = PostgresBackend(pool, provisioned_settings(width))
    await backend.open()
    return backend, pool, conn, schema


def _live() -> Any:
    return pytest.mark.parametrize("live_registry", [pytest.param(None, id="postgres")], indirect=True)


@_live()
def test_live_postgres_phase2_shape_lands(live_registry: Any) -> None:
    """The migrations create every table the phase-2 operations touch."""
    run = live_registry.run
    expected = {
        "model_prices",
        "model_benchmarks",
        "model_registry_field_obs",
        "curated_routing",
        "model_registry_health",
    }

    async def tables() -> set[str]:
        async with live_registry.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = current_schema() AND table_name = ANY($1::text[])",
                sorted(expected),
            )
        return {row["table_name"] for row in rows}

    assert run(tables()) == expected


@_live()
def test_live_postgres_roundtrips_every_band_observation_and_benchmark(live_registry: Any) -> None:
    repo = live_registry.repo
    backend = live_registry.backend
    run = live_registry.run

    async def scenario() -> tuple[Any, Any, dict[str, Any], Any, Any]:
        async with backend.transactional() as tx:
            # The full migration sequence seeds provider rows (for example the
            # deepseek-direct pair from 0037) before the test inserts anything,
            # so health is asserted relative to that baseline, not as absolute
            # counts — the contract is "exactly one row added, and it is priced".
            baseline = await repo.health_read(tx)
            await repo.upsert_model(tx, MODEL)
            for index, band in enumerate(PRICE_BANDS):
                for pricing_model in PRICING_MODELS:
                    await repo.upsert_price(
                        tx,
                        PriceBand(
                            provider=MODEL.provider,
                            model_id=MODEL.model_id,
                            pricing_model=pricing_model,
                            band=band,
                            price_in=1.0 + index,
                            price_out=None if pricing_model == "unknown" else 2.0 + index,
                        ),
                    )
            await repo.record_field_obs(
                tx,
                FieldObservation(
                    provider=MODEL.provider,
                    model_id=MODEL.model_id,
                    field="context_window",
                    value="200000",
                    source="catalog",
                    fetched_at="2026-10-01T09:00:00+00:00",
                ),
            )
            await repo.upsert_benchmark(
                tx,
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                benchmark="arena_score",
                score=1300.5,
                source="arena",
                fetched_at="2026-10-01T00:00:00+00:00",
            )
            model = await repo.get_model(tx, MODEL.provider, MODEL.model_id)
            merged = await repo.merge_fields(tx, MODEL.provider, MODEL.model_id)
            snapshot = await repo.export_snapshot(tx)
            health = await repo.health_read(tx)
        return model, merged, snapshot, health, baseline

    model, merged, snapshot, health, baseline = run(scenario())

    assert model is not None and model.context_window == 128000
    assert merged is not None and merged.context_window == 200000
    expected_prices = {(pricing_model, band) for pricing_model in PRICING_MODELS for band in PRICE_BANDS}
    exported = {(p["pricing_model"], p["band"]) for p in snapshot["prices"]}
    assert exported == expected_prices
    assert [(b["model_id"], b["benchmark"], b["score"]) for b in snapshot["benchmarks"]] == [
        (MODEL.model_id, "arena_score", "1300.5")
    ]
    assert health.model_count == baseline.model_count + 1
    assert health.priced_count == baseline.priced_count + 1


@_live()
def test_live_postgres_digest_tracks_benchmarks_and_bands(live_registry: Any) -> None:
    """A digest change is caused by the new fields, not by row noise."""
    repo = live_registry.repo
    backend = live_registry.backend
    run = live_registry.run

    async def scenario() -> tuple[str, str, str, str]:
        async with backend.transactional() as tx:
            await repo.upsert_model(tx, MODEL)
            baseline = await repo.snapshot_digest(tx)
            await repo.upsert_price(
                tx,
                PriceBand(
                    provider=MODEL.provider,
                    model_id=MODEL.model_id,
                    pricing_model="payg",
                    band="peak",
                    price_in=9.0,
                ),
            )
            after_band = await repo.snapshot_digest(tx)
            await repo.upsert_benchmark(
                tx,
                provider=MODEL.provider,
                model_id=MODEL.model_id,
                benchmark="arena_score",
                score=1200,
                source="arena",
                fetched_at="2026-10-01T00:00:00+00:00",
            )
            after_benchmark = await repo.snapshot_digest(tx)
            repeat = await repo.snapshot_digest(tx)
        return baseline, after_band, after_benchmark, repeat

    baseline, after_band, after_benchmark, repeat = run(scenario())

    assert len({baseline, after_band, after_benchmark}) == 3
    assert repeat == after_benchmark


@_live()
def test_live_postgres_curated_routing_waits_for_an_open_writer(live_registry: Any) -> None:
    """A reader blocks until the replacement commits, then sees the new version.

    The writer allocates its version and holds the table lock inside an open
    transaction; a second connection attempts the read. The read must not
    return while the writer is still open, and must return the committed
    version once the writer commits.
    """
    repo = live_registry.repo
    backend = live_registry.backend
    run = live_registry.run

    async def scenario() -> tuple[CuratedRouting, CuratedRouting, CuratedRouting | None, bool]:
        async with backend.transactional() as tx:
            first = await repo.curated_routing_replace(tx, rules=[{"task_type": "code"}], note="initial")

        writer_open = asyncio.Event()
        release_writer = asyncio.Event()
        read_done = asyncio.Event()

        async def writer() -> CuratedRouting:
            async with backend.transactional() as wtx:
                replaced = await repo.curated_routing_replace(wtx, rules=[{"task_type": "chat"}], note="adjusted")
                writer_open.set()
                await asyncio.wait_for(release_writer.wait(), timeout=10)
                return replaced

        async def reader() -> CuratedRouting | None:
            async with backend.transactional() as rtx:
                observed = await repo.curated_routing_get(rtx)
                read_done.set()
                return observed

        writer_task = asyncio.create_task(writer())
        await asyncio.wait_for(writer_open.wait(), timeout=10)
        await asyncio.sleep(0.2)
        reader_task = asyncio.create_task(reader())
        try:
            await asyncio.sleep(0.5)
            blocked = not read_done.is_set()
        finally:
            release_writer.set()
        second = await asyncio.wait_for(writer_task, timeout=10)
        observed = await asyncio.wait_for(reader_task, timeout=10)
        return first, second, observed, blocked

    first, second, observed, blocked = run(scenario(), timeout=60)

    assert blocked, "the reader observed the curated layer while a writer held it"
    assert first.version == 1 and second.version == 2
    assert observed is not None
    assert observed.version == 2
    assert observed.rules == ({"task_type": "chat"},)


@_live()
def test_live_postgres_curated_routing_versions_stay_unique_under_contention(live_registry: Any) -> None:
    """Concurrent replacements each allocate a distinct version."""
    repo = live_registry.repo
    backend = live_registry.backend
    run = live_registry.run

    async def scenario() -> tuple[list[int], CuratedRouting | None]:
        started = asyncio.Barrier(4)

        async def replace(index: int) -> int:
            async with started, backend.transactional() as tx:
                routing = await repo.curated_routing_replace(tx, rules=[{"task_type": f"t{index}"}])
                return routing.version

        versions = await asyncio.gather(*(replace(index) for index in range(4)))
        async with backend.transactional() as tx:
            latest = await repo.curated_routing_get(tx)
        return versions, latest

    versions, latest = run(scenario(), timeout=60)
    assert sorted(versions) == [1, 2, 3, 4]
    assert latest is not None and latest.version == 4


# ── 10. dialect parity for the phase-2 schema repair (0074) ─────────────────

_REPO_ROOT = Path(__file__).resolve().parents[2]
_MIGRATION_0074 = "0074_model_registry_phase2_schema_repair.sql"
_DIALECTS = ("migrations", "migrations_oracle", "migrations_db2")


def _repair_sql(dialect: str) -> str:
    return (_REPO_ROOT / "mnemos" / "db_migrations" / dialect / _MIGRATION_0074).read_text()


def _repair_columns(sql: str, table: str) -> set[str]:
    """Column names declared by one ``CREATE TABLE`` in a repair file."""
    match = re.search(
        rf"create table(?:\s+if not exists)?\s+{table}\s*\((.*?)\n\s*\)",
        sql,
        flags=re.IGNORECASE | re.DOTALL,
    )
    assert match is not None, f"could not locate CREATE TABLE {table}"
    found: set[str] = set()
    for line in match.group(1).splitlines():
        head = re.match(r"\s*([a-z_][a-z0-9_]*)\s+[a-z]", line, flags=re.IGNORECASE)
        if head is None:
            continue
        if head.group(1).lower() in {"constraint", "check", "primary", "unique", "foreign"}:
            continue
        found.add(head.group(1).lower())
    return found


def test_phase2_repair_migration_exists_for_every_dialect() -> None:
    """Every dialect that ships 0073 also ships the 0074 repair.

    The repair is one file per dialect instead of one translated at runtime, so
    a dialect missing the file would leave the phase-2 tables absent there.
    This asserts presence and additive shape only — Db2 and Oracle execution
    needs a live server and is not covered here.
    """
    required_tables = (
        "model_prices",
        "model_registry_field_obs",
        "model_benchmarks",
        "curated_routing",
        "model_registry_health",
    )
    for dialect in _DIALECTS:
        sql = _repair_sql(dialect).lower()
        assert "alias_of" in sql, f"{dialect} 0074 does not add the alias column"
        flat = re.sub(r"\s+", " ", sql)
        for table in required_tables:
            assert (
                f"create table {table}" in flat or f"create table if not exists {table}" in flat
            ), f"{dialect} 0074 does not create {table}"
        for forbidden in ("drop table", "truncate table", "delete from"):
            assert forbidden not in flat, f"{dialect} 0074 must stay additive ({forbidden})"


@pytest.mark.parametrize(
    "table",
    ("model_prices", "model_benchmarks", "curated_routing", "model_registry_health"),
)
def test_phase2_repair_dialects_declare_the_same_columns(table: str) -> None:
    """Oracle and Db2 repair files carry the Postgres column set for each table."""
    postgres = _repair_columns(_repair_sql("migrations"), table)
    assert postgres, f"no columns parsed for {table} in the Postgres repair"
    for dialect in _DIALECTS[1:]:
        other = _repair_columns(_repair_sql(dialect), table)
        assert other == postgres, f"{dialect} {table} differs from postgres: {sorted(postgres ^ other)}"
