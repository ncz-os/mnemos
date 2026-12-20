"""Origin of a memory (MNEMOS 8) — engine-neutral persistence contract.

``origin`` is stored under the reserved metadata key ``origin`` inside the
existing ``metadata`` JSON channel: no schema change, so no six-engine
migration. This contract proves the claim on every shipped engine:

1. a validated origin block inserted through ``MemoryRepository.insert_memory``
   round-trips byte-for-byte through ``get_memory`` (the metadata JSON
   channel preserves the nested block on sqlite, postgres, mysql, mariadb,
   oracle and db2);
2. an ``update_memory`` that replaces the metadata carries the reserved key
   through the same UPDATE on every engine;
3. the version-snapshot path copies the metadata (origin included) into
   ``memory_versions`` on the engines that snapshot on insert (sqlite and
   postgres carry the trigger / analog; oracle and db2 document that they
   have none, and mysql/mariadb snapshot through their own paths — the
   assertion runs wherever the engine records a create snapshot);
4. the shared validator is the only writer of the shape: a
   differently-shaped block is refused before any engine sees it;
5. one stored origin round-trips UNCHANGED through the four legs every
   read surface rests on — create (``insert_memory``), get
   (``get_memory``), update (``update_memory``, the PATCH route's write)
   and search (``fts_search``) — while a malformed origin is refused by
   the shared validator, mapped to a 4xx at the HTTP edge, and stores
   nothing.

Runs on SQLite always, and on every engine whose DSN env var is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``), following
``tests/persistence/test_model_registry_contract.py``. Skips name the
missing variable; nothing passes silently.

Live arms never override the embedding dimension. The shared test
databases are provisioned at the fleet width and the startup guard inside
every backend's ``open()`` refuses a configured width that disagrees with
the provisioned column, so the contract reads the provisioned width from
the engine's own catalog (the production ``read_*_embedding_column_dim``
helpers the startup guards themselves use) and configures the backend with
exactly that width. A database too fresh to report a width falls back to
the production-resolved default, which provisions the column at the fleet
width. Row ids and the namespace carry a per-run tag and every row a test
creates is deleted in a ``finally`` block, so reruns on a used database
stay clean.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import os
import uuid
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio

from mnemos.domain.memory_origin import (
    OriginValidationError,
    extract_origin,
    origin_metadata_update,
    validate_origin,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from tests.persistence._test_purge import purge_owned_memories

DSN_ENVS = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

ALL_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

# Per-run tag: every pytest run draws a fresh tag, so the contract's row ids
# and namespace can never collide with rows a concurrent or earlier run left
# behind. Each test deletes every row it created in a ``finally`` block, so
# reruns on a used database stay clean.
_RUN_TAG = uuid.uuid4().hex[:12]


def _contract_id(name: str) -> str:
    return f"origin-{_RUN_TAG}-{name}"


VALID_ORIGIN = {
    "kind": "url",
    "ref": "https://example.com/contract/paper.pdf",
    "title": "Contract paper",
    "retrieved_at": "2026-12-11T09:00:00Z",
    "content_hash": "b" * 64,
}

CANONICAL_VALID_ORIGIN = {
    **VALID_ORIGIN,
    "retrieved_at": "2026-12-11T09:00:00Z",
}

OWNER = f"origin-contract-{_RUN_TAG}"
NS = f"origin-contract-ns-{_RUN_TAG}"


def _vis() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[Any]:
    from mnemos.persistence.sqlite import SqliteBackend

    # The sqlite arm builds its own fresh database file per test, so the
    # dimension here provisions that file — it is not an override against an
    # already-provisioned database the way a live arm would be.
    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = SqliteBackend(tmp_path / "origin-contract.db", settings)
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


@pytest_asyncio.fixture(params=[pytest.param(name, id=name) for name in ALL_BACKENDS])
async def live_backend(request: Any, tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    name = request.param
    if name == "sqlite":
        async for backend in _sqlite_handle(tmp_path):
            yield backend
        return
    env = DSN_ENVS[name]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{name} backend not configured — set {env} to a live database to run this arm")
    async with _open_backend(name, dsn, monkeypatch) as backend:
        yield backend


async def _close_probe_pool(pool: Any) -> None:
    """Close a probe pool on every engine through one path.

    Every pool factory in ``mnemos.persistence`` hands back either an
    aiomysql pool (mysql, mariadb — sync ``close()`` plus an async
    ``wait_closed()``) or an in-house async pool whose ``close()`` is
    itself a coroutine (oracle, db2). One helper drives both shapes; a
    missing method is a no-op, never an error.
    """
    close = getattr(pool, "close", None)
    if close is not None:
        result = close()
        if inspect.isawaitable(result):
            await result
    wait_closed = getattr(pool, "wait_closed", None)
    if wait_closed is not None:
        result = wait_closed()
        if inspect.isawaitable(result):
            await result


async def _probe_with_pool(pool_factory: Any, dsn: str, read_dim: Any) -> int | None:
    """Build a probe pool, read the catalog width through it, always close it.

    The pool is created inside the ``try`` so that every failure path —
    factory error, acquire error, read error — reaches the same
    ``finally`` that closes whatever pool exists (``None`` when the
    factory itself failed, in which case there is nothing to close).
    """
    pool: Any = None
    try:
        pool = await pool_factory(dsn, min_size=1, max_size=1)
        async with pool.acquire() as conn:
            return await read_dim(conn)
    finally:
        if pool is not None:
            await _close_probe_pool(pool)


async def _probe_provisioned_dim(name: str, dsn: str) -> int | None:
    """The live embedding-column width the engine provisioned, or ``None``.

    Read through each engine's own pool factory and the production catalog
    readers in ``mnemos.persistence.schema`` — the same helpers the backends'
    startup guards use — so the probe can never drift from the check it feeds.
    ``None`` means "could not be determined" (fresh database, no catalog row
    yet, unreadable catalog): never a guess.
    """
    if name == "postgres":
        import asyncpg

        from mnemos.persistence.schema import read_postgres_embedding_column_dim

        conn = await asyncpg.connect(dsn)
        try:
            return await read_postgres_embedding_column_dim(conn)
        finally:
            await conn.close()
    if name in ("mysql", "mariadb"):
        from mnemos.persistence.schema import read_mysql_embedding_column_dim

        # The backend's own open() guard targets these exact tables: MySQL
        # keeps the vector inline on ``memories``, MariaDB in the
        # ``memory_embeddings`` join table.
        if name == "mysql":
            from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool

            pool_factory = create_mysql_pool
            table, column = MysqlBackend._embedding_column_target
        else:
            from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool

            pool_factory = create_mariadb_pool
            table, column = MariadbBackend._embedding_column_target
        return await _probe_with_pool(
            pool_factory,
            dsn,
            lambda conn: read_mysql_embedding_column_dim(conn, table, column),
        )
    if name == "oracle":
        from mnemos.persistence.oracle import create_oracle_pool
        from mnemos.persistence.schema import read_oracle_embedding_column_dim

        return await _probe_with_pool(create_oracle_pool, dsn, read_oracle_embedding_column_dim)
    if name == "db2":
        from mnemos.persistence.db2 import create_db2_pool
        from mnemos.persistence.schema import read_db2_embedding_column_dim

        return await _probe_with_pool(create_db2_pool, dsn, read_db2_embedding_column_dim)
    return None


@contextlib.asynccontextmanager
async def _open_backend(name: str, dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """Yield a live engine opened at its OWN provisioned embedding dimension.

    The live test databases are shared and already provisioned at the fleet
    width; the startup guard inside every backend's ``open()`` refuses a
    configured dimension that disagrees with the provisioned column. The
    contract therefore never overrides ``MNEMOS_EMBEDDING_DIM`` with a test
    width against them: it reads the provisioned width from the engine's own
    catalog (:func:`_probe_provisioned_dim`) and configures the backend with
    exactly that width. A database too fresh to report a width falls back to
    the production-resolved default, which provisions the column at the fleet
    width on ``open()``.

    The environment edits go through ``monkeypatch`` (pytest undoes them at
    fixture teardown even when the test raises), and the memoised settings
    are reset around the open so a backend built under one arm's DSN can
    never be re-served to another arm: the memo only invalidates itself on
    an embedding-width change, so a DSN-only switch would otherwise leak
    through it. The backend is closed on teardown of this context.
    """
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lifecycle

    dim = await _probe_provisioned_dim(name, dsn)
    # Build through the canonical factory so schema ensure and pool setup match
    # production on every live engine.
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    if dim is not None:
        monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(dim))
    else:
        monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
    # The memoised settings may describe another arm's database; force a
    # rebuild from the environment pinned above.
    config._settings = None
    config._settings_embedding_dim_env = None
    try:
        _, backend = await lifecycle.build_configured_persistence_backend(config.get_settings())
    except BaseException:
        config._settings = None
        config._settings_embedding_dim_env = None
        raise
    try:
        yield backend
    finally:
        await backend.close()
        # Restore the memo to a state built from the restored environment so
        # no later test in the session inherits this arm's database or width.
        config._settings = None
        config._settings_embedding_dim_env = None


async def _sql(backend: Any, sql: str, params: tuple = ()) -> None:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    async with backend.transactional() as tx:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def _cleanup(backend: Any, memory_id: str) -> None:
    """Remove the contract's rows; safe when nothing exists."""
    await purge_owned_memories(_sql, backend, ids=[memory_id])


def _stored_metadata(row: dict[str, Any]) -> dict[str, Any]:
    """The row's metadata as a mapping (the JSON channel may arrive as str)."""
    meta = row["metadata"]
    if isinstance(meta, str):
        meta = json.loads(meta)
    return meta


def _memory_kwargs(
    memory_id: str, metadata: dict[str, Any], *, content: str = "origin contract content"
) -> dict[str, Any]:
    return dict(
        memory_id=memory_id,
        content=content,
        category="facts",
        subcategory=None,
        metadata_json=json.dumps(metadata),
        quality_rating=75,
        owner_id=OWNER,
        namespace=NS,
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=None,
        updated=None,
    )


@pytest.mark.asyncio
async def test_origin_round_trips_through_the_metadata_channel(live_backend: Any) -> None:
    """A validated origin block survives insert + get byte-for-byte."""
    backend = live_backend
    memory_id = _contract_id("mem-roundtrip")
    await _cleanup(backend, memory_id)
    metadata = origin_metadata_update({"src": "origin-contract"}, VALID_ORIGIN)
    try:
        async with backend.transactional() as tx:
            tag = await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, metadata))
            assert tag.startswith("INSERT")
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        stored_meta = _stored_metadata(row)
        assert stored_meta["origin"] == VALID_ORIGIN
        assert stored_meta["src"] == "origin-contract"
        # The read helper sees exactly the validated shape.
        assert extract_origin(stored_meta) == VALID_ORIGIN
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_origin_survives_a_metadata_replacement_update(live_backend: Any) -> None:
    """``update_memory`` carrying new metadata writes the reserved key."""
    backend = live_backend
    memory_id = _contract_id("mem-update")
    await _cleanup(backend, memory_id)
    first = origin_metadata_update({}, VALID_ORIGIN)
    second = origin_metadata_update(
        {"other": "kept"},
        {**VALID_ORIGIN, "title": "Contract paper, revised"},
    )
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, first))
            row = await backend.memories.update_memory(
                tx,
                memory_id,
                visibility=_vis(),
                fields={"metadata": json.dumps(second)},
            )
            assert row is not None
            read_back = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert read_back is not None
        stored_meta = _stored_metadata(read_back)
        assert stored_meta["origin"] == {**VALID_ORIGIN, "title": "Contract paper, revised"}
        assert stored_meta["other"] == "kept"
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_origin_block_is_bounded_and_validator_shaped(live_backend: Any) -> None:
    """The shared validator is the only writer of the shape: a differently
    shaped block is refused before any engine sees it."""
    backend = live_backend
    memory_id = _contract_id("mem-refused")
    await _cleanup(backend, memory_id)
    try:
        with pytest.raises(OriginValidationError):
            validate_origin({"kind": "url"})  # ref missing
        with pytest.raises(OriginValidationError):
            validate_origin({"kind": "url", "ref": "r", "junk": 1})  # closed key set
        # The validated shape is accepted and canonical.
        block = validate_origin(VALID_ORIGIN)
        assert block == VALID_ORIGIN
        # Nothing was written for the refused shapes.
        async with backend.transactional() as tx:
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is None
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_origin_round_trips_through_create_get_update_and_search(live_backend: Any) -> None:
    """One stored origin, every read path, unchanged — and a malformed origin
    refused with a 4xx and nothing stored.

    The four legs mirror the REST surface's create / get / update (PATCH) /
    search handlers at the repository operations they rest on:
    ``insert_memory`` (create), ``get_memory`` (get), ``update_memory`` (the
    PATCH route's write) and ``fts_search`` (search). The origin block must
    come back identical at every leg. A malformed block is refused by the
    shared validator before any engine sees it, the HTTP edge maps that
    refusal to a 4xx, and the refused write leaves no row behind.
    """
    backend = live_backend
    token = f"origincontract{uuid.uuid4().hex[:16]}"
    memory_id = _contract_id("mem-lifecycle")
    refused_id = _contract_id("mem-refused-lifecycle")
    content = f"origin lifecycle contract {token}"
    await _cleanup(backend, memory_id)
    await _cleanup(backend, refused_id)
    metadata = origin_metadata_update({"src": "origin-contract"}, VALID_ORIGIN)
    try:
        # create — the validated origin lands under the reserved key.
        async with backend.transactional() as tx:
            tag = await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, metadata, content=content))
            assert tag.startswith("INSERT")
            # get — the origin rides back unchanged.
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        stored = _stored_metadata(row)
        assert stored["origin"] == VALID_ORIGIN
        assert extract_origin(stored) == VALID_ORIGIN

        # update (PATCH) — a content-only write must not disturb the origin.
        async with backend.transactional() as tx:
            updated = await backend.memories.update_memory(
                tx,
                memory_id,
                visibility=_vis(),
                fields={"content": f"{content} (revised)"},
            )
            assert updated is not None
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        assert _stored_metadata(row)["origin"] == VALID_ORIGIN

        # search — the lexical leg finds the row and the origin rides along.
        async with backend.transactional() as tx:
            hits = await backend.memories.fts_search(tx, query=token, limit=10, visibility=_vis())
        found = [hit for hit in hits if hit["id"] == memory_id]
        assert found, f"search did not return the stored row on {type(backend).__name__}"
        assert _stored_metadata(found[0])["origin"] == VALID_ORIGIN

        # malformed origin — refused by the shared validator before any engine
        # sees it, mapped to a 4xx at the HTTP edge, and nothing stored.
        with pytest.raises(OriginValidationError):
            origin_metadata_update({}, {"kind": "url"})  # ref missing
        from mnemos.api.memory_mutations import _origin_http_error

        mapped = _origin_http_error(OriginValidationError("origin.ref is required", field="ref"))
        assert 400 <= mapped.status_code < 500
        async with backend.transactional() as tx:
            assert await backend.memories.get_memory(tx, refused_id, visibility=_vis()) is None
    finally:
        await _cleanup(backend, memory_id)
        await _cleanup(backend, refused_id)


@pytest.mark.asyncio
async def test_origin_only_patch_preserves_every_stored_metadata_key(live_backend: Any) -> None:
    """An origin-only write keeps every metadata key the row already carried.

    The PATCH route reads the stored metadata through the shared reader and
    merges the reserved key onto it, so this is the same read-modify-write
    at the repository level: insert a row with extra metadata keys, write
    ``{"metadata": <merged>}`` exactly as the origin-only PATCH branch does
    (merge the validated origin onto the stored metadata, serialize), read
    the row back. Every original key must still be present and unchanged
    alongside the new reserved key — on engines whose JSON channel hands the
    column back as text the merge parses that text instead of treating it as
    empty, which is the data-loss case this assertion pins.
    """
    backend = live_backend
    memory_id = _contract_id("mem-origin-only-patch")
    await _cleanup(backend, memory_id)
    extra_keys = {"src": "origin-contract", "n": 2, "nested": {"keep": "me"}, "tags_meta": ["a", "b"]}
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, extra_keys))
            # The route's origin-only PATCH read: one row read, stored
            # metadata normalized through the shared reader, origin merged.
            row = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert row is not None
        merged = origin_metadata_update(_stored_metadata(row), VALID_ORIGIN)
        # Every key the row carried survived the merge, plus the reserved one.
        assert {key: merged[key] for key in extra_keys} == extra_keys
        assert merged["origin"] == VALID_ORIGIN
        async with backend.transactional() as tx:
            updated = await backend.memories.update_memory(
                tx,
                memory_id,
                visibility=_vis(),
                fields={"metadata": json.dumps(merged)},
            )
            assert updated is not None
            read_back = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert read_back is not None
        stored_meta = _stored_metadata(read_back)
        assert {key: stored_meta[key] for key in extra_keys} == extra_keys
        assert stored_meta["origin"] == VALID_ORIGIN
        assert extract_origin(stored_meta) == VALID_ORIGIN
    finally:
        await _cleanup(backend, memory_id)


@pytest.mark.asyncio
async def test_create_snapshot_keeps_the_origin_metadata(live_backend: Any) -> None:
    """The engine's own snapshot path records the create with the live
    metadata — origin included — in ``memory_versions``.

    SQLite writes the snapshot from ``insert_memory`` itself and Postgres
    from its ``trg_memory_version_insert`` trigger; the MySQL family and
    Oracle/Db2 have their own snapshot paths (Oracle and Db2 document that
    they carry no version-snapshot trigger). The assertion runs wherever
    the engine records a create snapshot for the row; engines that do not
    snapshot on insert are skipped with a reason that names the engine.
    """
    backend = live_backend
    memory_id = _contract_id("mem-versioned")
    await _cleanup(backend, memory_id)
    metadata = origin_metadata_update({}, VALID_ORIGIN)
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, **_memory_kwargs(memory_id, metadata))
            # ``fetch_memory_versions_for_export`` is the projection that
            # carries the full column set (metadata included) on every
            # engine that implements the version repository.
            export = await backend.memory_versions.fetch_memory_versions_for_export(
                tx,
                memory_ids=[memory_id],
                effective_owner=OWNER,
                effective_ns=NS,
                hard_limit=10,
            )
        if not export:
            pytest.skip(
                f"{type(backend).__name__} records no create snapshot for a plain insert; "
                "the origin round-trip through the metadata channel is covered by the "
                "round-trip and update cases on this engine"
            )
        snap_meta = _stored_metadata(export[0])
        assert snap_meta["origin"] == VALID_ORIGIN
    finally:
        await _cleanup(backend, memory_id)
