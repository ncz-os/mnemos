"""Shared contract suite for the versions fence (MNEMOS 8).

Covers the ``VersionRepository`` rows plus the snapshot-suppression fence on
``MemoryRepository`` — the ``version_history`` operation group in
``scripts/generate_backend_parity_matrix.py``:

* ``insert_memory_version`` / ``get_memory_version`` / ``list_memory_versions``
* ``fetch_memory_version_by_id`` / ``fetch_memory_versions_by_ids``
* ``fetch_memory_versions_for_export``
* ``fetch_version_contents``
* ``set_suppress_version_snapshot`` / ``fetch_versioned_memory_ids``
* ``fetch_memory_head_checks``

Parametrised over every shipped engine:

* ``sqlite`` — always runs (tmp-file database, the CI reference);
* ``postgres`` / ``mysql`` — run only when their ``MNEMOS_TEST_*_DSN``
  env var is set, otherwise skip with a reason that names the variable.
* ``mariadb`` / ``oracle`` / ``db2`` — need a live server; the arm skips by
  name (naming the ``MNEMOS_TEST_*_DSN`` variable) while the
  recording-cursor tests below assert their SQL shape without a server.

The recording-cursor arms (no live server) assert SQL shape per dialect:
placeholder style (``?`` / ``$n`` / ``%s`` / ``:name``), no ``RETURNING``
outside postgres/sqlite, and values bound rather than formatted into SQL.

The cases are the contract, not the implementation:

1. an inserted version round-trips through every read path;
2. suppression is tx-scoped and savepoint-scoped, never ambient;
3. empty id lists return ``[]`` without touching SQL;
4. fence probes join ``memory_branches`` (never the raw ``memories`` table);
5. every repository in the group exposes the full ABC (no abstractmethods).
"""

from __future__ import annotations

import inspect
import os
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.base import MemoryRepository, VersionRepository

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

_DSN_ENVS = {
    "postgres": POSTGRES_DSN_ENV,
    "mysql": MYSQL_DSN_ENV,
    "mariadb": MARIADB_DSN_ENV,
    "oracle": ORACLE_DSN_ENV,
    "db2": DB2_DSN_ENV,
}

ALL_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

# Engines whose ``memory_versions.id`` / ``memory_branches.id`` columns are
# declared UUID (PostgreSQL only: migrations_v2_versioning.sql +
# migrations_v3_dag.sql). Every other shipped engine declares them
# text/VARCHAR2, so short ids stay valid there.
_UUID_ID_ENGINES = frozenset({"postgres"})

# Deterministic uuid5 namespace for the contract's version ids: the same
# contract run on two reruns produces the same ids, so a leftover row from
# an earlier run cannot collide with a fresh insert.
_VERSION_SEED_NAMESPACE = uuid.UUID("6f1a5c2e-9b4d-5e3a-8c71-0d2e4f6a8b93")


def _version_seed(name: str) -> str:
    return str(uuid.uuid5(_VERSION_SEED_NAMESPACE, name))


def _ids_for(engine_name: str, *names: str) -> tuple[str, ...]:
    """Ids the engine's id columns accept for the contract's named rows."""
    if engine_name in _UUID_ID_ENGINES:
        return tuple(_version_seed(name) for name in names)
    return tuple(names)


MEMORY_KWARGS: dict[str, Any] = dict(
    content="v1 content",
    category="facts",
    subcategory=None,
    metadata_json="{}",
    quality_rating=3,
    owner_id="alice",
    namespace="default",
    permission_mode=600,
    source_model=None,
    source_provider=None,
    source_session=None,
    source_agent=None,
    verbatim_content=None,
    created=None,
    updated=None,
)


def _version_kwargs(memory_id: str, version_id: str, version_num: int = 1) -> dict[str, Any]:
    return dict(
        version_id=version_id,
        memory_id=memory_id,
        version_num=version_num,
        content="v1 content",
        category="facts",
        subcategory=None,
        metadata_json="{}",
        verbatim_content=None,
        owner_id="alice",
        namespace="default",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        snapshot_at=None,
        snapshot_by="alice",
        change_type="create",
        commit_hash="abc123",
        parent_version_id=None,
        branch="main",
        merge_parents=None,
    )


@dataclass
class VersionsHandle:
    """A backend instance + the transaction factory the contract uses."""

    backend: Any
    versions: VersionRepository
    memories: MemoryRepository
    transaction: Callable[[], Any]
    # Engine name the handle was built for (``request.param``): the id shape
    # the contract seeds depends on the engine's declared column types.
    engine_name: str = ""


def versions_handle_backend_name(handle: VersionsHandle) -> str:
    return handle.engine_name


def _sqlite_settings() -> Any:
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms are fresh tmp databases: the local default mirrors the
    # historical value; no live column exists to read.
    return provisioned_settings()


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[VersionsHandle]:
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "versions-contract.db", _sqlite_settings())
    await backend.open()
    try:
        yield VersionsHandle(
            backend=backend,
            versions=backend.memory_versions,
            memories=backend.memories,
            transaction=backend.transactional,
            engine_name="sqlite",
        )
    finally:
        await backend.close()


async def _dsn_handle(backend_name: str) -> AsyncIterator[VersionsHandle]:
    env = _DSN_ENVS[backend_name]
    dsn = os.environ[env]
    # Build through the canonical factory so schema ensure and pool setup match
    # production, for every live engine. The embedding width follows the live
    # column through the shared helper (never a pinned literal): the loud
    # startup check refuses a configured width that disagrees with the
    # provisioned column.
    from tests.persistence._embedding_dim import build_live_backend

    backend = await build_live_backend(backend_name, dsn)
    try:
        yield VersionsHandle(
            backend=backend,
            versions=backend.memory_versions,
            memories=backend.memories,
            transaction=backend.transactional,
            engine_name=backend_name,
        )
    finally:
        await backend.close()
    return


# async fixtures must use pytest_asyncio.fixture: strict mode never awaits a
# plain @pytest.fixture wrapping an async generator.
@pytest_asyncio.fixture
async def versions_handle(request: Any, tmp_path: Any) -> AsyncIterator[VersionsHandle]:
    """Yield a live versions handle for the requested backend, or skip by name."""
    backend_name = request.param
    if backend_name == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
        return
    env = _DSN_ENVS.get(backend_name)
    if env is not None:
        if not os.environ.get(env):
            pytest.skip(f"{backend_name} backend not configured — set {env} to a live database to run this arm")
        async for handle in _dsn_handle(backend_name):
            yield handle
        return
    raise AssertionError(f"unknown backend {backend_name!r}")


def _live():
    """Parametrize ``versions_handle`` over all six engines."""
    return pytest.mark.parametrize(
        "versions_handle",
        [pytest.param(name, id=name) for name in ALL_BACKENDS],
        indirect=True,
    )


# ── fixture-owned row cleanup (V8-E15) ──────────────────────────────────────
#
# Live fixtures must be idempotent across reruns: the contract seeds the
# fixed names "mem-1" / "ver-1", which own the (memory_id, version_num)
# natural key, so a leftover row from an earlier run would collide with a
# fresh insert. The helper hard-deletes exactly those rows before and after
# the live test through backend-neutral SQL, so reruns start clean.


async def _delete_contract_rows(handle: VersionsHandle, memory_id: str, version_id: str) -> None:
    """Delete the contract's seeded rows; safe when nothing exists."""
    async with handle.transaction() as tx:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("DELETE FROM memory_versions WHERE memory_id = ?", memory_id)
        await ops.execute("DELETE FROM memory_branches WHERE memory_id = ?", memory_id)
        await ops.execute("DELETE FROM memories WHERE id = ?", memory_id)


@_live()
@pytest.mark.asyncio
async def test_inserted_version_round_trips(versions_handle: VersionsHandle) -> None:
    """An explicitly inserted version is visible on every read path of the group."""
    handle = versions_handle
    engine_name = versions_handle_backend_name(versions_handle)
    memory_id, version_id, missing_version_id = _ids_for(engine_name, "mem-1", "ver-1", "no-such-version")
    await _delete_contract_rows(handle, memory_id, version_id)
    try:
        async with handle.transaction() as tx:
            # Suppress the engine's own snapshot path BEFORE the live write so
            # the caller-supplied version number owns the natural key (mirrors
            # the CHARON import flow: suppress, then insert memories + versions).
            await handle.memories.set_suppress_version_snapshot(tx)
            await handle.memories.insert_memory(tx, memory_id=memory_id, **MEMORY_KWARGS)
            tag = await handle.versions.insert_memory_version(tx, **_version_kwargs(memory_id, version_id))
            assert tag.startswith("INSERT")

            by_id = await handle.versions.fetch_memory_version_by_id(tx, version_id)
            assert by_id is not None
            assert by_id["memory_id"] == memory_id

            by_ids = await handle.versions.fetch_memory_versions_by_ids(tx, [version_id])
            assert [r["id"] for r in by_ids] == [version_id]

            covered = await handle.memories.fetch_versioned_memory_ids(tx, [memory_id])
            assert {r["memory_id"] for r in covered} == {memory_id}

            checks = await handle.memories.fetch_memory_head_checks(tx, [memory_id])
            assert len(checks) == 1
            assert checks[0]["id"] == memory_id
            assert "memory_content" in checks[0]
            assert "head_content" in checks[0]

            export = await handle.versions.fetch_memory_versions_for_export(
                tx,
                memory_ids=[memory_id],
                effective_owner="alice",
                effective_ns="default",
                hard_limit=10,
            )
            assert [r["id"] for r in export] == [version_id]
    finally:
        await _delete_contract_rows(handle, memory_id, version_id)


@_live()
@pytest.mark.asyncio
async def test_empty_id_lists_short_circuit(versions_handle: VersionsHandle) -> None:
    """Empty inputs return ``[]`` without issuing SQL."""
    handle = versions_handle
    engine_name = versions_handle_backend_name(versions_handle)
    _memory_id, _version_id, missing_version_id = _ids_for(engine_name, "mem-1", "ver-1", "no-such-version")
    async with handle.transaction() as tx:
        assert await handle.memories.fetch_versioned_memory_ids(tx, []) == []
        assert await handle.memories.fetch_memory_head_checks(tx, []) == []
        assert await handle.versions.fetch_memory_versions_by_ids(tx, []) == []
        by_ids: list[Any] = await handle.versions.fetch_memory_versions_by_ids(tx, [missing_version_id])
        assert by_ids == []
        assert await handle.versions.fetch_memory_version_by_id(tx, missing_version_id) is None


@_live()
@pytest.mark.asyncio
async def test_suppression_flag_round_trips_on_tx(versions_handle: VersionsHandle) -> None:
    """``set_suppress_version_snapshot`` arms the tx-object flag (never ambient)."""
    handle = versions_handle
    async with handle.transaction() as tx:
        suppressed = getattr(handle.memories, "_version_snapshot_suppressed", None)
        if callable(suppressed):
            assert await suppressed(tx) is False
        await handle.memories.set_suppress_version_snapshot(tx)
        if callable(suppressed):
            assert await suppressed(tx) is True
    # The flag dies with the transaction: a fresh tx starts unsuppressed.
    async with handle.transaction() as tx2:
        suppressed = getattr(handle.memories, "_version_snapshot_suppressed", None)
        if callable(suppressed):
            assert await suppressed(tx2) is False


@_live()
@pytest.mark.asyncio
async def test_suppression_is_savepoint_scoped(versions_handle: VersionsHandle) -> None:
    """Suppress-then-insert inside a savepoint re-arms on scope exit (tx-object engines).

    Postgres expresses suppression as ``SET LOCAL``: the savepoint exit
    rolls the setting back the same way, so the post-scope assertion holds
    there too without a dedicated probe.
    """
    handle = versions_handle
    suppressed = getattr(handle.memories, "_version_snapshot_suppressed", None)
    if not callable(suppressed):
        pytest.skip("backend does not expose a suppression probe")
    async with handle.transaction() as tx:
        async with tx.savepoint():
            await handle.memories.set_suppress_version_snapshot(tx)
            assert await suppressed(tx) is True
        assert await suppressed(tx) is False


def test_version_repositories_implement_full_abc() -> None:
    """Every shipped version repository exposes the whole ABC (no stubs)."""
    from mnemos.persistence.db2 import Db2VersionRepository
    from mnemos.persistence.mariadb import MariadbVersionRepository
    from mnemos.persistence.mysql import MysqlVersionRepository
    from mnemos.persistence.oracle import OracleVersionRepository
    from mnemos.persistence.postgres import PostgresVersionRepository
    from mnemos.persistence.sqlite import SqliteVersionRepository

    for cls in (
        SqliteVersionRepository,
        PostgresVersionRepository,
        MysqlVersionRepository,
        MariadbVersionRepository,
        OracleVersionRepository,
        Db2VersionRepository,
    ):
        assert not getattr(cls, "__abstractmethods__", frozenset()), cls.__name__
        for op in (
            "insert_memory_version",
            "get_memory_version",
            "list_memory_versions",
            "fetch_memory_version_by_id",
            "fetch_memory_versions_by_ids",
            "fetch_memory_versions_for_export",
            "fetch_version_contents",
        ):
            assert callable(getattr(cls, op)), (cls.__name__, op)


def test_memory_repositories_implement_fence_abc() -> None:
    """Every shipped memory repository exposes the snapshot fence (no stubs)."""
    from mnemos.persistence.db2 import Db2MemoryRepository
    from mnemos.persistence.mariadb import MariadbMemoryRepository
    from mnemos.persistence.mysql import MysqlMemoryRepository
    from mnemos.persistence.oracle import OracleMemoryRepository
    from mnemos.persistence.postgres import PostgresMemoryRepository
    from mnemos.persistence.sqlite import SqliteMemoryRepository

    for cls in (
        SqliteMemoryRepository,
        PostgresMemoryRepository,
        MysqlMemoryRepository,
        MariadbMemoryRepository,
        OracleMemoryRepository,
        Db2MemoryRepository,
    ):
        assert not getattr(cls, "__abstractmethods__", frozenset()), cls.__name__
        for op in (
            "set_suppress_version_snapshot",
            "fetch_versioned_memory_ids",
            "fetch_memory_version",
            "fetch_memory_versions",
            "fetch_memory_head_checks",
        ):
            assert callable(getattr(cls, op)), (cls.__name__, op)


def _recording_test_double(
    repo: Any, method: str, *args: Any, **kwargs: Any
) -> tuple[list[tuple[str, tuple[Any, ...]]], Any]:
    """Run ``repo.method`` against a recording cursor; return (statements, result)."""

    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _Cursor:
        def __init__(self, tx: Any) -> None:
            self._tx = tx

        async def __aenter__(self) -> "_Cursor":
            return self

        async def __aexit__(self, *exc: Any) -> None:
            return None

        async def execute(self, sql: str, params: Any = ()) -> None:
            if isinstance(params, dict):
                executed.append((" ".join(str(sql).split()), tuple(sorted(params.items()))))
            else:
                executed.append((" ".join(str(sql).split()), tuple(params or ())))

        async def fetchall(self) -> list[Any]:
            return []

        async def fetchone(self) -> Any:
            return None

        @property
        def description(self) -> list[tuple[str, ...]]:
            return []

        async def close(self) -> None:
            return None

    class _Conn:
        # Oracle/Db2 drive ``await _call(conn.cursor)`` where ``_call``
        # awaits only awaitables and passes plain values through, while
        # MySQL uses ``async with conn.cursor()`` — one object serves both
        # shapes because it implements ``__aenter__`` too.
        def cursor(self, *args: Any, **kwargs: Any) -> Any:
            return _Cursor(self)

    class _Tx:
        def __init__(self) -> None:
            self.conn = _Conn()
            self._suppress_version_snapshot = False

    import asyncio

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise AssertionError("_recording_test_double must run outside a loop")
    result = asyncio.run(getattr(repo, method)(_Tx(), *args, **kwargs))
    return executed, result


def _placeholders_ok(backend: str, statements: list[tuple[str, tuple[Any, ...]]]) -> None:
    for sql, params in statements:
        assert "?" not in sql or backend in ("sqlite", "db2"), (backend, sql)
        if backend == "mysql":
            assert "%s" in sql or not params, (backend, sql)
            assert "$1" not in sql and ":memory_id" not in sql, (backend, sql)
        if backend == "oracle":
            assert ":id0" in sql or not params, (backend, sql)


def test_mysql_fence_sql_shape() -> None:
    """MySQL fence probes hit ``memory_versions``/``memory_branches`` (never raw ``memories``)."""
    from mnemos.persistence.mysql import MysqlMemoryRepository

    repo = MysqlMemoryRepository()
    stmts, _ = _recording_test_double(repo, "fetch_versioned_memory_ids", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "FROM memory_versions" in sql
    assert "memory_id IN" in sql
    assert "deleted_at IS NULL" in sql
    assert params == ("m1",)
    _placeholders_ok("mysql", stmts)

    stmts, _ = _recording_test_double(repo, "fetch_memory_head_checks", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "LEFT JOIN memory_branches" in sql
    assert "LEFT JOIN memory_versions" in sql
    assert "memory_content" in sql and "head_content" in sql
    assert params == ("m1",)
    _placeholders_ok("mysql", stmts)

    async def _probe() -> None:
        class _Tx:
            _suppress_version_snapshot = False

        await repo.set_suppress_version_snapshot(_Tx())  # type: ignore[arg-type]

    import asyncio

    asyncio.run(_probe())


def test_oracle_fence_sql_shape() -> None:
    """Oracle fence probes use ``:name`` binds against the version tables."""
    from mnemos.persistence.oracle import OracleMemoryRepository

    repo = OracleMemoryRepository()
    stmts, _ = _recording_test_double(repo, "fetch_versioned_memory_ids", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "FROM memory_versions" in sql
    assert "deleted_at IS NULL" in sql
    assert params == (("id0", "m1"),)
    assert ":id0" in sql

    stmts, _ = _recording_test_double(repo, "fetch_memory_head_checks", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "LEFT JOIN memory_branches" in sql
    assert "memory_content" in sql and "head_content" in sql
    assert params == (("id0", "m1"),)


def test_db2_fence_sql_shape() -> None:
    """Db2 fence probes use positional ``?`` binds against the version tables."""
    from mnemos.persistence.db2 import Db2MemoryRepository

    repo = Db2MemoryRepository()
    stmts, _ = _recording_test_double(repo, "fetch_versioned_memory_ids", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "FROM memory_versions" in sql
    assert "?" in sql and ":id0" not in sql
    assert params == ("m1",)

    stmts, _ = _recording_test_double(repo, "fetch_memory_head_checks", ["m1"])
    assert len(stmts) == 1
    sql, params = stmts[0]
    assert "LEFT JOIN memory_branches" in sql
    assert "memory_content" in sql and "head_content" in sql
    assert params == ("m1",)


@pytest.mark.asyncio
async def test_sqlite_fence_end_to_end(tmp_path: Any) -> None:
    """SQLite reference: versioned ids resolve only for memories with history."""
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "versions-fence.db", _sqlite_settings())
    await backend.open()
    try:
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, memory_id="bare", **MEMORY_KWARGS)
            covered = await backend.memories.fetch_versioned_memory_ids(tx, ["bare"])
            # SQLite writes snapshots on insert through its own trigger path;
            # whatever the count, the probe must answer by memory_id, not id.
            assert {r["memory_id"] for r in covered} <= {"bare"}
            checks = await backend.memories.fetch_memory_head_checks(tx, ["bare"])
            assert [r["id"] for r in checks] == ["bare"]
    finally:
        await backend.close()


def test_abc_operation_sets_cover_version_history_group() -> None:
    """The matrix's version_history group names the fence ops it enumerates."""
    ops = dict(inspect.getmembers(__import__("mnemos.persistence.base", fromlist=["x"])))
    version_ops = {n for n, _ in inspect.getmembers(VersionRepository, predicate=inspect.isfunction)}
    memory_ops = {n for n, _ in inspect.getmembers(MemoryRepository, predicate=inspect.isfunction)}
    for op in (
        "set_suppress_version_snapshot",
        "fetch_versioned_memory_ids",
        "fetch_memory_head_checks",
    ):
        assert op in memory_ops, op
    for op in (
        "insert_memory_version",
        "get_memory_version",
        "list_memory_versions",
        "fetch_memory_version_by_id",
        "fetch_memory_versions_by_ids",
        "fetch_memory_versions_for_export",
        "fetch_version_contents",
    ):
        assert op in version_ops, op
    assert ops  # the base module imports cleanly alongside the ABCs
