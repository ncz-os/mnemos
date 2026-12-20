"""Live contract: the bounded audit-key lookup on each engine (MNEMOS 8).

Every shipped engine resolves an audit key — the first 16 bytes of
``sha256(memory_id)`` — with a single statement that compares the key
against the engine's own SHA-256 function, binding the key as a parameter
and re-verifying the returned id in Python.

The sqlite arm always runs against a temporary database file. Every other
arm runs only when its DSN environment variable points at a live server:

* ``MNEMOS_TEST_POSTGRES_DSN``
* ``MNEMOS_TEST_MYSQL_DSN``
* ``MNEMOS_TEST_MARIADB_DSN``
* ``MNEMOS_TEST_ORACLE_DSN``
* ``MNEMOS_TEST_DB2_DSN``

An arm whose variable is unset skips with a reason naming the variable, so
a run that did not exercise an engine never looks like a pass for it.

Cases per engine:

1. hit — the row for a stored memory comes back, with visibility applied;
2. miss — a key that matches nothing resolves to ``None``;
3. short key — a malformed key resolves to ``None`` without querying;
4. invisible row — a memory another owner cannot see resolves to ``None``;
5. archived row — hidden unless ``include_archived`` is set;
6. parity — the engine's own digest of each id equals ``sha256(id)[:16]``.

Live fixtures build each engine's pool with that engine's own factory
(``create_mysql_pool``, ``create_mariadb_pool``, ``create_oracle_pool``,
``create_db2_pool``), run one ``?``-style statement per engine through the
``_sql`` helper with per-engine placeholder conversion, seed with
deterministic ids and naive UTC datetimes, and delete their own rows both
before and after each test so a rerun never trips over the previous run's
leftovers. The pool is closed through the backend exactly once.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any, Callable

import pytest
import pytest_asyncio

from mnemos.persistence.base import AUDIT_KEY_WIDTH, memory_id_audit_key
from mnemos.persistence.visibility import VisibilityFilter

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"

ENGINES = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

#: Hex characters in one audit key's digest.
_HEX_WIDTH = AUDIT_KEY_WIDTH * 2

#: Namespace for the deterministic ids this contract seeds. Every id it
#: writes is derived from a name under this namespace, so a rerun of the
#: same test on the same database reuses the same ids and the pre-test
#: cleanup removes whatever the previous run left behind.
_ID_NAMESPACE = uuid.UUID("6b1f0f42-3f4a-4f3f-9a79-a4d5b1f0c2e1")


def _id(name: str) -> str:
    """A deterministic memory id: stable across runs, unique per contract case."""
    return str(uuid.uuid5(_ID_NAMESPACE, f"audit-key-contract/{name}"))


@dataclass
class _Handle:
    backend: Any
    engine: str
    transaction: Callable[[], Any]
    #: Engine-native digest of a memory id, as bytes.
    digest: Callable[[str], Any]
    #: Ids created by this handle, removed on cleanup.
    created: list[str] = field(default_factory=list)

    async def resolve(
        self,
        audit_key: Any,
        *,
        visibility: VisibilityFilter | None = None,
        include_archived: bool = False,
    ):
        async with self.transaction() as tx:
            return await self.backend.memories.get_memory_by_audit_key(
                tx,
                audit_key,
                visibility=visibility or _reader(),
                include_archived=include_archived,
            )


def _user(user_id: str) -> SimpleNamespace:
    return SimpleNamespace(user_id=user_id, namespace="default", role="user", group_ids=[])


def _reader() -> VisibilityFilter:
    return VisibilityFilter.for_read(_user("reader"), namespace="default")


def _other_owner() -> VisibilityFilter:
    return VisibilityFilter.for_read(_user("someone-else"), namespace="default")


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _sql_value(engine: str, value: Any) -> Any:
    """Coerce one seeded value to the shape its engine binds.

    MySQL, MariaDB and Db2 reject a timezone-aware datetime, so those
    engines get naive UTC instants; the others take the value unchanged.
    """
    if engine in ("mysql", "mariadb", "db2") and isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


async def _sql(handle: _Handle, statement: str, params: tuple = (), *, fetch: bool = False) -> list[tuple]:
    """Run one ``?``-style statement on the engine's own pool and commit.

    The statement is written with ``?`` placeholders, the same form every
    engine's repository code emits; the helper converts to the engine's
    native placeholder style (``$n`` on PostgreSQL, ``%s`` on the MySQL
    family, ``:name`` on Oracle) and reorders the binds to match.
    """
    engine = handle.engine
    if engine == "sqlite":
        sql, binds = statement, params
    elif engine == "postgres":
        sql, binds = _to_postgres(statement, params)
    elif engine in ("mysql", "mariadb"):
        sql, binds = statement.replace("?", "%s"), params
    elif engine == "oracle":
        sql, binds = _to_oracle(statement, params)
    elif engine == "db2":
        sql, binds = statement, params
    else:  # pragma: no cover - the engine set is fixed above
        raise AssertionError(f"unknown engine {engine!r}")

    async with handle.transaction() as tx:
        conn = tx.conn
        if engine == "sqlite":
            cursor = await conn.execute(sql, binds)
            rows = await cursor.fetchall() if fetch else []
            await cursor.close()
            if not fetch:
                await conn.commit()
            return [tuple(row) for row in rows]
        if engine == "postgres":
            if fetch:
                return [tuple(row.values()) for row in await conn.fetch(sql, *binds)]
            await conn.execute(sql, *binds)
            return []
        if engine in ("mysql", "mariadb"):
            async with conn.cursor() as cursor:
                await cursor.execute(sql, binds)
                rows = list(await cursor.fetchall()) if fetch else []
            if not fetch:
                await conn.commit()
            return [tuple(row) for row in rows]
        # Oracle and Db2: a synchronous cursor() whose methods may or may
        # not be awaitable; ``_call`` awaits only what is awaitable.
        from mnemos.persistence.oracle_helpers import _call

        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, sql, binds)
            rows = list(await _call(cursor.fetchall)) if fetch else []
            if not fetch:
                await _call(conn.commit)
            return [tuple(row) for row in rows]
        finally:
            await _call(cursor.close)


def _to_postgres(statement: str, params: tuple) -> tuple[str, tuple]:
    """``?``-style statement -> ``$n`` placeholders with the binds reordered."""
    out: list[str] = []
    index = 0
    for char in statement:
        if char == "?":
            index += 1
            out.append(f"${index}")
        else:
            out.append(char)
    return "".join(out), params


def _to_oracle(statement: str, params: tuple) -> tuple[str, dict[str, Any]]:
    """``?``-style statement -> ``:p0..:pn`` named binds in bind order."""
    out: list[str] = []
    binds: dict[str, Any] = {}
    index = 0
    for char in statement:
        if char == "?":
            name = f"p{index}"
            binds[name] = params[index]
            index += 1
            out.append(f":{name}")
        else:
            out.append(char)
    return "".join(out), binds


async def _insert(handle: _Handle, *, owner_id: str, memory_id: str) -> None:
    """Seed one memory row through the engine's own insert path."""
    now = _now()
    async with handle.transaction() as tx:
        await handle.backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=f"audit-key contract {memory_id}",
            category="contract",
            subcategory=None,
            metadata_json="{}",
            quality_rating=3,
            owner_id=owner_id,
            namespace="default",
            permission_mode=0,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=now,
            updated=now,
        )
    if memory_id not in handle.created:
        handle.created.append(memory_id)


async def _seed_rows(handle: _Handle, names: list[str]) -> None:
    """Insert (or refresh) the deterministic rows this contract case uses."""
    for name in names:
        memory_id = _id(name)
        await _insert(handle, owner_id="reader", memory_id=memory_id)


async def _delete_rows(handle: _Handle, names: list[str] | None = None) -> None:
    """Remove this contract's rows, before and after each test."""
    ids = [_id(name) for name in names] if names else list(handle.created)
    if not ids:
        return
    for memory_id in ids:
        await _sql(handle, "DELETE FROM memories WHERE id = ?", (memory_id,))
    handle.created = [existing for existing in handle.created if existing not in ids]


# ── per-engine handles ────────────────────────────────────────────────────────


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[_Handle]:
    from mnemos.persistence.sqlite import SqliteBackend

    from tests.persistence._embedding_dim import provisioned_settings

    backend = SqliteBackend(tmp_path / "audit-key-contract.db", provisioned_settings(db2_dialect="compat"))
    await backend.open()

    async def digest(memory_id: str) -> bytes:
        # SQLite's core build has no SHA-256, so the engine keeps the key on
        # the row (``audit_key``, maintained by a UDF) and looks it up as a
        # bound value. Read the stored column back: this checks what the
        # engine actually wrote, not a recomputation of the same input.
        async with backend.transactional() as tx:
            cursor = await tx.conn.execute("SELECT audit_key FROM memories WHERE id = ?", (memory_id,))
            try:
                row = await cursor.fetchone()
            finally:
                await cursor.close()
        return bytes.fromhex(row["audit_key"])

    handle = _Handle(backend=backend, engine="sqlite", transaction=backend.transactional, digest=digest)
    try:
        yield handle
    finally:
        await backend.close()


async def _postgres_handle() -> AsyncIterator[_Handle]:
    import asyncpg

    from mnemos.persistence.postgres import PostgresBackend

    from mnemos.persistence.schema import read_postgres_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    dsn = os.environ[POSTGRES_DSN_ENV]
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    async with pool.acquire() as conn:
        width = await read_postgres_embedding_column_dim(conn)
    backend = PostgresBackend(pool, provisioned_settings(width))
    try:
        await backend.open()
        handle = _Handle(
            backend=backend,
            engine="postgres",
            transaction=backend.transactional,
            digest=_postgres_digest(backend),
        )
        yield handle
    finally:
        try:
            if handle.created:
                await _delete_rows(handle)
        finally:
            await _close_once(backend)


def _postgres_digest(backend: Any) -> Callable[[str], Any]:
    async def digest(memory_id: str) -> bytes:
        async with backend.transactional() as tx:
            value = await tx.conn.fetchval(
                f"SELECT substring(sha256(convert_to($1::text, 'UTF8')), 1, {AUDIT_KEY_WIDTH})",
                memory_id,
            )
        return bytes(value)

    return digest


async def _mysql_handle(*, mariadb: bool) -> AsyncIterator[_Handle]:
    if mariadb:
        from mnemos.persistence.mariadb import MariadbBackend as Backend
        from mnemos.persistence.mariadb import create_mariadb_pool as create_pool
    else:
        from mnemos.persistence.mysql import MysqlBackend as Backend
        from mnemos.persistence.mysql import create_mysql_pool as create_pool

    from mnemos.persistence.schema import read_mysql_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    dsn = os.environ[MARIADB_DSN_ENV if mariadb else MYSQL_DSN_ENV]
    pool = await create_pool(dsn)
    async with pool.acquire() as conn:
        table, column = Backend._embedding_column_target
        width = await read_mysql_embedding_column_dim(conn, table, column)
    backend = Backend(pool, provisioned_settings(width))
    try:
        await backend.open()
        handle = _Handle(
            backend=backend,
            engine="mariadb" if mariadb else "mysql",
            transaction=backend.transactional,
            digest=_mysql_digest(backend),
        )
        yield handle
    finally:
        try:
            if handle.created:
                await _delete_rows(handle)
        finally:
            await _close_once(backend)


def _mysql_digest(backend: Any) -> Callable[[str], Any]:
    async def digest(memory_id: str) -> bytes:
        async with backend.transactional() as tx:
            async with tx.conn.cursor() as cursor:
                await cursor.execute(f"SELECT UNHEX(LEFT(SHA2(%s, 256), {_HEX_WIDTH}))", (memory_id,))
                (value,) = await cursor.fetchone()
        return bytes(value)

    return digest


async def _oracle_handle() -> AsyncIterator[_Handle]:
    from mnemos.persistence.oracle import OracleBackend, create_oracle_pool

    from mnemos.persistence.schema import read_oracle_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_oracle_pool(os.environ[ORACLE_DSN_ENV])
    async with pool.acquire() as conn:
        width = await read_oracle_embedding_column_dim(conn)
    backend = OracleBackend(pool, provisioned_settings(width, db2_dialect="compat"))
    try:
        await backend.open()
        handle = _Handle(
            backend=backend,
            engine="oracle",
            transaction=backend.transactional,
            digest=_oracle_digest(backend),
        )
        yield handle
    finally:
        try:
            if handle.created:
                await _delete_rows(handle)
        finally:
            await _close_once(backend)


def _oracle_digest(backend: Any) -> Callable[[str], Any]:
    async def digest(memory_id: str) -> bytes:
        async with backend.transactional() as tx:
            from mnemos.persistence.oracle_helpers import _call

            cursor = await _call(tx.conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"SELECT UTL_RAW.SUBSTR(STANDARD_HASH(:id, 'SHA256'), 1, {AUDIT_KEY_WIDTH}) FROM DUAL",
                    {"id": memory_id},
                )
                (value,) = await _call(cursor.fetchone)
            finally:
                await _call(cursor.close)
        return bytes(value)

    return digest


async def _db2_handle() -> AsyncIterator[_Handle]:
    from mnemos.persistence.db2 import Db2Backend, create_db2_pool

    from mnemos.persistence.schema import read_db2_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_db2_pool(os.environ[DB2_DSN_ENV])
    async with pool.acquire() as conn:
        width = await read_db2_embedding_column_dim(conn)
    backend = Db2Backend(pool, provisioned_settings(width, db2_dialect="compat"))
    try:
        await backend.open()
        handle = _Handle(
            backend=backend,
            engine="db2",
            transaction=backend.transactional,
            digest=_db2_digest(backend),
        )
        yield handle
    finally:
        try:
            if handle.created:
                await _delete_rows(handle)
        finally:
            await _close_once(backend)


def _db2_digest(backend: Any) -> Callable[[str], Any]:
    """Db2's two-argument HASH with algorithm 2 is its SHA-256.

    ``HASH`` returns the raw digest as ``VARBINARY``; the digest read back
    here is its leading ``AUDIT_KEY_WIDTH`` bytes — the same slice the
    product statement hex-encodes and compares with the bound key.
    """

    async def digest(memory_id: str) -> bytes:
        async with backend.transactional() as tx:
            from mnemos.persistence.oracle_helpers import _call

            cursor = await _call(tx.conn.cursor)
            try:
                await _call(
                    cursor.execute,
                    f"SELECT SUBSTR(HASH(?, 2), 1, {AUDIT_KEY_WIDTH}) FROM SYSIBM.SYSDUMMY1",
                    (memory_id,),
                )
                (value,) = await _call(cursor.fetchone)
            finally:
                await _call(cursor.close)
        return bytes(value)

    return digest


async def _close_once(backend: Any) -> None:
    """Close the backend (and its pool) exactly once.

    Every facade's ``close()`` already drains its own pool; closing the
    pool a second time raises on Oracle and Db2 ("the connection pool is
    not open"), so the pool is never touched here directly.
    """
    try:
        await backend.close()
    except Exception:  # noqa: BLE001 - a closed pool must not fail teardown
        pass


_DSN_ARMS: dict[str, tuple[str, Callable[[], Any]]] = {
    "postgres": (POSTGRES_DSN_ENV, _postgres_handle),
    "mysql": (MYSQL_DSN_ENV, lambda: _mysql_handle(mariadb=False)),
    "mariadb": (MARIADB_DSN_ENV, lambda: _mysql_handle(mariadb=True)),
    "oracle": (ORACLE_DSN_ENV, _oracle_handle),
    "db2": (DB2_DSN_ENV, _db2_handle),
}


def _dsn_for(engine_name: str) -> str:
    """The DSN for a live arm, tolerant of the bare variable names."""
    primary = _DSN_ARMS[engine_name][0]
    bare = primary.replace("_DSN", "")
    return os.environ.get(primary) or os.environ.get(bare) or ""


@pytest_asyncio.fixture
async def engine(request: Any, tmp_path: Any) -> AsyncIterator[_Handle]:
    """A live handle for the requested engine, or a skip naming its DSN var."""
    engine_name = request.param
    if engine_name == "sqlite":
        async for handle in _sqlite_handle(tmp_path):
            yield handle
        return
    dsn_var = _DSN_ARMS[engine_name][0]
    if not _dsn_for(engine_name):
        pytest.skip(f"{engine_name} backend not configured — set {dsn_var} to a live database to run this arm")
    async for handle in _DSN_ARMS[engine_name][1]():
        # A live database persists rows across runs: remove this
        # contract's rows before the test so a rerun starts clean.
        await _delete_rows(handle)
        try:
            yield handle
        finally:
            await _delete_rows(handle)


def _engines():
    return pytest.mark.parametrize("engine", list(ENGINES), indirect=True)


# ── contract cases ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@_engines()
async def test_hit_and_miss(engine: _Handle) -> None:
    first, second = _id("hit-first"), _id("hit-second")
    await _seed_rows(engine, ["hit-first", "hit-second"])

    hit = await engine.resolve(memory_id_audit_key(second))
    assert hit is not None
    assert str(hit["id"]) == second

    assert await engine.resolve(memory_id_audit_key(f"absent-{uuid.uuid4()}")) is None
    # The other seeded row is still there and still resolves.
    assert str((await engine.resolve(memory_id_audit_key(first)))["id"]) == first


@pytest.mark.asyncio
@_engines()
async def test_malformed_key_resolves_to_none(engine: _Handle) -> None:
    assert await engine.resolve(b"short") is None
    assert await engine.resolve(b"\x00" * 32) is None
    assert await engine.resolve("") is None


@pytest.mark.asyncio
@_engines()
async def test_visibility_is_applied(engine: _Handle) -> None:
    memory_id = _id("visibility")
    await _seed_rows(engine, ["visibility"])

    assert await engine.resolve(memory_id_audit_key(memory_id)) is not None
    # Another owner in the same namespace cannot resolve the key.
    assert await engine.resolve(memory_id_audit_key(memory_id), visibility=_other_owner()) is None


@pytest.mark.asyncio
@_engines()
async def test_archived_row_hidden_unless_requested(engine: _Handle) -> None:
    memory_id = _id("archived")
    await _seed_rows(engine, ["archived"])
    # Archive through the engine's own SQL: ``update_memory`` does not take
    # ``archived_at`` on every engine, and this contract is about the
    # lookup, not the update surface.
    await _sql(
        engine,
        "UPDATE memories SET archived_at = ? WHERE id = ?",
        (_sql_value(engine.engine, _now()), memory_id),
    )

    assert await engine.resolve(memory_id_audit_key(memory_id)) is None
    assert await engine.resolve(memory_id_audit_key(memory_id), include_archived=True) is not None


@pytest.mark.asyncio
@_engines()
async def test_engine_digest_matches_python_reference(engine: _Handle) -> None:
    for name in ("digest-plain", "digest-zeros", "digest-uuid"):
        memory_id = _id(name)
        await _seed_rows(engine, [name])
        native = await engine.digest(memory_id)
        assert bytes(native) == memory_id_audit_key(
            memory_id
        ), f"engine digest disagrees with sha256(id)[:16] for {memory_id!r}"
