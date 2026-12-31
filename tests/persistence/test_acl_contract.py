"""ACL repository contract for the MySQL family (mysql + mariadb).

Two layers, matching the model-registry split
(``tests/persistence/test_model_registry_contract.py`` plus
``tests/persistence/test_model_registry_mysql.py``):

1. Fake-based unit tests that run everywhere with no server: a recording
   connection drives ``MysqlAclRepository`` through ``_MysqlTransaction``
   and asserts statement shape and dialect (``%s`` placeholders, no
   ``RETURNING``, ``ON DUPLICATE KEY UPDATE`` upsert, rowcount-based
   revoke, ``is_admin = 1`` check).
2. A live contract arm that runs on every engine whose DSN env var is
   set (``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
   ``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``): grant /
   list / revoke / idempotent re-grant plus the ``.acl`` facade and the
   ``ACL_CAPABILITY`` advertisement, and a separate arm for
   ``is_group_admin`` against the ``user_groups.is_admin`` flag.

SQLite is deliberately absent from the live arm: the ABC contract
(``AclPersistence``) reserves ACL management for multi-user backends and
SQLite omits ``ACL_CAPABILITY`` so the routes degrade to 503 there.
"""

from __future__ import annotations

import os
import uuid
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AclPersistence,
    AclRepository,
)
from mnemos.persistence.mysql import MysqlAclRepository, _render_visibility
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

pytestmark = pytest.mark.asyncio

_LIVE_ENVS = ("MNEMOS_TEST_POSTGRES_DSN", "MNEMOS_TEST_MYSQL_DSN", "MNEMOS_TEST_MARIADB_DSN", "MNEMOS_TEST_ORACLE_DSN")


# ── recording fake (runs everywhere, no server) ─────────────────────────────


class _FakeCursor:
    """Minimal aiomysql-cursor stand-in: records statements, replays rows."""

    def __init__(self, conn: "_FakeConn") -> None:
        self._conn = conn
        self.description: list[tuple[str, ...]] | None = None
        self.rowcount = 0
        self._rows: list[tuple] = []

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *_args: Any) -> bool:
        return False

    async def execute(self, sql: str, params: Any = ()) -> None:
        self._conn.statements.append((sql, tuple(params or ())))
        self.rowcount, self.description, self._rows = self._conn.answer(sql, tuple(params or ()))

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[Any]:
        return list(self._rows)


class _FakeConn:
    """In-memory ``memory_acl`` + ``user_groups`` table model for the fake."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple]] = []
        self.acl: dict[tuple[str, str], dict[str, Any]] = {}
        self.admins: set[tuple[str, str]] = set()

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    def answer(self, sql: str, params: tuple) -> tuple[int, Any, list[tuple]]:
        flat = " ".join(sql.split())
        upper = flat.upper()
        if upper.startswith("INSERT INTO MEMORY_ACL"):
            memory_id, principal, perm, granted_by = params
            self.acl[(memory_id, principal)] = {
                "memory_id": memory_id,
                "principal": principal,
                "perm": perm,
                "granted_by": granted_by,
                "created_at": "2026-12-09T00:00:00",
            }
            return 1, [("memory_id",), ("principal",), ("perm",), ("granted_by",), ("created_at",)], []
        if upper.startswith("SELECT") and "FROM MEMORY_ACL WHERE MEMORY_ID" in upper and "ORDER BY PRINCIPAL" in upper:
            rows = [
                (row["memory_id"], row["principal"], row["perm"], row["granted_by"], row["created_at"])
                for (mid, _), row in sorted(self.acl.items())
                if mid == params[0]
            ]
            return (
                len(rows),
                [("memory_id",), ("principal",), ("perm",), ("granted_by",), ("created_at",)],
                rows,
            )
        if upper.startswith("SELECT") and "FROM MEMORY_ACL WHERE MEMORY_ID" in upper:
            row = self.acl.get((params[0], params[1]))
            desc = [("memory_id",), ("principal",), ("perm",), ("granted_by",), ("created_at",)]
            if row is None:
                return 0, desc, []
            return 1, desc, [(row["memory_id"], row["principal"], row["perm"], row["granted_by"], row["created_at"])]
        if upper.startswith("DELETE FROM MEMORY_ACL"):
            removed = self.acl.pop((params[0], params[1]), None)
            return (1 if removed is not None else 0), None, []
        if upper.startswith("SELECT 1 FROM USER_GROUPS"):
            hit = (params[0], params[1]) in self.admins
            return (1 if hit else 0), [("1",)], [(1,)] if hit else []
        raise AssertionError(f"unexpected statement in ACL fake: {flat}")


def _tx(conn: _FakeConn) -> Any:
    from mnemos.persistence.mysql import _MysqlTransaction

    return _MysqlTransaction(conn)


# ── fake unit tests: dialect shape ──────────────────────────────────────────


async def test_mysql_live_visibility_honors_acl_inside_namespace() -> None:
    visibility = VisibilityFilter(
        scope=VisibilityScope.READABLE,
        user_id="alice",
        group_ids=("team",),
        namespace="tenant-a",
    )
    sql, params = _render_visibility(visibility, table_alias="m")

    assert "EXISTS (SELECT 1 FROM memory_acl macl" in sql
    assert "macl.memory_id = m.id" in sql
    assert "macl.principal IN (CAST(%s AS BINARY), CAST(%s AS BINARY))" in sql
    assert "macl.perm & 4" in sql
    assert "m.namespace = CAST(%s AS BINARY)" in sql
    assert sql.count("%s") == len(params) == 5
    assert params == ["alice", "team", "user:alice", "group:team", "tenant-a"]


async def test_mysql_grant_upserts_and_returns_row() -> None:
    repo = MysqlAclRepository()
    conn = _FakeConn()
    row = await repo.grant_acl(_tx(conn), memory_id="m1", principal="user:alice", perm=4, granted_by="root")
    assert row["memory_id"] == "m1"
    assert row["principal"] == "user:alice"
    assert row["perm"] == 4
    assert row["granted_by"] == "root"
    insert_sql = conn.statements[0][0]
    assert "ON DUPLICATE KEY UPDATE" in insert_sql
    assert "RETURNING" not in insert_sql.upper()
    assert "%s" in insert_sql
    assert "$1" not in insert_sql and ":memory_id" not in insert_sql


async def test_mysql_grant_is_idempotent_update_not_duplicate_error() -> None:
    repo = MysqlAclRepository()
    conn = _FakeConn()
    await repo.grant_acl(_tx(conn), memory_id="m1", principal="group:team", perm=4, granted_by="root")
    row = await repo.grant_acl(_tx(conn), memory_id="m1", principal="group:team", perm=6, granted_by="admin")
    assert row["perm"] == 6
    assert row["granted_by"] == "admin"
    listed = await repo.list_acl(_tx(conn), "m1")
    assert len(listed) == 1


async def test_mysql_list_orders_by_principal() -> None:
    repo = MysqlAclRepository()
    conn = _FakeConn()
    await repo.grant_acl(_tx(conn), memory_id="m1", principal="user:bob", perm=4, granted_by=None)
    await repo.grant_acl(_tx(conn), memory_id="m1", principal="group:team", perm=4, granted_by=None)
    await repo.grant_acl(_tx(conn), memory_id="m1", principal="user:alice", perm=4, granted_by=None)
    rows = await repo.list_acl(_tx(conn), "m1")
    assert [row["principal"] for row in rows] == ["group:team", "user:alice", "user:bob"]
    assert "ORDER BY principal" in conn.statements[-1][0]


async def test_mysql_revoke_true_false() -> None:
    repo = MysqlAclRepository()
    conn = _FakeConn()
    assert await repo.revoke_acl(_tx(conn), memory_id="m1", principal="user:alice") is False
    await repo.grant_acl(_tx(conn), memory_id="m1", principal="user:alice", perm=4, granted_by=None)
    assert await repo.revoke_acl(_tx(conn), memory_id="m1", principal="user:alice") is True
    assert await repo.revoke_acl(_tx(conn), memory_id="m1", principal="user:alice") is False
    assert await repo.list_acl(_tx(conn), "m1") == []


async def test_mysql_is_group_admin_reads_flag() -> None:
    repo = MysqlAclRepository()
    conn = _FakeConn()
    conn.admins.add(("alice", "team"))
    assert await repo.is_group_admin(_tx(conn), user_id="alice", group_id="team") is True
    assert await repo.is_group_admin(_tx(conn), user_id="bob", group_id="team") is False
    sql = conn.statements[-1][0]
    assert "user_groups" in sql and "is_admin = 1" in sql


async def test_mysql_acl_repository_satisfies_abc() -> None:
    assert not MysqlAclRepository.__abstractmethods__
    for method in ("grant_acl", "revoke_acl", "list_acl", "is_group_admin"):
        assert callable(getattr(MysqlAclRepository, method))
        assert callable(getattr(AclRepository, method))


async def test_mysql_acl_backend_advertises_capability() -> None:
    from mnemos.persistence.mysql import MysqlBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = MysqlBackend(pool=object(), settings=settings)
    assert ACL_CAPABILITY in backend.capabilities
    assert isinstance(backend, AclPersistence)
    assert isinstance(backend.acl, AclRepository)


async def test_mariadb_acl_backend_advertises_capability() -> None:
    from mnemos.persistence.mariadb import MariadbBackend

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
    backend = MariadbBackend(pool=object(), settings=settings)
    assert ACL_CAPABILITY in backend.capabilities
    assert isinstance(backend, AclPersistence)
    assert isinstance(backend.acl, AclRepository)


# ── live contract arm (runs per engine whose DSN env var is set) ────────────


def _live_backends() -> list[pytest.ParamSet]:
    params = []
    if os.environ.get("MNEMOS_TEST_POSTGRES_DSN"):
        params.append(pytest.param("postgres", id="postgres"))
    if os.environ.get("MNEMOS_TEST_MYSQL_DSN"):
        params.append(pytest.param("mysql", id="mysql"))
    if os.environ.get("MNEMOS_TEST_MARIADB_DSN"):
        params.append(pytest.param("mariadb", id="mariadb"))
    if os.environ.get("MNEMOS_TEST_ORACLE_DSN"):
        params.append(pytest.param("oracle", id="oracle"))
    if not params:
        params.append(
            pytest.param(
                "none",
                id="no-live-dsn",
                marks=pytest.mark.skip(reason=f"no live DSN configured (checked: {', '.join(_LIVE_ENVS)})"),
            )
        )
    return params


async def _open_live(engine: str) -> Any:
    if engine == "postgres":
        import asyncpg

        from mnemos.persistence.postgres import PostgresBackend
        from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

        pool = await asyncpg.create_pool(os.environ["MNEMOS_TEST_POSTGRES_DSN"], min_size=1, max_size=2)
        # Mirror the provisioned width into the settings: the loud startup
        # check refuses a configured width that disagrees with the live
        # column, so the fixture reads the column first (never a pin).
        width = await read_provisioned_width(engine, pool)
        backend = PostgresBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if engine == "mysql":
        from mnemos.persistence.mysql import MysqlBackend, create_mysql_pool
        from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

        pool = await create_mysql_pool(os.environ["MNEMOS_TEST_MYSQL_DSN"])
        width = await read_provisioned_width(engine, pool)
        backend = MysqlBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if engine == "mariadb":
        from mnemos.persistence.mariadb import MariadbBackend, create_mariadb_pool
        from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

        pool = await create_mariadb_pool(os.environ["MNEMOS_TEST_MARIADB_DSN"])
        width = await read_provisioned_width(engine, pool)
        backend = MariadbBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    if engine == "oracle":
        pytest.importorskip("oracledb", reason="oracledb driver not installed")
        from mnemos.persistence.oracle import OracleBackend, create_oracle_pool
        from tests.persistence._embedding_dim import provisioned_settings, read_provisioned_width

        pool = await create_oracle_pool(os.environ["MNEMOS_TEST_ORACLE_DSN"])
        width = await read_provisioned_width(engine, pool)
        backend = OracleBackend(pool, provisioned_settings(width))
        await backend.open()
        return backend
    raise AssertionError(f"unknown live engine: {engine}")


def _build_insert_sql(engine: str, table: str, columns: list[str]) -> str:
    """Build an INSERT statement with engine-appropriate placeholders.

    Oracle uses named binds (:col), postgres uses positional ($1),
    mysql/mariadb use %s.
    """
    cols = ", ".join(columns)

    if engine == "oracle":
        placeholders = ", ".join(f":{col}" for col in columns)
    elif engine == "postgres":
        placeholders = ", ".join(f"${i + 1}" for i in range(len(columns)))
    else:  # mysql, mariadb
        placeholders = ", ".join("%s" for _ in columns)

    return f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"


async def _exec_raw(backend: Any, engine: str, sql: str, params: Any) -> None:
    """Execute a raw SQL statement within a transaction, handling driver differences.

    Oracle's oracledb async connection: cursor() returns a cursor directly (not
    an async context manager), and execute/close are called via _call() which
    handles both sync and async. aiomysql uses an async context-manager cursor
    with a ``params`` tuple. asyncpg has NO cursor API at all — its connection
    executes with ``execute(sql, *args)`` on positional parameters, so the
    postgres arm must not reach for ``conn.cursor()`` (which raises
    ``TypeError: cursor() missing 1 required positional argument: 'query'``).
    """
    async with backend.transactional() as tx:
        conn = tx.conn
        if engine == "postgres":
            await conn.execute(sql, *params)
        elif engine == "oracle":
            from mnemos.persistence.oracle_helpers import _call

            cursor = conn.cursor()
            try:
                await _call(cursor.execute, sql, params)
            finally:
                await _call(cursor.close)
        else:
            async with conn.cursor() as cursor:
                await cursor.execute(sql, params)


async def _seed_parent_memory(backend: Any, engine: str, memory_id: str) -> None:
    """Insert a minimal parent memories row so ``fk_memory_acl_memory`` is satisfied.

    ``memory_acl.memory_id`` references ``memories(id)`` with ON DELETE
    CASCADE on every engine that provisions the table (postgres 0043,
    mysql/mariadb 0073, oracle 0043). Without a parent row the grant
    INSERT fails with a foreign-key violation on live servers.
    MySQL/MariaDB additionally require ``content_hash`` NOT NULL.
    """
    from mnemos.persistence.mysql import _content_hash

    content = "test content for ACL contract"
    columns = ["id", "content", "category", "owner_id", "namespace"]
    values: list = [memory_id, content, "test", "test-owner", "test-ns"]

    if engine in ("mysql", "mariadb"):
        columns.append("content_hash")
        values.append(_content_hash(content))

    sql = _build_insert_sql(engine, "memories", columns)

    if engine == "oracle":
        # Oracle uses named binds with a dict
        params = {col: val for col, val in zip(columns, values)}
    else:
        # postgres and mysql/mariadb use positional params
        params = tuple(values)

    await _exec_raw(backend, engine, sql, params)


async def _cleanup_parent_memory(backend: Any, engine: str, memory_id: str) -> None:
    """Delete the parent memory row; ON DELETE CASCADE cleans up ACL rows."""
    if engine == "oracle":
        sql = "DELETE FROM memories WHERE id = :id"
        params = {"id": memory_id}
    elif engine == "postgres":
        sql = "DELETE FROM memories WHERE id = $1"
        params = (memory_id,)
    else:  # mysql, mariadb
        sql = "DELETE FROM memories WHERE id = %s"
        params = (memory_id,)

    try:
        await _exec_raw(backend, engine, sql, params)
    except Exception:  # noqa: BLE001 — best-effort cleanup only
        pass


@pytest.mark.parametrize("engine", _live_backends())
async def test_acl_grant_list_revoke_contract(engine: str) -> None:
    """Grant / list / idempotent re-grant / revoke behave the same on every engine."""
    backend = await _open_live(engine)
    try:
        assert ACL_CAPABILITY in backend.capabilities
        assert isinstance(backend, AclPersistence)
        memory_id = f"acl-contract-{uuid.uuid4().hex[:12]}"
        try:
            # Parent memories row first: memory_acl.memory_id has an
            # fk_memory_acl_memory FOREIGN KEY ... REFERENCES memories(id)
            # constraint on every live engine, so granting without it fails
            # with a foreign-key violation.
            await _seed_parent_memory(backend, engine, memory_id)

            async with backend.transactional() as tx:
                row = await backend.acl.grant_acl(
                    tx, memory_id=memory_id, principal="user:alice", perm=4, granted_by="root"
                )
                assert row["principal"] == "user:alice"
                assert int(row["perm"]) == 4
                # Idempotent re-grant updates perm instead of duplicate-keying.
                row2 = await backend.acl.grant_acl(
                    tx, memory_id=memory_id, principal="user:alice", perm=6, granted_by="admin"
                )
                assert int(row2["perm"]) == 6
                rows = await backend.acl.list_acl(tx, memory_id)
                assert len(rows) == 1
                assert rows[0]["principal"] == "user:alice"
                assert await backend.acl.revoke_acl(tx, memory_id=memory_id, principal="user:alice") is True
                assert await backend.acl.revoke_acl(tx, memory_id=memory_id, principal="user:alice") is False
                assert await backend.acl.list_acl(tx, memory_id) == []
        finally:
            # Deleting the parent memory row cascades to memory_acl
            # (ON DELETE CASCADE), so the shared database stays clean even
            # if an assertion above aborted mid-transaction.
            await _cleanup_parent_memory(backend, engine, memory_id)
    finally:
        await backend.close()


@pytest.mark.parametrize("engine", _live_backends())
async def test_acl_is_group_admin_contract(engine: str) -> None:
    """is_group_admin reads the user_groups.is_admin flag on every engine.

    Exercises the delegated group-admin tier end to end on a live server:
    an ``is_admin`` membership edge returns True, a non-admin edge in the
    same group returns False, and a user with no edge returns False. This
    covers ``user_groups.is_admin`` as provisioned by
    ``_ensure_mysql_acl_schema`` (mysql/mariadb), migration 0043
    (postgres/oracle), and the ``AclRepository.is_group_admin`` ABC method
    — none of which the fake-based unit tests reach against a real engine.
    """
    backend = await _open_live(engine)
    try:
        assert ACL_CAPABILITY in backend.capabilities
        user_id = f"acl-admin-user-{uuid.uuid4().hex[:8]}"
        admin_group = f"acl-admin-group-{uuid.uuid4().hex[:8]}"
        other_group = f"acl-other-group-{uuid.uuid4().hex[:8]}"
        try:
            # Seed users table (required for postgres FK on user_groups.user_id).
            user_columns = ["id", "display_name", "role"]
            user_values = [user_id, "ACL contract user", "user"]
            user_sql = _build_insert_sql(engine, "users", user_columns)

            if engine == "oracle":
                user_params = {col: val for col, val in zip(user_columns, user_values)}
            else:
                user_params = tuple(user_values)

            await _exec_raw(backend, engine, user_sql, user_params)

            # Seed groups table only on postgres (which enforces FK on user_groups.group_id).
            # MySQL family has no groups table at all; Oracle's 0008 user_groups has no FK.
            if engine == "postgres":
                for group_id in [admin_group, other_group]:
                    group_columns = ["id", "display_name"]
                    group_values = [group_id, f"Test Group {group_id}"]
                    group_sql = _build_insert_sql(engine, "groups", group_columns)
                    await _exec_raw(backend, engine, group_sql, tuple(group_values))

            # PostgreSQL stores is_admin as BOOLEAN; MySQL/MariaDB use
            # TINYINT(1) and Oracle NUMBER(1), both of which accept 1/0.
            admin_flag: Any = True if engine == "postgres" else 1
            non_admin_flag: Any = False if engine == "postgres" else 0

            ug_columns = ["user_id", "group_id", "is_admin"]
            ug_sql = _build_insert_sql(engine, "user_groups", ug_columns)

            admin_values = [user_id, admin_group, admin_flag]
            non_admin_values = [user_id, other_group, non_admin_flag]

            if engine == "oracle":
                admin_params = {col: val for col, val in zip(ug_columns, admin_values)}
                non_admin_params = {col: val for col, val in zip(ug_columns, non_admin_values)}
            else:
                admin_params = tuple(admin_values)
                non_admin_params = tuple(non_admin_values)

            await _exec_raw(backend, engine, ug_sql, admin_params)
            await _exec_raw(backend, engine, ug_sql, non_admin_params)

            async with backend.transactional() as tx:
                # The is_admin edge returns True.
                assert await backend.acl.is_group_admin(tx, user_id=user_id, group_id=admin_group) is True
                # A membership edge with is_admin = 0 returns False.
                assert await backend.acl.is_group_admin(tx, user_id=user_id, group_id=other_group) is False
                # No membership edge at all returns False.
                assert (
                    await backend.acl.is_group_admin(
                        tx, user_id=user_id, group_id=f"acl-missing-group-{uuid.uuid4().hex[:8]}"
                    )
                    is False
                )
        finally:
            # Clean up user_groups (may fail if FK constraints block it).
            try:
                if engine == "oracle":
                    delete_ug = "DELETE FROM user_groups WHERE user_id = :user_id"
                    ug_params = {"user_id": user_id}
                elif engine == "postgres":
                    delete_ug = "DELETE FROM user_groups WHERE user_id = $1"
                    ug_params = (user_id,)
                else:
                    delete_ug = "DELETE FROM user_groups WHERE user_id = %s"
                    ug_params = (user_id,)
                await _exec_raw(backend, engine, delete_ug, ug_params)
            except Exception:  # noqa: BLE001 — best-effort cleanup only
                pass

            # Clean up users (independent of user_groups cleanup).
            try:
                if engine == "oracle":
                    delete_u = "DELETE FROM users WHERE id = :id"
                    u_params = {"id": user_id}
                elif engine == "postgres":
                    delete_u = "DELETE FROM users WHERE id = $1"
                    u_params = (user_id,)
                else:
                    delete_u = "DELETE FROM users WHERE id = %s"
                    u_params = (user_id,)
                await _exec_raw(backend, engine, delete_u, u_params)
            except Exception:  # noqa: BLE001 — best-effort cleanup only
                pass

            # Clean up the seeded groups rows (postgres only).
            if engine == "postgres":
                for group_id in [admin_group, other_group]:
                    try:
                        delete_g = "DELETE FROM groups WHERE id = $1"
                        await _exec_raw(backend, engine, delete_g, (group_id,))
                    except Exception:  # noqa: BLE001 — best-effort cleanup only
                        pass
    finally:
        await backend.close()
