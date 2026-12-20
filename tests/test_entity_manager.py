from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from mnemos.api.dependencies import UserContext
from mnemos.domain.memory_categorization.entities import EntityManager

pytestmark = pytest.mark.asyncio

_LEFT = "11111111-1111-1111-1111-111111111111"
_RIGHT = "22222222-2222-2222-2222-222222222222"


def _user(role: str = "user") -> UserContext:
    return UserContext(
        user_id="alice",
        group_ids=[],
        role=role,
        namespace="alice-ns",
        authenticated=True,
    )


class _Acquire:
    def __init__(self, conn: "_Conn"):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _Pool:
    def __init__(self, conn: "_Conn"):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


class _Conn:
    """Asyncpg-shaped fake lent through the REAL ``PostgresBackend.transactional``.

    The backend wraps this connection in its own transaction object, so the
    ``tx.conn`` the mutators read is this fake — the fence probe, the scope
    lock and the write all run through the production path. ``active_deletion``
    is the row the fence probe returns for the scope (``None`` = no request in
    flight). Every statement is recorded so tests can pin that the fence probe
    actually ran: deleting the fence call from a mutator fails these tests.
    """

    def __init__(self, returned_id: str, active_deletion: dict | None = None):
        self.returned_id = returned_id
        self.inserted_id: str | None = None
        self.active_deletion = active_deletion
        self.calls: list[tuple[str, str, tuple]] = []

    def transaction(self):
        return AsyncMock()

    async def execute(self, sql: str, *args):
        if "pg_advisory_xact_lock_shared" in sql:
            self.calls.append(("lock", sql, args))
            return "SELECT 1"
        self.calls.append(("execute", sql, args))
        return "UPDATE 1"

    async def fetchrow(self, sql: str, *args):
        if "FROM deletion_requests" in sql:
            self.calls.append(("probe", sql, args))
            return self.active_deletion
        self.calls.append(("fetchrow", sql, args))
        self.inserted_id = args[0]
        assert "ON CONFLICT" in sql
        assert "RETURNING id::text" in sql
        return {"id": self.returned_id}


async def test_entity_manager_create_entity_returns_existing_id_on_conflict():
    existing_id = "11111111-1111-1111-1111-111111111111"
    conn = _Conn(returned_id=existing_id)
    manager = EntityManager(_Pool(conn))

    entity_id = await manager.create_entity(
        "person",
        "Alice",
        description="updated",
        user=_user(),
    )

    assert entity_id == existing_id
    assert conn.inserted_id is not None
    assert conn.inserted_id != existing_id


# ── deletion fence: one rule for every mutator ─────────────────────────────


def _fenced_conn() -> _Conn:
    """A fake whose scope is inside an active deletion's grace window."""
    return _Conn(
        returned_id=_LEFT,
        active_deletion={"status": "soft_deleted", "restore_by": "2027-01-01T00:00:00+00:00"},
    )


async def _mutate(manager: EntityManager, op: str, user: UserContext):
    if op == "create":
        return await manager.create_entity("person", "Alice", user=user)
    if op == "link":
        return await manager.link_entities(_LEFT, _RIGHT, user=user)
    return await manager.update_entity(_LEFT, description="d", user=user)


@pytest.mark.parametrize("op", ["create", "link", "update"])
async def test_root_own_scope_writes_succeed_during_active_deletion(op):
    # The manager derives owner/namespace from the caller's own context, so
    # root here always writes its OWN scope: the documented bypass applies to
    # create, link and update alike.
    conn = _fenced_conn()
    manager = EntityManager(_Pool(conn))

    assert await _mutate(manager, op, _user(role="root"))

    # The bypass skips the probe entirely: no fence read, no scope lock.
    assert not [sql for _, sql, _ in conn.calls if "FROM deletion_requests" in sql]
    assert not [sql for _, sql, _ in conn.calls if "pg_advisory_xact_lock_shared" in sql]


@pytest.mark.parametrize("op", ["create", "link", "update"])
async def test_non_root_writes_are_fenced_during_active_deletion(op):
    conn = _fenced_conn()
    manager = EntityManager(_Pool(conn))

    with pytest.raises(HTTPException) as refused:
        await _mutate(manager, op, _user())

    assert refused.value.status_code == 409
    assert "active deletion" in refused.value.detail
    # Nothing was written onto the mid-deletion scope.
    assert conn.inserted_id is None
    assert not [sql for m, sql, _ in conn.calls if m == "execute" and "UPDATE entities" in sql]


@pytest.mark.parametrize("op", ["create", "link", "update"])
async def test_non_root_writes_probe_the_fence_even_without_an_active_request(op):
    # Pins that the fence call is really on the path: removing it from any
    # mutator fails this test even though the write itself would succeed.
    conn = _Conn(returned_id=_LEFT)
    manager = EntityManager(_Pool(conn))

    assert await _mutate(manager, op, _user())

    probes = [sql for m, sql, _ in conn.calls if m == "probe"]
    assert len(probes) == 1
    assert "FROM deletion_requests" in probes[0]
    locks = [sql for m, sql, _ in conn.calls if m == "lock"]
    assert len(locks) == 1


async def test_root_bypass_requires_the_target_scope_to_be_the_callers_own():
    # The bypass is scoped, not role-global: root writing a FOREIGN scope that
    # is mid-deletion is still fenced. The public mutators always target the
    # caller's own scope, so this pins the shared rule at the helper itself.
    conn = _fenced_conn()
    manager = EntityManager(_Pool(conn))
    root = _user(role="root")  # own scope is ("alice", "alice-ns")

    async with manager._backend.transactional() as tx:
        # Own scope: bypassed, no probe.
        await manager._assert_fence(tx, user=root, owner_id="alice", namespace="alice-ns")
        # Foreign owner: fenced even though the caller is root.
        with pytest.raises(HTTPException) as foreign_owner:
            await manager._assert_fence(tx, user=root, owner_id="someone-else", namespace="alice-ns")
        assert foreign_owner.value.status_code == 409
        # Foreign namespace under the same owner: fenced too.
        with pytest.raises(HTTPException) as foreign_ns:
            await manager._assert_fence(tx, user=root, owner_id="alice", namespace="other-ns")
        assert foreign_ns.value.status_code == 409

    # Only the two foreign probes ran; the own-scope bypass issued none.
    assert len([sql for m, sql, _ in conn.calls if m == "probe"]) == 2
