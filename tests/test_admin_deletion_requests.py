"""Admin deletion-request endpoints (GDPR right-to-be-forgotten
scaffold from v4.2.0a14 round-77).

Endpoint surface tested:

  POST   /admin/deletion-requests              create
  GET    /admin/deletion-requests              list
  GET    /admin/deletion-requests/{id}         single
  POST   /admin/deletion-requests/{id}/confirm transition requested → confirmed
  POST   /admin/deletion-requests/{id}/cancel  transition requested|confirmed → cancelled
  POST   /admin/deletion-requests/{id}/restore reverse soft-delete in grace window
  POST   /admin/deletion-requests/{id}/force-purge hard-delete operator override

The actual wipe worker that consumes confirmed rows is covered in
test_deletion_request_worker.py; this file covers the admin
lifecycle and restore route.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from fastapi import HTTPException

from mnemos.api.dependencies import UserContext
from mnemos.api.routes.admin import (
    cancel_deletion_request,
    confirm_deletion_request,
    create_deletion_request,
    force_purge_deletion_request,
    get_deletion_request,
    list_deletion_requests,
    restore_deletion_request,
)
from mnemos.domain.models import DeletionRequestCreate
from tests._fake_backend import install_fake_backend


def _root_user() -> UserContext:
    return UserContext(
        user_id="root-admin",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )


class _AsyncContext:
    def __init__(self, value):
        self._value = value

    async def __aenter__(self):
        return self._value

    async def __aexit__(self, *args):
        return None


class _TxCtx:
    """Minimal async-context-manager stub for
    ``conn.transaction()``. The CREATE path entered a nested
    transaction in round-78 to take the advisory lock + run the
    overlap SELECT before the INSERT atomically; tests use this
    stub so the route's ``async with conn.transaction():`` works.
    """

    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return None


class _PgTx(SimpleNamespace):
    """Transaction double whose class name resolves the ``postgres`` dialect.

    The routes now call ``backend.admin_lifecycle``, whose adapter asks
    ``transaction_dialect`` which engine it is on. Naming this class
    ``...PostgresTx`` makes that resolution pick postgres, matching the
    asyncpg-shaped ``mock_conn`` (``fetchrow``/``fetch``/``execute``) these
    tests drive.
    """


_PgTx.__name__ = "PostgresTx"


def _wire_pool(monkeypatch, mock_conn):
    """Make the backend transaction yield ``mock_conn``.

    The deletion-request routes now enter through
    ``backend_or_503()`` and delegate SQL to AdminLifecycleRepository.
    Keep the old connection spy in place by wiring a fake backend
    transaction whose ``tx.conn`` is ``mock_conn``.
    """
    import mnemos.core.lifecycle as lc

    backend = install_fake_backend(monkeypatch)
    backend.transactional = MagicMock(
        return_value=_AsyncContext(_PgTx(_fake=True, conn=mock_conn))
    )

    # Legacy pool wiring remains for any helper path this test file
    # still wants to inspect directly.
    pool_manager = MagicMock()
    pool_manager.acquire = MagicMock(return_value=_AsyncContext(mock_conn))
    pool_manager.transactional = MagicMock(return_value=_AsyncContext(mock_conn))
    monkeypatch.setattr(lc, "get_pool_manager", lambda: pool_manager)
    monkeypatch.setattr(lc, "_pool", MagicMock())
    # Default transaction stub (clean exit).
    if not hasattr(mock_conn, "transaction") or not callable(getattr(mock_conn, "transaction", None)):
        pass
    mock_conn.transaction = MagicMock(return_value=_TxCtx())
    return backend


def _row(
    *,
    id="00000000-0000-0000-0000-000000000001",
    target_user_id="alice",
    target_namespace=None,
    requested_by="root-admin",
    status="requested",
    confirmed_at=None,
    soft_deleted_at=None,
    restore_by=None,
    restored_at=None,
    hard_deleted_at=None,
    notes=None,
):
    """Construct a dict mimicking an asyncpg Record for
    deletion_requests."""
    now = datetime(2026, 5, 1, 22, 0, 0, tzinfo=timezone.utc)
    return {
        "id": id,
        "target_user_id": target_user_id,
        "target_namespace": target_namespace,
        "requested_by": requested_by,
        "requested_at": now,
        "confirmed_at": confirmed_at,
        "soft_deleted_at": soft_deleted_at,
        "restore_by": restore_by,
        "restored_at": restored_at,
        "hard_deleted_at": hard_deleted_at,
        "status": status,
        "notes": notes,
    }


# ── POST /admin/deletion-requests ─────────────────────────────


def _create_fetchrow_chain(*, overlap=None, inserted=None):
    """Build a fetchrow side-effect for the round-78 CREATE flow.

    Order of statements inside the transaction (the adapter inserts
    with ``execute`` and reads the row back with a ``fetchrow``):

      1. ``SELECT pg_advisory_xact_lock(...)`` — via ``execute``.
      2. Overlap SELECT (no id predicate) — returns ``overlap``
         (None for "no existing active request covers this scope",
         or a row dict to simulate a 409).
      3. ``INSERT INTO deletion_requests ...`` — via ``execute``.
      4. Read-back ``SELECT ... WHERE id = ?`` — returns ``inserted``.
    """
    calls = []
    if overlap is None and inserted is None:
        return AsyncMock(return_value=None)

    async def _side_effect(sql, *args):
        calls.append(sql)
        sql_upper = sql.lstrip().upper()
        if sql_upper.startswith("SELECT") and "FROM DELETION_REQUESTS" in sql_upper:
            # The overlap probe has no single-id predicate; the read-back
            # selects exactly the id it just inserted.
            if "WHERE ID" in sql_upper:
                return inserted
            return overlap
        if sql_upper.startswith("INSERT") and "INTO DELETION_REQUESTS" in sql_upper:
            return inserted
        return None

    return AsyncMock(side_effect=_side_effect)


@pytest.mark.asyncio
async def test_create_deletion_request_persists_and_returns_id(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetchrow = _create_fetchrow_chain(
        overlap=None,
        inserted=_row(notes="GDPR ticket #42"),
    )
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(
        target_user_id="alice",
        notes="GDPR ticket #42",
    )
    result = await create_deletion_request(request=body, user=_root_user())

    assert result.id == "00000000-0000-0000-0000-000000000001"
    assert result.target_user_id == "alice"
    assert result.target_namespace is None
    assert result.requested_by == "root-admin"
    assert result.status == "requested"
    assert result.notes == "GDPR ticket #42"
    # Sanity: requested_at is a parseable ISO timestamp.
    datetime.fromisoformat(result.requested_at)


@pytest.mark.asyncio
async def test_create_deletion_request_rejects_empty_target_user_id(monkeypatch):
    mock_conn = AsyncMock()
    _wire_pool(monkeypatch, mock_conn)
    body = DeletionRequestCreate(target_user_id="", notes="oops")
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 422
    assert "target_user_id" in exc.value.detail


@pytest.mark.asyncio
async def test_create_deletion_request_rejects_whitespace_only_target_user_id(monkeypatch):
    """Round-78 closure of codex review-1 finding #2: pre-fix
    a whitespace-only ``target_user_id`` (e.g., ``"   "``)
    bypassed the falsy check and persisted as an identifier
    that no row would ever match. Must 422."""
    mock_conn = AsyncMock()
    _wire_pool(monkeypatch, mock_conn)
    body = DeletionRequestCreate(target_user_id="   ", notes="ws")
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 422


@pytest.mark.asyncio
async def test_create_deletion_request_normalizes_blank_namespace_to_null(monkeypatch):
    """Round-78: an empty-string ``target_namespace`` collapses
    the all-namespaces semantics with a real-but-empty
    namespace identifier. The helper must normalize to None
    before inserting."""
    captured = {}

    async def _capture(sql, *args):
        sql_upper = sql.lstrip().upper()
        if sql_upper.startswith("INSERT") and "INTO DELETION_REQUESTS" in sql_upper:
            # id, target_user_id, target_namespace, requested_by, notes
            captured["target_user_id"] = args[1]
            captured["target_namespace"] = args[2]
        return "INSERT 0 1"

    async def _fetchrow(sql, *args):
        sql_upper = sql.lstrip().upper()
        if sql_upper.startswith("SELECT") and "WHERE ID" in sql_upper:
            return _row()
        # Overlap SELECT returns no row.
        return None

    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(side_effect=_capture)
    mock_conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(
        target_user_id="alice",
        target_namespace="   ",
    )
    await create_deletion_request(request=body, user=_root_user())
    assert captured["target_namespace"] is None, (
        f"empty/whitespace target_namespace must normalize to "
        f"None; got {captured['target_namespace']!r}"
    )


@pytest.mark.asyncio
async def test_create_deletion_request_rejects_sentinel_namespace(monkeypatch):
    """Round-78: ``target_namespace='*'`` is the COALESCE
    sentinel for the active-row unique index. An explicit '*'
    must 422 so a request can't masquerade as the all-namespaces
    scope."""
    mock_conn = AsyncMock()
    _wire_pool(monkeypatch, mock_conn)
    body = DeletionRequestCreate(
        target_user_id="alice",
        target_namespace="*",
    )
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 422
    assert "*" in exc.value.detail


@pytest.mark.asyncio
async def test_create_deletion_request_returns_409_on_overlap_select(monkeypatch):
    """Round-78 closure of codex review-1 finding #1: the
    SELECT guard inside the transaction catches NULL-vs-
    specific containment overlap that the partial-unique
    index alone misses. (alice, NULL) and (alice, 'tenant-a')
    are distinct keys per COALESCE-to-'*' encoding, but they
    cover overlapping scopes and one already-active request
    must block the other.
    """
    mock_conn = AsyncMock()
    mock_conn.fetchrow = _create_fetchrow_chain(
        overlap={
            "id": "11111111-1111-1111-1111-111111111111",
            "target_namespace": None,
            "status": "confirmed",
        },
        inserted=None,  # never reached
    )
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(
        target_user_id="alice",
        target_namespace="tenant-a",
    )
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 409
    assert "11111111-1111-1111-1111-111111111111" in exc.value.detail
    assert "confirmed" in exc.value.detail


@pytest.mark.asyncio
async def test_create_deletion_request_409_on_unique_index_race(monkeypatch):
    """Defense-in-depth: even if the SELECT guard misses a
    concurrent INSERT (race between two CREATE calls past the
    advisory lock), the partial unique index catches the
    exact-pair duplicate. Surface as 409, not 500."""
    async def _execute(sql, *args):
        if sql.lstrip().upper().startswith("INSERT"):
            raise asyncpg.UniqueViolationError(
                "duplicate key value violates unique constraint "
                "\"deletion_requests_active_unique_idx\""
            )
        return "SELECT 1"

    async def _fetchrow(sql, *args):
        # Overlap check passes (no active row for this scope).
        return None

    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(side_effect=_execute)
    mock_conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(target_user_id="alice")
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 409
    assert "alice" in exc.value.detail


@pytest.mark.asyncio
async def test_create_deletion_request_409_on_legacy_blank_namespace_overlap(monkeypatch):
    """Round-79: a round-77 alpha row with
    ``target_namespace=''`` (legacy data, should be NULL but
    isn't because round-77 didn't validate) must STILL block a
    new request for the same user with a specific namespace.
    The round-78 guard's ``NULLIF(BTRIM(target_namespace),
    '')`` normalization treats the legacy blank as the
    all-namespaces scope so the containment-overlap check
    catches it.

    Codex review-2 of round-78 caught the version-skew gap;
    this test pins the fix.
    """
    captured_select_sqls = []

    async def _side_effect(sql, *args):
        sql_upper = sql.lstrip().upper()
        if sql_upper.startswith("SELECT") and "FROM DELETION_REQUESTS" in sql_upper:
            captured_select_sqls.append(sql)
            # Simulate Postgres applying NULLIF(BTRIM(...))
            # to the legacy blank-namespace row in WHERE: the
            # row matches the all-namespaces predicate.
            return {
                "id": "11111111-1111-1111-1111-111111111111",
                "target_namespace": "",  # legacy blank
                "status": "confirmed",
            }
        if sql_upper.startswith("INSERT"):
            return _row()
        return None

    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(side_effect=_side_effect)
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(
        target_user_id="alice",
        target_namespace="tenant-a",
    )
    with pytest.raises(HTTPException) as exc:
        await create_deletion_request(request=body, user=_root_user())
    assert exc.value.status_code == 409
    # The 409 detail must include the existing request's id +
    # status so operators can find / progress / cancel it.
    assert "11111111-1111-1111-1111-111111111111" in exc.value.detail

    # One statement shape serves every engine, but the blank-namespace match
    # is chosen per dialect: Postgres uses the Unicode-aware
    # ``mnemos_is_blank_namespace()`` function so legacy values made of any
    # whitespace count as the whole-user scope; the other engines compare the
    # trimmed value with the empty string.
    assert captured_select_sqls, "no SELECT query observed"
    select_sql = captured_select_sqls[0]
    assert "target_namespace IS NULL" in select_sql, (
        f"overlap SELECT must treat NULL namespace as whole-user scope; "
        f"got SQL:\n{select_sql}"
    )
    assert "mnemos_is_blank_namespace(target_namespace)" in select_sql, (
        f"overlap SELECT must use mnemos_is_blank_namespace() on Postgres; "
        f"got SQL:\n{select_sql}"
    )
    # The requested namespace is a bound value in the ``?::text IS NULL`` arm.
    # The exact positional marker depends on how many status values the
    # ``status IN (...)`` guard binds ahead of it, so assert the arm generically
    # rather than pinning ``$2``.
    assert "::text IS NULL" in select_sql, (
        f"overlap SELECT must bind the requested namespace so a whole-user "
        f"request overlaps any specific one; got SQL:\n{select_sql}"
    )


@pytest.mark.asyncio
async def test_create_deletion_request_takes_advisory_lock(monkeypatch):
    """Round-78: the helper must ``SELECT pg_advisory_xact_lock(...)``
    before the SELECT-guard so concurrent CREATEs for the same
    user can't both pass the overlap check.
    """
    captured_executes = []

    async def _execute(sql, *args):
        captured_executes.append(sql)
        return None

    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(side_effect=_execute)
    mock_conn.fetchrow = _create_fetchrow_chain(
        overlap=None, inserted=_row(),
    )
    _wire_pool(monkeypatch, mock_conn)

    body = DeletionRequestCreate(target_user_id="alice")
    await create_deletion_request(request=body, user=_root_user())
    assert any(
        "PG_ADVISORY_XACT_LOCK" in sql.upper() for sql in captured_executes
    ), (
        f"create_deletion_request must take an advisory lock; "
        f"executed SQLs: {captured_executes!r}"
    )


# ── GET /admin/deletion-requests ──────────────────────────────


@pytest.mark.asyncio
async def test_list_deletion_requests_no_filters(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetch = AsyncMock(
        return_value=[
            _row(id="r-1", target_user_id="alice"),
            _row(id="r-2", target_user_id="bob", status="confirmed"),
        ]
    )
    _wire_pool(monkeypatch, mock_conn)

    result = await list_deletion_requests(_=_root_user())
    assert result.count == 2
    assert {r.id for r in result.requests} == {"r-1", "r-2"}

    # Verify the SQL-shape: no WHERE clause, ORDER BY DESC
    call_args = mock_conn.fetch.await_args
    sql = call_args.args[0]
    assert "WHERE" not in sql.upper()
    assert "ORDER BY REQUESTED_AT DESC" in sql.upper()


@pytest.mark.asyncio
async def test_list_deletion_requests_filters_by_status_and_user(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetch = AsyncMock(return_value=[])
    _wire_pool(monkeypatch, mock_conn)

    await list_deletion_requests(
        _=_root_user(),
        status="confirmed",
        target_user_id="alice",
        limit=50,
    )
    call_args = mock_conn.fetch.await_args
    sql = call_args.args[0]
    args = call_args.args[1:]
    assert "WHERE" in sql.upper()
    assert "STATUS =" in sql.upper()
    assert "TARGET_USER_ID =" in sql.upper()
    assert "confirmed" in args
    assert "alice" in args
    assert 50 in args


@pytest.mark.asyncio
async def test_list_deletion_requests_rejects_invalid_limit(monkeypatch):
    mock_conn = AsyncMock()
    _wire_pool(monkeypatch, mock_conn)
    with pytest.raises(HTTPException) as exc:
        await list_deletion_requests(_=_root_user(), limit=0)
    assert exc.value.status_code == 422
    with pytest.raises(HTTPException) as exc:
        await list_deletion_requests(_=_root_user(), limit=10000)
    assert exc.value.status_code == 422


# ── GET /admin/deletion-requests/{id} ─────────────────────────


@pytest.mark.asyncio
async def test_get_deletion_request_returns_row(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(return_value=_row(id="r-1"))
    _wire_pool(monkeypatch, mock_conn)

    result = await get_deletion_request("r-1", _=_root_user())
    assert result.id == "r-1"


@pytest.mark.asyncio
async def test_get_deletion_request_returns_404(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(return_value=None)
    _wire_pool(monkeypatch, mock_conn)
    with pytest.raises(HTTPException) as exc:
        await get_deletion_request("nope", _=_root_user())
    assert exc.value.status_code == 404


# ── POST /admin/deletion-requests/{id}/confirm ────────────────


@pytest.mark.asyncio
async def test_confirm_deletion_request_transitions_status(monkeypatch):
    confirmed_at = datetime(2026, 5, 1, 23, 0, 0, tzinfo=timezone.utc)
    mock_conn = AsyncMock()
    # The adapter runs the guarded UPDATE via ``execute`` and reads the row
    # back via ``fetchrow``; a real asyncpg execute returns a command tag
    # whose trailing integer the adapter uses for the row count.
    mock_conn.execute = AsyncMock(return_value="UPDATE 1")
    mock_conn.fetchrow = AsyncMock(
        return_value=_row(status="confirmed", confirmed_at=confirmed_at),
    )
    _wire_pool(monkeypatch, mock_conn)

    result = await confirm_deletion_request("r-1", _=_root_user())
    assert result.status == "confirmed"
    assert result.confirmed_at == confirmed_at.isoformat()


@pytest.mark.asyncio
async def test_confirm_deletion_request_404_when_missing(monkeypatch):
    mock_conn = AsyncMock()
    # The guarded UPDATE matches no row; the status pre-check then finds no
    # request either, so the route reports 404.
    mock_conn.execute = AsyncMock(return_value="UPDATE 0")
    mock_conn.fetchrow = AsyncMock(return_value=None)
    _wire_pool(monkeypatch, mock_conn)
    with pytest.raises(HTTPException) as exc:
        await confirm_deletion_request("missing-uuid", _=_root_user())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_confirm_deletion_request_409_on_terminal_state(monkeypatch):
    """Already-soft-deleted rows can't be confirmed (they're
    already past confirmation). The handler returns 409 with
    the actual current state."""
    mock_conn = AsyncMock()
    # The guarded UPDATE matches no row (status is past confirmation); the
    # status pre-check then reads the actual current state for the 409 body.
    mock_conn.execute = AsyncMock(return_value="UPDATE 0")
    mock_conn.fetchrow = AsyncMock(return_value={"status": "soft_deleted"})
    _wire_pool(monkeypatch, mock_conn)
    with pytest.raises(HTTPException) as exc:
        await confirm_deletion_request("r-1", _=_root_user())
    assert exc.value.status_code == 409
    assert "soft_deleted" in exc.value.detail


# ── POST /admin/deletion-requests/{id}/cancel ─────────────────


@pytest.mark.asyncio
async def test_cancel_deletion_request_transitions_status(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(return_value="UPDATE 1")
    mock_conn.fetchrow = AsyncMock(return_value=_row(status="cancelled"))
    _wire_pool(monkeypatch, mock_conn)
    result = await cancel_deletion_request("r-1", _=_root_user())
    assert result.status == "cancelled"


@pytest.mark.asyncio
async def test_cancel_deletion_request_409_on_soft_deleted(monkeypatch):
    """Soft-deleted rows can't be cancelled — data has already
    been (potentially) destroyed. Operators reverse those via
    a separate restore endpoint (round-78+), not cancel."""
    mock_conn = AsyncMock()
    mock_conn.execute = AsyncMock(return_value="UPDATE 0")
    mock_conn.fetchrow = AsyncMock(return_value={"status": "soft_deleted"})
    _wire_pool(monkeypatch, mock_conn)
    with pytest.raises(HTTPException) as exc:
        await cancel_deletion_request("r-1", _=_root_user())
    assert exc.value.status_code == 409
    assert "soft_deleted" in exc.value.detail


# ── POST /admin/deletion-requests/{id}/restore ───────────────


@pytest.mark.asyncio
async def test_restore_deletion_request_restores_soft_deleted_rows(monkeypatch):
    restored_at = datetime.now(timezone.utc).replace(microsecond=0)
    soft_deleted_at = restored_at - timedelta(hours=1)
    restore_by = restored_at + timedelta(days=30)
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(
        side_effect=[
            _row(
                id="00000000-0000-0000-0000-000000000001",
                target_user_id="alice",
                target_namespace="tenant-a",
                status="soft_deleted",
                soft_deleted_at=soft_deleted_at,
                restore_by=restore_by,
            ),
            _row(
                id="00000000-0000-0000-0000-000000000001",
                target_user_id="alice",
                target_namespace="tenant-a",
                status="restored",
                soft_deleted_at=soft_deleted_at,
                restore_by=restore_by,
                restored_at=restored_at,
            ),
        ]
    )
    mock_conn.fetchval = AsyncMock(return_value=False)
    mock_conn.execute = AsyncMock(return_value="UPDATE 1")
    _wire_pool(monkeypatch, mock_conn)

    result = await restore_deletion_request(
        "00000000-0000-0000-0000-000000000001",
        _=_root_user(),
    )

    assert result.status == "restored"
    assert result.restored_at == restored_at.isoformat()
    # The status transition and the scope restore both run through the
    # adapter; the scope edits re-live exactly the rows the matching sweep
    # tombstoned, scoped to alice/tenant-a at the recorded soft-delete time.
    executes = mock_conn.execute.await_args_list
    restore_updates = [
        c for c in executes if "SET deleted_at = NULL" in str(c.args[0])
    ]
    assert restore_updates, "scope restore must issue UPDATE ... SET deleted_at = NULL"
    for call in restore_updates:
        params = call.args[1:]
        assert "alice" in params
        assert "tenant-a" in params
        assert soft_deleted_at in params


@pytest.mark.asyncio
async def test_restore_deletion_request_409_when_transition_not_claimed(monkeypatch):
    """If the guarded UPDATE claims no row (a concurrent restore/purge won the
    transition), the scope must not be restored and the route reports 409."""
    soft_deleted_at = datetime.now(timezone.utc) - timedelta(hours=1)
    restore_by = datetime.now(timezone.utc) + timedelta(days=30)
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(
        return_value=_row(
            id="00000000-0000-0000-0000-000000000099",
            target_user_id="alice",
            target_namespace="tenant-a",
            status="soft_deleted",
            soft_deleted_at=soft_deleted_at,
            restore_by=restore_by,
        )
    )
    # The guarded status transition matches no row.
    mock_conn.execute = AsyncMock(return_value="UPDATE 0")
    _wire_pool(monkeypatch, mock_conn)

    with pytest.raises(HTTPException) as exc:
        await restore_deletion_request(
            "00000000-0000-0000-0000-000000000099",
            _=_root_user(),
        )

    assert exc.value.status_code == 409
    # No scope restore statement ran: only the unclaimed status UPDATE.
    executed_sql = [str(c.args[0]) for c in mock_conn.execute.await_args_list]
    assert not any("SET deleted_at = NULL" in sql for sql in executed_sql)


@pytest.mark.asyncio
async def test_restore_deletion_request_409_after_grace_window(monkeypatch):
    soft_deleted_at = datetime(2026, 5, 1, 23, 5, 0, tzinfo=timezone.utc)
    restore_by = datetime(2026, 5, 2, 23, 5, 0, tzinfo=timezone.utc)
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(
        return_value=_row(
            id="00000000-0000-0000-0000-000000000001",
            target_user_id="alice",
            status="soft_deleted",
            soft_deleted_at=soft_deleted_at,
            restore_by=restore_by,
        )
    )
    mock_conn.fetchval = AsyncMock(return_value=True)
    mock_conn.execute = AsyncMock(return_value="UPDATE 1")
    _wire_pool(monkeypatch, mock_conn)

    with pytest.raises(HTTPException) as exc:
        await restore_deletion_request(
            "00000000-0000-0000-0000-000000000001",
            _=_root_user(),
        )

    assert exc.value.status_code == 409
    assert "restore window expired" in exc.value.detail
    mock_conn.execute.assert_not_awaited()


# ── POST /admin/deletion-requests/{id}/force-purge ───────────


@pytest.mark.asyncio
async def test_force_purge_deletion_request_hard_deletes_before_restore_by(monkeypatch):
    soft_deleted_at = datetime(2026, 5, 1, 23, 5, 0, tzinfo=timezone.utc)
    restore_by = datetime(2026, 5, 31, 23, 5, 0, tzinfo=timezone.utc)
    hard_deleted_at = datetime(2026, 5, 2, 0, 0, 0, tzinfo=timezone.utc)
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(
        side_effect=[
            _row(
                id="00000000-0000-0000-0000-000000000001",
                target_user_id="alice",
                target_namespace="tenant-a",
                status="soft_deleted",
                soft_deleted_at=soft_deleted_at,
                restore_by=restore_by,
            ),
            # The account namespace, read before erasing its API keys.
            {"namespace": "tenant-a"},
            _row(
                id="00000000-0000-0000-0000-000000000001",
                target_user_id="alice",
                target_namespace="tenant-a",
                status="hard_deleted",
                soft_deleted_at=soft_deleted_at,
                restore_by=restore_by,
                hard_deleted_at=hard_deleted_at,
            ),
        ]
    )
    mock_conn.execute = AsyncMock(return_value="DELETE 1")
    _wire_pool(monkeypatch, mock_conn)

    result = await force_purge_deletion_request(
        "00000000-0000-0000-0000-000000000001",
        _=_root_user(),
    )

    assert result.id == "00000000-0000-0000-0000-000000000001"
    assert result.status == "hard_deleted"
    assert result.hard_deleted_at == hard_deleted_at.isoformat()
    executed_sql = [str(call.args[0]) for call in mock_conn.execute.await_args_list]
    # The portable hard-delete path suppresses the version snapshot, erases
    # the target's memories, and writes the audit log row — all through the
    # adapter's connection.
    assert any(sql.startswith("SET LOCAL mnemos.suppress_version_snapshot") for sql in executed_sql)
    assert any("DELETE FROM memories" in sql for sql in executed_sql)
    # The status transition to hard_deleted is one of the guarded updates.
    assert any("status = 'hard_deleted'" in sql for sql in executed_sql)
    # Every rendered statement binds exactly the parameters it declares:
    # the highest ``$N`` marker equals the number of bound values.
    for call in mock_conn.execute.await_args_list:
        sql = str(call.args[0])
        markers = [int(m[1:]) for m in re.findall(r"\$\d+", sql)]
        if markers:
            assert max(markers) == len(call.args) - 1, f"param/marker mismatch: {sql}"
    # The read-back returns the row in its terminal state.
    read_back_sql = mock_conn.fetchrow.await_args_list[-1].args[0]
    assert "FROM deletion_requests WHERE id" in read_back_sql


@pytest.mark.asyncio
async def test_force_purge_deletion_request_409_on_non_soft_deleted(monkeypatch):
    mock_conn = AsyncMock()
    mock_conn.fetchrow = AsyncMock(
        return_value=_row(
            id="00000000-0000-0000-0000-000000000001",
            target_user_id="alice",
            status="confirmed",
        )
    )
    mock_conn.execute = AsyncMock(return_value="DELETE 1")
    _wire_pool(monkeypatch, mock_conn)

    with pytest.raises(HTTPException) as exc:
        await force_purge_deletion_request(
            "00000000-0000-0000-0000-000000000001",
            _=_root_user(),
        )

    assert exc.value.status_code == 409
    assert "only 'soft_deleted' rows can be force-purged" in exc.value.detail
    mock_conn.execute.assert_not_awaited()
