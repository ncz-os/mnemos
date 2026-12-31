"""CROSS-T33: non-memory deletion fence contract (KG / journal / state / entities / sessions).

The deletion request's own ``(target_user_id, target_namespace)`` scope is
the fence unit: every one of these surfaces carries an owner + namespace pair
and is erased by that pair, so a write onto a scope with an in-flight request
(``sweep_verifying`` / ``soft_deleted`` / ``hard_deleting``) must be refused
with 409 before any row lands. Unrelated owner/namespace writes are untouched.

Runs on SQLite always, and on every engine whose DSN env var is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``), following
``tests/persistence/test_model_registry_contract.py``. Skips name the missing
variable; nothing passes silently.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from mnemos.persistence.base import DELETION_FENCE_ACTIVE_STATUSES
from tests.persistence._test_purge import purge_owned_deletion_requests

DSN_ENVS = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

ALL_BACKENDS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")


async def _sqlite_handle(tmp_path: Any) -> AsyncIterator[Any]:
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    # SQLite arms are fresh tmp databases: the local default mirrors the
    # historical value; no live column exists to read.
    settings = provisioned_settings()
    backend = SqliteBackend(tmp_path / "deletion-fence-contract.db", settings)
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


@pytest_asyncio.fixture(params=[pytest.param(name, id=name) for name in ALL_BACKENDS])
async def live_backend(request: Any, tmp_path: Any) -> AsyncIterator[Any]:
    name = request.param
    if name == "sqlite":
        async for backend in _sqlite_handle(tmp_path):
            yield backend
        return
    env = DSN_ENVS[name]
    dsn = os.environ.get(env)
    if not dsn:
        pytest.skip(f"{name} backend not configured — set {env} to a live database to run this arm")
    backend = await _open_backend(name, dsn)
    try:
        yield backend
    finally:
        await backend.close()


async def _open_backend(name: str, dsn: str) -> Any:
    # Build through the canonical factory so schema ensure and pool setup match
    # production on every live engine. The embedding width follows the live
    # column through the shared helper (never a pinned literal): the loud
    # startup check refuses a configured width that disagrees with the
    # provisioned column, and the shared test databases are provisioned at
    # the fleet width. Oracle and Db2 also carry the per-backend selection
    # shortcut (ORACLE_DSN / DB2_DSN) beside MNEMOS_DATABASE_DSN, so this arm
    # stays on its own engine even when a settings memo is already built.
    from tests.persistence._embedding_dim import build_live_backend, selection_extra_env

    return await build_live_backend(name, dsn, extra_env=selection_extra_env(name, dsn))


def _ts(text: str, *, dialect: Any) -> Any:
    """A timestamp parameter each driver accepts: text on SQLite, a datetime elsewhere."""
    from datetime import datetime

    value = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    return text if str(getattr(dialect, "name", dialect)).lower() == "sqlite" else value


def _request_id_for_dialect(dialect: str) -> str:
    """A deletion_requests id the target engine's ``id`` column accepts.

    PostgreSQL declares ``deletion_requests.id`` as ``UUID`` (the v4.2
    migration), so the seeded id must be a real uuid or asyncpg refuses the
    bind before the statement ever reaches the server. Every other shipped
    engine declares ``id`` as text/VARCHAR2, so the short ``req-<hex>``
    form stays valid there.
    """
    if dialect == "postgres":
        return str(uuid.uuid4())
    return "req-" + uuid.uuid4().hex[:8]


async def _seed_active_request(backend: Any, owner: str, namespace: str | None) -> str:
    """Insert a mid-deletion request row directly; returns its id."""
    async with backend.transactional() as tx:
        # Backend-neutral path: render through worker_lifecycle._Ops so the
        # same statement runs on all six engines. The deletion_requests table
        # has a unique key on (target_user_id, target_namespace) on every
        # engine, so a row left by an earlier run would collide with a fresh
        # insert: remove any row this contract owns before inserting, so a
        # rerun against a shared live database starts clean.
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(
            "DELETE FROM deletion_requests WHERE target_user_id = ? AND "
            "((target_namespace = ?) OR (target_namespace IS NULL AND ? IS NULL))",
            owner,
            namespace,
            namespace,
        )
        request_id = _request_id_for_dialect(ops.dialect)
        await ops.execute(
            "INSERT INTO deletion_requests (id, target_user_id, target_namespace,"
            " requested_by, status, soft_deleted_at, restore_by)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            request_id,
            owner,
            namespace,
            "root",
            "soft_deleted",
            _ts("2026-01-01 00:00:00", dialect=ops.dialect),
            _ts("2026-02-01 00:00:00", dialect=ops.dialect),
        )
    return request_id


async def _sql(backend: Any, sql: str, params: tuple = ()) -> None:
    """Run one ``?``-style statement on the engine's own pool and commit."""
    async with backend.transactional() as tx:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


def _raw_postgres_connection(tx: Any) -> Any:
    """The borrowed asyncpg connection inside a backend transaction handle.

    Legacy PostgreSQL route paths fence with this bare connection (see
    ``mnemos/api/routes/entities.py`` / ``kg.py``:
    ``async with get_pool_manager().transactional() as conn`` followed by
    ``assert_scope_not_deleting(..., tx=conn)``), so the adapter's raw-handle
    branch is exercised by passing it straight to the repository.
    """
    conn = getattr(tx, "conn", None)
    assert conn is not None, f"{type(tx).__name__} exposes no .conn"
    return conn


async def _delete_seeded_request(backend: Any, owner: str, namespace: str | None) -> None:
    """Remove the seeded request row; safe when nothing exists."""
    await purge_owned_deletion_requests(_sql, backend, owner=owner, namespace=namespace)


@pytest.mark.asyncio
async def test_active_statuses_are_the_fence_states() -> None:
    assert tuple(DELETION_FENCE_ACTIVE_STATUSES) == (
        "sweep_verifying",
        "soft_deleted",
        "hard_deleting",
    )


@pytest.mark.asyncio
async def test_all_six_facades_expose_deletion_fence() -> None:
    for module, cls_name in (
        ("mnemos.persistence.sqlite", "SqliteBackend"),
        ("mnemos.persistence.postgres", "PostgresBackend"),
        ("mnemos.persistence.mysql", "MysqlBackend"),
        ("mnemos.persistence.mariadb", "MariadbBackend"),
        ("mnemos.persistence.oracle", "OracleBackend"),
        ("mnemos.persistence.db2", "Db2Backend"),
    ):
        import importlib

        module_obj = importlib.import_module(module)
        cls = getattr(module_obj, cls_name)
        assert isinstance(getattr(cls, "deletion_fence", None), property), module
        returned = cls.deletion_fence.fget.__annotations__.get("return")
        assert "DeletionFenceRepository" in str(returned), (module, returned)


@pytest.mark.asyncio
async def test_fence_probe_sees_seeded_request(live_backend: Any) -> None:
    owner = "fence-" + uuid.uuid4().hex[:8]
    namespace = "ns-" + uuid.uuid4().hex[:8]
    await _seed_active_request(live_backend, owner, namespace)
    try:
        async with live_backend.transactional() as tx:
            row = await live_backend.deletion_fence.active_for_scope(
                tx, target_user_id=owner, target_namespace=namespace
            )
        assert row is not None
        assert row["status"] == "soft_deleted"
    finally:
        await _delete_seeded_request(live_backend, owner, namespace)


@pytest.mark.asyncio
async def test_fence_probe_isolates_unrelated_scope(live_backend: Any) -> None:
    owner = "fence-" + uuid.uuid4().hex[:8]
    namespace = "ns-" + uuid.uuid4().hex[:8]
    await _seed_active_request(live_backend, owner, namespace)
    try:
        async with live_backend.transactional() as tx:
            assert (
                await live_backend.deletion_fence.active_for_scope(
                    tx, target_user_id="someone-else", target_namespace=namespace
                )
                is None
            )
            assert (
                await live_backend.deletion_fence.active_for_scope(
                    tx, target_user_id=owner, target_namespace="other-ns"
                )
                is None
            )
    finally:
        await _delete_seeded_request(live_backend, owner, namespace)


@pytest.mark.asyncio
async def test_fence_blocks_matching_write_but_not_unrelated(live_backend: Any) -> None:
    """Race fence activation against writes in actual transactions.

    Seeds a confirmed-scope deletion, then runs the write and the fence in
    one transaction per scope: the matching scope raises (fence fires), the
    unrelated scope writes cleanly. The domain helper is the caller, so this
    pins the refusal shape (409) and per-scope isolation together.
    """
    from fastapi import HTTPException

    from mnemos.domain.deletion_fence import assert_no_active_deletion

    owner = "fence-" + uuid.uuid4().hex[:8]
    namespace = "ns-" + uuid.uuid4().hex[:8]
    await _seed_active_request(live_backend, owner, namespace)
    try:
        async with live_backend.transactional() as tx:
            with pytest.raises(HTTPException) as exc:
                await assert_no_active_deletion(live_backend, owner_id=owner, namespace=namespace, tx=tx)
            assert exc.value.status_code == 409
        async with live_backend.transactional() as tx:
            await assert_no_active_deletion(live_backend, owner_id="someone-else", namespace=namespace, tx=tx)
    finally:
        await _delete_seeded_request(live_backend, owner, namespace)


@pytest.mark.asyncio
async def test_fence_probe_runs_on_a_raw_postgres_handle(live_backend: Any) -> None:
    """Legacy PostgreSQL routes pass the borrowed connection itself, not a
    wrapper: ``PoolManager.transactional`` yields the connection, so
    ``assert_scope_not_deleting(..., tx=conn)`` reaches this repository with a
    bare asyncpg connection and no ``tx.conn`` attribute. The adapter builds
    its ops from that handle directly and must run the scope lock and the
    probe on it: fenced scope -> 409, unrelated scope -> accepted.
    """
    from fastapi import HTTPException

    from mnemos.domain.deletion_fence import assert_no_active_deletion

    if getattr(live_backend, "backend_name", None) != "postgres":
        pytest.skip("the borrowed-connection shape is PostgreSQL-only")
    owner = "fence-" + uuid.uuid4().hex[:8]
    namespace = "ns-" + uuid.uuid4().hex[:8]
    await _seed_active_request(live_backend, owner, namespace)
    try:
        async with live_backend.transactional() as tx:
            raw = _raw_postgres_connection(tx)
            assert not hasattr(raw, "conn"), "the legacy handle IS the connection"
            with pytest.raises(HTTPException) as exc:
                await assert_no_active_deletion(live_backend, owner_id=owner, namespace=namespace, tx=raw)
            assert exc.value.status_code == 409
            await assert_no_active_deletion(live_backend, owner_id="someone-else", namespace=namespace, tx=raw)
    finally:
        await _delete_seeded_request(live_backend, owner, namespace)


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["journal", "state-api", "state-manager", "session-create"])
async def test_scoped_create_and_update_fence(live_backend, monkeypatch, path):
    from fastapi import HTTPException

    from mnemos.api import persistence_helpers
    from mnemos.api.routes import journal, sessions, state
    from mnemos.core.auth_context import UserContext
    from mnemos.domain.memory_categorization.state import StateManager
    from mnemos.domain.models import SessionRequest

    backend = live_backend
    owner = "fence-" + uuid.uuid4().hex[:8]
    manager = StateManager(backend=backend)
    monkeypatch.setattr(persistence_helpers, "require_write_allowed", lambda: None)
    monkeypatch.setattr(journal, "backend_or_503", lambda: backend)
    monkeypatch.setattr(state, "require_state_backend", lambda: backend)
    monkeypatch.setattr(sessions, "require_write_allowed", lambda: None)
    monkeypatch.setattr(sessions, "require_sessions_backend", lambda: backend)

    async def write(namespace, value):
        user = UserContext(user_id=owner, namespace=namespace, group_ids=[], role="user", authenticated=True)
        if path == "journal":
            return await journal.create_journal_entry(
                journal.JournalCreateRequest(topic="contract", content=value), user, None, None
            )
        if path == "state-api":
            return await state.set_state("contract", state.StateSetRequest(value=value), user, None, None)
        if path == "state-manager":
            await manager.set("contract", value, user=user)
            return await manager.get("contract", user=user)
        return await sessions.create_session(SessionRequest(initial_context=value), user)

    try:
        if path == "session-create":
            await _seed_session_user(backend, owner)
        await write("blocked", "original")
        await _seed_active_request(backend, owner, "blocked")
        with pytest.raises(HTTPException) as exc:
            await write("blocked", "new")
        assert exc.value.status_code == 409
        assert "active deletion request" in exc.value.detail
        assert await write("other", "allowed")
        if path.startswith("state"):
            async with backend.transactional() as tx:
                row = await backend.state_kv.get(tx, "contract", owner_id=owner, namespace="blocked")
            assert "original" in row["value"]
    finally:
        await _delete_seeded_request(backend, owner, "blocked")
        await _purge_write_contract(backend, owner)


async def _seed_session_user(backend, owner):
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional() as tx:
        dialect = transaction_dialect(tx)
        if dialect == "postgres":
            # PostgreSQL has a foreign key from chat sessions to users.
            await _Ops(tx, dialect).execute("INSERT INTO users (id) VALUES (?)", owner)


async def _purge_write_contract(backend, owner):
    for sql in (
        "DELETE FROM session_memory_injections WHERE session_id IN (SELECT id FROM sessions WHERE user_id = ?)",
        "DELETE FROM session_messages WHERE session_id IN (SELECT id FROM sessions WHERE user_id = ?)",
        "DELETE FROM sessions WHERE user_id = ?",
        "DELETE FROM state WHERE owner_id = ?",
        "DELETE FROM journal WHERE owner_id = ?",
        "DELETE FROM memories WHERE owner_id = ?",
        "DELETE FROM users WHERE id = ?",
    ):
        await _sql(backend, sql, (owner,))


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["user-message", "memory-injections", "assistant-and-metrics"])
async def test_session_turn_fences_each_write_transaction(live_backend, monkeypatch, stage):
    from fastapi import HTTPException

    from mnemos.api.routes import sessions
    from mnemos.core.auth_context import UserContext
    from mnemos.domain.models import SessionMessage
    from tests.persistence._provenance_support import memory_kwargs

    backend = live_backend
    owner = "fence-" + uuid.uuid4().hex[:8]
    user = UserContext(user_id=owner, namespace="chat", group_ids=[], role="user", authenticated=True)
    memory_id = str(uuid.uuid4())

    async def search(*args, **kwargs):
        if stage == "memory-injections":
            await _seed_active_request(backend, owner, "chat")
        return [{"id": memory_id, "content": "context"}]

    async def provider(*args, **kwargs):
        if stage == "assistant-and-metrics":
            await _seed_active_request(backend, owner, "chat")
        return "response"

    repo = backend.sessions
    fence_repo = backend.deletion_fence
    active_for_scope = fence_repo.active_for_scope
    add_message = repo.add_message
    last_probe_tx = None

    async def record_probe(tx, **kwargs):
        nonlocal last_probe_tx
        last_probe_tx = tx
        return await active_for_scope(tx, **kwargs)

    async def record_message(tx, **kwargs):
        assert tx is last_probe_tx, "session message must share its fence transaction"
        return await add_message(tx, **kwargs)

    monkeypatch.setattr(fence_repo, "active_for_scope", record_probe)
    if stage == "user-message":
        monkeypatch.setattr(repo, "add_message", record_message)
    monkeypatch.setattr(sessions, "require_sessions_backend", lambda: backend)
    monkeypatch.setattr(sessions, "require_write_allowed", lambda: None)
    monkeypatch.setattr(sessions, "_search_mnemos_context", search)
    monkeypatch.setattr(sessions, "_route_to_provider", provider)

    try:
        await _seed_session_user(backend, owner)
        async with backend.transactional() as tx:
            await backend.memories.insert_memory(tx, **memory_kwargs(memory_id, owner_id=owner, namespace="chat"))
            session = await repo.create_session(tx, user_id=owner, namespace="chat", model="test", initial_context=None)
        sid = session["id"]
        if stage == "user-message":
            await _seed_active_request(backend, owner, "chat")

        request = SessionMessage(role="user", content="question")
        with pytest.raises(HTTPException) as exc:
            await sessions.add_session_message(sid, request, None, user)
        assert exc.value.status_code == 409
        assert "active deletion request" in exc.value.detail
        async with backend.transactional() as tx:
            rows = await repo.fetch_provider_history(tx, sid)
            assert [row["role"] for row in rows] == ([] if stage == "user-message" else ["user"])
            assert (await repo.get_session(tx, sid, owner, "chat"))["message_count"] == 0
            if stage == "memory-injections":
                assert not await repo.list_injected_memory_ids(tx, sid)

        await _delete_seeded_request(backend, owner, "chat")

        async def unfenced_search(*args, **kwargs):
            return [{"id": memory_id, "content": "context"}]

        async def unfenced_provider(*args, **kwargs):
            return "response"

        monkeypatch.setattr(sessions, "_search_mnemos_context", unfenced_search)
        monkeypatch.setattr(sessions, "_route_to_provider", unfenced_provider)
        response = await sessions.add_session_message(sid, request, None, user)
        assert response.content == "response"
        assert response.memories_injected == 1
        async with backend.transactional() as tx:
            assert (await repo.get_session(tx, sid, owner, "chat"))["message_count"] == 2
    finally:
        await _delete_seeded_request(backend, owner, "chat")
        await _purge_write_contract(backend, owner)


async def _live(backend: Any, table: str, column: str, memory_id: str) -> tuple[int, int]:
    """(rows, rows without ``deleted_at``) of one memory in one table."""
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        total = await ops.scalar(f"SELECT COUNT(*) FROM {table} WHERE {column} = ?", memory_id)
        live = await ops.scalar(
            f"SELECT COUNT(*) FROM {table} WHERE {column} = ? AND deleted_at IS NULL", memory_id
        )
    return int(total or 0), int(live or 0)


@pytest.mark.asyncio
async def test_a_request_over_replicas_covers_only_local_rows(live_backend: Any, monkeypatch: Any) -> None:
    """The audit, the sweep and the verification agree on which rows a request covers."""
    from mnemos.persistence import worker_lifecycle as wl

    audited: list[tuple[str, str]] = []

    async def record(tx: Any, *, op: str, memory_id_str: str, **_: Any) -> None:
        audited.append((op, str(memory_id_str)))

    monkeypatch.delenv("MNEMOS_FEDERATION_REPLICA_FENCE", raising=False)
    monkeypatch.setattr("mnemos.core.config.audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr("mnemos.audit.route_helper.write_transaction_audit", record)
    tag = uuid.uuid4().hex[:10]
    owner, local, replica = f"fed-{tag}", f"mem_local_{tag}", f"fed:peer:{tag}"
    async with live_backend.transactional() as tx:
        ops = wl._Ops(tx, wl.transaction_dialect(tx))
        for memory_id in (local, replica):
            await live_backend.memories.insert_memory(
                tx,
                memory_id=memory_id,
                content=f"plain text {memory_id}",
                category="facts",
                subcategory=None,
                metadata_json="{}",
                quality_rating=75,
                owner_id=owner,
                namespace="shared",
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                verbatim_content=None,
                created=None,
                updated=None,
            )
        await ops.execute("UPDATE memories SET federation_source = ? WHERE id = ?", "peer", replica)
        request_id = _request_id_for_dialect(ops.dialect)
        await ops.execute(
            "INSERT INTO deletion_requests (id, target_user_id, target_namespace, requested_by, status, confirmed_at)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            request_id,
            owner,
            "shared",
            "root",
            "confirmed",
            _ts("2001-01-01 00:00:00", dialect=ops.dialect),
        )
    before = {
        table: await _live(live_backend, table, column, replica)
        for table, column in (("memories", "id"), ("memory_versions", "memory_id"), ("memory_branches", "memory_id"))
    }
    assert before["memories"] == (1, 1)
    try:
        result = await wl.process_one_deletion_request(live_backend, verify_attempts=2, restore_days=30)
        assert result is not None and result["request_id"] == request_id
        # A replica left in place does not hold the request back.
        assert (result["status"], result["verification_attempts"]) == ("soft_deleted", 1)
        assert result["row_counts"]["memories"] == 1
        assert audited == [("delete", local)]
        assert await _live(live_backend, "memories", "id", local) == (1, 0)

        audited.clear()
        async with live_backend.transactional() as tx:
            await wl.hard_delete_target(
                tx, {"id": request_id, "target_user_id": owner, "target_namespace": "shared", "requested_by": "root"}
            )
        assert audited == [("delete", local)]
        assert await _live(live_backend, "memories", "id", local) == (0, 0)
        for table, column in (("memories", "id"), ("memory_versions", "memory_id"), ("memory_branches", "memory_id")):
            assert await _live(live_backend, table, column, replica) == before[table], table
    finally:
        async with live_backend.transactional() as tx:
            ops = wl._Ops(tx, wl.transaction_dialect(tx))
            await ops.execute("DELETE FROM deletion_requests WHERE target_user_id = ?", owner)
            await ops.execute("DELETE FROM deletion_log WHERE owner_id = ?", owner)
            for table in ("memory_branches", "memory_versions"):
                await ops.execute(f"DELETE FROM {table} WHERE memory_id IN (?, ?)", local, replica)
            await ops.execute("DELETE FROM memories WHERE owner_id = ?", owner)
            await ops.execute("DELETE FROM memory_versions WHERE memory_id IN (?, ?)", local, replica)
