"""GDPR deletion-request Phase B worker tests."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import mnemos.core.lifecycle as lifecycle
from mnemos.persistence import worker_lifecycle
from mnemos.persistence.postgres import PostgresMemoryRepository, PostgresTransaction
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.workers import deletion_request_worker as worker


def _backend_mock():
    return SimpleNamespace(transactional=MagicMock())


def _target_labels() -> set[str]:
    return {
        label
        for label, _table, _sql in (
            *worker._OWNER_NAMESPACE_SOFT_DELETE_SQL,
            *worker._SOFT_DELETE_SQL,
        )
    }


class _FakeCache:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}
        self.deleted: list[str] = []

    async def get(self, key: str):
        return self.store.get(key)

    async def setex(self, key: str, ttl: int, value: str) -> None:
        self.store[key] = value

    async def delete(self, key: str) -> None:
        self.deleted.append(key)
        self.store.pop(key, None)

    async def scan_iter(self, *, match: str, count: int):
        # CF-24: the dead ``mnemos:search:*`` invalidation sweep was
        # removed (the search cache never existed — ``_lc._cache`` is
        # hard-wired to ``None``). Fail loudly: the remaining assertions can
        # only see ``deleted``, and an empty SCAN would leave that empty too —
        # a sweep must never be issued in the first place.
        pytest.fail(f"dead search-cache SCAN sweep: scan_iter(match={match!r}, count={count})")
        yield  # pragma: no cover — keeps this an async generator


@pytest.mark.asyncio
async def test_worker_delegates_soft_delete_to_backend_lifecycle_abc(monkeypatch):
    backend = _backend_mock()
    payload = {
        "request_id": "request-1",
        "target_user_id": "alice",
        "target_namespace": None,
        "status": "soft_deleted",
        "row_counts": {"memories": 1},
        "soft_deleted_at": datetime(2026, 5, 1, tzinfo=timezone.utc),
        "restore_by": datetime(2026, 5, 31, tzinfo=timezone.utc),
        "verification_attempts": 1,
        "remaining_counts": {},
    }
    process_backend = AsyncMock(return_value=payload)
    monkeypatch.setattr(worker_lifecycle, "process_one_deletion_request", process_backend)

    result = await worker.process_one_deletion_request(backend)

    assert result == worker.DeletionRequestResult(**payload)
    process_backend.assert_awaited_once_with(
        backend,
        verify_attempts=worker.DEFAULT_VERIFY_ATTEMPTS,
        restore_days=worker.RESTORE_GRACE_DAYS,
    )


@pytest.mark.asyncio
async def test_worker_delegates_hard_delete_to_backend_lifecycle_abc(monkeypatch):
    backend = _backend_mock()
    payload = {
        "request_id": "request-1",
        "target_user_id": "alice",
        "target_namespace": "tenant-a",
        "status": "hard_deleted",
        "row_counts": {"memories": 1},
        "soft_deleted_at": datetime(2026, 5, 1, tzinfo=timezone.utc),
        "restore_by": datetime(2026, 5, 31, tzinfo=timezone.utc),
        "hard_deleted_at": datetime(2026, 6, 1, tzinfo=timezone.utc),
    }
    process_backend = AsyncMock(return_value=payload)
    monkeypatch.setattr(worker_lifecycle, "process_one_hard_deletion_request", process_backend)

    result = await worker.process_one_hard_deletion_request(backend)

    assert result == worker.DeletionRequestResult(**payload)
    process_backend.assert_awaited_once_with(backend)


@pytest.mark.asyncio
async def test_main_builds_and_closes_configured_persistence_backend(monkeypatch):
    backend = SimpleNamespace(close=AsyncMock())
    build_backend = AsyncMock(return_value=("sqlite", backend))
    loop = AsyncMock()
    monkeypatch.setattr(lifecycle, "build_configured_persistence_backend", build_backend)
    monkeypatch.setattr(worker, "deletion_request_worker_loop", loop)

    await worker.main(phase="hard_delete")

    build_backend.assert_awaited_once_with()
    loop.assert_awaited_once_with(backend, phase="hard_delete")
    backend.close.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_worker_soft_delete_is_namespace_scoped():
    from mnemos.persistence.deletion_ops import soft_delete_target

    conn = AsyncMock()
    conn.execute = AsyncMock(return_value="UPDATE 0")

    counts = await soft_delete_target(conn, "alice", "tenant-a")

    assert set(counts) == _target_labels()
    assert all(call.args[1] == "alice" for call in conn.execute.await_args_list)
    assert all(call.args[2] == "tenant-a" for call in conn.execute.await_args_list)
    assert all("namespace = $2::text" in call.args[0] for call in conn.execute.await_args_list)


@pytest.mark.asyncio
async def test_worker_batch_uses_backend_for_each_request(monkeypatch):
    backend = _backend_mock()
    process = AsyncMock(
        side_effect=[
            worker.DeletionRequestResult(
                request_id="request-1",
                target_user_id="alice",
                target_namespace=None,
                status="soft_deleted",
                row_counts={"memories": 1},
                soft_deleted_at=None,
                restore_by=None,
            ),
            None,
        ]
    )
    monkeypatch.setattr(worker, "process_one_deletion_request", process)

    assert await worker.process_deletion_requests(backend, batch_size=2) == {
        "memories": 1,
        "requests": 1,
    }
    assert process.await_args_list[0].args == (backend,)


@pytest.mark.asyncio
async def test_hard_delete_locks_identities_before_audit_and_removal(monkeypatch):
    from mnemos.persistence import memory_references
    from mnemos.workers import audit_sealer

    conn = AsyncMock()
    del conn.conn  # a driver connection has no inner one
    conn.execute.return_value = "DELETE 1"
    conn.fetchrow.return_value = {"namespace": "tenant-a"}
    events = []

    async def audit(*args, **kwargs):
        assert "pg_advisory_xact_lock" in conn.execute.await_args_list[0].args[0]
        events.append("audit")

    monkeypatch.setattr(audit_sealer, "audit_chain_enabled", lambda: True)
    monkeypatch.setattr(worker_lifecycle, "_audit_scope", audit)
    monkeypatch.setattr(
        memory_references, "release_swept_references_on_postgres",
        AsyncMock(side_effect=lambda *args: events.append("release")),
    )
    log = AsyncMock(side_effect=lambda *args, **kwargs: events.append("log"))
    monkeypatch.setattr(worker, "log_target_memory_deletions", log)
    await worker.hard_delete_target(conn, "alice", "tenant-a", invalidate_cache=False)
    assert events == ["audit", "release", "log"]


@pytest.mark.asyncio
async def test_restore_audits_the_vector_state_after_cleanup(monkeypatch):
    conn = AsyncMock()
    conn.fetch.return_value = [{"id": "m_live"}]
    conn.execute.return_value = "UPDATE 1"
    stamp = datetime(2026, 5, 1, tzinfo=timezone.utc)
    cleanup = AsyncMock(return_value=["m_live"])
    monkeypatch.setattr(PostgresMemoryRepository, "forget_foreign_vectors", cleanup)

    async def audit(ops, owner, namespace, predicate, op, timestamp, *, include_replicas):
        cleanup.assert_awaited_once_with(ops.tx, ["m_live"])
        assert (owner, namespace, predicate, op, timestamp) == ("alice", "tenant-a", "deleted_at = ?", "update", stamp)
        assert include_replicas
        assert all("SET deleted_at = NULL" not in call.args[0] for call in conn.execute.await_args_list)

    capture = AsyncMock(side_effect=audit)
    monkeypatch.setattr(worker_lifecycle, "_audit_scope", capture)
    await worker.restore_soft_deleted_target(conn, "alice", "tenant-a", stamp, invalidate_cache=False)
    capture.assert_awaited_once()


@pytest.mark.asyncio
async def test_restore_target_reverses_only_the_soft_delete_batch_timestamp(monkeypatch):
    prepare = AsyncMock(return_value=[])
    monkeypatch.setattr(PostgresMemoryRepository, "forget_foreign_vectors", prepare)
    soft_deleted_at = datetime(2026, 5, 1, 23, 5, 0, tzinfo=timezone.utc)
    conn = AsyncMock()
    conn.fetch.return_value = [{"id": "m_live"}]
    conn.execute = AsyncMock(return_value="UPDATE 1")

    counts = await worker.restore_soft_deleted_target(
        conn,
        "alice",
        "tenant-a",
        soft_deleted_at,
    )

    assert "archived_at IS NULL" in conn.fetch.await_args.args[0]
    assert conn.fetch.await_args.args[1:] == ("alice", "tenant-a", soft_deleted_at)
    assert prepare.await_args.args[1] == ["m_live"]
    assert counts == {label: 1 for label in _target_labels()}
    lock, *updates = conn.execute.await_args_list
    assert "pg_advisory_xact_lock" in lock.args[0]
    assert len(updates) == len(_target_labels())
    assert all("SET deleted_at = NULL" in call.args[0] for call in updates)
    assert all("$3::timestamptz" in call.args[0] for call in updates)
    assert all(call.args[3] == soft_deleted_at for call in updates)


@pytest.mark.asyncio
async def test_restore_target_drops_stats_cache_but_never_scans_search(monkeypatch):
    cache = _FakeCache()
    cache.store["mnemos:search:primed"] = '{"count":1,"memories":[]}'
    cache.store["stats:global"] = "{}"
    cache.store["stats:global:v2"] = "{}"
    monkeypatch.setattr(lifecycle, "_cache", cache)
    conn = AsyncMock()
    conn.execute = AsyncMock(return_value="UPDATE 1")

    await worker.restore_soft_deleted_target(
        conn,
        "alice",
        "tenant-a",
        datetime(2026, 5, 1, 23, 5, 0, tzinfo=timezone.utc),
    )

    assert "mnemos:search:primed" not in cache.deleted
    assert "stats:global" in cache.deleted
    assert "stats:global:v2" in cache.deleted


@pytest.mark.asyncio
async def test_worker_hard_delete_drops_stats_cache_but_never_scans_search(monkeypatch):
    cache = _FakeCache()
    cache.store["mnemos:search:primed"] = '{"count":1,"memories":[]}'
    cache.store["stats:global"] = "{}"
    cache.store["stats:global:v2"] = "{}"
    monkeypatch.setattr(lifecycle, "_cache", cache)
    payload = {
        "request_id": "request-1",
        "target_user_id": "alice",
        "target_namespace": "tenant-a",
        "status": "hard_deleted",
        "row_counts": {},
        "soft_deleted_at": None,
        "restore_by": None,
        "hard_deleted_at": None,
    }
    monkeypatch.setattr(
        worker_lifecycle,
        "process_one_hard_deletion_request",
        AsyncMock(return_value=payload),
    )

    await worker.process_one_hard_deletion_request(_backend_mock())

    assert "mnemos:search:primed" not in cache.deleted
    assert "stats:global" in cache.deleted
    assert "stats:global:v2" in cache.deleted


def test_hard_delete_sql_order_keeps_fk_children_before_parents():
    labels = [label for label, _table, _sql in worker._HARD_DELETE_SQL]

    assert labels[:5] == [
        "memory_versions",
        "memory_branches",
        "session_messages",
        "session_memory_injections",
        "graeae_audit_log",
    ]
    assert labels[5:9] == [
        "memory_archive",
        "memories",
        "sessions",
        "graeae_consultations",
    ]
    assert labels[9:13] == ["kg_triples", "journal", "entities", "state"]
    # Identity and credential rows are erased after these, by the shared helper.
    assert len(labels) == 13


@pytest.mark.asyncio
@pytest.mark.parametrize("namespace", ["tenant-a", None])
async def test_hard_delete_erases_credentials_after_the_memory_scope(namespace):
    conn = AsyncMock()
    del conn.conn
    conn.execute = AsyncMock(return_value="DELETE 1")
    conn.fetch = AsyncMock(return_value=[])
    conn.fetchrow = AsyncMock(return_value={"namespace": "tenant-a"})

    counts = await worker.hard_delete_target(conn, "alice", namespace, invalidate_cache=False)

    sql = [str(call.args[0]) for call in conn.execute.await_args_list]

    def at(prefix):
        return next(i for i, text in enumerate(sql) if text.lstrip().startswith(prefix))

    memories = at("DELETE FROM memories")
    revoke = at("UPDATE api_keys SET revoked = TRUE")
    keys = at("DELETE FROM api_keys")
    assert memories < revoke < keys
    assert "api_keys" in counts
    account = ("oauth_sessions", "oauth_identities", "user_groups", "users")
    if namespace is None:
        order = [at(f"DELETE FROM {table}") for table in account]
        assert [keys, *order] == sorted([keys, *order])
    else:
        assert not any(text.startswith(f"DELETE FROM {table}") for text in sql for table in account)


def test_hard_delete_live_row_count_covers_identity_tables():
    """Verification must check the identity tables too -- otherwise the
    sweep+verify loop can pass on the first pass and still leave active
    credentials / OAuth rows behind.
    """
    labels = {label for label, _sql in worker._LIVE_ROW_COUNT_SQL}
    assert "api_keys" in labels
    assert "oauth_sessions" in labels
    assert "oauth_identities" in labels
    assert "user_groups" in labels
    assert "users" in labels


@pytest.mark.asyncio
async def test_memory_read_path_filters_soft_deleted_rows():
    conn = AsyncMock()
    conn.fetchrow = AsyncMock(return_value=None)
    tx = PostgresTransaction(conn, MagicMock())
    visibility = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
    )

    row = await PostgresMemoryRepository().get_memory(
        tx,
        "mem-soft-deleted",
        visibility=visibility,
    )

    assert row is None
    sql = conn.fetchrow.await_args.args[0]
    assert "FROM memories WHERE id=$1 AND deleted_at IS NULL" in sql
