"""SQLite session update-metrics fence: scoped misses raise SessionNotFound."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mnemos.persistence.base import SessionNotFound


@pytest.fixture
def backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    return SqliteBackend(
        tmp_path / "session-metrics-fence.sqlite3",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=3)),
    )


async def _new_session(backend, user_id="alice", namespace="alice-ns"):
    async with backend.transactional() as tx:
        session = await backend.sessions.create_session(
            tx, user_id=user_id, namespace=namespace, model="example", initial_context=None
        )
    return session["id"]


@pytest.mark.asyncio
async def test_session_update_metrics_fence_advances_counters_for_live_session(backend):
    await backend.open()
    try:
        sid = await _new_session(backend)
        async with backend.transactional() as tx:
            await backend.sessions.update_metrics(
                tx, session_id=sid, user_id="alice", namespace="alice-ns", tokens_used=7
            )
        async with backend.transactional() as tx:
            row = await backend.sessions.get_session(tx, sid, "alice", "alice-ns")
        assert (row["message_count"], row["total_tokens"]) == (2, 7)
    finally:
        await backend.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "user_id,namespace,session_id",
    [
        ("alice", "alice-ns", "missing"),
        ("mallory", "alice-ns", None),
        ("alice", "other-ns", None),
    ],
)
async def test_session_update_metrics_fence_rejects_scoped_miss(backend, user_id, namespace, session_id):
    await backend.open()
    try:
        sid = await _new_session(backend)
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.update_metrics(
                    tx,
                    session_id=session_id if session_id is not None else sid,
                    user_id=user_id,
                    namespace=namespace,
                    tokens_used=5,
                )
        async with backend.transactional() as tx:
            row = await backend.sessions.get_session(tx, sid, "alice", "alice-ns")
        assert (row["message_count"], row["total_tokens"]) == (0, 0)
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_session_update_metrics_fence_rejects_deleted_session(backend):
    await backend.open()
    try:
        sid = await _new_session(backend)
        async with backend.transactional() as tx:
            assert await backend.sessions.delete_session(tx, sid, "alice", "alice-ns")
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.update_metrics(
                    tx, session_id=sid, user_id="alice", namespace="alice-ns", tokens_used=5
                )
    finally:
        await backend.close()
