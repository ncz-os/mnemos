"""SQLite session memory injection: the fenced INSERT ... SELECT binds every placeholder."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from mnemos.persistence.base import SessionNotFound


@pytest.fixture
def backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    return SqliteBackend(
        tmp_path / "session-injection.sqlite3",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=3)),
    )


async def _memories(backend, *ids):
    from mnemos.persistence.sqlite import _execute

    async with backend.transactional() as tx:
        for memory_id in ids:
            await _execute(
                tx.conn,
                "INSERT INTO memories (id, content, category, owner_id, namespace, created, quality_rating) "
                "VALUES (?, 'x', 'facts', 'alice', 'alice-ns', CURRENT_TIMESTAMP, 75)",
                (memory_id,),
            )


async def _new_session(backend, user_id="alice", namespace="alice-ns"):
    async with backend.transactional() as tx:
        session = await backend.sessions.create_session(
            tx, user_id=user_id, namespace=namespace, model="example", initial_context=None
        )
        message_id = await backend.sessions.add_message(
            tx, session_id=session["id"], role="user", content="hello"
        )
    return session["id"], message_id


@pytest.mark.asyncio
@pytest.mark.parametrize("scoped", [False, True])
async def test_injection_writes_rows_for_a_live_session(backend, scoped):
    await backend.open()
    try:
        sid, mid = await _new_session(backend)
        await _memories(backend, "m1", "m2")
        kwargs = {"user_id": "alice", "namespace": "alice-ns"} if scoped else {}
        async with backend.transactional() as tx:
            await backend.sessions.add_memory_injections(
                tx, session_id=sid, message_id=mid, memory_ids=["m1", "m2"], **kwargs
            )
        async with backend.transactional() as tx:
            assert sorted(await backend.sessions.list_injected_memory_ids(tx, sid)) == ["m1", "m2"]
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_injection_scoped_miss_raises_and_rolls_back_the_batch(backend):
    await backend.open()
    try:
        sid, mid = await _new_session(backend)
        await _memories(backend, "m1", "m2")
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.add_memory_injections(
                    tx,
                    session_id=sid,
                    message_id=mid,
                    memory_ids=["m1", "m2"],
                    user_id="mallory",
                    namespace="alice-ns",
                )
        async with backend.transactional() as tx:
            assert await backend.sessions.list_injected_memory_ids(tx, sid) == []
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_injection_for_an_unknown_session_raises(backend):
    await backend.open()
    try:
        _, mid = await _new_session(backend)
        await _memories(backend, "m1")
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.add_memory_injections(
                    tx, session_id="missing", message_id=mid, memory_ids=["m1"]
                )
    finally:
        await backend.close()
