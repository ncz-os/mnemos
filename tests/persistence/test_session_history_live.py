"""Validate session history on configured disposable database services."""

import os
from uuid import uuid4

import pytest

from mnemos.persistence.base import SessionNotFound


@pytest.mark.asyncio
@pytest.mark.parametrize("engine,dialect", [("oracle", "compat"), ("db2", "compat"), ("db2", "native")])
async def test_session_history_contract(engine, dialect, monkeypatch):
    dsn = os.getenv(f"MNEMOS_TEST_{engine.upper()}_DSN")
    if not dsn:
        pytest.skip("requires a configured disposable database service")
    from mnemos.core.config import get_settings
    from mnemos.core import lifecycle

    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    # The per-engine env shortcut is read live at backend-selection time, so it
    # selects the engine even when get_settings() was cached before setenv.
    # MNEMOS_DATABASE_DSN alone could fall back to the profile default (sqlite).
    monkeypatch.setenv(f"{engine.upper()}_DSN", dsn)
    monkeypatch.setenv("MNEMOS_DB2_DIALECT", dialect)
    from tests.persistence._embedding_dim import no_embedder

    with no_embedder():
        _, backend = await lifecycle.build_configured_persistence_backend(get_settings())
    owner = "session-test-" + uuid4().hex
    # The contract seeds its rows through the repository; the fixtures
    # delete exactly the rows this contract owns (its own owner scope)
    # before and after every run (punch-list item V8-E15), so a rerun
    # against a live database that kept rows from an earlier run cannot
    # collide with them.
    try:
        await _wipe_contract_rows(backend, engine, owner)
        async with backend.transactional() as tx:
            repo = backend.sessions
            session = await repo.create_session(
                tx, user_id=owner, namespace="default", model="test", initial_context="System context"
            )
            session_id = session["id"]
            message_id = await repo.add_message(tx, session_id=session_id, role="user", content="First turn")
            await repo.add_message(tx, session_id=session_id, role="assistant", content="Second turn")
            await repo.add_memory_injections(
                tx,
                session_id=session_id,
                message_id=message_id,
                memory_ids=["example-memory"],
                user_id=owner,
                namespace="default",
            )
            assert await repo.list_injected_memory_ids(tx, session_id) == ["example-memory"]
            await repo.update_metrics(tx, session_id=session_id, user_id=owner, namespace="default", tokens_used=7)
            row = await repo.get_session(tx, session_id, owner, "default")
            assert row["message_count"] == 2
            assert row["total_tokens"] == 7
            # Scoped injection fence on the live engine: a foreign owner or
            # namespace is a scoped miss, surfaced explicitly and leaving no
            # orphaned row; the correctly scoped write succeeds.
            with pytest.raises(SessionNotFound):
                await repo.add_memory_injections(
                    tx,
                    session_id=session_id,
                    message_id=message_id,
                    memory_ids=["foreign"],
                    user_id=owner + "-other",
                    namespace="default",
                )
            with pytest.raises(SessionNotFound):
                await repo.add_memory_injections(
                    tx,
                    session_id=session_id,
                    message_id=message_id,
                    memory_ids=["foreign"],
                    user_id=owner,
                    namespace="other",
                )
            assert await repo.list_injected_memory_ids(tx, session_id) == ["example-memory"]
            await repo.add_memory_injections(
                tx,
                session_id=session_id,
                message_id=message_id,
                memory_ids=["scoped-memory"],
                user_id=owner,
                namespace="default",
            )
            assert set(await repo.list_injected_memory_ids(tx, session_id)) == {"example-memory", "scoped-memory"}
            # A scoped metrics miss is surfaced explicitly, counters unchanged.
            with pytest.raises(SessionNotFound):
                await repo.update_metrics(
                    tx, session_id=session_id, user_id=owner + "-other", namespace="default", tokens_used=1
                )
            row = await repo.get_session(tx, session_id, owner, "default")
            assert (row["message_count"], row["total_tokens"]) == (2, 7)
            history, total = await repo.fetch_history(tx, session_id, 2, 1)
            assert total == 3
            assert [row["content"] for row in history] == ["First turn", "Second turn"]
            assert [row["content"] for row in await repo.fetch_provider_history(tx, session_id)] == [
                "System context",
                "First turn",
                "Second turn",
            ]
            assert not await repo.get_session(tx, session_id, owner + "-other", "default")
            assert not await repo.get_session(tx, session_id, owner, "other")
            assert not await repo.delete_session(tx, session_id, owner + "-other", "default")
            assert not await repo.delete_session(tx, session_id, owner, "other")
            assert await repo.delete_session(tx, session_id, owner, "default")
            assert not await repo.get_session(tx, session_id, owner, "default")
    finally:
        try:
            await _wipe_contract_rows(backend, engine, owner)
        finally:
            await backend.close()


# ── fixture-owned row cleanup (V8-E15) ──────────────────────────────────────
#
# Live fixtures must be idempotent across reruns: a session row (or a
# session_message / session_memory_injection row) left behind by an earlier
# run of this contract can collide with the fresh run on the engine's unique
# keys — the repository delete path is a soft-delete on Oracle/Db2, so it
# does not free them. The fixture therefore hard-deletes exactly the rows it
# owns — its own ``session-test-<hex>`` owner scope — before and after every
# run, through raw engine-appropriate SQL.


async def _wipe_contract_rows(backend, engine, owner):
    """Delete every row this contract may own; safe when nothing exists.

    Errors propagate: a cleanup that silently fails leaves rows behind and
    the next run collides with them.
    """
    for statement, params in _wipe_statements(engine, owner):
        async with backend.transactional() as tx:
            await _exec_wipe(tx.conn, statement, params)


def _wipe_statements(engine, owner):
    """The engine-appropriate DELETEs for this contract's own rows.

    Oracle takes named binds; Db2 (both dialects) takes positional ``?``,
    which the native driver needs and the compat cursor passes through.
    Children first: the sessions row is the parent of both.
    """
    if engine == "db2":
        marker, params = "?", (owner,)
    else:
        marker, params = ":owner", {"owner": owner}
    return [
        (
            f"DELETE FROM session_memory_injections WHERE session_id IN (SELECT id FROM sessions WHERE user_id = {marker})",
            params,
        ),
        (
            f"DELETE FROM session_messages WHERE session_id IN (SELECT id FROM sessions WHERE user_id = {marker})",
            params,
        ),
        (f"DELETE FROM sessions WHERE user_id = {marker}", params),
    ]


async def _exec_wipe(conn, statement, params):
    """Run one wipe statement on the engine's own connection API.

    Oracle and Db2 (both dialects) expose the DB-API cursor shape on
    their async connections, and ``_call`` awaits only awaitables, so
    the same helper drives both.
    """
    from mnemos.persistence.oracle_helpers import _call

    cursor = conn.cursor()
    try:
        await _call(cursor.execute, statement, params)
    finally:
        await _call(cursor.close)
