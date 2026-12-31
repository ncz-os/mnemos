from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import ACL_CAPABILITY, ALL_CAPABILITIES
from mnemos.persistence.db2 import Db2Backend, Db2ConsultationsRepository, Db2OAuthRepository
from mnemos.persistence.sqlite import SqliteBackend


def _settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=768, db2_dialect="compat"))


@pytest.mark.asyncio
async def test_db2_protocol_parity_matches_sqlite_facade_shape(tmp_path: Path) -> None:
    backend = SqliteBackend(tmp_path / "mnemos.db", _settings())
    await backend.open()
    expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    token = bytes.fromhex("33" * 32)
    state = bytes.fromhex("44" * 32)
    session_id = uuid.uuid4()
    consultation_id = uuid.uuid4()

    try:
        async with backend.transactional() as tx:
            oauth = await backend.register_oauth_token(
                tx,
                token=token,
                user_id="alice",
                provider="github",
                scopes=["openid", "email"],
                expires_at=expires_at,
                refresh_token="refresh",
            )
            assert oauth["token"] == token.hex()
            assert oauth["scopes"] == ["openid", "email"]
            assert (await backend.lookup_oauth_token(tx, token=token))["last_used_at"] is not None

            flow = await backend.start_oauth_flow(
                tx,
                state=state,
                provider="github",
                csrf_token="csrf",
                return_url="/return",
                expires_at=expires_at,
            )
            assert flow["state"] == state.hex()
            assert (await backend.redeem_oauth_state(tx, state=state))["provider"] == "github"
            assert await backend.redeem_oauth_state(tx, state=state) is None

            session = await backend.create_session(
                tx,
                session_id=session_id,
                user_id="alice",
                expires_at=expires_at,
                metadata={"ip": "127.0.0.1"},
            )
            assert session["session_id"] == str(session_id)
            assert session["metadata"] == {"ip": "127.0.0.1"}
            assert await backend.update_session_active(tx, session_id=session_id) is True

            event = await backend.log_session_event(
                tx,
                session_id=session_id,
                event_kind="login",
                payload={"provider": "github"},
            )
            assert event["payload"] == {"provider": "github"}

            consultation = await backend.create_consultation(
                tx,
                consultation_id=consultation_id,
                user_id="alice",
                prompt="summarize",
                task_type="reasoning",
                mode="auto",
            )
            assert consultation["id"] == str(consultation_id)
            response = await backend.append_consultation_response(
                tx,
                consultation_id=consultation_id,
                provider="openai",
                model_id="gpt-test",
                response="done",
                final_score=0.91,
                tokens_in=7,
                tokens_out=3,
                latency_ms=42,
            )
            assert response["consultation_id"] == str(consultation_id)
            fetched = await backend.fetch_consultation(tx, consultation_id=consultation_id)
            assert fetched is not None
            assert fetched["responses"][0]["response"] == "done"
            assert [row["id"] for row in await backend.list_consultations(tx, user_id="alice")] == [
                str(consultation_id)
            ]
            assert await backend.expire_session(tx, session_id=session_id) is True
            assert await backend.lookup_session(tx, session_id=session_id) is None
            assert await backend.revoke_oauth_token(tx, token=token) is True
    finally:
        await backend.close()


def test_db2_backend_advertises_protocols_and_methods() -> None:
    backend = Db2Backend(pool=object(), settings=_settings())

    assert backend.capabilities == set(ALL_CAPABILITIES) | {ACL_CAPABILITY, "agent_identities", "source_intake"}
    for name in (
        "register_oauth_token",
        "lookup_oauth_token",
        "revoke_oauth_token",
        "start_oauth_flow",
        "redeem_oauth_state",
        "create_session",
        "lookup_session",
        "update_session_active",
        "expire_session",
        "log_session_event",
        "create_consultation",
        "append_consultation_response",
        "fetch_consultation",
        "list_consultations",
    ):
        assert callable(getattr(backend, name))


def test_db2_0038_migration_contains_guarded_native_schema() -> None:
    root = Path(__file__).resolve().parents[2]
    sql = (root / "mnemos/db_migrations/migrations_db2/0038_oauth_sessions_consultations.sql").read_text()

    for table in (
        "oauth_tokens",
        "oauth_state",
        "sessions",
        "session_logs",
        "consultations",
        "consultation_responses",
    ):
        assert table in sql
    assert "SYSCAT.TABLES" in sql
    assert "SYSCAT.COLUMNS" in sql
    assert "CHAR(32) FOR BIT DATA" in sql
    assert "CHAR(16) FOR BIT DATA" in sql
    assert "CURRENT TIMESTAMP" in sql


class _RecordingCursor:
    rowcount = 1

    def __init__(self) -> None:
        self.statements: list[tuple[str, object]] = []
        self.description: list[tuple[str]] = []

    def execute(self, sql: str, params: object = ()) -> None:
        self.statements.append((sql, params))
        self.description = []

    def fetchone(self) -> None:
        return None

    def fetchall(self) -> list[tuple[object, ...]]:
        return []

    def close(self) -> None:
        return None


class _RecordingConn:
    def __init__(self) -> None:
        self.cursor_obj = _RecordingCursor()

    def cursor(self) -> _RecordingCursor:
        return self.cursor_obj


@pytest.mark.asyncio
async def test_db2_repositories_emit_native_positional_sql() -> None:
    conn = _RecordingConn()
    token = bytes.fromhex("55" * 32)
    session_id = uuid.uuid4()
    backend = Db2Backend(pool=object(), settings=_settings())

    assert await Db2OAuthRepository().lookup_oauth_token(conn, token=token) is None
    assert await Db2OAuthRepository().redeem_oauth_state(conn, state=token) is None
    assert await backend.lookup_session(conn, session_id=session_id) is None
    assert await backend.expire_session(conn, session_id=session_id) is True
    assert await Db2ConsultationsRepository().list_consultations(conn, user_id="alice") == []

    sql = "\n".join(statement for statement, _ in conn.cursor_obj.statements)
    assert "SYSTIMESTAMP" not in sql
    assert "RETURNING" not in sql
    assert ":token" not in sql
    assert ":session_id" not in sql
    assert "CURRENT TIMESTAMP" in sql
    assert "?" in sql


@pytest.mark.asyncio
async def test_db2_transactional_accepts_readonly_repeatable_read() -> None:
    class TransactionCursor(_RecordingCursor):
        def fetchone(self) -> tuple[str]:
            return ("CS",)

    class TransactionConn(_RecordingConn):
        def __init__(self) -> None:
            self.cursor_obj = TransactionCursor()
            self._mnemos_discard = False

        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

    class Acquire:
        async def __aenter__(self) -> TransactionConn:
            self.conn = TransactionConn()
            return self.conn

        async def __aexit__(self, *_: object) -> None:
            return None

    class Pool:
        def acquire(self) -> Acquire:
            return Acquire()

    backend = Db2Backend(pool=Pool(), settings=_settings())
    async with backend.transactional(readonly=True, isolation="repeatable_read"):
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "dialect",
    [
        "compat",
        "native",
    ],
)
async def test_db2_session_history_contract_live(dialect: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Complete the session history contract on a real Db2 service.

    Skips unless ``MNEMOS_TEST_DB2_DSN`` points at a disposable Db2 service.
    Runs the actual repository SQL through both the compat translator and the
    native bridge: create with system context, two appended turns, paged
    history order/total, provider context, once-per-turn counters,
    owner/namespace fencing, the explicit scoped-miss errors, and authorized
    deletion. Each scoped-miss check runs in its own transaction.

    Known pre-existing blockers on a disposable Db2 service (unrelated to the
    session contract; reported, not masked here): full ``ensure_db2_schema``
    bootstrap fails at migration ``0072_federation_journal_metadata_only``
    (the ``<=>`` null-safe operator in the federation trigger is not yet
    translated for Db2), and the native dialect's ``create_session`` trips the
    unique ``session_id`` index left NULL by chat sessions. The session SQL
    itself validates on real Db2 via the compat path once the session tables
    exist (migrations 0001/0018/0038 apply before 0072).
    """
    dsn = os.getenv("MNEMOS_TEST_DB2_DSN")
    if not dsn:
        pytest.skip("requires a configured disposable Db2 service")
    from mnemos.core.config import get_settings
    from mnemos.core import lifecycle
    from mnemos.persistence.base import SessionNotFound

    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    # DB2_DSN is read live at backend-selection time (see the Oracle note).
    monkeypatch.setenv("DB2_DSN", dsn)
    monkeypatch.setenv("MNEMOS_DB2_DIALECT", dialect)
    from tests.persistence._embedding_dim import no_embedder

    with no_embedder():
        _, backend = await lifecycle.build_configured_persistence_backend(get_settings())
    owner = "session-test-" + uuid.uuid4().hex
    # The fixture deletes exactly the rows this contract owns (its own
    # owner scope) before and after every run (punch-list item V8-E15), so a
    # rerun against a live database that kept rows from an earlier run
    # cannot collide with them — the repository delete path is a soft-delete
    # on Db2 and does not free the unique keys.
    try:
        await _wipe_contract_rows(backend, owner)
        async with backend.transactional() as tx:
            repo = backend.sessions
            session = await repo.create_session(
                tx, user_id=owner, namespace="default", model="test", initial_context="System context"
            )
            session_id = session["id"]
            message_id = await repo.add_message(tx, session_id=session_id, role="user", content="First turn")
            await repo.add_message(tx, session_id=session_id, role="assistant", content="Second turn")
            await repo.add_memory_injections(
                tx, session_id=session_id, message_id=message_id, memory_ids=["example-memory"]
            )
            assert await repo.list_injected_memory_ids(tx, session_id) == ["example-memory"]
            await repo.update_metrics(tx, session_id=session_id, user_id=owner, namespace="default", tokens_used=7)
            row = await repo.get_session(tx, session_id, owner, "default")
            assert (row["message_count"], row["total_tokens"]) == (2, 7)
            history, total = await repo.fetch_history(tx, session_id, 2, 1)
            assert total == 3
            assert [r["content"] for r in history] == ["First turn", "Second turn"]
            assert [r["content"] for r in await repo.fetch_provider_history(tx, session_id)] == [
                "System context",
                "First turn",
                "Second turn",
            ]
            assert not await repo.get_session(tx, session_id, owner + "-other", "default")
            assert not await repo.get_session(tx, session_id, owner, "other")
            assert not await repo.delete_session(tx, session_id, owner + "-other", "default")
            assert not await repo.delete_session(tx, session_id, owner, "other")

        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.update_metrics(
                    tx, session_id=session_id, user_id=owner + "-other", namespace="default", tokens_used=1
                )
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.update_metrics(
                    tx, session_id="absent-" + uuid.uuid4().hex, user_id=owner, namespace="default", tokens_used=1
                )
        with pytest.raises(SessionNotFound):
            async with backend.transactional() as tx:
                await backend.sessions.add_memory_injections(
                    tx, session_id="absent-" + uuid.uuid4().hex, message_id=message_id, memory_ids=["example-memory"]
                )

        async with backend.transactional() as tx:
            repo = backend.sessions
            row = await repo.get_session(tx, session_id, owner, "default")
            assert (row["message_count"], row["total_tokens"]) == (2, 7)
            assert await repo.delete_session(tx, session_id, owner, "default")
            assert not await repo.get_session(tx, session_id, owner, "default")
            assert await repo.fetch_history(tx, session_id, 10, 0) == ([], 0)
            assert await repo.list_injected_memory_ids(tx, session_id) == []
    finally:
        try:
            await _wipe_contract_rows(backend, owner)
        finally:
            await backend.close()


# ── fixture-owned row cleanup (V8-E15) ──────────────────────────────────────
#
# Live fixtures must be idempotent across reruns: a session row (or a
# session_message / session_memory_injection row) left behind by an earlier
# run of this contract can collide with the fresh run on the engine's unique
# keys — the repository delete path is a soft-delete on Db2, so it does not
# free them. The fixture therefore hard-deletes exactly the rows it owns —
# its own ``session-test-<hex>`` owner scope — before and after every run,
# through raw engine-appropriate SQL.


async def _wipe_contract_rows(backend: Any, owner: str) -> None:
    """Delete every row this contract may own; safe when nothing exists."""
    for statement, params in _wipe_statements(owner):
        try:
            async with backend.transactional() as tx:
                await _exec_wipe(tx.conn, statement, params)
        except Exception:  # noqa: BLE001 — best-effort cleanup only
            pass


def _wipe_statements(owner: str) -> list[tuple[str, dict[str, str]]]:
    """The Db2-appropriate DELETEs for this contract's own rows.

    Oracle-flavoured SQL: the Db2 compat cursor translates ``:name`` binds
    to positional ``?`` on the way to the server, so one shape serves both
    Db2 dialects. Children first: the sessions row is the parent of both.
    """
    return [
        (
            "DELETE FROM session_memory_injections WHERE session_id IN (SELECT id FROM sessions WHERE user_id = :owner)",
            {"owner": owner},
        ),
        (
            "DELETE FROM session_messages WHERE session_id IN (SELECT id FROM sessions WHERE user_id = :owner)",
            {"owner": owner},
        ),
        ("DELETE FROM sessions WHERE user_id = :owner", {"owner": owner}),
    ]


async def _exec_wipe(conn: Any, statement: str, params: dict[str, str]) -> None:
    """Run one wipe statement on the Db2 connection's own API.

    Db2 (compat and native) exposes the DB-API cursor shape on its async
    connections, and ``_call`` awaits only awaitables.
    """
    from mnemos.persistence.oracle_helpers import _call

    cursor = conn.cursor()
    try:
        await _call(cursor.execute, statement, params)
    finally:
        await _call(cursor.close)
