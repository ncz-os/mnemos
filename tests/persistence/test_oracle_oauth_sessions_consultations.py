from __future__ import annotations

import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.persistence.base import ACL_CAPABILITY, ALL_CAPABILITIES
from mnemos.persistence.oracle import OracleBackend, OracleConsultationsRepository
from mnemos.persistence.sqlite import SqliteBackend


def _settings() -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=768, db2_dialect="compat"))


@pytest.mark.asyncio
async def test_sqlite_protocol_roundtrip_matches_oracle_facade_shape(tmp_path: Path) -> None:
    backend = SqliteBackend(tmp_path / "mnemos.db", _settings())
    await backend.open()
    expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    token = bytes.fromhex("11" * 32)
    state = bytes.fromhex("22" * 32)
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


def test_oracle_backend_advertises_protocols_and_methods() -> None:
    backend = OracleBackend(pool=object(), settings=_settings())

    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        "agent_identities",
        "source_intake",
        "retrieval_weight",
    }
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


@pytest.mark.asyncio
async def test_oracle_get_consultation_binds_every_owner_scope_placeholder() -> None:
    class Cursor:
        async def execute(self, sql: str, binds: dict[str, object]) -> None:
            required = set(re.findall(r":([a-zA-Z_]\w*)", sql))
            assert required == set(binds), f"bind mismatch: SQL needs {required}, got {set(binds)}"

        async def fetchone(self) -> None:
            return None

        async def close(self) -> None:
            return None

    class Conn:
        def cursor(self) -> Cursor:
            return Cursor()

    tx = SimpleNamespace(conn=Conn())
    assert (
        await OracleConsultationsRepository().get_consultation(
            tx, consultation_id="consult-1", root=False, user_id="alice", namespace="research"
        )
        is None
    )


def test_oracle_0038_migration_contains_requested_tables() -> None:
    root = Path(__file__).resolve().parents[2]
    sql = (root / "mnemos/db_migrations/migrations_oracle/0038_oauth_sessions_consultations.sql").read_text()

    for table in (
        "oauth_tokens",
        "oauth_state",
        "sessions",
        "session_logs",
        "consultations",
        "consultation_responses",
    ):
        assert table in sql
    assert "RAW(32)" in sql
    assert "RAW(16)" in sql


@pytest.mark.asyncio
async def test_oracle_session_history_contract_live(monkeypatch: pytest.MonkeyPatch) -> None:
    """Complete the session history contract on a real Oracle service.

    Skips unless ``MNEMOS_TEST_ORACLE_DSN`` points at a disposable Oracle
    service. Runs the actual repository SQL (not a fake cursor): create with
    system context, append two turns, paged history order/total, provider
    context, once-per-turn counters, owner/namespace fencing, the explicit
    scoped-miss errors, and authorized deletion. Each scoped-miss check runs
    in its own transaction so a raised miss cannot roll back the committed
    setup.
    """
    dsn = os.getenv("MNEMOS_TEST_ORACLE_DSN")
    if not dsn:
        pytest.skip("requires a configured disposable Oracle service")
    from mnemos.core.config import get_settings
    from mnemos.core import lifecycle
    from mnemos.persistence.base import SessionNotFound

    monkeypatch.setenv("MNEMOS_DATABASE_DSN", dsn)
    # ORACLE_DSN is read live at backend-selection time, so it selects Oracle
    # even when get_settings() was already cached before this test set the DSN
    # (MNEMOS_DATABASE_DSN alone can fall back to the profile default).
    monkeypatch.setenv("ORACLE_DSN", dsn)
    from tests.persistence._embedding_dim import no_embedder

    with no_embedder():
        _, backend = await lifecycle.build_configured_persistence_backend(get_settings())
    owner = "session-test-" + uuid.uuid4().hex
    session_id = None
    try:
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

        # Explicit scoped-miss errors on the fenced writes (own transactions).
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
            session_id = None
    finally:
        if session_id:
            async with backend.transactional() as tx:
                await backend.sessions.delete_session(tx, session_id, owner, "default")
        await backend.close()
