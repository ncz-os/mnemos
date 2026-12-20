"""End-to-end tests for the signed agent identity auth branch (V8-O08 J6).

The branch under test lives in ``mnemos/api/agent_auth.py`` and is reached
through ``dependencies.get_current_user`` (design section 3.5), gated on
``MNEMOS_AGENT_IDENTITY_ENABLED``. Almost every case here drives a real FastAPI
app through ``TestClient`` with a REAL SQLite backend behind it (identity
table, nonce table, users table), so the dependency, the repository and the
database are exercised together. The few unit cases that remain (limiter
tables, the bounded body reader, flag parsing) pin one function each.

Nothing here needs a server or a network; every database is a per-test SQLite
file under ``tmp_path``.
"""

from __future__ import annotations

import base64
import sqlite3
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
from starlette.requests import Request as StarletteRequest

from mnemos.agent_identity.crypto import (
    build_signed_request,
    new_nonce,
    public_key_bytes,
    sign_request,
)
from mnemos.api import agent_auth, dependencies
from mnemos.core import config
from mnemos.persistence.sqlite import SqliteBackend
from tests.persistence._embedding_dim import provisioned_settings

AUDIENCE = "mnemos"
T_CREATED = "2026-01-01T00:00:00.000000Z"
T_EXPIRED = "2026-01-02T00:00:00.000000Z"
T_REVOKED = "2026-01-03T00:00:00.000000Z"
SOURCE_FACTOR = 5  # the per-source budget is this many times the per-pair budget
FAILED = {"detail": agent_auth.AGENT_AUTH_FAILED_DETAIL}


@pytest.fixture(autouse=True)
def _no_live_database_variables(monkeypatch):
    import os

    for name in [n for n in os.environ if n.startswith("MNEMOS_TEST_")]:
        monkeypatch.delenv(name, raising=False)


def _b64(signature: bytes) -> str:
    return base64.urlsafe_b64encode(signature).decode().rstrip("=")


def sign_headers(
    key: Ed25519PrivateKey,
    agent_id: str,
    method: str,
    path: str,
    *,
    query: str = "",
    body: bytes = b"",
    timestamp: int | None = None,
    nonce: str | None = None,
    audience: str = AUDIENCE,
    signature: bytes | None = None,
) -> dict[str, str]:
    """Headers for one signed request; ``path`` is the DECODED path."""
    timestamp = int(time.time()) if timestamp is None else timestamp
    nonce = nonce or new_nonce()
    signed = build_signed_request(
        agent_id=agent_id,
        audience=audience,
        method=method,
        path=path,
        query=query,
        body=body,
        timestamp=timestamp,
        nonce=nonce,
    )
    sig = sign_request(signed, key) if signature is None else signature
    return {
        "Authorization": f"Agent {agent_id}:{_b64(sig)}",
        "X-MNEMOS-Timestamp": str(timestamp),
        "X-MNEMOS-Nonce": nonce,
    }


class World:
    """A FastAPI app, a real SQLite backend and a few enrolled identities."""

    def __init__(self, client: TestClient, backend: SqliteBackend, db_path) -> None:
        self.client = client
        self.backend = backend
        self.db_path = db_path
        self.keys: dict[str, Ed25519PrivateKey] = {}

    def run(self, coro_fn, *args, **kwargs):
        return self.client.portal.call(lambda: coro_fn(*args, **kwargs))

    def add_user(self, user_id: str, role: str, namespace: str = "ns-a", groups: tuple[str, ...] = ()) -> None:
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "INSERT INTO users (id, username, role, namespace) VALUES (?, ?, ?, ?)",
                (user_id, user_id, role, namespace),
            )
            for group in groups:
                conn.execute("INSERT INTO user_groups (user_id, group_id) VALUES (?, ?)", (user_id, group))
            conn.commit()
        finally:
            conn.close()

    def enroll(
        self,
        agent_id: str,
        user_id: str,
        *,
        scopes=None,
        expires_at: str | None = None,
        owner_id: str | None = None,
    ) -> Ed25519PrivateKey:
        key = Ed25519PrivateKey.generate()
        self.keys[agent_id] = key

        async def go():
            async with self.backend.transactional() as tx:
                await self.backend.agent_identities.enroll(
                    tx,
                    agent_id=agent_id,
                    user_id=user_id,
                    public_key=public_key_bytes(key),
                    label=None,
                    scopes=scopes,
                    created_at=T_CREATED,
                    expires_at=expires_at,
                    owner_id=owner_id or user_id,
                    enrolled_by="root",
                    max_active=50,
                )

        self.run(go)
        return key

    def revoke(self, agent_id: str) -> None:
        async def go():
            async with self.backend.transactional() as tx:
                await self.backend.agent_identities.revoke(tx, agent_id, revoked_at=T_REVOKED)

        self.run(go)

    def request(self, agent_id, method, target, *, body=b"", extra_headers=None, **sign_kwargs):
        """Sign and send one request. ``target`` is the URL as sent on the wire."""
        path, _, query = target.partition("?")
        decoded = sign_kwargs.pop("signed_path", None)
        if decoded is None:
            from urllib.parse import unquote

            decoded = unquote(path)
        signed_query = sign_kwargs.pop("signed_query", query)
        headers = sign_headers(
            self.keys[agent_id], agent_id, method, decoded, query=signed_query, body=body, **sign_kwargs
        )
        if extra_headers:
            headers.update(extra_headers)
        return self.client.request(method, target, content=body, headers=headers)

    def nonce_rows(self) -> list[tuple]:
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(
                "SELECT agent_id, nonce, first_seen_at, expires_at FROM agent_identity_nonces"
            ).fetchall()
        finally:
            conn.close()

    def spy(self, monkeypatch, obj, name):
        original = getattr(obj, name)
        calls: list = []

        async def wrapper(*args, **kwargs):
            calls.append((args, kwargs))
            return await original(*args, **kwargs)

        monkeypatch.setattr(obj, name, wrapper)
        return calls


def _build_app(db_path) -> FastAPI:
    holder: dict = {}

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        backend = SqliteBackend(db_path, provisioned_settings())
        await backend.open()
        app.state.persistence_backend = backend
        holder["backend"] = backend
        try:
            yield
        finally:
            await backend.close()

    app = FastAPI(lifespan=lifespan)

    @app.get("/v1/who")
    async def who(user=Depends(dependencies.get_current_user)):
        return {
            "user_id": user.user_id,
            "role": user.role,
            "namespace": user.namespace,
            "groups": user.group_ids,
            "agent_id": user.agent_id,
            "scopes": None if user.agent_scopes is None else list(user.agent_scopes),
        }

    @app.get("/v1/item/{name}")
    async def item(name: str, user=Depends(dependencies.get_current_user)):
        return {"name": name}

    @app.delete("/v1/item/{name}")
    async def delete_item(name: str, user=Depends(dependencies.get_current_user)):
        return {"deleted": name}

    @app.get("/v1/query")
    async def query(request: Request, user=Depends(dependencies.get_current_user)):
        return {"query": request.url.query}

    @app.post("/v1/echo")
    async def echo(request: Request, user=Depends(dependencies.get_current_user)):
        body = await request.body()
        return {"length": len(body)}

    @app.api_route("/v1/any", methods=["GET", "HEAD", "PROPFIND"])
    async def any_method(user=Depends(dependencies.get_current_user)):
        return {"ok": True}

    @app.get("/v1/root-only")
    async def root_only(user=Depends(dependencies.require_root)):
        return {"role": user.role}

    app.state.holder = holder
    return app


@pytest.fixture
def make_world(monkeypatch, tmp_path):
    """Factory: ``make_world(env={...})`` returns a started :class:`World`."""
    stack: list = []

    def factory(*, enabled: bool = True, env: dict[str, str] | None = None, limit: int = 1000) -> World:
        monkeypatch.setenv("MNEMOS_PROFILE", "server")
        monkeypatch.delenv("MNEMOS_PROFILE_OVERRIDE", raising=False)
        monkeypatch.delenv("MNEMOS_AUTH_ENABLED", raising=False)
        monkeypatch.setenv("MNEMOS_AGENT_IDENTITY_ENABLED", "true" if enabled else "false")
        monkeypatch.setenv("MNEMOS_AGENT_AUTH_FAILURE_LIMIT", str(limit))
        for name, value in (env or {}).items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(config, "_settings", None)
        dependencies.configure_auth(None)
        db_path = tmp_path / f"world-{len(stack)}.db"
        app = _build_app(db_path)
        client = TestClient(app)
        client.__enter__()
        stack.append(client)
        world = World(client, app.state.persistence_backend, db_path)
        world.add_user("alice", "user", groups=("team-a",))
        world.add_user("rooty", "root", namespace="ns-root")
        world.add_user("watcher", "monitor")
        return world

    yield factory
    for client in reversed(stack):
        client.__exit__(None, None, None)
    agent_auth.configure_agent_auth(SimpleNamespace())
    monkeypatch.setattr(config, "_settings", None)


# ── Verified request, principal and namespace ────────────────────────────────


def test_valid_signed_request_acts_as_enrolled_principal(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/who")
    assert response.status_code == 200
    assert response.json() == {
        "user_id": "alice",
        "role": "user",
        "namespace": "ns-a",
        "groups": ["team-a"],
        "agent_id": "agent-alice-01",
        "scopes": ["delete", "read", "write"],
    }


def test_replay_of_the_same_request_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    assert world.client.get("/v1/who", headers=headers).status_code == 200
    second = world.client.get("/v1/who", headers=headers)
    assert second.status_code == 401
    assert second.json() == FAILED
    assert len(world.nonce_rows()) == 1


def test_nonce_row_expires_after_the_skew_window_plus_grace(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200
    (_agent, _nonce, first_seen, expires) = world.nonce_rows()[0]

    def parse(text):
        return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)

    assert (parse(expires) - parse(first_seen)).total_seconds() == pytest.approx(2 * 300 + 60, abs=1)


def test_timestamp_in_the_past_beyond_skew_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/who", timestamp=int(time.time()) - 301 - 5)
    assert response.status_code == 401 and response.json() == FAILED


def test_timestamp_in_the_future_beyond_skew_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/who", timestamp=int(time.time()) + 301 + 5)
    assert response.status_code == 401 and response.json() == FAILED


def test_timestamps_inside_the_window_on_both_sides_are_accepted(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    now = int(time.time())
    assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=now - 200).status_code == 200
    assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=now + 200).status_code == 200


def test_skew_window_follows_configuration(make_world):
    world = make_world(env={"MNEMOS_AGENT_SKEW_SECONDS": "30"})
    world.enroll("agent-alice-01", "alice")
    assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=int(time.time()) - 100).status_code == 401
    assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=int(time.time()) - 10).status_code == 200


def test_revoked_identity_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    world.revoke("agent-alice-01")
    response = world.request("agent-alice-01", "GET", "/v1/who")
    assert response.status_code == 401 and response.json() == FAILED


def test_expired_identity_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice", expires_at=T_EXPIRED)
    response = world.request("agent-alice-01", "GET", "/v1/who")
    assert response.status_code == 401 and response.json() == FAILED


def test_wrong_body_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "POST", "/v1/echo", body=b"signed body")
    response = world.client.post("/v1/echo", content=b"other body!", headers=headers)
    assert response.status_code == 401 and response.json() == FAILED


def test_signed_body_reaches_the_handler_intact(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "POST", "/v1/echo", body=b"x" * 1234)
    assert response.status_code == 200
    assert response.json() == {"length": 1234}


def test_tampered_query_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/query?namespace=other", signed_query="namespace=ns-a")
    assert response.status_code == 401 and response.json() == FAILED


def test_query_parameter_order_does_not_matter(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/query?b=2&a=1", signed_query="a=1&b=2")
    assert response.status_code == 200


def test_query_percent_encoding_is_decoded_once(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request(
        "agent-alice-01", "GET", "/v1/query?name=a%20b", signed_query="name=a+b".replace("+", "%20")
    )
    assert response.status_code == 200


def test_wrong_audience_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/who", audience="another-deployment")
    assert response.status_code == 401 and response.json() == FAILED


def test_configured_audience_is_the_one_signed(make_world):
    world = make_world(env={"MNEMOS_AGENT_AUDIENCE": "deployment-b"})
    world.enroll("agent-alice-01", "alice")
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 401
    assert world.request("agent-alice-01", "GET", "/v1/who", audience="deployment-b").status_code == 200


def test_path_is_signed_decoded_once(make_world):
    """Canonical path = the decoded path the router matches (documented in the design)."""
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    assert world.request("agent-alice-01", "GET", "/v1/item/a%20b").json() == {"name": "a b"}
    raw = world.request("agent-alice-01", "GET", "/v1/item/a%20b", signed_path="/v1/item/a%20b")
    assert raw.status_code == 401


def test_other_path_signature_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    response = world.request("agent-alice-01", "GET", "/v1/item/one", signed_path="/v1/item/two")
    assert response.status_code == 401


def test_other_method_signature_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/item/one")
    assert world.client.delete("/v1/item/one", headers=headers).status_code == 401


def test_signature_with_foreign_characters_is_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    headers["Authorization"] = headers["Authorization"] + "!!"
    assert world.client.get("/v1/who", headers=headers).status_code == 401


def test_duplicate_authorization_headers_are_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    good = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    pairs = [(k.lower(), v) for k, v in good.items()] + [("authorization", good["Authorization"])]
    response = world.client.get("/v1/who", headers=pairs)
    assert response.status_code == 401 and response.json() == FAILED
    pairs = [(k.lower(), v) for k, v in good.items()] + [("authorization", "Bearer something")]
    assert world.client.get("/v1/who", headers=pairs).status_code == 401


def test_duplicate_nonce_or_timestamp_headers_are_refused(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    good = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    pairs = [(k.lower(), v) for k, v in good.items()] + [("x-mnemos-nonce", new_nonce())]
    assert world.client.get("/v1/who", headers=pairs).status_code == 401


def test_agent_scheme_is_case_insensitive_and_bearer_is_not_agent(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    headers["Authorization"] = headers["Authorization"].replace("Agent ", "agent ", 1)
    assert world.client.get("/v1/who", headers=headers).status_code == 200


# ── Flag off is unchanged ────────────────────────────────────────────────────


def test_flag_off_by_default_leaves_agent_requests_to_the_existing_paths(make_world, monkeypatch):
    world = make_world(enabled=False)
    world.enroll("agent-alice-01", "alice")
    lookups = world.spy(monkeypatch, world.backend.agent_identities, "get_agent_identity")
    nonces = world.spy(monkeypatch, world.backend.agent_identities, "record_nonce")
    response = world.request("agent-alice-01", "GET", "/v1/who")
    assert response.status_code == 401
    assert response.json() != FAILED
    assert lookups == [] and nonces == []
    assert world.nonce_rows() == []


def test_flag_off_returns_before_reading_any_header(monkeypatch):
    monkeypatch.setattr(agent_auth, "_enabled", False)

    class Exploding:
        @property
        def headers(self):
            raise AssertionError("headers must not be read while the flag is off")

        @property
        def app(self):
            raise AssertionError("the database must not be touched while the flag is off")

    import asyncio

    assert asyncio.run(agent_auth.authenticate_agent_request(Exploding())) is None


def test_flag_default_is_false_in_settings_and_in_getattr(monkeypatch):
    monkeypatch.delenv("MNEMOS_AGENT_IDENTITY_ENABLED", raising=False)
    assert config._AuthSettings().agent_identity_enabled is False
    agent_auth.configure_agent_auth(SimpleNamespace())
    assert agent_auth._enabled is False


def test_request_time_flag_requires_the_bool_true(monkeypatch):
    for truthy_but_not_true in ("yes", "true", 1, object()):
        agent_auth.configure_agent_auth(SimpleNamespace(agent_identity_enabled=truthy_but_not_true))
        assert agent_auth._enabled is False
    agent_auth.configure_agent_auth(SimpleNamespace(agent_identity_enabled=True))
    assert agent_auth._enabled is True
    agent_auth.configure_agent_auth(SimpleNamespace())


@pytest.mark.parametrize("garbage", ["maybe", "2", "enabled-please", "tru"])
def test_garbage_flag_value_fails_settings_validation(monkeypatch, garbage):
    from pydantic import ValidationError

    monkeypatch.setenv("MNEMOS_AGENT_IDENTITY_ENABLED", garbage)
    with pytest.raises(ValidationError):
        config._AuthSettings()


def test_flag_on_does_not_change_bearer_or_anonymous_requests(make_world, monkeypatch):
    world = make_world()
    lookups = world.spy(monkeypatch, world.backend.agent_identities, "get_agent_identity")
    assert world.client.get("/v1/who").status_code == 401
    assert world.client.get("/v1/who", headers={"Authorization": "Bearer not-a-real-credential"}).status_code == 401
    assert lookups == []


# ── No fall-through ──────────────────────────────────────────────────────────


def test_failed_agent_request_never_reaches_bearer_or_cookie_paths(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    api_lookups = world.spy(monkeypatch, world.backend.oauth, "lookup_api_key")
    session_lookups = world.spy(monkeypatch, world.backend.oauth, "resolve_active_session")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who", audience="elsewhere")
    response = world.client.get("/v1/who", headers=headers, cookies={"mnemos_session": "anything"})
    assert response.status_code == 401 and response.json() == FAILED
    assert api_lookups == [] and session_lookups == []


# ── Scopes and owner (finding 1) ─────────────────────────────────────────────


def test_read_only_identity_for_a_root_principal_is_not_root(make_world):
    world = make_world()
    world.enroll("agent-root-ro", "rooty", scopes=("read",))
    who = world.request("agent-root-ro", "GET", "/v1/who")
    assert who.status_code == 200
    assert who.json()["role"] == "user"
    assert who.json()["scopes"] == ["read"]
    assert world.request("agent-root-ro", "GET", "/v1/root-only").status_code == 403


def test_read_only_identity_cannot_write_or_delete(make_world):
    world = make_world()
    world.enroll("agent-root-ro", "rooty", scopes=("read",))
    world.enroll("agent-alice-ro", "alice", scopes=("read",))
    for agent in ("agent-root-ro", "agent-alice-ro"):
        post = world.request(agent, "POST", "/v1/echo", body=b"data")
        delete = world.request(agent, "DELETE", "/v1/item/one")
        assert post.status_code == 401 and post.json() == FAILED
        assert delete.status_code == 401 and delete.json() == FAILED


def test_write_scope_allows_post_but_not_delete(make_world):
    world = make_world()
    world.enroll("agent-alice-rw", "alice", scopes=("read", "write"))
    assert world.request("agent-alice-rw", "POST", "/v1/echo", body=b"data").status_code == 200
    assert world.request("agent-alice-rw", "DELETE", "/v1/item/one").status_code == 401
    assert world.request("agent-alice-rw", "GET", "/v1/who").json()["scopes"] == ["read", "write"]


def test_unset_scopes_give_the_principal_its_full_rights(make_world):
    world = make_world()
    world.enroll("agent-root-all", "rooty")
    who = world.request("agent-root-all", "GET", "/v1/who").json()
    assert who["role"] == "root"
    assert who["scopes"] == ["admin", "delete", "read", "write"]
    assert world.request("agent-root-all", "GET", "/v1/root-only").status_code == 200
    assert world.request("agent-root-all", "DELETE", "/v1/item/one").status_code == 200


def test_admin_scope_keeps_a_root_principal_root(make_world):
    world = make_world()
    world.enroll("agent-root-admin", "rooty", scopes=("read", "admin"))
    assert world.request("agent-root-admin", "GET", "/v1/who").json()["role"] == "root"
    assert world.request("agent-root-admin", "POST", "/v1/echo", body=b"d").status_code == 401


def test_scope_wider_than_the_principal_is_narrowed_to_the_principal(make_world):
    world = make_world()
    world.enroll("agent-alice-wide", "alice", scopes=("read", "admin"))
    who = world.request("agent-alice-wide", "GET", "/v1/who").json()
    assert who["role"] == "user"
    assert who["scopes"] == ["read"]
    only_admin = world.enroll("agent-alice-admin", "alice", scopes=("admin",))
    assert only_admin is not None
    assert world.request("agent-alice-admin", "GET", "/v1/who").status_code == 401


def test_identity_with_no_rights_is_refused_everywhere(make_world):
    world = make_world()
    world.enroll("agent-root-none", "rooty", scopes=())
    for method, target in (("GET", "/v1/who"), ("POST", "/v1/echo"), ("DELETE", "/v1/item/x")):
        assert world.request("agent-root-none", method, target).status_code == 401


def test_principal_role_without_a_rights_table_entry_is_refused(make_world):
    world = make_world()
    world.enroll("agent-watcher", "watcher")
    assert world.request("agent-watcher", "GET", "/v1/who").status_code == 401


def test_owner_that_differs_from_the_principal_is_refused(make_world):
    world = make_world()
    world.enroll("agent-odd-owner", "alice", owner_id="rooty")
    response = world.request("agent-odd-owner", "GET", "/v1/who")
    assert response.status_code == 401 and response.json() == FAILED


def test_scope_refusal_is_uniform_and_not_counted_against_the_budget(make_world):
    world = make_world(limit=3)
    world.enroll("agent-alice-ro", "alice", scopes=("read",))
    for _ in range(8):
        assert world.request("agent-alice-ro", "DELETE", "/v1/item/x").status_code == 401
    assert world.request("agent-alice-ro", "GET", "/v1/who").status_code == 200


def test_effective_rights_function_pins():
    assert agent_auth.effective_rights("root", None) == {"read", "write", "delete", "admin"}
    assert agent_auth.effective_rights("user", None) == {"read", "write", "delete"}
    assert agent_auth.effective_rights("user", ("admin",)) == frozenset()
    assert agent_auth.effective_rights("root", ("read",)) == {"read"}
    assert agent_auth.effective_rights("root", ()) == frozenset()
    assert agent_auth.effective_rights("monitor", None) == frozenset()


# ── Missing principal ────────────────────────────────────────────────────────


def test_missing_principal_is_refused_and_consumes_no_nonce(make_world):
    world = make_world()
    world.enroll("agent-ghost-01", "ghost")
    response = world.request("agent-ghost-01", "GET", "/v1/who")
    assert response.status_code == 401 and response.json() == FAILED
    assert world.nonce_rows() == []


# ── Signature before nonce ───────────────────────────────────────────────────


def test_unsigned_nonce_spray_writes_no_rows(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    other = Ed25519PrivateKey.generate()
    for _ in range(25):
        headers = sign_headers(other, "agent-alice-01", "GET", "/v1/who")
        assert world.client.get("/v1/who", headers=headers).status_code == 401
    assert world.nonce_rows() == []


def test_concurrent_requests_with_one_nonce_have_exactly_one_winner(make_world):
    world = make_world(limit=10000)
    world.enroll("agent-alice-01", "alice")
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who")
    statuses: list[int] = []
    lock = threading.Lock()
    barrier = threading.Barrier(12)

    def worker():
        barrier.wait()
        status = world.client.get("/v1/who", headers=headers).status_code
        with lock:
            statuses.append(status)

    threads = [threading.Thread(target=worker) for _ in range(12)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(statuses) == [200] + [401] * 11
    assert len(world.nonce_rows()) == 1


# ── Uniform work across failure classes (finding 4) ──────────────────────────


def _failure_requests(world: World):
    now = int(time.time())
    return {
        "unknown": lambda: world.client.get(
            "/v1/who", headers=sign_headers(Ed25519PrivateKey.generate(), "agent-nobody-01", "GET", "/v1/who")
        ),
        "revoked": lambda: world.request("agent-revoked", "GET", "/v1/who"),
        "expired": lambda: world.request("agent-expired", "GET", "/v1/who"),
        "skew_past": lambda: world.request("agent-alice-01", "GET", "/v1/who", timestamp=now - 5000),
        "skew_future": lambda: world.request("agent-alice-01", "GET", "/v1/who", timestamp=now + 5000),
        "wrong_audience": lambda: world.request("agent-alice-01", "GET", "/v1/who", audience="elsewhere"),
        "tampered_query": lambda: world.request("agent-alice-01", "GET", "/v1/query?a=2", signed_query="a=1"),
        "bad_signature": lambda: world.request("agent-alice-01", "GET", "/v1/who", signature=bytes(64)),
        "wrong_body": lambda: world.client.post(
            "/v1/echo",
            content=b"two",
            headers=sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "POST", "/v1/echo", body=b"one"),
        ),
        "oversize_body": lambda: world.request("agent-alice-01", "POST", "/v1/echo", body=b"z" * 400),
        "missing_timestamp": lambda: world.client.get(
            "/v1/who",
            headers={
                k: v
                for k, v in sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who").items()
                if k != "X-MNEMOS-Timestamp"
            },
        ),
        "bad_agent_id_text": lambda: world.client.get(
            "/v1/who",
            headers={
                **sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who"),
                "Authorization": "Agent BAD ID:AAAA",
            },
        ),
        "bad_base64": lambda: world.client.get(
            "/v1/who",
            headers={
                **sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who"),
                "Authorization": "Agent agent-alice-01:***",
            },
        ),
    }


def test_every_failure_class_has_the_same_response_and_does_the_same_work(make_world, monkeypatch):
    world = make_world(limit=10000)
    world.enroll("agent-alice-01", "alice")
    world.enroll("agent-revoked", "alice")
    world.revoke("agent-revoked")
    world.enroll("agent-expired", "alice", expires_at=T_EXPIRED)
    monkeypatch.setattr(agent_auth, "_body_max_bytes", 100)
    verify_calls: list = []
    real_verify = agent_auth.verify_request

    def counting_verify(*args, **kwargs):
        verify_calls.append(args)
        return real_verify(*args, **kwargs)

    monkeypatch.setattr(agent_auth, "verify_request", counting_verify)
    lookups = world.spy(monkeypatch, world.backend.agent_identities, "get_agent_identity")
    nonces = world.spy(monkeypatch, world.backend.agent_identities, "record_nonce")

    for name, send in _failure_requests(world).items():
        verify_calls.clear()
        lookups.clear()
        response = send()
        assert response.status_code == 401, name
        assert response.json() == FAILED, name
        assert len(verify_calls) == 1, f"{name}: verify ran {len(verify_calls)} times"
        assert len(lookups) == 1, f"{name}: identity read ran {len(lookups)} times"
    assert nonces == []


def test_success_path_verifies_exactly_once(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    verify_calls: list = []
    real_verify = agent_auth.verify_request
    monkeypatch.setattr(agent_auth, "verify_request", lambda *a, **k: (verify_calls.append(1), real_verify(*a, **k))[1])
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200
    assert len(verify_calls) == 1


# ── Body bound (finding 2) ───────────────────────────────────────────────────


def _request_with_chunks(chunks, headers=None):
    queue = list(chunks)
    delivered = {"calls": 0}

    async def receive():
        delivered["calls"] += 1
        if queue:
            chunk = queue.pop(0)
            return {"type": "http.request", "body": chunk, "more_body": bool(queue)}
        return {"type": "http.disconnect"}

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/v1/echo",
        "query_string": b"",
        "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
    }
    return StarletteRequest(scope, receive), delivered


def test_streaming_body_over_the_cap_is_abandoned_early():
    import asyncio

    request, delivered = _request_with_chunks([b"a" * 60] * 50)
    with pytest.raises(agent_auth._AgentAuthFailure):
        asyncio.run(agent_auth._read_bounded_body(request, 100))
    assert delivered["calls"] <= 3


def test_lying_content_length_cannot_buy_extra_bytes():
    import asyncio

    request, delivered = _request_with_chunks([b"a" * 60] * 50, headers={"content-length": "10"})
    with pytest.raises(agent_auth._AgentAuthFailure):
        asyncio.run(agent_auth._read_bounded_body(request, 100))
    assert delivered["calls"] <= 3


def test_declared_content_length_over_the_cap_reads_nothing():
    import asyncio

    request, delivered = _request_with_chunks([b"a" * 60] * 50, headers={"content-length": "5000"})
    with pytest.raises(agent_auth._AgentAuthFailure):
        asyncio.run(agent_auth._read_bounded_body(request, 100))
    assert delivered["calls"] == 0


def test_unparseable_content_length_is_refused():
    import asyncio

    request, delivered = _request_with_chunks([b"a"], headers={"content-length": "lots"})
    with pytest.raises(agent_auth._AgentAuthFailure):
        asyncio.run(agent_auth._read_bounded_body(request, 100))
    assert delivered["calls"] == 0


def test_body_at_the_cap_is_accepted_and_cached_for_the_handler():
    import asyncio

    request, _ = _request_with_chunks([b"a" * 50, b"b" * 50])
    data = asyncio.run(agent_auth._read_bounded_body(request, 100))
    assert data == b"a" * 50 + b"b" * 50
    assert asyncio.run(request.body()) == data


def test_oversize_streamed_body_is_refused_end_to_end(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    monkeypatch.setattr(agent_auth, "_body_max_bytes", 200)
    body = b"q" * 5000
    headers = sign_headers(world.keys["agent-alice-01"], "agent-alice-01", "POST", "/v1/echo", body=body)

    def chunks():
        for index in range(0, len(body), 500):
            yield body[index : index + 500]

    response = world.client.post("/v1/echo", content=chunks(), headers=headers)
    assert response.status_code == 401 and response.json() == FAILED
    assert world.nonce_rows() == []


# ── Failure limiter (finding 3) ──────────────────────────────────────────────


def test_spent_claimed_id_budget_rejects_before_any_database_read(make_world, monkeypatch):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    lookups = world.spy(monkeypatch, world.backend.agent_identities, "get_agent_identity")
    for _ in range(3):
        bad = world.request("agent-alice-01", "GET", "/v1/who", signature=bytes(64))
        assert bad.status_code == 401
    lookups.clear()
    # A request whose signature is valid does not bypass the spent budget.
    valid = world.request("agent-alice-01", "GET", "/v1/who")
    assert valid.status_code == 429
    assert valid.json() == FAILED
    assert int(valid.headers["Retry-After"]) >= 1
    assert lookups == []


def test_failures_from_other_sources_do_not_block_the_victim(make_world, monkeypatch):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    current = {"source": "198.51.100.1"}
    monkeypatch.setattr(agent_auth, "_source_address", lambda request: current["source"])
    for index in range(30):
        current["source"] = f"203.0.113.{index}"
        assert world.request("agent-alice-01", "GET", "/v1/who", signature=bytes(64)).status_code == 401
    current["source"] = "192.0.2.50"
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200


def test_one_abusive_source_is_throttled_per_id_and_overall(make_world, monkeypatch):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    monkeypatch.setattr(agent_auth, "_source_address", lambda request: "198.51.100.1")
    for _ in range(3):
        assert world.request("agent-alice-01", "GET", "/v1/who", signature=bytes(64)).status_code == 401
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 429
    # Spraying many different claimed ids spends the per-source budget (limit x factor).
    other = Ed25519PrivateKey.generate()
    spray_statuses = [
        world.client.get(
            "/v1/who", headers=sign_headers(other, f"agent-spray-{index:02d}", "GET", "/v1/who")
        ).status_code
        for index in range(3 * SOURCE_FACTOR + 3)
    ]
    assert spray_statuses[: 3 * SOURCE_FACTOR - 3] == [401] * (3 * SOURCE_FACTOR - 3)
    assert spray_statuses[-1] == 429


def test_budget_recovers_after_the_window(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")
    clock = {"t": 5000.0}
    monkeypatch.setattr(agent_auth, "_monotonic", lambda: clock["t"])
    for _ in range(2):
        world.request("agent-alice-01", "GET", "/v1/who", signature=bytes(64))
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 429
    clock["t"] += 61
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200


def test_successful_requests_do_not_consume_the_budget(make_world):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    for _ in range(12):
        assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200


def test_limiter_has_no_id_only_budget(monkeypatch):
    monkeypatch.setattr(agent_auth, "_failure_limit", 3)
    limiter = agent_auth._FailureLimiter()
    for index in range(3 * SOURCE_FACTOR):
        limiter.record("claimed-x", f"source-{index}", 100.0)
    assert limiter.retry_after("claimed-x", "source-fresh", 101.0) is None
    for _ in range(3):
        limiter.record("claimed-x", "source-a", 100.0)
    assert limiter.retry_after("claimed-x", "source-a", 101.0) is not None
    assert limiter.retry_after("claimed-y", "source-a", 101.0) is None


def test_limiter_tables_are_bounded_and_evict_the_oldest(monkeypatch):
    monkeypatch.setattr(agent_auth, "_failure_limit", 3)
    monkeypatch.setattr(agent_auth, "_FAILURE_TABLE_MAX", 5)
    limiter = agent_auth._FailureLimiter()
    for index in range(40):
        limiter.record(f"claimed-{index}", f"source-{index}", 100.0 + index * 0.001)
    assert limiter.sizes() == (5, 5)
    assert [pair[0] for pair in limiter._by_pair] == [f"claimed-{index}" for index in range(35, 40)]


def test_limiter_window_expiry_pin(monkeypatch):
    monkeypatch.setattr(agent_auth, "_failure_limit", 2)
    limiter = agent_auth._FailureLimiter()
    limiter.record("c", "s", 10.0)
    limiter.record("c", "s", 11.0)
    assert limiter.retry_after("c", "s", 12.0) is not None
    assert limiter.retry_after("c", "s", 10.0 + agent_auth._FAILURE_WINDOW_SECONDS - 0.1) is not None
    assert limiter.retry_after("c", "s", 10.0 + agent_auth._FAILURE_WINDOW_SECONDS + 0.5) is None


# ── Infrastructure errors (finding 7) ────────────────────────────────────────


def test_store_outage_is_503_uniformly_and_never_counted(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")
    original = world.backend.agent_identities.get_agent_identity

    async def broken(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(world.backend.agent_identities, "get_agent_identity", broken)
    for _ in range(6):
        response = world.request("agent-alice-01", "GET", "/v1/who")
        assert response.status_code == 503
        assert response.json() == {"detail": agent_auth.AGENT_AUTH_UNAVAILABLE_DETAIL}
    monkeypatch.setattr(world.backend.agent_identities, "get_agent_identity", original)
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200


def test_nonce_write_outage_is_503_and_not_counted(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")

    async def broken(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(world.backend.agent_identities, "record_nonce", broken)
    for _ in range(5):
        assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 503


def test_principal_read_outage_is_503(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")

    async def broken(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(world.backend.oauth, "lookup_principal", broken)
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 503


def test_missing_capability_is_503(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    monkeypatch.setattr(SqliteBackend, "capabilities", property(lambda self: set()))
    response = world.request("agent-alice-01", "GET", "/v1/who")
    assert response.status_code == 503
    assert response.json() == {"detail": agent_auth.AGENT_AUTH_UNAVAILABLE_DETAIL}


def test_claimed_id_in_logs_is_bounded_and_escaped(make_world, caplog):
    world = make_world()
    hostile = "x" * 5000 + "\n[AGENT] forged line"
    with caplog.at_level("WARNING", logger="mnemos.api.agent_auth"):
        response = world.client.get(
            "/v1/who",
            headers={
                "Authorization": f"Agent {hostile.replace(chr(10), '')}:AAAA",
                "X-MNEMOS-Timestamp": str(int(time.time())),
                "X-MNEMOS-Nonce": new_nonce(),
            },
        )
    assert response.status_code == 401
    lines = [record.getMessage() for record in caplog.records if "claimed id" in record.getMessage()]
    assert lines and all(len(line) < 400 and "\n" not in line for line in lines)
    assert agent_auth._loggable("a\nb") == "'a\\nb'"
    assert len(agent_auth._safe_claimed("y" * 500)) == 64


# ── Nonce store pruning and bounds ───────────────────────────────────────────


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime.now(timezone.utc)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)

    @property
    def stamp(self) -> int:
        return int(self.now.timestamp())

    def install(self, monkeypatch) -> "FakeClock":
        """Make the server clock AND the repository's bound check read this clock."""
        from mnemos.persistence import agent_identity_sql

        monkeypatch.setattr(agent_auth, "_utcnow", self)
        monkeypatch.setattr(
            agent_identity_sql,
            "_now_canonical",
            lambda: self.now.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z",
        )
        return self


NONCE_LIFETIME = 2 * 300 + 60


def test_cap_reached_with_unexpired_rows_is_503_uncounted_then_pruned_after_expiry(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")
    world.backend.agent_identities._max_nonces_per_agent = 5
    clock = FakeClock().install(monkeypatch)
    first_headers = sign_headers(
        world.keys["agent-alice-01"], "agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp
    )
    assert world.client.get("/v1/who", headers=first_headers).status_code == 200
    for _ in range(4):
        assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    assert len(world.nonce_rows()) == 5
    # Unexpired rows are never pruned; the refusal is a uniform 503 and is never counted (limit is 2).
    clock.advance(NONCE_LIFETIME - 10)
    for _ in range(6):
        response = world.request("agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp)
        assert response.status_code == 503
        assert response.json() == {"detail": agent_auth.AGENT_AUTH_UNAVAILABLE_DETAIL}
    assert len(world.nonce_rows()) == 5
    # Past the replay window the next valid request succeeds and the old rows are gone.
    clock.advance(20)
    assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    assert len(world.nonce_rows()) == 1
    # The pruned nonce cannot be replayed: the timestamp window refuses it, and nothing is stored.
    replay = world.client.get("/v1/who", headers=first_headers)
    assert replay.status_code == 401 and replay.json() == FAILED
    assert len(world.nonce_rows()) == 1


def test_global_ceiling_is_503_and_prunes_only_expired_rows(make_world, monkeypatch):
    world = make_world(limit=2)
    world.enroll("agent-alice-01", "alice")
    world.enroll("agent-alice-02", "alice")
    world.backend.agent_identities._max_nonces = 3
    clock = FakeClock().install(monkeypatch)
    for agent in ("agent-alice-01", "agent-alice-02", "agent-alice-01"):
        assert world.request(agent, "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    assert world.request("agent-alice-02", "GET", "/v1/who", timestamp=clock.stamp).status_code == 503
    assert len(world.nonce_rows()) == 3
    clock.advance(NONCE_LIFETIME + 5)
    assert world.request("agent-alice-02", "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    assert len(world.nonce_rows()) == 1


def test_periodic_sweep_prunes_expired_rows_without_a_cap_event(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    clock = FakeClock().install(monkeypatch)
    monkeypatch.setattr(agent_auth, "_PRUNE_EVERY", 2)
    monkeypatch.setattr(agent_auth, "_nonce_writes", 0)
    for _ in range(3):
        assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    old_rows = len(world.nonce_rows())
    clock.advance(NONCE_LIFETIME + 5)
    for _ in range(3):
        assert world.request("agent-alice-01", "GET", "/v1/who", timestamp=clock.stamp).status_code == 200
    rows = world.nonce_rows()
    assert old_rows >= 3
    assert len(rows) <= 3 + 1  # every old row swept; at most the newest few remain
    assert all(row[3] > clock.now.strftime("%Y-%m-%dT%H:%M:%S") for row in rows)


def test_sweep_failure_does_not_fail_the_request(make_world, monkeypatch):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    monkeypatch.setattr(agent_auth, "_PRUNE_EVERY", 1)

    async def broken(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(world.backend.agent_identities, "prune_nonces", broken)
    assert world.request("agent-alice-01", "GET", "/v1/who").status_code == 200


# ── Source address (proxy handling and IPv6) ─────────────────────────────────


def _request_from(host, forwarded=()):
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "query_string": b"",
        "headers": [(b"x-forwarded-for", value.encode()) for value in forwarded],
        "client": (host, 4242),
    }
    return StarletteRequest(scope)


@pytest.fixture
def proxy_settings(monkeypatch):
    from mnemos.core import rate_limit

    def apply(trust: bool, hops: int = 1):
        monkeypatch.setattr(rate_limit, "RATE_LIMIT_TRUST_PROXY", trust)
        monkeypatch.setattr(rate_limit, "RATE_LIMIT_TRUSTED_PROXY_HOPS", hops)

    apply(False)
    return apply


def test_forwarded_for_is_ignored_by_default(proxy_settings):
    request = _request_from("198.51.100.9", ["203.0.113.5"])
    assert agent_auth._source_address(request) == "198.51.100.9"


def test_forwarded_for_is_honored_with_the_trusted_hop_setting(proxy_settings):
    proxy_settings(True, 1)
    assert agent_auth._source_address(_request_from("192.0.2.1", ["192.0.2.99, 203.0.113.5"])) == "203.0.113.5"
    proxy_settings(True, 2)
    assert agent_auth._source_address(_request_from("192.0.2.1", ["192.0.2.99, 203.0.113.5"])) == "192.0.2.99"


def test_short_or_unusable_forwarded_chain_falls_back_to_the_direct_peer(proxy_settings):
    proxy_settings(True, 2)
    assert agent_auth._source_address(_request_from("192.0.2.1", ["203.0.113.5"])) == "192.0.2.1"
    proxy_settings(True, 1)
    assert agent_auth._source_address(_request_from("192.0.2.1", ["not-an-address"])) == "192.0.2.1"


def test_ipv6_sources_aggregate_to_their_slash_64(proxy_settings):
    one = agent_auth._source_address(_request_from("2001:db8:1:2:aaaa::1"))
    two = agent_auth._source_address(_request_from("2001:db8:1:2:bbbb::2"))
    other = agent_auth._source_address(_request_from("2001:db8:1:3::1"))
    assert one == two == "2001:db8:1:2::/64"
    assert other != one
    assert agent_auth._source_address(_request_from("::ffff:192.0.2.7")) == "192.0.2.7"


def test_forwarded_hops_with_a_port_are_normalized(proxy_settings):
    proxy_settings(True, 1)
    assert agent_auth._source_address(_request_from("192.0.2.1", ["1.2.3.4:5678"])) == "1.2.3.4"
    assert agent_auth._source_address(_request_from("192.0.2.1", ["[2001:db8::1]:80"])) == "2001:db8::/64"
    assert agent_auth._source_address(_request_from("192.0.2.1", ["1.2.3.4:5678:9"])) == "192.0.2.1"
    assert agent_auth._source_address(_request_from("192.0.2.1", ["1.2.3"])) == "192.0.2.1"


def test_trusted_proxy_clients_get_separate_budgets_end_to_end(make_world, proxy_settings):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    proxy_settings(True, 1)
    for _ in range(3):
        bad = world.request(
            "agent-alice-01", "GET", "/v1/who", signature=bytes(64), extra_headers={"X-Forwarded-For": "203.0.113.1"}
        )
        assert bad.status_code == 401
    victim = world.request("agent-alice-01", "GET", "/v1/who", extra_headers={"X-Forwarded-For": "203.0.113.2"})
    assert victim.status_code == 200


def test_untrusted_forwarded_for_cannot_mint_budgets_end_to_end(make_world, proxy_settings):
    world = make_world(limit=3)
    world.enroll("agent-alice-01", "alice")
    for index in range(3):
        world.request(
            "agent-alice-01",
            "GET",
            "/v1/who",
            signature=bytes(64),
            extra_headers={"X-Forwarded-For": f"203.0.113.{index}"},
        )
    spent = world.request("agent-alice-01", "GET", "/v1/who", extra_headers={"X-Forwarded-For": "203.0.113.99"})
    assert spent.status_code == 429


# ── Method gating pins ───────────────────────────────────────────────────────


def test_head_needs_read_not_write(make_world):
    world = make_world()
    world.enroll("agent-alice-ro", "alice", scopes=("read",))
    assert world.request("agent-alice-ro", "HEAD", "/v1/any").status_code == 200
    world.enroll("agent-alice-wo", "alice", scopes=("write",))
    assert world.request("agent-alice-wo", "HEAD", "/v1/any").status_code == 401


def test_unknown_methods_are_refused_even_with_full_rights(make_world):
    world = make_world()
    world.enroll("agent-root-all", "rooty")
    assert world.request("agent-root-all", "GET", "/v1/any").status_code == 200
    response = world.request("agent-root-all", "PROPFIND", "/v1/any")
    assert response.status_code == 401 and response.json() == FAILED


def test_method_scope_table_pin():
    assert agent_auth._METHOD_SCOPE == {
        "GET": "read",
        "HEAD": "read",
        "OPTIONS": "read",
        "POST": "write",
        "PUT": "write",
        "PATCH": "write",
        "DELETE": "delete",
    }


# ── Signature wire form ──────────────────────────────────────────────────────

_URLSAFE = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"


def _signed_with_marker(world, agent, marker_chars):
    """Headers whose unpadded signature contains one of ``marker_chars``."""
    for _ in range(200):
        headers = sign_headers(world.keys[agent], agent, "GET", "/v1/who")
        text = headers["Authorization"].split(":", 1)[1]
        if any(char in text for char in marker_chars):
            return headers, text
    raise AssertionError("no signature with the wanted characters")


def _with_signature(headers, agent, text):
    return {**headers, "Authorization": f"Agent {agent}:{text}"}


def test_signature_wire_form_is_unpadded_urlsafe_and_canonical(make_world):
    world = make_world()
    world.enroll("agent-alice-01", "alice")
    agent = "agent-alice-01"
    headers, text = _signed_with_marker(world, agent, "-_")
    assert len(text) == 86
    standard = text.replace("-", "+").replace("_", "/")
    last = _URLSAFE.index(text[-1])
    noncanonical = text[:-1] + _URLSAFE[(last + 1) % 64]
    refused = {
        "padded": text + "==",
        "standard alphabet": standard,
        "standard padded": standard + "==",
        "noncanonical trailing bits": noncanonical,
        "embedded space": text[:40] + " " + text[40:],
        "too short": text[:-4],
        "too long": text + "AAAA",
    }
    for label, candidate in refused.items():
        response = world.client.get("/v1/who", headers=_with_signature(headers, agent, candidate))
        assert response.status_code == 401, label
    assert world.client.get("/v1/who", headers=headers).status_code == 200


def test_decode_signature_round_trip_and_strictness():
    raw = bytes(range(64))
    text = base64.urlsafe_b64encode(raw).decode().rstrip("=")
    assert agent_auth._decode_signature(text) == raw
    for bad in ("", text + "=", text[:-1], text.replace("-", "+")):
        if bad == text.replace("-", "+") and bad == text:
            continue
        with pytest.raises(ValueError):
            agent_auth._decode_signature(bad)
