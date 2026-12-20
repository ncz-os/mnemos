"""Shared namespace-isolation fixtures: PG URL, Tenant/NamespaceHarness, ``pg_app``.

These fixtures live outside any ``test_*.py`` module (like
``tests/oauth_backend_helpers.py``) so ``tests/conftest.py`` does not have to
import a test module at collection time. Test modules that need the typed
``NamespaceHarness`` annotation still import it from here.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import uuid
from dataclasses import dataclass
from typing import Any

import pytest_asyncio
from httpx import ASGITransport, AsyncClient

PG_URL = os.getenv("MNEMOS_TEST_DB")


@dataclass(frozen=True)
class Tenant:
    user_id: str
    namespace: str
    api_key: str

    @property
    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}


@dataclass(frozen=True)
class NamespaceHarness:
    client: AsyncClient
    pool: Any
    prefix: str
    alice: Tenant
    bob: Tenant


def _hash_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode()).hexdigest()


def _headers(raw_key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {raw_key}"}


async def _seed_api_key(conn, *, user_id: str, namespace: str, raw_key: str, role: str = "user") -> None:
    await conn.execute(
        """
        INSERT INTO users (id, display_name, role, namespace)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (id) DO UPDATE
        SET role = EXCLUDED.role,
            namespace = EXCLUDED.namespace,
            updated_at = NOW()
        """,
        user_id,
        user_id,
        role,
        namespace,
    )
    await conn.execute(
        """
        INSERT INTO api_keys (user_id, key_hash, key_prefix, label, revoked)
        VALUES ($1, $2, $3, $4, FALSE)
        ON CONFLICT (key_hash) DO UPDATE
        SET user_id = EXCLUDED.user_id,
            label = EXCLUDED.label,
            revoked = FALSE
        """,
        user_id,
        _hash_key(raw_key),
        raw_key[:12],
        f"namespace-isolation-{user_id}",
    )


@pytest_asyncio.fixture
async def pg_app(monkeypatch):
    import asyncpg

    import mnemos.core.lifecycle as lc
    from mnemos.api.dependencies import configure_auth
    from mnemos.api.main import app
    from mnemos.persistence.postgres import PostgresBackend

    assert PG_URL is not None
    prefix = f"nsiso{uuid.uuid4().hex[:12]}"
    pool = await asyncpg.create_pool(PG_URL, min_size=1, max_size=4)
    background_tasks: list[asyncio.Task] = []

    def _schedule_background(coro):
        task = asyncio.create_task(coro)
        background_tasks.append(task)
        return task

    monkeypatch.setattr(lc, "_pool", pool)
    backend = PostgresBackend(pool, object())
    monkeypatch.setattr(lc, "_persistence_backend", backend)
    monkeypatch.setattr(lc, "_cache", None)
    monkeypatch.setattr(lc, "_schedule_background", _schedule_background)
    app.state.pool = pool
    # Auth resolves the backend from the app state (production startup sets
    # both); without this every authenticated route 503s.
    monkeypatch.setattr(app.state, "persistence_backend", backend, raising=False)
    configure_auth({"enabled": True, "default_namespace": "default", "personal_user_id": "default"})

    alice = Tenant(
        user_id=f"{prefix}alice",
        namespace=f"{prefix}nsA",
        api_key=f"{prefix}-alice-{uuid.uuid4().hex}",
    )
    bob = Tenant(
        user_id=f"{prefix}bob",
        namespace=f"{prefix}nsB",
        api_key=f"{prefix}-bob-{uuid.uuid4().hex}",
    )

    async with pool.acquire() as conn:
        await _seed_api_key(conn, user_id=alice.user_id, namespace=alice.namespace, raw_key=alice.api_key)
        await _seed_api_key(conn, user_id=bob.user_id, namespace=bob.namespace, raw_key=bob.api_key)

    transport = ASGITransport(app=app)
    try:
        async with AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield NamespaceHarness(client=client, pool=pool, prefix=prefix, alice=alice, bob=bob)
    finally:
        if background_tasks:
            await asyncio.gather(*background_tasks, return_exceptions=True)
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM entities WHERE owner_id LIKE $1", f"{prefix}%")
            await conn.execute("DELETE FROM state WHERE owner_id LIKE $1", f"{prefix}%")
            await conn.execute("DELETE FROM journal WHERE owner_id LIKE $1", f"{prefix}%")
            await conn.execute("DELETE FROM api_keys WHERE label LIKE $1", f"namespace-isolation-{prefix}%")
            await conn.execute("DELETE FROM users WHERE id LIKE $1", f"{prefix}%")
        configure_auth({"enabled": False})
        await pool.close()
