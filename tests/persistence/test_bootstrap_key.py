"""The first root API key on a new install, against a real SQLite store."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.persistence.bootstrap_key import seed_bootstrap_api_key
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

pytest.importorskip("aiosqlite")
pytest.importorskip("sqlite_vec")

KEY = "a" * 64
OTHER = "b" * 64


def _settings(key: str, *, auth: bool = True) -> SimpleNamespace:
    return SimpleNamespace(auth=SimpleNamespace(enabled=auth), server=SimpleNamespace(api_key=key))


@pytest_asyncio.fixture
async def backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    store = SqliteBackend(tmp_path / "boot.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=768)))
    await store.open()
    try:
        yield store
    finally:
        await store.close()


async def _key_count(backend) -> int:
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        return await ops.scalar("SELECT COUNT(*) FROM api_keys")


async def _lookup(backend, key):
    async with backend.transactional() as tx:
        return await backend.oauth.lookup_api_key(tx, hashlib.sha256(key.encode()).hexdigest())


@pytest.mark.asyncio
async def test_first_key_is_registered_as_root(backend):
    assert await seed_bootstrap_api_key(backend, _settings(KEY)) is True
    row = await _lookup(backend, KEY)
    assert row["user_id"] == "default"
    assert row["role"] == "root"
    assert not row["revoked"]


@pytest.mark.asyncio
async def test_existing_keys_are_left_alone(backend):
    await seed_bootstrap_api_key(backend, _settings(KEY))
    assert await seed_bootstrap_api_key(backend, _settings(OTHER)) is False
    assert await _lookup(backend, OTHER) is None


@pytest.mark.asyncio
async def test_restart_with_the_same_key_is_a_no_op(backend):
    await seed_bootstrap_api_key(backend, _settings(KEY))
    assert await seed_bootstrap_api_key(backend, _settings(KEY)) is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "settings",
    [_settings("short"), _settings(""), _settings("   "), _settings(KEY, auth=False)],
    ids=["short", "unset", "blank", "auth-off"],
)
async def test_nothing_is_stored(backend, settings):
    assert await seed_bootstrap_api_key(backend, settings) is False
    assert await _key_count(backend) == 0


@pytest.mark.asyncio
async def test_revoked_keys_are_not_replaced(backend):
    await seed_bootstrap_api_key(backend, _settings(KEY))
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("UPDATE api_keys SET revoked = 1")
    assert await seed_bootstrap_api_key(backend, _settings(OTHER)) is False
    assert await _key_count(backend) == 1


@pytest.mark.asyncio
async def test_a_plain_default_user_is_not_promoted(backend):
    async def run(sql):
        async with backend.transactional() as tx:
            await _Ops(tx, transaction_dialect(tx)).execute(sql)

    await run("UPDATE users SET role = 'user' WHERE id = 'default'")
    assert await seed_bootstrap_api_key(backend, _settings(KEY)) is False
    assert await _key_count(backend) == 0
