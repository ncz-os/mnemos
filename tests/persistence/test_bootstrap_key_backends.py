"""First-key registration on each live database.

Runs for every engine whose DSN variable is set. The live suites use
disposable databases, so the test may empty ``api_keys``.
"""

from __future__ import annotations

import hashlib
import os
from types import SimpleNamespace

import pytest

from mnemos.persistence.bootstrap_key import seed_bootstrap_api_key
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_acl_contract import _open_live

_ENGINES = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}
KEY = "c" * 64


async def _open(engine):
    if engine != "db2":
        return await _open_live(engine)
    from mnemos.core.config import get_settings
    from mnemos.persistence.db2 import Db2Backend, create_db2_pool
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_db2_pool(os.environ["MNEMOS_TEST_DB2_DSN"])
    # The width the other suites provision with: opening with another one would
    # size the shared test database for them.
    backend = Db2Backend(pool, provisioned_settings(get_settings().database.embedding_dim))
    await backend.open()
    return backend


async def _run(backend, sql, *params):
    async with backend.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", list(_ENGINES))
async def test_first_key_is_registered_once_and_can_sign_in(engine):
    if not os.environ.get(_ENGINES[engine]):
        pytest.skip(f"{_ENGINES[engine]} is not set")
    settings = SimpleNamespace(auth=SimpleNamespace(enabled=True), server=SimpleNamespace(api_key=KEY))
    backend = await _open(engine)
    try:
        await _run(backend, "DELETE FROM api_keys")
        if engine != "postgres":  # PostgreSQL rows reference the seeded user
            await _run(backend, "DELETE FROM users WHERE id = 'default'")
        assert await seed_bootstrap_api_key(backend, settings) is True
        assert await seed_bootstrap_api_key(backend, settings) is False
        async with backend.transactional() as tx:
            row = await backend.oauth.lookup_api_key(tx, hashlib.sha256(KEY.encode()).hexdigest())
        assert row["user_id"] == "default"
        assert row["role"] == "root"
        assert not row["revoked"]
    finally:
        await _run(backend, "DELETE FROM api_keys")
        await backend.close()
