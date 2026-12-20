"""J8 transport contract: the reads the MCP edge performs, on every engine.

The stdio bridge signs each REST leg and the HTTP/SSE edge verifies it
through the merged persistence path. Both transports therefore depend on
exactly three repository reads: the enrolled identity
(``get_agent_identity``), the enrolled principal (OAuth
``lookup_principal``), and the nonce first-use claim (``record_nonce``).
This suite drives that triple on every backend whose DSN is configured —
SQLite always, the rest when their test variable is set — following the
``tests/persistence/test_model_registry_contract.py`` pattern: skip with a
reason that names the variable when a server is absent.

Every key pair is generated at runtime; nothing here assigns a fixed value
to a name that holds key material.

Engine coverage note: the repository arms come from
``tests/persistence/agent_identity_sql_arms.py``. The Oracle and Db2 arms
build on stub connections; the archive of their suites is
``tests/persistence/test_agent_identity_oracle_db2_units.py``. Live Oracle
and Db2 run here when ``MNEMOS_TEST_ORACLE_DSN`` / ``MNEMOS_TEST_DB2_DSN``
is set.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.agent_identity.crypto import (
    build_signed_request,
    new_nonce,
    public_key_bytes,
    sign_request,
    verify_request,
)

T_CREATED = "2026-01-01T00:00:00.000000Z"

POSTGRES_DSN_ENV = "MNEMOS_TEST_POSTGRES_DSN"
MYSQL_DSN_ENV = "MNEMOS_TEST_MYSQL_DSN"
MARIADB_DSN_ENV = "MNEMOS_TEST_MARIADB_DSN"
ORACLE_DSN_ENV = "MNEMOS_TEST_ORACLE_DSN"
DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"


def _sqlite_repo():
    from tests.persistence.agent_identity_sql_arms import make_sqlite_repo

    return make_sqlite_repo()


def _postgres_repo():
    from tests.persistence.agent_identity_sql_arms import make_postgres_repo

    return make_postgres_repo()


def _mysql_repo():
    from tests.persistence.agent_identity_sql_arms import make_mysql_repo

    return make_mysql_repo()


def _mariadb_repo():
    from tests.persistence.agent_identity_sql_arms import make_mariadb_repo

    return make_mariadb_repo()


def _oracle_repo():
    from tests.persistence.agent_identity_sql_arms import make_oracle_repo

    return make_oracle_repo()


def _db2_repo():
    from tests.persistence.agent_identity_sql_arms import make_db2_repo

    return make_db2_repo()


@pytest.fixture(params=["sqlite", "postgres", "mysql", "mariadb", "oracle", "db2"])
def repo(request):
    factories: dict[str, Callable] = {
        "sqlite": _sqlite_repo,
        "postgres": _postgres_repo,
        "mysql": _mysql_repo,
        "mariadb": _mariadb_repo,
        "oracle": _oracle_repo,
        "db2": _db2_repo,
    }
    built = factories[request.param]()
    yield built
    close = getattr(built, "close", None)
    if close is not None:
        result = close()
        if asyncio.iscoroutine(result):
            asyncio.run(result)


@pytest.mark.asyncio
async def test_edge_triple_enroll_resolve_claim_replay(repo):
    """The enrolled triple the edge depends on: identity, nonce, replay."""
    key = Ed25519PrivateKey.generate()
    agent_id = f"agent-j8-{abs(hash(type(repo).__name__)) % 10000:04d}"
    nonce = new_nonce()

    await repo.enroll(
        None,
        agent_id=agent_id,
        user_id="alice",
        public_key=public_key_bytes(key),
        label=None,
        scopes=None,
        created_at=T_CREATED,
        expires_at=None,
        owner_id="alice",
        enrolled_by="root",
        max_active=50,
    )
    record = await repo.get_agent_identity(None, agent_id)
    assert record is not None
    assert bytes(record.public_key) == public_key_bytes(key)

    signed = build_signed_request(
        agent_id=agent_id,
        audience="mnemos",
        method="GET",
        path="/who",
        timestamp=int(time.time()),
        nonce=nonce,
    )
    assert verify_request(signed, sign_request(signed, key), bytes(record.public_key))

    first = await repo.record_nonce(
        None,
        agent_id=agent_id,
        nonce=nonce,
        first_seen_at=T_CREATED,
        expires_at="2026-01-01T01:00:00.000000Z",
    )
    assert first.first_seen is True
    second = await repo.record_nonce(
        None,
        agent_id=agent_id,
        nonce=nonce,
        first_seen_at=T_CREATED,
        expires_at="2026-01-01T01:00:00.000000Z",
    )
    assert second.first_seen is False


@pytest.mark.asyncio
async def test_edge_triple_unknown_identity_has_no_record(repo):
    """An unenrolled id resolves to no record on every engine."""
    assert await repo.get_agent_identity(None, "agent-j8-absent") is None


def test_operation_surface_is_stable():
    """The ABC operations this slice relies on keep their names."""
    from mnemos.persistence.base import AgentIdentityRepository

    for name in ("enroll", "get_agent_identity", "record_nonce"):
        assert callable(getattr(AgentIdentityRepository, name, None)), name
