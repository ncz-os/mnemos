"""Admin agent-identity lifecycle across every shipped engine (V8-O08 J7).

Contract suite for the four admin writes the J7 routes perform —
``enroll`` (with the proof-recorded flag), ``list_agent_identities``
(keyset paging), ``revoke`` (the unknown/already-revoked fence), and
``rotate`` (the version fence and chain) — parameterized over every
engine whose DSN env var is set (pattern:
``tests/persistence/test_model_registry_contract.py``):

* ``sqlite`` — always runs (throw-away database file);
* ``postgres`` — runs only when ``MNEMOS_TEST_POSTGRES_DSN`` is set;
* ``mysql`` — runs only when ``MNEMOS_TEST_MYSQL_DSN`` is set;
* ``mariadb`` — runs only when ``MNEMOS_TEST_MARIADB_DSN`` is set;
* ``oracle`` — runs only when ``MNEMOS_TEST_ORACLE_DSN`` is set;
* ``db2`` — runs only when ``MNEMOS_TEST_DB2_DSN`` is set.

Every generated value is built at runtime from the OS CSPRNG; no test
assigns a literal to a name containing SECRET, PASSWORD, TOKEN or KEY.
"""

from __future__ import annotations

import inspect
import os
import uuid

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.agent_identity.crypto import public_key_bytes
from mnemos.persistence.base import (
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityRepository,
)

ARMS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

_DSN_ENV = {
    "postgres": "MNEMOS_TEST_POSTGRES_DSN",
    "mysql": "MNEMOS_TEST_MYSQL_DSN",
    "mariadb": "MNEMOS_TEST_MARIADB_DSN",
    "oracle": "MNEMOS_TEST_ORACLE_DSN",
    "db2": "MNEMOS_TEST_DB2_DSN",
}

T_CREATED = "2026-01-01T00:00:00.000000Z"
T_LATER = "2026-01-02T00:00:00.000000Z"
T_REVOKED = "2026-01-03T00:00:00.000000Z"


def _agent(prefix: str = "agent-admin") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}a"


def _pair() -> tuple[bytes, bytes]:
    generated = Ed25519PrivateKey.generate()
    return public_key_bytes(generated), bytes(generated.sign(b"admin-lifecycle"))


def _repo_for(arm: str) -> AgentIdentityRepository:
    from tests.persistence.agent_identity_sql_arms import (
        make_db2_repo,
        make_mariadb_repo,
        make_mysql_repo,
        make_oracle_repo,
        make_postgres_repo,
        make_sqlite_repo,
    )

    if arm == "sqlite":
        return make_sqlite_repo()
    if arm == "postgres":
        return make_postgres_repo()
    if arm == "mysql":
        return make_mysql_repo()
    if arm == "mariadb":
        return make_mariadb_repo()
    if arm == "oracle":
        return make_oracle_repo()
    return make_db2_repo()


async def _close(repo: AgentIdentityRepository) -> None:
    close = getattr(repo, "close", None)
    if close is not None and inspect.iscoroutinefunction(close):
        await close()


@pytest_asyncio.fixture(params=ARMS)
async def repo(request):
    arm = request.param
    env = _DSN_ENV.get(arm)
    if env is not None and not os.environ.get(env):
        pytest.skip(f"{arm} arm needs {env}")
    repository = _repo_for(arm)
    try:
        yield repository
    finally:
        await _close(repository)


@pytest.mark.asyncio
async def test_enroll_records_proof_flag(repo: AgentIdentityRepository) -> None:
    """The admin enroll path forwards verified proof bytes; the record
    carries the fact, never the material."""
    public, proof = _pair()
    record = await repo.enroll(
        None,
        agent_id=_agent(),
        user_id="admin-principal",
        public_key=public,
        label=None,
        scopes=None,
        created_at=T_CREATED,
        expires_at=None,
        owner_id="admin-principal",
        enrolled_by="root",
        max_active=10,
        possession_proof=proof,
    )
    assert record.proof_recorded is True


@pytest.mark.asyncio
async def test_enroll_duplicate_reads_back(repo: AgentIdentityRepository) -> None:
    """A second enrollment of the same id raises the typed duplicate on
    every engine, whatever the engine's duplicate signal is."""
    public, proof = _pair()
    agent = _agent()
    await repo.enroll(
        None,
        agent_id=agent,
        user_id="admin-principal",
        public_key=public,
        label=None,
        scopes=None,
        created_at=T_CREATED,
        expires_at=None,
        owner_id="admin-principal",
        enrolled_by="root",
        max_active=10,
        possession_proof=proof,
    )
    with pytest.raises(AgentIdentityDuplicate):
        await repo.enroll(
            None,
            agent_id=agent,
            user_id="admin-principal",
            public_key=public,
            label=None,
            scopes=None,
            created_at=T_CREATED,
            expires_at=None,
            owner_id="admin-principal",
            enrolled_by="root",
            max_active=10,
            possession_proof=proof,
        )


@pytest.mark.asyncio
async def test_list_pages_by_keyset(repo: AgentIdentityRepository) -> None:
    """The admin list path pages by (created_at, agent_id) cursor."""
    names = [_agent("agent-page") for _ in range(3)]
    for name in names:
        public, proof = _pair()
        await repo.enroll(
            None,
            agent_id=name,
            user_id="admin-principal",
            public_key=public,
            label=None,
            scopes=None,
            created_at=T_CREATED,
            expires_at=None,
            owner_id="admin-principal",
            enrolled_by="root",
            max_active=10,
            possession_proof=proof,
        )
    first = await repo.list_agent_identities(None, "admin-principal", after=None, limit=2)
    assert len(first) == 2
    second = await repo.list_agent_identities(
        None, "admin-principal", after=(first[-1].created_at, first[-1].agent_id), limit=2
    )
    assert [record.agent_id for record in second] == sorted(names)[2:]


@pytest.mark.asyncio
async def test_revoke_fence(repo: AgentIdentityRepository) -> None:
    """Unknown and already-revoked ids both answer False with no second
    round trip, so the route 404s both identically."""
    assert await repo.revoke(None, _agent("agent-ghost"), revoked_at=T_REVOKED) is False
    public, proof = _pair()
    agent = _agent()
    await repo.enroll(
        None,
        agent_id=agent,
        user_id="admin-principal",
        public_key=public,
        label=None,
        scopes=None,
        created_at=T_CREATED,
        expires_at=None,
        owner_id="admin-principal",
        enrolled_by="root",
        max_active=10,
        possession_proof=proof,
    )
    assert await repo.revoke(None, agent, revoked_at=T_REVOKED) is True
    assert await repo.revoke(None, agent, revoked_at=T_REVOKED) is False


@pytest.mark.asyncio
async def test_rotate_fence_and_chain(repo: AgentIdentityRepository) -> None:
    """Rotation bumps the version under the same id; a stale expected
    version raises the typed conflict on every engine."""
    public, proof = _pair()
    agent = _agent()
    first = await repo.enroll(
        None,
        agent_id=agent,
        user_id="admin-principal",
        public_key=public,
        label=None,
        scopes=None,
        created_at=T_CREATED,
        expires_at=None,
        owner_id="admin-principal",
        enrolled_by="root",
        max_active=10,
        possession_proof=proof,
    )
    assert first.key_version == 1
    fresh = Ed25519PrivateKey.generate()
    fresh_public = public_key_bytes(fresh)
    fresh_proof = bytes(fresh.sign(b"admin-lifecycle"))
    second = await repo.rotate(
        None,
        agent_id=agent,
        public_key=fresh_public,
        rotated_at=T_LATER,
        rotated_by="root",
        possession_proof=fresh_proof,
        expected_key_version=1,
    )
    assert second.key_version == 2
    assert second.key_id == f"{agent}:v2"
    third = Ed25519PrivateKey.generate()
    third_public = public_key_bytes(third)
    third_proof = bytes(third.sign(b"admin-lifecycle"))
    with pytest.raises(AgentIdentityConflict):
        await repo.rotate(
            None,
            agent_id=agent,
            public_key=third_public,
            rotated_at=T_LATER,
            rotated_by="root",
            possession_proof=third_proof,
            expected_key_version=1,
        )


def test_wire_form_rejects_non_canonical_public_key() -> None:
    """The route layer decodes through the canonical wire form: padded
    standard base64 only, so a second spelling of the same key never
    enrolls."""
    import base64

    from mnemos.agent_identity.crypto import AgentIdentityCryptoError, decode_public_key

    generated = Ed25519PrivateKey.generate()
    public = public_key_bytes(generated)
    canonical = base64.b64encode(public).decode("ascii")
    assert decode_public_key(canonical) == public
    url_form = base64.urlsafe_b64encode(public).decode("ascii").rstrip("=")
    with pytest.raises(AgentIdentityCryptoError):
        decode_public_key(url_form)
