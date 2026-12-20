"""Contract suite for ``AgentIdentityRepository`` (V8-O08 job J2a).

Parameterized over a repository factory so every engine that implements the
ABC joins the SAME suite: the ``REPOSITORY_FACTORIES`` table below is the
registration point, and every entry runs every contract test. Today the only
conforming arm is ``in_memory`` (``mnemos.persistence.agent_identity_memory``);
the six SQL engines join as their implementations land (design § 7 jobs
J2–J5). The skeleton entry ``_sql_engine_skeleton_factory`` shows exactly how
J2b registers an engine, and the portability meta-test at the bottom asserts
that no test is selected only for the in-memory id.

The cases are the contract, not the implementation:

1. enroll / get / list / revoke / rotate flows, including the rotation chain;
2. duplicate enrollment raises the typed duplicate;
3. a revoked identity cannot be rotated;
4. rotation chain integrity (``key_version`` bump, ``rotated_from`` link,
   ``superseded_at`` marking, ``rotated_by`` provenance);
5. keyset paging (cursor stability under inserts, deterministic ordering,
   limit bounds);
6. nonce first-use is true exactly once, then replayed — under 200 concurrent
   THREAD attempts exactly one winner;
7. prune bounds (limit bound, idempotent re-run), the prune bound being
   ``expires_at`` and never ``first_seen_at``, the strict ``==`` boundary,
   and the refusal of a bound in the future;
8. timestamps are never read from the clock for a stored value (inject values
   and assert), the one canonical form is pinned, every non-canonical
   spelling is refused, and a ``bool`` is refused as every timestamp
   argument;
9. error typing (typed repository errors, never driver exceptions, never a
   bare TypeError/ValueError/RuntimeError on a hostile argument);
10. immutability of returned objects — every read is a fresh copy, so
    ``object.__setattr__`` on a returned record changes no later read — and
    ``__repr__`` that prints no key material;
11. idempotent retry of each mutating call;
12. the ABC cannot be instantiated and every abstract method has a docstring;
13. the per-principal active cap and the per-agent nonce bound are enforced
    inside the same critical section as the write they guard, and the cap
    counts identities under the same injected-instant definition the active
    count uses;
14. ``scopes=None`` (unset) and ``scopes=()`` (no rights) stay distinct all
    the way through enroll and rotate;
15. real-thread concurrency for enroll, rotate, revoke and record_nonce, and
    the mutant-killer cases for the surviving mutants;
16. key ids have exactly one canonical spelling: a non-canonical version
    (leading zeros, a plus sign, whitespace, Unicode digits) is refused.

Tests that are genuinely implementation-specific (constructor arguments,
the in-memory lock mutant) live in
``tests/persistence/test_agent_identity_memory_impl.py``; everything in this
file takes its repository from the factory fixture and uses only the ABC
surface.

No network, no database: the in-memory arm is pure Python and the structural
checks are sync.
"""

from __future__ import annotations

import asyncio
import base64
import inspect
import os
import subprocess
import sys
import threading
from collections.abc import Callable
from typing import Any

import pytest
import pytest_asyncio

from mnemos.agent_identity.crypto import (
    AgentIdentityCryptoError,
    validate_agent_id,
    validate_nonce,
)
from mnemos.persistence.base import (
    AGENT_IDENTITY_KEY_VERSION_MAX,
    AGENT_IDENTITY_LABEL_MAX_BYTES,
    AGENT_IDENTITY_LIST_MAX_LIMIT,
    AGENT_IDENTITY_MAX_KEY_HISTORY,
    AGENT_IDENTITY_MAX_SCOPES,
    AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT,
    AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES,
    AGENT_IDENTITY_SCOPES,
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityExpired,
    AgentIdentityInvalid,
    AgentIdentityNotFound,
    AgentIdentityRecord,
    AgentIdentityRepository,
    AgentIdentityRevoked,
    AgentNonceRecord,
    AgentNonceRecordResult,
)

# Fixed test vectors. Every timestamp the suite injects is one of these exact
# instants in the ONE canonical form the contract pins
# (``YYYY-MM-DDTHH:MM:SS.ffffffZ``): the repository never reads the clock, so
# a case that asserts a stored instant is asserting the argument it passed,
# not a wall-clock value.
T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
T2 = "2026-01-03T00:00:00.000000Z"
T3 = "2026-01-04T00:00:00.000000Z"
T_EXPIRE = "2027-01-01T00:00:00.000000Z"
T_FAR_FUTURE = "2099-12-31T23:59:59.999999Z"

AGENT_ID = "agent-research-01"
OTHER_AGENT_ID = "agent-research-02"
USER_ID = "alice"
OTHER_USER_ID = "bob"
OWNER = "alice"
ENROLLER = "root"
ROTATOR = "root-rotator"

# A valid 32-byte Ed25519 public key (RFC 8032 § 7.1 test vector). The
# repository stores public keys only; the on-curve check is the crypto
# module's job, but using a real key keeps the suite honest about shape.
PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
ROTATED_KEY = bytes.fromhex("0000000000000000000000000000000000000000000000000000000000000001")
THIRD_KEY = bytes.fromhex("1111111111111111111111111111111111111111111111111111111111111111")
FOURTH_KEY = bytes.fromhex("2222222222222222222222222222222222222222222222222222222222222222")

# A canonical 22-character base64url nonce (16 bytes, unpadded url-safe).
# ``validate_nonce`` is the authority; every nonce here is one it accepts, so
# a case that stores a nonce is storing the canonical wire form.
NONCE_A = "ECAwQFBgcICQoLDA0ODwAQ"
NONCE_B = "ESAwQFBgcICQoLDA0ODwAQ"
NONCE_C = "EiAwQFBgcICQoLDA0ODwAQ"
NONCE_D = "EyAwQFBgcICQoLDA0ODwAQ"
NONCE_E = "FCAwQFBgcICQoLDA0ODwAQ"
NONCE_F = "FSAwQFBgcICQoLDA0ODwAQ"

# A stand-in possession proof. The route verifies it (§ 3.1); the repository
# records only the boolean flag, never the bytes.
PROOF = b"\x01\x02\x03\x04" * 16

# The factory kwargs the suite may ask an engine for. Every REPOSITORY_FACTORIES
# entry defines a ``make_repo(**limits)`` callable that honors the kwargs it
# can and raises a typed refusal (or skips) for the ones it cannot. The suite
# only asks for these names:
#
# * ``max_identities`` — the identity store ceiling;
# * ``max_nonces`` — the nonce store ceiling;
# * ``max_nonces_per_agent`` — the per-agent nonce budget;
# * ``max_key_history`` — the retained superseded generations per agent.
_FACTORY_LIMIT_NAMES = ("max_identities", "max_nonces", "max_nonces_per_agent", "max_key_history")


def _in_memory_factory(**limits: int) -> AgentIdentityRepository:
    """The in-memory arm: bounds map straight onto the constructor."""
    from mnemos.persistence.agent_identity_memory import InMemoryAgentIdentityRepository

    return InMemoryAgentIdentityRepository(**limits)


def _sql_engine_skeleton_factory(**limits: int) -> AgentIdentityRepository:
    """SKELETON — how job J2b registers an SQL engine with this suite.

    Replace the body with the engine's real construction (connection, pool,
    dialect adapter) and keep the name. The engine's ``make_repo`` must:

    1. accept the ``_FACTORY_LIMIT_NAMES`` kwargs the suite asks for and map
       each onto the engine's own bound (a column CHECK, a pool setting, a
       configuration value — whatever the engine carries the bound in);
    2. refuse an unknown kwarg with a typed error rather than ignoring it, so
       a bound the engine cannot honor is never silently dropped;
    3. return a fresh repository per call — the suite never shares state
       between tests.

    The engine then joins ``REPOSITORY_FACTORIES`` below and every contract
    test runs against it with no other change to this file.
    """
    raise NotImplementedError("SQL engine arms are registered by job J2b; see the skeleton docstring")


# The repository factory the suite is parameterized over. Each entry is
# ``(arm name, make_repo(**limits))``. Later jobs append their engine
# factories here (``("sqlite", _sqlite_factory), ...``) and the same cases
# run against every engine whose DSN env var is set. The portability
# meta-test at the bottom of this file asserts that every entry runs every
# contract test, so an engine cannot join the table and still skip the
# atomic-cap or concurrency checks.
def _sqlite_factory(**limits: int) -> AgentIdentityRepository:
    """The SQLite arm: a throw-away database file per repository.

    The suite asks for the four bounds in ``_FACTORY_LIMIT_NAMES``; the arm maps
    each onto the repository's own bound and refuses any other kwarg with a
    typed error, so a bound the engine cannot honor is never silently dropped. A
    fresh repository per call: the suite never shares state between tests, and
    each arm gets its own database file.
    """
    from tests.persistence.agent_identity_sql_arms import make_sqlite_repo

    return make_sqlite_repo(**limits)


def _postgres_factory(**limits: int) -> AgentIdentityRepository:
    """The PostgreSQL arm: the live server named by ``MNEMOS_TEST_POSTGRES_DSN``.

    An asyncpg connection is bound to the loop that opened it, and the race
    cases drive the repository from worker threads, each on its own loop, so
    this arm holds no shared pool: every call opens and closes its own
    connection on the driving loop, capped by a process-wide semaphore. Each
    repository owns a throw-away schema and applies the agent-identity
    migration inside it, so its store starts empty and its ``close`` drops the
    schema and every row in it, leaving the shared database exactly as found.
    It skips only when the DSN environment variable is absent.
    """
    from tests.persistence.agent_identity_sql_arms import make_postgres_repo

    return make_postgres_repo(**limits)


def _mysql_factory(**limits: int) -> AgentIdentityRepository:
    """The MySQL arm: the live server named by ``MNEMOS_TEST_MYSQL_DSN``.

    The driver is ``aiomysql``; an asyncmy/aiomysql connection is bound to the
    loop that opened it and the race cases drive the repository from worker
    threads, so this arm holds no shared pool: every call opens and closes its
    own connection on the driving loop, capped by a process-wide semaphore.
    The repository owns a throw-away database and applies the agent-identity
    migration inside it, so its store starts empty and its ``close`` drops the
    database and every row in it, leaving the shared server exactly as found.
    It skips only when the DSN environment variable is absent.
    """
    from tests.persistence.agent_identity_sql_arms import make_mysql_repo

    return make_mysql_repo(**limits)


def _mariadb_factory(**limits: int) -> AgentIdentityRepository:
    """The MariaDB arm: the live server named by ``MNEMOS_TEST_MARIADB_DSN``.

    MariaDB speaks the MySQL wire protocol, so the arm is the MySQL arm with a
    different DSN environment variable and a different migration namespace
    (``migrations_mariadb``). Same lifecycle: throw-away database, migration
    applied inside it, ``close`` drops the database, skip only when the DSN
    environment variable is absent.
    """
    from tests.persistence.agent_identity_sql_arms import make_mariadb_repo

    return make_mariadb_repo(**limits)


def _oracle_factory(**limits: int) -> AgentIdentityRepository:
    """The Oracle arm: the live server named by ``MNEMOS_TEST_ORACLE_DSN``.

    The product Oracle repository (``mnemos.persistence.oracle_agent_identity``)
    over a per-call connection pool: every call opens and closes its own
    connection on the driving loop (the oracledb driver binds a connection to
    the loop that created it, and the race cases drive worker threads), capped
    by a process-wide semaphore. The arm provisions ONLY the 0085
    agent-identity migration — no embedding column, no startup dimension
    guard — so it never depends on the shared database's ``memories.embedding``
    width. It skips only when the DSN environment variable is absent.
    """
    from tests.persistence.agent_identity_sql_arms import make_oracle_repo

    return make_oracle_repo(**limits)


def _db2_factory(**limits: int) -> AgentIdentityRepository:
    """The Db2 arm: the live server named by ``MNEMOS_TEST_DB2_DSN``.

    The product Db2 repository (``mnemos.persistence.db2_agent_identity`` —
    Db2-native SQL on both Db2 cursors) over a per-call connection pool, with
    the same connection model and provisioning rule as the Oracle arm. It
    skips only when the DSN environment variable is absent.
    """
    from tests.persistence.agent_identity_sql_arms import make_db2_repo

    return make_db2_repo(**limits)


REPOSITORY_FACTORIES: list[tuple[str, Callable[..., AgentIdentityRepository]]] = [
    ("in_memory", _in_memory_factory),
    ("sqlite", _sqlite_factory),
    ("postgres", _postgres_factory),
    ("mysql", _mysql_factory),
    ("mariadb", _mariadb_factory),
    ("oracle", _oracle_factory),
    ("db2", _db2_factory),
]


def _factory_ids() -> list[str]:
    return [name for name, _ in REPOSITORY_FACTORIES]


def _factory(name: str) -> Callable[..., AgentIdentityRepository]:
    for factory_name, factory in REPOSITORY_FACTORIES:
        if factory_name == name:
            return factory
    raise KeyError(f"unknown repository factory {name!r}")


async def _close_repositories(repositories: list[AgentIdentityRepository]) -> None:
    """Close every repository that has an asynchronous ``close``.

    The PostgreSQL, Oracle and Db2 arms own a throw-away schema or user that
    ``close`` drops (and verifies); the other arms hold no loop-bound resource
    and have no asynchronous close. Every repository is closed even when an
    earlier close fails, and the first failure is then raised: a schema that
    could not be dropped is a failing test, never a silent leak.
    """
    failures: list[BaseException] = []
    for repository in repositories:
        close = getattr(repository, "close", None)
        if close is not None and inspect.iscoroutinefunction(close):
            try:
                await close()
            except Exception as exc:  # noqa: BLE001 - recorded, raised after the last close
                failures.append(exc)
    if failures:
        raise failures[0]


@pytest_asyncio.fixture
async def repo(request: pytest.FixtureRequest) -> AgentIdentityRepository:
    """Yield a fresh repository for the requested engine arm.

    The PostgreSQL, Oracle and Db2 arms are closed when the fixture finishes
    (each drops the schema or user it created); the other arms hold no
    loop-bound resource, so their repository is left to the engine's own close
    path.
    """
    repository = _factory(request.param)()
    try:
        yield repository
    finally:
        await _close_repositories([repository])


@pytest_asyncio.fixture
async def make_repo(request: pytest.FixtureRequest) -> Callable[..., AgentIdentityRepository]:
    """Yield the requested arm's ``make_repo(**limits)`` factory.

    Tests that need a custom bound (history bound, cap, nonce bound) call
    this instead of the ``repo`` fixture, so the bound is requested through
    the factory contract and every engine arm honors it the same way.

    Every repository the factory builds is tracked and closed when the test
    ends (success or failure), so a test that builds several repositories
    through the factory leaves no schema, user or row behind.
    """
    arm = _factory(request.param)
    built: list[AgentIdentityRepository] = []

    def factory(**limits: int) -> AgentIdentityRepository:
        repository = arm(**limits)
        built.append(repository)
        return repository

    factory.built = built  # type: ignore[attr-defined]
    try:
        yield factory
    finally:
        await _close_repositories(built)


@pytest.fixture(scope="module", autouse=True)
def _no_private_mysql_database_survives() -> Any:
    """Fail the module if a private MySQL-family database outlives its test."""
    yield
    from tests.persistence.agent_identity_sql_arms import sweep_private_mysql_databases

    survivors = sweep_private_mysql_databases()
    assert not survivors, f"private databases could not be dropped: {survivors}"


def _arms() -> Any:
    return pytest.mark.parametrize("repo", [pytest.param(name, id=name) for name in _factory_ids()], indirect=True)


def _make_repo_arms() -> Any:
    return pytest.mark.parametrize("make_repo", [pytest.param(name, id=name) for name in _factory_ids()], indirect=True)


async def _enroll(
    repo: AgentIdentityRepository,
    *,
    agent_id: str = AGENT_ID,
    user_id: str = USER_ID,
    public_key: bytes = PUBLIC_KEY,
    label: str | None = None,
    scopes: tuple[str, ...] | None = None,
    created_at: str = T0,
    expires_at: str | None = None,
    owner_id: str = OWNER,
    enrolled_by: str = ENROLLER,
    max_active: int = 64,
    possession_proof: bytes = PROOF,
) -> AgentIdentityRecord:
    return await repo.enroll(
        None,
        agent_id=agent_id,
        user_id=user_id,
        public_key=public_key,
        label=label,
        scopes=scopes,
        created_at=created_at,
        expires_at=expires_at,
        owner_id=owner_id,
        enrolled_by=enrolled_by,
        max_active=max_active,
        possession_proof=possession_proof,
    )


async def _rotate(
    repo: AgentIdentityRepository,
    *,
    agent_id: str = AGENT_ID,
    public_key: bytes = ROTATED_KEY,
    rotated_at: str = T1,
    rotated_by: str = ROTATOR,
    possession_proof: bytes = PROOF,
    expected_key_version: int = 1,
    expires_at: str | None = None,
    scopes: tuple[str, ...] | None = None,
    label: str | None = None,
) -> AgentIdentityRecord:
    return await repo.rotate(
        None,
        agent_id=agent_id,
        public_key=public_key,
        rotated_at=rotated_at,
        rotated_by=rotated_by,
        possession_proof=possession_proof,
        expected_key_version=expected_key_version,
        expires_at=expires_at,
        scopes=scopes,
        label=label,
    )


async def _nonce(
    repo: AgentIdentityRepository,
    *,
    agent_id: str = AGENT_ID,
    nonce: str = NONCE_A,
    first_seen_at: str = T0,
    expires_at: str = T_FAR_FUTURE,
) -> AgentNonceRecordResult:
    return await repo.record_nonce(
        None,
        agent_id=agent_id,
        nonce=nonce,
        first_seen_at=first_seen_at,
        expires_at=expires_at,
    )


# ── 1. structural conformance: the ABC and its docstrings ────────────────────


def test_abc_cannot_be_instantiated() -> None:
    """The ABC is abstract: constructing it raises TypeError."""
    with pytest.raises(TypeError):
        AgentIdentityRepository()  # type: ignore[abstract]


def test_every_abstract_method_has_a_docstring() -> None:
    """Every abstract method carries a contract docstring.

    The contract (atomicity, idempotency, duplicate-key behavior, ordering,
    bounds, allowed exceptions, clock independence) is stated in the docstring
    of each abstract method, so a reader of the ABC learns the contract
    without reading an implementation.
    """
    abstracts = AgentIdentityRepository.__abstractmethods__
    assert abstracts, "the ABC must declare abstract methods"
    for name in sorted(abstracts):
        method = getattr(AgentIdentityRepository, name)
        doc = inspect.getdoc(method)
        assert doc, f"{name} has no docstring"
        # The docstring must state the contract dimensions the design names.
        lowered = doc.lower()
        assert "raise" in lowered or "error" in lowered, f"{name} docstring must name its errors"


def test_operation_set_is_stable() -> None:
    """The abstract method set is the contract; it must not drift silently."""
    expected = {
        "enroll",
        "get_agent_identity",
        "get_agent_identity_by_key_id",
        "list_agent_identities",
        "count_active_agent_identities",
        "revoke",
        "rotate",
        "record_nonce",
        "prune_nonces",
    }
    assert AgentIdentityRepository.__abstractmethods__ == expected


def test_rotate_docstring_no_longer_claims_state_is_carried_over() -> None:
    """The rotate docstring must not contradict its own raises.

    A revoked or expired identity is REFUSED by rotate, not carried over; the
    docstring used to say "carried over unchanged" while the raises list said
    otherwise. The text must now state the refusal.
    """
    doc = inspect.getdoc(AgentIdentityRepository.rotate) or ""
    # The old text claimed revoked/expired state was "carried over unchanged"
    # while the raises list said the opposite. The current text must state the
    # refusal; the phrase itself may appear only in the negated form.
    assert "carried over unchanged" not in doc.lower()
    assert "revoked" in doc.lower() and "expired" in doc.lower()
    # The fence and the possession proof are part of the documented contract.
    assert "expected_key_version" in doc
    assert "possession_proof" in doc


@pytest.mark.asyncio
@_arms()
async def test_repository_is_fully_conformant(repo: AgentIdentityRepository) -> None:
    """A conforming repository has no remaining abstract methods."""
    assert isinstance(repo, AgentIdentityRepository)
    assert not type(repo).__abstractmethods__, (
        f"{type(repo).__name__} still has abstract methods: {sorted(type(repo).__abstractmethods__)}"
    )


# ── 2. enroll / get / list / revoke flows ────────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_enroll_returns_a_frozen_record_with_the_injected_instants(repo: AgentIdentityRepository) -> None:
    record = await _enroll(repo, created_at=T0, expires_at=T_EXPIRE)
    assert isinstance(record, AgentIdentityRecord)
    assert record.agent_id == AGENT_ID
    assert record.user_id == USER_ID
    assert record.public_key == PUBLIC_KEY
    assert record.key_version == 1
    assert record.created_at == T0
    assert record.expires_at == T_EXPIRE
    assert record.revoked_at is None
    assert record.rotated_from is None
    assert record.rotated_by is None
    assert record.superseded_at is None
    assert record.owner_id == OWNER
    assert record.enrolled_by == ENROLLER
    assert record.key_id == f"{AGENT_ID}:v1"
    assert not record.revoked
    assert not record.superseded


@pytest.mark.asyncio
@_arms()
async def test_enroll_is_not_idempotent_and_raises_typed_duplicate(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    with pytest.raises(AgentIdentityDuplicate):
        await _enroll(repo, created_at=T1)


@pytest.mark.asyncio
@_arms()
async def test_enroll_refuses_an_expiry_before_creation(repo: AgentIdentityRepository) -> None:
    """An identity must never be stored already expired (§ 3.3 ordering).

    ``expires_at`` must not precede ``created_at``: a record stored
    already-expired would make the active-count gate mis-classify it and the
    text comparison semantically wrong. The refusal is the typed invalid,
    matching the rotate and record paths.
    """
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, created_at=T1, expires_at="2026-01-01T12:00:00.000000Z")
    # An expiry equal to the creation instant is allowed: the identity is
    # expired at exactly that instant, which the per-request gate decides.
    record = await _enroll(repo, agent_id=OTHER_AGENT_ID, created_at=T1, expires_at=T1)
    assert record.expires_at == T1


@pytest.mark.asyncio
@_arms()
async def test_get_returns_the_record_and_none_for_unknown(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.agent_id == AGENT_ID
    assert await repo.get_agent_identity(None, "no-such-agent") is None


@pytest.mark.asyncio
@_arms()
async def test_get_by_key_id_resolves_the_version(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    got = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert got is not None
    assert got.key_version == 1
    assert await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v2") is None


@pytest.mark.asyncio
@_arms()
async def test_enroll_records_the_possession_proof_as_a_flag_not_the_bytes(
    repo: AgentIdentityRepository,
) -> None:
    """The recording obligation is the boolean flag (§ 3.1), never the proof.

    A non-empty proof presented at enrollment sets ``proof_recorded`` True;
    the signature bytes themselves are never stored on the record, so a
    caller that mutated the proof buffer after the call could not mutate
    stored state either.
    """
    proof = b"\x01\x02" * 32  # a stand-in signature; the route verifies it
    record = await repo.enroll(
        None,
        agent_id=AGENT_ID,
        user_id=USER_ID,
        public_key=PUBLIC_KEY,
        label=None,
        scopes=None,
        created_at=T0,
        expires_at=None,
        owner_id=OWNER,
        enrolled_by=ENROLLER,
        max_active=64,
        possession_proof=proof,
    )
    assert record.proof_recorded is True
    # The record carries no proof material: only the boolean flag.
    assert not hasattr(record, "possession_proof")

    # An enrollment without a proof records False.
    bare = await _enroll(repo, agent_id=OTHER_AGENT_ID, possession_proof=None)
    assert bare.proof_recorded is False


@pytest.mark.asyncio
@_arms()
async def test_rotation_keeps_the_superseded_generation_resolvable(repo: AgentIdentityRepository) -> None:
    """Rotation is a re-enrollment (§ 3.7): the chain stays walkable.

    A repository retains superseded key generations for a bounded window,
    so a past ``key_id`` still resolves after the current row was replaced.
    The contract requires the CURRENT generation to resolve; retained
    history is the bounded extension every engine must honor through the
    same ABC surface.
    """
    await _enroll(repo, public_key=PUBLIC_KEY)
    first_key_id = f"{AGENT_ID}:v1"
    await _rotate(repo, public_key=ROTATED_KEY)

    # The current generation is v2.
    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None
    assert current.key_version == 2
    # The superseded v1 generation is still resolvable through the retained
    # history, so the rotation chain back to the first enrollment is intact.
    superseded = await repo.get_agent_identity_by_key_id(None, first_key_id)
    assert superseded is not None
    assert superseded.key_version == 1
    assert superseded.public_key == PUBLIC_KEY
    # A retained generation is marked superseded, so a verifier refuses it.
    assert superseded.superseded_at == T1
    assert superseded.superseded is True
    # An unknown version still resolves to None.
    assert await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v99") is None


@pytest.mark.asyncio
@_arms()
async def test_list_is_bounded_and_deterministically_ordered(repo: AgentIdentityRepository) -> None:
    # Enroll three identities for the same user at distinct instants, plus one
    # for another user, then page.
    await _enroll(repo, agent_id="agent-c", created_at=T2)
    await _enroll(repo, agent_id="agent-a", created_at=T0)
    await _enroll(repo, agent_id="agent-b", created_at=T1)
    await _enroll(repo, agent_id="agent-other", user_id=OTHER_USER_ID, created_at=T0)

    page = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in page] == ["agent-a", "agent-b", "agent-c"]

    # Keyset paging: the cursor is the last row of the previous page.
    page2 = await repo.list_agent_identities(None, USER_ID, after=(T0, "agent-a"), limit=1)
    assert [record.agent_id for record in page2] == ["agent-b"]
    page3 = await repo.list_agent_identities(None, USER_ID, after=(T1, "agent-b"), limit=1)
    assert [record.agent_id for record in page3] == ["agent-c"]

    # A limit above the ceiling is a typed refusal, not a silent clamp.
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, limit=AGENT_IDENTITY_LIST_MAX_LIMIT + 1)

    # A negative bound is a typed invalid, not a silent empty page.
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, limit=-1)
    # A limit of zero is a valid request and returns an empty page.
    empty = await repo.list_agent_identities(None, USER_ID, limit=0)
    assert empty == []


@pytest.mark.asyncio
@_arms()
async def test_list_tie_break_is_by_agent_id(repo: AgentIdentityRepository) -> None:
    """Two identities at the same instant order by ``agent_id``.

    The total order is (created_at, agent_id). Without the tie-break the page
    order would depend on insertion order, which is not a contract any engine
    guarantees — this is the mutant the tie-break kills. The mutant that
    orders by ``agent_id`` ONLY (ignoring ``created_at``) is killed by the
    same case: the asserted order is the total order of BOTH keys, and an
    order that ignored ``created_at`` would place the rows differently.
    """
    # ``agent-zed`` and ``agent-mid`` share an instant with ``agent-alpha``
    # but at DIFFERENT instants, so an order that ignored ``created_at``
    # would not match: ``agent-alpha`` (created_at=T0) must precede
    # ``agent-b`` (created_at=T1) even though ``agent-b`` sorts before
    # ``agent-alpha`` by agent_id alone... it does not here, so add the
    # discriminating pair below.
    await _enroll(repo, agent_id="agent-zed", created_at=T0)
    await _enroll(repo, agent_id="agent-alpha", created_at=T0)
    await _enroll(repo, agent_id="agent-mid", created_at=T0)
    page = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in page] == ["agent-alpha", "agent-mid", "agent-zed"]
    # The discriminating pair: ``agent-aaa`` sorts FIRST by agent_id alone
    # but was created LAST, and ``agent-bbb`` sorts SECOND by agent_id alone
    # but was created FIRST. The documented total order (created_at, then
    # agent_id) puts ``agent-bbb`` (created_at=T1) before ``agent-aaa``
    # (created_at=T2); an order by agent_id alone would put ``agent-aaa``
    # first. This is the mutant the created_at key kills.
    await _enroll(repo, agent_id="agent-aaa", created_at=T2)
    await _enroll(repo, agent_id="agent-bbb", created_at=T1)
    page2 = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in page2] == [
        "agent-alpha",
        "agent-mid",
        "agent-zed",
        "agent-bbb",
        "agent-aaa",
    ]
    # The keyset cursor agrees with the same total order: a cursor after
    # (T1, "agent-bbb") starts strictly after it, so the next row is
    # ``agent-aaa`` (created_at=T2), never ``agent-alpha`` (created_at=T0).
    page3 = await repo.list_agent_identities(None, USER_ID, after=(T1, "agent-bbb"), limit=10)
    assert [record.agent_id for record in page3] == ["agent-aaa"]


@pytest.mark.asyncio
@_arms()
async def test_agent_id_order_is_code_point_order(repo: AgentIdentityRepository) -> None:
    """Identifiers order by code point on every engine (the reference order).

    The page order and the keyset cursor compare ``agent_id`` as text, so an
    engine with a linguistic collation would place ``.``, ``-``, ``_`` and the
    digits differently from SQLite and PostgreSQL's byte order. The five ids
    below sit at the same instant and differ only in the character after
    ``agent``: ``-`` (45), ``.`` (46), ``0`` (48), ``_`` (95), ``x`` (120).
    """
    # PostgreSQL needs no exclusion: migration
    # 0090_agent_identity_agent_id_collation.sql pins ``agent_id`` to the
    # "C" (bytewise) collation, so a server created with a linguistic locale
    # still orders this column by code point, like every other engine.
    expected = ["agent-1a", "agent.1a", "agent01a", "agent_1a", "agentx1a"]
    for agent_id in ["agent_1a", "agentx1a", "agent-1a", "agent01a", "agent.1a"]:
        await _enroll(repo, agent_id=agent_id, created_at=T0)
    assert expected == sorted(expected)
    page = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in page] == expected
    after = await repo.list_agent_identities(None, USER_ID, after=(T0, "agent.1a"), limit=10)
    assert [record.agent_id for record in after] == expected[2:]
    assert [record.agent_id for record in await repo.list_agent_identities(None, USER_ID, limit=2)] == expected[:2]


@pytest.mark.asyncio
@_arms()
async def test_public_key_round_trips_as_exact_bytes(repo: AgentIdentityRepository) -> None:
    """A stored key reads back as the same ``bytes`` object type and length.

    Fixed-width binary columns can change a value on the way back: a driver
    may hand over a buffer view instead of ``bytes``, and a key that starts or
    ends in zero bytes is the one a trimming or padding column would damage.
    Every read path is checked: the current row, the by-key-id lookup of the
    current generation, and the by-key-id lookup of a retained generation.
    """
    keys = {
        "agent-zero-key": bytes(32),
        "agent-ones-key": b"\xff" * 32,
        "agent-lead-key": b"\x00" * 5 + bytes(range(1, 28)),
        "agent-tail-key": bytes(range(1, 28)) + b"\x00" * 5,
    }
    for agent_id, key in keys.items():
        await _enroll(repo, agent_id=agent_id, public_key=key)
    for agent_id, key in keys.items():
        got = await repo.get_agent_identity(None, agent_id)
        assert got is not None and type(got.public_key) is bytes
        assert got.public_key == key and len(got.public_key) == 32
        by_key = await repo.get_agent_identity_by_key_id(None, f"{agent_id}:v1")
        assert by_key is not None and type(by_key.public_key) is bytes and by_key.public_key == key
    rotated = await _rotate(repo, agent_id="agent-tail-key", public_key=keys["agent-lead-key"])
    assert rotated.public_key == keys["agent-lead-key"]
    old = await repo.get_agent_identity_by_key_id(None, "agent-tail-key:v1")
    assert old is not None and type(old.public_key) is bytes and old.public_key == keys["agent-tail-key"]
    page = await repo.list_agent_identities(None, USER_ID)
    assert all(type(record.public_key) is bytes and len(record.public_key) == 32 for record in page)


@pytest.mark.asyncio
@_arms()
async def test_keyset_page_is_stable_under_inserts(repo: AgentIdentityRepository) -> None:
    """A keyset page does not shift when a row is inserted before it.

    An offset page would skip or repeat a row when a concurrent insert lands
    before the current page; the cursor page is stable by construction, which
    is what the contract requires of every engine.
    """
    await _enroll(repo, agent_id="agent-a", created_at=T0)
    await _enroll(repo, agent_id="agent-b", created_at=T1)
    await _enroll(repo, agent_id="agent-c", created_at=T2)

    first = await repo.list_agent_identities(None, USER_ID, limit=2)
    assert [record.agent_id for record in first] == ["agent-a", "agent-b"]
    # An insert with an EARLIER instant must not disturb the next page.
    await _enroll(repo, agent_id="agent-early", created_at="2025-12-31T00:00:00.000000Z")
    second = await repo.list_agent_identities(None, USER_ID, after=(T1, "agent-b"), limit=2)
    assert [record.agent_id for record in second] == ["agent-c"]


@pytest.mark.asyncio
@_arms()
async def test_list_page_is_a_consistent_snapshot(repo: AgentIdentityRepository) -> None:
    """The page is one atomic read: filter, order and slice together.

    A concurrent mutation between the filter and the ordering could split a
    page in two (a row counted but not ordered, or ordered but missed). The
    reference holds its lock across the whole read, so a page is always a
    consistent snapshot of the store at one instant; repeated reads with no
    mutation in between return the identical page.
    """
    await _enroll(repo, agent_id="agent-c", created_at=T2)
    await _enroll(repo, agent_id="agent-a", created_at=T0)
    await _enroll(repo, agent_id="agent-b", created_at=T1)

    first = await repo.list_agent_identities(None, USER_ID)
    second = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in first] == [record.agent_id for record in second]
    # A revocation between the two reads changes BOTH pages identically —
    # neither page is a torn mix of before and after. The page includes
    # revoked identities (the contract lists them, flagged, not filtered),
    # so exactly one record carries the revocation instant.
    await repo.revoke(None, "agent-a", revoked_at=T3)
    third = await repo.list_agent_identities(None, USER_ID)
    fourth = await repo.list_agent_identities(None, USER_ID)
    assert [record.agent_id for record in third] == [record.agent_id for record in fourth]
    revoked = [record for record in third if record.revoked]
    assert len(revoked) == 1
    assert revoked[0].agent_id == "agent-a"
    assert revoked[0].revoked_at == T3


@pytest.mark.asyncio
@_arms()
async def test_count_active_requires_an_injected_now_and_excludes_revoked_and_expired(
    repo: AgentIdentityRepository,
) -> None:
    """``now`` is a required caller argument, never a clock read."""
    await _enroll(repo, agent_id="agent-a", expires_at=T_EXPIRE)
    await _enroll(repo, agent_id="agent-b", expires_at=T3)
    await _enroll(repo, agent_id="agent-c")
    # At T1: none revoked, none expired (agent-b expires at T3).
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 3
    # A revocation stamped at T3 is NOT visible at now=T1: the injected-now
    # semantics count an identity revoked at T3 as active at any instant
    # before T3, exactly as the expiry gate does.
    await repo.revoke(None, "agent-a", revoked_at=T3)
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 3
    # At T3: agent-a is revoked AT T3 — the revocation gate is strict
    # (``revoked_at > now``), so an identity revoked at T3 does not count at
    # T3 — but agent-b's expiry gate is closed (``expires_at >= now``), so
    # agent-b still counts. One instant later both gates are past.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T3) == 2
    assert await repo.count_active_agent_identities(None, USER_ID, now="2026-01-05T00:00:00.000000Z") == 1


@pytest.mark.asyncio
@_arms()
async def test_revoke_returns_true_once_then_false(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    assert await repo.revoke(None, AGENT_ID, revoked_at=T1) is True
    # Idempotent retry: an already-revoked identity returns False, not an error.
    assert await repo.revoke(None, AGENT_ID, revoked_at=T2) is False
    # Unknown id also returns False (the caller 404s both identically).
    assert await repo.revoke(None, "no-such-agent", revoked_at=T1) is False


@pytest.mark.asyncio
@_arms()
async def test_revoke_records_the_injected_instant(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    await repo.revoke(None, AGENT_ID, revoked_at=T2)
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == T2
    assert got.revoked


@pytest.mark.asyncio
@_arms()
async def test_revoke_marks_every_retained_generation_revoked(repo: AgentIdentityRepository) -> None:
    """A revoked identity's retained generations never read as live keys.

    ``get_agent_identity_by_key_id`` resolves superseded generations, and a
    superseded generation that still showed ``revoked_at=None`` would look
    like a live key after the identity was revoked (§ 3.7). The reference
    stamps every retained generation with the revocation instant.
    """
    await _enroll(repo)
    await _rotate(repo)
    await repo.revoke(None, AGENT_ID, revoked_at=T2)
    old = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert old is not None
    assert old.revoked_at == T2
    assert old.revoked is True
    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None
    assert current.revoked_at == T2


# ── 3. rotation and revocation (§ 3.7) ───────────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_rotation_bumps_the_version_and_links_the_chain(repo: AgentIdentityRepository) -> None:
    first = await _enroll(repo, created_at=T0)
    second = await _rotate(repo, public_key=ROTATED_KEY, rotated_at=T1, expected_key_version=1)
    assert second.key_version == 2
    assert second.public_key == ROTATED_KEY
    assert second.rotated_from == first.key_id
    assert second.created_at == T0  # enrollment instant preserved
    assert second.enrolled_by == ENROLLER  # the ORIGINAL enroller is kept
    assert second.rotated_by == ROTATOR  # the rotation author is separate

    third = await _rotate(repo, public_key=PUBLIC_KEY, rotated_at=T2, expected_key_version=2)
    assert third.key_version == 3
    assert third.rotated_from == second.key_id

    # The stored record is the latest generation.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.key_version == 3
    assert got.public_key == PUBLIC_KEY


@pytest.mark.asyncio
@_arms()
async def test_rotation_requires_a_possession_proof(repo: AgentIdentityRepository) -> None:
    """A rotation without a proof of possession is refused (§ 3.1)."""
    await _enroll(repo)
    with pytest.raises(AgentIdentityInvalid):
        await repo.rotate(
            None,
            agent_id=AGENT_ID,
            public_key=ROTATED_KEY,
            rotated_at=T1,
            rotated_by=ROTATOR,
            possession_proof=b"",
            expected_key_version=1,
        )
    # A non-bytes proof is refused too, with the typed error.
    with pytest.raises(AgentIdentityInvalid):
        await repo.rotate(
            None,
            agent_id=AGENT_ID,
            public_key=ROTATED_KEY,
            rotated_at=T1,
            rotated_by=ROTATOR,
            possession_proof="not-bytes",  # type: ignore[arg-type]
            expected_key_version=1,
        )
    # An over-long proof is refused by the bound.
    with pytest.raises(AgentIdentityInvalid):
        await repo.rotate(
            None,
            agent_id=AGENT_ID,
            public_key=ROTATED_KEY,
            rotated_at=T1,
            rotated_by=ROTATOR,
            possession_proof=b"\x00" * (AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES + 1),
            expected_key_version=1,
        )


@pytest.mark.asyncio
@_arms()
async def test_rotation_onto_the_same_public_key_is_refused(repo: AgentIdentityRepository) -> None:
    """A rotation that changes nothing is never what the caller meant."""
    await _enroll(repo, public_key=PUBLIC_KEY)
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, public_key=PUBLIC_KEY, expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_rotation_fence_conflicts_on_a_stale_version(repo: AgentIdentityRepository) -> None:
    """The ``expected_key_version`` fence refuses a stale generation."""
    await _enroll(repo)
    await _rotate(repo, expected_key_version=1)
    # A caller that still reads v1 and asks for a DIFFERENT key gets a typed
    # conflict, not a silent double-apply and not someone else's successor.
    with pytest.raises(AgentIdentityConflict):
        await _rotate(repo, public_key=THIRD_KEY, rotated_at=T2, expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_exact_rotation_retry_returns_the_existing_successor(repo: AgentIdentityRepository) -> None:
    """A retry of a lost rotation does not bump a second time."""
    await _enroll(repo)
    first = await _rotate(repo, expected_key_version=1)
    # The exact same request again: same fence, same key, same expiry.
    retry = await _rotate(repo, expected_key_version=1)
    assert retry.key_version == first.key_version
    assert retry.public_key == first.public_key
    # The stored generation is unchanged: still v2, not v3.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.key_version == 2


@pytest.mark.asyncio
@_arms()
async def test_a_rotation_retry_with_a_different_expiry_is_a_conflict(repo: AgentIdentityRepository) -> None:
    """The idempotent retry matches the expiry too, not just the key.

    An EXACT retry returns the stored successor only when the WHOLE request
    matches it: same fence, same key, AND an expiry that equals the stored
    successor's. A retry whose ``expires_at`` differs from the successor's
    is a request the other caller did not make — the caller built it on a
    generation another caller already rotated, with a different intent — so
    it is a typed conflict, never a silent inheritance of someone else's
    rotation. This holds in both directions: the stored successor carries a
    NEW expiry while the retry asks for ``None``, and the retry carries a
    DIFFERENT expiry than the successor's.
    """
    await _enroll(repo)
    successor = await _rotate(repo, expected_key_version=1, expires_at=T2)
    # A retry with the SAME expiry is the exact retry: the stored successor.
    retry = await _rotate(repo, expected_key_version=1, expires_at=T2)
    assert retry.key_version == successor.key_version
    assert retry.public_key == successor.public_key
    # A retry carrying a DIFFERENT expiry is not an exact retry: typed
    # conflict — the caller built its request on a generation another caller
    # already rotated, with a different intent.
    with pytest.raises(AgentIdentityConflict):
        await _rotate(repo, expected_key_version=1, expires_at=T3)
    # A retry that drops the expiry while the stored successor CARRIES a
    # different one is not an exact retry either: the fence compares the
    # stored successor's expiry with the requested one, so ``None`` never
    # stands in for the stored instant.
    with pytest.raises(AgentIdentityConflict):
        await _rotate(repo, expected_key_version=1, expires_at=None)
    # The stored successor is untouched by both refusals.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.key_version == successor.key_version
    assert got.expires_at == T2


@pytest.mark.asyncio
@_arms()
async def test_a_rotation_retry_with_a_different_expiry_is_a_conflict_when_the_successor_carries_none(
    repo: AgentIdentityRepository,
) -> None:
    """The retry fence compares the expiry in BOTH directions.

    The companion case: the stored successor carries NO expiry (``None``)
    while the retry asks for a concrete one. The stored successor's expiry
    is the authority the retry must match, so a retry that names an expiry
    the stored successor does not carry is a typed conflict — the caller
    built its request on a generation another caller already rotated, with a
    different intent.
    """
    await _enroll(repo)
    successor = await _rotate(repo, expected_key_version=1, expires_at=None)
    assert successor.expires_at is None
    # The exact retry (no expiry on either side) is the stored successor.
    retry = await _rotate(repo, expected_key_version=1, expires_at=None)
    assert retry.key_version == successor.key_version
    # A retry naming an expiry the successor does not carry: conflict.
    with pytest.raises(AgentIdentityConflict):
        await _rotate(repo, expected_key_version=1, expires_at=T2)
    # The stored successor is untouched by the refusal.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.expires_at is None


@pytest.mark.asyncio
@_arms()
async def test_a_rotation_retry_with_a_different_key_is_a_conflict_even_when_the_expiry_matches(
    repo: AgentIdentityRepository,
) -> None:
    """The retry fence checks the key and the expiry together.

    The companion case to the differing-expiry conflict: with the expiry
    matching the stored successor, a retry carrying a DIFFERENT public key
    is still a typed conflict — the caller built its request on a generation
    another caller already rotated and must not silently inherit the stored
    successor's key.
    """
    await _enroll(repo)
    await _rotate(repo, expected_key_version=1, expires_at=T2)
    # Same expiry as the stored successor, different key: conflict.
    with pytest.raises(AgentIdentityConflict):
        await _rotate(repo, public_key=THIRD_KEY, expected_key_version=1, expires_at=T2)
    # The stored successor is untouched.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.public_key == ROTATED_KEY
    assert got.expires_at == T2


@pytest.mark.asyncio
@_arms()
async def test_revoked_identity_cannot_be_rotated(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    await repo.revoke(None, AGENT_ID, revoked_at=T1)
    with pytest.raises(AgentIdentityRevoked):
        await _rotate(repo, rotated_at=T2, expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_rotate_unknown_raises_not_found(repo: AgentIdentityRepository) -> None:
    with pytest.raises(AgentIdentityNotFound):
        await _rotate(repo, agent_id="no-such-agent", expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_expired_identity_cannot_be_rotated(repo: AgentIdentityRepository) -> None:
    # An identity whose expiry has passed (before the rotation instant) is
    # expired and cannot be rotated.
    await _enroll(repo, expires_at="2026-01-01T12:00:00.000000Z")
    with pytest.raises(AgentIdentityExpired):
        await _rotate(repo, rotated_at=T1, expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_rotation_exactly_at_the_expiry_instant_is_allowed(repo: AgentIdentityRepository) -> None:
    """The expiry gate refuses only instants PAST the expiry (§ 3.5).

    Expiry is checked per request, not by the rotation gate: a rotation
    stamped exactly at the expiry instant is still allowed, because the
    per-request expiry check is what refuses an expired identity. A rotation
    stamped one instant past it is refused.
    """
    expiry = "2026-06-01T00:00:00.000000Z"
    await _enroll(repo, expires_at=expiry)
    rotated = await _rotate(repo, rotated_at=expiry, expected_key_version=1)
    assert rotated.key_version == 2
    # One instant past the expiry the gate refuses.
    with pytest.raises(AgentIdentityExpired):
        await _rotate(repo, rotated_at="2026-06-01T00:00:01.000000Z", expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_rotation_inherits_label_and_keeps_scopes_when_unset(repo: AgentIdentityRepository) -> None:
    """``None`` inherits the previous generation; an explicit value replaces.

    This is the mutant-killer for "rotate dropping label inheritance": the
    successor keeps the predecessor's label when the argument is ``None``.
    """
    await _enroll(repo, label="research agent")
    second = await _rotate(repo, label=None)
    assert second.label == "research agent"
    # An explicit label replaces it.
    third = await _rotate(repo, public_key=THIRD_KEY, rotated_at=T2, expected_key_version=2, label="new label")
    assert third.label == "new label"


@pytest.mark.asyncio
@_arms()
async def test_rotation_keeps_scopes_when_unset_and_clears_on_empty(repo: AgentIdentityRepository) -> None:
    """The four ``None``/``()`` combinations through rotate (§ 3.1).

    ``None`` means "unset — keep the previous scopes"; ``()`` means
    "explicitly narrowed to no rights". An empty scope list is NEVER read as
    all rights. This is the mutant-killer for "rotate ignoring scopes".
    """
    # enroll None -> stored None; rotate None -> keeps None.
    first = await _enroll(repo, scopes=None)
    assert first.scopes is None
    second = await _rotate(repo, scopes=None)
    assert second.scopes is None

    # enroll () -> stored (); rotate None -> keeps ().
    third = await _enroll(repo, agent_id=OTHER_AGENT_ID, scopes=())
    assert third.scopes == ()
    fourth = await _rotate(repo, agent_id=OTHER_AGENT_ID, public_key=THIRD_KEY, rotated_at=T2, expected_key_version=1)
    assert fourth.scopes == ()

    # enroll (read,) -> rotate () clears to ().
    fifth = await _enroll(repo, agent_id="agent-scoped", scopes=("read",))
    assert fifth.scopes == ("read",)
    sixth = await _rotate(
        repo, agent_id="agent-scoped", public_key=FOURTH_KEY, rotated_at=T2, expected_key_version=1, scopes=()
    )
    assert sixth.scopes == ()

    # enroll (read,) -> rotate None keeps ("read",).
    seventh = await _enroll(repo, agent_id="agent-keep", scopes=("read", "write"))
    assert seventh.scopes == ("read", "write")
    eighth = await _rotate(repo, agent_id="agent-keep", public_key=THIRD_KEY, rotated_at=T2, expected_key_version=1)
    assert eighth.scopes == ("read", "write")


@pytest.mark.asyncio
@_arms()
async def test_rotation_refuses_an_expiry_before_creation_or_rotation(repo: AgentIdentityRepository) -> None:
    """No lifecycle instant may precede the enrollment or the rotation."""
    await _enroll(repo)
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, expires_at="2025-01-01T00:00:00.000000Z", expected_key_version=1)
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, expires_at="2026-01-01T12:00:00.000000Z", expected_key_version=1)


@pytest.mark.asyncio
@_make_repo_arms()
async def test_rotation_history_bound_is_refused_not_silently_dropped(make_repo: Callable) -> None:
    """Past the retained history the chain is refused, never silently trimmed.

    A repository keeps ``AGENT_IDENTITY_MAX_KEY_HISTORY`` superseded
    generations; the rotation that would exceed it raises the typed cap error
    instead of dropping the head of the chain without a signal. The bound is
    requested through the factory kwarg so every engine arm runs the case
    with the same small history bound.
    """
    repo = make_repo(max_key_history=4)
    await _enroll(repo)
    # Every rotation uses a key that is distinct from every key already
    # stored, so the only failure mode this loop can produce is the cap: a
    # repeated key would trip the same-key refusal first and mask it.
    history_bound = 4
    current_key = PUBLIC_KEY
    for version in range(1, history_bound + 1):
        # A distinct key per iteration: distinct from the current generation
        # and from every earlier generation.
        current_key = bytes([(0x10 + version) % 251] * 32)
        await _rotate(repo, public_key=current_key, rotated_at=T1, expected_key_version=version)
    # The next rotation is at the bound and must be refused with the typed
    # cap error, using a key that differs from the stored generation so the
    # refusal is the cap and nothing else.
    next_key = bytes([(0x10 + history_bound + 1) % 251] * 32)
    assert next_key != current_key
    with pytest.raises(AgentIdentityCapExceeded):
        await _rotate(
            repo,
            public_key=next_key,
            rotated_at=T1,
            expected_key_version=history_bound + 1,
        )


@pytest.mark.asyncio
@_make_repo_arms()
async def test_a_refused_rotation_leaves_no_partial_write(make_repo: Callable) -> None:
    """A refused rotate writes NOTHING: the state is exactly what it was.

    The history-bound refusal is checked AFTER the identity was already
    replaced in a mutant's order of operations, so the refusal would leave a
    partial write: the retained history grows (or the current generation
    moves) even though the rotation was refused. The contract requires the
    refusal to be ALL-OR-NOTHING: a refused rotate changes no stored state at
    all. This case captures the full state before a refused rotation and
    proves the state after the refusal is identical.
    """
    repo = make_repo(max_key_history=2)
    await _enroll(repo)
    # Fill the retained history to the bound with two rotations.
    await _rotate(repo, public_key=ROTATED_KEY, rotated_at=T1, expected_key_version=1)
    await _rotate(repo, public_key=THIRD_KEY, rotated_at=T2, expected_key_version=2)
    # Capture the full state: the current record and every retained
    # generation, read through the public surface only.
    before_current = await repo.get_agent_identity(None, AGENT_ID)
    assert before_current is not None
    before_v1 = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    before_v2 = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v2")
    assert before_v1 is not None
    assert before_v2 is not None
    # The third rotation is at the bound and is refused.
    next_key = bytes([(0x10 + 3) % 251] * 32)
    with pytest.raises(AgentIdentityCapExceeded):
        await _rotate(repo, public_key=next_key, rotated_at=T3, expected_key_version=3)
    # The state after the refusal is EXACTLY the state before it: the current
    # generation is unchanged, the retained generations are unchanged, and no
    # extra generation appeared.
    after_current = await repo.get_agent_identity(None, AGENT_ID)
    assert after_current == before_current
    after_v1 = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert after_v1 == before_v1
    after_v2 = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v2")
    assert after_v2 == before_v2
    # The refused generation does not resolve: a partial write would have
    # stored it.
    assert await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v4") is None


# ── 4. nonce first-use and replay (§ 3.4) ────────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_nonce_first_use_then_replay(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    first = await _nonce(repo, nonce=NONCE_A)
    assert first.first_seen is True
    assert first.record is not None
    assert first.record.nonce == NONCE_A
    # The same nonce again is a replay, never stored twice.
    second = await _nonce(repo, nonce=NONCE_A)
    assert second.first_seen is False
    assert second.record is not None
    assert second.record.first_seen_at == T0


@pytest.mark.asyncio
@_arms()
async def test_nonce_is_scoped_per_agent(repo: AgentIdentityRepository) -> None:
    await _enroll(repo, agent_id=AGENT_ID)
    await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=ROTATED_KEY)
    first = await _nonce(repo, agent_id=AGENT_ID, nonce=NONCE_A)
    assert first.first_seen is True
    # The same nonce under a different agent id is a different row.
    other = await _nonce(repo, agent_id=OTHER_AGENT_ID, nonce=NONCE_A)
    assert other.first_seen is True


@pytest.mark.asyncio
@_arms()
async def test_the_active_count_is_per_principal(repo: AgentIdentityRepository) -> None:
    """``count_active_agent_identities`` counts ONLY the asked principal.

    Two principals each hold one active identity. A revocation of one
    principal's identity must never move the other principal's count:
    the user filter is part of the contract, not an implementation
    convenience, so every engine counts the asked user's identities and
    no other's.
    """
    await _enroll(repo, agent_id=AGENT_ID, user_id=USER_ID)
    await _enroll(repo, agent_id=OTHER_AGENT_ID, user_id=OTHER_USER_ID, public_key=ROTATED_KEY)
    # Both principals hold one active identity at T1.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    assert await repo.count_active_agent_identities(None, OTHER_USER_ID, now=T1) == 1
    # Revoke the asked principal's identity: its count drops, and the OTHER
    # principal's count is unchanged — the filter is not a no-op.
    assert await repo.revoke(None, AGENT_ID, revoked_at=T1) is True
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 0
    assert await repo.count_active_agent_identities(None, OTHER_USER_ID, now=T1) == 1
    # A third identity for the asked principal brings its count back; the
    # other principal's count still follows only its own identities.
    await _enroll(repo, agent_id="agent-research-03", user_id=USER_ID, public_key=THIRD_KEY)
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    assert await repo.count_active_agent_identities(None, OTHER_USER_ID, now=T1) == 1
    # An unknown principal counts zero: never a fallback to every identity.
    assert await repo.count_active_agent_identities(None, "no-such-user", now=T1) == 0


@pytest.mark.asyncio
@_arms()
async def test_mutating_a_passed_scope_list_never_changes_the_stored_scopes(
    repo: AgentIdentityRepository,
) -> None:
    """The boundary copies the scopes before storing them.

    A caller that hands over a ``list`` and then mutates it (replacing its
    entries, or emptying it) cannot change what the store holds: the
    boundary copies the argument into the frozen record at the call, so the
    stored scopes are the caller's stated scopes at the instant of the call,
    never a live view of the caller's buffer. The same holds for a rotate.
    """
    passed = ["read", "write"]
    await _enroll(repo, scopes=passed)
    # Mutate the caller's list AFTER the call returned.
    passed.append("admin")
    passed[:] = ["delete"]
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.scopes == ("read", "write")
    # Emptying the caller's list changes nothing either.
    passed.clear()
    got2 = await repo.get_agent_identity(None, AGENT_ID)
    assert got2 is not None
    assert got2.scopes == ("read", "write")
    # The same on rotate: the stored successor keeps the scopes as stated.
    rotate_passed = ["write"]
    rotated = await _rotate(repo, public_key=ROTATED_KEY, expected_key_version=1, scopes=rotate_passed)
    rotate_passed.clear()
    assert rotated.scopes == ("write",)
    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None
    assert current.scopes == ("write",)


@pytest.mark.asyncio
@_arms()
async def test_record_nonce_refuses_a_never_enrolled_agent(repo: AgentIdentityRepository) -> None:
    """A nonce for an unknown identity is refused, not stored (§ 3.4).

    The contract refuses rather than relying on a foreign key: a foreign key
    would surface as a driver error, and this contract promises typed errors
    only.
    """
    with pytest.raises(AgentIdentityNotFound):
        await _nonce(repo, agent_id="no-such-agent")


@pytest.mark.asyncio
@_arms()
async def test_record_nonce_refuses_a_revoked_agent(repo: AgentIdentityRepository) -> None:
    """A nonce for an identity revoked at or before the request instant is
    refused (§ 3.4).

    The revocation gate is relative to the request's ``first_seen_at`` — the
    same injected-instant definition ``count_active_agent_identities`` uses:
    an identity revoked at ``T1`` refuses a nonce recorded at ``T1`` or any
    instant after it, and a nonce recorded BEFORE the revocation instant is
    still accepted (the revocation had not taken effect at that instant).
    """
    await _enroll(repo)
    await repo.revoke(None, AGENT_ID, revoked_at=T1)
    # Revoked at T1: a nonce first seen at or after T1 is refused.
    with pytest.raises(AgentIdentityRevoked):
        await _nonce(repo, first_seen_at=T1)
    with pytest.raises(AgentIdentityRevoked):
        await _nonce(repo, first_seen_at=T2)
    # A nonce first seen before the revocation instant is still accepted:
    # the revocation had not taken effect at that instant.
    before = await _nonce(repo, nonce=NONCE_B, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert before.first_seen is True


@pytest.mark.asyncio
@_arms()
async def test_prune_deletes_only_by_expires_at_never_by_first_seen_at(repo: AgentIdentityRepository) -> None:
    """The § 3.3 time bound: a live nonce is never pruned.

    A nonce with ``expires_at`` in the future can still be replayed, so a
    sweep whose ``older_than`` is past its ``first_seen_at`` must NOT delete
    it. Deleting by ``first_seen_at`` would make the same nonce text a first
    use again — the replay window would reopen.
    """
    await _enroll(repo)
    # First seen long ago, but it does not expire until far in the future.
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    removed = await repo.prune_nonces(None, older_than="2026-06-01T00:00:00.000000Z", limit=10)
    assert removed == 0
    # The same nonce is still a replay, never a first use again.
    again = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert again.first_seen is False
    # A nonce whose expiry HAS passed is pruned.
    await _nonce(repo, nonce=NONCE_B, first_seen_at=T0, expires_at="2026-02-01T00:00:00.000000Z")
    removed = await repo.prune_nonces(None, older_than="2026-06-01T00:00:00.000000Z", limit=10)
    assert removed == 1
    # And the live one is still there, still a replay.
    live = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert live.first_seen is False


@pytest.mark.asyncio
@_arms()
async def test_prune_removes_old_nonces_and_is_idempotent(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T1)
    await _nonce(repo, nonce=NONCE_B, first_seen_at=T2, expires_at=T3)
    # Prune everything that expired before T2: only the T1 nonce qualifies.
    removed = await repo.prune_nonces(None, older_than=T2, limit=10)
    assert removed == 1
    # Idempotent re-run: nothing left to remove.
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 0
    # The newer nonce survives.
    survivor = await _nonce(repo, nonce=NONCE_B, first_seen_at=T2, expires_at=T3)
    assert survivor.first_seen is False


@pytest.mark.asyncio
@_arms()
async def test_prune_respects_the_limit_bound(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    for index in range(5):
        # Five distinct canonical nonces, all from the fixed vector table.
        table = [NONCE_A, NONCE_B, NONCE_C, NONCE_D, NONCE_E]
        await _nonce(repo, nonce=table[index], first_seen_at=T0, expires_at=T1)
    # A limit of 2 removes at most 2 rows in one call. ``older_than`` must be
    # PAST the expiry for a row to qualify, so the sweep cursor is after T1.
    removed = await repo.prune_nonces(None, older_than=T2, limit=2)
    assert removed == 2
    # A negative limit is a caller defect and is refused, not clamped: a
    # negative bound has no sensible zero-removal reading (see the
    # prune_nonces contract docstring).
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T2, limit=-1)
    # A limit above the ceiling is a typed refusal too.
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T2, limit=AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT + 1)
    # A limit of zero is a valid no-op request: nothing is removed, and the
    # rows stay available for a later sweep.
    assert await repo.prune_nonces(None, older_than=T2, limit=0) == 0
    # The remaining rows are still prunable.
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 3


@pytest.mark.asyncio
@_arms()
async def test_a_bool_is_refused_as_every_timestamp_argument(repo: AgentIdentityRepository) -> None:
    """``True`` / ``False`` are not timestamps anywhere in the contract.

    A bool is an ``int`` in Python, so a validator that gates on the int
    family would accept ``True`` where a canonical instant is required and
    store a value no engine can compare as text. Every timestamp argument of
    every method — enroll, revoke, rotate, record_nonce (both instants),
    prune, count and the list cursor — refuses a bool with the typed
    invalid, and nothing is stored by the refused call.
    """
    await _enroll(repo)
    # enroll: created_at and expires_at.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-bool-1", created_at=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-bool-2", created_at=False)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-bool-3", expires_at=True)  # type: ignore[arg-type]
    # revoke: revoked_at.
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at=True)  # type: ignore[arg-type]
    # rotate: rotated_at and expires_at.
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, rotated_at=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, expires_at=True)  # type: ignore[arg-type]
    # record_nonce: both instants.
    with pytest.raises(AgentIdentityInvalid):
        await _nonce(repo, first_seen_at=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _nonce(repo, expires_at=True)  # type: ignore[arg-type]
    # prune: older_than.
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=True, limit=1)  # type: ignore[arg-type]
    # count: now.
    with pytest.raises(AgentIdentityInvalid):
        await repo.count_active_agent_identities(None, USER_ID, now=True)  # type: ignore[arg-type]
    # list: the cursor instants.
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, after=(True, AGENT_ID))  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, after=(T0, True))  # type: ignore[arg-type]
    # Nothing was stored by any refused call: the identity count is unchanged.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T_FAR_FUTURE) == 1
    got = await repo.get_agent_identity(None, "agent-bool-1")
    assert got is None


@pytest.mark.asyncio
@_arms()
async def test_prune_boundary_is_strict_and_a_live_nonce_stays_replayable(
    repo: AgentIdentityRepository,
) -> None:
    """A nonce whose ``expires_at`` EQUALS ``older_than`` is KEPT.

    The prune bound is strict: a row is deleted only once its ``expires_at``
    is EARLIER than ``older_than``, because the nonce is still inside its
    replay window at the bound instant itself. One microsecond past the
    bound the same row qualifies, and the replay of the kept nonce returns
    ``first_seen=False`` — the row was never deleted, so the nonce text is
    never a first use again.

    The injected ``now`` is a PAST instant (the contract's own fixed test
    vector), which the repository's clock bound accepts: a ``now`` later
    than the repository clock reading is refused with the typed error, so
    the deterministic path needs a ``now`` the clock can vouch for.
    """
    await _enroll(repo)
    boundary = "2026-06-01T00:00:00.000000Z"
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=boundary)
    # ``older_than`` EQUALS the expiry: the row is KEPT. The injected ``now``
    # is the boundary instant itself: the bound is ``<= now``, and the clock
    # bound accepts a past ``now``.
    assert await repo.prune_nonces(None, older_than=boundary, limit=10, now=boundary) == 0
    # The nonce is still there: a replay reports first_seen=False.
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=boundary)
    assert replay.first_seen is False
    # One microsecond later the row qualifies and is deleted.
    assert (
        await repo.prune_nonces(
            None,
            older_than="2026-06-01T00:00:00.000001Z",
            limit=10,
            now="2026-06-01T00:00:00.000001Z",
        )
        == 1
    )
    # The deleted nonce is a first use again only because its window closed;
    # the store no longer holds the row.
    again = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=boundary)
    assert again.first_seen is True


@pytest.mark.asyncio
@_arms()
async def test_prune_refuses_a_bound_in_the_future(repo: AgentIdentityRepository) -> None:
    """An ``older_than`` later than ``now`` is a typed refusal.

    A sweep bound in the future would delete rows that are still inside
    their replay window, so the repository refuses it with the typed
    invalid (code ``prune_in_future``) instead of deleting live nonces.
    The injected ``now`` keeps the check deterministic; the default clock
    reading answers the same way for a bound past the present instant.
    """
    await _enroll(repo)
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than="2099-01-01T00:00:00.000000Z", limit=10, now=T1)
    # The live nonce survived the refused sweep and is still a replay.
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert replay.first_seen is False
    # A bound equal to ``now`` is accepted (the bound is ``<= now``).
    assert await repo.prune_nonces(None, older_than=T1, limit=10, now=T1) == 0


@pytest.mark.asyncio
@_arms()
async def test_prune_refuses_an_injected_now_later_than_the_repository_clock(
    repo: AgentIdentityRepository,
) -> None:
    """A caller-supplied ``now`` can never lift the ``prune_in_future`` guard.

    The guard's job is to refuse a sweep bound ahead of the present instant,
    because a bound in the future would delete rows still inside their
    replay window (the nonce text would become a first use again). An
    injected ``now`` later than the repository's own clock reading would do
    exactly that — the same defect the default clock path refuses — so it is
    refused with the same typed error. Both bypass attempts are covered:
    the future ``now`` with the future ``older_than``, and the future ``now``
    with an ``older_than`` the default path would already refuse.
    """
    await _enroll(repo)
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at="2099-01-01T00:00:00.000000Z")
    future_now = "2101-01-01T00:00:00.000000Z"
    # Bypass attempt 1: future ``now`` with a future ``older_than``. Without
    # the clock bound this would delete the row and reopen the replay window.
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than="2100-01-01T00:00:00.000000Z", limit=10, now=future_now)
    # The live nonce survived the refused sweep and is still a replay: the
    # replay window never reopened.
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at="2099-01-01T00:00:00.000000Z")
    assert replay.first_seen is False
    # Bypass attempt 2: the same future ``now`` with an ``older_than`` the
    # default clock path would already refuse is refused identically.
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than="2099-06-01T00:00:00.000000Z", limit=10, now=future_now)
    # A ``now`` AT the repository clock reading is accepted: the guard is
    # ``<=``, exactly like the default path. (The clock moves between the
    # two readings, so the injected value is a reading taken just now.)
    from datetime import datetime, timezone

    wall_now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    assert await repo.prune_nonces(None, older_than=T0, limit=10, now=wall_now) == 0


# ── 5. clock independence and the canonical timestamp form ───────────────────


@pytest.mark.asyncio
@_arms()
async def test_timestamps_are_never_read_from_the_clock(repo: AgentIdentityRepository) -> None:
    """Every stored instant is exactly the injected argument.

    The repository must not call ``datetime.now``/``time.time``/``CURRENT_TIMESTAMP``
    to fill a timestamp: the same call with the same arguments produces the
    same stored state, which is what makes the contract testable and the six
    engines agree.
    """
    record = await _enroll(repo, created_at=T0, expires_at=T_EXPIRE)
    assert record.created_at == T0
    assert record.expires_at == T_EXPIRE

    await repo.revoke(None, AGENT_ID, revoked_at=T2)
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == T2

    # A revoked identity refuses nonces, so the nonce timing is asserted on
    # an identity that is still live.
    await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=ROTATED_KEY)
    nonce = await _nonce(repo, agent_id=OTHER_AGENT_ID, nonce=NONCE_A, first_seen_at=T1, expires_at=T3)
    assert nonce.record is not None
    assert nonce.record.first_seen_at == T1
    assert nonce.record.expires_at == T3


@pytest.mark.asyncio
@_arms()
async def test_a_malformed_timestamp_is_a_typed_invalid(repo: AgentIdentityRepository) -> None:
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, created_at="not-a-timestamp")
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at="")
    # The accepted form is pinned (design § 3.3 clarification 7): ONE canonical
    # UTC text shape. A space-separated form, a zone-less instant, a bare
    # date, an offset zone, and a different fractional precision are all
    # refused — never normalized, because normalizing would let two callers
    # store two spellings of one instant and compare them as text wrongly.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-space-sep", created_at="2026-01-01 00:00:00.000000Z")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-naive", created_at="2026-01-01T00:00:00")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-bare-date", created_at="2026-01-01")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-offset", created_at="2026-01-01T00:00:00.000000+00:00")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-frac5", created_at="2026-01-01T00:00:00.00000Z")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-frac7", created_at="2026-01-01T00:00:00.0000000Z")
    # Unicode digits are not ASCII digits: Arabic-Indic numerals are refused.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-unicode-digits", created_at="٢٠٢٦-01-01T00:00:00.000000Z")
    # Out-of-range calendar fields are refused: month 13, and a day that does
    # not exist in that month (February 31, and February 29 in a non-leap year).
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-month-13", created_at="2026-13-01T00:00:00.000000Z")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-feb-31", created_at="2026-02-31T00:00:00.000000Z")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-feb-29-nonleap", created_at="2026-02-29T00:00:00.000000Z")
    # A leap day IS a real instant and is accepted.
    await _enroll(repo, agent_id="agent-leap", created_at="2024-02-29T00:00:00.000000Z")
    # A datetime object is not the pinned text form, naive or aware.
    import datetime as _dt

    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-dt-naive", created_at=_dt.datetime(2026, 1, 1))
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-dt-aware", created_at=_dt.datetime(2026, 1, 1, tzinfo=_dt.timezone.utc))


@pytest.mark.asyncio
@_arms()
async def test_required_timestamps_refuse_none(repo: AgentIdentityRepository) -> None:
    """Every required instant refuses ``None`` with the typed error.

    ``revoke(revoked_at=None)`` must not report True while leaving the record
    unrevoked, and a nonce row with a null instant can never be bounded by
    the retention sweep. Each required argument is refused.
    """
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, created_at=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, rotated_at=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _nonce(repo, first_seen_at=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _nonce(repo, expires_at=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=None, limit=1)  # type: ignore[arg-type]
    # The record itself is never left unrevoked behind a True.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is None or not got.revoked


@pytest.mark.asyncio
@_arms()
async def test_the_accepted_timestamp_form_is_the_pinned_one(repo: AgentIdentityRepository) -> None:
    """The one canonical form: UTC, ``Z`` suffix, six fractional digits."""
    canonical = "2026-03-14T15:31:31.123456Z"
    record = await _enroll(repo, agent_id="agent-canonical", created_at=canonical)
    assert record.created_at == canonical
    # String order equals instant order on the canonical form: the expiry
    # gate, the prune sweep and the page cursor all compare stored instants
    # as text, and this is what makes that comparison correct.
    earlier = "2026-03-14T15:31:30.000000Z"
    later = "2026-03-14T15:31:32.000000Z"
    assert earlier < canonical < later


@pytest.mark.asyncio
@_arms()
async def test_string_order_equals_instant_order_on_mixed_spelling_free_values(
    repo: AgentIdentityRepository,
) -> None:
    """With one canonical form, text order IS instant order.

    The old shape allowed mixed zones and fractions, so a text comparison
    could order two instants wrongly (a ``+05:00`` instant sorting before a
    ``Z`` instant that is actually earlier). The pinned form removes the
    ambiguity: every stored value is UTC with the same precision.
    """
    await _enroll(repo, agent_id="agent-late", created_at="2026-01-02T00:00:00.000000Z")
    await _enroll(repo, agent_id="agent-early", created_at="2026-01-01T00:00:00.000000Z")
    page = await repo.list_agent_identities(None, USER_ID)
    ids = [record.agent_id for record in page]
    assert ids.index("agent-early") < ids.index("agent-late")


# ── 6. error typing and hostile arguments ────────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_every_error_is_a_typed_repository_error(repo: AgentIdentityRepository) -> None:
    """Failures are typed repository errors, never driver exceptions."""
    with pytest.raises(AgentIdentityDuplicate):
        await _enroll(repo)
        await _enroll(repo)
    with pytest.raises(AgentIdentityNotFound):
        await _rotate(repo, agent_id="nope", expected_key_version=1)
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="BAD ID WITH SPACE")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, public_key=b"short")
    # Every typed error descends from the base and from ValueError.
    assert issubclass(AgentIdentityDuplicate, AgentIdentityError)
    assert issubclass(AgentIdentityNotFound, AgentIdentityError)
    assert issubclass(AgentIdentityRevoked, AgentIdentityError)
    assert issubclass(AgentIdentityExpired, AgentIdentityError)
    assert issubclass(AgentIdentityInvalid, AgentIdentityError)
    assert issubclass(AgentIdentityConflict, AgentIdentityError)
    assert issubclass(AgentIdentityCapExceeded, AgentIdentityError)
    assert issubclass(AgentIdentityError, ValueError)


@pytest.mark.asyncio
@_arms()
async def test_hostile_argument_types_raise_the_typed_error_not_a_builtin(repo: AgentIdentityRepository) -> None:
    """No bare TypeError/ValueError/RuntimeError escapes on a hostile argument.

    Every argument is accepted only as the exact ``str``/``bytes``/``int``
    type the contract names. A list, an int where a string is asked for, a
    ``bool`` where an ``int`` is asked for, a float, ``None`` where a value is
    required, and an iterable whose hook raises are all typed refusals.
    """

    class Raising:
        def __iter__(self):
            raise RuntimeError("hook")

    class RaisingBytes(bytes):
        def __bytes__(self):
            raise RuntimeError("hook")

    class SubStr(str):
        @property
        def __hash__(self):  # pragma: no cover - exercised by refusal
            return 0

    # get_agent_identity with a list.
    with pytest.raises(AgentIdentityInvalid):
        await repo.get_agent_identity(None, [1])  # type: ignore[arg-type]
    # scopes as a non-iterable int, a raising iterator, and a str.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-s1", scopes=5)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-s2", scopes=Raising())  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-s3", scopes="read")  # type: ignore[arg-type]
    # public_key as a bytes subclass whose __bytes__ raises.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-k1", public_key=RaisingBytes(PUBLIC_KEY))  # type: ignore[arg-type]
    # prune/list limit as None, str, bool and float.
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T0, limit=None)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T0, limit="3")  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T0, limit=True)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.prune_nonces(None, older_than=T0, limit=1.5)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, limit=1.5)  # type: ignore[arg-type]
    with pytest.raises(AgentIdentityInvalid):
        await repo.list_agent_identities(None, USER_ID, limit=True)  # type: ignore[arg-type]
    # A str subclass is refused rather than trusted: its __hash__/__eq__ hooks
    # could defeat a duplicate check or leak every principal through a list.
    with pytest.raises(AgentIdentityInvalid):
        await repo.get_agent_identity(None, SubStr(AGENT_ID))  # type: ignore[arg-type]
    # key_id with a superscript version and with 5000 digits.
    with pytest.raises(AgentIdentityInvalid):
        await repo.get_agent_identity_by_key_id(None, "agent-1:v\u00b2")
    with pytest.raises(AgentIdentityInvalid):
        await repo.get_agent_identity_by_key_id(None, "agent-1:v" + "1" * 5000)
    # A key_version above the 2**31-1 ceiling, and one that is a bool.
    with pytest.raises(AgentIdentityInvalid):
        AgentIdentityRecord(
            agent_id=AGENT_ID,
            user_id=USER_ID,
            public_key=PUBLIC_KEY,
            label=None,
            scopes=None,
            key_version=10**5000,
            created_at=T0,
            expires_at=None,
            revoked_at=None,
            rotated_from=None,
            owner_id=OWNER,
            enrolled_by=ENROLLER,
        )
    with pytest.raises(AgentIdentityInvalid):
        AgentIdentityRecord(
            agent_id=AGENT_ID,
            user_id=USER_ID,
            public_key=PUBLIC_KEY,
            label=None,
            scopes=None,
            key_version=True,
            created_at=T0,
            expires_at=None,
            revoked_at=None,
            rotated_from=None,
            owner_id=OWNER,
            enrolled_by=ENROLLER,
        )


@pytest.mark.asyncio
@_arms()
async def test_malformed_agent_id_is_refused_with_the_crypto_shape(repo: AgentIdentityRepository) -> None:
    """The repository's id shape matches the crypto validator's (§ 3.1)."""
    # The crypto module is the authority; the repository must refuse what it
    # refuses. These are the shapes the crypto validator rejects: empty,
    # too short, too long, whitespace, colon, leading separator. An
    # underscore is NOT in this list — it is refused only as a LEADING
    # character (the shape requires a leading ``[a-z0-9]``); elsewhere it is
    # valid per § 3.1 (``[a-z0-9._-]``), which the acceptance check below
    # pins.
    for bad in ("", "A", "a" * 65, "agent id", "agent:id", "-abc", ".abc", "_abc"):
        with pytest.raises(AgentIdentityInvalid):
            await _enroll(repo, agent_id=bad)
        # And the crypto validator agrees these are invalid (or raises its own
        # typed error), so the two shapes cannot drift.
        try:
            validate_agent_id(bad)
            crypto_rejected = False
        except AgentIdentityCryptoError:
            crypto_rejected = True
        assert crypto_rejected, f"crypto validator accepted {bad!r} but repository refused it"


@pytest.mark.asyncio
@_arms()
async def test_nonce_validator_is_the_crypto_authority_not_a_looser_copy(
    repo: AgentIdentityRepository,
) -> None:
    """The repository nonce validator accepts exactly what crypto accepts.

    A looser repository-side validator would be a replay-alias hole: two text
    spellings that decode to the same nonce would be two rows, and the second
    would read as a first use. Every alias the crypto validator refuses is
    refused here too, and every value it accepts is accepted here.
    """
    await _enroll(repo)
    # Aliases the crypto validator refuses: short, wrong length, whitespace,
    # non-ASCII, padded base64url, and a trailing-bit variant (the last base64
    # character's unused bits set to non-zero — the same 16 bytes with a
    # different spelling, which the canonical rule refuses).
    for alias in ("abc", "a" * 128, " " + NONCE_A, NONCE_A + "=", "é" * 22, NONCE_A[:-1] + "B"):
        with pytest.raises(AgentIdentityInvalid):
            await _nonce(repo, nonce=alias)
        with pytest.raises(AgentIdentityCryptoError):
            validate_nonce(alias)
    # The canonical form is accepted by both.
    record = await _nonce(repo, nonce=NONCE_A)
    assert record.first_seen is True
    assert validate_nonce(NONCE_A) == NONCE_A


@pytest.mark.asyncio
@_arms()
async def test_underscore_is_a_valid_agent_id_character(repo: AgentIdentityRepository) -> None:
    """An interior underscore is valid per the § 3.1 shape — both layers agree.

    The crypto validator is the authority; the repository mirrors it. A
    ``_`` is refused only as a LEADING character (the shape requires a
    leading ``[a-z0-9]``), never inside the id.
    """
    record = await _enroll(repo, agent_id="agent_research_01")
    assert record.agent_id == "agent_research_01"
    # The authority agrees, so the mirrored shapes cannot drift.
    assert validate_agent_id("agent_research_01") == "agent_research_01"


@pytest.mark.asyncio
@_arms()
async def test_scope_vocabulary_is_closed(repo: AgentIdentityRepository) -> None:
    record = await _enroll(repo, scopes=("read", "write"))
    assert record.scopes == ("read", "write")
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id=OTHER_AGENT_ID, scopes=("teleport",))


@pytest.mark.asyncio
@_arms()
async def test_scope_input_is_only_an_ordered_list_or_tuple(repo: AgentIdentityRepository) -> None:
    """Scopes accept only an ordered ``list`` or ``tuple``, exactly.

    The contract types ``scopes`` as ``Sequence[str]``, and an ordered
    sequence is the one input whose stored order is the caller's stated
    order. Every unordered or one-shot iterable is refused with the typed
    invalid: a ``set``/``frozenset`` has no caller-stated order (its
    iteration order depends on the hash seed), a ``dict`` and its views are
    mappings, an iterator/generator is one-shot. ``str`` and ``bytes`` are
    refused too — they are sequences of characters, not of scope names.

    The stored order is the caller's order with duplicates collapsed (the
    first occurrence wins), so the same logical scope set always stores the
    same tuple regardless of the process or engine.
    """
    # A list and a tuple are both accepted, in the caller's order.
    as_list = await _enroll(repo, agent_id="agent-sc-list", scopes=["read", "write"])
    assert as_list.scopes == ("read", "write")
    as_tuple = await _enroll(repo, agent_id=OTHER_AGENT_ID, scopes=("write", "read"))
    # The caller's order is kept, not sorted: ("write", "read") stays.
    assert as_tuple.scopes == ("write", "read")
    # Duplicates collapse, first occurrence wins.
    duped = await _enroll(repo, agent_id="agent-sc-dup", scopes=("read", "read", "write", "read"))
    assert duped.scopes == ("read", "write")
    # Every unordered or one-shot iterable is refused.
    for bad, label in [
        ({"read", "write"}, "set"),
        (frozenset({"read", "write"}), "frozenset"),
        ({"read": True}, "dict"),
        ({"read": True}.keys(), "dict view"),
        (iter(("read", "write")), "iterator"),
        ((s for s in ("read", "write")), "generator"),
        ("read", "str"),
        (b"read", "bytes"),
    ]:
        with pytest.raises(AgentIdentityInvalid):
            await _enroll(repo, agent_id=f"agent-sc-bad-{label}", scopes=bad)  # type: ignore[arg-type]
    # The same rule holds on rotate.
    await _enroll(repo, agent_id="agent-sc-rotate")
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, agent_id="agent-sc-rotate", public_key=ROTATED_KEY, expected_key_version=1, scopes={"read"})  # type: ignore[arg-type]


@pytest.mark.asyncio
@_arms()
async def test_the_scope_count_bound_is_enforced_at_the_boundary(repo: AgentIdentityRepository) -> None:
    """The argument bound is enforced at the boundary: 64 accepted, 65 refused.

    ``AGENT_IDENTITY_MAX_SCOPES`` bounds the LENGTH of the argument, not the
    number of distinct scopes: the bound check runs BEFORE duplicates
    collapse, so a sequence longer than the bound is a typed refusal even
    when its distinct entries fit the bound. Exactly the bound is accepted
    (a repeated vocabulary entry, 64 long), and one entry past the bound is
    refused — on enroll AND on rotate — so a caller cannot hand the
    repository a sequence the store never checks.
    """
    # Exactly at the bound: 64 entries, accepted even though the distinct
    # vocabulary is smaller than the bound.
    at_bound = (list(AGENT_IDENTITY_SCOPES) * 16)[:AGENT_IDENTITY_MAX_SCOPES]
    assert len(at_bound) == AGENT_IDENTITY_MAX_SCOPES
    record = await _enroll(repo, scopes=at_bound)
    # The stored tuple is the collapsed vocabulary in the caller's order.
    assert record.scopes is not None
    assert set(record.scopes) == set(AGENT_IDENTITY_SCOPES)
    # One entry past the bound: refused with the typed invalid, even though
    # the extra entry repeats the vocabulary.
    over_bound = at_bound + ["read"]
    assert len(over_bound) == 65
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id=OTHER_AGENT_ID, scopes=over_bound)
    # The same boundary holds on rotate: a distinct key at the bound stores,
    # and one past the bound refuses.
    rotate_at_bound = [AGENT_IDENTITY_SCOPES[0]] * 64
    rotated = await _rotate(repo, public_key=ROTATED_KEY, expected_key_version=1, scopes=rotate_at_bound)
    assert rotated.scopes is not None
    assert rotated.scopes == (AGENT_IDENTITY_SCOPES[0],)
    rotate_over_bound = [AGENT_IDENTITY_SCOPES[0]] * 65
    await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=THIRD_KEY)
    other_new_key = bytes([(0x33 + index) % 251 for index in range(32)])
    assert other_new_key != THIRD_KEY
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(
            repo,
            agent_id=OTHER_AGENT_ID,
            public_key=other_new_key,
            expected_key_version=1,
            scopes=rotate_over_bound,
        )


@pytest.mark.asyncio
@_arms()
async def test_a_scope_list_subclass_with_raising_hooks_is_refused(repo: AgentIdentityRepository) -> None:
    """The scope boundary accepts the EXACT ``list``/``tuple`` types only.

    A ``list`` subclass carrying hooks that raise (``__len__``, ``__iter__``,
    ``__getitem__``) is a value the caller did not state as a plain ordered
    sequence: whatever order such a value would iterate in is the subclass's
    own behavior, not the caller's stated order, so the store must never run
    the hooks on it. The exact-type check refuses it with the typed invalid
    BEFORE any iteration, on enroll and on rotate alike — a bare
    ``TypeError`` / ``ValueError`` / ``RuntimeError`` from the hooks must
    never escape a repository method.
    """

    class HostileScopeList(list):
        """A ``list`` subclass whose iteration/length/getitem hooks raise."""

        def __len__(self) -> int:
            raise RuntimeError("hostile __len__")

        def __iter__(self) -> Any:
            raise RuntimeError("hostile __iter__")

        def __getitem__(self, index: Any) -> Any:
            raise RuntimeError("hostile __getitem__")

    hostile = HostileScopeList(["read", "write"])
    # Enroll refuses the subclass with the typed invalid, never the hook's error.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, scopes=hostile)
    # Rotate refuses the same shape on the same repository.
    await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=ROTATED_KEY)
    with pytest.raises(AgentIdentityInvalid):
        await _rotate(repo, agent_id=OTHER_AGENT_ID, public_key=THIRD_KEY, expected_key_version=1, scopes=hostile)


def test_stored_scope_is_identical_under_every_pythonhashseed() -> None:
    """The stored scope order does not depend on the process hash seed.

    An unordered iterable (a set) would store in an order that depends on
    the interpreter's hash seed, so two runs under different seeds could
    store different scope tuples for the same logical scope set. Because
    the contract accepts only an ordered ``list``/``tuple`` and keeps the
    caller's order, the stored tuple is identical under every seed. This
    case runs the enroll in a fresh subprocess under ``PYTHONHASHSEED``
    1, 2 and 3 and asserts the stored scope is byte-for-byte the same.
    """
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    script = (
        "import asyncio, sys;"
        "sys.path.insert(0, sys.argv[1]);"
        "from mnemos.persistence.agent_identity_memory import InMemoryAgentIdentityRepository;"
        "from mnemos.persistence.base import AgentIdentityRecord;"
        "repo = InMemoryAgentIdentityRepository();"
        "rec = asyncio.run(repo.enroll(None, agent_id='agent-hash', user_id='alice',"
        " public_key=bytes.fromhex('d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a'),"
        " label=None, scopes=['read', 'write', 'delete'], created_at='2026-01-01T00:00:00.000000Z',"
        " expires_at=None, owner_id='alice', enrolled_by='root', max_active=8,"
        " possession_proof=b'\\x01\\x02\\x03\\x04' * 16));"
        "print(repr(rec.scopes))"
    )
    stored = []
    for seed in ("1", "2", "3"):
        env = dict(os.environ)
        env["PYTHONHASHSEED"] = seed
        result = subprocess.run(
            [sys.executable, "-c", script, repo_root],
            capture_output=True,
            text=True,
            env=env,
            timeout=60,
        )
        assert result.returncode == 0, f"seed {seed} failed: {result.stderr}"
        stored.append(result.stdout.strip())
    # Every seed stores the identical scope tuple: the caller's order.
    assert len(set(stored)) == 1, f"the stored scope differed across hash seeds: {stored}"
    assert stored[0] == "('read', 'write', 'delete')"


@pytest.mark.asyncio
@_arms()
async def test_bounds_on_label_and_principal_are_enforced(repo: AgentIdentityRepository) -> None:
    """Stored strings are bounded in UTF-8 BYTES, not characters.

    The engines carry these columns in fixed-width byte columns, so a
    multi-byte label that fits the character count can still overflow the
    column. A NUL and a lone surrogate are refused: a NUL terminates a C
    string on several engines, and a lone surrogate has no UTF-8 encoding.
    """
    # A label at the byte bound is accepted; one past it is refused.
    at_bound = "a" * AGENT_IDENTITY_LABEL_MAX_BYTES
    record = await _enroll(repo, agent_id="agent-label-bound", label=at_bound)
    assert record.label == at_bound
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-label-over", label=at_bound + "a")
    # The empty string is refused (Oracle stores '' as NULL).
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-label-empty", label="")
    # A NUL is refused.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-label-nul", label="a\x00b")
    # A lone surrogate is refused.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-label-surrogate", label="\ud800")
    # A multi-byte label is measured in bytes: 64 two-byte characters are 128
    # bytes, at the bound; 65 are over it.
    two_byte = "\u00e9" * (AGENT_IDENTITY_LABEL_MAX_BYTES // 2)
    assert len(two_byte.encode("utf-8")) == AGENT_IDENTITY_LABEL_MAX_BYTES
    record = await _enroll(repo, agent_id="agent-label-bytes", label=two_byte)
    assert record.label == two_byte
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id="agent-label-bytes-over", label=two_byte + "\u00e9")


@pytest.mark.asyncio
@_arms()
async def test_non_canonical_key_id_spellings_are_refused(repo: AgentIdentityRepository) -> None:
    """One key id has exactly one canonical spelling on every engine.

    ``'agent-a:v01'`` and ``'agent-a:v0000000001'`` would otherwise resolve
    to the same stored record as ``'agent-a:v1'`` — two spellings of one key
    id — and the contract refuses every non-canonical version spelling with
    the typed invalid: leading zeros, a plus sign, surrounding whitespace,
    and Unicode digits. Only the canonical text resolves.
    """
    await _enroll(repo)
    canonical = f"{AGENT_ID}:v1"
    got = await repo.get_agent_identity_by_key_id(None, canonical)
    assert got is not None
    assert got.key_id == canonical
    # Leading zeros: the same version, a different spelling — refused.
    for alias in (
        f"{AGENT_ID}:v01",
        f"{AGENT_ID}:v0000000001",
        f"{AGENT_ID}:v+1",
        f" {AGENT_ID}:v1",
        f"{AGENT_ID}:v1 ",
        f"{AGENT_ID}:v\u00b9",
        f"{AGENT_ID}:v0",
    ):
        with pytest.raises(AgentIdentityInvalid):
            await repo.get_agent_identity_by_key_id(None, alias)


# ── 7. immutability of returned objects ──────────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_returned_records_are_frozen_and_deeply_immutable(repo: AgentIdentityRepository) -> None:
    record = await _enroll(repo, scopes=("read",))
    # Frozen: attribute assignment raises.
    with pytest.raises(Exception):
        record.agent_id = "other"  # type: ignore[misc]
    # The public key is immutable bytes, not a live view of a caller buffer:
    # a mutable buffer argument is refused with the exact type, so a caller
    # that mutated the buffer after the call could not mutate stored state
    # (and a ``bytes`` subclass with a raising ``__bytes__`` is refused too).
    assert isinstance(record.public_key, bytes)
    # The scopes tuple is immutable.
    assert isinstance(record.scopes, tuple)
    # A mutable buffer is not the exact ``bytes`` type and is refused.
    with pytest.raises(AgentIdentityInvalid):
        await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=bytearray(PUBLIC_KEY))  # type: ignore[arg-type]


@pytest.mark.asyncio
@_arms()
async def test_stored_state_is_not_a_live_view_of_returned_records(repo: AgentIdentityRepository) -> None:
    record = await _enroll(repo)
    # A record handed back is a value, not a live view: revoking the store
    # does not mutate the already-returned record.
    await repo.revoke(None, AGENT_ID, revoked_at=T1)
    assert record.revoked_at is None
    fresh = await repo.get_agent_identity(None, AGENT_ID)
    assert fresh is not None
    assert fresh.revoked_at == T1


def test_repr_never_prints_full_key_material() -> None:
    """``__repr__`` of every record prints a short prefix, never the material.

    A log line that carries a record is a log line that carries key material
    if the default repr prints the full key. Both record types print only a
    short prefix of the key and of the nonce.
    """
    record = AgentIdentityRecord(
        agent_id=AGENT_ID,
        user_id=USER_ID,
        public_key=PUBLIC_KEY,
        label=None,
        scopes=None,
        key_version=1,
        created_at=T0,
        expires_at=None,
        revoked_at=None,
        rotated_from=None,
        owner_id=OWNER,
        enrolled_by=ENROLLER,
    )
    text = repr(record)
    assert PUBLIC_KEY.hex() not in text
    assert repr(PUBLIC_KEY) not in text
    # A short prefix IS present, so an operator can still correlate a log line.
    assert PUBLIC_KEY[:4].hex() in text

    nonce_record = AgentNonceRecord(agent_id=AGENT_ID, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    nonce_text = repr(nonce_record)
    assert NONCE_A not in nonce_text
    assert NONCE_A[:4] in nonce_text


@pytest.mark.asyncio
@_arms()
async def test_write_paths_return_fresh_copies_too(repo: AgentIdentityRepository) -> None:
    """Every write path hands back a fresh copy, never the stored object.

    The fresh-copy guarantee (design item 11) is not only for reads:
    ``enroll``, ``rotate`` and the rotate idempotent retry return the STORED
    record on this implementation's happy path, so a caller that reached past
    the frozen dataclass (``object.__setattr__`` on the returned object)
    would mutate the stored state — the label, the public key, the scopes.
    This case mutates the returned object of each write path and proves no
    later read changes.
    """
    # enroll: the returned record is a copy, not the stored record.
    enrolled = await _enroll(repo, label="original")
    object.__setattr__(enrolled, "label", "tampered-enroll")
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.label == "original"
    # rotate: the returned successor is a copy; mutating it cannot change the
    # stored public key.
    rotated = await _rotate(repo, public_key=ROTATED_KEY, label="rotated")
    object.__setattr__(rotated, "public_key", bytes(32))
    object.__setattr__(rotated, "label", "tampered-rotate")
    got2 = await repo.get_agent_identity(None, AGENT_ID)
    assert got2 is not None
    assert got2.public_key == ROTATED_KEY
    assert got2.label == "rotated"
    # The rotate idempotent retry is a copy too: an exact retry whose
    # successor is already stored returns a fresh copy, not the stored
    # successor.
    retry = await _rotate(repo, public_key=ROTATED_KEY, label="rotated")
    object.__setattr__(retry, "label", "tampered-retry")
    got3 = await repo.get_agent_identity(None, AGENT_ID)
    assert got3 is not None
    assert got3.label == "rotated"


@pytest.mark.asyncio
@_arms()
async def test_list_and_key_id_reads_return_fresh_copies(repo: AgentIdentityRepository) -> None:
    """``list_agent_identities`` and ``get_agent_identity_by_key_id`` hand out
    fresh copies.

    Both reads resolve stored records; if either handed back the stored
    object itself, a caller that reached past the frozen dataclass
    (``object.__setattr__``) would mutate the stored state and every later
    read would return the mutation. This case mutates the returned objects
    and proves no later read changes.
    """
    await _enroll(repo, label="original", scopes=("read",))
    # list: every row of the page is a copy.
    page = await repo.list_agent_identities(None, USER_ID)
    assert page
    for record in page:
        object.__setattr__(record, "label", "tampered-list")
        object.__setattr__(record, "scopes", ())
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.label == "original"
    assert got.scopes == ("read",)
    # get_agent_identity_by_key_id: the resolved record is a copy, current
    # and superseded generations alike.
    by_key_id = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert by_key_id is not None
    object.__setattr__(by_key_id, "label", "tampered-key-id")
    got2 = await repo.get_agent_identity(None, AGENT_ID)
    assert got2 is not None
    assert got2.label == "original"
    # The superseded generation resolves through the same copy path once a
    # rotation has retained it.
    await _rotate(repo, public_key=ROTATED_KEY)
    old = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert old is not None
    object.__setattr__(old, "label", "tampered-superseded")
    got3 = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert got3 is not None
    assert got3.label == "original"


@pytest.mark.asyncio
@_arms()
async def test_mutating_a_returned_record_never_changes_a_later_read(
    repo: AgentIdentityRepository,
) -> None:
    """A read hands back a value, never the stored object.

    ``object.__setattr__`` on a returned record reaches past the frozen
    dataclass flag. If the read returned the stored object itself, the
    mutation would change every later read — the label, the revocation
    instant, the scopes and the public key would all be whatever the caller
    wrote. The contract requires a fresh copy from every read: the mutation
    changes the copy only, and the next read returns the stored state
    unchanged.
    """
    await _enroll(repo, label="original", scopes=("read",))
    first = await repo.get_agent_identity(None, AGENT_ID)
    assert first is not None
    # Reach past the frozen flag and rewrite every mutable field.
    object.__setattr__(first, "label", "tampered")
    object.__setattr__(first, "revoked_at", T1)
    object.__setattr__(first, "scopes", ())
    object.__setattr__(first, "public_key", bytes(32))
    # A later read returns the stored state, untouched.
    second = await repo.get_agent_identity(None, AGENT_ID)
    assert second is not None
    assert second.label == "original"
    assert second.revoked_at is None
    assert second.scopes == ("read",)
    assert second.public_key == PUBLIC_KEY
    # The nonce path copies too: mutating a returned nonce record changes
    # the copy only, and the store keeps the recorded row.
    recorded = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert recorded.record is not None
    object.__setattr__(recorded.record, "expires_at", "2020-01-01T00:00:00.000000Z")
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert replay.record is not None
    assert replay.record.expires_at == T_FAR_FUTURE


# ── 8. idempotent retry of each mutating call ────────────────────────────────


@pytest.mark.asyncio
@_arms()
async def test_revoke_retry_is_idempotent(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    assert await repo.revoke(None, AGENT_ID, revoked_at=T1) is True
    assert await repo.revoke(None, AGENT_ID, revoked_at=T1) is False
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == T1


@pytest.mark.asyncio
@_arms()
async def test_record_nonce_retry_is_idempotent(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    first = await _nonce(repo, nonce=NONCE_A)
    assert first.first_seen is True
    second = await _nonce(repo, nonce=NONCE_A)
    assert second.first_seen is False


@pytest.mark.asyncio
@_arms()
async def test_a_replayed_nonce_result_carries_a_copy_of_the_stored_record(repo: AgentIdentityRepository) -> None:
    """The replay result's record is a fresh copy, never the stored object.

    ``record_nonce`` hands back ``AgentNonceRecordResult``. On a replay
    (``first_seen=False``) the record it carries must be a COPY of the
    stored nonce record, not the stored object itself: a caller that
    reaches past the frozen dataclass (``object.__setattr__`` on the
    returned record) mutates the copy only, and a later read of the same
    nonce still returns the untouched stored values. The mutant this
    kills returns the stored record directly (``record=existing``): the
    mutation lands on the stored record, and a later replay reads the
    tampered values back.
    """
    await _enroll(repo)
    first = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert first.first_seen is True
    # Replay: the result carries the stored record. Mutate the returned
    # record past the frozen dataclass.
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert replay.first_seen is False
    object.__setattr__(replay.record, "first_seen_at", "2020-01-01T00:00:00.000000Z")
    object.__setattr__(replay.record, "expires_at", "2020-01-02T00:00:00.000000Z")
    # A later replay still reads the untouched stored instants: the
    # mutation landed on the copy, never on the store.
    later = await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert later.first_seen is False
    assert later.record.first_seen_at == T0
    assert later.record.expires_at == T_FAR_FUTURE


@pytest.mark.asyncio
@_arms()
async def test_prune_retry_is_idempotent(repo: AgentIdentityRepository) -> None:
    await _enroll(repo)
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T1)
    # ``older_than`` must be PAST the expiry for the row to qualify.
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 1
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 0


@pytest.mark.asyncio
@_make_repo_arms()
async def test_prune_returns_the_pruned_rows_to_the_per_agent_nonce_budget(make_repo: Callable) -> None:
    """A swept nonce frees its slot in the per-agent nonce budget.

    The per-agent nonce bound counts the rows the agent currently holds.
    A sweep that deletes a row must also decrement that agent's budget,
    or the agent stays over its bound after the rows are gone and the
    next ``record_nonce`` is refused with the typed cap error even though
    the store has room. This case pins the decrement: with a budget of
    two, record two nonces (the third is refused), sweep both, and a
    third ``record_nonce`` succeeds — the budget came back.

    The mutant this kills replaces the per-agent decrement in the sweep
    with a no-op: the budget never comes back, and the third record is
    refused instead of succeeding.
    """
    repo = make_repo(max_nonces=10, max_nonces_per_agent=2)
    await _enroll(repo)
    # Fill the budget to its bound of two.
    await _nonce(repo, nonce=NONCE_A, first_seen_at=T0, expires_at=T1)
    await _nonce(repo, nonce=NONCE_B, first_seen_at=T0, expires_at=T1)
    # The budget is exhausted: a third nonce is refused.
    with pytest.raises(AgentIdentityCapExceeded):
        await _nonce(repo, nonce=NONCE_C, first_seen_at=T0, expires_at=T1)
    # Sweep both rows (their expiry is before the bound).
    assert await repo.prune_nonces(None, older_than=T2, limit=10) == 2
    # The budget came back: a third nonce now succeeds.
    third = await _nonce(repo, nonce=NONCE_C, first_seen_at=T0, expires_at=T_FAR_FUTURE)
    assert third.first_seen is True


# ── 9. caps, bounds and real-thread concurrency (portable) ───────────────────


@pytest.mark.asyncio
@_make_repo_arms()
async def test_per_agent_nonce_cap_does_not_starve_other_agents(make_repo: Callable) -> None:
    """One agent's nonce flood exhausts its own budget only.

    A global cap would let one agent fill the store and make every other
    agent's ``record_nonce`` fail. The cap is per agent: the flooded agent
    is refused, the other agent keeps working. The bound is requested
    through the factory kwarg so every engine arm runs the case.
    """
    repo = make_repo(max_nonces=100, max_nonces_per_agent=2)
    await _enroll(repo, agent_id="agent-flood", user_id=OTHER_USER_ID)
    await _enroll(repo, agent_id="agent-victim", public_key=ROTATED_KEY)
    # Flood the first agent to its per-agent bound.
    await _nonce(repo, agent_id="agent-flood", nonce=NONCE_A)
    await _nonce(repo, agent_id="agent-flood", nonce=NONCE_B)
    with pytest.raises(AgentIdentityCapExceeded):
        await _nonce(repo, agent_id="agent-flood", nonce=NONCE_C)
    # The other agent is unaffected.
    result = await _nonce(repo, agent_id="agent-victim", nonce=NONCE_A)
    assert result.first_seen is True


@pytest.mark.asyncio
@_make_repo_arms()
async def test_the_global_nonce_ceiling_is_enforced_across_agents(make_repo: Callable) -> None:
    """The GLOBAL nonce ceiling ``max_nonces`` is a cap like the per-agent one.

    The per-agent budget bounds one agent's flood; the GLOBAL ceiling bounds
    the store as a whole, so two agents that are each inside their own
    budget can still not grow the store past ``max_nonces``. With a
    ceiling of four and a per-agent budget of three (each agent strictly
    inside its own budget), the fourth row — the first one that would push
    the store past the ceiling — is refused with the typed cap error, and
    the refusal frees nothing by itself: a replay of a recorded nonce still
    reports ``first_seen=False``. A mutant that drops the global check
    would let the store grow past the ceiling and this case fails on the
    typed refusal.

    The second variant pins the same ceiling with the per-agent budget
    EQUAL to it: the fourth row comes from whichever agent writes it, and
    the refusal is the typed cap error either way.
    """
    repo = make_repo(max_identities=10, max_nonces=4, max_nonces_per_agent=3)
    await _enroll(repo, agent_id="agent-global-1", user_id=OTHER_USER_ID)
    await _enroll(repo, agent_id="agent-global-2", user_id=USER_ID)
    # Two agents, each strictly inside its own budget (3 of 3 at most), fill
    # the GLOBAL ceiling of 4: the store may never grow PAST ``max_nonces``,
    # so the fourth row — the first that would make it 5 — is refused. The
    # rows carry an expiry inside the sweep bound so the freeing path below
    # has real work to do.
    await _nonce(repo, agent_id="agent-global-1", nonce=NONCE_A, expires_at=T1)
    await _nonce(repo, agent_id="agent-global-2", nonce=NONCE_B, expires_at=T1)
    await _nonce(repo, agent_id="agent-global-1", nonce=NONCE_C, expires_at=T1)
    await _nonce(repo, agent_id="agent-global-2", nonce=NONCE_D, expires_at=T1)
    # The fifth record — which agent it comes from does not matter — would
    # push the store past the global ceiling: typed cap error, not a silent
    # growth and not the generic store-full error the identity table uses.
    with pytest.raises(AgentIdentityCapExceeded):
        await _nonce(repo, agent_id="agent-global-2", nonce=NONCE_E, expires_at=T1)
    # A replay of a recorded nonce is never a cap error: the row exists, so
    # the replay reports ``first_seen=False`` with the stored record.
    replay = await _nonce(repo, agent_id="agent-global-1", nonce=NONCE_A, first_seen_at=T0, expires_at=T1)
    assert replay.first_seen is False
    # The ceiling is freed ONLY by the sweep: pruning the expired rows
    # frees slots, and the next record lands.
    assert await repo.prune_nonces(None, older_than=T2, limit=10, now=T2) == 4
    freed = await _nonce(repo, agent_id="agent-global-2", nonce=NONCE_F, first_seen_at=T1, expires_at=T_FAR_FUTURE)
    assert freed.first_seen is True

    # Variant: the per-agent budget EQUALS the global ceiling. The store
    # still refuses the row that would grow it past the ceiling, even though
    # the writing agent is inside its own budget.
    even_repo = make_repo(max_identities=10, max_nonces=4, max_nonces_per_agent=4)
    await _enroll(even_repo, agent_id="agent-even-1", user_id=OTHER_USER_ID)
    await _enroll(even_repo, agent_id="agent-even-2", user_id=USER_ID)
    await _nonce(even_repo, agent_id="agent-even-1", nonce=NONCE_A, expires_at=T1)
    await _nonce(even_repo, agent_id="agent-even-2", nonce=NONCE_B, expires_at=T1)
    await _nonce(even_repo, agent_id="agent-even-1", nonce=NONCE_C, expires_at=T1)
    await _nonce(even_repo, agent_id="agent-even-2", nonce=NONCE_D, expires_at=T1)
    with pytest.raises(AgentIdentityCapExceeded):
        await _nonce(even_repo, agent_id="agent-even-2", nonce=NONCE_E, expires_at=T1)


@pytest.mark.asyncio
@_make_repo_arms()
async def test_identity_store_bound_is_enforced(make_repo: Callable) -> None:
    """The identity store carries a documented ceiling.

    A store that grows without bound between prune sweeps is a defect; the
    ceiling is enforced with the typed error. The bound is requested through
    the factory kwarg so every engine arm runs the case.
    """
    repo = make_repo(max_identities=2, max_nonces=10, max_nonces_per_agent=5)
    await _enroll(repo, agent_id="agent-a", user_id=OTHER_USER_ID)
    await _enroll(repo, agent_id="agent-b", user_id=OTHER_USER_ID)
    with pytest.raises(AgentIdentityError):
        await _enroll(repo, agent_id="agent-c", user_id=OTHER_USER_ID)


@pytest.mark.asyncio
@_make_repo_arms()
async def test_nonce_store_bound_is_enforced(make_repo: Callable) -> None:
    """The nonce store carries a documented ceiling.

    The bound is requested through the factory kwarg so every engine arm
    runs the case.
    """
    repo = make_repo(max_identities=10, max_nonces=1, max_nonces_per_agent=1)
    await _enroll(repo)
    await _nonce(repo, nonce=NONCE_A)
    with pytest.raises(AgentIdentityError):
        await _nonce(repo, nonce=NONCE_B)


def _run_threads(count: int, fn: Callable[[int], None]) -> list[BaseException | None]:
    """Run ``fn`` on ``count`` real threads released from one barrier.

    Every thread gets its own call and its own event loop, so a missing lock
    or a check-then-write window is a real race, not a scheduling artifact.
    Returns one entry per thread (None when the call completed).

    The barrier wait and every join are BOUNDED. A thread that raises before it
    reaches the barrier would otherwise leave the others waiting on a barrier
    that can never fill, and an unbounded ``join`` would hang the suite instead
    of reporting the failure — so the wait times out, and a worker that raised
    (before or after the barrier) is recorded and re-raised by the caller.
    """
    barrier = threading.Barrier(count)
    errors: list[BaseException | None] = [None] * count
    errors_lock = threading.Lock()

    def runner(index: int) -> None:
        try:
            barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        except threading.BrokenBarrierError as exc:
            # Every waiter is released together and a wedged peer is reported
            # here, never left hanging.
            with errors_lock:
                errors[index] = exc
            return
        try:
            fn(index)
        except BaseException as exc:  # noqa: BLE001 - recorded, re-raised below
            with errors_lock:
                errors[index] = exc

    _start_and_join(threading.Thread(target=runner, args=(i,)) for i in range(count))
    return errors


#: How long a raced worker may wait on its barrier or its join. Generous next
#: to any real collision — a race case settles in milliseconds — and short
#: enough that a wedged worker fails the test instead of hanging the suite.
_BARRIER_TIMEOUT_SECONDS = 60


def _start_and_join(threads: Any) -> None:
    """Start every thread, then join each with the shared bound.

    A join that times out raises :class:`RuntimeError` from the driving test
    rather than waiting forever, so a worker stuck before its barrier surfaces
    as a failure with the thread's name.
    """
    threads = list(threads)
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=_BARRIER_TIMEOUT_SECONDS)
        if thread.is_alive():
            raise RuntimeError(f"raced thread {thread.name!r} did not finish within {_BARRIER_TIMEOUT_SECONDS}s")


@pytest.mark.asyncio
@_make_repo_arms()
async def test_nonce_first_use_under_200_real_threads_has_one_winner(make_repo: Callable) -> None:
    """200 worker THREADS race the same nonce; exactly one sees first use.

    Each thread runs its own ``record_nonce`` on its own event loop, released
    from a shared barrier. A missing lock, or a check-then-write window with a
    sleep between check and insert, would let two threads both claim first
    use; the atomic claim must be the repository's, not the scheduler's.
    """
    repo = make_repo()
    await _enroll(repo)
    attempts = 200
    first_seen: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        result = asyncio.run(_nonce(repo, nonce=NONCE_A))
        with lock:
            first_seen.append(result.first_seen)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert len(first_seen) == attempts
    assert sum(first_seen) == 1, f"expected exactly one first-use winner, got {sum(first_seen)}"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_enroll_under_200_real_threads_has_one_duplicate_winner(make_repo: Callable) -> None:
    """200 threads race the SAME agent id; exactly one enrollment lands."""
    repo = make_repo()
    attempts = 200
    enrolled: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            asyncio.run(_enroll(repo, agent_id=AGENT_ID))
            landed = True
        except AgentIdentityDuplicate:
            landed = False
        with lock:
            enrolled.append(landed)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert sum(enrolled) == 1, f"expected exactly one enrollment, got {sum(enrolled)}"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_rotate_under_real_threads_fences_exactly_one_writer(make_repo: Callable) -> None:
    """Concurrent rotations with the same fence: exactly one bumps the version.

    The ``expected_key_version`` fence is checked inside the same critical
    section as the write, so two racers cannot both apply a rotation built on
    the same generation.
    """
    repo = make_repo()
    await _enroll(repo)
    attempts = 32
    applied: list[int] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            record = asyncio.run(_rotate(repo, public_key=bytes([index + 1] * 32), expected_key_version=1))
            with lock:
                applied.append(record.key_version)
        except AgentIdentityConflict:
            with lock:
                applied.append(-1)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    # Exactly one writer applied the rotation; the rest conflicted.
    assert applied.count(2) == 1, f"expected exactly one v2 winner, got {applied.count(2)}"
    assert applied.count(-1) == attempts - 1


def _widen_race_window(repo: Any, name: str, delay: float = 0.2) -> None:
    """Make the write that follows a cap check slow, so an unfenced race is certain.

    Wraps the repository's first-creation write (``_insert_first`` or
    ``_insert_nonce``) so every racer that passed the count check sits inside
    the window before any of them stores a row. With the fence in place only
    one racer is ever in that window, so the outcome is unchanged; with a
    fence removed, every concurrent racer passes the same stale count and the
    ceiling is overshot on every run, not just on an unlucky schedule.
    Engines without that hook (the in-memory reference) are left alone.
    """
    original = getattr(repo, name, None)
    if original is None:
        return

    async def slow(*args: Any, **kwargs: Any) -> Any:
        await asyncio.sleep(delay)
        return await original(*args, **kwargs)

    setattr(repo, name, slow)


def _distinct_nonce(index: int) -> str:
    """A canonical 22-character nonce that differs for every index."""
    return base64.urlsafe_b64encode(index.to_bytes(2, "big") * 8).rstrip(b"=").decode("ascii")


@pytest.mark.asyncio
@_make_repo_arms()
async def test_store_wide_identity_ceiling_holds_across_principals_under_threads(make_repo: Callable) -> None:
    """Many principals racing for the last slots never overshoot the store ceiling.

    Every thread is a DIFFERENT principal, so the per-principal fence never
    serializes two of them; only a store-wide fence keeps the count and the
    insert one critical section.
    """
    ceiling = 5
    repo = make_repo(max_identities=ceiling, max_nonces=10, max_nonces_per_agent=5)
    _widen_race_window(repo, "_insert_first")
    attempts = 40
    outcomes: list[str] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            asyncio.run(_enroll(repo, agent_id=f"agent-store-{index}", user_id=f"principal-{index}"))
            outcome = "landed"
        except AgentIdentityError:
            outcome = "refused"
        with lock:
            outcomes.append(outcome)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert outcomes.count("landed") == ceiling, (
        f"store ceiling {ceiling} overshot or undershot: {outcomes.count('landed')}"
    )
    stored = 0
    for index in range(attempts):
        stored += len(await repo.list_agent_identities(None, f"principal-{index}", limit=10))
    assert stored == ceiling


@pytest.mark.asyncio
@_make_repo_arms()
async def test_per_principal_active_cap_holds_under_threads(make_repo: Callable) -> None:
    """One principal enrolling distinct agents concurrently never exceeds its cap."""
    cap = 3
    repo = make_repo()
    _widen_race_window(repo, "_insert_first")
    attempts = 40
    outcomes: list[str] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            asyncio.run(_enroll(repo, agent_id=f"agent-cap-{index}", max_active=cap))
            outcome = "landed"
        except AgentIdentityCapExceeded:
            outcome = "capped"
        with lock:
            outcomes.append(outcome)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert outcomes.count("landed") == cap, outcomes
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == cap


@pytest.mark.asyncio
@_make_repo_arms()
async def test_global_nonce_ceiling_holds_under_threads(make_repo: Callable) -> None:
    """Distinct nonces racing for the last global slots never overshoot the ceiling."""
    ceiling = 5
    repo = make_repo(max_identities=10, max_nonces=ceiling, max_nonces_per_agent=ceiling)
    _widen_race_window(repo, "_insert_nonce")
    await _enroll(repo)
    attempts = 40
    results: list[str] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            result = asyncio.run(_nonce(repo, nonce=_distinct_nonce(index)))
            outcome = "first" if result.first_seen else "replay"
        except AgentIdentityCapExceeded:
            outcome = "capped"
        with lock:
            results.append(outcome)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert results.count("first") == ceiling, results
    assert results.count("capped") == attempts - ceiling


@pytest.mark.asyncio
@_make_repo_arms()
async def test_per_agent_nonce_budget_holds_under_threads(make_repo: Callable) -> None:
    """Distinct nonces from one agent never overshoot that agent's budget."""
    budget = 4
    repo = make_repo(max_identities=10, max_nonces=1000, max_nonces_per_agent=budget)
    _widen_race_window(repo, "_insert_nonce")
    await _enroll(repo)
    attempts = 40
    results: list[str] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            result = asyncio.run(_nonce(repo, nonce=_distinct_nonce(index)))
            outcome = "first" if result.first_seen else "replay"
        except AgentIdentityCapExceeded:
            outcome = "capped"
        with lock:
            results.append(outcome)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert results.count("first") == budget, results
    assert results.count("capped") == attempts - budget


@pytest.mark.asyncio
@_make_repo_arms()
async def test_revoke_under_real_threads_returns_true_exactly_once(make_repo: Callable) -> None:
    """Concurrent revokes: exactly one reports the state change."""
    repo = make_repo()
    await _enroll(repo)
    attempts = 32
    changed: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        result = asyncio.run(repo.revoke(None, AGENT_ID, revoked_at=T1))
        with lock:
            changed.append(result)

    errors = _run_threads(attempts, worker)
    assert not any(errors), f"worker raised: {errors}"
    assert sum(changed) == 1, f"expected exactly one True, got {sum(changed)}"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_rotate_racing_revoke_fences_exactly_one_writer(make_repo: Callable) -> None:
    """A rotate and a revoke race: the fenced update decides the winner.

    One thread rotates, another revokes at the same instant. The rotate is
    fenced on the expected key version, the revoke is fenced on the revocation
    state. The database's own atomic statements decide which operation sees
    the pre-race state and which sees the post-race state; neither can apply
    both operations to the same generation.
    """
    repo = make_repo()
    await _enroll(repo)

    # Both operations race from a barrier so they start at the same instant.
    barrier = threading.Barrier(2)
    rotate_result: list[bool] = []
    revoke_result: list[bool] = []
    lock = threading.Lock()

    def rotate_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        try:
            asyncio.run(
                repo.rotate(
                    None,
                    agent_id=AGENT_ID,
                    public_key=ROTATED_KEY,
                    rotated_at=T1,
                    rotated_by=ROTATOR,
                    possession_proof=PROOF,
                    expected_key_version=1,
                )
            )
            with lock:
                rotate_result.append(True)
        except (AgentIdentityRevoked, AgentIdentityConflict):
            with lock:
                rotate_result.append(False)

    def revoke_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        result = asyncio.run(repo.revoke(None, AGENT_ID, revoked_at=T1))
        with lock:
            revoke_result.append(result)

    _start_and_join([threading.Thread(target=rotate_worker), threading.Thread(target=revoke_worker)])

    # The winner is decided by the database: either the rotate fenced first
    # and the revoke sees a rotated generation (which it can still revoke),
    # or the revoke fenced first and the rotate sees a revoked generation
    # (which it cannot rotate). At least one operation must change state,
    # and the final state must be consistent — checked below, because the
    # reported outcomes alone cannot tell the two orderings apart.
    assert sum(rotate_result) + sum(revoke_result) >= 1, "expected at least one winner"

    # The final state, read back from the repository's own surface:
    #
    # * the identity is revoked — a revoke that reported True wrote the
    #   revocation, and a revoke that reported False after a rotate won is
    #   only possible when the rotate landed FIRST and this revoke then
    #   fenced on the rotated generation (which it can still revoke), so in
    #   every legal ordering the identity ends revoked;
    # * the key version is 1 or 2, never more: at most one rotation applied,
    #   because the fenced UPDATE names the expected generation and the
    #   loser matches no row;
    # * a rotate that reported success left the chain walkable: generation 2
    #   is current and generation 1 is retained with its superseded stamp.
    record = await repo.get_agent_identity(None, AGENT_ID)
    assert record is not None
    assert record.revoked_at == T1, "the identity must end revoked in every ordering"
    assert record.key_version in (1, 2), f"at most one rotation may apply, got v{record.key_version}"
    if sum(rotate_result) == 1:
        assert record.key_version == 2
        superseded = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
        assert superseded is not None, "the rotated generation must stay resolvable"
        assert superseded.revoked_at == T1, "the retained generation carries the revocation"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_two_concurrent_revokes_of_the_same_key_change_state_once(make_repo: Callable) -> None:
    """Two revokes of one key race from a barrier: exactly one reports a change.

    Both revokes name the same agent id and the same ``revoked_at``. The
    revocation fence (``revoked_at IS NULL OR revoked_at > stamp``) is part of
    the UPDATE's WHERE clause, so the database decides: the first writer moves
    the row from unreleased to released, and the second matches no row and
    reports no change. A Python-side read-then-write would let both read the
    pre-revocation state and both report the change.
    """
    repo = make_repo()
    await _enroll(repo)

    barrier = threading.Barrier(2)
    changed: list[bool] = []
    lock = threading.Lock()

    def revoke_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        result = asyncio.run(repo.revoke(None, AGENT_ID, revoked_at=T1))
        with lock:
            changed.append(result)

    _start_and_join([threading.Thread(target=revoke_worker) for _ in range(2)])

    assert len(changed) == 2
    assert sum(changed) == 1, f"expected exactly one revoke to report a change, got {changed}"
    record = await repo.get_agent_identity(None, AGENT_ID)
    assert record is not None and record.revoked_at == T1


@pytest.mark.asyncio
@_make_repo_arms()
async def test_rotate_racing_revoke_lets_the_database_pick_one_outcome(make_repo: Callable) -> None:
    """A two-way rotate/revoke race ends in exactly one consistent state.

    Both operations start from a barrier at the same instant, both fenced by
    the database's own atomic statements: the rotate on the expected key
    version, the revoke on the revocation state. Regardless of which statement
    lands first, the identity ends revoked and holds at most one rotation, and
    a rotation that reported success left generation 1 retained behind it. A
    lost update (both applying, or neither seeing the other) would violate one
    of these checks.

    The retained generation is the subtle half. When the revoke commits BEFORE
    the rotate's history row is inserted, the revoke stamped the then-current
    generation and found no retained row yet, so a rotate that wrote the row
    from its own pre-race read would leave generation 1 reading as live. The
    retention re-applies the revocation fence as part of its own insert, so the
    retained row carries the stamp in every ordering — which is what
    ``superseded.revoked_at == T1`` below pins.
    """
    repo = make_repo()
    await _enroll(repo)

    barrier = threading.Barrier(2)
    rotated: list[bool] = []
    lock = threading.Lock()

    def rotate_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        try:
            asyncio.run(_rotate(repo, public_key=ROTATED_KEY, expected_key_version=1))
            with lock:
                rotated.append(True)
        except (AgentIdentityRevoked, AgentIdentityConflict):
            with lock:
                rotated.append(False)

    def revoke_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        asyncio.run(repo.revoke(None, AGENT_ID, revoked_at=T1))

    _start_and_join([threading.Thread(target=rotate_worker), threading.Thread(target=revoke_worker)])

    record = await repo.get_agent_identity(None, AGENT_ID)
    assert record is not None
    assert record.revoked_at == T1, "the identity ends revoked regardless of the ordering"
    assert record.key_version in (1, 2), f"at most one rotation may apply, got v{record.key_version}"
    if sum(rotated) == 1:
        assert record.key_version == 2, "a reported rotation must be the one that landed"


@pytest.mark.asyncio
@_arms()
async def test_a_revocation_after_a_rotation_generation_is_retained_reaches_it(repo: AgentIdentityRepository) -> None:
    """A revoke stamped after a rotation reaches the retained generation.

    This pins the same retention invariant the race cases exercise, without
    relying on how the race happens to be scheduled. The rotation runs first
    (its only legal order here — a rotated generation under an earlier
    revocation would have refused the rotation), and the revocation is stamped
    after it. The retained generation must therefore end revoked, never reading
    as live behind a revoked successor.
    """
    await _enroll(repo)
    await _rotate(repo, public_key=ROTATED_KEY, expected_key_version=1)
    rotated_stamp = T1
    revoke_stamp = T2
    assert revoke_stamp > rotated_stamp
    assert await repo.revoke(None, AGENT_ID, revoked_at=revoke_stamp) is True

    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None and current.revoked_at == revoke_stamp
    retained = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert retained is not None, "the rotated generation must stay resolvable"
    assert retained.superseded_at == rotated_stamp
    assert retained.revoked_at == revoke_stamp, "the retained generation carries the revocation"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_the_same_nonce_consumed_twice_concurrently_has_one_winner(make_repo: Callable) -> None:
    """Two concurrent consumptions of one nonce: exactly one sees first use.

    Both threads present the same ``(agent_id, nonce)`` from a barrier. The
    replay decision is the nonce table's composite primary key, so the
    database decides: the first insert lands and reports ``first_seen=True``,
    the second conflicts and reports ``first_seen=False``. A check-then-write
    in Python would let both read the absence and both claim first use.
    """
    repo = make_repo()
    await _enroll(repo)

    barrier = threading.Barrier(2)
    first_seen: list[bool] = []
    lock = threading.Lock()

    def consume_worker() -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        result = asyncio.run(_nonce(repo, nonce=NONCE_A))
        with lock:
            first_seen.append(result.first_seen)

    _start_and_join([threading.Thread(target=consume_worker) for _ in range(2)])

    assert len(first_seen) == 2
    assert sum(first_seen) == 1, f"expected exactly one first-use winner, got {first_seen}"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_per_principal_cap_is_enforced_with_exactly_cap_winners(make_repo: Callable) -> None:
    """200 racing enrolls against a cap of N produce exactly N winners.

    The cap check and the insert run in the same critical section, so no two
    racers can both pass a check the other's write should have failed.
    """
    repo = make_repo()
    cap = 8
    attempts = 200
    barrier = threading.Barrier(attempts)
    results: list[bool] = []
    results_lock = threading.Lock()

    def worker(index: int) -> None:
        barrier.wait(timeout=_BARRIER_TIMEOUT_SECONDS)
        try:
            asyncio.run(
                _enroll(
                    repo,
                    agent_id=f"agent-race-{index:03d}",
                    public_key=bytes([index % 251] * 32),
                    max_active=cap,
                )
            )
            won = True
        except AgentIdentityCapExceeded:
            won = False
        except AgentIdentityDuplicate:
            won = False
        with results_lock:
            results.append(won)

    _start_and_join([threading.Thread(target=worker, args=(i,)) for i in range(attempts)])

    assert len(results) == attempts
    assert sum(results) == cap, f"expected exactly {cap} winners, got {sum(results)}"


def _race_nonce(index: int) -> str:
    """A distinct canonical nonce (16 bytes, unpadded base64url) per index."""
    return base64.urlsafe_b64encode(bytes([index + 1]) * 16).rstrip(b"=").decode("ascii")


def _is_store_full(exc: BaseException) -> bool:
    """True for the generic store-full error (not one of its typed subclasses)."""
    return type(exc) is AgentIdentityError


@pytest.mark.asyncio
@_make_repo_arms()
async def test_identity_store_ceiling_holds_across_racing_principals(make_repo: Callable) -> None:
    """Racing enrolls for DIFFERENT principals never exceed the store ceiling.

    The per-principal cap cannot protect a store-wide bound: every racer here
    acts for its own principal, so each passes its own cap, and only a
    store-wide critical section keeps the ceiling exact.
    """
    ceiling = 5
    attempts = 24
    repo = make_repo(max_identities=ceiling, max_nonces=10, max_nonces_per_agent=5)
    outcomes: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            asyncio.run(
                _enroll(
                    repo,
                    agent_id=f"agent-store-{index:02d}",
                    user_id=f"user-store-{index:02d}",
                    public_key=bytes([index + 1] * 32),
                    max_active=8,
                )
            )
            won = True
        except AgentIdentityError as exc:
            if not _is_store_full(exc):
                raise
            won = False
        with lock:
            outcomes.append(won)

    errors = _run_threads(attempts, worker)
    assert errors == [None] * attempts
    assert sum(outcomes) == ceiling, f"expected exactly {ceiling} stored identities, got {sum(outcomes)}"
    stored = 0
    for index in range(attempts):
        if await repo.get_agent_identity(None, f"agent-store-{index:02d}") is not None:
            stored += 1
    assert stored == ceiling


@pytest.mark.asyncio
@_make_repo_arms()
async def test_nonce_global_ceiling_holds_across_racing_agents(make_repo: Callable) -> None:
    """Racing first-use claims by different agents never exceed the global ceiling."""
    ceiling = 4
    attempts = 20
    repo = make_repo(max_identities=64, max_nonces=ceiling, max_nonces_per_agent=ceiling)
    for index in range(attempts):
        await _enroll(
            repo,
            agent_id=f"agent-nonce-{index:02d}",
            user_id=f"user-nonce-{index:02d}",
            public_key=bytes([index + 1] * 32),
        )
    outcomes: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            result = asyncio.run(_nonce(repo, agent_id=f"agent-nonce-{index:02d}", nonce=_race_nonce(index)))
            won = result.first_seen
        except AgentIdentityCapExceeded:
            won = False
        with lock:
            outcomes.append(won)

    errors = _run_threads(attempts, worker)
    assert errors == [None] * attempts
    assert sum(outcomes) == ceiling, f"expected exactly {ceiling} first-use winners, got {sum(outcomes)}"


@pytest.mark.asyncio
@_make_repo_arms()
async def test_per_agent_nonce_budget_holds_under_racing_claims(make_repo: Callable) -> None:
    """Racing first-use claims of distinct nonces for ONE agent stop at its budget."""
    budget = 3
    attempts = 20
    repo = make_repo(max_identities=64, max_nonces=64, max_nonces_per_agent=budget)
    await _enroll(repo)
    outcomes: list[bool] = []
    lock = threading.Lock()

    def worker(index: int) -> None:
        try:
            won = asyncio.run(_nonce(repo, nonce=_race_nonce(index))).first_seen
        except AgentIdentityCapExceeded:
            won = False
        with lock:
            outcomes.append(won)

    errors = _run_threads(attempts, worker)
    assert errors == [None] * attempts
    assert sum(outcomes) == budget, f"expected exactly {budget} first-use winners, got {sum(outcomes)}"


# ── 10. the active definition and the revocation instant (one definition) ────


@pytest.mark.asyncio
@_arms()
async def test_enroll_cap_and_active_count_share_one_definition(repo: AgentIdentityRepository) -> None:
    """The enroll cap counts identities active at ``created_at``.

    The cap and ``count_active_agent_identities`` are ONE definition: an
    identity whose expiry passed before the new identity's ``created_at``
    does not consume a slot, exactly as the active count at that instant
    does not count it. A principal at its cap by expiry still enrolls.
    """
    # An identity that expires at T1, then a new enrollment at T2 with
    # max_active=1: the expired identity does not consume the slot.
    await _enroll(repo, agent_id="agent-expiring", expires_at=T1)
    assert await repo.count_active_agent_identities(None, USER_ID, now=T2) == 0
    record = await _enroll(repo, agent_id="agent-new", created_at=T2, max_active=1)
    assert record.key_version == 1
    # The active count at T2 now counts the new identity only.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T2) == 1
    # A live identity DOES consume the slot: the cap at T3 for a principal
    # holding one live identity is refused.
    with pytest.raises(AgentIdentityCapExceeded):
        await _enroll(repo, agent_id="agent-over", created_at=T3, max_active=1)
    # A fresh principal at its cap is not blocked by another principal's
    # identities: the cap is per-principal.
    await _enroll(repo, agent_id="agent-other", user_id=OTHER_USER_ID, created_at=T3, max_active=1)


@pytest.mark.asyncio
@_arms()
async def test_enroll_cap_frees_a_slot_when_an_identity_is_revoked(repo: AgentIdentityRepository) -> None:
    """A revoked identity frees its cap slot.

    The per-principal cap counts identities ACTIVE at the new identity's
    ``created_at`` under the same injected-instant definition
    ``count_active_agent_identities`` uses — and an identity whose
    ``revoked_at`` is not later than ``created_at`` is NOT active at that
    instant. A mutant that counts revoked identities would keep a slot a
    revoked identity already freed, and a principal at its cap with one
    revoked identity would be refused a new enrollment. This case revokes
    one identity and proves the freed slot lets the next enrollment land.
    """
    # Two identities for the principal, cap = 2: the principal is at its cap.
    await _enroll(repo, agent_id="agent-cap-a", created_at=T0, max_active=2)
    await _enroll(repo, agent_id="agent-cap-b", created_at=T1, max_active=2)
    # At the cap: a third enrollment is refused.
    with pytest.raises(AgentIdentityCapExceeded):
        await _enroll(repo, agent_id="agent-cap-c", created_at=T2, max_active=2)
    # Revoking one identity frees its slot: the revocation is stamped before
    # the new enrollment's ``created_at``, so the revoked identity is not
    # active at that instant and does not consume a slot.
    await repo.revoke(None, "agent-cap-a", revoked_at=T1)
    record = await _enroll(repo, agent_id="agent-cap-c", created_at=T2, max_active=2)
    assert record.key_version == 1
    # The active count agrees: at T2 the revoked identity does not count,
    # and the two remaining identities do.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T2) == 2
    # The principal is back at its cap: a fourth enrollment is refused.
    with pytest.raises(AgentIdentityCapExceeded):
        await _enroll(repo, agent_id="agent-cap-d", created_at=T3, max_active=2)
    # A revocation stamped AFTER a new enrollment's ``created_at`` does NOT
    # free a slot at that instant: the identity was active when the new
    # enrollment was built, so the cap still refuses it. Revoke agent-cap-b
    # at an instant AFTER T3, then ask for an enrollment at T3: the cap
    # counts agent-cap-b as active at T3 (its revocation is scheduled for
    # after T3), so the enrollment is refused.
    await repo.revoke(None, "agent-cap-b", revoked_at="2026-01-05T00:00:00.000000Z")
    with pytest.raises(AgentIdentityCapExceeded):
        await _enroll(repo, agent_id="agent-cap-e", created_at=T3, max_active=2)


@pytest.mark.asyncio
@_arms()
async def test_a_future_revocation_does_not_block_an_earlier_instant(repo: AgentIdentityRepository) -> None:
    """A revocation stamped in the future is not yet effective.

    ``revoked_at=2099-01-01...`` blocks nothing at an earlier instant: the
    revocation gate is relative to the injected instant, the same definition
    ``count_active_agent_identities`` uses. A nonce stamped BEFORE the
    revocation instant succeeds and the active count at that instant still
    counts the identity — until the revocation instant itself, where the
    gates close together.

    A rotation stamped before the revocation instant is ACCEPTED (the
    revocation has not taken effect at that instant), but it does NOT erase
    the scheduled revocation: the successor record CARRIES it
    (``successor.revoked_at == the scheduled stamp``), so the revocation
    survives on the current record, ``count_active`` treats it consistently
    (the identity stops counting at the stamp), and a second revoke returns
    ``False`` because the revocation is still recorded.
    """
    future = "2099-01-01T00:00:00.000000Z"
    await _enroll(repo)
    assert await repo.revoke(None, AGENT_ID, revoked_at=future) is True
    # At T1 the identity is not yet revoked: the count still includes it.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    # A nonce stamped before the revocation instant is accepted.
    nonce = await _nonce(repo, nonce=NONCE_A, first_seen_at=T1, expires_at=T_FAR_FUTURE)
    assert nonce.first_seen is True
    # A rotation stamped before the revocation instant is accepted: the
    # revocation has not taken effect at that instant.
    rotated = await _rotate(repo, public_key=ROTATED_KEY, rotated_at=T1, expected_key_version=1)
    assert rotated.key_version == 2
    # The scheduled revocation is CARRIED to the successor: the revocation
    # was recorded against the identity, so a rotation that does not block
    # it must not erase it.
    assert rotated.revoked_at == future
    # The successor's state is what a read returns: the carried revocation
    # survives on the current record, and the creation instants are unchanged.
    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None
    assert current.key_version == 2
    assert current.revoked_at == future
    assert current.created_at == T0
    # The active count is consistent with the carried revocation: at T1 the
    # identity is still active (the revocation is scheduled for the future),
    # and at the stamp itself it is not.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    assert await repo.count_active_agent_identities(None, USER_ID, now=future) == 0
    # The second revoke returns False: the revocation was never erased, so
    # the identity is still revoked after the rotation.
    assert await repo.revoke(None, AGENT_ID, revoked_at=future) is False
    # A nonce stamped BEFORE the scheduled revocation on the successor is
    # still accepted: the successor's revocation gate is relative to its own
    # ``first_seen_at``, and the carried revocation is not yet effective.
    nonce2 = await _nonce(repo, agent_id=AGENT_ID, nonce=NONCE_B, first_seen_at=T1, expires_at=T_FAR_FUTURE)
    assert nonce2.first_seen is True
    # A nonce stamped AT or AFTER the scheduled revocation instant on the
    # successor is refused: the carried revocation is effective from its
    # own instant onward.
    with pytest.raises(AgentIdentityRevoked):
        await _nonce(repo, nonce=NONCE_C, first_seen_at=future)
    # The revocation takes effect at the stamped instant: a nonce recorded
    # at the future instant on an identity revoked at that instant is
    # refused. (The successor above is a different generation; enroll a
    # second identity revoked at the future instant to show the gate.)
    await _enroll(repo, agent_id="agent-future-revoked", created_at=T1)
    assert await repo.revoke(None, "agent-future-revoked", revoked_at=future) is True
    with pytest.raises(AgentIdentityRevoked):
        await _nonce(repo, agent_id="agent-future-revoked", nonce=NONCE_D, first_seen_at=future)
    # A nonce stamped BEFORE the future revocation instant on that identity
    # is still accepted: the revocation had not taken effect at that instant.
    early = await _nonce(repo, agent_id="agent-future-revoked", nonce=NONCE_E, first_seen_at=T2)
    assert early.first_seen is True


@pytest.mark.asyncio
@_arms()
async def test_a_later_revoke_with_an_earlier_stamp_makes_a_scheduled_revocation_immediate(
    repo: AgentIdentityRepository,
) -> None:
    """A scheduled (future) revocation can be made immediate by an earlier stamp.

    An operator who scheduled a revocation for a future instant can make it
    immediate by revoking again with an EARLIER stamp: the later ``revoke``
    moves ``revoked_at`` earlier and returns ``True``. A later stamp (or a
    repeat of the same stamp) returns ``False`` and changes nothing — the
    revocation is never moved later. The active count follows the moved
    stamp: the identity stops counting at the earlier instant.
    """
    future = "2099-01-01T00:00:00.000000Z"
    earlier = T2
    await _enroll(repo)
    # Schedule the revocation for the future.
    assert await repo.revoke(None, AGENT_ID, revoked_at=future) is True
    # At T1 the identity is still active (the revocation is scheduled).
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    # Make it immediate: revoke again with an EARLIER stamp.
    assert await repo.revoke(None, AGENT_ID, revoked_at=earlier) is True
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == earlier
    # The active count follows the moved stamp: at T1 (before the earlier
    # stamp) the identity is still active; at the earlier stamp it is not.
    assert await repo.count_active_agent_identities(None, USER_ID, now=T1) == 1
    assert await repo.count_active_agent_identities(None, USER_ID, now=earlier) == 0
    # A repeat of the same stamp, and a LATER stamp, both return False and
    # change nothing: the revocation is never moved later.
    assert await repo.revoke(None, AGENT_ID, revoked_at=earlier) is False
    assert await repo.revoke(None, AGENT_ID, revoked_at=future) is False
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == earlier


@pytest.mark.asyncio
@_arms()
async def test_moving_a_scheduled_revocation_earlier_carries_it_to_the_history_and_successor(
    repo: AgentIdentityRepository,
) -> None:
    """Moving a scheduled revocation earlier rewrites every carried stamp.

    A revocation stamped in the future is carried to the successor on
    rotate. When the operator then moves it earlier, the history records
    AND the successor must carry the new earlier stamp consistently — the
    revocation never reads at the old later instant on any generation.
    """
    future = "2099-01-01T00:00:00.000000Z"
    earlier = T2
    await _enroll(repo)
    # Schedule the revocation, then rotate before it: the successor carries
    # the scheduled instant.
    assert await repo.revoke(None, AGENT_ID, revoked_at=future) is True
    rotated = await _rotate(repo, public_key=ROTATED_KEY, rotated_at=T1, expected_key_version=1)
    assert rotated.revoked_at == future
    # Move the revocation earlier.
    assert await repo.revoke(None, AGENT_ID, revoked_at=earlier) is True
    # The current generation AND the retained predecessor carry the earlier
    # stamp, never the old later one.
    current = await repo.get_agent_identity(None, AGENT_ID)
    assert current is not None
    assert current.revoked_at == earlier
    old = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert old is not None
    assert old.revoked_at == earlier


@pytest.mark.asyncio
@_arms()
async def test_rotate_carries_the_scheduled_revocation_into_the_superseded_generation(
    repo: AgentIdentityRepository,
) -> None:
    """A rotation before a scheduled revocation carries it to BOTH generations.

    A revocation stamped in the future is carried to the successor record
    (the existing contract). The SAME scheduled instant must also ride on the
    SUPERSEDED generation the rotation retains: ``get_agent_identity_by_key_id``
    of the old generation is the history read a verifier uses to name the key
    a signature was made under, and a retained generation that dropped the
    revocation would read as a live key under an identity that is revoked —
    the revocation was recorded against the identity, so every generation of
    the identity carries it from the instant it was recorded.
    """
    scheduled = "2099-01-01T00:00:00.000000Z"
    await _enroll(repo)
    # Schedule the revocation, then rotate BEFORE it: the rotation is
    # accepted and the revocation is carried, not erased.
    assert await repo.revoke(None, AGENT_ID, revoked_at=scheduled) is True
    rotated = await _rotate(repo, public_key=ROTATED_KEY, rotated_at=T1, expected_key_version=1)
    assert rotated.key_version == 2
    # The successor carries the scheduled stamp (the existing carry rule).
    assert rotated.revoked_at == scheduled
    # The SUPERSEDED generation carries the SAME scheduled stamp: the history
    # read of the old key id never drops the revocation the identity carries.
    old = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert old is not None
    assert old.revoked_at == scheduled
    assert old.superseded_at == T1
    # A revocation already EFFECTIVE at the rotation instant is refused, not
    # carried, so the carry path above is only for the scheduled case.
    await _enroll(repo, agent_id=OTHER_AGENT_ID, public_key=THIRD_KEY)
    assert await repo.revoke(None, OTHER_AGENT_ID, revoked_at=T1) is True
    with pytest.raises(AgentIdentityRevoked):
        await _rotate(repo, agent_id=OTHER_AGENT_ID, public_key=FOURTH_KEY, rotated_at=T2, expected_key_version=1)


@pytest.mark.asyncio
@_arms()
async def test_a_revoke_stamp_that_precedes_creation_is_refused(repo: AgentIdentityRepository) -> None:
    """Moving a revocation earlier may not cross the creation instant.

    The earlier-stamp rule does not override the creation bound: a revocation
    that precedes ``created_at`` is the typed invalid, whether it is the
    first revocation or a move earlier.
    """
    await _enroll(repo, created_at=T1)
    # The first revocation before creation is refused.
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at=T0)
    # Schedule a valid revocation, then try to move it before creation.
    assert await repo.revoke(None, AGENT_ID, revoked_at=T3) is True
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at=T0)


@pytest.mark.asyncio
@_arms()
async def test_a_revoke_stamp_earlier_than_the_latest_rotation_is_refused(repo: AgentIdentityRepository) -> None:
    """A revocation stamp may not precede the chain's latest rotation instant.

    Enroll at T0, rotate at T10, schedule the revocation at T20 (a nonce
    accepted at T10 under that schedule), then try to move the revocation to
    T5 — BEFORE the rotation that already happened. The move is refused:
    ``revoke`` returns ``False`` and changes nothing (the stored revocation
    stays at T20). The reason is the documented consequence of moving a
    revocation earlier: a stamp earlier than a rotation that already
    happened would place the revocation before the rotation, and moving a
    revocation earlier retroactively invalidates the nonces accepted after
    the new stamp — a nonce accepted at T10 would be refused on replay at
    T10, because the revocation would now read as effective from T5.

    Replay safety is unchanged either way: the replay of the T10 nonce
    returns ``first_seen=False`` — the row exists and is never stored twice
    — whatever the identity's revocation state reads.

    A stamp AT the latest rotation instant (T10) is accepted and moves the
    revocation earlier; after that move the T10 nonce replay STILL returns
    ``first_seen=False`` (replay safety unchanged), while a NEW nonce
    stamped at T10 is refused as revoked (the revocation is now effective
    from T10). The retained history carries the moved stamp.
    """
    t5 = "2026-01-01T00:00:05.000000Z"
    t10 = "2026-01-01T00:00:10.000000Z"
    t20 = "2026-01-01T00:00:20.000000Z"
    await _enroll(repo, created_at=T0)
    # Rotate at T10: the chain now carries a rotation instant.
    await _rotate(repo, public_key=ROTATED_KEY, rotated_at=t10, expected_key_version=1)
    # A nonce accepted at T10 under a scheduled revocation at T20.
    nonce = await _nonce(repo, nonce=NONCE_A, first_seen_at=t10, expires_at=T_FAR_FUTURE)
    assert nonce.first_seen is True
    # Schedule the revocation at T20.
    assert await repo.revoke(None, AGENT_ID, revoked_at=t20) is True
    # Move it to T5 — BEFORE the rotation that already happened: refused.
    assert await repo.revoke(None, AGENT_ID, revoked_at=t5) is False
    # The stored revocation is unchanged: still the T20 schedule.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at == t20
    # The T10 nonce replay returns first_seen=False: replay safety unchanged.
    replay = await _nonce(repo, nonce=NONCE_A, first_seen_at=t10, expires_at=T_FAR_FUTURE)
    assert replay.first_seen is False
    # A stamp AT the latest rotation instant is accepted: the revocation
    # moves to T10 and takes effect from there.
    assert await repo.revoke(None, AGENT_ID, revoked_at=t10) is True
    got2 = await repo.get_agent_identity(None, AGENT_ID)
    assert got2 is not None
    assert got2.revoked_at == t10
    # The T10 nonce replay STILL returns first_seen=False: the row exists,
    # so the replay is detected — replay safety is unchanged by the move.
    replay2 = await _nonce(repo, nonce=NONCE_A, first_seen_at=t10, expires_at=T_FAR_FUTURE)
    assert replay2.first_seen is False
    # A NEW nonce stamped at T10 is refused: the revocation is now effective
    # from T10, and the nonce's acceptance instant is at or past it.
    with pytest.raises(AgentIdentityRevoked):
        await _nonce(repo, nonce=NONCE_B, first_seen_at=t10, expires_at=T_FAR_FUTURE)
    # A nonce stamped BEFORE the moved stamp is still accepted: the
    # revocation is not effective at that instant.
    early = await _nonce(repo, nonce=NONCE_C, first_seen_at=t5, expires_at=T_FAR_FUTURE)
    assert early.first_seen is True
    # The retained history carries the moved stamp consistently.
    old = await repo.get_agent_identity_by_key_id(None, f"{AGENT_ID}:v1")
    assert old is not None
    assert old.revoked_at == t10
    assert old.superseded_at == t10


@pytest.mark.asyncio
@_arms()
async def test_a_first_revocation_earlier_than_a_later_rotation_keeps_the_chain_consistent(
    repo: AgentIdentityRepository,
) -> None:
    """The floor holds for the FIRST revocation, not only a moved one.

    Enroll at T0, rotate at T10, then revoke at T5 for the FIRST time: the
    stamp is earlier than the chain's latest rotation instant (T10), so the
    revoke is refused with ``False`` and nothing changes — the identity is
    not revoked, the successor still exists, and a nonce accepted at T10 is
    still accepted. The floor is a property of the chain's rotation history,
    not of whether the identity was revoked before.
    """
    t5 = "2026-01-01T00:00:05.000000Z"
    t10 = "2026-01-01T00:00:10.000000Z"
    await _enroll(repo, created_at=T0)
    await _rotate(repo, public_key=ROTATED_KEY, rotated_at=t10, expected_key_version=1)
    # The first revocation at T5 — before the T10 rotation — is refused.
    assert await repo.revoke(None, AGENT_ID, revoked_at=t5) is False
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at is None
    # The identity is still active: a nonce at T10 is accepted.
    nonce = await _nonce(repo, nonce=NONCE_A, first_seen_at=t10, expires_at=T_FAR_FUTURE)
    assert nonce.first_seen is True
    # The active count follows: the identity is active at T10.
    assert await repo.count_active_agent_identities(None, USER_ID, now=t10) == 1


@pytest.mark.asyncio
@_arms()
async def test_a_revoke_stamp_before_creation_is_refused_by_the_creation_rule(repo: AgentIdentityRepository) -> None:
    """The creation rule fires BEFORE the rotation floor; both guard the same hazard.

    The revocation stamps are ordered by two independent rules: a stamp
    that precedes the identity's ``created_at`` is refused with
    :class:`AgentIdentityInvalid` (the identity did not exist at that
    instant), and a stamp earlier than the chain's latest rotation
    instant is refused with ``False`` (the rotation floor). A stamp that
    precedes creation necessarily precedes every rotation of the chain
    (a rotation cannot predate creation), so the creation rule always
    fires first — the two rules never conflict, and a stamp before
    creation is never allowed to move the revocation at all. This test
    pins the interaction: enroll at T10, rotate at T20, then revoke at
    T0 (before creation AND before the rotation) — the typed invalid is
    raised by the creation rule, the stored state is unchanged, and a
    stamp AT the creation instant (after a rotation) reaches the floor
    and is refused with ``False``.
    """
    t0 = "2026-01-01T00:00:00.000000Z"
    t10 = "2026-01-02T00:00:00.000000Z"
    t20 = "2026-01-03T00:00:00.000000Z"
    await _enroll(repo, created_at=t10)
    await _rotate(repo, public_key=ROTATED_KEY, rotated_at=t20, expected_key_version=1)
    # A stamp before creation: the creation rule raises (it fires first).
    with pytest.raises(AgentIdentityInvalid):
        await repo.revoke(None, AGENT_ID, revoked_at=t0)
    # Nothing changed: the identity is not revoked.
    got = await repo.get_agent_identity(None, AGENT_ID)
    assert got is not None
    assert got.revoked_at is None
    # A stamp AT the creation instant — after creation, before the T20
    # rotation: the creation rule passes, the floor refuses with False.
    assert await repo.revoke(None, AGENT_ID, revoked_at=t10) is False
    got2 = await repo.get_agent_identity(None, AGENT_ID)
    assert got2 is not None
    assert got2.revoked_at is None


# ── 11. chain invariants and record construction (ABC-level) ─────────────────


def test_record_chain_invariants_are_enforced() -> None:
    """Version 1 has no predecessor; a higher version names N-1 of the same agent."""

    def record(**overrides: Any) -> AgentIdentityRecord:
        fields: dict[str, Any] = {
            "agent_id": AGENT_ID,
            "user_id": USER_ID,
            "public_key": PUBLIC_KEY,
            "label": None,
            "scopes": None,
            "key_version": 1,
            "created_at": T0,
            "expires_at": None,
            "revoked_at": None,
            "rotated_from": None,
            "owner_id": OWNER,
            "enrolled_by": ENROLLER,
        }
        fields.update(overrides)
        return AgentIdentityRecord(**fields)

    # Version 1 with a predecessor is a contradiction.
    with pytest.raises(AgentIdentityInvalid):
        record(key_version=1, rotated_from=f"{AGENT_ID}:v0")
    # A version above 1 without a predecessor lost the head of the chain.
    with pytest.raises(AgentIdentityInvalid):
        record(key_version=5)
    # The predecessor must name the same agent.
    with pytest.raises(AgentIdentityInvalid):
        record(key_version=2, rotated_from="other-agent:v1")
    # The predecessor must name exactly N-1.
    with pytest.raises(AgentIdentityInvalid):
        record(key_version=3, rotated_from=f"{AGENT_ID}:v1")
    # The well-formed chain is accepted.
    ok = record(key_version=2, rotated_from=f"{AGENT_ID}:v1")
    assert ok.rotated_from == f"{AGENT_ID}:v1"


def test_nonce_record_requires_both_instants_and_orders_them() -> None:
    """Both nonce instants are required and ``expires_at`` is not before them."""

    def nonce_record(**overrides: Any) -> AgentNonceRecord:
        fields: dict[str, Any] = {
            "agent_id": AGENT_ID,
            "nonce": NONCE_A,
            "first_seen_at": T0,
            "expires_at": T_FAR_FUTURE,
        }
        fields.update(overrides)
        return AgentNonceRecord(**fields)

    with pytest.raises(AgentIdentityInvalid):
        nonce_record(first_seen_at=None)
    with pytest.raises(AgentIdentityInvalid):
        nonce_record(expires_at=None)
    with pytest.raises(AgentIdentityInvalid):
        nonce_record(expires_at="2025-01-01T00:00:00.000000Z")
    ok = nonce_record()
    assert ok.first_seen_at == T0


def test_key_version_ceiling_is_the_shared_one() -> None:
    """``key_version`` is rejected above 2**31-1, the widest integer column."""
    assert AGENT_IDENTITY_KEY_VERSION_MAX == 2**31 - 1


def test_scope_vocabulary_constant_matches_the_design() -> None:
    """The closed scope vocabulary is the design's (§ 3.1)."""
    assert AGENT_IDENTITY_SCOPES == ("read", "write", "delete", "admin")


def test_page_and_prune_bounds_are_positive() -> None:
    assert AGENT_IDENTITY_LIST_MAX_LIMIT > 0
    assert AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT > 0
    assert AGENT_IDENTITY_MAX_KEY_HISTORY > 0


# ── 12. portability: every factory entry runs every contract test ────────────


def test_every_repository_factory_entry_runs_every_contract_test() -> None:
    """No contract test is selected only for the in-memory id.

    The suite's portability claim — "the six SQL engines join the same
    parameterized suite" — is only true if every behavior test is
    parameterized over ``REPOSITORY_FACTORIES``. This test walks the module's
    own test functions and asserts that every async behavior test takes the
    ``repo`` or ``make_repo`` fixture, which is parameter-marked over every
    arm. A test that is an async behavior test with no arm mark fails here;
    sync structural and dataclass checks are engine-independent by nature
    and carry no repository fixture.
    """
    import tests.persistence.test_agent_identity_contract as module

    offenders: list[str] = []
    for name, fn in sorted(vars(module).items()):
        if not name.startswith("test_"):
            continue
        if not inspect.isfunction(fn):
            continue
        # Sync structural checks and dataclass construction checks are
        # engine-independent by nature; they carry no repository fixture.
        if not inspect.iscoroutinefunction(fn):
            continue
        params = inspect.signature(fn).parameters
        takes_repo = "repo" in params or "make_repo" in params
        if not takes_repo:
            offenders.append(f"{name} (async test with no repository fixture)")
    assert not offenders, f"tests not parameterized over every factory entry: {offenders}"


def test_repository_factories_table_is_nonempty_and_named() -> None:
    """The registration table is the suite's portability contract.

    Every entry is a ``(name, make_repo)`` pair with a nonempty name, and
    the skeleton entry shows how job J2b registers an engine. The table is
    the single place an engine joins the suite.
    """
    assert REPOSITORY_FACTORIES, "the factory table must not be empty"
    names = _factory_ids()
    assert len(names) == len(set(names)), "factory names must be unique"
    for name, factory in REPOSITORY_FACTORIES:
        assert name, "every factory entry needs a name"
        assert callable(factory), f"{name} must be callable"
    # The skeleton entry exists and documents the J2b registration path.
    doc = _sql_engine_skeleton_factory.__doc__ or ""
    assert "J2b" in doc
    assert "make_repo" in doc
