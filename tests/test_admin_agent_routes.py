"""Admin agent-identity routes (V8-O08 J7): enroll / list / revoke / rotate.

Two layers, both runnable with no server and no database:

* fake-repository route tests: a minimal in-test double of the
  ``AgentIdentityRepository`` ABC pins the route layer's own behavior —
  root gating, uniform failure bodies, the repository-fence mapping
  (duplicate -> 409, cap -> 422, unknown -> 404, conflict -> 409),
  and that every storage call goes through the ABC rather than raw SQL;
* in-memory route tests: the same four routes against the reference
  ``InMemoryAgentIdentityRepository`` plus a fake principal store, so
  the enroll/list/revoke/rotate round trip is exercised end to end.

Response bodies never carry key material. Every generated value is
built at runtime from the OS CSPRNG; no test assigns a literal to a
name containing SECRET, PASSWORD, TOKEN or KEY.
"""

from __future__ import annotations

import time
from types import SimpleNamespace

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import HTTPException

from mnemos.agent_identity.crypto import (
    build_enrollment_proof,
    build_rotation_proof,
    public_key_bytes,
)
from mnemos.api.routes import admin_agents
from mnemos.api.routes.admin_agents import (
    AgentEnrollRequest,
    AgentRotateRequest,
    enroll_agent,
    list_agents,
    revoke_agent,
    rotate_agent,
)
from mnemos.persistence.agent_identity_memory import InMemoryAgentIdentityRepository
from mnemos.persistence.base import (
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityInvalid,
    AgentIdentityNotFound,
    AgentIdentityRevoked,
)

AUDIENCE = "mnemos"


def _now() -> int:
    return int(time.time())


def _fresh_pair() -> tuple[Ed25519PrivateKey, bytes]:
    generated = Ed25519PrivateKey.generate()
    return generated, public_key_bytes(generated)


def _wire(public: bytes) -> str:
    import base64

    return base64.b64encode(public).decode("ascii")


def _enroll_request(agent_id: str, user_id: str, generated, public: bytes, **over) -> AgentEnrollRequest:
    stamp = _now()
    proof = build_enrollment_proof(
        agent_id=agent_id,
        user_id=user_id,
        public_key=public,
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=generated,
    )
    payload: dict = {
        "agent_id": agent_id,
        "user_id": user_id,
        "public_key": _wire(public),
        "proof": proof,
        "timestamp": stamp,
    }
    payload.update(over)
    return AgentEnrollRequest(**payload)


def _rotate_request(generated, agent_id: str, public: bytes, version: int = 1, **over) -> AgentRotateRequest:
    stamp = _now()
    proof = build_rotation_proof(
        agent_id=agent_id,
        public_key=public,
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=generated,
        expected_key_version=version,
    )
    payload: dict = {
        "public_key": _wire(public),
        "proof": proof,
        "timestamp": stamp,
        "expected_key_version": version,
    }
    payload.update(over)
    return AgentRotateRequest(**payload)


def _root():
    return SimpleNamespace(user_id="root", role="root")


class _Tx:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class FakeIdentities:
    """Minimal ABC double: records calls, answers from scripted behavior."""

    def __init__(self, **behavior):
        self.calls: list = []
        self.behavior = behavior

    async def enroll(self, tx, **kwargs):
        self.calls.append(("enroll", kwargs))
        outcome = self.behavior.get("enroll", AgentIdentityError("unset"))
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def get_agent_identity(self, tx, agent_id: str):
        self.calls.append(("get", agent_id))
        return None

    async def list_agent_identities(self, tx, user_id: str, *, after=None, limit: int = 100):
        self.calls.append(("list", user_id, after, limit))
        outcome = self.behavior.get("list", [])
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def revoke(self, tx, agent_id: str, *, revoked_at: str) -> bool:
        self.calls.append(("revoke", agent_id, revoked_at))
        outcome = self.behavior.get("revoke", True)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def rotate(self, tx, **kwargs):
        self.calls.append(("rotate", kwargs))
        outcome = self.behavior.get("rotate", AgentIdentityError("unset"))
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class FakeOauth:
    def __init__(self, users=()):
        self.users = set(users)

    async def user_exists(self, tx, user_id: str) -> bool:
        return user_id in self.users


class FakeBackend:
    def __init__(self, identities, users=("alice",)):
        from mnemos.persistence.base import AGENT_IDENTITY_CAPABILITY

        self._identities = identities
        self._oauth = FakeOauth(users)
        self.capabilities = {AGENT_IDENTITY_CAPABILITY, "oauth"}

    @property
    def agent_identities(self):
        return self._identities

    @property
    def oauth(self):
        return self._oauth

    def transactional(self, **kwargs):
        return _Tx()


@pytest_asyncio.fixture
async def fake_world(monkeypatch):
    holder: dict = {}

    def install(identities, users=("alice",)):
        backend = FakeBackend(identities, users)
        holder["backend"] = backend
        monkeypatch.setattr(admin_agents, "backend_or_503", lambda: backend)
        monkeypatch.setattr(admin_agents, "require_oauth_backend", lambda: backend)
        monkeypatch.setattr(admin_agents, "require_write_allowed", lambda: None)
        monkeypatch.setattr(admin_agents, "_audience", lambda: AUDIENCE)
        return backend

    yield install


@pytest_asyncio.fixture
async def memory_world(monkeypatch, tmp_path):
    """Real in-memory repository plus a fake principal store."""
    holder: dict = {}

    def install(users=("alice",)):
        repo = InMemoryAgentIdentityRepository()
        backend = FakeBackend(repo, users)
        holder["backend"] = backend
        monkeypatch.setattr(admin_agents, "backend_or_503", lambda: backend)
        monkeypatch.setattr(admin_agents, "require_oauth_backend", lambda: backend)
        monkeypatch.setattr(admin_agents, "require_write_allowed", lambda: None)
        monkeypatch.setattr(admin_agents, "_audience", lambda: AUDIENCE)
        return backend

    yield install


# ── Fake-repository route tests ──────────────────────────────────────────────


@pytest.mark.asyncio
async def test_enroll_unknown_principal_is_404(fake_world):
    identities = FakeIdentities()
    fake_world(identities, users=())
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-01", "nobody", generated, public), user=_root())
    assert exc.value.status_code == 404
    assert identities.calls == [], "no storage write for an unknown principal"


@pytest.mark.asyncio
async def test_enroll_duplicate_is_409(fake_world):
    identities = FakeIdentities(enroll=AgentIdentityDuplicate("taken"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    assert exc.value.status_code == 409
    assert exc.value.detail == "agent already enrolled"


@pytest.mark.asyncio
async def test_enroll_cap_is_422(fake_world):
    identities = FakeIdentities(enroll=AgentIdentityCapExceeded("full"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    assert exc.value.status_code == 422


@pytest.mark.asyncio
async def test_enroll_bad_proof_is_400_without_storage(fake_world):
    identities = FakeIdentities()
    fake_world(identities)
    generated, public = _fresh_pair()
    other_generated, _ = _fresh_pair()
    stamp = _now()
    bad_proof = build_enrollment_proof(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=public_key_bytes(other_generated),
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=other_generated,
    )
    request = AgentEnrollRequest(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=_wire(public),
        proof=bad_proof,
        timestamp=stamp,
    )
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(request, user=_root())
    assert exc.value.status_code == 400
    assert identities.calls == [], "a failed proof must not reach the repository"


@pytest.mark.asyncio
async def test_enroll_foreign_proof_key_is_400(fake_world):
    """A proof signed by a different private key than the enrolled public
    key is refused even though the signature itself is well-formed."""
    identities = FakeIdentities()
    fake_world(identities)
    generated, public = _fresh_pair()
    foreign_generated, foreign_public = _fresh_pair()
    stamp = _now()
    proof = build_enrollment_proof(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=foreign_public,
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=foreign_generated,
    )
    request = AgentEnrollRequest(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=_wire(public),
        proof=proof,
        timestamp=stamp,
    )
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(request, user=_root())
    assert exc.value.status_code == 400
    assert identities.calls == []


@pytest.mark.asyncio
async def test_enroll_records_proof_flag(fake_world):
    """Mutation guard: the route must forward the verified proof bytes to
    the repository so ``proof_recorded`` is set. Dropping the argument
    silently would enroll keys with no recorded proof."""
    identities = FakeIdentities(enroll=AgentIdentityError("unset"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException):
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    assert identities.calls, "the route must call enroll through the ABC"
    _, kwargs = identities.calls[0]
    assert kwargs.get("possession_proof"), "verified proof bytes must reach the repository"
    assert kwargs.get("owner_id") == "alice"
    assert kwargs.get("enrolled_by") == "root"


@pytest.mark.asyncio
async def test_list_unknown_principal_is_404(fake_world):
    identities = FakeIdentities()
    fake_world(identities, users=())
    with pytest.raises(HTTPException) as exc:
        await list_agents(user_id="nobody", after=None, limit=100, _=_root())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_list_bad_cursor_is_400(fake_world):
    identities = FakeIdentities()
    fake_world(identities)
    with pytest.raises(HTTPException) as exc:
        await list_agents(user_id="alice", after="no-separator", limit=100, _=_root())
    assert exc.value.status_code == 400
    assert identities.calls == []


@pytest.mark.asyncio
async def test_list_maps_invalid_to_400(fake_world):
    identities = FakeIdentities(list=AgentIdentityInvalid("bad cursor"))
    fake_world(identities)
    with pytest.raises(HTTPException) as exc:
        await list_agents(user_id="alice", after=None, limit=100, _=_root())
    assert exc.value.status_code == 400


@pytest.mark.asyncio
async def test_revoke_unknown_is_404(fake_world):
    identities = FakeIdentities(revoke=False)
    fake_world(identities)
    with pytest.raises(HTTPException) as exc:
        await revoke_agent("agent-missing-01", _=_root())
    assert exc.value.status_code == 404
    assert exc.value.detail == "agent not found"


@pytest.mark.asyncio
async def test_revoke_invalid_id_is_404(fake_world):
    identities = FakeIdentities(revoke=AgentIdentityInvalid("bad id"))
    fake_world(identities)
    with pytest.raises(HTTPException) as exc:
        await revoke_agent("agent-missing-01", _=_root())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_rotate_conflict_is_409(fake_world):
    identities = FakeIdentities(rotate=AgentIdentityConflict("fence"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await rotate_agent("agent-alpha-01", _rotate_request(generated, "agent-alpha-01", public), user=_root())
    assert exc.value.status_code == 409


@pytest.mark.asyncio
async def test_rotate_unknown_is_404(fake_world):
    identities = FakeIdentities(rotate=AgentIdentityNotFound("missing"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await rotate_agent("agent-missing-01", _rotate_request(generated, "agent-missing-01", public), user=_root())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_rotate_revoked_reads_as_404(fake_world):
    """A revoked identity refuses rotation without naming the reason."""
    identities = FakeIdentities(rotate=AgentIdentityRevoked("revoked"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await rotate_agent("agent-alpha-01", _rotate_request(generated, "agent-alpha-01", public), user=_root())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_rotate_bad_proof_is_400_without_storage(fake_world):
    identities = FakeIdentities()
    fake_world(identities)
    generated, public = _fresh_pair()
    foreign_generated, foreign_public = _fresh_pair()
    stamp = _now()
    proof = build_rotation_proof(
        agent_id="agent-alpha-01",
        public_key=foreign_public,
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=foreign_generated,
        expected_key_version=1,
    )
    request = AgentRotateRequest(
        public_key=_wire(public),
        proof=proof,
        timestamp=stamp,
        expected_key_version=1,
    )
    with pytest.raises(HTTPException) as exc:
        await rotate_agent("agent-alpha-01", request, user=_root())
    assert exc.value.status_code == 400
    assert identities.calls == []


@pytest.mark.asyncio
async def test_rotate_proof_bound_to_fenced_version(fake_world):
    """A proof minted for one generation never verifies for another:
    the version is part of the signed tuple, so a captured proof cannot
    cross the fence."""
    identities = FakeIdentities()
    fake_world(identities)
    generated, public = _fresh_pair()
    stamp = _now()
    proof_v1 = build_rotation_proof(
        agent_id="agent-alpha-01",
        public_key=public,
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=generated,
        expected_key_version=1,
    )
    request = AgentRotateRequest(
        public_key=_wire(public),
        proof=proof_v1,
        timestamp=stamp,
        expected_key_version=2,
    )
    with pytest.raises(HTTPException) as exc:
        await rotate_agent("agent-alpha-01", request, user=_root())
    assert exc.value.status_code == 400
    assert identities.calls == []


@pytest.mark.asyncio
async def test_rotate_forwards_version_fence(fake_world):
    """Mutation guard: the expected version must reach the repository or
    the lost-update fence is silently open."""
    identities = FakeIdentities(rotate=AgentIdentityError("unset"))
    fake_world(identities)
    generated, public = _fresh_pair()
    with pytest.raises(HTTPException):
        await rotate_agent(
            "agent-alpha-01",
            _rotate_request(generated, "agent-alpha-01", public, version=3),
            user=_root(),
        )
    assert identities.calls, "the route must call rotate through the ABC"
    _, kwargs = identities.calls[0]
    assert kwargs.get("expected_key_version") == 3
    assert kwargs.get("possession_proof"), "verified proof bytes must reach the repository"
    assert kwargs.get("rotated_by") == "root"


@pytest.mark.asyncio
async def test_root_gate_enroll_and_list(fake_world):
    """Mutation guard: dropping the root gate must fail closed. The
    dependency is declared on the route, not checked in the body."""
    for route in admin_agents.router.routes:
        methods = sorted(getattr(route, "methods", []) or [])
        dependant = getattr(route, "dependant", None)
        assert dependant is not None
        names = [d.call.__name__ if hasattr(d, "call") and d.call else "" for d in dependant.dependencies]
        assert "require_root_without_agent" in names, f"{methods} {route.path} lacks the agent-refusing root gate"


# ── In-memory round-trip tests ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_enroll_list_revoke_round_trip(memory_world):
    memory_world(users=("alice",))
    generated, public = _fresh_pair()
    created = await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    assert created.agent_id == "agent-alpha-01"
    assert created.user_id == "alice"
    assert created.key_version == 1
    assert created.proof_recorded is True
    assert created.revoked_at is None

    listed = await list_agents(user_id="alice", after=None, limit=100, _=_root())
    assert [item.agent_id for item in listed.items] == ["agent-alpha-01"]
    assert listed.items[0].proof_recorded is True

    await revoke_agent("agent-alpha-01", _=_root())
    with pytest.raises(HTTPException) as exc:
        await revoke_agent("agent-alpha-01", _=_root())
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_enroll_duplicate_and_cap(memory_world):
    memory_world(users=("alice",))
    generated, public = _fresh_pair()
    await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    other_generated, other_public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", other_generated, other_public), user=_root())
    assert exc.value.status_code == 409

    monkeypatch_cap = admin_agents.AGENT_MAX_ACTIVE
    assert monkeypatch_cap == 10
    for index in range(2, 11):
        gen, pub = _fresh_pair()
        await enroll_agent(
            _enroll_request(f"agent-alpha-{index:02d}", "alice", gen, pub),
            user=_root(),
        )
    gen, pub = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-11", "alice", gen, pub), user=_root())
    assert exc.value.status_code == 422


@pytest.mark.asyncio
async def test_rotate_round_trip(memory_world):
    memory_world(users=("alice",))
    generated, public = _fresh_pair()
    created = await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    assert created.key_version == 1

    fresh_generated, fresh_public = _fresh_pair()
    rotated = await rotate_agent(
        "agent-alpha-01",
        _rotate_request(fresh_generated, "agent-alpha-01", fresh_public, version=1),
        user=_root(),
    )
    assert rotated.key_version == 2
    assert rotated.key_id == "agent-alpha-01:v2"
    assert rotated.proof_recorded is True

    retried = await rotate_agent(
        "agent-alpha-01",
        _rotate_request(fresh_generated, "agent-alpha-01", fresh_public, version=1),
        user=_root(),
    )
    assert retried.key_id == "agent-alpha-01:v2", "an exact retry returns the stored successor"

    third_generated, third_public = _fresh_pair()
    with pytest.raises(HTTPException) as exc:
        await rotate_agent(
            "agent-alpha-01",
            _rotate_request(third_generated, "agent-alpha-01", third_public, version=1),
            user=_root(),
        )
    assert exc.value.status_code in (400, 409)


@pytest.mark.asyncio
async def test_list_paging(memory_world):
    memory_world(users=("alice",))
    for index in range(1, 4):
        gen, pub = _fresh_pair()
        await enroll_agent(_enroll_request(f"agent-page-{index:02d}", "alice", gen, pub), user=_root())
    first = await list_agents(user_id="alice", after=None, limit=2, _=_root())
    assert len(first.items) == 2
    assert first.next_after is not None
    cursor = first.next_after
    second = await list_agents(user_id="alice", after=cursor, limit=2, _=_root())
    assert [item.agent_id for item in second.items] == ["agent-page-03"]


@pytest.mark.asyncio
async def test_responses_carry_no_key_material(memory_world):
    memory_world(users=("alice",))
    generated, public = _fresh_pair()
    created = await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    body = created.model_dump()
    assert "public_key" not in body
    assert "proof" not in body
    assert "possession_proof" not in body
    listed = await list_agents(user_id="alice", after=None, limit=100, _=_root())
    for item in listed.items:
        item_body = item.model_dump()
        assert "public_key" not in item_body
        assert "proof" not in item_body


@pytest.mark.asyncio
async def test_uniform_bodies_leak_nothing(memory_world):
    """Failure bodies name the outcome only: no agent id, no principal,
    no key text, no reason code."""
    memory_world(users=("alice",))
    generated, public = _fresh_pair()
    failures: list[HTTPException] = []
    try:
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    except HTTPException as exc:  # pragma: no cover - setup must succeed
        failures.append(exc)
    assert not failures
    bodies = []
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(_enroll_request("agent-alpha-01", "alice", generated, public), user=_root())
    bodies.append((exc.value.status_code, exc.value.detail))
    with pytest.raises(HTTPException) as exc:
        await revoke_agent("agent-missing-01", _=_root())
    bodies.append((exc.value.status_code, exc.value.detail))
    for status, detail in bodies:
        assert isinstance(detail, str) and detail
        assert "agent-alpha-01" not in detail
        assert "alice" not in detail


@pytest.mark.asyncio
async def test_enroll_verifies_proof_inside_the_transaction(fake_world):
    """The proof check runs in the same transaction as the enroll, so the
    proof, the principal check and the write observe one snapshot."""
    identities = FakeIdentities()
    backend = fake_world(identities)
    entered = []
    real_transactional = backend.transactional

    def _spy(**kwargs):
        entered.append(True)
        return real_transactional(**kwargs)

    backend.transactional = _spy  # type: ignore[method-assign]
    generated, public = _fresh_pair()
    other_generated, _ = _fresh_pair()
    stamp = _now()
    bad_proof = build_enrollment_proof(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=public_key_bytes(other_generated),
        audience=AUDIENCE,
        timestamp=stamp,
        private_key=other_generated,
    )
    request = AgentEnrollRequest(
        agent_id="agent-alpha-01",
        user_id="alice",
        public_key=_wire(public),
        proof=bad_proof,
        timestamp=stamp,
    )
    with pytest.raises(HTTPException) as exc:
        await enroll_agent(request, user=_root())
    assert exc.value.status_code == 400
    assert entered == [True], "the proof check must run inside the transaction"
    assert identities.calls == [], "a failed proof must not reach the repository"
