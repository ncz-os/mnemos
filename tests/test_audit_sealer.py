"""Integration tests for v6.2 M-2.2.1 audit sealer worker."""

from __future__ import annotations

import asyncio
import base64
import os
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio


@pytest.fixture(autouse=True)
def _audit_root_key(monkeypatch) -> None:
    monkeypatch.setenv(
        "MNEMOS_AUDIT_ROOT_PRIVKEY",
        base64.b64encode(b"\x42" * 32).decode(),
    )


@pytest_asyncio.fixture
async def sqlite_backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    class _S:
        class database:
            embedding_dim = 1024

    backend = SqliteBackend(tmp_path / "audit.db", _S())
    await backend.open()
    yield backend
    await backend.close()


async def _insert_entry(backend, *, memory_id, prev_id, prev_h, op, ts, writer_id="alice"):
    from mnemos.audit import build_entry, canonical_payload_hash, latest_hash

    ph = canonical_payload_hash(
        memory_id=str(memory_id),
        content=f"content-{op}",
        category="facts",
        subcategory=None,
        metadata={"op": op},
        embedding=None,
    )
    entry, sig = build_entry(
        op=op,
        memory_id=memory_id,
        prev_entry_id=prev_id,
        prev_entry_hash=prev_h,
        payload_hash=ph,
        writer_id=writer_id,
        session_secret=b"x" * 32,
        signed_at=ts,
    )
    async with backend.transactional() as tx:
        await backend.audit_chain.insert_audit_entry(
            tx,
            entry_id=entry.entry_id,
            memory_id=entry.memory_id,
            prev_entry_id=entry.prev_entry_id,
            prev_entry_hash=entry.prev_entry_hash,
            op=entry.op,
            payload_hash=entry.payload_hash,
            writer_id=entry.writer_id,
            writer_pubkey=entry.writer_pubkey,
            signature=sig,
            signed_at=entry.signed_at,
        )
    return entry, sig, latest_hash(entry, sig)


@pytest.mark.asyncio
async def test_seal_three_entry_chain(sqlite_backend):
    from mnemos.workers.audit_sealer import AuditSealer

    mid = uuid.uuid4().bytes
    prev_id = None
    prev_h = None
    for i, op in enumerate(["create", "update", "update"]):
        ts = datetime(2026, 5, 24, 14, i, 0, tzinfo=timezone.utc)
        e, _, prev_h = await _insert_entry(
            sqlite_backend,
            memory_id=mid,
            prev_id=prev_id,
            prev_h=prev_h,
            op=op,
            ts=ts,
        )
        prev_id = e.entry_id

    sealer = AuditSealer(sqlite_backend, window_seconds=1, batch_size=100, poll_interval=1)
    sealed = await sealer.run_once()
    assert sealed == 3

    async with sqlite_backend.transactional() as tx:
        row = await sqlite_backend.audit_chain.get_latest_audit_entry(tx, mid)
        assert row is not None
        assert row["global_root"] is not None
        assert len(row["global_root"]) == 32
        assert row["global_seq"] is not None


@pytest.mark.asyncio
async def test_second_seal_no_op_after_stamp(sqlite_backend):
    from mnemos.workers.audit_sealer import AuditSealer

    mid = uuid.uuid4().bytes
    await _insert_entry(
        sqlite_backend,
        memory_id=mid,
        prev_id=None,
        prev_h=None,
        op="create",
        ts=datetime(2026, 5, 24, 12, 0, 0, tzinfo=timezone.utc),
    )

    sealer = AuditSealer(sqlite_backend, window_seconds=1, batch_size=100, poll_interval=1)
    n1 = await sealer.run_once()
    n2 = await sealer.run_once()
    assert n1 == 1
    assert n2 == 0


@pytest.mark.asyncio
async def test_empty_seal(sqlite_backend):
    from mnemos.workers.audit_sealer import AuditSealer

    sealer = AuditSealer(sqlite_backend, window_seconds=1, batch_size=100, poll_interval=1)
    sealed = await sealer.run_once()
    assert sealed == 0


@pytest.mark.asyncio
async def test_signatures_remain_valid_after_seal(sqlite_backend):
    """Stamping global_root + global_seq must NOT invalidate signatures
    (signature is over canonical bytes that exclude those columns)."""
    from mnemos.audit import AuditEntry, verify_entry
    from mnemos.workers.audit_sealer import AuditSealer

    mid = uuid.uuid4().bytes
    _, sig, _ = await _insert_entry(
        sqlite_backend,
        memory_id=mid,
        prev_id=None,
        prev_h=None,
        op="create",
        ts=datetime(2026, 5, 24, 11, 0, 0, tzinfo=timezone.utc),
    )

    sealer = AuditSealer(sqlite_backend, window_seconds=1, batch_size=100, poll_interval=1)
    await sealer.run_once()

    async with sqlite_backend.transactional() as tx:
        row = await sqlite_backend.audit_chain.get_latest_audit_entry(tx, mid)
        ent = AuditEntry(
            entry_id=row["entry_id"],
            memory_id=row["memory_id"],
            prev_entry_id=row["prev_entry_id"],
            prev_entry_hash=row["prev_entry_hash"],
            op=row["op"],
            payload_hash=row["payload_hash"],
            writer_id=row["writer_id"],
            writer_pubkey=row["writer_pubkey"],
            signed_at=row["signed_at"],
        )
        assert verify_entry(ent, row["signature"]) is True


@pytest.mark.asyncio
async def test_run_forever_starts_and_stops(sqlite_backend):
    from mnemos.workers.audit_sealer import AuditSealer

    mid = uuid.uuid4().bytes
    await _insert_entry(
        sqlite_backend,
        memory_id=mid,
        prev_id=None,
        prev_h=None,
        op="create",
        ts=datetime(2026, 5, 24, 13, 0, 0, tzinfo=timezone.utc),
    )

    sealer = AuditSealer(sqlite_backend, window_seconds=1, batch_size=100, poll_interval=1)
    task = await sealer.start_background()
    await asyncio.sleep(0.5)  # give it time to seal once
    sealer.stop()
    await asyncio.wait_for(task, timeout=5.0)
    assert task.done()


def test_audit_chain_enabled_helper(monkeypatch):
    from mnemos.workers.audit_sealer import audit_chain_enabled

    monkeypatch.delenv("MNEMOS_AUDIT_CHAIN", raising=False)
    assert audit_chain_enabled() is False
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    assert audit_chain_enabled() is True
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "off")
    assert audit_chain_enabled() is False


def test_init_rejects_backend_without_audit_chain():
    from mnemos.workers.audit_sealer import AuditSealer

    class _Stub:
        audit_chain = None

    with pytest.raises(ValueError, match="no audit_chain"):
        AuditSealer(_Stub())


# ── Lifecycle → inclusion proof ──────────────────────────────────────────────
#
# These drive the supported startup paths (the API lifespan worker factory and
# the standalone worker service) end to end: create an audited memory, wait for
# the running sealer to seal a root, then fetch the inclusion proof from the
# real ``GET /v1/audit/inclusion_proof`` handler and verify it cryptographically
# against the root that the sealer signed with the configured root key.


def _enable_audit_chain(monkeypatch) -> None:
    """Turn the chain on with a stable server secret for signed writes."""
    from mnemos.core import config

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "integration-session-secret")
    config.reload_settings()


async def _create_audited_memory(backend) -> str:
    """Create one memory through the real mutation path, audited.

    Uses the same ``insert_memory`` + ``write_configured_audit_entry`` pair the
    create route calls, inside one transaction, so the signed entry the sealer
    later claims is produced by production code rather than a test helper.
    """
    from mnemos.api.memory_mutations import _write_memory_mutation_audit_entry
    from mnemos.core.ids import new_memory_id

    memory_id = new_memory_id()
    content = f"lifecycle sealed memory {memory_id}"
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata_json='{"source": "audit-sealer-integration"}',
            quality_rating=3,
            owner_id="alice",
            namespace="default",
            permission_mode=644,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
        await _write_memory_mutation_audit_entry(
            backend,
            tx,
            op="create",
            memory_id=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata={"source": "audit-sealer-integration"},
            writer_id="alice",
        )
    return memory_id


async def _audit_entry_id(backend, memory_id: str) -> str:
    from mnemos.audit.route_helper import memory_id_to_audit_bytes

    async with backend.transactional() as tx:
        row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))
    assert row is not None, "audited memory has no audit entry"
    return bytes(row["entry_id"]).hex()


async def _wait_for_proof(*, entry_id: str, timeout: float = 15.0) -> dict:
    """Poll the proof route until the running sealer has sealed the entry."""
    from fastapi import HTTPException

    from mnemos.api.routes.audit import audit_inclusion_proof
    from mnemos.core.auth_context import UserContext

    user = UserContext(
        user_id="alice",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    last_error: Exception | None = None
    while loop.time() < deadline:
        try:
            return await audit_inclusion_proof(entry_id=entry_id, user=user)
        except HTTPException as exc:
            # Only the "signed but its window is not sealed yet" answer is
            # retryable. The route uses 422 exclusively for that state; any
            # other status (400 for a malformed id, 404, 500, 503) is a real
            # failure and must surface immediately instead of timing out.
            if exc.status_code != 422 or "not yet sealed" not in str(exc.detail):
                raise
            last_error = exc
            await asyncio.sleep(0.2)
    raise AssertionError(f"entry was never sealed: {last_error!r}")


async def _assert_signed_by_root_key(backend, root_hex: str) -> None:
    """The sealed root's stored signature verifies against the root key.

    The proof route does not serve the window's Ed25519 signature, so this
    reads ``memory_audit_roots`` through the transaction's documented
    ``raw_connection()`` hook — the same connection the sealer committed the
    root on.
    """
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    from mnemos.audit import load_root_keypair
    from mnemos.persistence.sqlite import _fetch_all

    async with backend.transactional() as tx:
        rows = await _fetch_all(
            tx.raw_connection(),
            "SELECT root_signature, signer_pubkey FROM memory_audit_roots WHERE global_root = ?",
            (bytes.fromhex(root_hex),),
        )
    assert rows, "sealed root is missing from memory_audit_roots"
    _, root_pub = load_root_keypair()
    assert bytes(rows[0]["signer_pubkey"]) == root_pub
    Ed25519PublicKey.from_public_bytes(root_pub).verify(bytes(rows[0]["root_signature"]), bytes.fromhex(root_hex))


@pytest.mark.asyncio
async def test_lifespan_worker_seals_memory_and_serves_verifiable_proof(monkeypatch, sqlite_backend):
    """Start via the lifespan worker factory, seal, prove, then stop.

    Covers the acceptance path: an audited memory created on a running server
    is sealed by the sealer the API lifespan starts, and its inclusion proof
    verifies against the signed root. Shutdown cancels the tracked task and
    the worker drains and reports idle.
    """
    from mnemos.api import lifecycle_hooks
    from mnemos.audit.crypto import verify_inclusion
    from mnemos.core import lifecycle

    _enable_audit_chain(monkeypatch)
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: sqlite_backend)
    # The route helper reads the lifespan singleton directly; point it at the
    # same backend the worker factory sees.
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    monkeypatch.setattr(lifecycle, "_worker_status", {})
    monkeypatch.setattr(lifecycle_hooks, "service_enabled", lambda *_a, **_k: True)
    # Fast cadence through the documented knobs; the production default
    # (60s poll / 60s window) would make the assertion a minute-long wait.
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_WINDOW_SECONDS", "1")
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_BATCH_SIZE", "100")
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_POLL_INTERVAL", "1")

    memory_id = await _create_audited_memory(sqlite_backend)
    entry_id = await _audit_entry_id(sqlite_backend, memory_id)

    # Lifespan startup: the registered factory returns the worker coroutine
    # that ``_lifespan_resources`` schedules on ``_worker_tasks``.
    coro = lifecycle_hooks._audit_sealer_worker(sqlite_backend)
    assert coro is not None, "lifespan must start the sealer when the chain is on"
    worker_task = asyncio.create_task(coro)
    try:
        proof = await _wait_for_proof(entry_id=entry_id)
        assert lifecycle._worker_status["audit_sealer_worker"] == "healthy"
    finally:
        # Lifespan shutdown: cancel the tracked task and let it drain.
        worker_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker_task

    assert worker_task.done()
    assert lifecycle._worker_status["audit_sealer_worker"] == "idle"
    assert proof["window_size"] >= 1
    assert proof["global_seq"] is not None

    root = bytes.fromhex(proof["global_root"])
    pairs = [(bytes.fromhex(p["sibling"]), p["position"]) for p in proof["proof"]]
    assert verify_inclusion(bytes.fromhex(proof["leaf_hash"]), pairs, root) is True
    await _assert_signed_by_root_key(sqlite_backend, proof["global_root"])


@pytest.mark.asyncio
async def test_lifespan_worker_starts_none_when_chain_disabled(monkeypatch, sqlite_backend):
    """Disabled mode constructs no sealer and starts no task."""
    from mnemos.api import lifecycle_hooks
    from mnemos.core import config, lifecycle

    monkeypatch.delenv("MNEMOS_AUDIT_CHAIN", raising=False)
    config.reload_settings()
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: sqlite_backend)
    monkeypatch.setattr(lifecycle, "_worker_status", {})
    monkeypatch.setattr(lifecycle_hooks, "service_enabled", lambda *_a, **_k: True)

    assert lifecycle_hooks._audit_sealer_worker(sqlite_backend) is None
    assert lifecycle._worker_status["audit_sealer_worker"] == "disabled"


@pytest.mark.asyncio
async def test_standalone_main_seals_and_drains(monkeypatch, sqlite_backend):
    """The standalone service seals through its owned loop and drains on stop."""
    from mnemos.core import lifecycle as core_lifecycle
    from mnemos.workers import audit_sealer

    async def _build(_settings=None):
        return "sqlite", sqlite_backend

    async def _noop_close():
        return None

    monkeypatch.setattr(core_lifecycle, "build_configured_persistence_backend", _build)
    monkeypatch.setattr(audit_sealer, "audit_chain_enabled", lambda: True)
    monkeypatch.setattr(sqlite_backend, "close", _noop_close)
    _enable_audit_chain(monkeypatch)
    monkeypatch.setattr(core_lifecycle, "_persistence_backend", sqlite_backend)

    memory_id = await _create_audited_memory(sqlite_backend)
    entry_id = await _audit_entry_id(sqlite_backend, memory_id)

    started: dict = {}
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_WINDOW_SECONDS", "1")
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_BATCH_SIZE", "100")
    monkeypatch.setenv("MNEMOS_AUDIT_SEALER_POLL_INTERVAL", "1")
    service = asyncio.create_task(
        audit_sealer.main(
            on_started=lambda sealer: started.setdefault("sealer", sealer),
        )
    )
    try:
        proof = await _wait_for_proof(entry_id=entry_id)
    finally:
        assert "sealer" in started, "standalone main must run the owned sealer"
        started["sealer"].stop()
        await asyncio.wait_for(service, timeout=10.0)

    assert proof["global_root"]
    sealer = started["sealer"]
    assert sealer.task is not None and sealer.task.done()


@pytest.mark.asyncio
async def test_standalone_main_disabled_starts_nothing(monkeypatch):
    """Disabled mode does not even open a backend."""
    from mnemos.core import lifecycle as core_lifecycle
    from mnemos.workers import audit_sealer

    opened: list = []

    async def _build(_settings=None):
        opened.append(True)
        raise AssertionError("disabled sealer must not open a backend")

    monkeypatch.setattr(core_lifecycle, "build_configured_persistence_backend", _build)
    monkeypatch.setattr(audit_sealer, "audit_chain_enabled", lambda: False)

    await audit_sealer.main()
    assert opened == []


def test_standalone_single_sqlite_sealer_fence(tmp_path):
    """Two standalone sealer locks on one SQLite file cannot both hold."""
    from mnemos.workers.audit_sealer import single_sealer_lock

    db = tmp_path / "sealer.db"
    with single_sealer_lock(str(db)):
        with pytest.raises(RuntimeError, match="another audit sealer"):
            with single_sealer_lock(str(db)):
                pass
    # Released: a later sealer may claim it again.
    with single_sealer_lock(str(db)):
        pass

    # The fence was released, so a later sealer claims it again (above); the
    # marker itself is deliberately left in place rather than unlinked.
    assert os.path.exists(f"{db}.audit-sealer.lock")


def test_standalone_sealer_lock_survives_a_contended_claim(tmp_path):
    """A failed acquisition leaves the holder's lock file in place."""
    from mnemos.workers.audit_sealer import single_sealer_lock

    db = tmp_path / "sealer.db"
    lock_path = f"{db}.audit-sealer.lock"
    with single_sealer_lock(str(db)):
        assert os.path.exists(lock_path)
        with pytest.raises(RuntimeError, match="another audit sealer"):
            with single_sealer_lock(str(db)):
                pass
        # The contender must not have removed the holder's file.
        assert os.path.exists(lock_path)


def test_standalone_sealer_lock_uncreatable_reports_permissions(tmp_path):
    """A lock path that cannot be created raises a descriptive error."""
    from mnemos.workers.audit_sealer import single_sealer_lock

    missing = tmp_path / "absent-dir" / "sealer.db"
    with pytest.raises(RuntimeError, match="cannot create the audit sealer lock file"):
        with single_sealer_lock(str(missing)):
            pass
    assert not os.path.exists(f"{missing}.audit-sealer.lock")


def test_standalone_sealer_lock_rejects_in_memory_database():
    """An in-memory SQLite database cannot be fenced across processes."""
    from mnemos.workers.audit_sealer import single_sealer_lock

    with pytest.raises(RuntimeError, match="in-memory SQLite"):
        with single_sealer_lock(":memory:"):
            pass


@pytest.mark.asyncio
async def test_proof_poll_retries_only_the_unsealed_answer(monkeypatch):
    """The unsealed 422 is retryable; any other failure surfaces at once.

    The route uses 422 only for "signed but not yet sealed", so the polling
    helper must not treat another 422 — or any other status — as "keep
    waiting", or a real error would be hidden behind a timeout.
    """
    from fastapi import HTTPException

    from mnemos.api.routes import audit as audit_routes

    calls: list[str] = []

    async def _raise(kind: str):
        calls.append(kind)
        if kind == "other_422":
            raise HTTPException(status_code=422, detail="request validation failed")
        raise HTTPException(status_code=500, detail="chain inconsistency")

    for kind in ("other_422", "server_error"):
        calls.clear()

        async def _handler(entry_id: str, user=None, _k=kind):  # noqa: ARG001
            await _raise(_k)

        monkeypatch.setattr(audit_routes, "audit_inclusion_proof", _handler)
        with pytest.raises(HTTPException) as caught:
            await _wait_for_proof(entry_id="00" * 16, timeout=2.0)
        assert caught.value.status_code == (422 if kind == "other_422" else 500)
        assert len(calls) == 1, "a non-retryable answer must not be polled again"

    # The genuine unsealed answer is retried, then the proof is returned.
    attempts: list[int] = []

    async def _eventually_sealed(entry_id: str, user=None):  # noqa: ARG001
        attempts.append(1)
        if len(attempts) < 3:
            raise HTTPException(status_code=422, detail="audit entry x is not yet sealed")
        return {"entry_id": entry_id}

    monkeypatch.setattr(audit_routes, "audit_inclusion_proof", _eventually_sealed)
    assert await _wait_for_proof(entry_id="00" * 16, timeout=5.0) == {"entry_id": "00" * 16}
    assert len(attempts) == 3


@pytest.mark.asyncio
async def test_proof_route_uses_422_only_for_the_unsealed_state(monkeypatch, sqlite_backend):
    """A malformed or unknown entry id is not reported as 'not yet sealed'."""
    from fastapi import HTTPException

    from mnemos.api.routes.audit import audit_inclusion_proof
    from mnemos.core import lifecycle
    from mnemos.core.auth_context import UserContext

    _enable_audit_chain(monkeypatch)
    monkeypatch.setattr(lifecycle, "get_persistence_backend", lambda: sqlite_backend)
    monkeypatch.setattr(lifecycle, "_persistence_backend", sqlite_backend)
    # Take the fixture so the route reads a live store; an unknown id is then
    # a plain lookup miss rather than a closed pool from an earlier test.
    user = UserContext(
        user_id="alice",
        group_ids=[],
        role="root",
        namespace="default",
        authenticated=True,
    )

    with pytest.raises(HTTPException) as bad_hex:
        await audit_inclusion_proof(entry_id="not-hex", user=user)
    assert bad_hex.value.status_code == 400

    with pytest.raises(HTTPException) as unknown:
        await audit_inclusion_proof(entry_id="ab" * 16, user=user)
    assert unknown.value.status_code == 404
    assert "not yet sealed" not in str(unknown.value.detail)


def test_lock_path_is_the_same_for_every_path_to_one_database(tmp_path):
    import os

    from mnemos.workers import audit_sealer

    real = tmp_path / "mnemos.db"
    real.write_text("")
    link = tmp_path / "alias.db"
    os.symlink(real, link)

    assert audit_sealer.lock_path_for(str(link)) == audit_sealer.lock_path_for(str(real))
    assert audit_sealer.lock_path_for(str(tmp_path / "." / "mnemos.db")) == audit_sealer.lock_path_for(str(real))
