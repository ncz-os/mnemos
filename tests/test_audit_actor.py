"""Audit actor in the signed payload (MNEMOS 8, V8-O08 J9) — unit and SQLite cases.

Payload version 3 adds the acting agent (``actor``) to the version 2
payload. ``None`` means no signed agent acted and signs as the empty
string. Versions 1 and 2 verify exactly as before.

Pinned here:

* version 3 attests the actor while versions 1 and 2 keep verifying;
* the three versions can never be confused for one another;
* the actor value is validated and bounded;
* removing the actor from the signed bytes is detected;
* a writer-supplied actor lands in the stored row and verifies, while
  the default path records the empty actor;
* a new version 3 entry chains onto a version 2 entry.

The six-engine arms live in
``tests/persistence/test_audit_actor_contract.py``.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
import pytest_asyncio

from mnemos.audit import (
    CURRENT_PAYLOAD_VERSION,
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    SUPPORTED_PAYLOAD_VERSIONS,
    AuditEntry,
    build_entry,
    canonical_entry_bytes,
    canonical_payload_hash,
    memory_id_to_audit_bytes,
    verified_audit_entry_from_row,
    verify_entry,
    write_audit_entry,
)

MATERIAL = hashlib.sha256(b"audit-actor-unit").digest()


def _content_kwargs(memory_id: str = "mem_actor") -> dict:
    return dict(
        memory_id=memory_id,
        content="actor unit content",
        category="facts",
        subcategory=None,
        metadata={"k": "v"},
        embedding=None,
    )


def _v3_hash(actor: str | None = None, **access) -> bytes:
    fields = {"owner_id": "alice", "namespace": "team-a", "permission_mode": 640, **access}
    return canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_ACTOR, actor=actor, **fields)


def test_versions_are_one_two_three_and_three_is_current() -> None:
    assert (PAYLOAD_VERSION_CONTENT, PAYLOAD_VERSION_ACCESS, PAYLOAD_VERSION_ACTOR) == (1, 2, 3)
    assert CURRENT_PAYLOAD_VERSION == 3
    assert set(SUPPORTED_PAYLOAD_VERSIONS) == {1, 2, 3}


def test_version_three_signed_bytes_carry_version_and_actor() -> None:
    entry, _ = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=PAYLOAD_VERSION_ACTOR,
        actor="agent-01",
    )
    body = json.loads(canonical_entry_bytes(entry))
    assert body["payload_version"] == 3
    assert body["actor"] == "agent-01"


def test_version_three_default_actor_is_empty() -> None:
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=PAYLOAD_VERSION_ACTOR,
    )
    assert entry.actor == ""
    assert json.loads(canonical_entry_bytes(entry))["actor"] == ""
    assert verify_entry(entry, signature)


def test_actor_changes_the_payload_hash() -> None:
    assert _v3_hash("agent-01") != _v3_hash("agent-02")
    assert _v3_hash("agent-01") != _v3_hash()
    assert _v3_hash() == _v3_hash(None)


@pytest.mark.parametrize("bad", [123, b"agent-01", ["agent-01"], "x" * 129])
def test_actor_values_are_refused(bad) -> None:
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_ACTOR, actor=bad)


def test_version_two_refuses_an_actor() -> None:
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_ACCESS, actor="agent-01")


def test_version_one_refuses_an_actor() -> None:
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_CONTENT, actor="agent-01")


def test_build_entry_refuses_actor_on_older_versions() -> None:
    for version in (PAYLOAD_VERSION_CONTENT, PAYLOAD_VERSION_ACCESS):
        with pytest.raises(ValueError):
            build_entry(
                op="create",
                memory_id=b"\x11" * 16,
                prev_entry_id=None,
                prev_entry_hash=None,
                payload_hash=b"\x22" * 32,
                writer_id="alice",
                session_secret=MATERIAL,
                payload_version=version,
                actor="agent-01",
            )


@pytest.mark.parametrize("signed_as", [1, 2, 3])
@pytest.mark.parametrize("read_as", [1, 2, 3])
def test_an_entry_never_verifies_under_another_version(signed_as: int, read_as: int) -> None:
    if signed_as == read_as:
        pytest.skip("same version verifies by construction")
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=signed_as,
        actor="agent-01" if signed_as == PAYLOAD_VERSION_ACTOR else "",
    )
    assert verify_entry(entry, signature)
    relabeled = AuditEntry(
        entry_id=entry.entry_id,
        memory_id=entry.memory_id,
        prev_entry_id=None,
        prev_entry_hash=None,
        op=entry.op,
        payload_hash=entry.payload_hash,
        writer_id=entry.writer_id,
        writer_pubkey=entry.writer_pubkey,
        signed_at=entry.signed_at,
        payload_version=read_as,
        actor="agent-01" if read_as == PAYLOAD_VERSION_ACTOR else "",
    )
    assert not verify_entry(relabeled, signature)


def test_removing_the_actor_breaks_verification() -> None:
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=PAYLOAD_VERSION_ACTOR,
        actor="agent-01",
    )
    assert verify_entry(entry, signature)
    stripped = AuditEntry(
        entry_id=entry.entry_id,
        memory_id=entry.memory_id,
        prev_entry_id=None,
        prev_entry_hash=None,
        op=entry.op,
        payload_hash=entry.payload_hash,
        writer_id=entry.writer_id,
        writer_pubkey=entry.writer_pubkey,
        signed_at=entry.signed_at,
        payload_version=PAYLOAD_VERSION_ACTOR,
        actor="",
    )
    assert not verify_entry(stripped, signature)


def test_swapping_the_actor_breaks_verification() -> None:
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=PAYLOAD_VERSION_ACTOR,
        actor="agent-01",
    )
    assert verify_entry(entry, signature)
    swapped = AuditEntry(
        entry_id=entry.entry_id,
        memory_id=entry.memory_id,
        prev_entry_id=None,
        prev_entry_hash=None,
        op=entry.op,
        payload_hash=entry.payload_hash,
        writer_id=entry.writer_id,
        writer_pubkey=entry.writer_pubkey,
        signed_at=entry.signed_at,
        payload_version=PAYLOAD_VERSION_ACTOR,
        actor="agent-02",
    )
    assert not verify_entry(swapped, signature)


@pytest.mark.parametrize("version", [1, 2, 3])
def test_row_rebuild_recovers_the_signed_version(version: int) -> None:
    actor = "agent-01" if version == PAYLOAD_VERSION_ACTOR else ""
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=version,
        actor=actor,
    )
    row = {
        "entry_id": entry.entry_id,
        "memory_id": entry.memory_id,
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": entry.op,
        "payload_hash": entry.payload_hash,
        "writer_id": entry.writer_id,
        "writer_pubkey": entry.writer_pubkey,
        "signature": signature,
        "signed_at": entry.signed_at.replace("T", " "),
        "actor": actor or None,
    }
    rebuilt = verified_audit_entry_from_row(row)
    assert rebuilt is not None
    assert rebuilt.payload_version == version
    assert rebuilt.actor == actor


# ---------- the writer, on a real SQLite backend ----------


@pytest_asyncio.fixture
async def backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    backend = SqliteBackend(tmp_path / "audit-actor.db", provisioned_settings())
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


async def _insert_memory(backend, tx, memory_id: str) -> None:
    await backend.memories.insert_memory(
        tx,
        memory_id=memory_id,
        content="actor unit content",
        category="facts",
        subcategory=None,
        metadata_json=json.dumps({"k": "v"}),
        quality_rating=75,
        owner_id="alice",
        namespace="team-a",
        permission_mode=640,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=None,
        updated=None,
    )


async def _write(backend, tx, memory_id: str, **extra) -> None:
    await write_audit_entry(
        backend,
        tx,
        op=extra.pop("op", "create"),
        memory_id_str=memory_id,
        content="actor unit content",
        category="facts",
        subcategory=None,
        metadata={"k": "v"},
        embedding=None,
        writer_id="alice",
        session_secret=MATERIAL,
        required=True,
        **extra,
    )


async def _head(backend, memory_id: str):
    async with backend.transactional() as tx:
        return await backend.audit_chain.get_latest_audit_entry(tx, memory_id_to_audit_bytes(memory_id))


@pytest.mark.asyncio
async def test_writer_records_the_supplied_actor(backend) -> None:
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_actor")
        await _write(backend, tx, "mem_actor", actor="agent-01")
    row = await _head(backend, "mem_actor")
    assert row["actor"] == "agent-01"
    entry = verified_audit_entry_from_row(row)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == "agent-01"
    assert row["payload_hash"] == _v3_hash("agent-01")


@pytest.mark.asyncio
async def test_writer_defaults_to_the_empty_actor(backend) -> None:
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_actor")
        await _write(backend, tx, "mem_actor")
    row = await _head(backend, "mem_actor")
    assert row["actor"] == ""
    entry = verified_audit_entry_from_row(row)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == ""
    assert row["payload_hash"] == _v3_hash()


@pytest.mark.asyncio
async def test_new_actor_entry_chains_onto_a_version_two_entry(backend) -> None:
    from mnemos.audit.crypto import canonical_payload_hash as _hash

    old_hash = _hash(
        **{
            "memory_id": "mem_actor",
            "content": "actor unit content",
            "category": "facts",
            "subcategory": None,
            "metadata": {"k": "v"},
            "embedding": None,
            "payload_version": PAYLOAD_VERSION_ACCESS,
            "owner_id": "alice",
            "namespace": "team-a",
            "permission_mode": 640,
        }
    )
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_actor")
    # Seed a version 2 entry directly so the chain spans the upgrade.
    from mnemos.audit.writer import build_entry as _build

    first_entry, first_sig = _build(
        op="create",
        memory_id=memory_id_to_audit_bytes("mem_actor"),
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=old_hash,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=PAYLOAD_VERSION_ACCESS,
    )
    async with backend.transactional() as tx:
        await backend.audit_chain.insert_audit_entry(
            tx,
            entry_id=first_entry.entry_id,
            memory_id=first_entry.memory_id,
            prev_entry_id=None,
            prev_entry_hash=None,
            op="create",
            payload_hash=old_hash,
            writer_id="alice",
            writer_pubkey=first_entry.writer_pubkey,
            signature=first_sig,
            signed_at=first_entry.signed_at,
            actor="",
        )
    first = await _head(backend, "mem_actor")
    first_entry = verified_audit_entry_from_row(first)
    assert first_entry is not None
    assert first_entry.payload_version == PAYLOAD_VERSION_ACCESS
    assert first["payload_hash"] == old_hash
    async with backend.transactional() as tx:
        await _write(backend, tx, "mem_actor", op="update", actor="agent-01")
    head = await _head(backend, "mem_actor")
    entry = verified_audit_entry_from_row(head)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == "agent-01"
    assert head["prev_entry_id"] == first["entry_id"]


# ---------- the stored actor must equal the signed actor ----------


def _signed_row(version: int, signed_actor: str, stored) -> dict:
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=version,
        actor=signed_actor,
    )
    return {
        "entry_id": entry.entry_id,
        "memory_id": entry.memory_id,
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": entry.op,
        "payload_hash": entry.payload_hash,
        "writer_id": entry.writer_id,
        "writer_pubkey": entry.writer_pubkey,
        "signature": signature,
        "signed_at": entry.signed_at.replace("T", " "),
        "actor": stored,
    }


@pytest.mark.parametrize(
    ("version", "signed_actor", "stored"),
    [
        (3, "agent-01", "agent-02"),  # relabeled to another agent
        (3, "agent-01", ""),  # actor erased from the column
        (3, "agent-01", None),
        (3, "", "agent-01"),  # an actor added to an entry signed without one
        (2, "", "agent-01"),  # a version without actors, claimed under one
        (1, "", "agent-01"),
    ],
)
def test_a_relabeled_actor_column_does_not_verify(version: int, signed_actor: str, stored) -> None:
    assert verified_audit_entry_from_row(_signed_row(version, signed_actor, stored)) is None


@pytest.mark.parametrize(
    ("version", "signed_actor", "stored"),
    [(3, "agent-01", "agent-01"), (3, "", ""), (3, "", None), (2, "", ""), (2, "", None), (1, "", None)],
)
def test_the_stored_actor_that_was_signed_verifies_as_that_actor(version: int, signed_actor: str, stored) -> None:
    rebuilt = verified_audit_entry_from_row(_signed_row(version, signed_actor, stored))
    assert rebuilt is not None
    assert rebuilt.actor == signed_actor


def test_a_row_without_an_actor_key_verifies_as_no_actor() -> None:
    row = _signed_row(2, "", "")
    del row["actor"]
    assert verified_audit_entry_from_row(row) is not None


# ---------- an agent request never drops its actor ----------


@pytest.mark.asyncio
@pytest.mark.parametrize("required", [True, False])
async def test_an_agent_write_that_cannot_attest_access_fields_fails_closed(backend, required) -> None:
    from mnemos.audit.route_helper import AuditActorUnattestableError, AuditChainContinuityError

    async with backend.transactional() as tx:
        # No memory row and no access fields supplied: the version 3 payload cannot be built.
        with pytest.raises(AuditActorUnattestableError) as excinfo:
            await write_audit_entry(
                backend,
                tx,
                op="create",
                memory_id_str="mem_no_row",
                content="actor unit content",
                category="facts",
                subcategory=None,
                metadata={"k": "v"},
                embedding=None,
                writer_id="alice",
                session_secret=MATERIAL,
                required=required,
                actor="agent-01",
            )
        assert isinstance(excinfo.value, AuditChainContinuityError)
    assert await _head(backend, "mem_no_row") is None


@pytest.mark.asyncio
async def test_a_write_with_no_actor_still_falls_back_to_a_content_only_entry(backend) -> None:
    async with backend.transactional() as tx:
        await write_audit_entry(
            backend,
            tx,
            op="create",
            memory_id_str="mem_no_row",
            content="actor unit content",
            category="facts",
            subcategory=None,
            metadata={"k": "v"},
            embedding=None,
            writer_id="alice",
            session_secret=MATERIAL,
            required=False,
        )
    entry = verified_audit_entry_from_row(await _head(backend, "mem_no_row"))
    assert entry is not None and entry.payload_version == PAYLOAD_VERSION_CONTENT and entry.actor == ""


# ---------- migration statements ----------

_MIGRATIONS = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"


def _statement_lines(path) -> str:
    text = path.read_text(encoding="utf-8")
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))


def test_db2_actor_migration_quotes_a_balanced_dynamic_statement() -> None:
    """The quoted ALTER inside EXECUTE IMMEDIATE ends where it should and holds an empty-string default."""
    sql = _statement_lines(_MIGRATIONS / "migrations_db2" / "0089_memory_audit_actor.sql")
    start = sql.index("EXECUTE IMMEDIATE ") + len("EXECUTE IMMEDIATE ")
    assert sql[start] == "'"
    i = start + 1
    inner = []
    while True:
        ch = sql[i]
        if ch == "'":
            if sql[i + 1 : i + 2] == "'":
                inner.append("'")
                i += 2
                continue
            break
        inner.append(ch)
        i += 1
    assert sql[i + 1] == ";", "the quoted statement must end at the string's closing quote"
    statement = "".join(inner)
    assert statement.count("'") % 2 == 0
    assert statement.endswith("NOT NULL DEFAULT ''")


def test_oracle_actor_column_is_nullable_because_oracle_stores_the_empty_string_as_null() -> None:
    sql = _statement_lines(_MIGRATIONS / "migrations_oracle" / "0086_memory_audit_actor.sql")
    assert "NOT NULL" not in sql.upper()
    assert "DEFAULT ''" not in sql


def test_oracle_actor_reads_back_as_the_empty_string() -> None:
    from mnemos.persistence.oracle_audit import _actor_out

    assert _actor_out({"actor": None})["actor"] == ""
    assert _actor_out({"actor": "agent-x"})["actor"] == "agent-x"
    assert _actor_out({"entry_id": b"x"}) == {"entry_id": b"x"}
