"""Signed audit payload version (MNEMOS 8, V8-O02) — unit and SQLite cases.

Payload version 1 is the original signed shape (content fields only);
version 2 also covers owner, namespace and permission mode, and carries
its version inside both the payload hash and the signed entry bytes.

Pinned here:

* an entry signed by the build before payload versions (a static fixture)
  still verifies, and its chain hash is unchanged, so a new entry chains
  onto it;
* version 2 attests each access field, and the two versions can never be
  confused for one another;
* the writer signs the access fields it is given, reads the ones it is
  not given from the row in the same transaction, and falls back to a
  version 1 entry (with a warning) when there is nothing to read.

The six-engine arms live in
``tests/persistence/test_audit_payload_version_contract.py``.
"""

from __future__ import annotations

import hashlib
import json
import logging
from decimal import Decimal
from types import SimpleNamespace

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
    entry_hash,
    memory_id_to_audit_bytes,
    verified_audit_entry_from_row,
    verify_entry,
    write_audit_entry,
)
from mnemos.audit.crypto import normalize_permission_mode
from tests.persistence import _audit_payload_v1 as legacy

MATERIAL = hashlib.sha256(b"audit-payload-version-unit").digest()


def _content_kwargs(memory_id: str = "mem_unit") -> dict:
    return dict(
        memory_id=memory_id,
        content="unit content",
        category="facts",
        subcategory=None,
        metadata={"k": "v"},
        embedding=None,
    )


def _v2_hash(**access) -> bytes:
    fields = {"owner_id": "alice", "namespace": "team-a", "permission_mode": 640, **access}
    return canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_ACCESS, **fields)


def _v3_hash(actor: str | None = None, **access) -> bytes:
    fields = {"owner_id": "alice", "namespace": "team-a", "permission_mode": 640, **access}
    return canonical_payload_hash(**_content_kwargs(), payload_version=PAYLOAD_VERSION_ACTOR, actor=actor, **fields)


# ---------- the pre-change fixture entry ----------


def test_versions_are_one_two_and_three_and_three_is_current() -> None:
    from mnemos.audit import PAYLOAD_VERSION_ACTOR

    assert (PAYLOAD_VERSION_CONTENT, PAYLOAD_VERSION_ACCESS, PAYLOAD_VERSION_ACTOR) == (1, 2, 3)
    assert CURRENT_PAYLOAD_VERSION == 3
    assert set(SUPPORTED_PAYLOAD_VERSIONS) == {1, 2, 3}


def test_entry_signed_before_payload_versions_still_verifies() -> None:
    row = legacy.golden_row()
    entry = verified_audit_entry_from_row(row)
    assert entry is not None, "an entry signed before payload versions must keep verifying"
    assert entry.payload_version == PAYLOAD_VERSION_CONTENT
    # The chain hash the next entry stores is unchanged, byte for byte.
    assert entry_hash(entry, row["signature"]).hex() == legacy.GOLDEN["entry_hash"]


def test_version_one_payload_hash_is_unchanged() -> None:
    digest = canonical_payload_hash(
        memory_id=legacy.GOLDEN["memory_id_str"],
        content=legacy.GOLDEN_CONTENT,
        category=legacy.GOLDEN_CATEGORY,
        subcategory=None,
        metadata=legacy.GOLDEN_METADATA,
        embedding=None,
    )
    assert digest.hex() == legacy.GOLDEN["payload_hash"]


def test_frozen_legacy_signer_reproduces_the_fixture() -> None:
    """The run-time legacy signer the live contract uses is the old format."""
    assert (
        legacy.legacy_payload_hash(
            memory_id=legacy.GOLDEN["memory_id_str"],
            content=legacy.GOLDEN_CONTENT,
            category=legacy.GOLDEN_CATEGORY,
            subcategory=None,
            metadata=legacy.GOLDEN_METADATA,
        ).hex()
        == legacy.GOLDEN["payload_hash"]
    )
    signed = legacy.sign_legacy_row(
        entry_id=bytes.fromhex(legacy.GOLDEN["entry_id"]),
        memory_key=bytes.fromhex(legacy.GOLDEN["memory_id"]),
        op="create",
        payload_hash=bytes.fromhex(legacy.GOLDEN["payload_hash"]),
        writer_id=legacy.GOLDEN["writer_id"],
        material=legacy.golden_material(),
        signed_at=legacy.GOLDEN["signed_at"],
    )
    assert signed["signature"].hex() == legacy.GOLDEN["signature"]
    assert legacy.legacy_entry_hash(signed).hex() == legacy.GOLDEN["entry_hash"]


def test_tampered_fixture_entry_does_not_verify() -> None:
    row = legacy.golden_row()
    row["op"] = "update"
    assert verified_audit_entry_from_row(row) is None


# ---------- version 2 covers the access fields ----------


@pytest.mark.parametrize(
    "change",
    [{"owner_id": "bob"}, {"namespace": "team-b"}, {"permission_mode": 644}],
    ids=["owner", "namespace", "permission_mode"],
)
def test_version_two_hash_changes_with_each_access_field(change: dict) -> None:
    assert _v2_hash(**change) != _v2_hash()


def test_version_two_hash_differs_from_version_one() -> None:
    assert _v2_hash() != canonical_payload_hash(**_content_kwargs())


def test_version_two_payload_is_the_documented_canonical_json() -> None:
    expected = hashlib.sha256(
        json.dumps(
            {
                "id": "mem_unit",
                "content": "unit content",
                "category": "facts",
                "subcategory": "",
                "metadata": {"k": "v"},
                "embedding_hash": "",
                "payload_version": 2,
                "owner_id": "alice",
                "namespace": "team-a",
                "permission_mode": 640,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode()
    ).digest()
    assert _v2_hash() == expected


def test_version_one_refuses_access_fields() -> None:
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), owner_id="alice")
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), permission_mode=600)


@pytest.mark.parametrize("bad", [0, 4, -1, True, "2", 2.0, None])
def test_unsupported_payload_versions_are_refused(bad) -> None:
    with pytest.raises(ValueError):
        canonical_payload_hash(**_content_kwargs(), payload_version=bad)
    with pytest.raises(ValueError):
        AuditEntry(
            entry_id=b"\x01" * 16,
            memory_id=b"\x02" * 16,
            prev_entry_id=None,
            prev_entry_hash=None,
            op="create",
            payload_hash=b"\x03" * 32,
            writer_id="w",
            writer_pubkey=b"\x04" * 32,
            signed_at="2026-12-12T00:00:00+00:00",
            payload_version=bad,
        )


@pytest.mark.parametrize(
    ("value", "expected"),
    [(600, 600), (Decimal("640"), 640), (644.0, 644), ("600", 600), (None, None)],
)
def test_permission_mode_normalizes_driver_shapes(value, expected) -> None:
    assert normalize_permission_mode(value) == expected
    if expected is not None:
        assert type(normalize_permission_mode(value)) is int


@pytest.mark.parametrize("value", [600.5, Decimal("600.5"), "abc", True, "600.0"])
def test_permission_mode_refuses_non_integers(value) -> None:
    with pytest.raises(ValueError):
        normalize_permission_mode(value)


def test_same_row_hashes_identically_across_driver_shapes() -> None:
    assert _v2_hash(permission_mode=Decimal("640")) == _v2_hash(permission_mode=640)
    assert _v2_hash(permission_mode=640.0) == _v2_hash(permission_mode=640)


# ---------- the version is part of the signed bytes ----------


def _signed(payload_version: int):
    return build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
        payload_version=payload_version,
    )


def test_version_one_signed_bytes_carry_no_version_key() -> None:
    entry, _ = _signed(1)
    assert "payload_version" not in json.loads(canonical_entry_bytes(entry))


def test_version_two_signed_bytes_carry_the_version() -> None:
    entry, _ = _signed(2)
    assert json.loads(canonical_entry_bytes(entry))["payload_version"] == 2


def test_build_entry_defaults_to_version_one_for_direct_callers() -> None:
    entry, signature = build_entry(
        op="create",
        memory_id=b"\x11" * 16,
        prev_entry_id=None,
        prev_entry_hash=None,
        payload_hash=b"\x22" * 32,
        writer_id="alice",
        session_secret=MATERIAL,
    )
    assert entry.payload_version == 1
    assert verify_entry(entry, signature)


@pytest.mark.parametrize(("signed_as", "read_as"), [(2, 1), (1, 2)])
def test_an_entry_never_verifies_under_the_other_version(signed_as: int, read_as: int) -> None:
    entry, signature = _signed(signed_as)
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
    )
    assert verify_entry(entry, signature)
    assert not verify_entry(relabeled, signature)


@pytest.mark.parametrize("version", [1, 2])
def test_row_rebuild_recovers_the_signed_version(version: int) -> None:
    entry, signature = _signed(version)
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
        # A driver hands the timestamp back in its own spelling.
        "signed_at": entry.signed_at.replace("T", " "),
    }
    rebuilt = verified_audit_entry_from_row(row)
    assert rebuilt is not None
    assert rebuilt.payload_version == version
    assert rebuilt == entry


# ---------- the writer, on a real SQLite backend ----------


@pytest_asyncio.fixture
async def backend(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    backend = SqliteBackend(tmp_path / "payload-version.db", provisioned_settings())
    await backend.open()
    try:
        yield backend
    finally:
        await backend.close()


async def _insert_memory(backend, tx, memory_id: str, *, owner="alice", namespace="team-a", mode=640) -> None:
    await backend.memories.insert_memory(
        tx,
        memory_id=memory_id,
        content="unit content",
        category="facts",
        subcategory=None,
        metadata_json=json.dumps({"k": "v"}),
        quality_rating=75,
        owner_id=owner,
        namespace=namespace,
        permission_mode=mode,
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
        content="unit content",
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
async def test_writer_reads_access_fields_from_the_row(backend) -> None:
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_unit")
        await _write(backend, tx, "mem_unit")
    row = await _head(backend, "mem_unit")
    entry = verified_audit_entry_from_row(row)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == ""
    assert row["payload_hash"] == _v3_hash()


@pytest.mark.asyncio
async def test_writer_prefers_supplied_access_fields(backend) -> None:
    """A delete signs the locked pre-image, not whatever the row holds now."""
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_unit")
        await _write(backend, tx, "mem_unit", owner_id="carol", namespace="team-c", permission_mode=600)
    row = await _head(backend, "mem_unit")
    assert row["payload_hash"] == _v3_hash(owner_id="carol", namespace="team-c", permission_mode=600)


@pytest.mark.asyncio
async def test_writer_fills_only_the_fields_not_supplied(backend) -> None:
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_unit")
        await _write(backend, tx, "mem_unit", permission_mode=600)
    row = await _head(backend, "mem_unit")
    assert row["payload_hash"] == _v3_hash(permission_mode=600)


@pytest.mark.asyncio
async def test_writer_falls_back_to_version_one_without_a_row(backend, caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="mnemos.audit.route_helper"):
        async with backend.transactional() as tx:
            await _write(backend, tx, "mem_unit")
    row = await _head(backend, "mem_unit")
    entry = verified_audit_entry_from_row(row)
    assert entry is not None and entry.payload_version == 1
    assert row["payload_hash"] == canonical_payload_hash(**_content_kwargs())
    assert any("payload version 1" in record.getMessage() for record in caplog.records)


@pytest.mark.asyncio
async def test_new_entry_chains_onto_the_pre_change_fixture_entry(backend) -> None:
    golden = legacy.golden_row()
    memory_id = legacy.GOLDEN["memory_id_str"]
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, memory_id)
        await backend.audit_chain.insert_audit_entry(
            tx, **{name: golden[name] for name in golden if name not in ("global_root", "global_seq")}
        )
    stored = await _head(backend, memory_id)
    assert verified_audit_entry_from_row(stored).payload_version == 1

    async with backend.transactional() as tx:
        await _write(backend, tx, memory_id, op="update")
    head = await _head(backend, memory_id)
    entry = verified_audit_entry_from_row(head)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == ""
    assert head["prev_entry_id"] == golden["entry_id"]
    assert bytes(head["prev_entry_hash"]).hex() == legacy.GOLDEN["entry_hash"]


@pytest.mark.asyncio
async def test_configured_writer_takes_access_fields_from_the_snapshot(backend, monkeypatch) -> None:
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_configured_audit_entry

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setattr(
        "mnemos.core.config.get_settings",
        lambda: SimpleNamespace(server=SimpleNamespace(session_secret=MATERIAL.hex())),
    )
    async with backend.transactional() as tx:
        await _insert_memory(backend, tx, "mem_unit")
    async with backend.transactional() as tx:
        snapshot = await fetch_audit_snapshot(tx, "mem_unit")
        assert {snapshot["owner_id"], snapshot["namespace"], snapshot["permission_mode"]} == {"alice", "team-a", 640}
        # The row is gone by the time the entry is written.
        await tx.conn.execute("DELETE FROM memories WHERE id = ?", ("mem_unit",))
        await write_configured_audit_entry(
            backend, tx, op="delete", memory_id_str="mem_unit", snapshot=snapshot, writer_id="alice"
        )
    row = await _head(backend, "mem_unit")
    entry = verified_audit_entry_from_row(row)
    assert entry is not None and entry.payload_version == 3
    assert entry.actor == ""
    assert row["payload_hash"] == _v3_hash()
