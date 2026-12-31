"""Branch-coverage tests for the lineage report's remaining paths.

``tests/test_memory_lineage.py`` and
``tests/persistence/test_memory_lineage_contract.py`` cover the report end to
end on a real chain. This file drives the branches those suites never reach
and asserts the specific outcome of each: the failure code appended, the
status reported, or the value returned. Every test is SQLite or pure unit
level; none needs a database service.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
import pytest_asyncio
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit import lineage
from mnemos.audit.crypto import (
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_CONTENT,
    AuditEntry,
    canonical_payload_hash,
    derive_writer_keypair,
    merkle_leaf,
    merkle_root,
    sign_entry,
)
from mnemos.audit.lineage import (
    FAIL_INCLUSION,
    FAIL_LINK,
    FAIL_NOT_IN_WINDOW,
    FAIL_ORIGIN_INVALID,
    FAIL_ORIGIN_UNSIGNED,
    FAIL_STATE_DIFFERS,
    FAIL_UNTRUSTED_WRITER,
    FAIL_VERSION_GAP,
    STATUS_ABSENT,
    STATUS_FAILED,
    STATUS_OK,
    WARN_STATE_DIFFERS,
    WARN_VERSIONS_START_LATE,
    _check_chain,
    _check_state_and_origin,
    _check_versions,
    _iso,
    _read_row,
    _row_matches_payload,
    verify_memory_lineage,
)
from mnemos.audit.route_helper import memory_id_to_audit_bytes, write_audit_entry

MATERIAL = hashlib.sha256(b"lineage-branch-writer").digest()
ROOT_SEED = hashlib.sha256(b"lineage-branch-root").digest()
ROOT_PRIVATE = Ed25519PrivateKey.from_private_bytes(ROOT_SEED)
ROOT_PUBLIC = ROOT_PRIVATE.public_key().public_bytes_raw()
MEMORY_ID = "mem_lineage_branch"
WRITER = "unit"


def _root_visibility():
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    return VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id=None, group_ids=(), namespace=None)


def _ops(tx: Any) -> Any:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    return _Ops(tx, transaction_dialect(tx))


@pytest_asyncio.fixture
async def backend(tmp_path, monkeypatch):
    import mnemos.core.lifecycle as lifecycle
    from mnemos.persistence.sqlite import SqliteBackend
    from tests.persistence._embedding_dim import provisioned_settings

    opened = SqliteBackend(tmp_path / "lineage-branches.db", provisioned_settings())
    await opened.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", opened)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(ROOT_SEED).decode())
    metadata = {"origin": {"kind": "manual", "ref": "unit"}}
    async with opened.transactional() as tx:
        await opened.memories.insert_memory(
            tx,
            memory_id=MEMORY_ID,
            content="lineage branch content",
            category="facts",
            subcategory=None,
            metadata_json=json.dumps(metadata),
            quality_rating=75,
            owner_id="alice",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
        await write_audit_entry(
            opened,
            tx,
            op="create",
            memory_id_str=MEMORY_ID,
            content="lineage branch content",
            category="facts",
            subcategory=None,
            metadata=metadata,
            embedding=None,
            writer_id=WRITER,
            session_secret=MATERIAL,
            required=True,
        )
    try:
        yield opened
    finally:
        await opened.close()


async def _entry_ids(backend: Any, memory_id: str) -> list[bytes]:
    """Entry ids of one memory's chain, oldest first."""
    from tests.persistence._provenance_support import chain_rows

    return [bytes(row["entry_id"]) for row in reversed(await chain_rows(backend, memory_id))]


async def _seal(backend: Any, entry_ids: list[bytes], *, signer: Ed25519PrivateKey = ROOT_PRIVATE) -> bytes:
    """Seal exactly these entries as one window the way the sealer does."""
    marker = os.urandom(32)
    async with backend.transactional() as tx:
        await backend.audit_chain.stamp_window_with_root(
            tx, entry_ids=list(entry_ids), global_root=marker, starting_seq=1
        )
    async with backend.transactional() as tx:
        ordered = await backend.audit_chain.list_window_entries(tx, marker)
        assert len(ordered) == len(entry_ids)
        root = merkle_root([merkle_leaf(bytes(row["entry_id"]), bytes(row["signature"])) for row in ordered])
        moved = await _ops(tx).execute(
            "UPDATE memory_audit_chain SET global_root = ? WHERE global_root = ?", root, marker
        )
        assert moved == len(entry_ids)
        sealed = datetime.now(tz=timezone.utc)
        started = sealed - timedelta(seconds=1)
        await backend.audit_chain.insert_audit_root(
            tx,
            global_root=root,
            window_start=started.isoformat(),
            window_end=sealed.isoformat(),
            entry_count=len(entry_ids),
            root_signature=signer.sign(root),
            signer_pubkey=signer.public_key().public_bytes_raw(),
            sealed_at=sealed.isoformat(),
        )
        return root


async def _append_entry(backend: Any, memory_id: str, content: str) -> None:
    """Append one signed chain entry for a memory already in the store."""
    metadata = {"origin": {"kind": "manual", "ref": "unit"}}
    async with backend.transactional() as tx:
        await _ops(tx).execute("UPDATE memories SET content = ? WHERE id = ?", content, memory_id)
        await write_audit_entry(
            backend,
            tx,
            op="update",
            memory_id_str=memory_id,
            content=content,
            category="facts",
            subcategory=None,
            metadata=metadata,
            embedding=None,
            writer_id=WRITER,
            session_secret=MATERIAL,
            required=True,
        )


async def _report(backend: Any, memory_id: str, **kwargs: Any) -> dict[str, Any]:
    async with backend.transactional() as tx:
        return await verify_memory_lineage(
            backend,
            tx,
            memory_id=memory_id,
            visibility=_root_visibility(),
            trusted_root_pubkey=kwargs.pop("trusted_root_pubkey", ROOT_PUBLIC),
            trusted_session_secret=kwargs.pop("trusted_session_secret", MATERIAL),
            **kwargs,
        )


# ---------- pure helpers ----------


def test_iso_returns_none_for_a_missing_timestamp() -> None:
    assert _iso(None) is None


def test_iso_formats_a_timestamp_and_passes_a_plain_string_through() -> None:
    moment = datetime(2026, 12, 21, 1, 2, 3, tzinfo=timezone.utc)
    assert _iso(moment) == moment.isoformat()
    assert _iso("2026-12-21T01:02:03+00:00") == "2026-12-21T01:02:03+00:00"


# ---------- chain: the trusted-writer paths ----------


def _signed_row(
    memory_id: str,
    *,
    writer_id: str = WRITER,
    private: Ed25519PrivateKey | None = None,
    public: bytes | None = None,
) -> dict[str, Any]:
    """One signed chain row for a memory, with no predecessor."""
    if private is None or public is None:
        private, public = derive_writer_keypair(MATERIAL, writer_id)
    signed_at = "2026-12-21T00:00:00+00:00"
    entry = AuditEntry(
        entry_id=uuid.uuid4().bytes,
        memory_id=memory_id_to_audit_bytes(memory_id),
        prev_entry_id=None,
        prev_entry_hash=None,
        op="create",
        payload_hash=hashlib.sha256(b"payload").digest(),
        writer_id=writer_id,
        writer_pubkey=bytes(public),
        signed_at=signed_at,
    )
    return {
        "entry_id": entry.entry_id,
        "memory_id": entry.memory_id,
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": "create",
        "payload_hash": entry.payload_hash,
        "writer_id": writer_id,
        "writer_pubkey": bytes(public),
        "signature": sign_entry(entry, private),
        "signed_at": signed_at,
        "global_root": None,
        "global_seq": None,
        "actor": "",
    }


class _ChainRepo:
    def __init__(self, head: dict[str, Any]) -> None:
        self._head = head

    async def get_latest_audit_entry(self, tx: Any, audit_key: bytes) -> dict[str, Any]:
        return self._head

    async def get_audit_entry_by_id(self, tx: Any, entry_id: bytes) -> None:
        return None


class _ChainBackend:
    def __init__(self, head: dict[str, Any]) -> None:
        self.audit_chain = _ChainRepo(head)


@pytest.mark.asyncio
async def test_explicit_writer_map_names_the_writer_and_the_key_matches() -> None:
    """A writer the explicit allowlist names with the right key is trusted."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        {WRITER: bytes(row["writer_pubkey"])},
        None,
        None,
    )
    assert failures == []
    assert section["status"] == STATUS_OK
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is True


@pytest.mark.asyncio
async def test_explicit_writer_map_naming_a_different_key_marks_the_writer_untrusted() -> None:
    """A writer the allowlist names under another key fails the trust check."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []
    _, other_public = derive_writer_keypair(MATERIAL, "other-writer")
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        {WRITER: bytes(other_public)},
        None,
        None,
    )
    assert failures == [FAIL_UNTRUSTED_WRITER]
    assert section["status"] == STATUS_FAILED
    assert rows[0]["_writer_trusted"] is False


@pytest.mark.asyncio
async def test_key_function_that_returns_the_expected_key_marks_the_writer_trusted() -> None:
    """The key function's non-None answer is compared with the stored key."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        None,
        lambda _writer_id: bytes(row["writer_pubkey"]),
    )
    assert failures == []
    assert section["status"] == STATUS_OK
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is True


@pytest.mark.asyncio
async def test_key_function_that_returns_none_marks_the_writer_untrusted() -> None:
    """A deployment with trusted material but no key for this writer fails closed."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        None,
        lambda _writer_id: None,
    )
    assert failures == [FAIL_UNTRUSTED_WRITER]
    assert section["status"] == STATUS_FAILED
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [ValueError("bad secret"), TypeError("bad type")])
async def test_key_function_that_raises_marks_the_writer_untrusted(error: Exception) -> None:
    """Both refused exception types fail the trust check rather than escaping."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []

    def _raise(_writer_id: str) -> bytes | None:
        raise error

    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        None,
        _raise,
    )
    assert failures == [FAIL_UNTRUSTED_WRITER]
    assert section["status"] == STATUS_FAILED
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is False


@pytest.mark.asyncio
async def test_session_secret_that_derives_marks_the_writer_trusted() -> None:
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        MATERIAL,
        None,
    )
    assert failures == []
    assert section["status"] == STATUS_OK
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is True


@pytest.mark.asyncio
async def test_session_secret_whose_derivation_raises_marks_the_writer_untrusted(monkeypatch) -> None:
    """A session secret the derivation refuses fails the report, not the walk."""
    row = _signed_row(MEMORY_ID)
    failures: list[str] = []
    warnings: list[str] = []

    def _refuse(_secret: bytes, _writer_id: str) -> Any:
        raise ValueError("cannot derive")

    monkeypatch.setattr(lineage, "derive_writer_keypair", _refuse)
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        MATERIAL,
        None,
    )
    assert failures == [FAIL_UNTRUSTED_WRITER]
    assert section["status"] == STATUS_FAILED
    assert rows[0]["_writer_checked"] is True
    assert rows[0]["_writer_trusted"] is False


@pytest.mark.asyncio
async def test_chain_entry_missing_its_previous_hash_is_a_broken_link() -> None:
    """A head with a predecessor id but no predecessor hash fails the link check."""
    row = _signed_row(MEMORY_ID)
    row["prev_entry_id"] = uuid.uuid4().bytes
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        None,
        None,
    )
    assert FAIL_LINK in failures
    assert section["status"] == STATUS_FAILED
    assert rows[0]["prev_entry_id"] is not None


@pytest.mark.asyncio
async def test_chain_entry_missing_its_previous_id_is_a_broken_link() -> None:
    """A head with a predecessor hash but no predecessor id fails the link check."""
    row = _signed_row(MEMORY_ID)
    row["prev_entry_hash"] = hashlib.sha256(b"previous").digest()
    failures: list[str] = []
    warnings: list[str] = []
    section, rows = await _check_chain(
        _ChainBackend(row),
        object(),
        memory_id_to_audit_bytes(MEMORY_ID),
        failures,
        warnings,
        None,
        None,
        None,
    )
    assert FAIL_LINK in failures
    assert section["status"] == STATUS_FAILED
    assert rows[0]["prev_entry_id"] is None


# ---------- merkle: the inclusion branches ----------


@pytest.mark.asyncio
async def test_window_listing_that_omits_a_sealed_member_reports_not_in_window(backend, monkeypatch) -> None:
    """A window that does not list a sealed member reports the entry as not in window."""
    ids = await _entry_ids(backend, MEMORY_ID)
    root = await _seal(backend, ids)

    original = backend.audit_chain.list_window_entries

    async def _listing(tx: Any, global_root: bytes) -> list[dict[str, Any]]:
        rows = await original(tx, global_root)
        return [row for row in rows if bytes(row["entry_id"]) != ids[0]]

    monkeypatch.setattr(backend.audit_chain, "list_window_entries", _listing)
    report = await _report(backend, MEMORY_ID)
    assert FAIL_NOT_IN_WINDOW in report["failures"]
    assert report["merkle"]["status"] == STATUS_FAILED
    window = next(item for item in report["merkle"]["windows"] if item["global_root"] == root.hex())
    assert window["entries"] == [{"entry_id": ids[0].hex(), "leaf_index": None, "inclusion_valid": False}]


# ---------- current state and origin ----------


@pytest.mark.asyncio
async def test_malformed_origin_is_origin_invalid_and_leaves_the_row_state_alone(backend) -> None:
    """A stored origin that fails validation is named and reported as failed."""
    memory_id = "mem_bad_origin"
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="content",
            category="facts",
            subcategory=None,
            metadata_json=json.dumps({"origin": {"kind": "bogus", "ref": "x"}}),
            quality_rating=75,
            owner_id="alice",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
    failures: list[str] = []
    warnings: list[str] = []
    async with backend.transactional() as tx:
        state, origin = await _check_state_and_origin(tx, memory_id, [], failures, warnings)
    assert failures == [FAIL_ORIGIN_INVALID]
    assert origin == {"status": STATUS_FAILED, "origin": None, "signed": False}
    assert state["status"] == "not_checked"


@pytest.mark.asyncio
async def test_valid_origin_without_a_head_signature_is_origin_unsigned(backend) -> None:
    """A well-formed origin with no verified head is not attested."""
    failures: list[str] = []
    warnings: list[str] = []
    async with backend.transactional() as tx:
        state, origin = await _check_state_and_origin(tx, MEMORY_ID, [], failures, warnings)
    assert failures == [FAIL_ORIGIN_UNSIGNED]
    assert origin["status"] == STATUS_FAILED
    assert origin["signed"] is False
    assert origin["origin"] == {"kind": "manual", "ref": "unit"}
    assert state["status"] == "not_checked"


@pytest.mark.asyncio
async def test_row_edited_behind_the_chain_reports_state_differs(backend) -> None:
    """A row whose content changed after signing fails the state check."""
    async with backend.transactional() as tx:
        changed = await _ops(tx).execute(
            "UPDATE memories SET content = ? WHERE id = ?", "edited behind the chain", MEMORY_ID
        )
        assert changed == 1
    report = await _report(backend, MEMORY_ID)
    assert report["verified"] is False
    assert FAIL_STATE_DIFFERS in report["failures"]
    assert WARN_STATE_DIFFERS in report["warnings"]
    assert report["current_state"]["status"] == "differs_from_head"
    assert report["origin"]["status"] == STATUS_FAILED and report["origin"]["signed"] is False


# ---------- _read_row ----------


@pytest.mark.asyncio
async def test_read_row_returns_none_for_a_missing_row(backend) -> None:
    async with backend.transactional() as tx:
        assert await _read_row(tx, "mem_does_not_exist") is None


@pytest.mark.asyncio
async def test_read_row_decodes_byte_metadata_and_awaits_readable_columns(monkeypatch) -> None:
    """Byte metadata is decoded, text metadata parsed, streams awaited."""

    async def _read_text() -> str:
        return "stream content"

    class _AsyncReader:
        def read(self) -> Any:
            return _read_text()

    async def _snapshot(tx: Any, memory_id: str, *, lock: bool = True) -> dict[str, Any]:
        return {
            "content": _AsyncReader(),
            "metadata": b'{"a": 1}',
            "embedding": b"\x00" * 4,
            "owner_id": "alice",
        }

    async def _text(tx: Any, memory_id: str) -> str:
        return "[0]"

    monkeypatch.setattr(lineage, "fetch_audit_snapshot", _snapshot)
    monkeypatch.setattr(lineage, "fetch_vector_text", _text)
    row = await _read_row(object(), "mem_x")
    assert row is not None
    assert row["content"] == "stream content"
    assert row["metadata"] == {"a": 1}
    assert row["embedding"] == b"\x00" * 4
    assert row["embedding_text"] == "[0]"


@pytest.mark.asyncio
async def test_read_row_parses_text_and_blank_metadata(monkeypatch) -> None:
    async def _snapshot(tx: Any, memory_id: str, *, lock: bool = True) -> dict[str, Any]:
        return {
            "content": "c",
            "metadata": '{ "a": 2 }' if memory_id == "mem_json" else "   ",
            "embedding": None,
            "owner_id": "alice",
        }

    monkeypatch.setattr(lineage, "fetch_audit_snapshot", _snapshot)
    parsed = await _read_row(object(), "mem_json")
    assert parsed is not None and parsed["metadata"] == {"a": 2}
    blank = await _read_row(object(), "mem_blank")
    assert blank is not None and blank["metadata"] == {}


@pytest.mark.asyncio
async def test_read_row_clears_metadata_that_is_not_json(monkeypatch) -> None:
    async def _snapshot(tx: Any, memory_id: str, *, lock: bool = True) -> dict[str, Any]:
        return {"content": "c", "metadata": "{not json", "embedding": None, "owner_id": "alice"}

    monkeypatch.setattr(lineage, "fetch_audit_snapshot", _snapshot)
    invalid = await _read_row(object(), "mem_bad")
    assert invalid is not None and invalid["metadata"] is None


@pytest.mark.asyncio
async def test_read_row_leaves_non_text_metadata_as_it_arrived(monkeypatch) -> None:
    """Metadata already handed back as a mapping (or None) is passed through untouched."""

    async def _snapshot(tx: Any, memory_id: str, *, lock: bool = True) -> dict[str, Any]:
        metadata = {"a": 3} if memory_id == "mem_map" else None
        return {"content": "c", "metadata": metadata, "embedding": None, "owner_id": "alice"}

    monkeypatch.setattr(lineage, "fetch_audit_snapshot", _snapshot)
    mapped = await _read_row(object(), "mem_map")
    assert mapped is not None and mapped["metadata"] == {"a": 3}
    empty = await _read_row(object(), "mem_none")
    assert empty is not None and empty["metadata"] is None


# ---------- _row_matches_payload ----------


def _match_values(**overrides: Any) -> dict[str, Any]:
    values: dict[str, Any] = {
        "content": "c",
        "category": "facts",
        "subcategory": None,
        "metadata": {"a": 1},
        "embedding": None,
        "owner_id": "alice",
        "namespace": "default",
        "permission_mode": 600,
    }
    values.update(overrides)
    return values


def _access_hash(values: dict[str, Any], *, embedding: bytes | None = None) -> bytes:
    return canonical_payload_hash(
        memory_id="m",
        content=values["content"],
        category=values["category"],
        subcategory=values["subcategory"],
        metadata=values["metadata"],
        embedding=embedding,
        payload_version=PAYLOAD_VERSION_ACCESS,
        owner_id=values["owner_id"],
        namespace=values["namespace"],
        permission_mode=values["permission_mode"],
    )


def test_row_match_ignores_an_embedding_that_cannot_be_normalized() -> None:
    values = _match_values(embedding=[float("nan")])
    expected = _access_hash(values)
    assert _row_matches_payload("m", values, PAYLOAD_VERSION_ACCESS, expected) is True
    assert _row_matches_payload("m", _match_values(embedding=object()), PAYLOAD_VERSION_ACCESS, expected) is True


def test_row_match_returns_false_when_the_payload_hash_is_refused() -> None:
    values = _match_values(permission_mode=600.5)
    expected = _access_hash(_match_values())
    assert _row_matches_payload("m", values, PAYLOAD_VERSION_ACCESS, expected) is False


def test_row_match_returns_false_for_an_unsupported_payload_version() -> None:
    values = _match_values()
    expected = canonical_payload_hash(
        memory_id="m",
        content="c",
        category="facts",
        subcategory=None,
        metadata={"a": 1},
        embedding=None,
        payload_version=PAYLOAD_VERSION_CONTENT,
    )
    assert _row_matches_payload("m", values, PAYLOAD_VERSION_CONTENT, expected) is True
    assert _row_matches_payload("m", values, 7, expected) is False


# ---------- versions ----------


@pytest.mark.asyncio
async def test_version_check_reports_absent_for_an_empty_history() -> None:
    class _Versions:
        async def list_memory_versions(self, tx, memory_id, branch, visibility):
            return []

    backend = SimpleNamespace(memory_versions=_Versions())
    failures: list[str] = []
    warnings: list[str] = []
    section = await _check_versions(backend, object(), "mem_x", _root_visibility(), failures, warnings)
    assert section == {
        "status": STATUS_ABSENT,
        "branch": lineage.LINEAGE_BRANCH,
        "count": 0,
        "first": None,
        "last": None,
        "gaps": [],
    }
    assert failures == []
    assert warnings == []


@pytest.mark.asyncio
async def test_version_check_flags_duplicates_and_a_late_start() -> None:
    class _Versions:
        async def list_memory_versions(self, tx, memory_id, branch, visibility):
            return [{"version_num": 2}, {"version_num": 2}, {"version_num": 4}]

    backend = SimpleNamespace(memory_versions=_Versions())
    failures: list[str] = []
    warnings: list[str] = []
    section = await _check_versions(backend, object(), "mem_x", _root_visibility(), failures, warnings)
    assert failures == [FAIL_VERSION_GAP]
    assert warnings == [WARN_VERSIONS_START_LATE]
    assert section["status"] == STATUS_FAILED
    assert section["count"] == 3
    assert section["first"] == 2 and section["last"] == 4
    assert section["gaps"] == [3]
    assert section["duplicates"] == [2]


@pytest.mark.asyncio
async def test_version_check_accepts_a_contiguous_history_starting_at_one() -> None:
    class _Versions:
        async def list_memory_versions(self, tx, memory_id, branch, visibility):
            return [{"version_num": 1}, {"version_num": 2}]

    backend = SimpleNamespace(memory_versions=_Versions())
    failures: list[str] = []
    warnings: list[str] = []
    section = await _check_versions(backend, object(), "mem_x", _root_visibility(), failures, warnings)
    assert section["status"] == STATUS_OK
    assert failures == [] and warnings == []


# ---------- end to end on SQLite ----------


@pytest.mark.asyncio
async def test_healthy_chain_with_session_secret_verifies(backend) -> None:
    """The session-secret trust path agrees with the stored writer key."""
    report = await _report(backend, MEMORY_ID)
    assert report["verified"] is True
    assert report["trust"]["writers"][0]["checked"] is True
    assert report["trust"]["writers"][0]["trusted"] is True


@pytest.mark.asyncio
async def test_unsealed_chain_without_a_root_key_warns_only_that_it_is_unsealed(backend) -> None:
    """With no sealed window there is no root key to compare, so no warning names one."""
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=None)
    assert report["verified"] is True
    assert report["warnings"] == ["entries_not_yet_sealed"]


@pytest.mark.asyncio
async def test_sealed_chain_without_a_root_key_warns_that_the_root_key_is_unknown(backend) -> None:
    """A sealed window with no trusted root key says the signer was not compared."""
    ids = await _entry_ids(backend, MEMORY_ID)
    await _seal(backend, ids)
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=None)
    assert report["verified"] is True
    assert "root_key_not_loaded" in report["warnings"]
    assert report["merkle"]["windows"][0]["signer_is_current_root_key"] is None


@pytest.mark.asyncio
async def test_a_sealed_chain_verifies_with_the_session_secret(backend) -> None:
    """A sealed window verifies against the stored root key and the session secret."""
    ids = await _entry_ids(backend, MEMORY_ID)
    root = await _seal(backend, ids)
    report = await _report(backend, MEMORY_ID)
    assert report["verified"] is True
    assert report["merkle"]["status"] == STATUS_OK
    windows = {item["global_root"]: item for item in report["merkle"]["windows"]}
    assert windows[root.hex()]["root_matches"] is True
    assert windows[root.hex()]["root_signature_valid"] is True
    assert windows[root.hex()]["signer_is_current_root_key"] is True
    assert all(item["inclusion_valid"] for item in windows[root.hex()]["entries"])


@pytest.mark.asyncio
async def test_unsealed_chain_reports_pending_merkle(backend) -> None:
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=None)
    assert report["merkle"]["status"] == "pending"
    assert report["verified"] is True


@pytest.mark.asyncio
async def test_a_window_signed_by_another_root_key_is_refused(backend) -> None:
    """A window sealed by a key the deployment does not trust fails the report."""
    ids = await _entry_ids(backend, MEMORY_ID)
    await _seal(backend, ids)
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=os.urandom(32))
    assert report["verified"] is False
    assert "merkle_root_signed_by_foreign_key" in report["failures"]
    assert report["merkle"]["windows"][0]["signer_is_current_root_key"] is False
    assert report["trust"]["status"] == STATUS_FAILED


@pytest.mark.asyncio
async def test_a_single_chain_row_without_a_predecessor_is_complete(backend) -> None:
    """One unsealed entry is a complete chain with no link to verify."""
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=None)
    assert report["chain"]["complete"] is True
    assert report["chain"]["links_valid"] is True
    assert report["chain"]["entries"][0]["link_valid"] is None
    assert FAIL_LINK not in report["failures"]


@pytest.mark.asyncio
async def test_healthy_lineage_carries_the_origin_and_version_sections(backend) -> None:
    report = await _report(backend, MEMORY_ID, trusted_root_pubkey=None)
    assert report["origin"]["status"] == STATUS_OK
    assert report["origin"]["signed"] is True
    assert report["origin"]["origin"] == {"kind": "manual", "ref": "unit"}
    assert report["versions"]["status"] in {STATUS_ABSENT, STATUS_OK}
    assert report["current_state"]["status"] == "matches_head"


@pytest.mark.asyncio
async def test_inclusion_proof_that_fails_is_reported(backend, monkeypatch) -> None:
    """A proof that does not verify for a member of a matching window fails inclusion."""
    await _append_entry(backend, MEMORY_ID, "second revision")
    ids = await _entry_ids(backend, MEMORY_ID)
    assert len(ids) == 2
    root = await _seal(backend, ids)

    proofs = lineage.merkle_proof

    def _sibling_proof(leaves: list[bytes], index: int) -> list[tuple[bytes, str]]:
        # A proof built for a different member still has the right shape; it
        # does not reconstruct this member's leaf up to the window root.
        return proofs(leaves, (index + 1) % len(leaves))

    monkeypatch.setattr(lineage, "merkle_proof", _sibling_proof)
    report = await _report(backend, MEMORY_ID)
    window = next(item for item in report["merkle"]["windows"] if item["global_root"] == root.hex())
    assert window["root_matches"] is True
    assert [item["inclusion_valid"] for item in window["entries"]] == [False, False]
    assert FAIL_INCLUSION in report["failures"]
    assert report["merkle"]["status"] == STATUS_FAILED
