"""Signed audit payload version (MNEMOS 8, V8-O02, actor V8-O08 J9) — six-engine contract.

The signed audit payload covers owner, namespace and permission mode as
payload version 2; entries signed before payload versions existed are
version 1 and must keep verifying. This contract proves both on every
shipped engine, through the engine's own repositories and drivers:

1. an entry written for a stored memory is version 2 and its payload hash
   is the version 2 canonical hash over the row as the engine returns it
   (so each driver's owner / namespace / permission-mode shapes sign to
   the same bytes);
2. a permission-mode change is attested by the next entry, which chains
   onto the previous one;
3. an entry signed in the pre-version format, stored and read back
   through the engine, verifies as version 1 and a new version 2 entry
   chains onto it;
4. the locked pre-image read for a destructive mutation carries the three
   access columns, and they are what gets signed after the row is gone;
5. with no row and no supplied access fields the entry is version 1;
6. the default (best-effort) write path, which isolates the audit SQL in
   a savepoint, signs version 2 as well.

Runs on SQLite always, and on every engine whose DSN variable is set
(``MNEMOS_TEST_POSTGRES_DSN``, ``MNEMOS_TEST_MYSQL_DSN``,
``MNEMOS_TEST_MARIADB_DSN``, ``MNEMOS_TEST_ORACLE_DSN``,
``MNEMOS_TEST_DB2_DSN``); an arm without its variable skips and names it.
Every id carries a per-run tag and every row is removed before and after
each case, so reruns and concurrent runs on a shared database stay clean.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

import pytest
import pytest_asyncio

from mnemos.audit import (
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    canonical_payload_hash,
    entry_hash,
    memory_id_to_audit_bytes,
    verified_audit_entry_from_row,
    write_audit_entry,
)
from tests.persistence import _audit_payload_v1 as legacy
from tests.persistence._provenance_support import (
    ENGINE_PARAMS,
    RUN_TAG,
    chain_rows,
    memory_kwargs,
    metadata_dict,
    open_engine,
    purge_memory,
    root_visibility,
    run_id,
    signing_material,
    use_signing_material,
)

OWNER = f"apv-owner-{RUN_TAG}"
NAMESPACE = f"apv-ns-{RUN_TAG}"
WRITER = f"apv-writer-{RUN_TAG}"
MATERIAL = signing_material("audit-payload-version")
CONTENT = "audit payload version contract content"
METADATA = {"src": "audit-payload-version-contract", "n": 1}


@pytest_asyncio.fixture(params=ENGINE_PARAMS)
async def backend(request: Any, tmp_path: Any) -> AsyncIterator[Any]:
    async for opened in open_engine(request.param, tmp_path):
        yield opened


async def _insert(backend: Any, memory_id: str, *, permission_mode: int = 640) -> None:
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            **memory_kwargs(
                memory_id,
                owner_id=OWNER,
                namespace=NAMESPACE,
                permission_mode=permission_mode,
                content=CONTENT,
                metadata=METADATA,
            ),
        )


async def _read(backend: Any, memory_id: str) -> dict[str, Any]:
    async with backend.transactional() as tx:
        row = await backend.memories.get_memory(tx, memory_id, visibility=root_visibility())
    assert row is not None
    return dict(row)


async def _write(backend: Any, memory_id: str, *, op: str = "create", required: bool = True) -> None:
    async with backend.transactional() as tx:
        await write_audit_entry(
            backend,
            tx,
            op=op,
            memory_id_str=memory_id,
            content=CONTENT,
            category="facts",
            subcategory=None,
            metadata=METADATA,
            embedding=None,
            writer_id=WRITER,
            session_secret=MATERIAL,
            required=required,
        )


def _expected_hash(memory_id: str, row: dict[str, Any], actor: str = "") -> bytes:
    """The current-version hash over the row exactly as the engine returned it."""
    return canonical_payload_hash(
        memory_id=memory_id,
        content=CONTENT,
        category="facts",
        subcategory=None,
        metadata=METADATA,
        embedding=None,
        payload_version=PAYLOAD_VERSION_ACTOR,
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        permission_mode=row["permission_mode"],
        actor=actor,
    )


def _literal_hash(memory_id: str, *, permission_mode: int, actor: str = "") -> bytes:
    """The current-version hash over the values the contract wrote."""
    return canonical_payload_hash(
        memory_id=memory_id,
        content=CONTENT,
        category="facts",
        subcategory=None,
        metadata=METADATA,
        embedding=None,
        payload_version=PAYLOAD_VERSION_ACTOR,
        owner_id=OWNER,
        namespace=NAMESPACE,
        permission_mode=permission_mode,
        actor=actor,
    )


@pytest.mark.asyncio
async def test_entry_attests_owner_namespace_and_permission_mode(backend: Any) -> None:
    memory_id = run_id("apv", "attest")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id, permission_mode=640)
        await _write(backend, memory_id)
        rows = await chain_rows(backend, memory_id)
        assert len(rows) == 1
        entry = verified_audit_entry_from_row(rows[0])
        assert entry is not None, "the stored entry must verify"
        assert entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert entry.actor == ""
        stored = await _read(backend, memory_id)
        assert metadata_dict(stored["metadata"]) == METADATA
        payload_hash = bytes(rows[0]["payload_hash"])
        # The row as this engine's driver returns it signs to the same bytes
        # as the plain values the contract wrote.
        assert payload_hash == _expected_hash(memory_id, stored)
        assert payload_hash == _literal_hash(memory_id, permission_mode=640)
        # None of the three is optional: a different owner, namespace or
        # permission mode is a different signed payload.
        for field, other in (("owner_id", "someone-else"), ("namespace", "elsewhere"), ("permission_mode", 600)):
            assert payload_hash != _expected_hash(memory_id, {**stored, field: other}), field
        # And it is not the version 1 hash, which covers none of them.
        assert payload_hash != canonical_payload_hash(
            memory_id=memory_id, content=CONTENT, category="facts", subcategory=None, metadata=METADATA, embedding=None
        )
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_permission_mode_change_is_attested_and_chained(backend: Any) -> None:
    memory_id = run_id("apv", "chmod")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id, permission_mode=600)
        await _write(backend, memory_id)
        async with backend.transactional() as tx:
            updated = await backend.memories.update_memory(
                tx, memory_id, visibility=root_visibility(), fields={"permission_mode": 644}
            )
            assert updated is not None
        await _write(backend, memory_id, op="update")

        rows = await chain_rows(backend, memory_id)
        assert [row["op"] for row in rows] == ["update", "create"]
        head, first = rows
        first_entry = verified_audit_entry_from_row(first)
        head_entry = verified_audit_entry_from_row(head)
        assert first_entry is not None and head_entry is not None
        assert first_entry.payload_version == head_entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert bytes(first["payload_hash"]) == _literal_hash(memory_id, permission_mode=600)
        assert bytes(head["payload_hash"]) == _literal_hash(memory_id, permission_mode=644)
        assert bytes(head["payload_hash"]) == _expected_hash(memory_id, await _read(backend, memory_id))
        assert bytes(head["prev_entry_id"]) == bytes(first["entry_id"])
        assert bytes(head["prev_entry_hash"]) == entry_hash(first_entry, bytes(first["signature"]))
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_pre_version_entry_keeps_verifying_and_is_chained_onto(backend: Any) -> None:
    memory_id = run_id("apv", "legacy")
    await purge_memory(backend, memory_id)
    try:
        await _insert(backend, memory_id, permission_mode=640)
        # One entry signed exactly as a build before payload versions did.
        old = legacy.sign_legacy_row(
            entry_id=uuid.uuid4().bytes,
            memory_key=memory_id_to_audit_bytes(memory_id),
            op="create",
            payload_hash=legacy.legacy_payload_hash(
                memory_id=memory_id, content=CONTENT, category="facts", subcategory=None, metadata=METADATA
            ),
            writer_id=WRITER,
            material=MATERIAL,
            signed_at=datetime(2026, 11, 30, 12, 34, 56, 789012, tzinfo=timezone.utc).isoformat(),
        )
        async with backend.transactional() as tx:
            await backend.audit_chain.insert_audit_entry(tx, **old)

        stored = (await chain_rows(backend, memory_id))[0]
        stored_entry = verified_audit_entry_from_row(stored)
        assert stored_entry is not None, "an entry signed before payload versions must keep verifying"
        assert stored_entry.payload_version == PAYLOAD_VERSION_CONTENT
        assert entry_hash(stored_entry, bytes(stored["signature"])) == legacy.legacy_entry_hash(old)

        await _write(backend, memory_id, op="update")
        rows = await chain_rows(backend, memory_id)
        assert [row["op"] for row in rows] == ["update", "create"]
        head_entry = verified_audit_entry_from_row(rows[0])
        assert head_entry is not None and head_entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert bytes(rows[0]["prev_entry_id"]) == old["entry_id"]
        assert bytes(rows[0]["prev_entry_hash"]) == legacy.legacy_entry_hash(old)
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_destructive_mutation_signs_the_locked_pre_image(backend: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_configured_audit_entry
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    memory_id = run_id("apv", "delete")
    await purge_memory(backend, memory_id)
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    use_signing_material(monkeypatch, MATERIAL)
    try:
        await _insert(backend, memory_id, permission_mode=640)
        async with backend.transactional() as tx:
            snapshot = await fetch_audit_snapshot(tx, memory_id)
            assert snapshot is not None
            assert snapshot["owner_id"] == OWNER
            assert snapshot["namespace"] == NAMESPACE
            assert int(snapshot["permission_mode"]) == 640
            removed = await _Ops(tx, transaction_dialect(tx)).execute("DELETE FROM memories WHERE id = ?", memory_id)
            assert removed == 1
            await write_configured_audit_entry(
                backend, tx, op="delete", memory_id_str=memory_id, snapshot=snapshot, writer_id=WRITER
            )
        rows = await chain_rows(backend, memory_id)
        assert [row["op"] for row in rows] == ["delete"]
        entry = verified_audit_entry_from_row(rows[0])
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert entry.actor == ""
        assert bytes(rows[0]["payload_hash"]) == _literal_hash(memory_id, permission_mode=640)
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_entry_without_a_row_is_version_one(backend: Any) -> None:
    memory_id = run_id("apv", "norow")
    await purge_memory(backend, memory_id)
    try:
        await _write(backend, memory_id)
        rows = await chain_rows(backend, memory_id)
        assert len(rows) == 1
        entry = verified_audit_entry_from_row(rows[0])
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_CONTENT
        assert bytes(rows[0]["payload_hash"]) == canonical_payload_hash(
            memory_id=memory_id, content=CONTENT, category="facts", subcategory=None, metadata=METADATA, embedding=None
        )
    finally:
        await purge_memory(backend, memory_id)


@pytest.mark.asyncio
async def test_best_effort_write_path_signs_current_version(backend: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    memory_id = run_id("apv", "besteffort")
    await purge_memory(backend, memory_id)
    # Not ``required``: the write isolates its SQL in a savepoint, and the
    # access-field read happens inside it.
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    try:
        await _insert(backend, memory_id, permission_mode=604)
        await _write(backend, memory_id, required=False)
        rows = await chain_rows(backend, memory_id)
        assert len(rows) == 1, "the best-effort write must have stored its entry"
        entry = verified_audit_entry_from_row(rows[0])
        assert entry is not None and entry.payload_version == PAYLOAD_VERSION_ACTOR
        assert entry.actor == ""
        assert bytes(rows[0]["payload_hash"]) == _literal_hash(memory_id, permission_mode=604)
    finally:
        await purge_memory(backend, memory_id)
