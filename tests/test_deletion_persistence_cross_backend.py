"""Deletion records, dependent-row export and version groups on each live backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set (see ``tests/test_api_key_creation_cross_backend``).
Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.domain.portability import export as export_module
from mnemos.domain.portability.export import (
    _decode_deletion_log_cursor,
    _encode_deletion_log_cursor,
    export_memories,
)
from mnemos.persistence.deletion_log import DIRECT_DELETION_SYSTEM_ACTOR
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
ROOT_USER = UserContext(user_id="root", group_ids=[], role="root", namespace="work", authenticated=True)


async def _add(store, memory_id: str, *, group_id: str | None = None) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="plain text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="work",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="plain text",
            created=None,
            updated=None,
        )
        if group_id is not None:
            ops = _Ops(tx, transaction_dialect(tx))
            await ops.execute("UPDATE memories SET group_id = ? WHERE id = ?", group_id, memory_id)


async def _add_triple(store, memory_id: str | None, subject: str) -> str:
    triple_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject=subject,
            predicate="relates_to",
            obj="thing",
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=1.0,
            created=None,
            owner_id="alice",
            namespace="work",
        )
    return triple_id


async def _add_version(store, memory_id: str, *, group_id: str | None = None, version_num: int = 41) -> str:
    version_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        status = await store.memory_versions.insert_memory_version(
            tx,
            version_id=version_id,
            memory_id=memory_id,
            version_num=version_num,
            content="older text",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            verbatim_content=None,
            owner_id="alice",
            namespace="work",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            snapshot_at=None,
            snapshot_by="alice",
            change_type="update",
            commit_hash=uuid.uuid4().hex,
            parent_version_id=None,
            branch="side",
            merge_parents=[],
            group_id=group_id,
        )
    # A fixture row the store declined to write would make every later
    # assertion about it vacuous.
    assert status == "INSERT 0 1", status
    return version_id


async def _export_triples(store, memory_ids: list[str]) -> list[dict]:
    async with store.transactional() as tx:
        rows = await store.kg_triples.fetch_kg_triples_for_export(
            tx,
            memory_ids=memory_ids,
            effective_owner=None,
            effective_ns=None,
            include_unattached=True,
            hard_limit=1000,
            include_secrets=True,
        )
    return [dict(row) for row in rows]


async def _export_versions(store, memory_ids: list[str]) -> list[dict]:
    async with store.transactional() as tx:
        rows = await store.memory_versions.fetch_memory_versions_for_export(
            tx,
            memory_ids=memory_ids,
            effective_owner=None,
            effective_ns=None,
            hard_limit=1000,
            include_secrets=True,
        )
    return [dict(row) for row in rows]


@pytest.mark.asyncio
async def test_direct_deletion_without_requester_is_recorded(backend):  # noqa: F811
    _arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id)

    async with store.transactional() as tx:
        deleted = await store.memories.delete_memory(tx, memory_id, visibility=ROOT)
    assert deleted is not None
    assert deleted["verbatim_content"] == "plain text"
    assert "compressed_content" in dict(deleted)
    assert "metadata" in dict(deleted)

    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        rows = await ops.fetchall("SELECT requested_by, content_hash FROM deletion_log WHERE memory_id = ?", memory_id)
    assert [dict(row)["requested_by"] for row in rows] == [DIRECT_DELETION_SYSTEM_ACTOR]
    assert dict(rows[0])["content_hash"] == "not-recorded"


@pytest.mark.asyncio
async def test_deleted_memory_triples_do_not_export_as_standalone(backend):  # noqa: F811
    _arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id)
    attached = await _add_triple(store, memory_id, "attached")
    standalone = await _add_triple(store, None, "standalone")

    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")

    exported = {row["id"] for row in await _export_triples(store, [])}
    assert attached not in exported
    # A graph entry that never had a parent is still exportable.
    assert standalone in exported


@pytest.mark.asyncio
async def test_tombstoned_dependents_of_live_memory_do_not_export(backend):  # noqa: F811
    arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id)
    live_triple = await _add_triple(store, memory_id, "kept")
    gone_triple = await _add_triple(store, memory_id, "gone")
    live_version = await _add_version(store, memory_id, version_num=41)
    gone_version = await _add_version(store, memory_id, version_num=42)

    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        stored = await ops.fetchall(
            "SELECT id FROM memory_versions WHERE memory_id = ? AND branch = ?", memory_id, "side"
        )
        assert {str(dict(row)["id"]) for row in stored} == {live_version, gone_version}
        stamp = "2026-01-01 00:00:00" if arm == "sqlite" else datetime(2026, 1, 1)
        assert await ops.execute("UPDATE kg_triples SET deleted_at = ? WHERE id = ?", stamp, gone_triple) == 1
        version_key = "CAST(id AS TEXT)" if arm == "postgres" else "id"
        assert (
            await ops.execute(f"UPDATE memory_versions SET deleted_at = ? WHERE {version_key} = ?", stamp, gone_version)
            == 1
        )

    triples = {row["id"] for row in await _export_triples(store, [memory_id])}
    versions = {str(row["id"]) for row in await _export_versions(store, [memory_id])}
    assert live_triple in triples and gone_triple not in triples
    assert live_version in versions and gone_version not in versions


@pytest.mark.asyncio
async def test_deletion_log_pages_advance_and_include_fresh_rows(backend, monkeypatch):  # noqa: F811
    _arm, store = backend
    memory_ids = [f"mem_{uuid.uuid4().hex[:12]}" for _ in range(3)]
    for memory_id in memory_ids:
        await _add(store, memory_id)
        async with store.transactional() as tx:
            await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")

    monkeypatch.setattr(export_module, "_EXPORT_SIDECAR_HARD_LIMIT", 1)
    seen: list[str] = []
    cursor: str | None = None
    for _page in range(6):
        async with store.transactional() as tx:
            envelope = await export_memories(
                store,
                tx,
                user=ROOT_USER,
                category=None,
                limit=1,
                offset=0,
                owner_id=None,
                namespace=None,
                include_sidecars=True,
                mpf_version="0.2",
                deletion_log_cursor=cursor,
            )
        seen.extend(entry["record_id"] for entry in envelope.deletion_log or [])
        cursor = envelope.deletion_log_next_cursor
        if cursor is None:
            break
    # Every record appears exactly once, including rows written just before
    # the first page was read, and the walk terminates.
    assert cursor is None
    assert sorted(seen) == sorted(memory_ids)


@pytest.mark.parametrize("row_id", ["0f8fad5bd9cb469fa16570867728950e", "0f8fad5b-d9cb-469f-a165-70867728950e", "42"])
def test_deletion_log_cursor_preserves_backend_row_id(row_id):
    token = _encode_deletion_log_cursor(
        "2026-01-01T00:00:00+00:00",
        row_id,
        export_as_of="2026-01-02T00:00:00+00:00",
    )
    assert _decode_deletion_log_cursor(token)["id"] == row_id


@pytest.mark.parametrize("row_id", ["", "not-an-id", "1; DROP", "-5", "4" * 40])
def test_deletion_log_cursor_rejects_unrecognized_row_id(row_id):
    from fastapi import HTTPException

    token = _encode_deletion_log_cursor(
        "2026-01-01T00:00:00+00:00",
        row_id or "x",
        export_as_of="2026-01-02T00:00:00+00:00",
    )
    with pytest.raises(HTTPException):
        _decode_deletion_log_cursor(token)


@pytest.mark.asyncio
async def test_version_group_survives_preserving_restore(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id, group_id="team-now")
    version_id = await _add_version(store, memory_id, group_id="team-then")

    exported = {str(row["id"]): row for row in await _export_versions(store, [memory_id])}
    assert exported[version_id]["group_id"] == "team-then"

    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)
    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute("DELETE FROM memories WHERE id = ?", memory_id)
        await ops.execute("DELETE FROM memory_versions WHERE memory_id = ?", memory_id)

    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    restored = {str(row["id"]): row for row in await _export_versions(store, [memory_id])}
    assert restored[version_id]["group_id"] == "team-then"
