"""Deletion records, direct deletion, restore fidelity and export bounds on each backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set; Oracle and Db2 are collected by
``tests/test_portability_oracle_db2_live``.
"""

from __future__ import annotations

import base64
import json
import os
import uuid
from datetime import datetime, timezone

import pytest
from fastapi import HTTPException

from mnemos.core.auth_context import UserContext
from mnemos.domain.deletion_fence import deleted_memory_ids
from mnemos.domain.portability import export as export_module
from mnemos.domain.portability.export import export_memories
from mnemos.domain.portability.snapshots import fetch_snapshot_page, open_export_snapshot
from mnemos.domain.portability.stream import stream_export, stream_export_records
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, hard_delete_target, transaction_dialect
from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
ROOT_USER = UserContext(user_id="root", group_ids=[], role="root", namespace="work", authenticated=True)
MARKED = json.dumps({"secret_vaulted": True})


def _id() -> str:
    return f"mem_{uuid.uuid4().hex[:12]}"


async def _add(store, memory_id: str, *, metadata: str = "{}", owner: str = "alice") -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="plain text",
            category="facts",
            subcategory=None,
            metadata_json=metadata,
            quality_rating=75,
            owner_id=owner,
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


async def _triple(store, memory_id: str | None) -> str:
    triple_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject="subject",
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


async def _ops_do(store, sql: str, *params):
    async with store.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


async def _rows(store, sql: str, *params) -> list[dict]:
    async with store.transactional() as tx:
        return [dict(row) for row in await _Ops(tx, transaction_dialect(tx)).fetchall(sql, *params)]


async def _delete(store, memory_id: str):
    async with store.transactional() as tx:
        return await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")


async def _record_source(store, memory_id: str) -> str:
    rows = await _rows(store, "SELECT source FROM deletion_log WHERE memory_id = ?", memory_id)
    assert len(rows) == 1
    value = rows[0]["source"]
    if hasattr(value, "read"):
        value = value.read()
        if hasattr(value, "__await__"):
            value = await value
    return str(value)


async def _soft_mark(store, memory_id: str) -> None:
    await _ops_do(store, "UPDATE memories SET deleted_at = ? WHERE id = ?", _now(store), memory_id)


def _now(store):
    now = datetime.now(timezone.utc)
    name = type(store).__name__
    if name == "SqliteBackend":
        return now.isoformat()
    return now if name == "PostgresBackend" else now.replace(tzinfo=None)


async def _erase_scope(store, owner: str) -> None:
    async with store.transactional() as tx:
        await hard_delete_target(
            tx,
            {
                "id": str(uuid.uuid4()),
                "target_user_id": owner,
                "target_namespace": "work",
                "requested_by": "root",
                "requested_at": None,
                "request_kind": "gdpr_wipe",
                "notes": None,
            },
        )


async def _exported_record_ids(store, *, include_secrets: bool) -> set[str]:
    async with store.transactional() as tx:
        rows = await store.memories.fetch_deletion_log_for_export(
            tx, effective_owner=None, effective_ns=None, hard_limit=1000, include_secrets=include_secrets
        )
    return {str(row["memory_id"]) for row in rows}


# ── Deletion records of vault-designated memories ────────────────────────────


@pytest.mark.asyncio
async def test_default_export_leaves_designated_deletion_records_out(backend):  # noqa: F811
    _arm, store = backend
    marked, plain = _id(), _id()
    await _add(store, marked, metadata=MARKED)
    await _add(store, plain)
    await _delete(store, marked)
    await _delete(store, plain)

    default = await _exported_record_ids(store, include_secrets=False)
    assert plain in default and marked not in default
    assert {marked, plain} <= await _exported_record_ids(store, include_secrets=True)
    async with store.transactional() as tx:
        # The record still holds the deletion in effect.
        assert await deleted_memory_ids(store, [marked], tx=tx) == {marked}
    async with store.transactional() as tx:
        envelope = await export_memories(
            store,
            tx,
            user=ROOT_USER,
            category=None,
            limit=100,
            offset=0,
            owner_id="alice",
            namespace="work",
            include_sidecars=True,
            mpf_version="0.3",
        )
    ids = {entry["record_id"] for entry in envelope.deletion_log or []}
    assert plain in ids and marked not in ids


@pytest.mark.asyncio
async def test_scope_erasure_record_keeps_the_designation(backend):  # noqa: F811
    _arm, store = backend
    owner = f"u{uuid.uuid4().hex[:10]}"
    marked, plain = _id(), _id()
    await _add(store, marked, metadata=MARKED, owner=owner)
    await _add(store, plain, owner=owner)
    await _soft_mark(store, marked)
    await _soft_mark(store, plain)
    await _erase_scope(store, owner)

    assert VAULT_DELETION_SOURCE in await _record_source(store, marked)
    assert VAULT_DELETION_SOURCE not in await _record_source(store, plain)


async def _archive(store, memory_id: str) -> None:
    async with store.transactional() as tx:
        await store.memories.restore_memory_archive(
            tx,
            memory_id,
            {"memory": {"id": memory_id, "content": "body", "metadata": {"secret_vaulted": True}}},
        )


@pytest.mark.asyncio
async def test_designation_held_only_by_the_archive_entry_reaches_the_record(backend):  # noqa: F811
    _arm, store = backend
    owner = f"u{uuid.uuid4().hex[:10]}"
    direct, swept = _id(), _id()
    await _add(store, direct)
    await _add(store, swept, owner=owner)
    await _archive(store, direct)
    await _archive(store, swept)
    await _delete(store, direct)
    await _soft_mark(store, swept)
    await _erase_scope(store, owner)

    assert VAULT_DELETION_SOURCE in await _record_source(store, direct)
    assert VAULT_DELETION_SOURCE in await _record_source(store, swept)


@pytest.mark.asyncio
async def test_run_rollback_record_keeps_the_designation(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _id()
    await _add(store, memory_id, metadata=MARKED)
    async with store.transactional() as tx:
        run_id = await store.morpheus.begin_run(
            tx, triggered_by="api", window_hours=24, cluster_min_size=1, config={}, namespace=None
        )
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memories SET morpheus_run_id = ?, provenance = 'morpheus_local' WHERE id = ?",
            run_id,
            memory_id,
        )
        await store.morpheus.finish_run(tx, run_id)
        await store.morpheus.rollback_run(tx, run_id, requested_by="root")

    assert VAULT_DELETION_SOURCE in await _record_source(store, memory_id)


# ── Direct deletion ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_direct_deletion_leaves_a_soft_deleted_row_alone(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    await _soft_mark(store, memory_id)

    async with store.transactional() as tx:
        assert await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"quality_rating": 90}) is None
    assert await _delete(store, memory_id) is None
    assert await _rows(store, "SELECT id, quality_rating FROM memories WHERE id = ?", memory_id) == [
        {"id": memory_id, "quality_rating": 75}
    ]
    assert not await _rows(store, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", memory_id)


@pytest.mark.asyncio
async def test_direct_deletion_takes_the_graph_rows_with_it(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    triple_id = await _triple(store, memory_id)
    await _archive(store, memory_id)
    assert await _delete(store, memory_id) is not None

    assert not await _rows(store, "SELECT id FROM kg_triples WHERE id = ? AND deleted_at IS NULL", triple_id)
    # A delete that keeps the row keeps its archive entry, which holds the body.
    kept = bool(await _rows(store, "SELECT id FROM memories WHERE id = ?", memory_id))
    assert bool(await _rows(store, "SELECT id FROM memory_archive WHERE id = ?", memory_id)) == kept


@pytest.mark.asyncio
async def test_soft_delete_reaches_an_archived_memory(backend):  # noqa: F811
    _arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    await _archive(store, memory_id)
    async with store.transactional() as tx:
        assert await store.memories.soft_delete_memory(tx, memory_id, visibility=ROOT) is not None


# ── Export bounds ────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [stream_export, stream_export_records])
async def test_unattached_graph_rows_are_streamed_once(backend, stream):  # noqa: F811
    arm, store = backend
    if arm == "db2":
        pytest.skip("Db2 refuses read-only transactions, which streaming export requires")
    owner = f"u{uuid.uuid4().hex[:10]}"
    for _ in range(3):
        await _add(store, _id(), owner=owner)
    triple_id = await _triple(store, None)
    lines = [
        json.loads(line)
        async for line in stream(
            store,
            user=ROOT_USER,
            category=None,
            limit=1,
            offset=0,
            owner_id=None,
            namespace=None,
            include_sidecars=True,
            include_unattached_kg=True,
        )
    ]
    assert lines[-1]["export_complete"]
    seen = [row for line in lines for row in line.get("kg_triples") or [] if row["id"] == triple_id]
    assert len(seen) == 1


@pytest.mark.asyncio
async def test_snapshot_opens_only_with_every_deletion_record(backend, monkeypatch):  # noqa: F811
    arm, store = backend
    if arm == "db2":
        pytest.skip("Db2 refuses read-only transactions, which snapshots require")
    memory_ids = [_id() for _ in range(4)]
    for memory_id in memory_ids:
        await _add(store, memory_id)
        await _delete(store, memory_id)
    await _add(store, _id())
    scope = {"user": ROOT_USER, "owner_id": "alice", "namespace": "work", "include_sidecars": True}
    with monkeypatch.context() as capped:
        capped.setattr(export_module, "_EXPORT_SIDECAR_HARD_LIMIT", 2)
        with pytest.raises(HTTPException) as refused:
            await open_export_snapshot(store, mpf_version="0.3", **scope)
    assert refused.value.status_code == 413
    opened = await open_export_snapshot(store, mpf_version="0.3", **scope)
    page = await fetch_snapshot_page(store, opened["snapshot_id"], None, user=ROOT_USER)
    assert page["tombstone_count"] >= 4
    assert len(page["deletion_log"]) == page["tombstone_count"]
    assert set(memory_ids) <= {entry["record_id"] for entry in page["deletion_log"]}


@pytest.mark.asyncio
async def test_bundle_tombstones_reach_the_file_page_by_page(backend, tmp_path, monkeypatch):  # noqa: F811
    _arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    await _delete(store, memory_id)
    async with store.transactional() as tx:
        rows = await store.memories.fetch_deletion_log_for_export(
            tx, effective_owner=None, effective_ns=None, hard_limit=10
        )
    real = store.memories.fetch_deletion_log_for_export
    template = dict(rows[0])
    on_disk: list[int] = []

    async def two_pages(tx, **query):
        if query.get("cursor_id") is None:
            return [{**template, "id": str(uuid.uuid4()), "memory_id": _id()} for _ in range(1001)]
        files = list((tmp_path / "bundle").rglob("tombstones.jsonl"))
        on_disk.append(sum(path.stat().st_size for path in files))
        return []

    monkeypatch.setattr(store.memories, "fetch_deletion_log_for_export", two_pages)
    manifest = await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    monkeypatch.setattr(store.memories, "fetch_deletion_log_for_export", real)
    assert manifest["sidecars"]["tombstones"]["count"] == 1000
    assert on_disk and on_disk[0] > 0


# ── Audit chain ──────────────────────────────────────────────────────────────


@pytest.fixture
def signing(monkeypatch):
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "required")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-session-secret")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(b"\x42" * 32).decode())


@pytest.mark.asyncio
async def test_imported_memory_with_a_vector_verifies(backend, tmp_path, signing):  # noqa: F811
    from mnemos.audit.lineage import verify_memory_lineage

    arm, store = backend
    memory_id = _id()
    await _add(store, memory_id)
    async with store.transactional() as tx:
        width = int(os.getenv("MNEMOS_EMBEDDING_DIM") or 3)
        await store.memories.upsert_memory_embedding(tx, memory_id, [0.25] * width)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    await _delete(store, memory_id)
    await _ops_do(store, "DELETE FROM deletion_log WHERE memory_id = ?", memory_id)
    tables = ["memory_versions", "memory_branches"]
    if arm == "mariadb":
        tables.append("memory_embeddings")
    for table in tables:
        await _ops_do(store, f"DELETE FROM {table} WHERE memory_id = ?", memory_id)
    await _ops_do(store, "DELETE FROM memories WHERE id = ?", memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memories_inserted"] == 1
    assert (await _rows(store, "SELECT COUNT(*) AS n FROM memories WHERE id = ?", memory_id))[0]["n"] == 1
    async with store.transactional() as tx:
        result = await verify_memory_lineage(store, tx, memory_id=memory_id, visibility=ROOT)
    assert result["verified"], result.get("failures")
