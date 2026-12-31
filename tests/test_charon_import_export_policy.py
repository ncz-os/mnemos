"""Export redaction, import ownership and deletion handling for CHARON bundles."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon

TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3


async def _backend(tmp_path, name):
    backend = SqliteBackend(tmp_path / name, SimpleNamespace())
    await backend.open()
    return backend


async def _add(backend, memory_id, content, **extra):
    fields = dict(
        memory_id=memory_id,
        content=content,
        category="facts",
        subcategory=None,
        metadata_json=json.dumps({"note": content}),
        quality_rating=75,
        owner_id="alice",
        namespace="work",
        permission_mode=644,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=content,
        embedding=None,
        created=None,
        updated=None,
    )
    fields.update(extra)
    async with backend.transactional() as tx:
        await backend.memories.insert_memory(tx, **fields)


async def _rows(backend):
    async with backend.transactional() as tx:
        return {
            row["id"]: dict(row)
            for row in await backend.memories.fetch_memory_export(
                tx, effective_owner=None, effective_ns=None, category=None, limit=100, offset=0
            )
        }


@pytest.mark.asyncio
async def test_default_export_applies_redaction(tmp_path):
    source = await _backend(tmp_path, "source.db")
    try:
        await _add(source, "mem_1", f"key is {TOKEN} here")
        await charon.export_bundle_from_backend(source, tmp_path / "default")
        await charon.export_bundle_from_backend(source, tmp_path / "full", mode="full")
    finally:
        await source.close()
    files = [path for path in (tmp_path / "default").rglob("*") if path.is_file()]
    assert files and not any(TOKEN in path.read_text(encoding="utf-8") for path in files)
    assert TOKEN in (tmp_path / "full" / "_sidecars" / "memories.jsonl").read_text(encoding="utf-8")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "options,expected",
    [
        ({}, ("default", 600)),
        ({"owner_id": "bob"}, ("bob", 600)),
        ({"preserve_owner": True}, ("alice", 644)),
    ],
)
async def test_import_takes_ownership_from_the_caller(tmp_path, options, expected):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full")
        await charon.import_bundle_to_backend(target, tmp_path / "bundle", **options)
        row = (await _rows(target))["mem_1"]
    finally:
        await source.close()
        await target.close()
    assert (row["owner_id"], int(row["permission_mode"])) == expected


@pytest.mark.asyncio
async def test_import_honors_the_deletion_log(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "first")
        await _add(source, "mem_2", "second")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full")
        async with target.transactional() as tx:
            await tx.conn.execute(
                "INSERT INTO deletion_log (id, memory_id, content_hash, owner_id, namespace, requested_by, "
                "requested_at, executed_at, request_kind) VALUES ('d1', 'mem_1', 'h', 'alice', 'work', 'root', "
                "'2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00', 'admin_purge')"
            )
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle")
        rows = await _rows(target)
    finally:
        await source.close()
        await target.close()
    assert set(rows) == {"mem_2"}
    assert report["memories_deleted_skipped"] == 1


@pytest.mark.asyncio
async def test_ordinary_import_leaves_existing_rows_alone(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        async with source.transactional() as tx:
            await source.kg_triples.insert_kg_triple(
                tx,
                triple_id="kg_1",
                subject="a",
                predicate="uses",
                obj="b",
                subject_type=None,
                object_type=None,
                valid_from=None,
                valid_until=None,
                memory_id="mem_1",
                confidence=None,
                created=None,
                owner_id="alice",
                namespace="work",
            )
        await _add(target, "mem_1", "plain text")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full")
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle")
    finally:
        await source.close()
        await target.close()
    assert report["memories_skipped"] == 1
    assert report["kg_triples_inserted"] == 0


async def _triple(backend, triple_id, memory_id, subject, owner_id):
    async with backend.transactional() as tx:
        await backend.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject=subject,
            predicate="uses",
            obj="b",
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=None,
            created=None,
            owner_id=owner_id,
            namespace="work",
        )


@pytest.mark.asyncio
async def test_ordinary_import_gives_graph_rows_their_own_ids(tmp_path):
    """A graph row written by an ordinary import gets an id derived from the
    memory the import created, not the id in the file: a row that already
    holds the file's id stays as it is and the caller's copy is still written."""
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        await _triple(source, "kg_1", "mem_1", "a", "alice")
        await _add(target, "mem_c", "another memory", owner_id="carol")
        await _triple(target, "kg_1", "mem_c", "x", "carol")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle")
        first = await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob")
        again = await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob")
        async with target.transactional() as tx:
            rows = await (
                await tx.conn.execute("SELECT id, owner_id, memory_id, subject FROM kg_triples ORDER BY owner_id")
            ).fetchall()
    finally:
        await source.close()
        await target.close()
    assert first["kg_triples_inserted"] == 1
    assert again["memories_skipped"] == 1 and again["kg_triples_inserted"] == 0
    assert [(row["owner_id"], row["subject"]) for row in rows] == [("bob", "a"), ("carol", "x")]
    assert (rows[1]["id"], rows[1]["memory_id"]) == ("kg_1", "mem_c")
    assert rows[0]["id"] != "kg_1" and rows[0]["memory_id"] not in (None, "mem_c")


@pytest.mark.asyncio
async def test_vault_memories_need_restore_consent(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_v", "kept private", namespace="vault")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", include_vault=True, mode="full")
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle")
        # Read the table directly: the export reader used by ``_rows`` leaves
        # vault rows out, so it cannot show whether one was written.
        async with target.transactional() as tx:
            stored = await (await tx.conn.execute("SELECT id, namespace FROM memories")).fetchall()
    finally:
        await source.close()
        await target.close()
    assert [tuple(row) for row in stored] == []
    assert report["memories_inserted"] == 0
    assert report["vault_memories_skipped"] == 1


@pytest.mark.asyncio
async def test_direct_deletion_is_recorded_without_a_digest(tmp_path):
    backend = await _backend(tmp_path, "store.db")
    try:
        await _add(backend, "mem_1", "plain text")
        async with backend.transactional() as tx:
            await backend.memories.delete_memory(
                tx,
                "mem_1",
                visibility=VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None),
                requested_by="root",
            )
        async with backend.transactional() as tx:
            rows = await (await tx.conn.execute("SELECT content_hash, executed_at FROM deletion_log")).fetchall()
    finally:
        await backend.close()
    assert [(row["content_hash"], row["executed_at"] is not None) for row in rows] == [("not-recorded", True)]
