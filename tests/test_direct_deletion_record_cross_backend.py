"""Direct deletion and bundle import behave the same on each live backend."""

from __future__ import annotations

import uuid

import pytest

from mnemos.domain.deletion_fence import deleted_memory_ids
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)


async def _add(store, memory_id: str) -> None:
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


@pytest.mark.asyncio
async def test_direct_deletion_is_recorded_and_honored(backend, tmp_path):  # noqa: F811
    _arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id)
    await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")

    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")

    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        rows = await ops.fetchall("SELECT content_hash, executed_at FROM deletion_log WHERE memory_id = ?", memory_id)
        assert await deleted_memory_ids(store, [memory_id], tx=tx) == {memory_id}
    assert len(rows) == 1
    record = dict(rows[0])
    assert record["content_hash"] == "not-recorded"
    assert record["executed_at"] is not None

    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memories_inserted"] == 0
    # The row is left out because of its deletion record, not because of a key
    # conflict with a soft-deleted row, and nothing that hangs off it is written.
    assert report["memories_deleted_skipped"] == 1
    assert report["memories_skipped"] == 0
    assert report["memory_versions_inserted"] == 0
    assert report["kg_triples_inserted"] == 0


@pytest.mark.asyncio
async def test_direct_deletion_and_its_record_roll_back_together(backend):  # noqa: F811
    _arm, store = backend
    memory_id = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, memory_id)

    with pytest.raises(RuntimeError, match="cancel deletion"):
        async with store.transactional() as tx:
            assert await store.memories.delete_memory(tx, memory_id, visibility=ROOT, requested_by="root")
            ops = _Ops(tx, transaction_dialect(tx))
            assert await ops.scalar("SELECT COUNT(*) FROM deletion_log WHERE memory_id = ?", memory_id) == 1
            raise RuntimeError("cancel deletion")

    async with store.transactional() as tx:
        assert await store.memories.get_memory(tx, memory_id, visibility=ROOT) is not None
        assert await deleted_memory_ids(store, [memory_id], tx=tx) == set()
