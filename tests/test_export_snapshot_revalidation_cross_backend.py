"""A resumable export snapshot serves only what its scope may still read.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set. Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import uuid

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.domain.portability import snapshots as snap
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
ALICE = UserContext(user_id="alice", group_ids=[], role="user", namespace="work", authenticated=True)


async def _add(store, memory_id: str) -> str:
    triple_id = str(uuid.uuid4())
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=f"text of {memory_id}",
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
            verbatim_content=None,
            created=None,
            updated=None,
        )
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=triple_id,
            subject=memory_id,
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


async def _open(store):
    return await snap.open_export_snapshot(store, user=ALICE, include_sidecars=True, mpf_version="0.3")


def _refs(page) -> dict[str, set]:
    return {
        "records": {record["id"] for record in page["records"]},
        "kg_triples": {entry.get("memory_id") for entry in page["kg_triples"] or []},
        "memory_versions": {entry.get("record_id") for entry in page["memory_versions"] or []},
    }


@pytest.mark.asyncio
async def test_page_zero_restates_parent_links_after_version_removal(backend):  # noqa: F811
    arm, store = backend
    mid = f"mem_{uuid.uuid4().hex[:12]}"
    await _add(store, mid)
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, mid, fields={"content": "second"}, visibility=ROOT)
        ops = _Ops(tx, transaction_dialect(tx))
        first = await ops.scalar("SELECT id FROM memory_versions WHERE memory_id = ? AND version_num = 1", mid)
        value = [first] if arm == "postgres" else f'["{first}"]'
        await ops.execute(
            "UPDATE memory_versions SET merge_parents = ? WHERE memory_id = ? AND version_num = 2", value, mid
        )
    opened = await _open(store)
    async with store.transactional() as tx:
        await _Ops(tx, transaction_dialect(tx)).execute(
            "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND version_num = 1", mid
        )
    page = await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE)
    (child,) = [row for row in page["memory_versions"] if row["record_id"] == mid]
    assert child["parent_version_id"] == str(first) and child["merge_parents"] == [str(first)]
    assert child["omitted_parents"] == [str(first)]


@pytest.mark.asyncio
async def test_page_zero_drops_a_memory_deleted_after_open(backend):  # noqa: F811
    _arm, store = backend
    kept, gone = (f"mem_{uuid.uuid4().hex[:12]}" for _ in range(2))
    await _add(store, kept)
    await _add(store, gone)
    opened = await _open(store)

    before = _refs(await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE))
    assert before["records"] == {kept, gone}
    assert before["kg_triples"] == {kept, gone}

    async with store.transactional() as tx:
        await store.memories.delete_memory(tx, gone, visibility=ROOT, requested_by="alice")

    after = _refs(await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE))
    assert after["records"] == {kept}
    assert after["kg_triples"] == {kept}
    assert gone not in after["memory_versions"]


@pytest.mark.asyncio
@pytest.mark.parametrize("column,value", [("owner_id", "mallory"), ("namespace", "elsewhere"), ("namespace", "vault")])
async def test_page_zero_drops_a_memory_that_left_the_snapshot_scope(backend, column, value):  # noqa: F811
    _arm, store = backend
    kept, moved = (f"mem_{uuid.uuid4().hex[:12]}" for _ in range(2))
    await _add(store, kept)
    await _add(store, moved)
    opened = await _open(store)

    async with store.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(f"UPDATE memories SET {column} = ? WHERE id = ?", value, moved)

    after = _refs(await snap.fetch_snapshot_page(store, opened["snapshot_id"], opened["cursor"], user=ALICE))
    assert after["records"] == {kept}
    assert after["kg_triples"] == {kept}
    assert moved not in after["memory_versions"]
