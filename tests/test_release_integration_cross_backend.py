"""Rules that hold where the portability, history and embedding paths meet.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set.
"""

from __future__ import annotations

import json

import pytest

from mnemos.core.embedding_identity import VectorIdentity, record_vector_model
from mnemos.domain.portability.archives import any_protected_now
from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import _add, _all, _mid, _run
from tests.test_portability_fixes_r3_cross_backend import (
    _advance,
    _full_bundle,
    _head,
    _history,
    _rewrite,
    _set_head,
    _wipe,
)

pytestmark = pytest.mark.asyncio


async def _restore(store, path):
    return await charon.import_bundle_to_backend(store, path, preserve_owner=True, redact_vault=False)


async def test_a_source_vaulted_since_it_was_recorded_protects(backend):  # noqa: F811
    arm, store = backend
    open_id, vaulted_id = _mid(), _mid()
    await _add(store, open_id)
    await _add(store, vaulted_id, namespace="vault")
    async with store.transactional() as tx:
        assert not await any_protected_now(store, tx, [open_id, "mem_elsewhere"]), arm
        assert await any_protected_now(store, tx, [open_id, vaulted_id]), arm


async def test_a_vector_without_a_model_is_not_restored_into_a_store_with_one(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id, other = _mid(), _mid()
    await _add(store, memory_id)
    await _full_bundle(store, tmp_path / "bundle")
    name = next(p.name for p in (tmp_path / "bundle" / "_sidecars").iterdir() if p.name.startswith("memories"))
    width = await _width(store) or 1024
    vector = [1.0] + [0.0] * (width - 1)
    _rewrite(tmp_path / "bundle", name, lambda row: row.update(embedding=vector))
    await _wipe(store, memory_id)
    await _add(store, other)
    async with store.transactional() as tx:
        await store.memories.upsert_memory_embedding(tx, other, vector)
        await record_vector_model(store.memories, tx, other, vector, VectorIdentity("acme-embed"))
    report = await _restore(store, tmp_path / "bundle")
    assert report.get("embeddings_left_out") == 1, (arm, report)


async def _width(store):
    probe = getattr(store.memories, "fetch_embedding_column_dimension", None)
    width = None
    if probe is not None:
        async with store.transactional() as tx:
            width = await probe(tx)
    return width or getattr(store.memories, "_expected_embedding_dim", None)


async def test_history_without_its_earlier_versions_restores(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    newer = await _advance(store, memory_id, str(first["id"]))
    await _run(
        store, "UPDATE memory_versions SET metadata = ?, verbatim_content = ? WHERE id = ?", "{}", "plain text", newer
    )
    # The earlier version was made elsewhere; a scoped export leaves it out.
    await _run(store, "UPDATE memory_versions SET namespace = ? WHERE id = ?", "old", str(first["id"]))
    await _full_bundle(store, tmp_path / "bundle", namespace="work")
    versions = tmp_path / "bundle" / "_sidecars" / charon.MEMORY_VERSIONS_SIDECAR
    rows = (json.loads(line) for line in versions.read_text(encoding="utf-8").splitlines())
    (child,) = (row for row in rows if row["memory_id"] == memory_id)
    assert child["omitted_parents"] == [str(first["id"])]
    await _wipe(store, memory_id)
    report = await _restore(store, tmp_path / "bundle")
    assert report["memories_inserted"] == 1, (arm, report)
    assert report["version_parents_omitted"] == 1, (arm, report)


async def test_main_does_not_move_past_the_live_memory(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    await _set_head(store, memory_id, str(first["id"]))
    newer = await _advance(store, memory_id, str(first["id"]))
    await _run(store, "UPDATE memory_versions SET category = ? WHERE id = ?", "other-kind", newer)
    await _full_bundle(store, tmp_path / "bundle")
    await _set_head(store, memory_id, str(first["id"]))
    await _run(store, "DELETE FROM memory_versions WHERE id = ?", newer)
    report = await _restore(store, tmp_path / "bundle")
    assert await _head(store, memory_id) == str(first["id"]), (arm, report)
    assert report["memory_branches_conflicting"] == 1, (arm, report)


async def test_a_new_branch_on_a_shared_commit_is_restored(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id)
    (first,) = await _history(store, memory_id)
    await _set_head(store, memory_id, str(first["id"]))
    await _run(
        store,
        "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?)",
        memory_id,
        "side",
        str(first["id"]),
        "alice",
    )
    await _full_bundle(store, tmp_path / "bundle")
    await _run(store, "DELETE FROM memory_branches WHERE memory_id = ? AND name = ?", memory_id, "side")
    report = await _restore(store, tmp_path / "bundle")
    rows = await _all(store, "SELECT name FROM memory_branches WHERE memory_id = ?", memory_id)
    assert sorted(row["name"] for row in rows) == ["main", "side"], (arm, report)
