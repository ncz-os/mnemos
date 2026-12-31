"""A compiled record is not restored from a source its own bundle records as deleted."""

from __future__ import annotations

import json
import uuid

import pytest

from mnemos.domain.portability.concept_ids import concept_memory_id, fresh_concept_memory_id, recorded_memory_id
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from mnemos.portability import charon
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_mif_compiled_records_cross_backend import (
    _add, _drop_record, _record, _restore, _seed, _sql, _stored, signing,  # noqa: F401
)


def _omit_memory_rows(bundle):
    path = bundle / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest.update(count=0, concepts=[])
    del manifest["sidecars"]["memories"]
    path.write_text(json.dumps(manifest), encoding="utf-8")


def _state_deletion(bundle, source: str, namespace: str) -> None:
    manifest_path = next(
        path
        for path in sorted(bundle.glob("*.json"))
        if isinstance(json.loads(path.read_text(encoding="utf-8")).get("sidecars"), dict)
    )
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    row = {
        "@type": "mnemos:Tombstone",
        "concept": charon.mif.concept_urn(source),
        "deletedAt": "2026-12-01T00:00:00+00:00",
        "mode": "erased",
        "mnemos:id": source,
        "scope": {"owner": "alice", "namespace": namespace},
        "kind": "admin_purge",
        "requestedAt": "2026-12-01T00:00:00+00:00",
    }
    (bundle / "_sidecars" / charon.TOMBSTONES_SIDECAR).write_text(json.dumps(row) + "\n", encoding="utf-8")
    manifest["sidecars"]["tombstones"] = {"path": f"_sidecars/{charon.TOMBSTONES_SIDECAR}", "count": 1}
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.asyncio
async def test_compiled_record_stays_out_when_the_bundle_deletes_its_source(backend, tmp_path, signing):  # noqa: F811
    arm, store = backend
    namespace, source, _manifest = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    _state_deletion(tmp_path / "bundle", source, namespace)
    report = await _restore(store, tmp_path / "bundle")
    assert report.get("compiled_records_restored", 0) == 0, (arm, report)
    assert report["compiled_records_sources_missing"] == 1, (arm, report)
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
async def test_compiled_source_survives_a_distinct_native_deletion_in_its_backup(backend, tmp_path, signing):  # noqa: F811
    _, store = backend
    namespace, source, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    root = tmp_path / "bundle"
    _state_deletion(root, charon.mif.concept_urn(source), namespace)
    report = await _restore(store, root)
    assert report["compiled_records_restored"] == 1
    assert (await _stored(store, namespace))[0] is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("protected, with_concept", [(True, True), (False, True), (True, False), (False, False)])
async def test_concept_deletion_applies_to_signed_sources(backend, tmp_path, signing, protected, with_concept):  # noqa: F811
    _, store = backend
    namespace, source, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    bundle = tmp_path / "bundle"
    _state_deletion(bundle, source, "vault" if protected else namespace)
    path = bundle / "_sidecars" / charon.TOMBSTONES_SIDECAR
    row = json.loads(path.read_text(encoding="utf-8"))
    del row["mnemos:id"]
    path.write_text(json.dumps(row) + "\n", encoding="utf-8")
    if not with_concept:
        manifest_path = bundle / charon.MANIFEST_NAME
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest.update(count=0, concepts=[])
        del manifest["sidecars"]["memories"]
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    report = await _restore(store, bundle)
    assert report["compiled_records_sources_protected" if protected else "compiled_records_sources_missing"] == 1
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["concept", "fresh", "recorded", "native", "foreign", "renamed", "sibling", "removed_copy", "other_owner"]
)
async def test_compiled_source_keeps_its_public_deletion(backend, tmp_path, signing, kind):  # noqa: F811
    _, store = backend
    namespace = f"compiled-{uuid.uuid4().hex[:10]}"
    original = f"src-{uuid.uuid4().hex[:10]}"
    urn = charon.mif.concept_urn(original)
    if kind in ("concept", "native"):
        source = concept_memory_id("alice", urn)
    elif kind == "fresh":
        source = fresh_concept_memory_id("alice", urn)
    elif kind == "recorded":
        source = recorded_memory_id("alice", namespace, urn, original, "text")
    elif kind == "foreign":
        source = f"native-{uuid.uuid4().hex[:10]}"
    elif kind == "removed_copy":
        source = original
        original = fresh_concept_memory_id("alice", charon.mif.concept_urn("other"), (source, "earlier"))
    else:
        other = charon.mif.concept_urn("other")
        source = fresh_concept_memory_id("alice", other, (urn, "text"))
        if kind in ("sibling", "other_owner"):
            owner = "bob" if kind == "other_owner" else "alice"
            original = fresh_concept_memory_id(owner, urn, (urn, "earlier"))
    await _add(store, source, namespace)
    if kind == "foreign":
        metadata = {"mif": {"v": 1, "foreign": True, "id": urn}}
        await _sql(store, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps(metadata), source)
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **_record(namespace, source, version="a"))
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, root, namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    _state_deletion(root, original, namespace if kind == "native" else "vault")
    path = root / "_sidecars" / charon.TOMBSTONES_SIDECAR
    row = json.loads(path.read_text())
    if kind == "other_owner":
        row["scope"]["owner"] = "bob"
    elif kind not in ("native", "sibling", "removed_copy"):
        del row["mnemos:id"]
    path.write_text(json.dumps(row) + "\n")
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text())
    manifest.update(count=0, concepts=[])
    del manifest["sidecars"]["memories"]
    path.write_text(json.dumps(manifest))
    report = await _restore(store, root)
    if kind == "other_owner":
        assert report["compiled_records_restored"] == 1
        return
    outcome = "compiled_records_sources_missing" if kind == "native" else "compiled_records_sources_protected"
    assert report[outcome] == 1
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("with_scope", [False, True])
@pytest.mark.parametrize("owner_at_compile", ["alice", "bob"])
async def test_signed_derived_source_keeps_public_vault_designation_after_owner_change(
    backend, tmp_path, signing, with_scope, owner_at_compile  # noqa: F811 (imported pytest fixture)
):  # noqa: F811
    _, store = backend
    namespace = f"compiled-{uuid.uuid4().hex[:10]}"
    original = f"src-{uuid.uuid4().hex[:10]}"
    source = fresh_concept_memory_id("alice", charon.mif.concept_urn(original))
    await _add(store, source, namespace)
    if owner_at_compile == "bob":
        await _sql(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "bob", source)
    fields = _record(namespace, source, version="a")
    fields["sources"][0]["permission"] = {"owner_id": owner_at_compile, "group_id": None, "permission_mode": 600}
    async with store.transactional() as tx:
        await store.pinakes_records.replace_record(tx, **fields)
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, root, namespace=namespace, mode="full")
    await _drop_record(store, namespace)
    await _sql(store, "UPDATE memories SET owner_id = ? WHERE id = ?", "bob", source)
    _state_deletion(root, original, "vault")
    path = root / "_sidecars" / charon.TOMBSTONES_SIDECAR
    row = json.loads(path.read_text())
    del row["mnemos:id"]
    if not with_scope:
        del row["scope"]["owner"]
    path.write_text(json.dumps(row) + "\n")
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text())
    manifest.update(count=0, concepts=[])
    del manifest["sidecars"]["memories"]
    path.write_text(json.dumps(manifest))
    report = await _restore(store, root)
    assert report["compiled_records_sources_protected"] == 1
    assert (await _stored(store, namespace))[0] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["deleted_at = CURRENT_TIMESTAMP", "namespace = 'vault'"])
async def test_compiled_only_sources_are_locked_and_rechecked(backend, tmp_path, signing, monkeypatch, change):  # noqa: F811
    _, store = backend
    namespace, source, _ = await _seed(store, tmp_path)
    await _drop_record(store, namespace)
    bundle = tmp_path / "bundle"
    _omit_memory_rows(bundle)
    lock = store.memories.lock_memory_identities
    replace = store.pinakes_records.replace_record
    locked = set()

    async def remember_lock(tx, memory_ids):
        locked.update(memory_ids)
        await lock(tx, memory_ids)

    async def change_source(tx, **fields):
        assert source in locked
        result = await replace(tx, **fields)
        ops = _Ops(tx, transaction_dialect(tx))
        await ops.execute(f"UPDATE memories SET {change} WHERE id = ?", source)
        return result

    monkeypatch.setattr(store.memories, "lock_memory_identities", remember_lock)
    monkeypatch.setattr(store.pinakes_records, "replace_record", change_source)
    with pytest.raises(charon.BundleImportConflict, match="compiled source changed"):
        await _restore(store, bundle)
    assert (await _stored(store, namespace))[0] is None
    async with store.transactional() as tx:
        assert (await store.memories.fetch_memory_by_id(tx, source))["namespace"] == namespace
