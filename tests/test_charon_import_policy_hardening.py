"""Ordinary and trusted CHARON bundle import: storage attributes, history, vault."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from mnemos.persistence.sqlite import SqliteBackend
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
        metadata_json=json.dumps({"note": "n"}),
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


async def _triple(backend, triple_id, memory_id, subject="a"):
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
            owner_id="alice",
            namespace="work",
        )


async def _table(backend, sql):
    async with backend.transactional() as tx:
        return [dict(row) for row in await (await tx.conn.execute(sql)).fetchall()]


def _rewrite_jsonl(path, mutate):
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    path.write_text("".join(json.dumps(mutate(row)) + "\n" for row in rows), encoding="utf-8")


def _strip_owner(row):
    row.pop("owner_id", None)
    return row


@pytest.mark.asyncio
async def test_sparse_dependent_rows_still_get_the_callers_owner(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        await _triple(source, "kg_1", "mem_1")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
        _rewrite_jsonl(tmp_path / "bundle" / "_sidecars" / "kg_triples.jsonl", _strip_owner)
        await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob")
        triples = await _table(target, "SELECT owner_id, namespace FROM kg_triples")
    finally:
        await source.close()
        await target.close()
    assert triples == [{"owner_id": "bob", "namespace": "default"}]


@pytest.mark.asyncio
async def test_ordinary_import_uses_the_callers_namespace(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        await _triple(source, "kg_1", "mem_1")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
        await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob", namespace="team")
        memories = await _table(target, "SELECT owner_id, namespace FROM memories")
        triples = await _table(target, "SELECT owner_id, namespace FROM kg_triples")
    finally:
        await source.close()
        await target.close()
    assert memories == [{"owner_id": "bob", "namespace": "team"}]
    assert triples == [{"owner_id": "bob", "namespace": "team"}]


@pytest.mark.asyncio
async def test_ordinary_import_classifies_text_like_an_ordinary_write(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", f"token {TOKEN}")
        await _triple(source, "kg_1", "mem_1")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full")
        await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob", namespace="team")
        memories = await _table(target, "SELECT namespace, metadata FROM memories")
        triples = await _table(target, "SELECT namespace FROM kg_triples")
    finally:
        await source.close()
        await target.close()
    from mnemos.core.persisted_text_classification import classify_persisted_text_fields

    expected = classify_persisted_text_fields(
        content=f"token {TOKEN}", metadata={}, namespace="team", classified_at="test"
    ).namespace
    assert expected != "team", "the fixture token is expected to change the stored namespace"
    assert [row["namespace"] for row in memories] == [expected]
    # The dependent row is stored with its memory.
    assert [row["namespace"] for row in triples] == [expected]


@pytest.mark.asyncio
async def test_ordinary_import_does_not_replay_bundle_history(tmp_path):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")

        def _forge(row):
            row["content"] = "history written by the file"
            row["snapshot_by"] = "someone-else"
            return row

        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
        _rewrite_jsonl(tmp_path / "bundle" / "_sidecars" / "memory_versions.jsonl", _forge)
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob")
        versions = await _table(target, "SELECT content, owner_id FROM memory_versions")
    finally:
        await source.close()
        await target.close()
    assert report["memory_versions_inserted"] == 0
    assert report["memory_versions_not_replayed"] >= 1
    # The memory has the history the server itself wrote for the insert.
    assert versions and all(row["content"] == "plain text" and row["owner_id"] == "bob" for row in versions)


@pytest.mark.asyncio
async def test_unattached_graph_rows_need_explicit_authorization(tmp_path):
    source = await _backend(tmp_path, "source.db")
    try:
        await _add(source, "mem_1", "plain text")
        await _triple(source, "kg_free", None, subject="standalone")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
    finally:
        await source.close()

    async def _run(name, **options):
        target = await _backend(tmp_path, name)
        try:
            report = await charon.import_bundle_to_backend(target, tmp_path / "bundle", **options)
            return report, await _table(target, "SELECT subject, owner_id FROM kg_triples")
        finally:
            await target.close()

    report, rows = await _run("ordinary.db", owner_id="bob")
    assert rows == [] and report["kg_triples_unattached_skipped"] == 1
    report, rows = await _run("opted.db", owner_id="bob", import_unattached_kg=True)
    assert rows == [{"subject": "standalone", "owner_id": "bob"}]
    report, rows = await _run("restore.db", preserve_owner=True)
    assert rows == [{"subject": "standalone", "owner_id": "alice"}]


@pytest.mark.asyncio
async def test_trusted_restore_of_vault_needs_and_reports_consent(tmp_path):
    source = await _backend(tmp_path, "source.db")
    try:
        await _add(source, "mem_v", "kept private", namespace="vault")
        await charon.export_bundle_from_backend(
            source, tmp_path / "bundle", include_vault=True, redact_vault=False, mode="full"
        )
    finally:
        await source.close()

    without = await _backend(tmp_path, "without.db")
    with_consent = await _backend(tmp_path, "with.db")
    try:
        report = await charon.import_bundle_to_backend(without, tmp_path / "bundle", preserve_owner=True)
        assert report["memories_inserted"] == 0
        assert report["vault_memories_skipped"] == 1
        assert await _table(without, "SELECT id FROM memories") == []

        report = await charon.import_bundle_to_backend(
            with_consent, tmp_path / "bundle", preserve_owner=True, redact_vault=False
        )
        assert report["memories_inserted"] == 1
        assert "vault_memories_skipped" not in report
        rows = await _table(with_consent, "SELECT id, namespace, content, owner_id FROM memories")
    finally:
        await without.close()
        await with_consent.close()
    assert rows == [{"id": "mem_v", "namespace": "vault", "content": "kept private", "owner_id": "alice"}]


@pytest.mark.asyncio
async def test_flagless_legacy_bundle_has_an_explicit_validated_restore(tmp_path):
    source = await _backend(tmp_path, "source.db")
    try:
        await _add(source, "mem_v", "kept private", namespace="vault")
        await charon.export_bundle_from_backend(
            source, tmp_path / "bundle", include_vault=True, redact_vault=False, mode="full"
        )
    finally:
        await source.close()
    manifest_path = tmp_path / "bundle" / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest.pop("vault_included")
    manifest.pop("vault_redacted")
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    restore = dict(preserve_owner=True, redact_vault=False)

    target = await _backend(tmp_path, "target.db")
    try:
        # Without the explicit option the vault rows are left out and counted.
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle", **restore)
        assert report["vault_memories_skipped"] == 1
        # The option is refused outside a trusted, consenting restore.
        with pytest.raises(ValueError):
            await charon.import_bundle_to_backend(target, tmp_path / "bundle", legacy_vault_bundle=True)
        report = await charon.import_bundle_to_backend(target, tmp_path / "bundle", legacy_vault_bundle=True, **restore)
        assert report["memories_inserted"] == 1
        rows = await _table(target, "SELECT id, namespace, content FROM memories")
    finally:
        await target.close()
    assert rows == [{"id": "mem_v", "namespace": "vault", "content": "kept private"}]

    # A legacy bundle whose vault rows are not complete is refused before any write.
    _rewrite_jsonl(
        tmp_path / "bundle" / "_sidecars" / "memories.jsonl",
        lambda row: {**row, "content": charon.mif.VAULT_REDACTED_BODY},
    )
    refused = await _backend(tmp_path, "refused.db")
    try:
        with pytest.raises(ValueError):
            await charon.import_bundle_to_backend(refused, tmp_path / "bundle", legacy_vault_bundle=True, **restore)
        assert await _table(refused, "SELECT id FROM memories") == []
    finally:
        await refused.close()

    # A manifest that does carry the flags cannot take the legacy path.
    manifest["vault_included"] = True
    manifest["vault_redacted"] = True
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    flagged = await _backend(tmp_path, "flagged.db")
    try:
        with pytest.raises(ValueError):
            await charon.import_bundle_to_backend(flagged, tmp_path / "bundle", legacy_vault_bundle=True, **restore)
    finally:
        await flagged.close()


@pytest.mark.asyncio
async def test_bundle_import_rolls_back_when_a_deletion_lands_during_it(tmp_path, monkeypatch):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    try:
        await _add(source, "mem_1", "plain text")
        await _triple(source, "kg_1", "mem_1")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
        real = charon.deleted_memory_ids

        async def scripted(backend_, memory_ids, *, tx=None, current=False):
            if current:
                # The deletion names the bundle's own id only; the rows are
                # written under fresh ids, so the final check must ask about both.
                return {"mem_1"} & set(memory_ids)
            return await real(backend_, memory_ids, tx=tx)

        monkeypatch.setattr(charon, "deleted_memory_ids", scripted)
        with pytest.raises(charon.BundleImportConflict):
            await charon.import_bundle_to_backend(target, tmp_path / "bundle", preserve_ids=False)
        assert await _table(target, "SELECT id FROM memories") == []
        assert await _table(target, "SELECT id FROM kg_triples") == []
    finally:
        await source.close()
        await target.close()


@pytest.mark.asyncio
async def test_bundle_import_probes_final_scopes_on_the_write_transaction(tmp_path, monkeypatch):
    source = await _backend(tmp_path, "source.db")
    target = await _backend(tmp_path, "target.db")
    probes: list[tuple[set, bool]] = []
    real = charon.assert_no_active_deletion_for_scopes

    async def recording(backend_, scopes, *, skip=(), tx=None):
        scopes = set(scopes)
        probes.append((scopes, tx is not None))
        return await real(backend_, scopes, skip=skip, tx=tx)

    try:
        await _add(source, "mem_1", "plain text")
        await charon.export_bundle_from_backend(source, tmp_path / "bundle", mode="full", include_history=True)
        monkeypatch.setattr(charon, "assert_no_active_deletion_for_scopes", recording)
        await charon.import_bundle_to_backend(target, tmp_path / "bundle", owner_id="bob", namespace="team")
    finally:
        await source.close()
        await target.close()
    assert ({("bob", "team")}, True) in probes
