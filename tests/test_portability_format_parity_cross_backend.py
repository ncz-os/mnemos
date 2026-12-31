"""Import and export rules that hold across formats, on each live backend.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set.
"""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from mnemos.core.ids import caller_scoped_id
from mnemos.core.server_metadata import metadata_for_update
from mnemos.domain.portability.archives import (
    attach_archives,
    read_protected_memories,
    visible_memory_ids,
    with_archived_body,
)
from mnemos.portability import charon, container, limits, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_portability_fixes_r2_cross_backend import (
    ROOT,
    ROOT_USER,
    _add,
    _all,
    _envelope,
    _export,
    _import,
    _mid,
    _record,
    _run,
)
from tests.test_portability_fixes_r3_cross_backend import (
    _archive,
    _delete,
    _full_bundle,
    _memory,
    _wipe,
)

pytestmark = pytest.mark.asyncio


async def _bob_rows(store):
    return await _all(store, "SELECT id, content FROM memories WHERE owner_id = ? AND deleted_at IS NULL", "bob")


async def _import_bundle(store, path, **options):
    return await charon.import_bundle_to_backend(store, path, **{"owner_id": "bob", "namespace": "work", **options})


async def test_a_vault_mark_kept_only_in_the_archive_protects_the_memory(backend):  # noqa: F811
    arm, store = backend
    memory_id, open_id = _mid(), _mid()
    await _add(store, memory_id, content="kept text")
    await _add(store, open_id, content="open text")
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", '{"secret_vaulted": true}', memory_id)
    await _archive(store, memory_id)
    await _run(store, "UPDATE memories SET metadata = ? WHERE id = ?", "{}", memory_id)
    async with store.transactional() as tx:
        checked = await read_protected_memories(store, tx, [memory_id, open_id, "mem_absent"])
        shown = await visible_memory_ids(
            store, tx, [memory_id, open_id], effective_owner=None, effective_ns=None, include_secrets=False
        )
    assert {key: flag for key, (_row, flag) in checked.items()} == {
        memory_id: True,
        open_id: False,
        "mem_absent": True,
    }, arm
    assert shown == {open_id}, arm


@pytest.mark.parametrize("later", ["mpf", "mif", "container"])
async def test_a_deletion_holds_for_every_format(backend, tmp_path, later):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="to be removed")
    envelope = await _export(store)
    envelope.memory_versions = None
    await _full_bundle(store, tmp_path / "bundle", include_history=False)
    source = tmp_path / "bundle"
    if later == "container":
        source = tmp_path / "all.corpus.json"
        container.pack_container(tmp_path / "bundle", source)
    await _wipe(store, memory_id)

    await _import(store, envelope)
    (copy,) = await _bob_rows(store)
    assert copy["id"].startswith("mem_mif_"), arm
    again = await _import(store, envelope)
    assert (again.imported, again.skipped) == (0, 1), again.errors
    await _delete(store, copy["id"])

    if later == "mpf":
        stats = await _import(store, envelope)
        assert stats.imported == 0, stats.errors
    else:
        await _import_bundle(store, source)
    assert await _bob_rows(store) == [], arm


async def test_a_copy_stored_by_an_earlier_release_is_not_stored_again(backend):  # noqa: F811
    arm, store = backend
    record_id = _mid()
    old_id = caller_scoped_id(caller_owner="bob", caller_namespace="work", envelope_id=record_id, content="old copy")
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=old_id,
            content="old copy",
            category="imported",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="bob",
            namespace="work",
            permission_mode=600,
            verbatim_content="old copy",
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            created=None,
            updated=None,
        )
    stats = await _import(store, _envelope([_record(record_id, "old copy")]))
    assert stats.imported == 0, stats.errors
    assert [row["id"] for row in await _bob_rows(store)] == [old_id], arm


@pytest.mark.parametrize("trusted", [True, False])
async def test_an_edited_concept_of_an_archived_memory(backend, tmp_path, trusted):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="archived original")
    await _archive(store, memory_id)
    await _full_bundle(store, tmp_path / "bundle")
    (concept,) = [p for p in (tmp_path / "bundle").rglob("*.md") if f"ARCHIVED:{memory_id}" in p.read_text()]
    concept.write_text(concept.read_text().replace(f"ARCHIVED:{memory_id}", "edited by hand"), encoding="utf-8")
    await _wipe(store, memory_id)
    if trusted:
        with pytest.raises(ValueError, match="edited"):
            await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
        assert await _memory(store, memory_id) is None, arm
        return
    await _import_bundle(store, tmp_path / "bundle")
    (row,) = await _all(store, "SELECT content, archived_at FROM memories WHERE owner_id = ?", "bob")
    assert (row["content"].strip(), row["archived_at"]) == ("edited by hand", None), arm


async def test_history_is_left_out_and_the_memory_still_has_a_head(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="open text")
    await _full_bundle(store, tmp_path / "bundle")
    versions = tmp_path / "bundle" / "_sidecars" / "memory_versions.jsonl"
    rows = [json.loads(line) for line in versions.read_text().splitlines()]
    versions.write_text("".join(json.dumps({**row, "namespace": "vault"}) + "\n" for row in rows))
    await _wipe(store, memory_id)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True)
    assert report["memories_inserted"] == 1 and report["vault_versions_skipped"] == len(rows), report
    heads = await _all(store, "SELECT name FROM memory_branches WHERE memory_id = ?", memory_id)
    assert [row["name"] for row in heads] == ["main"], arm


async def test_a_trusted_restore_can_be_run_twice(backend, tmp_path):  # noqa: F811
    arm, store = backend
    memory_id = _mid()
    await _add(store, memory_id, content="first text")
    # Its history keeps the namespace it was made in.
    async with store.transactional() as tx:
        assert await store.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"namespace": "other"})
    history = await _all(store, "SELECT namespace FROM memory_versions WHERE memory_id = ?", memory_id)
    assert {row["namespace"] for row in history} == {"work", "other"}
    await _full_bundle(store, tmp_path / "bundle")
    await _wipe(store, memory_id)
    await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    report = await charon.import_bundle_to_backend(store, tmp_path / "bundle", preserve_owner=True, redact_vault=False)
    assert not report.get("memory_versions_conflicting"), report
    envelope = await _export(store, include_secrets=True)
    await _wipe(store, memory_id)
    for _run_number in range(2):
        stats = await _import(store, envelope, user=ROOT_USER, preserve_owner=True)
        assert not stats.sidecars_failed, stats.errors


BODIES = {
    "plain": "a plain body",
    "leading": "    indented first line\nsecond",
    "section": "intro\n\n## Relationships\n\n- relates-to [x](/nowhere.md)\n\ntail",
    "stublike": "ARCHIVED: the old shed was demolished",
    "unicode": 'café — 漢字\n\n```\n[1, 2, {"a": 3}]\n```',
}


@pytest.mark.parametrize("name", sorted(BODIES))
@pytest.mark.parametrize("path", ["mpf", "mif", "container", "flat"])
@pytest.mark.parametrize("archived", [False, True])
async def test_the_text_survives_every_round_trip(backend, tmp_path, name, path, archived):  # noqa: F811
    arm, store = backend
    memory_id, other = _mid(), _mid()
    body = BODIES[name]
    await _add(store, other, content="the other memory")
    await _add(store, memory_id, content=body)
    await _run(store, "UPDATE memories SET consolidated_into = ? WHERE id = ?", other, memory_id)
    if archived:
        await _archive(store, memory_id)
    if path == "mpf":
        envelope = await _export(store)
        envelope.memory_versions = None
    elif path == "flat":
        async with store.transactional() as tx:
            rows = [
                dict(await store.memories.fetch_memory_by_id(tx, item)) | {"id": item} for item in (memory_id, other)
            ]
            await attach_archives(store, tx, rows)
        charon.export_bundle(rows, tmp_path / "bundle", mode=mif.FULL)
    else:
        await _full_bundle(store, tmp_path / "bundle", include_history=False)
    source = tmp_path / "bundle"
    if path == "container":
        source = tmp_path / "all.corpus.json"
        container.pack_container(tmp_path / "bundle", source)
    await _wipe(store, memory_id, other)
    if path == "mpf":
        stats = await _import(store, envelope)
        assert not stats.failed, stats.errors
    else:
        await _import_bundle(store, source)
    texts = sorted(row["content"] for row in await _bob_rows(store))
    assert [text.strip() for text in texts if "other memory" not in text] == [body.strip()], (arm, texts)


def test_only_the_memorys_own_placeholder_is_replaced():
    archive = {"memory": {"content": "stored", "verbatim_content": "stored"}}
    row = {"id": "mem_1", "content": "ARCHIVED: the old shed"}
    assert with_archived_body(row, archive)["content"] == "ARCHIVED: the old shed"
    assert with_archived_body({"id": "mem_1", "content": "ARCHIVED:mem_1"}, archive)["content"] == "stored"


def test_new_citations_replace_the_imported_concepts_list():
    stored = {"citations": [{"url": "https://a.example"}], "mif": {"v": 1, "fields": {"citations": [1], "x": 2}}}
    out = metadata_for_update(stored, {"citations": [{"url": "https://b.example"}]})
    assert out["mif"]["fields"] == {"x": 2}
    assert metadata_for_update(stored, {"note": 1})["mif"]["fields"] == {"citations": [1], "x": 2}


@pytest.mark.parametrize(
    "text",
    [
        '{"records": [1, 2, 3, 4]}',
        '{"records": ["' + "x" * 200 + '"]}',
        '{"a": {"memories": [{"t": [1]}, 2, 3, 4]}}',
    ],
)
def test_entries_are_bounded_before_a_file_is_parsed(monkeypatch, text):
    small = replace(limits.import_limits(), records=3, sidecar_rows=3, record_bytes=100)
    monkeypatch.setattr(limits, "import_limits", lambda: small)
    with pytest.raises(limits.ImportLimitError):
        limits.check_entries(text, label="file")
    limits.check_entries('{"records": [{"tags": [1,2,3,4,5,6]}, ",,,,", 3]}', label="file")


def test_two_records_of_one_id_are_refused(tmp_path):
    row = {"id": "mem_1", "content": "text", "created": "2026-01-01T00:00:00+00:00"}
    with pytest.raises(ValueError, match="memory id"):
        charon.export_bundle([row, dict(row)], tmp_path / "bundle")


def test_output_through_a_link_is_refused(tmp_path):
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real")
    with pytest.raises(ValueError, match="link"):
        charon.export_bundle([], tmp_path / "link" / "bundle")


def test_a_corpus_context_of_its_own_is_kept(tmp_path):
    row = {"id": "mem_1", "content": "text", "created": "2026-01-01T00:00:00+00:00"}
    charon.export_bundle([row], tmp_path / "bundle")
    container.pack_container(tmp_path / "bundle", tmp_path / "c.corpus.json")
    data = json.loads((tmp_path / "c.corpus.json").read_text())
    data["@context"] = "https://example.org/context"
    (tmp_path / "c.corpus.json").write_text(json.dumps(data))
    container.unpack_container(tmp_path / "c.corpus.json", tmp_path / "out")
    container.pack_container(tmp_path / "out", tmp_path / "d.corpus.json")
    assert json.loads((tmp_path / "d.corpus.json").read_text())["@context"] == "https://example.org/context"
