"""Bundles, containers, backups and the command-line importer: whole-class rules."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from mnemos.portability import charon, mif
from mnemos.portability.container import pack_container
from mnemos.portability.limits import ImportLimitError
from tests.test_portability_bounds_and_tools import (  # noqa: F401  (calls is a fixture)
    NOW,
    _backup_config,
    _bundle,
    _cli,
    _container,
    _memory,
    _mpf_record,
    _packed,
    _sqlite,
    _text,
    _unpack,
    _write,
    calls,
)

# ── redacted vault text ──────────────────────────────────────────────────────


@pytest.mark.parametrize("marking", [{"namespace": "vault"}, {"metadata": {"secret_vaulted": True}}])
def test_a_redacted_vault_memory_leaves_no_text_of_its_own(tmp_path, marking):
    metadata = {
        **marking.get("metadata", {}),
        "note": "private note",
        "tags": ["private tag"],
        "summary": "private summary",
        "citations": [{"title": "private source"}],
        "mif": {"fields": {"title": "private title", "summary": "private outline"}},
    }
    memory = _memory(
        "mem_v",
        "private prose",
        verbatim_content="private original",
        namespace=marking.get("namespace", "work"),
        metadata=metadata,
        source_agent="private agent",
        subcategory="private topic",
    )
    _bundle(tmp_path / "bundle", _memory(), memory, redact_vault=True)
    assert "private" not in _text(tmp_path / "bundle")


# ── the command-line importer ────────────────────────────────────────────────


def test_cli_mif_import_reads_vault_designations_of_the_sidecar(tmp_path, calls):  # noqa: F811
    bundle = _bundle(tmp_path / "bundle", _memory(), _memory("mem_v", "private prose", namespace="work"))
    rows = [_memory(), _memory("mem_v", "private prose", namespace="work", metadata={"secret_vaulted": True})]
    _add_memory_rows(bundle, rows)
    assert _cli("mif", "--source", str(bundle)) == 0
    assert calls.seen and "private prose" not in json.dumps(calls.seen)


def _add_memory_rows(bundle: Path, rows: list[dict], **manifest_fields) -> None:
    sidecars = bundle / charon.SIDECAR_DIR
    sidecars.mkdir(exist_ok=True)
    _write(sidecars / charon.MEMORIES_SIDECAR, rows)
    path = bundle / "mif-manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest.update(
        sidecars_included=True,
        sidecars={
            "memories": {
                "path": f"{charon.SIDECAR_DIR}/{charon.MEMORIES_SIDECAR}",
                "count": len(rows),
                "truncated": False,
            }
        },
        **manifest_fields,
    )
    path.write_text(json.dumps(manifest), encoding="utf-8")


@pytest.mark.parametrize("packed", [False, True])
def test_cli_vault_restore_reads_consent_from_a_container_too(tmp_path, calls, packed):  # noqa: F811
    marked = _memory("mem_v", "private prose", namespace="vault")
    source = _bundle(tmp_path / "bundle", _memory(), marked, redact_vault=False)
    _add_memory_rows(source, [_memory(), marked], vault_included=True, vault_redacted=False)
    if packed:
        pack_container(source, tmp_path / "all.corpus.json")
        source = tmp_path / "all.corpus.json"
    assert _cli("mif", "--source", str(source), "--preserve-metadata", "--restore-vault") == 0
    assert "private prose" in json.dumps(calls.seen)


@pytest.mark.parametrize("shape", ["json", "jsonl"])
def test_cli_leaves_out_sidecars_of_a_refused_record(tmp_path, calls, shape):  # noqa: F811
    refused = _mpf_record("mem_a", id="mem_b")
    kept = _mpf_record("mem_c")
    triples = [{"id": f"t_{name}", "memory_id": f"mem_{name}", "subject": name} for name in "abc"]
    versions = [{"id": "v", "memory_id": "mem_b"}]
    if shape == "json":
        envelope = {
            "mpf_version": "0.2.0",
            "records": [refused, kept],
            "kg_triples": triples,
            "memory_versions": versions,
        }
        args = ("json", "--file", str(_write(tmp_path / "in.json", envelope)))
    else:
        trailer = {"mpf_sidecars": True, "kg_triples": triples, "memory_versions": versions}
        args = ("json", "--jsonl", "--file", str(_write(tmp_path / "in.jsonl", [refused, kept, trailer])))
    assert _cli(*args, "--preserve-metadata") != 0
    sent = [call["body"] for call in calls.seen]
    assert [record["id"] for body in sent for record in body.get("records", [])] == ["mem_c"]
    assert [row["id"] for body in sent for row in body.get("kg_triples") or []] == ["t_c"]
    assert not any(body.get("memory_versions") for body in sent)


# ── export spool ─────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_dependent_rows_follow_an_id_with_outer_blank_space(tmp_path):
    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)
        async with store.transactional() as tx:
            await tx.conn.execute("PRAGMA defer_foreign_keys = ON")
            for old, new in (("mem_b", " mem_a\n"),):
                await tx.conn.execute("DELETE FROM memory_branches WHERE memory_id = ?", (old,))
                await tx.conn.execute("UPDATE memories SET id = ? WHERE id = ?", (new, old))
                await tx.conn.execute("DELETE FROM memory_versions WHERE memory_id = ?", (old,))
            await tx.conn.execute("DELETE FROM memory_versions WHERE memory_id = ?", ("mem_a",))
            for memory_id, subject in (("mem_a", "plain"), (" mem_a\n", "spaced")):
                await store.kg_triples.insert_kg_triple(
                    tx,
                    triple_id=f"t-{subject}",
                    subject=subject,
                    predicate="b",
                    obj="c",
                    subject_type=None,
                    object_type=None,
                    valid_from=None,
                    valid_until=None,
                    memory_id=memory_id,
                    confidence=1.0,
                    created=None,
                    owner_id="default",
                    namespace="default",
                )
            await tx.conn.execute("DELETE FROM memories WHERE id = 'mem_a'")
        await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full")
    finally:
        await store.close()
    text = (tmp_path / "bundle" / charon.SIDECAR_DIR / charon.KG_TRIPLES_SIDECAR).read_text(encoding="utf-8")
    assert [json.loads(line)["subject"] for line in text.splitlines()] == ["spaced"]


# ── containers ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_container_with_rows_states_the_bundle_they_belong_to(tmp_path):
    source = await _container(tmp_path)
    changes = {
        "manifest": lambda bundle: bundle.pop("manifest"),
        "paths": lambda bundle: bundle.pop("paths"),
        "flag": lambda bundle: bundle["manifest"].pop("sidecars_included"),
        "off": lambda bundle: bundle["manifest"].update(sidecars_included=False),
        "count": lambda bundle: bundle["manifest"].pop("count"),
        "row count": lambda bundle: next(iter(bundle["manifest"]["sidecars"].values())).pop("count"),
    }
    for name, change in changes.items():
        data = json.loads(source.read_text(encoding="utf-8"))
        change(data["extensions"]["mnemos:bundle"])
        with pytest.raises(ValueError):
            _unpack(tmp_path, data, f"out {name}")
        assert not (tmp_path / f"out {name}").exists()


@pytest.mark.asyncio
async def test_packing_refuses_sidecars_the_manifest_does_not_include(tmp_path):
    await _container(tmp_path)
    path = tmp_path / "bundle" / "mif-manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    del manifest["sidecars_included"]
    path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="sidecars"):
        pack_container(tmp_path / "bundle", tmp_path / "again.corpus.json")
    assert not (tmp_path / "again.corpus.json").exists()


def test_a_refused_container_leaves_nothing_behind(tmp_path):
    data = _packed(tmp_path)
    last = [record for record in data["records"] if record["kind"] == "memory"][-1]
    del last["payload"]["created"]
    before = {path.name for path in tmp_path.iterdir()} | {"changed.corpus.json"}
    with pytest.raises(ValueError):
        _unpack(tmp_path, data)
    assert {path.name for path in tmp_path.iterdir()} == before


def test_a_container_is_not_unpacked_through_a_link(tmp_path):
    data = _packed(tmp_path)
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    with pytest.raises(ValueError):
        _unpack(tmp_path, data, "link")
    assert list((tmp_path / "elsewhere").iterdir()) == []


def test_json_ld_context_and_type_survive_a_container(tmp_path):
    data = _packed(tmp_path)
    context = [mif.MIF_CONTEXT_URI, {"ex": "https://example.org/terms#"}]
    record = next(record for record in data["records"] if record["kind"] == "memory")
    record["payload"].update({"@context": context, "@type": ["Concept", "ex:Note"]})
    if mif.validate_concept(record["payload"]):
        record["payload"]["@type"] = mif.MIF_TYPE
    if mif.validate_concept(record["payload"]):
        pytest.skip("the schema in use allows one context only")
    _unpack(tmp_path, data)
    pack_container(tmp_path / "out", tmp_path / "again.corpus.json")
    again = json.loads((tmp_path / "again.corpus.json").read_text(encoding="utf-8"))
    (found,) = [r["payload"] for r in again["records"] if r["payload"].get("@id") == record["payload"]["@id"]]
    assert (found["@context"], found["@type"]) == (context, record["payload"]["@type"])


# ── bounds ───────────────────────────────────────────────────────────────────


def test_frontmatter_text_is_bounded_with_every_alias_written_out():
    anchor = "a: &a " + "x" * 200_000 + "\n"
    repeated = "b: [" + ", ".join(["*a"] * 2_000) + "]\n"
    with pytest.raises(ValueError, match="frontmatter"):
        mif.markdown_to_concept(f"---\nid: one\ntype: semantic\ncreated: {NOW}\n{anchor}{repeated}---\n\nbody\n")


def test_a_sidecar_row_is_refused_before_it_is_read_whole(tmp_path, monkeypatch):
    from mnemos.portability.limits import bounded_lines

    path = tmp_path / "rows.jsonl"
    path.write_text('{"a": 1}\n' + "x" * 5_000 + "\n", encoding="utf-8")
    rows = bounded_lines(path, 100, "rows")
    assert next(rows) == '{"a": 1}'
    with pytest.raises(ImportLimitError):
        next(rows)


@pytest.mark.parametrize("setting", ["MNEMOS_IMPORT_MAX_FILE_BYTES", "MNEMOS_IMPORT_MAX_RECORD_BYTES"])
def test_a_container_no_import_would_read_is_not_written(tmp_path, monkeypatch, setting):
    source = _bundle(tmp_path / "bundle", _memory(content="x" * 5_000), _memory("mem_b", "y" * 5_000))
    monkeypatch.setenv(setting, "4000")
    with pytest.raises(ImportLimitError):
        pack_container(source, tmp_path / "all.corpus.json")
    assert {path.name for path in tmp_path.iterdir()} == {"bundle"}


# ── citations ────────────────────────────────────────────────────────────────


def test_replaced_citations_replace_the_imported_ones_too():
    from mnemos.domain.memory_citations import citations_metadata_update

    fields = {"citations": [{"title": "imported"}], "summary": "kept"}
    before = {"mif": {"fields": fields, "content_sha": "0"}, "note": "kept"}
    after = citations_metadata_update(
        before,
        [{"title": "new", "url": "https://example.org/new", "citationType": "website", "citationRole": "supports"}],
    )
    assert "imported" not in json.dumps(after) and after["citations"][0]["title"] == "new"
    assert after["mif"] == {"fields": {"summary": "kept"}, "content_sha": "0"}
    assert "citations" in fields, "the input is not changed"


# ── backups ──────────────────────────────────────────────────────────────────


async def _archived_store(tmp_path: Path) -> None:
    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)
        async with store.transactional() as tx:
            await store.admin_lifecycle.archive_memory(tx, "mem_b", "root")
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_a_backup_holds_the_text_of_archived_memories(tmp_path):
    from mnemos.tools.styx.source import produce_bundle

    await _archived_store(tmp_path)
    result = await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")
    target = await _sqlite(tmp_path / "target.db")
    try:
        await charon.import_bundle_to_backend(target, result.path, preserve_owner=True, redact_vault=False)
        async with target.transactional() as tx:
            await target.admin_lifecycle.restore_memory(tx, "mem_b", "root")
            async with tx.conn.execute("SELECT content, archived_at FROM memories WHERE id = 'mem_b'") as cursor:
                row = await cursor.fetchone()
                assert (row["content"], row["archived_at"]) == ("second", None)
    finally:
        await target.close()


@pytest.mark.asyncio
async def test_a_backup_without_the_archived_text_is_not_accepted(tmp_path):
    from mnemos.tools.styx.errors import StyxError
    from mnemos.tools.styx.source import produce_bundle

    await _archived_store(tmp_path)
    store = await _sqlite(tmp_path / "source.db")
    try:
        async with store.transactional() as tx:
            await tx.conn.execute("DELETE FROM memory_archive")
    finally:
        await store.close()
    with pytest.raises(StyxError, match="archived"):
        await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")


@pytest.mark.asyncio
async def test_backend_backup_restores_a_legacy_consolidated_member(tmp_path):
    from mnemos.tools.styx.source import produce_bundle
    from tests.test_portability_fixes_r2_cross_backend import _run
    from tests.test_portability_fixes_r3_cross_backend import _set_head
    from tests.test_portability_restore_boundaries_cross_backend import _consolidate_pair

    source = await _sqlite(tmp_path / "source.db")
    try:
        _, member, _, first = await _consolidate_pair(source)
        await _set_head(source, member, first)
        await _run(source, "DELETE FROM memory_versions WHERE memory_id = ? AND version_num > 1", member)
    finally:
        await source.close()

    backup = await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")
    target = await _sqlite(tmp_path / "target.db")
    try:
        report = await charon.import_bundle_to_backend(target, backup.path, preserve_owner=True, redact_vault=False)
        assert report["memories_inserted"] == 2
        async with target.transactional() as tx:
            live = await target.memories.fetch_memory_by_id(tx, member)
            head = await target.memory_branches.lock_memory_branch_head(tx, memory_id=member, name="main")
            assert live["permission_mode"] == 400
            assert await charon._head_matches_memory(target, tx, member, head)
    finally:
        await target.close()


@pytest.mark.asyncio
async def test_backend_backup_restores_a_literal_empty_sqlite_category(tmp_path):
    from mnemos.tools.styx.source import produce_bundle
    from tests.test_portability_fixes_r2_cross_backend import ROOT, _add
    from tests.test_portability_fixes_r3_cross_backend import _head

    memory_id = "mem_empty_category"
    source = await _sqlite(tmp_path / "source.db")
    try:
        await _add(source, memory_id)
        async with source.transactional() as tx:
            await source.memories.update_memory(tx, memory_id, visibility=ROOT, fields={"category": ""})
        source_head = await _head(source, memory_id)
    finally:
        await source.close()

    backup = await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")
    target = await _sqlite(tmp_path / "target.db")
    try:
        report = await charon.import_bundle_to_backend(target, backup.path, preserve_owner=True, redact_vault=False)
        assert report["memories_inserted"] == 1
        assert await _head(target, memory_id) == source_head
        async with target.transactional() as tx:
            assert (await target.memories.fetch_memory_by_id(tx, memory_id))["category"] == ""
            assert await charon._head_matches_memory(target, tx, memory_id, source_head)
    finally:
        await target.close()


@pytest.mark.asyncio
async def test_http_backup_restores_literal_blank_memory_and_history(tmp_path):
    from mnemos.domain.portability.schemas import MPFEnvelope
    from mnemos.tools.export_stream import write_export
    from mnemos.tools.styx.source import _validate_http_export
    from tests.test_portability_fixes_r2_cross_backend import ROOT_USER, _add, _all, _export, _import
    from tests.test_portability_fixes_r3_cross_backend import _delete
    from tests.test_portability_fixes_r6 import _update

    source = await _sqlite(tmp_path / "source.db")
    try:
        await _add(source, "mem_blank", content="")
        await _update(source, "mem_blank", "   ")
        await _add(source, "mem_removed", content="removed")
        await _delete(source, "mem_removed")
        page = (await _export(source, include_secrets=True)).model_dump(mode="json", exclude_none=True)
    finally:
        await source.close()
    assert page["deletion_log"]
    wire = _write(tmp_path / "export.ndjson", [page, {"export_complete": True, "record_count": 1}])
    assert _validate_http_export(wire) == 1
    payload = tmp_path / "export.mpf.json"
    with wire.open(encoding="utf-8") as stream:
        assert write_export(map(json.loads, stream), payload) == 1

    target = await _sqlite(tmp_path / "target.db")
    try:
        data = MPFEnvelope.model_validate_json(payload.read_text(encoding="utf-8"))
        assert (await _import(target, data, user=ROOT_USER, preserve_owner=True)).imported == 1
        versions = await _all(
            target, "SELECT content FROM memory_versions WHERE memory_id = ? ORDER BY version_num", "mem_blank",
        )
        assert [row["content"] for row in versions] == ["", "   "]
        (live,) = await _all(target, "SELECT content FROM memories WHERE id = ?", "mem_blank")
        assert live["content"] == "   "
        assert await _all(target, "SELECT memory_id FROM deletion_log WHERE memory_id = ?", "mem_removed")
    finally:
        await target.close()


def test_a_served_backup_needs_the_archived_text(tmp_path):
    from mnemos.tools.styx.errors import StyxError
    from mnemos.tools.styx.source import _validate_http_export

    record = _mpf_record("mem_b", content="ARCHIVED:mem_b", archived_at=NOW)
    done = {"export_complete": True, "record_count": 1}
    with pytest.raises(StyxError, match="archived"):
        _validate_http_export(_write(tmp_path / "bare.ndjson", [{"records": [record]}, done]))
    record["payload"]["archive"] = {"archived_at": NOW, "archived_by": "root", "memory": {"content": "second"}}
    assert _validate_http_export(_write(tmp_path / "whole.ndjson", [{"records": [record]}, done])) == 1


@pytest.mark.asyncio
async def test_a_backup_reads_a_store_with_another_vector_width(tmp_path):
    from types import SimpleNamespace

    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.tools.styx.source import produce_bundle

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=384))
    store = SqliteBackend(tmp_path / "source.db", settings)
    await store.open()
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)
    finally:
        await store.close()
    assert (await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")).record_count == 2


@pytest.mark.asyncio
async def test_a_backup_names_a_store_whose_vectors_have_several_widths(tmp_path):
    from mnemos.tools.styx.errors import StyxError
    from mnemos.tools.styx.source import produce_bundle

    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)
        async with store.transactional() as tx:
            for memory_id, vector in (("mem_a", "[1.0, 0.5]"), ("mem_b", "[1.0, 0.5, 0.25]")):
                await tx.conn.execute("UPDATE memories SET embedding = ? WHERE id = ?", (vector, memory_id))
    finally:
        await store.close()
    with pytest.raises(StyxError, match="several widths"):
        await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")


def test_conversion_takes_the_text_of_an_archived_record(tmp_path):
    from mnemos.tools import mpf_to_mif

    stub = _mpf_record("mem_b", content="ARCHIVED:mem_b", archived_at=NOW)
    held = _mpf_record("mem_b", content="ARCHIVED:mem_b", archived_at=NOW)
    held["payload"]["archive"] = {"archived_at": NOW, "archived_by": "root", "memory": {"content": "second"}}
    for name, record, message in (("bare", stub, "archived text"), ("whole", held, "archived state")):
        source = _write(tmp_path / f"{name}.json", {"mpf_version": "0.2.0", "records": [record]})
        with pytest.raises(RuntimeError, match=message):
            mpf_to_mif.convert(source, tmp_path / name)
    mpf_to_mif.convert(tmp_path / "whole.json", tmp_path / "out", drop_unsupported_sidecars=True)
    text = _text(tmp_path / "out")
    assert "second" in text and "ARCHIVED:" not in text
