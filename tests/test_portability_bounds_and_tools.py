"""Bundles, containers and the command-line tools: bounds, completeness, designation."""

from __future__ import annotations

import io
import json
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.portability import charon, mif
from mnemos.portability.container import pack_container, unpack_container
from mnemos.portability.limits import ImportLimitError, loads_strict
from mnemos.tools import memory_import, mpf_to_mif

NOW = "2026-01-01T00:00:00Z"
TOKEN = "sk-proj-" + "A1b2C3d4E5f6G7h8" * 3


def _memory(memory_id: str = "mem_a", content: str = "first", **fields) -> dict:
    return {"id": memory_id, "content": content, "category": "facts", "created": NOW, **fields}


def _bundle(root: Path, *memories: dict, **options) -> Path:
    charon.export_bundle(list(memories) or [_memory(), _memory("mem_b", "second")], root, **{"mode": "full", **options})
    return root


def _concept_files(root: Path) -> list[Path]:
    return [path for path in root.rglob("*.md") if path.name not in mif.RESERVED_FILENAMES]


def _text(root: Path) -> str:
    return "".join(path.read_text(encoding="utf-8") for path in root.rglob("*") if path.is_file())


async def _sqlite(path: Path):
    from mnemos.persistence.sqlite import SqliteBackend

    store = SqliteBackend(path, SimpleNamespace())
    await store.open()
    return store


# ── containers ───────────────────────────────────────────────────────────────


async def _container(tmp_path: Path) -> Path:
    """A container with memories, history and deletion records."""
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(
            store,
            _bundle(tmp_path / "seed", _memory(), _memory("mem_b", "second"), _memory("mem_c", "third")),
            preserve_owner=True,
        )
        root = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
        async with store.transactional() as tx:
            assert await store.memories.delete_memory(tx, "mem_c", visibility=root, requested_by="root")
        await charon.export_bundle_from_backend(store, tmp_path / "bundle", mode="full", include_history=True)
    finally:
        await store.close()
    pack_container(tmp_path / "bundle", tmp_path / "all.corpus.json")
    return tmp_path / "all.corpus.json"


@pytest.mark.asyncio
async def test_container_has_to_hold_what_its_bundle_declared(tmp_path):
    source = await _container(tmp_path)
    data = json.loads(source.read_text(encoding="utf-8"))
    unpack_container(source, tmp_path / "whole")
    key = next(name for name in data["extensions"] if "ombstone" in name)

    without_deletions = json.loads(json.dumps(data))
    del without_deletions["extensions"][key]
    fewer_deletions = json.loads(json.dumps(data))
    fewer_deletions["extensions"][key] = []
    fewer_memories = json.loads(json.dumps(data))
    fewer_memories["records"] = [r for r in data["records"] if r["kind"] == "memory"][:1]
    for number, changed in enumerate((without_deletions, fewer_deletions, fewer_memories)):
        path = tmp_path / f"changed{number}.corpus.json"
        path.write_text(json.dumps(changed), encoding="utf-8")
        with pytest.raises(ValueError, match="declares"):
            unpack_container(path, tmp_path / f"out{number}")
        with pytest.raises(ValueError, match="declares"):
            charon.import_bundle(path)


def _packed(tmp_path: Path) -> dict:
    pack_container(_bundle(tmp_path / "bundle"), tmp_path / "all.corpus.json")
    return json.loads((tmp_path / "all.corpus.json").read_text(encoding="utf-8"))


def _unpack(tmp_path: Path, data: dict, out: str = "out"):
    path = tmp_path / "changed.corpus.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return unpack_container(path, tmp_path / out)


@pytest.mark.parametrize(
    "paths",
    [
        ("semantic/a.md", "semantic/./a.md"),
        ("semantic/a.md", "semantic//a.md"),
        ("semantic/a.md", "semantic/A.md"),
        ("semantic/a.md", "semantic/index.md"),
        ("semantic/a.md", "_sidecars/a.md"),
        ("semantic/a.md", "semantic/a.json"),
        ("semantic/a.md", "../a.md"),
        ("semantic/a.md", "/a.md"),
        ("semantic/a.md", ""),
        ("semantic/a.md", f"{charon.MANIFEST_NAME}/b.md"),
        ("semantic/a.md", "mif-documents.jsonl/b.md"),
    ],
)
def test_container_paths_are_distinct_plain_concept_files(tmp_path, paths):
    data = _packed(tmp_path)
    stated = data["extensions"]["mnemos:bundle"]["paths"]
    data["extensions"]["mnemos:bundle"]["paths"] = dict(zip(stated, paths))
    with pytest.raises(ValueError):
        _unpack(tmp_path, data)


def test_container_is_unpacked_into_a_fresh_directory(tmp_path):
    data = _packed(tmp_path)
    (tmp_path / "used").mkdir()
    (tmp_path / "used" / "note.txt").write_text("kept", encoding="utf-8")
    with pytest.raises(ValueError, match="not empty"):
        _unpack(tmp_path, data, "used")
    assert [path.name for path in (tmp_path / "used").iterdir()] == ["note.txt"]
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "linked").mkdir()
    (tmp_path / "linked" / charon.SIDECAR_DIR).symlink_to(tmp_path / "elsewhere", target_is_directory=True)
    with pytest.raises(ValueError, match="not empty"):
        _unpack(tmp_path, data, "linked")
    assert list((tmp_path / "elsewhere").iterdir()) == []


@pytest.mark.parametrize("name", [charon.MANIFEST_NAME, "mif-documents.jsonl", "mif-corpus.json"])
def test_packing_reads_files_inside_the_bundle_only(tmp_path, name):
    bundle = _bundle(tmp_path / "bundle")
    outside = tmp_path / "outside.json"
    outside.write_text((bundle / charon.MANIFEST_NAME).read_text(encoding="utf-8"), encoding="utf-8")
    (bundle / name).unlink(missing_ok=True)
    (bundle / name).symlink_to(outside)
    with pytest.raises(ValueError):
        pack_container(bundle, tmp_path / "all.corpus.json")


@pytest.mark.parametrize(
    "change",
    [
        {"content": {"text": "an object"}},
        {"content": ["a", "list"]},
        {"content": " \t "},
        {"id": "urn:mif:00000000-0000-4000-8000-000000000000"},
        {"type": "episodic"},
    ],
)
def test_container_concepts_are_checked_as_written(tmp_path, change):
    data = _packed(tmp_path)
    data["records"][0]["payload"].update(change)
    with pytest.raises(ValueError, match=r"records\[0\]"):
        _unpack(tmp_path, data)


# ── bounds ───────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("frontmatter", "message"),
    [
        (
            "a: &a [x, x, x, x, x, x, x, x, x]\n"
            + "".join(
                f"{name}: &{name} [{', '.join(['*' + previous] * 9)}]\n" for previous, name in zip("abcdefg", "bcdefgh")
            ),
            "expands to more",
        ),
        ("a: &a [*a]\n", "includes itself"),
        ("a: " + "[" * 150 + "]" * 150 + "\n", "nested deeper"),
        ("namespace: a\nnamespace: b\n", "duplicate key"),
        ("properties: {1: a, '1': b}\n", "duplicate key"),
        ("properties: {mnemos:vaulted: true, mnemos:vaulted: false}\n", "duplicate key"),
        ("extensions: {extras: !!set {a, b}}\n", "JSON values"),
    ],
)
def test_frontmatter_is_bounded(frontmatter, message):
    with pytest.raises(ValueError, match=message):
        mif.markdown_to_concept(f"---\n{frontmatter}---\n\nbody\n")


def test_frontmatter_may_repeat_a_value():
    required = f"id: a\ntype: semantic\ncreated: {NOW}\n"
    concept = mif.markdown_to_concept(f"---\n{required}first: &a [x, y]\nsecond: *a\n---\n\nbody\n")
    assert concept["content"].strip() == "body"


def test_frontmatter_uses_the_configured_depth(monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_DEPTH", "4")
    with pytest.raises(ValueError, match="nested deeper"):
        mif._split_frontmatter("---\nkey: [[[[x]]]]\n---\nbody")


def test_frontmatter_preserves_next_line_and_fence_prefix():
    concept = mif.memory_to_concept(_memory())
    concept["title"] = "first\x85second"
    text = mif.concept_to_markdown(concept)
    assert mif.markdown_to_concept(text)["title"] == concept["title"]
    assert mif.markdown_to_concept(text.replace("\n", "\r\n"))["title"] == concept["title"]
    fm, body = mif._split_frontmatter("---\nid: example\n---note: example\ntitle: kept\n---\n\nbody\n")
    assert fm["title"] == "kept" and body == "body"


@pytest.mark.parametrize("key", ["paths", "manifest"])
def test_container_bundle_requires_object_members(tmp_path, key):
    data = _packed(tmp_path)
    data["extensions"]["mnemos:bundle"][key] = []
    with pytest.raises(ValueError, match=key):
        _unpack(tmp_path, data)


def test_container_checks_the_rendered_inventory_entry(tmp_path, monkeypatch):
    data = _packed(tmp_path)
    paths = data["extensions"]["mnemos:bundle"]["paths"]
    paths[next(iter(paths))] = ("a" * 170 + "/") * 5 + "note.md"
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", "800")
    with pytest.raises(ImportLimitError, match=charon.MANIFEST_NAME):
        _unpack(tmp_path, data)
    assert not (tmp_path / "out").exists()


def test_inventory_counts_concepts_separately_from_sidecar_rows(tmp_path, monkeypatch):
    data = _packed(tmp_path)
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_SIDECAR_ROWS", "1")
    _unpack(tmp_path, data)
    assert len(charon.import_bundle(tmp_path / "out")) == 2


def test_concept_paths_must_name_files(tmp_path):
    bundle = tmp_path / "bundle"
    (bundle / "name.md").mkdir(parents=True)
    with pytest.raises(ValueError, match="regular file"):
        charon.import_bundle(bundle)
    with pytest.raises(ValueError, match="regular file"):
        pack_container(bundle, tmp_path / "bundle.corpus.json")


def test_expansion_includes_the_readers_concept_budget(tmp_path, monkeypatch):
    data = {
        "@type": "MemoryCorpus",
        "containerProfileVersion": "0.1.0",
        "records": [{"kind": "memory", "payload": mif.memory_to_concept(_memory(content='"' * 5000))}],
    }
    packed = tmp_path / "compact.corpus.json"
    packed.write_text(json.dumps(data, separators=(",", ":")), encoding="utf-8")
    out = tmp_path / "first"
    unpack_container(packed, out)
    physical = sum(path.stat().st_size for path in out.rglob("*") if path.is_file())
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", str(max(physical, packed.stat().st_size)))
    with pytest.raises(ImportLimitError, match="expands"):
        charon.import_bundle(out)
    with pytest.raises(ImportLimitError, match="expanded bundle|expands"):
        unpack_container(packed, tmp_path / "second")
    assert not (tmp_path / "second").exists()


def test_concept_writer_applies_reader_frontmatter_limits(tmp_path, monkeypatch):
    monkeypatch.setattr(mif, "MAX_FRONTMATTER_CHARS", 40)
    with pytest.raises(ValueError, match="frontmatter"):
        _bundle(tmp_path / "out", _memory())
    assert not (tmp_path / "out" / charon.CONFIG_PATH).exists()


def test_truncated_sidecar_still_declares_the_written_count(tmp_path):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    _write_bundle_sidecar(root, "tombstones", charon.TOMBSTONES_SIDECAR, [], count=1)
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["sidecars"]["tombstones"]["truncated"] = True
    _write(path, manifest)
    with pytest.raises(ValueError, match="declares 1 tombstones"):
        charon.bundle_deletion_records(root)


@pytest.mark.parametrize("embedding", [[True], ["1"], [10**400], "[true]", '["1"]'])
def test_sidecar_vectors_require_numeric_elements(embedding):
    row = _memory(embedding=embedding)
    assert charon._merge_memory_import_row(_memory(), row)["embedding"] is None


def test_encoded_vector_keeps_only_a_text_model_version():
    row = _memory(embedding="[1, 0]", embedding_identity={"model": "example", "model_version": 1})
    assert charon._merge_memory_import_row(_memory(), row)["embedding"] == [1.0, 0.0]
    assert charon._stated_vector_identity(row) is None
    row["embedding_identity"]["model_version"] = "1"
    assert charon._stated_vector_identity(row).model_version == "1"


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ('{"a": NaN}', "not JSON"),
        ('{"a": 1e999}', "out of range"),
        ('{"a": 1, "a": 2}', "duplicate key"),
        ("[" * 200 + "]" * 200, "nested deeper"),
    ],
)
def test_strict_json(text, message):
    with pytest.raises(ValueError, match=message):
        loads_strict(text)
    assert loads_strict('{"a": "[[[[", "b": [1, 2.5]}') == {"a": "[[[[", "b": [1, 2.5]}


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("MNEMOS_IMPORT_MAX_FILE_BYTES", "64"),
        ("MNEMOS_IMPORT_MAX_TOTAL_BYTES", "64"),
        ("MNEMOS_IMPORT_MAX_RECORD_BYTES", "64"),
        ("MNEMOS_IMPORT_MAX_RECORDS", "1"),
    ],
)
def test_bundle_and_container_sizes_are_bounded(tmp_path, monkeypatch, setting, value):
    bundle = _bundle(tmp_path / "bundle")
    pack_container(bundle, tmp_path / "all.corpus.json")
    monkeypatch.setenv(setting, value)
    with pytest.raises(ImportLimitError):
        charon.import_bundle(bundle)
    if setting != "MNEMOS_IMPORT_MAX_TOTAL_BYTES":
        with pytest.raises(ImportLimitError):
            unpack_container(tmp_path / "all.corpus.json", tmp_path / "out")


def test_sidecar_rows_are_bounded(tmp_path, monkeypatch):
    path = tmp_path / "rows.jsonl"
    path.write_text('{"a": 1}\n' * 3, encoding="utf-8")
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_SIDECAR_ROWS", "2")
    with pytest.raises(ImportLimitError, match="more than 2 rows"):
        charon._read_jsonl(path, root=tmp_path)


def test_non_finite_numbers_are_exported_as_null():
    assert charon._jsonable({"a": float("inf"), "b": [float("nan"), 1.5]}) == {"a": None, "b": [None, 1.5]}


# ── export directories ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_export_does_not_join_an_interrupted_one(tmp_path, monkeypatch):
    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)

        async def interrupted(*args, **options):
            raise RuntimeError("stopped")

        monkeypatch.setattr(charon, "_export_tombstones", interrupted)
        with pytest.raises(RuntimeError, match="stopped"):
            await charon.export_bundle_from_backend(store, tmp_path / "out", mode="full")
        monkeypatch.undo()
        assert _concept_files(tmp_path / "out"), "the interrupted export left files behind"
        with pytest.raises(ValueError, match="interrupted"):
            await charon.export_bundle_from_backend(store, tmp_path / "out")
        (tmp_path / "other").mkdir()
        (tmp_path / "other" / "old.md").write_text("old", encoding="utf-8")
        with pytest.raises(ValueError, match="not empty"):
            await charon.export_bundle_from_backend(store, tmp_path / "other")
        (tmp_path / "empty").mkdir()
        await charon.export_bundle_from_backend(store, tmp_path / "empty")
    finally:
        await store.close()


# ── concepts from elsewhere and from earlier releases ────────────────────────


def test_redaction_keeps_an_unchanged_foreign_concept_unchanged():
    concept = {
        "@context": "https://mif-spec.dev/schema/context.jsonld",
        "@type": "Concept",
        "@id": "urn:mif:11111111-1111-4111-8111-111111111111",
        "conceptType": "semantic",
        "content": "A fact.",
        "created": NOW,
        "modified": "2026-01-02T00:00:00Z",
        "summary": "A foreign summary.",
    }
    memory = mif.concept_to_memory(concept)
    memory.setdefault("id", "mem_foreign")
    plain = mif.memory_to_concept(memory)
    shared = mif.memory_to_concept(charon._redact_row(memory))
    assert plain["summary"] == "A foreign summary."
    assert shared["summary"] == plain["summary"] and shared.get("modified") == plain.get("modified")
    # A body edited since the import is not marked as the imported one.
    edited = charon._redact_row({**memory, "content": "Another fact."})
    assert "content_sha" not in edited["metadata"]["mif"]


def test_removed_citations_are_not_taken_from_the_imported_concept():
    from mnemos.domain.memory_citations import citations_metadata_update

    fields = {"citations": [{"title": "x" * 2000}], "summary": "kept"}
    before = {"mif": {"fields": fields, "content_sha": "0"}, "citations": [{"title": "t"}], "note": "kept"}
    after = citations_metadata_update(before, [])
    assert after == {"mif": {"fields": {"summary": "kept"}, "content_sha": "0"}, "note": "kept"}
    assert before["mif"]["fields"] is fields and "citations" in fields, "the input is not changed"


@pytest.mark.asyncio
async def test_concept_only_restore_takes_the_rating_from_an_earlier_release(tmp_path):
    bundle = _bundle(tmp_path / "bundle", _memory(quality_rating=85))
    (path,) = _concept_files(bundle)
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    assert concept["properties"].pop("mnemos:quality_rating") == 85
    concept.setdefault("provenance", {})["confidence"] = 0.85
    path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")

    ratings = {}
    for name, options in (("own", {"preserve_owner": True}), ("ordinary", {"owner_id": "bob", "namespace": "team"})):
        store = await _sqlite(tmp_path / f"{name}.db")
        try:
            await charon.import_bundle_to_backend(store, bundle, **options)
            async with store.transactional() as tx:
                async with tx.conn.execute("SELECT quality_rating FROM memories") as cursor:
                    ratings[name] = (await cursor.fetchone())["quality_rating"]
        finally:
            await store.close()
    assert ratings["own"] == 85 and ratings["ordinary"] != 85


# ── offline conversion ───────────────────────────────────────────────────────


def _mpf_record(record_id: str = "mem_a", **payload) -> dict:
    body = {"content": f"text of {record_id}", "category": "facts", "created": NOW, **payload}
    return {"id": record_id, "kind": "memory", "payload_version": "mnemos-3.1", "payload": body}


def _write(path: Path, value) -> Path:
    lines = value if isinstance(value, list) else [value]
    path.write_text("\n".join(json.dumps(line) for line in lines) + "\n", encoding="utf-8")
    return path


def test_conversion_keeps_a_vault_marking(tmp_path):
    record = _mpf_record(content="private prose", metadata={"secret_vaulted": True}, namespace="work")
    source = _write(tmp_path / "in.json", {"mpf_version": "0.1.1", "records": [record]})
    mpf_to_mif.convert(source, tmp_path / "default")
    assert "private prose" not in _text(tmp_path / "default")
    mpf_to_mif.convert(source, tmp_path / "asked", redact_vault=False)
    (row,) = charon.import_bundle(tmp_path / "asked")
    assert row["content"] == "private prose" and row["metadata"]["secret_vaulted"] is True


@pytest.mark.parametrize("suffix", ["json", "jsonl"])
def test_conversion_keeps_origin_and_encoded_citations(tmp_path, suffix):
    origin = {"kind": "url", "ref": "https://example.org/source"}
    citation = {
        "@type": "Citation", "citationType": "website", "citationRole": "supports",
        "title": "A source", "url": "https://example.org/another",
    }
    row = _mpf_record(origin=origin, metadata_json=json.dumps({"citations": [citation]}))
    source = _write(tmp_path / f"in.{suffix}", [row] if suffix == "jsonl" else {"records": [row]})
    mpf_to_mif.convert(source, tmp_path / "out")
    (memory,) = charon.import_bundle(tmp_path / "out")
    assert memory["metadata"]["origin"] == origin
    assert memory["metadata"]["citations"] == [citation]


@pytest.mark.parametrize("archived", [False, True])
def test_conversion_uses_recorded_spans_from_encoded_metadata(tmp_path, archived):
    payload = {"content": "a blue meadow", "metadata": {}, "metadata_json": '{"secret_redact_spans":[[2,13]]}'}
    record = _mpf_record(**payload)
    if archived:
        record = _mpf_record(content="ARCHIVED:mem_a", archived_at=NOW, archive={
            "archived_at": NOW, "archived_by": "root", "memory": payload,
        })
    source = _write(tmp_path / "source.json", {"records": [record]})
    mpf_to_mif.convert(source, tmp_path / "out", drop_unsupported_sidecars=archived)
    assert "blue meadow" not in _text(tmp_path / "out")
    assert charon.import_bundle(tmp_path / "out")[0]["content"] == "a [REDACTED]"


def test_bundle_writer_requires_consistent_metadata_copies(tmp_path):
    row = _memory(metadata={"note": "one"}, metadata_json={"secret_redact_spans": [[0, 2]]})
    with pytest.raises(ValueError, match="metadata and metadata_json"):
        _bundle(tmp_path / "out", row, mode="shareable")


@pytest.mark.parametrize("suffix", ["json", "jsonl"])
def test_conversion_reports_inline_vectors(tmp_path, suffix):
    row = _mpf_record(embedding=[1.0], embedding_identity={"model": "example"})
    source = _write(tmp_path / f"in.{suffix}", [row] if suffix == "jsonl" else {"records": [row]})
    with pytest.raises(RuntimeError, match="inline embedding.*inline embedding_identity"):
        mpf_to_mif.convert(source, tmp_path / "out")
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize(
    "name, data",
    [
        ("in.json", _mpf_record()),
        ("in.json", {"records": [_mpf_record()], "record_count": 2}),
        ("in.jsonl", {"records": [_mpf_record()]}),
        ("in.jsonl", {**_mpf_record(), "payload": [["content", "body"]]}),
        ("in.jsonl", {**_mpf_record(), "id": None}),
    ],
)
def test_conversion_checks_the_record_structure(tmp_path, name, data):
    with pytest.raises(ValueError):
        mpf_to_mif.convert(_write(tmp_path / name, data), tmp_path / "out")
    assert not (tmp_path / "out").exists()


@pytest.mark.parametrize("field", ["metadata", "metadata_json"])
def test_encoded_metadata_has_one_vault_designation(tmp_path, field):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    encoded = r'{"secret_\u0076aulted": true}'
    row = _memory(**{field: encoded})
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [row])
    loaded, rows, _ = charon.read_bundle(root)
    assert charon.vault_designations(loaded, rows) == ({"mem_a"}, {mif.concept_urn("mem_a")})
    row[field] = r'{"secret_\u0076aulted": true, "secret_vaulted": false}'
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [row])
    with pytest.raises(ValueError, match="duplicate key"):
        charon.read_bundle(root)
    source = _write(tmp_path / "source.json", {"records": [_mpf_record(**{field: row[field]})]})
    with pytest.raises(ValueError, match="duplicate key"):
        mpf_to_mif.convert(source, tmp_path / "out")


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("in.jsonl", [{**_mpf_record(), "provenance": {"source": "x"}}]),
        ("in.jsonl", [_mpf_record(), {"mpf_sidecars": True, "embeddings": {"mem_a": [0.1, 0.2]}}]),
        ("in.json", {"mpf_version": "0.2", "records": [_mpf_record()], "embeddings": {"mem_a": [0.1, 0.2]}}),
    ],
)
def test_conversion_names_every_input_it_would_lose(tmp_path, name, content):
    source = _write(tmp_path / name, content)
    with pytest.raises(Exception, match="provenance|embeddings"):
        mpf_to_mif.convert(source, tmp_path / "out")
    mpf_to_mif.convert(source, tmp_path / "accepted", drop_unsupported_sidecars=True)
    assert len(charon.import_bundle(tmp_path / "accepted")) == 1


# ── import command ───────────────────────────────────────────────────────────


@pytest.fixture
def calls(monkeypatch):
    seen: list[dict] = []
    seen_extra: dict = {}

    def _urlopen(request, timeout=None):
        url = urllib.parse.urlsplit(request.full_url)
        body = json.loads(request.data)
        seen.append({"path": url.path, "query": url.query, "body": body})
        payload = {"imported": len(body.get("records", [])), "skipped": 0, "failed": 0, **seen_extra}
        response = io.BytesIO(json.dumps(payload).encode("utf-8"))
        response.status = 200
        response.__enter__ = lambda *a: response
        response.__exit__ = lambda *a: False
        return response

    monkeypatch.setattr(memory_import.urllib.request, "urlopen", _urlopen)
    return SimpleNamespace(seen=seen, extra=seen_extra)


def _cli(*argv: str) -> int:
    return memory_import.main([*argv, "--endpoint", "http://cli.invalid"])


_FULL_ROW = {
    "content": "  text with its own spacing\n",
    "verbatim_content": "  verbatim\n",
    "owner_id": "alice",
    "namespace": "work",
    "group_id": "team-now",
    "permission_mode": 640,
}


@pytest.mark.parametrize("shape", ["flat", "jsonl-trailer", "mif"])
def test_trusted_cli_restore_sends_the_whole_row(tmp_path, calls, shape):
    flat = {"id": "mem_a", "category": "facts", "created": NOW, **_FULL_ROW}
    if shape == "flat":
        args = ("json", "--file", str(_write(tmp_path / "in.json", [[flat]])))
    elif shape == "jsonl-trailer":
        trailer = {"mpf_sidecars": True, "kg_triples": [{"id": "t", "memory_id": "mem_a"}]}
        args = ("json", "--jsonl", "--file", str(_write(tmp_path / "in.jsonl", [flat, trailer])))
    else:
        args = ("mif", "--source", str(_bundle(tmp_path / "bundle", flat)))
    assert _cli(*args, "--preserve-metadata") == 0
    (record,) = [record for call in calls.seen for record in call["body"]["records"]]
    expected = dict(_FULL_ROW)
    if shape == "mif":
        # A Markdown body does not keep its outer blank space.
        assert record["payload"]["content"].strip() == expected.pop("content").strip()
        expected.pop("verbatim_content")
        # A concept file does not state a group; only the sidecar does.
        expected.pop("group_id")
    assert {name: record["payload"].get(name) for name in expected} == expected


def test_ordinary_cli_import_leaves_ownership_to_the_server(tmp_path, calls):
    source = _write(tmp_path / "in.json", [[{"id": "mem_a", "category": "facts", **_FULL_ROW}]])
    assert _cli("json", "--file", str(source)) == 0
    (record,) = [record for call in calls.seen for record in call["body"].get("records", [])]
    assert not {"owner_id", "namespace", "group_id", "permission_mode"} & set(record["payload"])


@pytest.mark.parametrize("option", [("--owner-id", "bob"), ("--namespace", "team")])
@pytest.mark.parametrize("shape", ["deletions", "mixed", "jsonl"])
def test_cli_scope_override_refuses_a_source_with_sidecars(tmp_path, calls, capsys, option, shape):
    deletions = [{"id": "d1", "record_id": "mem_gone", "deleted_at": NOW}]
    records = [] if shape == "deletions" else [_mpf_record()]
    if shape == "jsonl":
        source = _write(tmp_path / "in.jsonl", [*records, {"mpf_sidecars": True, "deletion_log": deletions}])
        args = ("json", "--jsonl", "--file", str(source))
    else:
        envelope = {"mpf_version": "0.2.0", "records": records, "deletion_log": deletions}
        args = ("json", "--file", str(_write(tmp_path / "in.json", envelope)))
    assert _cli(*args, "--preserve-metadata", *option) != 0
    assert calls.seen == []
    assert "nothing was imported" in capsys.readouterr().err


def test_cli_ordinary_import_of_deletions_only_is_a_failure(tmp_path, calls):
    envelope = {"mpf_version": "0.2.0", "records": [], "deletion_log": [{"id": "d1", "record_id": "mem_gone"}]}
    assert _cli("json", "--file", str(_write(tmp_path / "in.json", envelope))) != 0
    assert calls.seen == []


def test_cli_returns_what_the_server_left_out(tmp_path, calls):
    calls.extra.update({"imported": 0, "skipped": 1, "deleted_skipped": 1, "sidecars_skipped": {"kg_triples": 2}})
    source = _write(tmp_path / "in.json", [[{"id": "mem_a", "content": "x"}]])
    importer = memory_import.JsonImporter(str(source), endpoint="http://cli.invalid")
    stats = importer.run()
    assert stats["reconciliation"] == {"skipped": 1, "deleted_skipped": 1, "sidecars_skipped.kg_triples": 2}


def test_cli_reports_an_unreadable_bundle(tmp_path, calls, monkeypatch, capsys):
    bundle = _bundle(tmp_path / "bundle")
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORDS", "1")
    assert _cli("mif", "--source", str(bundle)) != 0
    assert calls.seen == [] and "Cannot read MIF bundle" in capsys.readouterr().err


def test_cli_mif_import_leaves_out_concepts_marked_as_vault(tmp_path, calls):
    marked = _memory("mem_v", "private prose", namespace="work", metadata={"secret_vaulted": True})
    bundle = _bundle(tmp_path / "bundle", _memory(), marked, redact_vault=False)
    assert _cli("mif", "--source", str(bundle)) == 0
    assert "private prose" not in json.dumps(calls.seen)


# ── backups ──────────────────────────────────────────────────────────────────


def _backup_config(tmp_path: Path):
    from mnemos.tools.styx.config import StyxConfig

    return StyxConfig(
        gdrive_folder_id="f",
        age_recipient="age1" + "q" * 58,
        sqlite_path=tmp_path / "source.db",
        work_dir=tmp_path,
    )


@pytest.mark.asyncio
async def test_backup_holds_archived_memories_and_standalone_graph_rows(tmp_path):
    from mnemos.tools.styx.source import produce_bundle

    store = await _sqlite(tmp_path / "source.db")
    try:
        await charon.import_bundle_to_backend(store, _bundle(tmp_path / "seed"), preserve_owner=True)
        async with store.transactional() as tx:
            await tx.conn.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = 'mem_b'")
            await store.kg_triples.insert_kg_triple(
                tx,
                triple_id="standalone",
                subject="a",
                predicate="b",
                obj="c",
                subject_type=None,
                object_type=None,
                valid_from=None,
                valid_until=None,
                memory_id=None,
                confidence=1.0,
                created=None,
                owner_id="default",
                namespace="default",
            )
    finally:
        await store.close()
    result = await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")

    target = await _sqlite(tmp_path / "target.db")
    try:
        await charon.import_bundle_to_backend(target, result.path, preserve_owner=True, redact_vault=False)
        async with target.transactional() as tx:
            async with tx.conn.execute(
                "SELECT id, archived_at IS NOT NULL AS archived FROM memories ORDER BY id"
            ) as cursor:
                assert {row["id"]: row["archived"] for row in await cursor.fetchall()} == {"mem_a": 0, "mem_b": 1}
            async with tx.conn.execute("SELECT id FROM kg_triples") as cursor:
                assert [row["id"] for row in await cursor.fetchall()] == ["standalone"]
    finally:
        await target.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda manifest: manifest["sidecars"]["kg_triples"].update(truncated=True), "truncated"),
        (lambda manifest: manifest["sidecars"].pop("memory_versions"), "missing"),
        (lambda manifest: manifest.update(vault_redacted=True), "vault is redacted"),
        (lambda manifest: manifest.update(mode="shareable"), "mode"),
    ],
)
async def test_backup_that_would_not_restore_is_not_accepted(tmp_path, monkeypatch, change, message):
    from mnemos.tools.styx.errors import StyxError
    from mnemos.tools.styx.source import produce_bundle

    await (await _sqlite(tmp_path / "source.db")).close()
    real = charon.export_bundle_from_backend

    async def changed(*args, **options):
        manifest = await real(*args, **options)
        change(manifest)
        return manifest

    monkeypatch.setattr(charon, "export_bundle_from_backend", changed)
    with pytest.raises(StyxError, match=message):
        await produce_bundle(_backup_config(tmp_path), tmp_path / "bundle")


@pytest.mark.asyncio
async def test_trusted_restore_refuses_a_capped_history_sidecar(tmp_path):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    bundle = _bundle(tmp_path / "bundle", _memory())
    _write_bundle_sidecar(bundle, "memory_versions", charon.MEMORY_VERSIONS_SIDECAR, [], count=0)
    path = bundle / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["sidecars"]["memory_versions"]["truncated"] = True
    _write(path, manifest)

    target = await _sqlite(tmp_path / "target.db")
    try:
        with pytest.raises(ValueError, match="memory_versions truncated"):
            await charon.import_bundle_to_backend(target, bundle, preserve_owner=True)
        async with target.transactional() as tx:
            async with tx.conn.execute("SELECT COUNT(*) AS count FROM memories") as cursor:
                assert (await cursor.fetchone())["count"] == 0
    finally:
        await target.close()


# ── document import ──────────────────────────────────────────────────────────


def test_document_export_for_the_vault_needs_consent(tmp_path):
    from mnemos.tools.docling_import import DoclingImporter, main

    section = [{"text": "a private paragraph " * 30, "page": 1, "section": "intro", "title": "Doc A"}]
    refused = DoclingImporter(emit_mif=str(tmp_path / "refused"), namespace="vault")
    refused._extract_text = lambda _path: section
    refused.import_file(Path("sample.pdf"))
    with pytest.raises(RuntimeError, match="--emit-mif-include-secrets"):
        refused.write_mif_bundle()
    assert not (tmp_path / "refused").exists()
    with pytest.raises(SystemExit):
        main(["--file", "sample.pdf", "--namespace", "vault", "--emit-mif", str(tmp_path / "cli")])

    allowed = DoclingImporter(emit_mif=str(tmp_path / "allowed"), namespace="vault", mif_include_secrets=True)
    allowed._extract_text = lambda _path: section
    allowed.import_file(Path("sample.pdf"))
    allowed.write_mif_bundle()
    assert "a private paragraph" in _text(tmp_path / "allowed")


def test_document_export_that_leaves_chunks_out_is_an_error(tmp_path, monkeypatch):
    from mnemos.tools.docling_import import DoclingImporter

    importer = DoclingImporter(emit_mif=str(tmp_path / "out"))
    importer._extract_text = lambda _path: [{"text": "alpha beta " * 30, "page": 1, "section": "s", "title": "D"}]
    importer.import_file(Path("sample.pdf"))
    monkeypatch.setattr(charon, "export_bundle", lambda *args, **options: {"count": 0})
    with pytest.raises(RuntimeError, match="incomplete"):
        importer.write_mif_bundle()


# ── deletion records on a store with day-only columns ────────────────────────


class _CatalogConn:
    """A Db2 connection whose catalog answers with ``kinds``."""

    def __init__(self, kinds):
        self.kinds = kinds

    def cursor(self):
        return self

    def execute(self, sql, params=None):
        assert "SYSCAT.COLUMNS" in sql
        if self.kinds is None:
            raise OSError("catalog not readable")

    def fetchall(self):
        return list(self.kinds.items())

    def close(self):
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", ["from_executed_at", "to_executed_at", "export_as_of"])
@pytest.mark.parametrize(
    ("kinds", "text"),
    [
        ({"EXECUTED_AT": "DATE", "REQUESTED_AT": "TIMESTAMP"}, "0095_deletion_log_timestamps"),
        ({}, "could not be verified"),
        (None, "could not be verified"),
    ],
    ids=["date", "unknown", "unreadable"],
)
async def test_deletion_times_are_selected_only_when_verified(bound, kinds, text):
    from mnemos.persistence.base import DeletionLogTimesUnavailable
    from mnemos.persistence.db2 import Db2MemoryRepository

    repo = Db2MemoryRepository()
    with pytest.raises(DeletionLogTimesUnavailable, match=text) as failure:
        await repo.fetch_deletion_log_for_export(SimpleNamespace(conn=_CatalogConn(kinds)), **{bound: NOW})
    if kinds is None:
        assert isinstance(failure.value.__cause__, OSError)
    assert repo._deletion_log_times_verified is False


@pytest.mark.asyncio
async def test_db2_deletion_writers_require_timestamp_columns():
    from mnemos.persistence.db2 import Db2MorpheusRepository
    from mnemos.persistence.deletion_log import record_direct_deletion
    from mnemos.persistence.worker_lifecycle import _Ops, _hard_delete_scope

    class Db2CatalogConn(_CatalogConn):
        pass

    tx = SimpleNamespace(conn=Db2CatalogConn({"EXECUTED_AT": "DATE", "REQUESTED_AT": "TIMESTAMP"}))
    with pytest.raises(RuntimeError, match="0095_deletion_log_timestamps"):
        await record_direct_deletion(tx, {"id": "m"}, requested_by="root")
    with pytest.raises(RuntimeError, match="0095_deletion_log_timestamps"):
        await Db2MorpheusRepository().rollback_run(tx, "run", requested_by="root")
    with pytest.raises(RuntimeError, match="0095_deletion_log_timestamps"):
        await _hard_delete_scope(_Ops(tx, "db2"), {"target_user_id": "alice"})


def test_output_paths_use_only_forward_components(tmp_path):
    root = _bundle(tmp_path / "bundle")
    packed = tmp_path / "bundle.corpus.json"
    pack_container(root, packed)
    real = tmp_path / "files" / "sub"
    real.mkdir(parents=True)
    alias = tmp_path / "alias"
    alias.symlink_to(real, target_is_directory=True)
    parent = alias / ".."
    with pytest.raises(ValueError, match="parent"):
        charon.export_bundle([_memory()], parent / "export")
    with pytest.raises(ValueError, match="parent"):
        pack_container(root, parent / "out.corpus.json")
    with pytest.raises(ValueError, match="parent"):
        unpack_container(packed, parent / "expanded")
    assert set(real.parent.iterdir()) == {real}


def test_bundle_budget_includes_each_implicit_and_repeated_sidecar(tmp_path, monkeypatch):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    sidecar = _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [_memory(content="a" * 4000)])
    path = root / charon.MANIFEST_NAME
    data = json.loads(path.read_text(encoding="utf-8"))
    data["sidecars"]["compression"] = dict(data["sidecars"]["memories"])
    del data["sidecars"]["memories"]["path"]
    path.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", str(path.stat().st_size + sidecar.stat().st_size + 1000))
    with pytest.raises(ImportLimitError, match="bundle"):
        charon.read_bundle(root)


def test_expanded_concepts_share_the_sidecar_budget(tmp_path, monkeypatch):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    sidecar = _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [_memory(content="z" * 5000)])
    (path,) = _concept_files(root)
    text = path.read_text(encoding="utf-8")
    extra = "aliases: [&n " + "a" * 1000 + ", *n, *n, *n, *n]\n"
    path.write_text(text.replace("---\n", "---\n" + extra, 1), encoding="utf-8")
    assert len(charon.read_bundle(root)[0]) == 1
    physical = sum(p.stat().st_size for p in (sidecar, path, root / charon.MANIFEST_NAME))
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", str(physical + 1000))
    with pytest.raises(ImportLimitError, match="expands"):
        charon.read_bundle(root)


@pytest.mark.parametrize("name", ["memories", "memory_versions"])
def test_packing_checks_nesting_with_container_levels(tmp_path, monkeypatch, name):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    nested = {"id": "a"}
    for _ in range(9):
        nested = {"row": nested}
    _write_bundle_sidecar(root, name, charon.SIDECAR_FILES[name], [nested])
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_DEPTH", "12")
    target = tmp_path / "out.corpus.json"
    with pytest.raises(ImportLimitError, match="nested"):
        pack_container(root, target)
    assert not target.exists()


def test_packed_entry_includes_its_formatting_byte(tmp_path, monkeypatch):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory())
    row = _memory(content="a" * 3000)
    path = _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [row])
    path.write_text(json.dumps(row), encoding="utf-8")
    target = tmp_path / "out.corpus.json"
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", str(path.stat().st_size))
    with pytest.raises(ImportLimitError, match="memories"):
        pack_container(root, target)
    assert not target.exists()
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", str(path.stat().st_size + 1))
    pack_container(root, target)
    assert unpack_container(target, tmp_path / "out")["memories"] == 1


def test_packing_counts_the_rendered_bundle_before_publication(tmp_path, monkeypatch):
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    root = _bundle(tmp_path / "bundle", _memory(content="café"))
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, [_memory(content="café")])
    _write(root / "mif-documents.jsonl", [{"title": "A document"}])
    _write(root / "mif-corpus.json", {"extensions": {"example:note": "kept"}})
    path = root / charon.MANIFEST_NAME
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["values"] = [0] * 10_000
    path.write_text(json.dumps(manifest, separators=(",", ":")), encoding="utf-8")
    target = tmp_path / "out.corpus.json"
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", "40000")
    with pytest.raises(ImportLimitError, match="expanded bundle"):
        pack_container(root, target)
    assert not target.exists()

    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", "100000")
    pack_container(root, target)
    unpack_container(target, tmp_path / "out")
    expanded = tmp_path / "out"
    physical = sum(p.stat().st_size for p in expanded.rglob("*") if p.is_file())
    (concept_file,) = _concept_files(expanded)
    concept = mif.markdown_to_concept(concept_file.read_text(encoding="utf-8"))
    reader = (expanded / charon.MANIFEST_NAME).stat().st_size
    reader += (expanded / charon.SIDECAR_DIR / charon.MEMORIES_SIDECAR).stat().st_size
    reader += max(concept_file.stat().st_size, len(json.dumps(concept, ensure_ascii=False).encode("utf-8")))
    total = max(physical, reader)
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", str(total - 1))
    with pytest.raises(ImportLimitError, match="expanded bundle"):
        pack_container(root, target)
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_TOTAL_BYTES", str(total))
    pack_container(root, target)
    assert unpack_container(target, tmp_path / "exact") == {"memories": 1, "documents": 1}


def test_rendered_manifest_obeys_individual_file_limit_on_pack_and_unpack(tmp_path, monkeypatch):
    root = tmp_path / "bundle"
    root.mkdir()
    (root / charon.MANIFEST_NAME).write_text(json.dumps(
        {"concepts": [], "values": [0] * 10_000}, separators=(",", ":"),
    ))
    packed = tmp_path / "packed.corpus.json"
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_FILE_BYTES", "100000")
    pack_container(root, packed)
    assert packed.stat().st_size < 40_000
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_FILE_BYTES", "40000")
    with pytest.raises(ImportLimitError, match=charon.MANIFEST_NAME):
        pack_container(root, tmp_path / "refused.corpus.json")
    assert not (tmp_path / "refused.corpus.json").exists()
    with pytest.raises(ImportLimitError, match=charon.MANIFEST_NAME):
        unpack_container(packed, tmp_path / "expanded")


@pytest.mark.parametrize(
    "filename,value",
    [
        ("mif-documents.jsonl", "text"),
        ("mif-corpus.json", {"extensions": {"mnemos:memories": []}}),
    ],
)
def test_packing_checks_document_and_extension_shapes_before_publish(tmp_path, filename, value):
    root = _bundle(tmp_path / "bundle", _memory())
    _write(root / filename, value)
    target = tmp_path / "out.corpus.json"
    with pytest.raises(ValueError, match=filename):
        pack_container(root, target)
    assert not target.exists()


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_mapping_embeddings_count_rows_before_conversion(tmp_path, monkeypatch, suffix):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_SIDECAR_ROWS", "1")
    vectors = {"embeddings": {"a": [0.5, 0.3, 0.1], "b": [0.4]}}
    data = [{"mpf_sidecars": True, **vectors}] if suffix == ".jsonl" else {"records": [], **vectors}
    with pytest.raises(ImportLimitError):
        mpf_to_mif._read_mpf(_write(tmp_path / ("source" + suffix), data))
    del vectors["embeddings"]["b"]
    assert mpf_to_mif._read_mpf(_write(tmp_path / ("one" + suffix), data))[1]


def test_mapping_vector_size_counts_the_whole_entry(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_IMPORT_MAX_RECORD_BYTES", "128")
    path = tmp_path / "source.json"
    text = json.dumps({"records": [], "embeddings": {"m": [0.5] * 40}})
    path.write_text(text.replace("embeddings", "embedd\\u0069ngs"), encoding="utf-8")
    with pytest.raises(ImportLimitError, match="entry"):
        mpf_to_mif._read_mpf(path)


@pytest.mark.parametrize("change", [{"kind": "memory"}, {"mpf_sidecars": 1}, {"relations": "one"}])
def test_conversion_requires_a_sidecar_only_trailer(tmp_path, change):
    trailer = {"mpf_sidecars": True, "relations": [], **change}
    with pytest.raises(ValueError, match="trailer"):
        mpf_to_mif._read_mpf(_write(tmp_path / "source.jsonl", [_mpf_record(), trailer]))


def test_conversion_reports_repeated_losses_once(tmp_path):
    rows = [{**_mpf_record(str(i)), "provenance": {"source": "one"}} for i in range(12)]
    _, losses = mpf_to_mif._read_mpf(_write(tmp_path / "source.jsonl", rows))
    assert losses == ["v0.2 record field 'provenance'"]


def test_conversion_keeps_independent_tags_with_export_redaction(tmp_path):
    row = _mpf_record(memory_tags=["blue", "facts", "blue", TOKEN])
    source = _write(tmp_path / "source.json", {"records": [row]})
    with pytest.raises(RuntimeError, match="memory_tags overlapping"):
        mpf_to_mif.convert(source, tmp_path / "overlap")
    for include in (False, True):
        root = tmp_path / str(include)
        mpf_to_mif.convert(source, root, include_secrets=include, drop_unsupported_sidecars=True)
        (path,) = _concept_files(root)
        tags = mif.markdown_to_concept(path.read_text(encoding="utf-8"))["tags"]
        assert tags[:2] == ["facts", "blue"] and len(tags) == 3
        assert (TOKEN in tags) == include


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
@pytest.mark.parametrize("independent", ["reference", "blue"])
@pytest.mark.parametrize("field", ["metadata", "metadata_json"])
def test_conversion_reports_distinct_tag_sources(tmp_path, suffix, independent, field):
    row = _mpf_record(memory_tags=[independent], **{field: json.dumps({"tags": ["reference"]})})
    source = _write(tmp_path / ("source" + suffix), [row] if suffix == ".jsonl" else {"records": [row]})
    with pytest.raises(RuntimeError, match="metadata tags"):
        mpf_to_mif.convert(source, tmp_path / "out")
    assert not (tmp_path / "out").exists()


def test_conversion_reports_independent_tags_without_a_category(tmp_path):
    row = _mpf_record(category=None, memory_tags=["reference"])
    source = _write(tmp_path / "source.jsonl", [row])
    with pytest.raises(RuntimeError, match="without a category"):
        mpf_to_mif.convert(source, tmp_path / "out")


@pytest.mark.parametrize(
    "lineage",
    [{"derivation": {"source_memory_ids": ["m1"]}}, {"source_memory_ids": ["m1"]}, {"federation_source": "east"}],
)
def test_conversion_reports_lineage_outside_the_native_projection(tmp_path, lineage):
    row = _mpf_record(
        metadata={"mif": {"v": 1, "foreign": True, "id": mif.concept_urn("foreign")}},
        **lineage,
    )
    source = _write(tmp_path / "source.jsonl", [row])
    with pytest.raises(RuntimeError, match="native derivation"):
        mpf_to_mif.convert(source, tmp_path / "out")


def test_conversion_keeps_native_lineage_and_reports_replica_time(tmp_path):
    lineage = {"provenance": "morpheus_local", "source_memory_ids": ["m1"], "morpheus_run_id": "run-1"}
    row = _mpf_record(derivation=lineage, federation_remote_updated=NOW)
    source = _write(tmp_path / "source.json", {"records": [row]})
    with pytest.raises(RuntimeError, match="federation_remote_updated"):
        mpf_to_mif.convert(source, tmp_path / "out")
    mpf_to_mif.convert(source, tmp_path / "out", drop_unsupported_sidecars=True)
    (memory,) = charon.import_bundle(tmp_path / "out")
    assert memory["prov_kind"] == "morpheus_local"
    assert memory["source_memory_ids"] == ["m1"] and memory["morpheus_run_id"] == "run-1"


def test_conversion_reports_unsupported_tag_shapes(tmp_path):
    source = _write(tmp_path / "source.json", {"records": [_mpf_record(memory_tags="blue")]})
    with pytest.raises(RuntimeError, match="memory_tags"):
        mpf_to_mif.convert(source, tmp_path / "out")


@pytest.mark.parametrize("projected", [True, False])
def test_cli_restore_keeps_the_native_tag_list(projected):
    importer = memory_import.MifImporter("bundle", preserve_metadata=True)
    memory = _memory(memory_tags=["blue"], metadata={"tags": ["blue"]})
    row = _memory(memory_tags=["facts", "blue"], metadata={})
    if projected:
        row["projected_tags"] = ["facts", "blue"]
    result = importer._with_memory_row(memory, row, ["facts", "blue"])
    assert result["memory_tags"] == ["facts", "blue"]
    assert "tags" not in result["metadata"]


def test_conversion_reports_archive_state_without_an_entry(tmp_path):
    source = _write(tmp_path / "source.json", {"records": [_mpf_record(archived_at=NOW)]})
    with pytest.raises(RuntimeError, match="archived state.*missing archive entry"):
        mpf_to_mif.convert(source, tmp_path / "out")
    manifest = mpf_to_mif.convert(source, tmp_path / "out", drop_unsupported_sidecars=True)
    assert manifest["archives_without_entry"] == 1
    (row,) = charon.import_bundle(tmp_path / "out")
    assert row["content"] == "text of mem_a"


def test_version_identity_is_checked_before_ordering():
    from mnemos.domain.portability.version_topology import _as_version_uuid

    canonical = "f02d3f20-869f-47d1-95ba-429180b4270f"
    for first, second in ((canonical, canonical.upper()), ("legacy", _as_version_uuid("legacy"))):
        rows = [{"id": first, "content": "one"}, {"id": second, "content": "two"}]
        with pytest.raises(ValueError, match="rows 1 and 2"):
            charon._spell_version_ids(rows, [])
    rows = [{"id": canonical.upper()}]
    heads = [{"head_version_id": canonical.replace("-", "")}]
    charon._spell_version_ids(rows, heads)
    assert rows[0]["id"] == heads[0]["head_version_id"] == canonical
