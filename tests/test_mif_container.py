"""MIF Container Profile round trip and bundle restore rules."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from mnemos.portability import charon, mif
from mnemos.portability.container import pack_container, unpack_container

NOW = "2026-01-01T00:00:00Z"


def _tree(root):
    return {
        path.relative_to(root).as_posix(): path.read_text(encoding="utf-8")
        for path in root.rglob("*")
        if path.is_file() and path.suffix in (".md", ".jsonl") and path.name not in ("index.md", "log.md", "README.md")
    }


def _bundle(tmp_path):
    out = tmp_path / "bundle"
    rows = [
        {"id": "mem_a", "content": "first", "category": "facts", "created": NOW},
        {"id": "mem_b", "content": "second", "category": "facts", "created": NOW},
    ]
    charon.export_bundle(rows, out, mode="full")
    return out


def test_pack_and_unpack_is_lossless(tmp_path):
    out = _bundle(tmp_path)
    counts = pack_container(out, tmp_path / "all.corpus.json")
    assert counts == {"memories": 2, "documents": 0}
    unpack_container(tmp_path / "all.corpus.json", tmp_path / "again")
    assert _tree(out) == _tree(tmp_path / "again")
    assert charon.import_bundle(tmp_path / "all.corpus.json") == charon.import_bundle(out)


def test_foreign_records_and_extensions_survive(tmp_path):
    corpus = {
        "@context": "https://mif-spec.dev/schema/container-context.jsonld",
        "@type": "MemoryCorpus",
        "containerProfileVersion": "0.1.0",
        "records": [
            {"kind": "document", "payload": {"@type": "DocumentReference", "url": "https://example.com/a.pdf"}},
            {
                "kind": "memory",
                "payload": {
                    "@context": "https://mif-spec.dev/schema/context.jsonld",
                    "@type": "Memory",
                    "@id": "urn:mif:11111111-1111-4111-8111-111111111111",
                    "conceptType": "semantic",
                    "content": "A fact.",
                    "created": NOW,
                },
            },
        ],
        "editChain": [],
        "extensions": {"example:note": {"kept": True}},
    }
    source = tmp_path / "in.corpus.json"
    source.write_text(json.dumps(corpus), encoding="utf-8")
    unpack_container(source, tmp_path / "bundle")
    pack_container(tmp_path / "bundle", tmp_path / "out.corpus.json")
    written = json.loads((tmp_path / "out.corpus.json").read_text(encoding="utf-8"))
    assert [record["kind"] for record in written["records"]] == ["document", "memory"]
    assert written["records"][0]["payload"] == corpus["records"][0]["payload"]
    assert written["records"][1]["payload"]["content"] == "A fact."
    assert written["extensions"]["example:note"] == {"kept": True}
    assert written["editChain"] == []


def test_export_needs_a_fresh_directory(tmp_path):
    out = _bundle(tmp_path)
    with pytest.raises(ValueError, match="already holds"):
        charon.export_bundle([], out)


@pytest.mark.asyncio
async def test_backend_container_restore(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    stores = []
    for name in ("source.db", "target.db"):
        store = SqliteBackend(tmp_path / name, SimpleNamespace())
        await store.open()
        stores.append(store)
    source, target = stores
    try:
        out = _bundle(tmp_path)
        await charon.import_bundle_to_backend(source, out, preserve_owner=True)
        await charon.export_bundle_from_backend(source, tmp_path / "one", mode="full", include_history=True)
        pack_container(tmp_path / "one", tmp_path / "all.corpus.json")
        report = await charon.import_bundle_to_backend(target, tmp_path / "all.corpus.json", preserve_owner=True)
        await charon.export_bundle_from_backend(target, tmp_path / "two", mode="full", include_history=True)
    finally:
        for store in stores:
            await store.close()
    assert report["memories_inserted"] == 2
    assert report["memory_versions_inserted"] == 2
    unpack_container(tmp_path / "all.corpus.json", tmp_path / "layout")
    assert (tmp_path / "layout" / charon.SIDECAR_DIR / charon.MEMORIES_SIDECAR).is_file()
    first, second = _tree(tmp_path / "one"), _tree(tmp_path / "two")
    assert sorted(first) == sorted(second)
    assert {key: value for key, value in first.items() if key.endswith(".md")} == {
        key: value for key, value in second.items() if key.endswith(".md")
    }


@pytest.mark.parametrize(
    "change",
    [
        lambda record, data: record["payload"].pop("created"),
        lambda record, data: record["payload"].update({"@id": ["urn:mif:x"]}),
        lambda record, data: record["payload"].update(conceptType=None),
        lambda record, data: data["extensions"].update({"mnemos:bundle": {"paths": {record["payload"]["@id"]: 7}}}),
        lambda record, data: data["extensions"].update({"mnemos:bundle": ["not", "a", "mapping"]}),
    ],
)
def test_a_malformed_record_is_refused_as_a_value_error(tmp_path, change):
    """Whatever is wrong with a record, the caller sees one kind of refusal."""
    packed = tmp_path / "export.corpus.json"
    pack_container(_bundle(tmp_path), packed)
    data = json.loads(packed.read_text(encoding="utf-8"))
    record = next(item for item in data["records"] if item["kind"] == "memory")
    data.setdefault("extensions", {})
    change(record, data)
    packed.write_text(json.dumps(data), encoding="utf-8")
    try:
        unpack_container(packed, tmp_path / "out")
    except ValueError:
        pass


def test_a_concept_path_has_a_bounded_length(tmp_path):
    pack_container(_bundle(tmp_path), tmp_path / "all.corpus.json")
    data = json.loads((tmp_path / "all.corpus.json").read_text(encoding="utf-8"))
    paths = next(value["paths"] for value in data["extensions"].values() if "paths" in value)
    paths[next(iter(paths))] = "a/" * 600 + "x.md"
    (tmp_path / "all.corpus.json").write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ValueError, match="path is longer than"):
        unpack_container(tmp_path / "all.corpus.json", tmp_path / "out")


@pytest.mark.parametrize("native_mapping", [False, True])
def test_container_checks_normalized_legacy_native_ids(tmp_path, native_mapping):
    packed = tmp_path / "bundle.corpus.json"
    pack_container(_bundle(tmp_path), packed)
    data = json.loads(packed.read_text(encoding="utf-8"))
    bundle = data["extensions"]["mnemos:bundle"]
    if not native_mapping:
        del bundle["native_ids"]
    for record in data["records"]:
        concept = record["payload"]
        concept.setdefault("extensions", {}).update(concept.pop("properties"))
        concept["extensions"]["mnemos:id"] = "mem_a"
    packed.write_text(json.dumps(data), encoding="utf-8")
    out = tmp_path / "expanded"
    error = "states differently" if native_mapping else "same memory id"
    with pytest.raises(ValueError, match=error):
        unpack_container(packed, out)
    assert not out.exists()


def test_legacy_native_properties_preserve_row_extensions(tmp_path):
    packed = tmp_path / "bundle.corpus.json"
    pack_container(_bundle(tmp_path), packed)
    data = json.loads(packed.read_text(encoding="utf-8"))
    expected = {}
    for record in data["records"]:
        concept = record["payload"]
        properties = concept.pop("properties")
        extensions = concept["extensions"]
        assert mif.DERIVED_KEY in extensions
        expected[concept["@id"]] = (properties, dict(extensions))
        extensions.update(properties)
        parsed = mif.markdown_to_concept(mif.concept_to_markdown(concept))
        assert (parsed["properties"], parsed["extensions"]) == expected[concept["@id"]]
    packed.write_text(json.dumps(data), encoding="utf-8")

    out = tmp_path / "expanded"
    assert unpack_container(packed, out) == {"memories": 2, "documents": 0}
    for path in out.rglob("*.md"):
        concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
        assert (concept["properties"], concept["extensions"]) == expected.pop(concept["@id"])
    assert not expected


@pytest.mark.parametrize(
    "bound, limit, error",
    [
        ("MAX_FRONTMATTER_CHARS", 32, "frontmatter is longer"),
        ("MAX_FRONTMATTER_NODES", 5, "frontmatter holds more"),
        ("MAX_FRONTMATTER_DEPTH", 2, "frontmatter is nested deeper"),
        ("MAX_FRONTMATTER_BYTES", 16, "frontmatter expands to more"),
    ],
)
def test_container_checks_markdown_frontmatter_limits(tmp_path, monkeypatch, bound, limit, error):
    root = _bundle(tmp_path)
    packed = tmp_path / "bundle.corpus.json"
    pack_container(root, packed)
    monkeypatch.setattr(mif, bound, limit)
    out = tmp_path / "expanded"
    with pytest.raises(ValueError, match=error):
        unpack_container(packed, out)
    assert not out.exists()
    with pytest.raises(ValueError, match=error):
        pack_container(root, tmp_path / "second.corpus.json")
    assert not (tmp_path / "second.corpus.json").exists()
