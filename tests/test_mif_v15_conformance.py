"""MIF v1.5.0 Level 1 conformance and losslessness.

``tests/fixtures/mif_examples`` is a verbatim copy of ``examples/`` from the MIF
repository at tag v1.5.0 (MIT, see the LICENSE file beside it).
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from mnemos.portability import charon, mif

EXAMPLES = Path(__file__).parent / "fixtures" / "mif_examples"
NOW = "2026-02-01T00:00:00+00:00"


def _parse(path: Path) -> tuple[dict, str]:
    fm, body = mif._split_frontmatter(path.read_text(encoding="utf-8"))
    return mif._stringify(fm), body.strip()


def _concept_files(root: Path) -> dict[str, Path]:
    return {p.relative_to(root).as_posix(): p for p in root.rglob("*.md") if p.name not in mif.RESERVED_FILENAMES}


def test_generated_relationships_use_a_link_safe_retained_concept_path(tmp_path):
    target = {
        "id": "source",
        "content": "Source report",
        "created": NOW,
        "category": "facts",
        "metadata": {"mif": {
            "v": 1, "id": mif.concept_urn("source"), "foreign": True,
            "path": "semantic/report(1).md",
        }},
    }
    derived = {
        "id": "summary", "content": "Summary", "created": NOW, "category": "facts",
        "source_memory_ids": ["source"],
    }
    manifest = charon.export_bundle([target, derived], tmp_path, mode="full")
    paths = {entry["mnemos_id"]: entry["path"] for entry in manifest["concepts"]}
    assert paths["source"] != "semantic/report(1).md"
    concept = mif.markdown_to_concept((tmp_path / paths["summary"]).read_text())
    links, _ = mif._body_relationships(concept["content"])
    assert links == [("derived-from", "/" + paths["source"])]
    assert concept["relationships"] == [{"type": "derived-from", "target": "/" + paths["source"]}]
    assert mif.validate_concept(concept) == []
    assert charon.import_bundle(tmp_path)


def _assert_lossless(original: Path, exported: Path) -> None:
    before, after = _concept_files(original), _concept_files(exported)
    assert set(after) == set(before)
    for rel, path in before.items():
        fm_a, body_a = _parse(path)
        fm_b, body_b = _parse(after[rel])
        props = fm_b.pop("properties", {})
        own = fm_a.pop("properties", {})
        assert {k: v for k, v in props.items() if not k.startswith("mnemos:")} == own, rel
        assert fm_b == fm_a, rel
        assert body_b == body_a, rel


def _as_stored(memory: dict, number: int) -> dict:
    """What a memory looks like after the create API: new id and timestamps,
    only the columns the importer sends."""
    return {
        "id": f"mem_stored_{number}",
        "content": memory["content"],
        "category": memory.get("category") or "imported",
        "namespace": memory["namespace"],
        "metadata": json.loads(json.dumps(memory.get("metadata") or {})),
        "quality_rating": 75,
        "created": NOW,
        "updated": NOW,
    }


def _rich_concept() -> str:
    return """---
id: 0f9d2c31-8b7a-4c5d-9e1f-2a3b4c5d6e7f
type: semantic
created: 2026-01-15T10:30:00Z
modified: 2026-01-16T10:30:00+02:00
namespace: _semantic/preferences
title: Dark Mode
tags: [ui, preference]
aliases: [night mode]
compressedAt: 2026-01-17T00:00:00Z
summary: Prefers dark mode.
ontology: {id: ui-prefs, version: latest}
entity: {name: Dark Mode, entity_type: preference, colour: black}
entities:
- {'@type': EntityReference, entity: {'@id': 'urn:mif:entity:person:jane'}, name: Jane}
temporal: {'@type': TemporalMetadata, validFrom: 2026-01-15T00:00:00Z, ttl: P30D}
provenance: {'@type': Provenance, sourceType: user_explicit, confidence: 0.855, trustLevel: verified,
  wasDerivedFrom: 'urn:mif:conversation:1'}
embedding: {'@type': EmbeddingReference, model: nomic, dimensions: 768, normalized: true}
citations:
- {'@type': Citation, citationType: article, citationRole: supports, title: Study,
  url: 'https://example.com/a', date: 2025-03-01}
documents:
- {'@type': DocumentReference, url: 'https://example.com/doc.pdf', title: Doc}
relationships:
- {type: 'ui:pairs-with', target: /semantic/other.md, strength: 0.4, metadata: {note: x}}
properties: {contrast: 7, enabled: true, owner: null}
extensions: {provider: {nested: [1, 2]}}
---

User prefers dark mode.

## Relationships

- ui:pairs-with [Other](/semantic/other.md)

## Notes

Trailing section.
"""


def _write(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.mark.parametrize("source", ["examples", "rich"])
def test_import_export_is_lossless(tmp_path, source):
    original = tmp_path / "in"
    if source == "examples":
        shutil.copytree(EXAMPLES, original)
    else:
        _write(original, "semantic/dark-mode.md", _rich_concept())
    stored = [_as_stored(m, i) for i, m in enumerate(charon.import_bundle(original))]
    charon.export_bundle(stored, tmp_path / "out", mode="full")
    _assert_lossless(original, tmp_path / "out")

    # A second pass through MNEMOS changes nothing.
    again = [_as_stored(m, 100 + i) for i, m in enumerate(charon.import_bundle(tmp_path / "out"))]
    charon.export_bundle(again, tmp_path / "out2", mode="full")
    _assert_lossless(original, tmp_path / "out2")


def test_unknown_frontmatter_keys_move_to_extensions(tmp_path):
    _write(tmp_path, "semantic/x.md", _rich_concept().replace("title: Dark Mode", "title: Dark Mode\nx-custom: {a: 1}"))
    concept = mif.memory_to_concept(_as_stored(charon.import_bundle(tmp_path)[0], 1))
    assert "x-custom" not in concept
    assert concept["extensions"][mif.EXTRA_KEY] == {"x-custom": {"a": 1}}
    assert concept["extensions"]["provider"] == {"nested": [1, 2]}


def test_edited_body_drops_stale_derived_fields(tmp_path):
    _write(tmp_path / "in", "semantic/dark-mode.md", _rich_concept())
    stored = _as_stored(charon.import_bundle(tmp_path / "in")[0], 1)
    stored["content"] = stored["content"].replace("dark mode", "light mode")
    stored["updated"] = "2026-03-01T00:00:00+00:00"
    concept = mif.memory_to_concept(stored)
    assert concept["modified"] == "2026-03-01T00:00:00+00:00"
    assert "summary" not in concept and "compressedAt" not in concept and "embedding" not in concept
    assert concept["title"] == "Dark Mode"
    assert concept["created"] == "2026-01-15T10:30:00Z"
    assert mif.validate_concept(concept) == []


@pytest.mark.parametrize("mode", [mif.SHAREABLE, mif.FULL])
@pytest.mark.parametrize("identity", [{}, {"model": "local", "model_version": "2", "normalized": False}])
def test_local_vector_and_authored_reference_round_trip_independently(mode, identity):
    original = mif.markdown_to_concept(_rich_concept())
    original["embedding"]["sourceText"] = original["content"]
    memory = _as_stored(mif.concept_to_memory(original), 1)
    memory["embedding"] = [0.25] * 1024
    projected = mif.export_concept(memory, context={"embedding_identity": identity}, mode=mode)
    expected = {"@type": "EmbeddingReference", "dimensions": 1024}
    if identity:
        expected.update(model="local", modelVersion="2", normalized=False)
    assert projected["embedding"] == expected
    assert mif.validate_concept(projected) == []
    parsed = mif.markdown_to_concept(mif.concept_to_markdown(projected))
    restored = _as_stored(mif.concept_to_memory(parsed), 2)
    assert mif.memory_to_concept(restored)["embedding"] == original["embedding"]


def test_preserved_embedding_uses_the_reference_schema():
    concept = mif.markdown_to_concept(_rich_concept())
    concept["extensions"][mif.DERIVED_KEY] = {"embedding": True, "authored_embedding": {"dimensions": "unknown"}}
    memory = mif.concept_to_memory(concept)
    assert "embedding_dim" not in memory
    assert "embedding" not in memory["metadata"]["mif"]


@pytest.mark.parametrize("parked", [False, True])
def test_shareable_provenance_keeps_public_labels_including_preserved_fields(parked):
    concept = mif.markdown_to_concept(_rich_concept())
    concept["provenance"].update(sourceRef="conversation:planning", agent="planner")
    memory = mif.concept_to_memory(concept)
    memory["id"] = "mem_a"
    assert memory["source_session"] == "conversation:planning"
    if parked:
        memory["metadata"]["mif"]["fields"]["title"] = 7
    public = mif.export_concept(memory, mode=mif.SHAREABLE)
    assert "conversation:" not in json.dumps(public)
    assert "sourceRef" not in json.dumps(public)
    assert public["provenance"]["agent"] == "planner"
    full = mif.export_concept(memory, mode=mif.FULL)
    preserved = full["extensions"][mif.UNEXPORTED_KEY] if parked else full
    assert preserved["provenance"] == concept["provenance"]


def test_native_round_trip_adds_no_envelope_for_plain_memories():
    memory = {"id": "mem_a", "content": "x", "category": "facts", "namespace": "a.b:c", "created": NOW}
    concept = mif.markdown_to_concept(mif.concept_to_markdown(mif.memory_to_concept(memory)))
    back = mif.concept_to_memory(concept)
    assert concept["namespace"] == "a-b-c"
    assert concept["properties"]["mnemos:namespace"] == "a.b:c"
    assert back["namespace"] == "a.b:c"
    assert mif.ENVELOPE_KEY not in back["metadata"]


def test_long_summary_is_truncated_and_restored():
    memory = {"id": "mem_a", "content": "x", "created": NOW, "compressed_content": "s" * 1200}
    concept = mif.memory_to_concept(memory)
    assert len(concept["summary"]) == mif.SUMMARY_MAX
    assert mif.validate_concept(concept) == []
    assert mif.concept_to_memory(concept)["compressed_content"] == "s" * 1200


def test_empty_memories_are_skipped_and_counted(tmp_path):
    memories = [
        {"id": "mem_a", "content": "  \n", "created": NOW},
        {"id": "mem_b", "content": "kept", "created": NOW},
    ]
    manifest = charon.export_bundle(memories, tmp_path, mode="full")
    assert (manifest["count"], manifest["skipped_empty"]) == (1, 1)


def test_conformance_statement_declares_custom_types(tmp_path):
    memory = {
        "id": "mem_a",
        "content": "x\n\n## Relationships\n\n- farm:breeds-with [B](/semantic/b.md)",
        "created": NOW,
    }
    charon.export_bundle([memory], tmp_path, mode="full")
    config = yaml.safe_load((tmp_path / charon.CONFIG_PATH).read_text())
    assert config == {
        "mif_version": "1.5.0",
        "conformance_level": 3,
        "extensions": ["mnemos"],
        "relationship_types": [{"name": "BreedsWith", "namespace": "farm"}],
    }


def test_preserved_relationships_get_body_links():
    memory = {
        "id": "mem_a",
        "content": "body",
        "created": NOW,
        "metadata": {"mif": {"v": 1, "fields": {"relationships": [{"type": "relates-to", "target": "/s/a (1).md"}]}}},
    }
    concept = mif.memory_to_concept(memory)
    assert concept["content"] == "body\n\n## Relationships\n\n- relates-to [a %281%29](/s/a %281%29.md)"
    assert concept["relationships"][0]["target"] == "/s/a %281%29.md"
    assert mif.memory_to_concept({**memory, "content": concept["content"]})["content"] == concept["content"]


def test_relationship_target_with_spaces_is_kept_as_authored():
    rel = {"type": "relates-to", "target": "/semantic/a b.md"}
    memory = {
        "id": "mem_a",
        "content": "body",
        "created": NOW,
        "metadata": {"mif": {"v": 1, "fields": {"relationships": [rel]}}},
    }
    concept = mif.memory_to_concept(memory)
    assert concept["relationships"] == [rel]
    assert concept["content"].endswith("(/semantic/a b.md)")


@pytest.mark.parametrize("target", ["/semantic/b.md", "/semantic/b].md", " /semantic/b.md "])
def test_matched_body_link_is_not_duplicated_and_stored_metadata_is_untouched(target):
    rel = {"type": "relates-to", "target": target}
    content = f"body\n\n## Relationships\n\n- relates-to [B]({target})"
    memory = {
        "id": "mem_a",
        "content": content,
        "created": NOW,
        "metadata": {"mif": {"v": 1, "fields": {"relationships": [rel]}}},
    }
    before = json.dumps(memory)
    for _ in range(2):
        concept = mif.memory_to_concept(memory)
        assert concept["relationships"] == [rel]
        assert concept["content"] == content
    assert json.dumps(memory) == before


def test_manifest_may_not_list_a_reserved_filename(tmp_path):
    _write(tmp_path, "semantic/index.md", "not a concept\n")
    manifest = {"count": 1, "concepts": [{"path": "semantic/index.md"}]}
    (tmp_path / charon.MANIFEST_NAME).write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="reserved"):
        charon.import_bundle(tmp_path)


def test_invalid_preserved_metadata_does_not_break_export(tmp_path):
    memory = {
        "id": "mem_a",
        "content": "body",
        "created": NOW,
        "metadata": {"mif": {"v": 1, "fields": {"title": 7}}},
    }
    charon.export_bundle([memory], tmp_path, mode="full")
    back = charon.import_bundle(tmp_path)[0]
    assert back["metadata"]["mif"] == memory["metadata"]["mif"]


def test_vault_never_exports_preserved_fields():
    memory = {
        "id": "mem_v",
        "content": "hunter2",
        "namespace": "vault",
        "created": NOW,
        "metadata": {"mif": {"v": 1, "foreign": True, "summary": "hunter2", "fields": {"title": "hunter2"}}},
    }
    assert "hunter2" not in mif.concept_to_markdown(mif.memory_to_concept(memory))
    assert "hunter2" not in json.dumps(charon._redact_vault_row(memory))


def test_duplicate_foreign_ids_never_overwrite(tmp_path):
    shutil.copytree(EXAMPLES, tmp_path / "in")
    first = charon.import_bundle(tmp_path / "in")
    stored = [_as_stored(m, i) for i, m in enumerate(first + first)]
    manifest = charon.export_bundle(stored, tmp_path / "out", mode="full")
    assert len({e["@id"] for e in manifest["concepts"]}) == 6
    assert len(_concept_files(tmp_path / "out")) == 6


@pytest.mark.parametrize("path", ["../x.md", "/etc/x.md", "semantic/../../x.md", "semantic/index.md", "semantic/.h.md"])
def test_unsafe_preserved_path_is_ignored(tmp_path, path):
    memory = {"id": "mem_a", "content": "body", "created": NOW, "metadata": {"mif": {"v": 1, "path": path}}}
    manifest = charon.export_bundle([memory], tmp_path / "out", mode="full")
    assert manifest["concepts"][0]["path"] == f"semantic/{mif.mnemos_id_to_uuid('mem_a')}.md"


@pytest.mark.parametrize(
    "text",
    [
        "---\ntype: semantic\ncreated: 2026-01-01T00:00:00Z\n---\n\nbody\n",
        "---\nid: not-a-uuid\ntype: semantic\ncreated: 2026-01-01T00:00:00Z\n---\n\nbody\n",
        "---\nid: 0f9d2c31-8b7a-4c5d-9e1f-2a3b4c5d6e7f\ntype: other\ncreated: 2026-01-01T00:00:00Z\n---\n\nbody\n",
        "---\nid: 0f9d2c31-8b7a-4c5d-9e1f-2a3b4c5d6e7f\ntype: semantic\ncreated: 2026-01-01T00:00:00Z\n---\n\n",
    ],
)
def test_import_rejects_invalid_concepts(tmp_path, text):
    _write(tmp_path, "semantic/bad.md", text)
    with pytest.raises(ValueError, match="semantic/bad.md"):
        charon.import_bundle(tmp_path)


def test_reserved_files_are_skipped_without_manifest(tmp_path):
    shutil.copytree(EXAMPLES, tmp_path / "in")
    _write(tmp_path / "in", "semantic/log.md", "a log\n")
    assert len(charon.import_bundle(tmp_path / "in")) == 3


def test_legacy_extensions_bundle_still_imports():
    md = "---\nid: legacy-1\ntype: semantic\ncreated: '2026-01-01T00:00:00Z'\nextensions:\n  mnemos:id: mem_a\n---\n\nx\n"
    back = mif.concept_to_memory(mif.markdown_to_concept(md))
    assert back["id"] == "mem_a"
    assert mif.ENVELOPE_KEY not in back["metadata"]


@pytest.mark.asyncio
async def test_backend_round_trip_is_lossless(tmp_path, monkeypatch):
    pytest.importorskip("aiosqlite")
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "mif.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await backend.open()
    try:
        shutil.copytree(EXAMPLES, tmp_path / "in")
        _write(tmp_path / "in", "semantic/dark-mode.md", _rich_concept())
        report = await charon.import_bundle_to_backend(backend, tmp_path / "in", preserve_owner=True)
        assert report["memories_inserted"] == 4
        await charon.export_bundle_from_backend(
            backend, tmp_path / "out", include_sidecars=True, mode="full", include_history=True
        )
        _assert_lossless(tmp_path / "in", tmp_path / "out")
        assert (tmp_path / "out" / charon.CONFIG_PATH).is_file()
    finally:
        await backend.close()


def test_relationship_mirror_and_graph_link_preserve_an_authored_example():
    target = mif.concept_urn("neighbor")
    example = f"- uses [uses]({target})"
    original = f"  Example\n{example}\n\n## Notes\n\nEnd"
    authored = {"type": "relates-to", "target": "/semantic/other.md"}
    memory = {
        "id": "mem_a",
        "content": original,
        "metadata": {"mif": {"v": 1, "fields": {"relationships": [authored]}}},
    }
    concept = mif.memory_to_concept(memory, context={"edges": [{"type": "uses", "target": target}]})
    assert concept["content"].count(example) == 2
    back = mif.concept_to_memory(mif.markdown_to_concept(mif.concept_to_markdown(concept)))
    assert back["content"] == original
    assert not charon._body_edited(back, memory)


def test_ambiguous_moved_relationship_text_is_retained():
    text = "\n- uses [uses](/semantic/b.md)"
    concept = {
        "content": "Example" + text + "\nOther" + text,
        "extensions": {mif.DERIVED_KEY: {"body": {"offset": 0, "text": text}}},
    }
    restored, _ = mif._strip_row_features(concept)
    assert restored["content"] == concept["content"]


@pytest.mark.parametrize(
    "ref",
    ["https://example.org/a#b#c", "https://example.org/<doc>", "https://a@b@c/d", "https://example.org/q[0]"],
)
def test_citations_and_documents_use_the_same_uri_syntax(ref):
    from mnemos.domain.memory_citations import CitationValidationError, validate_citations

    citation = {"title": "Page", "citationType": "article", "citationRole": "supports", "url": ref}
    with pytest.raises(CitationValidationError):
        validate_citations([citation])
    memory = {"id": "mem_a", "content": "text", "metadata": {"origin": {"kind": "url", "ref": ref}}}
    concept = mif.memory_to_concept(memory)
    assert concept["documents"][0]["id"] == ref
    assert mif.validate_concept(concept) == []
    concept["documents"][0] = {"@type": "DocumentReference", "url": ref}
    assert mif.validate_concept(concept)


@pytest.mark.parametrize("ref", ["urn:isbn:1234", "https://[2001:db8::1]:443/a%20b?q=a/b#part", "file:///tmp/doc"])
def test_absolute_uri_components_are_preserved(ref):
    from mnemos.domain.memory_citations import uri_parts_ok

    assert uri_parts_ok(ref)


def test_public_graph_normalizes_federation_endpoints():
    from mnemos.portability import bundle_state

    mid = "fed:west:docs/42"
    row = {"subject": f" {mid} ", "object": mid, "subject_type": "memory", "object_type": "memory"}
    _, entities = bundle_state.graph_context([row], "mem_a", lambda _: None, public=True)
    assert entities == []
    public = bundle_state.public_row(row, {})
    assert public["subject"] == public["object"] == mif.concept_urn(mid)


@pytest.mark.parametrize("fresh", [False, True])
def test_public_graph_projects_both_forms_of_aliased_copy(fresh):
    from mnemos.domain.portability.concept_ids import public_memory_id
    from mnemos.portability import bundle_state

    mid = public_memory_id("user", mif.concept_urn("copy"), mif.concept_urn("original"), fresh=fresh)
    row = {"subject": mid, "subject_type": "memory", "object": mid, "metadata_json": {"owner_id": "user"}}
    _, entities = bundle_state.graph_context([row], "mem_a", lambda _: None, public=True)
    assert entities == []
    public = bundle_state.public_row(row, {})
    assert public["subject"] == public["object"] == mif.concept_urn(mid)
    assert "metadata_json" not in public


@pytest.mark.parametrize("parked", [False, True])
def test_shareable_concepts_omit_preserved_native_identifiers(parked):
    env = {
        "v": 1,
        "fields": {"title": 7 if parked else "A title"},
        "properties": {"mnemos:owner_id": "prior-owner"},
        "extensions": {"mnemos:id": "prior-row", "example:label": "retained"},
    }
    row = {"id": "mem_a", "content": "body", "metadata": {"mif": env}}
    public = json.dumps(mif.export_concept(row, mode=mif.SHAREABLE))
    assert "prior-owner" not in public and "prior-row" not in public
    assert "retained" in public


@pytest.mark.parametrize("namespace", ["vault", "work"])
def test_direct_vault_projection_uses_the_bundle_field_policy(namespace):
    row = {
        "id": "mem_a", "content": "private body", "category": "private label", "source_agent": "private agent",
        "namespace": namespace, "metadata": {"secret_vaulted": namespace == "work", "tags": ["private tag"]},
        "source_memory_ids": ["private source"],
    }
    concept = mif.memory_to_concept(row, context={"tags": ["private context"]})
    assert concept["content"] == mif.VAULT_REDACTED_BODY
    assert "private" not in json.dumps(concept)


def test_origin_and_authored_documents_round_trip_together():
    origin = {"kind": "url", "ref": "https://example.org/first"}
    row = {"id": "mem_a", "content": "body", "metadata": {"origin": origin}}
    concept = mif.memory_to_concept(row)
    concept["documents"].append({"@type": "DocumentReference", "url": "https://example.org/second"})
    assert not mif.validate_concept(concept)
    assert mif.export_concept(mif.concept_to_memory(concept))["documents"] == concept["documents"]
    concept["properties"]["mnemos:origin"] = '{"kind":"url","ref":"one","ref":"two"}'
    restored = mif.concept_to_memory(concept)
    assert "origin" not in restored["metadata"]
    assert mif.export_concept(restored)["documents"] == concept["documents"]


def test_row_feature_extensions_require_lists():
    concept = mif.memory_to_concept({"id": "mem_a", "content": "body"})
    concept["extensions"] = {mif.DERIVED_KEY: {"relationships": 3, "provenance": 1}}
    assert mif.relationship_claims(concept) == []
    assert mif.concept_to_memory(concept)["content"] == "body"


def test_unvalidated_export_omits_conformance_statement(tmp_path):
    charon.export_bundle([{"id": "mem_a", "content": "body"}], tmp_path, validate=False)
    assert not (tmp_path / charon.CONFIG_PATH).exists()
