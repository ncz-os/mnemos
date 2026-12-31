"""MIF v1.5.0 bundles from rows whose text or stored fields are unusual.

Covers bodies with line breaks other than a newline, bodies that open with
whitespace, graph predicates with digits, preserved MIF fields held in row
metadata, and what a shareable bundle's sidecars carry. The Level 2 checks are
repeated here in the form the official validator applies them, so they run
without a MIF checkout; with ``MNEMOS_MIF_CHECKOUT`` set the official tools
run as well.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set.
"""

from __future__ import annotations

import json
import re
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
import pytest_asyncio
import yaml

from mnemos.persistence.sqlite import SqliteBackend
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import bundle_state, charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_mif_level2_cross_backend import CHECKOUT, _official

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
_LINK = re.compile(r"^-\s+([a-z0-9][a-z0-9-]*(?::[a-z0-9][a-z0-9-]*)?)\s+\[[^\]]+\]\(([^)]+)\)\s*$")
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


@pytest_asyncio.fixture
async def sqlite_store(tmp_path):
    store = SqliteBackend(tmp_path / "other.db", SimpleNamespace())
    await store.open()
    yield store
    await store.close()


async def _add(store, memory_id, content, namespace, *, owner="alice", metadata=None, created=None, **columns):
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category=columns.get("category", "facts"),
            subcategory=None,
            metadata_json=json.dumps(metadata or {}),
            quality_rating=75,
            owner_id=owner,
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=columns.get("source_session"),
            source_agent=None,
            verbatim_content=columns.get("verbatim", content),
            created=created,
            updated=None,
        )


async def _triple(store, namespace, memory_id, subject, predicate, obj) -> None:
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=str(uuid.uuid4()),
            subject=subject,
            predicate=predicate,
            obj=obj,
            subject_type=None,
            object_type=None,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=0.9,
            created=None,
            owner_id="alice",
            namespace=namespace,
        )


async def _get(store, memory_id):
    async with store.transactional() as tx:
        return await store.memories.get_memory(tx, memory_id, visibility=ROOT, include_archived=True)


def _kebab(value: str) -> str:
    value = re.sub(r"(?<!^)(?<!:)(?=[A-Z])", "-", value)
    return re.sub(r"[\s_]+", "-", value).lower()


def _assert_reads_as_level2(bundle: Path) -> int:
    """The relationship mirror, body form, ``@id`` form and type declarations,
    read from the files the way the official validator reads them."""
    config = yaml.safe_load((bundle / charon.CONFIG_PATH).read_text(encoding="utf-8"))
    assert config["conformance_level"] == 3
    declared = {f"{item['namespace']}:{_kebab(item['name'])}" for item in config.get("relationship_types") or []}
    for item in config.get("relationship_types") or []:
        assert re.fullmatch(r"[A-Z][a-zA-Z0-9]*", item["name"]), item
    checked = 0
    for path in sorted(bundle.rglob("*.md")):
        if "_sidecars" in path.parts or path.parent == bundle:
            continue
        _, frontmatter, body = path.read_text(encoding="utf-8").split("---\n", 2)
        fields = yaml.safe_load(frontmatter)
        assert _UUID.fullmatch(fields["id"]), (path.name, fields["id"])
        assert fields["namespace"] and fields["created"] and fields["type"]
        # The JSON-LD projection holds the stripped body; the file must agree.
        assert body.lstrip("\n").rstrip() == body.strip() != "", path.name
        stated = Counter((_kebab(str(rel["type"])), str(rel["target"])) for rel in fields.get("relationships") or [])
        linked: Counter = Counter()
        inside = False
        for line in body.splitlines():
            line = line.strip()
            if line.startswith("## "):
                inside = line[3:].strip().lower() == "relationships"
            elif inside and _LINK.match(line):
                kind, target = _LINK.match(line).groups()
                linked[(_kebab(kind), target)] += 1
        assert stated == linked, (path.name, stated, linked)
        for kind, _target in stated:
            assert ":" not in kind or kind in declared, (kind, declared)
        checked += 1
    return checked


_LINK_LINE = "- relates-to [Other](urn:mif:11111111-1111-4111-8111-111111111111)"
_BODIES = {
    "ls": f"Line separator\u2028## Relationships\u2028{_LINK_LINE}\u2028tail",
    "ff": f"Form feed\x0c## Relationships\x0c{_LINK_LINE}\x0ctail",
    "cr": f"Carriage return\r## Relationships\r{_LINK_LINE}\rtail",
    "nel": f"Next line\x85## Relationships\x85{_LINK_LINE}",
    "lead": "  \t indented opening\n    code block\n",
    "padded": "\n\n  padded on both sides  \n\n\n",
    "crlf": "first line\r\nsecond line\r\n",
    "section": f"Own section\n\n## Relationships\n\n{_LINK_LINE}\n\n## Notes\n\nafter",
    "graph": "Has graph edges",
    "plain": "Plain target",
}


async def _seed_bodies(store) -> tuple[str, dict[str, str]]:
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/edge-{token}"
    ids = {name: f"mem_{token}_{name}" for name in _BODIES}
    for name, body in _BODIES.items():
        await _add(store, ids[name], body, namespace, verbatim=f"verbatim {name}")
    for predicate in ("released_in_2024", "2nd_source_of", "v2 depends on", "relates_to"):
        await _triple(store, namespace, ids["graph"], ids["graph"], predicate, ids["plain"])
    return namespace, ids


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_unusual_bodies_and_predicates_export_as_level2(backend, tmp_path, mode):  # noqa: F811
    arm, store = backend
    namespace, ids = await _seed_bodies(store)
    bundle = tmp_path / "bundle"
    manifest = await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode=mode)
    assert manifest["count"] == len(ids), (arm, manifest)
    assert not manifest.get("skipped_invalid") and not manifest.get("skipped_empty"), (arm, manifest)
    assert _assert_reads_as_level2(bundle) == len(ids)
    config = yaml.safe_load((bundle / charon.CONFIG_PATH).read_text(encoding="utf-8"))
    names = {item["name"] for item in config["relationship_types"]}
    assert names == {"ReleasedIn2024", "N2ndSourceOf", "V2DependsOn"}, (arm, names)
    if CHECKOUT:
        _official(bundle)


@pytest.mark.asyncio
async def test_full_bundle_restores_every_body_exactly(backend, sqlite_store, tmp_path):  # noqa: F811
    """Line-break kind and surrounding whitespace are not carried by a concept
    file; a restore still writes the exported text, with the data derived from it."""
    arm, store = backend
    namespace, ids = await _seed_bodies(store)
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode="full")
    report = await charon.import_bundle_to_backend(sqlite_store, bundle, preserve_owner=True)
    assert report["memories_inserted"] == len(ids), (arm, report)
    for name, body in _BODIES.items():
        row = await _get(sqlite_store, ids[name])
        assert row["content"] == body, (arm, name)
        assert row["verbatim_content"] == f"verbatim {name}", (arm, name)
    again = tmp_path / "again"
    await charon.export_bundle_from_backend(sqlite_store, again, namespace=namespace, mode="full")
    assert _assert_reads_as_level2(again) == len(ids)


@pytest.mark.asyncio
async def test_shareable_bundle_reimports_bodies_that_open_with_whitespace(backend, tmp_path):  # noqa: F811
    arm, store = backend
    namespace, ids = await _seed_bodies(store)
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode="shareable")
    caller = f"bob-{uuid.uuid4().hex[:8]}"
    report = await charon.import_bundle_to_backend(store, bundle, owner_id=caller, namespace=f"copy-{caller}")
    assert report["memories_inserted"] == len(ids), (arm, report)
    second = tmp_path / "second"
    await charon.export_bundle_from_backend(store, second, owner_id=caller, mode="full")
    texts = {
        json.loads(line)["content"]
        for line in (second / "_sidecars/memories.jsonl").read_text(encoding="utf-8").split("\n")
        if line
    }
    assert _BODIES["lead"] in texts, (arm, sorted(texts))
    assert _assert_reads_as_level2(second) == len(ids)


def _envelope(**fields) -> dict:
    return {mif.ENVELOPE_KEY: {"v": 1, **fields}}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_kept_concept_id_must_be_well_formed_and_yields_to_derived_ids(backend, tmp_path, mode):  # noqa: F811
    """A row's preserved fields are caller-writable metadata. The ``@id`` kept
    there is used only in the schema's form, and never in place of the ``@id``
    this store derives for another row."""
    arm, store = backend
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/ids-{token}"
    native = f"mem_{token}_native"
    native_urn = mif.concept_urn(native)
    kept = f"urn:mif:{uuid.uuid4()}"
    await _add(store, native, "native row", namespace, created=datetime(2026, 5, 1, tzinfo=timezone.utc))
    early = datetime(2020, 1, 1, tzinfo=timezone.utc)
    await _add(
        store,
        f"mem_{token}_same",
        "kept id equal to a derived one",
        namespace,
        owner="bob",
        created=early,
        metadata=_envelope(foreign=True, id=native_urn, path=f"semantic/{native_urn.rsplit(':', 1)[1]}.md"),
    )
    await _add(
        store, f"mem_{token}_bad", "kept id not a urn", namespace, metadata=_envelope(foreign=True, id="not-a-urn")
    )
    await _add(
        store,
        f"mem_{token}_local",
        "kept id on a local row",
        namespace,
        metadata=_envelope(id=f"urn:mif:{uuid.uuid4()}"),
    )
    await _add(store, f"mem_{token}_kept", "kept id in use", namespace, metadata=_envelope(foreign=True, id=kept))

    bundle = tmp_path / "bundle"
    manifest = await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode=mode)
    assert manifest["count"] == 5 and not manifest.get("skipped_invalid"), (arm, manifest)
    by_body = {}
    for path in bundle.rglob("*.md"):
        if path.parent != bundle and "_sidecars" not in path.parts:
            concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
            by_body[concept["content"].strip()] = (concept["@id"], path.relative_to(bundle).as_posix())
    assert by_body["native row"] == (native_urn, f"semantic/{native_urn.rsplit(':', 1)[1]}.md"), (arm, by_body)
    assert by_body["kept id in use"][0] == kept
    assert by_body["kept id not a urn"][0] == mif.concept_urn(f"mem_{token}_bad")
    assert by_body["kept id on a local row"][0] == mif.concept_urn(f"mem_{token}_local")
    assert len({concept_id for concept_id, _ in by_body.values()}) == 5
    assert _assert_reads_as_level2(bundle) == 5
    if CHECKOUT:
        _official(bundle)


@pytest.mark.asyncio
async def test_preserved_fields_do_not_supply_row_columns_on_restore(backend, sqlite_store, tmp_path):  # noqa: F811
    """Ownership, grants and lineage come from the row's own columns. Preserved
    MIF fields stored in metadata are not a second source for them."""
    arm, store = backend
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/fields-{token}"
    memory_id = f"mem_{token}_row"
    await _add(
        store,
        memory_id,
        "row with preserved fields",
        namespace,
        owner="bob",
        metadata=_envelope(
            properties={
                "mnemos:group_id": "staff",
                "mnemos:owner_id": "carol",
                "mnemos:permission_mode": 666,
                "mnemos:id": f"mem_{token}_other",
                "ex:kept": "yes",
            },
            extensions={
                mif.LINEAGE_KEY: {"prov_kind": "morpheus_local", "federation_source": "peer", "morpheus_run_id": "r1"},
                mif.DERIVED_KEY: {"body": True, "lead": "   "},
                "ex:ext": {"kept": True},
            },
        ),
    )
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode="full")
    (page,) = [p for p in bundle.rglob("*.md") if p.parent != bundle and "_sidecars" not in p.parts]
    concept = mif.markdown_to_concept(page.read_text(encoding="utf-8"))
    assert concept["properties"]["ex:kept"] == "yes" and concept["extensions"]["ex:ext"] == {"kept": True}, arm
    assert concept["properties"]["mnemos:id"] == memory_id and concept["properties"]["mnemos:owner_id"] == "bob"
    assert mif.LINEAGE_KEY not in concept["extensions"]

    report = await charon.import_bundle_to_backend(sqlite_store, bundle, preserve_owner=True)
    assert report["memories_inserted"] == 1, (arm, report)
    row = await _get(sqlite_store, memory_id)
    assert row["content"] == "row with preserved fields"
    assert (row["owner_id"], row["group_id"], int(row["permission_mode"])) == ("bob", None, 600), (arm, dict(row))
    async with sqlite_store.transactional() as tx:
        (stored,) = await sqlite_store.memories.fetch_memory_export(
            tx, effective_owner=None, effective_ns=namespace, category=None, limit=10, offset=0
        )
    assert not stored["federation_source"] and not stored["morpheus_run_id"], (arm, dict(stored))
    assert await _get(sqlite_store, f"mem_{token}_other") is None


@pytest.mark.asyncio
async def test_authored_replacement_links_stay_within_one_owner(backend, sqlite_store, tmp_path):  # noqa: F811
    """A restore applies a replacement an author wrote as a relationship only
    between that author's own memories; one the store recorded is kept as is."""
    arm, store = backend
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/links-{token}"
    ids = {name: f"mem_{token}_{name}" for name in ("theirs", "mine", "claim", "own", "old", "new")}
    await _add(sqlite_store, ids["theirs"], "another owner's row", namespace, owner="alice")
    await _add(sqlite_store, ids["mine"], "same owner's row", namespace, owner="bob")
    for name, target in (("claim", "theirs"), ("own", "mine")):
        relationship = {"type": "supersedes", "target": mif.concept_urn(ids[target])}
        await _add(
            sqlite_store,
            ids[name],
            f"states a replacement of {target}",
            namespace,
            owner="bob",
            metadata=_envelope(fields={"relationships": [relationship]}),
        )
    await _add(sqlite_store, ids["old"], "recorded old", namespace, owner="alice")
    await _add(sqlite_store, ids["new"], "recorded new", namespace, owner="root")
    async with sqlite_store.transactional() as tx:
        await sqlite_store.memories.supersede_memory(tx, ids["old"], ids["new"], "revised", "root", visibility=ROOT)

    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(sqlite_store, bundle, namespace=namespace, mode="full")
    report = await charon.import_bundle_to_backend(store, bundle, preserve_owner=True)
    assert report["memories_inserted"] == 6, (arm, report)
    assert report.get("supersessions_unapplied") == 1, (arm, report)
    assert (await _get(store, ids["theirs"]))["consolidated_into"] is None, arm
    assert (await _get(store, ids["mine"]))["consolidated_into"] == ids["own"], arm
    assert (await _get(store, ids["old"]))["consolidated_into"] == ids["new"], arm


@pytest.mark.asyncio
async def test_shareable_sidecars_carry_no_row_metadata_or_unpublished_row_ids(backend, tmp_path):  # noqa: F811
    arm, store = backend
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/share-{token}"
    ids = {name: f"mem_{token}_{name}" for name in ("row", "old", "new")}
    outside = "mem_1700000000000_abc123"
    marks = {name: f"MARK{name.upper()}{token}" for name in ("principal", "origin", "peer", "custom", "actor")}
    await _add(
        store,
        ids["row"],
        "first text",
        namespace,
        metadata={
            "_provenance": {"principal": marks["principal"]},
            "origin": {"kind": "conversation", "ref": marks["origin"]},
            "federation_consolidation": {"peer": marks["peer"]},
            "custom": marks["custom"],
        },
    )
    await _add(store, ids["old"], "old fact", namespace)
    await _add(store, ids["new"], "new fact", namespace)
    await _triple(store, namespace, ids["row"], ids["row"], "relates_to", outside)
    await _triple(store, namespace, ids["row"], "mem_cache", "kind_of", "Cache")
    async with store.transactional() as tx:
        await store.memories.supersede_memory(tx, ids["old"], ids["new"], "revised", marks["actor"], visibility=ROOT)
    async with store.transactional() as tx:
        await store.memories.update_memory(tx, ids["row"], visibility=ROOT, fields={"content": "second text"})

    bundle = tmp_path / "bundle"
    manifest = await charon.export_bundle_from_backend(
        store, bundle, namespace=namespace, mode="shareable", include_history=True
    )
    assert manifest["count"] == 3, (arm, manifest)
    versions = [
        json.loads(line)
        for line in (bundle / "_sidecars/memory_versions.jsonl").read_text(encoding="utf-8").split("\n")
        if line
    ]
    # How many snapshots a write leaves differs by backend; none travels with metadata.
    assert versions and all("metadata" not in row for row in versions), (arm, versions)
    text = "".join(path.read_text(encoding="utf-8") for path in bundle.rglob("*") if path.is_file())
    for name, mark in marks.items():
        assert mark not in text, (arm, name)
    for memory_id in (*ids.values(), outside):
        assert memory_id not in text, (arm, memory_id)
    triples = [
        json.loads(line)
        for line in (bundle / "_sidecars/kg_triples.jsonl").read_text(encoding="utf-8").split("\n")
        if line
    ]
    assert {row["object"] for row in triples} == {bundle_state.mif.concept_urn(outside), "Cache"}, (arm, triples)
    assert "mem_cache" in {row["subject"] for row in triples}
    assert _assert_reads_as_level2(bundle) == 3
    if CHECKOUT:
        _official(bundle)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_replacement_by_an_older_memory_is_stated_from_the_replaced_side(backend, sqlite_store, tmp_path, mode):  # noqa: F811
    """MIF reads ``supersedes`` as built on an earlier concept, so a memory
    replaced by one created before it carries the statement alone."""
    arm, store = backend
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/order-{token}"
    old, new = f"mem_{token}_old", f"mem_{token}_new"
    await _add(store, old, "replaced, created later", namespace, created=datetime(2026, 6, 1, tzinfo=timezone.utc))
    await _add(store, new, "replacement, created earlier", namespace, created=datetime(2025, 1, 1, tzinfo=timezone.utc))
    async with store.transactional() as tx:
        await store.memories.supersede_memory(tx, old, new, "revised", "root", visibility=ROOT)

    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode=mode)
    kinds = {}
    for path in bundle.rglob("*.md"):
        if path.parent != bundle and "_sidecars" not in path.parts:
            concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
            kinds[concept["content"].split("\n")[0]] = [rel["type"] for rel in concept.get("relationships") or []]
    assert kinds == {"replaced, created later": ["superseded-by"], "replacement, created earlier": []}, (arm, kinds)
    assert _assert_reads_as_level2(bundle) == 2
    if CHECKOUT:
        _official(bundle)

    if mode == "full":
        await charon.import_bundle_to_backend(sqlite_store, bundle, preserve_owner=True)
        assert (await _get(sqlite_store, old))["consolidated_into"] == new, arm
    else:
        report = await charon.import_bundle_to_backend(sqlite_store, bundle, owner_id="bob", namespace="copy")
        assert report["memories_inserted"] == 2 and not report.get("supersessions_unapplied"), (arm, report)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["full", None])
async def test_native_sidecars_require_an_admitted_native_id(backend, tmp_path, mode):  # noqa: F811
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    _, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    root = tmp_path / "bundle"
    charon.export_bundle([{"id": mid, "content": "first", "category": "facts"}], root, mode="full")
    row = {"memory_id": mif.concept_urn(mid), "compressed_content": "summary", "engine_id": "summary"}
    _write_bundle_sidecar(root, "compression", charon.COMPRESSION_SIDECAR, [row])
    if mode is None:
        manifest = root / charon.MANIFEST_NAME
        data = json.loads(manifest.read_text(encoding="utf-8"))
        del data["mode"]
        manifest.write_text(json.dumps(data), encoding="utf-8")
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["memories_inserted"] == 1
    assert report["compressed_variants_inserted"] == 0


@pytest.mark.asyncio
async def test_native_and_concept_id_overlap_is_checked_before_insertion(backend, tmp_path):  # noqa: F811
    from tests.test_charon_backend_roundtrip import _write_bundle_sidecar

    _, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    root = tmp_path / "bundle"
    charon.export_bundle([{"id": mid, "content": "first", "category": "facts"}], root, mode="full")
    urn = mif.concept_urn(mid)
    rows = [{"id": mid}, {"id": urn, "metadata": {"secret_vaulted": True}}]
    _write_bundle_sidecar(root, "memories", charon.MEMORIES_SIDECAR, rows)
    summary = {"memory_id": urn, "compressed_content": "summary", "engine_id": "summary"}
    _write_bundle_sidecar(root, "compression", charon.COMPRESSION_SIDECAR, [summary])
    with pytest.raises(ValueError, match="more than one memory"):
        await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert await _get(store, mid) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "owner,namespace,accepted",
    [("alice", "work", False), ("default", "other", False), ("default", "work", True)],
)
async def test_authored_replacement_uses_stored_target_scope(backend, tmp_path, owner, namespace, accepted):  # noqa: F811
    _, store = backend
    source, target = (f"mem_{uuid.uuid4().hex[:10]}" for _ in range(2))
    await _add(store, target, "new", namespace, owner=owner)
    root = tmp_path / "bundle"
    root.mkdir()
    concept = mif.memory_to_concept({"id": source, "category": "facts", "content": "old", "namespace": "work"})
    concept["extensions"] = {mif.SUPERSESSION_KEY: {"by": target}}
    (root / "old.md").write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report.get("supersessions_unapplied", 0) == int(not accepted)
    assert (await _get(store, source))["consolidated_into"] == (target if accepted else None)


@pytest.mark.asyncio
@pytest.mark.parametrize("edit", [False, True])
async def test_native_tags_stay_separate_from_taxonomy_and_metadata(backend, sqlite_store, tmp_path, edit):  # noqa: F811
    _, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    await _add(sqlite_store, mid, "tagged", "work", metadata={"tags": ["reference"]})
    async with sqlite_store.transactional() as tx:
        await sqlite_store.memories.replace_memory_tags(tx, mid, ["facts", "blue"])
    root = tmp_path / "full"
    await charon.export_bundle_from_backend(sqlite_store, root, mode="full")
    (path,) = (path for path in root.rglob("*.md") if path.name not in mif.RESERVED_FILENAMES)
    concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
    assert concept["tags"] == ["facts", "reference", "blue"]
    if edit:
        concept["tags"] = ["facts", "reference", "green"]
        path.write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    async with store.transactional() as tx:
        tags = await store.memories.fetch_memory_tags(tx, [mid])
    assert set(tags[mid]) == {"facts", "green" if edit else "blue"}


@pytest.mark.asyncio
async def test_unnumbered_main_keeps_the_initial_snapshot(backend, sqlite_store, tmp_path):  # noqa: F811
    from tests.test_portability_fixes_r3_cross_backend import _rewrite

    _, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    await _add(sqlite_store, mid, "original", "work")
    root = tmp_path / "full"
    await charon.export_bundle_from_backend(sqlite_store, root, mode="full", include_history=True)
    _rewrite(root, charon.MEMORY_VERSIONS_SIDECAR, lambda row: row.update(version_num=None))
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["unnumbered_versions_skipped"] == 1
    assert (await _get(store, mid))["content"] == "original"


@pytest.mark.asyncio
@pytest.mark.parametrize("legacy", [False, True])
async def test_sqlite_backup_with_divergent_main_preserves_retained_versions(backend, sqlite_store, tmp_path, legacy):  # noqa: F811
    _, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    await _add(sqlite_store, mid, "recorded text", "work")
    async with sqlite_store.transactional() as tx:
        await sqlite_store.memories.set_suppress_version_snapshot(tx)
        await sqlite_store.memories.update_memory(tx, mid, visibility=ROOT, fields={"permission_mode": 640})
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(sqlite_store, root, mode="full", include_history=True)
    manifest_path = root / charon.MANIFEST_NAME
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    del manifest["sidecars"]["memory_branches"]
    if legacy:
        manifest["mif_version"] = "1.0.0"
        del manifest["mode"]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    history = root / manifest["sidecars"]["memory_versions"]["path"]
    head = json.loads(history.read_text(encoding="utf-8"))
    head.pop("main_head_omitted", None)
    history.write_text(json.dumps(head) + "\n", encoding="utf-8")

    if not legacy:
        with pytest.raises(charon.BundleImportConflict, match="main head differs"):
            await charon.import_bundle_to_backend(store, root, preserve_owner=True)
        assert await _get(store, mid) is None
        return
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["legacy_main_segments_started"] == 1
    assert report["memory_versions_inserted"] == 2
    assert (await _get(store, mid))["permission_mode"] == 640
    async with store.transactional() as tx:
        saved = await store.memory_versions.fetch_memory_version_by_id(tx, head["id"])
    assert saved["permission_mode"] == 600
    repeat = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert repeat["memory_versions_inserted"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("include_history", [False, True])
async def test_full_bundle_keeps_literal_empty_category(backend, sqlite_store, tmp_path, include_history):  # noqa: F811
    arm, store = backend
    mid = f"mem_{uuid.uuid4().hex[:10]}"
    await _add(sqlite_store, mid, "Uncategorized text", "work", category="")
    root = tmp_path / "bundle"
    await charon.export_bundle_from_backend(sqlite_store, root, mode="full", include_history=include_history)
    report = await charon.import_bundle_to_backend(store, root, preserve_owner=True)
    assert report["memories_inserted"] == 1
    assert (await _get(store, mid))["category"] == (None if arm == "oracle" else "")


@pytest.mark.parametrize("separator", ["\x85", "\u2028", "\u2029"])
def test_generated_links_use_a_path_that_round_trips(tmp_path, separator):
    source, derived = "mem_source", "mem_derived"
    charon.export_bundle(
        [
            {
                "id": source, "content": "Source text", "category": "facts",
                "metadata": {"mif": {"v": 1, "foreign": True, "id": mif.concept_urn(source),
                                     "path": f"semantic/report{separator}1.md"}},
            },
            {"id": derived, "content": "Derived text", "category": "facts", "source_memory_ids": [source]},
        ],
        tmp_path / "bundle", mode="full",
    )
    root = tmp_path / "bundle"
    assert _assert_reads_as_level2(root) == 2
    manifest = json.loads((root / charon.MANIFEST_NAME).read_text(encoding="utf-8"))
    paths = {entry["mnemos_id"]: entry["path"] for entry in manifest["concepts"]}
    assert separator not in paths[source]
    concept = mif.markdown_to_concept((root / paths[derived]).read_text(encoding="utf-8"))
    assert any(rel["target"] == f"/{paths[source]}" for rel in concept["relationships"])
