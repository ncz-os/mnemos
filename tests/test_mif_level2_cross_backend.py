"""MIF v1.5.0 Level 2 on bundles exported from a seeded store.

The store is filled through the ordinary write paths (memories, tags, typed
knowledge-graph rows, a replacement, validity dates); nothing is added to the
bundle that the store does not hold. Every arm checks the Level 2 fields. When
``MNEMOS_MIF_CHECKOUT`` names a checkout of the MIF repository at v1.5.0 (with
its Node dependencies installed), the official checks are also run on the
exported bundles: ``okf_validate.py``, ``mif_convert.py roundtrip`` and
``validate_container.py``.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set. Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
import yaml

from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon, mif
from mnemos.portability.container import pack_container
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
CHECKOUT = os.environ.get("MNEMOS_MIF_CHECKOUT")


async def _add(store, memory_id: str, content: str, namespace: str, *, category="facts", metadata=None) -> None:
    async with store.transactional() as tx:
        await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=content,
            category=category,
            subcategory=None,
            metadata_json=json.dumps(metadata or {}),
            quality_rating=75,
            owner_id="alice",
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=content,
            created=None,
            updated=None,
        )


async def _triple(store, namespace, memory_id, subject, predicate, obj, subject_type=None, object_type=None) -> None:
    async with store.transactional() as tx:
        await store.kg_triples.insert_kg_triple(
            tx,
            triple_id=str(uuid.uuid4()),
            subject=subject,
            predicate=predicate,
            obj=obj,
            subject_type=subject_type,
            object_type=object_type,
            valid_from=None,
            valid_until=None,
            memory_id=memory_id,
            confidence=0.9,
            created=None,
            owner_id="alice",
            namespace=namespace,
        )


async def _seed(store) -> tuple[str, dict[str, str]]:
    token = uuid.uuid4().hex[:10]
    namespace = f"projects/level2-{token}"
    ids = {name: f"mem_{token}_{name}" for name in ("uses", "lead", "old", "new")}
    validity = {"valid_time": {"start": "2026-01-01T00:00:00+00:00", "end": "2026-12-31T00:00:00+00:00"}}
    await _add(store, ids["uses"], "The dashboard uses React.", namespace, metadata=validity)
    await _add(store, ids["lead"], "Jane Doe leads the dashboard team.", namespace, category="people")
    await _add(store, ids["old"], "The dashboard used Vue.", namespace, category="decisions")
    await _add(store, ids["new"], "Vue was replaced by React.", namespace, category="decisions")
    await _triple(store, namespace, ids["uses"], "Dashboard", "uses", "React", "Project", "Technology")
    await _triple(store, namespace, ids["lead"], "Jane Doe", "leads", "Dashboard", "Person", "Project")
    await _triple(store, namespace, ids["uses"], ids["uses"], "relates_to", ids["lead"])
    await _triple(store, namespace, ids["uses"], ids["uses"], "depends_on", ids["lead"])
    async with store.transactional() as tx:
        await store.memories.replace_memory_tags(tx, ids["uses"], ["frontend"])
        await store.memories.supersede_memory(tx, ids["old"], ids["new"], "revised", "root", visibility=ROOT)
    return namespace, ids


def _concepts(bundle: Path) -> dict[str, dict]:
    out = {}
    for path in sorted(bundle.rglob("*.md")):
        if "_sidecars" in path.parts:
            continue
        concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
        out[concept["content"].strip().split("\n")[0]] = concept
    return out


def _assert_level2(bundle: Path, namespace: str | None) -> None:
    """Namespace, entity references, typed relationships and timestamps."""
    config = yaml.safe_load((bundle / charon.CONFIG_PATH).read_text(encoding="utf-8"))
    assert config["mif_version"] == "1.5.0" and config["conformance_level"] == 3
    assert {"name": "DependsOn", "namespace": "mnemos"} in config["relationship_types"]
    concepts = _concepts(bundle)
    assert len(concepts) == 4
    for concept in concepts.values():
        assert concept.get("namespace")
        assert concept["created"] and concept["modified"]
        if namespace is not None:
            # Written by this store: it also knows when it recorded the row.
            assert concept["namespace"] == namespace
            assert concept["temporal"]["recordedAt"]
    uses = concepts["The dashboard uses React."]
    assert {(item["entityType"], item["name"]) for item in uses["entities"]} == {
        ("project", "Dashboard"),
        ("Technology", "React"),
    }
    assert all(item["entity"]["@id"].startswith("urn:mif:entity:") for item in uses["entities"])
    lead = concepts["Jane Doe leads the dashboard team."]
    assert ("Person", "Jane Doe") in {(item["entityType"], item["name"]) for item in lead["entities"]}
    assert {item["type"] for item in uses["relationships"]} == {"relates-to", "mnemos:depends-on"}
    assert uses["temporal"]["validFrom"] == "2026-01-01T00:00:00+00:00"
    assert uses["temporal"]["validUntil"] == "2026-12-31T00:00:00+00:00"
    assert [item["type"] for item in concepts["The dashboard used Vue."]["relationships"]] == ["superseded-by"]
    assert [item["type"] for item in concepts["Vue was replaced by React."]["relationships"]] == ["supersedes"]


def _official(bundle: Path) -> None:
    root = Path(CHECKOUT)
    container_dir = bundle.parent / f"{bundle.name}-container"
    container_dir.mkdir()
    pack_container(bundle, container_dir / "export.corpus.json")
    for command, cwd in (
        ([str(root / "scripts/okf_validate.py"), str(bundle), "--strict-temporal"], None),
        ([str(root / "scripts/mif_convert.py"), "roundtrip", str(bundle)], None),
        ([str(root / "scripts/validate_container.py"), str(container_dir)], str(root)),
    ):
        done = subprocess.run([sys.executable, *command], capture_output=True, text=True, cwd=cwd, check=False)
        assert done.returncode == 0, (command[0], done.stdout[-2000:], done.stderr[-2000:])


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_exported_bundle_carries_the_level2_fields(backend, tmp_path, mode):  # noqa: F811
    arm, store = backend
    namespace, _ids = await _seed(store)
    bundle = tmp_path / "bundle"
    manifest = await charon.export_bundle_from_backend(store, bundle, namespace=namespace, mode=mode)
    assert not manifest.get("skipped_invalid") and not manifest.get("skipped_empty"), (arm, manifest)
    _assert_level2(bundle, namespace)
    if CHECKOUT:
        _official(bundle)


@pytest.mark.asyncio
async def test_level2_fields_survive_an_ordinary_import_and_second_export(backend, tmp_path):  # noqa: F811
    """A bundle imported by another caller exports again with the same Level 2
    fields: entity references, typed relationships and validity come from rows
    the import wrote, not from the first bundle's text."""
    arm, store = backend
    namespace, _ids = await _seed(store)
    first = tmp_path / "first"
    await charon.export_bundle_from_backend(store, first, namespace=namespace)
    caller = f"bob-{uuid.uuid4().hex[:8]}"
    target = f"projects/level2-copy-{uuid.uuid4().hex[:8]}"
    report = await charon.import_bundle_to_backend(store, first, owner_id=caller, namespace=target)
    assert report["memories_inserted"] == 4 and report["kg_triples_inserted"] == 4, (arm, sorted(report.items()))
    second = tmp_path / "second"
    manifest = await charon.export_bundle_from_backend(store, second, owner_id=caller)
    assert not manifest.get("skipped_invalid") and not manifest.get("skipped_empty"), (arm, manifest)
    _assert_level2(second, None)
    if CHECKOUT:
        _official(second)


@pytest.mark.skipif(not CHECKOUT, reason="MNEMOS_MIF_CHECKOUT is not set")
def test_the_official_checks_reject_a_broken_bundle(tmp_path):
    """The gate is live: the same checks fail a bundle that is not valid."""
    bundle = tmp_path / "bundle"
    charon.export_bundle(
        [{"id": "mem_a", "content": "body", "created": "2026-01-01T00:00:00+00:00"}], bundle, mode="shareable"
    )
    (page,) = [path for path in bundle.rglob("*.md")]
    page.write_text(page.read_text(encoding="utf-8").replace("type: semantic", "type: nonsense"), encoding="utf-8")
    with pytest.raises(AssertionError):
        _official(bundle)
