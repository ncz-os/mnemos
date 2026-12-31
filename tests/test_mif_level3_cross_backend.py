"""MIF v1.5.0 Level 3 on bundles exported from a seeded store.

One test group per item of specification 13.3: bi-temporal model, decay
functions, the W3C-PROV-aligned provenance layer, embedding references,
citations, compression and extensions. The store is filled through the
ordinary write paths (the create and update routes for citations and
vectors); the bundle states nothing the store does not hold.

When ``MNEMOS_MIF_CHECKOUT`` names a checkout of the MIF repository at v1.5.0
(with its Node dependencies installed), the official checks are run on every
exported bundle: ``okf_validate.py``, ``mif_convert.py roundtrip`` and
``validate_container.py``.

Live arms: SQLite always; PostgreSQL, MySQL and MariaDB when their DSN
environment variables are set. Oracle and Db2 are not executed by this suite.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest
import pytest_asyncio
import yaml
from fastapi import HTTPException, Response

import mnemos.api.routes.memories as memories
import mnemos.core.lifecycle as lc
from mnemos.api.dependencies import UserContext
from mnemos.core.embedding_identity import VectorIdentity, tag_vector
from mnemos.domain.models import BulkCreateRequest, MemoryCreateRequest, MemoryUpdateRequest
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.portability import charon, mif
from tests.test_api_key_creation_cross_backend import backend  # noqa: F401  (fixture)
from tests.test_mif_level2_cross_backend import CHECKOUT, _official

ROOT = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
MODEL = VectorIdentity("test-embedder-v2", "2.1")
VECTOR = [0.6, 0.8, 0.0]
PAPER = {
    "citationType": "paper",
    "citationRole": "supports",
    "title": "Attention Is All You Need",
    "url": "https://arxiv.org/abs/1706.03762",
    "author": "Vaswani et al.",
    "date": "2017-06-12",
    "relevance": 0.9,
}
DOCS = {
    "@type": "Citation",
    "citationType": "documentation",
    "citationRole": "background",
    "title": "React reference",
    "url": "https://react.dev/reference/react",
    "author": [
        {
            "@type": "EntityReference",
            "entity": {"@id": "urn:mif:entity:organization:meta"},
            "entityType": "Organization",
            "name": "Meta",
        }
    ],
    "accessed": "2026-12-01",
    "note": "Hooks chapter.",
}
STORED_PAPER = {"@type": "Citation", **PAPER}


class _Embedder:
    """Stands in for the configured embedder: a vector tagged with its model."""

    def __init__(self):
        self.vector: list[float] | None = VECTOR
        self.identity: VectorIdentity | None = MODEL

    async def __call__(self, _text):
        if self.vector is None:
            return None
        return tag_vector(list(self.vector), self.identity) if self.identity else list(self.vector)


async def _noop_async(*_args, **_kwargs):
    return None


@pytest_asyncio.fixture
async def store(backend, monkeypatch):  # noqa: F811
    arm, instance = backend
    embedder = _Embedder()
    monkeypatch.setattr(lc, "_persistence_backend", instance, raising=False)
    monkeypatch.setattr(memories, "_backend_or_503", lambda: instance)
    monkeypatch.setattr(memories, "_get_embedding", embedder)
    monkeypatch.setattr(lc, "_get_embedding", embedder)
    monkeypatch.setattr("mnemos.runtime.embedder.producer_identity", lambda: embedder.identity)

    async def _batch(texts):
        return [await embedder(text) or [] for text in texts]

    monkeypatch.setattr(memories, "_get_embeddings_batch", _batch)
    monkeypatch.setattr(memories, "_publish_nats_with_timeout", _noop_async)
    monkeypatch.setattr(memories, "_invalidate_caches_after_mutation", _noop_async)
    monkeypatch.setattr(memories, "_schedule_outbox_deliveries", lambda _ids: None)
    return arm, instance, embedder


def _user(namespace: str) -> UserContext:
    return UserContext(user_id="alice", group_ids=[], role="user", namespace=namespace, authenticated=True)


def _namespace() -> str:
    return f"projects/level3-{uuid.uuid4().hex[:10]}"


async def _create(namespace: str, content: str, **fields) -> str:
    item = await memories.create_memory(
        MemoryCreateRequest(content=content, category=fields.pop("category", "facts"), **fields),
        Response(),
        user=_user(namespace),
    )
    return item.id


async def _row(instance, memory_id: str) -> dict:
    async with instance.transactional() as tx:
        row = await instance.memories.get_memory(tx, memory_id, visibility=ROOT, include_archived=True)
    assert row is not None
    return dict(row)


async def _metadata(instance, memory_id: str) -> dict:
    meta = (await _row(instance, memory_id))["metadata"]
    return dict(json.loads(meta) if isinstance(meta, str) else meta or {})


async def _model_record(instance, memory_id: str) -> dict | None:
    async with instance.transactional() as tx:
        return (await instance.memories.fetch_embedding_models(tx, [memory_id])).get(memory_id)


async def _export(instance, tmp_path: Path, name: str, **scope) -> tuple[Path, dict[str, dict]]:
    bundle = tmp_path / name
    manifest = await charon.export_bundle_from_backend(instance, bundle, **scope)
    assert not manifest.get("skipped_invalid") and not manifest.get("skipped_empty"), manifest
    if CHECKOUT:
        _official(bundle)
    concepts = {}
    for path in sorted(bundle.rglob("*.md")):
        if "_sidecars" in path.parts:
            continue
        concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
        assert mif.validate_concept(concept) == [], path
        concepts[concept["content"].strip().split("\n")[0]] = concept
    return bundle, concepts


# ── the conformance statement ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_bundle_states_its_conformance_level(store, tmp_path):
    _arm, instance, _embedder = store
    namespace = _namespace()
    await _create(namespace, "The dashboard uses React.")
    bundle, _concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    config = yaml.safe_load((bundle / charon.CONFIG_PATH).read_text(encoding="utf-8"))
    assert config["mif_version"] == "1.5.0"
    assert config["conformance_level"] == charon.CONFORMANCE_LEVEL == 3


# ── bi-temporal model ───────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_bitemporal_valid_time_and_transaction_time(store, tmp_path, mode):
    """Valid time comes from the row's validity record, transaction time from
    when the row was written; a replaced memory stops being valid when it was
    replaced."""
    _arm, instance, _embedder = store
    namespace = _namespace()
    valid = {"valid_time": {"start": "2026-01-01T00:00:00+00:00", "end": "2026-12-31T00:00:00+00:00"}}
    before = datetime.now(timezone.utc).replace(microsecond=0)
    dated = await _create(namespace, "The dashboard uses React.", metadata=valid)
    old = await _create(namespace, "The dashboard used Vue.")
    new = await _create(namespace, "Vue was replaced by React.")
    async with instance.transactional() as tx:
        await instance.memories.supersede_memory(tx, old, new, "revised", "root", visibility=ROOT)
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace, mode=mode)

    temporal = concepts["The dashboard uses React."]["temporal"]
    assert temporal["validFrom"] == "2026-01-01T00:00:00+00:00"
    assert temporal["validUntil"] == "2026-12-31T00:00:00+00:00"
    recorded = datetime.fromisoformat(temporal["recordedAt"].replace("Z", "+00:00"))
    assert abs((recorded - before).total_seconds()) < 600
    assert temporal["recordedAt"] == concepts["The dashboard uses React."]["created"]
    replaced = concepts["The dashboard used Vue."]["temporal"]
    assert "validFrom" not in replaced and replaced["validUntil"] and replaced["recordedAt"]
    assert "validUntil" not in concepts["Vue was replaced by React."]["temporal"]
    assert (await _metadata(instance, dated))["valid_time"] == valid["valid_time"]


@pytest.mark.asyncio
async def test_valid_time_survives_import_and_a_second_export(store, tmp_path):
    _arm, instance, _embedder = store
    namespace = _namespace()
    valid = {"valid_time": {"start": "2026-01-01T00:00:00+00:00", "end": "2026-12-31T00:00:00+00:00"}}
    await _create(namespace, "The dashboard uses React.", metadata=valid)
    first, _ = await _export(instance, tmp_path, "first", namespace=namespace)
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, first, owner_id="bob", namespace=target)
    assert report["memories_inserted"] == 1
    _bundle, concepts = await _export(instance, tmp_path, "second", namespace=target)
    temporal = concepts["The dashboard uses React."]["temporal"]
    assert temporal["validFrom"] == "2026-01-01T00:00:00+00:00"
    assert temporal["validUntil"] == "2026-12-31T00:00:00+00:00"


# ── decay functions ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_decay_is_stated_as_the_model_the_store_applies(store, tmp_path):
    """The per-category policy is exported; a model MIF cannot name is not
    restated as another one."""
    _arm, instance, _embedder = store
    namespace = _namespace()
    async with instance.transactional() as tx:
        for category, days, kind, floor in (
            ("l3fast", 7.0, "exponential", 0.0),
            ("l3half", 1.5, "exponential", 0.1),
            ("l3keep", 30.0, "none", 1.0),
            ("l3sig", 14.0, "sigmoid", 0.0),
        ):
            await instance.upsert_category_decay(
                tx, category=category, half_life_days=days, decay_kind=kind, floor=floor
            )
    await _create(namespace, "Fast fact.", category="l3fast")
    await _create(namespace, "Half fact.", category="l3half")
    await _create(namespace, "Kept fact.", category="l3keep")
    await _create(namespace, "Sigmoid fact.", category="l3sig")
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)

    assert concepts["Fast fact."]["temporal"]["decay"] == {"model": "exponential", "halfLife": "P7D"}
    assert concepts["Half fact."]["temporal"]["decay"] == {"model": "exponential", "halfLife": "PT129600S"}
    assert concepts["Kept fact."]["temporal"]["decay"] == {"model": "none"}
    assert "decay" not in concepts["Sigmoid fact."]["temporal"]
    assert concepts["Sigmoid fact."]["extensions"][mif.DECAY_KEY] == {
        "kind": "sigmoid",
        "halfLifeDays": 14.0,
        "floor": 0.0,
    }
    assert concepts["Fast fact."]["extensions"][mif.DECAY_KEY]["floor"] == 0.0


# ── W3C-PROV-aligned provenance ─────────────────────────────────────────────


@pytest.mark.asyncio
async def test_prov_links_are_written_from_recorded_lineage(store, tmp_path):
    _arm, instance, _embedder = store
    namespace = _namespace()
    await _create(namespace, "Written by an agent.", source_agent="planner-agent", source_model="model-x")
    await _create(namespace, "Written by a person.")
    _bundle, full = await _export(instance, tmp_path, "full", namespace=namespace, mode="full")
    provenance = full["Written by an agent."]["provenance"]
    assert provenance["wasAttributedTo"] == "urn:mif:agent:planner-agent"
    assert "wasAttributedTo" not in (full["Written by a person."].get("provenance") or {})
    _bundle, shareable = await _export(instance, tmp_path, "shareable", namespace=namespace, mode="shareable")
    assert "wasAttributedTo" not in (shareable["Written by an agent."].get("provenance") or {})


@pytest.mark.asyncio
async def test_an_authored_prov_lineage_survives_import_and_export(store, tmp_path):
    _arm, instance, _embedder = store
    authored = {
        "@type": "prov:Entity",
        "sourceType": "user_explicit",
        "confidence": 0.95,
        "trustLevel": "user_stated",
        "wasGeneratedBy": {
            "@id": "urn:mif:activity:extraction:mem-001",
            "@type": "prov:Activity",
            "wasAssociatedWith": {"@id": "urn:mif:agent:extractor", "@type": "prov:SoftwareAgent"},
        },
        "wasAttributedTo": {"@id": "urn:mif:entity:person:jane-doe"},
        "wasDerivedFrom": {"@id": "urn:mif:conversation:conv-456"},
    }
    concept = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": f"urn:mif:{uuid.uuid4()}",
        "conceptType": "semantic",
        "content": "Jane prefers dark mode.",
        "created": "2026-01-15T10:30:00+00:00",
        "provenance": authored,
    }
    assert mif.validate_concept(concept) == []
    source = tmp_path / "source"
    source.mkdir()
    (source / "concept.md").write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, source, owner_id="alice", namespace=target)
    assert report["memories_inserted"] == 1, sorted(report.items())
    _bundle, concepts = await _export(instance, tmp_path, "out", namespace=target, mode="full")
    assert concepts["Jane prefers dark mode."]["provenance"] == authored


# ── embedding references ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_the_model_is_recorded_with_the_vector_and_exported(store, tmp_path):
    arm, instance, _embedder = store
    namespace = _namespace()
    memory_id = await _create(namespace, "The dashboard uses React.")
    record = await _model_record(instance, memory_id)
    assert record is not None, arm
    assert record["model"] == "test-embedder-v2" and record["model_version"] == "2.1"
    assert bool(record["normalized"]) is True
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    assert concepts["The dashboard uses React."]["embedding"] == {
        "@type": "EmbeddingReference",
        "model": "test-embedder-v2",
        "modelVersion": "2.1",
        "dimensions": 3,
        "normalized": True,
    }


@pytest.mark.asyncio
async def test_bulk_create_and_re_embed_on_update_record_the_model(store, tmp_path):
    arm, instance, embedder = store
    namespace = _namespace()
    result = await memories.bulk_create_memories(
        BulkCreateRequest(memories=[MemoryCreateRequest(content="Bulk fact.", category="facts")]),
        user=_user(namespace),
    )
    (bulk_id,) = result.memory_ids
    assert (await _model_record(instance, bulk_id))["model"] == "test-embedder-v2", arm

    edited = await _create(namespace, "First wording.")
    embedder.vector, embedder.identity = [0.0, 0.6, 0.8], VectorIdentity("second-embedder")
    await memories.update_memory(edited, MemoryUpdateRequest(content="Second wording."), user=_user(namespace))
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    # Another model than the store's: the old vector goes, the new one is not kept.
    assert "embedding" not in concepts["Second wording."]
    assert await _model_record(instance, edited) is None, arm
    assert concepts["Bulk fact."]["embedding"]["model"] == "test-embedder-v2"


@pytest.mark.asyncio
async def test_rows_without_a_record_export_their_dimensions_alone(store, tmp_path):
    """Rows written before the record existed, vectors of unknown origin and
    vectors replaced outside the recording paths never get a model name."""
    arm, instance, embedder = store
    namespace = _namespace()
    # A vector of an unnamed model is stored only before the store records one.
    named, embedder.identity = embedder.identity, None
    await _create(namespace, "Embedder did not say.")
    embedder.identity = named
    tagged = await _create(namespace, "Vector replaced later.")
    embedder.vector = None
    await _create(namespace, "No vector at all.")
    legacy = f"mem_{uuid.uuid4().hex[:12]}"
    async with instance.transactional() as tx:
        await instance.memories.insert_memory(
            tx,
            memory_id=legacy,
            content="Row from before the record.",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace=namespace,
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="Row from before the record.",
            embedding=[1.0, 0.0, 0.0],
            created=None,
            updated=None,
        )
        # A writer that does not record the model removes the record of the old vector.
        await instance.memories.upsert_memory_embedding(tx, tagged, [0.0, 0.0, 1.0])
    assert await _model_record(instance, legacy) is None, arm
    assert await _model_record(instance, tagged) is None, arm

    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    bare = {"@type": "EmbeddingReference", "dimensions": 3}
    assert concepts["Row from before the record."]["embedding"] == bare
    assert concepts["Embedder did not say."]["embedding"] == bare
    assert concepts["Vector replaced later."]["embedding"] == bare, "a record for another vector is not used"
    assert "embedding" not in concepts["No vector at all."]


@pytest.mark.asyncio
async def test_the_model_record_follows_the_vector_through_a_full_bundle(store, tmp_path):
    """A full bundle carries vectors; import restores the vector and, with
    it, which model produced it. A shareable bundle carries neither."""
    arm, instance, _embedder = store
    namespace = _namespace()
    await _create(namespace, "The dashboard uses React.")
    full, _ = await _export(instance, tmp_path, "full", namespace=namespace, mode="full")
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, full, owner_id="bob", namespace=target, preserve_ids=False)
    assert report["memories_inserted"] == 1, (arm, sorted(report.items()))
    assert report.get("embeddings_left_out", 0) == 0, (arm, report)
    _bundle, concepts = await _export(instance, tmp_path, "second", owner_id="bob", namespace=target, mode="full")
    assert concepts["The dashboard uses React."]["embedding"] == {
        "@type": "EmbeddingReference",
        "model": "test-embedder-v2",
        "modelVersion": "2.1",
        "dimensions": 3,
        "normalized": True,
    }
    shareable, _ = await _export(instance, tmp_path, "shareable", namespace=namespace, mode="shareable")
    other = _namespace()
    await charon.import_bundle_to_backend(instance, shareable, owner_id="carol", namespace=other)
    _bundle, plain = await _export(instance, tmp_path, "third", owner_id="carol", namespace=other, mode="full")
    assert "model" not in (plain["The dashboard uses React."].get("embedding") or {})


@pytest.mark.asyncio
async def test_deleting_a_memory_removes_its_model_record(store):
    arm, instance, _embedder = store
    namespace = _namespace()
    memory_id = await _create(namespace, "Short lived.")
    assert await _model_record(instance, memory_id) is not None
    async with instance.transactional() as tx:
        assert await instance.memories.record_embedding_model(tx, memory_id, None) is False
        assert (
            await instance.memories.record_embedding_model(
                tx, "mem_absent", {"model": "m", "model_version": None, "normalized": True, "check": "1:1.000000"}
            )
            is False
        )
    assert await _model_record(instance, memory_id) is None, arm
    assert await _model_record(instance, "mem_absent") is None


# ── citations ───────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_citations_are_stored_at_create_and_exported(store, tmp_path, mode):
    arm, instance, _embedder = store
    namespace = _namespace()
    memory_id = await _create(namespace, "Transformers use attention.", citations=[PAPER, DOCS])
    await _create(namespace, "No sources given.")
    assert (await _metadata(instance, memory_id))["citations"] == [STORED_PAPER, DOCS], arm
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace, mode=mode)
    assert concepts["Transformers use attention."]["citations"] == [STORED_PAPER, DOCS]
    assert "citations" not in concepts["No sources given."]


@pytest.mark.asyncio
async def test_citations_are_set_replaced_kept_and_removed_on_update(store, tmp_path):
    _arm, instance, _embedder = store
    namespace = _namespace()
    user = _user(namespace)
    memory_id = await _create(namespace, "Transformers use attention.", metadata={"note": "keep"})
    await memories.update_memory(memory_id, MemoryUpdateRequest(citations=[PAPER]), user=user)
    after = await _metadata(instance, memory_id)
    assert after["citations"] == [STORED_PAPER] and after["note"] == "keep"

    await memories.update_memory(memory_id, MemoryUpdateRequest(metadata={"note": "new"}), user=user)
    after = await _metadata(instance, memory_id)
    assert after["citations"] == [STORED_PAPER] and after["note"] == "new"

    await memories.update_memory(memory_id, MemoryUpdateRequest(content="Transformers rely on attention."), user=user)
    assert (await _metadata(instance, memory_id))["citations"] == [STORED_PAPER]

    await memories.update_memory(memory_id, MemoryUpdateRequest(citations=[DOCS]), user=user)
    assert (await _metadata(instance, memory_id))["citations"] == [DOCS]
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    assert concepts["Transformers rely on attention."]["citations"] == [DOCS]

    await memories.update_memory(memory_id, MemoryUpdateRequest(citations=[]), user=user)
    after = await _metadata(instance, memory_id)
    assert "citations" not in after and after["note"] == "new"


@pytest.mark.asyncio
async def test_an_incomplete_citation_is_refused_and_nothing_is_written(store):
    _arm, instance, _embedder = store
    namespace = _namespace()
    memory_id = await _create(namespace, "Transformers use attention.", citations=[PAPER])
    with pytest.raises(HTTPException) as raised:
        await memories.update_memory(
            memory_id,
            MemoryUpdateRequest.model_construct(citations=[{"title": "No type", "url": "https://example.com"}]),
            user=_user(namespace),
        )
    assert raised.value.status_code == 422 and "citationType" in str(raised.value.detail)
    assert (await _metadata(instance, memory_id))["citations"] == [STORED_PAPER]
    result = await memories.bulk_create_memories(
        BulkCreateRequest.model_construct(
            memories=[
                MemoryCreateRequest(content="Good row.", category="facts", citations=[PAPER]),
                MemoryCreateRequest.model_construct(
                    content="Bad row.",
                    category="facts",
                    citations=[{"citationType": "paper", "title": "No role", "url": "https://example.com"}],
                ),
            ]
        ),
        user=_user(namespace),
    )
    assert len(result.memory_ids) == 1 and len(result.errors) == 1
    assert "citationRole" in json.dumps(result.errors)


@pytest.mark.asyncio
async def test_citations_survive_import_into_another_scope_and_a_second_export(store, tmp_path):
    arm, instance, _embedder = store
    namespace = _namespace()
    await _create(namespace, "Transformers use attention.", citations=[PAPER, DOCS])
    first, _ = await _export(instance, tmp_path, "first", namespace=namespace)
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, first, owner_id="bob", namespace=target)
    assert report["memories_inserted"] == 1, (arm, sorted(report.items()))
    _bundle, concepts = await _export(instance, tmp_path, "second", owner_id="bob", namespace=target)
    assert concepts["Transformers use attention."]["citations"] == [STORED_PAPER, DOCS]


@pytest.mark.asyncio
async def test_citations_written_by_another_producer_are_preserved(store, tmp_path):
    _arm, instance, _embedder = store
    long_title = {**STORED_PAPER, "title": "T" * 1500}
    concept = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": f"urn:mif:{uuid.uuid4()}",
        "conceptType": "semantic",
        "content": "Authored elsewhere.",
        "created": "2026-03-01T00:00:00+00:00",
        "citations": [DOCS, long_title],
    }
    assert mif.validate_concept(concept) == []
    source = tmp_path / "source"
    source.mkdir()
    (source / "concept.md").write_text(mif.concept_to_markdown(concept), encoding="utf-8")
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, source, owner_id="alice", namespace=target)
    assert report["memories_inserted"] == 1, sorted(report.items())
    _bundle, concepts = await _export(instance, tmp_path, "out", namespace=target)
    assert concepts["Authored elsewhere."]["citations"] == [DOCS, long_title]


# ── compression ─────────────────────────────────────────────────────────────


async def _compress(instance, memory_id: str, text: str, when: datetime) -> None:
    async with instance.transactional() as tx:
        await instance.compression.insert_compressed_variant(
            tx,
            memory_id=memory_id,
            owner_id="alice",
            winner_candidate_id=None,
            engine_id="engine",
            engine_version="1",
            compressed_content=text,
            compressed_tokens=3,
            compression_ratio=0.5,
            quality_score=0.9,
            composite_score=0.8,
            scoring_profile="balanced",
            judge_model="judge",
            selected_at=when,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_a_compressed_memory_exports_its_summary_and_time(store, tmp_path, mode):
    arm, instance, _embedder = store
    namespace = _namespace()
    when = datetime(2026, 1, 24, 10, 0, 0, tzinfo=timezone.utc)
    short = await _create(namespace, "The user prefers dark mode in every editor and terminal they use.")
    long = await _create(namespace, "A long record that was compressed into a long text.")
    await _create(namespace, "Never compressed.")
    await _compress(instance, short, "User prefers dark mode.", when)
    await _compress(instance, long, "word " * 200, when)
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace, mode=mode)

    compressed = concepts["The user prefers dark mode in every editor and terminal they use."]
    assert compressed["summary"] == "User prefers dark mode.", arm
    assert datetime.fromisoformat(compressed["compressedAt"].replace("Z", "+00:00")) == when
    assert compressed["content"].startswith("The user prefers dark mode in every editor")
    too_long = concepts["A long record that was compressed into a long text."]
    assert "summary" not in too_long, "a text over the summary limit is not cut to fit"
    assert too_long["compressedAt"]
    plain = concepts["Never compressed."]
    assert "summary" not in plain and "compressedAt" not in plain


@pytest.mark.asyncio
async def test_compression_survives_import_and_a_second_export(store, tmp_path):
    arm, instance, _embedder = store
    namespace = _namespace()
    when = datetime(2026, 1, 24, 10, 0, 0, tzinfo=timezone.utc)
    memory_id = await _create(namespace, "The user prefers dark mode in every editor and terminal they use.")
    await _compress(instance, memory_id, "User prefers dark mode.", when)
    first, _ = await _export(instance, tmp_path, "first", namespace=namespace)
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, first, owner_id="bob", namespace=target)
    assert report["memories_inserted"] == 1 and report["compressed_variants_inserted"] == 1, (arm, report)
    _bundle, concepts = await _export(instance, tmp_path, "second", owner_id="bob", namespace=target)
    (concept,) = concepts.values()
    assert concept["summary"] == "User prefers dark mode."
    assert datetime.fromisoformat(concept["compressedAt"].replace("Z", "+00:00")) == when


# ── extensions ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_extensions_are_namespaced_declared_and_preserved(store, tmp_path):
    _arm, instance, _embedder = store
    namespace = _namespace()
    await _create(namespace, "The dashboard uses React.")
    bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace)
    own = concepts["The dashboard uses React."]["extensions"]
    assert own and all(key.startswith("mnemos:") for key in own)
    config = yaml.safe_load((bundle / charon.CONFIG_PATH).read_text(encoding="utf-8"))
    assert "mnemos" in config["extensions"]

    foreign = {
        "@context": mif.MIF_CONTEXT_URI,
        "@type": "Concept",
        "@id": f"urn:mif:{uuid.uuid4()}",
        "conceptType": "semantic",
        "content": "Carries another tool's extension.",
        "created": "2026-03-01T00:00:00+00:00",
        "extensions": {"subcog": {"hash": "abc123", "nested": {"flag": True, "items": [1, 2]}}},
    }
    assert mif.validate_concept(foreign) == []
    source = tmp_path / "source"
    source.mkdir()
    (source / "concept.md").write_text(mif.concept_to_markdown(foreign), encoding="utf-8")
    target = _namespace()
    report = await charon.import_bundle_to_backend(instance, source, owner_id="alice", namespace=target)
    assert report["memories_inserted"] == 1, sorted(report.items())
    _bundle, again = await _export(instance, tmp_path, "out", namespace=target)
    assert again["Carries another tool's extension."]["extensions"]["subcog"] == foreign["extensions"]["subcog"]


# ── every item at once, through the official checks ─────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["shareable", "full"])
async def test_one_concept_carries_every_level3_item(store, tmp_path, mode):
    arm, instance, _embedder = store
    namespace = _namespace()
    valid = {"valid_time": {"start": "2026-01-01T00:00:00+00:00", "end": "2026-12-31T00:00:00+00:00"}}
    memory_id = await _create(
        namespace,
        "Transformers use attention in every layer of the encoder and the decoder.",
        metadata=valid,
        citations=[PAPER, DOCS],
        source_agent="planner-agent",
    )
    await _compress(instance, memory_id, "Transformers use attention.", datetime(2026, 2, 1, tzinfo=timezone.utc))
    _bundle, concepts = await _export(instance, tmp_path, "bundle", namespace=namespace, mode=mode)
    (concept,) = concepts.values()
    assert {"validFrom", "validUntil", "recordedAt", "decay"} <= set(concept["temporal"]), arm
    assert concept["temporal"]["decay"]["model"] in {"exponential", "none"}
    assert concept["embedding"]["model"] == "test-embedder-v2"
    assert concept["citations"] == [STORED_PAPER, DOCS]
    assert concept["summary"] == "Transformers use attention." and concept["compressedAt"]
    assert mif.DECAY_KEY in concept["extensions"] and mif.VALID_TIME_KEY in concept["extensions"]
    if mode == "full":
        assert concept["provenance"]["wasAttributedTo"] == "urn:mif:agent:planner-agent"
