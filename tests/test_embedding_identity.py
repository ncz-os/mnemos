"""Which model produced a stored vector: the record, the embedder tags and the export.

The model of a vector is recorded only when the embedder that produced it
says so, and it is exported only while the record still describes the
vector the row holds. Rows without a record export their dimensions alone.
"""

from __future__ import annotations

import json
import math
import random

import pytest

from mnemos.core.embedding_identity import (
    names_other_space,
    EmbeddedVector,
    VectorIdentity,
    check_matches,
    identity_record,
    record_vector_model,
    tag_vector,
    vector_check,
    vector_identity,
    vector_is_normalized,
    verified_identity,
)
from mnemos.portability import mif
from mnemos.runtime import embedder as embedder_module
from mnemos.runtime.embedder import InProcessEmbedder, _HttpBackend, _LlamaCppBackend, backend_vector_identity

IDENTITY = VectorIdentity("bge-m3", "1.5")


@pytest.mark.parametrize(
    "model", ["e5-base-v2", "e5-base:v2", "intfloat/e5-base:v2", "intfloat/e5-base-v2:Q8_0", "/models/e5-base-v2.gguf"]
)
def test_fixed_width_follows_the_model_reference(model):
    from mnemos.core.embedding_identity import can_have_width, known_width, vector_space, width_only_from_name

    assert vector_space(model) == "e5-base-v2"
    assert known_width(model) == 768
    assert not width_only_from_name(model)
    assert can_have_width(model, 768)
    assert not can_have_width(model, 384)
    assert not can_have_width(model, 1024)


@pytest.mark.parametrize(
    ("model", "shortenable"),
    [("nomic-embed-text:v1", False), ("nomic-embed-text:v1.5", True), ("nomic-embed-text@1", False)],
)
def test_shortening_follows_the_resolved_model_version(model, shortenable):
    from mnemos.core.embedding_identity import can_have_width, known_width

    assert known_width(model) == 768
    assert can_have_width(model, 512) is shortenable


def _unit(dim: int, seed: int = 7) -> list[float]:
    rng = random.Random(seed)
    values = [rng.uniform(-1, 1) for _ in range(dim)]
    norm = math.sqrt(sum(value * value for value in values))
    return [value / norm for value in values]


# ── the record ───────────────────────────────────────────────────────────────


def test_a_tagged_vector_is_a_plain_list_to_its_callers():
    vector = tag_vector([0.6, 0.8, 0.0], IDENTITY)
    assert isinstance(vector, list) and vector == [0.6, 0.8, 0.0]
    assert json.dumps(vector) == "[0.6, 0.8, 0.0]"
    assert vector_identity(vector) == IDENTITY
    assert vector_identity([0.6, 0.8, 0.0]) is None
    assert tag_vector([], IDENTITY) == [] and tag_vector([1.0], None) == [1.0]


def test_the_record_names_the_model_and_measures_the_vector():
    vector = EmbeddedVector(_unit(1024), IDENTITY)
    record = identity_record(vector)
    assert record["model"] == "bge-m3" and record["model_version"] == "1.5"
    assert record["normalized"] is True
    assert record["check"].startswith("1024:")
    scaled = EmbeddedVector([value * 3 for value in vector], VectorIdentity("raw-model"))
    assert identity_record(scaled)["normalized"] is False
    assert identity_record(scaled)["model_version"] is None


def test_no_record_without_a_known_producer():
    assert identity_record(_unit(8)) is None
    assert identity_record([]) is None
    for name in ("", "   ", "x" * 300, "bad\nname"):
        assert identity_record(_unit(8), VectorIdentity(name)) is None


def test_the_record_holds_for_the_vector_as_engines_store_it():
    vector = _unit(1024)
    record = identity_record(vector, IDENTITY)
    seven_decimals = [float(f"{value:.7f}") for value in vector]
    import struct

    as_float32 = [struct.unpack("<f", struct.pack("<f", value))[0] for value in vector]
    assert verified_identity(record, seven_decimals) == {
        "model": "bge-m3",
        "model_version": "1.5",
        "normalized": True,
    }
    assert verified_identity(record, as_float32)["model"] == "bge-m3"
    assert vector_is_normalized(seven_decimals) and vector_is_normalized(as_float32)


def test_the_record_does_not_describe_another_vector():
    vector = _unit(1024)
    record = identity_record(vector, IDENTITY)
    assert verified_identity(record, _unit(1024, seed=8)) is None
    assert verified_identity(record, vector[:768]) is None
    assert verified_identity(record, None) is None and verified_identity(record, []) is None
    assert verified_identity(None, vector) is None
    assert verified_identity({**record, "check": "garbage"}, vector) is None
    assert verified_identity({**record, "model": None}, vector) is None
    moved = list(vector)
    moved[0] += 0.001
    assert not check_matches(vector_check(vector), moved)


def test_short_vectors_are_checked_whole():
    vector = [0.6, 0.8, 0.0]
    assert vector_check(vector) == "3:0.600000,0.800000,0.000000"
    assert check_matches(vector_check(vector), [0.6, 0.8, 0.0])
    assert not check_matches(vector_check(vector), [0.8, 0.6, 0.0])


@pytest.mark.asyncio
async def test_recording_is_skipped_without_a_repository_method_or_a_vector():
    class _Bare:
        pass

    class _Repo:
        def __init__(self):
            self.calls = []

        async def record_embedding_model(self, tx, memory_id, record):
            self.calls.append((memory_id, record))
            return record is not None

    assert await record_vector_model(_Bare(), None, "mem_1", tag_vector([0.6, 0.8], IDENTITY)) is False
    repo = _Repo()
    assert await record_vector_model(repo, None, "mem_1", None) is False
    assert await record_vector_model(repo, None, "mem_1", []) is False
    assert repo.calls == []
    assert await record_vector_model(repo, None, "mem_1", tag_vector([0.6, 0.8], IDENTITY)) is True
    # A vector of unknown origin removes the earlier record rather than keeping it.
    assert await record_vector_model(repo, None, "mem_1", [0.8, 0.6]) is False
    assert repo.calls[0][1]["model"] == "bge-m3" and repo.calls[1] == ("mem_1", None)


# ── the embedder ─────────────────────────────────────────────────────────────


def test_each_backend_names_its_own_model():
    http = _HttpBackend(url="http://127.0.0.1:1/v1/embeddings", model="bge-m3", timeout=1.0, max_chars=100)
    assert backend_vector_identity(http) == VectorIdentity("bge-m3")
    local = _LlamaCppBackend(
        model_path="/opt/models/nomic-embed-text-v1.5.Q8_0.gguf", n_ctx=8, n_threads=1, n_gpu_layers=0, max_chars=10
    )
    assert backend_vector_identity(local) == VectorIdentity("nomic-embed-text-v1.5.Q8_0.gguf")

    class _Loaded:
        metadata = {"general.version": "v1.5"}

    local._llm = _Loaded()
    assert backend_vector_identity(local).model_version == "v1.5"
    assert backend_vector_identity(object()) is None


@pytest.mark.asyncio
async def test_a_vector_carries_the_model_of_the_backend_that_produced_it(monkeypatch, tmp_path):
    """Primary HTTP, then the in-process fallback: two files of one model, told apart per vector."""
    monkeypatch.setattr(embedder_module, "is_replica", lambda: False)
    # A store opened earlier in this process leaves its width configured.
    monkeypatch.setattr(embedder_module, "database_width", lambda: None)
    gguf = tmp_path / "remote-model-Q8_0.gguf"
    gguf.write_bytes(b"x")
    embedder = InProcessEmbedder(
        backend="http", http_url="http://127.0.0.1:1/v1/embeddings", http_model="remote-model", model_path=str(gguf)
    )
    embedder._build_backend()
    answers = {"primary": [0.6, 0.8, 0.0]}

    async def _primary(text):
        return list(answers["primary"])

    async def _primary_batch(texts):
        return [list(answers["primary"]) if "fail" not in text else [] for text in texts]

    async def _loaded():
        return None

    monkeypatch.setattr(embedder._backend, "embed_async", _primary)
    monkeypatch.setattr(embedder._backend, "embed_batch_async", _primary_batch)
    monkeypatch.setattr(embedder, "_ensure_loaded", _loaded)
    monkeypatch.setattr(embedder._http_fallback, "_embed_sync", lambda text: [0.0, 1.0, 0.0])
    monkeypatch.setattr(embedder._http_fallback, "_load_sync", lambda: None)
    embedder._http_fallback._llm = object()

    vector = await embedder.embed("hello")
    assert vector == [0.6, 0.8, 0.0] and vector_identity(vector) == VectorIdentity("remote-model")

    batch = await embedder.embed_batch(["ok", "please fail", "ok too"])
    assert [vector_identity(item).model for item in batch] == [
        "remote-model",
        "remote-model-Q8_0.gguf",
        "remote-model",
    ]

    answers["primary"] = []
    fallback = await embedder.embed("hello")
    assert fallback == [0.0, 1.0, 0.0] and vector_identity(fallback) == VectorIdentity("remote-model-Q8_0.gguf")


# ── export ───────────────────────────────────────────────────────────────────


def _memory(vector):
    return {
        "id": "mem_vec",
        "content": "Transformers use attention.",
        "category": "facts",
        "namespace": "team",
        "created": "2026-01-01T00:00:00+00:00",
        "embedding": vector,
    }


def test_export_names_the_model_only_from_a_verified_record():
    vector = _unit(16)
    known = verified_identity(identity_record(vector, IDENTITY), vector)
    concept = mif.export_concept(_memory(vector), context={"embedding_identity": known})
    assert concept["embedding"] == {
        "@type": "EmbeddingReference",
        "model": "bge-m3",
        "modelVersion": "1.5",
        "dimensions": 16,
        "normalized": True,
    }
    assert mif.validate_concept(concept) == []
    assert "sourceText" not in concept["embedding"] and "vectorUri" not in concept["embedding"]


def test_a_row_without_a_record_exports_its_dimensions_alone():
    concept = mif.export_concept(_memory(_unit(16)), context={"embedding_identity": None})
    assert concept["embedding"] == {"@type": "EmbeddingReference", "dimensions": 16}
    assert mif.validate_concept(concept) == []
    assert "embedding" not in mif.export_concept(_memory(None))


def test_the_exported_reference_is_derived_and_not_kept_as_authored_content():
    vector = _unit(16)
    known = verified_identity(identity_record(vector, IDENTITY), vector)
    concept = mif.export_concept(_memory(vector), context={"embedding_identity": known})
    memory = mif.concept_to_memory(mif.markdown_to_concept(mif.concept_to_markdown(concept)))
    assert "embedding_model" not in memory
    assert "embedding" not in ((memory.get("metadata") or {}).get(mif.ENVELOPE_KEY) or {})


@pytest.mark.parametrize(
    ("answered", "configured", "other"),
    [
        ("served:v1", "acme-embed", True),
        ("served:v2", "acme-embed", True),
        ("served", "acme-embed", False),
        ("team-b/encoder", "team-a/encoder-v2", True),
        ("team-a/encoder", "team-a/encoder-v2", False),
    ],
)
def test_alias_answer_keeps_its_stated_tag_and_publisher(answered: str, configured: str, other: bool) -> None:
    assert names_other_space(answered, configured) is other
