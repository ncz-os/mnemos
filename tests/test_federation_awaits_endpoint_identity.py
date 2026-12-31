"""Vector exchange waits until an endpoint has stated which model answers under a configured name."""

from __future__ import annotations

import pytest

from mnemos.core import config
from mnemos.domain import federation
from mnemos.runtime import embedder


@pytest.fixture
def unanswered_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "embed_uses_http", lambda: True)
    monkeypatch.setattr(embedder, "producer_identity", lambda: None)


@pytest.mark.parametrize(
    ("model", "waits"),
    [
        ("fleet-2", True),
        ("encoder_2", True),
        ("encoder-768", True),
        ("encoder_768", True),
        ("team/encoder_1024", True),
        ("encoder-v2_768", True),
        ("encoder-v2-768", True),
        ("encoder_768@2", False),
        ("encoder_v2", True),
        ("encoder-version-2", True),
        ("encoder", True),
        ("encoder-v2", True),
        ("encoder@2", False),
        ("bge-m3", True),
        ("bge-m3:v2", True),
        ("nomic-embed-text-v1.5", True),
    ],
)
def test_endpoint_waits_while_the_answer_can_complete_its_name(unanswered_endpoint, model, waits):
    assert federation._awaits_producer(model) is waits


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("model", "answer", "width"),
    [
        ("encoder_768", "encoder_768@2", 768),
        ("fleet-2", "fleet-2@2", 768),
        ("encoder-v2", "encoder-v2@3", 768),
        ("encoder-v2", "team/encoder-v2", 768),
        ("bge-m3", "bge-m3:v2", 1024),
    ],
)
async def test_federation_waits_for_a_claim_or_response(unanswered_endpoint, monkeypatch, model, answer, width):
    from types import SimpleNamespace

    from mnemos.core.embedding_identity import VectorIdentity
    from mnemos.persistence import stored_width
    from mnemos.persistence.embedding_models import EmbeddingModelMixin

    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", model)
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(width))
    monkeypatch.setattr(config, "get_settings", lambda: SimpleNamespace(database=SimpleNamespace(embedding_dim=width)))
    monkeypatch.setattr(embedder, "producer_unresolved", lambda: False)
    backend = SimpleNamespace(memories=EmbeddingModelMixin())
    recorded = ()

    async def spaces(backend):
        return recorded

    monkeypatch.setattr(stored_width, "store_spaces", spaces)
    local = await federation._store_fingerprint(backend)
    assert local == {"embed_model": None, "embed_dim": width}
    assert federation.fingerprint_refusal(local, {"embed_model": model, "embed_dim": width})
    recorded = (answer,)
    assert (await federation._store_fingerprint(backend))["embed_model"] == answer
    recorded = ()
    monkeypatch.setattr(embedder, "producer_identity", lambda: VectorIdentity(answer))
    assert (await federation._store_fingerprint(backend))["embed_model"] == answer
    recorded = (model,)
    assert (await federation._store_fingerprint(backend))["embed_model"] is None
