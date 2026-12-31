"""One check of model identity and width on every path that starts a store or writes a vector to it."""

from __future__ import annotations

import array
import asyncio
import base64
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from mnemos.core import config, lifecycle
from mnemos.core.embedding_identity import (
    ATTRIBUTION_STATED,
    ProducerCheck,
    VectorIdentity,
    checked_vector,
    content_revision,
    names_other_space,
    same_space,
    tag_vector,
    vector_identity,
    vector_space,
)
from mnemos.core.embedding_presets import BGE_M3, NOMIC
from mnemos.domain import federation
from mnemos.domain.embedding_attribution import reembed_store, release_vectors
from mnemos.domain.embedding_backfill import backfill_embeddings
from mnemos.domain.federation.local_embed import embed_pending_once
from mnemos.persistence.stored_width import StoredVectorsError, read_stored_vectors
from mnemos.runtime import embedder as embedder_module
from mnemos.runtime.embedder import InProcessEmbedder, _HttpBackend
from tests.test_conditional_embedding_mutations_live import _insert, backend_case  # noqa: F401
from tests.test_embedding_model_choice import _embedder, _model_in_use, _open, _store_of, plain  # noqa: F401
from tests.test_vector_space_cross_backend import BGE, _clear, _defaults, _vector, store  # noqa: F401

pytestmark = pytest.mark.asyncio


# ── names ────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("left", "right", "same"),
    [
        ("registry.test/team-a/embed", "registry.test/team-b/embed", False),
        ("registry.test/team-a/embed", "other.test/team-a/embed", False),
        ("team-a/embed.gguf", "team-b/embed.gguf", False),
        ("/models/a/embed.gguf", "/data/embed.gguf", True),
        ("https://huggingface.co/BAAI/bge-m3", "bge-m3", True),
        ("bge-m3@1", "bge-m3@2", False),
        ("bge-m3@1", "bge-m3", False),
        ("nomic-embed-text-v1.5", "nomic-embed-text@1.5", True),
    ],
)
async def test_names_keep_their_namespace_and_revision(left, right, same):
    assert same_space(left, right) is same


@pytest.mark.parametrize(
    ("answered", "configured", "other"),
    [
        ("acme-embed@2", "acme-embed@1", True),
        ("other/acme-embed", "acme/acme-embed", True),
        ("acme-embed-v2", "acme-embed-v1", True),
        ("gpustack/bge-m3-GGUF:Q8_0", "bge-m3", False),
        ("acme-embed@2", "acme-embed", False),
        ("house-alias", "acme-embed", False),
    ],
)
async def test_an_answer_that_states_another_model_is_refused(answered, configured, other):
    assert names_other_space(answered, configured) is other


async def test_the_endpoints_of_one_embedder_are_held_to_one_version():
    check = ProducerCheck("nomic-embed-text")
    first = check.check("nomic-embed-text-v1.5")
    check.settle("nomic-embed-text-v1.5", first, 768)
    assert (first.model, check.identity.model, check.width) == ("nomic-embed-text-v1.5",) * 2 + (768,)
    with pytest.raises(ValueError):
        check.check("nomic-embed-text-v1")
    with pytest.raises(ValueError):  # it does not say which version it is
        check.check("nomic-embed-text")


@pytest.mark.parametrize(
    "value", [[], [1.0, float("nan")], [float("inf")], [1e39], [True, 1.0], ["1"], "1,2", None, {}]
)
async def test_only_finite_numbers_are_a_vector(value):
    with pytest.raises(ValueError):
        checked_vector(value)


# ── the embedder ─────────────────────────────────────────────────────────────


def _endpoint(answers):
    """An HTTP client whose endpoints answer by host: ``{host: (model, vector)}``."""
    calls = []

    def _handle(request):
        calls.append(request.url.host)
        model, vector = answers[request.url.host]
        texts = json.loads(request.content)["input"]
        count = 1 if isinstance(texts, str) else len(texts)
        body = json.dumps({"model": model, "data": [{"index": i, "embedding": vector} for i in range(count)]})
        return httpx.Response(200, content=body)

    return calls, httpx.MockTransport(_handle)


@pytest.fixture
def served(monkeypatch, tmp_path):
    """Build an embedder whose primary is ``a`` and whose remote fallback is ``b``."""

    def _build(answers, model="acme-embed", width=None):
        calls, transport = _endpoint(answers)
        monkeypatch.setattr(
            "mnemos.core.safe_http.make_provider_client", lambda **_: httpx.AsyncClient(transport=transport)
        )
        monkeypatch.delenv("MNEMOS_EMBEDDING_DIM", raising=False)
        monkeypatch.delenv("PG_EMBEDDING_DIM", raising=False)
        config.set_store_embedding_dim(width)
        return calls, InProcessEmbedder(
            backend="http",
            http_url="http://a/v1/embeddings",
            http_url_fallback="http://b/v1/embeddings",
            http_model=model,
            model_path=str(tmp_path / "none.gguf"),
        )

    yield _build
    config.set_store_embedding_dim(None)


@pytest.mark.parametrize("bad", [[1.0, None], [1.0, "2"], [1.0, float("nan")], [1.0, 1e39], []])
@pytest.mark.parametrize("batch", [False, True])
async def test_an_unusable_answer_goes_to_the_next_endpoint(served, bad, batch):
    calls, embedder = served({"a": ("acme-embed", bad), "b": ("acme-embed", [1.0, 2.0])})
    vector = (await embedder.embed_batch(["text"]))[0] if batch else await embedder.embed("text")
    assert (list(vector), calls) == ([1.0, 2.0], ["a", "b"])
    assert (embedder._backend._embed_dim, embedder._backend._consecutive_failures) == (None, 1)


_LONG = "m" * 256


@pytest.mark.parametrize(("model", "vector"), [(_LONG, [1.0, 2.0]), ("acme-embed", [1e30] * 8)])
@pytest.mark.parametrize("batch", [False, True])
async def test_a_vector_whose_model_record_cannot_be_stored_is_not_used(served, model, vector, batch):
    _, embedder = served({"a": (model, vector), "b": (model, vector)}, model=model)
    assert (await embedder.embed_batch(["text"]) if batch else [await embedder.embed("text")]) == [[]]


async def test_a_model_version_is_recorded_whole_or_not_at_all():
    from mnemos.core.embedding_identity import identity_record

    assert identity_record([1.0], VectorIdentity("acme-embed", "2"))["vector_space"] == "acme-embed@2"
    assert identity_record([1.0], VectorIdentity("acme-embed", "2" * 129)) is None


async def test_every_endpoint_is_held_to_the_width_of_the_store(served):
    calls, embedder = served({"a": ("acme-embed", [1.0] * 3), "b": ("acme-embed", [1.0] * 3)}, width=2)
    assert await embedder.embed("text") == [] and calls == ["a", "b"]
    assert [b._consecutive_failures for b in (embedder._backend, *embedder._http_fallback_remotes)] == [1, 1]


@pytest.mark.parametrize("batch", [False, True])
async def test_primary_and_remote_fallback_require_the_configured_alias(served, batch):
    vector = [1.0] * 1024
    calls, embedder = served({"a": ("bge-m3", vector), "b": ("gte-large", vector)}, model="search", width=1024)
    result = await embedder.embed_batch(["text"]) if batch else [await embedder.embed("text")]
    assert result == [[]] and calls == ["a", "b"]
    assert not embedder._backend.producer.settled


async def test_the_first_answer_must_match_its_stated_width():
    endpoint = _HttpBackend("http://a", "encoder-v2", 1.0, 100)
    with pytest.raises(ValueError, match="768"):
        endpoint._accepted({"model": "encoder-v2_768"}, [[1.0] * 512])
    assert not endpoint.producer.settled
    endpoint._accepted({"model": "encoder-v2-768"}, [[1.0] * 768])
    assert endpoint.producer.width == 768


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("version", ["nomic-embed-text:v1", "nomic-embed-text-v1", "nomic-embed-text@1"])
async def test_endpoint_refinement_checks_shortening_before_settling(served, batch, version):
    vector = [1.0] * 512
    calls, embedder = served(
        {"a": (version, vector), "b": ("nomic-embed-text:v1.5", vector)}, model="nomic-embed-text", width=512
    )
    result = (await embedder.embed_batch(["text"]))[0] if batch else await embedder.embed("text")
    assert calls == ["a", "b"]
    assert vector_space(result.identity.model) == "nomic-embed-text-v1.5"


@pytest.mark.parametrize("width", [None, 1024])
async def test_endpoint_refinement_can_establish_a_fixed_width(width):
    endpoint = _HttpBackend("http://a", "e5-base", 1.0, 100, expected_width=width)
    with pytest.raises(ValueError, match="1024 dimensions"):
        endpoint._accepted({"model": "e5-base:v2"}, [[1.0] * 1024])
    assert not endpoint.producer.settled
    if width is None:
        endpoint._accepted({"model": "e5-base:v2"}, [[1.0] * 768])
        assert endpoint.producer.width == 768


async def test_reopening_checks_the_recorded_version_of_an_endpoint_alias(plain):  # noqa: F811
    from mnemos.persistence.stored_width import StoredVectors

    plain.setenv("MNEMOS_EMBED_BACKEND", "http")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text")

    async def stored(_settings):
        return StoredVectors(width=512, claim="nomic-embed-text-v1")

    plain.setattr(lifecycle, "_stored_vectors", stored)
    with pytest.raises(StoredVectorsError, match="nomic-embed-text-v1.*512"):
        await lifecycle.settle_embedding_store(config.get_settings())


@pytest.mark.parametrize("batch", [False, True])
async def test_another_workers_first_write_decides_between_endpoints(monkeypatch, served, batch):
    claim = ()

    async def read_claim():
        return claim

    monkeypatch.setattr(config, "_store_claim_reader", read_claim)
    answers = {"a": ("encoder@1", [1.0, 0.0]), "b": ("encoder@2", [0.0, 1.0])}
    calls, worker = served(answers, model="encoder", width=2)
    assert (await worker.embed("query")).identity.model == "encoder@1"
    claim = ("encoder@2",)
    result = (await worker.embed_batch(["text"]))[0] if batch else await worker.embed("text")
    assert calls == ["a", "a", "b"]
    assert result.identity.model == "encoder@2"
    assert worker.vector_space == "encoder@2"


@pytest.mark.parametrize(
    "response",
    [
        {"data": [{"index": 1, "embedding": [1.0]}]},
        {"data": [{"embedding": [1.0]}, {"embedding": [2.0]}]},
        {"data": [{"embedding": [1.0]}], "model": ["encoder"]},
    ],
)
async def test_single_answer_requires_one_matching_result(response):
    endpoint = _HttpBackend("http://a", "encoder", 1.0, 100)
    transport = httpx.MockTransport(lambda request: httpx.Response(200, json=response))
    async with httpx.AsyncClient(transport=transport) as client:
        endpoint._client = client
        assert await endpoint.embed_async("text") == []
        assert not endpoint.producer.settled


async def test_a_vector_carries_the_version_its_endpoint_states(served):
    _, embedder = served({"a": ("acme-embed@2", [1.0, 2.0]), "b": ("acme-embed@3", [1.0, 2.0])})
    vector = await embedder.embed("text")
    assert vector_space(vector_identity(vector).model) == embedder.vector_space == "acme-embed@2"
    embedder._backend.url = ""
    embedder._backend._disabled_logged = True
    assert await embedder.embed("text") == []


async def test_the_embedder_keeps_to_the_space_of_the_opened_store(served, monkeypatch):
    _, embedder = served({"a": ("acme-embed@2", [1.0, 2.0]), "b": ("acme-embed@1", [3.0, 4.0])})
    config.set_store_embedding_dim(2, "acme-embed@1")
    embedder = InProcessEmbedder(
        backend="http",
        http_url="http://a/v1/embeddings",
        http_url_fallback="http://b/v1/embeddings",
        http_model="acme-embed",
        model_path=embedder.model_path,
    )
    assert vector_identity(await embedder.embed("text") or None) in (None, VectorIdentity("acme-embed@1"))


# ── configuration ────────────────────────────────────────────────────────────


async def test_the_config_file_sets_the_embedding_model(plain, tmp_path):  # noqa: F811
    path = tmp_path / "config.toml"
    path.write_text(
        '[providers]\nembed_model = "nomic-embed-text-v1.5"\nembed_model_autofetch = false\n'
        f'embed_model_dir = "{tmp_path}/own"\n'
    )
    plain.setenv("MNEMOS_CONFIG_PATH", str(path))
    plain.delenv("MNEMOS_EMBED_MODEL_DIR")
    plain.delenv("MNEMOS_EMBED_MODEL_AUTOFETCH")
    config.reload_settings()
    assert config.get_settings().database.embedding_dim == NOMIC.width
    assert config.embed_model_path_env() == str(tmp_path / "own" / NOMIC.filename)
    assert config.embed_model_autofetch_env() is False
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    config.reload_settings()
    assert (config.embed_model_choice_env(), config.get_settings().providers.embed_model) == ("bge-m3", "bge-m3")


@pytest.mark.parametrize(
    ("env", "problem"),
    [
        ({"MNEMOS_EMBED_MODEL_PATH": f"/m/{BGE_M3.filename}", "MNEMOS_EMBEDDING_DIM": "768"}, "1024"),
        ({"MNEMOS_EMBED_BACKEND": "http", "MNEMOS_EMBED_HTTP_MODEL": "bge-m3", "MNEMOS_EMBEDDING_DIM": "768"}, "1024"),
        (
            {
                "MNEMOS_EMBED_BACKEND": "http",
                "MNEMOS_EMBED_HTTP_MODEL": "text-embedding-3-small",
                "MNEMOS_EMBEDDING_DIM": "512",
            },
            None,
        ),
        ({"MNEMOS_EMBED_SPACE_MODEL": "bge-m3", "MNEMOS_EMBED_MODEL": "nomic-embed-text-v1.5"}, "never be used"),
        # The HTTP settings are not in use under ``auto``.
        ({"MNEMOS_EMBED_HTTP_MODEL": "nomic-embed-text-v1.5", "MNEMOS_EMBED_MODEL": "bge-m3"}, None),
        ({"MNEMOS_EMBED_HTTP_MODEL": "nomic-embed-text-v1.5"}, None),
    ],
)
async def test_settings_are_compared_before_a_store_is_opened(plain, tmp_path, env, problem):  # noqa: F811
    for name, value in env.items():
        plain.setenv(name, value)
    if problem is None:
        assert config.embed_model_choice_error() is None
        return
    with pytest.raises(RuntimeError, match=problem):
        await _open()
    assert not (tmp_path / "mnemos.db").exists()


async def test_settings_of_an_unused_endpoint_name_nothing(plain):  # noqa: F811
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text-v1.5")
    assert _model_in_use() == BGE_M3.filename
    assert config.embed_http_model_override() == ""
    assert federation._local_embedding_fingerprint()["embed_model"] is None
    assert embedder_module._select_backend("auto")[0] == config.embed_backend_selected()[0] == "llamacpp"


# ── opening a store ──────────────────────────────────────────────────────────


async def test_endpoint_width_is_used_when_the_pin_has_no_width(plain):  # noqa: F811
    plain.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    plain.setenv("MNEMOS_EMBED_HTTP_URL", "http://embed.example/v1/embeddings")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "e5-base-v2")
    plain.setenv("MNEMOS_EMBED_SPACE_MODEL", "e5-base")
    settled = await lifecycle.settle_embedding_store(config.get_settings())
    assert settled.database.embedding_dim == config.database_width() == 768


async def test_startup_validates_the_effective_width_for_a_new_store(plain):  # noqa: F811
    plain.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    plain.setenv("MNEMOS_EMBED_HTTP_URL", "http://embed.example/v1/embeddings")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder-v2_768")
    plain.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder-1024")
    with pytest.raises(StoredVectorsError, match="configured width is 1024"):
        await lifecycle.settle_embedding_store(config.get_settings())


async def _open_as_it_is():
    token = lifecycle._provision_schema.set(False)
    try:
        return await lifecycle._build_backend(config.get_settings())
    finally:
        lifecycle._provision_schema.reset(token)


async def _recorded_store(plain, model, width):  # noqa: F811
    await _store_of(width)
    config.set_store_embedding_dim(width)
    _, backend = await lifecycle._build_backend(config.get_settings())
    async with backend.transactional() as tx:
        await backend.memories.clear_memory_embedding(tx, "old_0")
        assert await backend.memories.fill_pending_embedding(
            tx, "old_0", tag_vector(_vector(width, 0.5), VectorIdentity(model)), revision=content_revision("text")
        )
    await backend.close()
    config.set_store_embedding_dim(None)


@pytest.mark.parametrize("engine", ["sqlite", "oracle", "db2", "postgres", "mysql", "mariadb"])
async def test_configured_width_on_a_store_without_vectors(plain, engine):  # noqa: F811
    from mnemos.persistence.stored_width import StoredVectors

    async def empty_store(settings):
        return StoredVectors(width=768)

    plain.setenv("MNEMOS_EMBEDDING_DIM", "1024")
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    plain.setattr(lifecycle, "_select_persistence_backend", lambda settings: engine)
    plain.setattr(lifecycle, "_stored_vectors", empty_store)
    if engine in {"sqlite", "oracle", "db2"}:
        with pytest.raises(StoredVectorsError, match="1024 dimensions and this store holds 768"):
            await lifecycle.settle_embedding_store(config.get_settings())
    else:
        settings = await lifecycle.settle_embedding_store(config.get_settings())
        assert settings.database.embedding_dim == 1024
    config.set_store_embedding_dim(None)


async def test_a_store_of_another_model_of_the_default_width_is_refused(plain):  # noqa: F811
    await _recorded_store(plain, "acme-embed", 1024)
    with pytest.raises(RuntimeError, match="acme-embed.*nothing was changed"):
        await _open()
    plain.setenv("MNEMOS_EMBED_BACKEND", "http")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "acme-embed")
    backend = await _open()
    assert config.store_embedding_space() == "acme-embed"
    await backend.close()


async def test_a_recorded_model_is_kept_without_settings(plain):  # noqa: F811
    await _recorded_store(plain, NOMIC.name, 768)
    backend = await _open()
    assert (_model_in_use(), config.store_embedding_space()) == (NOMIC.filename, NOMIC.name)
    await backend.close()


@pytest.mark.parametrize("recorded", [False, True])
async def test_a_read_replica_without_an_endpoint_opens_any_store(plain, recorded):  # noqa: F811
    await (_recorded_store(plain, NOMIC.name, 768) if recorded else _store_of(768))
    plain.setattr("mnemos.core.replica_mode.is_replica", lambda: True)
    assert config.embed_producer_model_env() is None
    settings = await lifecycle.settle_embedding_store(config.get_settings())
    assert settings.database.embedding_dim == 768
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "bge-m3")
    with pytest.raises(RuntimeError, match="nothing was changed"):
        await lifecycle.settle_embedding_store(config.get_settings())


async def test_vectors_of_unknown_origin_need_a_stated_model(plain):  # noqa: F811
    await _store_of(1024)
    with pytest.raises(RuntimeError, match="MNEMOS_EMBED_MODEL=bge-m3"):
        await _open()
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    await (await _open()).close()


@pytest.mark.parametrize("embedding", ["[1.0, 2.0]", "not a vector"])
@pytest.mark.parametrize("table", ["memories", "memory_embeddings"])
async def test_every_stored_vector_is_measured(plain, tmp_path, embedding, table):  # noqa: F811
    """One vector of the right width says nothing about the others."""
    await _store_of(768, memories=3)
    key = "id" if table == "memories" else "memory_id"
    with sqlite3.connect(tmp_path / "mnemos.db") as conn:
        conn.create_function("mnemos_content_sha256", 1, str)
        assert conn.execute(f"UPDATE {table} SET embedding = ? WHERE {key} = 'old_2'", (embedding,)).rowcount == 1  # noqa: S608
    with pytest.raises(StoredVectorsError, match="nothing was changed"):
        await _open()


def _keep_inline_only(path):
    """What a single created memory of an earlier version looks like: no row in the table search reads."""
    with sqlite3.connect(path) as conn:
        conn.execute("DELETE FROM memory_embeddings")
        assert conn.execute("SELECT COUNT(*) FROM memories WHERE embedding IS NOT NULL").fetchone()[0]


async def test_vectors_stored_only_with_the_memory_need_a_stated_model(plain, tmp_path):  # noqa: F811
    await _store_of(1024)
    _keep_inline_only(tmp_path / "mnemos.db")
    with pytest.raises(RuntimeError, match="do not say which model produced them"):
        await _open()
    with sqlite3.connect(tmp_path / "mnemos.db") as conn:
        assert conn.execute("SELECT COUNT(*) FROM memory_embeddings").fetchone()[0] == 0
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    backend = await _open()
    assert (await read_stored_vectors(backend)).populated
    await backend.close()


async def test_the_vector_table_must_have_the_width_of_the_vectors(plain, tmp_path):  # noqa: F811
    pytest.importorskip("sqlite_vec")
    await _recorded_store(plain, "bge-m3", 1024)
    short = json.dumps([1.0] + [0.0] * 767)
    with sqlite3.connect(tmp_path / "mnemos.db") as conn:
        conn.create_function("mnemos_content_sha256", 1, str)
        for table in ("memories", "memory_embeddings"):
            conn.execute(f"UPDATE {table} SET embedding = ?", (short,))  # noqa: S608
    _, backend = await _open_as_it_is()
    try:
        with pytest.raises(StoredVectorsError, match="768-dimensional.*1024 wide"):
            await read_stored_vectors(backend)
    finally:
        await backend.close()


async def test_a_backfill_needs_the_model_of_the_stored_vectors(plain):  # noqa: F811
    await _store_of(1024)
    settings = config.get_settings()
    with pytest.raises(RuntimeError, match="do not say which model produced them"):
        await lifecycle.open_existing_persistence_backend(settings, adds_vectors=True)
    _, backend = await lifecycle.open_existing_persistence_backend(settings)  # to count, or to state the model
    await backend.close()
    plain.setenv("MNEMOS_EMBED_MODEL", "bge-m3")
    _, backend = await lifecycle.open_existing_persistence_backend(config.get_settings(), adds_vectors=True)
    await backend.close()


async def test_only_a_backfill_that_stores_vectors_is_held_to_the_model(monkeypatch):
    from mnemos.cli import main as cli

    opened = []

    async def _open_backend(**options):
        opened.append(options)
        raise RuntimeError("refused")

    monkeypatch.setattr(cli, "_open_cli_persistence_backend", _open_backend)
    for apply in (True, False):
        with pytest.raises(cli.typer.Exit):
            await asyncio.to_thread(cli.run_embedding_backfill, apply=apply, batch_size=1, limit=None)
    assert opened == [{"provision": False, "adds_vectors": apply} for apply in (True, False)]


# ── maintenance ──────────────────────────────────────────────────────────────


async def _pending_row(store, name="pending"):  # noqa: F811
    memory_id = f"vs_{store.tag}_{name}"
    store.ids.append(memory_id)
    await _insert(store.backend, memory_id, "text", store.dim)
    async with store.backend.transactional() as tx:
        await store.backend.memories.clear_memory_embedding(tx, memory_id)
        await store.backend.memories.record_embedding_model(tx, memory_id, None)
    return memory_id


async def test_a_backfill_does_not_mix_models(store):  # noqa: F811
    try:
        await store.add("a", BGE)
        row = await _pending_row(store)
        with pytest.raises(RuntimeError, match="come from bge-m3"):
            await backfill_embeddings(store.backend, apply=True, embed_batch=_embedder(store, "acme-embed"))
        assert row not in await store.records()
        done = await backfill_embeddings(store.backend, apply=True, embed_batch=_embedder(store, "bge-m3"))
        assert done["embedded"] == 1 and (await store.records())[row]["vector_space"] == "bge-m3"
    finally:
        await _clear(store)


async def test_a_vector_without_the_name_of_its_model_is_not_stored(store):  # noqa: F811
    try:
        row = await _pending_row(store)
        vector = _vector(store.dim, 0.5)
        async with store.backend.transactional() as tx:
            pending = await store.backend.memories.count_pending_embeddings(tx)

        async def _untagged(texts):
            return [vector for _ in texts]

        with pytest.raises(RuntimeError, match="does not name the model"):
            await backfill_embeddings(store.backend, apply=True, embed_batch=_untagged)
        revision = content_revision("text")
        with pytest.raises(ValueError, match="must name the model"):
            async with store.backend.transactional() as tx:
                await store.backend.memories.fill_pending_embedding(tx, row, vector, revision=revision)
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.count_pending_embeddings(tx) == pending
            # A peer's vector of an earlier version may arrive without one.
            assert await store.backend.memories.fill_pending_embedding(
                tx, row, vector, revision=revision, attribution=ATTRIBUTION_STATED
            )
    finally:
        await _clear(store)


async def test_a_vector_is_not_kept_when_its_model_cannot_be_recorded(store, monkeypatch):  # noqa: F811
    try:
        row = await _pending_row(store)

        async def _none(*_args, **_kwargs):
            return False

        monkeypatch.setattr("mnemos.persistence.embedding_models.record_vector_model", _none)
        vector = tag_vector(_vector(store.dim, 0.5), BGE)
        with pytest.raises(RuntimeError, match="could not be recorded"):
            async with store.backend.transactional() as tx:
                await store.backend.memories.fill_pending_embedding(tx, row, vector, revision=content_revision("text"))
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.count_pending_embeddings(tx) >= 1
            assert (await store.backend.memories.list_pending_embeddings(tx))[0]["id"] == row
    finally:
        await _clear(store)


async def test_reembed_and_release_use_the_version_the_embedder_states(store):  # noqa: F811
    try:
        old = await store.add("old", VectorIdentity("acme-embed", "1"))
        kept = await store.add("kept", VectorIdentity("acme-embed", "2"))
        with pytest.raises(StoredVectorsError, match="several models"):
            await release_vectors(store.backend, "acme-embed", apply=True)

        async def _embed(texts):
            return [tag_vector(_vector(store.dim, 0.5), VectorIdentity("acme-embed", "2")) for _ in texts]

        with pytest.raises(StoredVectorsError, match="several models"):
            await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=_embed)
        done = await reembed_store(store.backend, "acme-embed@2", apply=True, embed_batch=_embed)
        assert (done["release"]["released"], done["backfill"]["embedded"]) == (1, 1)
        records = await store.records()
        assert {records[row]["vector_space"] for row in (old, kept)} == {"acme-embed@2"}
        again = await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=_embed)
        assert (again["release"]["released"], again["backfill"]["embedded"]) == (0, 0)
    finally:
        await _clear(store)


@pytest.mark.parametrize("value", [float("nan"), None])
async def test_reembed_checks_the_probe(store, value):  # noqa: F811
    class Tagged(list):
        identity = VectorIdentity("acme-embed")

    async def _embed(texts):
        return [Tagged([value] * store.dim) for _ in texts]

    try:
        await store.add("a", BGE)
        before = await store.records()
        with pytest.raises(RuntimeError, match="nothing was changed"):
            await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=_embed)
        assert await store.records() == before
    finally:
        await _clear(store)


@pytest.mark.parametrize(("model", "value"), [(_LONG, 1.0), ("acme-embed", 1e30)])
async def test_reembed_needs_a_model_record_that_can_be_stored(store, model, value):  # noqa: F811
    async def _embed(texts):
        return [tag_vector([value] * store.dim, VectorIdentity(model)) for _ in texts]

    try:
        await store.add("a", BGE)
        before = await store.records()
        with pytest.raises(RuntimeError, match="cannot be stored.*nothing was changed"):
            await reembed_store(store.backend, model, apply=True, embed_batch=_embed)
        assert await store.records() == before
    finally:
        await _clear(store)


async def test_archived_memories_keep_their_vector(store):  # noqa: F811
    try:
        archived = await store.add("archived", BGE)
        live = await store.add("live", BGE)
        await store.execute("UPDATE memories SET archived_at = created WHERE id = ?", archived)
        done = await release_vectors(store.backend, "acme-embed", apply=True)
        assert (done["outside_space"], done["released"]) == (1, 1)
        assert set(await store.records()) == {archived} and live not in await store.records()
    finally:
        await _clear(store)


async def test_records_of_an_earlier_version_are_completed_before_a_release(store):  # noqa: F811
    try:
        row = await store.add("a", BGE)
        await store.execute("UPDATE memory_embedding_models SET vector_space = NULL WHERE memory_id = ?", row)
        assert (await read_stored_vectors(store.backend)).spaces == ("bge-m3",)
        assert (await release_vectors(store.backend, "acme-embed", apply=True))["released"] == 1
    finally:
        await _clear(store)


async def test_the_replica_queue_does_not_mix_models(tmp_path, monkeypatch):
    from mnemos.persistence.sqlite import SqliteBackend

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    backend = SqliteBackend(tmp_path / "r.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await backend.open()
    try:
        await _insert(backend, "own", "text", 3)
        await _insert(backend, "pulled", "text", 3)
        async with backend.transactional() as tx:
            for row in ("own", "pulled"):
                await backend.memories.clear_memory_embedding(tx, row)
            await backend.memories.fill_pending_embedding(
                tx, "own", tag_vector([1.0, 0.0, 0.0], BGE), revision=content_revision("text")
            )
            await tx.conn.execute("UPDATE memories SET federation_source = 'peer' WHERE id = 'pulled'")

        async def _embed(_text):
            return tag_vector([1.0, 0.0, 0.0], VectorIdentity("acme-embed"))

        assert await embed_pending_once(backend, embed=_embed) == {"embedded": 0, "failed": 1, "remaining": 1}
    finally:
        await backend.close()


async def test_a_replaced_row_loses_the_record_of_its_earlier_vector(tmp_path):
    from mnemos.persistence.sqlite import SqliteBackend

    backend = SqliteBackend(tmp_path / "r.db", SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    await backend.open()
    try:
        await _insert(backend, "a", "text", 3)
        async with backend.transactional() as tx:
            await backend.memories.clear_memory_embedding(tx, "a")
            await backend.memories.fill_pending_embedding(
                tx, "a", tag_vector([1.0, 0.0, 0.0], BGE), revision=content_revision("text")
            )
            assert await backend.memories.fetch_embedding_models(tx, ["a"])
            await tx.conn.execute(
                "INSERT OR REPLACE INTO memory_embeddings (memory_id, embedding) VALUES ('a', '[0.0, 1.0, 0.0]')"
            )
            assert await backend.memories.fetch_embedding_models(tx, ["a"]) == {}
    finally:
        await backend.close()


# ── federation ───────────────────────────────────────────────────────────────


async def test_the_feed_states_the_version_of_the_model():
    from mnemos.api.routes.federation import _state_recorded_model
    from mnemos.core.embedding_identity import identity_record

    vector = [1.0, 0.0]
    item = SimpleNamespace(
        id="a",
        embedding=base64.b64encode(array.array("f", vector).tobytes()).decode(),
        embedding_model="configured",
        embedding_model_source="configured",
    )
    _state_recorded_model(item, {"a": identity_record(vector, VectorIdentity("acme-embed", "2"))})
    assert (item.embedding_model, item.embedding_model_source) == ("acme-embed@2", "recorded")


async def test_peers_with_other_versions_of_a_model_do_not_share_vectors():
    local = {"embed_model": "acme-embed@2", "embed_dim": 8}
    assert federation.fingerprint_mismatch_reason(local, {"embed_model": "acme-embed@2", "embed_dim": 8}) is None
    for other in ("acme-embed@1", "acme-embed"):
        assert federation.fingerprint_mismatch_reason(local, {"embed_model": other, "embed_dim": 8})


async def test_a_source_requires_resolved_compatible_models(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text")

    def refused(local, peer, width=8):
        return federation.fingerprint_refusal(
            {"embed_model": local, "embed_dim": 8}, {"embed_model": peer, "embed_dim": width}
        )

    # An earlier release states no version, and neither does a model that is not loaded yet.
    assert refused("acme-embed@2", "acme-embed") is refused("acme-embed", "acme-embed@2") is None
    assert refused(None, "nomic-embed-text")
    assert refused("acme-embed@2", "acme-embed@1") and refused("acme-embed", "bge-m3")
    assert refused("acme-embed", "acme-embed", width=4) and refused("acme-embed", None)


async def test_the_fingerprint_names_the_version_once_it_is_established(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text")
    monkeypatch.setattr(embedder_module, "_embedder", None)
    assert federation._local_embedding_fingerprint()["embed_model"] is None
    embedder = InProcessEmbedder()
    embedder._backend = _HttpBackend("http://a", "nomic-embed-text", 1.0, 100)
    embedder._backend._client = object()
    monkeypatch.setattr(embedder_module, "_embedder", embedder)
    assert federation._local_embedding_fingerprint()["embed_model"] is None
    producer = embedder._backend.producer
    producer.settle("nomic-embed-text-v1.5", producer.check("nomic-embed-text-v1.5"), 768)
    assert federation._local_embedding_fingerprint()["embed_model"] == "nomic-embed-text-v1.5"


async def test_the_model_name_never_shows_a_host_path(monkeypatch):
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "/srv/private/own.gguf")
    assert config.embed_model_name() == Path("/srv/private/own.gguf").name


@pytest.mark.parametrize("module", ["config", "replica_mode", "lifecycle", "embedding_identity"])
async def test_each_module_can_be_imported_first(module):
    done = subprocess.run([sys.executable, "-c", f"import mnemos.core.{module}"], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr[-500:]
