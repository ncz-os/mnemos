"""One vector space per store: claims, names, startup settings, maintenance and upgrades.

No server is needed: SQLite files and doubles of the other engines.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from mnemos.core import config
from mnemos.core.embedding_identity import (
    ProducerCheck,
    VectorIdentity,
    full_model_name,
    known_width,
    may_share_space,
    names_other_space,
    space_satisfies,
    tag_vector,
    vector_space,
)
from mnemos.domain.embedding_attribution import reembed_store, release_vectors, require_model_records
from mnemos.persistence import embedding_models
from mnemos.persistence.stored_width import StoredVectors, StoredVectorsError, recorded_spaces
from mnemos.runtime import embedder as embedder_module
from tests.test_conditional_embedding_mutations_live import backend_case  # noqa: F401
from tests.test_embedder_vector_space import PRIMARY, SECOND, WIDTH, Network, _embedder
from tests.test_embedding_store_admission import NEW, OLD, _vector, store  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
sqlite_only = pytest.mark.parametrize("backend_case", ["sqlite"], indirect=True)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for name in (
        "MNEMOS_EMBED_MODEL",
        "MNEMOS_EMBED_MODEL_PATH",
        "MNEMOS_EMBED_BACKEND",
        "MNEMOS_EMBED_HTTP_URL",
        "MNEMOS_EMBED_HTTP_URL_FALLBACK",
        "MNEMOS_EMBED_HTTP_MODEL",
        "MNEMOS_EMBED_SPACE_MODEL",
        "MNEMOS_EMBED_OV_MODEL_ID",
        "MNEMOS_EMBED_OV_DEVICE",
        "MNEMOS_EMBED_CIX_MODEL_PATH",
        "MNEMOS_EMBEDDING_DIM",
        "PG_EMBEDDING_DIM",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(embedder_module, "is_replica", lambda: False)
    yield
    config.set_store_embedding_dim(None)
    getattr(config, "set_store_claim_reader", lambda reader: None)(None)
    embedder_module.reset_embedder()


@pytest.fixture
def network(monkeypatch):
    return Network(monkeypatch)


# ── the claim belongs to the database ────────────────────────────────────────


class _ClaimOps:
    """A PostgreSQL adapter whose user sees no memory of the one that claimed the store."""

    dialect = "postgres"

    def __init__(self, claim, *, user="", appears_after_lock=False):
        self.claim, self.user, self.locked = claim, user, False
        self.appears_after_lock = appears_after_lock
        #: The store's claim row; ``None`` until a writer sets it.
        self.row = None
        self.statements: list[str] = []

    async def fetchall(self, sql, *params):
        self.statements.append(sql)
        if "current_setting('mnemos.current_user_id'" in sql:
            return [{"value": self.user}]
        if "current_setting" in sql:
            return [{"value": "read committed"}]
        if "set_config" in sql:
            self.user = params[0]
            return []
        if "FROM embedding_store_claim" in sql:
            if "FOR UPDATE" in sql:
                self.locked = True
            return [{"vector_space": self.row}]
        if "memory_embedding_models emm ON" in sql:
            hidden = bool(self.user) or (self.appears_after_lock and not self.locked)
            if hidden or (params and params[0] != self.claim):
                return []
            return [{"id": "m", "vector_space": self.claim, "model": self.claim, "model_version": None}]
        return []

    async def execute(self, sql, *params):
        self.statements.append(sql)
        if sql.startswith("UPDATE embedding_store_claim"):
            self.row = params[0]
        return 1


def _refusal(monkeypatch, ops, vector):
    monkeypatch.setattr(embedding_models, "_ops", lambda tx: ops)
    return asyncio.run(embedding_models.EmbeddingModelMixin().vector_refusal(object(), vector))


def test_the_claim_is_read_past_the_users_view_of_the_memories(monkeypatch):
    ops = _ClaimOps("other-model", user="alice")
    reason = _refusal(monkeypatch, ops, tag_vector([1.0, 0.0], VectorIdentity("acme-embed")))
    assert reason and "other-model" in reason
    assert ops.user == "alice"
    assert ops.row == "other-model"  # the store keeps the claim it found


def test_a_vector_without_a_name_sees_a_claim_made_while_it_waited(monkeypatch):
    ops = _ClaimOps("acme-embed", appears_after_lock=True)
    reason = _refusal(monkeypatch, ops, [1.0, 0.0])
    assert reason and "names no model" in reason


def test_a_declaration_takes_the_claim_lock(monkeypatch):
    ops = _ClaimOps("acme-embed")
    monkeypatch.setattr(embedding_models, "_ops", lambda tx: ops)
    asyncio.run(embedding_models.EmbeddingModelMixin().declare_embedding_models(object(), ["m"], "acme-embed"))
    assert ops.locked


# ── names ────────────────────────────────────────────────────────────────────


def test_a_stated_version_or_publisher_of_a_custom_model_is_kept():
    first = ProducerCheck("acme-embed")
    assert vector_space(first.check("acme-embed-v1").model) == "acme-embed-v1"
    assert vector_space(ProducerCheck("acme-embed").check("acme/acme-embed").model) == "acme/acme-embed"
    with pytest.raises(ValueError):
        ProducerCheck("acme-embed", store_space="acme-embed-v1").check("acme-embed-v2")
    # The next start still opens the store under the configured name.
    assert may_share_space("acme-embed", "acme-embed-v1")
    assert may_share_space("acme-embed", "acme/acme-embed")
    assert space_satisfies("acme-embed-v1", "acme-embed")
    assert not space_satisfies("acme-embed-v2", "acme-embed-v1")
    assert not space_satisfies("other/bge-m3", "bge-m3")


def test_an_alias_that_cannot_be_joined_to_a_version_is_refused():
    assert names_other_space("real-encoder-v2", "embed-alias")
    assert names_other_space("team/real-encoder", "embed-alias")
    assert not names_other_space("/models/served.gguf", "embed-alias")
    assert not names_other_space("my-alias", "bge-m3")


@pytest.mark.parametrize("answered", ["other-team/nomic-embed-text", "other-team/nomic-embed-text-v1.5"])
def test_another_publisher_is_refused_whichever_name_has_the_version(answered):
    assert names_other_space(answered, "nomic-embed-text-v1.5")
    assert not names_other_space("nomic-ai/nomic-embed-text", "nomic-embed-text-v1.5")


@pytest.mark.parametrize("version", ["v2", "2", "stable", None])
@pytest.mark.parametrize("model", ["team/encoder@stable", "team/encoder", "encoder@v1", "acme-embed-v2"])
def test_one_combined_name_means_the_same_space(model, version):
    assert vector_space(full_model_name(model, version)) == vector_space(model, version)


def test_the_compiled_npu_model_states_its_width():
    assert known_width("/opt/mnemos/models/bge-small-zh-v1.5_256.cix") == 512


@pytest.mark.asyncio
@pytest.mark.parametrize("converter_first", [False, True])
@pytest.mark.parametrize("batch", [False, True])
async def test_http_tiers_keep_the_configured_publisher(tmp_path, network, converter_first, batch):
    private = "acme/bge-m3"
    converter = "gpustack/bge-m3-GGUF:Q8_0"
    model_names = (converter, private) if converter_first else (private, converter)
    network.model.update(zip(("192.0.2.10", "192.0.2.11"), model_names))
    primary = _embedder(tmp_path, SECOND, model=private)

    async def get_vector(worker):
        return (await worker.embed_batch(["text"]))[0] if batch else await worker.embed("text")

    vector = await get_vector(primary)
    assert vector_space(vector.identity.model) == private
    network.down.add("192.0.2.11" if converter_first else "192.0.2.10")
    assert await get_vector(primary) == []
    config.set_store_embedding_dim(WIDTH, private)
    other_worker = _embedder(tmp_path, SECOND, model=private)
    assert await get_vector(other_worker) == []


def test_known_conversions_keep_the_original_model_space():
    converter = "gpustack/bge-m3-GGUF:Q8_0"
    check = ProducerCheck("BAAI/bge-m3")
    first = check.check(converter)
    check.settle(converter, first, WIDTH)
    assert vector_space(first.model) == vector_space(check.check("BAAI/bge-m3").model) == "bge-m3"
    with pytest.raises(ValueError, match="answers with model"):
        check.check("other/bge-m3-GGUF:Q8_0")


# ── startup ──────────────────────────────────────────────────────────────────


def _start(width, *, spaces=(), populated=True):
    from mnemos.core.lifecycle import _refuse_contradiction, _space_of_store

    config.set_store_embedding_dim(width)
    stored = StoredVectors(width=width, populated=populated, spaces=spaces)
    space = _space_of_store(stored, width, maintenance=False) if populated else None
    _refuse_contradiction(stored, width, space, config.embed_producer_model_env())


def _host(monkeypatch, *, openvino=False):
    monkeypatch.setattr(config, "_cix_model_usable", lambda: False)
    monkeypatch.setattr(config, "_importable", lambda *modules: openvino or "openvino" not in modules)
    monkeypatch.setattr(config, "_openvino_devices", lambda: ("CPU",) if openvino else ())


@pytest.mark.parametrize(
    ("backend", "setting", "producer", "width", "required"),
    [
        ("llamacpp", "MNEMOS_EMBED_MODEL", "bge-m3", 1024, "bge-m3:blue"),
        ("openvino", "MNEMOS_EMBED_OV_MODEL_ID", "bge-m3", 1024, "bge-m3@2"),
        ("cix-npu", "MNEMOS_EMBED_CIX_MODEL_PATH", "/models/encoder_768.cix", 768, "encoder_768.cix@2"),
    ],
)
def test_local_startup_and_installer_require_supported_identity_details(
    monkeypatch, backend, setting, producer, width, required
):
    from mnemos.core.lifecycle import _space_of_store
    from mnemos.installer.db import _check_existing_vectors

    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", backend)
    monkeypatch.setenv(setting, producer)
    stored = StoredVectors(width=width, claim=required)
    with pytest.raises(RuntimeError, match="reembed"):
        _space_of_store(stored, width, maintenance=False)
    with pytest.raises(RuntimeError, match="reembed"):
        _check_existing_vectors(SimpleNamespace(embedding_dim=width), stored)
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", required)
    assert "its vectors would never be used" in config.embed_model_choice_error()


@pytest.mark.asyncio
@pytest.mark.parametrize("pin_only", [False, True])
@pytest.mark.parametrize(
    ("file_version", "width", "error"),
    [("v2", 768, None), ("v3", 768, "GGUF file produces encoder@3"), ("v2", 1024, "1024 dimensions.*768")],
)
async def test_startup_checks_gguf_space_and_width(monkeypatch, tmp_path, pin_only, file_version, width, error):
    from mnemos.core import lifecycle

    path = tmp_path / "encoder.gguf"
    path.touch()
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(path))
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "768")
    if pin_only:
        monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder@2")
    closed = []
    _local_model(monkeypatch, version=file_version, width=width, close=lambda: closed.append(True))

    async def read_store(settings):
        return StoredVectors() if pin_only else StoredVectors(width=768, claim="encoder@2")

    monkeypatch.setattr(lifecycle, "_stored_vectors", read_store)
    if error is None:
        await lifecycle.settle_embedding_store(config.get_settings())
        identity = embedder_module.producer_identity()
        assert vector_space(identity.model, identity.model_version) == "encoder@2"
    else:
        with pytest.raises(RuntimeError, match=error):
            await lifecycle.settle_embedding_store(config.get_settings())
        assert closed == [True]
        assert not embedder_module.get_embedder().loaded
        assert embedder_module.producer_unresolved()
        assert embedder_module.producer_identity() is None


@pytest.mark.asyncio
async def test_new_store_records_its_width_before_checking_a_custom_gguf(monkeypatch, tmp_path):
    from mnemos.core import lifecycle

    path = tmp_path / "encoder.gguf"
    path.touch()
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(path))
    monkeypatch.setattr(embedder_module, "_embedder", None)
    _local_model(monkeypatch, width=768, close=lambda: None)

    async def read_store(_settings):
        return StoredVectors()

    monkeypatch.setattr(lifecycle, "_stored_vectors", read_store)
    assert config.explicit_embedding_dim() is None
    with pytest.raises(RuntimeError, match="produces 768 dimensions but this store requires 1024"):
        await lifecycle.settle_embedding_store(config.get_settings())

    assert config.database_width() == config.FLEET_EMBEDDING_DIM
    assert embedder_module.get_embedder().expected_width == config.FLEET_EMBEDDING_DIM
    assert embedder_module.producer_unresolved()
    assert embedder_module.producer_identity() is None


@pytest.mark.parametrize(
    ("file_version", "width", "error"),
    [("v2", 768, None), ("v3", 768, "GGUF file produces encoder@3"), ("v2", 1024, "1024 dimensions.*768")],
)
def test_installer_checks_gguf_space_and_width_and_closes_the_model(monkeypatch, tmp_path, file_version, width, error):
    from mnemos.installer.db import _check_existing_vectors

    path = tmp_path / "encoder.gguf"
    path.touch()
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(path))
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder@2")
    closed = []
    _local_model(monkeypatch, version=file_version, close=lambda: closed.append(True), width=width)
    if error is None:
        _check_existing_vectors(SimpleNamespace(embedding_dim=768), StoredVectors())
    else:
        with pytest.raises(RuntimeError, match=error):
            _check_existing_vectors(SimpleNamespace(embedding_dim=768), StoredVectors())
    assert closed == [True]


@pytest.mark.parametrize("populated", [False, True])
def test_unclaimed_store_checks_the_width_of_a_local_file(monkeypatch, tmp_path, populated):
    from mnemos.core import lifecycle
    from mnemos.installer.db import _check_existing_vectors

    path = tmp_path / "encoder.gguf"
    path.touch()
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(path))
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "768")
    stored = StoredVectors(width=768, populated=True) if populated else StoredVectors()
    _local_model(monkeypatch, close=lambda: None, width=1024)

    async def read_store(settings):
        return stored

    monkeypatch.setattr(lifecycle, "_stored_vectors", read_store)
    monkeypatch.setattr(embedder_module, "_embedder", None)
    with pytest.raises(RuntimeError, match="1024 dimensions.*768"):
        asyncio.run(lifecycle.settle_embedding_store(config.get_settings()))
    assert embedder_module.producer_identity() is None
    assert embedder_module.producer_unresolved()
    with pytest.raises(RuntimeError, match="1024 dimensions.*768"):
        _check_existing_vectors(SimpleNamespace(embedding_dim=768), stored)


@pytest.mark.parametrize("sqlite", [False, True])
@pytest.mark.parametrize("claimed", [False, True])
def test_installer_accepts_a_cached_gguf_before_the_runtime_is_installed(monkeypatch, tmp_path, sqlite, claimed):
    from mnemos.core.embedding_presets import BGE_M3
    from mnemos.installer.db import _check_existing_vectors

    monkeypatch.setenv("MNEMOS_EMBED_MODEL_DIR", str(tmp_path))
    (tmp_path / BGE_M3.filename).touch()
    monkeypatch.setattr(config, "_importable", lambda *modules: False)
    monkeypatch.setattr(config, "_cix_model_usable", lambda: False)

    def load(backend):
        raise AssertionError("The installer tried to load the model without its runtime")

    monkeypatch.setattr(embedder_module._LlamaCppBackend, "_load_sync", load)
    if not claimed:
        monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", BGE_M3.name)
    stored = StoredVectors(width=BGE_M3.width, populated=True, claim=BGE_M3.name) if claimed else StoredVectors()
    _check_existing_vectors(SimpleNamespace(embedding_dim=BGE_M3.width), stored, sqlite=sqlite)


def test_a_local_model_cannot_serve_a_shortened_width(monkeypatch):
    _host(monkeypatch)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "nomic-embed-text-v1.5")
    with pytest.raises((RuntimeError, StoredVectorsError), match="512"):
        _start(512)


@pytest.mark.parametrize("width", [384, 512, 1536])
def test_every_unidentified_width_but_the_historical_one_stops(monkeypatch, width):
    _host(monkeypatch)
    with pytest.raises(RuntimeError, match="do not say which model"):
        _start(width)


def test_the_historical_store_starts_only_where_its_model_is_established(monkeypatch):
    _host(monkeypatch)
    _start(768)
    _host(monkeypatch, openvino=True)
    with pytest.raises(RuntimeError, match="do not say which model"):
        _start(768)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "nomic-embed-text-v1.5")
    _start(768)


def test_an_unnamed_endpoint_model_must_fit_an_unused_column(monkeypatch):
    _host(monkeypatch)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_URL", PRIMARY)
    with pytest.raises(StoredVectorsError, match="bge-m3"):
        _start(768, populated=False)


@pytest.mark.parametrize(
    "wanted,usable",
    [("AUTO", True), ("CPU", True), ("GPU", True), ("GPU.1", False), ("HETERO:GPU,CPU", False), ("MULTI", False)],
)
def test_selection_and_loading_accept_the_same_openvino_devices(monkeypatch, wanted, usable):
    monkeypatch.setattr(config, "_openvino_devices", lambda: ("CPU", "GPU.0"))
    monkeypatch.setenv("MNEMOS_EMBED_OV_DEVICE", wanted)
    assert config._openvino_device_present() is usable
    assert (config.resolve_openvino_device(wanted, ("CPU", "GPU.0")) is not None) is usable


# ── one model for every tier ─────────────────────────────────────────────────


def _local_model(monkeypatch, version=None, close=None, *, width=WIDTH):
    llama = embedder_module._LlamaCppBackend

    def load(self):
        self._llm = SimpleNamespace(metadata={"general.version": version} if version else {}, close=close)
        self._embed_dim = width

    monkeypatch.setattr(llama, "_load_sync", load)
    monkeypatch.setattr(llama, "_embed_sync", lambda self, text: [0.0, 1.0] + [0.0] * (width - 2))


@pytest.mark.asyncio
@pytest.mark.parametrize("opened", [True, False])
async def test_a_tagged_endpoint_requires_a_matching_claim_for_every_tier(tmp_path, network, monkeypatch, opened):
    _local_model(monkeypatch)

    async def claim():
        return ("bge-m3",)

    config.set_store_embedding_dim(1024, "bge-m3" if opened else None)
    config.set_store_claim_reader(claim)
    embedder = _embedder(tmp_path, SECOND, gguf="bge-m3.gguf", model="bge-m3:v2")
    assert await embedder.embed("one") == []
    assert await embedder.embed_batch(["two"]) == [[]]
    assert not network.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("primary", [PRIMARY, ""])
async def test_an_accepted_local_fallback_establishes_the_plain_model(tmp_path, network, monkeypatch, primary):
    _local_model(monkeypatch)
    network.down.add("192.0.2.10")
    embedder = _embedder(tmp_path, gguf="bge-m3.gguf")
    embedder.http_url = primary
    monkeypatch.setattr(embedder_module, "_embedder", embedder)
    assert await embedder.embed("one")
    assert embedder_module.producer_identity() == VectorIdentity("bge-m3")


@pytest.mark.asyncio
async def test_a_local_warmup_failure_preserves_remote_results(tmp_path, monkeypatch, network):
    import sys

    closed = []
    warmups = iter([[], [1.0] * WIDTH])

    def llama(**kwargs):
        return SimpleNamespace(
            create_embedding=lambda text: {"data": [{"embedding": next(warmups)}]},
            close=lambda: closed.append(True),
        )

    monkeypatch.setitem(sys.modules, "llama_cpp", SimpleNamespace(Llama=llama))
    worker = _embedder(tmp_path, gguf="bge-m3.gguf")
    await worker._ensure_loaded()
    remote = [1.0] + [0.0] * (WIDTH - 1)

    async def partial(texts):
        return [remote, []]

    monkeypatch.setattr(worker._backend, "embed_batch_async", partial)
    assert await worker.embed_batch(["one", "two"]) == [remote, []]
    assert not network.calls
    assert closed == [True] and not worker._http_fallback.loaded
    worker._http_fallback._load_sync()
    assert worker._http_fallback.embed_dim == WIDTH


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["", None])
async def test_disabled_local_file_leaves_only_http_tiers(monkeypatch, network, path):
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "")
    worker = embedder_module.InProcessEmbedder(backend="http", http_url=PRIMARY, model_path=path)
    network.down.add("192.0.2.10")
    assert await worker.embed("one") == []
    assert await worker.embed_batch(["two"]) == [[]]
    assert worker._http_fallback is None
    assert network.hosts() == ["192.0.2.10", "192.0.2.10"]


@pytest.mark.asyncio
async def test_the_first_vector_of_the_local_fallback_settles_the_model(tmp_path, network, monkeypatch):
    _local_model(monkeypatch)
    host = "192.0.2.10"
    embedder = _embedder(tmp_path, gguf="encoder.gguf", model="encoder")
    network.down.add(host)
    assert vector_space((await embedder.embed("one")).identity.model) == "encoder"
    network.down.clear()
    network.model[host] = "encoder@2"
    second = await embedder.embed("two")
    assert vector_space(second.identity.model, second.identity.model_version) == "encoder"
    assert embedder.vector_space == "encoder"
    network.down.add(host)
    assert await embedder.embed("three")


@pytest.mark.asyncio
async def test_a_claim_recorded_by_another_process_is_taken_up(tmp_path, network, monkeypatch):
    _local_model(monkeypatch)
    embedder = _embedder(tmp_path, gguf="encoder.gguf", model="encoder")
    network.model["192.0.2.10"] = "encoder@2"

    async def claim():
        return ("encoder",)

    config.set_store_claim_reader(claim)
    vector = await embedder.embed("one")
    assert vector_space(vector.identity.model, vector.identity.model_version) == "encoder"
    batch = await embedder.embed_batch(["two"])
    assert vector_space(batch[0].identity.model, batch[0].identity.model_version) == "encoder"


@pytest.mark.asyncio
async def test_an_unloaded_file_that_may_state_the_version_is_kept(tmp_path, network, monkeypatch):
    _local_model(monkeypatch, version="2")
    config.set_store_embedding_dim(1024, "encoder@2")
    embedder = _embedder(tmp_path, gguf="encoder.gguf", model="encoder@2")
    network.down.add("192.0.2.10")
    assert vector_space(*_identity(await embedder.embed("one"))) == "encoder@2"


def _identity(vector):
    return vector.identity.model, vector.identity.model_version


@pytest.mark.asyncio
async def test_a_local_tier_keeps_the_exact_space_the_store_records(tmp_path, network, monkeypatch):
    _local_model(monkeypatch)
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder")
    config.set_store_embedding_dim(1024, "encoder@2")
    embedder = _embedder(tmp_path, gguf="encoder.gguf", model="encoder")
    assert embedder._claim == "encoder@2"
    network.down.add("192.0.2.10")
    vector = await embedder.embed("one")
    assert not vector or vector_space(*_identity(vector)) == "encoder@2"
    assert embedder._claim == "encoder@2"


@pytest.mark.asyncio
async def test_a_pinned_name_does_not_hide_the_version_the_endpoint_states(tmp_path, network, monkeypatch):
    from mnemos.domain.federation import _local_embedding_fingerprint, _store_fingerprint

    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder")
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder")
    embedder = _embedder(tmp_path, model="encoder")
    monkeypatch.setattr(embedder_module, "_embedder", embedder)

    class Empty(embedding_models.EmbeddingModelMixin):
        pass

    async def nothing(backend):
        return ()

    monkeypatch.setattr("mnemos.persistence.stored_width.recorded_spaces", nothing)
    backend = SimpleNamespace(memories=Empty())
    # Before the endpoint has answered the identity of a new store is open.
    assert (await _store_fingerprint(backend))["embed_model"] is None
    network.model["192.0.2.10"] = "encoder@2"
    assert await embedder.embed("one")
    assert vector_space(_local_embedding_fingerprint()["embed_model"]) == "encoder@2"

    async def unversioned(backend):
        return ("encoder",)

    monkeypatch.setattr("mnemos.persistence.stored_width.recorded_spaces", unversioned)
    assert (await _store_fingerprint(backend))["embed_model"] is None


# ── maintenance ──────────────────────────────────────────────────────────────


async def _blank(store, memory_id):  # noqa: F811
    await store.execute("UPDATE memories SET content = '  ' WHERE id = ?", memory_id)


def _producer(identity, dim):
    async def embed_batch(texts):
        return [_vector(dim, identity) for _ in texts]

    return embed_batch


@sqlite_only
@pytest.mark.asyncio
async def test_a_vector_without_text_is_not_cleared_unasked(store):  # noqa: F811
    with_text = await store.add("kept", OLD)
    without_text = await store.add("blank", OLD)
    await _blank(store, without_text)
    embed = _producer(NEW, store.dim)
    preview = await reembed_store(store.backend, NEW.model, embed_batch=embed)
    assert preview["release"]["without_text"] == 1 and preview["release"]["outside_space"] == 2
    with pytest.raises(RuntimeError, match="without text"):
        await reembed_store(store.backend, NEW.model, apply=True, embed_batch=embed)
    with pytest.raises(RuntimeError, match="without text"):
        await release_vectors(store.backend, NEW.model, apply=True, space=NEW.model)
    assert await store.vectors() == {with_text, without_text}
    assert await recorded_spaces(store.backend) == (OLD.model,)
    done = await reembed_store(store.backend, NEW.model, apply=True, embed_batch=embed, discard_unreproducible=True)
    assert done["release"]["released"] == 2 and done["unverified"] == 0
    assert await store.vectors() == {with_text}


@sqlite_only
@pytest.mark.asyncio
async def test_the_applied_run_keeps_what_the_count_kept(store):  # noqa: F811
    memory_id = await store.add("old", OLD)
    embed = _producer(NEW, store.dim)
    assert (await release_vectors(store.backend, "acme-embed"))["outside_space"] == 0
    with pytest.raises(RuntimeError, match="count again"):
        await release_vectors(store.backend, "acme-embed", apply=True, embed_batch=embed)
    with pytest.raises(RuntimeError, match="count again"):
        await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=embed)
    assert await store.vectors() == {memory_id}
    assert await recorded_spaces(store.backend) == (OLD.model,)


@pytest.mark.asyncio
@pytest.mark.parametrize("release_only", [False, True])
async def test_exact_target_moves_to_an_unversioned_space(store, release_only):  # noqa: F811
    await store.add("original", VectorIdentity("encoder", "2"))
    maintenance = release_vectors if release_only else reembed_store
    preview = await maintenance(store.backend, "encoder", exact_target=True)
    plan = preview if release_only else preview["release"]
    assert (plan["vector_space"], plan["outside_space"]) == ("encoder", 1)

    wrong = _producer(VectorIdentity("encoder", "2"), store.dim)
    with pytest.raises(RuntimeError, match="exact target"):
        await maintenance(store.backend, "encoder", apply=True, exact_target=True, embed_batch=wrong)
    assert await recorded_spaces(store.backend) == ("encoder@2",)

    embed = _producer(VectorIdentity("encoder"), store.dim)
    result = await maintenance(store.backend, "encoder", apply=True, exact_target=True, embed_batch=embed)
    applied = result if release_only else result["release"]
    assert (applied["vector_space"], applied["released"]) == ("encoder", 1)
    assert await recorded_spaces(store.backend) == (() if release_only else ("encoder",))


@sqlite_only
@pytest.mark.asyncio
async def test_the_count_includes_incomplete_and_outdated_records(store):  # noqa: F811
    incomplete = await store.add("incomplete", OLD)
    await store.execute("UPDATE memory_embedding_models SET vector_space = NULL WHERE memory_id = ?", incomplete)
    assert (await release_vectors(store.backend, NEW.model, space=NEW.model))["outside_space"] == 1
    outdated = await store.add("outdated", OLD)
    await store.execute(
        "UPDATE memory_embedding_models SET vector_check = ? WHERE memory_id = ?",
        f"{store.dim}:" + ",".join(["9.000000"] * 8),
        outdated,
    )
    preview = await release_vectors(store.backend, OLD.model, space=OLD.model, replace_unverified=True)
    applied = await release_vectors(store.backend, OLD.model, apply=True, space=OLD.model, replace_unverified=True)
    assert preview["outside_space"] == applied["released"] == 1


@sqlite_only
@pytest.mark.asyncio
async def test_maintenance_reads_do_not_take_the_writer_slot(store, monkeypatch):  # noqa: F811
    await store.add("old", OLD)
    real = store.backend.transactional
    writes: list[bool] = []

    def transactional(*args, **kwargs):
        writes.append(not kwargs.get("readonly", False))
        return real(*args, **kwargs)

    monkeypatch.setattr(store.backend, "transactional", transactional)
    await require_model_records(store.backend)
    await reembed_store(store.backend, OLD.model)
    assert writes and not any(writes)


@sqlite_only
@pytest.mark.asyncio
async def test_maintenance_waits_for_the_copy_of_inline_vectors(store):  # noqa: F811
    memory_id = await store.add("inline", OLD)
    await store.execute("DELETE FROM memory_embeddings WHERE memory_id = ?", memory_id)
    with pytest.raises(StoredVectorsError, match="has not finished"):
        await require_model_records(store.backend)


@sqlite_only
@pytest.mark.asyncio
async def test_inline_vectors_are_copied_in_bounded_transactions(store, monkeypatch):  # noqa: F811
    ids = [await store.add(f"inline{n}", OLD) for n in range(5)]
    for memory_id in ids:
        await store.execute("DELETE FROM memory_embeddings WHERE memory_id = ?", memory_id)
    from mnemos.persistence import sqlite

    commits: list[int] = []
    real = sqlite._commit
    fetch = sqlite._fetch_all
    starts = []

    async def page(conn, sql, params=()):
        if sql.startswith("INSERT INTO memory_embeddings"):
            starts.append(params[0])
        return await fetch(conn, sql, params)

    async def commit(conn):
        commits.append(1)
        await real(conn)

    monkeypatch.setattr(sqlite, "_commit", commit)
    monkeypatch.setattr(sqlite, "_fetch_all", page)
    monkeypatch.setattr(store.backend, "_INLINE_REPAIR_BATCH", 2)
    await store.backend._repair_inline_only_embeddings(store.backend._conn)
    assert len(commits) >= 3
    assert starts == ["", ids[1], ids[3], ids[4]]
    await require_model_records(store.backend)


# ── writers ──────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("already_cleared,clears", [(True, 0), (False, 1)])
async def test_a_refused_patch_vector_keeps_a_newer_one(monkeypatch, already_cleared, clears):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from mnemos.api import memory_mutations

    cleared: list[str] = []

    async def embed(text):
        return [1.0]

    async def refuse(*args, **kwargs):
        return False

    async def clear(backend, tx, memory_id, *, expected_revision):
        cleared.append(memory_id)
        return True

    @asynccontextmanager
    async def transactional():
        yield object()

    monkeypatch.setattr(memory_mutations._lc, "_get_embedding", embed)
    monkeypatch.setattr(memory_mutations, "admit_vector", refuse)
    monkeypatch.setattr(memory_mutations, "_clear_memory_embedding", clear)
    status = AsyncMock(side_effect=RuntimeError("status unavailable"))
    result = await memory_mutations._reembed_memory_after_patch(
        SimpleNamespace(transactional=transactional, memories=SimpleNamespace(embedding_present_at_revision=status)),
        "mem_1",
        embed_text="text",
        expected_revision="revision",
        already_cleared=already_cleared,
    )
    assert status.await_count == int(already_cleared)
    assert result is (None if already_cleared else False) and len(cleared) == clears


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored,withdrawn,sequence,repairs",
    [(10, 0, None, False), (10, 0, 9, False), (10, 0, 10, True), (10, 1, 10, False), (None, 0, None, True)],
)
async def test_a_replica_is_repaired_only_by_its_own_revision(monkeypatch, stored, withdrawn, sequence, repairs):
    from mnemos.persistence import federation_journal

    class Ops:
        dialect = "mysql"

        async def fetchone(self, *args):
            assert args[0].endswith(" FOR UPDATE")
            return {"last_sequence": stored, "remote_updated": "2020-01-01T00:00:00Z", "withdrawn": withdrawn}

    monkeypatch.setattr(federation_journal, "_ops", lambda tx: Ops())
    applied = await federation_journal.is_applied_revision(
        object(), "peer", "m", sequence=sequence, remote_updated="2020-01-01T00:00:00Z"
    )
    assert applied is repairs


# ── first start ──────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_a_start_finds_pending_memories_without_a_marker(tmp_path, monkeypatch):
    from mnemos.runtime import embed_model_fetch

    target = SimpleNamespace(path=tmp_path / "model.gguf", backfill_marker=tmp_path / "model.gguf.backfill")
    target.path.write_bytes(b"x")
    embedded: list[object] = []

    async def pending(backend):
        return True

    async def embed(backend, target, sleep):
        embedded.append(backend)

    monkeypatch.setattr(embed_model_fetch, "fetch_target", lambda: target)
    monkeypatch.setattr(embed_model_fetch, "_has_pending", pending)
    monkeypatch.setattr(embed_model_fetch, "_embed_pending", embed)
    await embed_model_fetch.provide_embedding_model("backend")
    assert embedded == ["backend"]


# ── installers, containers ───────────────────────────────────────────────────


def test_managed_services_get_the_same_embedding_settings(monkeypatch):
    from mnemos.installer.service import _embedding_service_env

    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_AUTOFETCH", "false")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "")
    env = _embedding_service_env(SimpleNamespace(embedding_dim=768), "/models")
    assert env["MNEMOS_EMBED_MODEL"] == "endpoint" and env["MNEMOS_EMBEDDING_DIM"] == "768"
    assert env["MNEMOS_EMBED_MODEL_AUTOFETCH"] == "false" and env["MNEMOS_EMBED_MODEL_PATH"] == ""
    source = (ROOT / "mnemos" / "installer" / "service.py").read_text()
    assert source.count("_embedding_service_env(config, ") == 2  # systemd and launchd


def test_container_builds_keep_the_local_model_on_the_runtime_volume():
    ignored = (ROOT / ".dockerignore").read_text().splitlines()
    assert {"**/*.gguf", "**/*.gguf.part"}.issubset(ignored)
    for name in ("Dockerfile", "Dockerfile.core", "Dockerfile.full"):
        runtime = (ROOT / name).read_text().rsplit("FROM python:", 1)[1]
        assert "libgomp1" in runtime
        assert "MNEMOS_EMBED_MODEL_DIR=/data/models" in runtime
        assert ".gguf" not in runtime.lower()


def test_compose_build_installs_intel_packages_only_on_amd64():
    source = (ROOT / "Dockerfile").read_text()
    guard = 'if [ "$(dpkg --print-architecture)" != "amd64" ]; then exit 0; fi'
    assert source.index(guard) < source.index("intel-opencl-icd_")


def test_compose_passes_the_embedding_settings_through():
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
    env = services["mnemos"]["environment"]
    for name in ("MODEL", "HTTP_URL", "HTTP_MODEL", "MODEL_AUTOFETCH"):
        assert env[f"MNEMOS_EMBED_{name}"] is None
    staging = yaml.safe_load((ROOT / "docker-compose.staging.yml").read_text())["services"]
    assert "MNEMOS_EMBEDDING_DIM" in staging["mnemos"]["environment"]


def test_an_existing_unit_without_a_model_directory_is_reported(tmp_path):
    from mnemos.installer.__main__ import _model_cache_warning

    unit = tmp_path / "mnemos.service"
    unit.write_text("[Service]\nProtectSystem=strict\n")
    assert "StateDirectory=mnemos" in _model_cache_warning(str(unit))
    unit.write_text("[Service]\nProtectSystem=strict\nReadWritePaths=/srv/mnemos /etc/mnemos /tmp\n")
    assert "MNEMOS_EMBED_MODEL_DIR=/var/lib/mnemos/models" in _model_cache_warning(str(unit))
    directory = tmp_path / "mnemos.service.d"
    directory.mkdir()
    override = directory / "cache.conf"
    override.write_text("[Service]\nStateDirectory=mnemos\nEnvironment=MNEMOS_EMBED_MODEL_DIR=/var/lib/mnemos/models\n")
    assert _model_cache_warning(str(unit)) is None
    env = tmp_path / "mnemos.env"
    override.write_text(f"[Service]\nEnvironmentFile={env}\n")
    env.write_text("MNEMOS_EMBED_MODEL_DIR=/srv/mnemos-other/models\n")
    assert _model_cache_warning(str(unit))
    env.write_text("MNEMOS_EMBED_MODEL_DIR=/srv/mnemos/models\n")
    assert _model_cache_warning(str(unit)) is None


def test_only_the_functions_a_migration_creates_change_hands():
    from mnemos.installer.db import _created_function_signatures

    sql = (
        "CREATE OR REPLACE FUNCTION mnemos_is_blank_namespace(value TEXT)\nRETURNS BOOLEAN AS $$ $$;\n"
        "CREATE OR REPLACE FUNCTION public.mnemos_version_snapshot()\nRETURNS TRIGGER AS $$ $$;\n"
    )
    assert _created_function_signatures(sql) == {"mnemos_is_blank_namespace(text)", "mnemos_version_snapshot()"}


@pytest.mark.asyncio
async def test_a_peer_that_cannot_verify_fingerprints_sends_no_vectors(monkeypatch):
    from datetime import datetime, timedelta, timezone

    from mnemos.domain import federation
    from tests import test_federation_replica_features as replica

    t0 = datetime(2026, 10, 31, 10, 0, 0, tzinfo=timezone.utc)
    row = replica._remote_row("mem-1", t0)
    row |= {
        "embedding": replica._encode_vec([0.1] * 1024),
        "embedding_model": "bge-m3",
        "embedding_model_source": "recorded",
        "embedding_dim": 1024,
    }
    feed = replica.FakePeerFeed([row], schema=replica._schema(embed_model="bge-m3", embed_dim=1024))
    feed.verifies_fingerprints = False
    backend = replica.FakeReplicaBackend()
    backend.federation.peer["copy_embeddings"] = True
    replica._install_transport(monkeypatch, feed)
    replica._install_local_fingerprint(monkeypatch, embed_model="bge-m3", embed_dim=1024)
    monkeypatch.setattr(federation, "_utcnow", lambda: t0 + timedelta(seconds=5))

    await federation.sync_peer(backend, backend.federation.peer["id"])

    assert "fed:peer:mem-1" in backend.rows
    assert backend.federation.embeddings == {}
