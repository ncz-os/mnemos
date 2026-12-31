"""Which embedding model a store gets, and that an existing store keeps its own."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from mnemos.core import config, lifecycle
from mnemos.core.embedding_identity import VectorIdentity, tag_vector
from mnemos.core.embedding_presets import BGE_M3, NOMIC
from mnemos.domain.embedding_attribution import reembed_store
from mnemos.persistence.stored_width import stored_embedding_width
from tests.test_conditional_embedding_mutations_live import _insert, backend_case  # noqa: F401
from tests.test_vector_space_cross_backend import BGE, _clear, _defaults, _vector, store  # noqa: F401


@pytest.fixture
def plain(monkeypatch, tmp_path):
    """No embedding setting at all, and no model file."""
    for name in (
        "MNEMOS_EMBED_MODEL",
        "MNEMOS_EMBED_MODEL_PATH",
        "MNEMOS_EMBED_BACKEND",
        "MNEMOS_EMBED_HTTP_URL",
        "MNEMOS_EMBED_HTTP_MODEL",
        "MNEMOS_EMBED_SPACE_MODEL",
        "MNEMOS_EMBEDDING_DIM",
        "PG_EMBEDDING_DIM",
        "MNEMOS_DATABASE_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_AUTOFETCH", "true")
    monkeypatch.setenv("MNEMOS_DATABASE_DSN", f"sqlite:///{tmp_path}/mnemos.db")
    monkeypatch.setattr(config, "_importable", lambda *names: names == ("llama_cpp",))
    config.set_store_embedding_dim(None)
    yield monkeypatch
    config.set_store_embedding_dim(None)


async def _open():
    _, backend = await lifecycle.build_configured_persistence_backend()
    return backend


async def _store_of(width, memories=1):
    """What an earlier version left behind: ``width`` wide, vectors without a model record."""
    config.set_store_embedding_dim(width)
    _, backend = await lifecycle._build_backend(config.get_settings())
    for number in range(memories):
        await _insert(backend, f"old_{number}", "text", width)
        async with backend.transactional() as tx:
            await backend.memories.upsert_memory_embedding(tx, f"old_{number}", _vector(width, 0.5))
    await backend.close()
    config.set_store_embedding_dim(None)


def _model_in_use():
    return Path(config.embed_producer_model_env()).name


@pytest.mark.asyncio
async def test_a_new_store_gets_bge_m3(plain):
    backend = await _open()
    assert await backend.embedding_column_dim() in (1024, None)
    assert (config.get_settings().database.embedding_dim, _model_in_use()) == (1024, BGE_M3.filename)
    await backend.close()


@pytest.mark.asyncio
async def test_an_existing_store_keeps_its_width_model_and_vectors(plain):
    await _store_of(768)
    for _ in range(2):
        backend = await _open()
        assert await stored_embedding_width(backend) == 768
        assert (config.get_settings().database.embedding_dim, _model_in_use()) == (768, NOMIC.filename)
        async with backend.transactional() as tx:
            assert await backend.memories.count_pending_embeddings(tx) == 0
        await backend.close()


@pytest.mark.parametrize(
    "settings",
    [
        {"MNEMOS_EMBED_MODEL": "bge-m3"},
        {"MNEMOS_EMBEDDING_DIM": "1024"},
        {"MNEMOS_EMBED_HTTP_MODEL": "bge-m3", "MNEMOS_EMBED_BACKEND": "http"},
    ],
)
@pytest.mark.asyncio
async def test_a_setting_that_disagrees_with_the_store_is_refused(plain, settings):
    pytest.importorskip("sqlite_vec")
    await _store_of(768)
    for name, value in settings.items():
        plain.setenv(name, value)
    with pytest.raises(Exception, match="768"):
        await _open()
    for name in settings:
        plain.delenv(name)
    backend = await _open()
    assert await backend.embedding_column_dim() == 768
    await backend.close()


@pytest.mark.asyncio
async def test_a_choice_that_agrees_with_the_store_is_accepted(plain):
    await _store_of(768)
    plain.setenv("MNEMOS_EMBED_MODEL", "nomic-embed-text-v1.5")
    backend = await _open()
    assert _model_in_use() == NOMIC.filename
    await backend.close()


@pytest.mark.asyncio
async def test_a_width_in_the_config_file_selects_the_model(plain):
    plain.setattr(config, "explicit_embedding_dim", lambda: 768)
    backend = await _open()
    assert _model_in_use() == NOMIC.filename
    await backend.close()


@pytest.mark.parametrize(
    ("env", "problem"),
    [
        ({"MNEMOS_EMBED_MODEL": "BGE-M3"}, None),
        ({"MNEMOS_EMBED_MODEL": "nomic"}, "choose one of"),
        ({"MNEMOS_EMBED_MODEL": "bge-m3", "MNEMOS_EMBEDDING_DIM": "768"}, "configured width"),
        ({"MNEMOS_EMBED_MODEL": "bge-m3", "MNEMOS_EMBED_MODEL_PATH": "/m/nomic-embed-text-v1.5.Q8_0.gguf"}, "contradicts"),
        ({"MNEMOS_EMBED_MODEL": "bge-m3", "MNEMOS_EMBED_BACKEND": "openvino"}, "contradicts"),
        ({"MNEMOS_EMBED_MODEL": "bge-m3", "MNEMOS_EMBED_BACKEND": "http"}, None),
        ({"MNEMOS_EMBED_MODEL": "endpoint"}, "MNEMOS_EMBED_HTTP_URL"),
        ({"MNEMOS_EMBED_MODEL": "endpoint", "MNEMOS_EMBED_HTTP_URL": "http://h/v1/embeddings"}, None),
        ({"MNEMOS_EMBED_MODEL": "endpoint", "MNEMOS_EMBED_BACKEND": "llamacpp"}, "contradicts"),
        (
            {
                "MNEMOS_EMBED_MODEL": "endpoint",
                "MNEMOS_EMBED_HTTP_URL": "http://h/v1/embeddings",
                "MNEMOS_EMBED_HTTP_MODEL": "house-model",
            },
            "not known",
        ),
    ],
)
def test_choices_are_checked(plain, env, problem):
    for name, value in env.items():
        plain.setenv(name, value)
    found = config.embed_model_choice_error()
    assert (found is None) if problem is None else (problem in found)


def test_an_endpoint_choice_uses_http(plain):
    plain.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    plain.setenv("MNEMOS_EMBED_HTTP_URL", "http://h/v1/embeddings")
    assert (config.embed_backend_env(), config.embed_producer_model_env()) == ("http", "bge-m3")


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["e5-base-v2", "e5-base:v2", "intfloat/e5-base:v2"])
async def test_legacy_http_configuration_uses_the_resolved_model_width(plain, model):
    plain.setenv("MNEMOS_EMBED_BACKEND", "http")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", model)
    plain.setenv("MNEMOS_EMBED_MODEL_PATH", "")
    backend = await _open()
    try:
        assert config.get_settings().database.embedding_dim == 768
    finally:
        await backend.close()
    plain.setenv("MNEMOS_EMBEDDING_DIM", "1024")
    with pytest.raises(RuntimeError, match="produces 768 dimensions"):
        await _open()


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["", "   "])
async def test_local_preset_requires_an_enabled_path_before_reading_the_store(plain, path):
    plain.setenv("MNEMOS_EMBED_MODEL", NOMIC.name)
    plain.setenv("MNEMOS_EMBED_MODEL_PATH", path)

    async def read_store(_settings):
        pytest.fail("preset configuration must be checked before reading the database")

    plain.setattr(lifecycle, "_stored_vectors", read_store)
    with pytest.raises(RuntimeError, match="unset the empty MNEMOS_EMBED_MODEL_PATH"):
        await lifecycle.settle_embedding_store(config.get_settings())


@pytest.mark.asyncio
async def test_auto_detected_standby_checks_the_endpoint_model(plain):
    from mnemos.core import replica_mode
    from mnemos.persistence.stored_width import StoredVectors

    plain.setenv("MNEMOS_DATABASE_DSN", "postgresql://standby.test/mnemos")
    plain.setenv("MNEMOS_REPLICA_MODE", "auto")
    plain.setenv("MNEMOS_EMBED_BACKEND", "auto")
    plain.setenv("MNEMOS_EMBED_HTTP_URL", "http://embed.test/v1/embeddings")
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "   ")
    plain.setattr(replica_mode, "_replica", False)

    async def read_store(_settings):
        assert not config.embed_uses_http()
        await replica_mode.set_replica_mode(True, reason="startup")
        assert config.embed_uses_http()
        return StoredVectors()

    plain.setattr(lifecycle, "_stored_vectors", read_store)
    with pytest.raises(RuntimeError, match="MNEMOS_EMBED_HTTP_MODEL must name the model"):
        await lifecycle.settle_embedding_store(config.get_settings())


def test_preset_supplies_width_without_a_local_runtime(plain):
    plain.setenv("MNEMOS_EMBED_MODEL", NOMIC.name)
    plain.setattr(config, "_llamacpp_usable", lambda: False)
    plain.setenv("MNEMOS_EMBED_HTTP_MODEL", "bge-m3")
    assert config.embed_producer_model_env() is None
    assert config.get_settings().database.embedding_dim == NOMIC.width


@pytest.mark.asyncio
async def test_the_existing_nomic_store_supplies_the_local_model_for_its_pin(plain):
    from mnemos.persistence.stored_width import StoredVectors

    plain.setenv("MNEMOS_EMBED_SPACE_MODEL", NOMIC.name)

    async def read_store(_settings):
        return StoredVectors(width=NOMIC.width, claim=NOMIC.name)

    plain.setattr(lifecycle, "_stored_vectors", read_store)
    settings = await lifecycle.settle_embedding_store(config.get_settings())
    assert settings.database.embedding_dim == NOMIC.width
    assert _model_in_use() == NOMIC.filename

    plain.setenv("MNEMOS_EMBED_MODEL_PATH", f"/models/{BGE_M3.filename}")

    async def unexpected_read(_settings):
        pytest.fail("the explicit producer and pin are checked before reading the database")

    plain.setattr(lifecycle, "_stored_vectors", unexpected_read)
    with pytest.raises(RuntimeError, match="MNEMOS_EMBED_SPACE_MODEL names"):
        await lifecycle.settle_embedding_store(config.get_settings())


def test_installer_inherits_the_width_for_a_matching_local_space_pin(plain):
    from types import SimpleNamespace

    from mnemos.installer.db import _check_existing_vectors
    from mnemos.persistence.stored_width import StoredVectors

    plain.setenv("MNEMOS_EMBED_SPACE_MODEL", NOMIC.name)
    installer = SimpleNamespace(embedding_dim=BGE_M3.width, embedding_dim_stated=False)
    _check_existing_vectors(installer, StoredVectors(width=NOMIC.width, claim=NOMIC.name))
    assert installer.embedding_dim == NOMIC.width

    plain.setenv("MNEMOS_EMBED_SPACE_MODEL", f"{NOMIC.name}@2")
    with pytest.raises(RuntimeError, match="the vectors of this store come from"):
        _check_existing_vectors(installer, StoredVectors(width=NOMIC.width, claim=NOMIC.name))


def test_a_path_from_an_earlier_image_follows_the_file(plain, tmp_path):
    plain.setenv("MNEMOS_EMBED_MODEL_PATH", f"/opt/mnemos/models/{NOMIC.filename}")
    assert config.embed_model_path_env() == str(tmp_path / "models" / NOMIC.filename)
    plain.setenv("MNEMOS_EMBED_MODEL_PATH", "")
    assert config.embed_model_path_env() == ""


@pytest.mark.parametrize("name", ["docker-compose.yml", "docker-compose.staging.yml", "quickstart/docker-compose.yml"])
def test_compose_files_have_no_repeated_keys(name):
    class Strict(yaml.SafeLoader):
        pass

    def _mapping(loader, node):
        keys = [loader.construct_object(key) for key, _ in node.value]
        assert len(keys) == len(set(map(str, keys))), f"{name}:{node.start_mark.line + 1} repeats a key"
        return yaml.SafeLoader.construct_mapping(loader, node, deep=True)

    Strict.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)
    data = yaml.load((Path(__file__).resolve().parents[1] / name).read_text(), Strict)  # noqa: S506
    for service in data["services"].values():
        for volume in service.get("volumes", []):
            source = volume.split(":")[0]
            assert source.startswith((".", "/", "$", "~")) or source in data["volumes"]


def test_all_quickstart_profiles_follow_the_current_enterprise_image():
    path = Path(__file__).resolve().parents[1] / "quickstart" / "docker-compose.yml"
    services = yaml.safe_load(path.read_text())["services"]
    for profile in ("db2", "oracle", "postgres", "mariadb"):
        service = services[f"mnemos-{profile}"]
        assert service["profiles"] == [profile]
        assert service["image"] == "${MNEMOS_ENTERPRISE_IMAGE:-ghcr.io/ncz-os/mnemos-enterprise:latest}"
        env = service["environment"]
        assert env["MNEMOS_PROFILE"] == "server"
        assert env["MNEMOS_AUTH_ENABLED"] == "true"
        assert env["MNEMOS_API_KEY"].startswith("${MNEMOS_API_KEY:?")
        assert (env["MNEMOS_EMBED_HTTP_URL"], env["MNEMOS_EMBED_HTTP_MODEL"], env["MNEMOS_EMBEDDING_DIM"]) == (
            "http://embed:8080/v1/embeddings",
            "bge-m3",
            "1024",
        )


@pytest.mark.asyncio
async def test_the_width_of_a_store_is_read_on_every_engine(store):  # noqa: F811
    try:
        await store.add("row", BGE)
        assert await stored_embedding_width(store.backend) == store.dim
    finally:
        await _clear(store)


def _embedder(store, model, fail_after=None):  # noqa: F811
    seen = []

    async def _embed(texts):
        if fail_after is not None and len(seen) >= fail_after:
            return [None for _ in texts]
        seen.extend(texts)
        return [tag_vector(_vector(store.dim, 0.5), VectorIdentity(model)) for _ in texts]

    return _embed


@pytest.mark.asyncio
async def test_reembed_moves_every_vector_and_can_be_repeated(store):  # noqa: F811
    try:
        rows = {await store.add(name, BGE) for name in ("a", "b", "c")}
        embed = _embedder(store, "acme-embed")
        dry = await reembed_store(store.backend, "acme-embed", embed_batch=embed)
        assert dry["applied"] is False and {r["model"] for r in (await store.records()).values()} == {BGE.model}
        stopped = await reembed_store(
            store.backend,
            "acme-embed",
            apply=True,
            batch_size=1,
            embed_batch=_embedder(store, "acme-embed", fail_after=2),
        )
        assert stopped["backfill"]["pending"] == 2
        done = await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=embed)
        assert (done["release"]["released"], done["backfill"]["embedded"], done["backfill"]["pending"]) == (0, 2, 0)
        records = await store.records()
        assert set(records) == rows and {r["model"] for r in records.values()} == {"acme-embed"}
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_reembed_changes_nothing_when_it_cannot_finish(store):  # noqa: F811
    try:
        await store.add("a", BGE)
        before = await store.records()
        with pytest.raises(RuntimeError, match="not acme-embed"):
            await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=_embedder(store, "other-embed"))
        with pytest.raises(RuntimeError, match="returned no vector"):
            await reembed_store(
                store.backend, "acme-embed", apply=True, embed_batch=_embedder(store, "acme-embed", fail_after=0)
            )
        if store.dim != BGE_M3.width:
            with pytest.raises(RuntimeError, match="new store"):
                embed = _embedder(store, BGE_M3.name)
                await reembed_store(store.backend, BGE_M3.name, apply=True, embed_batch=embed)
        await store.add("unattributed")
        with pytest.raises(RuntimeError, match="attribute-embeddings"):
            await reembed_store(store.backend, "acme-embed", apply=True, embed_batch=_embedder(store, "acme-embed"))
        assert await store.records() == before
    finally:
        await _clear(store)
