"""A new store's stated width has to be one the model in use can produce."""

from __future__ import annotations

import pytest

from mnemos.core import config
from mnemos.core.lifecycle import _refuse_contradiction
from mnemos.persistence.stored_width import StoredVectors, StoredVectorsError


@pytest.fixture
def llamacpp_host(monkeypatch: pytest.MonkeyPatch):
    for name in ("MNEMOS_EMBED_MODEL", "MNEMOS_EMBED_MODEL_PATH", "MNEMOS_EMBED_SPACE_MODEL", "MNEMOS_EMBED_HTTP_URL"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    yield
    config.set_store_embedding_dim(None)


def _open_new_store(width: int) -> None:
    config.set_store_embedding_dim(width)
    _refuse_contradiction(StoredVectors(), width, None, config.embed_producer_model_env())


def test_new_store_width_without_a_matching_local_model_is_refused(llamacpp_host: None) -> None:
    with pytest.raises(StoredVectorsError, match="the configured width is 512"):
        _open_new_store(512)


@pytest.mark.parametrize("width", [768, 1024])
def test_new_store_width_of_a_local_preset_opens(llamacpp_host: None, width: int) -> None:
    _open_new_store(width)


@pytest.mark.parametrize("source", ["MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM", "toml"])
def test_installer_checks_local_width_before_database_setup(llamacpp_host, monkeypatch, tmp_path, source, capsys):
    import secrets
    from types import SimpleNamespace

    from mnemos.installer import __main__ as installer
    from mnemos.installer import db, detect

    for key in ("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM"):
        monkeypatch.delenv(key, raising=False)
    path = tmp_path / "config.toml"
    monkeypatch.setenv("MNEMOS_PROFILE", "server")
    monkeypatch.setenv("MNEMOS_DB_PASSWORD", secrets.token_hex(12))
    monkeypatch.setenv("MNEMOS_CONFIG_PATH", str(path))
    upgrade = source == "toml"
    if upgrade:
        path.write_text('[database]\nbackend = "postgres"\nembedding_dim = 512\n')
    else:
        monkeypatch.setenv(source, "512")
    args = SimpleNamespace(profile=None, check=False, upgrade=upgrade, with_components=None, unattended=True)
    monkeypatch.setattr(installer, "_parse_args", lambda: args)
    monkeypatch.setattr(installer, "_default_repo_path", lambda: str(tmp_path))
    monkeypatch.setattr(installer, "_has_dsn_config", lambda path: False)
    monkeypatch.setattr(installer, "_resolve_runtime_backend", lambda cfg, path: "postgres")
    monkeypatch.setattr(detect, "detect", lambda: SimpleNamespace(python_ok=True))
    monkeypatch.setattr(detect, "print_summary", lambda info: None)
    monkeypatch.setattr(db, "run_migrations", lambda cfg: pytest.fail("unexpected migration"))
    monkeypatch.setattr(installer, "_install_is_fresh", lambda *args: pytest.fail("unexpected database check"))
    assert installer.main() == 1
    assert "512 dimensions" in capsys.readouterr().err
    assert path.exists() == upgrade


@pytest.mark.parametrize("width", [768, 1024])
def test_installer_accepts_a_matching_local_preset(llamacpp_host, width):
    from mnemos.installer.__main__ import _embedding_width_error
    from mnemos.installer.wizard import Config

    assert _embedding_width_error(Config(embedding_dim=width, embedding_dim_stated=True)) is None


def test_installer_accepts_an_explicit_512_dimensional_producer(llamacpp_host, monkeypatch):
    from mnemos.installer.__main__ import _embedding_width_error
    from mnemos.installer.wizard import Config

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "512")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "/models/bge-small-zh-v1.5.gguf")
    assert _embedding_width_error(Config(embedding_dim=512, embedding_dim_stated=True)) is None


@pytest.mark.parametrize("stated", [False, True])
@pytest.mark.parametrize("sqlite", [False, True])
def test_installer_keeps_a_shortened_endpoint_width(llamacpp_host, monkeypatch, stated, sqlite):
    from mnemos.installer.__main__ import _apply_embedding_dim_from_env
    from mnemos.installer.db import _check_existing_vectors
    from mnemos.installer.wizard import Config

    for key in ("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM", "MNEMOS_EMBED_BACKEND"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", "endpoint")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_URL", "http://embed.test/v1/embeddings")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text-v1.5")
    cfg = Config(embedding_dim=512, embedding_dim_stated=True) if stated else Config()
    _apply_embedding_dim_from_env(cfg)
    assert cfg.embedding_dim_stated is stated
    stored = StoredVectors(width=512, populated=True, claim="nomic-embed-text-v1.5")
    _check_existing_vectors(cfg, stored, sqlite=sqlite)
    assert cfg.embedding_dim == 512


@pytest.mark.parametrize("backend", ["postgres", "mysql", "mariadb"])
@pytest.mark.asyncio
async def test_a_claim_with_only_archived_vectors_keeps_its_width(llamacpp_host, monkeypatch, backend):
    from mnemos.core import lifecycle

    async def read_store(settings):
        return StoredVectors(width=768, claim="encoder")

    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "1024")
    monkeypatch.setattr(lifecycle, "_select_persistence_backend", lambda settings: backend)
    monkeypatch.setattr(lifecycle, "_stored_vectors", read_store)
    with pytest.raises(StoredVectorsError, match="1024 dimensions.*768"):
        await lifecycle.settle_embedding_store(config.get_settings())


@pytest.mark.parametrize("choice", ["", "endpoint"])
def test_an_http_producer_needs_a_model_name(llamacpp_host, monkeypatch, choice):
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL", choice)
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_URL", "http://embed.test/v1/embeddings")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "  ")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "768")
    assert "MNEMOS_EMBED_HTTP_MODEL" in config.embed_model_choice_error()


@pytest.mark.parametrize("sqlite", [False, True])
def test_installer_checks_inherited_width_before_any_model_record(llamacpp_host, monkeypatch, sqlite):
    from mnemos.installer.db import _check_existing_vectors
    from mnemos.installer.wizard import Config

    stored = StoredVectors(width=512)
    cfg = Config()
    with pytest.raises(ValueError, match="512 dimensions"):
        _check_existing_vectors(cfg, stored, sqlite=sqlite)
    assert cfg.embedding_dim == 1024
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "/models/bge-small-zh-v1.5.gguf")
    _check_existing_vectors(cfg, stored, sqlite=sqlite)
    assert cfg.embedding_dim == 512


def test_postgres_reconciliation_checks_a_newly_inherited_width(llamacpp_host, monkeypatch, capsys):
    from mnemos.installer import db
    from mnemos.installer.wizard import Config

    def inspect(sql, **kwargs):
        if "format_type" in sql:
            return 0, "vector(512)", ""
        assert sql.startswith("SELECT EXISTS")
        return 0, "t", ""

    monkeypatch.setattr(db, "_psql_superuser", inspect)
    monkeypatch.setattr(db, "_ensure_postgres_embedding_hnsw_index", lambda cfg: pytest.fail("unexpected index work"))
    cfg = Config()
    assert not db._alter_postgres_embedding_dim(cfg, cfg.embedding_dim)
    assert "cannot produce 512 dimensions" in capsys.readouterr().err
    assert cfg.embedding_dim == 1024
