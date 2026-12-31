"""Settings, upgrades and imports keep the vectors of a store in one space."""

from __future__ import annotations

import array
import asyncio
import base64
import os
import re
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from mnemos.core.embedding_identity import (
    VectorIdentity,
    known_width,
    names_other_space,
    space_satisfies,
    tag_vector,
    vector_space,
)
from mnemos.persistence.version_snapshot import branch_row_id
from tests.test_federation_replica_fence import LOCAL_ID, PEER, backend, memory  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "mnemos" / "db_migrations"


def test_http_upgrade_notes_cover_recovery_and_width_changes():
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    guidance = changelog.split("**Upgrade guidance for HTTP embedding fallback.**", 1)[1].split("\n- **", 1)[0]
    assert "mnemos db backfill-embeddings --apply" in guidance
    assert all(f"`{model}`" in guidance and known_width(model) == 1024 for model in ("bge-m3", "bge-large-en-v1.5"))
    assert "new store" in guidance and "same width" in guidance


# ── names ────────────────────────────────────────────────────────────────────


def test_publishers_tags_and_versions_are_not_merged():
    assert vector_space("BAAI/bge-m3") == vector_space("bge-m3:q8_0") == "bge-m3"
    assert vector_space("acme/bge-m3") != "bge-m3"
    assert vector_space("acme-embed:v1") != vector_space("acme-embed:v2")
    assert vector_space("acme-embed", "1") != vector_space("acme-embed", "2")
    assert vector_space("nomic-embed-text", "1.5") == "nomic-embed-text-v1.5"
    assert known_width("acme/bge-m3") == 1024


def test_a_pin_without_a_version_accepts_a_stated_one_only_of_its_model():
    assert space_satisfies(vector_space("acme-embed", "2"), vector_space("acme-embed"))
    assert not space_satisfies(vector_space("other-embed", "2"), vector_space("acme-embed"))
    assert not space_satisfies(None, "acme-embed")


def test_two_versions_of_a_known_model_contradict_each_other():
    assert names_other_space("nomic-embed-text-v1", "nomic-embed-text-v1.5")
    assert names_other_space("acme-embed:v1", "acme-embed:v2")
    assert not names_other_space("nomic-embed-text", "nomic-embed-text-v1.5")


# ── the default width ────────────────────────────────────────────────────────


@pytest.fixture
def settings_env(monkeypatch):
    for name in ("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM", "MNEMOS_EMBED_SPACE_MODEL", "MNEMOS_EMBED_HTTP_MODEL"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_the_default_width_is_the_producing_models(settings_env):
    from mnemos.core.config import _default_embedding_dim

    settings_env.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    settings_env.setenv("MNEMOS_EMBED_MODEL_PATH", "/models/nomic-embed-text-v1.5.Q8_0.gguf")
    settings_env.setenv("MNEMOS_EMBED_HTTP_MODEL", "bge-m3")
    assert _default_embedding_dim() == 768
    settings_env.setenv("MNEMOS_EMBED_BACKEND", "http")
    assert _default_embedding_dim() == 1024
    settings_env.setenv("MNEMOS_EMBEDDING_DIM", "384")
    assert _default_embedding_dim() == 384


# ── federation ───────────────────────────────────────────────────────────────

FINGERPRINT = {"embed_model": "bge-m3", "embed_dim": 3}


def _event(seq, content="replica facts", vector=(1.0, 0.0, 0.0), updated="2020-01-01T00:00:00Z"):
    event = memory(seq, content) | {"updated": updated}
    if vector is not None:
        event |= {
            "embedding": base64.b64encode(array.array("f", vector).tobytes()).decode(),
            "embedding_model": "bge-m3",
            "embedding_dim": 3,
            "embedding_model_source": "recorded",
        }
    return event


async def _apply(store, event, **kwargs):
    from mnemos.domain.federation import _store_memories

    async with store.transactional() as tx:
        return await _store_memories(store.federation, tx, PEER, [event], local_fingerprint=FINGERPRINT, **kwargs)


def _without_journal(monkeypatch):
    """No sequence fence: a repeated event reaches the row."""
    from mnemos.persistence import federation_journal

    monkeypatch.setattr(federation_journal, "supports_journal", lambda _tx: False)


async def _record(backend):  # noqa: F811
    async with backend.transactional() as tx:
        records = await backend.memories.fetch_embedding_models(tx, [LOCAL_ID])
        pending = await backend.memories.count_pending_embeddings(tx)
    return (records.get(LOCAL_ID) or {}).get("model"), pending


@pytest.mark.asyncio
@pytest.mark.parametrize("producer", ["http", "llamacpp"])
async def test_a_peer_supplies_content_while_the_producer_identity_is_open(
    backend, monkeypatch, producer  # noqa: F811
):
    from mnemos.core import config
    from mnemos.domain import federation
    from mnemos.persistence.stored_width import claimed_space
    from mnemos.runtime import embedder

    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", producer)
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder-v2")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", "/models/encoder-v2.gguf")
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)
    monkeypatch.setattr(embedder, "_embedder", None)
    with monkeypatch.context() as settings:
        settings.setattr(config, "get_settings", lambda: SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        local = await federation._store_fingerprint(backend)
    event = _event(1) | {"embedding_model": "encoder-v2"}
    async with backend.transactional() as tx:
        assert await federation._store_memories(
            backend.federation, tx, PEER, [event], backend=backend, local_fingerprint=local
        ) == (1, 0)
    assert await _record(backend) == (None, 1)
    assert await claimed_space(backend) is None

    monkeypatch.setattr(embedder, "producer_identity", lambda: VectorIdentity("encoder-v2", "3"))
    with monkeypatch.context() as settings:
        settings.setattr(config, "get_settings", lambda: SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
        local = await federation._store_fingerprint(backend)
    assert local["embed_model"] == "encoder-v2@3"
    update = _event(2, "updated facts", updated="2020-01-02T00:00:00Z") | {"embedding_model": "encoder-v2@3"}
    async with backend.transactional() as tx:
        assert await federation._store_memories(
            backend.federation, tx, PEER, [update], backend=backend, local_fingerprint=local
        ) == (0, 1)
    assert await _record(backend) == ("encoder-v2@3", 0)
    assert await claimed_space(backend) == "encoder-v2@3"


@pytest.mark.asyncio
async def test_a_replayed_event_does_not_replace_a_newer_vector(backend, monkeypatch):  # noqa: F811
    _without_journal(monkeypatch)
    await _apply(backend, _event(1), backend=backend)
    assert await _record(backend) == ("bge-m3", 0)
    local = tag_vector([0.0, 1.0, 0.0], VectorIdentity("bge-m3-Q8_0.gguf"))
    async with backend.transactional() as tx:
        await backend.memories.clear_memory_embedding(tx, LOCAL_ID)
        revision = await backend.memories.fetch_memory_content_revision(tx, LOCAL_ID)
        assert await backend.memories.fill_pending_embedding(tx, LOCAL_ID, local, revision=revision)
    assert await _apply(backend, _event(1), backend=backend) == (0, 0)
    assert await _record(backend) == ("bge-m3-Q8_0.gguf", 0)


@pytest.mark.asyncio
async def test_a_replayed_event_fills_a_row_without_a_vector(backend, monkeypatch):  # noqa: F811
    _without_journal(monkeypatch)
    await _apply(backend, _event(1, vector=None), backend=backend)
    assert await _record(backend) == (None, 1)
    await _apply(backend, _event(1), backend=backend)
    assert await _record(backend) == ("bge-m3", 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("caller", ["backend", "vector_repo"])
async def test_changed_content_does_not_keep_the_old_vector(backend, caller):  # noqa: F811
    await _apply(backend, _event(1), backend=backend)
    update = _event(2, "other facts", vector=None, updated="2020-01-02T00:00:00Z")
    kwargs = {"backend": backend} if caller == "backend" else {"vector_repo": backend.memories}
    assert await _apply(backend, update, **kwargs) == (0, 1)
    assert await _record(backend) == (None, 1)


@pytest.mark.asyncio
async def test_a_storage_error_while_copying_a_vector_ends_the_batch(backend, monkeypatch):  # noqa: F811
    async def broken(*_args, **_kwargs):
        raise RuntimeError("storage unavailable")

    monkeypatch.setattr(backend.memories, "upsert_memory_embedding", broken)
    with pytest.raises(RuntimeError, match="storage unavailable"):
        await _apply(backend, _event(1), backend=backend)
    async with backend.transactional() as tx:
        assert await backend.memories.fetch_memory_content_revision(tx, LOCAL_ID) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("payload", ["not base64!", base64.b64encode(b"\x00" * 5).decode()])
async def test_an_unreadable_vector_is_declined_and_the_row_kept(backend, payload):  # noqa: F811
    assert await _apply(backend, _event(1) | {"embedding": payload}, backend=backend) == (1, 0)
    assert await _record(backend) == (None, 1)


def test_the_fingerprint_names_the_producing_model(settings_env):
    from mnemos.domain.federation import _local_embedding_fingerprint, fingerprint_mismatch_reason

    settings_env.setenv("MNEMOS_EMBED_BACKEND", "openvino")
    settings_env.setenv("MNEMOS_EMBED_OV_MODEL_ID", "BAAI/bge-m3")
    settings_env.setenv("MNEMOS_EMBED_HTTP_MODEL", "nomic-embed-text-v1.5")
    assert _local_embedding_fingerprint()["embed_model"] == "BAAI/bge-m3"
    settings_env.setenv("MNEMOS_EMBED_SPACE_MODEL", "bge-m3")
    assert _local_embedding_fingerprint()["embed_model"] == "bge-m3"
    settings_env.setenv("MNEMOS_EMBED_SPACE_MODEL", "bge-m3@3")
    assert _local_embedding_fingerprint()["embed_model"] is None

    local = {"embed_model": "bge-m3", "embed_dim": 1024}
    assert fingerprint_mismatch_reason(local, {"embed_model": "BAAI/bge-m3", "embed_dim": 1024}) is None
    assert fingerprint_mismatch_reason(local, {"embed_model": "BAAI/bge-m3", "embed_dim": 512})
    assert fingerprint_mismatch_reason(local, {"embed_model": "nomic-embed-text-v1.5", "embed_dim": 1024})


# ── bundle import ────────────────────────────────────────────────────────────


def test_a_bundle_vector_the_store_cannot_hold_is_left_out(monkeypatch):
    import asyncio

    from mnemos.portability.charon import EMBEDDING_IDENTITY_KEY, _accepted_spaces, _vector_fits
    from mnemos.runtime import embedder

    def row(model, version=None):
        return {EMBEDDING_IDENTITY_KEY: {"model": model, "model_version": version}}

    def fits(vector, base_row, width=768):
        # A store without vectors: only the settings say which model it is for.
        spaces = asyncio.run(_accepted_spaces(SimpleNamespace(memories=object())))
        return _vector_fits(vector, base_row, width, spaces)

    vector = [1.0] + [0.0] * 767
    monkeypatch.setattr(embedder, "_embedder", None)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "openvino")
    monkeypatch.setenv("MNEMOS_EMBED_OV_MODEL_ID", "nomic-embed-text-v1.5")
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)
    assert fits(vector, row("nomic-embed-text-v1.5"))
    assert not fits(vector, None, None)
    assert not fits(vector + [0.0], row("nomic-embed-text-v1.5"))
    assert not fits([1e39, *vector[1:]], row("nomic-embed-text-v1.5"))
    assert not fits(None, row("nomic-embed-text-v1.5"))
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "bge-m3")
    assert not fits(vector, row("nomic-embed-text-v1.5"))
    monkeypatch.setenv("MNEMOS_EMBED_OV_MODEL_ID", "bge-m3")
    assert fits(vector + [0.0] * 256, row("BAAI/bge-m3"), 1024)
    # A pin that names no version accepts a stated one; a pinned version does not accept another.
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "acme-embed")
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "acme-embed")
    monkeypatch.setattr(embedder, "producer_identity", lambda: VectorIdentity("acme-embed", "2"))
    assert fits(vector, row("acme-embed", "2"))
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "acme-embed@1")
    assert not fits(vector, row("acme-embed", "2"))


# ── migrations and upgrade ───────────────────────────────────────────────────


def test_a_branch_key_always_fits_its_column():
    assert branch_row_id("mem_1", "main") == "mem_1:main"
    long = branch_row_id("m" * 100, "main")
    assert len(long.encode()) <= 100 and long == branch_row_id("m" * 100, "main") != branch_row_id("m" * 100, "dev")
    assert len(branch_row_id("\u00e9" * 60, "main").encode()) <= 100


class _ShapeConn:
    """Records statements and transaction borders of the column resize."""

    def __init__(self, rows, types=("vector(768)",)):
        self.rows, self.types, self.log = rows, list(types), []

    async def fetchval(self, query, *_args):
        if "format_type" in query:
            return self.types.pop(0) if len(self.types) > 1 else self.types[0]
        if "COUNT(*)" in query:
            self.log.append("count")
            return self.rows
        return "hnsw"

    async def execute(self, statement, *_args):
        self.log.append(" ".join(statement.split()[:2]))

    @asynccontextmanager
    async def transaction(self):
        self.log.append("begin")
        try:
            yield
        finally:
            self.log.append("end")


def test_the_empty_column_is_counted_and_resized_under_one_lock():
    from mnemos.persistence.schema import EmbeddingDimMismatch
    from mnemos.persistence.schema import _ensure_postgres_embedding_shape

    conn = _ShapeConn(0)
    asyncio.run(_ensure_postgres_embedding_shape(conn, 1024))
    assert conn.log[:6] == ["begin", "LOCK TABLE", "count", "DROP INDEX", "ALTER TABLE", "end"]
    conn = _ShapeConn(2)
    with pytest.raises(EmbeddingDimMismatch):
        asyncio.run(_ensure_postgres_embedding_shape(conn, 1024))
    assert not {"DROP INDEX", "ALTER TABLE"} & set(conn.log)
    # Another process resized the column and stored vectors meanwhile.
    conn = _ShapeConn(2, ("vector(768)", "vector(1024)"))
    asyncio.run(_ensure_postgres_embedding_shape(conn, 1024))
    assert not {"DROP INDEX", "ALTER TABLE"} & set(conn.log)


def test_the_db2_timestamp_migration_reports_what_fails():
    sql = (MIGRATIONS / "migrations_db2" / "0095_deletion_log_timestamps.sql").read_text()
    code = re.sub(r"--.*", "", sql)
    assert "CONTINUE HANDLER" not in code and "SQLEXCEPTION" not in code
    assert "REORG_PENDING" in code and "SET DEFAULT CURRENT TIMESTAMP" in code


def test_oracle_adds_each_object_in_a_block_of_its_own():
    sql = (MIGRATIONS / "migrations_oracle" / "0098_embedding_vector_space.sql").read_text()
    blocks = [block for block in sql.split("\n/\n") if "EXECUTE IMMEDIATE" in block]
    assert len(blocks) == 5 and all(block.count("EXECUTE IMMEDIATE") == 1 for block in blocks)


@pytest.mark.parametrize(("alias", "expected"), [("ORACLE_DSN", "oracle"), ("DB2_DSN", "db2")])
def test_an_upgrade_recognizes_the_backend_the_server_would_use(monkeypatch, tmp_path, alias, expected):
    from mnemos.installer.__main__ import _resolve_runtime_backend

    for name in list(os.environ):
        if name.startswith(("PG_", "MNEMOS_", "DATABASE_")) or name in ("ORACLE_DSN", "DB2_DSN"):
            monkeypatch.delenv(name, raising=False)
    config = SimpleNamespace(profile="server")
    monkeypatch.setenv("PG_HOST", "localhost")
    assert _resolve_runtime_backend(config, repo_path=str(tmp_path)) == "postgres"
    monkeypatch.setenv(alias, f"{expected}://db.example/x")
    assert _resolve_runtime_backend(config, repo_path=str(tmp_path)) == expected
    monkeypatch.setenv("MNEMOS_PERSISTENCE_BACKEND", "postgres")
    assert _resolve_runtime_backend(config, repo_path=str(tmp_path)) == "postgres"


def test_the_installer_gives_new_objects_to_the_schema_owner(monkeypatch):
    from mnemos.installer import db
    from mnemos.installer.wizard import Config

    sent = []
    monkeypatch.setattr(db, "_psql_superuser", lambda sql, **kwargs: (0, sent.append(sql) or "", ""))
    paths = sorted((MIGRATIONS / "migrations").glob("009*.sql"))
    assert db._align_postgres_ownership(Config(profile="server"), paths)
    assert "'memory_embedding_models'" in sent[0] and "'embedding_model_forget_fn()'" in sent[0]
    assert "NOT r.rolsuper" in sent[0] and "NOT p.prosecdef" in sent[0]
    monkeypatch.setattr(db, "_psql_superuser", lambda sql, **kwargs: (1, "", "refused"))
    assert not db._align_postgres_ownership(Config(profile="server"), paths)


def test_installer_ownership_uses_known_function_types():
    from mnemos.installer import db

    assert db._created_function_signatures("CREATE FUNCTION f(x int, y TEXT)") == {"f(integer, text)"}
    with pytest.raises(ValueError, match="Unsupported argument type"):
        db._created_function_signatures("CREATE FUNCTION f(x unknown_type)")


def test_a_replica_needs_the_columns_search_reads():
    from mnemos.persistence.postgres import _REPLICA_REQUIRED_COLUMNS, verify_postgres_replica_schema
    from tests.test_replica_mode import _make_backend, _require_tables

    replica = _make_backend(recovery=True)
    _require_tables(replica._pool.conn)
    replica._pool.conn.columns = set()
    with pytest.raises(RuntimeError, match=r"memory_embedding_models\.vector_space"):
        asyncio.run(verify_postgres_replica_schema(replica._pool, None))
    replica._pool.conn.columns = {(t, c) for t, names in _REPLICA_REQUIRED_COLUMNS.items() for c in names}
    asyncio.run(verify_postgres_replica_schema(replica._pool, None))
