"""A vector is stored, compared or kept only when its model and width are established for the store.

SQLite always runs; the server arms need ``MNEMOS_TEST_<ENGINE>_DSN``. The
tests empty the store first, so a live arm needs ``MNEMOS_TEST_ALLOW_RESET=1``
on a disposable database.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.core.embedding_identity import (
    ProducerCheck,
    VectorIdentity,
    VectorRefused,
    admit_vector,
    check_matches,
    names_other_space,
    record_vector_model,
    tag_vector,
    vector_check,
    vector_space,
)
from mnemos.domain.embedding_attribution import reembed_store, release_vectors
from mnemos.persistence.stored_width import read_stored_vectors, recorded_spaces
from tests.test_conditional_embedding_mutations_live import _ROOT, _insert, backend_case  # noqa: F401

OLD = VectorIdentity("acme-embed@1")
NEW = VectorIdentity("acme-embed@2")


def _vector(dim: int, identity: VectorIdentity | None = None, lead: float = 1.0):
    return tag_vector([lead, 0.5, 0.25] + [0.0] * (dim - 3), identity)


class Store:
    def __init__(self, engine, backend, dim):
        self.engine, self.backend, self.dim = engine, backend, dim
        self.tag = uuid.uuid4().hex[:8]
        self.ids: list[str] = []

    @property
    def memories(self):
        return self.backend.memories

    async def execute(self, sql, *params):
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        async with self.backend.transactional() as tx:
            await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)

    async def row(self, name):
        memory_id = f"adm_{self.tag}_{name}"
        self.ids.append(memory_id)
        await _insert(self.backend, memory_id, f"text of {name}", self.dim)
        return memory_id

    async def write(self, memory_id, vector, *, backend=None, hold=0.0):
        """The sequence of every writer: admit, write, record, in one transaction."""
        backend = backend or self.backend
        async with backend.transactional() as tx:
            if not await admit_vector(backend.memories, tx, vector):
                return False
            await asyncio.sleep(hold)
            await backend.memories.upsert_memory_embedding(tx, memory_id, vector)
            await record_vector_model(backend.memories, tx, memory_id, vector)
        return True

    async def add(self, name, identity=None, *, lead=1.0):
        memory_id = await self.row(name)
        assert await self.write(memory_id, _vector(self.dim, identity, lead))
        return memory_id

    async def vectors(self):
        async with self.backend.transactional() as tx:
            listed = await self.memories.list_recorded_vectors(tx)
            unrecorded = await self.memories.list_vectors_without_model(tx)
        return set(listed) | set(unrecorded)


@pytest_asyncio.fixture
async def store(backend_case, monkeypatch):  # noqa: F811
    engine, backend, dim = backend_case
    monkeypatch.delenv("MNEMOS_EMBED_UNATTRIBUTED_ROWS", raising=False)
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)
    store = Store(engine, backend, dim)
    if engine != "sqlite":
        if os.getenv("MNEMOS_TEST_ALLOW_RESET") != "1":
            pytest.skip("needs a disposable database and MNEMOS_TEST_ALLOW_RESET=1")
        tables = ["memory_embedding_models", "memories"]
        if engine == "mariadb":
            tables.insert(1, "memory_embeddings")
        for table in tables:
            await store.execute("DELETE FROM " + table)
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")
    yield store
    for memory_id in store.ids:
        await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
        await store.execute("UPDATE memories SET archived_at = NULL, deleted_at = NULL WHERE id = ?", memory_id)
    async with backend.transactional() as tx:
        for memory_id in store.ids:
            await backend.memories.clear_memory_embedding(tx, memory_id)
            await backend.memories.delete_memory(tx, memory_id, visibility=_ROOT, request_kind="admin_purge")
    if engine != "sqlite":
        # The claim deliberately survives deletion of the last vector.
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")


@pytest.mark.asyncio
async def test_concurrent_first_writes_claim_one_model(store):
    ids = [await store.row(f"r{index}") for index in range(6)]
    second = None
    if store.engine == "sqlite":  # a second process
        from mnemos.persistence.sqlite import SqliteBackend

        second = SqliteBackend(
            str(store.backend._db_path),
            SimpleNamespace(database=SimpleNamespace(embedding_dim=store.dim)),
        )
        await second.open()
    try:
        outcomes = await asyncio.gather(
            *(
                store.write(
                    memory_id,
                    _vector(store.dim, OLD if index % 2 else NEW),
                    backend=second if second is not None and index % 2 else None,
                    hold=0.1,
                )
                for index, memory_id in enumerate(ids)
            ),
            return_exceptions=True,
        )
    finally:
        if second is not None:
            await second.close()
    failed = [item for item in outcomes if isinstance(item, BaseException)]
    assert not failed, failed
    assert len(await recorded_spaces(store.backend)) == 1
    assert sorted(outcomes) == [False] * 3 + [True] * 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("claimed", "other"),
    [
        (OLD, NEW),
        (VectorIdentity("acme-embed"), NEW),
        (NEW, VectorIdentity("acme-embed")),
        (VectorIdentity("nomic-embed-text-v1.5"), VectorIdentity("other-team/nomic-embed-text-v1.5")),
        (VectorIdentity("team/encoder@stable", "1"), VectorIdentity("team/encoder@stable", "2")),
    ],
)
async def test_another_publisher_version_or_revision_is_not_stored(store, claimed, other):
    await store.add("first", claimed)
    memory_id = await store.row("second")
    assert not await store.write(memory_id, _vector(store.dim, other))
    assert not await store.write(memory_id, _vector(store.dim))  # no model named
    assert await store.write(memory_id, _vector(store.dim, claimed))
    with pytest.raises(VectorRefused):
        async with store.backend.transactional() as tx:
            await record_vector_model(store.memories, tx, memory_id, _vector(store.dim), other)


@pytest.mark.asyncio
async def test_archived_and_deleted_rows_keep_the_claim_of_the_store(store):
    archived = await store.add("archived", OLD)
    deleted = await store.add("deleted", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", archived)
    await store.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", deleted)
    live = await store.row("live")
    assert not await store.write(live, _vector(store.dim, NEW))
    assert await store.write(live, _vector(store.dim, OLD))
    assert await recorded_spaces(store.backend) == ("acme-embed@1",)


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["archived_at", "deleted_at"])
async def test_an_unattributed_inactive_vector_still_needs_its_model_named(store, column):
    memory_id = await store.add("legacy")
    await store.execute(f"UPDATE memories SET {column} = CURRENT_TIMESTAMP WHERE id = ?", memory_id)
    stored = await read_stored_vectors(store.backend)
    assert stored.populated and stored.spaces == ()
    async with store.backend.transactional() as tx:
        assert memory_id in await store.memories.list_vectors_without_model(tx)


async def _embed_new(texts, dim):
    return [_vector(dim, NEW, lead=2.0) for _ in texts]


@pytest.mark.asyncio
async def test_reembed_clears_nothing_the_database_cannot_replace(store, monkeypatch):
    await store.add("a", OLD)
    before = await store.vectors()
    monkeypatch.setattr(store.memories, "unstorable_vector", lambda vector: "over the cap")
    with pytest.raises(RuntimeError, match="over the cap"):
        await reembed_store(
            store.backend, "acme-embed@2", apply=True, embed_batch=lambda texts: _embed_new(texts, store.dim)
        )
    with pytest.raises(RuntimeError, match="over the cap"):
        await release_vectors(
            store.backend, "acme-embed@2", apply=True, embed_batch=lambda texts: _embed_new(texts, store.dim)
        )
    assert await store.vectors() == before and await recorded_spaces(store.backend) == ("acme-embed@1",)


@pytest.mark.asyncio
async def test_reembed_replaces_a_vector_its_record_does_not_describe(store):
    moved = await store.add("moved", OLD)
    stale = await store.add("stale", OLD)
    await store.execute("UPDATE memory_embedding_models SET vector_check = ? WHERE memory_id = ?", "0:", stale)

    kept = await release_vectors(store.backend, "acme-embed@2", apply=True, space="acme-embed@2")
    assert kept["released"] == 1
    async with store.backend.transactional() as tx:
        # The stale vector keeps its record, so it is not searched as the new model.
        assert stale in await store.memories.fetch_embedding_models(tx, [stale])

    result = await reembed_store(
        store.backend, "acme-embed@2", apply=True, embed_batch=lambda texts: _embed_new(texts, store.dim)
    )
    assert result["unverified"] == 0 and result["backfill"]["embedded"] == 2
    async with store.backend.transactional() as tx:
        records = await store.memories.fetch_embedding_models(tx, [moved, stale])
    assert {item["vector_space"] for item in records.values()} == {"acme-embed@2"}


@pytest.mark.asyncio
async def test_sqlite_holds_one_width(tmp_path, monkeypatch):
    from mnemos.persistence.sqlite import SqliteBackend

    async def opened(width):
        monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", str(width))
        backend = SqliteBackend(
            str(tmp_path / "widths.sqlite3"), SimpleNamespace(database=SimpleNamespace(embedding_dim=width))
        )
        await backend.open()
        return backend

    backend = await opened(8)
    try:
        first = Store("sqlite", backend, 8)
        await first.add("a", OLD)
        second = await first.row("b")
        # A process that resolved another width, whether or not its open is refused.
        monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "12")
        assert not await first.write(second, _vector(12, OLD))
        assert not await first.write(second, _vector(12))
    finally:
        await backend.close()


def test_a_large_component_read_back_in_32_bits_still_matches():
    written = [10000.0003, 0.5, -20000.0009]
    assert check_matches(vector_check(written), [10000.0, 0.5, -20000.0])
    assert not check_matches(vector_check(written), [10000.5, 0.5, -20000.0])


def test_names_of_other_models_stay_apart():
    assert names_other_space("other-team/nomic-embed-text-v1.5", "nomic-embed-text")
    assert not names_other_space("nomic-ai/nomic-embed-text-v1.5", "nomic-embed-text")
    assert vector_space("team/encoder@stable", "1") != vector_space("team/encoder@stable", "2")
    assert vector_space("team/encoder@stable@1") == vector_space("team/encoder@stable", "1")


@pytest.mark.parametrize(
    "pins",
    [{"store_space": "acme-embed@1"}, {"pinned_space": "acme-embed@1"}],
)
def test_an_answer_outside_the_store_settles_nothing(pins):
    check = ProducerCheck("acme-embed", **pins)
    with pytest.raises(ValueError, match="acme-embed@1"):
        check.check("acme-embed@2")
    assert not check.settled
    identity = check.check("acme-embed@1")
    check.settle("acme-embed@1", identity, 8)
    assert vector_space(identity.model) == "acme-embed@1"


def test_an_unversioned_store_takes_no_versioned_answer():
    check = ProducerCheck("nomic-embed-text", store_space="nomic-embed-text")
    with pytest.raises(ValueError):
        check.check("nomic-embed-text-v1.5")
    assert vector_space(check.check(None).model) == "nomic-embed-text"


def test_another_checksum_cannot_stand_in_for_a_built_in_file(monkeypatch, caplog):
    from mnemos.core.embedding_presets import DEFAULT_PRESET
    from mnemos.runtime import embed_model_fetch as fetch

    path = f"/models/{DEFAULT_PRESET.filename}"
    monkeypatch.setattr(fetch, "embed_model_path_env", lambda: path, raising=False)
    monkeypatch.setattr(fetch, "embed_model_url_env", lambda: "https://mirror.invalid/model", raising=False)
    monkeypatch.setattr(fetch, "embed_model_sha256_env", lambda: "0" * 64, raising=False)
    assert fetch.fetch_target() is None
    monkeypatch.setattr(fetch, "embed_model_sha256_env", lambda: DEFAULT_PRESET.sha256, raising=False)
    target = fetch.fetch_target()
    assert target is None or (target.sha256, target.size) == (DEFAULT_PRESET.sha256, DEFAULT_PRESET.size)


@pytest.mark.parametrize(("wanted", "present"), [("AUTO", True), ("CPU", True), ("GPU.1", False), ("NPU", False)])
def test_the_configured_openvino_device_must_exist(monkeypatch, wanted, present):
    from mnemos.core import config

    monkeypatch.setattr(config, "_openvino_devices", lambda: ("CPU",))
    monkeypatch.setenv("MNEMOS_EMBED_OV_DEVICE", wanted)
    assert config._openvino_device_present() is present


def test_a_long_peer_model_name_is_noted_within_the_column():
    from mnemos.domain.federation import _bounded_model_note

    first, second = _bounded_model_note("a" * 300 + "@1"), _bounded_model_note("a" * 300 + "@2")
    assert len(first) <= 200 and first != second
    assert _bounded_model_note("bge-m3") == "bge-m3"
