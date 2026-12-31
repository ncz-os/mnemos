"""Vectors of different models stay apart, on every persistence backend.

SQLite always runs. The other five arms need a disposable database service
(``MNEMOS_TEST_<ENGINE>_DSN``) and skip without one. The width is the one the
database already has. Several tests count every vector in the store, so with
``MNEMOS_TEST_ALLOW_RESET=1`` a shared database is emptied before each test;
without it, give these tests a database of their own.
"""

from __future__ import annotations

import base64
import importlib
import os
import uuid
from types import SimpleNamespace

import pytest
import pytest_asyncio

from mnemos.core.embedding_identity import (
    ATTRIBUTION_STATED,
    KNOWN_MODEL_WIDTHS,
    VectorIdentity,
    identity_record,
    tag_vector,
)
from mnemos.domain.embedding_attribution import attribute_vectors, release_vectors
from tests.test_conditional_embedding_mutations_live import _ROOT, _insert, backend_case  # noqa: F401

DIM = 8  # SQLite, and a live database these tests create
BGE = VectorIdentity("bge-m3")
NOMIC = VectorIdentity("nomic-embed-text-v1.5.Q8_0.gguf")


def _vector(dim: int = DIM, lead: float = 1.0) -> list[float]:
    return [lead, 0.5, 0.25] + [0.0] * (dim - 3)


class Store:
    """Rows of one test, removed when it ends."""

    def __init__(self, engine, backend, dim=DIM):
        self.engine, self.backend, self.dim, self.ids = engine, backend, dim, []
        self.tag = uuid.uuid4().hex[:8]

    async def add(self, name, identity=None, *, vector=None, embed=True):
        memory_id = f"vs_{self.tag}_{name}"
        self.ids.append(memory_id)
        await _insert(self.backend, memory_id, f"text of {name}", self.dim)
        if embed:
            vector = vector or _vector(self.dim)
            async with self.backend.transactional() as tx:
                await self.backend.memories.upsert_memory_embedding(tx, memory_id, vector)
                await self.record(tx, memory_id, vector, identity)
        return memory_id

    async def record(self, tx, memory_id, vector, identity, **options):
        """Arrange a stored state: the record is written without admission.

        A store of several models is what earlier releases left behind; no
        writer makes one now.
        """
        record = None if identity is None else identity_record(vector, identity, **options)
        await self.backend.memories.record_embedding_model(tx, memory_id, record)

    async def search(self, identity):
        async with self.backend.transactional() as tx:
            rows = await self.backend.memories.semantic_search(
                tx, embedding=tag_vector(_vector(self.dim), identity), limit=50, visibility=_ROOT
            )
        return {row["id"] for row in rows} & set(self.ids)

    async def records(self):
        async with self.backend.transactional() as tx:
            return await self.backend.memories.fetch_embedding_models(tx, self.ids)

    async def execute(self, sql, *params):
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        async with self.backend.transactional() as tx:
            await _Ops(tx, transaction_dialect(tx)).execute(sql, *params)


@pytest_asyncio.fixture
async def store(backend_case):  # noqa: F811
    engine, backend, dim = backend_case
    store = Store(engine, backend, dim)
    reset = engine != "sqlite" and os.getenv("MNEMOS_TEST_ALLOW_RESET") == "1"
    if reset:
        for table in ("memory_embedding_models", *(("memory_embeddings",) if engine == "mariadb" else ()), "memories"):
            await store.execute("DELETE FROM " + table)
        # The records of these tests are written without admission, as in a store that has no claim yet.
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")
    yield store
    if reset:
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")


@pytest.fixture(autouse=True)
def _defaults(monkeypatch):
    monkeypatch.delenv("MNEMOS_EMBED_UNATTRIBUTED_ROWS", raising=False)
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL", raising=False)


async def _clear(store):
    # Some backends keep a deleted row; its record must not reach the next test.
    for memory_id in store.ids:
        await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
        # An archived row is not found by the deletion below.
        await store.execute("UPDATE memories SET archived_at = NULL WHERE id = ?", memory_id)
    async with store.backend.transactional() as tx:
        for memory_id in store.ids:
            await store.backend.memories.clear_memory_embedding(tx, memory_id)
            await store.backend.memories.delete_memory(tx, memory_id, visibility=_ROOT, request_kind="admin_purge")


@pytest.mark.asyncio
async def test_the_record_holds_space_dimension_and_attribution(store):
    try:
        recorded = await store.add("a", NOMIC)
        await store.add("b")
        stated = await store.add("c", embed=False)
        async with store.backend.transactional() as tx:
            await store.backend.memories.upsert_memory_embedding(tx, stated, _vector(store.dim))
            await store.record(tx, stated, _vector(store.dim), BGE, attribution=ATTRIBUTION_STATED)
        records = await store.records()
        assert set(records) == {recorded, stated}
        assert records[recorded]["model"] == NOMIC.model
        assert records[recorded]["vector_space"] == "nomic-embed-text-v1.5"
        assert records[recorded]["dimension"] == store.dim and records[recorded]["attribution"] == "recorded"
        assert records[stated]["attribution"] == "stated"
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_a_search_leaves_out_other_models(store, monkeypatch, caplog):
    try:
        same = await store.add("same", VectorIdentity("bge-m3-Q8_0.gguf"))
        other = await store.add("other", NOMIC)
        unknown = await store.add("unknown")
        assert await store.search(BGE) == {same, unknown}
        assert "left out of semantic search" in caplog.text
        assert await store.search(NOMIC) == {other, unknown}
        # A query that names no model is searched as before.
        assert await store.search(None) == {same, other, unknown}
        monkeypatch.setenv("MNEMOS_EMBED_UNATTRIBUTED_ROWS", "exclude")
        assert await store.search(BGE) == {same}
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_the_search_statement_itself_leaves_out_other_models(store):
    try:
        row = await store.add("only", BGE)
        async with store.backend.transactional() as tx:
            query = tag_vector(_vector(store.dim), BGE)
            sql, _ = await store.backend.memories._vector_space_condition(tx, query)
        # Decided by the statement itself: a row of another model stored
        # right after a check would otherwise be ranked with the others.
        assert "NOT EXISTS" in sql.upper()
        assert await store.search(BGE) == {row}
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_older_records_are_completed_from_their_own_values(store):
    try:
        row = await store.add("old", NOMIC)
        await store.execute(
            "UPDATE memory_embedding_models SET vector_space = NULL, vector_dimension = NULL WHERE memory_id = ?", row
        )
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.complete_embedding_records(tx) >= 1
        record = (await store.records())[row]
        assert record["vector_space"] == "nomic-embed-text-v1.5" and record["dimension"] == store.dim
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.complete_embedding_records(tx) == 0
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_the_operator_attributes_only_vectors_without_a_record(store):
    try:
        recorded = await store.add("rec", NOMIC)
        legacy = [await store.add(f"legacy{i}") for i in range(3)]
        pending = await store.add("pending", embed=False)

        local = f"local-{store.dim}d-model"
        dry = await attribute_vectors(store.backend, local, page=2)
        assert dry["without_model"] == 3 and dry["declared"] == 0
        assert set(await store.records()) == {recorded}

        done = await attribute_vectors(store.backend, local, apply=True, page=2)
        assert (done["declared"], done["refused"]) == (3, 0)
        records = await store.records()
        assert pending not in records and records[recorded]["model"] == NOMIC.model
        assert {records[i]["attribution"] for i in legacy} == {"declared"}
        assert {records[i]["dimension"] for i in legacy} == {store.dim}
        again = await attribute_vectors(store.backend, "bge-m3", apply=True)
        assert again["without_model"] == 0 and (await store.records())[legacy[0]]["model"] == local
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_a_model_that_cannot_have_the_width_is_refused(store):
    try:
        await store.add("legacy")
        other_width = "nomic-embed-text-v1.5" if store.dim == KNOWN_MODEL_WIDTHS["bge-m3"] else "bge-m3"
        done = await attribute_vectors(store.backend, other_width, apply=True)
        assert (done["declared"], done["refused"]) == (0, 1)
        assert await store.records() == {}
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_released_rows_are_pending_and_the_rest_stay(store):
    try:
        keep = await store.add("keep", BGE)
        other = await store.add("other", NOMIC)
        unknown = await store.add("unknown")
        assert (await release_vectors(store.backend, "bge-m3"))["requires_attribution"]
        with pytest.raises(RuntimeError, match="no recorded model"):
            await release_vectors(store.backend, "bge-m3", apply=True)
        async with store.backend.transactional() as tx:
            await store.backend.memories.claim_embedding_space(tx, "bge-m3")
        assert (await release_vectors(store.backend, "bge-m3"))["outside_space"] == 1
        assert await store.search(NOMIC) == {other, unknown}
        assert (await release_vectors(store.backend, "bge-m3", apply=True))["released"] == 1
        assert set(await store.records()) == {keep}
        assert await store.search(None) == {keep, unknown}
        async with store.backend.transactional() as tx:
            summary = await store.backend.memories.embedding_space_summary(tx)
            assert await store.backend.memories.get_memory(tx, other, visibility=_ROOT)
        assert summary["without_model"] == 1 and summary["pending"] == 1
        assert summary["spaces"] == [
            {"vector_space": "bge-m3", "dimension": store.dim, "attribution": "recorded", "rows": 1}
        ]
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_release_to_a_space_without_records_waits_for_attribution(store):
    try:
        other = await store.add("other", NOMIC)
        unknown = await store.add("unknown")
        preview = await release_vectors(store.backend, "acme-embed")
        assert preview["outside_space"] == 1 and preview["without_model"] == 1
        with pytest.raises(RuntimeError, match="no recorded model"):
            await release_vectors(store.backend, "acme-embed", apply=True)
        assert set(await store.records()) == {other}
        assert await store.search(None) == {other, unknown}
    finally:
        await _clear(store)


@pytest.mark.asyncio
async def test_opening_the_store_again_keeps_the_records(store):
    """The migration series is replayed on start."""
    if store.engine != "sqlite":
        pytest.skip("covered by the shared database being opened once per test")
    row = await store.add("a", BGE)
    path = store.backend._db_path
    from mnemos.persistence.sqlite import SqliteBackend

    second = SqliteBackend(str(path), SimpleNamespace(database=SimpleNamespace(embedding_dim=DIM)))
    await second.open()
    try:
        async with second.transactional() as tx:
            assert (await second.memories.fetch_embedding_models(tx, [row]))[row]["vector_space"] == "bge-m3"
    finally:
        await second.close()


# ── MORPHEUS ─────────────────────────────────────────────────────────────────


async def _cluster(monkeypatch, records):
    # ``mnemos.domain.morpheus`` may export a function named like the module.
    runner = importlib.import_module("mnemos.domain.morpheus.runner")
    saved = {}

    class _Tx:
        async def __aenter__(self):
            return object()

        async def __aexit__(self, *exc):
            return False

    async def _candidates(tx, **kwargs):
        return SimpleNamespace(cluster_min_size=1, candidates=[(name, _vector()) for name in "abcd"])

    async def _fetch(tx, ids):
        return records

    async def _merge(tx, run_id, *, patch):
        saved.update(patch)

    async def _counters(*args, **kwargs):
        return None

    backend = SimpleNamespace(
        morpheus=SimpleNamespace(fetch_cluster_candidates=_candidates, merge_run_config=_merge),
        memories=SimpleNamespace(fetch_embedding_models=_fetch),
    )
    monkeypatch.setattr(runner, "_get_backend", lambda: backend)
    monkeypatch.setattr(runner, "run_tx", lambda *a, **k: _Tx())
    monkeypatch.setattr(runner, "update_counters", _counters)
    await runner.phase_cluster(None, "run")
    return [cluster["member_memory_ids"] for cluster in saved["clusters"]]


@pytest.mark.asyncio
async def test_clusters_never_span_models(monkeypatch):
    bge, nomic = {"vector_space": "bge-m3"}, {"vector_space": "nomic-embed-text-v1.5"}
    assert await _cluster(monkeypatch, {}) == [["a", "b", "c", "d"]]
    assert await _cluster(monkeypatch, {"a": bge}) == [["a", "b", "c", "d"]]
    assert await _cluster(monkeypatch, {"a": bge, "b": nomic, "c": bge}) == [["a", "c"], ["b"], ["d"]]


# ── federation feed ──────────────────────────────────────────────────────────


def test_the_feed_names_the_model_stored_with_the_vector():
    import array

    from mnemos.api.routes.federation import _state_recorded_model
    from mnemos.core.embedding_identity import identity_record

    def _item(vector):
        encoded = base64.b64encode(array.array("f", vector).tobytes()).decode()
        return SimpleNamespace(id="m", embedding=encoded, embedding_model="cfg", embedding_model_source="configured")

    records = {"m": identity_record(_vector(), NOMIC)}
    item = _item(_vector())
    _state_recorded_model(item, records)
    assert (item.embedding_model, item.embedding_model_source) == (NOMIC.model, "recorded")
    # A record of an earlier vector says nothing about this one.
    replaced = _item(_vector(lead=0.1))
    _state_recorded_model(replaced, records)
    assert (replaced.embedding_model, replaced.embedding_model_source) == ("cfg", "configured")
