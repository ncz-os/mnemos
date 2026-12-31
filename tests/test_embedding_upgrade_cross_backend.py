"""Vectors, their model records and the pending queue agree, on every backend.

SQLite always runs; the other arms need ``MNEMOS_TEST_<ENGINE>_DSN`` and
follow the rules of ``test_vector_space_cross_backend.py``.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from mnemos.core.auth_context import UserContext
from mnemos.core.embedding_identity import VectorIdentity, tag_vector
from mnemos.domain.embedding_attribution import release_vectors
from mnemos.domain.embedding_backfill import backfill_embeddings
from tests.test_conditional_embedding_mutations_live import _ROOT, backend_case  # noqa: F401
from tests.test_vector_space_cross_backend import BGE, NOMIC, _clear, _defaults, _vector, store  # noqa: F401

pytestmark = pytest.mark.asyncio


def _at(day):
    return datetime(2026, 1, day, tzinfo=timezone.utc)


async def _write_vector_only(store, memory_id, vector):  # noqa: F811
    """What a version without model records does when it embeds a row again."""
    async with store.backend.transactional() as tx:
        await store.backend.memories.upsert_memory_embedding(tx, memory_id, vector)


async def _revision(store, memory_id):  # noqa: F811
    async with store.backend.transactional() as tx:
        return await store.backend.memories.fetch_memory_content_revision(tx, memory_id)


async def _pending(store):  # noqa: F811
    async with store.backend.transactional() as tx:
        rows = await store.backend.memories.list_pending_embeddings(tx, after_id=None, limit=100)
        count = await store.backend.memories.count_pending_embeddings(tx)
    assert count == len(rows)
    return {row["id"] for row in rows}


async def test_a_replaced_vector_loses_the_record_of_the_old_one(store):  # noqa: F811
    try:
        replaced = await store.add("replaced", BGE)
        cleared = await store.add("cleared", BGE)
        kept = await store.add("kept", BGE)
        await _write_vector_only(store, replaced, _vector(store.dim, 0.5))
        async with store.backend.transactional() as tx:
            await store.backend.memories.clear_memory_embedding(tx, cleared)
        await store.execute("UPDATE memories SET category = 'other' WHERE id = ?", kept)
        assert set(await store.records()) == {kept}
    finally:
        await _clear(store)


async def test_a_vector_written_with_its_record_keeps_it(store):  # noqa: F811
    try:
        row = await store.add("row", BGE)
        vector = tag_vector(_vector(store.dim, 0.25), NOMIC)
        async with store.backend.transactional() as tx:
            await store.backend.memories.clear_memory_embedding(tx, row)
        assert await _pending(store) == {row}
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.fill_pending_embedding(
                tx, row, vector, revision=await store.backend.memories.fetch_memory_content_revision(tx, row)
            )
        assert (await store.records())[row]["model"] == NOMIC.model
    finally:
        await _clear(store)


async def test_a_fill_needs_the_same_content_and_an_empty_vector(store):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        full = await store.add("full", BGE)
        vector = tag_vector(_vector(store.dim, 0.25), NOMIC)
        async with store.backend.transactional() as tx:
            fill = store.backend.memories.fill_pending_embedding
            assert not await fill(tx, row, vector, revision="0" * 64)
            assert not await fill(tx, "vs_absent", vector, revision="0" * 64)
        revision = await _revision(store, full)
        async with store.backend.transactional() as tx:
            assert not await store.backend.memories.fill_pending_embedding(tx, full, vector, revision=revision)
        assert (await store.records())[full]["model"] == BGE.model
        assert row not in await store.records()
        assert await _pending(store) == {row}
    finally:
        await _clear(store)


async def test_the_backfill_embeds_live_rows_only(store):  # noqa: F811
    try:
        first = await store.add("a", embed=False)
        second = await store.add("b", embed=False)
        archived = await store.add("c", embed=False)
        await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", archived)
        seen = []

        async def embed(texts):
            seen.extend(texts)
            return [tag_vector(_vector(store.dim), BGE) for _ in texts]

        dry = await backfill_embeddings(store.backend, embed_batch=embed)
        assert (dry["pending"], dry["embedded"], seen) == (2, 0, [])
        done = await backfill_embeddings(store.backend, apply=True, batch_size=1, embed_batch=embed)
        assert (done["embedded"], done["failed"], done["pending"]) == (2, 0, 0)
        assert seen == ["text of a", "text of b"]
        assert set(await store.records()) == {first, second}
    finally:
        await _clear(store)


async def test_the_backfill_does_not_overwrite_a_row_that_changed(store):  # noqa: F811
    try:
        row = await store.add("a", embed=False)

        async def embed(texts):
            await _write_vector_only(store, row, _vector(store.dim, 0.75))
            return [tag_vector(_vector(store.dim), BGE) for _ in texts]

        done = await backfill_embeddings(store.backend, apply=True, embed_batch=embed)
        assert (done["embedded"], done["superseded"]) == (0, 1)
        assert await store.records() == {}
    finally:
        await _clear(store)


async def test_the_backfill_stops_without_an_embedder_and_refuses_another_width(store):  # noqa: F811
    try:
        for name in "abcd":
            await store.add(name, embed=False)

        async def nothing(texts):
            return [None for _ in texts]

        async def wide(texts):
            return [[0.1] * (store.dim + 1) for _ in texts]

        down = await backfill_embeddings(store.backend, apply=True, batch_size=1, embed_batch=nothing)
        assert (down["stopped"], down["failed"], down["pending"]) == (True, 2, 4)
        with pytest.raises(RuntimeError, match="dimensions"):
            await backfill_embeddings(store.backend, apply=True, embed_batch=wide)
    finally:
        await _clear(store)


async def test_periodic_recovery_pages_nonblank_text_with_the_validated_width(store, monkeypatch):  # noqa: F811
    from mnemos.domain import embedding_backfill
    from mnemos.runtime.embed_model_fetch import _has_pending

    async def unexpected_read(*_args):
        pytest.fail("periodic recovery uses an existence probe and the startup width")

    monkeypatch.setattr(embedding_backfill, "read_stored_vectors", unexpected_read)
    monkeypatch.setattr(store.backend.memories, "count_pending_embeddings", unexpected_read)
    try:
        blank = await store.add("blank", embed=False)
        await store.execute("UPDATE memories SET content = ? WHERE id = ?", " \t\n\u2003", blank)
        assert not await _has_pending(store.backend)
        recorded = await store.add("recorded", BGE)
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.adopt_embedding_claim(tx) == "bge-m3"
        pending = await store.add("pending", embed=False)
        assert await _has_pending(store.backend)

        async def other_model(texts):
            return [tag_vector(_vector(store.dim), NOMIC) for _ in texts]

        with pytest.raises(RuntimeError, match="vectors of this store come from bge-m3"):
            await backfill_embeddings(
                store.backend, apply=True, embed_batch=other_model, validated_width=store.dim, limit=1
            )

        async def embed(texts):
            assert texts == ["text of pending"]
            return [tag_vector(_vector(store.dim), BGE)]

        result = await backfill_embeddings(
            store.backend, apply=True, embed_batch=embed, validated_width=store.dim, limit=1
        )
        assert result["embedded"] == 1
        assert set(await store.records()) == {pending, recorded}
        assert not await _has_pending(store.backend)
    finally:
        await _clear(store)


async def test_a_release_keeps_a_stale_record_and_its_vector(store):  # noqa: F811
    """A record that no longer describes the vector keeps it out of the other model's search."""
    try:
        stale = await store.add("stale", NOMIC)
        other = await store.add("other", NOMIC)
        await store.execute("UPDATE memory_embedding_models SET vector_check = ? WHERE memory_id = ?", "0" * 64, stale)
        assert (await release_vectors(store.backend, "acme-embed", apply=True))["released"] == 1
        assert set(await store.records()) == {stale}
        assert await _pending(store) == {other}
    finally:
        await _clear(store)


async def test_a_search_names_a_version_or_nothing(store, monkeypatch):  # noqa: F811
    try:
        one = await store.add("one", VectorIdentity("acme-embed", "1"))
        two = await store.add("two", VectorIdentity("acme-embed", "2"))
        assert await store.search(VectorIdentity("acme-embed", "1")) == {one}
        assert await store.search(VectorIdentity("acme-embed", "2")) == {two}
        monkeypatch.setenv("MNEMOS_EMBED_UNATTRIBUTED_ROWS", "exclude")
        assert await store.search(None) == set()
    finally:
        await _clear(store)


async def test_a_branch_row_accepts_the_longest_memory_id(store):  # noqa: F811
    width = 64 if store.engine in ("mysql", "mariadb") else 92
    memory_id = f"vs_{store.tag}_".ljust(width, "x")
    try:
        from tests.test_conditional_embedding_mutations_live import _insert

        store.ids.append(memory_id)
        await _insert(store.backend, memory_id, "text", store.dim)
        async with store.backend.transactional() as tx:
            await store.backend.memories.update_memory(tx, memory_id, visibility=_ROOT, fields={"content": "changed"})
        user = UserContext(user_id="alice", group_ids=[], role="root", namespace="alice-ns", authenticated=True)
        name = "a-branch-with-a-long-name"
        async with store.backend.transactional() as tx:
            await store.backend.memory_branches.create_memory_branch(tx, memory_id, name, None, user)
        async with store.backend.transactional() as tx:
            branches = await store.backend.memory_branches.fetch_memory_branches_for_export(tx, [memory_id])
        assert name in {value for row in branches for value in row.values()}
        # An export reads the archive, and a delete the references, by this id.
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.fetch_memory_archives(tx, [memory_id]) == {}
    finally:
        await _clear(store)


async def test_opening_for_maintenance_creates_nothing(store):  # noqa: F811
    """``open_existing`` reads and writes rows, never the schema."""
    row = await store.add("a", BGE)
    try:
        await store.execute(
            "DROP INDEX ix_memory_embedding_models_space"
            + (" ON memory_embedding_models" if store.engine in ("mysql", "mariadb") else "")
            if store.engine not in ("oracle", "db2")
            else "DELETE FROM memory_embedding_models WHERE memory_id = 'none'"
        )
        await store.backend.open_existing()
        assert set(await store.records()) == {row}
    finally:
        if store.engine not in ("oracle", "db2"):
            await store.execute(
                "CREATE INDEX ix_memory_embedding_models_space ON memory_embedding_models (vector_space)"
            )
        await _clear(store)


async def test_a_federated_row_states_its_revision(store):  # noqa: F811
    from mnemos.core.embedding_identity import content_revision

    row = f"vs_{store.tag}_fed"
    store.ids.append(row)
    fields = dict(
        local_id=row, category="facts", subcategory=None, metadata_json="{}", quality_rating=75, namespace="ns"
    )
    names = ("source_model", "source_provider", "source_session", "source_agent")
    try:
        async with store.backend.transactional() as tx:
            assert await store.backend.federation.insert_federated_memory(
                tx,
                content="one",
                verbatim_content="one",
                peer_name="p",
                remote_updated=_at(1),
                **fields,
                **dict.fromkeys(names),
            )
        assert await _revision(store, row) == content_revision("one")
        async with store.backend.transactional() as tx:
            assert await store.backend.federation.update_federated_memory_if_newer(
                tx, peer_name="p", content="two", verbatim_content="two", remote_updated=_at(2), **fields
            )
        assert await _revision(store, row) == content_revision("two")
    finally:
        await _clear(store)


async def test_a_row_stored_without_its_revision_is_still_embedded(store):  # noqa: F811
    if store.engine not in ("oracle", "db2"):
        pytest.skip("this engine always states the revision")

    async def embed(texts):
        return [tag_vector(_vector(store.dim), BGE) for _ in texts]

    try:
        row = await store.add("a", embed=False)
        await store.execute("UPDATE memories SET content_hash = NULL WHERE id = ?", row)
        assert (await backfill_embeddings(store.backend, apply=True, embed_batch=embed))["embedded"] == 1
        assert await _revision(store, row) and set(await store.records()) == {row}
    finally:
        await _clear(store)


async def test_the_stored_vector_is_the_one_an_audit_entry_signs(store):  # noqa: F811
    """Small components and all digits of a 32-bit number survive storage."""
    from mnemos.audit.route_helper import fetch_audit_snapshot, normalize_embedding

    vector = [0.00000004, -1.0 / 3.0, 0.123456789, 1e-12] + [0.0] * (store.dim - 4)
    try:
        row = await store.add("a", BGE, vector=vector)
        async with store.backend.transactional() as tx:
            snapshot = await fetch_audit_snapshot(tx, row)
        assert normalize_embedding(snapshot["embedding"]) == normalize_embedding(vector)
    finally:
        await _clear(store)


async def test_audit_entries_of_the_text_form_still_verify(store):  # noqa: F811
    from mnemos.audit.crypto import PAYLOAD_VERSION_CONTENT, canonical_payload_hash
    from mnemos.audit.lineage import _read_row, _row_matches_payload
    from mnemos.audit.route_helper import normalize_embedding

    vector = [-1.0 / 3.0, 0.123456789] + [0.0] * (store.dim - 2)
    try:
        memory_id = await store.add("a", BGE, vector=vector)
        async with store.backend.transactional() as tx:
            values = await _read_row(tx, memory_id)

        def matches(signed):
            fields = {name: values[name] for name in ("content", "category", "subcategory", "metadata")}
            expected = canonical_payload_hash(
                memory_id=memory_id,
                embedding=normalize_embedding(signed),
                payload_version=PAYLOAD_VERSION_CONTENT,
                **fields,
            )
            return _row_matches_payload(memory_id, values, PAYLOAD_VERSION_CONTENT, expected)

        assert matches(vector)
        assert not matches([0.5] * store.dim)
        text = values["embedding_text"]
        assert (text is not None) == (store.engine in ("mysql", "mariadb"))
        assert text is None or matches(text)
    finally:
        await _clear(store)
