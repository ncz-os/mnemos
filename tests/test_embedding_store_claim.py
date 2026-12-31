"""The space a store's recorded vectors belong to is kept with the store.

SQLite always runs; the server arms need ``MNEMOS_TEST_<ENGINE>_DSN`` and
``MNEMOS_TEST_ALLOW_RESET=1`` on a disposable database: the store is emptied.
"""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest

from mnemos.core import config
from mnemos.core.embedding_identity import (
    ProducerCheck,
    VectorIdentity,
    admit_vector,
    content_revision,
    vector_space,
)
from mnemos.domain.embedding_attribution import attribute_vectors, reembed_store, release_vectors
from mnemos.persistence.stored_width import (
    StoredVectors,
    claimed_space,
    read_stored_vectors,
    recorded_spaces,
    store_spaces,
    store_spaces_when_free,
)
from mnemos.runtime import embedder as embedder_module
from tests.test_conditional_embedding_mutations_live import _ROOT, backend_case  # noqa: F401
from tests.test_embedder_vector_space import Network, _embedder
from tests.test_embedding_store_admission import NEW, OLD, _vector, store  # noqa: F401

OLD_SPACE, NEW_SPACE = "acme-embed@1", "acme-embed@2"
#: The engines whose vector index takes concurrent writers of different rows.
writers = pytest.mark.parametrize("backend_case", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)


async def _claim(store):  # noqa: F811
    async with store.backend.transactional() as tx:
        return await store.memories.claimed_embedding_space(tx)


async def _unclaim(store, *, drop_row=False):  # noqa: F811
    """Leave the store as a version without the claim left it."""
    if drop_row:
        await store.execute("DELETE FROM embedding_store_claim")
    else:
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")


async def _legacy(store, name):  # noqa: F811
    """A vector of a version that kept no model records."""
    memory_id = await store.row(name)
    async with store.backend.transactional() as tx:
        await store.memories.upsert_memory_embedding(tx, memory_id, _vector(store.dim))
    return memory_id


async def _purge(store, memory_id):  # noqa: F811
    await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
    async with store.backend.transactional() as tx:
        await store.memories.delete_memory(tx, memory_id, visibility=_ROOT, request_kind="admin_purge")
    store.ids.remove(memory_id)


# ── the claim stays when no memory in use holds a vector ─────────────────────


@pytest.mark.asyncio
async def test_workers_reopening_one_alias_claim_check_known_answers(store):  # noqa: F811
    await store.add("alias", VectorIdentity("search"))
    for answer in ("bge-m3", "gte-large"):
        worker = ProducerCheck("search", store_space=await claimed_space(store.backend), width=store.dim)
        with pytest.raises(ValueError, match="answers with model"):
            worker.check(answer)
    assert await claimed_space(store.backend) == "search"


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["archived_at", "deleted_at"])
async def test_the_claim_outlives_the_vectors_in_use(store, column):  # noqa: F811
    only = await store.add("only", OLD)
    await store.execute(f"UPDATE memories SET {column} = CURRENT_TIMESTAMP WHERE id = ?", only)
    assert await recorded_spaces(store.backend) == ()
    assert await _claim(store) == OLD_SPACE
    assert await store_spaces(store.backend) == (OLD_SPACE,)
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, NEW))
    assert not await store.write(late, _vector(store.dim))  # no model named
    assert await store.write(late, _vector(store.dim, OLD))
    assert await _claim(store) == OLD_SPACE


@pytest.mark.asyncio
async def test_the_claim_gives_way_once_no_record_is_left(store):  # noqa: F811
    only = await store.add("only", OLD)
    await _purge(store, only)
    assert await _claim(store) == OLD_SPACE
    assert await claimed_space(store.backend) is None and await store_spaces(store.backend) == ()
    await store.add("next", NEW)
    assert await _claim(store) == NEW_SPACE


@pytest.mark.asyncio
async def test_a_vector_without_a_name_ends_a_claim_nothing_is_recorded_under(store):  # noqa: F811
    only = await store.add("only", OLD)
    await _purge(store, only)
    await store.add("legacy")
    assert await _claim(store) is None


@pytest.mark.asyncio
async def test_a_vector_is_written_again_under_the_id_of_a_removed_memory(store):  # noqa: F811
    memory_id = await store.add("returning", OLD)
    await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
    await store.execute("DELETE FROM memories WHERE id = ?", memory_id)
    async with store.backend.transactional() as tx:
        result = await store.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content="returning",
            category="facts",
            subcategory=None,
            metadata_json="{}",
            quality_rating=75,
            owner_id="alice",
            namespace="default",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content="returning",
            created=None,
            updated=None,
        )
        assert result == "INSERT 0 1"
        assert await store.memories.set_memory_embedding_if_revision(
            tx, memory_id, _vector(store.dim, OLD), expected_revision=content_revision("returning")
        )
    assert memory_id in await store.vectors()


# ── moving a store, and what returns to it afterwards ────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("late", [False, True], ids=["before-preview", "after-preview"])
async def test_an_empty_release_waits_for_attribution(store, monkeypatch, late):  # noqa: F811
    from mnemos.domain import embedding_attribution

    archived = await store.add("archived", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", archived)
    if late:
        complete = embedding_attribution._complete_records

        async def finish(backend):
            await complete(backend)
            await _legacy(store, "legacy")

        monkeypatch.setattr(embedding_attribution, "_complete_records", finish)
    else:
        await _legacy(store, "legacy")
    preview = await release_vectors(store.backend, NEW_SPACE, space=NEW_SPACE)
    assert preview["outside_space"] == 0
    assert preview["requires_attribution"] is (not late)
    with pytest.raises(RuntimeError, match="no recorded model"):
        await release_vectors(store.backend, NEW_SPACE, apply=True, space=NEW_SPACE)
    assert await _claim(store) == OLD_SPACE
    assert await store_spaces(store.backend) == (OLD_SPACE,)


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [False, True])
async def test_an_archive_uses_the_restored_body_for_vector_retention(store, monkeypatch, deleted):  # noqa: F811
    from datetime import datetime, timezone

    from mnemos.persistence.worker_lifecycle import _Ops

    pytest.importorskip("zstandard")
    lifecycle = store.backend.admin_lifecycle
    blank = await store.add("blank", OLD)
    ordinary = await store.add("ordinary", OLD)
    await store.execute("UPDATE memories SET content = '  ' WHERE id = ?", blank)
    async with store.backend.transactional() as tx:
        for mid in (blank, ordinary):
            await lifecycle.archive_memory(tx, mid, "test")
        before = await store.memories.fetch_embedding_models(tx, [blank, ordinary])
    if deleted:
        stamp = datetime.now(timezone.utc).replace(microsecond=0)
        for mid in (blank, ordinary):
            await store.execute("UPDATE memories SET deleted_at = ? WHERE id = ?", stamp, mid)
    await release_vectors(store.backend, NEW_SPACE, apply=True, space=NEW_SPACE)
    if deleted:
        request = {"target_user_id": "alice", "target_namespace": "alice-ns", "soft_deleted_at": stamp}
        execute = _Ops.execute

        async def claim_request(ops, sql, *params):
            return 1 if sql.startswith("UPDATE deletion_requests") else await execute(ops, sql, *params)

        monkeypatch.setattr(_Ops, "execute", claim_request)
        async with store.backend.transactional() as tx:
            await lifecycle.restore_soft_deleted_request(
                tx, request_id="00000000-0000-0000-0000-000000000000", existing=request
            )
            assert await store.memories.fetch_embedding_models(tx, [blank, ordinary]) == before
    for mid in (blank, ordinary):
        async with store.backend.transactional() as tx:
            await lifecycle.restore_memory(tx, mid, "test")
    assert await _claim(store) == NEW_SPACE
    assert await store.vectors() == {blank}
    async with store.backend.transactional() as tx:
        assert await store.memories.fetch_embedding_models(tx, [blank, ordinary]) == {blank: before[blank]}
        assert await store.memories.count_pending_embeddings(tx) == 1


@pytest.mark.asyncio
async def test_each_undelete_uses_the_current_claim(store):  # noqa: F811
    blank = await store.add("blank", OLD)
    other = await store.add("other", OLD)
    await store.execute("UPDATE memories SET content = '  ' WHERE id = ?", blank)
    await store.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP")
    await release_vectors(store.backend, NEW_SPACE, apply=True, space=NEW_SPACE)
    for mid, cleared in ((blank, []), (other, [other])):
        async with store.backend.transactional() as tx:
            assert await store.memories.forget_foreign_vectors(tx, [mid]) == cleared
        await store.execute("UPDATE memories SET deleted_at = NULL WHERE id = ?", mid)
    assert await store.vectors() == {blank}
    assert await _claim(store) == NEW_SPACE


@pytest.mark.asyncio
async def test_a_returning_archive_does_not_take_back_a_moved_store(store):  # noqa: F811
    archived = await store.add("archived", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", archived)
    await release_vectors(store.backend, NEW_SPACE, apply=True, space=NEW_SPACE)
    assert await _claim(store) == NEW_SPACE
    moved = await store.add("moved", NEW)
    # The last vector of the new model in use goes; an old one comes back.
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", moved)
    async with store.backend.transactional() as tx:
        assert await store.memories.forget_foreign_vectors(tx, [archived]) == [archived]
    await store.execute("UPDATE memories SET archived_at = NULL WHERE id = ?", archived)
    assert await _claim(store) == NEW_SPACE
    assert await recorded_spaces(store.backend) == ()
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, OLD))
    assert await store.write(late, _vector(store.dim, NEW))


@pytest.mark.asyncio
async def test_a_reembed_moves_the_claim(store):  # noqa: F811
    await store.add("a", OLD)

    async def embed(texts):
        return [_vector(store.dim, NEW, lead=2.0) for _ in texts]

    counted = await reembed_store(store.backend, NEW_SPACE, apply=False, embed_batch=embed)
    assert not counted["applied"] and await _claim(store) == OLD_SPACE
    await reembed_store(store.backend, NEW_SPACE, apply=True, embed_batch=embed)
    assert await _claim(store) == NEW_SPACE
    assert await recorded_spaces(store.backend) == (NEW_SPACE,)
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, OLD))


@pytest.mark.asyncio
async def test_returning_memories_claim_an_unclaimed_store(store):  # noqa: F811
    first, second, other = await store.add("a", OLD), await store.add("b", OLD), await store.add("c", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP")
    await store.execute(
        "UPDATE memory_embedding_models SET model = ?, vector_space = ? WHERE memory_id = ?",
        NEW_SPACE,
        NEW_SPACE,
        other,
    )
    await _unclaim(store)
    async with store.backend.transactional() as tx:
        assert await store.memories.forget_foreign_vectors(tx, [first, second, other]) == [other]
    assert await _claim(store) == OLD_SPACE


# ── stores written before the claim was kept ─────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("drop_row", [False, True], ids=["empty-claim", "no-claim-row"])
async def test_an_earlier_store_takes_its_claim_from_the_vectors_in_use(store, drop_row):  # noqa: F811
    await store.add("recorded", OLD)
    await _unclaim(store, drop_row=drop_row)
    assert await _claim(store) is None
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, NEW))
    assert await _claim(store) == OLD_SPACE
    assert await store.write(late, _vector(store.dim, OLD))


@pytest.mark.asyncio
async def test_startup_claims_an_earlier_store_for_the_one_space_in_use(store):  # noqa: F811
    from mnemos.core.lifecycle import _check_embedding_records

    only = await store.add("recorded", OLD)
    await _unclaim(store)
    await _check_embedding_records(store.backend)
    assert await _claim(store) == OLD_SPACE
    # The claim no longer depends on that vector staying in use.
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", only)
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, NEW))


@pytest.mark.asyncio
async def test_startup_leaves_a_store_of_several_spaces_to_its_first_writer(store):  # noqa: F811
    from mnemos.core.lifecycle import _check_embedding_records

    await store.add("a", OLD)
    other = await store.add("b", OLD)
    await store.execute(
        "UPDATE memory_embedding_models SET model = ?, vector_space = ? WHERE memory_id = ?",
        NEW_SPACE,
        NEW_SPACE,
        other,
    )
    await _unclaim(store)
    await _check_embedding_records(store.backend)
    assert await _claim(store) is None
    late = await store.row("late")
    assert await store.write(late, _vector(store.dim, NEW))  # the model this server runs is in use
    assert await _claim(store) == NEW_SPACE
    assert not await store.write(await store.row("later"), _vector(store.dim, OLD))


@pytest.mark.asyncio
@pytest.mark.parametrize("unknown", [None, "live", "archived_at", "deleted_at"])
async def test_standalone_release_without_rows_preserves_the_claim(store, unknown):  # noqa: F811
    async def embed(texts):
        return [_vector(store.dim, NEW) for _ in texts]

    mid = await store.add("only", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", mid)
    if unknown:
        legacy = await _legacy(store, "legacy")
        if unknown != "live":
            await store.execute(f"UPDATE memories SET {unknown} = CURRENT_TIMESTAMP WHERE id = ?", legacy)
    preview = await release_vectors(store.backend, NEW_SPACE)
    assert preview["outside_space"] == 0
    assert preview["requires_attribution"] is bool(unknown)
    if unknown:
        with pytest.raises(RuntimeError, match="no recorded model"):
            await release_vectors(store.backend, NEW_SPACE, apply=True, embed_batch=embed)
    else:
        assert (await release_vectors(store.backend, NEW_SPACE, apply=True, embed_batch=embed))["released"] == 0
    assert await _claim(store) == OLD_SPACE


@pytest.mark.asyncio
async def test_attribution_replaces_an_unused_claim(store):  # noqa: F811
    mid = await store.add("only", OLD)
    await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", mid)
    assert await _claim(store) == OLD_SPACE
    assert (await attribute_vectors(store.backend, NEW_SPACE, apply=True))["declared"] == 1
    assert await claimed_space(store.backend) == NEW_SPACE


@pytest.mark.asyncio
async def test_attributing_the_vectors_of_an_unclaimed_store_claims_it(store):  # noqa: F811
    await _legacy(store, "legacy")
    await _unclaim(store)
    done = await attribute_vectors(store.backend, OLD_SPACE, apply=True)
    assert done["declared"] == 1
    assert await _claim(store) == OLD_SPACE
    late = await store.row("late")
    assert not await store.write(late, _vector(store.dim, NEW))


@pytest.mark.asyncio
@pytest.mark.parametrize("model", ["e5-base-v2", "e5-base:v2", "intfloat/e5-base:v2"])
async def test_attribution_checks_fixed_model_width_before_claiming(store, model):  # noqa: F811
    if store.dim == 768:
        pytest.skip("requires a store width other than 768")
    memory_id = await _legacy(store, "legacy")
    result = await attribute_vectors(store.backend, model, apply=True)
    assert (result["known_dimension"], result["declared"], result["refused"]) == (768, 0, 1)
    async with store.backend.transactional() as tx:
        assert not await store.memories.fetch_embedding_models(tx, [memory_id])
    assert await _claim(store) is None


@pytest.mark.asyncio
async def test_attributing_vectors_of_another_model_leaves_the_claim(store):  # noqa: F811
    await store.add("current", NEW)
    await _legacy(store, "legacy")
    await attribute_vectors(store.backend, OLD_SPACE, apply=True)
    assert await _claim(store) == NEW_SPACE


# ── writers at the same time ─────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["exception", "empty", "refused"])
async def test_patch_reports_the_vector_of_the_committed_revision(store, monkeypatch, outcome):  # noqa: F811
    from mnemos.api import memory_mutations

    mid = await store.row("updated")
    async with store.backend.transactional() as tx:
        revision = await store.memories.fetch_memory_content_revision(tx, mid)
    assert revision

    async def embed(text):
        if outcome == "exception":
            raise RuntimeError("model unavailable")
        return [] if outcome == "empty" else _vector(store.dim, NEW)

    async def refresh(expected):
        return await memory_mutations._reembed_memory_after_patch(
            store.backend, mid, embed_text="text of updated", expected_revision=expected, already_cleared=True
        )

    monkeypatch.setattr(memory_mutations._lc, "_get_embedding", embed)
    await store.add("current", OLD)
    assert await refresh(revision) is False
    assert await store.write(mid, _vector(store.dim, OLD))
    assert await refresh(revision) is True
    assert await refresh("another revision") is None
    assert mid in await store.vectors()


@writers
@pytest.mark.asyncio
async def test_a_writer_in_flight_keeps_the_claim_when_the_last_record_goes(store):  # noqa: F811
    seed = await store.add("seed", OLD)
    first, second = await store.row("first"), await store.row("second")

    async def remove_seed():
        await asyncio.sleep(0.1)
        await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", seed)

    async def late():
        await asyncio.sleep(0.25)
        return await store.write(second, _vector(store.dim, NEW))

    outcome = await asyncio.gather(store.write(first, _vector(store.dim, OLD), hold=0.8), remove_seed(), late())
    assert (outcome[0], outcome[2]) == (True, False)
    assert await _claim(store) == OLD_SPACE
    async with store.backend.transactional() as tx:
        assert set(await store.memories.fetch_embedding_models(tx, [first, second])) == {first}


@writers
@pytest.mark.asyncio
async def test_a_move_waits_for_writers_in_flight(store):  # noqa: F811
    await store.add("seed", OLD)
    first, second = await store.row("first"), await store.row("second")
    order: list[str] = []

    async def write():
        done = await store.write(first, _vector(store.dim, OLD), hold=0.6)
        order.append("written")
        return done

    async def move():
        await asyncio.sleep(0.2)
        async with store.backend.transactional() as tx:
            previous = await store.memories.claim_embedding_space(tx, NEW_SPACE)
        order.append("moved")
        return previous

    written, previous = await asyncio.gather(write(), move())
    assert written and previous == OLD_SPACE
    assert order == ["written", "moved"]
    assert not await store.write(second, _vector(store.dim, OLD))


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["postgres"], indirect=True)
@pytest.mark.parametrize("named", [False, True], ids=["no-model-named", "another-model"])
async def test_a_snapshot_transaction_does_not_store_past_a_later_claim(store, named):  # noqa: F811
    first, late = await store.row("first"), await store.row("late")
    await _unclaim(store)
    vector = _vector(store.dim, NEW if named else None)
    with pytest.raises(Exception, match="(?i)serializ"):
        async with store.backend.transactional(isolation="repeatable_read") as tx:
            assert await store.memories.claimed_embedding_space(tx) is None  # its snapshot starts here
            assert await store.write(first, _vector(store.dim, OLD))  # another transaction claims the store
            assert not await admit_vector(store.memories, tx, vector)
            await store.memories.upsert_memory_embedding(tx, late, vector)
    assert await _claim(store) == OLD_SPACE
    assert late not in await store.vectors()


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["postgres"], indirect=True)
async def test_a_snapshot_transaction_does_not_end_a_claim(store):  # noqa: F811
    only = await store.add("only", OLD)
    late = await store.row("late")
    await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", only)
    async with store.backend.transactional(isolation="repeatable_read") as tx:
        # Nothing this transaction sees says whether a vector was recorded since it began.
        assert not await admit_vector(store.memories, tx, _vector(store.dim, NEW))
    assert await _claim(store) == OLD_SPACE
    assert await store.write(late, _vector(store.dim, NEW))  # a transaction that reads what is committed


# ── startup and the running embedder ─────────────────────────────────────────


@pytest.mark.asyncio
async def test_startup_reads_the_claim_of_a_store_without_vectors_in_use(store):  # noqa: F811
    only = await store.add("only", OLD)
    await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", only)
    stored = await read_stored_vectors(store.backend)
    assert stored.claim == OLD_SPACE and stored.spaces == () and stored.store_spaces == (OLD_SPACE,)
    assert stored.model_names() == OLD_SPACE


def test_a_configured_model_that_is_not_the_claimed_one_is_refused_at_startup(monkeypatch):
    from mnemos.core import lifecycle

    stored = StoredVectors(width=8, claim=OLD_SPACE)
    monkeypatch.setattr(config, "embed_model_is_default", lambda: False)
    monkeypatch.setattr(config, "embed_space_model_env", lambda: None)
    monkeypatch.setattr(config, "embed_producer_model_env", lambda: NEW_SPACE)
    with pytest.raises(RuntimeError, match=f"{NEW_SPACE} but the vectors of this store come from {OLD_SPACE}"):
        lifecycle._space_of_store(stored, 8, maintenance=False)
    assert lifecycle._space_of_store(stored, 8, maintenance=True) is None  # the maintenance commands open it
    monkeypatch.setattr(config, "embed_producer_model_env", lambda: OLD_SPACE)
    assert lifecycle._space_of_store(stored, 8, maintenance=False) == OLD_SPACE


def test_the_claim_decides_among_spaces_in_use(monkeypatch):
    from mnemos.core import lifecycle

    stored = StoredVectors(width=8, populated=True, spaces=(OLD_SPACE,), claim=NEW_SPACE)
    monkeypatch.setattr(config, "embed_model_is_default", lambda: False)
    monkeypatch.setattr(config, "embed_space_model_env", lambda: None)
    monkeypatch.setattr(config, "embed_producer_model_env", lambda: NEW_SPACE)
    assert lifecycle._space_of_store(stored, 8, maintenance=False) == NEW_SPACE


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["sqlite"], indirect=True)
async def test_reading_the_claim_does_not_wait_for_the_callers_own_transaction(store):  # noqa: F811
    await store.add("only", OLD)
    started = time.monotonic()
    async with store.backend.transactional():
        assert await asyncio.wait_for(store_spaces_when_free(store.backend), timeout=1.0) == ()
    assert time.monotonic() - started < 1.0
    assert await store_spaces_when_free(store.backend) == (OLD_SPACE,)


@pytest.fixture
def network(monkeypatch):
    return Network(monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["sqlite"], indirect=True)
@pytest.mark.parametrize("answer", [None, OLD, NEW])
@pytest.mark.parametrize("pin", ["acme-embed", None])
async def test_bundle_import_checks_the_endpoint_before_claiming_an_empty_store(
    store, tmp_path, monkeypatch, answer, pin  # noqa: F811
):
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.portability import charon

    mid = await store.add("original", OLD)
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store.backend, bundle, mode="full", include_sidecars=True)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "acme-embed")
    if pin:
        monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", pin)
    monkeypatch.setattr(embedder_module, "producer_identity", lambda: answer)
    monkeypatch.setattr(embedder_module, "producer_unresolved", lambda: False)
    target = SqliteBackend(
        str(tmp_path / "target.db"), SimpleNamespace(database=SimpleNamespace(embedding_dim=store.dim))
    )
    await target.open()
    try:
        report = await charon.import_bundle_to_backend(target, bundle, preserve_owner=True)
        assert report["memories_inserted"] == 1
        assert report.get("embeddings_left_out", 0) == int(answer != OLD)
        assert await claimed_space(target) == (OLD_SPACE if answer == OLD else None)
        async with target.transactional() as tx:
            pending = await target.memories.list_pending_embeddings(tx)
            assert [row["id"] for row in pending] == ([] if answer == OLD else [mid])
    finally:
        await target.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["sqlite"], indirect=True)
@pytest.mark.parametrize("loaded", [False, True])
@pytest.mark.parametrize("bundle_version", [None, "2"])
async def test_bundle_import_uses_the_loaded_gguf_identity(
    store, tmp_path, monkeypatch, loaded, bundle_version, _embedder_state  # noqa: F811
):
    from mnemos.persistence.sqlite import SqliteBackend
    from mnemos.portability import charon

    identity = VectorIdentity("encoder", bundle_version)
    memory_id = await store.add("original", identity)
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(store.backend, bundle, mode="full", include_sidecars=True)
    model_path = tmp_path / "encoder.gguf"
    model_path.touch()
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "llamacpp")
    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(model_path))
    monkeypatch.setattr(embedder_module, "_embedder", None)
    if loaded:
        _local_model(monkeypatch, version="v2")
        await embedder_module.get_embedder()._ensure_loaded()
    target = SqliteBackend(
        str(tmp_path / "target.db"), SimpleNamespace(database=SimpleNamespace(embedding_dim=store.dim))
    )
    await target.open()
    try:
        report = await charon.import_bundle_to_backend(target, bundle, preserve_owner=True)
        admitted = loaded and bundle_version == "2"
        assert report["memories_inserted"] == 1
        assert report.get("embeddings_left_out", 0) == int(not admitted)
        assert await claimed_space(target) == ("encoder@2" if admitted else None)
        async with target.transactional() as tx:
            pending = await target.memories.list_pending_embeddings(tx)
            assert [row["id"] for row in pending] == ([] if admitted else [memory_id])
    finally:
        await target.close()


@pytest.mark.asyncio
async def test_a_bundle_pin_and_producer_both_apply_to_an_existing_claim(store, monkeypatch):  # noqa: F811
    from mnemos.portability import charon

    await store.add("current", NEW)
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "acme-embed")
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "acme-embed")
    monkeypatch.setattr(embedder_module, "producer_unresolved", lambda: False)
    monkeypatch.setattr(embedder_module, "producer_identity", lambda: None)
    spaces = await charon._accepted_spaces(store.backend)

    def fits(model):
        row = {charon.EMBEDDING_IDENTITY_KEY: {"model": model}}
        return charon._vector_fits(_vector(store.dim), row, store.dim, spaces)

    assert fits(NEW_SPACE) and not fits(OLD_SPACE)
    monkeypatch.setattr(embedder_module, "producer_identity", lambda: OLD)
    assert not fits(NEW_SPACE) and not fits(OLD_SPACE)
    monkeypatch.setattr(embedder_module, "producer_identity", lambda: NEW)
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", OLD_SPACE)
    spaces = await charon._accepted_spaces(store.backend)
    assert not fits(NEW_SPACE) and not fits(OLD_SPACE)


@pytest.mark.asyncio
@pytest.mark.parametrize("runtime_available", [False, True])
async def test_bundle_restores_a_vector_without_text_into_its_claimed_space(
    store, tmp_path, monkeypatch, runtime_available, _embedder_state  # noqa: F811
):
    from mnemos.portability import charon
    from tests.test_portability_fixes_r3_cross_backend import _wipe

    identity = VectorIdentity("encoder@2")
    mid = await store.add("textless", identity)
    await store.execute("UPDATE memories SET content = ?, verbatim_content = ? WHERE id = ?", "   ", "   ", mid)
    bundle = tmp_path / "bundle"
    manifest = await charon.export_bundle_from_backend(store.backend, bundle, mode="full", include_sidecars=True)
    assert mid in manifest["sidecar_only"]
    await store.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", mid)
    await _wipe(store.backend, mid)
    existing = await store.add("existing", identity)
    assert await store.vectors() == {existing}
    assert await claimed_space(store.backend) == "encoder@2"

    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(tmp_path / "encoder.gguf"))
    monkeypatch.setattr(config, "_cix_model_usable", lambda: False)
    monkeypatch.setattr(config, "_importable", lambda *modules: runtime_available and modules == ("llama_cpp",))
    with pytest.raises(FileNotFoundError):
        await embedder_module.get_embedder()._ensure_loaded()
    report = await charon.import_bundle_to_backend(store.backend, bundle, preserve_owner=True)
    assert report["memories_inserted"] == 1
    assert report.get("embeddings_left_out", 0) == 0
    assert await store.vectors() == {existing, mid}
    async with store.backend.transactional() as tx:
        models = await store.memories.fetch_embedding_models(tx, [existing, mid])
    assert {key: value["vector_space"] for key, value in models.items()} == {existing: "encoder@2", mid: "encoder@2"}


@pytest.mark.asyncio
@pytest.mark.parametrize("runtime_available", [False, True])
async def test_unloaded_gguf_uses_an_existing_claim_for_vector_exchange(
    store, tmp_path, monkeypatch, runtime_available, _embedder_state  # noqa: F811
):
    from mnemos.domain import federation
    from mnemos.portability import charon

    monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(tmp_path / "encoder.gguf"))
    monkeypatch.setattr(config, "_cix_model_usable", lambda: False)
    monkeypatch.setattr(config, "_importable", lambda *modules: runtime_available and modules == ("llama_cpp",))
    row = {charon.EMBEDDING_IDENTITY_KEY: {"model": "encoder", "model_version": "2"}}

    async def bundle_accepts():
        spaces = await charon._accepted_spaces(store.backend)
        return charon._vector_fits(_vector(store.dim), row, store.dim, spaces)

    assert (await federation._store_fingerprint(store.backend))["embed_model"] is None
    assert not await bundle_accepts()
    await store.add("current", VectorIdentity("encoder@2"))
    assert (await federation._store_fingerprint(store.backend))["embed_model"] == "encoder@2"
    assert await bundle_accepts()
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder@3")
    assert (await federation._store_fingerprint(store.backend))["embed_model"] is None
    assert not await bundle_accepts()
    monkeypatch.delenv("MNEMOS_EMBED_SPACE_MODEL")
    with monkeypatch.context() as loaded:
        loaded.setattr(embedder_module, "producer_identity", lambda: VectorIdentity("encoder@3"))
        assert (await federation._store_fingerprint(store.backend))["embed_model"] is None
        assert not await bundle_accepts()
    if runtime_available:
        monkeypatch.setenv("MNEMOS_EMBED_MODEL_PATH", str(tmp_path / "other.gguf"))
        assert (await federation._store_fingerprint(store.backend))["embed_model"] is None
        assert not await bundle_accepts()


@pytest.fixture
def _embedder_state(monkeypatch):
    for name in (
        "MNEMOS_EMBED_MODEL",
        "MNEMOS_EMBED_MODEL_PATH",
        "MNEMOS_EMBED_BACKEND",
        "MNEMOS_EMBED_HTTP_URL",
        "MNEMOS_EMBED_HTTP_URL_FALLBACK",
        "MNEMOS_EMBED_HTTP_MODEL",
        "MNEMOS_EMBED_SPACE_MODEL",
        "MNEMOS_EMBEDDING_DIM",
        "PG_EMBEDDING_DIM",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(embedder_module, "is_replica", lambda: False)
    yield
    config.set_store_embedding_dim(None)
    config.set_store_claim_reader(None)
    embedder_module.reset_embedder()


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_case", ["sqlite"], indirect=True)
async def test_embedding_inside_a_store_transaction_does_not_wait_for_the_claim(
    store,  # noqa: F811
    tmp_path,
    network,
    _embedder_state,
):
    from functools import partial

    config.set_store_claim_reader(partial(store_spaces_when_free, store.backend))
    embedder = _embedder(tmp_path, model="encoder")
    started = time.monotonic()
    async with store.backend.transactional():
        assert await embedder.embed("inside a transaction")
        assert await embedder.embed_batch(["a batch inside a transaction"])
    assert time.monotonic() - started < 1.5
    assert not embedder._claim_read  # asked again once the store is free


def _local_model(monkeypatch, version=None):
    llama = embedder_module._LlamaCppBackend

    def load(self):
        self._llm = SimpleNamespace(metadata={"general.version": version} if version else {})

    monkeypatch.setattr(llama, "_load_sync", load)
    monkeypatch.setattr(llama, "_embed_sync", lambda self, text: [0.0, 1.0] + [0.0] * 1022)


@pytest.mark.asyncio
async def test_the_version_a_fallback_established_is_the_identity_reported(
    tmp_path, network, monkeypatch, _embedder_state
):
    from mnemos.domain import federation

    _local_model(monkeypatch, version="2")
    monkeypatch.setenv("MNEMOS_EMBED_SPACE_MODEL", "encoder@2")
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder")
    embedder = _embedder(tmp_path, gguf="encoder.gguf", model="encoder")
    monkeypatch.setattr(embedder_module, "_embedder", embedder)
    network.down.add("192.0.2.10")  # the endpoint has not answered; the in-process fallback does
    vector = await embedder.embed("one")
    assert vector_space(vector.identity.model, vector.identity.model_version) == "encoder@2"
    assert not embedder._backend.producer.settled
    identity = embedder_module.producer_identity()
    assert identity is not None and vector_space(identity.model, identity.model_version) == "encoder@2"
    assert vector_space(federation._local_embedding_fingerprint()["embed_model"]) == "encoder@2"
    assert not federation._awaits_producer("encoder")


@pytest.mark.asyncio
async def test_an_unanswered_endpoint_reports_no_identity_of_its_own(tmp_path, network, monkeypatch, _embedder_state):
    monkeypatch.setenv("MNEMOS_EMBED_BACKEND", "http")
    monkeypatch.setenv("MNEMOS_EMBED_HTTP_MODEL", "encoder")
    embedder = _embedder(tmp_path, model="encoder")
    monkeypatch.setattr(embedder_module, "_embedder", embedder)
    network.down.add("192.0.2.10")
    await embedder.embed("one")
    assert embedder_module.producer_identity() is None
