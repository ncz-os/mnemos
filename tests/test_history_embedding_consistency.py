"""History, restore and vector bookkeeping agree, on every backend.

SQLite always runs; the other arms need ``MNEMOS_TEST_<ENGINE>_DSN``.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace

import pytest

from mnemos.api.routes import dag as dag_routes
from mnemos.api.routes import memories as memory_routes
from mnemos.api.routes import versions as version_routes
from mnemos.core.auth_context import UserContext
from mnemos.core.embedding_identity import VectorIdentity, VectorRefused, tag_vector
from mnemos.domain.embedding_attribution import reembed_store
from mnemos.domain.embedding_backfill import backfill_embeddings
from tests.test_conditional_embedding_mutations_live import _ROOT, backend_case  # noqa: F401
from tests.test_vector_space_cross_backend import BGE, NOMIC, _clear, _defaults, _vector, store  # noqa: F401

pytestmark = pytest.mark.asyncio

ADMIN = UserContext(user_id="admin", group_ids=[], role="root", namespace="alice-ns", authenticated=True)


async def _revision(store, memory_id):  # noqa: F811
    async with store.backend.transactional() as tx:
        return await store.backend.memories.fetch_memory_content_revision(tx, memory_id)


async def _rows(store, sql, *params):  # noqa: F811
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with store.backend.transactional() as tx:
        return await _Ops(tx, transaction_dialect(tx)).fetchall(sql, *params)


async def _update(store, memory_id, **fields):  # noqa: F811
    async with store.backend.transactional() as tx:
        assert await store.backend.memories.update_memory(tx, memory_id, visibility=_ROOT, fields=fields)


async def _branch_deleted(store, memory_id):  # noqa: F811
    rows = await _rows(store, "SELECT deleted_at FROM memory_branches WHERE memory_id = ? AND name = 'main'", memory_id)
    return rows[0]["deleted_at"] is not None


async def test_search_and_context_leave_out_memories_not_in_use(store):  # noqa: F811
    try:
        live = await store.add("live", BGE)
        deleted = await store.add("deleted", BGE)
        archived = await store.add("archived", BGE)
        await store.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", deleted)
        await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", archived)
        found = await store.search(BGE)
        assert live in found and deleted not in found
        async with store.backend.transactional() as tx:
            rows = await store.backend.memories.fetch_memory_context(tx, "text of", ADMIN, limit=50)
        context = {row["id"] for row in rows}
        assert deleted not in context and archived not in context
    finally:
        await store.execute("UPDATE memories SET deleted_at = NULL WHERE id = ?", deleted)
        await _clear(store)


async def test_the_first_recorded_version_keeps_the_group_the_memory_had(store):  # noqa: F811
    if store.engine in ("sqlite", "postgres"):
        pytest.skip("history of a memory without versions is recorded by the other engines")
    try:
        row = await store.add("old", embed=False)
        await store.execute("DELETE FROM memory_branches WHERE memory_id = ?", row)
        await store.execute("DELETE FROM memory_versions WHERE memory_id = ?", row)
        await _update(store, row, content="new text", group_id="later-group")
        versions = await _rows(
            store, "SELECT version_num, group_id FROM memory_versions WHERE memory_id = ? ORDER BY version_num", row
        )
        assert [v["group_id"] for v in versions] == [None, "later-group"]
    finally:
        await _clear(store)


async def test_a_new_version_puts_the_branch_of_a_live_memory_back_in_use(store):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        await store.execute("UPDATE memory_branches SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ?", row)
        await _update(store, row, content="new text")
        assert not await _branch_deleted(store, row)
    finally:
        await _clear(store)


@pytest.mark.parametrize("deleted", [False, True])
async def test_release_snapshot_keeps_the_branch_in_step_with_the_memory(store, deleted):  # noqa: F811
    from mnemos.persistence.version_snapshot import snapshot_consolidation_release
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    try:
        mid = await store.add("row", embed=False)
        if deleted:
            await store.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", mid)
        else:
            await store.execute("UPDATE memory_branches SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ?", mid)
        async with store.backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            row = await ops.fetchone("SELECT id, content, deleted_at FROM memories WHERE id = ?", mid)
            await snapshot_consolidation_release(ops, row)
        (head,) = await _rows(
            store,
            "SELECT b.deleted_at AS branch_time, v.deleted_at AS version_time, v.snapshot_by "
            "FROM memory_branches b JOIN memory_versions v ON v.id = b.head_version_id "
            "WHERE b.memory_id = ? AND b.name = 'main'",
            mid,
        )
        assert head["snapshot_by"] == "system:consolidation-release"
        assert head["branch_time"] == head["version_time"] == row["deleted_at"]
    finally:
        await _clear(store)


async def test_an_imported_head_follows_whether_the_memory_is_live(store):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        head = (await _rows(store, "SELECT head_version_id FROM memory_branches WHERE memory_id = ?", row))[0]
        await store.execute("UPDATE memory_branches SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ?", row)

        async def upsert():
            async with store.backend.transactional() as tx:
                await store.backend.memory_branches.upsert_memory_branch_head(
                    tx, memory_id=row, branch="main", head_version_id=head["head_version_id"]
                )

        await store.execute("UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", row)
        await upsert()
        assert await _branch_deleted(store, row)
        await store.execute("UPDATE memories SET deleted_at = NULL WHERE id = ?", row)
        await upsert()
        assert not await _branch_deleted(store, row)
    finally:
        await _clear(store)


async def test_a_deletion_version_follows_an_undeleted_version(store):  # noqa: F811
    if store.engine != "postgres":
        pytest.skip("only the PostgreSQL trigger records a version on deletion")
    try:
        row = await store.add("row", embed=False)
        await _update(store, row, content="second text")
        first, second = [
            v["id"]
            for v in await _rows(store, "SELECT id FROM memory_versions WHERE memory_id = ? ORDER BY version_num", row)
        ]
        await store.execute("UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", second)
        await store.execute("UPDATE memories SET group_id = ? WHERE id = ?", "final-group", row)
        await store.execute("DELETE FROM memories WHERE id = ?", row)
        parent = await _rows(
            store,
            "SELECT parent_version_id, group_id FROM memory_versions WHERE memory_id = ? AND change_type = 'delete'",
            row,
        )
        assert str(parent[0]["parent_version_id"]) == str(first)
        assert parent[0]["group_id"] == "final-group"
    finally:
        await _clear(store)


async def test_the_restore_parameter_restores_an_archived_memory(store, monkeypatch):  # noqa: F811
    try:
        row = await store.add("row", BGE)
        async with store.backend.transactional() as tx:
            await store.backend.admin_lifecycle.archive_memory(tx, row, "admin")

        async def nothing():
            return None

        monkeypatch.setattr(memory_routes, "_backend_or_503", lambda: store.backend)
        monkeypatch.setattr(memory_routes, "_invalidate_caches_after_mutation", nothing)
        # The restore runs where the archival feature is switched on.
        monkeypatch.setattr(memory_routes, "_require_restore_enabled", lambda: None)
        item = await memory_routes.get_memory(
            row,
            SimpleNamespace(headers={}),
            include_archived=False,
            restore=True,
            operational=False,
            user=ADMIN,
        )
        body = json.loads(item.body) if hasattr(item, "body") else item.model_dump()
        # Non-operational reads frame the content as retrieved data.
        assert "text of row" in body["content"]
        if store.engine == "postgres":
            latest = await _rows(
                store,
                "SELECT snapshot_by FROM memory_versions WHERE memory_id = ? ORDER BY version_num DESC LIMIT 1",
                row,
            )
            assert latest[0]["snapshot_by"] == "admin"
    finally:
        await store.execute("DELETE FROM memory_archive WHERE id = ?", row)
        await _clear(store)


async def test_history_listings_carry_what_masking_needs(store):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        scope = version_routes._history_visibility(ADMIN)
        async with store.backend.transactional() as tx:
            listed = await store.backend.memory_versions.list_memory_versions(tx, row, "main", scope)
            contents = await store.backend.memory_versions.fetch_version_contents(tx, row, [1], "main", scope)
        for found in (listed[0], contents[0]):
            assert found["namespace"] == "alice-ns"
            assert "metadata" in found.keys()
    finally:
        await _clear(store)


async def test_previews_and_diffs_apply_the_recorded_spans(monkeypatch):
    content = "the codeword is marmalade today"
    spans = {"secret_redact_fields": {"content": [[16, 25]]}}
    rows = [
        {
            "version_num": number,
            "content": content + suffix,
            "metadata": spans,
            "namespace": "alice-ns",
            "snapshot_at": datetime(2026, 1, 1),
            "snapshot_by": None,
            "change_type": "create",
            "branch": "main",
        }
        for number, suffix in ((1, ""), (2, " and after"))
    ]

    class _Versions:
        async def list_memory_versions(self, *_args):
            return rows

        async def fetch_version_contents(self, *_args):
            return rows

    class _Memories:
        async def assert_memory_readable(self, *_args):
            return None

    class _Backend:
        memories = _Memories()
        memory_versions = _Versions()

        @asynccontextmanager
        async def transactional(self):
            yield object()

    async def no_rls(*_args):
        return None

    monkeypatch.setattr(version_routes, "backend_or_503", lambda: _Backend())
    monkeypatch.setattr(version_routes, "maybe_set_pg_rls", no_rls)
    listed = await version_routes.list_versions("m", branch="main", user=ADMIN)
    diff = await version_routes.diff_versions("m", from_version=1, to_version=2, branch="main", user=ADMIN)
    assert "marmalade" not in listed[0].content_preview
    assert "marmalade" not in diff.diff


def _dag_routes(store, monkeypatch):  # noqa: F811
    monkeypatch.setattr(dag_routes._lc, "_persistence_backend", store.backend, raising=False)


def _record_audit(monkeypatch):
    written = []

    async def write(backend, tx, **entry):
        written.append((entry["op"], entry["memory_id_str"], entry["writer_id"]))

    async def snapshot(tx, memory_id, lock=True):
        return {"id": memory_id}

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setattr("mnemos.audit.route_helper.write_configured_audit_entry", write)
    monkeypatch.setattr("mnemos.audit.route_helper.fetch_audit_snapshot", snapshot)
    return written


async def test_a_revert_into_main_is_audited_and_names_its_user(store, monkeypatch):  # noqa: F811
    from mnemos.audit.route_helper import fetch_audit_snapshot

    try:
        row = await store.add("row", embed=False)
        await _update(store, row, content="second text")
        async with store.backend.transactional() as tx:
            await store.backend.memories.upsert_memory_embedding(tx, row, _vector(store.dim))
            assert (await fetch_audit_snapshot(tx, row, lock=False))["embedding"] is not None
        monkeypatch.setattr(dag_routes._lc, "_persistence_backend", store.backend)
        written = _record_audit(monkeypatch)
        await version_routes.revert_memory(row, 1, branch="main", user=ADMIN)
        assert written == [("update", row, "admin")]
        latest = await _rows(
            store,
            "SELECT content, snapshot_by FROM memory_versions WHERE memory_id = ? ORDER BY version_num DESC",
            row,
        )
        assert (latest[0]["content"], latest[0]["snapshot_by"]) == ("text of row", "admin")
        async with store.backend.transactional() as tx:
            assert (await fetch_audit_snapshot(tx, row, lock=False))["embedding"] is None
    finally:
        await _clear(store)


async def test_a_merge_into_main_is_audited(store, monkeypatch):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        _dag_routes(store, monkeypatch)
        await dag_routes.create_branch(row, dag_routes.BranchCreateRequest(name="side"), user=ADMIN)
        await _update(store, row, content="second text")
        await version_routes.revert_memory(row, 1, branch="main", user=ADMIN)
        # The side branch gets a commit of its own to merge back.
        await store.execute(
            "UPDATE memory_versions SET content = 'side text' WHERE id = "
            "(SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = 'side')",
            row,
        )
        written = _record_audit(monkeypatch)
        result = await dag_routes.merge_branch(
            row, dag_routes.MergeRequest(source_branch="side"), target_branch="main", user=ADMIN
        )
        assert result.success
        assert written == [("update", row, "admin")]
    finally:
        await _clear(store)


async def test_a_commit_does_not_name_a_parent_it_would_not_return(store, monkeypatch):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        await _update(store, row, content="second text")
        await store.execute(
            "UPDATE memory_versions SET namespace = 'vault' WHERE memory_id = ? AND version_num = 1", row
        )
        head = await _rows(
            store, "SELECT commit_hash FROM memory_versions WHERE memory_id = ? AND version_num = 2", row
        )
        monkeypatch.setattr(dag_routes._lc, "_persistence_backend", store.backend)
        commit = await dag_routes.get_commit(row, head[0]["commit_hash"], user=ADMIN)
        assert commit.parent_hash is None
    finally:
        await _clear(store)


async def test_an_archived_memory_is_not_filled(store):  # noqa: F811
    try:
        row = await store.add("row", embed=False)
        revision = await _revision(store, row)
        await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", row)
        async with store.backend.transactional() as tx:
            assert not await store.backend.memories.fill_pending_embedding(
                tx, row, tag_vector(_vector(store.dim), BGE), revision=revision
            )
    finally:
        await _clear(store)


async def test_a_refused_model_ends_the_backfill(store, monkeypatch):  # noqa: F811
    try:
        await store.add("row", embed=False)

        async def refuse(*_args, **_kwargs):
            raise VectorRefused("the store cannot take a vector of this model or width")

        monkeypatch.setattr(type(store.backend.memories), "fill_pending_embedding", refuse)

        async def embed(texts):
            return [tag_vector(_vector(store.dim), BGE) for _ in texts]

        with pytest.raises(VectorRefused):
            await backfill_embeddings(store.backend, apply=True, embed_batch=embed)
    finally:
        await _clear(store)


async def test_a_reembed_counts_vectors_that_lost_their_record(store):  # noqa: F811
    try:
        model = VectorIdentity(f"local-{store.dim}d-model")
        kept = await store.add("kept", model)
        await store.add("pending", embed=False)

        async def embed(texts):
            # A writer without model records replaces a vector during the run.
            if texts == ["text of pending"]:
                async with store.backend.transactional() as tx:
                    await store.backend.memories.upsert_memory_embedding(tx, kept, _vector(store.dim, 0.5))
            return [tag_vector(_vector(store.dim), model) for _ in texts]

        done = await reembed_store(store.backend, model.model, apply=True, embed_batch=embed)
        assert done["unverified"] == 1
    finally:
        await _clear(store)


async def test_returning_memories_claim_an_empty_store_under_the_lock(store, monkeypatch):  # noqa: F811
    try:
        row = await store.add("row", BGE)
        await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", row)
        await store.execute("UPDATE embedding_store_claim SET vector_space = NULL")
        taken = []
        original = type(store.backend.memories)._lock_space_claim

        async def lock(self, ops, *args, **options):
            taken.append(True)
            return await original(self, ops, *args, **options)

        monkeypatch.setattr(type(store.backend.memories), "_lock_space_claim", lock)
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.forget_foreign_vectors(tx, [row]) == []
        assert taken
    finally:
        await _clear(store)


async def test_a_hard_delete_leaves_no_native_vector(store):  # noqa: F811
    if store.engine != "sqlite":
        pytest.skip("the native vector index is a side table on SQLite only")
    if not store.backend._vec_loaded:
        pytest.skip("sqlite-vec is not loadable here")
    try:
        row = await store.add("row", BGE)
        await store.add("other", BGE)
        await store.execute("UPDATE memory_embedding_index_state SET complete = 1")
        async with store.backend.transactional() as tx:
            await store.backend.memories.delete_memory(tx, row, visibility=_ROOT, request_kind="admin_purge")
        assert not await _rows(store, "SELECT memory_id FROM memory_embedding_vec WHERE memory_id = ?", row)
        state = await _rows(store, "SELECT complete FROM memory_embedding_index_state")
        assert state[0]["complete"] == 1
    finally:
        await _clear(store)


async def test_foreign_key_checks_return_after_a_failed_restore(monkeypatch):
    from mnemos.persistence import mysql

    async def stored(_cursor):
        return [("memory_versions", "fk", "memory_id", "CASCADE", "CASCADE")]

    class _Cursor:
        statements: list[str] = []

        async def execute(self, sql, *_args):
            self.statements.append(sql)
            if sql.startswith("ALTER TABLE"):
                raise RuntimeError("refused")

        async def fetchone(self):
            return None

    monkeypatch.setattr(mysql, "_stored_memory_keys", stored)
    cursor = _Cursor()
    with pytest.raises(RuntimeError):
        await mysql._restore_memory_keys(cursor)
    assert cursor.statements[-1] == "SET SESSION foreign_key_checks = 1"


async def test_a_returning_memory_without_text_keeps_its_vector(store):  # noqa: F811
    try:
        await store.add("live", BGE)
        with_text = await store.add("with-text", NOMIC)
        blank = await store.add("blank", NOMIC)
        await store.execute("UPDATE memories SET content = '   ' WHERE id = ?", blank)
        for row in (with_text, blank):
            await store.execute("UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", row)
        async with store.backend.transactional() as tx:
            assert await store.backend.memories.forget_foreign_vectors(tx, [with_text, blank]) == [with_text]
            records = await store.backend.memories.fetch_embedding_models(tx, [with_text, blank])
        assert set(records) == {blank}
    finally:
        await _clear(store)
