"""Rules for publication, history reads, archive checks and restores."""

from __future__ import annotations

import asyncio
import inspect
import json
import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import pytest_asyncio

import mnemos.core.lifecycle as lifecycle
from mnemos.api.dependencies import UserContext
from mnemos.core.secret_detection import VAULT_NAMESPACE, VAULTED_METADATA_KEY
from mnemos.persistence.sqlite import SqliteBackend

TOKEN = "ghp_" + "a1B2c3D4e5" * 4


def _user(role: str = "user") -> UserContext:
    return UserContext(user_id="alice", group_ids=[], role=role, namespace="alice-ns", authenticated=True)


@pytest_asyncio.fixture
async def backend(tmp_path):
    store = SqliteBackend(tmp_path / "rules.sqlite3", SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    await store.open()
    try:
        yield store
    finally:
        await store.close()


@pytest.fixture
def routes(backend, monkeypatch):
    from mnemos.api.routes import memories

    async def _no_embed(_text):
        return None

    async def _quiet(*_args, **_kwargs):
        return None

    monkeypatch.setattr(lifecycle, "_persistence_backend", backend)
    monkeypatch.setattr(lifecycle, "_get_embedding", _no_embed)
    monkeypatch.setattr(memories, "_get_embedding", _no_embed)
    monkeypatch.setattr(memories, "_publish_nats_with_timeout", _quiet)
    monkeypatch.setattr(memories, "_invalidate_caches_after_mutation", _quiet)
    return memories


async def _create(routes, content="plain words", **kwargs):
    from fastapi import Response

    from mnemos.domain.models import MemoryCreateRequest

    return await routes.create_memory(
        MemoryCreateRequest(content=content, category="facts", **kwargs), Response(), user=_user()
    )


async def _run(backend, sql, *params):
    async with backend.transactional() as tx:
        cursor = await tx.conn.execute(sql, params)
        return await cursor.fetchall()


# ── publication ──────────────────────────────────────────────────────


def _row(**overrides):
    row = {
        "id": "m1",
        "namespace": "work",
        "permission_mode": 644,
        "content": f"key {TOKEN}",
        "verbatim_content": f"key {TOKEN}",
        "category": "facts",
        "subcategory": TOKEN,
        "source_session": TOKEN,
        "metadata": {"note": TOKEN},
        "federation_source": None,
        "updated": datetime.now(timezone.utc),
    }
    row.update(overrides)
    return row


def test_published_events_follow_the_vault_marker_and_mask_text():
    from mnemos.persistence import nats_events

    marked = _row(metadata={VAULTED_METADATA_KEY: True})
    assert nats_events.federation_memory_upsert_event(marked) is None
    withdrawal = nats_events.federation_memory_withdrawal_event(marked)
    assert withdrawal["event_type"] == nats_events.FEDERATION_WITHDRAW_EVENT
    assert TOKEN not in json.dumps(withdrawal, default=str)
    assert TOKEN not in json.dumps(nats_events.federation_memory_upsert_event(_row()), default=str)


@pytest.mark.asyncio
async def test_feed_variants_apply_recorded_spans_before_projection():
    from mnemos.api.routes.federation import _feed_item_from_row
    from mnemos.domain.federation import native_bridge
    from mnemos.persistence.federation_journal import _resolve
    from mnemos.persistence.nats_events import federation_memory_upsert_event

    row = _row(
        content="one alpha", compressed_content="beta two", verbatim_content="third gamma",
        category=TOKEN, owner_id="alice", source_model=TOKEN, source_provider=TOKEN, source_agent=TOKEN,
        quality_rating=75, created=datetime.now(timezone.utc),
        metadata=json.dumps({"secret_redact_fields": {
            "content": [[4, 9]], "compressed_content": [[0, 4]], "verbatim_content": [[6, 11]],
        }}),
    )
    for item in (
        _feed_item_from_row(row, include_compressed=True).model_dump(),
        json.loads(native_bridge.serialize_memory_rows([row]))[0],
        federation_memory_upsert_event(row),
    ):
        assert item["content"] == "one [REDACTED]"
        assert item["verbatim_content"] == "third [REDACTED]"
        if "compressed_content" in item:
            assert item["compressed_content"] == "[REDACTED] two"
        assert TOKEN not in str(item)
    projected = await _resolve(
        {"seq": 1, "changed_at": row["updated"]},
        {
            **row, "journal_sequence": 1, "journal_compressed": row["compressed_content"],
            "stored_compressed_content": row["compressed_content"],
        },
        [], [],
    )
    item = _feed_item_from_row(projected, include_compressed=True)
    assert item.content == item.compressed_content == "[REDACTED] two"
    assert item.verbatim_content is None
    native = json.loads(native_bridge.serialize_memory_rows([projected]))[0]
    assert native["content"] == native["compressed_content"] == item.content
    assert native["verbatim_content"] is None
    event = federation_memory_upsert_event({**row, "verbatim_content": None})
    assert event["verbatim_content"] == event["content"] == "one [REDACTED]"


@pytest.mark.asyncio
@pytest.mark.parametrize("matching_field", ["content", "verbatim_content"])
async def test_feed_keeps_clean_fields_when_the_variant_matches_one(matching_field):
    from mnemos.api.routes.federation import _feed_item_from_row
    from mnemos.domain.federation.native_bridge import serialize_memory_rows
    from mnemos.persistence.federation_journal import _resolve

    summary = "ordinary summary"
    description = "a longer description with additional details"
    content, verbatim = (summary, description) if matching_field == "content" else (description, summary)
    row = _row(
        category="facts",
        subcategory=None,
        owner_id="alice",
        quality_rating=75,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        created=datetime.now(timezone.utc),
        content=content,
        verbatim_content=verbatim,
        stored_compressed_content="first draft",
        journal_compressed=summary,
        journal_sequence=1,
        metadata={"secret_redact_fields": {"compressed_content": [[0, 5]]}},
    )
    projected = await _resolve({"seq": 1, "changed_at": row["updated"]}, row, [], [])
    assert projected["compressed_content"] == summary
    item = _feed_item_from_row(projected, include_compressed=True)
    native = json.loads(serialize_memory_rows([projected]))[0]
    assert item.content == native["content"] == content
    assert item.verbatim_content == native["verbatim_content"] == verbatim
    assert item.compressed_content == native["compressed_content"] == "[REDACTED]"


def test_a_received_withdrawal_names_only_the_memory():
    from mnemos.workers.federation_memory_nats_consumer import _withdrawal_from_event

    memory = _withdrawal_from_event(
        {"memory_id": "m1", "updated": "2026-12-25T12:00:00Z"}, SimpleNamespace(name="peer"),
    )
    assert memory["type"] == "withdrawal" and memory["id"] == "m1" and "content" not in memory


@pytest.mark.asyncio
async def test_a_rolled_back_scope_publishes_nothing(monkeypatch):
    from mnemos.persistence import nats_events
    from mnemos.persistence import postgres

    class _Nested:
        async def start(self):
            return None

        async def rollback(self):
            return None

        async def commit(self):
            return None

    class _Conn:
        def transaction(self):
            return _Nested()

        async def fetchrow(self, _sql, memory_id):
            return _row(id=memory_id, content="x", verbatim_content="x", metadata={})

    class _Tx:
        async def commit(self):
            return None

    published = []
    monkeypatch.setattr(nats_events, "federation_nats_enabled", lambda: True)

    async def _publish(event):
        published.append(event["memory_id"])

    monkeypatch.setattr(nats_events, "publish_federation_memory_upsert_event", _publish)
    tx = postgres.PostgresTransaction(_Conn(), _Tx())
    await postgres._queue_federation_nats_upsert_from_db(tx, "kept")
    with pytest.raises(RuntimeError):
        async with tx.savepoint():
            await postgres._queue_federation_nats_upsert_from_db(tx, "undone")
            tx.add_after_commit(lambda: published.append("undone-callback"))
            raise RuntimeError("item failed")
    await tx.commit()
    assert published == ["kept"]


@pytest.mark.asyncio
async def test_rows_marked_after_publication_get_a_new_sequence(backend, routes):
    from mnemos.persistence import federation_journal

    created = await _create(routes, permission_mode=644)
    repo = SimpleNamespace()
    async with backend.transactional() as tx:
        ops = federation_journal._ops(tx)
        await federation_journal._publish(ops)
        await federation_journal._withdraw_protected_publications(repo, ops)
    before = await _run(backend, "SELECT new_exportable FROM federation_changes WHERE memory_id = ?", created.id)
    await _run(
        backend,
        "UPDATE memories SET metadata = ? WHERE id = ?",
        json.dumps({VAULTED_METADATA_KEY: True}),
        created.id,
    )
    # As an upgraded store stands: the marked row's last event says it is open.
    await _run(backend, "UPDATE federation_changes SET new_exportable = 1 WHERE memory_id = ?", created.id)
    async with backend.transactional() as tx:
        await federation_journal._withdraw_protected_publications(SimpleNamespace(), federation_journal._ops(tx))
    after = await _run(
        backend,
        "SELECT new_exportable FROM federation_changes WHERE memory_id = ? ORDER BY seq",
        created.id,
    )
    assert len(after) > len(before)
    assert after[-1]["new_exportable"] == 0


def test_every_federation_predicate_leaves_out_marked_rows():
    from mnemos.core import eligibility

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE m (metadata TEXT)")
    conn.executemany("INSERT INTO m VALUES (?)", [(None,), ("{}",), (json.dumps({VAULTED_METADATA_KEY: True}),)])
    kept = conn.execute(f"SELECT COUNT(*) FROM m WHERE {eligibility.unmarked_vault_sql('metadata')}").fetchone()[0]
    conn.close()
    assert kept == 2
    for predicate in (
        eligibility.eligible_for_federation,
        eligibility.eligible_for_federation_export,
        eligibility.eligible_for_federation_export_excluding_peer,
        eligibility.eligible_for_federation_tombstone,
    ):
        assert VAULTED_METADATA_KEY in predicate("m")


# ── history ──────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_marked_snapshots_are_outside_non_root_history(backend, routes):
    created = await _create(routes)
    async with backend.transactional() as tx:
        rows = await backend.memories.fetch_memory_versions(tx, created.id, "main", _user())
    assert len(rows) == 1
    await _run(
        backend,
        "UPDATE memory_versions SET metadata = ? WHERE memory_id = ?",
        json.dumps({VAULTED_METADATA_KEY: True}),
        created.id,
    )
    async with backend.transactional() as tx:
        assert await backend.memories.fetch_memory_versions(tx, created.id, "main", _user()) == []
        assert await backend.memories.fetch_memory_version(tx, created.id, 1, "main", _user()) is None
        assert await backend.memories.fetch_memory_log(tx, created.id, "main", 10, _user()) == []


def test_every_version_clause_builder_tests_the_marker():
    from mnemos.core.visibility import version_visibility_predicate
    from mnemos.persistence import db2, mysql, oracle, sqlite
    from mnemos.persistence.visibility import VisibilityFilter

    clauses = [
        version_visibility_predicate("alice", [], 1)[0],
        sqlite._version_visibility_clause(_user(), []),
        mysql._version_visibility_clause("alice", [], namespace="n")[0],
        oracle._version_visibility_clause("alice", [], namespace="n")[0],
        oracle._oracle_version_where_nonroot(_user())[0],
        db2._version_visibility_clause("alice", [], namespace="n")[0],
    ]
    root = VisibilityFilter.for_read(_user("root"), namespace=None)
    if VAULT_NAMESPACE in root.exclude_namespaces:
        clauses.append(mysql._version_root_exclusion(root)[0])
    assert all(VAULTED_METADATA_KEY in clause for clause in clauses)


def test_history_labels_are_masked_like_the_body():
    from mnemos.api.routes.versions import _row_to_version

    row = {
        "id": "v1",
        "memory_id": "m1",
        "version_num": 1,
        "content": "plain",
        "category": "facts",
        "subcategory": TOKEN,
        "metadata": None,
        "owner_id": "alice",
        "namespace": "n",
        "permission_mode": 600,
        "source_session": TOKEN,
        "snapshot_at": "2026-01-01T00:00:00",
        "snapshot_by": TOKEN,
        "change_type": "create",
    }
    assert TOKEN not in _row_to_version(row, redact_secrets=True).model_dump_json()


@pytest.mark.asyncio
async def test_mcp_history_masks_labels(backend, routes, monkeypatch):
    from mnemos.mcp.tools import dag

    created = await _create(routes)
    await _run(backend, "UPDATE memory_versions SET subcategory = ?, snapshot_by = ?", TOKEN, TOKEN)
    monkeypatch.setattr(dag, "_get_persistence_backend", lambda: backend)
    for call in (
        dag.tool_list_memory_versions(created.id, user=_user()),
        dag.tool_get_memory_version(created.id, 1, user=_user()),
    ):
        result = await call
        assert result["success"], result
        assert TOKEN not in json.dumps(result, default=str)


def test_commit_description_is_not_metadata_drift():
    from mnemos.core.server_metadata import same_versioned_metadata

    assert same_versioned_metadata('{"a": 1}', '{"a": 1, "commit_message": "superseded"}')
    assert not same_versioned_metadata('{"a": 1}', '{"a": 2}')


def test_a_number_held_twice_is_refused():
    from mnemos.persistence.base import AmbiguousVersionNumber, require_one_per_number

    with pytest.raises(AmbiguousVersionNumber):
        require_one_per_number([{"version_num": 2}, {"version_num": 2}], "m1", "main")
    assert require_one_per_number([{"version_num": 1}, {"version_num": 2}], "m1", "main")


@pytest.mark.asyncio
async def test_a_deleted_branch_is_neither_exported_nor_a_head(backend, routes):
    from mnemos.persistence.branch_log import usable_branch_head

    created = await _create(routes)
    async with backend.transactional() as tx:
        head = await usable_branch_head(tx, created.id, "main")
    await _run(
        backend,
        "INSERT INTO memory_branches (memory_id, name, head_version_id, deleted_at) "
        "VALUES (?, 'draft', ?, '2026-01-01')",
        created.id,
        head,
    )
    async with backend.transactional() as tx:
        rows = await backend.memory_branches.fetch_memory_branches_for_export(tx, [created.id])
        assert [row["name"] for row in rows] == ["main"]
        assert await usable_branch_head(tx, created.id, "draft") is None


def test_a_limited_export_states_no_parent_it_leaves_out():
    from mnemos.domain.portability.export import _bound_ancestry

    entries = [{"id": "b", "payload": {"id": "b", "parent_version_id": "a", "merge_parents": ["a"]}}]
    _bound_ancestry(entries)
    assert entries[0]["payload"] == {"id": "b", "parent_version_id": None, "merge_parents": None}


# ── archives ─────────────────────────────────────────────────────────


def test_archive_checks_match_what_a_restore_accepts():
    from mnemos.domain.portability.archives import is_unbacked_archive, read_archive

    blank = {"archive": {"memory": {"content": "  "}}}
    assert read_archive(blank) is not None
    with pytest.raises(ValueError):
        read_archive({"archive": {"memory": {"content": None}}})
    with pytest.raises(ValueError):
        read_archive({"archive": {"memory": {"content": "x"}, "archived_at": "not a time"}})
    assert is_unbacked_archive({"id": "m1", "content": "edited", "archived_at": "2026-01-01"})
    assert not is_unbacked_archive({"id": "m1", "content": "edited"})


def test_an_archived_record_without_an_entry_says_so():
    from mnemos.domain.portability.serializers import _memory_to_record

    row = {
        "id": "m1",
        "content": "edited",
        "category": "facts",
        "namespace": "n",
        "owner_id": "alice",
        "archived_at": "2026-01-01T00:00:00+00:00",
    }
    record = _memory_to_record(row)
    payload = record.payload if hasattr(record, "payload") else record["payload"]
    assert payload["archived_at"].startswith("2026-01-01")


def test_a_warned_backup_prunes_nothing():
    from mnemos.tools.styx.source import _unbacked_warnings, _validate_http_export

    assert _unbacked_warnings(0) == ()
    assert _unbacked_warnings(2)
    assert "warnings" in _validate_http_export.__code__.co_varnames


@pytest.mark.asyncio
async def test_metadata_edits_of_an_archived_memory_are_refused(backend, routes):
    from fastapi import HTTPException

    from mnemos.domain.models import MemoryUpdateRequest

    created = await _create(routes)
    await _run(backend, "UPDATE memories SET archived_at = '2026-01-01T00:00:00+00:00' WHERE id = ?", created.id)
    for request in (
        MemoryUpdateRequest(metadata={"a": 1}),
        MemoryUpdateRequest(citations=[]),
        MemoryUpdateRequest(category="notes"),
        MemoryUpdateRequest(tags=["notes"]),
    ):
        with pytest.raises(HTTPException) as refused:
            await routes.update_memory(created.id, request, user=_user())
        assert refused.value.status_code == 409


# ── responses, diagnostics and vectors ───────────────────────────────


@pytest.mark.asyncio
async def test_a_merge_response_is_masked_like_a_read(backend, routes, monkeypatch):
    created = await _create(routes)
    await _run(backend, "UPDATE memories SET metadata = ? WHERE id = ?", json.dumps({"note": TOKEN}), created.id)

    async def _merge(*_args, **_kwargs):
        return SimpleNamespace(action="merge", existing_id=created.id)

    monkeypatch.setattr(routes, "evaluate_memory_create_dedup", _merge)
    merged = await _create(routes)
    assert merged.id == created.id and TOKEN not in merged.model_dump_json()


def test_the_model_note_fits_a_byte_counted_column():
    from mnemos.domain.federation import _bounded_model_note

    for name in ("\u3042" * 60 + "@" + "1" * 30, "\u3042" * 300):
        assert len(_bounded_model_note(name).encode()) <= 200
    assert _bounded_model_note("\u3042" * 300) != _bounded_model_note("\u3042" * 301)


@pytest.mark.asyncio
async def test_a_refused_vector_clears_nothing_a_second_time(monkeypatch):
    from contextlib import asynccontextmanager

    from mnemos.api import memory_mutations

    cleared = []

    async def _embed(_text):
        return [0.1] * 8

    async def _refuse(*_args):
        return False

    async def _clear(*_args, **_kwargs):
        cleared.append(1)
        return True

    @asynccontextmanager
    async def _transactional():
        yield object()

    monkeypatch.setattr(lifecycle, "_get_embedding", _embed)
    monkeypatch.setattr(memory_mutations, "admit_vector", _refuse)
    monkeypatch.setattr(memory_mutations, "_clear_memory_embedding", _clear)
    store = SimpleNamespace(transactional=_transactional, memories=object())
    await memory_mutations._reembed_memory_after_patch(
        store, "m1", embed_text="text", expected_revision="r1", already_cleared=True
    )
    assert cleared == []
    await asyncio.sleep(0)


# ── schema ───────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_startup_is_refused_while_an_identifier_compares_loosely(monkeypatch):
    from mnemos.persistence import mysql

    class _Cursor:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_exc):
            return False

        async def execute(self, sql, _params=None):
            self.sql = sql

        async def fetchall(self):
            if "information_schema.COLUMNS" in self.sql:
                return [("memory_versions", "namespace", 1)]
            return []

        async def fetchone(self):
            return ("memory_versions", "CREATE TABLE t (\n  `namespace` varchar(256),\n) DEFAULT CHARSET=utf8mb4")

    async def _no_deletions(_cursor, **_kwargs):
        return None

    monkeypatch.setattr(mysql, "_refuse_open_case_variant_deletions", _no_deletions)
    with pytest.raises(RuntimeError, match="memory_versions.namespace"):
        await mysql._ensure_mysql_identifier_collation(SimpleNamespace(cursor=_Cursor))


# ── restores, replays and history statements ─────────────────────────


@pytest.mark.asyncio
async def test_a_version_without_a_number_is_skipped_on_restore(backend, routes, tmp_path):
    from mnemos.domain.models import MemoryUpdateRequest
    from mnemos.portability import charon

    created = await _create(routes, content="first words")
    await routes.update_memory(created.id, MemoryUpdateRequest(content="second words"), user=_user())
    bundle = tmp_path / "bundle"
    await charon.export_bundle_from_backend(backend, bundle, include_sidecars=True, mode="full", include_history=True)
    sidecar = next(bundle.rglob(charon.MEMORY_VERSIONS_SIDECAR))
    rows = [json.loads(line) for line in sidecar.read_text().splitlines()]
    first = next(row for row in rows if int(row["version_num"]) == 1)
    first["version_num"] = None
    sidecar.write_text("".join(json.dumps(row) + "\n" for row in rows))

    other = SqliteBackend(tmp_path / "other.sqlite3", SimpleNamespace(database=SimpleNamespace(embedding_dim=8)))
    await other.open()
    try:
        report = await charon.import_bundle_to_backend(other, bundle, preserve_owner=True)
        assert report["unnumbered_versions_skipped"] == 1
        # The child of the skipped row does not point at a parent that is absent.
        assert report["version_parents_omitted"] == 1
        stored = await _run(other, "SELECT version_num, parent_version_id FROM memory_versions")
        assert sorted((row["version_num"], row["parent_version_id"]) for row in stored) == [(2, None)]
    finally:
        await other.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "differing",
    [
        {"verbatim_content": "other"}, {"verbatim_content": None}, {"verbatim_content": ""},
        {"owner_id": "bob"}, {"namespace": "else"}, {"permission_mode": 644},
    ],
)
async def test_a_head_matches_only_with_the_same_wording_and_tenancy(differing):
    from mnemos.portability import charon

    live = {
        "content": "words",
        "category": "facts",
        "subcategory": None,
        "verbatim_content": "words",
        "owner_id": "alice",
        "namespace": "work",
        "permission_mode": 600,
        "metadata": {},
    }

    async def _head(_tx, _version_id):
        return {**live, **differing}

    async def _live(_tx, _memory_id):
        return live

    store = SimpleNamespace(
        memory_versions=SimpleNamespace(fetch_memory_version_by_id=_head),
        memories=SimpleNamespace(fetch_memory_by_id=_live),
    )
    assert await charon._head_matches_memory(store, None, "m1", "v1") is False


@pytest.mark.asyncio
@pytest.mark.parametrize("branch", ["topic", "", None])
async def test_replayed_numbers_use_the_stored_branch(branch):
    from mnemos.persistence import postgres

    statements = []

    class _Conn:
        async def execute(self, sql, *params):
            statements.append(sql)
            if "INSERT INTO memory_versions" in sql:
                assert params[20] == "main"
                return "INSERT 0 1"
            return "SELECT 1"

        async def fetchrow(self, sql, *_params):
            statements.append(sql)
            return {"held": 1}

    status = await postgres.PostgresVersionRepository().insert_memory_version(
        postgres.PostgresTransaction(_Conn(), None),
        version_id="00000000-0000-0000-0000-000000000002",
        memory_id="m1",
        version_num=2,
        content="words",
        category="facts",
        subcategory=None,
        metadata_json="{}",
        verbatim_content="words",
        owner_id="alice",
        namespace="work",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        snapshot_at=None,
        snapshot_by=None,
        change_type="update",
        commit_hash="c",
        parent_version_id=None,
        branch=branch,
        merge_parents=[],
    )
    if not branch:
        assert status == "INSERT 0 1"
        return
    assert status == "INSERT 0 0"
    assert not any("INSERT INTO memory_versions" in sql for sql in statements)


def test_the_snapshot_trigger_takes_parents_from_undeleted_history():
    from pathlib import Path

    migration = (
        Path(__file__).resolve().parents[1]
        / "mnemos"
        / "db_migrations/migrations/0102_version_snapshot_live_parent.sql"
    )
    text = migration.read_text()
    assert text.count("branch = _branch AND deleted_at IS NULL") == 3
    assert "v.deleted_at IS NULL" in text


def test_merge_drops_the_vector_of_replaced_text():
    from mnemos.persistence import dag_writes, postgres_dag

    assert "THEN NULL ELSE embedding END" in inspect.getsource(postgres_dag.merge_branch)
    assert "clear_memory_embedding" in inspect.getsource(dag_writes.merge_memory_branch)


@pytest.mark.asyncio
async def test_a_backfilled_withdrawal_keeps_the_audience_of_the_last_event(backend, routes):
    from mnemos.persistence import federation_journal

    shared = await _create(routes, permission_mode=644)
    owned = await _create(routes, content="other words", permission_mode=600)
    async with backend.transactional() as tx:
        await federation_journal._publish(federation_journal._ops(tx))
    for memory in (shared, owned):
        await _run(
            backend,
            "UPDATE memories SET metadata = ? WHERE id = ?",
            json.dumps({VAULTED_METADATA_KEY: True}),
            memory.id,
        )
    await _run(
        backend, "UPDATE federation_changes SET new_exportable = 1, new_public = 1 WHERE memory_id = ?", shared.id
    )
    await _run(
        backend, "UPDATE federation_changes SET new_exportable = 1, new_public = 0 WHERE memory_id = ?", owned.id
    )
    async with backend.transactional() as tx:
        await federation_journal._withdraw_protected_publications(SimpleNamespace(), federation_journal._ops(tx))
    last = {}
    for memory in (shared, owned):
        rows = await _run(
            backend,
            "SELECT old_public, old_exportable, new_public, new_exportable, changed_at "
            "FROM federation_changes WHERE memory_id = ? ORDER BY seq",
            memory.id,
        )
        last[memory.id] = rows[-1]
    assert (last[shared.id]["old_public"], last[shared.id]["new_exportable"]) == (1, 0)
    assert (last[owned.id]["old_public"], last[owned.id]["old_exportable"]) == (0, 1)
    assert (last[owned.id]["new_public"], last[owned.id]["new_exportable"]) == (0, 0)
    stamp = last[shared.id]["changed_at"]
    assert len(stamp) == 29 and stamp[10] == "T" and stamp.endswith("+00:00")


def test_the_change_time_is_bound_in_the_column_type_of_each_backend():
    from mnemos.persistence import federation_journal

    assert isinstance(federation_journal._changed_at("sqlite"), str)
    for dialect in ("postgres", "db2", "oracle", "mysql", "mssql"):
        value = federation_journal._changed_at(dialect)
        assert isinstance(value, datetime) and value.tzinfo is not None


class _Request:
    headers: dict = {}


@pytest.mark.asyncio
@pytest.mark.parametrize("by_get", [False, True])
async def test_restore_reports_a_required_audit_failure_as_unavailable(backend, routes, monkeypatch, by_get):
    from fastapi import HTTPException
    from mnemos.api.routes import admin
    from mnemos.audit.route_helper import AuditChainContinuityError

    created = await _create(routes)
    async with backend.transactional() as tx:
        await backend.admin_lifecycle.archive_memory(tx, created.id, "alice")

    async def unavailable(*args, **kwargs):
        raise AuditChainContinuityError("audit storage details")

    monkeypatch.setattr(routes, "_require_restore_enabled", lambda: None)
    monkeypatch.setattr(admin, "_require_persephone_enabled", lambda: None)
    monkeypatch.setattr("mnemos.core.config.audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr("mnemos.audit.route_helper.write_transaction_audit", unavailable)
    with pytest.raises(HTTPException) as refused:
        if by_get:
            await routes.get_memory(created.id, _Request(), restore=True, user=_user())
        else:
            await admin.persephone_restore_memory(created.id, user=_user())
    assert refused.value.status_code == 503
    assert refused.value.detail == "required audit write unavailable"
    state = await _run(backend, "SELECT archived_at FROM memories WHERE id = ?", created.id)
    assert state[0]["archived_at"] is not None


@pytest.mark.asyncio
async def test_a_restore_by_get_follows_the_admin_restore_rules(backend, routes, monkeypatch):
    from fastapi import HTTPException

    created = await _create(routes, permission_mode=644)
    async with backend.transactional() as tx:
        await backend.admin_lifecycle.archive_memory(tx, created.id, "alice")
    other = UserContext(user_id="bob", group_ids=[], role="user", namespace="alice-ns", authenticated=True)
    monkeypatch.setattr(routes, "_require_restore_enabled", lambda: None)
    with pytest.raises(HTTPException) as refused:
        await routes.get_memory(created.id, _Request(), restore=True, user=other)
    assert refused.value.status_code == 403
    state = await _run(backend, "SELECT archived_at FROM memories WHERE id = ?", created.id)
    assert state[0]["archived_at"] is not None

    calls = []
    real = backend.admin_lifecycle.restore_memory

    async def _recording(tx, memory_id, restored_by, **bound):
        calls.append(bound)
        return await real(tx, memory_id, restored_by, **bound)

    monkeypatch.setattr(backend.admin_lifecycle, "restore_memory", _recording)
    await routes.get_memory(created.id, _Request(), restore=True, user=_user())
    assert calls == [{"expected_owner_id": "alice", "expected_namespace": "alice-ns"}]
    state = await _run(backend, "SELECT archived_at FROM memories WHERE id = ?", created.id)
    assert state[0]["archived_at"] is None
    # A live memory: nothing to restore, nothing written.
    await routes.get_memory(created.id, _Request(), restore=True, user=other)
    assert len(calls) == 1


def test_a_restore_by_get_is_refused_while_the_feature_is_off(routes, monkeypatch):
    from fastapi import HTTPException

    from mnemos.core import config

    monkeypatch.setattr(routes, "is_extra_installed", lambda _name: True)
    monkeypatch.setattr(config, "get_settings", lambda: SimpleNamespace(persephone=SimpleNamespace(enabled=False)))
    with pytest.raises(HTTPException) as refused:
        routes._require_restore_enabled()
    assert refused.value.status_code == 503


@pytest.mark.asyncio
@pytest.mark.parametrize("destination", [VAULT_NAMESPACE, "work", None])
async def test_a_withdrawal_notice_goes_where_the_row_was_published(monkeypatch, destination):
    from mnemos.persistence import nats_events
    from mnemos.persistence import postgres

    class _Nested:
        async def start(self):
            return None

        async def rollback(self):
            return None

        async def commit(self):
            return None

    stored = {
        "moved": _row(
            id="moved", content="x", verbatim_content="x", metadata={}, namespace="work", permission_mode=644
        ),
        "owned": _row(
            id="owned", content="x", verbatim_content="x", metadata={}, namespace="work", permission_mode=600
        ),
        "undone": _row(
            id="undone", content="x", verbatim_content="x", metadata={}, namespace="work", permission_mode=644
        ),
    }

    class _Conn:
        def transaction(self):
            return _Nested()

        async def fetchrow(self, _sql, memory_id):
            return stored[memory_id]

    class _Tx:
        async def commit(self):
            return None

    published = []
    monkeypatch.setattr(nats_events, "federation_nats_enabled", lambda: True)
    monkeypatch.setattr(nats_events, "federation_feed_include_private", lambda: False)

    async def _publish(event):
        published.append((event["event_type"], event["memory_id"], event["namespace"]))

    monkeypatch.setattr(nats_events, "publish_federation_memory_upsert_event", _publish)
    tx = postgres.PostgresTransaction(_Conn(), _Tx())
    for memory_id in ("moved", "owned"):
        await postgres._note_federation_prior_state(tx, memory_id)
        stored[memory_id] = (
            _row(id=memory_id, namespace=destination, permission_mode=600, metadata={})
            if destination is not None else None
        )
        await postgres._queue_federation_nats_upsert_from_db(tx, memory_id)
    with pytest.raises(RuntimeError):
        async with tx.savepoint():
            await postgres._note_federation_prior_state(tx, "undone")
            raise RuntimeError("item failed")
    assert "undone" not in tx.federation_prior
    await tx.commit()
    assert published == [(nats_events.FEDERATION_WITHDRAW_EVENT, "moved", "work")]


@pytest.mark.asyncio
async def test_a_memory_that_outlives_an_erasure_gets_an_update_record(backend, routes, monkeypatch):
    from mnemos.audit import route_helper
    from mnemos.persistence import memory_references
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    gone = await _create(routes, permission_mode=644)
    stays = await _create(routes, content="other words", permission_mode=644)
    await _run(backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", gone.id)
    await _run(
        backend,
        "UPDATE memories SET consolidated_into = ?, consolidated_at = CURRENT_TIMESTAMP, namespace = ? WHERE id = ?",
        gone.id,
        "elsewhere",
        stays.id,
    )
    owner = (await _run(backend, "SELECT owner_id, namespace FROM memories WHERE id = ?", gone.id))[0]
    recorded = []

    async def _record(tx, *, op, memory_id_str, snapshot, writer_id, actor=None):
        recorded.append((op, memory_id_str, snapshot["namespace"]))

    monkeypatch.setattr(route_helper, "write_transaction_audit", _record)
    async with backend.transactional() as tx:
        ops = _Ops(tx, transaction_dialect(tx))
        await memory_references.release_references_to_swept(ops, owner["owner_id"], owner["namespace"])
    assert recorded == [("update", stays.id, "elsewhere")]
    after = await _run(backend, "SELECT consolidated_into FROM memories WHERE id = ?", stays.id)
    assert after[0]["consolidated_into"] is None

    await _run(backend, "UPDATE memories SET consolidated_into = ? WHERE id = ?", gone.id, stays.id)

    async def _refuse(tx, **_kwargs):
        raise RuntimeError("audit unavailable")

    monkeypatch.setattr(route_helper, "write_transaction_audit", _refuse)
    with pytest.raises(RuntimeError):
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            await memory_references.release_references_to_swept(ops, owner["owner_id"], owner["namespace"])
    after = await _run(backend, "SELECT consolidated_into FROM memories WHERE id = ?", stays.id)
    assert after[0]["consolidated_into"] == gone.id


@pytest.mark.asyncio
async def test_the_connection_form_releases_by_id_and_records_each_update(monkeypatch):
    from mnemos.audit import route_helper
    from mnemos.persistence import deletion_ops, memory_references
    from mnemos.workers import deletion_request_worker

    statements = []

    class _Conn:
        async def fetch(self, sql, *params):
            statements.append(sql)
            return [
                _row(id="stays", namespace="elsewhere", deleted_at=None, purging=0),
                _row(id="going", namespace="work", deleted_at=datetime.now(timezone.utc), purging=1),
            ]

        async def fetchrow(self, sql, *params):
            return None

        async def execute(self, sql, *params):
            statements.append((sql, params))
            return "UPDATE 1"

    recorded = []

    async def _record(tx, *, op, memory_id_str, snapshot, writer_id, actor=None):
        recorded.append((op, memory_id_str))

    monkeypatch.setattr(route_helper, "write_transaction_audit", _record)
    await memory_references.release_swept_references_on_postgres(_Conn(), "alice", None)
    assert recorded == [("update", "stays")]
    assert "FOR UPDATE" in statements[0] and "$1" in statements[0] and "?" not in statements[0]
    assert [p for sql, p in statements[1:] if sql.startswith("UPDATE memories")] == [("stays",), ("going",)]
    assert any(sql.startswith("INSERT INTO memory_versions") and p[2] == "system:consolidation-release"
               for sql, p in statements[1:])
    for module in (deletion_ops, deletion_request_worker):
        source = inspect.getsource(module)
        release = source.index("release_swept_references_on_postgres(conn")
        assert source.index("await lock_all_identities_on_postgres(conn)") < release
        assert release < source.index("SET LOCAL mnemos.suppress")


@pytest.mark.asyncio
async def test_a_marked_memory_is_read_like_one_in_the_vault(backend, routes):
    from fastapi import HTTPException

    created = await _create(routes, permission_mode=644)
    await routes.get_memory(created.id, _Request(), user=_user())
    await _run(
        backend,
        "UPDATE memories SET metadata = ? WHERE id = ?",
        json.dumps({VAULTED_METADATA_KEY: True}),
        created.id,
    )
    for flags in ({}, {"include_archived": True}):
        with pytest.raises(HTTPException) as hidden:
            await routes.get_memory(created.id, _Request(), user=_user(), **flags)
        assert hidden.value.status_code == 404
    found = await routes.get_memory(created.id, _Request(), user=_user("root"))
    assert getattr(found, "id", None) == created.id or created.id in str(getattr(found, "body", found))


def test_every_live_visibility_clause_tests_the_marker():
    from mnemos.core.eligibility import unmarked_vault_sql
    from mnemos.persistence import db2, mysql, oracle, postgres, sqlite
    from mnemos.persistence.visibility import VisibilityFilter

    hidden = VisibilityFilter.for_read(_user(), namespace="alice-ns")
    assert VAULT_NAMESPACE in tuple(hidden.exclude_namespaces or ())
    assert VAULTED_METADATA_KEY in sqlite._render_sqlite_visibility(hidden, [])
    assert VAULTED_METADATA_KEY in mysql._render_visibility(hidden)[0]
    assert VAULTED_METADATA_KEY in oracle._render_visibility(hidden)[0]
    predicate = unmarked_vault_sql("metadata", dialect="db2")
    assert predicate in db2._render_visibility(hidden)[0]
    assert predicate in db2._translate_sql_cached(oracle._render_visibility(hidden)[0])[0]
    assert VAULTED_METADATA_KEY in postgres._render_postgres_visibility(hidden)[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [False, True])
async def test_releasing_a_restorable_reference_preserves_history_and_audit(backend, routes, monkeypatch, direct):
    from mnemos.audit import route_helper
    from mnemos.persistence import memory_references
    from mnemos.persistence.worker_lifecycle import _Ops

    target = await _create(routes)
    holder = await _create(routes, content="second memory")
    await _run(backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", target.id)
    await _run(
        backend,
        "UPDATE memories SET namespace = 'elsewhere', consolidated_into = ?, "
        "deleted_at = CURRENT_TIMESTAMP WHERE id = ?",
        target.id, holder.id,
    )
    updates = []

    async def record(tx, *, op, memory_id_str, **kwargs):
        updates.append((op, memory_id_str))

    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    async with backend.transactional() as tx:
        if direct:
            await memory_references.prepare_direct_removal(tx, target.id, removes_row=True)
        else:
            await memory_references.release_references_to_swept(_Ops(tx, "sqlite"), "alice", "alice-ns")
    assert updates == [("update", holder.id)]
    history = await _run(
        backend,
        "SELECT m.consolidated_into, v.snapshot_by, v.deleted_at, m.deleted_at AS held "
        "FROM memories m JOIN memory_branches b ON m.id = b.memory_id "
        "JOIN memory_versions v ON v.id = b.head_version_id WHERE m.id = ?",
        holder.id,
    )
    assert history[0]["consolidated_into"] is None
    assert history[0]["snapshot_by"] == "system:consolidation-release"
    assert history[0]["deleted_at"] == history[0]["held"] is not None


@pytest.mark.asyncio
async def test_direct_history_uses_each_snapshots_content_spans(backend, routes, monkeypatch):
    from mnemos.domain.models import MemoryUpdateRequest
    from mnemos.mcp.tools import dag

    created = await _create(routes, content="first violet")
    await routes.update_memory(created.id, MemoryUpdateRequest(content="next green"), user=_user())
    for number, span in [(1, [6, 12]), (2, [5, 10])]:
        await _run(
            backend, "UPDATE memory_versions SET metadata = ? WHERE memory_id = ? AND version_num = ?",
            json.dumps({"secret_redact_fields": {"content": [span]}}), created.id, number,
        )
    first, second = await _run(
        backend, "SELECT commit_hash FROM memory_versions WHERE memory_id = ? ORDER BY version_num", created.id
    )
    monkeypatch.setattr(dag, "_get_persistence_backend", lambda: backend)
    results = [
        await dag.tool_get_memory_version(created.id, 1, user=_user()),
        await dag.tool_list_memory_versions(created.id, user=_user()),
        await dag.tool_checkout_memory(created.id, second["commit_hash"], user=_user()),
        await dag.tool_diff_memory_commits(created.id, first["commit_hash"], second["commit_hash"], user=_user()),
    ]
    for result in results:
        assert result["success"], result
        text = json.dumps(result, default=str)
        assert "REDACTED" in text and "violet" not in text and "green" not in text


@pytest.mark.asyncio
async def test_direct_delivery_writes_best_effort_replication_audit(backend, routes, monkeypatch):
    from mnemos import audit
    from mnemos.core import config
    from mnemos.workers import federation_memory_nats_consumer as consumer

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-session-secret")
    monkeypatch.setattr(config, "_settings", None)
    written = []

    async def record(store, tx, **kwargs):
        written.append((store, kwargs["op"], kwargs["memory_id_str"]))

    monkeypatch.setattr(audit, "write_audit_entry", record)
    await consumer._store_memory_upsert(
        None, SimpleNamespace(name="peer"), {"id": "sample", "content": "history", "updated": "2025-01-01T00:00:00Z"},
        event_id="sample-event", subject="mnemos.memory.updated.work",
    )
    assert written == [(backend, "replicate", "fed:peer:sample")]


@pytest.mark.parametrize("value", [None, False, 0, "", [], {}, True, 1, "false", "[]", ["value"], {"a": 1}])
def test_sql_publication_matches_marker_values(value):
    from mnemos.core.eligibility import unmarked_vault_sql
    from mnemos.core.secret_detection import is_vault_designated

    db = sqlite3.connect(":memory:")
    try:
        for metadata in (
            json.dumps({"note": VAULTED_METADATA_KEY, VAULTED_METADATA_KEY: value}),
            json.dumps({"nested": {VAULTED_METADATA_KEY: value}}),
            '{"secret_vaulted":',
        ):
            sql = f"SELECT {unmarked_vault_sql('metadata')} FROM (SELECT ? AS metadata)"
            assert bool(db.execute(sql, (metadata,)).fetchone()[0]) != is_vault_designated({"metadata": metadata})
    finally:
        db.close()


@pytest.mark.asyncio
async def test_restoration_checks_and_audits_only_the_rows_it_returns(backend, routes, monkeypatch):
    from mnemos.audit import route_helper
    from mnemos.core import config, eligibility
    from mnemos.persistence.worker_lifecycle import restore_soft_deleted_target

    local = await _create(routes)
    replica = await _create(routes, content="other words")
    stamp = "2026-01-01T00:00:00+00:00"
    await _run(backend, "UPDATE memories SET federation_source = 'peer' WHERE id = ?", replica.id)
    await _run(backend, "UPDATE memories SET deleted_at = ?", stamp)
    checked, audited = [], []

    async def check(tx, ids):
        checked.extend(ids)

    async def record(tx, *, memory_id_str, **kwargs):
        audited.append(memory_id_str)

    monkeypatch.setattr(eligibility, "_replica_fence_enabled", lambda: True)
    monkeypatch.setattr(config, "audit_chain_enabled_flag", lambda: True)
    monkeypatch.setattr(route_helper, "write_transaction_audit", record)
    async with backend.transactional() as tx:
        counts = await restore_soft_deleted_target(
            tx, user_id="alice", namespace="alice-ns", soft_deleted_at=stamp,
            memories=SimpleNamespace(forget_foreign_vectors=check),
        )
    assert counts["memories"] == 1
    assert checked == audited == [local.id]
    rows = await _run(backend, "SELECT id, deleted_at FROM memories")
    assert {row["id"]: row["deleted_at"] for row in rows} == {local.id: None, replica.id: stamp}


def test_journal_upgrade_reconciles_only_sequenced_audiences(tmp_path):
    from pathlib import Path

    migrations = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_sqlite"
    path = tmp_path / "journal.db"
    db = sqlite3.connect(path, timeout=0)
    writer = sqlite3.connect(path, timeout=0)
    try:
        db.executescript(
            "CREATE TABLE memories (id TEXT PRIMARY KEY, federation_source TEXT, category TEXT, "
            "namespace TEXT, permission_mode INTEGER, deleted_at TEXT, archived_at TEXT, consolidated_into TEXT, "
            "content TEXT, embedding BLOB, metadata TEXT, verbatim_content TEXT, owner_id TEXT, "
            "recall_count INTEGER, last_recalled_at TEXT, updated TEXT, subcategory TEXT, source_model TEXT, "
            "source_session TEXT, source_provider TEXT, source_agent TEXT);"
        )
        db.executescript((migrations / "0062_federation_journal.sql").read_text())
        db.executescript((migrations / "migrations_v7_5_federation_journal_metadata_only_sqlite.sql").read_text())
        for mid in ("published", "pending"):
            db.execute(
                "INSERT INTO memories(id, namespace, permission_mode, metadata) VALUES (?, 'work', 644, ?)",
                (mid, '{"secret_vaulted":true}'),
            )
        db.execute("UPDATE federation_changes SET seq = 1 WHERE memory_id = 'published'")
        db.execute("UPDATE memories SET consolidated_into = 'published' WHERE id = 'pending'")
        upgrade = (migrations / "0105_federation_publication_scope.sql").read_text()
        db.executescript(upgrade)
        db.executescript(upgrade)
        assert db.execute(
            "SELECT memory_id, seq, old_exportable, new_exportable FROM federation_changes "
            "WHERE event_kind = 'withdrawal'"
        ).fetchall() == [("published", None, 1, 0)]
        assert db.execute(
            "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'pending' "
            "AND (old_exportable = 1 OR new_exportable = 1)"
        ).fetchone() == (0,)
        db.execute("UPDATE federation_changes SET seq = 2 WHERE event_kind = 'withdrawal' AND seq IS NULL")
        db.executescript(upgrade)
        assert db.execute(
            "SELECT COUNT(*) FROM federation_changes WHERE event_kind = 'withdrawal'"
        ).fetchone() == (1,)

        db.execute("INSERT INTO memories(id, namespace, permission_mode) VALUES ('interleaved', 'work', 644)")
        db.execute("UPDATE federation_changes SET seq = 3 WHERE memory_id = 'interleaved'")
        db.commit()
        writer.execute(
            "UPDATE memories SET namespace = 'vault', metadata = ? WHERE id = 'interleaved'",
            ('{"secret_vaulted":true}',),
        )
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            db.executescript(upgrade)
        writer.commit()
        db.executescript(upgrade)
        writer.execute("DELETE FROM memories WHERE id = 'interleaved'")
        writer.commit()
        assert db.execute(
            "SELECT old_namespace, old_exportable, new_exportable FROM federation_changes "
            "WHERE memory_id = 'interleaved' AND seq IS NULL AND old_exportable = 1"
        ).fetchall() == [("work", 1, 0)]

        db.execute("INSERT INTO memories(id, namespace, permission_mode) VALUES ('retained', 'work', 644)")
        db.commit()
        with pytest.raises(sqlite3.OperationalError, match="missing_table"):
            db.executescript(upgrade.replace(
                "DROP TRIGGER IF EXISTS fed_journal_delete;",
                "DROP TRIGGER IF EXISTS fed_journal_delete; SELECT * FROM missing_table;",
            ))
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            writer.execute("DELETE FROM memories WHERE id = 'retained'")
        writer.rollback()
        db.rollback()
        writer.execute("DELETE FROM memories WHERE id = 'retained'")
        writer.commit()
        assert db.execute(
            "SELECT COUNT(*) FROM federation_changes WHERE memory_id = 'retained' AND old_exportable = 1"
        ).fetchone() == (1,)
    finally:
        writer.close()
        db.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("accept", ["text/plain", "application/x-apollo-dense"])
async def test_archive_restore_narration_uses_recorded_spans(backend, routes, monkeypatch, accept):
    prior = "winter-memo"
    body = f"{prior} for the archive"
    created = await _create(routes, content=body)
    await _run(
        backend,
        "UPDATE memories SET metadata = ? WHERE id = ?",
        json.dumps({"secret_redact_fields": {"verbatim_content": [[0, len(prior)]]}}),
        created.id,
    )
    async with backend.transactional() as tx:
        await backend.admin_lifecycle.archive_memory(tx, created.id, "alice")
    monkeypatch.setattr(routes, "_require_restore_enabled", lambda: None)
    request = SimpleNamespace(headers={"accept": accept})
    response = await routes.get_memory(created.id, request, restore=True, user=_user())
    assert response.media_type == accept
    assert prior.encode() not in response.body
    assert b"[REDACTED] for the archive" in response.body


@pytest.mark.asyncio
async def test_json_get_and_list_mask_text_with_oversized_stored_metadata(backend, routes):
    prior = "winter-memo"
    body = f"{prior} pending publication"
    created = await _create(routes, content=body)
    metadata = json.dumps({"secret_redact_spans": [[0, len(prior)]], "padding": "x" * (1024 * 1024)})
    await _run(backend, "UPDATE memories SET metadata = ? WHERE id = ?", metadata, created.id)
    response = await routes.get_memory(created.id, _Request(), user=_user())
    listed = await routes.list_memories(tags=None, meta=None, limit=10, offset=0, user=_user())
    (item,) = listed.memories
    assert json.loads(response.body)["content"] == item.content
    assert "[REDACTED]" in item.content and prior not in item.content
    assert item.metadata is None
