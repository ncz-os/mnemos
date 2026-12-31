"""Automatic version snapshots: one contract on every engine.

PostgreSQL records memory history with the ``mnemos_version_snapshot()``
trigger. SQLite, MySQL, MariaDB, Oracle and Db2 write the same rows from
their memory repositories. This contract runs the same writes through
``MemoryRepository`` on every engine and reads ``memory_versions`` and
``memory_branches`` back directly, so an engine that stops recording history
fails here.

What is pinned, per engine:

1. ``insert_memory`` records version 1 (``create``) and points the ``main``
   branch HEAD at it;
2. ``update_memory`` that changes a versioned column (content, category,
   subcategory, metadata, verbatim_content, permission_mode, namespace)
   records the next version (``update``), a copy of the row after the write,
   parented to the previous HEAD;
3. a write that leaves every versioned value as it was, and a write to a
   column that is not versioned, record nothing;
4. ``snapshot_by`` is NULL for a repository write that carries no actor;
5. the snapshot rides the caller's transaction: a rolled-back update leaves
   neither the new value nor a version behind;
6. ``set_suppress_version_snapshot`` skips the snapshot for that transaction
   only;
7. a writer whose transaction started before another writer committed
   numbers its version after the committed one.

Runs on SQLite always and on each engine whose DSN variable is set (see
``tests/persistence/test_memory_origin_contract.py`` for the fixture and the
variable names). Row ids carry a per-run tag and every row is deleted in a
``finally`` block.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest

from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence._test_purge import purge_owned_memories
from tests.persistence.test_memory_origin_contract import (
    NS,
    OWNER,
    _memory_kwargs,
    _sql,
    _vis,
    live_backend as live_backend,
)

_RUN_TAG = uuid.uuid4().hex[:12]

_VERSION_COLUMNS = (
    "id, version_num, content, category, subcategory, metadata, verbatim_content, "
    "owner_id, namespace, permission_mode, snapshot_by, change_type, commit_hash, "
    "parent_version_id, branch, group_id, source_model, source_provider, source_session, source_agent"
)


def _memory_id(name: str) -> str:
    return f"vsn-{_RUN_TAG}-{name}"


async def _versions(backend: Any, memory_id: str) -> list[dict[str, Any]]:
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            f"SELECT {_VERSION_COLUMNS} FROM memory_versions WHERE memory_id = ? ORDER BY version_num",
            memory_id,
        )
    for row in rows:
        row["id"] = str(row["id"])
        if row["parent_version_id"] is not None:
            row["parent_version_id"] = str(row["parent_version_id"])
        row["version_num"] = int(row["version_num"])
        row["permission_mode"] = int(row["permission_mode"])
    return rows


async def _main_head(backend: Any, memory_id: str) -> str | None:
    async with backend.transactional() as tx:
        value = await _Ops(tx, transaction_dialect(tx)).scalar(
            "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = ?",
            memory_id,
            "main",
        )
    return str(value) if value is not None else None


def _meta(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


async def _insert(backend: Any, memory_id: str, **overrides: Any) -> None:
    kwargs = {**_memory_kwargs(memory_id, {"k": "v", "n": 1}, content="first text"), **overrides}
    async with backend.transactional() as tx:
        tag = await backend.memories.insert_memory(tx, **kwargs)
    assert tag == "INSERT 0 1"


async def _update(backend: Any, memory_id: str, fields: dict[str, Any]) -> Any:
    async with backend.transactional() as tx:
        return await backend.memories.update_memory(tx, memory_id, visibility=_vis(), fields=fields)


async def _purge(backend: Any, *memory_ids: str) -> None:
    await purge_owned_memories(_sql, backend, ids=list(memory_ids))


@pytest.mark.asyncio
@pytest.mark.parametrize("withdraw", [False, True])
async def test_supersession_starts_with_the_locked_original(live_backend: Any, withdraw: bool) -> None:
    operation = "withdraw" if withdraw else "supersede"
    mid, other = _memory_id(f"{operation}-old"), _memory_id(f"{operation}-new")
    repo = live_backend.memories
    original = {"supersession": {"by": other}} if withdraw else {"note": "original"}
    try:
        await _insert(live_backend, other)
        async with live_backend.transactional() as tx:
            await repo.set_suppress_version_snapshot(tx)
            await repo.insert_memory(tx, **_memory_kwargs(mid, original))
            fields = {"group_id": "team", "source_agent": "author"}
            if withdraw:
                fields["consolidated_into"] = other
            await repo.update_memory(tx, mid, fields=fields, visibility=_vis())
        assert await _versions(live_backend, mid) == []
        async with live_backend.transactional() as tx:
            if withdraw:
                # Suppression covers automatic versions. Withdrawal has its own commit.
                await repo.set_suppress_version_snapshot(tx)
                await repo.clear_supersession(tx, mid, OWNER, visibility=_vis())
            else:
                await repo.supersede_memory(tx, mid, other, None, OWNER, visibility=_vis())
        first, second = await _versions(live_backend, mid)
        assert (first["version_num"], first["change_type"]) == (1, "create")
        assert _meta(first["metadata"]) == original
        assert first["group_id"] == "team" and first["source_agent"] == "author"
        assert (second["version_num"], second["snapshot_by"]) == (2, OWNER)
        assert second["parent_version_id"] == first["id"]
        assert await _main_head(live_backend, mid) == second["id"]
    finally:
        await _purge(live_backend, mid, other)


@pytest.mark.asyncio
async def test_purging_a_memory_clears_its_version_history(live_backend: Any) -> None:
    mid = _memory_id("purge-history")
    try:
        await _insert(live_backend, mid)
        assert [row["change_type"] for row in await _versions(live_backend, mid)] == ["create"]
        await _purge(live_backend, mid)
        assert await _versions(live_backend, mid) == []
        assert await _main_head(live_backend, mid) is None
        await _insert(live_backend, mid)
        assert [(row["version_num"], row["change_type"]) for row in await _versions(live_backend, mid)] == [
            (1, "create"),
        ]
    finally:
        await _purge(live_backend, mid)


@pytest.mark.asyncio
async def test_first_change_preserves_the_locked_source_and_group(live_backend: Any) -> None:
    from mnemos.persistence.worker_lifecycle import backend_dialect

    if backend_dialect(live_backend) not in {"sqlite", "mysql", "oracle", "db2"}:
        pytest.skip("repository baseline writers")
    mid = _memory_id("sources")
    columns = ("source_model", "source_provider", "source_session", "source_agent")
    before = {name: "first-" + name for name in columns}
    after = {name: "second-" + name for name in columns}
    try:
        async with live_backend.transactional() as tx:
            await live_backend.memories.set_suppress_version_snapshot(tx)
            await live_backend.memories.insert_memory(tx, **{**_memory_kwargs(mid, {}), **before})
        await _update(live_backend, mid, {**after, "group_id": "team", "content": "edited"})
        initial, edited = await _versions(live_backend, mid)
        assert {key: initial[key] for key in columns} == before
        assert {key: edited[key] for key in columns} == after
        assert initial["group_id"] is None and edited["group_id"] == "team"
        assert edited["parent_version_id"] == initial["id"]
    finally:
        await _purge(live_backend, mid)


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["owner_id", "namespace"])
async def test_unresolved_snapshot_scope_requires_reconciliation(live_backend: Any, missing: str) -> None:
    from mnemos.persistence.version_snapshot import UNRESOLVED_IDENTITY
    from mnemos.persistence.worker_lifecycle import backend_dialect
    from tests.persistence.test_version_read_visibility_contract import _caller, _grant_read, _readable

    if backend_dialect(live_backend) not in {"oracle", "db2"}:
        pytest.skip("nullable live identity")
    mid = _memory_id("scope-" + missing)
    try:
        async with live_backend.transactional() as tx:
            await live_backend.memories.set_suppress_version_snapshot(tx)
            await live_backend.memories.insert_memory(tx, **_memory_kwargs(mid, {}))
        await _sql(live_backend, f"UPDATE memories SET {missing} = NULL WHERE id = ?", (mid,))
        await _update(live_backend, mid, {"permission_mode": 644, "content": "edited"})
        rows = await _versions(live_backend, mid)
        assert [v[missing] for v in rows] == [UNRESOLVED_IDENTITY] * 2
        await _sql(live_backend, f"UPDATE memories SET {missing} = ? WHERE id = ?", ("default", mid))
        await _update(live_backend, mid, {"content": "current"})
        caller = _caller("default", namespace="default" if missing == "namespace" else NS)
        await _grant_read(live_backend, mid, "user:default")
        assert await _readable(live_backend, mid, caller) == [3]
        async with live_backend.transactional() as tx:
            await live_backend.memories.assert_memory_readable(tx, mid, caller[1])
            commits = await live_backend.memories.fetch_memory_log(tx, mid, "main", 10, caller[1])
            assert [int(row["version_num"]) for row in commits] == [3]
            for version in rows:
                checkout = await live_backend.memories.fetch_checkout_commit(tx, mid, version["commit_hash"], caller[1])
                assert checkout is None
            exported = await live_backend.memory_versions.fetch_memory_versions_for_export(
                tx, memory_ids=[mid], effective_owner=None, effective_ns=None, hard_limit=10, include_secrets=True
            )
            assert [int(row["version_num"]) for row in exported] == [3]
    finally:
        await _sql(live_backend, "DELETE FROM memory_acl WHERE memory_id = ?", (mid,))
        await _purge(live_backend, mid)


@pytest.mark.asyncio
@pytest.mark.parametrize("fields", [{"content": "replacement"}, {"permission_mode": 640}])
async def test_first_change_of_a_row_without_content(live_backend: Any, fields: dict) -> None:
    from mnemos.persistence.version_snapshot import MISSING_CONTENT
    from mnemos.persistence.worker_lifecycle import backend_dialect

    if backend_dialect(live_backend) not in {"oracle", "db2"}:
        pytest.skip("nullable live content")
    mid = _memory_id("missing-text")
    try:
        async with live_backend.transactional() as tx:
            await live_backend.memories.set_suppress_version_snapshot(tx)
            await live_backend.memories.insert_memory(tx, **_memory_kwargs(mid, {}))
        await _sql(live_backend, "UPDATE memories SET content = NULL WHERE id = ?", (mid,))
        await _update(live_backend, mid, fields)
        first, second = await _versions(live_backend, mid)
        assert first["content"] == MISSING_CONTENT
        assert second["content"] == fields.get("content", MISSING_CONTENT)
        assert second["parent_version_id"] == first["id"]
    finally:
        await _purge(live_backend, mid)


@pytest.mark.asyncio
async def test_edit_recreates_a_missing_main_head(live_backend: Any) -> None:
    mid = _memory_id("missing-main")
    try:
        await _insert(live_backend, mid)
        await _sql(live_backend, "DELETE FROM memory_branches WHERE memory_id = ?", (mid,))
        await _update(live_backend, mid, {"content": "edited"})
        first, second = await _versions(live_backend, mid)
        assert second["parent_version_id"] == first["id"]
        assert await _main_head(live_backend, mid) == second["id"]
    finally:
        await _purge(live_backend, mid)


@pytest.mark.asyncio
async def test_insert_records_the_create_version(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("create")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id, subcategory="sub", verbatim_content="first text verbatim")
        versions = await _versions(backend, memory_id)
        assert [v["version_num"] for v in versions] == [1]
        first = versions[0]
        assert first["change_type"] == "create"
        assert first["branch"] == "main"
        assert first["content"] == "first text"
        assert first["category"] == "facts"
        assert first["subcategory"] == "sub"
        assert first["verbatim_content"] == "first text verbatim"
        assert _meta(first["metadata"]) == {"k": "v", "n": 1}
        assert first["owner_id"] == OWNER
        assert first["namespace"] == NS
        assert first["permission_mode"] == 600
        assert first["snapshot_by"] is None
        assert first["parent_version_id"] is None
        assert first["commit_hash"]
        assert await _main_head(backend, memory_id) == first["id"]
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_content_update_records_the_next_version(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("update")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        row = await _update(backend, memory_id, {"content": "second text"})
        assert row is not None and row["content"] == "second text"
        row = await _update(backend, memory_id, {"content": "third text", "category": "notes"})
        assert row is not None

        versions = await _versions(backend, memory_id)
        assert [v["version_num"] for v in versions] == [1, 2, 3]
        assert [v["change_type"] for v in versions] == ["create", "update", "update"]
        assert [v["content"] for v in versions] == ["first text", "second text", "third text"]
        assert [v["category"] for v in versions] == ["facts", "facts", "notes"]
        # Each version is the row after the write and hangs off the previous HEAD.
        assert versions[1]["parent_version_id"] == versions[0]["id"]
        assert versions[2]["parent_version_id"] == versions[1]["id"]
        assert await _main_head(backend, memory_id) == versions[2]["id"]
        for version in versions:
            assert version["snapshot_by"] is None
            assert version["owner_id"] == OWNER
            assert version["namespace"] == NS
            assert version["permission_mode"] == 600
            assert _meta(version["metadata"]) == {"k": "v", "n": 1}
        assert len({v["commit_hash"] for v in versions}) == 3
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("column", "value", "stored"),
    [
        ("category", "notes", "notes"),
        ("subcategory", "detail", "detail"),
        ("metadata", json.dumps({"k": "changed"}), {"k": "changed"}),
        ("verbatim_content", "verbatim now set", "verbatim now set"),
        ("permission_mode", 640, 640),
        ("namespace", f"{NS}-moved", f"{NS}-moved"),
    ],
)
async def test_each_versioned_column_records_a_version(
    live_backend: Any,  # noqa: F811
    column: str,
    value: Any,
    stored: Any,
) -> None:
    backend = live_backend
    memory_id = _memory_id(f"col-{column.replace('_', '-')}")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        await _update(backend, memory_id, {column: value})
        versions = await _versions(backend, memory_id)
        assert [v["change_type"] for v in versions] == ["create", "update"]
        recorded = versions[1][column]
        if column == "metadata":
            recorded = _meta(recorded)
        elif column == "permission_mode":
            recorded = int(recorded)
        assert recorded == stored
        assert versions[1]["content"] == "first text"
        assert await _main_head(backend, memory_id) == versions[1]["id"]
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_unchanged_values_record_nothing(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("noop")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id, subcategory=None)
        head = await _main_head(backend, memory_id)
        # Every versioned column resent with the value it already holds; the
        # metadata is the same document with its keys in another order.
        row = await _update(
            backend,
            memory_id,
            {
                "content": "first text",
                "category": "facts",
                "subcategory": None,
                "metadata": '{"n": 1, "k": "v"}',
                "verbatim_content": None,
                "permission_mode": 600,
                "namespace": NS,
            },
        )
        assert row is not None
        versions = await _versions(backend, memory_id)
        assert [v["version_num"] for v in versions] == [1]
        assert await _main_head(backend, memory_id) == head
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_non_versioned_columns_record_nothing(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("nonversioned")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        row = await _update(backend, memory_id, {"quality_rating": 12, "source_agent": "agent-b"})
        assert row is not None
        assert int(row["quality_rating"]) == 12
        versions = await _versions(backend, memory_id)
        assert [v["version_num"] for v in versions] == [1]
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_rolled_back_update_leaves_no_version(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("rollback")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        with pytest.raises(RuntimeError, match="abort after update"):
            async with backend.transactional() as tx:
                row = await backend.memories.update_memory(
                    tx, memory_id, visibility=_vis(), fields={"content": "never committed"}
                )
                assert row is not None
                raise RuntimeError("abort after update")
        async with backend.transactional() as tx:
            live = await backend.memories.get_memory(tx, memory_id, visibility=_vis())
        assert live is not None and live["content"] == "first text"
        versions = await _versions(backend, memory_id)
        assert [v["content"] for v in versions] == ["first text"]
        assert await _main_head(backend, memory_id) == versions[0]["id"]
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_suppression_lasts_one_transaction(live_backend: Any) -> None:  # noqa: F811
    backend = live_backend
    memory_id = _memory_id("suppressed")
    await _purge(backend, memory_id)
    try:
        async with backend.transactional() as tx:
            await backend.memories.set_suppress_version_snapshot(tx)
            tag = await backend.memories.insert_memory(
                tx, **_memory_kwargs(memory_id, {"k": "v"}, content="first text")
            )
            assert tag == "INSERT 0 1"
            await backend.memories.update_memory(tx, memory_id, visibility=_vis(), fields={"content": "second text"})
        assert await _versions(backend, memory_id) == []
        assert await _main_head(backend, memory_id) is None

        # The next transaction starts the branch. Repository writers also
        # record the text it replaces.
        await _update(backend, memory_id, {"content": "third text"})
        versions = await _versions(backend, memory_id)
        recorded = [(v["version_num"], v["change_type"], v["content"]) for v in versions]
        assert versions[0]["parent_version_id"] is None
        if type(backend).__name__ == "PostgresBackend":
            assert recorded == [(1, "update", "third text")]
        else:
            assert recorded == [(1, "create", "second text"), (2, "update", "third text")]
            assert str(versions[1]["parent_version_id"]) == str(versions[0]["id"])
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
async def test_writer_behind_a_concurrent_commit_numbers_after_it(live_backend: Any) -> None:  # noqa: F811
    """A transaction that read before another writer committed still appends.

    The first transaction reads the memory, a second one updates it and
    commits, then the first updates it too. Its version must come after the
    committed one and hang off it, on every isolation default.
    """
    backend = live_backend
    if type(backend).__name__ == "SqliteBackend":
        pytest.skip("SQLite takes the write lock at BEGIN, so two write transactions cannot overlap")
    memory_id = _memory_id("concurrent")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)

        async def _late_write() -> None:
            async with backend.transactional() as first:
                seen = await backend.memories.get_memory(first, memory_id, visibility=_vis())
                assert seen is not None and seen["content"] == "first text"
                await _update(backend, memory_id, {"content": "second text"})
                row = await backend.memories.update_memory(
                    first, memory_id, visibility=_vis(), fields={"content": "third text"}
                )
                assert row is not None

        if type(backend).__name__ == "MariadbBackend":
            # MariaDB (innodb_snapshot_isolation) refuses any write to a row
            # that changed after the transaction's first read, with or
            # without version snapshots. The refused write must leave the
            # committed history untouched.
            with pytest.raises(Exception) as refused:
                await _late_write()
            assert refused.value.args[0] == 1020
            versions = await _versions(backend, memory_id)
            assert [(v["version_num"], v["content"]) for v in versions] == [(1, "first text"), (2, "second text")]
            assert await _main_head(backend, memory_id) == versions[1]["id"]
            return
        await _late_write()

        versions = await _versions(backend, memory_id)
        assert [(v["version_num"], v["content"]) for v in versions] == [
            (1, "first text"),
            (2, "second text"),
            (3, "third text"),
        ]
        assert versions[2]["parent_version_id"] == versions[1]["id"]
        assert await _main_head(backend, memory_id) == versions[2]["id"]
    finally:
        await _purge(backend, memory_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["edit", "first-edit", "supersede", "branch", "branch-commit"])
async def test_mysql_writers_use_current_sparse_history(live_backend: Any, action: str) -> None:  # noqa: F811
    from types import SimpleNamespace

    from mnemos.persistence.worker_lifecycle import backend_dialect

    store = live_backend
    if backend_dialect(store) != "mysql":
        pytest.skip("InnoDB current reads")
    mid = _memory_id(action)
    other = _memory_id("replacement")
    restored = str(uuid.uuid4())
    try:
        async with store.transactional() as tx:
            if action == "first-edit":
                await store.memories.set_suppress_version_snapshot(tx)
            await store.memories.insert_memory(tx, **_memory_kwargs(mid, {}))
        if action == "supersede":
            await _insert(store, other)
        async with store.transactional(isolation="repeatable_read") as writer:
            # Open the read view before a separate restore commits main v3.
            view = _Ops(writer, "mysql")
            if type(store).__name__ == "MariadbBackend":
                # Exercise InnoDB current reads on both engines. The preceding
                # test covers MariaDB's strict snapshot isolation separately.
                await store.memories._standard_snapshot_reads(writer, view)
            prior = await view.scalar("SELECT id FROM memory_versions WHERE memory_id = ?", mid)
            assert bool(prior) == (action != "first-edit")
            async with store.transactional() as restore:
                await store.memories.get_memory(restore, mid, visibility=_vis(), for_update=True)
                await _Ops(restore, "mysql").execute(
                    "INSERT INTO memory_versions (id, memory_id, version_num, parent_version_id, branch, "
                    "commit_hash, content, verbatim_content, category, subcategory, metadata, "
                    "owner_id, namespace, permission_mode, group_id) "
                    "SELECT ?, id, 3, ?, 'main', ?, content, verbatim_content, category, subcategory, metadata, "
                    "owner_id, namespace, permission_mode, group_id FROM memories WHERE id = ?",
                    restored, prior, restored, mid,
                )
                await store.memory_branches.upsert_memory_branch_head(
                    restore, memory_id=mid, branch="main", head_version_id=restored
                )
            if action.startswith("branch"):
                result = await store.memory_branches.create_memory_branch(
                    writer, mid, "draft", restored if action == "branch-commit" else None,
                    SimpleNamespace(role="root", user_id=OWNER),
                )
                assert result["success"] and result["commit_hash"] == restored
                return
            if action == "supersede":
                await store.memories.supersede_memory(writer, mid, other, None, OWNER, visibility=_vis())
            else:
                await store.memories.update_memory(writer, mid, fields={"content": "new text"}, visibility=_vis())
        versions = await _versions(store, mid)
        assert [v["version_num"] for v in versions] == ([3, 4] if prior is None else [1, 3, 4])
        assert versions[-1]["parent_version_id"] == restored
        assert await _main_head(store, mid) == versions[-1]["id"]
    finally:
        await _purge(store, mid, other)


@pytest.mark.asyncio
async def test_version_reads_serve_the_recorded_history(live_backend: Any) -> None:  # noqa: F811
    """The public read surface (``VersionRepository``) returns the snapshots."""
    backend = live_backend
    memory_id = _memory_id("reads")
    await _purge(backend, memory_id)
    try:
        await _insert(backend, memory_id)
        await _update(backend, memory_id, {"content": "second text"})
        async with backend.transactional() as tx:
            listed = await backend.memory_versions.list_memory_versions(tx, memory_id, "main", _vis())
            second = await backend.memory_versions.get_memory_version(tx, memory_id, 2, "main", _vis())
        assert sorted(int(v["version_num"]) for v in listed) == [1, 2]
        assert second is not None and second["content"] == "second text"
    finally:
        await _purge(backend, memory_id)
