"""Version numbers, branch logs and replica restores: one contract per engine.

* A deleted version keeps its number: supersession takes the next free one, and
  the branch head only ever names a stored version.
* A branch log starts at the branch head and follows the parents, so a new
  branch shows the history it was made from and a head that was moved back hides
  what came after it. A commit the caller may not read is left out without
  hiding the ones behind it, and the limit counts readable commits.
* Restoring a replica restores its content hash, and its old vector goes.

Runs on SQLite always and on each engine whose DSN variable is set (see
``tests/persistence/test_memory_origin_contract.py``). Every row is deleted in
a ``finally`` block.
"""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import replace
import uuid
from datetime import datetime
from typing import Any

import pytest
from fastapi import HTTPException

from mnemos.audit.route_helper import fetch_audit_snapshot, memory_id_to_audit_bytes
from mnemos.persistence.supersession import SupersessionHistoryConflict
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import _sql, live_backend as live_backend
from tests.persistence.test_version_access_contract import OUTSIDER_CALLER, OWNER_CALLER, ROOT, _branch, _embedding_dim
from tests.persistence.test_version_read_visibility_contract import (
    NS,
    OWNER,
    _insert,
    _memory_id,
    _purge,
    _update,
)

pytestmark = pytest.mark.asyncio


async def _rows(backend: Any, sql: str, *params: Any) -> list[dict[str, Any]]:
    async with backend.transactional() as tx:
        return [dict(r) for r in await _Ops(tx, transaction_dialect(tx)).fetchall(sql, *params)]


async def _version_ids(backend: Any, memory_id: str) -> dict[int, str]:
    rows = await _rows(
        backend, "SELECT id, version_num FROM memory_versions WHERE memory_id = ? AND branch = 'main'", memory_id
    )
    return {int(r["version_num"]): str(r["id"]) for r in rows}


async def _head(backend: Any, memory_id: str, branch: str = "main") -> str:
    (row,) = await _rows(
        backend, "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = ?", memory_id, branch
    )
    return str(row["head_version_id"])


async def _move_head(backend: Any, memory_id: str, version_id: str) -> None:
    async with backend.transactional() as tx:
        await backend.memory_branches.upsert_memory_branch_head(
            tx, memory_id=memory_id, branch="main", head_version_id=version_id
        )


async def _log(backend: Any, memory_id: str, branch: str = "main", *, user: Any = None, limit: int = 50) -> list[int]:
    async with backend.transactional() as tx:
        rows = await backend.memories.fetch_memory_log(tx, memory_id, branch, limit, user or OWNER_CALLER[1])
    return [int(r["version_num"]) for r in rows]


async def test_supersession_takes_the_number_after_a_deleted_version(live_backend: Any) -> None:  # noqa: F811
    old, new = _memory_id("numbered-old"), _memory_id("numbered-new")
    try:
        await _insert(live_backend, old)
        await _insert(live_backend, new)
        await _update(live_backend, old, {"content": "text 2"})
        await _update(live_backend, old, {"content": "text 3"})
        ids = await _version_ids(live_backend, old)
        # The two newest versions are deleted and the head is back at the first.
        for number in (2, 3):
            await _sql(
                live_backend, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (ids[number],)
            )
        await _move_head(live_backend, old, ids[1])
        visibility = OWNER_CALLER[0]
        async with live_backend.transactional() as tx:
            await live_backend.memories.supersede_memory(tx, old, new, "newer", OWNER, visibility=visibility)
        ids = await _version_ids(live_backend, old)
        assert sorted(ids) == [1, 2, 3, 4]
        assert await _head(live_backend, old) == ids[4]
        assert await _log(live_backend, old) == [4, 1]
    finally:
        await _purge(live_backend, old, new)


async def test_a_version_that_was_not_stored_never_becomes_the_head(
    live_backend: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old, new = _memory_id("unstored-old"), _memory_id("unstored-new")

    async def taken(*_args: Any) -> int:
        return 1

    try:
        await _insert(live_backend, old)
        await _insert(live_backend, new)
        head = await _head(live_backend, old)
        monkeypatch.setattr(type(live_backend.memory_versions), "next_memory_version_number", taken)
        with pytest.raises(Exception) as refused:  # noqa: PT011 - some drivers raise their own unique error
            async with live_backend.transactional() as tx:
                await live_backend.memories.supersede_memory(tx, old, new, None, OWNER, visibility=OWNER_CALLER[0])
        assert isinstance(refused.value, SupersessionHistoryConflict) or "nique" in f"{refused.value!r}"
        assert await _head(live_backend, old) == head
        assert sorted(await _version_ids(live_backend, old)) == [1]
    finally:
        monkeypatch.undo()
        await _purge(live_backend, old, new)


async def test_log_starts_at_the_head_and_follows_the_parents(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("walk")
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2"})
        await _update(live_backend, memory_id, {"content": "text 3"})
        assert await _log(live_backend, memory_id) == [3, 2, 1]
        assert await _log(live_backend, memory_id, limit=2) == [3, 2]
        rows = await _rows(
            live_backend, "SELECT commit_hash FROM memory_versions WHERE memory_id = ? AND version_num = 2", memory_id
        )
        made = await _branch(live_backend, memory_id, "draft", OWNER_CALLER[1], rows[0]["commit_hash"])
        assert made["success"] is True
        assert await _log(live_backend, memory_id, "draft") == [2, 1]
        assert await _log(live_backend, memory_id, "absent") == []
        await _move_head(live_backend, memory_id, (await _version_ids(live_backend, memory_id))[2])
        assert await _log(live_backend, memory_id) == [2, 1]
    finally:
        await _purge(live_backend, memory_id)


async def test_log_ends_when_the_parents_form_a_loop(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("loop")
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2"})
        ids = await _version_ids(live_backend, memory_id)
        await _sql(live_backend, "UPDATE memory_versions SET parent_version_id = ? WHERE id = ?", (ids[2], ids[1]))
        assert await _log(live_backend, memory_id) == [2, 1]
    finally:
        await _sql(
            live_backend, "UPDATE memory_versions SET parent_version_id = NULL WHERE memory_id = ?", (memory_id,)
        )
        await _purge(live_backend, memory_id)


async def test_an_unreadable_commit_does_not_hide_the_ones_behind_it(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("gap")
    try:
        await _insert(live_backend, memory_id, permission_mode=644)
        await _update(live_backend, memory_id, {"content": "text 2", "permission_mode": 600})
        await _update(live_backend, memory_id, {"content": "text 3", "permission_mode": 644})
        outsider = OUTSIDER_CALLER[1]
        assert await _log(live_backend, memory_id, user=outsider) == [3, 1]
        assert await _log(live_backend, memory_id, user=outsider, limit=2) == [3, 1]
        assert await _log(live_backend, memory_id, user=ROOT) == [3, 2, 1]
    finally:
        await _purge(live_backend, memory_id)


async def test_long_text_is_versioned(live_backend: Any) -> None:  # noqa: F811
    """A version with text past the engines' short-string limits is stored whole."""
    memory_id = _memory_id("long")
    text = "Größe 数 " * 9000
    try:
        await _insert(live_backend, memory_id)
        async with live_backend.transactional() as tx:
            status = await live_backend.memory_versions.insert_memory_version(
                tx,
                version_id=str(uuid.uuid4()),
                memory_id=memory_id,
                version_num=2,
                content=text,
                category="facts",
                subcategory=None,
                metadata_json=json.dumps({"note": text}),
                verbatim_content=text,
                owner_id=OWNER,
                namespace=NS,
                permission_mode=600,
                source_model=None,
                source_provider=None,
                source_session=None,
                source_agent=None,
                snapshot_at=None,
                snapshot_by=OWNER,
                change_type="update",
                commit_hash=uuid.uuid4().hex,
                parent_version_id=None,
                branch="main",
                merge_parents=[],
            )
            row = await live_backend.memory_versions.get_memory_version(tx, memory_id, 2, "main", OWNER_CALLER[0])
        assert status == "INSERT 0 1"
        assert (row["content"], row["verbatim_content"]) == (text, text)
    finally:
        await _purge(live_backend, memory_id)


async def test_a_restored_replica_matches_its_text(
    live_backend: Any,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from mnemos.core import config
    from mnemos.domain.federation import _store_memories

    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", "on")
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "test-session-secret")
    monkeypatch.setenv("MNEMOS_AUDIT_ROOT_PRIVKEY", base64.b64encode(b"\x42" * 32).decode())
    monkeypatch.delenv("MNEMOS_FEDERATION_REPLICA_FENCE", raising=False)
    monkeypatch.setattr(config, "_settings", None)
    peer, remote = f"rp-{uuid.uuid4().hex[:8]}", uuid.uuid4().hex[:12]
    memory_id = f"fed:{peer}:{remote}"
    event = {
        "id": remote,
        "content": "replica facts",
        "category": "facts",
        "namespace": "A",
        "created": "2020-01-01T00:00:00Z",
        "updated": "2020-01-01T00:00:00Z",
        "federation_sequence": 1,
    }
    repo = live_backend.memories

    async def replay() -> tuple[int, int]:
        async with live_backend.transactional() as tx:
            return await _store_memories(live_backend.federation, tx, peer, [dict(event)], vector_repo=repo)

    async def audited() -> int:
        rows = await _rows(
            live_backend,
            "SELECT COUNT(*) AS n FROM memory_audit_chain WHERE memory_id = ?",
            memory_id_to_audit_bytes(memory_id),
        )
        return int(rows[0]["n"])

    try:
        await replay()
        async with live_backend.transactional() as tx:
            await repo.upsert_memory_embedding(tx, memory_id, [0.5] * _embedding_dim(live_backend))
            await repo.record_embedding_model(tx, memory_id, {"model": "earlier"})
        placeholder = f"ARCHIVED:{memory_id}"
        generated = type(live_backend).__name__ == "PostgresBackend"
        assignments, values = "content = ?, archived_at = CURRENT_TIMESTAMP", [placeholder]
        if not generated:
            assignments += ", content_hash = ?"
            values.append(hashlib.sha256(placeholder.encode()).hexdigest())
        await _sql(live_backend, f"UPDATE memories SET {assignments} WHERE id = ?", (*values, memory_id))
        before = await audited()

        assert await replay() == (0, 1)

        async with live_backend.transactional() as tx:
            stored = await fetch_audit_snapshot(tx, memory_id, lock=False)
            revision = await repo.fetch_memory_content_revision(tx, memory_id)
        assert stored["embedding"] is None
        assert str(revision) == hashlib.sha256(b"replica facts").hexdigest()
        (row,) = await _rows(live_backend, "SELECT content, archived_at FROM memories WHERE id = ?", memory_id)
        assert (row["content"], row["archived_at"]) == ("replica facts", None)
        assert (
            await _rows(live_backend, "SELECT memory_id FROM memory_embedding_models WHERE memory_id = ?", memory_id)
            == []
        )
        assert await audited() == before + 1
        # A replay of the row the replica now holds changes nothing.
        assert await replay() == (0, 0)
        assert await audited() == before + 1
    finally:
        for table, column in (
            ("memory_embedding_models", "memory_id"),
            ("memory_versions", "memory_id"),
            ("memory_branches", "memory_id"),
            ("memories", "id"),
        ):
            await _sql(live_backend, f"DELETE FROM {table} WHERE {column} = ?", (memory_id,))
        await _sql(
            live_backend,
            "DELETE FROM memory_audit_chain WHERE memory_id = ?",
            (memory_id_to_audit_bytes(memory_id),),
        )


# ── the PostgreSQL commit routes ─────────────────────────────────────────────


@pytest.fixture
def commit_routes(live_backend: Any, monkeypatch: pytest.MonkeyPatch) -> Any:  # noqa: F811
    if type(live_backend).__name__ != "PostgresBackend":
        pytest.skip("the commit routes run on PostgreSQL")
    import mnemos.core.lifecycle as lc
    from mnemos.api.routes import dag

    monkeypatch.setattr(lc, "_pool", live_backend._pool)
    monkeypatch.setattr(lc, "_persistence_backend", live_backend)
    return dag


async def test_commit_log_leaves_vault_snapshots_out(commit_routes: Any, live_backend: Any) -> None:  # noqa: F811
    from fastapi import HTTPException

    from mnemos.core.secret_detection import VAULT_NAMESPACE

    memory_id = _memory_id("route-vault")
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2"})
        await _update(live_backend, memory_id, {"content": "text 3"})
        ids = await _version_ids(live_backend, memory_id)
        await _sql(
            live_backend, "UPDATE memory_versions SET namespace = ? WHERE id = ?::uuid", (VAULT_NAMESPACE, ids[2])
        )
        commits = await commit_routes.get_memory_log(memory_id, branch="main", limit=2, user=ROOT)
        assert [c.version_num for c in commits] == [3, 1]
        (vaulted,) = await _rows(
            live_backend, "SELECT commit_hash FROM memory_versions WHERE memory_id = ? AND version_num = 2", memory_id
        )
        with pytest.raises(HTTPException) as refused:
            await commit_routes.get_commit(memory_id, vaulted["commit_hash"], user=ROOT)
        assert refused.value.status_code == 404
    finally:
        await _purge(live_backend, memory_id)


async def test_commit_log_limit_counts_readable_commits(commit_routes: Any, live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("route-limit")
    try:
        await _insert(live_backend, memory_id, permission_mode=644)
        await _update(live_backend, memory_id, {"content": "text 2", "permission_mode": 600})
        await _update(live_backend, memory_id, {"content": "text 3", "permission_mode": 644})
        commits = await commit_routes.get_memory_log(memory_id, branch="main", limit=2, user=OUTSIDER_CALLER[1])
        assert [c.version_num for c in commits] == [3, 1]
        assert [c.parent_hash for c in commits] == [None, None]
    finally:
        await _purge(live_backend, memory_id)


async def test_branch_and_merge_routes(commit_routes: Any, live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("route-merge")
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2"})
        ids = await _version_ids(live_backend, memory_id)
        (first,) = await _rows(
            live_backend, "SELECT commit_hash FROM memory_versions WHERE memory_id = ? AND version_num = 1", memory_id
        )
        made = await commit_routes.create_branch(
            memory_id,
            commit_routes.BranchCreateRequest(name="draft", from_commit=first["commit_hash"]),
            user=OWNER_CALLER[1],
        )
        assert made.head_commit_hash == first["commit_hash"]
        assert datetime.fromisoformat(made.created_at)
        # A later version of main was deleted; its number stays taken.
        await _update(live_backend, memory_id, {"content": "text 3"})
        await _update(live_backend, memory_id, {"content": "text 2"})
        ids = await _version_ids(live_backend, memory_id)
        await _sql(
            live_backend,
            "UPDATE memory_versions SET deleted_at = now() WHERE id = ANY(ARRAY[?, ?]::uuid[])",
            (ids[3], ids[4]),
        )
        await _move_head(live_backend, memory_id, ids[2])
        merged = await commit_routes.merge_branch(
            memory_id, commit_routes.MergeRequest(source_branch="draft"), target_branch="main", user=OWNER_CALLER[1]
        )
        assert merged.success is True
        ids = await _version_ids(live_backend, memory_id)
        assert sorted(ids) == [1, 2, 3, 4, 5]
        assert await _head(live_backend, memory_id) == ids[5]
    finally:
        await _purge(live_backend, memory_id)


async def test_revert_takes_the_number_after_a_deleted_version(commit_routes: Any, live_backend: Any) -> None:  # noqa: F811
    from mnemos.api.routes import versions

    memory_id, owner = _memory_id("route-revert"), OWNER_CALLER[1]
    merge = commit_routes.MergeRequest(source_branch="main")

    async def draft_versions() -> dict[int, str]:
        rows = await _rows(
            live_backend,
            "SELECT id, version_num FROM memory_versions WHERE memory_id = ? AND branch = 'draft'",
            memory_id,
        )
        return {int(r["version_num"]): str(r["id"]) for r in rows}

    try:
        await _insert(live_backend, memory_id)
        assert (await _branch(live_backend, memory_id, "draft", owner))["success"] is True
        for text in ("text 2", "text 3", "text 4"):
            await _update(live_backend, memory_id, {"content": text})
            merged = await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=owner)
            assert merged.success is True
        first, second, last = sorted(ids := await draft_versions())
        await _sql(live_backend, "UPDATE memory_versions SET deleted_at = now() WHERE id = ?::uuid", (ids[last],))
        await _sql(
            live_backend,
            "UPDATE memory_branches SET head_version_id = ?::uuid WHERE memory_id = ? AND name = 'draft'",
            (ids[second], memory_id),
        )
        await versions.revert_memory(memory_id, first, branch="draft", user=owner)
        ids = await draft_versions()
        assert sorted(ids) == [first, second, last, last + 1]
        assert await _head(live_backend, memory_id, "draft") == ids[last + 1]
    finally:
        await _purge(live_backend, memory_id)


@pytest.mark.parametrize("branch_group", ["team-a", None])
@pytest.mark.parametrize("operation", ["merge", "revert"])
async def test_a_branch_keeps_its_own_group(
    commit_routes: Any,
    live_backend: Any,  # noqa: F811
    operation: str,
    branch_group: str | None,
) -> None:
    """New versions of a branch have the group of its head; main has the memory's."""
    from mnemos.api.routes import versions

    memory_id, owner = _memory_id("route-group"), OWNER_CALLER[1]
    try:
        await _insert(live_backend, memory_id)
        assert (await _branch(live_backend, memory_id, "draft", owner))["success"] is True
        await _update(live_backend, memory_id, {"content": "text 2"})
        merge = commit_routes.MergeRequest(source_branch="main")
        assert (await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=owner)).success
        await _sql(
            live_backend,
            "UPDATE memory_versions SET group_id = ?::text WHERE memory_id = ? AND branch = 'draft'",
            (branch_group, memory_id),
        )
        await _sql(live_backend, "UPDATE memories SET group_id = 'team-b' WHERE id = ?", (memory_id,))
        await _update(live_backend, memory_id, {"content": "text 3"})
        before = await _head(live_backend, memory_id, "draft")
        if operation == "merge":
            assert (await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=owner)).success
        else:
            (row,) = await _rows(live_backend, "SELECT version_num FROM memory_versions WHERE id = ?::uuid", before)
            await versions.revert_memory(memory_id, int(row["version_num"]), branch="draft", user=owner)
        head = await _head(live_backend, memory_id, "draft")
        assert head != before
        (row,) = await _rows(live_backend, "SELECT group_id FROM memory_versions WHERE id = ?::uuid", head)
        assert row["group_id"] == branch_group

        merge = commit_routes.MergeRequest(source_branch="draft")
        if operation == "merge":
            await _sql(live_backend, "UPDATE memory_versions SET content = 'draft text' WHERE id = ?::uuid", (head,))
            assert (await commit_routes.merge_branch(memory_id, merge, target_branch="main", user=owner)).success
            main = await _head(live_backend, memory_id)
            (row,) = await _rows(live_backend, "SELECT group_id FROM memory_versions WHERE id = ?::uuid", main)
            assert row["group_id"] == "team-b"
    finally:
        await _purge(live_backend, memory_id)


@pytest.mark.parametrize("operation", ["revert_main", "merge_main", "revert_branch", "merge_branch"])
async def test_a_rewritten_version_keeps_the_vault_designation(
    commit_routes: Any,
    live_backend: Any,  # noqa: F811
    operation: str,
) -> None:
    """A version made from older text does not lose a marker that only metadata holds."""
    from mnemos.api.routes import versions
    from mnemos.core.secret_detection import VAULTED_METADATA_KEY, is_vault_designated

    memory_id, owner = _memory_id("route-mark"), OWNER_CALLER[1]
    # Marked versions are outside history for ordinary callers, so the rewrites run as root.
    admin = owner.model_copy(update={"role": "root"}) if hasattr(owner, "model_copy") else replace(owner, role="root")
    marked = {"metadata": json.dumps({VAULTED_METADATA_KEY: True})}

    async def head_metadata(branch: str) -> Any:
        head = await _head(live_backend, memory_id, branch)
        (row,) = await _rows(live_backend, "SELECT metadata FROM memory_versions WHERE id = ?::uuid", head)
        return row

    try:
        await _insert(live_backend, memory_id)
        assert (await _branch(live_backend, memory_id, "draft", owner))["success"] is True
        await _update(live_backend, memory_id, {"content": "text 2", **marked})
        if operation == "revert_main":
            await versions.revert_memory(memory_id, 1, branch="main", user=admin)
            target = "main"
        elif operation == "merge_main":
            merge = commit_routes.MergeRequest(source_branch="draft")
            assert (await commit_routes.merge_branch(memory_id, merge, target_branch="main", user=admin)).success
            target = "main"
        else:
            # The branch is marked first, then rewritten from unmarked text.
            merge = commit_routes.MergeRequest(source_branch="main")
            assert (await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=admin)).success
            target = "draft"
            with pytest.raises(HTTPException) as refused:
                await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=owner)
            assert refused.value.status_code == 404
            if operation == "revert_branch":
                await _update(live_backend, memory_id, {"content": "text 3"})
                assert (await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=admin)).success
                (row,) = await _rows(
                    live_backend,
                    "SELECT MIN(version_num) AS n FROM memory_versions WHERE memory_id = ? AND branch = 'draft'",
                    memory_id,
                )
                await _sql(
                    live_backend,
                    "UPDATE memory_versions SET metadata = '{}' "
                    "WHERE memory_id = ? AND branch = 'draft' AND version_num = ?",
                    (memory_id, int(row["n"])),
                )
                await versions.revert_memory(memory_id, int(row["n"]), branch="draft", user=admin)
            else:
                assert (await _branch(live_backend, memory_id, "other", admin))["success"] is True
                await _sql(
                    live_backend,
                    "UPDATE memory_versions SET metadata = '{}', content = 'other text' WHERE id = ?::uuid",
                    (await _head(live_backend, memory_id, "other"),),
                )
                merge = commit_routes.MergeRequest(source_branch="other")
                assert (await commit_routes.merge_branch(memory_id, merge, target_branch="draft", user=admin)).success
        assert is_vault_designated(await head_metadata(target))
        if target == "main":
            (row,) = await _rows(live_backend, "SELECT namespace, metadata FROM memories WHERE id = ?", memory_id)
            assert is_vault_designated(row)
    finally:
        await _purge(live_backend, memory_id)
