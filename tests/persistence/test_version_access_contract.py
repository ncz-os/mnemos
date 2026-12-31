"""Version history access, branches and numbering: one contract per engine.

Extends ``test_version_read_visibility_contract.py`` to the reads behind the
commit log, the commit diff and checkout, and to the writes around them. On
every engine:

* a grant on one memory opens that memory only;
* each snapshot is read under the access recorded on it, on every read path;
* a deleted memory has no readable history and cannot be branched;
* a branch is created by the owner in their own namespace (or root), from a
  version they may read;
* snapshots in the vault namespace are left out of version-route reads,
  root's included;
* names that differ only in case are different namespaces;
* version ids are UUIDs, a branch holds one version per number, and a memory
  id as wide as the column can be versioned;
* the vector an audit entry signs is the vector that is stored.

Runs on SQLite always and on each engine whose DSN variable is set (see
``tests/persistence/test_memory_origin_contract.py``). Every row is deleted in
a ``finally`` block.
"""

from __future__ import annotations

import uuid
from typing import Any

import pytest

from mnemos.audit.route_helper import fetch_audit_snapshot, normalize_embedding
from mnemos.core.auth_context import UserContext
from mnemos.core.secret_detection import VAULT_NAMESPACE, redact_transfer_field
from mnemos.persistence.visibility import DEFAULT_EXCLUDED_NAMESPACES, VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_memory_origin_contract import (
    _memory_kwargs,
    _sql,
    live_backend as live_backend,
)
from tests.persistence.test_version_read_visibility_contract import (
    GRANTEE,
    GROUP,
    NS,
    OTHER_NS,
    OUTSIDER,
    OWNER,
    _caller,
    _grant_read,
    _insert,
    _memory_id,
    _purge,
    _readable,
    _recorded,
    _update,
)

pytestmark = pytest.mark.asyncio

OWNER_CALLER = _caller(OWNER)
OUTSIDER_CALLER = _caller(OUTSIDER)
ROOT = UserContext(user_id="root", group_ids=[], role="root", namespace=NS, authenticated=True)


async def _commits(backend: Any, memory_id: str) -> list[str]:
    """Commit hashes of the ``main`` branch, oldest first."""
    async with backend.transactional() as tx:
        rows = await _Ops(tx, transaction_dialect(tx)).fetchall(
            "SELECT commit_hash, version_num FROM memory_versions "
            "WHERE memory_id = ? AND branch = 'main' ORDER BY version_num",
            memory_id,
        )
    return [r["commit_hash"] for r in rows]


async def _log_numbers(backend: Any, memory_id: str, user: UserContext, limit: int = 50) -> list[int]:
    async with backend.transactional() as tx:
        rows = await backend.memories.fetch_memory_log(tx, memory_id, "main", limit, user)
    return sorted(int(r["version_num"]) for r in rows)


async def _branch(
    backend: Any, memory_id: str, name: str, user: UserContext, from_commit: str | None = None
) -> dict[str, Any]:
    async with backend.transactional() as tx:
        return await backend.memory_branches.create_memory_branch(tx, memory_id, name, from_commit, user)


async def test_grant_opens_only_the_memory_it_names(live_backend: Any) -> None:  # noqa: F811
    granted, other = _memory_id("granted"), _memory_id("not-granted")
    grantee = _caller(GRANTEE)
    try:
        for memory_id in (granted, other):
            await _insert(live_backend, memory_id)
        await _grant_read(live_backend, granted, f"user:{GRANTEE}")
        assert await _readable(live_backend, other, grantee) == []
        assert await _log_numbers(live_backend, other, grantee[1]) == []
        assert await _readable(live_backend, granted, grantee) == [1]
        assert await _log_numbers(live_backend, granted, grantee[1]) == [1]
    finally:
        await _purge(live_backend, granted, other)


async def test_commit_reads_apply_the_access_of_each_snapshot(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("commit-reads")
    try:
        await _insert(live_backend, memory_id)  # v1: owner only
        await _update(live_backend, memory_id, {"content": "text 2", "permission_mode": 644})
        first, second = await _commits(live_backend, memory_id)
        for (_, user), readable in ((OWNER_CALLER, [1, 2]), (OUTSIDER_CALLER, [2])):
            assert await _log_numbers(live_backend, memory_id, user) == readable
            # The newest readable versions fill the page; unreadable ones do
            # not use it up.
            assert await _log_numbers(live_backend, memory_id, user, limit=1) == [2]
            async with live_backend.transactional() as tx:
                old, new = await live_backend.memories.fetch_diff_commit_pair(tx, memory_id, first, second, user)
                checked_out = await live_backend.memories.fetch_checkout_commit(tx, memory_id, first, user)
            assert new is not None
            assert (old is not None) is (1 in readable)
            assert (checked_out is not None) is (1 in readable)
    finally:
        await _purge(live_backend, memory_id)


async def test_history_reads_return_the_original_fields_for_masking(live_backend: Any) -> None:
    mid = _memory_id("history-text")
    visibility, user = OWNER_CALLER
    body = "book chapter"
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {
            "content": body,
            "verbatim_content": body,
            "metadata": '{"secret_redact_fields":{"verbatim_content":[[0,4]]}}',
        })
        first, second = await _commits(live_backend, mid)
        async with live_backend.transactional() as tx:
            versions = live_backend.memory_versions
            memories = live_backend.memories
            summaries = await versions.list_memory_versions(tx, mid, "main", visibility)
            contents = await versions.fetch_version_contents(tx, mid, [2], "main", visibility)
            mcp_versions = await memories.fetch_memory_versions(tx, mid, "main", user)
            mcp_version = await memories.fetch_memory_version(tx, mid, 2, "main", user)
            _, commit_diff = await memories.fetch_diff_commit_pair(tx, mid, first, second, user)
            checkout = await memories.fetch_checkout_commit(tx, mid, second, user)

        for row in (summaries[-1], contents[0], mcp_versions[-1], mcp_version, commit_diff, checkout):
            assert row is not None
            assert row["verbatim_content"] == body
            assert redact_transfer_field(row, "content") == "[REDACTED] chapter"
    finally:
        await _purge(live_backend, mid)


async def test_deleted_memory_has_no_readable_history(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("deleted")
    owner = OWNER_CALLER[1]
    try:
        await _insert(live_backend, memory_id, permission_mode=644)
        (commit,) = await _commits(live_backend, memory_id)
        await _sql(live_backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (memory_id,))
        for user in (owner, OUTSIDER_CALLER[1]):
            async with live_backend.transactional() as tx:
                with pytest.raises(PermissionError):
                    await live_backend.memories.assert_memory_readable(tx, memory_id, user)
        for user in (owner, ROOT):
            for start in (None, commit):
                assert (await _branch(live_backend, memory_id, "after", user, start))["success"] is False
    finally:
        await _purge(live_backend, memory_id)


async def test_history_uses_the_live_vault_designation(live_backend: Any) -> None:
    mid = _memory_id("live-marker")
    owner = OWNER_CALLER[1]
    try:
        await _insert(live_backend, mid, permission_mode=644)
        (commit,) = await _commits(live_backend, mid)
        for metadata in ('{"note":"secret_vaulted"}', '{"secret_vaulted":false}'):
            await _update(live_backend, mid, {"metadata": metadata})
            async with live_backend.transactional() as tx:
                await live_backend.memories.assert_memory_readable(tx, mid, owner)
        await _update(live_backend, mid, {"metadata": '{"secret_vaulted":true}'})
        async with live_backend.transactional() as tx:
            for user in (owner, OUTSIDER_CALLER[1]):
                with pytest.raises(PermissionError):
                    await live_backend.memories.assert_memory_readable(tx, mid, user)
        assert not (await _branch(live_backend, mid, "previous", owner, commit))["success"]
    finally:
        await _purge(live_backend, mid)


async def test_root_history_spans_namespaces_and_branch_names_are_required(live_backend: Any) -> None:
    mid = _memory_id("root-history")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"namespace": OTHER_NS})
        async with live_backend.transactional() as tx:
            await live_backend.memories.assert_memory_readable(tx, mid, ROOT)
            with pytest.raises(PermissionError):
                await live_backend.memories.assert_memory_readable(tx, mid, OWNER_CALLER[1])
        assert not (await _branch(live_backend, mid, "", ROOT))["success"]
    finally:
        await _purge(live_backend, mid)


@pytest.mark.parametrize("exclude_pin", [False, True])
async def test_root_numbered_history_honors_namespace_pin_and_exclusions(live_backend: Any, exclude_pin: bool) -> None:
    mid = _memory_id("root-history-pin")
    excluded = (NS, OTHER_NS) if exclude_pin else (OTHER_NS,)
    visibility = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), NS, exclude_namespaces=excluded)
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"namespace": OTHER_NS, "content": "second revision"})
        versions = live_backend.memory_versions
        async with live_backend.transactional() as tx:
            listed = await versions.list_memory_versions(tx, mid, "main", visibility)
            diff = await versions.fetch_version_contents(tx, mid, [1, 2], "main", visibility)
            first = await versions.get_memory_version(tx, mid, 1, "main", visibility)
            assert await versions.get_memory_version(tx, mid, 2, "main", visibility) is None
        expected = [] if exclude_pin else [1]
        assert [int(row["version_num"]) for row in listed] == expected
        assert [int(row["version_num"]) for row in diff] == expected
        assert (first is None) is exclude_pin
    finally:
        await _purge(live_backend, mid)


async def test_deleted_snapshot_is_omitted_from_commit_reads(live_backend: Any) -> None:
    mid = _memory_id("deleted-snapshot")
    try:
        await _insert(live_backend, mid)
        await _update(live_backend, mid, {"content": "second revision"})
        first, second = await _commits(live_backend, mid)
        await _sql(
            live_backend, "UPDATE memory_versions SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND version_num = 1",
            (mid,),
        )
        for user in (ROOT, OWNER_CALLER[1]):
            async with live_backend.transactional() as tx:
                repo = live_backend.memories
                assert await repo.fetch_checkout_commit(tx, mid, first, user) is None
                old, new = await repo.fetch_diff_commit_pair(tx, mid, first, second, user)
                assert old is None
                assert new is not None
            assert await _log_numbers(live_backend, mid, user) == [2]
    finally:
        await _purge(live_backend, mid)


async def test_branch_creation_is_scoped_to_the_owner(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("branching")
    try:
        await _insert(live_backend, memory_id, permission_mode=644)
        (commit,) = await _commits(live_backend, memory_id)
        for user in (OUTSIDER_CALLER[1], _caller(OWNER, namespace=OTHER_NS)[1]):
            for start in (None, commit):
                assert (await _branch(live_backend, memory_id, "draft", user, start))["success"] is False
        created = await _branch(live_backend, memory_id, "draft", OWNER_CALLER[1], commit)
        assert created["success"] is True, created
        assert created["commit_hash"] == commit
        assert not created.get("idempotent")
        repeated = await _branch(live_backend, memory_id, "draft", OWNER_CALLER[1], commit)
        assert repeated["success"] and repeated["idempotent"] is True
        assert repeated["commit_hash"] == commit
        assert (await _branch(live_backend, memory_id, "root-draft", ROOT))["success"] is True
        missing = await _branch(live_backend, memory_id, "other", OWNER_CALLER[1], "0" * 64)
        assert missing["success"] is False
    finally:
        await _purge(live_backend, memory_id)


async def test_branch_starts_only_at_a_readable_version(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("branch-start")
    try:
        # v1 belongs to someone else; the memory changes hands before v2.
        await _insert(live_backend, memory_id)
        await _sql(
            live_backend,
            "UPDATE memory_versions SET owner_id = ? WHERE memory_id = ?",
            (f"{OWNER}-before", memory_id),
        )
        await _update(live_backend, memory_id, {"content": "text 2"})
        first, second = await _commits(live_backend, memory_id)
        assert (await _branch(live_backend, memory_id, "old", OWNER_CALLER[1], first))["success"] is False
        assert (await _branch(live_backend, memory_id, "new", OWNER_CALLER[1], second))["success"] is True
    finally:
        await _purge(live_backend, memory_id)


async def test_version_route_reads_leave_vault_snapshots_out(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("vaulted")
    root = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None, exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES)
    vault_owner = UserContext(user_id=OWNER, group_ids=[], role="user", namespace=VAULT_NAMESPACE, authenticated=True)
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2", "namespace": VAULT_NAMESPACE})
        versions = live_backend.memory_versions
        async with live_backend.transactional() as tx:
            listed = await versions.list_memory_versions(tx, memory_id, "main", root)
            hidden = await versions.get_memory_version(tx, memory_id, 2, "main", root)
            contents = await versions.fetch_version_contents(tx, memory_id, [1, 2], "main", root)
        assert [int(r["version_num"]) for r in listed] == [1]
        assert hidden is None
        assert [int(r["version_num"]) for r in contents] == [1]
        assert await _log_numbers(live_backend, memory_id, vault_owner) == []
    finally:
        await _purge(live_backend, memory_id)


async def test_numbered_history_filters_vault_with_default_exclusions(live_backend: Any) -> None:
    mid = _memory_id("vault-default-filter")
    try:
        await _insert(live_backend, mid)
        # Older snapshots contain only the namespace designation.
        await _sql(live_backend, "UPDATE memory_versions SET namespace = ? WHERE memory_id = ?", (VAULT_NAMESPACE, mid))
        assert await _readable(live_backend, mid, _caller(OWNER, namespace=VAULT_NAMESPACE), memory_reads=False) == []
    finally:
        await _purge(live_backend, mid)


async def test_namespaces_that_differ_in_case_are_different(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("case")
    upper_ns, upper_user = _caller(OWNER, namespace=NS.upper()), _caller(OWNER.upper())
    try:
        await _insert(live_backend, memory_id)
        assert await _readable(live_backend, memory_id, OWNER_CALLER) == [1]
        for visibility, user in (upper_ns, upper_user):
            assert await _readable(live_backend, memory_id, (visibility, user)) == []
            async with live_backend.transactional() as tx:
                assert await live_backend.memories.get_memory(tx, memory_id, visibility=visibility) is None
            assert (await _branch(live_backend, memory_id, "draft", user))["success"] is False
        await _grant_read(live_backend, memory_id, f"user:{GRANTEE.upper()}")
        assert await _readable(live_backend, memory_id, _caller(GRANTEE), memory_reads=False) == []
    finally:
        await _purge(live_backend, memory_id)


async def test_history_identity_comparisons_include_trailing_spaces(live_backend: Any) -> None:  # noqa: F811
    mid = _memory_id("spaces")
    try:
        await _insert(live_backend, mid)
        await _sql(live_backend, "UPDATE memories SET group_id = ? WHERE id = ?", (GROUP, mid))
        await _update(live_backend, mid, {"permission_mode": 640})
        await _grant_read(live_backend, mid, f"user:{GRANTEE}")
        assert await _readable(live_backend, mid, _caller(OUTSIDER, (GROUP,))) == [2]
        assert await _readable(live_backend, mid, _caller(GRANTEE)) == [1, 2]
        for visibility, user in (
            _caller(OWNER + " "),
            _caller(OWNER, namespace=NS + " "),
            _caller(OUTSIDER, (GROUP + " ",)),
            _caller(GRANTEE + " "),
        ):
            assert await _readable(live_backend, mid, (visibility, user)) == []
            assert await _log_numbers(live_backend, mid, user) == []
            async with live_backend.transactional() as tx:
                assert await live_backend.memories.get_memory(tx, mid, visibility=visibility) is None
            assert (await _branch(live_backend, mid, "draft", user))["success"] is False
    finally:
        await _purge(live_backend, mid)


async def test_export_matches_the_full_owner_and_namespace(live_backend: Any) -> None:  # noqa: F811
    mid = _memory_id("export-spaces")
    try:
        await _insert(live_backend, mid)
        for owner, namespace in ((OWNER + " ", NS), (OWNER, NS + " ")):
            async with live_backend.transactional() as tx:
                scope = dict(effective_owner=owner, effective_ns=namespace)
                assert not await live_backend.memories.fetch_visible_export_memory_ids(tx, memory_ids=[mid], **scope)
                assert not await live_backend.memory_versions.fetch_memory_versions_for_export(
                    tx, memory_ids=[mid], hard_limit=10, **scope
                )
                assert not await live_backend.memories.fetch_memory_export(
                    tx, category=None, limit=10, offset=0, **scope
                )
    finally:
        await _purge(live_backend, mid)


async def test_vault_exclusion_preserves_a_namespace_with_a_trailing_space(live_backend: Any) -> None:
    mid = _memory_id("vault-space")
    namespace = VAULT_NAMESPACE + " "
    try:
        await _insert(live_backend, mid, namespace=namespace)
        user = _caller(OWNER, namespace=namespace)[1]
        member = VisibilityFilter.for_history(user)
        root = VisibilityFilter.for_history(ROOT)
        assert await _readable(live_backend, mid, (member, user)) == [1]
        assert await _readable(live_backend, mid, (root, ROOT), memory_reads=False) == [1]
        assert (await _branch(live_backend, mid, "draft", user))["success"] is True
        async with live_backend.transactional() as tx:
            memories = live_backend.memories
            assert await memories.get_memory(tx, mid, visibility=member) is not None
            scope = dict(effective_owner=OWNER, effective_ns=namespace)
            assert await memories.fetch_visible_export_memory_ids(tx, memory_ids=[mid], **scope) == {mid}
            rows = await memories.fetch_memory_export(tx, category=None, limit=10, offset=0, **scope)
            assert mid in {row["id"] for row in rows}
            versions = await live_backend.memory_versions.fetch_memory_versions_for_export(
                tx, memory_ids=[mid], hard_limit=10, **scope
            )
            assert {row["memory_id"] for row in versions} == {mid}
    finally:
        await _purge(live_backend, mid)


async def test_version_ids_are_uuids(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("ids")
    try:
        await _insert(live_backend, memory_id)
        async with live_backend.transactional() as tx:
            row = await live_backend.memory_versions.get_memory_version(tx, memory_id, 1, "main", OWNER_CALLER[0])
        assert str(uuid.UUID(str(row["id"]))) == str(row["id"])
        assert row["commit_hash"] == (await _commits(live_backend, memory_id))[0]
    finally:
        await _purge(live_backend, memory_id)


async def test_memory_id_as_wide_as_the_column_is_versioned(live_backend: Any) -> None:  # noqa: F811
    stem = _memory_id("wide-")
    width = 64 if type(live_backend).__name__ in ("MysqlBackend", "MariadbBackend") else 100
    memory_id = stem + "x" * (width - len(stem))
    try:
        await _insert(live_backend, memory_id)
        await _update(live_backend, memory_id, {"content": "text 2"})
        assert [n for n, _, _ in await _recorded(live_backend, memory_id)] == [1, 2]
        assert (await _branch(live_backend, memory_id, "draft", OWNER_CALLER[1]))["success"] is True
    finally:
        await _purge(live_backend, memory_id)


async def test_a_branch_holds_one_version_per_number(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("numbering")
    try:
        await _insert(live_backend, memory_id)
        outcome = None
        try:
            async with live_backend.transactional() as tx:
                outcome = await live_backend.memory_versions.insert_memory_version(
                    tx,
                    version_id=str(uuid.uuid4()),
                    memory_id=memory_id,
                    version_num=1,
                    content="another first version",
                    category="facts",
                    subcategory=None,
                    metadata_json="{}",
                    verbatim_content=None,
                    owner_id=OWNER,
                    namespace=NS,
                    permission_mode=600,
                    source_model=None,
                    source_provider=None,
                    source_session=None,
                    source_agent=None,
                    snapshot_at=None,
                    snapshot_by=None,
                    change_type="create",
                    commit_hash=uuid.uuid4().hex,
                    parent_version_id=None,
                    branch="main",
                    merge_parents=None,
                )
        except Exception as exc:  # noqa: BLE001 - some engines report the conflict as an error
            assert "nique" in f"{type(exc).__name__} {exc}" or "UNIQUE" in str(exc), exc
        assert outcome in (None, "INSERT 0 0")
        assert len(await _recorded(live_backend, memory_id)) == 1
    finally:
        await _purge(live_backend, memory_id)


async def test_stored_vector_matches_the_vector_that_was_written(live_backend: Any) -> None:  # noqa: F811
    memory_id = _memory_id("vector")
    dim = _embedding_dim(live_backend)
    vector = [0.00000004, 0.123456789, -1.00000012] + [1 / (n + 3) for n in range(dim - 3)]
    try:
        kwargs = {**_memory_kwargs(memory_id, {}, content="vector"), "owner_id": OWNER, "namespace": NS}
        async with live_backend.transactional() as tx:
            await live_backend.memories.insert_memory(tx, **kwargs, embedding=vector)
            value = (await fetch_audit_snapshot(tx, memory_id, lock=False))["embedding"]
        if hasattr(value, "read"):
            value = await value.read()
        assert normalize_embedding(value) == normalize_embedding(vector)
    finally:
        await _purge(live_backend, memory_id)


def _embedding_dim(backend: Any) -> int:
    from mnemos.persistence.schema import resolve_embedding_dim

    return 8 if type(backend).__name__ == "SqliteBackend" else resolve_embedding_dim()


async def test_branch_numbers_are_unique_in_the_schema(live_backend: Any) -> None:
    """Oracle and Db2 carry the unique index the other engines declare."""
    name = type(live_backend).__name__
    if name not in ("OracleBackend", "Db2Backend"):
        pytest.skip("the index is part of the table definition on this engine")
    catalog = {
        "OracleBackend": "SELECT uniqueness AS rule FROM user_indexes WHERE index_name = 'UX_MV_BRANCH_NUMBER'",
        "Db2Backend": "SELECT uniquerule AS rule FROM syscat.indexes "
        "WHERE indschema = CURRENT SCHEMA AND indname = 'UX_MV_BRANCH_NUMBER'",
    }[name]
    async with live_backend.transactional() as tx:
        rule = await _Ops(tx, transaction_dialect(tx)).scalar(catalog)
    assert str(rule).strip() in ("UNIQUE", "U")
