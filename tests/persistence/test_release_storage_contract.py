"""Release storage regressions on SQLite and DSN-gated server backends."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import HTTPException

from mnemos.api.routes import dag
from mnemos.persistence import dag_reads
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect
from tests.persistence.test_history_integrity_contract import _rows
from tests.persistence.test_memory_origin_contract import _memory_kwargs, _sql, live_backend as live_backend
from tests.persistence.test_version_access_contract import OUTSIDER_CALLER, OWNER_CALLER
from tests.persistence.test_version_read_visibility_contract import _insert, _memory_id, _purge, _update

pytestmark = pytest.mark.asyncio


async def test_branch_writes_via_rest_and_mcp(live_backend, monkeypatch):
    from mnemos.mcp.tools import dag as mcp_dag

    monkeypatch.setattr("mnemos.core.lifecycle._persistence_backend", live_backend)
    monkeypatch.setattr(dag, "_schedule_outbox_deliveries", lambda ids: None)
    monkeypatch.setattr(mcp_dag, "_get_persistence_backend", lambda: live_backend)
    mid = _memory_id("rest-branch-parity")
    user = OWNER_CALLER[1]
    try:
        await _insert(live_backend, mid)
        request = dag.BranchCreateRequest(name="draft")
        draft = await dag.create_branch(mid, request, user=user)
        assert datetime.fromisoformat(draft.created_at)
        with pytest.raises(HTTPException) as duplicate:
            await dag.create_branch(mid, request, user=user)
        assert duplicate.value.status_code == 409
        with pytest.raises(HTTPException) as denied:
            await dag.create_branch(mid, dag.BranchCreateRequest(name="unauthorized"), user=OUTSIDER_CALLER[1])
        assert denied.value.status_code == 404
        made = await mcp_dag.tool_branch_memory(mid, "mcp-draft", user=user)
        assert made["success"] and made["commit_hash"] == draft.head_commit_hash
        await _update(live_backend, mid, {"content": "new main text"})
        (before,) = await _rows(live_backend, "SELECT updated FROM memories WHERE id = ?", mid)
        merged = await dag.merge_branch(mid, dag.MergeRequest(source_branch="draft"), target_branch="main", user=user)
        assert merged.success
        (after,) = await _rows(live_backend, "SELECT updated FROM memories WHERE id = ?", mid)
        assert after["updated"] > before["updated"]
        versions = await dag.get_memory_log(mid, branch="main", limit=10, user=user)
        assert [v.version_num for v in versions] == [3, 2, 1]
        assert versions[0].commit_hash == merged.new_commit_hash
        assert versions[0].parent_hash == versions[1].commit_hash
        assert versions[0].content == versions[2].content
        result = await dag.merge_branch(mid, dag.MergeRequest(source_branch="draft"), target_branch="main", user=user)
        assert not result.success and result.new_commit_hash == merged.new_commit_hash
    finally:
        await _purge(live_backend, mid)


async def test_postgres_log_stops_after_the_visible_page(live_backend, monkeypatch):
    if type(live_backend).__name__ != "PostgresBackend":
        pytest.skip("PostgreSQL recursive log query")
    monkeypatch.setattr("mnemos.core.lifecycle._persistence_backend", live_backend)

    async def whole_chain(*args):
        pytest.fail("a bounded PostgreSQL log must not load all ancestors")

    monkeypatch.setattr(dag_reads, "branch_commit_ids", whole_chain)
    mid = _memory_id("bounded-log")
    try:
        await _insert(live_backend, mid, permission_mode=644)
        await _update(live_backend, mid, {"content": "visible parent", "permission_mode": 644})
        await _update(live_backend, mid, {"content": "hidden parent", "permission_mode": 600})
        await _update(live_backend, mid, {"content": "visible head", "permission_mode": 644})
        outsider = OUTSIDER_CALLER[1]
        rest = await dag.get_memory_log(mid, branch="main", limit=2, user=outsider)
        assert [v.version_num for v in rest] == [4, 2]
        assert [v.parent_hash for v in rest] == [None, None]
        async with live_backend.transactional(readonly=True) as tx:
            rows = await live_backend.memories.fetch_memory_log(tx, mid, "main", 2, outsider)
        assert [row["version_num"] for row in rows] == [4, 2]
    finally:
        await _purge(live_backend, mid)


async def test_oracle_db2_consolidation_column_accepts_complete_ids(live_backend):
    backend_name = type(live_backend).__name__
    if not backend_name.startswith(("Db2Backend", "OracleBackend")):
        pytest.skip("Oracle and Db2 consolidation width")
    loser, canonical = _memory_id("wide-consolidation"), _memory_id("wide-target").ljust(100, "x")
    try:
        await _insert(live_backend, loser, permission_mode=644)
        await _insert(live_backend, canonical)
        before = await _rows(live_backend, "SELECT event_id FROM federation_changes WHERE memory_id = ?", loser)
        if backend_name.startswith("Db2Backend"):
            from mnemos.persistence.schema import _run_db2_migration_with_retry, db2_migration_paths

            migration = next(path for path in db2_migration_paths() if path.name.startswith("0107_"))
            await _run_db2_migration_with_retry(
                live_backend._pool, migration, await live_backend.embedding_column_dim()
            )
        await _sql(live_backend, "UPDATE memories SET consolidated_into = ? WHERE id = ?", (canonical, loser))
        (row,) = await _rows(live_backend, "SELECT consolidated_into FROM memories WHERE id = ?", loser)
        assert row["consolidated_into"] == canonical
        after = await _rows(live_backend, "SELECT event_id FROM federation_changes WHERE memory_id = ?", loser)
        assert len(after) > len(before)
    finally:
        await _purge(live_backend, loser, canonical)


async def test_schema_upgrade_records_only_the_current_baseline(live_backend):
    if type(live_backend).__name__ in {"PostgresBackend", "SqliteBackend"}:
        pytest.skip("Legacy snapshots on MySQL, MariaDB, Oracle and Db2")
    existing, ordinary, archived, deleted = [_memory_id("legacy-" + kind) for kind in (
        "existing", "ordinary", "archived", "deleted",
    )]
    try:
        await _insert(live_backend, existing)
        async with live_backend.transactional() as tx:
            await live_backend.memories.set_suppress_version_snapshot(tx)
            for mid in (ordinary, archived, deleted):
                assert await live_backend.memories.insert_memory(
                    tx, **_memory_kwargs(mid, {"legacy": True}, content=mid)
                ) == "INSERT 0 1"
        await _sql(live_backend, "UPDATE memories SET archived_at = CURRENT_TIMESTAMP WHERE id = ?", (archived,))
        await _sql(live_backend, "UPDATE memories SET deleted_at = CURRENT_TIMESTAMP WHERE id = ?", (deleted,))
        upgrade = getattr(live_backend, "ensure_schema", None) or live_backend.open
        # An earlier release never stored the one-time marker.
        async with live_backend.transactional() as tx:
            await live_backend.state_kv.delete(
                tx, "initial-version-backfill", owner_id="system", namespace="schema"
            )
        await upgrade()
        before = {}
        for mid in (existing, ordinary, archived, deleted):
            (row,) = await _rows(
                live_backend, "SELECT id, version_num, content, parent_version_id, change_type, deleted_at, snapshot_by "
                "FROM memory_versions WHERE memory_id = ?", mid,
            )
            assert (row["version_num"], row["change_type"], row["parent_version_id"], row["snapshot_by"]) == (
                1, "create", None, None,
            )
            if mid != existing:
                assert row["content"] == mid
            (head,) = await _rows(
                live_backend, "SELECT head_version_id, deleted_at FROM memory_branches "
                "WHERE memory_id = ? AND name = 'main'", mid,
            )
            assert (head["head_version_id"], head["deleted_at"]) == (row["id"], row["deleted_at"])
            assert (head["deleted_at"] is not None) == (mid == deleted)
            before[mid] = row["id"]
        await upgrade()
        for mid, expected in before.items():
            (row,) = await _rows(live_backend, "SELECT id FROM memory_versions WHERE memory_id = ?", mid)
            assert row["id"] == expected
    finally:
        await _purge(live_backend, existing, ordinary, archived, deleted)


async def test_namespace_deletion_keeps_account_identity_and_other_keys(live_backend):
    from mnemos.persistence.worker_lifecycle import _hard_delete_identity_rows, hard_delete_target

    user, group = uuid.uuid4().hex, uuid.uuid4().hex
    local, other = "release-work", "release-home"
    home_hash, work_hash = uuid.uuid4().hex, uuid.uuid4().hex
    identity, session = uuid.uuid4(), uuid.uuid4().hex
    backend = live_backend
    async with backend.transactional() as tx:
        dialect = transaction_dialect(tx)
        ops = _Ops(tx, dialect)
        if dialect in {"sqlite", "postgres"}:
            await ops.execute("INSERT INTO users (id, username, namespace) VALUES (?, ?, ?)", user, user, other)
        else:
            await ops.execute("INSERT INTO users (id, namespace) VALUES (?, ?)", user, other)
        if dialect == "postgres":
            await ops.execute(
                "INSERT INTO oauth_providers (name, display_name, issuer_url, client_id, client_secret) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT (name) DO NOTHING",
                "release-contract", "release contract", "https://issuer.invalid", "unused", "unused",
            )
        if dialect != "mysql":
            column = "display_name" if dialect == "postgres" else "name"
            await ops.execute(f"INSERT INTO groups (id, {column}) VALUES (?, ?)", group, group)
        await ops.execute("INSERT INTO user_groups (user_id, group_id) VALUES (?, ?)", user, group)
        if dialect == "sqlite":
            # SQLite keeps two legacy columns that are still required.
            await ops.execute(
                "INSERT INTO oauth_identities (id, provider_id, user_id, subject, provider, external_id) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                str(identity), "release-contract", user, user, "release-contract", user,
            )
        else:
            await ops.execute(
                "INSERT INTO oauth_identities (id, user_id, provider, external_id) VALUES (?, ?, ?, ?)",
                identity if dialect == "postgres" else str(identity), user, "release-contract", user,
            )
        await backend.oauth.create_session(
            tx, session_id=session, user_id=user, identity_id=identity if dialect == "postgres" else str(identity),
            expires_at=datetime.now(timezone.utc) + timedelta(days=1), user_agent="contract", ip_address=None,
        )
        await backend.oauth.create_api_key(tx, user_id=user, key_hash=home_hash, key_prefix="rel-home", label="home")
        if dialect in {"oracle", "db2"}:
            await backend.oauth.create_api_key(tx, user_id=user, key_hash=work_hash, key_prefix="rel-work", label="work")
            await ops.execute("UPDATE api_keys SET namespace = ? WHERE key_hash = ?", local, work_hash)
    async def erase(tx, namespace):
        await hard_delete_target(tx, {"id": user, "target_user_id": user, "target_namespace": namespace})

    try:
        async with backend.transactional() as tx:
            ops = _Ops(tx, dialect)
            await erase(tx, local)
            assert await backend.oauth.lookup_api_key(tx, home_hash) is not None
            assert await backend.oauth.lookup_api_key(tx, work_hash) is None
            for table in ("oauth_sessions", "oauth_identities", "user_groups"):
                assert await ops.scalar(f"SELECT COUNT(*) FROM {table} WHERE user_id = ?", user) == 1
            # Unscoped keys authenticate in their user's namespace.
            await erase(tx, other)
            assert await backend.oauth.lookup_api_key(tx, home_hash) is None
            assert await ops.scalar("SELECT COUNT(*) FROM users WHERE id = ?", user) == 1
            await backend.oauth.create_api_key(tx, user_id=user, key_hash=home_hash, key_prefix="rel-home", label="home")
            await erase(tx, None)
            for table in ("oauth_sessions", "oauth_identities", "user_groups"):
                assert await ops.scalar(f"SELECT COUNT(*) FROM {table} WHERE user_id = ?", user) == 0
            assert await ops.scalar("SELECT COUNT(*) FROM users WHERE id = ?", user) == 0
            assert await ops.scalar("SELECT COUNT(*) FROM api_keys WHERE key_hash = ?", home_hash) == 0
    finally:
        async with backend.transactional() as tx:
            ops = _Ops(tx, dialect)
            await _hard_delete_identity_rows(ops, user, None)
            if dialect != "mysql":
                await ops.execute("DELETE FROM groups WHERE id = ?", group)
