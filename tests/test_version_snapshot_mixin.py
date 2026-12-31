"""Unit tests for the in-repository version snapshot shared by four backends.

The live contract (``tests/persistence/test_version_snapshot_contract.py``)
runs the real engines when their DSN variables are set. These tests need no
database: they drive :class:`VersionSnapshotMixin` against a recording stand-in
for the statement runner and pin its decisions (when to snapshot, how to
number and parent a version, how each dialect's statements differ).
"""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from mnemos.persistence import version_snapshot
from mnemos.persistence.version_snapshot import (
    VERSIONED_COLUMNS,
    VersionSnapshotMixin,
    _insert_version_sql,
    _versioned_value_changed,
    versioned_columns_touched,
)


class _FakeOps:
    """Records statements; answers reads from a small in-memory store."""

    def __init__(self, store: dict[str, Any]) -> None:
        self.store = store
        self.statements: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        self.statements.append((sql, params))
        if "FROM memory_versions" in sql and "FOR UPDATE" not in sql and "stale_latest" in self.store:
            stale = self.store["stale_latest"]
            return dict(stale) if stale else None
        if "LEFT JOIN memory_branches b" in sql:
            versions = self.store["versions"]
            head = self.store.get("head") or (versions[-1]["id"] if versions else None)
            return {"id": head} if head is not None else None
        if "FROM memory_versions" in sql:
            versions = self.store["versions"]
            if "AND id <> ?" in sql:
                versions = [v for v in versions if v["id"] != params[-1]]
            if "AND id = ?" in sql:
                versions = [v for v in versions if v["id"] == params[-1]]
            if "AND version_num = 1" in sql:
                versions = [v for v in versions if v["version_num"] == 1]
            return max(versions, key=lambda v: v["version_num"], default=None)
        if "FROM memory_branches" in sql:
            head = self.store.get("head")
            return {"head_version_id": head} if head is not None or self.store.get("branch_row") else None
        if "FROM memories" in sql:
            live = self.store.get("live")
            return dict(live) if live is not None else None
        raise AssertionError(f"unexpected read: {sql}")

    async def execute(self, sql: str, *params: Any) -> int:
        self.statements.append((sql, params))
        if sql.startswith("INSERT INTO memory_versions"):
            if error := self.store.pop("insert_error", None):
                raise error
            version_id = params[0]
            version_num = 1 if " VALUES (" in sql else params[1]
            if any(v["version_num"] == version_num for v in self.store["versions"]):
                raise self.store.get("duplicate_error", RuntimeError("duplicate"))
            if self.store.get("live") is None:
                return 0
            self.store["versions"].append({"id": version_id, "version_num": version_num, "params": params})
            return 1
        if sql == "DELETE FROM memory_versions WHERE id = ?":
            self.store["versions"] = [v for v in self.store["versions"] if v["id"] != params[0]]
            return 1
        if sql.startswith("UPDATE memory_versions SET group_id = NULL"):
            assert params == (self.store["versions"][-1]["id"],)
            return 1
        if sql.startswith("UPDATE memory_branches"):
            if self.store.get("head") is None and not self.store.get("branch_row"):
                return 0
            self.store["head"] = params[0]
            return 1
        if sql.startswith("INSERT INTO memory_branches"):
            self.store["branch_insert"] = (sql, params)
            self.store["head"] = params[-2]
            return 1
        raise AssertionError(f"unexpected write: {sql}")


class _Repo(VersionSnapshotMixin):
    def __init__(self, dialect: str, store: dict[str, Any]) -> None:
        self._version_snapshot_dialect = dialect
        self.ops = _FakeOps(store)

    def _version_snapshot_ops(self, tx: Any) -> Any:
        return self.ops


def _store(**overrides: Any) -> dict[str, Any]:
    live = {column: None for column in VERSIONED_COLUMNS}
    live.update(content="text", category="facts", metadata='{"a": 1}', permission_mode=600, namespace="ns")
    return {"versions": [], "head": None, "live": live, **overrides}


def _tx(suppressed: bool = False) -> Any:
    return SimpleNamespace(_suppress_version_snapshot=suppressed)


def test_versioned_columns_touched_keeps_trigger_order() -> None:
    assert versioned_columns_touched({"namespace", "quality_rating", "content"}) == ["content", "namespace"]
    assert versioned_columns_touched(["quality_rating", "updated"]) == []


def test_versioned_value_changed_matches_is_distinct_from() -> None:
    assert _versioned_value_changed(None, None, "subcategory") is False
    assert _versioned_value_changed(None, "x", "subcategory") is True
    assert _versioned_value_changed(600, "600", "permission_mode") is False
    assert _versioned_value_changed('{"a": 1, "b": 2}', {"b": 2, "a": 1}, "metadata") is False
    assert _versioned_value_changed('{"a": 1}', '{"a": 2}', "metadata") is True


@pytest.mark.asyncio
async def test_gate_skips_non_versioned_consolidation_and_suppressed_writes() -> None:
    repo = _Repo("mysql", _store())
    assert await repo._version_snapshot_gate(_tx(), ["quality_rating"], {"quality_rating": 1}) == []
    assert await repo._version_snapshot_gate(_tx(), ["metadata"], {"metadata": "{}", "consolidated_at": None}) == []
    assert await repo._version_snapshot_gate(_tx(suppressed=True), ["content"], {"content": "x"}) == []
    assert await repo._version_snapshot_gate(_tx(), ["content", "updated"], {"content": "x"}) == ["content"]


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["mysql", "oracle", "db2"])
async def test_create_writes_version_one_and_a_branch_row(dialect: str) -> None:
    store = _store()
    repo = _Repo(dialect, store)
    await repo._snapshot_created_memory(_tx(), memory_id="m1", content="text")

    assert [v["version_num"] for v in store["versions"]] == [1]
    version_id, version_num, snapshot_by, change_type, commit_hash, parent, branch, memory_id = store["versions"][0][
        "params"
    ]
    assert (version_num, snapshot_by, change_type, parent, branch, memory_id) == (
        1,
        None,
        "create",
        None,
        "main",
        "m1",
    )
    assert commit_hash == hashlib.sha256(b"m1|1|text").hexdigest()
    assert store["head"] == version_id
    sql, params = store["branch_insert"]
    if dialect == "mysql":
        assert not any("FOR UPDATE" in query for query, _ in repo.ops.statements)
        assert "(memory_id, name, head_version_id, created_by)" in sql
        assert params == ("m1", "main", version_id, None)
    else:
        assert "(id, memory_id, name, head_version_id, created_by)" in sql
        assert params == ("m1:main", "m1", "main", version_id, None)


@pytest.mark.asyncio
async def test_suppressed_transaction_writes_nothing() -> None:
    store = _store()
    repo = _Repo("oracle", store)
    await repo._snapshot_created_memory(_tx(suppressed=True), memory_id="m1", content="text")
    await repo._write_version_snapshot(
        _tx(suppressed=True), memory_id="m1", branch="main", change_type="update", snapshot_by=None
    )
    assert store["versions"] == []
    assert repo.ops.statements == []


@pytest.mark.asyncio
async def test_update_with_unchanged_values_writes_nothing() -> None:
    store = _store(versions=[{"id": "v1", "version_num": 1}], head="v1")
    repo = _Repo("db2", store)
    before = dict(store["live"], metadata='{ "a" : 1 }', permission_mode="600")
    await repo._snapshot_updated_memory(_tx(), memory_id="m1", touched=list(VERSIONED_COLUMNS), before=before)
    assert [v["version_num"] for v in store["versions"]] == [1]
    assert store["head"] == "v1"


@pytest.mark.asyncio
async def test_update_with_a_changed_value_appends_and_parents_to_head() -> None:
    store = _store(versions=[{"id": "v1", "version_num": 1}], head="v1")
    repo = _Repo("oracle", store)
    before = dict(store["live"], content="older text")
    await repo._snapshot_updated_memory(_tx(), memory_id="m1", touched=["content"], before=before)

    assert [v["version_num"] for v in store["versions"]] == [1, 2]
    params = store["versions"][1]["params"]
    assert params[3] == "update"
    assert params[4] == hashlib.sha256(b"m1|2|text").hexdigest()
    assert params[5] == "v1"
    assert store["head"] == params[0]
    assert "branch_insert" not in store


@pytest.mark.asyncio
async def test_update_without_a_before_image_still_records_history() -> None:
    store = _store(versions=[{"id": "v1", "version_num": 1}], head="v1")
    repo = _Repo("mysql", store)
    await repo._snapshot_updated_memory(_tx(), memory_id="m1", touched=["content"], before=None)
    assert [v["version_num"] for v in store["versions"]] == [1, 2]


@pytest.mark.asyncio
async def test_history_without_a_branch_row_parents_to_the_latest_version() -> None:
    store = _store(versions=[{"id": "v7", "version_num": 7}], head=None)
    repo = _Repo("mysql", store)
    await repo._write_version_snapshot(_tx(), memory_id="m1", branch="main", change_type="update", snapshot_by=None)
    params = store["versions"][1]["params"]
    assert params[1] == 8
    assert params[5] == "v7"
    assert store["head"] == params[0]


@pytest.mark.asyncio
async def test_missing_live_row_writes_no_branch_head() -> None:
    store = _store(live=None)
    repo = _Repo("oracle", store)
    await repo._write_version_snapshot(
        _tx(), memory_id="gone", branch="main", change_type="update", snapshot_by=None, content="x"
    )
    assert store["versions"] == []
    assert store["head"] is None
    assert "branch_insert" not in store


@pytest.mark.asyncio
@pytest.mark.parametrize("initial", [None, {"id": "v1", "version_num": 1}])
async def test_mysql_edit_continues_sparse_history_in_a_current_read(initial) -> None:
    restored = {"id": "v3", "version_num": 3}
    previous = [initial] if initial else []
    store = _store(
        versions=[*previous, restored],
        head="v3",
        stale_latest=initial,
    )
    repo = _Repo("mysql", store)
    await repo._snapshot_updated_memory(
        _tx(), memory_id="m1", touched=["content"], before=dict(store["live"], content="earlier")
    )
    assert store["versions"][:-1] == [*previous, restored]
    newest = store["versions"][-1]
    assert newest["version_num"] == 4 and newest["params"][5] == "v3"
    assert store["head"] == newest["id"]
    reads = [sql for sql, _ in repo.ops.statements if sql.endswith("FOR UPDATE")]
    assert "ORDER BY version_num DESC LIMIT 1 FOR UPDATE" in reads[-2]
    assert "LEFT JOIN memory_branches" in reads[-1]
    assert len([sql for sql, _ in repo.ops.statements if "INTO memory_branches" in sql]) == 1


@pytest.mark.asyncio
async def test_mysql_first_edit_confirms_a_concurrent_baseline() -> None:
    first = {"id": "v1", "version_num": 1}
    store = _store(versions=[first], head="v1", stale_latest=None, duplicate_error=RuntimeError(1062))
    repo = _Repo("mysql", store)
    await repo._snapshot_updated_memory(
        _tx(), memory_id="m1", touched=["content"], before=dict(store["live"], content="earlier")
    )
    assert [v["version_num"] for v in store["versions"]] == [1, 2]
    assert store["versions"][-1]["params"][5] == "v1"
    assert any(sql.endswith("version_num = 1 FOR UPDATE") for sql, _ in repo.ops.statements)

    store = _store(insert_error=RuntimeError(1062))
    with pytest.raises(RuntimeError, match="1062"):
        await _Repo("mysql", store)._write_baseline_snapshot(_tx(), memory_id="m1", before=store["live"])


@pytest.mark.asyncio
async def test_mysql_rechecks_both_number_and_parent_on_a_duplicate_key() -> None:
    store = _store(versions=[{"id": "v2", "version_num": 2}], head="v2", insert_error=RuntimeError(1062))
    repo = _Repo("mysql", store)
    await repo._write_version_snapshot(
        _tx(), memory_id="m1", branch="main", change_type="update", snapshot_by=None, content="text"
    )
    assert [v["version_num"] for v in store["versions"]] == [2, 3]
    assert store["versions"][-1]["params"][5] == "v2"
    locking = [sql for sql, _ in repo.ops.statements if sql.endswith("FOR UPDATE")]
    assert len(locking) == 4 and locking[:2] == locking[2:]


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["oracle", "db2"])
async def test_other_dialects_do_not_retry_a_failed_version_insert(dialect: str) -> None:
    duplicate = RuntimeError(1062, "Duplicate entry")
    store = _store(
        versions=[{"id": "v1", "version_num": 1}, {"id": "v2", "version_num": 2}],
        head="v2",
        stale_latest={"id": "v1", "version_num": 1},
        duplicate_error=duplicate,
    )
    repo = _Repo(dialect, store)
    with pytest.raises(RuntimeError):
        await repo._write_version_snapshot(
            _tx(), memory_id="m1", branch="main", change_type="update", snapshot_by=None, content="text"
        )
    assert [v["version_num"] for v in store["versions"]] == [1, 2]


@pytest.mark.asyncio
async def test_mysql_does_not_retry_other_errors() -> None:
    store = _store(
        versions=[{"id": "v1", "version_num": 1}],
        head="v1",
        insert_error=RuntimeError(1213, "Deadlock found"),
    )
    repo = _Repo("mysql", store)
    with pytest.raises(RuntimeError, match="Deadlock"):
        await repo._write_version_snapshot(
            _tx(), memory_id="m1", branch="main", change_type="update", snapshot_by=None, content="text"
        )


def test_insert_statement_copies_the_live_row_per_dialect() -> None:
    mysql, oracle, db2 = (_insert_version_sql(d) for d in ("mysql", "oracle", "db2"))
    for sql in (mysql, oracle, db2):
        assert sql.startswith("INSERT INTO memory_versions (")
        assert "FROM memories m WHERE m.id = ?" in sql
        assert sql.count("?") == 8
        for column in VERSIONED_COLUMNS:
            assert f"m.{column}" in sql
        # The group that can read the memory is frozen on the version.
        assert sql.endswith(", m.group_id FROM memories m WHERE m.id = ?")
    # Db2 needs typed parameter markers in a select list.
    assert "CAST(? AS INTEGER)" in db2 and "CAST(? AS VARCHAR(256))" in db2
    assert "CAST(" not in mysql and "CAST(" not in oracle


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["oracle", "db2"])
async def test_first_edit_records_the_locked_image_with_unresolved_scope(dialect):
    store = _store()
    repo = _Repo(dialect, store)
    before = dict(store["live"], content=None, namespace=None, source_session="first", source_agent="old")
    store["live"].update(owner_id="alice", source_session="second", source_agent="new", group_id="team")
    await repo._snapshot_updated_memory(_tx(), memory_id="m1", touched=["content"], before=before)
    baseline, edited = store["versions"]
    assert [baseline["version_num"], edited["version_num"]] == [1, 2]
    assert edited["params"][5] == baseline["id"]
    image = dict(zip(version_snapshot._IMAGE_COLUMNS, baseline["params"][3:], strict=True))
    assert image["owner_id"] == image["namespace"] == version_snapshot.UNRESOLVED_IDENTITY
    assert image["content"] == version_snapshot.MISSING_CONTENT
    assert image["group_id"] is None
    assert (image["source_session"], image["source_agent"]) == ("first", "old")
    sql = _insert_version_sql(dialect)
    assert sql.count(version_snapshot.UNRESOLVED_IDENTITY) == 2
    assert version_snapshot.MISSING_CONTENT in sql


@pytest.mark.asyncio
async def test_pre_write_read_locks_the_row_in_each_dialect() -> None:
    suffixes = {}
    for dialect in ("mysql", "oracle", "db2"):
        repo = _Repo(dialect, _store())
        await repo._read_versioned_image(_tx(), "m1", lock=True)
        await repo._read_versioned_image(_tx(), "m1")
        locked, plain = (sql for sql, _ in repo.ops.statements)
        assert plain.endswith("WHERE id = ?")
        suffixes[dialect] = locked[len(plain) :]
    assert suffixes == {
        "mysql": " FOR UPDATE",
        "oracle": " FOR UPDATE",
        "db2": " WITH RS USE AND KEEP UPDATE LOCKS",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize(("dialect", "marker"), [("oracle", ":1"), ("db2", "?")])
async def test_statement_runner_accepts_a_handle_or_a_bare_connection(dialect, marker, wrapped) -> None:
    class _Bare(VersionSnapshotMixin):
        _version_snapshot_dialect = dialect

    cursor = SimpleNamespace(execute=AsyncMock(), close=AsyncMock(), rowcount=1)
    connection = SimpleNamespace(cursor=Mock(return_value=cursor))
    tx = SimpleNamespace(conn=connection) if wrapped else connection
    ops = _Bare()._version_snapshot_ops(tx)
    assert await ops.execute("UPDATE memory_branches SET head_version_id = ?", "v1") == 1
    cursor.execute.assert_awaited_once_with(f"UPDATE memory_branches SET head_version_id = {marker}", ("v1",))
    cursor.close.assert_awaited_once_with()


def test_trigger_less_repositories_use_the_shared_snapshot() -> None:
    from mnemos.persistence.db2 import Db2MemoryRepository
    from mnemos.persistence.mariadb import MariadbMemoryRepository
    from mnemos.persistence.mysql import MysqlMemoryRepository
    from mnemos.persistence.oracle import OracleMemoryRepository

    expected = {
        MysqlMemoryRepository: "mysql",
        MariadbMemoryRepository: "mysql",
        OracleMemoryRepository: "oracle",
        Db2MemoryRepository: "db2",
    }
    for repository, dialect in expected.items():
        assert issubclass(repository, VersionSnapshotMixin)
        assert repository._version_snapshot_dialect == dialect
        assert repository._write_version_snapshot is VersionSnapshotMixin._write_version_snapshot
        assert repository._version_snapshot_suppressed is VersionSnapshotMixin._version_snapshot_suppressed


def test_sqlite_shares_the_value_comparison() -> None:
    from mnemos.persistence import sqlite

    assert sqlite._versioned_value_changed is version_snapshot._versioned_value_changed
