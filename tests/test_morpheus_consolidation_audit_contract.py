"""Per-memory consolidation audit contract across every shipped engine.

The consolidation phase (item 11c) rewrites ``permission_mode`` and stamps
``metadata.pre_consolidate_permission_mode`` on every non-canonical cluster
member. When ``MNEMOS_AUDIT_CHAIN`` is on, the runner must write ONE audit
``update`` entry per changed memory, inside the same transaction, so a chain
failure rolls the consolidation back with it. That contract only holds when
each engine's ``phase_consolidate`` actually returns the changed memories in
``MorpheusConsolidationResult.changed_memories`` — an engine that returns an
empty tuple writes no audit entries even though it consolidated memories.

These tests pin the contract on two levels:

* a SQLite end-to-end arm (the reference implementation, always runs) drives
  the real runner and counts the audit rows written, with the chain on and
  off;
* fake-driver arms for the MySQL family, Oracle and Db2 replay the exact
  statements each engine issues and assert the changed memories come back
  populated — no live server required.

The live-server arms live in
``tests/persistence/test_morpheus_consolidation_audit_contract.py`` and run
only when the engine's DSN env var is set.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.base import MorpheusConsolidationMemory


def _flat(sql: str) -> str:
    return " ".join(sql.split())


# ── SQLite end-to-end arm (reference implementation, always runs) ───────────


async def _seed_sqlite_memory(backend, tx, memory_id: str, *, owner_id: str) -> None:
    await backend.memories.insert_memory(
        tx,
        memory_id=memory_id,
        content=f"content for {memory_id}",
        category="facts",
        subcategory=None,
        metadata_json="{}",
        quality_rating=50,
        owner_id=owner_id,
        namespace="shared",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content=None,
        created=datetime.now(timezone.utc),
        updated=datetime.now(timezone.utc),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("chain", ["on", "off"])
async def test_sqlite_consolidation_writes_one_audit_entry_per_changed_memory(tmp_path, monkeypatch, chain):
    """SQLite: consolidation writes exactly one audit entry per changed memory."""
    import mnemos.core.config as config
    import mnemos.core.lifecycle as lc
    from mnemos.audit.lineage import verify_memory_lineage
    from mnemos.domain.morpheus import runner
    from mnemos.persistence import SqliteBackend
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.setenv("MNEMOS_AUDIT_CHAIN", chain)
    monkeypatch.setenv("MNEMOS_SESSION_SECRET", "contract-test-session-secret")
    monkeypatch.setattr(config, "_settings", None)

    backend = SqliteBackend(
        tmp_path / "consolidation_audit.db",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=3)),
    )
    await backend.open()
    monkeypatch.setattr(lc, "_persistence_backend", backend)
    try:
        # One cluster of 3 per owner; min_size 3 keeps each owner partition
        # whole, so every non-canonical member is consolidated.
        ids = []
        for owner in ("alice", "bob"):
            for index in range(3):
                mid = f"{owner}-{index}"
                ids.append(mid)
                async with backend.transactional() as tx:
                    await _seed_sqlite_memory(backend, tx, mid, owner_id=owner)
        async with backend.transactional() as tx:
            run_id = await backend.morpheus.begin_run(
                tx,
                triggered_by="api",
                window_hours=24,
                cluster_min_size=3,
                config={"clusters": [{"cluster_id": 0, "member_memory_ids": ids}]},
                namespace=None,
            )
        consolidated = await runner.phase_consolidate(None, run_id)
        # 2 clusters x 2 non-canonical members each.
        assert consolidated == 4
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            rows = await ops.fetchall("SELECT op, writer_id FROM memory_audit_chain ORDER BY signed_at")
        if chain == "on":
            assert len(rows) == 4
            assert {row["op"] for row in rows} == {"update"}
            assert {row["writer_id"] for row in rows} == {"morpheus_runner"}
            root = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
            async with backend.transactional() as tx:
                ops = _Ops(tx, transaction_dialect(tx))
                changed = await ops.fetchall("SELECT id FROM memories WHERE consolidated_into IS NOT NULL")
                assert len(changed) == 4
                for row in changed:
                    report = await verify_memory_lineage(backend, tx, memory_id=row["id"], visibility=root)
                    assert report["current_state"]["status"] == "matches_head"
        else:
            assert rows == []
    finally:
        await backend.close()


# ── shared row model ────────────────────────────────────────────────────────


class _FakeRow:
    """A ``memories`` row as the consolidation path reads it back."""

    def __init__(self, *, id, owner_id, namespace, recall_count=0, permission_mode=600):
        self.id = id
        self.owner_id = owner_id
        self.namespace = namespace
        self.recall_count = recall_count
        self.permission_mode = permission_mode
        self.consolidated_into = None
        self.morpheus_run_id = None
        self.deleted_at = None
        self.archived_at = None
        self.content = f"content for {id}"
        self.category = "facts"
        self.subcategory = None
        self.metadata = None


def _partition_query_ids(sql: str, params: Any) -> list[str]:
    """Member ids from the isolation layer's owner-partition SELECT."""
    flat = _flat(sql)
    if "SELECT ID, OWNER_ID, NAMESPACE FROM MEMORIES" not in flat.upper():
        return []
    if isinstance(params, dict):
        # Oracle/Db2 named binds: the isolation layer expands ``?`` to
        # ``:name`` and passes a dict. Take every value that is a member id.
        return [str(v) for v in params.values()]
    return [str(p) for p in params]


# ── MySQL-family fake arm ───────────────────────────────────────────────────


class FakeMysqlConsolidationStore:
    """Replays the statements ``MysqlMorpheusRepository.phase_consolidate`` issues.

    Only the consolidation statements are modelled; everything else records
    and answers empty. The recorded ``executed`` list is what the dialect
    assertions read.
    """

    def __init__(self) -> None:
        self.runs: dict[str, dict[str, Any]] = {}
        self.memories: dict[str, _FakeRow] = {}
        self.executed: list[tuple[str, tuple]] = []
        self.pending_sql = ""
        self.pending_params: tuple = ()
        self._fetch_result: Any = ()
        self.conn = _FakeMysqlConn(self)

    def seed_run(self, run_id: str, *, member_ids: list[str], min_size: int, namespace=None) -> None:
        self.runs[run_id] = {
            "config": {"clusters": [{"cluster_id": 0, "member_memory_ids": member_ids}]},
            "cluster_min_size": min_size,
            "namespace": namespace,
        }

    def seed_memory(self, row: _FakeRow) -> None:
        self.memories[row.id] = row


class _FakeMysqlConn:
    def __init__(self, store: FakeMysqlConsolidationStore) -> None:
        self._store = store

    def cursor(self) -> "_FakeMysqlCursor":
        return _FakeMysqlCursor(self._store)


def _mysql_member_ids(sql: str, params: tuple) -> list[str]:
    """Member ids from a MySQL ``IN (%s,%s,...)`` statement."""
    flat = _flat(sql)
    upper = flat.upper()
    # Extract the IN clause specifically, not the entire WHERE clause.
    in_idx = upper.find("IN (")
    if in_idx == -1:
        return []
    # Find the matching closing paren.
    depth = 1
    end = in_idx + 4
    for i in range(in_idx + 4, len(upper)):
        if upper[i] == "(":
            depth += 1
        elif upper[i] == ")":
            depth -= 1
            if depth == 0:
                end = i
                break
    in_list = upper[in_idx + 4 : end]
    count = in_list.count("%S")
    return [str(p) for p in params[:count]]


class _FakeMysqlCursor:
    def __init__(self, store: FakeMysqlConsolidationStore) -> None:
        self._store = store
        self._rowcount = 0
        self.description = ()

    async def __aenter__(self) -> "_FakeMysqlCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def execute(self, sql: str, params: Any = ()) -> int:
        store = self._store
        store.executed.append((_flat(sql), tuple(params or ())))
        store.pending_sql = sql
        store.pending_params = tuple(params or ())
        flat = _flat(sql)
        upper = flat.upper()
        self._fetch_result = None
        self.description = ()
        self._rowcount = 0
        if upper.startswith("SELECT CONFIG, CLUSTER_MIN_SIZE, NAMESPACE FROM MORPHEUS_RUNS"):
            run = store.runs.get(params[0])
            self._fetch_result = (json.dumps(run["config"]), run["cluster_min_size"], run["namespace"]) if run else None
        elif "SELECT ID, OWNER_ID, NAMESPACE FROM MEMORIES" in upper:
            # The isolation layer's owner-partition read (positional %s binds).
            member_ids = _mysql_member_ids(flat, params)
            self._fetch_result = [
                (row.id, row.owner_id, row.namespace) for row in store.memories.values() if row.id in member_ids
            ]
            self.description = (("id",), ("owner_id",), ("namespace",))
        elif upper.startswith("SELECT ID, RECALL_COUNT, CREATED, PERMISSION_MODE,"):
            member_ids = _mysql_member_ids(flat, params)
            self._fetch_result = [
                (
                    row.id,
                    row.recall_count,
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                    row.permission_mode,
                    row.consolidated_into,
                    row.morpheus_run_id,
                    row.metadata,
                    row.content,
                    row.category,
                    row.subcategory,
                )
                for row in store.memories.values()
                if row.id in member_ids
            ]
        elif upper.startswith("SELECT COUNT(*) FROM MEMORIES"):
            # Already-consolidated prior count: the fake starts every row
            # unconsolidated, so the count is zero.
            self._fetch_result = (0,)
        elif upper.startswith("SELECT CATEGORY, SUBCATEGORY, PERMISSION_MODE,"):
            columns = flat.removeprefix("SELECT ").partition(" FROM memories ")[0].split(", ")
            row = store.memories[params[0]]
            self._fetch_result = {column: getattr(row, column, None) for column in columns}
        elif upper.startswith("SELECT ID FROM MEMORY_VERSIONS"):
            self._fetch_result = (f"{params[0]}-initial",)
            self.description = (("id",),)
        elif upper.startswith("SELECT ID, VERSION_NUM FROM MEMORY_VERSIONS"):
            self._fetch_result = (f"{params[0]}-initial", 1)
            self.description = (("id",), ("version_num",))
        elif upper.startswith("SELECT V.ID FROM MEMORY_VERSIONS"):
            self._fetch_result = (f"{params[1]}-initial",)
            self.description = (("id",),)
        elif upper.startswith("INSERT INTO MEMORY_VERSIONS"):
            self._rowcount = 1
        elif upper.startswith("INSERT INTO MEMORY_BRANCHES"):
            self._rowcount = 1
        elif upper.startswith("UPDATE MEMORIES"):
            # (canonical, permission_mode, run_id, audit_path, old_mode,
            #  member_id, namespace, namespace)
            member_id = params[5]
            canonical = params[0]
            run_id = params[2]
            row = store.memories.get(member_id)
            if row is not None and row.consolidated_into is None and row.morpheus_run_id is None:
                row.consolidated_into = canonical
                row.morpheus_run_id = run_id
                row.permission_mode = params[1]
                row.metadata = json.dumps({"pre_consolidate_permission_mode": params[4]})
                self._rowcount = 1
            else:
                self._rowcount = 0
        elif upper.startswith("SELECT ID, CONTENT, CATEGORY, SUBCATEGORY, METADATA"):
            changed_ids = [str(p) for p in params]
            self._fetch_result = [
                (row.id, row.content, row.category, row.subcategory, row.metadata)
                for row in store.memories.values()
                if row.id in changed_ids
            ]
        return self._rowcount

    async def fetchone(self) -> Any:
        return self._fetch_result

    async def fetchall(self) -> Any:
        result = self._fetch_result
        return result if isinstance(result, list) else []

    @property
    def rowcount(self) -> int:
        return self._rowcount


class FakeMysqlConsolidationTransaction:
    def __init__(self, store: FakeMysqlConsolidationStore) -> None:
        self.store = store
        self.conn = store.conn

    @property
    def closed(self) -> bool:
        return False


def _mysql_repo():
    from mnemos.persistence.mysql import MysqlMorpheusRepository

    return MysqlMorpheusRepository()


@pytest.mark.asyncio
async def test_mysql_consolidation_returns_changed_memories() -> None:
    """The MySQL repository populates ``changed_memories`` (not an empty tuple)."""
    store = FakeMysqlConsolidationStore()
    member_ids = ["a-0", "a-1", "a-2", "b-0", "b-1", "b-2"]
    store.seed_run("run-1", member_ids=member_ids, min_size=3)
    for owner in ("a", "b"):
        for index in range(3):
            store.seed_memory(_FakeRow(id=f"{owner}-{index}", owner_id=owner, namespace="shared"))
    repo = _mysql_repo()
    tx = FakeMysqlConsolidationTransaction(store)
    result = await repo.phase_consolidate(tx, run_id="run-1", consolidated_permission_mode=400)
    assert result is not None
    assert result.memories_consolidated == 4
    assert result.clusters_consolidated == 2
    changed_ids = {mem.id for mem in result.changed_memories}
    # The canonical (highest recall_count, then earliest created, then id)
    # of each owner partition is never consolidated; the other two are.
    assert changed_ids == {"a-1", "a-2", "b-1", "b-2"}
    snapshots = {
        (params[-1], params[1], params[5])
        for sql, params in store.executed
        if sql.lower().startswith("insert into memory_versions")
    }
    assert snapshots == {(mid, 2, f"{mid}-initial") for mid in changed_ids}
    branch_heads = {
        params[0]: params[2] for sql, params in store.executed if sql.startswith("INSERT INTO memory_branches")
    }
    assert branch_heads == {
        params[-1]: params[0] for sql, params in store.executed if sql.startswith("INSERT INTO memory_versions")
    }
    for mem in result.changed_memories:
        assert isinstance(mem, MorpheusConsolidationMemory)
        assert mem.content.startswith("content for ")
        assert mem.category == "facts"


@pytest.mark.asyncio
async def test_mariadb_inherits_the_consolidation_contract() -> None:
    """MariaDB inherits MySQL's ``phase_consolidate`` unchanged."""
    from mnemos.persistence.mariadb import MariadbMorpheusRepository
    from mnemos.persistence.mysql import MysqlMorpheusRepository

    assert MariadbMorpheusRepository.phase_consolidate is MysqlMorpheusRepository.phase_consolidate


@pytest.mark.asyncio
async def test_mysql_consolidation_sql_is_mysql_dialect() -> None:
    """The changed-memory read uses ``%s`` positional binds, MySQL JSON fns."""
    store = FakeMysqlConsolidationStore()
    store.seed_run("run-1", member_ids=["a-0", "a-1", "a-2"], min_size=3)
    for index in range(3):
        store.seed_memory(_FakeRow(id=f"a-{index}", owner_id="a", namespace="shared"))
    repo = _mysql_repo()
    tx = FakeMysqlConsolidationTransaction(store)
    await repo.phase_consolidate(tx, run_id="run-1", consolidated_permission_mode=400)
    # The post-change read selects exactly id, content, category, subcategory,
    # metadata — distinct from the locked member read, which also carries
    # recall_count/consolidated_into/morpheus_run_id.
    changed_reads = [
        sql
        for sql, _ in store.executed
        if sql.lower().startswith("select id, content, category, subcategory, metadata")
    ]
    assert changed_reads, "no changed-memory read recorded"
    for sql in changed_reads:
        # MySQL-family: positional %s binds only, no :name or $N placeholders.
        assert ":%" not in sql and "$" not in sql
        assert "from memories" in sql.lower()


# ── Oracle / Db2 fake arm ───────────────────────────────────────────────────


def _oracle_named_ids(sql: str, params: Any) -> list[str]:
    """Member ids from an Oracle ``IN (:member0,:member1,...)`` statement.

    The isolation layer's owner-partition read reaches the cursor through
    ``_Ops``, which rewrites ``?`` to ``:name`` but passes a positional
    tuple; the repository's own reads use ``_in_placeholders`` and pass a
    dict. Handle both shapes. Bind names are read from the original SQL
    (not the uppercased copy) so they match a dict's lowercase keys.
    """
    flat = _flat(sql)
    # Locate the IN-list in the ORIGINAL sql so bind names keep their case.
    orig_where = flat.split("WHERE", 1)[1] if "WHERE" in flat else flat
    orig_in_list = orig_where.split("IN (", 1)[1] if "IN (" in orig_where else ""
    # Stop at the closing paren of the IN-list.
    depth = 0
    end = 0
    for i, ch in enumerate(orig_in_list):
        if ch == "(":
            depth += 1
        elif ch == ")":
            if depth == 0:
                end = i
                break
            depth -= 1
    else:
        end = len(orig_in_list)
    names = re.findall(r":(\w+)", orig_in_list[:end])
    if isinstance(params, dict):
        return [str(params[name]) for name in names if name in params]
    # Positional tuple (the _Ops path): the binds are :0, :1, ... in order,
    # so the tuple maps positionally onto the IN-list.
    return [str(p) for p in params]


class _ScriptedOracleCursor:
    """Records statements, replays queued rows, answers dict-or-tuple binds."""

    def __init__(self, store) -> None:
        self._store = store
        self.rowcount = -1
        self.closed = False
        self.description = ()
        self._rows: list = []

    async def execute(self, sql: str, params: Any = None) -> None:
        store = self._store
        store.executed.append((_flat(sql), params))
        store.pending_sql = sql
        store.pending_params = params
        flat = _flat(sql)
        upper = flat.upper()
        self._rows = []
        self.description = ()
        self.rowcount = -1
        if upper.startswith("SELECT CONFIG, CLUSTER_MIN_SIZE, NAMESPACE FROM MORPHEUS_RUNS"):
            run_id = params["id"] if isinstance(params, dict) else params[0]
            run = store.runs.get(run_id)
            if run:
                self._rows = [(json.dumps(run["config"]), run["cluster_min_size"], run["namespace"])]
            self.description = (("CONFIG",), ("CLUSTER_MIN_SIZE",), ("NAMESPACE",))
        elif "SELECT ID, OWNER_ID, NAMESPACE FROM MEMORIES" in upper:
            # The isolation layer's owner-partition read (named binds on
            # Oracle/Db2 after the ``?`` -> ``:name`` rewrite).
            member_ids = _oracle_named_ids(flat, params)
            self._rows = [
                (row.id, row.owner_id, row.namespace) for row in store.memories.values() if row.id in member_ids
            ]
            self.description = (("ID",), ("OWNER_ID",), ("NAMESPACE",))
        elif upper.startswith(
            "SELECT ID, RECALL_COUNT, CREATED, PERMISSION_MODE, METADATA, CONTENT, CATEGORY, SUBCATEGORY"
        ):
            member_ids = _oracle_named_ids(flat, params)
            namespace = params.get("ns") if isinstance(params, dict) else None
            self._rows = [
                (
                    row.id,
                    row.recall_count,
                    datetime(2026, 1, 1, tzinfo=timezone.utc),
                    row.permission_mode,
                    row.metadata,
                    row.content,
                    row.category,
                    row.subcategory,
                )
                for row in store.memories.values()
                if row.id in member_ids and (namespace is None or row.namespace == namespace)
            ]
            self.description = tuple(
                (name,)
                for name in (
                    "ID",
                    "RECALL_COUNT",
                    "CREATED",
                    "PERMISSION_MODE",
                    "METADATA",
                    "CONTENT",
                    "CATEGORY",
                    "SUBCATEGORY",
                )
            )
        elif "SELECT METADATA FROM MEMORIES" in upper:
            # Already-consolidated prior read: the fake starts unconsolidated.
            self.description = (("METADATA",),)
        elif upper.startswith("SELECT CONTENT FROM MEMORIES"):
            self._rows = [(store.memories[params[0]].content,)]
            self.description = (("CONTENT",),)
        elif upper.startswith("INSERT INTO MEMORY_VERSIONS"):
            self.rowcount = 1
        elif upper.startswith("UPDATE MEMORIES"):
            member_id = params["id"]
            row = store.memories.get(member_id)
            if row is not None and row.consolidated_into is None and row.morpheus_run_id is None:
                row.consolidated_into = params["canonical"]
                row.morpheus_run_id = params["run_id"]
                self.rowcount = 1
            else:
                self.rowcount = 0
        elif "SELECT ID, CONTENT, CATEGORY, SUBCATEGORY, METADATA FROM MEMORIES" in upper:
            changed_ids = _oracle_named_ids(flat, params)
            self._rows = [
                (row.id, row.content, row.category, row.subcategory, row.metadata)
                for row in store.memories.values()
                if row.id in changed_ids
            ]
            self.description = (("ID",), ("CONTENT",), ("CATEGORY",), ("SUBCATEGORY",), ("METADATA",))

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> Any:
        return list(self._rows)

    def setinputsizes(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def close(self) -> None:
        self.closed = True


class FakeOracleConsolidationStore:
    def __init__(self) -> None:
        self.runs: dict[str, dict[str, Any]] = {}
        self.memories: dict[str, _FakeRow] = {}
        self.executed: list[tuple[str, Any]] = []
        self.pending_sql = ""
        self.pending_params = None
        self.conn = _FakeOracleConn(self)

    def seed_run(self, run_id: str, *, member_ids: list[str], min_size: int, namespace=None) -> None:
        self.runs[run_id] = {
            "config": {"clusters": [{"cluster_id": 0, "member_memory_ids": member_ids}]},
            "cluster_min_size": min_size,
            "namespace": namespace,
        }

    def seed_memory(self, row: _FakeRow) -> None:
        self.memories[row.id] = row


class _FakeOracleConn:
    def __init__(self, store: FakeOracleConsolidationStore) -> None:
        self._store = store

    def cursor(self) -> _ScriptedOracleCursor:
        return _ScriptedOracleCursor(self._store)


class FakeOracleTransaction:
    def __init__(self, store: FakeOracleConsolidationStore) -> None:
        self.store = store
        self.conn = store.conn


@pytest.fixture
def mock_oracledb(monkeypatch):
    """Mock the oracledb module so the fake cursor tests run without the driver."""
    import sys
    import types

    if "oracledb" not in sys.modules:
        mock_mod = types.ModuleType("oracledb")
        mock_mod.DB_TYPE_CLOB = 1  # Dummy value for CLOB type
        monkeypatch.setitem(sys.modules, "oracledb", mock_mod)
    return True


@pytest.mark.asyncio
async def test_oracle_consolidation_returns_changed_memories(mock_oracledb) -> None:
    """The Oracle repository populates ``changed_memories`` (not an empty tuple)."""
    from mnemos.persistence.oracle import OracleMorpheusRepository

    store = FakeOracleConsolidationStore()
    member_ids = ["a-0", "a-1", "a-2", "b-0", "b-1", "b-2"]
    store.seed_run("run-1", member_ids=member_ids, min_size=3)
    for owner in ("a", "b"):
        for index in range(3):
            store.seed_memory(_FakeRow(id=f"{owner}-{index}", owner_id=owner, namespace="shared"))
    repo = OracleMorpheusRepository()
    tx = FakeOracleTransaction(store)
    result = await repo.phase_consolidate(tx, run_id="run-1", consolidated_permission_mode=400)
    assert result is not None
    assert result.memories_consolidated == 4
    assert result.clusters_consolidated == 2
    changed_ids = {mem.id for mem in result.changed_memories}
    assert changed_ids == {"a-1", "a-2", "b-1", "b-2"}
    for mem in result.changed_memories:
        assert isinstance(mem, MorpheusConsolidationMemory)
        assert mem.content.startswith("content for ")


@pytest.mark.asyncio
async def test_oracle_consolidation_sql_uses_named_binds(mock_oracledb) -> None:
    """Oracle uses ``:name`` binds; the changed-memory read expands them."""
    from mnemos.persistence.oracle import OracleMorpheusRepository

    store = FakeOracleConsolidationStore()
    store.seed_run("run-1", member_ids=["a-0", "a-1", "a-2"], min_size=3)
    for index in range(3):
        store.seed_memory(_FakeRow(id=f"a-{index}", owner_id="a", namespace="shared"))
    repo = OracleMorpheusRepository()
    tx = FakeOracleTransaction(store)
    await repo.phase_consolidate(tx, run_id="run-1", consolidated_permission_mode=400)
    changed_reads = [
        sql
        for sql, _ in store.executed
        if sql.lower().startswith("select id, content, category, subcategory, metadata")
    ]
    assert changed_reads, "no changed-memory read recorded"
    for sql in changed_reads:
        assert ":changed" in sql, "changed-memory read must expand named binds"
        assert "%s" not in sql and "$" not in sql


@pytest.mark.asyncio
async def test_db2_inherits_the_oracle_consolidation_contract() -> None:
    """Db2 inherits Oracle's ``phase_consolidate`` through the compat mixin."""
    from mnemos.persistence.db2 import Db2MorpheusRepository
    from mnemos.persistence.oracle import OracleMorpheusRepository

    assert Db2MorpheusRepository.phase_consolidate is OracleMorpheusRepository.phase_consolidate


@pytest.mark.asyncio
async def test_db2_consolidation_returns_changed_memories(mock_oracledb) -> None:
    """The Db2 repository (via Oracle inheritance) populates changed_memories."""
    from mnemos.persistence.db2 import Db2MorpheusRepository

    store = FakeOracleConsolidationStore()
    member_ids = ["a-0", "a-1", "a-2"]
    store.seed_run("run-1", member_ids=member_ids, min_size=3)
    for index in range(3):
        store.seed_memory(_FakeRow(id=f"a-{index}", owner_id="a", namespace="shared"))
    repo = Db2MorpheusRepository()
    tx = FakeOracleTransaction(store)
    result = await repo.phase_consolidate(tx, run_id="run-1", consolidated_permission_mode=400)
    assert result is not None
    assert result.memories_consolidated == 2
    assert {mem.id for mem in result.changed_memories} == {"a-1", "a-2"}
