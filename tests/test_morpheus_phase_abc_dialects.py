"""Per-backend dialect and inheritance guards for MORPHEUS item 11c."""

from __future__ import annotations

import inspect
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.db2 import Db2MorpheusRepository
from mnemos.persistence.mariadb import MariadbMorpheusRepository
from mnemos.persistence.mysql import MysqlMorpheusRepository
from mnemos.persistence.oracle import OracleMorpheusRepository
from mnemos.persistence.postgres import PostgresMorpheusRepository
from mnemos.persistence.schema import split_db2_statements, split_oracle_statements
from mnemos.persistence.sqlite import SqliteMorpheusRepository


_PHASE_METHODS = {
    "phase_consolidate",
    "phase_synthesise_load",
    "phase_synthesise_store",
    "phase_extract_load",
    "phase_extract_failure",
    "phase_extract_store",
}


@pytest.mark.parametrize(
    "repository",
    [
        PostgresMorpheusRepository,
        SqliteMorpheusRepository,
        MysqlMorpheusRepository,
        MariadbMorpheusRepository,
        OracleMorpheusRepository,
        Db2MorpheusRepository,
    ],
)
def test_item_11c_methods_leave_every_backend_concrete(repository):
    assert not inspect.isabstract(repository)
    assert all(callable(getattr(repository, name)) for name in _PHASE_METHODS)


def test_postgres_keeps_native_jsonb_arrays_and_conflict_upsert():
    source = "\n".join(inspect.getsource(getattr(PostgresMorpheusRepository, name)) for name in _PHASE_METHODS)
    assert "ANY($1::text[])" in source
    assert "jsonb_set" in source
    assert "to_jsonb(permission_mode)" in source
    assert "ON CONFLICT (memory_id) DO UPDATE" in source


def test_sqlite_uses_json1_expanded_params_and_conflict_upsert():
    source = "\n".join(inspect.getsource(getattr(SqliteMorpheusRepository, name)) for name in _PHASE_METHODS)
    assert "json_set" in source
    assert "json_type" in source
    assert 'join("?" for _ in member_ids)' in source
    assert "ON CONFLICT(memory_id) DO UPDATE" in source


def test_mysql_and_mariadb_share_phase_dialect_except_longtext_json_store():
    mysql_source = "\n".join(inspect.getsource(getattr(MysqlMorpheusRepository, name)) for name in _PHASE_METHODS)
    assert "JSON_CONTAINS_PATH" in mysql_source
    assert "JSON_SET" in mysql_source
    assert "ON DUPLICATE KEY UPDATE" in mysql_source
    assert "CAST(%s AS JSON)" in inspect.getsource(MysqlMorpheusRepository.phase_synthesise_store)
    assert MariadbMorpheusRepository.phase_consolidate is MysqlMorpheusRepository.phase_consolidate
    assert MariadbMorpheusRepository.phase_extract_store is MysqlMorpheusRepository.phase_extract_store
    assert "CAST(%s AS JSON)" not in inspect.getsource(MariadbMorpheusRepository.phase_synthesise_store)


class _MysqlConsolidateCursor:
    def __init__(self, connection):
        self.connection = connection
        self.rowcount = 0
        self._one = None
        self._all = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def execute(self, sql, params):
        normalized = " ".join(sql.split())
        self.rowcount = 0
        if normalized.startswith("SELECT config, cluster_min_size"):
            self._one = (
                json.dumps({"clusters": [{"member_memory_ids": ["canonical", "member"]}]}),
                2,
                None,
            )
        elif normalized.startswith("SELECT id, owner_id, namespace"):
            self.description = [(name,) for name in ("id", "owner_id", "namespace")]
            self._all = [("canonical", "alice", "alice"), ("member", "alice", "alice")]
        elif normalized.startswith("SELECT id, recall_count"):
            now = datetime.now(timezone.utc)
            self._all = [
                ("canonical", 10, now, 600, None, None, "{}"),
                ("member", 1, now, 644, None, None, "{}"),
            ]
        elif normalized.startswith("SELECT COUNT(*) FROM memories"):
            self._one = (0,)
        elif normalized.startswith("SELECT category, subcategory, permission_mode"):
            self._one = {
                "content": "member content",
                "permission_mode": self.connection.permission_mode,
                "metadata": dict(self.connection.metadata),
            }
        elif normalized.startswith(("SELECT id FROM memory_versions", "SELECT v.id FROM memory_versions")):
            self._one = {"id": "member-v1"}
        elif normalized.startswith("SELECT id, version_num FROM memory_versions"):
            self._one = {"id": "member-v1", "version_num": 1}
        elif normalized.startswith("INSERT INTO memory_versions"):
            self.connection.versions.append(params[-1])
            self.rowcount = 1
        elif normalized.startswith("UPDATE memories"):
            # Emulate MySQL's left-to-right assignment behavior. The buggy
            # query reads the column after permission_mode was assigned and
            # therefore snapshots 400; the fixed query binds locked row[3].
            new_mode = int(params[1])
            original_mode_bind = int(params[4]) if len(params) == 8 else None
            self.connection.permission_mode = new_mode
            self.connection.metadata["pre_consolidate_permission_mode"] = (
                original_mode_bind if original_mode_bind is not None else self.connection.permission_mode
            )
            self.rowcount = 1

    async def fetchone(self):
        return self._one

    async def fetchall(self):
        return self._all


class _MysqlConsolidateConnection:
    def __init__(self):
        self.permission_mode = 644
        self.metadata = {}
        self.versions = []

    def cursor(self):
        return _MysqlConsolidateCursor(self)


@pytest.mark.asyncio
async def test_mysql_consolidate_snapshots_original_permission_mode():
    conn = _MysqlConsolidateConnection()
    result = await MysqlMorpheusRepository().phase_consolidate(
        SimpleNamespace(conn=conn),
        run_id="run-1",
        consolidated_permission_mode=400,
    )

    assert result is not None
    assert result.memories_consolidated == 1
    assert conn.permission_mode == 400
    assert conn.metadata["pre_consolidate_permission_mode"] == 644
    assert conn.versions == ["member"]


@pytest.mark.asyncio
async def test_db2_consolidation_keeps_run_and_member_locks_after_cursor_close():
    from mnemos.persistence.db2 import _adapt_oracle_to_db2

    queries = []

    class Cursor:
        def execute(self, sql, params):
            translated, _ = _adapt_oracle_to_db2(sql, params)
            queries.append(translated)
            self.description = [("config",), ("cluster_min_size",), ("namespace",)]

        def fetchone(self):
            return json.dumps({"clusters": [{"member_memory_ids": ["a", "b"]}]}), 2, None

        def fetchall(self):
            if queries[-1].startswith("SELECT id, owner_id, namespace"):
                return [{"id": mid, "owner_id": "alice", "namespace": "ns"} for mid in ("a", "b")]
            return []

        def close(self):
            pass

    await Db2MorpheusRepository().phase_consolidate(
        SimpleNamespace(conn=SimpleNamespace(cursor=Cursor)), run_id="run", consolidated_permission_mode=400
    )
    reads = [sql for sql in queries if sql.startswith("SELECT")]
    assert len(reads) == 3
    assert all(sql.endswith(" WITH RS USE AND KEEP UPDATE LOCKS") for sql in reads)
    assert "CAST(? AS VARCHAR(256)) IS NULL" in reads[-1]


def test_oracle_merge_and_db2_inheritance_keep_rmw_json_fallback():
    oracle_source = "\n".join(inspect.getsource(getattr(OracleMorpheusRepository, name)) for name in _PHASE_METHODS)
    assert "MERGE INTO morpheus_extract_failures" in oracle_source
    assert "MERGE INTO morpheus_extract_run_memories" in oracle_source
    assert 'metadata["pre_consolidate_permission_mode"] = int(row["permission_mode"]' in oracle_source
    assert Db2MorpheusRepository.phase_consolidate is OracleMorpheusRepository.phase_consolidate
    assert Db2MorpheusRepository.phase_extract_store is OracleMorpheusRepository.phase_extract_store
    assert "oracledb" not in Db2MorpheusRepository._set_morpheus_clob_inputs.__code__.co_names


@pytest.mark.parametrize("dialect", ["mysql", "mariadb", "oracle", "db2"])
def test_non_postgres_phase_parity_migrations_cover_retry_state(dialect):
    root = Path(__file__).resolve().parents[1]
    migration = (
        root / "mnemos" / "db_migrations" / f"migrations_{dialect}" / "0061d_morpheus_phase_parity.sql"
    ).read_text()
    assert "morpheus_extract_failures" in migration
    assert "source_memories" in migration
    assert "triples_extracted_at" in migration


def test_oracle_and_db2_phase_migrations_split_into_complete_statements():
    root = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"
    oracle = (root / "migrations_oracle" / "0061d_morpheus_phase_parity.sql").read_text()
    db2 = (root / "migrations_db2" / "0061d_morpheus_phase_parity.sql").read_text()
    assert len(split_oracle_statements(oracle)) == 7
    assert len(split_db2_statements(db2)) == 8


class _PostgresConsolidateConnection:
    """Recording asyncpg stand-in for the Postgres consolidate path.

    Replays one two-member cluster (canonical + member) so
    ``phase_consolidate`` reaches the member UPDATE; every statement is
    recorded for shape assertions. No server needed — runs everywhere.
    """

    def __init__(self):
        self.statements: list[str] = []

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.statements.append(" ".join(sql.split()))
        if "FROM morpheus_runs" in sql:
            return {
                "config": {"clusters": [{"member_memory_ids": ["canonical", "member"]}]},
                "cluster_min_size": 2,
                "namespace": None,
            }
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.statements.append(" ".join(sql.split()))
        if "SELECT id, owner_id, namespace FROM memories" in sql:
            return [
                {"id": "canonical", "owner_id": "alice", "namespace": "shared"},
                {"id": "member", "owner_id": "alice", "namespace": "shared"},
            ]
        if "SELECT id, recall_count" in sql:
            return [
                {
                    "id": "canonical",
                    "recall_count": 10,
                    "created": datetime.now(timezone.utc),
                    "permission_mode": 644,
                    "consolidated_into": None,
                    "morpheus_run_id": None,
                    "metadata": "{}",
                    "snapshot_changed": True,
                },
                {
                    "id": "member",
                    "recall_count": 1,
                    "created": datetime.now(timezone.utc),
                    "permission_mode": 644,
                    "consolidated_into": None,
                    "morpheus_run_id": None,
                    "metadata": "{}",
                    "snapshot_changed": True,
                },
            ]
        if "SELECT COUNT(*)" in sql:
            return [{"count": 1}]
        return []

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.statements.append(" ".join(sql.split()))
        return 0

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append(" ".join(sql.split()))
        return "UPDATE 1"


@pytest.mark.asyncio
async def test_postgres_consolidate_update_carries_the_replica_fence():
    """The Postgres consolidate UPDATE must interpolate its fence clause.

    The member UPDATE is an f-string over ``{fence_clause}`` — a missing
    ``f`` prefix ships the literal text to Postgres, which rejects it with
    ``syntax error at or near "{"``. The fake replays the cluster shape so
    the UPDATE runs; the assertion pins the interpolated predicate, not the
    literal braces.
    """
    from mnemos.persistence.postgres import PostgresTransaction, _postgres_tx  # noqa: F401 — shape guard below

    assert _postgres_tx.__name__ == "_postgres_tx"
    conn = _PostgresConsolidateConnection()
    repo = PostgresMorpheusRepository()
    # A real transaction wrapper around the recording connection: the
    # repository unwraps ``.conn`` through ``_postgres_tx``, and the
    # isolation helper reads the wrapper's type name for the dialect.
    result = await repo.phase_consolidate(
        PostgresTransaction(conn, None),
        run_id="run-1",
        consolidated_permission_mode=400,
    )
    assert result is not None
    assert result.memories_consolidated == 1
    updates = [s for s in conn.statements if s.startswith("UPDATE memories")]
    assert len(updates) == 1
    snapshot = next(s for s in conn.statements if s.startswith("WITH snapshot_settings"))
    assert conn.statements.index(snapshot) < conn.statements.index(updates[0])
    # The defect was the literal text ``{fence_clause}`` reaching Postgres;
    # the remaining braces are SQL string literals (``'{}'::jsonb`` and the
    # jsonb path key), which are supposed to be there.
    assert "{fence_clause}" not in updates[0]
    assert "federation_source IS NULL" in updates[0]
