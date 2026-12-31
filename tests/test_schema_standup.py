from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.schema import (
    _is_benign_db2_error,
    _is_benign_oracle_error,
    _is_benign_postgres_error,
    db2_migration_paths,
    ensure_postgres_schema,
    oracle_migration_paths,
    postgres_migration_paths,
    render_migration_sql,
)
from mnemos.persistence.postgres import PostgresBackend


class _FakeSqlstateError(Exception):
    def __init__(self, message: str, sqlstate: str = "") -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _Acquire:
    def __init__(self, conn: "_FakePgConn") -> None:
        self._conn = conn

    async def __aenter__(self) -> "_FakePgConn":
        return self._conn

    async def __aexit__(self, *_exc: object) -> None:
        return None


class _FakePgPool:
    def __init__(self, conn: "_FakePgConn") -> None:
        self._conn = conn

    def acquire(self) -> _Acquire:
        return _Acquire(self._conn)


class _FakePgConn:
    def __init__(self, *, current_type: str = "vector(1024)", index_method: str | None = "hnsw") -> None:
        self.current_type = current_type
        self.index_method = index_method
        self.statements: list[str] = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, statement: str, *_args: Any) -> str:
        # *_args: fix/concurrent-migration-race's pg_advisory_lock /
        # pg_advisory_unlock calls pass a parameter
        # (`conn.execute("SELECT pg_advisory_unlock($1)", key)`); every
        # prior caller in this fake's exercised paths only ever ran
        # param-less DDL, so the single-argument signature was never
        # wrong until this new call site.
        self.statements.append(statement)
        return "OK"

    async def fetchval(self, query: str, *_args: Any) -> Any:
        if "format_type(atttypid, atttypmod)" in query:
            return self.current_type
        if "COUNT(*) FROM memories WHERE embedding IS NOT NULL" in query:
            return 0
        if "idx_memories_embedding" in query and "am.amname" in query:
            return self.index_method
        if "pg_try_advisory_lock" in query:
            # A fake single-connection pool has no real contention, so
            # the schema-migration advisory lock (fix/concurrent-
            # migration-race) must acquire immediately. Returning the
            # default `None` here (falsy) made
            # `_pg_advisory_session_lock_polling` treat every poll as
            # "still locked" and spin for up to its 600s max_wait —
            # every test in this file that reaches `ensure_postgres_
            # schema`/`ensure_postgres_oauth_schema` hung instead of
            # failing fast, caught 2026-09-15 by running the suite
            # against real Postgres and noticing the run never finished.
            return True
        return None


def _settings(dim: int) -> SimpleNamespace:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=dim))


@pytest.mark.asyncio
async def test_postgres_standup_substitutes_embedding_dim_and_hnsw() -> None:
    conn = _FakePgConn(current_type="vector(1024)", index_method="hnsw")

    await ensure_postgres_schema(_FakePgPool(conn), _settings(1024))

    applied = "\n".join(conn.statements)
    assert "embedding vector(1024)" in applied
    assert "USING hnsw (embedding vector_cosine_ops)" in applied
    assert "ivfflat" not in applied.lower()


@pytest.mark.asyncio
async def test_postgres_backend_open_provisions_oauth_tables_on_fresh_schema() -> None:
    """Exercise the real backend lifecycle, not only the path-list helper."""
    conn = _FakePgConn(current_type="vector(1024)", index_method="hnsw")
    backend = PostgresBackend(_FakePgPool(conn), _settings(1024))

    await backend.open()

    applied = "\n".join(conn.statements)
    for table in (
        "oauth_mcp_clients",
        "oauth_mcp_authorization_codes",
        "oauth_mcp_tokens",
        "oauth_mcp_signing_keys",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in applied
    assert conn.statements[-1] == "SELECT 1"


@pytest.mark.asyncio
async def test_postgres_backend_open_provisions_morpheus_failure_triage_table() -> None:
    conn = _FakePgConn(current_type="vector(1024)", index_method="hnsw")
    backend = PostgresBackend(_FakePgPool(conn), _settings(1024))

    await backend.open()

    applied = "\n".join(conn.statements)
    assert "CREATE TABLE IF NOT EXISTS morpheus_extract_failures" in applied
    assert "CHECK (status IN ('retryable', 'dead_letter'))" in applied


@pytest.mark.asyncio
async def test_postgres_standup_repairs_empty_wrong_dim_column_and_index() -> None:
    conn = _FakePgConn(current_type="vector(768)", index_method="ivfflat")

    await ensure_postgres_schema(_FakePgPool(conn), _settings(1024))

    applied = "\n".join(conn.statements)
    assert "ALTER TABLE memories ALTER COLUMN embedding TYPE vector(1024) USING NULL" in applied
    assert "DROP INDEX IF EXISTS idx_memories_embedding" in applied
    assert "ON memories USING hnsw (embedding vector_cosine_ops)" in applied


def _manifest_entries():
    from mnemos.db_migrations import postgres_bootstrap_paths

    return postgres_bootstrap_paths()


def test_postgres_standup_migration_order_includes_full_numbered_surface() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    manifest_paths = _manifest_entries()
    runtime_paths = postgres_migration_paths()
    manifest_resolves = [path.resolve() for path in manifest_paths]
    runtime_resolves = [path.resolve() for path in runtime_paths]

    assert len(manifest_resolves) == len(set(manifest_resolves))
    assert len(runtime_resolves) == len(set(runtime_resolves))
    assert set(manifest_resolves) <= set(runtime_resolves)
    assert [path for path in runtime_resolves if path in set(manifest_resolves)] == manifest_resolves
    runtime_relative = {path.relative_to(repo_root).as_posix() for path in runtime_paths}
    assert "mnemos/db_migrations/migrations.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0021_hive_agents.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0032_usage_ledger.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0029_memory_audit_chain.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0030_memory_audit_roots.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0031_memory_category_decay.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0040_memory_compression_queue_parity.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0044_model_registry_pricing.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations/0046_graeae_soft_delete_ownership.sql" in runtime_relative
    assert "mnemos/db_migrations/migrations_v5_4_0_mcp_oauth.sql" in runtime_relative


def test_oracle_and_db2_standup_use_full_migration_sets_and_dim_templates() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    oracle_paths = oracle_migration_paths()
    db2_paths = db2_migration_paths()

    assert len(oracle_paths) > 1
    assert len(db2_paths) > 1
    assert (repo_root / "mnemos/db_migrations/migrations_oracle/0046_graeae_soft_delete_ownership.sql") in oracle_paths
    assert (repo_root / "mnemos/db_migrations/migrations_db2/0046_graeae_soft_delete_ownership.sql") in db2_paths
    oracle_lifecycle = repo_root / "mnemos/db_migrations/migrations_oracle/0051_lifecycle_schema_parity.sql"
    db2_lifecycle = repo_root / "mnemos/db_migrations/migrations_db2/0051_lifecycle_schema_parity.sql"
    assert oracle_lifecycle in oracle_paths
    assert db2_lifecycle in db2_paths

    for path in (oracle_lifecycle, db2_lifecycle):
        lifecycle_sql = path.read_text().lower()
        assert "memory_branches" in lifecycle_sql and "deleted_at" in lifecycle_sql
        assert "session_memory_injections" in lifecycle_sql
        assert "entities" in lifecycle_sql and "owner_id" in lifecycle_sql and "namespace" in lifecycle_sql
        assert "memory_archive" in lifecycle_sql and "varchar" in lifecycle_sql and "100" in lifecycle_sql

    oracle_sql = render_migration_sql(
        repo_root / "mnemos/db_migrations/migrations_oracle/0001_core_schema.sql",
        backend="oracle",
        embedding_dim=1024,
    )
    db2_sql = render_migration_sql(
        repo_root / "mnemos/db_migrations/migrations_db2/0001_core_schema.sql",
        backend="db2",
        embedding_dim=1024,
    )

    assert "VECTOR(1024, FLOAT32)" in oracle_sql
    assert "VECTOR(*, FLOAT32)" not in oracle_sql
    assert "VECTOR(1024, FLOAT32)" in db2_sql
    assert "{{embedding_dim}}" not in db2_sql


def test_db2_unique_violation_on_seed_insert_replay_is_benign() -> None:
    # Regression (found 2026-07-11): a static seed-data INSERT (e.g.
    # 0033_subscription_plans) is replayed on every startup with no separate
    # migration-tracking table. A duplicate-key hit on replay means "this
    # exact row was already inserted by a prior run" -- benign, not a real
    # conflict. Without this, a Db2-backed host crash-loops forever after any
    # restart following a partial-then-recovered prior migration run.
    exc = Exception(
        "ibm_db_dbi::IntegrityError: Statement Execute Failed: "
        "[IBM][CLI Driver][DB2/LINUXX8664] SQL0803N One or more values in "
        "the INSERT statement... SQLSTATE=23505 SQLCODE=-803"
    )
    assert _is_benign_db2_error("INSERT INTO subscription_plans (...) VALUES (...)", exc)


def test_db2_genuine_duplicate_object_error_still_benign() -> None:
    # Existing coverage: DDL replay (CREATE TABLE on an already-provisioned
    # table) must remain benign -- this fix must not regress it.
    exc = Exception("SQLCODE=-601 SQLSTATE=42710 table already exists")
    assert _is_benign_db2_error("CREATE TABLE subscription_plans (...)", exc)


@pytest.mark.asyncio
@pytest.mark.parametrize("rollback_error", [False, True])
async def test_db2_cancellation_finishes_statement_before_rollback_and_release(tmp_path, rollback_error):
    import asyncio

    from mnemos.persistence.schema import _run_db2_migration_with_retry

    migration = tmp_path / "0105_federation_publication_scope.sql"
    migration.write_text("LOCK TABLE memories IN SHARE MODE@\nVALUES 1@")
    started, finish = asyncio.Event(), asyncio.Event()
    calls = []

    async def execute(sql):
        calls.append(sql)
        started.set()
        await finish.wait()
        calls.append("completed")

    async def rollback():
        calls.append("rollback")
        if rollback_error:
            raise RuntimeError("connection closed")

    cursor = SimpleNamespace(execute=execute, close=lambda: calls.append("close"))
    conn = SimpleNamespace(cursor=lambda: cursor, rollback=rollback, commit=lambda: calls.append("commit"))

    @asynccontextmanager
    async def acquire():
        try:
            yield conn
        finally:
            calls.append("discard" if getattr(conn, "_mnemos_discard", False) else "release")

    pool = SimpleNamespace(acquire=acquire)
    task = asyncio.create_task(_run_db2_migration_with_retry(pool, migration, 768))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        await asyncio.sleep(0)
    finally:
        finish.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == [
        "LOCK TABLE memories IN SHARE MODE", "completed", "close", "rollback",
        "discard" if rollback_error else "release",
    ]


def test_db2_deadlock_on_migration_replay_raises() -> None:
    # SQL0911N (deadlock/timeout, SQLSTATE 40001) is NOT benign for a single
    # statement and must raise, never be skipped: the whole transaction was
    # rolled back server-side, so the whole migration file is retried from
    # statement 1 instead. This is a behavioral test of the retry logic.
    #
    # The old behavior (40001 in _DB2_BENIGN_STATES) caused statement k to be
    # skipped while statements k+1..n ran and committed, leaving a half-built
    # schema. The fix removes 40001 from benign states and retries the whole file.
    import asyncio
    from pathlib import Path
    from mnemos.persistence.schema import _run_db2_migration_with_retry

    class _FakeCursor:
        def __init__(self, statements_run: list[str], inject_deadlock: bool = False) -> None:
            self._statements_run = statements_run
            self._inject_deadlock = inject_deadlock

        def execute(self, sql: str) -> None:
            self._statements_run.append(sql)
            # Inject deadlock on 2nd statement (index 1) on first attempt
            if self._inject_deadlock and len(self._statements_run) == 2:
                raise Exception(
                    "SQL0911N The current transaction has been rolled back "
                    "because of a deadlock or timeout. Reason code 2. "
                    "SQLSTATE=40001 SQLCODE=-911"
                )

        def close(self) -> None:
            pass

    class _FakeDb2Conn:
        def __init__(self, statements_run: list[str], inject_deadlock: bool = False) -> None:
            self._statements_run = statements_run
            self._inject_deadlock = inject_deadlock
            self.commit_called = False

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self._statements_run, self._inject_deadlock)

        async def commit(self) -> None:
            self.commit_called = True

        async def rollback(self) -> None:
            pass

    class _FakeDb2Pool:
        def __init__(self) -> None:
            self._statements_run: list[str] = []
            self._inject_deadlock = False
            self._attempt_count = 0

        def acquire(self) -> _FakeDb2Acquire:
            return _FakeDb2Acquire(self)

    class _FakeDb2Acquire:
        def __init__(self, pool: _FakeDb2Pool) -> None:
            self._pool = pool

        async def __aenter__(self) -> _FakeDb2Conn:
            # Clear statements on each new connection (fresh state)
            self._pool._statements_run.clear()
            # Inject deadlock only on first attempt
            inject = self._pool._attempt_count == 0 and self._pool._inject_deadlock
            return _FakeDb2Conn(self._pool._statements_run, inject)

        async def __aexit__(self, *_exc: object) -> None:
            self._pool._attempt_count += 1
            return None

    # Test (a): first-attempt injection then success => all statements present once
    pool_a = _FakeDb2Pool()
    pool_a._inject_deadlock = True

    # Create a temporary migration file with 4 statements
    tmp_path = Path("/tmp/test_db2_migration.sql")
    tmp_path.write_text(
        "CREATE TABLE t1 (id INT);\nCREATE TABLE t2 (id INT);\nCREATE INDEX ix_t1 ON t1 (id);\nINSERT INTO t1 VALUES (1);"
    )

    try:
        # Run the migration with retry logic
        # max_retries=2 means we have attempts 0, 1, 2
        # Attempt 0 will deadlock, attempts 1 and 2 will succeed
        asyncio.run(_run_db2_migration_with_retry(pool_a, tmp_path, 1024, max_retries=2))

        # After success, all 4 statements should be present exactly once
        # Note: split_db2_statements strips the trailing semicolons
        assert len(pool_a._statements_run) == 4
        assert "CREATE TABLE t1" in pool_a._statements_run[0]
        assert "CREATE TABLE t2" in pool_a._statements_run[1]
        assert "CREATE INDEX" in pool_a._statements_run[2]
        assert "INSERT INTO t1" in pool_a._statements_run[3]
    finally:
        tmp_path.unlink(missing_ok=True)

    # Test (b): persistent injection => RuntimeError and NOTHING committed
    pool_b = _FakeDb2Pool()
    pool_b._inject_deadlock = True
    pool_b._attempt_count = 0  # Reset

    # We need to always inject deadlock, not just on first attempt
    class _PersistentDeadlockPool(_FakeDb2Pool):
        def __init__(self) -> None:
            super().__init__()
            self._always_inject = True

        def acquire(self) -> _PersistentDeadlockAcquire:
            return _PersistentDeadlockAcquire(self)

    class _PersistentDeadlockAcquire(_FakeDb2Acquire):
        async def __aenter__(self) -> _FakeDb2Conn:
            self._pool._statements_run.clear()
            # Always inject deadlock
            return _FakeDb2Conn(self._pool._statements_run, True)

        async def __aexit__(self, *_exc: object) -> None:
            self._pool._attempt_count += 1
            return None

    pool_b = _PersistentDeadlockPool()

    tmp_path_b = Path("/tmp/test_db2_migration_b.sql")
    tmp_path_b.write_text("CREATE TABLE t1 (id INT);\nCREATE TABLE t2 (id INT);\nCREATE INDEX ix_t1 ON t1 (id);")

    try:
        # This should exhaust retries and raise RuntimeError
        # On the last attempt, the wrapped error from _execute_cursor_statement is raised
        with pytest.raises(RuntimeError) as exc_info:
            asyncio.run(_run_db2_migration_with_retry(pool_b, tmp_path_b, 1024, max_retries=2))

        # Verify it's a deadlock-related error
        error_msg = str(exc_info.value)
        assert "SQL0911N" in error_msg or "deadlock" in error_msg.lower()

        # Verify 40001 is NOT in benign states
        from mnemos.persistence.schema import _DB2_BENIGN_STATES

        assert "40001" not in _DB2_BENIGN_STATES
    finally:
        tmp_path_b.unlink(missing_ok=True)


def test_postgres_unique_violation_on_seed_insert_replay_is_benign() -> None:
    exc = _FakeSqlstateError("duplicate key value violates unique constraint", sqlstate="23505")
    assert _is_benign_postgres_error("INSERT INTO subscription_plans (...) VALUES (...)", exc)


def test_oracle_unique_constraint_violation_on_seed_insert_replay_is_benign() -> None:
    exc = Exception("ORA-00001: unique constraint (MNEMOS.PK_SUBSCRIPTION_PLANS) violated")
    # The Oracle idempotency check is now statement-type-scoped: a
    # uniqueness violation on INSERT INTO subscription_plans is benign
    # (replay of a static seed), but a uniqueness violation from a
    # CREATE INDEX / ALTER TABLE ADD CONSTRAINT is a hard failure.
    assert _is_benign_oracle_error("INSERT INTO subscription_plans (...) VALUES (...)", exc)
    assert not _is_benign_oracle_error("CREATE UNIQUE INDEX ix_memories_owner ON memories (owner_id, namespace)", exc)


def test_db2_unrelated_error_is_not_benign() -> None:
    # Guard against over-broadening: a genuine, unrelated Db2 error must
    # still surface as a hard failure.
    exc = Exception("SQLCODE=-104 SQLSTATE=42601 unexpected token")
    assert not _is_benign_db2_error("SELECT * FROM memories", exc)


# ── Statement-scoped uniqueness suppression ────────────────────────────────
#
# The earlier blanket "23505 / ORA-00001 is benign on every migration
# statement" suppression masked real failures from CREATE INDEX /
# ALTER TABLE ADD CONSTRAINT where the unique-index collision was
# actually a logic bug. The idempotency is now statement-type-scoped:
# unique_violation is ONLY suppressed for INSERT INTO <seed_table>
# statements (subscription_plans, memory_category_decay, model_registry),
# never for constraint or index creation. These tests pin that
# behaviour on every backend.


def test_postgres_unique_violation_on_create_index_is_not_benign() -> None:
    exc = _FakeSqlstateError("duplicate key value violates unique constraint", sqlstate="23505")
    assert not _is_benign_postgres_error("CREATE UNIQUE INDEX ix_memories_owner ON memories (owner_id, namespace)", exc)
    assert not _is_benign_postgres_error("ALTER TABLE memories ADD CONSTRAINT uniq_owner UNIQUE (owner_id)", exc)


def test_postgres_unique_violation_on_non_seed_insert_is_not_benign() -> None:
    """Application-owned rows (memories / sessions / api_keys / etc.)
    must NOT be silently skipped on a uniqueness violation -- a unique
    constraint on those tables is a real failure.
    """
    exc = _FakeSqlstateError("duplicate key value violates unique constraint", sqlstate="23505")
    assert not _is_benign_postgres_error("INSERT INTO memories (id, content, owner_id) VALUES ($1, $2, $3)", exc)
    assert not _is_benign_postgres_error("INSERT INTO api_keys (user_id, key_hash) VALUES ($1, $2)", exc)


def test_postgres_seed_insert_other_seed_tables_is_not_benign() -> None:
    """Only the curated seed tables are replay-safe. A new table that
    happens to also be a seed must NOT silently bypass uniqueness
    failures -- the operator has to opt it in.
    """
    exc = _FakeSqlstateError("duplicate key value violates unique constraint", sqlstate="23505")
    assert not _is_benign_postgres_error("INSERT INTO some_other_seed (...) VALUES (...)", exc)


def test_db2_unique_violation_on_create_index_is_not_benign() -> None:
    exc = Exception("ibm_db_dbi::IntegrityError: SQL0803N ... SQLSTATE=23505 SQLCODE=-803")
    assert not _is_benign_db2_error("CREATE UNIQUE INDEX ix_memories_owner ON memories (owner_id, namespace)", exc)
    assert not _is_benign_db2_error("ALTER TABLE memories ADD CONSTRAINT uniq_owner UNIQUE (owner_id)", exc)


def test_oracle_unique_constraint_violation_on_non_seed_insert_is_not_benign() -> None:
    exc = Exception("ORA-00001: unique constraint (MNEMOS.UNIQ_OWNER) violated")
    assert not _is_benign_oracle_error(
        "INSERT INTO memories (id, content, owner_id) VALUES (:id, :content, :owner)", exc
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("engine", ["postgres", "mysql"])
async def test_a_failed_unlock_does_not_replace_the_migration_error(engine):
    """After a failed migration statement the unlock fails too; the first error is the useful one."""
    from contextlib import asynccontextmanager

    from mnemos.persistence import mysql, schema

    class Conn:
        async def fetchval(self, sql, *args):
            return True

        async def execute(self, sql, *args):
            if "unlock" in sql or "RELEASE_LOCK" in sql:
                raise RuntimeError("current transaction is aborted")

        async def fetchone(self):
            return (1,)

        @asynccontextmanager
        async def cursor(self):
            yield self

        @asynccontextmanager
        async def acquire(self):
            yield self

    async def migrate(conn=None):
        raise ValueError("the migration error")

    with pytest.raises(ValueError, match="the migration error"):
        if engine == "postgres":
            await schema._with_postgres_schema_lock(Conn(), migrate)
        else:
            async with mysql._mysql_schema_lock(Conn()):
                await migrate()


@pytest.mark.asyncio
async def test_a_failed_unlock_after_success_is_reported():
    from contextlib import asynccontextmanager

    from mnemos.persistence import schema

    class Conn:
        async def fetchval(self, sql, *args):
            return True

        async def execute(self, sql, *args):
            raise RuntimeError("unlock failed")

        @asynccontextmanager
        async def acquire(self):
            yield self

    async def migrate(conn):
        return None

    with pytest.raises(RuntimeError, match="unlock failed"):
        await schema._with_postgres_schema_lock(Conn(), migrate)
