"""SQLite migration replay on fresh, existing and partially upgraded stores."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest

from mnemos.persistence.sqlite import SqliteBackend


@pytest.mark.asyncio
async def test_fresh_install_has_reject_reason_column(tmp_path):
    # Fresh install — the column lands via the CREATE TABLE in
    # migrations.sql. (Old-database upgrade is covered by the
    # double-apply test below: the duplicate-column-error tolerance
    # in the loader is what makes upgrades idempotent.)
    db_path = tmp_path / "fresh.sqlite3"
    backend = SqliteBackend(db_path, None)  # type: ignore[arg-type]
    await backend.open()
    try:
        async with backend.transactional() as tx:
            from mnemos.persistence.sqlite import _fetch_all

            cols = await _fetch_all(
                tx.conn,
                "PRAGMA table_info(memory_compression_candidates)",
                (),
            )
            col_names = {r["name"] for r in cols}
            assert "reject_reason" in col_names
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_double_apply_migrations_is_idempotent(tmp_path):
    # Open + close + open: migrations run twice on the same file.
    # The second pass must not raise ``duplicate column name``.
    db_path = tmp_path / "double-apply.sqlite3"
    b1 = SqliteBackend(db_path, None)  # type: ignore[arg-type]
    await b1.open()
    await b1.close()
    b2 = SqliteBackend(db_path, None)  # type: ignore[arg-type]
    await b2.open()  # would have raised on the duplicate-column path
    await b2.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["fresh", "renamed", "copying", "existing"])
async def test_morpheus_namespace_conversion_preserves_existing_rows_and_finishes_once(tmp_path, stage):
    path = tmp_path / "runs.sqlite3"
    if stage != "fresh":
        with closing(sqlite3.connect(path)) as conn:
            conn.executescript(
                """CREATE TABLE morpheus_runs (
                       id TEXT PRIMARY KEY, owner_id TEXT NOT NULL DEFAULT 'default',
                       namespace_legacy TEXT NOT NULL DEFAULT 'default', status TEXT DEFAULT 'pending',
                       config TEXT DEFAULT '{}', started_at TEXT, finished_at TEXT, error TEXT
                   );
                   INSERT INTO morpheus_runs (id, owner_id, namespace_legacy) VALUES ('run', 'alice', 'work');
                """
            )
            if stage != "renamed":
                conn.execute("ALTER TABLE morpheus_runs ADD COLUMN namespace TEXT")
            if stage == "existing":
                conn.execute("UPDATE morpheus_runs SET namespace = namespace_legacy")
                conn.execute("ALTER TABLE morpheus_runs DROP COLUMN namespace_legacy")
                conn.execute("ALTER TABLE morpheus_runs ADD COLUMN phase TEXT")
                conn.execute("ALTER TABLE morpheus_runs ADD COLUMN memories_consolidated INTEGER DEFAULT 0")
                conn.commit()

    for _ in range(2):
        backend = SqliteBackend(path, None)
        await backend.open()
        await backend.close()
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(
                "SELECT applied FROM schema_marker WHERE name = 'migrations_v6_3_morpheus_runs_parity_sqlite.sql'"
            ).fetchone() == (1,)
            columns = {row[1]: row[3] for row in conn.execute("PRAGMA table_info(morpheus_runs)")}
            assert "namespace_legacy" not in columns and not columns["namespace"]
            assert {
                "owner_id", "phase", "memories_consolidated", "clusters_consolidated", "triples_extracted",
            } <= columns.keys()
            assert conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'idx_morpheus_runs_namespace'").fetchone()
            if stage != "fresh":
                assert conn.execute("SELECT owner_id, namespace FROM morpheus_runs").fetchall() == [("alice", "work")]


@pytest.mark.asyncio
async def test_earlier_journal_triggers_remain_in_place_until_scope_conversion(tmp_path, monkeypatch):
    from mnemos.persistence import sqlite as storage

    path = tmp_path / "journal.sqlite3"
    backend = SqliteBackend(path, None)
    await backend.open()
    await backend.close()
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript(
            "DROP TRIGGER fed_journal_insert;"
            "CREATE TRIGGER fed_journal_insert AFTER INSERT ON memories BEGIN SELECT 1; END;"
        )

    execute_script = storage._executescript
    observed = []

    async def observe(conn, sql):
        if "CREATE TRIGGER fed_journal_update_content" in sql or "CREATE TRIGGER fed_journal_update AFTER" in sql:
            observed.append(sql)
        await execute_script(conn, sql)

    monkeypatch.setattr(storage, "_executescript", observe)
    await backend.open()
    await backend.close()
    assert len(observed) == 1 and "secret_vaulted" in observed[0]


@pytest.mark.asyncio
async def test_reopen_completes_additive_migrations_after_existing_columns(tmp_path):
    from mnemos.persistence.sqlite import _execute, _fetch_all

    db_path = tmp_path / "partial.sqlite3"
    backend = SqliteBackend(db_path, None)
    await backend.open()
    try:
        async with backend.transactional() as tx:
            await _execute(tx.conn, "DROP TRIGGER trg_memory_version_group_snapshot")
            await _execute(tx.conn, "DROP INDEX idx_mv_group")
            await _execute(tx.conn, "DROP INDEX idx_fed_changes_memory_event")
            await _execute(tx.conn, "DROP INDEX idx_rw_head")
            await _execute(tx.conn, "DROP INDEX idx_model_registry_alias")
            await _execute(tx.conn, "ALTER TABLE memory_embedding_models DROP COLUMN vector_dimension")
            await _execute(tx.conn, "DELETE FROM schema_marker WHERE name = '0067_federation_sync_counters.sql'")
    finally:
        await backend.close()

    for _ in range(2):
        backend = SqliteBackend(db_path, None)
        await backend.open()
        try:
            async with backend.transactional() as tx:
                objects = await _fetch_all(tx.conn, "SELECT name, sql FROM sqlite_master")
                definitions = {row["name"]: row["sql"] for row in objects}
                assert {
                    "trg_memory_version_group_snapshot", "idx_mv_group", "idx_fed_changes_memory_event",
                    "idx_rw_head", "idx_model_registry_alias",
                } <= definitions.keys()
                assert "secret_vaulted" in definitions["fed_journal_insert"]
                assert "vector_dimension" in definitions["memory_embedding_models"]
                assert await _fetch_all(
                    tx.conn, "SELECT 1 FROM schema_marker WHERE name = '0067_federation_sync_counters.sql' AND applied"
                )
        finally:
            await backend.close()
