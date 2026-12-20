"""Source intake on real SQLite plus the Postgres dialect rendering."""

from types import SimpleNamespace
import pytest_asyncio
import pytest
from importlib.util import find_spec
from mnemos.persistence import postgres as si_postgres
from mnemos.persistence import sqlite as si_sqlite
from mnemos.persistence.base import SourceIntakeDuplicate, SourceIntakeInvalid

# Skip the SQLite tests individually when `aiosqlite` is absent instead of skipping
# the whole module at import time, so Postgres dialect tests still run on a bare
# environment.
requires_sqlite = pytest.mark.skipif(find_spec("aiosqlite") is None, reason="aiosqlite is an optional dependency")

SCHEMA = """CREATE TABLE IF NOT EXISTS intake_sources (
    source_id TEXT NOT NULL PRIMARY KEY,
    connector TEXT NOT NULL,
    config TEXT NOT NULL,
    namespace TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    schedule_minutes INTEGER,
    last_pull_at TEXT,
    last_content_hash TEXT,
    last_status TEXT NOT NULL DEFAULT 'registered',
    failure_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
CREATE TABLE IF NOT EXISTS intake_hashes (
    content_hash TEXT NOT NULL PRIMARY KEY,
    memory_id BLOB NOT NULL,
    source_id TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL
);
"""


@pytest_asyncio.fixture
async def sqlite_tx(tmp_path):
    import aiosqlite

    db_path = tmp_path / "mnemos.db"
    conn = await aiosqlite.connect(str(db_path))
    await conn.execute("PRAGMA foreign_keys = ON")
    for stmt in SCHEMA.split(";"):
        s = stmt.strip()
        if s:
            await conn.execute(s)
    await conn.commit()
    yield SimpleNamespace(conn=conn, db_path=db_path)
    await conn.close()


@pytest.mark.asyncio
@requires_sqlite
async def test_register_and_read_round_trip(sqlite_tx):
    repo = si_sqlite.SqliteSourceIntakeRepository(sqlite_tx.db_path)
    rec = await repo.register_source(
        None,
        source_id="src",
        connector="fs",
        config={},
        namespace="default",
        owner_id="owner",
        created_at="2026-12-14T15:43:19.000000Z",
        enabled=True,
        schedule_minutes=None,
    )
    assert rec.created_at == "2026-12-14T15:43:19.000000Z"
    assert rec.connector == "fs" and rec.namespace == "default" and rec.enabled is True and rec.schedule_minutes is None
    same = await repo.get_source(None, "src")
    assert same.source_id == "src" and same.created_at == rec.created_at


@pytest.mark.asyncio
@requires_sqlite
async def test_duplicate_source_raises_and_unset_raises(sqlite_tx):
    repo = si_sqlite.SqliteSourceIntakeRepository(sqlite_tx.db_path)
    await repo.register_source(
        None,
        source_id="src",
        connector="s",
        config={},
        namespace="default",
        owner_id="owner",
        created_at="2026-12-14T15:43:19.000000Z",
        enabled=True,
        schedule_minutes=None,
    )
    with pytest.raises(SourceIntakeDuplicate):
        await repo.register_source(
            None,
            source_id="src",
            connector="s",
            config={},
            namespace="default",
            owner_id="owner",
            created_at="2026-12-14T15:43:19.000000Z",
            enabled=True,
            schedule_minutes=None,
        )
    with pytest.raises(SourceIntakeInvalid):
        await repo.prune_intake_history(None, older_than="2099-01-01T00:00:00.000000Z", limit=1)


def test_postgres_renders_numbered_connectors():
    one = si_postgres.PostgresSourceIntakeOps.render("SELECT source_id, config FROM intake_sources WHERE source_id = ?")
    assert " = $1" in one and " ?" not in one
    two = si_postgres.PostgresSourceIntakeOps.render(
        "DELETE FROM intake_hashes WHERE content_hash = ? AND memory_id = ?"
    )
    assert "content_hash = $1" in two and "memory_id = $2" in two
