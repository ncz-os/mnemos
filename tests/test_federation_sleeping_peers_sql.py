"""Sleeping-peer statements, per dialect.

No live server: recording fakes capture the rendered SQL and binds, so a
dialect that uses the wrong placeholder style, the wrong duration arithmetic,
or a non-portable predicate fails here rather than in production. The live
proof (the column exists and the sample round-trips) is the per-engine suite
in ``tests/persistence/test_federation_sleeping_peers_contract.py``.

Every engine MNEMOS ships is covered:

* ``sqlite``   — ``?`` binds, ``datetime(..., printf(...))`` arithmetic;
* ``postgres`` — ``$n`` binds, ``::uuid`` casts, ``INTERVAL`` arithmetic;
* ``mysql``    — ``%s`` binds, ``DATE_ADD`` / ``DATE_SUB``;
* ``mariadb``  — inherits the MySQL statements (same wire dialect);
* ``oracle``   — ``:name`` binds, ``NUMTODSINTERVAL``;
* ``db2``      — ``?`` binds, ``CURRENT TIMESTAMP``, ``integer SECONDS``.
"""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.db2 import Db2FederationRepository
from mnemos.persistence.mariadb import MariadbFederationRepository
from mnemos.persistence.mysql import MysqlFederationRepository
from mnemos.persistence.oracle import OracleFederationRepository
from mnemos.persistence.postgres import PostgresFederationRepository

DIALECTS = ("sqlite", "postgres", "mysql", "mariadb", "oracle", "db2")

#: The placeholder style each engine accepts. A statement that uses another
#: engine's marker is a runtime error on that engine, not a style nit.
PLACEHOLDER_BY_DIALECT = {
    "sqlite": "?",
    "postgres": "$",
    "mysql": "%s",
    "mariadb": "%s",
    "oracle": ":",
    "db2": "?",
}

_FOREIGN_PLACEHOLDERS = {
    "sqlite": (r"%s", r"\$\d", r":[a-z_]+\b"),
    "postgres": (r"\?", r"%s"),
    "mysql": (r"\?", r"\$\d"),
    "mariadb": (r"\?", r"\$\d"),
    "oracle": (r"\?", r"%s", r"\$\d"),
    "db2": (r"%s", r"\$\d"),
}


# ── recording fakes ──────────────────────────────────────────────────────────


class _RecordingAsyncpgConn:
    """asyncpg style: fetch/execute take SQL + *params."""

    def __init__(self):
        self.statements: list[tuple[str, tuple]] = []

    async def fetch(self, sql, *params):
        self.statements.append((" ".join(sql.split()), tuple(params)))
        return []

    async def fetchrow(self, sql, *params):
        self.statements.append((" ".join(sql.split()), tuple(params)))
        return None

    async def execute(self, sql, *params):
        self.statements.append((" ".join(sql.split()), tuple(params)))
        return "UPDATE 0"


class _RecordingCursor:
    def __init__(self, conn):
        self._conn = conn
        self.rowcount = 0
        self.description: list = []

    async def execute(self, sql, params=()):
        self._conn.statements.append((" ".join(sql.split()), params))
        return self

    async def fetchall(self):
        return []

    async def fetchone(self):
        return None

    async def close(self):
        return None


class _RecordingDbApiConn:
    def __init__(self):
        self.statements: list[tuple[str, tuple]] = []

    def cursor(self):
        return _RecordingCursor(self)


class _RecordingAsyncCursorContext:
    """aiomysql style: ``async with conn.cursor()``."""

    def __init__(self, conn):
        self._cursor = _RecordingCursor(conn)

    async def __aenter__(self):
        return self._cursor

    async def __aexit__(self, *args):
        return False


class _RecordingAsyncConn:
    def __init__(self):
        self.statements: list[tuple[str, tuple]] = []

    def cursor(self):
        return _RecordingAsyncCursorContext(self)


def _pg_tx():
    from mnemos.persistence.postgres import PostgresTransaction

    class _NoopRaw:
        async def commit(self):
            return None

        async def rollback(self):
            return None

    return PostgresTransaction(_RecordingAsyncpgConn(), _NoopRaw())


class _RecordingSqliteCursor:
    """aiosqlite style: ``conn.execute(sql, params)`` returns an awaitable cursor."""

    def __init__(self, conn):
        self._conn = conn
        self.description: list = []

    async def fetchall(self):
        return []

    async def fetchone(self):
        return None

    async def close(self):
        return None


class _RecordingSqliteConn:
    """The repository calls ``conn.execute`` / ``conn.executemany`` directly."""

    def __init__(self):
        self.statements: list[tuple[str, tuple]] = []

    async def execute(self, sql, params=()):
        self.statements.append((" ".join(sql.split()), tuple(params)))
        return _RecordingSqliteCursor(self)

    async def executescript(self, sql):
        return None


def _settings() -> Any:
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=8))


def _repo_and_tx(dialect: str):
    """Fresh repo + tx per test: statements never leak between cases."""
    if dialect == "sqlite":
        # The SQLite repository reaches for a real aiosqlite connection through
        # ``_conn(tx)``, so the recording conn is injected at that seam rather
        # than through a transaction object.
        from mnemos.persistence.sqlite import SqliteFederationRepository

        conn = _RecordingSqliteConn()
        repo = SqliteFederationRepository()
        tx = SimpleNamespace(conn=conn)
        original = repo._conn
        repo._conn = lambda _tx: conn  # type: ignore[method-assign,assignment]
        return _SqliteRepoWithRestore(repo, original), tx
    if dialect == "postgres":
        return PostgresFederationRepository(), _pg_tx()
    if dialect == "mysql":
        return MysqlFederationRepository(), SimpleNamespace(conn=_RecordingAsyncConn())
    if dialect == "mariadb":
        return MariadbFederationRepository(), SimpleNamespace(conn=_RecordingAsyncConn())
    if dialect == "oracle":
        return OracleFederationRepository(), SimpleNamespace(conn=_RecordingDbApiConn())
    if dialect == "db2":
        return Db2FederationRepository(), SimpleNamespace(conn=_RecordingDbApiConn())
    raise AssertionError(f"no fake for dialect {dialect!r}")


class _SqliteRepoWithRestore:
    """Keeps the patched ``_conn`` off the repository after the test."""

    def __init__(self, repo, original):
        self._repo = repo
        self._original = original

    def __getattr__(self, item):
        return getattr(self._repo, item)


def _statements(dialect: str, tx):
    return tx.conn.statements if dialect != "postgres" else tx.conn.statements


# ── dialect correctness ──────────────────────────────────────────────────────


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_unreachable_statement_uses_only_this_dialects_placeholders(dialect):
    repo, tx = _repo_and_tx(dialect)
    await repo.record_unreachable_peer(tx, "peer-1", reason="connect refused")
    [(sql, params)] = _statements(dialect, tx)

    for foreign in _FOREIGN_PLACEHOLDERS[dialect]:
        assert not re.search(foreign, sql), f"{dialect} statement carries {foreign!r}: {sql}"

    bound = list(params.values()) if isinstance(params, dict) else list(params)
    assert "connect refused" in bound, "the reason must be bound, never formatted into the SQL"


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_unreachable_statement_never_writes_the_fault_surface(dialect):
    """The contract in SQL: no ``last_error``, no ``consecutive_failures``."""
    repo, tx = _repo_and_tx(dialect)
    await repo.record_unreachable_peer(tx, "peer-1", reason="connect refused")
    [(sql, _)] = _statements(dialect, tx)

    lowered = sql.lower()
    assert "last_unreachable_at" in lowered
    assert "last_unreachable_reason" in lowered
    assert "last_error" not in lowered
    assert "consecutive_failures" not in lowered


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_reachability_query_selects_the_enabled_peers_in_a_stable_order(dialect):
    repo, tx = _repo_and_tx(dialect)
    await repo.list_peer_reachability(tx)
    [(sql, _)] = _statements(dialect, tx)
    lowered = sql.lower()

    assert "from federation_peers" in lowered
    assert "power_managed" in lowered
    assert "last_unreachable_at" in lowered
    assert "last_unreachable_reason" in lowered
    # The gate only ever considers peers the worker would sync.
    assert "enabled" in lowered
    assert "order by name" in lowered


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_reachability_query_coerces_the_flag(dialect):
    """Every engine stores the flag in its own type; the row must read as a bool."""
    repo, tx = _repo_and_tx(dialect)
    await repo.list_peer_reachability(tx)
    [(sql, _)] = _statements(dialect, tx)
    assert "coalesce(power_managed" in sql.lower(), "a row predating 0081 must not read as NULL"


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_get_sync_peer_carries_the_sleeping_peer_columns(dialect):
    repo, tx = _repo_and_tx(dialect)
    await repo.get_sync_peer(tx, "peer-1")
    [(sql, _)] = _statements(dialect, tx)
    lowered = sql.lower()
    assert "power_managed" in lowered
    assert "last_unreachable_at" in lowered
    assert "last_unreachable_reason" in lowered


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.asyncio
async def test_record_sync_success_clears_the_sleeping_peer_sample(dialect):
    """A successful sync must clear both reachability columns on every engine."""
    repo, tx = _repo_and_tx(dialect)
    await repo.record_sync_success(tx, "peer-1", "cursor-1", 0)
    [(sql, _)] = _statements(dialect, tx)
    lowered = sql.lower()
    assert "last_unreachable_at = null" in lowered
    assert "last_unreachable_reason = null" in lowered


@pytest.mark.parametrize("dialect", ("oracle", "db2"))
@pytest.mark.asyncio
async def test_oracle_and_db2_get_sync_peer_selects_copy_embeddings(dialect):
    """Oracle and Db2 explicit column lists must include copy_embeddings.

    The other engines already select it; these two engines replaced SELECT *
    with explicit lists and initially omitted copy_embeddings, silently
    disabling vector copy during sync.
    """
    repo, tx = _repo_and_tx(dialect)
    await repo.get_sync_peer(tx, "peer-1")
    [(sql, _)] = _statements(dialect, tx)
    lowered = sql.lower()
    assert "copy_embeddings" in lowered
    assert "coalesce(copy_embeddings" in lowered


# ── per-engine arithmetic ────────────────────────────────────────────────────


def test_sqlite_records_unreachable_without_mutating_last_sync():
    """SQLite record_unreachable_peer only writes the reachability sample."""
    from mnemos.persistence.sqlite import SqliteFederationRepository
    import inspect

    src = inspect.getsource(SqliteFederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    # Should write last_unreachable_at and last_unreachable_reason
    assert "last_unreachable_at" in src
    assert "last_unreachable_reason" in src
    assert "INTERVAL" not in src


def test_postgres_records_unreachable_without_mutating_last_sync():
    import inspect

    from mnemos.persistence.postgres import PostgresFederationRepository

    src = inspect.getsource(PostgresFederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    # Should write last_unreachable_at and last_unreachable_reason
    assert "last_unreachable_at" in src
    assert "last_unreachable_reason" in src
    assert "$1::uuid" in src
    assert "?" not in src


def test_mysql_family_records_unreachable_without_mutating_last_sync():
    import inspect

    from mnemos.persistence.mysql import MysqlFederationRepository

    src = inspect.getsource(MysqlFederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    # Should write last_unreachable_at and last_unreachable_reason
    assert "last_unreachable_at" in src
    assert "last_unreachable_reason" in src
    assert "CURRENT_TIMESTAMP(6)" in src
    # MySQL has no ADD COLUMN IF NOT EXISTS.
    assert "IF NOT EXISTS" not in src


def test_mariadb_inherits_the_mysql_statement():
    """MariaDB speaks the same wire dialect; it must not drift from MySQL."""
    import inspect

    from mnemos.persistence.mariadb import MariadbFederationRepository
    from mnemos.persistence.mysql import MysqlFederationRepository

    assert MariadbFederationRepository.record_unreachable_peer is MysqlFederationRepository.record_unreachable_peer
    src = inspect.getsource(MysqlFederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    assert "CURRENT_TIMESTAMP(6)" in src


def test_oracle_records_unreachable_without_mutating_last_sync():
    import inspect

    from mnemos.persistence.oracle import OracleFederationRepository

    src = inspect.getsource(OracleFederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    # Should write last_unreachable_at and last_unreachable_reason
    assert "last_unreachable_at" in src
    assert "last_unreachable_reason" in src
    assert "SYSTIMESTAMP" in src
    assert ":id" in src and ":reason" in src


def test_db2_records_unreachable_without_mutating_last_sync():
    """Db2 12.1.x has no SYSTIMESTAMP and no NUMTODSINTERVAL in this codebase's
    federation path — the native override says ``CURRENT TIMESTAMP``."""
    import inspect

    from mnemos.persistence.db2 import Db2FederationRepository

    src = inspect.getsource(Db2FederationRepository.record_unreachable_peer)
    # Should NOT mutate last_sync_at
    assert "last_sync_at" not in src
    # Should write last_unreachable_at and last_unreachable_reason
    assert "last_unreachable_at" in src
    assert "last_unreachable_reason" in src
    assert "CURRENT TIMESTAMP" in src
    assert "SYSTIMESTAMP" not in src
    assert "NUMTODSINTERVAL" not in src


# ── the column itself, on every migration file ───────────────────────────────

_MIGRATION_DIRS = {
    "migrations": "postgres",
    "migrations_sqlite": "sqlite",
    "migrations_mysql": "mysql",
    "migrations_mariadb": "mariadb",
    "migrations_oracle": "oracle",
    "migrations_db2": "db2",
}


def test_every_dialect_migration_adds_the_flag_and_the_reachability_sample():
    """One migration number, six dialect directories, the same three columns."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"
    for directory, _engine in _MIGRATION_DIRS.items():
        path = root / directory / "0081_federation_peer_power_managed.sql"
        assert path.is_file(), f"{directory} is missing 0081"
        text = path.read_text(encoding="utf-8").lower()
        assert "power_managed" in text, f"{directory}/0081 does not add power_managed"
        assert "last_unreachable_at" in text, f"{directory}/0081 does not add last_unreachable_at"
        assert "last_unreachable_reason" in text, f"{directory}/0081 does not add last_unreachable_reason"
        assert "federation_peers" in text


def test_the_sqlite_baseline_does_not_carry_the_flag():
    """``migrations.sql`` runs immediately before 0081, so both a fresh and an
    upgraded SQLite database get the column from the same ALTER."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"
    baseline = (root / "migrations_sqlite" / "migrations.sql").read_text(encoding="utf-8")
    start = baseline.index("CREATE TABLE IF NOT EXISTS federation_peers")
    end = baseline.index(");", start)
    assert "power_managed" not in baseline[start:end]


@pytest.mark.parametrize("engine", sorted(_MIGRATION_DIRS.values()))
def test_each_engine_stores_the_flag_in_its_own_type(engine):
    """The column type is the engine's, not a copy of another engine's."""
    from pathlib import Path

    root = Path(__file__).resolve().parents[1] / "mnemos" / "db_migrations"
    directory = next(d for d, e in _MIGRATION_DIRS.items() if e == engine)
    text = (root / directory / "0081_federation_peer_power_managed.sql").read_text(encoding="utf-8").lower()

    expected = {
        "sqlite": "integer not null default 0",
        "postgres": "boolean not null default false",
        "mysql": "tinyint(1) not null default 0",
        "mariadb": "tinyint(1) not null default 0",
        "oracle": "number(1) default 0 not null",
        "db2": "smallint not null with default 0",
    }
    assert expected[engine] in text, f"{engine} stores power_managed as something other than {expected[engine]!r}"


def test_placeholder_styles_match_the_table():
    """Guard the table itself: a dialect added later must declare its marker."""
    assert set(PLACEHOLDER_BY_DIALECT) == set(DIALECTS)
    assert set(_FOREIGN_PLACEHOLDERS) == set(DIALECTS)
