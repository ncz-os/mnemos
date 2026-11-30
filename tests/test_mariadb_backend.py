from __future__ import annotations

import os
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pathlib import Path

from mnemos.persistence.mariadb import (
    MariadbBackend,
    MariadbBranchRepository,
    MariadbFederationRepository,
    MariadbMemoryRepository,
    _parse_mariadb_dsn,
    create_mariadb_pool,
)
from mnemos.persistence.mysql import _parse_mysql_dsn
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope


class _AsyncCursorContext:
    def __init__(self, cursor):
        self._cursor = cursor

    async def __aenter__(self):
        return self._cursor

    async def __aexit__(self, exc_type, exc, tb):
        return None


def _tx_for_cursor(cursor):
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    return SimpleNamespace(conn=conn)


def _visibility() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.OWN_ONLY,
        user_id="alice",
        namespace="ns1",
        group_ids=frozenset(),
    )


class _AsyncPoolContext:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, exc_type, exc, tb):
        return None


class _FakePool:
    def __init__(self, conn):
        self._conn = conn

    def acquire(self):
        return _AsyncPoolContext(self._conn)


@pytest.mark.asyncio
async def test_mariadb_open_propagates_schema_provisioning_failure() -> None:
    cursor = MagicMock()
    cursor.execute = AsyncMock(side_effect=RuntimeError("ddl denied"))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    backend = MariadbBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    with pytest.raises(RuntimeError, match="ddl denied"):
        await backend.open()


_MARIADB_EMBEDDING_HELPER = Path(
    __file__
).resolve().parents[1] / "mnemos" / "db_migrations" / "mariadb_helpers" / "federation_journal_mariadb_embeddings.sql"
_MARIADB_0074_MIGRATION = Path(
    __file__
).resolve().parents[1] / "mnemos" / "db_migrations" / "migrations_mariadb" / "0074_federation_journal_no_embedding_compare.sql"


def _journal_trigger_bodies(*sources: str) -> list[str]:
    """The full CREATE TRIGGER statements for ``fed_journal_update`` across sources.

    Used on both the DDL emitted by the shared helper (what ``open()`` applies)
    and the migration SQL files (what ordered runners apply), so a regression
    in either definition is caught by the same assertions. Only column-scoped
    triggers (``AFTER UPDATE OF ... ON memories``) are collected; the live
    path applies 0062 (unscoped) then 0072 (column-scoped) in sequence, and
    only the final 0072 shape should be validated here. The match covers the
    full statement body (up to ``END;``) so the ELSE/content branches can be
    inspected.
    """
    bodies: list[str] = []
    for text in sources:
        for match in re.finditer(r"CREATE TRIGGER fed_journal_update AFTER UPDATE OF .*?END;", text, re.S):
            bodies.append(match.group(0))
    return bodies


def _assert_journal_update_shape(statements: list[str]) -> None:
    """Pin the invariants every MariaDB ``fed_journal_update`` body must hold.

    * no comparison of the non-existent ``memories.embedding`` column;
    * the ``AFTER UPDATE OF`` column list never names ``embedding``;
    * the ELSE branch (metadata-only write) deletes the pending metadata row
      but inserts nothing — the 0072 contract is metadata writes append
      nothing, and the shared helper and the 0074 migration file must stay
      shape-identical so they cannot drift.
    """
    assert statements, "no fed_journal_update DDL found"
    for body in statements:
        assert "OLD.embedding" not in body and "NEW.embedding" not in body, (
            "the update trigger must not compare the non-existent "
            "memories.embedding column on MariaDB"
        )
        of_clause = re.search(r"AFTER UPDATE OF ([^\n]+?) ON memories", body)
        assert of_clause, "the update trigger is not column-scoped"
        columns = {c.strip() for c in of_clause.group(1).split(",")}
        assert "embedding" not in columns, (
            f"embedding is not a memories column on MariaDB: {sorted(columns)}"
        )
        # The metadata-only branch: reaches a DELETE, never an INSERT.
        else_branch = re.search(r"ELSE(.*?END IF;)", body, re.S)
        assert else_branch, "the metadata-only ELSE branch is missing"
        assert "DELETE FROM federation_changes" in else_branch.group(1)
        assert "INSERT INTO federation_changes" not in else_branch.group(1), (
            "the metadata-only branch must not append an event"
        )
        # The content branch still journals (absorb then insert, in that order).
        content_branch = re.search(r"THEN\n(.*?)ELSE", body, re.S)
        assert content_branch, "the content branch is missing"
        assert "DELETE FROM federation_changes" in content_branch.group(1)
        assert "INSERT INTO federation_changes" in content_branch.group(1)
        # The 0072 contract: only 'content' events are inserted; the trigger
        # never writes event_kind='metadata' (that value is for legacy/pending
        # rows cleaned up by the absorption DELETE).
        for insert_match in re.finditer(r"INSERT INTO federation_changes[^;]*;", body, re.S):
            assert "'metadata'" not in insert_match.group(0), (
                "the trigger must not insert event_kind='metadata' rows; "
                "metadata-only writes append nothing"
            )


def _assert_embedding_triggers_present(text: str, label: str) -> None:
    for expected in ("fed_embedding_insert", "fed_embedding_update", "fed_embedding_delete"):
        match = re.search(rf"CREATE TRIGGER {expected} .*?ON memory_embeddings", text, re.S | re.I)
        assert match, f"{label}: {expected} on memory_embeddings is missing"


@pytest.mark.asyncio
async def test_mariadb_open_provisions_journal_without_embedding_compare() -> None:
    """Pin the ``separate_embeddings=True`` call site in ``MariadbBackend.open``.

    MariaDB has no ``memories.embedding`` column — canonical vectors live in the
    ``memory_embeddings`` join table — so the federation journal triggers must
    not reference ``OLD.embedding``/``NEW.embedding`` (the update trigger would
    never fire, or the column reference would fail), and explicit vector
    mutations are journaled by the ``memory_embeddings`` triggers appended by
    the shared helper.

    Drives the real ``open()`` with a recording cursor and asserts the emitted
    trigger DDL: the ``fed_journal_update`` body contains no embedding
    comparison, and the three ``fed_embedding_*`` triggers on
    ``memory_embeddings`` are created.
    """
    captured: list[str] = []
    fetchone_calls: list[str] = []

    class _RecordingCursor:
        async def execute(self, sql, *params):
            captured.append(str(sql))

        async def fetchall(self):
            return []

        async def fetchone(self):
            # The query text is the last statement captured; recording it
            # makes any schema probe visible in the assertions below rather
            # than letting it silently take the "absent" path.
            fetchone_calls.append(captured[-1] if captured else "<no statement yet>")
            return None

    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(_RecordingCursor()))
    conn.commit = AsyncMock()
    backend = MariadbBackend(
        _FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    )

    await backend.open()

    update_bodies = _journal_trigger_bodies(*captured)
    assert update_bodies, "the provisioning path emitted no fed_journal_update DDL"
    _assert_journal_update_shape(update_bodies)

    # open() issues exactly one fetchone() call: the M8 embedding-column
    # dimension probe in _ensure_embedding_column_dim. Any other fetchone
    # (e.g. a schema existence check that should use fetchall) is a regression.
    assert len(fetchone_calls) == 1, f"open() now probes via fetchone(): {fetchone_calls}"
    assert "information_schema.COLUMNS" in fetchone_calls[0], (
        "the only allowed fetchone is the embedding-column dimension probe"
    )

    for expected in ("fed_embedding_insert", "fed_embedding_update", "fed_embedding_delete"):
        match = re.search(
            rf"CREATE TRIGGER {expected} .*?ON memory_embeddings", " ".join(captured), re.S | re.I
        )
        assert match, (
            f"the separate_embeddings path must create {expected} on memory_embeddings"
        )


def test_mariadb_migration_0074_and_embedding_helper_match_helper_shape() -> None:
    """Static guard: the 0074 migration and the live provisioning path match.

    The migration file is what ordered runners apply on existing databases;
    the live path (``_ensure_mysql_federation_journal(separate_embeddings=True)``)
    is what fresh nodes get. Both must define the same embedding-free update
    trigger (the 0072 shape, column-scoped, with the metadata/content split)
    and the same three ``memory_embeddings`` triggers, or upgraded and fresh
    databases diverge in journal behaviour.

    The live-path SQL is captured by driving the real provisioning function
    with a recording cursor, so this test is a true static guard: if the
    inline logic drifts from the migration file, the captured DDL will not
    match.
    """
    import asyncio

    from mnemos.persistence.mysql import _ensure_mysql_federation_journal

    class _RecordingCursor:
        def __init__(self):
            self.statements: list[str] = []

        async def execute(self, sql, *params):
            self.statements.append(str(sql))

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

    class _RecordingConn:
        def __init__(self):
            self.cursor_obj = _RecordingCursor()

        def cursor(self):
            return self.cursor_obj

    conn = _RecordingConn()
    asyncio.run(_ensure_mysql_federation_journal(conn, separate_embeddings=True))
    live_sql = "\n".join(conn.cursor_obj.statements)

    migration_sql = _MARIADB_0074_MIGRATION.read_text()

    # Both live-path and migration-path update triggers must carry the
    # embedding-free predicate and the 0072 metadata/content split.
    _assert_journal_update_shape(_journal_trigger_bodies(live_sql))
    _assert_journal_update_shape(_journal_trigger_bodies(migration_sql))

    # Both paths must provision event_kind and its index *before* the
    # journal triggers that write them. Both use "ADD COLUMN IF NOT EXISTS"
    # and "CREATE INDEX IF NOT EXISTS" (MariaDB syntax), so the assertions
    # match the exact DDL emitted by the live path and the migration file.
    for label, sql in (("live path", live_sql), ("0074 migration", migration_sql)):
        assert "ADD COLUMN IF NOT EXISTS event_kind VARCHAR(16) DEFAULT 'content'" in sql, (
            f"{label}: event_kind column missing or not idempotent"
        )
        assert "CREATE INDEX IF NOT EXISTS idx_fed_changes_memory_event" in sql, (
            f"{label}: event_kind index missing or not idempotent"
        )
        # The ALTER/index must precede the 0072-shape update trigger (the one
        # that writes event_kind in its INSERT).
        alter_pos = sql.index("ADD COLUMN IF NOT EXISTS event_kind")
        first_update_trigger = sql.index("CREATE TRIGGER fed_journal_update AFTER UPDATE OF")
        assert alter_pos < first_update_trigger, (
            f"{label}: event_kind must be provisioned before the triggers that write it"
        )

    # The shared helper defines the three embedding triggers; the live path
    # must include them (it appends the helper), and 0074 must carry the
    # same three so ordered and fresh nodes end up identical.
    _assert_embedding_triggers_present(_MARIADB_EMBEDDING_HELPER.read_text(), "helper file")
    _assert_embedding_triggers_present(live_sql, "live helper path")
    _assert_embedding_triggers_present(migration_sql, "0074 migration")


@pytest.mark.asyncio
async def test_mariadb_insert_memory_uses_mariadb_vector_constructor() -> None:
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    captured: list[tuple[str, tuple[object, ...]]] = []

    async def execute(sql, params):
        captured.append((sql, tuple(params)))
        cursor.rowcount = 1

    cursor.execute = AsyncMock(side_effect=execute)
    tx = _tx_for_cursor(cursor)

    result = await repo.insert_memory(
        tx,
        memory_id="mem1",
        content="hello",
        category="facts",
        subcategory=None,
        metadata_json="{}",
        quality_rating=3,
        owner_id="alice",
        namespace="ns1",
        permission_mode=600,
        source_model=None,
        source_provider=None,
        source_session=None,
        source_agent=None,
        verbatim_content="hello",
        embedding=[0.1, 0.2, 0.3],
        created=None,
        updated=None,
    )

    memory_sql = " ".join(str(captured[0][0]).split()).lower()
    embedding_sql = " ".join(str(captured[1][0]).split()).lower()
    assert result == "INSERT 0 1"
    assert len(captured) == 2
    assert "insert into memories" in memory_sql
    assert "embedding" not in memory_sql
    assert "insert into memory_embeddings(memory_id, embedding)" in embedding_sql
    assert "values (%s, vec_fromtext(%s))" in embedding_sql
    assert "to_vector" not in embedding_sql
    assert "vector_distance" not in embedding_sql
    assert captured[1][1] == ("mem1", "[0.1000000,0.2000000,0.3000000]")


@pytest.mark.asyncio
async def test_mariadb_semantic_search_uses_mariadb_vector_distance() -> None:
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    cursor.fetchall = AsyncMock(return_value=[])
    captured: dict[str, object] = {}

    async def execute(sql, params):
        captured["sql"] = sql
        captured["params"] = tuple(params)

    cursor.execute = AsyncMock(side_effect=execute)
    tx = _tx_for_cursor(cursor)

    await repo.semantic_search(
        tx,
        embedding=[0.1, 0.2, 0.3],
        limit=7,
        visibility=_visibility(),
        boost_recency=False,
    )

    sql = " ".join(str(captured["sql"]).split()).lower()
    assert "join memory_embeddings me on me.memory_id = m.id" in sql
    assert "vec_distance_cosine(me.embedding, vec_fromtext(%s)) as rank_score" in sql
    assert "order by rank_score asc" in sql
    assert "m.embedding" not in sql
    assert "to_vector" not in sql
    assert "vector_distance" not in sql
    assert captured["params"] == ("[0.1000000,0.2000000,0.3000000]", "alice", "ns1", 7)


@pytest.mark.asyncio
async def test_mariadb_upsert_embedding_uses_mariadb_vector_constructor() -> None:
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    captured: dict[str, object] = {}

    async def execute(sql, params):
        captured["sql"] = sql
        captured["params"] = tuple(params)

    cursor.execute = AsyncMock(side_effect=execute)
    tx = _tx_for_cursor(cursor)

    await repo.upsert_memory_embedding(tx, "mem1", [0.1, 0.2, 0.3])

    sql = " ".join(str(captured["sql"]).split()).lower()
    assert "insert into memory_embeddings(memory_id, embedding)" in sql
    assert "on duplicate key update embedding = vec_fromtext(%s)" in sql
    assert "vec_fromtext(%s)" in sql
    assert "to_vector" not in sql
    assert "vector_distance" not in sql
    assert captured["params"] == (
        "mem1",
        "[0.1000000,0.2000000,0.3000000]",
        "[0.1000000,0.2000000,0.3000000]",
    )


@pytest.mark.asyncio
async def test_mariadb_federation_feed_reads_join_table_embedding() -> None:
    from mnemos.persistence.federation_journal import _current_states

    repo = MariadbFederationRepository()
    fetchall = AsyncMock(return_value=[])
    ops = SimpleNamespace(dialect="mysql", fetchall=fetchall)
    assert await _current_states(ops, ["memory-one"], repo=repo, include_embedding=True) == {}
    query, memory_id = fetchall.call_args.args
    sql = " ".join(query.split()).lower()
    assert "left join memory_embeddings journal_embedding on journal_embedding.memory_id = m.id" in sql
    assert "vec_totext(journal_embedding.embedding) as journal_embedding_value" in sql
    assert "from_vector(m.embedding)" not in sql
    assert memory_id == "memory-one"


def test_mariadb_dsn_reuses_mysql_parser() -> None:
    dsn = "mariadb://user%40example:p%40ss@db.example:3307/mnemos"
    assert _parse_mariadb_dsn(dsn) == _parse_mysql_dsn(dsn)
    assert _parse_mariadb_dsn(dsn) == {
        "host": "db.example",
        "port": 3307,
        "db": "mnemos",
        "charset": "utf8mb4",
        "autocommit": False,
        "user": "user@example",
        "password": "p@ss",
    }


def test_mariadb_backend_flags_and_repositories() -> None:
    backend = MariadbBackend(None, SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    assert backend.supports_mariadb_vector is True
    assert backend.inline_embedding_searchable is True
    assert isinstance(backend.memories, MariadbMemoryRepository)


@pytest.mark.asyncio
async def test_mariadb_live_ping_when_dsn_configured() -> None:
    dsn = os.getenv("MARIADB_DSN")
    if not dsn:
        pytest.skip("MARIADB_DSN unset")
    pytest.importorskip("aiomysql", reason="aiomysql driver not installed")

    pool = await create_mariadb_pool(dsn)
    backend = MariadbBackend(pool, SimpleNamespace(database=SimpleNamespace(embedding_dim=768)))
    try:
        await backend.open()
        assert await backend.ping() is True
    finally:
        await backend.close()


def test_mariadb_branch_repository_is_mysql_compatible() -> None:
    """MariaDB inherits the branch surface from MySQL (NG-MN-14 pin).

    ``MariadbBackend`` extends ``MysqlBackend`` and wires the same
    ``memory_branches`` repository (``MariadbBranchRepository`` subclasses
    ``MysqlBranchRepository``), so the mysql branch round-trip in
    ``test_mysql_branches_live.py`` covers both dialects.  This pins
    that inheritance: if MariaDB ever diverges its branch repository,
    the parity matrix cell must move, not silently stay green.

    Verified by inspection (no live backend is constructed — the facade
    ``__init__`` expects a real pool/settings pair).
    """
    import inspect

    from mnemos.persistence.mysql import MysqlBranchRepository

    assert issubclass(MariadbBranchRepository, MysqlBranchRepository)
    init_source = inspect.getsource(MariadbBackend.__init__)
    assert "MariadbBranchRepository()" in init_source, (
        "MariadbBackend.__init__ must wire the branch repository"
    )
