from __future__ import annotations

import os
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from pathlib import Path

from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    SOURCE_INTAKE_CAPABILITY,
    RETRIEVAL_WEIGHT_CAPABILITY,
    ALL_CAPABILITIES,
)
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
async def test_mariadb_backend_advertises_agent_identity_capability() -> None:
    """MariaDB advertises the agent identity capability it implements.

    ``MariadbBackend`` inherits the agent identity surface from the MySQL
    family (``MysqlAgentIdentityRepository`` on the 0084 tables), so its
    advertised set must include ``AGENT_IDENTITY_CAPABILITY`` (the
    ``"agent_identities"`` capability) alongside ``ACL_CAPABILITY`` — the
    same assertion the MySQL backend test makes for ``MysqlBackend``.
    """
    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=(1,))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    backend = MariadbBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    assert AGENT_IDENTITY_CAPABILITY in backend.capabilities
    assert AGENT_IDENTITY_CAPABILITY == "agent_identities"
    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }


@pytest.mark.asyncio
async def test_mariadb_open_propagates_schema_provisioning_failure() -> None:
    cursor = MagicMock()
    cursor.execute = AsyncMock(side_effect=RuntimeError("ddl denied"))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    backend = MariadbBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    with pytest.raises(RuntimeError, match="ddl denied"):
        await backend.open()


_MARIADB_EMBEDDING_HELPER = (
    Path(__file__).resolve().parents[1]
    / "mnemos"
    / "db_migrations"
    / "mariadb_helpers"
    / "federation_journal_mariadb_embeddings.sql"
)
_MARIADB_0074_MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "mnemos"
    / "db_migrations"
    / "migrations_mariadb"
    / "0074_federation_journal_no_embedding_compare.sql"
)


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
        for match in re.finditer(
            r"CREATE TRIGGER (?:IF NOT EXISTS )?fed_journal_update(?:_scope)? AFTER UPDATE OF .*?\nEND;?",
            text, re.S,
        ):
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
            "the update trigger must not compare the non-existent memories.embedding column on MariaDB"
        )
        of_clause = re.search(r"AFTER UPDATE OF ([^\n]+?) ON memories", body)
        assert of_clause, "the update trigger is not column-scoped"
        columns = {c.strip() for c in of_clause.group(1).split(",")}
        assert "embedding" not in columns, f"embedding is not a memories column on MariaDB: {sorted(columns)}"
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
                "the trigger must not insert event_kind='metadata' rows; metadata-only writes append nothing"
            )


def _assert_embedding_triggers_present(text: str, label: str) -> None:
    for expected in ("fed_embedding_insert", "fed_embedding_update", "fed_embedding_delete"):
        match = re.search(
            rf"CREATE TRIGGER (?:IF NOT EXISTS )?{expected}(?:_scope)? .*?ON memory_embeddings", text, re.S | re.I
        )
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
            if "GET_LOCK" in captured[-1]:
                return (1,)
            if "SELECT COLLATION_NAME" in captured[-1]:
                return ("utf8mb4_bin", "utf8mb4_bin")
            return None

    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(_RecordingCursor()))
    conn.commit = AsyncMock()
    backend = MariadbBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    await backend.open()

    update_bodies = _journal_trigger_bodies(*captured)
    assert update_bodies, "the provisioning path emitted no fed_journal_update DDL"
    _assert_journal_update_shape(update_bodies)

    # open() issues seven fetchone() calls: the schema lock, the five Pinakes slug and namespace
    # collation probes, then the M8 embedding-column dimension probe in
    # _ensure_embedding_column_dim. Any other fetchone (e.g. a schema
    # existence check that should use fetchall) is a regression.
    assert len(fetchone_calls) == 7, f"open() now probes via fetchone(): {fetchone_calls}"
    assert all("SELECT COLLATION_NAME" in sql for sql in fetchone_calls[1:6])
    assert "GET_LOCK" in fetchone_calls[0]
    assert "information_schema.COLUMNS" in fetchone_calls[6], (
        "the last allowed fetchone is the embedding-column dimension probe"
    )

    for expected in ("fed_embedding_insert", "fed_embedding_update", "fed_embedding_delete"):
        match = re.search(rf"CREATE TRIGGER IF NOT EXISTS {expected}_scope .*?ON memory_embeddings", " ".join(captured))
        assert match, f"the separate_embeddings path must create {expected} on memory_embeddings"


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

        async def fetchall(self):
            return []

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
        assert "ADD COLUMN IF NOT EXISTS event_kind VARCHAR(16) COLLATE utf8mb4_unicode_ci DEFAULT 'content'" in sql, (
            f"{label}: event_kind column missing or not idempotent"
        )
        assert "CREATE INDEX IF NOT EXISTS idx_fed_changes_memory_event" in sql, (
            f"{label}: event_kind index missing or not idempotent"
        )
        # The ALTER/index must precede the 0072-shape update trigger (the one
        # that writes event_kind in its INSERT).
        alter_pos = sql.index("ADD COLUMN IF NOT EXISTS event_kind")
        first_update_trigger = re.search(
            r"CREATE TRIGGER (?:IF NOT EXISTS )?fed_journal_update(?:_scope)? AFTER UPDATE OF", sql
        ).start()
        assert alter_pos < first_update_trigger, (
            f"{label}: event_kind must be provisioned before the triggers that write it"
        )

    # Both provisioning paths use the same marker-aware vector triggers.
    helper = _MARIADB_EMBEDDING_HELPER.read_text()
    _assert_embedding_triggers_present(helper, "helper file")
    assert helper.count("secret_vaulted") >= 3
    for statement in conn.cursor_obj.statements:
        if "CREATE TRIGGER IF NOT EXISTS fed_embedding_" in statement:
            assert "secret_vaulted" in statement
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
    # Version history has its own tests (test_version_snapshot_mixin.py); it is
    # switched off here the way an import switches it off.
    tx._suppress_version_snapshot = True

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
    assert "on duplicate key update embedding = vec_fromtext(%s)" in embedding_sql
    assert "to_vector" not in embedding_sql
    assert "vector_distance" not in embedding_sql
    vector = "[0.100000001,0.200000003,0.300000012]"
    assert captured[1][1] == ("mem1", vector, vector)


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
    assert captured["params"] == ("[0.100000001,0.200000003,0.300000012]", "alice", "ns1", 7)


@pytest.mark.asyncio
async def test_mariadb_upsert_embedding_uses_mariadb_vector_constructor() -> None:
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    cursor.execute = AsyncMock(side_effect=execute)
    tx = _tx_for_cursor(cursor)

    await repo.upsert_memory_embedding(tx, "mem1", [0.1, 0.2, 0.3])

    # The upsert is ONE statement: the existence-gated INSERT ... SELECT
    # with the vector write in the ON DUPLICATE KEY UPDATE clause. There
    # is no second ``UPDATE memories SET updated = NOW(6)`` stamp — an
    # embedding-only refresh must not look like a fresh content mutation
    # (no other backend stamps ``memories.updated`` on this path), and the
    # gated SELECT is the existence guard by itself.
    assert len(calls) == 1
    insert_sql = " ".join(calls[0][0].split()).lower()
    assert "insert into memory_embeddings(memory_id, embedding)" in insert_sql
    assert "on duplicate key update embedding = vec_fromtext(%s)" in insert_sql
    assert "vec_fromtext(%s)" in insert_sql
    assert "to_vector" not in insert_sql
    assert "vector_distance" not in insert_sql
    # Pin that no statement touches ``memories`` (no timestamp bump, no
    # mirror write): the vector lands only in the join table.
    assert "update memories" not in insert_sql
    assert "set updated" not in insert_sql
    # Updated for CROSS-T02: the unconditional upsert is now an
    # existence-gated INSERT ... SELECT (same shape as the fenced set,
    # minus the revision predicate) so an upsert for an absent memory is
    # a clean no-op and can never leave a join row without its memory.
    # The id is supplied by ``SELECT m.id`` and bound in the WHERE gate,
    # so the bind order is (vector, id, vector) rather than the former
    # (id, vector, vector) VALUES form. The constructor assertions above
    # are unchanged.
    assert "select m.id, vec_fromtext(%s) from memories m" in insert_sql
    assert "where m.id = %s and m.deleted_at is null" in insert_sql
    assert calls[0][1] == (
        "[0.100000001,0.200000003,0.300000012]",
        "mem1",
        "[0.100000001,0.200000003,0.300000012]",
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


@pytest.mark.asyncio
async def test_mariadb_fenced_set_reports_fence_match_not_rowcount() -> None:
    """The fenced set returns True on a fence match even when the write changes nothing.

    The fenced write runs behind a ``SELECT ... FOR UPDATE`` probe of the
    live ``memories`` revision (so the locked row cannot change out from
    under it), then replaces the join row with a ``DELETE`` followed by an
    upsert. The probe is the fence: the write itself never re-checks
    ``content_hash``, so it must not be issued unless the probe matched. The
    ABC contract says ``True`` means the fence matched; callers must not see
    "already current" misreported as "fenced out", so the result comes from
    the locking probe, never from the write's rowcount.
    """
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []
    fetch_results: list[object] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    async def fetchone():
        return fetch_results.pop(0)

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(side_effect=fetchone)
    cursor.rowcount = 0  # a no-op write still reports 0 affected rows

    tx = _tx_for_cursor(cursor)

    # Fence matched: the probe returns the ID, the join row is replaced, and
    # the result is True despite rowcount being 0.
    fetch_results.append(("mem1",))
    result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert result is True
    assert len(calls) == 3
    probe_sql = " ".join(calls[0][0].split()).lower()
    delete_sql = " ".join(calls[1][0].split()).lower()
    insert_sql = " ".join(calls[2][0].split()).lower()
    assert "for update" in probe_sql
    assert "content_hash = %s" in probe_sql
    assert "deleted_at is null" in probe_sql
    assert "delete from memory_embeddings" in delete_sql
    assert "insert into memory_embeddings(memory_id, embedding)" in insert_sql
    assert "on duplicate key update embedding = vec_fromtext(%s)" in insert_sql
    assert calls[0][1] == ("mem1", "rev-1")
    assert calls[1][1] == ("mem1",)
    # The write params carry (id, vector, vector); rowcount is never consulted.
    assert calls[2][1][0] == "mem1"
    assert calls[2][1][1] == calls[2][1][2]

    # Fence mismatched: probe returns no row -> False and NO write runs.
    calls.clear()
    fetch_results.append(())
    result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert result is False
    assert len(calls) == 1, "a fenced-out write must not touch the join table"


@pytest.mark.asyncio
async def test_mariadb_fenced_set_reads_dict_cursor_row() -> None:
    """A dict cursor returns the selected ID, or None on a fence miss."""
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(return_value={"id": "mem1"})
    cursor.rowcount = 0

    tx = _tx_for_cursor(cursor)

    result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert result is True
    assert len(calls) == 3, "dict-cursor match must still write the vector"
    assert "select id from memories" in " ".join(calls[0][0].split()).lower()
    calls.clear()
    cursor.fetchone.return_value = None
    assert not await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_mariadb_fenced_clear_reports_fence_match_not_rowcount() -> None:
    """The fenced clear returns True on a fence match even when no row is deleted.

    A ``DELETE`` from ``memory_embeddings`` reports rowcount 0 when the
    join row was already absent. The ABC contract says ``True`` means the
    fence matched, so the implementation reports from the locking probe
    and deletes regardless of prior row presence.
    """
    repo = MariadbMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []
    fetch_results: list[object] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    async def fetchone():
        return fetch_results.pop(0)

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(side_effect=fetchone)
    cursor.rowcount = 0  # join row already absent: DELETE removes 0 rows

    tx = _tx_for_cursor(cursor)

    fetch_results.append(("mem1",))
    result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert result is True
    assert len(calls) == 2
    probe_sql = " ".join(calls[0][0].split()).lower()
    delete_sql = " ".join(calls[1][0].split()).lower()
    assert "for update" in probe_sql
    assert "delete from memory_embeddings" in delete_sql
    assert "content_hash = %s" in delete_sql, "the DELETE must carry the fence predicate, not just the probe"
    assert "deleted_at is null" in delete_sql
    assert calls[0][1] == ("mem1", "rev-1")
    assert calls[1][1] == ("mem1", "mem1", "rev-1")

    calls.clear()
    fetch_results.append(())
    result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert result is False
    assert len(calls) == 1, "a fenced-out clear must not delete anything"


@pytest.mark.asyncio
async def test_mariadb_fenced_clear_reads_dict_cursor_row() -> None:
    """A dict cursor returns the selected ID, or None on a fence miss."""
    repo = MariadbMemoryRepository()
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(return_value={"id": "mem1"})
    cursor.rowcount = 0

    tx = _tx_for_cursor(cursor)

    result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert result is True
    assert len(calls) == 2, "dict-cursor match must still delete the join row"
    assert "select id from memories" in " ".join(calls[0][0].split()).lower()
    calls.clear()
    cursor.fetchone.return_value = None
    assert not await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_mariadb_update_memory_binds_content_hash_once(monkeypatch) -> None:
    """The inherited MySQL ``update_memory`` writes ``content_hash`` exactly once.

    MariaDB inherits ``MysqlMemoryRepository.update_memory``. A content PATCH
    must keep ``content_hash`` current for the CROSS-T02 fence, but a duplicate
    ``content_hash = %s`` assignment would bind the hash twice into one UPDATE
    (four bind values for three placeholders is impossible, five for a
    duplicated pair is wrong). Pin the single assignment.
    """
    repo = MariadbMemoryRepository()
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(return_value={"content_hash": "b" * 64})
    cursor.rowcount = 1
    tx = _tx_for_cursor(cursor)
    # Version history has its own tests (test_version_snapshot_mixin.py); it is
    # switched off here the way an import switches it off.
    tx._suppress_version_snapshot = True

    async def _fake_get(tx, memory_id, *, visibility, include_archived=False):
        return {"id": "mem1", "content": "bravo revision text"}

    monkeypatch.setattr(repo, "get_memory", _fake_get)

    row = await repo.update_memory(tx, "mem1", visibility=_visibility(), fields={"content": "bravo revision text"})

    assert row is not None and row["content_hash"] == "b" * 64
    update_sql, update_params = calls[0]
    normalized = " ".join(update_sql.split()).lower()
    assert normalized.count("content_hash = %s") == 1, (
        "content_hash must be assigned exactly once in the UPDATE SET clause"
    )
    # The hash is bound once, so placeholder count and bind count agree.
    assert normalized.count("%s") == len(update_params), "every %s placeholder must have exactly one bound value"
    # The UPDATE actually writes the committed revision: the value bound for
    # content_hash is the hash of the new content (not a stale/absent value),
    # so the same-transaction read-back below sees THIS write's revision.
    from mnemos.persistence.mysql import _content_hash

    assert _content_hash("bravo revision text") in update_params, (
        "the UPDATE must bind the new content's hash so the fence sees the committed revision, not a stale one"
    )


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

    from tests.persistence._embedding_dim import live_settings

    pool = await create_mariadb_pool(dsn)
    backend = MariadbBackend(pool, await live_settings("mariadb", pool))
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
    assert "MariadbBranchRepository()" in init_source, "MariadbBackend.__init__ must wire the branch repository"


def _create_table_columns(ddl: str) -> list[str]:
    """Column names declared in a single CREATE TABLE body, in order."""
    body = ddl[ddl.index("(") + 1 : ddl.rindex(")")]
    columns: list[str] = []
    for line in body.splitlines():
        stripped = line.strip().rstrip(",")
        if not stripped or stripped.startswith(("--", "/*")):
            continue
        name = stripped.split()[0].strip('`"')
        if name.upper() in {"PRIMARY", "INDEX", "KEY", "UNIQUE", "CONSTRAINT", "FOREIGN", "CHECK"}:
            continue
        columns.append(name)
    return columns


def test_create_table_columns_ignores_constraints_and_quoted_names() -> None:
    """The DDL parser skips comments/constraints and unquotes identifiers."""
    ddl = """CREATE TABLE t (
        `id` VARCHAR(32) NOT NULL,
        -- a comment line
        score DECIMAL(10, 2),
        PRIMARY KEY (`id`),
        UNIQUE KEY uq_score (score),
        CONSTRAINT fk_id FOREIGN KEY (`id`) REFERENCES other (`id`)
    )"""
    assert _create_table_columns(ddl) == ["id", "score"]


@pytest.mark.parametrize(
    ("table_name", "attribute"),
    (
        pytest.param("sessions", "_DDL_SESSIONS", id="sessions"),
        pytest.param("session_messages", "_DDL_SESSION_MESSAGES", id="session_messages"),
        pytest.param(
            "session_memory_injections",
            "_DDL_SESSION_MEMORY_INJECTIONS",
            id="session_memory_injections",
        ),
    ),
)
def test_mariadb_session_table_columns_match_mysql(table_name: str, attribute: str) -> None:
    """MariaDB and MySQL session tables declare the same column sets."""
    from mnemos.persistence import mariadb as mariadb_mod
    from mnemos.persistence import mysql as mysql_mod

    mariadb_ddl = getattr(mariadb_mod, attribute)
    mysql_ddl = getattr(mysql_mod, attribute)
    assert set(_create_table_columns(mariadb_ddl)) == set(_create_table_columns(mysql_ddl))
    if table_name == "session_memory_injections":
        assert {"message_id", "relevance_score"} <= set(_create_table_columns(mariadb_ddl))


def test_mariadb_session_memory_injections_columns_match_mysql() -> None:
    """Offline schema parity for the shared session injection insert.

    ``mysql_sessions.py`` writes one column list (message_id and
    relevance_score included) on both MySQL and MariaDB, so the MariaDB
    override of the ``session_memory_injections`` CREATE TABLE must
    declare the same column set as MySQL's. A column missing here does
    not fail at open() — it surfaces live as a failed injection insert.
    """
    from mnemos.persistence import mariadb as mariadb_mod
    from mnemos.persistence import mysql as mysql_mod

    mysql_columns = _create_table_columns(mysql_mod._DDL_SESSION_MEMORY_INJECTIONS)
    mariadb_columns = _create_table_columns(mariadb_mod._DDL_SESSION_MEMORY_INJECTIONS)
    assert set(mariadb_columns) == set(mysql_columns), (
        f"MariaDB columns {sorted(mariadb_columns)} != MySQL columns {sorted(mysql_columns)}"
    )
    assert {"message_id", "relevance_score"} <= set(mariadb_columns)


def test_mariadb_session_memory_injections_upgrade_migration_is_additive() -> None:
    """The 0090 upgrade adds exactly the parity columns, re-runnably.

    Existing MariaDB installs created before the inline DDL carried
    message_id/relevance_score gain them from this migration (ordered
    runners) and from the open() backfill; ADD COLUMN IF NOT EXISTS keeps
    a replay a no-op, and nothing is dropped or rewritten.
    """
    path = (
        Path(__file__).resolve().parents[1]
        / "mnemos"
        / "db_migrations"
        / "migrations_mariadb"
        / "0090_session_memory_injections_message_relevance.sql"
    )
    sql = path.read_text(encoding="utf-8")
    added = re.findall(r"ADD\s+COLUMN\s+IF\s+NOT\s+EXISTS\s+`?(\w+)`?", sql, flags=re.IGNORECASE)
    assert added == ["message_id", "relevance_score"]
    # Tie the migration to the parity contract: every column it adds must
    # exist in MySQL's CREATE TABLE for the same table.
    from mnemos.persistence import mysql as mysql_mod

    mysql_columns = set(_create_table_columns(mysql_mod._DDL_SESSION_MEMORY_INJECTIONS))
    assert set(added) <= mysql_columns
    statements = "\n".join(line.split("--", 1)[0] for line in sql.splitlines()).upper()
    assert not re.search(r"\b(DROP|MODIFY|CHANGE|TRUNCATE|DELETE)\b", statements)


@pytest.fixture(autouse=True)
def _no_history_backfill(monkeypatch):
    """These tests drive ``open()`` with fake connections; the backfill has live tests."""
    from unittest.mock import AsyncMock

    monkeypatch.setattr("mnemos.persistence.version_snapshot.backfill_initial_versions", AsyncMock())
