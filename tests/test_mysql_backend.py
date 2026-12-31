from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from mnemos.persistence.base import (
    ACL_CAPABILITY,
    AGENT_IDENTITY_CAPABILITY,
    ALL_CAPABILITIES,
    AUDIT_CAPABILITY,
    CONSULTATIONS_CAPABILITY,
    CORE_CAPABILITY,
    EXPORT_SNAPSHOT_CAPABILITY,
    FEDERATION_CAPABILITY,
    OAUTH_CAPABILITY,
    PINAKES_RECORDS_CAPABILITY,
    PINAKES_REVIEW_CAPABILITY,
    SESSIONS_CAPABILITY,
    SOURCE_INTAKE_CAPABILITY,
    RETRIEVAL_WEIGHT_CAPABILITY,
    STATE_CAPABILITY,
    ConsultationAuditRepository,
    ConsultationsRepository,
    CorePersistence,
)
from mnemos.persistence.mariadb import MariadbBackend
from mnemos.persistence.mysql import MysqlBackend, MysqlMemoryRepository
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope


pytestmark = pytest.mark.asyncio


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
        self.closed = False

    def acquire(self):
        return _AsyncPoolContext(self._conn)

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None


async def test_mysql_backend_advertises_implemented_capabilities_and_pings():
    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=(1,))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    backend = MysqlBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    # OAuth, GRAEAE consultations and the audit chain (MysqlAuditChainRepository,
    # 0075 chain tables) share the backend; this remains a strict subset of ALL.
    # Updated 2026-12-13 (V8-O08 J3): agent identity persistence (MysqlAgentIdentityRepository,
    # 0084 tables) joins the advertised set.
    assert backend.capabilities == {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
        CORE_CAPABILITY,
        STATE_CAPABILITY,
        FEDERATION_CAPABILITY,
        OAUTH_CAPABILITY,
        CONSULTATIONS_CAPABILITY,
        AUDIT_CAPABILITY,
        PINAKES_REVIEW_CAPABILITY,
        PINAKES_RECORDS_CAPABILITY,
        SESSIONS_CAPABILITY,
        EXPORT_SNAPSHOT_CAPABILITY,
    }
    # Updated 2026-12-09: the MySQL family now serves the ACL management
    # surface (MysqlAclRepository on the memory_acl schema from 0073), so
    # ACL joins the advertised set. It stays a separate capability outside
    # ALL_CAPABILITIES, exactly like on Postgres / Oracle / Db2.
    # Updated 2026-12-10 (V8-P02a): the compiled-record layer
    # (CompiledRecordAdapter on the 0082 tables) is served too, so the
    # family advertises the full base set plus ACL.
    # Updated 2026-12-13 (V8-O08 J3): agent identity persistence (0084 tables)
    # joins the advertised set.
    assert backend.capabilities == set(ALL_CAPABILITIES) | {
        ACL_CAPABILITY,
        AGENT_IDENTITY_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
    assert "acl" in backend.capabilities
    assert isinstance(backend, CorePersistence)
    assert await backend.ping() is True


async def test_mysql_and_mariadb_expose_consultations_facade():
    """MySQL/MariaDB implement the GRAEAE ``consultations`` capability.

    Updated 2026-12-03: this case previously asserted the opposite (and was
    marked xfail) because MysqlBackend exposed only ``.consultations_audit``
    and no ``ConsultationsRepository``. The MySQL family now ships a real
    ``MysqlConsultationsRepository`` (lineup/model resolution plus the
    owner-scoped user-facing read paths) wired as ``.consultations``, and
    ``.consultations_audit`` stays the separate audit-chain surface. The
    assertion is inverted rather than removed so a backend that drops the
    capability again is caught here.

    ``require_consultations_backend`` needs BOTH the capability and a
    ``.consultations`` attribute; a backend advertising one without the
    other would pass a capability-only check and then fail at the route.
    """
    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value=(1,))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    mysql = MysqlBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))
    mariadb = MariadbBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    for backend in (mysql, mariadb):
        assert CONSULTATIONS_CAPABILITY in backend.capabilities
        assert isinstance(backend.consultations, ConsultationsRepository)
        assert isinstance(backend.consultations_audit, ConsultationAuditRepository)
        # The user-facing surface and the audit surface are distinct repos.
        assert backend.consultations is not backend.consultations_audit


async def test_mysql_open_propagates_schema_provisioning_failure():
    cursor = MagicMock()
    cursor.execute = AsyncMock(side_effect=RuntimeError("ddl denied"))
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_AsyncCursorContext(cursor))
    backend = MysqlBackend(_FakePool(conn), SimpleNamespace(database=SimpleNamespace(embedding_dim=3)))

    with pytest.raises(RuntimeError, match="ddl denied"):
        await backend.open()


async def test_mysql_semantic_search_without_recency_uses_visibility_params_once():
    repo = MysqlMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    cursor.fetchall = AsyncMock(return_value=[])
    captured: dict[str, object] = {}

    async def execute(sql, params):
        captured["sql"] = sql
        captured["params"] = tuple(params)

    cursor.execute = AsyncMock(side_effect=execute)
    tx = _tx_for_cursor(cursor)
    embedder = MagicMock()
    embedder.embed.return_value = [0.25, 0.5, 0.75]

    with patch("mnemos.core.lifecycle.get_embedder", return_value=embedder, create=True):
        from mnemos.core import lifecycle

        embedding = lifecycle.get_embedder().embed("needle")

    await repo.semantic_search(
        tx,
        embedding=embedding,
        limit=7,
        visibility=VisibilityFilter(
            scope=VisibilityScope.OWN_ONLY,
            user_id="alice",
            namespace="ns1",
            group_ids=frozenset(),
        ),
        boost_recency=False,
    )

    sql = str(captured["sql"])
    compact_sql = " ".join(sql.split()).lower()
    params = captured["params"]

    assert "recency" not in compact_sql
    assert "timestampdiff" not in compact_sql
    assert "created_at" not in compact_sql
    assert compact_sql.count("vector_distance(m.embedding, to_vector(%s), 'cosine')") == 1
    assert "vec_fromtext" not in compact_sql
    assert "vec_distance_cosine" not in compact_sql
    assert "where" in compact_sql
    assert "m.owner_id = cast(%s as binary) and m.namespace = cast(%s as binary)" in compact_sql
    assert "order by rank_score asc" in compact_sql
    assert params == ("[0.25,0.5,0.75]", "alice", "ns1", 7)
    assert len(params) == 4
    assert params[1:3] == ("alice", "ns1")
    embedder.embed.assert_called_once_with("needle")


async def test_mysql_fetch_memory_context_tolerates_non_root_without_namespace(monkeypatch):
    """Regression: ``fetch_memory_context`` must not assume ``user.namespace``.

    The method is typed ``user: Any`` and is reachable with a duck-typed
    caller (the Db2/Oracle siblings already defend with ``getattr``).
    Dereferencing ``user.namespace`` directly raised ``AttributeError`` for
    any non-root caller that omitted the field instead of falling back to
    ``"default"``.
    """
    from mnemos.core import lifecycle

    async def _fake_embedding(_query):
        return [0.1, 0.2, 0.3]

    monkeypatch.setattr(lifecycle, "_get_embedding", _fake_embedding)

    repo = MysqlMemoryRepository()
    captured: dict[str, object] = {}

    async def _fake_semantic_search(tx, *, embedding, limit, visibility):
        captured["visibility"] = visibility
        captured["limit"] = limit
        return [{"id": "m1", "content": "ctx", "namespace": "default"}]

    monkeypatch.setattr(repo, "semantic_search", _fake_semantic_search)

    user = SimpleNamespace(user_id="bob", group_ids=[], role="user")  # no .namespace
    rows = await repo.fetch_memory_context(SimpleNamespace(), "needle", user, limit=3)

    assert rows == [{"id": "m1", "content": "ctx", "namespace": "default"}]
    vis = captured["visibility"]
    assert isinstance(vis, VisibilityFilter)
    assert vis.scope is VisibilityScope.READABLE
    assert vis.user_id == "bob"
    # Fallback is "default" — not None (which would raise in for_read) and
    # not silently dropped.
    assert vis.namespace == "default"
    assert captured["limit"] == 3


async def test_mysql_fetch_memory_context_root_reads_cross_tenant(monkeypatch):
    """Root keeps the cross-tenant read; the vault subtraction still applies."""
    from mnemos.core import lifecycle

    async def _fake_embedding(_query):
        return [0.1, 0.2, 0.3]

    monkeypatch.setattr(lifecycle, "_get_embedding", _fake_embedding)

    repo = MysqlMemoryRepository()
    captured: dict[str, object] = {}

    async def _fake_semantic_search(tx, *, embedding, limit, visibility):
        captured["visibility"] = visibility
        return []

    monkeypatch.setattr(repo, "semantic_search", _fake_semantic_search)

    root = SimpleNamespace(user_id="root", group_ids=[], role="root", namespace="root-ns")
    await repo.fetch_memory_context(SimpleNamespace(), "needle", root, limit=5)

    vis = captured["visibility"]
    assert vis.scope is VisibilityScope.ROOT_BYPASS
    assert vis.namespace is None


async def test_mysql_fenced_set_reports_fence_match_not_rowcount() -> None:
    """The MySQL fenced set reports from a locking probe, not UPDATE rowcount.

    MySQL reports affected-rows 0 when an UPDATE assigns the identical
    value (re-apply case). The ABC contract says True means the fence
    matched, so the implementation probes first and writes regardless.
    """
    repo = MysqlMemoryRepository()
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
    cursor.rowcount = 0  # UPDATE with identical value: 0 rows changed

    tx = _tx_for_cursor(cursor)

    # Fence matched: the probe returns the ID, and the UPDATE runs.
    fetch_results.append(("mem1",))
    result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert result is True
    assert len(calls) == 2
    probe_sql = " ".join(calls[0][0].split()).lower()
    update_sql = " ".join(calls[1][0].split()).lower()
    assert "select id from memories" in probe_sql
    assert "for update" in probe_sql
    assert "content_hash = %s" in probe_sql
    assert "deleted_at is null" in probe_sql
    assert "update memories set embedding" in update_sql
    assert "to_vector(%s)" in update_sql
    assert calls[0][1] == ("mem1", "rev-1")
    assert calls[1][1] == ("[0.100000001,0.200000003,0.300000012]", "mem1", "rev-1")

    # Fence mismatched: no row is returned and no UPDATE runs.
    calls.clear()
    fetch_results.append(None)
    result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
    assert result is False
    assert len(calls) == 1, "a fenced-out write must not touch the table"


async def test_mysql_fenced_set_reads_dict_cursor_row() -> None:
    """A dict-cursor probe returns the selected memory ID."""
    repo = MysqlMemoryRepository()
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
    assert len(calls) == 2, "dict-cursor match must still run the UPDATE"


async def test_mysql_fenced_clear_reports_fence_match_not_rowcount() -> None:
    """The MySQL fenced clear reports from a locking probe, not UPDATE rowcount.

    MySQL reports 0 affected rows when embedding is already NULL. The ABC
    contract requires True on a fence match regardless of prior state.
    """
    repo = MysqlMemoryRepository()
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []
    fetch_results: list[object] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    async def fetchone():
        return fetch_results.pop(0)

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(side_effect=fetchone)
    cursor.rowcount = 0  # embedding already NULL: UPDATE changes 0 rows

    tx = _tx_for_cursor(cursor)

    fetch_results.append(("mem1",))
    result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert result is True
    assert len(calls) == 2
    probe_sql = " ".join(calls[0][0].split()).lower()
    update_sql = " ".join(calls[1][0].split()).lower()
    assert "select id from memories" in probe_sql
    assert "for update" in probe_sql
    assert "update memories set embedding = null" in update_sql
    assert "content_hash = %s" in update_sql
    assert "deleted_at is null" in update_sql
    assert calls[0][1] == ("mem1", "rev-1")
    assert calls[1][1] == ("mem1", "rev-1")

    calls.clear()
    fetch_results.append(None)
    result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
    assert result is False
    assert len(calls) == 1, "a fenced-out clear must not update anything"


@pytest.mark.parametrize("operation", ["set", "clear"])
async def test_mysql_fenced_mutation_holds_revision_lock(operation: str) -> None:
    repo = MysqlMemoryRepository()
    repo._expected_embedding_dim = 3
    cursor = MagicMock()
    lock = asyncio.Lock()
    writer_started = asyncio.Event()
    state = {"revision": "rev-1", "written": False}
    locked = False
    writer = None

    async def change_revision():
        writer_started.set()
        async with lock:
            state["revision"] = "rev-2"

    async def execute(sql, params):
        nonlocal locked, writer
        if sql.lstrip().upper().startswith("SELECT"):
            if "FOR UPDATE" in sql.upper():
                await lock.acquire()
                locked = True
            writer = asyncio.create_task(change_revision())
            await writer_started.wait()
            await asyncio.sleep(0)
        else:
            state["written"] = state["revision"] == params[-1]

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(return_value=("mem1",))
    tx = _tx_for_cursor(cursor)
    try:
        if operation == "set":
            result = await repo.set_memory_embedding_if_revision(tx, "mem1", [0.1, 0.2, 0.3], expected_revision="rev-1")
        else:
            result = await repo.clear_memory_embedding_if_revision(tx, "mem1", expected_revision="rev-1")
        assert result is True
        assert state["written"] is True
        assert state["revision"] == "rev-1"
    finally:
        if locked:
            lock.release()
        if writer is not None:
            await writer
    assert state["revision"] == "rev-2"


async def test_mysql_update_memory_projects_committed_revision(monkeypatch) -> None:
    """``update_memory`` must expose the committed ``content_hash`` (CROSS-T02).

    ``get_memory`` uses a fixed SELECT list that omits ``content_hash`` (unlike
    the ``MEMORY_COLS`` backends), so the route could not read the committed
    revision off the post-write row: it would fall back to an extra read, and a
    bare row would expose no revision at all. ``update_memory`` therefore reads
    the committed revision back in the same transaction and injects it into the
    returned row image. MariaDB inherits this method, so both engines agree.
    """
    repo = MysqlMemoryRepository()
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []
    fetch_results: list[object] = []

    async def execute(sql, params):
        calls.append((str(sql), tuple(params)))

    async def fetchone():
        return fetch_results.pop(0)

    cursor.execute = AsyncMock(side_effect=execute)
    cursor.fetchone = AsyncMock(side_effect=fetchone)
    cursor.rowcount = 1
    tx = _tx_for_cursor(cursor)
    # Version history has its own tests (test_version_snapshot_mixin.py); it is
    # switched off here the way an import switches it off.
    tx._suppress_version_snapshot = True

    base_row = {"id": "mem1", "content": "bravo revision text"}

    async def _fake_get(tx, memory_id, *, visibility, include_archived=False):
        return dict(base_row)

    monkeypatch.setattr(repo, "get_memory", _fake_get)

    # The post-UPDATE revision read returns the committed hash.
    fetch_results.append({"content_hash": "a" * 64})
    vis = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id="root", group_ids=(), namespace=None)
    row = await repo.update_memory(tx, "mem1", visibility=vis, fields={"content": "bravo revision text"})

    assert row is not None
    assert row["content_hash"] == "a" * 64, (
        "update_memory must inject the committed content_hash for the route's CROSS-T02 fence capture"
    )
    # The UPDATE ran, then a same-transaction SELECT read the revision back.
    update_sql = " ".join(calls[0][0].split()).lower()
    rev_sql = " ".join(calls[1][0].split()).lower()
    assert update_sql.startswith("update memories m set")
    assert update_sql.count("content_hash = %s") == 1, (
        "the content write must keep content_hash current exactly once — a "
        "duplicate assignment binds the hash twice into one UPDATE"
    )
    # The UPDATE actually writes the new content's hash (not a stale value)
    # in a single bind, so the same-transaction read-back sees this write.
    from mnemos.persistence.mysql import _content_hash

    update_params = calls[0][1]
    assert update_params.count(_content_hash("bravo revision text")) == 1, (
        "the UPDATE must bind the committed hash exactly once"
    )
    assert "select content_hash from memories" in rev_sql
    assert "deleted_at is null" in rev_sql


async def test_mysql_update_memory_non_content_write_skips_revision_read(monkeypatch) -> None:
    """A write that does not touch content keeps the inherited row image as-is."""
    repo = MysqlMemoryRepository()
    cursor = MagicMock()
    calls: list[tuple[str, tuple[object, ...]]] = []
    cursor.execute = AsyncMock(side_effect=lambda sql, params: calls.append((str(sql), tuple(params))))
    cursor.fetchone = AsyncMock()
    cursor.rowcount = 1
    tx = _tx_for_cursor(cursor)

    base_row = {"id": "mem1", "content": "unchanged text"}

    async def _fake_get(tx, memory_id, *, visibility, include_archived=False):
        return dict(base_row)

    monkeypatch.setattr(repo, "get_memory", _fake_get)

    vis = VisibilityFilter(scope=VisibilityScope.ROOT_BYPASS, user_id="root", group_ids=(), namespace=None)
    row = await repo.update_memory(tx, "mem1", visibility=vis, fields={"quality_rating": 4})

    assert row is not None and "content_hash" not in row
    # Only the UPDATE — no revision SELECT for a non-content write.
    assert len(calls) == 1
    assert "select content_hash from memories" not in calls[0][0].lower()
    cursor.fetchone.assert_not_called()
