"""CROSS-06: removing a peer removes the durable state that belongs to it.

A peer is not one row. The node also keeps durable state *about* a peer:
the journal cursor that says where the last pull stopped, the sync-log
rows of every pull attempt, the receive fence that rejects a replayed
inbound event (keyed by peer NAME) and, on the backends that keep them,
the consolidation tombstones (also keyed by peer NAME).

Removing only the peer row left that state behind:

* the cursor and the sync-log rows survived as orphans keyed to a peer
  that no longer exists -- and on the backends that declare a foreign key
  the sync-log rows were removed by the cascade while the others kept
  them, so the engines disagreed;
* the receive fence survived under the peer NAME, so a peer re-created
  under the same name inherited the old fence and rejected its own first
  inbound event;
* a sync that was in flight while the peer was removed could still write
  its cursor and its log row afterwards, resurrecting state for a peer
  that is gone.

The contract this file pins:

* the removal is atomic and covers BOTH keys of the peer -- the peer ID
  (cursor, sync log) and the peer NAME (receive fence, consolidation
  tombstones);
* the removal is bounded: rows scoped to another peer survive;
* a peer re-created under the same name starts with no fence, so its first
  inbound event is applied;
* a sync that is in flight when the peer is removed writes nothing.

The retention policy is explicit: no row scoped to a deleted peer is
retained. The sync log is peer-scoped, so it goes with the peer -- which
is what the ``ON DELETE CASCADE`` foreign key already does on the
backends that declare one, and the explicit delete keeps the remaining
backends at parity. A retained peer-scoped row could be misread as
belonging to a future peer that reuses the same name, so the audit trail
of a removal is the operator's own access log, not a leftover row in the
database.

The behavioural half runs against a real SQLite database. The six-engine
half pins the statements each engine sends, because no Oracle / Db2 /
MySQL / MariaDB / PostgreSQL server is available in this tree.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from urllib.parse import urlparse

import pytest
import pytest_asyncio

PEER_NAME = "peer-alpha"
OTHER_NAME = "peer-beta"


# ---------------------------------------------------------------------------
# Live SQLite: the behavioural contract
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def backend(tmp_path, monkeypatch):
    monkeypatch.setenv("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE", "0")
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    from mnemos.core import config as core_config

    core_config.reload_settings()
    from mnemos.persistence.sqlite import SqliteBackend

    instance = SqliteBackend(
        tmp_path / "peer-deletion-state.db",
        SimpleNamespace(database=SimpleNamespace(embedding_dim=3)),
    )
    await instance.open()
    try:
        yield instance
    finally:
        await instance.close()


async def _create_peer(backend, name: str):
    async with backend.transactional() as tx:
        return await backend.federation.create_peer(
            tx,
            name=name,
            base_url=f"https://{name}.example.com",
            auth_token="token",
            namespace_filter=None,
            category_filter=None,
            enabled=True,
            sync_interval_secs=300,
            compat_mode="strict",
        )


async def _seed_state(backend, peer_id: str, peer_name: str, *, sequence: int = 5) -> None:
    """Give the peer the durable state a real sync would have left."""
    from mnemos.persistence import sqlite as sqlite_backend

    async with backend.transactional() as tx:
        await backend.federation.create_sync_log(tx, peer_id, None)
        await sqlite_backend._execute(
            tx.conn,
            "INSERT INTO federation_peer_cursors (peer_id, cursor_value, filter_signature) "
            "VALUES (?, ?, ?)",
            (peer_id, "journal:2026-01-01T00:00:00|m-1", "sig"),
        )
        await sqlite_backend._execute(
            tx.conn,
            "INSERT INTO federation_receive_state "
            "(peer_name, remote_id, last_sequence, remote_updated, withdrawn) "
            "VALUES (?, ?, ?, ?, 0)",
            (peer_name, "remote-1", sequence, "2026-01-01T00:00:00+00:00"),
        )


async def _count(backend, sql: str, params: tuple) -> int:
    from mnemos.persistence import sqlite as sqlite_backend

    async with backend.transactional() as tx:
        row = await sqlite_backend._fetch_one(tx.conn, sql, params)
    if row is None:
        return 0
    return int(list(row.values())[0])


@pytest.mark.asyncio
async def test_removal_drops_the_peer_scoped_state_and_keeps_foreign_rows(backend):
    """The removal is bounded to the peer: its state goes, the rest stays."""
    peer = await _create_peer(backend, PEER_NAME)
    other = await _create_peer(backend, OTHER_NAME)
    peer_id = str(peer["id"])
    other_id = str(other["id"])

    await _seed_state(backend, peer_id, PEER_NAME)
    await _seed_state(backend, other_id, OTHER_NAME)

    async with backend.transactional() as tx:
        deleted = await backend.federation.delete_peer(tx, peer_id)
    assert deleted is True

    # The peer row itself is gone.
    async with backend.transactional() as tx:
        assert await backend.federation.get_peer(tx, peer_id) is None

    # Its own state is gone -- by peer ID and by peer NAME.
    assert await _count(backend, "SELECT COUNT(*) FROM federation_peer_cursors WHERE peer_id = ?", (peer_id,)) == 0
    assert await _count(backend, "SELECT COUNT(*) FROM federation_sync_log WHERE peer_id = ?", (peer_id,)) == 0
    assert (
        await _count(
            backend,
            "SELECT COUNT(*) FROM federation_receive_state WHERE peer_name = ?",
            (PEER_NAME,),
        )
        == 0
    )

    # Another peer's state is untouched.
    assert await _count(backend, "SELECT COUNT(*) FROM federation_peer_cursors WHERE peer_id = ?", (other_id,)) == 1
    assert await _count(backend, "SELECT COUNT(*) FROM federation_sync_log WHERE peer_id = ?", (other_id,)) == 1
    assert (
        await _count(
            backend,
            "SELECT COUNT(*) FROM federation_receive_state WHERE peer_name = ?",
            (OTHER_NAME,),
        )
        == 1
    )


@pytest.mark.asyncio
async def test_removal_of_an_unknown_peer_changes_nothing(backend):
    """An unknown peer id is reported, not treated as a cleanup."""
    peer = await _create_peer(backend, PEER_NAME)
    peer_id = str(peer["id"])
    await _seed_state(backend, peer_id, PEER_NAME)

    async with backend.transactional() as tx:
        deleted = await backend.federation.delete_peer(tx, "11111111-1111-1111-1111-111111111111")
    assert deleted is False
    assert await _count(backend, "SELECT COUNT(*) FROM federation_peer_cursors WHERE peer_id = ?", (peer_id,)) == 1


@pytest.mark.asyncio
async def test_same_name_recreation_accepts_its_first_event(backend):
    """A peer re-created under the same name starts with no fence.

    The receive fence is keyed by peer NAME, so it outlives the peer row
    that named it. A peer re-created under the same name would inherit
    that fence -- and the inherited fence is not merely stale, it is
    permanent: the fence holds the highest sequence this node ever
    accepted from that name, so every event of the new incarnation is
    rejected as a replay and the peer never syncs at all. The first
    inbound event of the re-created peer must be applied.
    """
    from mnemos.persistence import federation_journal as journal

    peer = await _create_peer(backend, PEER_NAME)
    peer_id = str(peer["id"])
    await _seed_state(backend, peer_id, PEER_NAME, sequence=5)

    async with backend.transactional() as tx:
        deleted = await backend.federation.delete_peer(tx, peer_id)
    assert deleted is True

    # The peer is registered again under the same name.
    recreated = await _create_peer(backend, PEER_NAME)
    assert str(recreated["id"]) != peer_id

    # The first inbound event of the new incarnation is applied. Its
    # sequence starts the new incarnation's own sequence space, so the
    # fence the old incarnation left behind would reject it.
    async with backend.transactional() as tx:
        accepted = await journal.accept_event(
            tx,
            PEER_NAME,
            "remote-1",
            sequence=1,
            remote_updated=datetime(2026, 1, 2, tzinfo=timezone.utc),
            withdrawn=False,
        )
    assert accepted is True, "the re-created peer must receive its first event"

    async with backend.transactional() as tx:
        from mnemos.persistence import sqlite as sqlite_backend

        fence = await sqlite_backend._fetch_one(
            tx.conn,
            "SELECT last_sequence FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?",
            (PEER_NAME, "remote-1"),
        )
    assert fence is not None
    assert int(fence["last_sequence"]) == 1


@pytest.mark.asyncio
async def test_removal_keeps_the_replica_content_rows(backend):
    """Only the sync state goes; the content this node holds stays.

    The replica rows are content, not sync state: a peer registered again
    under the same name re-pulls and updates them. Removing them would be
    a content decision, not a state cleanup.
    """
    from mnemos.persistence import sqlite as sqlite_backend

    peer = await _create_peer(backend, PEER_NAME)
    peer_id = str(peer["id"])
    await _seed_state(backend, peer_id, PEER_NAME)

    async with backend.transactional() as tx:
        await sqlite_backend._execute(
            tx.conn,
            "INSERT INTO memories (id, content, owner_id, namespace, federation_source) "
            "VALUES (?, ?, ?, ?, ?)",
            (f"fed:{PEER_NAME}:remote-1", "replica body", "owner-1", "default", PEER_NAME),
        )

    async with backend.transactional() as tx:
        deleted = await backend.federation.delete_peer(tx, peer_id)
    assert deleted is True

    assert (
        await _count(
            backend,
            "SELECT COUNT(*) FROM memories WHERE federation_source = ?",
            (PEER_NAME,),
        )
        == 1
    )


# ---------------------------------------------------------------------------
# The route: the removal goes through the repository
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def peer_client(tmp_path, monkeypatch):
    """A real SQLite backend behind the real DELETE route."""
    import httpx
    from fastapi import FastAPI

    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "3")
    monkeypatch.setenv("FEDERATION_ALLOW_INSECURE", "true")
    monkeypatch.setenv("FEDERATION_ALLOW_PRIVATE", "true")
    from mnemos.api import persistence_helpers
    from mnemos.api.dependencies import UserContext, get_current_user
    from mnemos.api.routes.federation import router as federation_router
    from mnemos.core import config
    from mnemos.persistence.sqlite import SqliteBackend

    monkeypatch.setattr(config, "_settings", None)

    settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=3))
    instance = SqliteBackend(tmp_path / "peer-deletion-route.db", settings)
    await instance.open()

    app = FastAPI()
    app.include_router(federation_router)

    async def _current_user():
        return UserContext(user_id="root", group_ids=[], role="root", namespace="root-ns", authenticated=True)

    app.dependency_overrides[get_current_user] = _current_user

    real = persistence_helpers.backend_or_503
    monkeypatch.setattr(persistence_helpers, "backend_or_503", lambda *a, **k: instance)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            yield client, instance
    finally:
        monkeypatch.setattr(persistence_helpers, "backend_or_503", real)
        await instance.close()


@pytest.mark.asyncio
async def test_the_route_removal_takes_the_peer_state_with_it(peer_client):
    """DELETE /v1/federation/peers/{id} leaves no peer-scoped row behind."""
    client, instance = peer_client

    async with instance.transactional() as tx:
        peer = await instance.federation.create_peer(
            tx,
            name=PEER_NAME,
            base_url="https://peer.example",
            auth_token="token",
            namespace_filter=None,
            category_filter=None,
            enabled=True,
            sync_interval_secs=300,
            compat_mode="strict",
        )
    peer_id = str(peer["id"])
    await _seed_state(instance, peer_id, PEER_NAME)

    resp = await client.delete(f"/v1/federation/peers/{peer_id}")
    assert resp.status_code == 204, resp.text

    assert await _count(instance, "SELECT COUNT(*) FROM federation_peer_cursors WHERE peer_id = ?", (peer_id,)) == 0
    assert await _count(instance, "SELECT COUNT(*) FROM federation_sync_log WHERE peer_id = ?", (peer_id,)) == 0
    assert (
        await _count(
            instance,
            "SELECT COUNT(*) FROM federation_receive_state WHERE peer_name = ?",
            (PEER_NAME,),
        )
        == 0
    )


@pytest.mark.asyncio
async def test_the_route_reports_an_unknown_peer(peer_client):
    """An unknown peer id is a 404, not a silent success."""
    client, _instance = peer_client

    resp = await client.delete("/v1/federation/peers/11111111-1111-1111-1111-111111111111")
    assert resp.status_code == 404, resp.text


# ---------------------------------------------------------------------------
# Live SQLite: a removal that races a sync
# ---------------------------------------------------------------------------


def _schema() -> dict:
    from mnemos._version import __version__
    from mnemos.domain.federation import _local_migrations_fingerprint

    parts = __version__.split(".")
    return {
        "mnemos_version": __version__,
        "schema_signature": f"{parts[0]}.{parts[1]}",
        "migrations_fingerprint": _local_migrations_fingerprint(),
        "embed_model": None,
        "embed_dim": None,
    }


class _FakePeer:
    """A fake peer whose feed request removes the peer mid-pull."""

    def __init__(self, rows: list[dict], *, on_feed=None):
        self.rows = sorted(rows, key=lambda r: (r["updated"], r["id"]))
        self._instants = {
            r["id"]: datetime.fromisoformat(str(r["updated"]).replace("Z", "+00:00")) for r in self.rows
        }
        self.on_feed = on_feed

    async def __call__(self, request):
        import httpx

        url = urlparse(str(request.url))
        if url.path.endswith("/v1/federation/schema"):
            return httpx.Response(200, json=_schema())
        if url.path.endswith("/v1/federation/fingerprint"):
            return httpx.Response(404, json={"detail": "no fingerprint endpoint"})
        if url.path.endswith("/v1/federation/feed"):
            if self.on_feed is not None:
                await self.on_feed()
            return httpx.Response(200, json=self._page(dict(request.url.params)))
        return httpx.Response(404, json={"detail": "not found"})

    def _page(self, params: dict) -> dict:
        from mnemos.domain.federation import _decode_feed_cursor, _encode_feed_cursor

        since = params.get("since")
        rows = self.rows
        if since:
            cursor = _decode_feed_cursor(since)
            rows = [
                r
                for r in rows
                if self._instants[r["id"]] > cursor.updated
                or (self._instants[r["id"]] == cursor.updated and r["id"] > cursor.memory_id)
            ]
        page = rows[:1]
        has_more = len(rows) > 1
        next_cursor = since
        if page:
            last = page[-1]
            next_cursor = _encode_feed_cursor(self._instants[last["id"]], last["id"])
        return {"memories": [dict(r) for r in page], "next_cursor": next_cursor, "has_more": has_more}


def _remote_row(memory_id: str, updated: datetime) -> dict:
    content = f"content {memory_id}"
    return {
        "id": memory_id,
        "content": content,
        "category": "facts",
        "subcategory": None,
        "metadata": {"source": "fake-peer"},
        "quality_rating": 75,
        "verbatim_content": content,
        "owner_id": "owner-1",
        "namespace": "default",
        "permission_mode": 644,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "created": updated.isoformat().replace("+00:00", "Z"),
        "updated": updated.isoformat().replace("+00:00", "Z"),
    }


@pytest.mark.asyncio
async def test_a_removal_during_a_sync_leaves_no_state_behind(backend, monkeypatch):
    """A sync that is in flight when the peer is removed writes nothing.

    The pull is the slow part of a sync: the peer row is read, the schema
    is checked, the log row is opened, and only then are the rows applied.
    A removal that lands in that window must not be undone by the sync:
    no cursor, no log row, no receive fence and no replica row may survive
    for a peer that is gone.
    """
    import httpx

    from mnemos.domain import federation as fed

    peer = await _create_peer(backend, PEER_NAME)
    peer_id = str(peer["id"])

    async def _remove_peer() -> None:
        async with backend.transactional() as tx:
            await backend.federation.delete_peer(tx, peer_id)

    feed = _FakePeer(
        [_remote_row("m-1", datetime(2026, 1, 1, tzinfo=timezone.utc))],
        on_feed=_remove_peer,
    )

    async def _safe_client(url, *, timeout=30.0, allow_private=False):
        return httpx.AsyncClient(transport=httpx.MockTransport(feed)), object()

    monkeypatch.setattr(fed, "make_safe_client", _safe_client)

    with pytest.raises(fed.FederationSyncError):
        await fed.sync_peer(backend, peer_id)

    assert await _count(backend, "SELECT COUNT(*) FROM federation_peer_cursors WHERE peer_id = ?", (peer_id,)) == 0
    assert await _count(backend, "SELECT COUNT(*) FROM federation_sync_log WHERE peer_id = ?", (peer_id,)) == 0
    assert (
        await _count(
            backend,
            "SELECT COUNT(*) FROM federation_receive_state WHERE peer_name = ?",
            (PEER_NAME,),
        )
        == 0
    )
    assert (
        await _count(
            backend,
            "SELECT COUNT(*) FROM memories WHERE federation_source = ?",
            (PEER_NAME,),
        )
        == 0
    )


# ---------------------------------------------------------------------------
# The six engines: the statements each one sends
# ---------------------------------------------------------------------------


class _Cursor:
    """An oracledb / ibm_db_dbi / aiomysql cursor: records every statement."""

    def __init__(
        self,
        calls: list[tuple[str, Any]],
        row: Any = None,
        close_log: list[Any] | None = None,
    ) -> None:
        self._calls = calls
        self._row = row
        self._close_log = close_log
        self.description = (("ID",), ("NAME",))
        self.rowcount = 1

    async def execute(self, sql: Any, params: Any = ()) -> "_Cursor":
        self._calls.append((" ".join(str(sql).split()), params))
        return self

    async def fetchone(self) -> Any:
        return self._row

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        if self._close_log is not None:
            self._close_log.append(self)

    async def __aenter__(self) -> "_Cursor":
        return self

    async def __aexit__(self, *exc_info) -> bool:
        return False


class _CM:
    """An async context manager wrapping one cursor (MySQL / MariaDB style)."""

    def __init__(self, cursor: _Cursor) -> None:
        self._cursor = cursor

    async def __aenter__(self) -> _Cursor:
        return self._cursor

    async def __aexit__(self, *exc_info: Any) -> bool:
        return False


class _AsyncFactory:
    """Serves both cursor styles used by the six engines.

    MySQL / MariaDB call ``async with tx.conn.cursor() as cursor`` -- ``cursor()``
    must therefore be an async context manager. Oracle / Db2 call
    ``await _call(conn.cursor)`` -- ``cursor()`` must therefore also be
    awaitable. Both forms yield the SAME cursor object, so the record of
    statements and the record of closes stay consistent across drivers.
    """

    def __init__(self, cursor: _Cursor) -> None:
        self._cursor = cursor

    async def __aenter__(self) -> _Cursor:
        return self._cursor

    async def __aexit__(self, *exc_info: Any) -> bool:
        return False

    def __await__(self) -> Any:
        async def _yield() -> _Cursor:
            return self._cursor

        return _yield().__await__()


class _Conn:
    def __init__(self, row: Any = None, close_log: list[Any] | None = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self._row = row
        self._close_log = close_log
        self.cursors_created: list[_Cursor] = []

    def cursor(self) -> Any:
        cursor = _Cursor(self.calls, self._row, self._close_log)
        self.cursors_created.append(cursor)
        return _AsyncFactory(cursor)


class _PgConn:
    """An asyncpg connection: one awaitable per call."""

    def __init__(self, row: Any = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self._row = row

    async def execute(self, sql: Any, *params: Any) -> str:
        self.calls.append((" ".join(str(sql).split()), params))
        return "DELETE 1"

    async def fetch(self, sql: Any, *params: Any) -> list[Any]:
        self.calls.append((" ".join(str(sql).split()), params))
        return []

    async def fetchrow(self, sql: Any, *params: Any) -> Any:
        self.calls.append((" ".join(str(sql).split()), params))
        return self._row


#: The peer-scoped state every engine has to remove, and the table it lives in.
PEER_SCOPED_TABLES = (
    "federation_sync_log",
    "federation_peer_cursors",
    "federation_receive_state",
)


async def _statements(backend_name: str) -> list[tuple[str, Any]]:
    """The statements ``delete_peer`` sends, for every engine."""
    row = ("peer-1", "peer-name")
    if backend_name == "postgres":
        from mnemos.persistence.postgres import PostgresFederationRepository, PostgresTransaction

        conn = _PgConn({"id": "peer-1", "name": "peer-name"})
        await PostgresFederationRepository().delete_peer(PostgresTransaction(conn, None), "peer-1")
        return conn.calls

    conn = _Conn(row)
    tx = SimpleNamespace(conn=conn)
    if backend_name == "mysql":
        from mnemos.persistence.mysql import MysqlFederationRepository

        await MysqlFederationRepository().delete_peer(tx, "peer-1")
    elif backend_name == "mariadb":
        from mnemos.persistence.mariadb import MariadbFederationRepository

        await MariadbFederationRepository().delete_peer(tx, "peer-1")
    elif backend_name == "oracle":
        from mnemos.persistence.oracle import OracleFederationRepository

        await OracleFederationRepository().delete_peer(tx, "peer-1")
    elif backend_name == "db2":
        from mnemos.persistence.db2 import Db2FederationRepository

        await Db2FederationRepository().delete_peer(tx, "peer-1")
    else:
        raise AssertionError(f"no fake for {backend_name}")
    return conn.calls


#: The engines whose schema keeps the consolidation tombstones as a side
#: table (the others record consolidation in-place on the row).
TOMBSTONE_ENGINES = ("oracle", "db2")

#: Every purge reports this exact, uniform set of state kinds -- that is the
#: parity contract. The backends that lack the side table report ``0`` for it
#: rather than omitting the key.
TOMBSTONE_KEY = "consolidation_tombstones"

ENGINES = ("postgres", "mysql", "mariadb", "oracle", "db2")


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", ENGINES)
async def test_every_engine_removes_the_peer_scoped_state(backend_name):
    """Each engine removes the cursor, the sync log and the receive fence."""
    statements = await _statements(backend_name)
    sql = [text.upper() for text, _ in statements]

    for table in PEER_SCOPED_TABLES:
        assert any(f"DELETE FROM {table.upper()}" in text for text in sql), (
            f"{backend_name} must remove the {table} rows of the peer"
        )
    assert any("DELETE FROM FEDERATION_PEERS" in text for text in sql), (
        f"{backend_name} must remove the peer row"
    )
    if backend_name in TOMBSTONE_ENGINES:
        assert any("DELETE FROM FEDERATION_CONSOLIDATION_TOMBSTONES" in text for text in sql)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", ENGINES)
async def test_every_engine_reports_the_same_tombstone_kind(backend_name):
    """Finding 2: the purge is parity-equivalent across all six engines.

    Every backend must report the same four state kinds. Oracle and Db2 keep
    consolidation tombstones in a side table and delete those rows; the other
    four record consolidation in-place (``memories.consolidated_into``) and
    report ``0`` for the kind rather than omitting the key.
    """
    row = ("peer-1", "peer-name")
    if backend_name == "postgres":
        from mnemos.persistence.postgres import PostgresFederationRepository, PostgresTransaction

        conn = _PgConn({"id": "peer-1", "name": "peer-name"})
        repo = PostgresFederationRepository()
        result = await repo.purge_peer_state(
            PostgresTransaction(conn, None), peer_id="peer-1", peer_name="peer-name"
        )
    else:
        conn = _Conn(row)
        tx = SimpleNamespace(conn=conn)
        if backend_name == "mysql":
            from mnemos.persistence.mysql import MysqlFederationRepository

            repo = MysqlFederationRepository()
        elif backend_name == "mariadb":
            from mnemos.persistence.mariadb import MariadbFederationRepository

            repo = MariadbFederationRepository()
        elif backend_name == "oracle":
            from mnemos.persistence.oracle import OracleFederationRepository

            repo = OracleFederationRepository()
        elif backend_name == "db2":
            from mnemos.persistence.db2 import Db2FederationRepository

            repo = Db2FederationRepository()
        else:
            raise AssertionError(f"no fake for {backend_name}")
        result = await repo.purge_peer_state(tx, peer_id="peer-1", peer_name="peer-name")

    assert set(result.keys()) == {
        "sync_log",
        "peer_cursors",
        "receive_state",
        TOMBSTONE_KEY,
    }, f"{backend_name} must report the uniform tombstone parity contract"
    if backend_name in TOMBSTONE_ENGINES:
        assert result[TOMBSTONE_KEY] == 1
    else:
        assert result[TOMBSTONE_KEY] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", ("mysql", "oracle", "db2"))
async def test_delete_peer_keeps_the_peer_row_lock_held(backend_name):
    """Finding 1: the peer lock is held until the peer row is deleted.

    The peer row is selected ``FOR UPDATE`` on a cursor whose lock lives until
    that cursor is closed. If that cursor is closed after the SELECT -- before
    the purge and the peer DELETE -- the fence drops and a concurrent sync can
    slip in between. The cursor must stay open for the whole method: it is
    created once, and it is closed exactly once, only after the peer DELETE
    has run.
    """
    row = ("peer-1", "peer-name")
    conn = _Conn(row, close_log=[])
    tx = SimpleNamespace(conn=conn)
    if backend_name == "mysql":
        from mnemos.persistence.mysql import MysqlFederationRepository

        repo = MysqlFederationRepository()
    elif backend_name == "oracle":
        from mnemos.persistence.oracle import OracleFederationRepository

        repo = OracleFederationRepository()
    else:
        from mnemos.persistence.db2 import Db2FederationRepository

        repo = Db2FederationRepository()

    assert await repo.delete_peer(tx, "peer-1") is True

    statements = [" ".join(str(text).split()).upper() for text, _ in conn.calls]
    assert statements[0].startswith("SELECT") and "FOR UPDATE" in statements[0], (
        f"{backend_name} must open with the peer row lock (FOR UPDATE)"
    )
    delete_idx = next(
        i for i, text in enumerate(statements) if "DELETE FROM FEDERATION_PEERS" in text
    )
    assert delete_idx > 0, "the peer row must be deleted after the lock SELECT"

    # The peer DELETE must run on the SAME cursor that holds the lock -- the
    # first cursor opened -- not on a fresh one. If the lock cursor were
    # closed early (between the SELECT and the DELETE) the DELETE would need
    # to open a new cursor, so cursors_created would be longer than the index
    # of the peer DELETE. The first cursor is closed exactly once, and only
    # after the peer DELETE has run, which keeps the row lock held for the
    # whole purge and removal.
    peer_delete_stmt = statements[delete_idx]
    # The peer DELETE is the LAST statement -- it comes after the purge of the
    # peer-scoped state, on the same lock cursor that is still open. If the
    # lock cursor had been closed early, the DELETE would have had to open a
    # new cursor (more closes / a later cursor creation).
    assert delete_idx == len(statements) - 1, (
        f"{backend_name} must run the peer DELETE last, on the still-open lock "
        f"cursor, not after releasing the lock"
    )
    # The purge uses its own cursors (they close first), but the lock cursor is
    # closed LAST -- after the peer DELETE. So it is the final close.
    assert conn.cursors_created[0] is conn._close_log[-1], (
        f"{backend_name} must close the lock cursor only after the peer DELETE"
    )
    assert "FOR UPDATE" in statements[0]
    assert "DELETE FROM FEDERATION_PEERS" in peer_delete_stmt


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", ENGINES)
async def test_every_engine_scopes_the_removal_to_the_removed_peer(backend_name):
    """The removal is bounded: it names the removed peer and nothing else."""
    statements = await _statements(backend_name)
    for text, params in statements:
        upper = text.upper()
        if "DELETE FROM FEDERATION_PEERS" in upper:
            assert "peer-1" in _params_text(params)
        if "FEDERATION_SYNC_LOG" in upper or "FEDERATION_PEER_CURSORS" in upper:
            assert "peer-1" in _params_text(params)
        if "FEDERATION_RECEIVE_STATE" in upper or "FEDERATION_CONSOLIDATION_TOMBSTONES" in upper:
            assert "peer-name" in _params_text(params)


def _params_text(params: Any) -> str:
    if isinstance(params, dict):
        return " ".join(str(value) for value in params.values())
    if isinstance(params, (tuple, list)):
        return " ".join(str(value) for value in params)
    return str(params)


@pytest.mark.asyncio
@pytest.mark.parametrize("backend_name", ENGINES)
async def test_every_engine_fences_a_sync_against_a_removal(backend_name):
    """Each engine can tell a sync that the peer is gone."""
    row = ("peer-1", "peer-name")
    if backend_name == "postgres":
        from mnemos.persistence.postgres import PostgresFederationRepository, PostgresTransaction

        conn = _PgConn({"id": "peer-1", "name": "peer-name"})
        repo = PostgresFederationRepository()
        assert await repo.lock_peer_for_sync(PostgresTransaction(conn, None), "peer-1") is True
        assert any("FOR UPDATE" in text.upper() for text, _ in conn.calls)
        return

    conn = _Conn(row)
    tx = SimpleNamespace(conn=conn)
    if backend_name == "mysql":
        from mnemos.persistence.mysql import MysqlFederationRepository

        repo = MysqlFederationRepository()
    elif backend_name == "mariadb":
        from mnemos.persistence.mariadb import MariadbFederationRepository

        repo = MariadbFederationRepository()
    elif backend_name == "oracle":
        from mnemos.persistence.oracle import OracleFederationRepository

        repo = OracleFederationRepository()
    elif backend_name == "db2":
        from mnemos.persistence.db2 import Db2FederationRepository

        repo = Db2FederationRepository()
    else:
        raise AssertionError(f"no fake for {backend_name}")

    assert await repo.lock_peer_for_sync(tx, "peer-1") is True
    assert any("FOR UPDATE" in text.upper() for text, _ in conn.calls)


def test_every_engine_implements_the_removal_contract():
    """The contract is on the ABC and on every engine that ships it."""
    from mnemos.persistence.base import FederationRepository
    from mnemos.persistence.db2 import Db2FederationRepository
    from mnemos.persistence.mariadb import MariadbFederationRepository
    from mnemos.persistence.mysql import MysqlFederationRepository
    from mnemos.persistence.oracle import OracleFederationRepository
    from mnemos.persistence.postgres import PostgresFederationRepository
    from mnemos.persistence.sqlite import SqliteFederationRepository

    for cls in (
        SqliteFederationRepository,
        PostgresFederationRepository,
        MysqlFederationRepository,
        MariadbFederationRepository,
        OracleFederationRepository,
        Db2FederationRepository,
    ):
        assert issubclass(cls, FederationRepository)
        for name in ("purge_peer_state", "lock_peer_for_sync"):
            assert name in cls.__dict__, f"{cls.__name__} must implement {name}"
