"""PostgreSQL idempotent memory writes — driver-free unit tests.

Pins ``PostgresMemoryRepository.insert_memory`` WITHOUT a live server:

* the classification of fresh-vs-conflict is the ``ON CONFLICT (id) DO
  NOTHING`` command tag on EVERY server version: ``INSERT 0 1`` + exactly
  one federation NATS upsert on a fresh insert, ``INSERT 0 0`` + no
  queueing on a conflict. That is the PostgreSQL command tag format
  asyncpg's ``execute()`` returns verbatim (the OID field is always ``0``
  for tables without OIDs, so a successful single-row insert is
  ``INSERT 0 1``, never ``INSERT 1 1``), the format the ABC docstring in
  ``mnemos/persistence/base.py`` specifies, and the format every other
  backend returns. ``memory_insert_succeeded`` and all callers
  (``import_.py``, ``phases.py``, ``charon.py``) detect conflicts as
  ``result == "INSERT 0 0"`` — a fresh insert is "anything else".
* an earlier PostgreSQL 19 ``DO SELECT`` shape tried to recover the same
  answer from the tuple header (``xmin``/``xmax`` against
  ``txid_current()``). That heuristic was removed because it cannot be
  correct: the transaction-id range around the caller also contains
  concurrent transactions, so a row a concurrent transaction committed
  with a later xid reads as "inserted by me", and xid wraparound breaks
  the comparison outright. These tests pin that the statement carries no
  header discriminator and no tuple-header column at all.
* the real-server semantics of every conflict case (a committed older
  row, a row a concurrent transaction committed with a later xid, a row
  this transaction inserted in an earlier savepoint, the same after that
  savepoint rolled back, an insert after a delete, a barrier race, and a
  rolled-back competing insert) are exercised by
  ``tests/test_postgres_do_select_conflict_live.py``, which skips loudly
  when no PostgreSQL DSN is configured.
"""

from __future__ import annotations

from typing import Any

import pytest

from mnemos.persistence import postgres as pg_module

# Version constants come from the production package (the same module
# ``PostgresBackend.open()`` reads through): a rename or value change
# upstream fails collection loudly instead of letting a stale local
# literal silently skew every assertion.
from epimone.pgversion import PG16, PG19

# No pre-19 constant exists upstream; PG16 is the oldest supported major,
# so it is the canonical "definitely not 19" probe.
PG18 = PG16


class _FakeConn:
    """asyncpg-style connection recording ``execute`` calls.

    ``execute_result`` is the command tag the server would return for the
    ``ON CONFLICT (id) DO NOTHING`` statement.
    """

    def __init__(self, *, execute_result: str = "INSERT 0 1") -> None:
        self._execute_result = execute_result
        self.execute_calls: list[tuple[str, tuple]] = []
        self.fetchrow_calls: list[tuple[str, tuple]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.execute_calls.append((sql, args))
        return self._execute_result

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        # The federation queue helper reads the row back after a fresh
        # insert; the fake serves a minimal row so the queue path runs.
        self.fetchrow_calls.append((sql, args))
        return {"id": args[0] if args else None, "content": "hello"}


def _tx(conn: _FakeConn) -> Any:
    return pg_module.PostgresTransaction(conn, None)


def _repo(server_version_num: int | None) -> Any:
    repo = pg_module.PostgresMemoryRepository()
    repo._expected_embedding_dim = None
    repo._server_version_num = server_version_num
    return repo


def _insert_args(memory_id: str = "mem1") -> dict[str, Any]:
    return {
        "memory_id": memory_id,
        "content": "hello",
        "category": "general",
        "subcategory": None,
        "metadata_json": "{}",
        "quality_rating": 5,
        "owner_id": "owner1",
        "namespace": "default",
        "permission_mode": 0,
        "source_model": None,
        "source_provider": None,
        "source_session": None,
        "source_agent": None,
        "verbatim_content": None,
        "embedding": None,
        "created": None,
        "updated": None,
    }


async def _insert(conn: _FakeConn, server_version_num: int | None) -> str:
    return await _repo(server_version_num).insert_memory(_tx(conn), **_insert_args())


@pytest.fixture(autouse=True)
def _federation_nats_enabled(monkeypatch):
    """Make federation queueing observable by default.

    ``_queue_federation_nats_upsert_from_db`` short-circuits while NATS
    is disabled, which would hide the queueing behaviour under test, so
    every test in this module runs with it enabled; the one test that
    needs the disabled path flips it back explicitly.
    """
    monkeypatch.setattr(pg_module.persistence_nats_events, "federation_nats_enabled", lambda: True)


@pytest.mark.asyncio
async def test_pg19_fresh_insert_returns_insert_0_1_and_queues_once(monkeypatch) -> None:
    """A brand-new row on a 19 server: the DO NOTHING tag is INSERT 0 1."""
    conn = _FakeConn(execute_result="INSERT 0 1")
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    result = await _insert(conn, PG19)

    assert result == "INSERT 0 1"
    assert queued == ["mem1"]
    assert len(conn.execute_calls) == 1
    sql, params = conn.execute_calls[0]
    assert "on conflict (id) do nothing" in " ".join(sql.split()).lower()
    assert params[0] == "mem1"


@pytest.mark.asyncio
async def test_pg19_conflict_hit_returns_insert_0_0_and_queues_nothing(monkeypatch) -> None:
    """A duplicate id on a 19 server: the DO NOTHING tag is INSERT 0 0.

    The removed DO SELECT shape reported this case as a fresh insert
    whenever the competing row was committed by a transaction that got a
    later xid than the caller (the tuple-header comparison cannot see a
    concurrent transaction), which made the importer count the record and
    skip the idempotency comparison. The command tag cannot be wrong:
    PostgreSQL reports the insert count of the statement itself.
    """
    conn = _FakeConn(execute_result="INSERT 0 0")
    queued: list[str] = []

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        queued.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    result = await _insert(conn, PG19)

    assert result == "INSERT 0 0"
    assert queued == []
    assert len(conn.execute_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("server_version_num", [PG16, PG18, PG19, None], ids=["pg16", "pg18", "pg19", "unknown"])
async def test_every_server_version_takes_the_same_do_nothing_path(monkeypatch, server_version_num) -> None:
    """One statement shape on every version, including the unreadable one.

    The historical DO NOTHING path is now the ONLY path: the version slot
    no longer gates the statement, so a 16, an 18, a 19 and an unreadable
    version all emit the same ``ON CONFLICT (id) DO NOTHING`` insert and
    return the same status strings.
    """
    conn = _FakeConn(execute_result="INSERT 0 1")
    result = await _insert(conn, server_version_num)

    assert result == "INSERT 0 1"
    assert len(conn.execute_calls) == 1
    sql, _params = conn.execute_calls[0]
    normalized = " ".join(sql.split()).lower()
    assert "on conflict (id) do nothing" in normalized
    assert "do select" not in normalized


@pytest.mark.asyncio
async def test_pg19_statement_carries_no_tuple_header_discriminator() -> None:
    """Pin the emitted statement shape: no xmin/xmax header columns.

    The removed discriminator read ``xmax = 0 AND xmin >= ...`` out of
    the tuple header; a regression that reintroduces any header column
    (or a DO SELECT action) fails here instead of shipping a heuristic
    that misclassifies concurrent commits.
    """
    conn = _FakeConn(execute_result="INSERT 0 1")
    await _insert(conn, PG19)

    sql, _params = conn.execute_calls[0]
    lowered = sql.lower()
    assert "xmin" not in lowered
    assert "xmax" not in lowered
    assert "txid_current" not in lowered
    assert "do select" not in lowered


@pytest.mark.asyncio
async def test_pg19_and_fallback_paths_return_identical_status_strings(monkeypatch) -> None:
    """The reviewer-facing consistency pin: same outcome, same string.

    The DO NOTHING path returns asyncpg's raw command tag; for a fresh
    single-row insert PostgreSQL's tag is ``INSERT 0 1`` and for a
    conflict ``INSERT 0 0`` (the OID field of an INSERT tag is always 0 —
    ``INSERT 1 1`` is not a tag PostgreSQL or any driver emits). The
    19-version path must return exactly those two strings so callers see
    one contract across server versions.
    """
    from mnemos.persistence.base import memory_insert_succeeded

    async def _capture_queue(tx: Any, memory_id: str) -> None:
        return None

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _capture_queue)

    # Fresh insert: PG19 vs pre-19.
    pg19_conn = _FakeConn(execute_result="INSERT 0 1")
    pg19_result = await _insert(pg19_conn, PG19)
    pre19_conn = _FakeConn(execute_result="INSERT 0 1")
    pre19_result = await _insert(pre19_conn, PG18)
    assert pg19_result == pre19_result == "INSERT 0 1"
    assert memory_insert_succeeded(pg19_result) and memory_insert_succeeded(pre19_result)

    # Conflict hit: PG19 vs pre-19.
    pg19_conn = _FakeConn(execute_result="INSERT 0 0")
    pg19_result = await _insert(pg19_conn, PG19)
    pre19_conn = _FakeConn(execute_result="INSERT 0 0")
    pre19_result = await _insert(pre19_conn, PG18)
    assert pg19_result == pre19_result == "INSERT 0 0"
    assert not memory_insert_succeeded(pg19_result) and not memory_insert_succeeded(pre19_result)


@pytest.mark.asyncio
async def test_pg19_conflict_hit_does_not_reach_the_queue_helper_when_federation_disabled(monkeypatch) -> None:
    """With NATS disabled the queueing helper is never even entered."""
    conn = _FakeConn(execute_result="INSERT 0 0")
    entered: list[str] = []

    async def _spy(tx: Any, memory_id: str) -> None:
        entered.append(memory_id)

    monkeypatch.setattr(pg_module, "_queue_federation_nats_upsert_from_db", _spy)
    monkeypatch.setattr(pg_module.persistence_nats_events, "federation_nats_enabled", lambda: False)

    result = await _insert(conn, PG19)

    assert result == "INSERT 0 0"
    assert entered == []


class _FakeOpenConn:
    """asyncpg-style connection for the ``open()`` version probe.

    ``fetchval`` returns the ``SHOW server_version_num`` answer, or raises
    when ``version`` is None (the unreadable case open() must survive).
    """

    def __init__(self, *, version: str | None) -> None:
        self._version = version
        self.execute_calls: list[str] = []

    async def execute(self, sql: str, *args: Any) -> None:
        self.execute_calls.append(sql)

    async def fetchval(self, sql: str, *args: Any) -> str:
        if self._version is None:
            raise RuntimeError("simulated server_version_num read failure")
        return self._version


class _FakeBorrowCM:
    """Stand-in for ``borrow_connection(...)``: an async context manager."""

    def __init__(self, conn: _FakeOpenConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _FakeOpenConn:
        return self._conn

    async def __aexit__(self, *exc: Any) -> bool:
        return False


def _open_sync_backend(monkeypatch, conn: _FakeOpenConn) -> Any:
    """A PostgresBackend whose ``open()`` touches nothing but the version probe.

    Replica detection and the replica-mode flag are stubbed (no process
    globals), the schema replay is skipped, and ``borrow_connection``
    yields the fake connection.
    """
    from types import SimpleNamespace

    async def _not_a_replica(pool: Any) -> bool:
        return False

    async def _noop(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(pg_module, "detect_replica_mode", _not_a_replica)
    monkeypatch.setattr(pg_module, "replica_mode_set", _noop)
    monkeypatch.setattr(
        pg_module,
        "borrow_connection",
        lambda pool, bounded_release=False: _FakeBorrowCM(conn),
    )
    backend = pg_module.PostgresBackend(
        object(),
        SimpleNamespace(database=SimpleNamespace(embedding_dim=8)),
    )
    backend._schema_ensured = True
    return backend


@pytest.mark.asyncio
async def test_backend_open_syncs_the_version_slot_into_the_memory_repo(monkeypatch) -> None:
    """open() copies the version it read into the memory repo's slot.

    The slot no longer gates the insert statement — every version takes
    the DO NOTHING path — but it is kept in sync for the backend's
    feature reporting, so a backend that read 190000 must report it.
    """
    conn = _FakeOpenConn(version="190000")
    backend = _open_sync_backend(monkeypatch, conn)

    await backend.open()

    assert backend.server_version_num == PG19
    assert backend._memories._server_version_num == PG19
    assert conn.execute_calls == ["SELECT 1"]

    insert_conn = _FakeConn(execute_result="INSERT 0 1")
    result = await backend.memories.insert_memory(_tx(insert_conn), **_insert_args())

    assert result == "INSERT 0 1"
    assert len(insert_conn.execute_calls) == 1
    sql, _params = insert_conn.execute_calls[0]
    assert "on conflict (id) do nothing" in " ".join(sql.split()).lower()


@pytest.mark.asyncio
async def test_backend_open_version_read_failure_keeps_the_do_nothing_path(monkeypatch) -> None:
    """An unreadable version leaves BOTH slots None: the same DO NOTHING path.

    open() must survive the failure (the version only gates optional
    features) and the insert statement is unchanged on every version.
    """
    conn = _FakeOpenConn(version=None)
    backend = _open_sync_backend(monkeypatch, conn)

    await backend.open()

    assert backend.server_version_num is None
    assert backend._memories._server_version_num is None

    insert_conn = _FakeConn(execute_result="INSERT 0 1")
    result = await backend.memories.insert_memory(_tx(insert_conn), **_insert_args())

    assert result == "INSERT 0 1"
    assert len(insert_conn.execute_calls) == 1
    sql, _params = insert_conn.execute_calls[0]
    assert "on conflict (id) do nothing" in " ".join(sql.split()).lower()
