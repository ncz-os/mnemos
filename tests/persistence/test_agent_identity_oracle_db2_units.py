"""Offline unit checks shared by the Oracle and Db2 agent-identity repositories.

The real gate for both engines is the contract suite's live ``oracle`` and
``db2`` arms (``tests/persistence/test_agent_identity_contract.py``). These
checks are the offline half: they pin the pieces a recording fake can decide
exactly, and they are written so that a wrong constant, a missing commit or a
widened column fails here without a database:

* the call scope commits when the call returns, rolls back when it raises (and
  never lets a failing rollback replace the original error), and always gives
  the connection back to the pool;
* the page cap is rendered as ``FETCH FIRST ? ROWS ONLY`` with the value as a
  bound parameter;
* every cap-checked critical section takes its fence row BEFORE it counts;
* the duplicate-key classification maps exactly the unique violation and lets
  every other driver error (lock timeout, NOT NULL, truncation) through;
* the insert and claim decisions follow the row count;
* a BLOB/RAW read back as a buffer view is exact ``bytes`` of exactly 32;
* the migration text carries the column widths and primary keys the fences
  depend on.

The live arms are also checked to skip ONLY when their DSN variable is absent.
"""

from __future__ import annotations

import contextlib
import re
import zlib
from pathlib import Path
from typing import Any

import pytest

from mnemos.persistence.agent_identity_sql import (
    FENCE_SLOT_COUNT,
    FENCE_TABLE,
    IDENTITY_FENCE_PREFIX,
    STORE_FENCE_KEY,
    NONCE_FENCE_KEY,
    PRINCIPAL_FENCE_PREFIX,
    PoolConnectionHandle,
    _decode_public_key,
    fence_slot,
    rewrite_trailing_limit,
)
from mnemos.persistence.base import (
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityRecord,
)
from mnemos.persistence.db2_agent_identity import Db2AgentIdentityOps, Db2AgentIdentityRepository
from mnemos.persistence.oracle_agent_identity import OracleAgentIdentityOps, OracleAgentIdentityRepository

T0 = "2026-01-01T00:00:00.000000Z"
T1 = "2026-01-02T00:00:00.000000Z"
AGENT_ID = "agent-research-01"
PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
NONCE_A = "ECAwQFBgcICQoLDA0ODwAQ"
PROOF = b"\x01\x02\x03\x04" * 16

_MIGRATIONS = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"

#: The agent-identity migration file of each engine directory (the numbers differ per engine).
_MIGRATION_NAME = {
    "migrations_oracle": "0085_agent_identities.sql",
    "migrations_db2": "0088_agent_identities.sql",
}

ENGINES = {
    "oracle": (OracleAgentIdentityRepository, OracleAgentIdentityOps),
    "db2": (Db2AgentIdentityRepository, Db2AgentIdentityOps),
}


def _engines() -> Any:
    return pytest.mark.parametrize("engine", sorted(ENGINES))


# ── recording fakes ──────────────────────────────────────────────────────────


class Count:
    """A handler answer that sets the statement's row count."""

    def __init__(self, rowcount: int) -> None:
        self.rowcount = rowcount


_SELECT_LIST = re.compile(r"^\s*SELECT\s+(.*?)\s+FROM\s", re.IGNORECASE | re.DOTALL)


def _columns(sql: str) -> tuple[tuple[str, ...], ...] | None:
    match = _SELECT_LIST.match(sql)
    if match is None:
        return None
    return tuple((item.strip().split()[-1].lower(),) for item in match.group(1).split(","))


class FakeCursor:
    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn
        self.rows: list[Any] = []
        self.description: Any = None
        self.rowcount = 1

    async def execute(self, sql: str, params: Any = None) -> None:
        statement = re.sub(r"\s+", " ", sql).strip()
        self.conn.log.append((statement, params))
        answer = self.conn.handler(statement, params) if self.conn.handler else None
        if isinstance(answer, BaseException):
            raise answer
        self.rowcount = 1
        if isinstance(answer, Count):
            self.rowcount = answer.rowcount
            answer = None
        self.rows = answer if isinstance(answer, list) else ([answer] if answer is not None else [])
        derived = _columns(sql)
        if derived is not None:
            self.description = derived

    async def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    async def fetchall(self) -> list[Any]:
        rows, self.rows = self.rows, []
        return rows

    async def close(self) -> None:
        return None


class FakeConn:
    """A connection that records statements, commits, rollbacks and closes."""

    def __init__(self, handler: Any = None, *, rollback_error: BaseException | None = None) -> None:
        self.handler = handler
        self.log: list[tuple[str, Any]] = []
        self.commits = 0
        self.rollbacks = 0
        self.commit_error: BaseException | None = None
        self.rollback_error = rollback_error

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    async def commit(self) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        self.commits += 1

    async def rollback(self) -> None:
        self.rollbacks += 1
        if self.rollback_error is not None:
            raise self.rollback_error

    def sqls(self) -> list[str]:
        return [sql for sql, _ in self.log]


class FakePool:
    """A pool whose ``acquire`` counts enters and exits."""

    def __init__(self, conn: FakeConn) -> None:
        self.conn = conn
        self.entered = 0
        self.exited = 0

    @contextlib.asynccontextmanager
    async def acquire(self) -> Any:
        self.entered += 1
        try:
            yield self.conn
        finally:
            self.exited += 1


def _identity_row(public_key: Any = PUBLIC_KEY, key_version: int = 1) -> tuple[Any, ...]:
    return (
        AGENT_ID, "alice", public_key, None, None, key_version, T0, None, None, None,
        "alice", "root", 1, None, None,
    )  # fmt: skip


def _tx(conn: FakeConn) -> Any:
    class Tx:
        pass

    tx = Tx()
    tx.conn = conn  # type: ignore[attr-defined]
    return tx


def _enroll_kwargs(**overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "agent_id": AGENT_ID,
        "user_id": "alice",
        "public_key": PUBLIC_KEY,
        "label": None,
        "scopes": None,
        "created_at": T0,
        "expires_at": None,
        "owner_id": "alice",
        "enrolled_by": "root",
        "max_active": 64,
        "possession_proof": PROOF,
    }
    kwargs.update(overrides)
    return kwargs


def _enroll_handler(*, insert_answer: Any = None, readback: Any = None) -> Any:
    """Answer an enroll: fences present, empty counts, then the stored row."""

    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        if sql.startswith("SELECT COUNT(*)"):
            return (0,)
        if sql.startswith("INSERT INTO agent_identities"):
            return insert_answer
        if sql.startswith("SELECT agent_id, user_id"):
            return readback if readback is not None else _identity_row()
        return None

    return handler


def _repo(engine: str, pool: Any = None, **bounds: int) -> Any:
    return ENGINES[engine][0](pool if pool is not None else object(), **bounds)


class _DriverError(Exception):
    """Stand-in for a driver error carrying a vendor message."""


# ── the call scope: commit, rollback, release ────────────────────────────────


@pytest.mark.asyncio
@_engines()
async def test_scope_commits_once_when_the_call_returns(engine: str) -> None:
    conn = FakeConn(_enroll_handler())
    pool = FakePool(conn)
    record = await _repo(engine, pool).enroll(None, **_enroll_kwargs())
    assert isinstance(record, AgentIdentityRecord)
    assert conn.commits == 1, "a handle-less call must COMMIT its transaction"
    assert conn.rollbacks == 0
    assert (pool.entered, pool.exited) == (1, 1), "the connection goes back to the pool"


@pytest.mark.asyncio
@_engines()
async def test_scope_rolls_back_and_never_commits_when_the_call_raises(engine: str) -> None:
    handler = _enroll_handler(insert_answer=_DriverError("SQLSTATE=23505 SQL0803N ORA-00001 duplicate"))
    conn = FakeConn(handler)
    pool = FakePool(conn)
    with pytest.raises(AgentIdentityDuplicate):
        await _repo(engine, pool).enroll(None, **_enroll_kwargs())
    assert conn.rollbacks == 1, "a failed call must ROLLBACK its transaction"
    assert conn.commits == 0, "a failed call must never COMMIT"
    assert (pool.entered, pool.exited) == (1, 1)


@pytest.mark.asyncio
@_engines()
async def test_a_failing_rollback_never_replaces_the_original_error(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        return _DriverError("original failure")

    conn = FakeConn(handler, rollback_error=_DriverError("rollback failed"))
    pool = FakePool(conn)
    with pytest.raises(_DriverError, match="original failure"):
        await _repo(engine, pool).enroll(None, **_enroll_kwargs())
    assert conn.rollbacks == 1
    assert (pool.entered, pool.exited) == (1, 1)


@pytest.mark.asyncio
@_engines()
async def test_a_failing_commit_is_rolled_back_and_raised(engine: str) -> None:
    conn = FakeConn(_enroll_handler())
    conn.commit_error = _DriverError("commit failed")
    pool = FakePool(conn)
    with pytest.raises(_DriverError, match="commit failed"):
        await _repo(engine, pool).enroll(None, **_enroll_kwargs())
    assert conn.rollbacks == 1
    assert (pool.entered, pool.exited) == (1, 1)


@pytest.mark.asyncio
@_engines()
async def test_a_caller_handle_is_left_open(engine: str) -> None:
    conn = FakeConn(_enroll_handler())
    await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())
    assert conn.commits == 0 and conn.rollbacks == 0, "the caller's transaction is the caller's"


@pytest.mark.asyncio
async def test_pool_handle_gives_the_connection_back_when_open_fails() -> None:
    class Boom:
        def acquire(self) -> Any:
            class Stack:
                async def __aenter__(self) -> Any:
                    raise _DriverError("pool exhausted")

                async def __aexit__(self, *exc: Any) -> None:
                    raise AssertionError("an entry that never succeeded is never exited")

            return Stack()

    handle = PoolConnectionHandle(Boom())
    with pytest.raises(_DriverError):
        await handle.open()
    assert handle.conn is None
    await handle.close()


@pytest.mark.asyncio
async def test_db2_scope_bounds_the_lock_wait_before_any_statement() -> None:
    conn = FakeConn(_enroll_handler())
    await _repo("db2", FakePool(conn)).enroll(None, **_enroll_kwargs())
    assert conn.sqls()[0] == "SET CURRENT LOCK TIMEOUT 30"


# ── the page cap ─────────────────────────────────────────────────────────────


def test_trailing_limit_is_rendered_as_fetch_first() -> None:
    assert (
        rewrite_trailing_limit("SELECT a FROM t ORDER BY a LIMIT ?")
        == "SELECT a FROM t ORDER BY a FETCH FIRST ? ROWS ONLY"
    )
    assert rewrite_trailing_limit("SELECT a FROM t") == "SELECT a FROM t"


def test_a_limit_clause_anywhere_but_last_is_refused() -> None:
    with pytest.raises(ValueError):
        rewrite_trailing_limit("SELECT a FROM t LIMIT ? OFFSET 1")
    with pytest.raises(ValueError):
        rewrite_trailing_limit("SELECT a FROM t LIMIT 5")


def test_oracle_renders_the_page_cap_as_a_bound_fetch_first() -> None:
    sql, binds = OracleAgentIdentityOps.render("SELECT a FROM t WHERE x = ? ORDER BY a LIMIT ?", ("v", 7))
    assert sql == "SELECT a FROM t WHERE x = :p0 ORDER BY a FETCH FIRST :p1 ROWS ONLY"
    assert binds == {"p0": "v", "p1": 7}


def test_db2_renders_the_page_cap_as_a_bound_fetch_first() -> None:
    sql, values = Db2AgentIdentityOps.render("SELECT a FROM t WHERE x = ? ORDER BY a LIMIT ?", ("v", 7))
    assert sql == "SELECT a FROM t WHERE x = ? ORDER BY a FETCH FIRST ? ROWS ONLY"
    assert values == ("v", 7)


@pytest.mark.parametrize("ops", [OracleAgentIdentityOps, Db2AgentIdentityOps])
def test_a_marker_parameter_count_mismatch_is_refused(ops: Any) -> None:
    with pytest.raises(ValueError):
        ops.render("SELECT a FROM t WHERE x = ? AND y = ?", ("only-one",))
    with pytest.raises(ValueError):
        ops.render("SELECT a FROM t WHERE x = ?", ("one", "two"))


@pytest.mark.asyncio
@_engines()
async def test_list_and_prune_and_history_lookup_use_fetch_first_never_limit(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_key_history" in sql:
            return None
        if sql.startswith("SELECT agent_id, user_id"):
            return [_identity_row()] if "user_id = " in sql else _identity_row(key_version=2)
        return []

    conn = FakeConn(handler)
    repo = _repo(engine)
    await repo.list_agent_identities(_tx(conn), "alice", limit=17)
    await repo.get_agent_identity_by_key_id(_tx(conn), f"{AGENT_ID}:v1")
    await repo.prune_nonces(_tx(conn), older_than=T0, limit=23, now=T0)
    capped = [(sql, params) for sql, params in conn.log if "FETCH FIRST" in sql]
    assert len(capped) == 3, "list, history lookup and prune each carry a page cap"
    assert not [sql for sql in conn.sqls() if re.search(r"\bLIMIT\b|ROWNUM", sql, re.IGNORECASE)]
    # The cap is the LAST bound value, never part of the statement text.
    sizes = []
    for _sql, params in capped:
        values = list(params.values()) if isinstance(params, dict) else list(params)
        sizes.append(values[-1])
    assert sizes == [17, 1, 23]
    for sql, _ in capped:
        assert "17" not in sql and "23" not in sql


# ── the write fence ──────────────────────────────────────────────────────────


def _fence_slots(conn: FakeConn) -> list[Any]:
    slots = []
    for sql, params in conn.log:
        if "FROM agent_identity_fences" in sql:
            assert "FOR UPDATE" in sql
            values = list(params.values()) if isinstance(params, dict) else list(params)
            slots.append(values[0])
    return slots


def _first_index(conn: FakeConn, prefix: str) -> int:
    return next(i for i, sql in enumerate(conn.sqls()) if sql.startswith(prefix))


@pytest.mark.asyncio
@_engines()
async def test_enroll_locks_the_principal_then_the_store_fence_before_it_counts(engine: str) -> None:
    conn = FakeConn(_enroll_handler())
    await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())
    assert _fence_slots(conn) == [fence_slot(PRINCIPAL_FENCE_PREFIX + "alice"), fence_slot(STORE_FENCE_KEY)]
    last_fence = max(i for i, sql in enumerate(conn.sqls()) if "FROM agent_identity_fences" in sql)
    assert last_fence < _first_index(conn, "SELECT COUNT(*)"), "the fence is taken before the cap count"
    assert last_fence < _first_index(conn, "INSERT INTO agent_identities")


@pytest.mark.asyncio
@_engines()
async def test_revoke_locks_the_agent_fence_before_it_reads(engine: str) -> None:
    conn = FakeConn(lambda sql, params: (0,) if "FROM agent_identity_fences" in sql else None)
    assert await _repo(engine).revoke(_tx(conn), AGENT_ID, revoked_at=T1) is False
    assert _fence_slots(conn) == [fence_slot(IDENTITY_FENCE_PREFIX + AGENT_ID)]
    assert "FROM agent_identity_fences" in [sql for sql in conn.sqls() if not sql.startswith("SET ")][0]


@pytest.mark.asyncio
@_engines()
async def test_rotate_locks_the_agent_fence_before_it_reads(engine: str) -> None:
    from mnemos.persistence.base import AgentIdentityNotFound

    conn = FakeConn(lambda sql, params: (0,) if "FROM agent_identity_fences" in sql else None)
    with pytest.raises(AgentIdentityNotFound):
        await _repo(engine).rotate(
            _tx(conn),
            agent_id=AGENT_ID,
            public_key=bytes(range(32)),
            rotated_at=T1,
            rotated_by="alice",
            possession_proof=PROOF,
            expected_key_version=1,
        )
    assert _fence_slots(conn) == [fence_slot(IDENTITY_FENCE_PREFIX + AGENT_ID)]
    assert "FROM agent_identity_fences" in [sql for sql in conn.sqls() if not sql.startswith("SET ")][0]


@pytest.mark.asyncio
@_engines()
async def test_record_nonce_locks_the_nonce_fence_first(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        if sql.startswith("SELECT revoked_at"):
            return (None,)
        if sql.startswith("SELECT COUNT(*)"):
            return (0,)
        return None

    conn = FakeConn(handler)
    result = await _repo(engine).record_nonce(
        _tx(conn), agent_id=AGENT_ID, nonce=NONCE_A, first_seen_at=T0, expires_at=T1
    )
    assert result.first_seen is True
    assert _fence_slots(conn) == [0]
    assert "FROM agent_identity_fences" in [sql for sql in conn.sqls() if not sql.startswith("SET ")][0]


@pytest.mark.asyncio
@_engines()
async def test_a_missing_fence_row_refuses_the_call_instead_of_running_unfenced(engine: str) -> None:
    conn = FakeConn(lambda sql, params: None)
    with pytest.raises(AgentIdentityError, match="fence row"):
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())
    assert not [sql for sql in conn.sqls() if sql.startswith("INSERT")]


@pytest.mark.asyncio
@_engines()
async def test_a_lock_timeout_surfaces_and_is_not_swallowed(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return _DriverError("ORA-30006: resource busy; acquire with WAIT timeout expired SQL0911N reason code 68")
        return None

    conn = FakeConn(handler)
    with pytest.raises(AgentIdentityConflict, match="could not be locked in time"):
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())


@pytest.mark.asyncio
@_engines()
async def test_a_fence_error_that_is_not_a_lock_wait_surfaces_as_itself(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return _DriverError("ORA-00942: table or view does not exist SQL0204N")
        return None

    with pytest.raises(_DriverError, match="00942"):
        await _repo(engine).enroll(_tx(FakeConn(handler)), **_enroll_kwargs())


def test_the_fence_statements_hold_their_lock_to_the_end_of_the_transaction() -> None:
    from mnemos.persistence import db2_agent_identity, oracle_agent_identity

    assert oracle_agent_identity._fence_lock_sql().endswith("FOR UPDATE WAIT 30")
    assert db2_agent_identity._FENCE_LOCK_SQL.endswith("FOR UPDATE WITH RS USE AND KEEP EXCLUSIVE LOCKS")


def test_fence_slots_are_stable_in_range_and_keep_the_reserved_slots() -> None:
    assert fence_slot(NONCE_FENCE_KEY) == 0
    assert fence_slot(STORE_FENCE_KEY) == 1
    assert fence_slot("alice") == fence_slot("alice")
    seen = {fence_slot(f"principal-{i}") for i in range(2000)}
    assert min(seen) >= 2 and max(seen) <= FENCE_SLOT_COUNT - 1
    assert len(seen) > 40, "keys spread over the buckets"
    # A fixed vector: the mapping is CRC-32 based, so it is stable across
    # processes and releases (``hash()`` would differ per process).
    assert fence_slot("alice") == 2 + zlib.crc32(b"alice") % (FENCE_SLOT_COUNT - 2)
    assert fence_slot("alice") == 5


# ── duplicate classification and row-count decisions ─────────────────────────


@pytest.mark.asyncio
@_engines()
@pytest.mark.parametrize(
    "message",
    [
        "ORA-12899: value too large for column AGENT_ID (actual: 200, maximum: 128)",
        "ORA-01400: cannot insert NULL into AGENT_IDENTITIES.AGENT_ID",
        "SQLSTATE=22001 SQL0302N value too long",
        "SQLSTATE=40001 SQL0911N deadlock or timeout reason code 2",
    ],
)
async def test_only_the_unique_violation_is_a_duplicate(engine: str, message: str) -> None:
    conn = FakeConn(_enroll_handler(insert_answer=_DriverError(message)))
    with pytest.raises(_DriverError):
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())


@pytest.mark.asyncio
@_engines()
@pytest.mark.parametrize(
    "message",
    ["ORA-12899: value too large for column NONCE", "SQLSTATE=22001 SQL0302N value too long", "SQL0911N lock timeout"],
)
async def test_only_the_unique_violation_is_a_replay_on_the_nonce_claim(engine: str, message: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        if sql.startswith("INSERT INTO agent_identity_nonces"):
            return _DriverError(message)
        if sql.startswith("SELECT revoked_at"):
            return (None,)
        if sql.startswith("SELECT COUNT(*)"):
            return (0,)
        return None

    conn = FakeConn(handler)
    with pytest.raises(_DriverError):
        await _repo(engine).record_nonce(_tx(conn), agent_id=AGENT_ID, nonce=NONCE_A, first_seen_at=T0, expires_at=T1)


@pytest.mark.asyncio
@_engines()
@pytest.mark.parametrize("message", ["ORA-00001: unique constraint violated", "SQLSTATE=23505 SQL0803N"])
async def test_the_unique_violation_is_the_duplicate_and_a_replay(engine: str, message: str) -> None:
    conn = FakeConn(_enroll_handler(insert_answer=_DriverError(message)))
    with pytest.raises(AgentIdentityDuplicate):
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())

    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        if sql.startswith("INSERT INTO agent_identity_nonces"):
            return _DriverError(message)
        if sql.startswith("SELECT revoked_at"):
            return (None,)
        if sql.startswith("SELECT COUNT(*)"):
            return (0,)
        if sql.startswith("SELECT agent_id, nonce"):
            # The replay check misses first; the read-back after the claim hits.
            return (
                None
                if not any(s.startswith("INSERT INTO agent_identity_nonces") for s, _ in conn2.log)
                else (AGENT_ID, NONCE_A, T0, T1)
            )
        return None

    conn2 = FakeConn(handler)
    result = await _repo(engine).record_nonce(
        _tx(conn2), agent_id=AGENT_ID, nonce=NONCE_A, first_seen_at=T0, expires_at=T1
    )
    assert result.first_seen is False


@pytest.mark.asyncio
@_engines()
async def test_a_nonce_claim_that_changed_no_row_is_a_replay_not_a_first_use(engine: str) -> None:
    def handler(sql: str, params: Any) -> Any:
        if "FROM agent_identity_fences" in sql:
            return (0,)
        if sql.startswith("INSERT INTO agent_identity_nonces"):
            return Count(0)
        if sql.startswith("SELECT revoked_at"):
            return (None,)
        if sql.startswith("SELECT COUNT(*)"):
            return (0,)
        if sql.startswith("SELECT agent_id, nonce"):
            return (
                None
                if not any(s.startswith("INSERT INTO agent_identity_nonces") for s, _ in conn.log)
                else (AGENT_ID, NONCE_A, T0, T1)
            )
        return None

    conn = FakeConn(handler)
    result = await _repo(engine).record_nonce(
        _tx(conn), agent_id=AGENT_ID, nonce=NONCE_A, first_seen_at=T0, expires_at=T1
    )
    assert result.first_seen is False, "a claim that stored nothing must not report first use"


@pytest.mark.asyncio
@_engines()
async def test_an_identity_insert_that_changed_no_row_is_a_duplicate(engine: str) -> None:
    conn = FakeConn(_enroll_handler(insert_answer=Count(0)))
    with pytest.raises(AgentIdentityDuplicate):
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())


# ── exact bytes ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview])
def test_a_driver_buffer_reads_back_as_exact_bytes(wrap: Any) -> None:
    for key in (PUBLIC_KEY, bytes(32), b"\x00" * 5 + b"\x07" * 27, b"\x07" * 27 + b"\x00" * 5):
        decoded = _decode_public_key(wrap(key))
        assert type(decoded) is bytes and decoded == key


@pytest.mark.parametrize("bad", [b"\x01" * 31, b"\x01" * 33, b"", "d75a" * 16, None, 7])
def test_a_stored_key_that_is_not_32_bytes_is_a_corrupt_row(bad: Any) -> None:
    with pytest.raises(AgentIdentityError):
        _decode_public_key(bad)


@pytest.mark.asyncio
@_engines()
async def test_a_memoryview_blob_read_back_becomes_an_exact_record_key(engine: str) -> None:
    conn = FakeConn(lambda sql, params: _identity_row(memoryview(PUBLIC_KEY)))
    record = await _repo(engine).get_agent_identity(_tx(conn), AGENT_ID)
    assert record is not None and type(record.public_key) is bytes and record.public_key == PUBLIC_KEY
    short = FakeConn(lambda sql, params: _identity_row(memoryview(PUBLIC_KEY[:31])))
    with pytest.raises(AgentIdentityError):
        await _repo(engine).get_agent_identity(_tx(short), AGENT_ID)


# ── migration text: the widths and keys the fences rely on ───────────────────

_TABLE = re.compile(r"CREATE TABLE (\w+) \((.*?)PRIMARY KEY \(([^)]*)\)", re.DOTALL)
_COLUMN = re.compile(r"^\s*(\w+)\s+([A-Z0-9]+(?:\([^)]*\))?)", re.MULTILINE)


def _tables(engine: str) -> dict[str, dict[str, Any]]:
    directory = "migrations_oracle" if engine == "oracle" else "migrations_db2"
    text = (_MIGRATIONS / directory / _MIGRATION_NAME[directory]).read_text(encoding="utf-8")
    ddl = re.sub(r"--[^\n]*", "", text)
    tables: dict[str, dict[str, Any]] = {}
    for name, body, pk in _TABLE.findall(ddl):
        columns = {}
        for column, kind in _COLUMN.findall(body):
            if column.upper() != "CONSTRAINT":
                columns[column] = kind
        tables[name] = {"columns": columns, "pk": tuple(part.strip() for part in pk.split(","))}
    return tables


@_engines()
def test_migration_primary_keys(engine: str) -> None:
    tables = _tables(engine)
    assert sorted(tables) == [
        "agent_identities",
        "agent_identity_fences",
        "agent_identity_key_history",
        "agent_identity_nonces",
    ]
    assert tables["agent_identities"]["pk"] == ("agent_id",)
    assert tables["agent_identity_key_history"]["pk"] == ("agent_id", "key_version")
    assert tables["agent_identity_nonces"]["pk"] == ("agent_id", "nonce")
    assert tables[FENCE_TABLE]["pk"] == ("fence_id",)


@_engines()
def test_migration_public_key_is_exactly_32_bytes_in_both_key_tables(engine: str) -> None:
    kind = "RAW(32)" if engine == "oracle" else "BLOB(32)"
    tables = _tables(engine)
    for table in ("agent_identities", "agent_identity_key_history"):
        assert tables[table]["columns"]["public_key"] == kind
    stray = [
        (table, column)
        for table, meta in tables.items()
        for column, found in meta["columns"].items()
        if re.match(r"(RAW|BLOB)", found) and column != "public_key"
    ]
    assert stray == [], "no other binary column may exist"


@_engines()
def test_migration_seeds_every_fence_slot_the_repository_can_name(engine: str) -> None:
    directory = "migrations_oracle" if engine == "oracle" else "migrations_db2"
    text = (_MIGRATIONS / directory / _MIGRATION_NAME[directory]).read_text(encoding="utf-8")
    ddl = re.sub(r"--[^\n]*", "", text)
    if engine == "oracle":
        assert f"FOR i IN 0 .. {FENCE_SLOT_COUNT - 1} LOOP" in ddl
    else:
        assert f"WHILE i < {FENCE_SLOT_COUNT} DO" in ddl
    assert "INSERT INTO agent_identity_fences (fence_id) VALUES (i)" in ddl


@_engines()
def test_migration_replay_guard_for_the_fence_seed(engine: str) -> None:
    directory = "migrations_oracle" if engine == "oracle" else "migrations_db2"
    ddl = re.sub(r"--[^\n]*", "", (_MIGRATIONS / directory / _MIGRATION_NAME[directory]).read_text(encoding="utf-8"))
    assert ("DUP_VAL_ON_INDEX" in ddl) if engine == "oracle" else ("SQLSTATE '23505'" in ddl)


def test_db2_header_states_the_real_collation_rule() -> None:
    text = (_MIGRATIONS / "migrations_db2" / _MIGRATION_NAME["migrations_db2"]).read_text(encoding="utf-8")
    header = "\n".join(line for line in text.splitlines() if line.startswith("--"))
    assert "default case-insensitive comparison" not in header
    assert "case-SENSITIVELY" in header
    assert "pad-compare trailing blanks" in header


# ── the live arms skip only when the DSN variable is absent ──────────────────


@pytest.mark.parametrize("engine", ["oracle", "db2"])
def test_the_live_arm_skips_only_without_its_dsn_variable(engine: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.persistence import agent_identity_sql_arms as arms

    make = arms.make_oracle_repo if engine == "oracle" else arms.make_db2_repo
    variable = arms.ORACLE_DSN_ENV if engine == "oracle" else arms.DB2_DSN_ENV
    monkeypatch.delenv(variable, raising=False)
    with pytest.raises(pytest.skip.Exception):
        make()
    # A DSN that names nothing reachable is a FAILURE, never a skip: the arm
    # does not hide a broken connection behind a skipped test.
    bogus = f"{engine}://nobody:nothing@127.0.0.1:1/NOWHERE"
    monkeypatch.setenv(variable, bogus)
    with pytest.raises(BaseException) as excinfo:  # a skip is a BaseException, so catch it too
        make()
    assert not isinstance(excinfo.value, pytest.skip.Exception), "the arm must fail, not skip"


def test_run_sync_returns_the_coroutine_result_and_raises_its_error() -> None:
    import asyncio

    from tests.persistence.agent_identity_sql_arms import _run_sync

    async def value() -> int:
        return 41 + 1

    async def boom() -> int:
        raise KeyError("boom")

    assert _run_sync(value()) == 42

    async def inside_a_running_loop() -> tuple[int, str]:
        got = _run_sync(value())
        try:
            _run_sync(boom())
        except KeyError as exc:
            return got, str(exc)
        return got, "no error"

    assert asyncio.run(inside_a_running_loop()) == (42, "'boom'")


@pytest.mark.asyncio
async def test_db2_bounds_the_lock_wait_on_a_caller_transaction_too() -> None:
    conn = FakeConn(_enroll_handler())
    await _repo("db2").enroll(_tx(conn), **_enroll_kwargs())
    sqls = conn.sqls()
    assert sqls.count("SET CURRENT LOCK TIMEOUT 30") == 1
    assert sqls.index("SET CURRENT LOCK TIMEOUT 30") < next(
        i for i, sql in enumerate(sqls) if "agent_identity_fences" in sql
    )


# ── lock timeout versus deadlock ─────────────────────────────────────────────

_TIMEOUT_MESSAGES = [
    "ORA-30006: resource busy; acquire with WAIT timeout expired",
    "ORA-00054: resource busy and acquire with NOWAIT specified",
    'SQL0911N  The current transaction has been rolled back because of a deadlock or timeout.  Reason code "68".  SQLSTATE=40001',
    'SQL0913N  Unsuccessful execution caused by deadlock or timeout. Reason code "68".  SQLSTATE=57033',
]
_DEADLOCK_MESSAGES = [
    "ORA-00060: deadlock detected while waiting for resource",
    'SQL0911N  The current transaction has been rolled back because of a deadlock or timeout.  Reason code "2".  SQLSTATE=40001',
    'SQL0913N  Unsuccessful execution caused by deadlock or timeout. Reason code "2".  SQLSTATE=57033',
    "SQLCODE=-911, SQLSTATE=40001",
]


@pytest.mark.parametrize("message", _TIMEOUT_MESSAGES)
def test_only_a_genuine_lock_timeout_is_a_fence_wait_failure(message: str) -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    assert is_fence_lock_wait_failure(_DriverError(message))


@pytest.mark.parametrize("message", _DEADLOCK_MESSAGES)
def test_a_deadlock_is_not_a_fence_wait_failure(message: str) -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    assert not is_fence_lock_wait_failure(_DriverError(message))


def test_a_driver_wrapper_preserves_db2_lock_timeout_classification() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("fetchone returned a result with an exception set")
    wrapper.__context__ = _DriverError('Fetch Failure: SQL0911N deadlock or timeout. Reason code "68". SQLSTATE=40001')
    assert is_fence_lock_wait_failure(wrapper)


def test_a_driver_wrapper_preserves_db2_deadlock_classification() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("driver wrapper")
    wrapper.__context__ = _DriverError('SQL0911N deadlock or timeout. Reason code "2".')
    assert not is_fence_lock_wait_failure(wrapper)


@pytest.mark.parametrize("message", _TIMEOUT_MESSAGES + _DEADLOCK_MESSAGES)
def test_a_driver_wrapper_preserves_explicit_cause_classification(message: str) -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("driver wrapper")
    wrapper.__cause__ = _DriverError(message)
    assert is_fence_lock_wait_failure(wrapper) is (message in _TIMEOUT_MESSAGES)


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ('SQL0911N deadlock or timeout. Reason code "68"', True),
        ('SQL0913N unsuccessful execution. Reason code "2"', False),
        ("ORA-30006 resource busy", True),
        ("ORA-00060 deadlock detected", False),
    ],
)
def test_a_explicit_cause_is_not_masked_by_suppressed_context(message: str, expected: bool) -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("driver wrapper")
    wrapper.__cause__ = _DriverError(message)
    wrapper.__context__ = _DriverError('SQL0911N timeout. Reason code "68"')
    wrapper.__suppress_context__ = True
    assert is_fence_lock_wait_failure(wrapper) is expected


def test_suppressed_context_does_not_consult_context_for_a_reasonless_marker() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("SQL0911N lock wait")
    wrapper.__context__ = _DriverError('SQL0911N timeout. Reason code "68"')
    wrapper.__suppress_context__ = True
    assert not is_fence_lock_wait_failure(wrapper)


def test_a_reasonless_outer_marker_uses_its_unsuppressed_context() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("SQL0911N lock wait")
    wrapper.__context__ = _DriverError('SQL0911N timeout. Reason code "68"')
    assert is_fence_lock_wait_failure(wrapper)


def test_explicit_cause_takes_precedence_over_context() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper: BaseException | None = None
    try:
        try:
            raise _DriverError("ORA-00060 deadlock")
        except _DriverError:
            cause = _DriverError("ORA-30006 timeout")
            raise RuntimeError("wrapper") from cause
    except RuntimeError as caught:
        wrapper = caught
    assert wrapper is not None
    assert wrapper.__cause__ is not None
    assert wrapper.__context__ is not None
    assert is_fence_lock_wait_failure(wrapper)


def test_suppressed_context_is_not_consulted() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper: BaseException | None = None
    try:
        try:
            raise _DriverError("ORA-30006 timeout")
        except _DriverError:
            raise RuntimeError("replacement") from None
    except RuntimeError as caught:
        wrapper = caught
    assert wrapper is not None
    assert wrapper.__context__ is not None
    assert wrapper.__suppress_context__ is True
    assert not is_fence_lock_wait_failure(wrapper)


def test_explicit_cause_is_followed_instead_of_context() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = RuntimeError("wrapper")
    wrapper.__context__ = _DriverError("ORA-00060 deadlock")
    wrapper.__cause__ = _DriverError("SQL0911N Reason code 68")
    assert is_fence_lock_wait_failure(wrapper)


def test_reasonless_db2_marker_falls_through_to_inner_reason() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = _DriverError("driver diagnostic SQL0911N")
    wrapper.__cause__ = _DriverError('SQL0911N Reason code "68"')
    assert is_fence_lock_wait_failure(wrapper)


def test_an_earlier_deadlock_is_not_masked_by_a_timeout_cause() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    timeout = _DriverError("ORA-30006 resource busy")
    deadlock = _DriverError("ORA-00060 deadlock detected")
    deadlock.__cause__ = timeout
    wrapper = SystemError("driver wrapper")
    wrapper.__context__ = deadlock
    assert not is_fence_lock_wait_failure(wrapper)


def test_a_cyclic_exception_chain_terminates() -> None:
    from mnemos.persistence.agent_identity_sql import is_fence_lock_wait_failure

    wrapper = SystemError("driver wrapper")
    cause = _DriverError("inner cause")
    wrapper.__cause__ = cause
    cause.__context__ = wrapper
    assert not is_fence_lock_wait_failure(wrapper)


@pytest.mark.asyncio
@_engines()
@pytest.mark.parametrize("message", _TIMEOUT_MESSAGES[:1] + _TIMEOUT_MESSAGES[2:3])
async def test_a_timeout_on_a_fence_is_a_typed_conflict_with_its_cause(engine: str, message: str) -> None:
    conn = FakeConn(lambda sql, params: _DriverError(message) if "FROM agent_identity_fences" in sql else None)
    with pytest.raises(AgentIdentityConflict) as excinfo:
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())
    assert isinstance(excinfo.value.__cause__, _DriverError)


@pytest.mark.asyncio
@_engines()
@pytest.mark.parametrize("message", _DEADLOCK_MESSAGES)
async def test_a_deadlock_on_a_fence_surfaces_unchanged(engine: str, message: str) -> None:
    """The transaction is dead (Db2 rolled it back); the original error reaches the caller untouched."""
    error = _DriverError(message)
    conn = FakeConn(lambda sql, params: error if "FROM agent_identity_fences" in sql else None)
    with pytest.raises(_DriverError) as excinfo:
        await _repo(engine).enroll(_tx(conn), **_enroll_kwargs())
    assert excinfo.value is error
    assert not [sql for sql in conn.sqls() if sql.startswith("INSERT")]
