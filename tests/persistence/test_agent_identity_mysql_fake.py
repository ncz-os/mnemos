"""Fake-cursor dialect tests for the MySQL-family agent-identity repository.

The live MySQL and MariaDB arms of the agent-identity contract suite live in
``tests/persistence/test_agent_identity_contract.py`` and run only when the
matching DSN environment variable is set. This module pins the same dialect
properties WITHOUT a live server, through a recording fake driver, so the
MySQL-family rendering is covered on every run:

* the ops seam renders the neutral ``?`` template as this engine's ``%s``
  positional binds, reports an affected-row count as ``cursor.rowcount``, and
  rebuilds every row as a column-name-keyed dict from ``cursor.description``;
* the first-creation writes (identity row, replay nonce) are plain
  ``INSERT`` statements — never ``INSERT IGNORE``, never ``ON CONFLICT``, never
  a ``RETURNING`` clause — and a duplicate-key error is the decision, while
  any other error surfaces untouched;
* the cap-checked critical section takes a MySQL named session lock
  (``GET_LOCK``) whose name is deterministic and fits the engine's 64-character
  limit, and a lock that could not be taken is a typed conflict;
* the inline DDL and the numbered migrations declare explicit binary collations
  on the matched columns and store every instant as ``VARCHAR(32)`` in the one
  canonical form — never a ``TIMESTAMP`` column that would renormalize the
  fractional precision;
* both facades advertise the agent-identity capability and MariaDB inherits the
  MySQL repository unchanged.

The shared repository semantics live in
:mod:`mnemos.persistence.agent_identity_sql` and are exercised by the contract
suite and the live pool tests; this file is only about the MySQL-family
dialect seam and is NEVER the only evidence that a statement is valid SQL.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from mnemos.persistence.agent_identity_sql import IDENTITY_COLUMNS, IDENTITY_TABLE
from mnemos.persistence.base import AGENT_IDENTITY_CAPABILITY, AgentIdentityConflict
from mnemos.persistence.mariadb import MariadbBackend
from mnemos.persistence.mysql import (
    _DDL_AGENT_IDENTITIES,
    _DDL_AGENT_IDENTITY_KEY_HISTORY,
    _DDL_AGENT_IDENTITY_NONCES,
    MysqlAgentIdentityOps,
    MysqlAgentIdentityRepository,
    _ensure_mysql_agent_identity_schema,
    _mysql_agent_identity_fence_lock_name,
)

T0 = "2026-01-01T00:00:00.000000Z"

#: The columns the identity DDLs declare as instants. Every one is a
#: ``VARCHAR(32)`` in the one canonical form, never a ``TIMESTAMP``.
#: ``rotated_from`` is deliberately absent: it is an agent-id link
#: (``VARCHAR(191)``), not an instant.
_INSTANT_COLUMNS = ("created_at", "expires_at", "revoked_at", "superseded_at", "first_seen_at")


# ── fake driver ──────────────────────────────────────────────────────────────


class _FakeCursor:
    """A cursor that records each statement and answers from the store."""

    def __init__(self, store: _FakeStore) -> None:
        self._store = store
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.rowcount = 0
        self._rows: list[tuple[Any, ...]] = []

    async def __aenter__(self) -> _FakeCursor:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        self._store.executed.append((sql, tuple(params)))
        self.rowcount, self.description, self._rows = self._store.respond(sql, tuple(params))

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeConn:
    """The connection surface the ops seam and schema provisioner use."""

    def __init__(self, store: _FakeStore) -> None:
        self._store = store

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._store)


class _FakeStore:
    """Records every statement; ``respond`` returns ``(rowcount, desc, rows)``.

    ``respond`` is a callable the test supplies so each statement shape can be
    answered with the canned row count / description / rows it needs. The
    default answers with an empty result, which is enough for the write-path
    tests that only read ``rowcount``.
    """

    def __init__(self, respond: Any = None) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self._respond = respond or (lambda sql, params: (0, None, []))

    def respond(self, sql: str, params: tuple[Any, ...]) -> tuple[int, Any, list[Any]]:
        return self._respond(sql, params)

    @property
    def sqls(self) -> list[str]:
        return [sql for sql, _params in self.executed]


def _identity_params(**overrides: Any) -> dict[str, Any]:
    """A complete first-creation parameter dict keyed by ``IDENTITY_COLUMNS``."""
    base: dict[str, Any] = {
        "agent_id": "agent-research-01",
        "user_id": "alice",
        "public_key": b"\x01" * 32,
        "label": None,
        "scopes": None,
        "key_version": 1,
        "created_at": T0,
        "expires_at": None,
        "revoked_at": None,
        "rotated_from": None,
        "owner_id": "alice",
        "enrolled_by": "root",
        "proof_recorded": 1,
        "rotated_by": None,
        "superseded_at": None,
    }
    base.update(overrides)
    return base


def _ddl_body(sql: str) -> str:
    """The DDL with ``--`` comment lines removed and whitespace collapsed.

    The migration files carry a long explanatory header that mentions
    ``TIMESTAMP`` to explain why it is NOT used; the shape assertions read the
    DDL body only, so a word in a comment never trips them.
    """
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    return " ".join(body.split())


def _repo() -> MysqlAgentIdentityRepository:
    """A repository whose pool is never touched by the seams under test."""
    return MysqlAgentIdentityRepository(pool=None)


# ── ops seam: rendering, row count, row shape ────────────────────────────────


@pytest.mark.asyncio
async def test_ops_renders_neutral_template_as_positional_binds() -> None:
    store = _FakeStore(respond=lambda sql, params: (1, None, []))
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    affected = await ops.execute("UPDATE t SET col = ? WHERE id = ?", 7, "a1")
    assert affected == 1
    sql, params = store.executed[0]
    assert sql == "UPDATE t SET col = %s WHERE id = %s"
    assert params == (7, "a1")


@pytest.mark.asyncio
async def test_ops_reports_rowcount_and_rebuilds_rows_as_column_dicts() -> None:
    description = (("agent_id",), ("key_version",), ("created_at",))
    rows = [("agent-research-01", 2, T0), ("agent-research-02", 1, T0)]
    store = _FakeStore(respond=lambda sql, params: (0, description, rows))
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    found = await ops.fetchall("SELECT agent_id, key_version, created_at FROM agent_identities")
    assert found == [
        {"agent_id": "agent-research-01", "key_version": 2, "created_at": T0},
        {"agent_id": "agent-research-02", "key_version": 1, "created_at": T0},
    ]
    # A single-row read rebuilds the same column-name-keyed dict shape.
    one_store = _FakeStore(respond=lambda sql, params: (0, (("agent_id",),), [("agent-research-02",)]))
    one_ops = MysqlAgentIdentityOps(_FakeConn(one_store))
    one = await one_ops.fetchone("SELECT agent_id FROM agent_identities WHERE agent_id = ?")
    assert one == {"agent_id": "agent-research-02"}


@pytest.mark.asyncio
async def test_ops_scalar_returns_the_first_column_of_the_first_row() -> None:
    store = _FakeStore(respond=lambda sql, params: (0, (("n",),), [(1,)]))
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    assert await ops.scalar("SELECT GET_LOCK(%s, %s)", "lock", 10) == 1


# ── first-creation write: the dialect's conflict-safe insert ─────────────────


@pytest.mark.asyncio
async def test_insert_first_is_a_plain_insert_decided_by_the_duplicate_key_error() -> None:
    store = _FakeStore()
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    assert await _repo()._insert_first(ops, _identity_params()) is True
    sql, params = store.executed[0]
    assert sql.startswith(f"INSERT INTO {IDENTITY_TABLE}")
    for banned in ("INSERT IGNORE", "ON CONFLICT", "RETURNING", "ON DUPLICATE"):
        assert banned not in sql.upper()
    # Every column is bound positionally, in the shared core's column order.
    assert len(params) == len(IDENTITY_COLUMNS)
    assert params == tuple(_identity_params()[column] for column in IDENTITY_COLUMNS)


@pytest.mark.asyncio
async def test_insert_first_reports_a_duplicate_key_as_not_inserted() -> None:
    def respond(sql: str, params: tuple[Any, ...]) -> tuple[int, Any, list[Any]]:
        raise Exception("Duplicate entry 'agent-research-01' for key 'agent_identities.PRIMARY'")

    ops = MysqlAgentIdentityOps(_FakeConn(_FakeStore(respond=respond)))
    assert await _repo()._insert_first(ops, _identity_params()) is False


@pytest.mark.asyncio
async def test_insert_first_lets_a_non_duplicate_error_surface_untouched() -> None:
    def respond(sql: str, params: tuple[Any, ...]) -> tuple[int, Any, list[Any]]:
        raise ValueError("boom")

    ops = MysqlAgentIdentityOps(_FakeConn(_FakeStore(respond=respond)))
    with pytest.raises(ValueError):
        await _repo()._insert_first(ops, _identity_params())


_NONCE_PARAMS = {"agent_id": "agent-research-01", "nonce": "n" * 16, "first_seen_at": T0, "expires_at": T0}


@pytest.mark.asyncio
async def test_insert_nonce_is_a_plain_insert_with_no_conflict_clause() -> None:
    store = _FakeStore()
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    assert await _repo()._insert_nonce(ops, dict(_NONCE_PARAMS)) is True
    sql, params = store.executed[0]
    assert sql.startswith("INSERT INTO agent_identity_nonces")
    for banned in ("INSERT IGNORE", "ON CONFLICT", "RETURNING"):
        assert banned not in sql.upper()
    assert params == ("agent-research-01", "n" * 16, T0, T0)


@pytest.mark.asyncio
async def test_insert_nonce_reports_a_duplicate_key_as_a_replay_and_surfaces_other_errors() -> None:
    def duplicate(sql: str, params: tuple[Any, ...]) -> tuple[int, Any, list[Any]]:
        raise Exception("Duplicate entry for key 'agent_identity_nonces.PRIMARY'")

    def other(sql: str, params: tuple[Any, ...]) -> tuple[int, Any, list[Any]]:
        raise ValueError("boom")

    assert (
        await _repo()._insert_nonce(
            MysqlAgentIdentityOps(_FakeConn(_FakeStore(respond=duplicate))), dict(_NONCE_PARAMS)
        )
        is False
    )
    with pytest.raises(ValueError):
        await _repo()._insert_nonce(MysqlAgentIdentityOps(_FakeConn(_FakeStore(respond=other))), dict(_NONCE_PARAMS))


# ── the cap-checked critical section fence ───────────────────────────────────


def test_fence_lock_name_is_deterministic_and_fits_the_engine_limit() -> None:
    name = _mysql_agent_identity_fence_lock_name("identities:alice")
    assert len(name) <= 64
    assert name == _mysql_agent_identity_fence_lock_name("identities:alice")
    assert name != _mysql_agent_identity_fence_lock_name("identities:bob")


@pytest.mark.asyncio
async def test_write_fence_takes_a_named_session_lock_and_records_it() -> None:
    store = _FakeStore(respond=lambda sql, params: (0, (("locked",),), [(1,)]))
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    await _repo()._write_fence(ops, "identities:alice")
    sql, params = store.executed[0]
    assert sql == "SELECT GET_LOCK(%s, %s)"
    lock_name = params[0]
    assert len(lock_name) <= 64
    assert params[1] == 10
    assert ops.fence_locks == {lock_name}


@pytest.mark.asyncio
async def test_write_fence_raises_a_typed_conflict_when_the_lock_could_not_be_taken() -> None:
    store = _FakeStore(respond=lambda sql, params: (0, (("locked",),), [(0,)]))
    ops = MysqlAgentIdentityOps(_FakeConn(store))
    with pytest.raises(AgentIdentityConflict):
        await _repo()._write_fence(ops, "identities:alice")
    assert not ops.fence_locks


class _FakeTx:
    """The slice of a caller transaction the fence uses."""

    def __init__(self) -> None:
        self.held: set[str] = set()

    def named_lock_held(self, name: str) -> bool:
        return name in self.held

    def hold_named_lock(self, name: str) -> None:
        self.held.add(name)


@pytest.mark.asyncio
async def test_write_fence_registers_the_lock_with_a_caller_transaction_and_never_retakes_it() -> None:
    store = _FakeStore(respond=lambda sql, params: (0, (("locked",),), [(1,)]))
    tx = _FakeTx()
    ops = MysqlAgentIdentityOps(_FakeConn(store), tx)
    await _repo()._write_fence(ops, "identities:alice")
    await _repo()._write_fence(ops, "identities:alice")
    assert len(store.executed) == 1
    assert len(tx.held) == 1
    # The caller's transaction owns the lock, so the call scope has nothing to release.
    assert not ops.fence_locks


# ── the inline DDL and the numbered migrations carry the dialect shape ───────


def test_inline_ddl_declares_binary_collations_and_varchar_instants() -> None:
    for ddl in (_DDL_AGENT_IDENTITIES, _DDL_AGENT_IDENTITY_KEY_HISTORY, _DDL_AGENT_IDENTITY_NONCES):
        body = _ddl_body(ddl)
        assert "CREATE TABLE IF NOT EXISTS" in body
        # The matched identifier columns carry explicit binary collations: the
        # ascii-only agent_id / nonce always, and the principal / owner /
        # enroller / label columns (utf8mb4) wherever the table has them. The
        # nonce table carries no utf8mb4 column, so its check is conditional.
        assert "COLLATE ascii_bin" in body
        if "user_id " in body:
            assert "COLLATE utf8mb4_bin" in body
        # Every instant is a fixed-width VARCHAR, never a renormalizing type.
        assert "TIMESTAMP" not in body.upper()
        for column in _INSTANT_COLUMNS:
            if f"{column} " in body:
                assert f"{column} VARCHAR(32)" in body, column


def test_identity_ddl_fences_on_the_primary_keys_the_contract_names() -> None:
    assert "PRIMARY KEY (agent_id)" in _ddl_body(_DDL_AGENT_IDENTITIES)
    assert "PRIMARY KEY (agent_id, key_version)" in _ddl_body(_DDL_AGENT_IDENTITY_KEY_HISTORY)
    assert "PRIMARY KEY (agent_id, nonce)" in _ddl_body(_DDL_AGENT_IDENTITY_NONCES)


@pytest.mark.asyncio
async def test_schema_provisioner_runs_the_three_idempotent_ddls() -> None:
    store = _FakeStore()
    await _ensure_mysql_agent_identity_schema(_FakeConn(store))
    assert len(store.executed) == 3
    joined = "\n".join(store.sqls)
    assert "CREATE TABLE IF NOT EXISTS agent_identities" in joined
    assert "CREATE TABLE IF NOT EXISTS agent_identity_key_history" in joined
    assert "CREATE TABLE IF NOT EXISTS agent_identity_nonces" in joined


def test_numbered_migrations_are_the_dialect_twins() -> None:
    root = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"
    for directory in ("migrations_mysql", "migrations_mariadb"):
        body = _ddl_body((root / directory / "0084_agent_identities.sql").read_text(encoding="utf-8"))
        assert "CREATE TABLE IF NOT EXISTS agent_identities" in body
        assert "CREATE TABLE IF NOT EXISTS agent_identity_key_history" in body
        assert "CREATE TABLE IF NOT EXISTS agent_identity_nonces" in body
        assert "COLLATE ascii_bin" in body
        assert "COLLATE utf8mb4_bin" in body
        assert "TIMESTAMP" not in body.upper()


# ── the facades advertise the capability and MariaDB inherits the repository ─


def test_both_facades_advertise_the_agent_identity_capability() -> None:
    from mnemos.persistence.mysql import MysqlBackend

    assert AGENT_IDENTITY_CAPABILITY == "agent_identities"
    assert MysqlBackend._supports_agent_identities_persistence is True
    assert MariadbBackend._supports_agent_identities_persistence is True
    # MariaDB speaks the MySQL wire protocol: it inherits the MySQL facade, so
    # it inherits the MySQL agent-identity repository unchanged.
    assert issubclass(MariadbBackend, MysqlBackend)
