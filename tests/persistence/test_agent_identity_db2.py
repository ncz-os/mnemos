"""Db2 agent-identity repository: SQL shape and bind-count consistency.

No live Db2 runs in CI: ``ibm_db`` is amd64-only and the test container does
not ship it. A scripted cursor records every statement and, more
importantly, checks that every ``?`` positional bind in the SQL has exactly
one parameter supplied — Db2 rejects both a missing bind and an unused one,
and a recording stub that ignored the mismatch would let either through. The
live check is the contract suite's ``db2`` arms, which run when
``MNEMOS_TEST_DB2_DSN`` names a disposable Db2 service.

The stub also enforces the dialect rules the module claims:

* no Oracle-only tokens (``SYSTIMESTAMP``, ``NVL``, ``FROM DUAL``, ``:name``
  named binds, ``ROWNUM``, ``VARCHAR2``) reach the cursor — the module emits
  native Db2 SQL so it runs on both the compat and the native cursor;
* the first-creation INSERT is a plain ``INSERT`` with plain repeated ``?``
  markers bound positionally — the ``agent_id`` primary key decides the
  conflict and SQLSTATE 23505 / SQL0803N is the duplicate classification;
* the nonce first-use claim is a plain ``INSERT`` with no conflict clause:
  Db2 has no ``ON CONFLICT`` vocabulary, so a duplicate claim is the
  unique-key error, classified as a replay;
* page caps are ``FETCH FIRST ? ROWS ONLY`` with the size as a bound
  parameter, never ``ROWNUM`` or ``LIMIT`` (pinned in
  ``test_agent_identity_oracle_db2_units.py``).
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.agent_identity_sql import IDENTITY_COLUMNS
from mnemos.persistence.base import AgentIdentityDuplicate, AgentIdentityRecord, AgentNonceRecordResult
from mnemos.persistence.db2_agent_identity import Db2AgentIdentityOps, Db2AgentIdentityRepository

_MIGRATION = (
    Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / "migrations_db2" / "0088_agent_identities.sql"
)

#: Oracle-only tokens the module must never emit (the native cursor rejects
#: them outright; the compat cursor would rewrite them, hiding a dialect
#: mistake until the native path broke).
_FORBIDDEN_TOKENS = ("SYSTIMESTAMP", "NVL(", "FROM DUAL", "ROWNUM", "VARCHAR2", "ON CONFLICT", "LIMIT ")

#: The canonical test instants and shapes the contract suite uses; the
#: repository never reads the clock, so these are the exact stored values.
T0 = "2026-01-01T00:00:00.000000Z"
AGENT_ID = "agent-research-01"
PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
NONCE_A = "ECAwQFBgcICQoLDA0ODwAQ"

_SELECT_LIST = re.compile(r"^\s*SELECT\s+(.*?)\s+FROM\s", re.IGNORECASE | re.DOTALL)


def _select_columns(sql: str) -> tuple[tuple[str, ...], ...] | None:
    """The column names a SELECT statement projects, lower-cased."""
    match = _SELECT_LIST.match(sql)
    if match is None:
        return None
    columns = match.group(1)
    if columns.strip() == "*":
        return (("row",),)
    out: list[tuple[str, ...]] = []
    for item in columns.split(","):
        name = item.strip().split()[-1]  # ``expr AS name`` keeps the alias
        out.append((name.lower(),))
    return tuple(out)


def _identity_row() -> tuple[Any, ...]:
    return (
        AGENT_ID,
        "alice",
        PUBLIC_KEY,
        None,
        None,
        1,
        T0,
        None,
        None,
        None,
        "alice",
        "root",
        1,
        None,
        None,
    )


class ScriptedCursor:
    """Records statements, enforces bind-count agreement, replays queued rows.

    ``rows`` is the queue of rows every ``fetchone``/``fetchall`` answers, in
    statement order. The cursor derives each read's column names from the
    statement's own SELECT projection, so a fake row materializes under the
    names its statement selects. An exhausted queue answers an absent row.
    """

    def __init__(self, rows: list[Any] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows = list(rows or [])
        self.description: tuple[tuple[str, ...], ...] | None = None
        self.rowcount = 1

    async def execute(self, sql: str, params: Any = None) -> None:
        # Every ``?`` in the SQL must have exactly one parameter supplied.
        wanted = len(re.findall(r"\?", sql))
        supplied = len(params) if isinstance(params, tuple) else 0
        assert wanted == supplied, f"bind mismatch: sql has {wanted} ? but {supplied} params supplied: {sql}"
        # No Oracle-only token may reach the cursor.
        upper = sql.upper()
        for token in _FORBIDDEN_TOKENS:
            assert token not in upper, f"forbidden Oracle token {token!r} in Db2 SQL: {sql}"
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))
        derived = _select_columns(sql)
        if derived is not None:
            self.description = derived

    async def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


class _Db2Error(Exception):
    """Stand-in for the driver's unique-constraint error."""


class Db2DuplicateCursor(ScriptedCursor):
    """A cursor whose first INSERT raises the Db2 unique-key violation."""

    async def execute(self, sql: str, params: Any = None) -> None:
        if sql.strip().upper().startswith("INSERT"):
            raise _Db2Error("SQLSTATE=23505 SQL0803N DB2 unique key violation on pk_agent_identities")
        await super().execute(sql, params)


def _tx(cursor: ScriptedCursor) -> Any:
    class Conn:
        def cursor(self) -> ScriptedCursor:
            return cursor

    return SimpleNamespace(conn=Conn())


def _sqls(cursor: ScriptedCursor) -> list[str]:
    return [sql for sql, _ in cursor.executed]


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
        "possession_proof": b"\x01\x02\x03\x04" * 16,
    }
    kwargs.update(overrides)
    return kwargs


# ── first-creation insert ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_enroll_insert_binds_positionally_with_repeated_question_marks() -> None:
    cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    repo = Db2AgentIdentityRepository(pool=object())
    record = await repo.enroll(_tx(cursor), **_enroll_kwargs())
    assert isinstance(record, AgentIdentityRecord)
    inserts = [sql for sql in _sqls(cursor) if sql.startswith("INSERT INTO agent_identities")]
    assert inserts, "the first-creation INSERT must run"
    insert = inserts[0]
    # Plain repeated ``?`` markers, never an indexed spelling and never a
    # named bind: Db2 has exactly one bind style.
    assert insert.count("?") == len(IDENTITY_COLUMNS)
    assert "?0" not in insert and "?1" not in insert
    assert ":p0" not in insert and ":p1" not in insert
    assert "ON CONFLICT" not in insert.upper()


@pytest.mark.asyncio
async def test_enroll_maps_sqlstate_23505_to_the_typed_duplicate() -> None:
    cursor = Db2DuplicateCursor(rows=[(0,), (0,), (0,), (0,)])
    repo = Db2AgentIdentityRepository(pool=object())
    with pytest.raises(AgentIdentityDuplicate):
        await repo.enroll(_tx(cursor), **_enroll_kwargs())


@pytest.mark.asyncio
async def test_enroll_lets_a_non_duplicate_error_surface() -> None:
    class OtherErrorCursor(ScriptedCursor):
        async def execute(self, sql: str, params: Any = None) -> None:
            if sql.strip().upper().startswith("INSERT"):
                raise _Db2Error("SQLSTATE=23502 SQL0104N cannot insert NULL into a NOT NULL column")
            await super().execute(sql, params)

    cursor = OtherErrorCursor(rows=[(0,), (0,), (0,), (0,)])
    repo = Db2AgentIdentityRepository(pool=object())
    with pytest.raises(_Db2Error):
        await repo.enroll(_tx(cursor), **_enroll_kwargs())


# ── nonce first-use claim ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_nonce_claim_is_a_plain_insert_with_no_conflict_clause() -> None:
    repo = Db2AgentIdentityRepository(pool=object())
    enroll_cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    await repo.enroll(_tx(enroll_cursor), **_enroll_kwargs())
    cursor = ScriptedCursor(
        rows=[
            (0,),
            ("alice", None),
            None,
            (0,),
            (0,),
            (AGENT_ID, NONCE_A, T0, T0),
        ]
    )
    result: AgentNonceRecordResult = await repo.record_nonce(
        _tx(cursor),
        agent_id=AGENT_ID,
        nonce=NONCE_A,
        first_seen_at=T0,
        expires_at="2026-01-01T00:10:00.000000Z",
    )
    assert result.first_seen is True
    inserts = [sql for sql in _sqls(cursor) if sql.startswith("INSERT INTO agent_identity_nonces")]
    assert inserts, "the first-use claim INSERT must run"
    insert = inserts[0]
    assert "ON CONFLICT" not in insert.upper(), "Db2 has no ON CONFLICT vocabulary"
    assert insert.count("?") == 4
    assert "?0" not in insert and "?1" not in insert


@pytest.mark.asyncio
async def test_nonce_claim_maps_sqlstate_23505_to_a_replay_not_an_error() -> None:
    class ReplayCursor(ScriptedCursor):
        """The replay check finds nothing, then the claim raises the Db2
        unique-key violation (a concurrent writer landed it first)."""

        async def execute(self, sql: str, params: Any = None) -> None:
            if sql.strip().upper().startswith("INSERT INTO AGENT_IDENTITY_NONCES"):
                raise _Db2Error("SQLSTATE=23505 SQL0803N DB2 unique key violation on pk_agent_identity_nonces")
            await super().execute(sql, params)

    repo = Db2AgentIdentityRepository(pool=object())
    enroll_cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    await repo.enroll(_tx(enroll_cursor), **_enroll_kwargs())
    cursor = ReplayCursor(
        rows=[
            (0,),
            ("alice", None),
            None,
            (0,),
            (0,),
            (AGENT_ID, NONCE_A, T0, T0),
        ]
    )
    result = await repo.record_nonce(
        _tx(cursor),
        agent_id=AGENT_ID,
        nonce=NONCE_A,
        first_seen_at=T0,
        expires_at="2026-01-01T00:10:00.000000Z",
    )
    assert result.first_seen is False, "a duplicate claim is a replay, never a failure"


# ── dialect guarantees ───────────────────────────────────────────────────────


def test_ops_binds_positionally_not_by_name() -> None:
    # The Db2 ops seam executes the statement with a positional tuple, the one
    # bind style Db2 has: its render step keeps every ``?`` and never
    # introduces a named-bind spelling.
    sql, values = Db2AgentIdentityOps.render("SELECT a FROM t WHERE x = ? AND y = ?", ("v1", "v2"))
    assert sql == "SELECT a FROM t WHERE x = ? AND y = ?"
    assert values == ("v1", "v2")
    assert ":p" not in sql


def test_migration_exists_and_is_additive() -> None:
    assert _MIGRATION.exists(), "the Db2 agent-identity migration must ship"
    text = _MIGRATION.read_text(encoding="utf-8")
    for table in ("agent_identities", "agent_identity_key_history", "agent_identity_nonces"):
        assert table in text.lower()
    # Additive and replay-safe: the CONTINUE HANDLER on 42710.
    assert "42710" in text
    assert "DROP TABLE" not in text.upper()


def test_migration_carries_the_canonical_instant_columns() -> None:
    text = _MIGRATION.read_text(encoding="utf-8")
    # Strip comments before the type check: the header explains the dialect
    # decision and names TIMESTAMP as the type this shape does NOT use. The
    # DDL itself must carry no TIMESTAMP type — the contract pins ONE canonical
    # text form for every instant, and a native timestamp type would
    # renormalize the fractional precision on the way in and break the text
    # comparison the gates rely on. The per-column checks below pin the
    # dialect-correct VARCHAR(32) shape each instant carries.
    ddl = re.sub(r"--[^\n]*", "", text)
    assert "TIMESTAMP" not in ddl.upper()
    instant_columns = ("created_at", "expires_at", "revoked_at", "superseded_at", "first_seen_at")
    for column in instant_columns:
        assert column in ddl.lower()
        # Every instant column is VARCHAR(32): the canonical form is exactly
        # 32 characters, so the column holds it byte-identically.
        pattern = re.compile(rf"\b{column}\s+VARCHAR\(32\)", re.IGNORECASE)
        assert pattern.search(ddl), f"{column} must be VARCHAR(32) in the Db2 migration"
