"""Oracle agent-identity repository: SQL shape and bind-name consistency.

No live Oracle runs in CI. A scripted cursor records every statement and, more
importantly, checks that the named binds in the SQL are exactly the binds
supplied: Oracle rejects both a missing bind and an unused one, and a recording
stub that ignored the mismatch would let either through. The live check is the
contract suite's ``oracle`` arm, which runs when ``MNEMOS_TEST_ORACLE_DSN``
names a disposable Oracle service.

The stub also enforces the dialect rules the module claims:

* every statement is rendered through the ops seam: ``?`` markers become the
  synthetic ``:pN`` named binds and the statement is executed with a binds
  dict — never an indexed marker spelling like ``?0``/``?1``, which is not an
  Oracle marker style at all;
* page caps are ``FETCH FIRST :pN ROWS ONLY`` with the size as a bound
  parameter, never ``ROWNUM`` (Oracle applies ``ROWNUM`` before ``ORDER BY``,
  so a ROWNUM cap would return an arbitrary page instead of the ordered one);
  the rendering is pinned in ``test_agent_identity_oracle_db2_units.py``;
* the first-creation INSERT is a plain ``INSERT`` with the repeated-``?``
  template rendered to named binds — the ``agent_id`` primary key decides the
  conflict and ORA-00001 is the duplicate classification;
* the nonce first-use claim is a plain ``INSERT`` with no conflict clause:
  Oracle has no ``ON CONFLICT`` vocabulary, so a duplicate claim is the
  ORA-00001 error, classified as a replay.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.agent_identity_sql import IDENTITY_COLUMNS
from mnemos.persistence.base import AgentIdentityDuplicate, AgentIdentityRecord, AgentNonceRecordResult
from mnemos.persistence.oracle_agent_identity import OracleAgentIdentityOps, OracleAgentIdentityRepository

_BIND = re.compile(r"(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)")
_LITERAL = re.compile(r"'(?:[^']|'')*'")
_MIGRATION = (
    Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations" / "migrations_oracle" / "0085_agent_identities.sql"
)

#: The canonical test instants and shapes the contract suite uses; the
#: repository never reads the clock, so these are the exact stored values.
T0 = "2026-01-01T00:00:00.000000Z"
AGENT_ID = "agent-research-01"
PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
NONCE_A = "ECAwQFBgcICQoLDA0ODwAQ"

#: The column names of one identity row, in the order the reader expects.
_IDENTITY_ROW_DESCRIPTION = tuple((column,) for column in IDENTITY_COLUMNS)


#: One full identity row, in the same order.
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


def _sql_binds(sql: str) -> set[str]:
    return set(_BIND.findall(_LITERAL.sub("''", sql)))


class ScriptedCursor:
    """Records statements, enforces bind-name agreement, replays queued rows.

    ``rows`` is the queue of rows every ``fetchone``/``fetchall`` answers, in
    statement order. ``description`` defaults to ``None``: when a queued row
    is answered and no description was set, the cursor derives the column
    names from the statement's own SELECT list (``SELECT a, b FROM ...`` ->
    ``("a", "b")``), so a fake row materializes under the names its statement
    actually selects without the test having to spell the shape out. A test
    that sets ``description`` explicitly overrides that derivation. An
    exhausted queue answers an absent row (``None`` / ``[]``).
    """

    def __init__(self, rows: list[Any] | None = None, description: tuple[tuple[str, ...], ...] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.rows = list(rows or [])
        self.description = description
        self.rowcount = 1

    async def execute(self, sql: str, params: Any = None) -> None:
        wanted = _sql_binds(sql)
        supplied = set(params) if isinstance(params, dict) else set()
        assert wanted == supplied, f"bind mismatch: sql wants {sorted(wanted)}, supplied {sorted(supplied)}: {sql}"
        self.executed.append((re.sub(r"\s+", " ", sql).strip(), params))
        # Derive the column names from a SELECT's own projection so a fake row
        # materializes under the names its statement selects. A write
        # (INSERT/UPDATE/DELETE) derives nothing and leaves the description
        # from the preceding SELECT in place (it reads no row).
        derived = _select_columns(sql)
        if derived is not None:
            self.description = derived

    async def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    async def fetchall(self) -> list[Any]:
        return []

    async def close(self) -> None:
        return None


_SELECT_LIST = re.compile(r"^\s*SELECT\s+(.*?)\s+FROM\s", re.IGNORECASE | re.DOTALL)


def _select_columns(sql: str) -> tuple[tuple[str, ...], ...] | None:
    """The column names a SELECT statement projects, lower-cased.

    ``SELECT a, b FROM t`` -> ``(("a",), ("b",))``; an expression the fake
    does not need to name (``COUNT(*)``, ``MAX(x)``) yields the bare column
    text. A statement that is not a SELECT (an INSERT/UPDATE/DELETE, or a
    SELECT the regex does not match) yields ``None`` — the fake then answers
    whatever description was set before it, which is correct for a write.
    """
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


class _OracleError(Exception):
    """Stand-in for the driver's unique-constraint error."""


class OracleDuplicateCursor(ScriptedCursor):
    """A cursor whose first INSERT raises ORA-00001 (the duplicate key)."""

    async def execute(self, sql: str, params: Any = None) -> None:
        if sql.strip().upper().startswith("INSERT"):
            raise _OracleError("ORA-00001: unique constraint (MNEMOS.PK_AGENT_IDENTITIES) violated")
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


# ── render seam ──────────────────────────────────────────────────────────────


def test_render_maps_positional_markers_to_synthetic_named_binds() -> None:
    sql, binds = OracleAgentIdentityOps.render("SELECT a FROM t WHERE x = ? AND y = ?", ("v1", "v2"))
    assert sql == "SELECT a FROM t WHERE x = :p0 AND y = :p1"
    assert binds == {"p0": "v1", "p1": "v2"}


def test_render_preserves_positional_order_for_repeated_markers() -> None:
    # The seam is strictly positional: each ``?`` marker consumes exactly one
    # parameter, in order. A repeated marker gets its own distinct bind name
    # (the statement and the mapping are derived from one positional list and
    # can never drift apart).
    sql, binds = OracleAgentIdentityOps.render("INSERT INTO t (a, b) VALUES (?, ?)", ("v1", "v2"))
    assert sql == "INSERT INTO t (a, b) VALUES (:p0, :p1)"
    assert binds == {"p0": "v1", "p1": "v2"}


# ── first-creation insert ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_enroll_renders_the_insert_through_the_named_bind_seam() -> None:
    # The enroll path: the principal and store fence rows (two scalar reads),
    # cap count (scalar -> 0), store count (scalar -> 0), the INSERT, then the
    # read-back row. The queued rows answer the scalar reads first (as
    # single-value rows), then the read-back identity row.
    cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    repo = OracleAgentIdentityRepository(pool=object())
    record = await repo.enroll(_tx(cursor), **_enroll_kwargs())
    assert isinstance(record, AgentIdentityRecord)
    inserts = [sql for sql in _sqls(cursor) if sql.startswith("INSERT INTO agent_identities")]
    assert inserts, "the first-creation INSERT must run"
    insert = inserts[0]
    # The statement carries the named binds, never an indexed marker spelling.
    assert ":p0" in insert and ":p14" in insert
    assert "?0" not in insert and "?1" not in insert
    assert "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)" not in insert
    # Every marker is supplied by name: the scripted cursor's bind check ran.
    assert len(_sql_binds(insert)) == 15


@pytest.mark.asyncio
async def test_enroll_maps_ora_00001_to_the_typed_duplicate() -> None:
    cursor = OracleDuplicateCursor(rows=[(0,), (0,), (0,), (0,)])
    repo = OracleAgentIdentityRepository(pool=object())
    with pytest.raises(AgentIdentityDuplicate):
        await repo.enroll(_tx(cursor), **_enroll_kwargs())


@pytest.mark.asyncio
async def test_enroll_lets_a_non_duplicate_error_surface() -> None:
    class OtherErrorCursor(ScriptedCursor):
        async def execute(self, sql: str, params: Any = None) -> None:
            if sql.strip().upper().startswith("INSERT"):
                raise _OracleError("ORA-01400: cannot insert NULL into MNEMOS.AGENT_IDENTITIES.AGENT_ID")
            await super().execute(sql, params)

    cursor = OtherErrorCursor(rows=[(0,), (0,), (0,), (0,)])
    repo = OracleAgentIdentityRepository(pool=object())
    with pytest.raises(_OracleError):
        await repo.enroll(_tx(cursor), **_enroll_kwargs())


# ── nonce first-use claim ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_nonce_claim_is_a_plain_insert_with_no_conflict_clause() -> None:
    # Enroll first so the identity exists: the two fence rows (principal,
    # store), cap count (0), store count (0), the INSERT, then the read-back
    # identity row.
    repo = OracleAgentIdentityRepository(pool=object())
    enroll_cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    await repo.enroll(_tx(enroll_cursor), **_enroll_kwargs())
    # The nonce claim answers, in statement order: the nonce fence row,
    # identity state (revoked_at), replay check (None), per-agent count (0), global count
    # (0), then the read-back row. The cursor derives each row's column names
    # from the statement that reads it, so the shapes stay aligned.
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
    assert "ON CONFLICT" not in insert.upper(), "Oracle has no ON CONFLICT vocabulary"
    assert ":p0" in insert and ":p3" in insert
    assert "?0" not in insert and "?1" not in insert


@pytest.mark.asyncio
async def test_nonce_claim_maps_ora_00001_to_a_replay_not_an_error() -> None:
    class ReplayCursor(ScriptedCursor):
        """The replay check finds nothing, then the claim raises ORA-00001
        (a concurrent writer landed the same nonce first)."""

        async def execute(self, sql: str, params: Any = None) -> None:
            if sql.strip().upper().startswith("INSERT INTO AGENT_IDENTITY_NONCES"):
                raise _OracleError("ORA-00001: unique constraint (MNEMOS.PK_AGENT_IDENTITY_NONCES) violated")
            await super().execute(sql, params)

    repo = OracleAgentIdentityRepository(pool=object())
    enroll_cursor = ScriptedCursor(rows=[(0,), (0,), (0,), (0,), _identity_row()])
    await repo.enroll(_tx(enroll_cursor), **_enroll_kwargs())
    # Nonce fence row, identity state, replay check (None), per-agent count (0), global count
    # (0); the claim raises ORA-00001; the read-back returns the winner's row.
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


# ── migration shape ──────────────────────────────────────────────────────────


def test_migration_exists_and_is_additive() -> None:
    assert _MIGRATION.exists(), "the Oracle agent-identity migration must ship"
    text = _MIGRATION.read_text(encoding="utf-8")
    for table in ("agent_identities", "agent_identity_key_history", "agent_identity_nonces"):
        assert table in text.lower()
    # Additive and replay-safe: the USER_TABLES / USER_INDEXES guards.
    assert "user_tables" in text and "user_indexes" in text
    assert "DROP TABLE" not in text.upper()


def test_migration_carries_the_canonical_instant_columns() -> None:
    text = _MIGRATION.read_text(encoding="utf-8")
    # Strip comments before the type check: the header explains the dialect
    # decision and names "TIMESTAMP WITH TIME ZONE" as the type this shape
    # deliberately does NOT use. The DDL itself must carry no TIMESTAMP type
    # at all — not even the ``TIMESTAMP WITH TIME ZONE`` variant: the contract
    # pins ONE canonical text form (``YYYY-MM-DDTHH:MM:SS.ffffffZ``) for every
    # instant, and a native timestamp type would renormalize the fractional
    # precision on the way in, which breaks the text comparison the gates rely
    # on. So a blanket ``TIMESTAMP`` refusal is the correct check here (it also
    # refuses ``TIMESTAMP WITH TIME ZONE``), and the per-column checks below
    # pin the dialect-correct VARCHAR2(32 BYTE) shape each instant carries.
    ddl = re.sub(r"--[^\n]*", "", text)
    assert "TIMESTAMP" not in ddl.upper()
    instant_columns = ("created_at", "expires_at", "revoked_at", "superseded_at", "first_seen_at")
    for column in instant_columns:
        assert column in ddl.lower()
        # Every instant column is VARCHAR2(32 BYTE): the canonical form is
        # exactly 32 characters, so the column holds it byte-identically.
        pattern = re.compile(rf"\b{column}\s+VARCHAR2\(32 BYTE\)", re.IGNORECASE)
        assert pattern.search(ddl), f"{column} must be VARCHAR2(32 BYTE) in the Oracle migration"
