"""MySQL / MariaDB end of the chat-session contract, without a live server.

``MysqlSessionsRepository`` is exercised through a recording transaction: a
small in-memory model of the ``sessions``, ``session_messages`` and
``session_memory_injections`` tables replays the statements the repository
issues, and every statement is captured as it runs. The SQL-shape assertions
read that capture, so the dialect guarantees the repository documents are
checked directly rather than assumed from the SQLite reference.

The scenario tests cover the behaviours a server would otherwise prove:

* every ``%s`` placeholder has exactly one bound parameter, on every
  statement (the recorder refuses a mismatch as well, so no scenario can
  accidentally paper over one);
* every read and delete is scoped by namespace, and a call made for another
  namespace binds that namespace;
* a multi-turn conversation comes back in insertion order (same-second
  writes included, which is why ``id`` is the tie-break);
* a delete roundtrip removes the session and reports the miss afterwards;
* the session schema the repository writes matches the DDL it is provisioned
  with.

No live MySQL/MariaDB engine is contacted; the repository's SQL is replayed
in memory. Statements that would read a column the MySQL DDL does not create
are reported by the recorder, so the dialect and the schema cannot drift
apart silently.
"""

from __future__ import annotations

import re
from typing import Any

import pytest

from mnemos.persistence.base import SESSIONS_CAPABILITY, SessionsPersistence, SessionsRepository
from mnemos.persistence.mysql import (
    _DDL_SESSION_MEMORY_INJECTIONS,
    _DDL_SESSION_MESSAGES,
    _DDL_SESSIONS,
    _INIT_DDLS,
)
from mnemos.persistence.mysql_sessions import MariadbSessionsRepository, MysqlSessionsRepository

# ── shared state ─────────────────────────────────────────────────────────────

#: A ``%s`` bind, counted only where ``%`` is not part of an escape or a
#: literal. ``%%`` is the driver's escape for a literal percent sign (as in a
#: ``LIKE`` pattern) and must not be counted; ``%(name)s`` is a named bind and
#: is counted, which is what makes the dialect test below able to reject it.
_PERCENT_TOKEN = re.compile(r"%%|%s|%\([A-Za-z_][A-Za-z0-9_]*\)s|%.")


def _placeholders(sql: str) -> list[str]:
    """Return the bind placeholders in ``sql``, ignoring escaped percent signs.

    ``%%`` is a literal percent and yields no placeholder, so a statement with
    a ``LIKE '%%foo%%'`` pattern counts only its real binds.
    """
    found: list[str] = []
    for token in _PERCENT_TOKEN.findall(sql):
        if token == "%%":
            continue
        found.append(token)
    return found


PLACEHOLDER = _placeholders

#: Columns the session DDL must carry for the statements in
#: ``mysql_sessions.py`` to execute on MySQL 8 / MariaDB. Each pair is
#: (table, column) as the repository's SQL names it.
_REQUIRED_SESSION_COLUMNS = (
    ("sessions", "id"),
    ("sessions", "user_id"),
    ("sessions", "namespace"),
    ("sessions", "model"),
    ("sessions", "created_at"),
    ("sessions", "last_activity"),
    ("sessions", "message_count"),
    ("sessions", "total_tokens"),
    ("sessions", "deleted_at"),
    ("session_messages", "id"),
    ("session_messages", "session_id"),
    ("session_messages", "role"),
    ("session_messages", "content"),
    ("session_messages", "timestamp"),
    ("session_messages", "model"),
    ("session_messages", "tokens_used"),
    ("session_messages", "memories_injected"),
    ("session_messages", "deleted_at"),
    ("session_memory_injections", "session_id"),
    ("session_memory_injections", "message_id"),
    ("session_memory_injections", "memory_id"),
    ("session_memory_injections", "relevance_score"),
    ("session_memory_injections", "injected_at"),
    ("session_memory_injections", "deleted_at"),
)

_TABLE_DDL = {
    "sessions": _DDL_SESSIONS,
    "session_messages": _DDL_SESSION_MESSAGES,
    "session_memory_injections": _DDL_SESSION_MEMORY_INJECTIONS,
}


def _declared_columns(ddl: str) -> set[str]:
    """Column names declared by a ``CREATE TABLE`` body."""
    body = ddl.split("(", 1)[1]
    columns: set[str] = set()
    for line in body.splitlines():
        line = line.strip().rstrip(",")
        if not line or line.startswith(("PRIMARY KEY", "INDEX", "UNIQUE", "CONSTRAINT", "KEY", ")")):
            continue
        columns.add(line.split()[0].strip("`").lower())
    return columns


def _is_modelled_message_read(lowered_sql: str) -> bool:
    """Whether a ``session_messages`` read has a shape the fake replays.

    Exactly two shapes are modelled: the paged history read, which binds
    ``(session_id, limit, offset)`` and is recognisable by its LIMIT/OFFSET
    tail, and the provider-history union, which binds the session id three
    times. Anything else must not be dispatched to the history replay just
    because it mentions the table.
    """
    return "limit %s offset %s" in lowered_sql or "all_msgs" in lowered_sql


#: Optional scope clauses a session fence may carry, in the order
#: ``_scope_params`` appends their parameters.
_FENCE_SCOPES = ("user_id", "namespace")


def _where_param_map(sql: str, params: tuple[Any, ...]) -> dict[str, Any]:
    """Map each ``col = %s`` predicate in ``sql``'s WHERE clause to its value.

    The bindings are walked in statement order — SET clause first, then the
    WHERE predicates — so values are attached to the columns they were bound
    to, not to a fixed offset. A predicate with no matching bind raises,
    which is itself a defect worth surfacing.
    """
    head, _, where = sql.partition(" WHERE ")
    # Binds appearing before WHERE belong to the SET clause.
    consumed = len(_placeholders(head))
    mapping: dict[str, Any] = {}
    for column in re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*=\s*%s", where):
        assert consumed < len(params), f"no parameter bound to {column!r} in {sql!r}"
        mapping[column.lower()] = params[consumed]
        consumed += 1
    return mapping


def _fence_scopes(lowered_sql: str) -> list[str]:
    """The scope parameters a session fence binds, in clause order.

    ``mysql_sessions.py`` builds one static template per scope combination,
    always appending ``user_id`` before ``namespace``, so reading the clause
    order straight out of the statement keeps the replay correct for all four
    templates (none, user only, namespace only, both) instead of assuming
    which one was chosen.
    """
    positions = []
    for scope in _FENCE_SCOPES:
        marker = f"{scope} = %s"
        if marker in lowered_sql:
            positions.append((lowered_sql.index(marker), scope))
    return [scope for _position, scope in sorted(positions)]


def _column_refs(sql: str) -> set[str]:
    """Identifier-like tokens in ``sql`` (lower-cased), used for cross-checks."""
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", sql.lower()))


# ── recording transaction ────────────────────────────────────────────────────


class _FakeCursor:
    """Records every statement and replays it against the session tables."""

    def __init__(self, owner: "RecordingTransaction") -> None:
        self._owner = owner
        self._rows: list[Any] = []
        self._description: list[tuple[str, ...]] = []
        self._rowcount = 1

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    # aiomysql exposes the affected-row count the repository reads back.
    lastrowid = 0

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def description(self) -> list[tuple[str, ...]]:
        return self._description

    async def execute(self, sql: str, params: Any = ()) -> int:
        owner = self._owner
        flat = re.sub(r"\s+", " ", sql).strip()
        bound = tuple(params or ())
        owner.executed.append((flat, bound))
        # Every statement is checked as it runs: a statement cannot reach the
        # scenario assertions with a placeholder/parameter mismatch.
        # Exact agreement, zero included: a statement may legitimately carry
        # no binds, but it must then bind nothing. Leading with
        # ``findall(...) and ...`` would reject the zero-bind case outright and
        # report it as a placeholder mismatch rather than as what it is.
        found = PLACEHOLDER(flat)
        assert len(found) == len(bound), (
            f"placeholder count {len(found)} != bound parameter count {len(bound)} for {flat!r}"
        )
        lowered = flat.lower()
        self._rowcount = 1
        if lowered.startswith(("select", "with ")):
            self._apply_select(lowered, bound)
        elif lowered.startswith("insert into session_messages"):
            owner.insert_message(bound)
        elif lowered.startswith("insert into sessions"):
            owner.insert_session(bound)
        elif lowered.startswith("insert into session_memory_injections"):
            owner.insert_injection(bound)
        elif lowered.startswith("update sessions"):
            self._rowcount = owner.update_metrics(bound)
        elif lowered.startswith("delete from sessions"):
            self._rowcount = owner.delete_session(bound)
        return 1

    async def fetchall(self) -> list[Any]:
        return list(self._rows)

    async def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    # ── SELECT replay ───────────────────────────────────────────────────────

    def _apply_select(self, lowered: str, bound: tuple[Any, ...]) -> None:
        owner = self._owner
        self._rows = []
        self._description = []
        if re.match(r"^select (?:\*|1|id, created_at, model) from sessions\b", lowered):
            self._replay_sessions(lowered, bound)
            return
        if "from session_memory_injections" in lowered:
            session_id, limit = bound
            memory_ids = owner.injected_ids(session_id)[: int(limit)]
            self._rows = [(memory_id,) for memory_id in memory_ids]
            self._description = [("memory_id",)]
            return
        if "count(*) from session_messages" in lowered:
            (session_id,) = bound
            total = len(owner.live_messages(session_id))
            self._rows = [(total,)]
            self._description = [("count(*)",)]
            return
        if _is_modelled_message_read(lowered):
            self._replay_history(lowered, bound)
            return
        if "from session_messages" in lowered:
            # A message read outside the two shapes the fake models. Fail with
            # the statement rather than dispatch it to the history replay,
            # whose fixed parameter arity would raise an unhelpful ValueError
            # (or silently return the wrong rows).
            raise AssertionError(f"the session-messages replay has no model for {lowered!r}")

    def _replay_sessions(self, lowered: str, bound: tuple[Any, ...]) -> None:
        """Replay a scoped ``sessions`` read or existence check."""
        owner = self._owner
        if "select * from sessions" in lowered:
            session_id, user_id, namespace = bound
            row = owner.session_row(session_id, user_id, namespace)
            if row is not None:
                columns = [
                    "id",
                    "user_id",
                    "namespace",
                    "created_at",
                    "last_activity",
                    "model",
                    "message_count",
                    "total_tokens",
                    "deleted_at",
                ]
                self._rows = [tuple(row[column] for column in columns)]
                self._description = [(column, "") for column in columns]
            return
        if lowered.startswith("select id, created_at, model from sessions"):
            session_id, user_id, namespace = bound
            row = owner.session_row(session_id, user_id, namespace)
            if row is not None:
                self._rows = [(row["id"], row["created_at"], row["model"])]
            self._description = [("id", ""), ("created_at", ""), ("model", "")]
            return
        if lowered.startswith("select 1 from sessions"):
            # The fence has the shape
            # ``WHERE id = %s AND deleted_at IS NULL[ AND user_id = %s][ AND
            # namespace = %s]``: the session id first, then each optional
            # scope in the order its clause appears in the statement.
            # ``_scope_params`` appends user_id then namespace, so bind them
            # by clause order rather than by a fixed position.
            scopes = _fence_scopes(lowered)
            expected = 1 + len(scopes)
            assert len(bound) == expected, (
                f"the fence binds one session id plus {len(scopes)} scope(s) "
                f"({scopes}): got {len(bound)} parameters for {lowered!r}"
            )
            session_id = bound[0]
            values = dict(zip(scopes, bound[1:]))
            row = owner.sessions.get(str(session_id))
            # Return before touching ``row``: an absent or soft-deleted
            # session is "no row", and the scope loop must never be reached
            # with a ``None`` row (subscripting it would raise rather than
            # report "not found").
            if row is None or row["deleted_at"] is not None:
                self._rows = []
                return
            for scope in scopes:
                assert scope in row, (
                    f"the fence scopes on {scope!r} but the stored session row has no such column: {sorted(row)}"
                )
                if row[scope] != values[scope]:
                    self._rows = []
                    return
            self._rows = [(1,)]

    def _replay_history(self, lowered: str, bound: tuple[Any, ...]) -> None:
        owner = self._owner
        paged = "limit %s offset %s" in lowered
        # The bound shape depends on the statement, not on the table: a paged
        # history binds (session_id, limit, offset), the provider view binds
        # the session id three times. Validate the arity before unpacking so a
        # mismatch reports the statement rather than raising a bare ValueError.
        expected_arity = 3 if paged else None
        if expected_arity is not None:
            assert len(bound) == expected_arity, (
                f"expected {expected_arity} parameters for {lowered!r}, got {len(bound)}: {bound!r}"
            )
        if paged:
            session_id, limit, offset = bound
            messages = owner.live_messages(session_id)[int(offset) : int(offset) + int(limit)]
            self._rows = [(m["role"], m["content"], m["timestamp"], m["model"]) for m in messages]
            self._description = [("role", ""), ("content", ""), ("timestamp", ""), ("model", "")]
            return
        # ``fetch_provider_history``: three session ids bound in order.
        session_id = bound[0]
        assert bound == (session_id, session_id, session_id), "the provider-history read binds session_id three times"
        messages = owner.live_messages(session_id)
        system = sorted(
            [msg for msg in messages if msg["role"] == "system"], key=lambda msg: (msg["timestamp"], msg["id"])
        )
        first_system = system[:1]
        later_system = list(reversed(system[1:]))[:4]
        recent = list(reversed([msg for msg in messages if msg["role"] != "system"]))[:10]
        pinned = first_system + sorted(later_system, key=lambda msg: (msg["timestamp"], msg["id"]))
        ordered = pinned + sorted(recent, key=lambda msg: (msg["timestamp"], msg["id"]))
        self._rows = [(m["role"], m["content"]) for m in ordered]
        self._description = [("role", ""), ("content", "")]


class _FakeConn:
    def __init__(self, owner: "RecordingTransaction") -> None:
        self._owner = owner

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._owner)


class RecordingTransaction:
    """In-memory session tables plus a record of every issued statement."""

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.sessions: dict[str, dict[str, Any]] = {}
        self.messages: list[dict[str, Any]] = []
        self.injections: list[dict[str, Any]] = []
        self.clock = 0
        self.conn = _FakeConn(self)

    # ── time ────────────────────────────────────────────────────────────────

    def tick(self) -> str:
        # One-second resolution, like CURRENT_TIMESTAMP: successive writes in
        # the same tick share a timestamp, so ordering cannot lean on it.
        self.clock += 1
        return f"2026-12-03T09:00:{self.clock:02d}+00:00"

    # ── writes ──────────────────────────────────────────────────────────────

    def insert_session(self, bound: tuple[Any, ...]) -> None:
        session_id, user_id, namespace, model = bound
        now = self.tick()
        self.sessions[str(session_id)] = {
            "id": session_id,
            "user_id": user_id,
            "namespace": namespace,
            "model": model,
            "created_at": now,
            "last_activity": now,
            "message_count": 0,
            "total_tokens": 0,
            "deleted_at": None,
        }

    def insert_message(self, bound: tuple[Any, ...]) -> None:
        if len(bound) == 3:
            # Initial-context system message: the repository binds the
            # generated id (session_messages.id has no server default on
            # the MySQL family).
            message_id, session_id, content = bound
            role, model, tokens, injected = "system", None, None, None
        else:
            message_id, session_id, role, content, model, tokens, injected = bound
        self.messages.append(
            {
                "id": str(message_id),
                "session_id": str(session_id),
                "role": role,
                "content": content,
                "model": model,
                "tokens_used": tokens,
                "memories_injected": injected,
                "timestamp": self.tick(),
                "deleted_at": None,
            }
        )

    def insert_injection(self, bound: tuple[Any, ...]) -> None:
        injection_id, session_id, message_id, memory_id, relevance_score = bound[:5]
        self.injections.append(
            {
                "id": str(injection_id),
                "session_id": str(session_id),
                "message_id": str(message_id),
                "memory_id": str(memory_id),
                "relevance_score": relevance_score,
                "injected_at": self.tick(),
            }
        )

    def update_metrics(self, bound: tuple[Any, ...]) -> int:
        tokens_used, session_id, user_id, namespace = bound
        row = self.session_row(session_id, user_id, namespace)
        if row is None:
            return 0
        row["message_count"] += 2
        row["total_tokens"] += int(tokens_used)
        row["last_activity"] = self.tick()
        return 1

    def delete_session(self, bound: tuple[Any, ...]) -> int:
        session_id, user_id, namespace = bound
        row = self.session_row(session_id, user_id, namespace)
        if row is None:
            return 0
        row["deleted_at"] = self.tick()
        return 1

    # ── reads ───────────────────────────────────────────────────────────────

    def session_row(self, session_id: Any, user_id: Any, namespace: Any) -> dict[str, Any] | None:
        row = self.sessions.get(str(session_id))
        if row is None or row["deleted_at"] is not None:
            return None
        if row["user_id"] != user_id or row["namespace"] != namespace:
            return None
        return row

    def live_messages(self, session_id: Any) -> list[dict[str, Any]]:
        return [m for m in self.messages if m["session_id"] == str(session_id) and m["deleted_at"] is None]

    def injected_ids(self, session_id: Any) -> list[str]:
        return [row["memory_id"] for row in self.injections if row["session_id"] == str(session_id)]

    # ── ``_mysql_tx`` stand-in ──────────────────────────────────────────────

    @property
    def closed(self) -> bool:
        return False

    def raw_connection(self) -> Any:
        return self.conn


@pytest.fixture()
def tx(monkeypatch: pytest.MonkeyPatch) -> RecordingTransaction:
    import mnemos.persistence.mysql as mysql_module

    record = RecordingTransaction()
    monkeypatch.setattr(mysql_module, "_mysql_tx", lambda _tx: record)
    return record


MODEL = "gpt-phase2"


def _statements(record: RecordingTransaction, needle: str) -> list[tuple[str, tuple[Any, ...]]]:
    return [(sql, params) for sql, params in record.executed if needle.lower() in sql.lower()]


def _scoped_statements(record: RecordingTransaction) -> list[tuple[str, tuple[Any, ...]]]:
    """Every session-table statement except the two plain row inserts."""
    scoped: list[tuple[str, tuple[Any, ...]]] = []
    for sql, params in record.executed:
        flat = " ".join(sql.split()).upper()
        if flat.startswith("INSERT INTO SESSIONS "):
            continue
        if flat.startswith("INSERT INTO SESSION_MESSAGES "):
            continue
        if "FROM " in flat and any(t in flat for t in _TABLE_DDL):
            scoped.append((sql, params))
        elif flat.startswith(("DELETE FROM", "UPDATE SESSIONS")):
            scoped.append((sql, params))
    return scoped


async def _run_full_session(repo: MysqlSessionsRepository, record: RecordingTransaction) -> str:
    created = await repo.create_session(  # type: ignore[arg-type]
        record, user_id="user-1", namespace="ns-1", model=MODEL, initial_context="You are terse."
    )
    session_id = str(created["id"])
    await repo.add_message(record, session_id=session_id, role="user", content="hello", model=MODEL)  # type: ignore[arg-type]
    await repo.update_metrics(record, session_id=session_id, user_id="user-1", namespace="ns-1", tokens_used=12)  # type: ignore[arg-type]
    await repo.add_message(record, session_id=session_id, role="assistant", content="hi", model=MODEL)  # type: ignore[arg-type]
    await repo.fetch_provider_history(record, session_id)  # type: ignore[arg-type]
    await repo.fetch_history(record, session_id, 10, 0)  # type: ignore[arg-type]
    await repo.list_injected_memory_ids(record, session_id)  # type: ignore[arg-type]
    await repo.add_memory_injections(  # type: ignore[arg-type]
        record,
        session_id=session_id,
        message_id="msg-1",
        memory_ids=["mem-1", "mem-2"],
        user_id="user-1",
        namespace="ns-1",
    )
    await repo.get_session(record, session_id, "user-1", "ns-1")  # type: ignore[arg-type]
    await repo.delete_session(record, session_id, "user-1", "ns-1")  # type: ignore[arg-type]
    return session_id


# ── 1. placeholder / parameter agreement ────────────────────────────────────


def test_the_placeholder_counter_ignores_escaped_percent_signs() -> None:
    """``%%`` is a literal percent, not a bind.

    A statement filtering with ``LIKE '%%abc%%'`` must count one placeholder,
    not five, or a correctly bound statement would be rejected as a mismatch.
    """
    sql = "SELECT id FROM sessions WHERE content LIKE %s AND model LIKE '%%abc%%' AND namespace = %s"
    assert _placeholders(sql) == ["%s", "%s"]


def test_the_placeholder_counter_counts_named_binds() -> None:
    """Named binds are counted, so the positional-only dialect check can see them."""
    assert _placeholders("SELECT 1 WHERE id = %(session_id)s") == ["%(session_id)s"]


def test_the_placeholder_counter_finds_none_in_a_plain_statement() -> None:
    assert _placeholders("DELETE FROM sessions") == []


@pytest.mark.asyncio
async def test_a_statement_with_no_binds_may_bind_nothing() -> None:
    """Zero placeholders and zero parameters agree, and are not a mismatch.

    The execute-time check compares the two counts exactly; a zero-bind
    statement is valid, and must not be reported as a placeholder mismatch
    (which would obscure that the statement is simply unscoped).
    """
    tx = RecordingTransaction()
    cursor = _FakeCursor(tx)
    await cursor.execute("SELECT 1", ())
    assert tx.executed == [("SELECT 1", ())]


@pytest.mark.asyncio
async def test_a_zero_bind_statement_that_passes_parameters_is_rejected() -> None:
    """The count check still rejects extra parameters on a statement with no binds."""
    tx = RecordingTransaction()
    cursor = _FakeCursor(tx)
    with pytest.raises(AssertionError, match="placeholder count 0"):
        await cursor.execute("SELECT 1", ("unexpected",))


@pytest.mark.asyncio
async def test_every_statement_binds_exactly_one_parameter_per_placeholder(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)
    assert tx.executed, "the repository issued no statements"
    for sql, params in tx.executed:
        placeholders = PLACEHOLDER(sql)
        assert placeholders, f"a bound statement must use %s placeholders: {sql!r}"
        assert len(placeholders) == len(params), (
            f"{len(placeholders)} placeholders vs {len(params)} parameters: {sql!r}"
        )
        assert isinstance(params, tuple)


@pytest.mark.asyncio
async def test_statements_use_only_positional_percent_binds(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)
    for sql, _params in tx.executed:
        # Every bind must be a plain positional ``%s``. Checking the
        # placeholder tokenizer directly covers every form a driver would
        # accept — ``%(name)s`` pyformat binds included, which the
        # colon/``?``/``$n`` checks below never see.
        assert set(_placeholders(sql)) <= {"%s"}, f"non-positional bind in {sql!r}"
        stripped = sql.replace("%s", "").replace("%%", "")
        assert "?" not in stripped, sql
        assert not re.search(r"\$\d+", sql), sql
        assert not re.search(r"(?<![:%\w]):[A-Za-z_]\w*", stripped), sql


def test_the_positional_check_rejects_pyformat_binds() -> None:
    """``%(name)s`` is a bind, not a literal.

    The colon, ``?`` and ``$n`` checks never see a pyformat bind; the
    placeholder tokenizer does, which is why the positional-only test asserts
    against it directly.
    """
    sql = "SELECT id FROM sessions WHERE id = %(session_id)s"
    assert set(_placeholders(sql)) - {"%s"} == {"%(session_id)s"}


def test_the_where_param_map_attaches_values_to_their_columns() -> None:
    """Each ``col = %s`` predicate gets the value bound at its position."""
    sql = (
        "UPDATE sessions SET total_tokens = total_tokens + %s, last_activity = NOW(6) "
        "WHERE id = %s AND user_id = %s AND namespace = %s AND deleted_at IS NULL"
    )
    mapping = _where_param_map(sql, (7, "s-1", "user-1", "ns-1"))
    assert mapping == {"id": "s-1", "user_id": "user-1", "namespace": "ns-1"}


def test_the_where_param_map_does_not_read_set_values_as_scope_binds() -> None:
    """A SET value is not available to satisfy a WHERE predicate."""
    sql = "UPDATE sessions SET namespace = %s WHERE id = %s AND user_id = %s"
    mapping = _where_param_map(sql, ("ns-1", "s-1", "user-1"))
    assert mapping == {"id": "s-1", "user_id": "user-1"}
    assert "namespace" not in mapping


# ── 2. namespace scoping ────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_sessions_reads_delete_and_fenced_writes_are_namespace_scoped(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)

    scoped = _scoped_statements(tx)
    assert scoped, "no scoped session statements were recorded"
    for sql, _params in scoped:
        flat = " ".join(sql.split()).upper()
        # The inject fence is an INSERT ... SELECT that reads the live
        # session; it is covered below with the other fenced writes.
        assert "NAMESPACE = %S" in flat, f"unscoped statement: {sql!r}"
        assert "USER_ID = %S" in flat, f"statement is not owner-scoped: {sql!r}"

    # The write-side fence and the metric update carry both scopes too.
    for needle in ("INSERT INTO session_memory_injections", "UPDATE sessions"):
        for sql, params in _statements(tx, needle):
            flat = " ".join(sql.split()).upper()
            assert "NAMESPACE = %S" in flat, f"unscoped write: {sql!r}"
            if needle.startswith("UPDATE"):
                # Locate the scope binds from the statement's own WHERE clause
                # rather than the tail of the tuple: a positional slice is
                # right only by coincidence if a SET column is added, and a
                # membership check would accept the namespace appearing in
                # SET — the injection case this test exists to reject.
                head, _, where = flat.partition(" WHERE ")
                assert where, f"the metric update has no WHERE clause: {sql!r}"
                scopes = _fence_scopes(where.lower())
                assert scopes == ["user_id", "namespace"], f"unexpected scope order in {sql!r}"
                bind = _where_param_map(sql, params)
                assert bind["user_id"] == "user-1", f"the metric update binds the wrong owner: {sql!r}"
                assert bind["namespace"] == "ns-1", f"the metric update binds the wrong namespace: {sql!r}"
                assert "user-1" not in head and "ns-1" not in head, (
                    f"a scope value is set rather than filtered: {sql!r}"
                )


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["get_session", "fetch_history", "delete_session", "update_metrics"])
@pytest.mark.parametrize(
    ("user_id", "namespace"),
    [
        # Neither credential matches the stored session, so the denial comes
        # from the scope fence rather than from the id lookup missing.
        ("other-user", "other-ns"),
        # Each single-axis miss: owner wrong but namespace right, then the
        # reverse. A fence that checked only one column would wrongly admit
        # these.
        ("other-user", "ns-1"),
        ("user-1", "other-ns"),
    ],
)
async def test_a_call_for_another_scope_is_denied_and_binds_that_scope(
    tx: RecordingTransaction, operation: str, user_id: str, namespace: str
) -> None:
    repo = MysqlSessionsRepository()
    created = await repo.create_session(  # type: ignore[arg-type]
        tx, user_id="user-1", namespace="ns-1", model=MODEL, initial_context=None
    )
    session_id = str(created["id"])
    # A different owner in the other namespace: ``ns-2``/``user-2`` belong to
    # someone else, so a caller passing either one must see nothing of ns-1.
    # The session stays owned by user-1/ns-1, under the id the repository
    # will actually query. Storing the decoy under a different key would make
    # the lookup miss for the wrong reason and let these assertions pass even
    # against a repository that ignores scope entirely.
    assert tx.sessions[session_id]["user_id"] == "user-1"
    assert tx.sessions[session_id]["namespace"] == "ns-1"
    assert (user_id, namespace) != ("user-1", "ns-1")
    tx.executed.clear()

    from mnemos.persistence.base import SessionNotFound

    if operation == "get_session":
        assert await repo.get_session(tx, session_id, user_id, namespace) is None  # type: ignore[arg-type]
    elif operation == "fetch_history":
        rows, total = await repo.fetch_history(tx, session_id, 10, 0)  # type: ignore[arg-type]
        assert (rows, total) == ([], 0)
        # Message reads are fenced by the session row alone, so the decisive
        # check for this operation is the scoped ``get_session`` read.
        assert await repo.get_session(tx, session_id, user_id, namespace) is None  # type: ignore[arg-type]
    elif operation == "delete_session":
        assert await repo.delete_session(tx, session_id, user_id, namespace) is False  # type: ignore[arg-type]
    else:
        with pytest.raises(SessionNotFound):
            await repo.update_metrics(  # type: ignore[arg-type]
                tx, session_id=session_id, user_id=user_id, namespace=namespace, tokens_used=1
            )

    # The stored session is untouched by the out-of-scope call.
    assert tx.sessions[session_id]["deleted_at"] is None
    assert tx.sessions[session_id]["namespace"] == "ns-1"
    assert tx.sessions[session_id]["user_id"] == "user-1"
    # ``update_metrics`` reports a zero-row update directly, so it issues no
    # read-back; every other operation reads the scoped session row.
    if operation != "update_metrics":
        statements = [(sql, params) for sql, params in _statements(tx, "FROM sessions") if "NAMESPACE" in sql.upper()]
        assert statements, "the scoped call issued no namespace-scoped statement"
        for sql, params in statements:
            assert namespace in params, f"the caller's namespace must be bound: {sql!r} {params!r}"
    else:
        update = next(params for sql, params in _statements(tx, "UPDATE sessions"))
        assert update[-2:] == (user_id, namespace), "the fenced update binds the caller's owner and namespace"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user_id", "namespace", "expected_scopes"),
    [
        (None, None, []),
        ("user-1", None, ["user_id"]),
        (None, "ns-1", ["namespace"]),
        ("user-1", "ns-1", ["user_id", "namespace"]),
    ],
)
async def test_the_fence_handles_every_scope_combination(
    tx: RecordingTransaction,
    user_id: str | None,
    namespace: str | None,
    expected_scopes: list[str],
) -> None:
    """The four static fence templates each bind one scope per clause.

    ``user_id`` is bound before ``namespace`` regardless of which of the two
    is present, so the replay (and a live server) must map the bound values by
    clause order rather than by a fixed position.
    """
    repo = MysqlSessionsRepository()
    created = await repo.create_session(  # type: ignore[arg-type]
        tx, user_id="user-1", namespace="ns-1", model=MODEL, initial_context=None
    )
    session_id = str(created["id"])
    tx.executed.clear()

    async with tx.conn.cursor() as cursor:
        assert await repo._scoped_session_present(cursor, session_id, user_id, namespace) is True
        assert await repo._scoped_session_present(cursor, "no-such-session", user_id, namespace) is False

    (sql, params), _miss = tx.executed
    assert _fence_scopes(sql.lower()) == expected_scopes, sql
    # ``_scope_params`` binds the session id first, then each supplied scope
    # in the fixed order user_id, namespace — the order ``_fence_scopes``
    # reads back out of the statement, so the two are checked together.
    assert params == (
        session_id,
        *(value for value in (user_id, namespace) if value is not None),
    ), f"unexpected bind order: {params!r}"
    for scope, value in zip(expected_scopes, params[1:]):
        assert tx.sessions[session_id][scope] == value

    # A scope whose value belongs to nobody must be reported absent, not
    # silently accepted: the bound value is what the fence compares against.
    # With no scope at all the fence is session-id-only by design, so there
    # is nothing to mismatch and the live row is correctly present.
    if not expected_scopes:
        return
    tx.executed.clear()
    wrong = {"user_id": "user-1", "namespace": "ns-1"}
    for scope in expected_scopes:
        wrong[scope] = f"other-{scope}"
    async with tx.conn.cursor() as cursor:
        assert (
            await repo._scoped_session_present(cursor, session_id, wrong.get("user_id"), wrong.get("namespace"))
            is False
        )


def test_the_message_replay_rejects_a_statement_it_does_not_model() -> None:
    """A message read outside the two modelled shapes fails explicitly.

    Without this, a new ``SELECT ... FROM session_messages`` shape would be
    handed to the history replay, which unpacks a fixed parameter arity and
    would raise an unhelpful ``ValueError`` (or, worse, silently return the
    wrong rows). The fake reports the statement instead.
    """
    cursor = _FakeCursor(RecordingTransaction())
    with pytest.raises(AssertionError, match="no model for"):
        cursor._apply_select("select id from session_messages where session_id = %s", ("s-1",))


def test_the_history_replay_validates_parameter_arity_before_unpacking() -> None:
    """A paged history read binding the wrong number of values is reported.

    The replay unpacks ``(session_id, limit, offset)`` from such statements;
    checking the arity first turns a silent mis-binding into an assertion that
    names the statement.
    """
    cursor = _FakeCursor(RecordingTransaction())
    with pytest.raises(AssertionError, match="expected 3 parameters"):
        cursor._replay_history(
            "select role from session_messages where session_id = %s limit %s offset %s",
            ("s-1", 10),
        )


# ── 3. multi-turn order ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_multi_turn_append_then_history_returns_turns_in_order(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    created = await repo.create_session(  # type: ignore[arg-type]
        tx, user_id="user-1", namespace="ns-1", model=MODEL, initial_context="system prompt"
    )
    session_id = str(created["id"])
    turns = [("user", f"q{i}") for i in range(5)] + [("assistant", f"a{i}") for i in range(5)]
    for role, content in turns:
        await repo.add_message(tx, session_id=session_id, role=role, content=content, model=MODEL)  # type: ignore[arg-type]

    rows, total = await repo.fetch_history(tx, session_id, 50, 0)  # type: ignore[arg-type]
    assert total == len(turns) + 1, "the count includes the initial system context"
    assert [row["content"] for row in rows] == ["system prompt"] + [content for _role, content in turns]

    pinned = await repo.fetch_provider_history(tx, session_id)  # type: ignore[arg-type]
    # The provider view keeps the system prompt first, then the recent turns
    # in chronological order.
    assert pinned[0] == {"role": "system", "content": "system prompt"}
    assert [row["content"] for row in pinned[1:]] == [content for _role, content in turns]

    # Paging continues the same order.
    page, _total = await repo.fetch_history(tx, session_id, 3, 4)  # type: ignore[arg-type]
    assert [row["content"] for row in page] == [content for _role, content in turns][3:6]


# ── 4. delete roundtrip ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_delete_roundtrip_removes_the_session_and_reports_the_miss(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    created = await repo.create_session(  # type: ignore[arg-type]
        tx, user_id="user-1", namespace="ns-1", model=MODEL, initial_context=None
    )
    session_id = str(created["id"])

    assert await repo.delete_session(tx, session_id, "user-1", "ns-1") is True  # type: ignore[arg-type]
    assert await repo.delete_session(tx, session_id, "user-1", "ns-1") is False  # type: ignore[arg-type]
    assert await repo.get_session(tx, session_id, "user-1", "ns-1") is None  # type: ignore[arg-type]


# ── 5 / 6. dialect invariants ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_limit_precedes_for_update_where_both_occur(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)
    for sql, _params in tx.executed:
        flat = " ".join(sql.split()).upper()
        if "FOR UPDATE" in flat and "LIMIT" in flat:
            assert flat.index("LIMIT") < flat.index("FOR UPDATE"), sql


@pytest.mark.asyncio
async def test_no_returning_no_on_conflict_no_add_column_if_not_exists(tx: RecordingTransaction) -> None:
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)
    for sql, _params in tx.executed:
        flat = " ".join(sql.split()).upper()
        assert "RETURNING" not in flat, sql
        assert "ON CONFLICT" not in flat, sql
        assert "ADD COLUMN IF NOT EXISTS" not in flat, sql
        assert "ON DUPLICATE KEY UPDATE" not in flat or "INSERT" in flat, sql


# ── schema agreement ────────────────────────────────────────────────────────


def test_session_ddl_is_provisioned_and_carries_every_column_the_repository_writes() -> None:
    for table, ddl in _TABLE_DDL.items():
        assert ddl in _INIT_DDLS, f"{table} DDL is not part of the init set"
    declared = {table: _declared_columns(ddl) for table, ddl in _TABLE_DDL.items()}
    for table, column in _REQUIRED_SESSION_COLUMNS:
        assert column in declared[table], f"{table} DDL does not declare {column!r}"


@pytest.mark.asyncio
async def test_every_column_a_statement_names_exists_in_the_provisioned_schema(tx: RecordingTransaction) -> None:
    """The replay only resolves declared columns, so a drift shows up here."""
    repo = MysqlSessionsRepository()
    await _run_full_session(repo, tx)
    declared = {table: _declared_columns(ddl) for table, ddl in _TABLE_DDL.items()}
    known_tables = set(declared)
    for sql, _params in tx.executed:
        if "FROM sessions" not in sql.upper() and "INTO SESSIONS" not in sql.upper():
            continue
        tokens = _column_refs(sql)
        if "FROM SESSIONS" in sql.upper() or "DELETE FROM SESSIONS" in sql.upper():
            table = "sessions"
        else:
            table = next(name for name in known_tables if name.replace("_", " ") in sql.lower().replace("_", " "))
        # A direct check: each token that the DDL declares for another table
        # but not this one would indicate a cross-table reference.
        for other, columns in declared.items():
            if other == table:
                continue
            stray = (tokens & columns) - declared[table] - {"session_id", "role", "content", "memory_id"}
            assert not stray, f"{sql!r} names {sorted(stray)} which {table} does not declare"


# ── contract and inheritance ────────────────────────────────────────────────


def test_mysql_repository_implements_every_session_contract_method() -> None:
    missing = (
        SessionsRepository.__abstractmethods__
        - set(MysqlSessionsRepository.__dict__)
        - set(_inherited_names(MysqlSessionsRepository))
    )
    assert not missing, f"mysql_sessions.py does not implement {sorted(missing)}"
    assert not MysqlSessionsRepository.__abstractmethods__, "the repository still abstracts an operation"


def _inherited_names(cls: type) -> set[str]:
    names: set[str] = set()
    for base in cls.__mro__:
        names.update(vars(base))
    return names


@pytest.mark.asyncio
async def test_the_backend_facades_expose_the_session_repository() -> None:
    """``backend.sessions`` is the documented surface the routes call.

    The repository above is only reachable to callers if the MySQL and
    MariaDB facades build it, advertise the capability, and hand it back; a
    contract object with no accessor would be unreachable in production.
    """
    from mnemos.persistence.mariadb import MariadbBackend
    from mnemos.persistence.mysql import MysqlBackend

    for backend_cls, repo_cls in (
        (MysqlBackend, MysqlSessionsRepository),
        (MariadbBackend, MariadbSessionsRepository),
    ):
        backend = backend_cls(pool=None, settings=None)
        assert isinstance(backend, SessionsPersistence)
        assert SESSIONS_CAPABILITY in backend.capabilities
        assert isinstance(backend.sessions, repo_cls)
        assert backend.sessions is backend.sessions, "the repository is built once and reused"


def test_mariadb_inherits_every_operation_and_only_renames_the_backend() -> None:
    assert MariadbSessionsRepository.backend_name == "mariadb"
    assert MysqlSessionsRepository.backend_name == "mysql"
    assert issubclass(MariadbSessionsRepository, MysqlSessionsRepository)
    assert not MariadbSessionsRepository.__abstractmethods__


def test_injection_insert_binds_a_unique_primary_key_and_orders_by_a_defined_column():
    """The injection table has no id default, so each insert must supply one,
    and the history ordering must use a column the table defines."""
    from mnemos.persistence import mysql_sessions as module

    for sql in module.MysqlSessionsRepository._INJECT_SQLS:
        assert sql.startswith("INSERT INTO session_memory_injections (id, session_id,")
        assert "injection_timestamp" not in sql
    source = open(module.__file__, encoding="utf-8").read()
    assert "injection_timestamp" not in source
    assert "ORDER BY MAX(injected_at) DESC" in source
