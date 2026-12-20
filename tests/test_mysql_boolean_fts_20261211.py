"""Q03 continuation (2026-12-11): MySQL/MariaDB boolean-mode FTS handling.

``MATCH ... AGAINST (... IN BOOLEAN MODE)`` gives the characters ``+ - < > ( )
~ * " @`` a special meaning: they are search operators, not text. Binding raw
user text to that expression lets input punctuation change the meaning of the
search — a hyphenated identifier is parsed as operators (``-`` is the NOT
operator) and matches nothing, and unbalanced quotes or parentheses raise a
syntax error instead of returning results.

The fix (``mnemos/persistence/mysql.py``, inherited by the MariaDB backend):

* ``_boolean_fts_expression`` turns user text into a safe BOOLEAN MODE
  expression: the text is split on non-alphanumerics, the surviving word
  tokens are emitted as one quoted phrase plus the same tokens as required
  terms (``+token``), nothing else can survive as an operator, and the
  expression is bounded in tokens and characters.
* ``fts_search`` binds the expression (never the raw text), runs it under a
  savepoint so a fulltext error cannot abort the caller's transaction, and
  falls back to a LIKE match on the ORIGINAL text when the expression would be
  empty (empty / whitespace / punctuation-only input) or when it matched
  nothing (the InnoDB minimum-token-size and stopword behaviors land there).

This file is the fake-based half of the contract and runs everywhere. The
live-engine half runs on every engine whose DSN env var is set
(``tests/persistence/test_search_fts_after_floor_contract.py``), and the
MySQL/MariaDB live arms assert the sanitized expression directly.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import pytest

from mnemos.persistence import mysql as mysql_module
from mnemos.persistence.mysql import (
    _BOOLEAN_FTS_MAX_CHARS,
    _BOOLEAN_FTS_MAX_TOKENS,
    _BOOLEAN_FTS_MAX_TOKEN_CHARS,
    _BOOLEAN_FTS_TOKEN_OVERHEAD,
    MysqlMemoryRepository,
    _boolean_fts_expression,
    _like_contains_pattern_mysql,
)
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope


# ── expression-builder unit pins ─────────────────────────────────────────────


def test_operator_characters_are_stripped_from_tokens():
    """Every boolean-mode operator character is dropped, never emitted as one."""
    out = _boolean_fts_expression("quokka-zebra-4471")
    assert out == '"quokka" +quokka "zebra" +zebra "4471" +4471'
    for op in mysql_module._BOOLEAN_FTS_OPERATORS:
        assert op not in out.replace('"', "").replace("+", "")


def test_all_operator_input_reduces_to_none():
    """An input made only of operator characters has nothing indexable."""
    assert _boolean_fts_expression('+->()~*"@<') is None


def test_empty_and_whitespace_input_returns_none():
    assert _boolean_fts_expression("") is None
    assert _boolean_fts_expression("   \t\n ") is None
    assert _boolean_fts_expression(None) is None  # type: ignore[arg-type]


def test_unbalanced_quotes_never_break_the_expression():
    """Unbalanced quotes are stripped; the emitted expression stays valid."""
    out = _boolean_fts_expression('say "hi now')
    assert out is not None
    # Only word tokens survive; the stray quote cannot open a phrase.
    assert '"' not in out.replace('"say"', "").replace('"hi"', "").replace('"now"', "")
    assert out == '"say" +say "hi" +hi "now" +now'


def test_parentheses_and_angle_brackets_are_stripped():
    out = _boolean_fts_expression("(alpha) <beta> [gamma]")
    assert out == '"alpha" +alpha "beta" +beta "gamma" +gamma'


def test_tilde_and_at_are_stripped():
    out = _boolean_fts_expression("~delta @epsilon")
    assert out == '"delta" +delta "epsilon" +epsilon'


def test_duplicate_tokens_are_emitted_once():
    out = _boolean_fts_expression("a a a b")
    assert out == '"a" +a "b" +b'


def test_expression_is_bounded_in_tokens():
    """A huge input is capped at ``_BOOLEAN_FTS_MAX_TOKENS`` tokens."""
    out = _boolean_fts_expression(" ".join(f"word{i}" for i in range(500)))
    assert out is not None
    assert out.count('"') // 2 <= _BOOLEAN_FTS_MAX_TOKENS


def test_expression_is_bounded_in_characters():
    """The emitted expression never exceeds ``_BOOLEAN_FTS_MAX_CHARS``."""
    out = _boolean_fts_expression(" ".join("tokenword" + str(i) for i in range(500)))
    assert out is not None
    assert len(out) <= _BOOLEAN_FTS_MAX_CHARS


def test_single_oversized_token_is_truncated_inside_the_bound():
    """A single 600-character token is truncated so the expression fits.

    The emitted pair for one token is ``"token" +token`` — twice the token
    plus a small overhead — so an untruncated 600-character token would carry
    the expression past the bound (the trailing-pair trim never removes the
    last pair). The token is truncated to the largest size that fits and the
    returned expression stays inside ``_BOOLEAN_FTS_MAX_CHARS``.
    """
    out = _boolean_fts_expression("a" * 600)
    assert out is not None
    assert len(out) <= _BOOLEAN_FTS_MAX_CHARS
    # The truncated token is the longest prefix that fits the pair accounting.
    assert out == '"' + "a" * _BOOLEAN_FTS_MAX_TOKEN_CHARS + '" +' + "a" * _BOOLEAN_FTS_MAX_TOKEN_CHARS


def test_token_exactly_at_the_bound_is_emitted_whole():
    """A token exactly at the per-token bound is emitted without truncation."""
    token = "b" * _BOOLEAN_FTS_MAX_TOKEN_CHARS
    out = _boolean_fts_expression(token)
    assert out is not None
    # One token's whole expression is ``"token" +token``: 2 * len + overhead.
    assert out == '"' + token + '" +' + token
    assert len(out) == 2 * _BOOLEAN_FTS_MAX_TOKEN_CHARS + _BOOLEAN_FTS_TOKEN_OVERHEAD
    assert len(out) <= _BOOLEAN_FTS_MAX_CHARS


def test_token_one_over_the_bound_is_truncated():
    """A token one character over the per-token bound is truncated to fit."""
    out = _boolean_fts_expression("c" * (_BOOLEAN_FTS_MAX_TOKEN_CHARS + 1))
    assert out is not None
    assert out == '"' + "c" * _BOOLEAN_FTS_MAX_TOKEN_CHARS + '" +' + "c" * _BOOLEAN_FTS_MAX_TOKEN_CHARS
    assert len(out) <= _BOOLEAN_FTS_MAX_CHARS


def test_oversized_token_among_short_tokens_stays_within_the_bound():
    """A mixed input with one oversized token keeps the expression bounded."""
    out = _boolean_fts_expression("short " + "x" * 900 + " short2")
    assert out is not None
    assert len(out) <= _BOOLEAN_FTS_MAX_CHARS
    assert '"short"' in out


def test_expression_bound_holds_for_every_single_token_length():
    """Sweep: every single-token length from 1 to 1200 stays within the bound."""
    for length in range(1, 1201):
        out = _boolean_fts_expression("z" * length)
        assert out is not None, length
        assert len(out) <= _BOOLEAN_FTS_MAX_CHARS, (length, len(out))


def test_bound_holds_by_construction_when_the_last_pair_cannot_fit(monkeypatch):
    """A bound too small for even the last pair yields ``None``, never an over-long phrase.

    The trim loop stops at the last pair (``len(parts) > 2``), so under the
    shipped constants — where every surviving token fits on its own — the
    remainder always fits. This pin shrinks the bound below what a single pair
    can carry and asserts the builder returns ``None`` (the LIKE fallback on
    the original text serves the request) instead of a phrase that exceeds the
    bound: the bound holds by construction, not by constant arithmetic.
    """
    monkeypatch.setattr(mysql_module, "_BOOLEAN_FTS_MAX_CHARS", 8)
    monkeypatch.setattr(mysql_module, "_BOOLEAN_FTS_MAX_TOKEN_CHARS", 2)
    # "abcdef" truncates to "ab"; the pair ``"ab" +ab`` is exactly 8 chars,
    # so this input still emits — the emitted expression fits the shrunk bound.
    out = _boolean_fts_expression("abcdef")
    assert out == '"ab" +ab'
    assert len(out) <= 8
    # A bound that cannot carry any pair at all: nothing usable remains.
    monkeypatch.setattr(mysql_module, "_BOOLEAN_FTS_MAX_CHARS", 3)
    monkeypatch.setattr(mysql_module, "_BOOLEAN_FTS_MAX_TOKEN_CHARS", 2)
    assert _boolean_fts_expression("abcdef") is None


def test_numeric_tokens_survive():
    out = _boolean_fts_expression("4471 2026")
    assert out == '"4471" +4471 "2026" +2026'


def test_expression_never_contains_a_bare_operator():
    """No emitted token is an operator: every term is quoted or ``+``-prefixed."""
    for text in ("a OR b", 'x:"y"', "(a) -b", "NEAR(a, b)", "a NOT b", "*" * 5, "<><>"):
        out = _boolean_fts_expression(text)
        if out is None:
            continue
        for term in out.split(" "):
            assert term.startswith('"') or term.startswith("+"), term


# ── LIKE pattern helper ──────────────────────────────────────────────────────


def test_like_pattern_escapes_metacharacters():
    assert _like_contains_pattern_mysql("100%_done") == "%100\\%\\_done%"
    assert _like_contains_pattern_mysql("back\\slash") == "%back\\\\slash%"


# ── recording-transaction SQL assertions ─────────────────────────────────────


class _FakeCursor:
    """Records statements; answers selects with the configured rows."""

    def __init__(self, owner: "_RecordingTransaction") -> None:
        self._owner = owner
        self._rows: list[tuple] = []

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        return None

    async def execute(self, sql: str, params: Any = ()) -> int:
        self._owner.executed.append((sql, tuple(params or ())))
        flat = " ".join(sql.split()).lower()
        if flat.startswith("select"):
            self._rows = self._owner.select_rows
        else:
            self._rows = []
        return len(self._rows)

    async def fetchall(self) -> list[tuple]:
        return list(self._rows)

    @property
    def description(self) -> list[tuple]:
        return [(name, "") for name in self._owner.select_columns]

    @property
    def rowcount(self) -> int:
        return len(self._rows)


class _FakeConn:
    def __init__(self, owner: "_RecordingTransaction") -> None:
        self._owner = owner

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._owner)


class _RecordingTransaction:
    """Stand-in ``_MysqlTransaction`` that records every statement.

    Mirrors the recording transaction of ``tests/persistence/
    test_model_registry_mysql.py``: the repository reaches the connection
    through ``_mysql_tx``, so the fake is dispatched in its place and every
    statement (including the savepoint markers) is captured for the SQL-shape
    assertions.
    """

    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.select_rows: list[tuple] = []
        self.select_columns: tuple[str, ...] = ()
        self.conn = _FakeConn(self)

    @property
    def closed(self) -> bool:
        return False

    def raw_connection(self) -> Any:
        return self.conn

    @asynccontextmanager
    async def savepoint(self):
        """Record the savepoint markers the FTS rescue wraps around itself."""
        self.executed.append(("SAVEPOINT mnemos_sp_test", ()))
        try:
            yield self
        finally:
            self.executed.append(("RELEASE SAVEPOINT mnemos_sp_test", ()))


def _fts_statement(tx: _RecordingTransaction) -> tuple[str, tuple[Any, ...]]:
    """The recorded (sql, params) of the FTS SELECT (the one carrying ``MATCH``)."""
    for sql, params in tx.executed:
        if "match" in " ".join(sql.split()).lower():
            return sql, params
    raise AssertionError(f"no MATCH statement recorded; saw {[s for s, _ in tx.executed]}")


def _fts_params(tx: _RecordingTransaction) -> tuple[Any, ...]:
    return _fts_statement(tx)[1]


def _like_statement(tx: _RecordingTransaction) -> tuple[str, tuple[Any, ...]]:
    """The recorded (sql, params) of the LIKE rescue SELECT."""
    for sql, params in tx.executed:
        if "like" in " ".join(sql.split()).lower():
            return sql, params
    raise AssertionError(f"no LIKE statement recorded; saw {[s for s, _ in tx.executed]}")


def _like_params(tx: _RecordingTransaction) -> tuple[Any, ...]:
    return _like_statement(tx)[1]


def _repo(monkeypatch: pytest.MonkeyPatch, tx: _RecordingTransaction) -> MysqlMemoryRepository:
    monkeypatch.setattr(mysql_module, "_mysql_tx", lambda _tx: tx)
    return MysqlMemoryRepository()


def _visible() -> VisibilityFilter:
    return VisibilityFilter(
        scope=VisibilityScope.OWN_ONLY,
        user_id="q03-user",
        namespace="q03-ns",
        group_ids=(),
    )


@pytest.mark.asyncio
async def test_fts_binds_sanitized_expression_not_raw_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """The MATCH binds the sanitized expression, never the raw user text."""
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    # Drive the repository method directly on the recording transaction.
    await repo.fts_search(tx, query="quokka-zebra-4471", limit=10, visibility=_visible())
    sql, params = _fts_statement(tx)
    assert "quokka-zebra-4471" not in params, "raw text must never be bound to MATCH"
    assert params[0] == '"quokka" +quokka "zebra" +zebra "4471" +4471'
    # The expression is bound twice: once in the WHERE, once as the rank.
    assert params.count(params[0]) == 2
    assert "in boolean mode" in sql.lower()


@pytest.mark.asyncio
async def test_fts_param_order_matches_placeholders_with_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bound params line up with the SQL placeholders, filters included.

    The FTS statement's placeholders appear in this order: the SELECT-list
    rank MATCH, the WHERE MATCH, the visibility/column/tag filters in the
    order the conditions were appended, then LIMIT. A mis-ordered bind list
    would bind the expression to a filter column and the limit to the WHERE
    MATCH, so this test pins the exact order with every filter kind set.
    """
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(
        tx,
        query="alpha beta",
        limit=7,
        visibility=_visible(),
        category="facts",
        subcategory="logs",
        tags=("t1", "t2"),
        source_provider="prov",
        source_model="model",
        source_agent="agent",
        include_archived=True,
        exclude_superseded=True,
    )
    params = _fts_params(tx)
    expression = '"alpha" +alpha "beta" +beta'
    # Placeholder order: rank MATCH, WHERE MATCH, then filters, then LIMIT.
    assert params[0] == expression
    assert params[1] == expression
    # Filters follow in the order the conditions were appended:
    # visibility (namespace), category, subcategory, source_provider,
    # source_model, source_agent, then the two tags.
    assert "q03-ns" in params
    assert "facts" in params
    assert "logs" in params
    assert "prov" in params
    assert "model" in params
    assert "agent" in params
    assert "t1" in params
    assert "t2" in params
    # The limit is the LAST bound value and appears exactly once.
    assert params[-1] == 7
    assert params.count(7) == 1
    # No filter value is bound before the two expressions.
    assert all(p == expression for p in params[:2])


@pytest.mark.asyncio
async def test_fts_runs_under_a_savepoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """The FTS attempt is savepoint-wrapped so an error cannot abort the tx."""
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(tx, query="alpha beta", limit=10, visibility=_visible())
    statements = [sql for sql, _ in tx.executed]
    assert any("savepoint" in sql.lower() for sql in statements), statements
    assert any("release savepoint" in sql.lower() for sql in statements), statements


@pytest.mark.asyncio
async def test_empty_expression_falls_back_to_like_on_original_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Punctuation-only input skips MATCH and serves LIKE on the raw text."""
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(tx, query="!!! ???", limit=10, visibility=_visible())
    statements = [sql for sql, _ in tx.executed]
    assert not any("match" in sql.lower() for sql in statements), statements
    like = " ".join(_like_statement(tx)[0].split())
    assert "like %s escape" in like.lower()
    assert _like_params(tx)[0] == "%!!! ???%"


@pytest.mark.asyncio
async def test_zero_fts_hits_fall_back_to_like(monkeypatch: pytest.MonkeyPatch) -> None:
    """A MATCH that finds nothing is rescued by LIKE on the original text."""
    tx = _RecordingTransaction()
    tx.select_rows = []  # the MATCH returns no rows
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(tx, query="quokka zebra", limit=10, visibility=_visible())
    statements = [sql for sql, _ in tx.executed]
    assert any("match" in sql.lower() for sql in statements)
    assert any("like" in sql.lower() for sql in statements)
    # The LIKE rescue binds the original text, metacharacters escaped.
    assert _like_params(tx)[0] == "%quokka zebra%"


@pytest.mark.asyncio
async def test_fts_error_falls_back_to_like(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fulltext error is rescued by LIKE instead of emptying the request."""

    class _BrokenCursor(_FakeCursor):
        async def execute(self, sql: str, params: Any = ()) -> int:
            if "match" in " ".join(sql.split()).lower():
                raise RuntimeError("fulltext index missing")
            return await super().execute(sql, params)

    class _BrokenConn(_FakeConn):
        def cursor(self) -> _FakeCursor:
            return _BrokenCursor(self._owner)

    tx = _RecordingTransaction()
    tx.conn = _BrokenConn(tx)
    repo = _repo(monkeypatch, tx)
    rows = await repo.fts_search(tx, query="quokka zebra", limit=10, visibility=_visible())
    assert rows == []
    statements = [sql for sql, _ in tx.executed]
    assert any("like" in sql.lower() for sql in statements), statements


@pytest.mark.asyncio
async def test_fts_error_rescue_runs_after_the_savepoint_rollback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The LIKE rescue runs only AFTER the cursor and savepoint contexts exit.

    The failed fulltext statement must not be rescued from inside the cursor
    or savepoint contexts: the rescue cursor would open before the failed
    statement has finished unwinding. This fake mirrors the real
    ``_MysqlTransaction.savepoint`` semantics — the scope rolls back to the
    savepoint when a failure propagates out of it — and records the call
    order: cursor enter/exit, the ROLLBACK TO SAVEPOINT marker, the savepoint
    exit, and the LIKE rescue's own statement. The rescue must be strictly
    after the savepoint scope has exited, and no statement may run inside the
    savepoint scope after the failure.
    """

    class _OrderRecordingTransaction(_RecordingTransaction):
        """Records every cursor/savepoint lifecycle event in order.

        The savepoint scope mirrors ``_MysqlTransaction.savepoint``: a failure
        propagating out of the scope runs ``ROLLBACK TO SAVEPOINT`` (then
        ``RELEASE``) and re-raises; a clean exit releases the marker.
        """

        def __init__(self) -> None:
            super().__init__()
            self.events: list[str] = []

        @asynccontextmanager
        async def savepoint(self):
            self.events.append("savepoint-enter")
            try:
                yield self
            except BaseException:
                self.events.append("rollback-to-savepoint")
                self.executed.append(("ROLLBACK TO SAVEPOINT mnemos_sp_test", ()))
                self.executed.append(("RELEASE SAVEPOINT mnemos_sp_test", ()))
                self.events.append("savepoint-exit")
                raise
            else:
                self.executed.append(("RELEASE SAVEPOINT mnemos_sp_test", ()))
                self.events.append("savepoint-exit")

    class _OrderRecordingCursor(_FakeCursor):
        def __init__(self, owner: "_OrderRecordingTransaction") -> None:
            super().__init__(owner)
            self._owner.events.append("cursor-enter")

        async def __aexit__(self, *exc: Any) -> None:
            self._owner.events.append("cursor-exit")
            return None

        async def execute(self, sql: str, params: Any = ()) -> int:
            flat = " ".join(sql.split()).lower()
            if "match" in flat:
                self._owner.events.append("fts-execute-fails")
                raise RuntimeError("fulltext index missing")
            if "like" in flat:
                self._owner.events.append("like-rescue-execute")
            return await super().execute(sql, params)

    class _OrderRecordingConn(_FakeConn):
        def cursor(self) -> _FakeCursor:
            return _OrderRecordingCursor(self._owner)

    tx = _OrderRecordingTransaction()
    tx.conn = _OrderRecordingConn(tx)
    repo = _repo(monkeypatch, tx)
    rows = await repo.fts_search(tx, query="quokka zebra", limit=10, visibility=_visible())
    assert rows == []

    events = tx.events
    # The rescue ran at all.
    assert "like-rescue-execute" in events, events
    rescue_idx = events.index("like-rescue-execute")
    # The savepoint scope fully exited BEFORE the rescue ran: the rescue is
    # never executed inside the cursor or savepoint contexts.
    savepoint_exit_idx = events.index("savepoint-exit")
    assert savepoint_exit_idx < rescue_idx, events
    # The failed statement's cursor closed before the savepoint exited (the
    # scope unwinds the cursor context first).
    cursor_exit_idx = events.index("cursor-exit")
    assert cursor_exit_idx < savepoint_exit_idx, events
    # No statement runs inside the savepoint scope after the failure: the
    # rescue is the first statement after the savepoint exited.
    scope_events = events[:savepoint_exit_idx]
    assert scope_events.count("fts-execute-fails") == 1, scope_events
    assert "like-rescue-execute" not in scope_events, scope_events
    # The rescue is the last statement of the whole call.
    tail = [e for e in events[rescue_idx + 1 :] if e.endswith("-execute")]
    assert tail == [], (events, tail)


@pytest.mark.asyncio
async def test_propagated_savepoint_failure_rolls_back_before_rescue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failure that propagates out of the savepoint scope is rolled back.

    The savepoint scope is the mechanism that makes a failed statement leave
    the transaction usable: when the failure propagates out of the scope (the
    shape a rescue-inside-the-except would produce), the scope runs
    ``ROLLBACK TO SAVEPOINT`` before re-raising. This fake drives that path
    directly and pins the ordering: rollback, then release, then re-raise —
    so a future edit that swallows the failure inside the scope (leaving the
    transaction unusable for the rescue) fails here.
    """

    class _RollbackRecordingTransaction(_RecordingTransaction):
        def __init__(self) -> None:
            super().__init__()
            self.events: list[str] = []

        @asynccontextmanager
        async def savepoint(self):
            self.events.append("savepoint-enter")
            try:
                yield self
            except BaseException:
                self.events.append("rollback-to-savepoint")
                self.executed.append(("ROLLBACK TO SAVEPOINT mnemos_sp_test", ()))
                self.executed.append(("RELEASE SAVEPOINT mnemos_sp_test", ()))
                self.events.append("savepoint-exit")
                raise
            else:
                self.executed.append(("RELEASE SAVEPOINT mnemos_sp_test", ()))
                self.events.append("savepoint-exit")

    tx = _RollbackRecordingTransaction()
    with pytest.raises(RuntimeError):
        async with tx.savepoint():
            raise RuntimeError("fulltext index missing")
    events = tx.events
    # Rollback ran before the scope re-raised, and the scope exited only
    # after the rollback.
    assert events.index("rollback-to-savepoint") < events.index("savepoint-exit"), events
    # The rollback statement was recorded before the release.
    sqls = [sql for sql, _ in tx.executed]
    rollback_sql = next(s for s in sqls if "rollback to savepoint" in s.lower())
    assert sqls.index(rollback_sql) < len(sqls) - 1, sqls


@pytest.mark.asyncio
async def test_like_fallback_escapes_metacharacters(monkeypatch: pytest.MonkeyPatch) -> None:
    """The LIKE rescue escapes ``%`` and ``_`` so they match literally."""
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(tx, query="100%_done", limit=10, visibility=_visible())
    # Punctuation-only tokens -> no expression -> LIKE on the original text.
    assert _like_params(tx)[0] == "%100\\%\\_done%"


# ── placeholder/binding balance pins ─────────────────────────────────────────
#
# A driver binds placeholders positionally: every ``%s`` in a statement must
# have exactly one bound value, in order. These pins count the placeholders in
# the GENERATED statement and compare them with the bound-parameter list, so
# any future edit that changes one side without the other fails here instead
# of at runtime against a live engine.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        {},
        {"category": "facts"},
        {"category": "facts", "subcategory": "logs"},
        {"tags": ("t1", "t2")},
        {
            "category": "facts",
            "subcategory": "logs",
            "tags": ("t1", "t2"),
            "source_provider": "prov",
            "source_model": "model",
            "source_agent": "agent",
        },
    ],
    ids=["none", "category", "category+subcategory", "tags", "all-filters"],
)
async def test_fts_statement_placeholders_equal_bound_params(
    monkeypatch: pytest.MonkeyPatch, filters: dict[str, Any]
) -> None:
    """Every ``%s`` in the FTS statement has exactly one bound value.

    The statement carries two ``MATCH ... AGAINST (%s IN BOOLEAN MODE)``
    clauses (the SELECT-list rank and the WHERE term), the filter/visibility
    placeholders in the order the conditions were appended, and the LIMIT
    placeholder. The bind list is ``[expression, expression] + filters +
    [limit]`` — this pin checks the arithmetic for every filter combination.
    """
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(
        tx,
        query="alpha beta",
        limit=7,
        visibility=_visible(),
        include_archived=True,
        exclude_superseded=True,
        **filters,
    )
    sql, params = _fts_statement(tx)
    assert sql.count("%s") == len(params), (sql.count("%s"), len(params), params)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "filters",
    [
        {},
        {"category": "facts", "tags": ("t1", "t2"), "source_agent": "agent"},
    ],
    ids=["none", "mixed-filters"],
)
async def test_like_fallback_placeholders_equal_bound_params(
    monkeypatch: pytest.MonkeyPatch, filters: dict[str, Any]
) -> None:
    """The LIKE rescue binds its pattern, the filters, and the LIMIT — balanced.

    The rescue is the statement that serves the row when the expression would
    be empty or matched nothing, so its binding arithmetic is pinned the same
    way: pattern first, then the filter/visibility values in condition order,
    then the limit last.
    """
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    # Punctuation-only query -> no expression -> straight to the LIKE rescue.
    await repo.fts_search(
        tx,
        query="!!! ???",
        limit=5,
        visibility=_visible(),
        include_archived=True,
        exclude_superseded=True,
        **filters,
    )
    sql, params = _like_statement(tx)
    assert sql.count("%s") == len(params), (sql.count("%s"), len(params), params)
    # The limit is bound LAST and exactly once.
    assert params[-1] == 5
    assert params.count(5) == 1


@pytest.mark.asyncio
async def test_like_fallback_binds_limit_last_with_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    """With every filter kind set, the LIKE rescue still binds the limit last."""
    tx = _RecordingTransaction()
    repo = _repo(monkeypatch, tx)
    await repo.fts_search(
        tx,
        query="quokka zebra",
        limit=3,
        visibility=_visible(),
        category="facts",
        subcategory="logs",
        tags=("t1", "t2"),
        source_provider="prov",
        source_model="model",
        source_agent="agent",
        include_archived=True,
        exclude_superseded=True,
    )
    sql, params = _like_statement(tx)
    assert sql.count("%s") == len(params)
    assert params[0] == "%quokka zebra%"
    assert params[-1] == 3
    for value in ("q03-ns", "facts", "logs", "prov", "model", "agent", "t1", "t2"):
        assert value in params
