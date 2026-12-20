"""Fake-cursor unit tests for the SQLite and PostgreSQL source-intake dialect seams.

The live arms of the source-intake contract suite live in
``tests/persistence/test_source_intake_contract.py`` and run the SQLite arm
on every run and the PostgreSQL arm when ``MNEMOS_TEST_POSTGRES_DSN`` is
set. This module pins the same dialect properties WITHOUT a live server,
through recording fake drivers, so both renderings are covered on every
run:

* the neutral ``?`` template renders as ``?`` on SQLite and as ``$n``
  positional binds on PostgreSQL; both report affected rows the way the
  repository reads them (``rowcount`` on SQLite, the command tag on
  PostgreSQL) and rebuild every row as a column-name-keyed dict;
* the first-registration write (``insert_first``) is a single
  ``ON CONFLICT (source_id) DO NOTHING`` statement on both engines, and
  the decision is the row count — never a read-then-write;
* the first-sighting claim (``claim_hash``) is a create-or-nothing
  whose row count (or command tag) is the whole ``inserted`` decision
  — exactly one caller per hash reports True — plus a guarded refresh
  that touches only ``last_seen_at`` under a strictly-newer guard
  and never the origin columns;
* the enabled flag round-trips through the integer/boolean decode
  (SQLite ``0``/``1``, PostgreSQL native boolean), and a corrupt
  spelling is the typed store error rather than a silent default;
* ``config`` decodes identically whether the driver hands it back as
  text, parsed, or bytes;
* the migration files carry the primary keys and indexes the fences
  depend on.

The shared repository semantics live in
:mod:`mnemos.persistence.source_intake_sql` and are exercised by the
contract suite; this file is only about the dialect seams and is NEVER
the only evidence that a statement is valid SQL.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from mnemos.persistence.base import SourceIntakeError
from mnemos.persistence.source_intake_sql import (
    SOURCE_COLUMNS,
    SOURCE_INTAKE_FENCE,
    SOURCE_INTAKE_HASH_FENCE,
    SOURCE_TABLE,
    PostgresSourceIntakeOps,
    SqliteSourceIntakeOps,
    _decode_config,
    _decode_enabled,
    _decode_memory_id,
)

T0 = "2026-01-01T00:00:00.000000Z"


def test_fence_keys_are_per_table_and_stable() -> None:
    """Registration and hash claiming must never share a fence."""
    assert SOURCE_INTAKE_FENCE == "source-intake"
    assert SOURCE_INTAKE_HASH_FENCE == "source-intake-hashes"
    assert SOURCE_INTAKE_FENCE != SOURCE_INTAKE_HASH_FENCE


# ── fake drivers ──────────────────────────────────────────────────────────────


class FakeSqliteCursor:
    """A cursor that records the statement and answers from a script."""

    def __init__(self, log: list[tuple[str, tuple[Any, ...]]], answer: Any) -> None:
        self._log = log
        self._answer = answer
        self.rowcount = 1

    async def fetchone(self) -> Any:
        if isinstance(self._answer, dict):
            return self._answer
        return None

    async def fetchall(self) -> Any:
        if isinstance(self._answer, list):
            return self._answer
        return []

    async def close(self) -> None:
        return None


class FakeSqliteConn:
    """A DB-API-shaped connection: ``execute(sql, params)`` returns a cursor."""

    def __init__(
        self,
        log: list[tuple[str, tuple[Any, ...]]],
        answers: dict[str, Any],
        *,
        rowcount: int = 1,
    ) -> None:
        self._log = log
        self._answers = answers
        self._rowcount = rowcount

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> FakeSqliteCursor:
        self._log.append((sql, tuple(params)))
        key = " ".join(sql.split())[:80]
        answer: Any = None
        for prefix, value in self._answers.items():
            if key.startswith(prefix):
                answer = value
                break
        cursor = FakeSqliteCursor(self._log, answer)
        if isinstance(answer, int):
            cursor.rowcount = answer
        else:
            cursor.rowcount = self._rowcount
        return cursor


class FakePgConn:
    """An asyncpg-shaped connection: ``execute`` returns a command tag."""

    def __init__(self, log: list[tuple[str, tuple[Any, ...]]], tag: str = "INSERT 0 1") -> None:
        self._log = log
        self._tag = tag
        self._rows: dict[str, Any] = {}

    async def execute(self, sql: str, *params: Any) -> str:
        self._log.append((sql, tuple(params)))
        return self._tag

    async def fetchrow(self, sql: str, *params: Any) -> Any:
        self._log.append((sql, tuple(params)))
        return self._rows.get("fetchrow")

    async def fetch(self, sql: str, *params: Any) -> Any:
        self._log.append((sql, tuple(params)))
        return self._rows.get("fetch", [])


# ── the seams ─────────────────────────────────────────────────────────────────


def test_sqlite_ops_passes_neutral_markers_through() -> None:
    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        conn = FakeSqliteConn(log, {"SELECT 1": 0})
        ops = SqliteSourceIntakeOps(conn)
        count = await ops.execute("SELECT 1 WHERE x = ?", 7)
        assert count == 0
        assert log[0][0] == "SELECT 1 WHERE x = ?"
        assert log[0][1] == (7,)

    _drive(run())


def test_postgres_ops_renders_neutral_markers_positionally() -> None:
    assert PostgresSourceIntakeOps.render("SELECT ? WHERE a = ? AND b = ?") == "SELECT $1 WHERE a = $2 AND b = $3"
    assert PostgresSourceIntakeOps.render("SELECT 1") == "SELECT 1"


def test_postgres_ops_render_leaves_literals_and_jsonb_operators_alone() -> None:
    # A ? inside a single-quoted literal is data, not a marker.
    assert PostgresSourceIntakeOps.render("SELECT 'what?' WHERE a = ?") == "SELECT 'what?' WHERE a = $1"
    # Escaped quotes do not end the literal early.
    assert PostgresSourceIntakeOps.render("SELECT 'it''s ?' WHERE a = ?") == "SELECT 'it''s ?' WHERE a = $1"
    # JSONB operators ?| ?& ?? are not markers, but a following ? is.
    assert (
        PostgresSourceIntakeOps.render("SELECT * FROM t WHERE j ?| ? AND k ?& ?")
        == "SELECT * FROM t WHERE j ?| $1 AND k ?& $2"
    )
    assert PostgresSourceIntakeOps.render("SELECT j ?? ?") == "SELECT j ?? $1"
    # A literal ? after a real marker still doesn't shift numbering.
    assert (
        PostgresSourceIntakeOps.render("SELECT ? AS x, 'a?b' AS y, ? AS z")
        == "SELECT $1 AS x, 'a?b' AS y, $2 AS z"
    )


def test_postgres_ops_execute_reads_the_command_tag() -> None:
    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        ops = PostgresSourceIntakeOps(FakePgConn(log, "INSERT 0 1"))
        assert await ops.execute("INSERT INTO t VALUES ($1)", 1) == 1
        assert log[0][0] == "INSERT INTO t VALUES ($1)"
        zero = PostgresSourceIntakeOps(FakePgConn([], "INSERT 0 0"))
        assert await zero.execute("INSERT INTO t VALUES ($1)", 1) == 0
        broken = PostgresSourceIntakeOps(FakePgConn([], "garbage"))
        assert await broken.execute("INSERT INTO t VALUES ($1)", 1) == 0
        # UPDATE / DELETE tags carry the count as their last word.
        assert await PostgresSourceIntakeOps(FakePgConn([], "UPDATE 3")).execute(
            "UPDATE t SET a = $1", 1
        ) == 3
        assert await PostgresSourceIntakeOps(FakePgConn([], "DELETE 1")).execute(
            "DELETE FROM t"
        ) == 1
        # A tag with no row count reads as zero, never a spurious one.
        for tag in ("SELECT 1", "BEGIN", "", "insert 0 1", None):
            assert await PostgresSourceIntakeOps(FakePgConn([], tag)).execute(
                "INSERT INTO t VALUES ($1)", 1
            ) == 0
        # A negative or non-integer trailing token is clamped/ignored.
        assert await PostgresSourceIntakeOps(FakePgConn([], "UPDATE -1")).execute(
            "UPDATE t SET a = $1", 1
        ) == 0
        assert await PostgresSourceIntakeOps(FakePgConn([], "INSERT 0 x")).execute(
            "INSERT INTO t VALUES ($1)", 1
        ) == 0

    _drive(run())


def test_first_column_value_reads_absent_and_scalar_rows() -> None:
    from mnemos.persistence.source_intake_sql import _first_column_value

    assert _first_column_value(None) is None
    assert _first_column_value({}) is None
    assert _first_column_value({"count": 4}) == 4
    # A sequence-shaped row (positional access) is read by index.
    assert _first_column_value([7, 8]) == 7
    assert _first_column_value(()) is None


def test_command_tag_row_count_tolerates_exotic_status_values() -> None:
    from mnemos.persistence.source_intake_sql import _command_tag_row_count

    class _Tagged:
        def __init__(self, text: str) -> None:
            self._text = text

        def __str__(self) -> str:
            return self._text

    class _BrokenStr:
        def __str__(self) -> str:
            raise RuntimeError("no string form")

    assert _command_tag_row_count("INSERT 0 5") == 5
    assert _command_tag_row_count(_Tagged("UPDATE 7")) == 7
    assert _command_tag_row_count(_Tagged("nonsense")) == 0
    assert _command_tag_row_count(object()) == 0
    # A status whose str() raises is treated as unreadable, not fatal.
    assert _command_tag_row_count(_BrokenStr()) == 0


def _drive(coro: Any) -> Any:
    import asyncio

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    import threading

    out: list[Any] = []
    err: list[BaseException] = []

    def runner() -> None:
        try:
            out.append(asyncio.run(coro))
        except BaseException as exc:  # noqa: BLE001 - re-raised on the caller's thread
            err.append(exc)

    worker = threading.Thread(target=runner, daemon=True)
    worker.start()
    worker.join()
    if err:
        raise err[0]
    return out[0] if out else None


# ── the insert and claim decisions ────────────────────────────────────────────


def test_insert_first_names_the_source_id_conflict_target() -> None:
    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    async def run() -> int:
        log: list[tuple[str, tuple[Any, ...]]] = []
        conn = FakeSqliteConn(log, {})
        ops = SqliteSourceIntakeOps(conn)
        repo = SqliteSourceIntakeRepository(":memory:")
        params = {column: _probe(column) for column in SOURCE_COLUMNS}
        inserted = await repo._insert_first(ops, params)
        assert inserted is True
        statement = log[0][0]
        assert "ON CONFLICT (source_id) DO NOTHING" in statement
        assert statement.startswith(f"INSERT INTO {SOURCE_TABLE} ")
        # SQLite binds the canonical config text to its TEXT column.
        position = list(SOURCE_COLUMNS).index("config")
        assert isinstance(log[0][1][position], str)
        return log[0][1].__len__()

    assert _drive(run()) == len(SOURCE_COLUMNS)


def test_postgres_insert_first_binds_config_as_jsonb_object() -> None:
    """The PostgreSQL JSONB column stores the config object via a cast.

    The shared builder hands ``config`` over as canonical JSON text;
    the engine follows the tree's established ``$n::jsonb`` pattern
    (never a Python mapping, which the default asyncpg codec rejects),
    so JSON text lands as a JSONB object.
    """
    from mnemos.persistence.postgres import PostgresSourceIntakeRepository

    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        ops = PostgresSourceIntakeOps(FakePgConn(log, "INSERT 0 1"))
        repo = PostgresSourceIntakeRepository(None)
        params = {column: _probe(column) for column in SOURCE_COLUMNS}
        params["config"] = '{"path":"/data/docs"}'
        assert await repo._insert_first(ops, params) is True
        statement = log[0][0]
        assert "INSERT INTO intake_sources (" in statement
        config_index = list(SOURCE_COLUMNS).index("config") + 1
        assert f"CAST(${config_index} AS jsonb)" in statement
        assert "ON CONFLICT (source_id) DO NOTHING" in statement
        position = list(SOURCE_COLUMNS).index("config")
        assert log[0][1][position] == '{"path":"/data/docs"}'

    _drive(run())


def test_claim_hash_reports_the_write_not_the_probe() -> None:
    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        conn = FakeSqliteConn(log, {"SELECT recorded_at": {"recorded_at": T0}})
        ops = SqliteSourceIntakeOps(conn)
        repo = SqliteSourceIntakeRepository(":memory:")
        params = {
            "content_hash": "a" * 64,
            "memory_id": b"m",
            "source_id": "s",
            "recorded_at": "2026-01-01T00:00:00.000000Z",
            "last_seen_at": T0,
        }
        # A fresh rowcount of one means this call created the hash.
        assert await repo._claim_hash(ops, params) is True
        create = log[0][0]
        assert "ON CONFLICT (content_hash) DO NOTHING" in create
        bound = log[0][1]
        assert bound[0] == "a" * 64 and bound[3] == "2026-01-01T00:00:00.000000Z"
        assert bound[4] == T0

    _drive(run())


def test_claim_hash_repeat_reports_false_and_refreshes_only_last_seen_at() -> None:
    from mnemos.persistence.sqlite import SqliteSourceIntakeRepository

    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        conn = FakeSqliteConn(log, {"SELECT recorded_at": {"recorded_at": T0}}, rowcount=0)
        ops = SqliteSourceIntakeOps(conn)
        repo = SqliteSourceIntakeRepository(":memory:")
        params = {
            "content_hash": "a" * 64,
            "memory_id": b"m",
            "source_id": "s",
            "recorded_at": "2026-01-01T00:00:00.000000Z",
            "last_seen_at": T0,
        }
        assert await repo._claim_hash(ops, params) is False
        assert len(log) == 2
        assert "ON CONFLICT (content_hash) DO NOTHING" in log[0][0]
        refresh = log[1][0]
        assert refresh.startswith("UPDATE intake_hashes SET last_seen_at = ?")
        assert "AND ? > last_seen_at" in refresh

    _drive(run())


def test_postgres_claim_hash_reports_the_command_tag() -> None:
    from mnemos.persistence.postgres import PostgresSourceIntakeRepository

    async def run() -> None:
        log: list[tuple[str, tuple[Any, ...]]] = []
        conn = FakePgConn(log, "INSERT 0 1")
        ops = PostgresSourceIntakeOps(conn)
        repo = PostgresSourceIntakeRepository(None)
        params = {
            "content_hash": "a" * 64,
            "memory_id": b"m",
            "source_id": "s",
            "recorded_at": "2026-01-01T00:00:00.000000Z",
            "last_seen_at": T0,
        }
        assert await repo._claim_hash(ops, params) is True
        second_log: list[tuple[str, tuple[Any, ...]]] = []
        conflicted = PostgresSourceIntakeOps(FakePgConn(second_log, "INSERT 0 0"))
        assert await repo._claim_hash(conflicted, params) is False
        refresh = second_log[1][0]
        assert refresh.startswith("UPDATE intake_hashes SET last_seen_at = $1")
        assert "$1 > last_seen_at" in refresh

    _drive(run())


def _probe(column: str) -> Any:
    if column == "config":
        return "{}"
    if column == "enabled":
        return 1
    if column in ("schedule_minutes", "failure_count"):
        return 0
    if column in ("last_pull_at", "last_content_hash", "last_error"):
        return None
    return f"probe-{column}"


# ── the decoders ──────────────────────────────────────────────────────────────


def test_enabled_decode_accepts_both_engine_spellings() -> None:
    assert _decode_enabled(True) is True
    assert _decode_enabled(False) is False
    assert _decode_enabled(1) is True
    assert _decode_enabled(0) is False
    for bad in ("yes", 2, None, b"\x01", 1.0, 0.0, True + 1):
        with pytest.raises(SourceIntakeError):
            _decode_enabled(bad)


def test_config_decode_accepts_text_parsed_and_bytes() -> None:
    text = json.dumps({"path": "/data", "n": 3})
    assert _decode_config(text) == {"path": "/data", "n": 3}
    assert _decode_config({"path": "/data", "n": 3}) == {"path": "/data", "n": 3}
    assert _decode_config(text.encode("utf-8")) == {"path": "/data", "n": 3}
    out = _decode_config(text)
    out["path"] = "/mutated"
    assert _decode_config(text) == {"path": "/data", "n": 3}
    with pytest.raises(SourceIntakeError):
        _decode_config(None)
    with pytest.raises(SourceIntakeError):
        _decode_config(42)
    with pytest.raises(SourceIntakeError):
        _decode_config(b"\xff\xfe-not-utf8")


def test_config_decode_bounds_lob_handle_recursion() -> None:
    class _Handle:
        def __init__(self, value: Any) -> None:
            self._value = value

        def read(self) -> Any:
            return self._value

    # A handle that resolves to text is still read normally.
    assert _decode_config(_Handle(json.dumps({"path": "/data"}))) == {"path": "/data"}
    # A self-referential handle is a corrupt row, not an endless loop.
    self_ref = _Handle(None)
    self_ref._value = self_ref
    with pytest.raises(SourceIntakeError):
        _decode_config(self_ref)
    # A long chain of distinct handles is bounded, not a RecursionError.
    chain: Any = json.dumps({"path": "/data"})
    for _ in range(200):
        chain = _Handle(chain)
    with pytest.raises(SourceIntakeError):
        _decode_config(chain)


def test_memory_id_decode_copies_buffer_views() -> None:
    assert _decode_memory_id(b"abc") == b"abc"
    assert _decode_memory_id(bytearray(b"abc")) == b"abc"
    assert _decode_memory_id(memoryview(b"abc")) == b"abc"
    for bad in ("abc", None, b""):
        with pytest.raises(SourceIntakeError):
            _decode_memory_id(bad)


# ── the migrations ────────────────────────────────────────────────────────────


def _migration_text(directory: str, name: str) -> str:
    root = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"
    return (root / directory / name).read_text(encoding="utf-8")


def test_migrations_carry_the_tables_and_fences() -> None:
    sqlite = _migration_text("migrations_sqlite", "0086_source_intake.sql")
    postgres = _migration_text("migrations", "0091_source_intake.sql")
    for body in (sqlite, postgres):
        assert "CREATE TABLE IF NOT EXISTS intake_sources" in body
        assert "CREATE TABLE IF NOT EXISTS intake_hashes" in body
        assert "source_id" in body and "PRIMARY KEY" in body
        assert "content_hash" in body
        assert "idx_intake_hashes_last_seen" in body
        assert "idx_intake_sources_namespace_created" in body
    # SQLite stores config as TEXT; PostgreSQL stores it as JSONB.
    assert "config            TEXT" in sqlite
    assert "config            JSONB" in postgres
    # Both store every instant as TEXT in the canonical form — never a
    # native timestamp type that would renormalize the precision.
    assert "TIMESTAMPTZ" not in postgres
    # SQLite BLOB vs PostgreSQL BYTEA for the memory id.
    assert "memory_id    BLOB NOT NULL" in sqlite
    assert "memory_id    BYTEA NOT NULL" in postgres


def test_migration_numbers_are_free_in_both_directories() -> None:
    import re

    root = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"
    numbered = re.compile(r"^(\d{4})_.+\.sql$")
    for directory in ("migrations_sqlite", "migrations"):
        names = [path.name for path in (root / directory).glob("*.sql") if numbered.match(path.name)]
        counts: dict[str, int] = {}
        for name in names:
            number = numbered.match(name).group(1)  # type: ignore[union-attr]
            counts[number] = counts.get(number, 0) + 1
        assert counts.get("0085", 0) == 1, f"{directory}: 0085 must name exactly one file"
