"""Unit tests for scripts/oracle_to_postgres_copy.py value conversion (no database needed)."""

import datetime as dt
import decimal
import importlib.util
import json
import uuid
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "oracle_to_postgres_copy.py"
spec = importlib.util.spec_from_file_location("oracle_to_postgres_copy", SCRIPT)
copy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(copy)


def test_uuid_from_raw16_hex_and_hand_written_ids():
    raw = uuid.uuid4()
    conv = copy.converter("uuid", "RAW")
    assert conv(raw.bytes) == raw
    assert conv(raw.hex) == raw
    # a hand-written id in a uuid column: deterministic, so a rerun maps it to the same value
    assert (
        conv("claude-opus-4-8") == conv("claude-opus-4-8") == uuid.uuid5(uuid.NAMESPACE_URL, "ora2pg:claude-opus-4-8")
    )
    assert conv(None) is None


def test_json_columns_take_documents_text_and_keep_non_json_as_a_json_string():
    conv = copy.converter("jsonb", "JSON")
    assert json.loads(conv({"a": [1, 2]})) == {"a": [1, 2]}
    assert conv('{"b": true}') == '{"b": true}'
    assert json.loads(conv("not json")) == "not json"
    assert conv(None) is None


def test_timestamptz_from_epoch_and_naive_utc():
    conv = copy.converter("timestamp with time zone", "NUMBER")
    assert conv(0) == dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
    naive = dt.datetime(2026, 11, 9, 15, 0, 0)
    assert conv(naive) == naive.replace(tzinfo=dt.timezone.utc)


def test_timestamp_without_zone_drops_the_offset_after_normalising_to_utc():
    conv = copy.converter("timestamp without time zone", "TIMESTAMP")
    aware = dt.datetime(2026, 11, 9, 10, 0, tzinfo=dt.timezone(dt.timedelta(hours=-5)))
    assert conv(aware) == dt.datetime(2026, 11, 9, 15, 0)


def test_numeric_boolean_and_text_conversions():
    assert copy.converter("bigint", "NUMBER")(decimal.Decimal("42")) == 42
    assert copy.converter("double precision", "NUMBER")(decimal.Decimal("1.5")) == 1.5
    assert copy.converter("numeric", "NUMBER")(1.25) == decimal.Decimal("1.25")
    b = copy.converter("boolean", "NUMBER")
    assert (b(1), b(0), b("Y"), b("false")) == (True, False, True, False)
    t = copy.converter("text", "RAW")
    assert t(b"\x01\xff") == "01ff"
    assert copy.converter("text", "CLOB")({"k": 1}) == '{"k": 1}'


def test_array_columns_accept_lists_and_json_arrays():
    conv = copy.converter("ARRAY", "CLOB")
    assert conv(["a", 1]) == ["a", "1"]
    assert conv('["x", "y"]') == ["x", "y"]
    assert conv("solo") == ["solo"]


def test_timestamp_without_zone_normalises_an_iso_string_with_an_offset():
    conv = copy.converter("timestamp without time zone", "VARCHAR2")
    assert conv("2026-11-09T10:00:00-05:00") == dt.datetime(2026, 11, 9, 15, 0)
    assert conv("2026-11-09T15:00:00") == dt.datetime(2026, 11, 9, 15, 0)


def test_uuid_from_non_uuid_bytes_uses_the_same_deterministic_fallback_as_text():
    conv = copy.converter("uuid", "RAW")
    assert conv(b"claude-opus-4-8") == conv("claude-opus-4-8")


def test_identifiers_are_quoted_with_embedded_quotes_doubled():
    assert copy.qi("memories") == '"memories"'
    assert copy.qi('we"ird') == '"we""ird"'


def test_sequence_sync_binds_database_returned_sequence_name():
    sql = copy.sequence_sync_query('mem"ories', 'i"d')
    # The database-returned sequence name is bound to $1, never interpolated
    # into the literal. ``setval`` needs a ``regclass``; binding as text and
    # letting the server coerce (``$1::text::regclass``) keeps the parameter
    # type ``text`` so every driver can encode it.
    assert "$1::text::regclass" in sql
    assert "$1::regclass" not in sql
    assert "setval('" not in sql
    assert 'max("i""d") from "mem""ories"' in sql


# ── --drop-constraints validation ──────────────────────────────────────
# The spec reaches ALTER TABLE as operator input. ``qi`` prevents identifier
# injection, but it also quotes arbitrary junk as one legal identifier, so a
# typo (``a.b.c``, a space, a missing dot) must be refused with a message
# naming it rather than silently targeting a different object.


def test_drop_constraint_spec_parses_a_table_constraint_pair():
    assert copy.parse_drop_constraint("memories.memories_pkey") == (
        "memories",
        "memories_pkey",
    )
    assert copy.parse_drop_constraint("  hive_jobs.fk_owner  ") == ("hive_jobs", "fk_owner")


def test_drop_constraint_spec_accepts_only_the_first_dot_as_the_separator():
    # A constraint name cannot contain a dot, so a third component is a typo
    # and is rejected by the identifier check, not silently truncated.
    with pytest.raises(ValueError, match="not 'table.constraint'"):
        copy.parse_drop_constraint("memories")


def test_drop_constraint_spec_rejects_non_identifier_parts():
    for bad in ("a.b.c", "mem ories.pk", 'mem"; DROP TABLE x; --.pk', 'memories.pk"', "1memories.pk"):
        with pytest.raises(ValueError):
            copy.parse_drop_constraint(bad)


def test_drop_constraint_specs_skips_blank_entries_and_keeps_order():
    assert copy.drop_constraint_specs("") == []
    assert copy.drop_constraint_specs("a.one, ,b.two,") == [("a", "one"), ("b", "two")]


def test_drop_constraint_specs_rejects_a_malformed_entry_in_the_list():
    with pytest.raises(ValueError, match="not 'table.constraint'"):
        copy.drop_constraint_specs("a.one,bad")


# ── FK validation + staging/cutover (fake-based; run everywhere) ─────────
# A real PostgreSQL + controlled Oracle-source end-to-end variant lives in
# test_oracle_to_postgres_copy_live.py and is skipped unless both a live
# postgres DSN (MNEMOS_TEST_PG_DSN) and the asyncpg/oracledb drivers exist;
# the fakes below cover the same logic (orphan, composite-FK, staging/cutover)
# with no database at all. The main() run-level behaviours (flag rejection,
# the ORA2PG_FAIL_AFTER interruption hook, and the no_cutover exit status)
# are covered by the _run_main fakes further down.


class _FakeConn:
    """Minimal asyncpg stand-in: canned pg_constraint rows + orphan counts."""

    def __init__(self, constraints, orphans):
        self.constraints = constraints
        self.orphans = orphans  # (child, parent) -> orphan count
        self.executed = []
        self.in_tx = False

    async def fetchrow(self, _sql, *args):
        return None  # no pre-existing table of the staging name

    async def fetch(self, _sql, tables=None):
        assert tables is not None
        return [c for c in self.constraints if c["child_table"] in tables]

    async def fetchval(self, sql, *args):
        if sql.strip().startswith("select count(*)"):
            import re as _re

            quoted = _re.findall(r'"([^"]+)"', sql)
            # shape: select count(*) from "child" c where ... and not exists (select 1 from "parent" p ...)
            # Extract child and parent table names by splitting on 'from'.
            child = quoted[0] if quoted else ""
            parent = ""
            # Find the table name after the second 'from' (inside NOT EXISTS)
            parts = sql.split(" from ", 1)
            if len(parts) > 1:
                # The remaining part contains the NOT EXISTS subquery
                m = _re.search(r'from\s+"([^"]+)"', parts[1])
                if m:
                    parent = m.group(1)
            return self.orphans.get((child, parent), 0)
        return 0

    async def execute(self, sql, *args):
        self.executed.append(sql)
        return "OK"

    def transaction(self):
        parent = self

        class _Tx:
            async def __aenter__(self):
                parent.in_tx = True
                return parent

            async def __aexit__(self, *exc):
                parent.in_tx = False
                return False

        return _Tx()


def _fk(child, parent, child_cols, parent_cols, name="fk_test"):
    return {
        "constraint_name": name,
        "child_table": child,
        "parent_table": parent,
        "child_cols": list(child_cols),
        "parent_cols": list(parent_cols),
        "match_type": "s",
        "parent_local": True,
    }


def _run(coro):
    import asyncio

    return asyncio.run(coro)


def test_validate_fks_reports_orphan_child_rows():
    conn = _FakeConn([_fk("child", "parent", ["pid"], ["id"])], {("child", "parent"): 2})
    out = _run(copy.validate_fks(conn, ["child"]))
    assert out and out[0]["status"] == "FK_VIOLATION"
    assert out[0]["orphan_rows"] == 2
    assert out[0]["columns"] == ["pid"]


def test_validate_fks_reports_a_constraint_it_cannot_check():
    conn = _FakeConn([_fk("child", "parent", [], [])], {})
    out = _run(copy.validate_fks(conn, ["child"]))
    assert [v["status"] for v in out] == ["FK_UNCHECKABLE"]


def test_validate_fks_reports_match_full_and_cross_schema_as_uncheckable():
    full = _fk("child", "parent", ["a"], ["id"], name="fk_full")
    full["match_type"] = "f"
    other = _fk("child", "parent", ["b"], ["id"], name="fk_other")
    other["parent_local"] = False
    out = _run(copy.validate_fks(_FakeConn([full, other], {}), ["child"]))
    assert sorted(v["constraint"] for v in out) == ["fk_full", "fk_other"]
    assert {v["status"] for v in out} == {"FK_UNCHECKABLE"}


def test_validate_fks_reports_composite_fk_violation():
    conn = _FakeConn(
        [_fk("line", "order", ["oid", "seq"], ["oid", "seq"], name="fk_line_order")],
        {("line", "order"): 1},
    )
    out = _run(copy.validate_fks(conn, ["line"]))
    assert len(out) == 1 and out[0]["constraint"] == "fk_line_order"
    assert out[0]["columns"] == ["oid", "seq"]


def test_validate_fks_passes_on_clean_fixture():
    conn = _FakeConn([_fk("child", "parent", ["pid"], ["id"])], {})
    assert _run(copy.validate_fks(conn, ["child"])) == []


def test_validate_fks_ignores_null_fk_rows_not_orphans():
    # Only fully-specified rows count: the NOT NULL guard on every FK column
    # keeps NULL (or partly-NULL composite) keys from being reported. The
    # fakes return zero orphans here the way a table of all-NULL FKs would.
    conn = _FakeConn([_fk("child", "parent", ["pid"], ["id"])], {})
    assert _run(copy.validate_fks(conn, ["child"])) == []


def test_validate_fks_refuses_unsafe_table_identifiers():
    # A table name that does not look like a bare identifier (a dot, a quote,
    # whitespace, a semicolon) is refused before any SQL is built, so a
    # hostile or malformed catalog entry cannot be quoted into a query that
    # would target a relation the operator did not mean.
    conn = _FakeConn([_fk("child; DROP", "parent", ["pid"], ["id"])], {})
    # The fake's fetch filters constraints by ``child_table in tables``, so the
    # unsafe name must appear in BOTH the constraint and the ``tables`` argument
    # for validate_fks to see it and refuse it via _check_ident before any SQL
    # is built. (If the constraint used a safe name while ``tables`` carried the
    # unsafe one, fetch would return nothing and validate_fks would silently
    # pass -- the test would not exercise the validation path at all.)
    with pytest.raises(ValueError, match="unsafe child table name"):
        _run(copy.validate_fks(conn, ["child; DROP"]))


def test_validate_fks_refuses_unsafe_column_identifiers():
    conn = _FakeConn([_fk("child", "parent", ['pid"; DROP TABLE x; --'], ["id"])], {})
    with pytest.raises(ValueError, match="unsafe child column name"):
        _run(copy.validate_fks(conn, ["child"]))


def test_validate_fks_refuses_unsafe_table_map_targets():
    # The physical table a logical name resolves to (via table_map, e.g. a
    # staging name) is validated too, not just the catalog name.
    conn = _FakeConn([_fk("child", "parent", ["pid"], ["id"])], {})
    with pytest.raises(ValueError, match="unsafe child table name"):
        _run(copy.validate_fks(conn, ["child"], {"child": "child x"}))


def test_orphan_query_requires_every_fk_column_not_null():
    seen = []

    class _Spy(_FakeConn):
        async def fetchval(self, sql, *args):
            seen.append(sql)
            return 0

    conn = _Spy([_fk("line", "order", ["oid", "seq"], ["oid", "seq"])], {})
    # fix the intentional shape above: columns must be plain lists
    conn.constraints = [_fk("line", "order", ["oid", "seq"], ["oid", "seq"])]
    _run(copy.validate_fks(conn, ["line"]))
    assert seen and '"oid" is not null' in seen[0] and '"seq" is not null' in seen[0]


def test_cutover_swaps_staging_atomically_and_drops_it():
    conn = _FakeConn([], {})
    out = _run(
        copy.cutover_staging(
            conn,
            [
                ("live_a", "live_a__stg", ["id", "name"]),
                ("live_b", "live_b__stg", ["id"]),
            ],
        )
    )
    assert out["status"] == "cutover_ok" and out["tables"] == 2
    assert conn.in_tx is False  # transaction closed
    joined = "\n".join(conn.executed)
    # One TRUNCATE over every base table: separate TRUNCATEs would fail on FKs
    # between live tables.
    assert 'TRUNCATE "live_a", "live_b"' in joined
    # The INSERT names the copied columns explicitly: SELECT * breaks on
    # generated/identity columns the staging table never carried.
    assert 'INSERT INTO "live_a" ("id", "name") SELECT "id", "name" FROM "live_a__stg"' in joined
    assert 'INSERT INTO "live_b" ("id") SELECT "id" FROM "live_b__stg"' in joined
    assert 'DROP TABLE "live_a__stg"' in joined and 'DROP TABLE "live_b__stg"' in joined


def test_cutover_empty_column_list_aborts_with_error():
    # A cutover with an empty copied_columns list must abort with an error,
    # never truncate the live table. The caller should not have reached this
    # point with an empty list; proceeding would destroy data for no reason.
    conn = _FakeConn([], {})
    with pytest.raises(ValueError, match="empty copied_columns list"):
        _run(copy.cutover_staging(conn, [("live_a", "live_a__stg", [])]))
    # No statements executed: the check fires BEFORE the transaction opens.
    assert conn.executed == []
    assert conn.in_tx is False


def test_cutover_refuses_unsafe_table_identifiers():
    # A table/staging name that does not look like a bare identifier is
    # refused via _check_ident BEFORE the transaction opens: a hostile or
    # malformed entry must never reach a TRUNCATE. The check fires before any
    # statement executes, so conn.executed stays empty and the transaction
    # never opens.
    conn = _FakeConn([], {})
    with pytest.raises(ValueError, match="unsafe cutover table name"):
        _run(copy.cutover_staging(conn, [("live; DROP", "live__stg", ["id"])]))
    assert conn.executed == []
    assert conn.in_tx is False
    # An unsafe STAGING name is refused too (the base table may be safe).
    conn2 = _FakeConn([], {})
    with pytest.raises(ValueError, match="unsafe staging table name"):
        _run(copy.cutover_staging(conn2, [("live", "live; DROP", ["id"])]))
    assert conn2.executed == []


def test_cutover_refuses_unsafe_column_identifiers():
    # A column name that is not a bare identifier is refused before the
    # transaction opens, so it can never be interpolated into the cutover
    # INSERT/SELECT column lists.
    conn = _FakeConn([], {})
    with pytest.raises(ValueError, match="unsafe cutover column name"):
        _run(copy.cutover_staging(conn, [("live", "live__stg", ["id; DROP"]) ]))
    assert conn.executed == []
    assert conn.in_tx is False


def test_staging_table_created_without_constraints():
    conn = _FakeConn([], {})
    _run(copy.ensure_staging_table(conn, "memories", "memories__stg"))
    joined = "\n".join(conn.executed)
    assert 'CREATE TABLE "memories__stg" (LIKE "memories" INCLUDING DEFAULTS)' in joined


# ── sync_sequences: staged copies must not touch the live sequences ────────


def test_sync_sequences_is_a_noop_for_a_staged_copy():
    # A staged copy (dest_table != pg_table) must leave the LIVE table's
    # sequences untouched: staging exists precisely so the live tables are
    # not mutated until --cutover. cutover_staging syncs them instead.
    executed = []

    class _SeqSpy:
        async def fetch(self, _sql, table=None):
            raise AssertionError("pg_columns must not be queried for a staged copy")

        async def execute(self, sql, *args):
            executed.append(sql)

    _run(copy.sync_sequences(_SeqSpy(), "live", "live__stg"))
    assert executed == []


def test_sync_sequences_sets_the_live_sequence_on_a_direct_copy():
    executed = []

    class _SeqSpy:
        async def fetch(self, _sql, table=None):
            # one information_schema row per column; "id" owns the sequence
            return [
                {
                    "column_name": "id",
                    "data_type": "integer",
                    "udt_name": "int4",
                    "is_generated": "NEVER",
                    "is_identity": "NO",
                    "identity_generation": None,
                    "column_default": None,
                    "is_nullable": "NO",
                },
                {
                    "column_name": "name",
                    "data_type": "text",
                    "udt_name": "text",
                    "is_generated": "NEVER",
                    "is_identity": "NO",
                    "identity_generation": None,
                    "column_default": None,
                    "is_nullable": "YES",
                },
            ]

        async def fetchval(self, sql, *args):
            if sql.startswith("select pg_get_serial_sequence"):
                return "live_id_seq" if args[1] == "id" else None
            return 0

        async def execute(self, sql, *args):
            executed.append((sql, args))

    _run(copy.sync_sequences(_SeqSpy(), "live", "live"))
    assert len(executed) == 1
    sql, args = executed[0]
    assert "setval" in sql and args == ("live_id_seq",)


def test_sync_sequences_refuses_unsafe_table_identifier():
    # sync_sequences interpolates the table name into sequence_sync_query's
    # SQL text (quoted by ``qi``), so it validates the identifier against
    # _IDENT_RE first -- the same guard validate_fks applies. An unsafe name
    # is refused loudly before any query is built.
    class _NoQuerySpy:
        async def fetch(self, _sql, table=None):
            raise AssertionError("no catalog query may run for an unsafe table name")

        async def fetchval(self, sql, *args):
            raise AssertionError("no sequence lookup may run for an unsafe table name")

        async def execute(self, sql, *args):
            raise AssertionError("no statement may execute for an unsafe table name")

    with pytest.raises(ValueError, match="unsafe sequence table name"):
        _run(copy.sync_sequences(_NoQuerySpy(), "live; DROP", "live; DROP"))


def test_sync_sequences_refuses_unsafe_column_identifier():
    # A column name from the catalog that is not a bare identifier is refused
    # before it reaches sequence_sync_query's SQL text. pg_columns reads each
    # catalog row by named field, so the spy returns dict-like rows.
    class _BadColSpy:
        async def fetch(self, _sql, table=None):
            # pg_columns stands in for the catalog: one unsafe column name
            return [
                {
                    "column_name": "id; DROP",
                    "data_type": "integer",
                    "udt_name": "int4",
                    "is_generated": "NEVER",
                    "is_identity": "NO",
                    "identity_generation": None,
                    "column_default": None,
                    "is_nullable": "YES",
                }
            ]

        async def fetchval(self, sql, *args):
            raise AssertionError("no sequence lookup may run for an unsafe column name")

        async def execute(self, sql, *args):
            raise AssertionError("no statement may execute for an unsafe column name")

    with pytest.raises(ValueError, match="unsafe sequence column name"):
        _run(copy.sync_sequences(_BadColSpy(), "live", "live"))


# ── main() run-level behaviour (fake ora/pg; no database) ──────────────────


class _FakeOraConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


class _MainFake:
    """One fake wiring used by every main() test: ora cursor + pg conn + captures."""

    def __init__(self, ora_tables, pg_tables, pg_rows=None):
        self.ora_tables = ora_tables  # ora_table -> list of column names
        self.pg_tables = pg_tables  # pg table -> list of column names
        self.pg_rows = pg_rows or {}  # pg table -> row count for count(*) checks
        self.ora_counts = {}  # ora_table -> row count for oracle count(*) checks
        self.executed = []
        self.copies = []
        self.printed = []
        self.ora_conns = []

    # -- ora side ----------------------------------------------------------
    def ora_connect(self, spec):
        cur = _MainFakeOraCursor(self.ora_tables, counts=self.ora_counts)
        con = _FakeOraConn(cur)
        self.ora_conns.append(con)
        return con

    # -- pg side -----------------------------------------------------------
    async def connect(self, dsn):
        return self

    async def execute(self, sql, *args):
        self.executed.append(sql)
        return "OK"

    async def fetchrow(self, _sql, *args):
        return None  # no pre-existing table of the staging name

    async def fetch(self, sql, *args):
        if "information_schema.tables" in sql:
            return [{"table_name": t} for t in self.pg_tables]
        if "information_schema.columns" in sql:
            return [
                {
                    "column_name": c,
                    "data_type": "integer",
                    "udt_name": "int4",
                    "is_generated": "NEVER",
                    "is_identity": "NO",
                    "identity_generation": None,
                    "column_default": None,
                    "is_nullable": "YES",
                }
                for c in self.pg_tables.get(args[0], [])
            ]
        return []

    async def fetchval(self, sql, *args):
        if sql.strip().startswith("select count(*)"):
            import re as _re

            quoted = _re.findall(r'"([^"]+)"', sql)
            return self.pg_rows.get(quoted[0], 0) if quoted else 0
        if sql.strip().startswith("select pg_get_serial_sequence"):
            # Return None for all columns (no identity columns in test fixtures)
            return None
        return 0

    async def close(self):
        pass


class _MainFakeOraCursor:
    """Oracle cursor fake: user_tab_columns + count(*) + row reads.

    ``counts`` maps ora_table -> row count for the ``select count(*)``
    parity check; ``rows`` maps ora_table -> list of row tuples actually
    read back (the copy path fetches them in batches).
    """

    def __init__(self, tables, counts=None, rows=None):
        self.tables = tables  # ora_table -> column names (empty/missing = no table)
        self.counts = counts or {}
        self.rows = rows or {}
        self._rows = []
        self.arraysize = 5000
        self.prefetchrows = 5001

    def execute(self, sql, **params):
        if sql.startswith("select column_name, data_type"):
            # ``ora_columns`` binds the Oracle table name UPPERCASED (user_tab_columns
            # stores unquoted identifiers upper), so ``tables`` is keyed upper.
            self._rows = [(c, "VARCHAR2") for c in self.tables.get(params["t"].upper(), [])]
        elif sql.startswith("select count(*)"):
            # ``copy_table`` runs ``select count(*) from {ora_table}`` with the name
            # VERBATIM: for target=mnemos ``main()`` pairs every pg table with itself
            # (``pairs = [(n, n) ...]``), so the queried name is the lower-case pg
            # name. ``counts``/``rows`` must therefore be keyed exactly as queried
            # (lower-case here), NOT upper-cased like ``tables``. A case-insensitive
            # merge of the three dicts would hide a real count mismatch behind a
            # coincidental match; keeping the key spaces separate models the two
            # distinct lookups the script actually performs.
            name = sql.split(" from ")[1].strip().rstrip(";")
            self._rows = [(self.counts.get(name, len(self.rows.get(name, []))),)]
        else:
            name = sql.split(" from ")[1].strip().rstrip(";")
            self._rows = list(self.rows.get(name, []))

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else (0,)

    def fetchmany(self, n):
        out, self._rows = self._rows[:n], self._rows[n:]
        return out


def _run_main(monkeypatch, argv, fake, fail_after=None, test_mode=False):
    """Run copy.main() against the fake wiring; return (exit code, printed JSON lines)."""
    import asyncio
    import contextlib
    import io
    import json
    import sys
    import types

    async def _fake_connect(dsn):
        return fake

    asyncpg_mod = types.ModuleType("asyncpg")
    asyncpg_mod.connect = _fake_connect

    monkeypatch.setitem(sys.modules, "asyncpg", asyncpg_mod)
    monkeypatch.setattr(copy, "ora_connect", fake.ora_connect)
    # The ORA2PG_FAIL_AFTER hook is inert unless ORA2PG_TEST_MODE=1 is set.
    if fail_after:
        monkeypatch.setenv("ORA2PG_FAIL_AFTER", fail_after)
    else:
        monkeypatch.delenv("ORA2PG_FAIL_AFTER", raising=False)
    if test_mode:
        monkeypatch.setenv("ORA2PG_TEST_MODE", "1")
    else:
        monkeypatch.delenv("ORA2PG_TEST_MODE", raising=False)
    monkeypatch.setattr(sys, "argv", ["oracle_to_postgres_copy.py", *argv])
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = asyncio.run(copy.main())
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
    return rc, lines


def test_main_refuses_cutover_without_staging_suffix(monkeypatch):
    fake = _MainFake({}, {})
    with pytest.raises(SystemExit) as excinfo:
        _run_main(
            monkeypatch, ["--oracle", "u/p@h:1521/s", "--pg", "postgresql://x", "--target", "mnemos", "--cutover"], fake
        )
    assert excinfo.value.code == 2
    assert fake.ora_conns == []  # refused before any connection


def test_main_refuses_unsafe_staging_suffix(monkeypatch):
    # A suffix that is not a safe bare identifier (whitespace, a quote, a
    # semicolon) is refused before any connection: the suffix is appended to
    # each base table name and the result reaches CREATE TABLE / TRUNCATE /
    # DROP, so an unsafe suffix cannot be allowed through.
    fake = _MainFake({}, {})
    with pytest.raises(SystemExit) as excinfo:
        _run_main(
            monkeypatch,
            [
                "--oracle",
                "u/p@h:1521/s",
                "--pg",
                "postgresql://x",
                "--target",
                "mnemos",
                "--staging-suffix",
                "__stg; DROP TABLE x",
            ],
            fake,
        )
    assert excinfo.value.code == 2
    assert fake.ora_conns == []


def test_main_refuses_dry_run_combined_with_staging(monkeypatch):
    fake = _MainFake({}, {})
    with pytest.raises(SystemExit) as excinfo:
        _run_main(
            monkeypatch,
            [
                "--oracle",
                "u/p@h:1521/s",
                "--pg",
                "postgresql://x",
                "--target",
                "mnemos",
                "--dry-run",
                "--staging-suffix",
                "__stg",
            ],
            fake,
        )
    assert excinfo.value.code == 2
    assert fake.ora_conns == []


def test_main_refuses_dry_run_combined_with_cutover(monkeypatch):
    fake = _MainFake({}, {})
    with pytest.raises(SystemExit) as excinfo:
        _run_main(
            monkeypatch,
            [
                "--oracle",
                "u/p@h:1521/s",
                "--pg",
                "postgresql://x",
                "--target",
                "mnemos",
                "--dry-run",
                "--staging-suffix",
                "__stg",
                "--cutover",
            ],
            fake,
        )
    assert excinfo.value.code == 2


def test_main_fail_after_hook_inert_without_test_mode(monkeypatch):
    # ORA2PG_FAIL_AFTER is ignored unless ORA2PG_TEST_MODE=1 is also set.
    # Without the test mode flag, a stray env var in a production shell
    # cannot abort a real migration mid-run.
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent": 2},
    )
    # main() pairs the pg table with itself (pairs = [(n, n)]), so the Oracle
    # count query runs as ``select count(*) from parent`` with the LOWER-CASE
    # name: ora_counts must be keyed "parent", not "PARENT". (ora_tables is
    # keyed "PARENT" because ora_columns binds the name upper-cased.)
    fake.ora_counts["parent"] = 2
    # Set fail_after but NOT test_mode: the hook must stay inert.
    rc, lines = _run_main(
        monkeypatch,
        ["--oracle", "u/p@h:1521/s", "--pg", "postgresql://x", "--target", "mnemos"],
        fake,
        fail_after="parent",
        test_mode=False,
    )
    # The run completes successfully (rc == 0), no injected failure.
    assert rc == 0
    errors = [
        line for line in lines if line.get("status") == "ERROR" and "injected failure" in str(line.get("error", ""))
    ]
    assert not errors, lines


def test_main_fail_after_hook_fires_with_test_mode(monkeypatch):
    # ORA2PG_FAIL_AFTER raises after the named table's copy when
    # ORA2PG_TEST_MODE=1 is set: the run must report the injected failure,
    # keep going, and exit nonzero -- and the table copied BEFORE the hook
    # must still hold its rows.
    # The hook fires only when status == "ok", so the fake must actually copy
    # rows: oracle count must match pg count.
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent": 2},
    )
    # Make oracle side return 2 rows so the copy succeeds. main() pairs the pg
    # table with itself, so the count query uses the LOWER-CASE name "parent"
    # (ora_tables is keyed "PARENT" only because ora_columns binds upper-cased).
    fake.ora_counts["parent"] = 2
    rc, lines = _run_main(
        monkeypatch,
        ["--oracle", "u/p@h:1521/s", "--pg", "postgresql://x", "--target", "mnemos"],
        fake,
        fail_after="parent",
        test_mode=True,
    )
    assert rc == 1
    # Pin the load-bearing condition: the injected-failure hook only fires when
    # the copy reports status == "ok", which requires the Oracle count (queried
    # with the LOWER-CASE name "parent", since main() pairs pg==ora) to match
    # the pg count. If ora_counts were keyed "PARENT" the count lookup would
    # miss, status would be COUNT_MISMATCH, the hook would never fire, and the
    # "injected failure" ERROR line below would be absent -- catching the case
    # mismatch instead of hiding it.
    errors = [
        line for line in lines if line.get("status") == "ERROR" and "injected failure" in str(line.get("error", ""))
    ]
    assert errors, lines
    # And no COUNT_MISMATCH: the counts genuinely matched (lower-case key wired).
    assert not any(line.get("status") == "COUNT_MISMATCH" for line in lines), lines
    assert any(line.get("summary", {}).get("problems") for line in lines if "summary" in line)


def test_main_staged_rehearsal_reports_staged_ok_and_leaves_live_alone(monkeypatch):
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent__stg": 2, "parent": 0},
    )
    # Oracle count query runs with the LOWER-CASE name (main() pairs pg==ora),
    # so ora_counts["parent"] = 2 makes the parity check pass and the copy
    # report staged_ok. (ora_tables["PARENT"] is matched via ora_columns' upper bind.)
    fake.ora_counts["parent"] = 2
    rc, lines = _run_main(
        monkeypatch,
        [
            "--oracle",
            "u/p@h:1521/s",
            "--pg",
            "postgresql://x",
            "--target",
            "mnemos",
            "--staging-suffix",
            "__stg",
        ],
        fake,
    )
    assert rc == 0
    staged = [line for line in lines if line.get("status") == "staged_ok"]
    assert staged, lines
    # No TRUNCATE against the live table and no cutover: the live table was
    # never touched during a rehearsal. Staging tables are TRUNCATE'd before
    # each load to guarantee idempotency, but the live table is untouched.
    assert not any(s.strip().startswith("TRUNCATE") and '"parent"' in s for s in fake.executed)
    assert not any("cutover" in str(line.get("status", "")) for line in lines)


def test_main_staged_run_with_a_violation_reports_no_cutover(monkeypatch):
    # A staged copy whose validation finds a problem must print no_cutover,
    # exit nonzero, and never swap.
    fake = _MainFake(
        {"PARENT": ["id", "name"], "CHILD": ["id", "pid"]},
        {"parent": ["id", "name"], "child": ["id", "pid"]},
        pg_rows={"parent__stg": 2, "child__stg": 2},
    )

    async def _fk_violations(conn, tables, table_map=None):
        return [
            {
                "table": "child",
                "status": "FK_VIOLATION",
                "constraint": "fk",
                "parent": "parent",
                "columns": ["pid"],
                "orphan_rows": 1,
            }
        ]

    monkeypatch.setattr(copy, "validate_fks", _fk_violations)
    rc, lines = _run_main(
        monkeypatch,
        [
            "--oracle",
            "u/p@h:1521/s",
            "--pg",
            "postgresql://x",
            "--target",
            "mnemos",
            "--staging-suffix",
            "__stg",
            "--cutover",
        ],
        fake,
    )
    assert rc == 1
    no_cut = [line for line in lines if line.get("status") == "no_cutover"]
    assert no_cut, lines
    assert not any("cutover_ok" in str(line.get("status", "")) for line in lines)


@pytest.mark.parametrize(
    "extra_args",
    [
        [],
        ["--staging-suffix", "__stg", "--cutover"],
    ],
)
def test_main_oracle_precheck_failure_stops_before_live_writes(monkeypatch, extra_args):
    """An unavailable Oracle shape must fail the run before TRUNCATE/cutover writes.

    Direct mode previously truncated the selected live table, skipped the
    failed source, then reported zero problems. Staged mode likewise reported a
    false staged/cutover success. In both modes the run must exit nonzero and
    leave every database table untouched.
    """
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent": 2, "parent__stg": 2},
    )
    fake.ora_counts["parent"] = 2
    original_ora_columns = copy.ora_columns

    def _fail_parent_shape(cur, table):
        if table == "parent":
            raise RuntimeError("Oracle table shape unavailable")
        return original_ora_columns(cur, table)

    monkeypatch.setattr(copy, "ora_columns", _fail_parent_shape)
    rc, lines = _run_main(
        monkeypatch,
        [
            "--oracle",
            "u/p@h:1521/s",
            "--pg",
            "postgresql://x",
            "--target",
            "mnemos",
            *extra_args,
        ],
        fake,
    )

    assert rc == 1
    errors = [line for line in lines if line.get("status") == "ERROR" and line.get("table") == "parent"]
    assert errors, lines
    summary = [line for line in lines if line.get("status") == "PRECHECK_ERROR"]
    assert summary and summary[0]["problems"] >= 1, lines
    assert not any(line.get("status") == "staged_ok" for line in lines), lines
    assert not any(line.get("status") == "cutover_ok" for line in lines), lines
    assert not any(sql.startswith("TRUNCATE") for sql in fake.executed), fake.executed
    assert not any(sql.startswith("CREATE TABLE") for sql in fake.executed), fake.executed


def test_pg_columns_does_not_mark_serial_by_default_as_generated():
    """Regression guard for SERIAL/BY DEFAULT identity columns not being generated.

    This is a regression test for pre-existing pg_columns behavior, not a test
    of a change introduced by the current Oracle-to-Postgres range. It keeps the
    existing distinction: only stored generated columns and GENERATED ALWAYS
    identity columns cannot accept explicit values; GENERATED BY DEFAULT and
    SERIAL can. information_schema.columns reports stored generated columns via
    ``is_generated = 'ALWAYS'`` and identity columns via ``is_identity`` /
    ``identity_generation``.
    """
    # Simulate a table with the different column kinds postgres distinguishes
    fake_rows = [
        {
            # stored generated column: never accepts explicit values
            "column_name": "gen_stored",
            "data_type": "integer",
            "udt_name": "int4",
            "is_generated": "ALWAYS",
            "is_identity": "NO",
            "identity_generation": None,
            "column_default": None,
            "is_nullable": "YES",
        },
        {
            # GENERATED ALWAYS AS IDENTITY: cannot accept explicit values
            "column_name": "id_always",
            "data_type": "integer",
            "udt_name": "int4",
            "is_generated": "NEVER",
            "is_identity": "YES",
            "identity_generation": "ALWAYS",
            "column_default": None,
            "is_nullable": "NO",
        },
        {
            # GENERATED BY DEFAULT AS IDENTITY: accepts explicit values
            "column_name": "id_by_default",
            "data_type": "integer",
            "udt_name": "int4",
            "is_generated": "NEVER",
            "is_identity": "YES",
            "identity_generation": "BY DEFAULT",
            "column_default": None,
            "is_nullable": "NO",
        },
        {
            # SERIAL: is_generated=NEVER, is_identity=NO, sequence-backed default
            "column_name": "id_serial",
            "data_type": "integer",
            "udt_name": "int4",
            "is_generated": "NEVER",
            "is_identity": "NO",
            "identity_generation": None,
            "column_default": "nextval('test_table_id_serial_seq'::regclass)",
            "is_nullable": "NO",
        },
    ]

    class _FakeConn:
        async def fetch(self, sql, *args):
            return fake_rows

        async def fetchval(self, sql, *args):
            # pg_get_serial_sequence is no longer consulted by pg_columns:
            # is_identity / identity_generation answer the identity question.
            if "pg_get_serial_sequence" in sql:
                return "some_sequence"
            return None

    async def _run():
        cols = await copy.pg_columns(_FakeConn(), "test_table")
        # Convert to dict for easier checking
        col_map = {name: (typ, gen) for name, typ, gen in cols}

        # Stored generated and GENERATED ALWAYS identity are marked as
        # generated (postgres refuses explicit values for both)
        assert col_map["gen_stored"][1] is True
        assert col_map["id_always"][1] is True

        # GENERATED BY DEFAULT should NOT be marked as generated (can accept explicit values)
        assert col_map["id_by_default"][1] is False

        # SERIAL should NOT be marked as generated (can accept explicit values)
        assert col_map["id_serial"][1] is False

    import asyncio

    asyncio.run(_run())


def test_cutover_staging_reports_post_commit_sequence_sync_failure():
    """A sequence failure after COMMIT must not be mislabeled as a rollback."""
    events = []

    class _Transaction:
        async def __aenter__(self):
            events.append("begin")
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            events.append("rollback" if exc_type is not None else "commit")
            return False

    class _Conn:
        def transaction(self):
            return _Transaction()

        async def execute(self, sql, *args):
            events.append(("execute", sql))
            if sql.startswith("select setval"):
                raise RuntimeError("sequence unavailable")
            return "OK"

        async def fetchval(self, sql, *args):
            events.append(("fetchval", sql))
            if "pg_get_serial_sequence" in sql:
                return "parent_id_seq"
            return None

    with pytest.raises(copy.CutoverCommittedError, match="sequence unavailable"):
        _run(copy.cutover_staging(_Conn(), [("parent", "parent__stg", ["id"])]))

    commit_index = events.index("commit")
    assert ("execute", 'DROP TABLE "parent__stg"') in events[:commit_index]
    assert events[commit_index + 1] == (
        "fetchval",
        "select pg_get_serial_sequence($1::text, $2)",
    )
    assert events[commit_index + 2] == (
        "execute",
        'select setval($1::text::regclass, coalesce((select max("id") from "parent"), 0) + 1, false)',
    )
    assert not any(event == "rollback" for event in events)


def test_main_cutover_reports_committed_swap_after_sequence_failure(monkeypatch):
    """The committed-swap case reports cutover=true and a sequence-specific error."""
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent__stg": 2},
    )
    fake.ora_counts["parent"] = 2

    async def _committed_sequence_failure(_conn, _pairs):
        raise copy.CutoverCommittedError("RuntimeError: sequence unavailable")

    monkeypatch.setattr(copy, "cutover_staging", _committed_sequence_failure)
    rc, lines = _run_main(
        monkeypatch,
        [
            "--oracle",
            "u/p@h:1521/s",
            "--pg",
            "postgresql://x",
            "--target",
            "mnemos",
            "--staging-suffix",
            "__stg",
            "--cutover",
        ],
        fake,
    )

    assert rc == 1
    errors = [line for line in lines if line.get("status") == "CUTOVER_SEQUENCE_SYNC_ERROR"]
    assert errors, lines
    summary = [line for line in lines if "summary" in line][-1]
    assert summary["summary"]["cutover"] is True
    assert not any(line.get("status") == "CUTOVER_ERROR" for line in lines), lines


def test_main_cutover_success_prints_result_and_marks_cutover(monkeypatch):
    """A clean swap remains visible in stdout and sets summary.cutover=true."""
    fake = _MainFake(
        {"PARENT": ["id", "name"]},
        {"parent": ["id", "name"]},
        pg_rows={"parent__stg": 2},
    )
    fake.ora_counts["parent"] = 2

    async def _successful_cutover(_conn, _pairs):
        return {"status": "cutover_ok", "tables": 1}

    monkeypatch.setattr(copy, "cutover_staging", _successful_cutover)
    rc, lines = _run_main(
        monkeypatch,
        [
            "--oracle",
            "u/p@h:1521/s",
            "--pg",
            "postgresql://x",
            "--target",
            "mnemos",
            "--staging-suffix",
            "__stg",
            "--cutover",
        ],
        fake,
    )

    assert rc == 0
    assert {"status": "cutover_ok", "tables": 1} in lines, lines
    summary = [line for line in lines if "summary" in line][-1]
    assert summary["summary"]["cutover"] is True


def test_cutover_staging_syncs_only_copied_columns():
    """cutover must probe only the copied columns, not the live table's columns.

    The staging table is created with LIKE ... INCLUDING DEFAULTS, so
    GENERATED ALWAYS identity / stored generated columns never reach it and
    are absent from ``cols``. Probing the live table's information_schema
    would find those identity columns and call pg_get_serial_sequence on
    columns that were never loaded. Probing only ``cols`` avoids that.
    """
    seq_lookups: list[tuple[str, str]] = []

    class _Conn:
        in_tx = False

        async def execute(self, _sql, *args):
            return "OK"

        async def fetch(self, _sql, table=None):  # noqa: ARG002
            raise AssertionError("cutover must not query information_schema")

        async def fetchval(self, sql, *args):
            if "pg_get_serial_sequence" in sql:
                seq_lookups.append((args[0], args[1]))
                return None
            return 0

        def transaction(self):
            parent = self

            class _Tx:
                async def __aenter__(self):
                    parent.in_tx = True
                    return parent

                async def __aexit__(self, *exc):
                    parent.in_tx = False
                    return False

            return _Tx()

    # "gen_id" is a GENERATED ALWAYS column: absent from staging/copied cols.
    _run(copy.cutover_staging(_Conn(), [("live_a", "live_a__stg", ["id", "name"])]))
    # The table name reaches pg_get_serial_sequence as qi()-quoted text ($1::text),
    # the form master's live test verified against postgres; the probe still
    # covers exactly the copied columns, in order.
    assert seq_lookups == [('"live_a"', "id"), ('"live_a"', "name")]


def test_cutover_staging_refuses_unsafe_identifiers():
    """Cutover identifiers reaching SQL text are validated before any write."""
    conn = _FakeConn([], {})

    with pytest.raises(ValueError, match="unsafe cutover table name"):
        _run(copy.cutover_staging(conn, [("live; DROP", "live__stg", ["id"])]))
    assert conn.executed == []
    with pytest.raises(ValueError, match="unsafe cutover column name"):
        _run(copy.cutover_staging(conn, [("live", "live__stg", ["id; DROP"])]))
    assert conn.executed == []
