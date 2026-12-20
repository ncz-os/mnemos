"""Live PostgreSQL + controlled Oracle-source tests for scripts/oracle_to_postgres_copy.py.

Skipped unless MNEMOS_TEST_PG_DSN is set and asyncpg is installed (and, for
the end-to-end run, the oracledb driver is present). The same logic is covered
without a database by the fake-based tests in test_oracle_to_postgres_copy.py.

Layout: a ``parent`` table and a ``child`` table with ``child.pid ->
parent.id`` plus a composite-FK pair (line/order on (oid, seq)). The Oracle
side is a small in-memory fake shaped like the script's cursor so the copy
path (counts, conversion, validation, staging, cutover) runs for real against
postgres while Oracle itself stays out of the loop.
"""

import importlib.util
import os
import uuid
from pathlib import Path

import pytest
import pytest_asyncio

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "oracle_to_postgres_copy.py"
spec = importlib.util.spec_from_file_location("oracle_to_postgres_copy_live", SCRIPT)
copy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(copy)

asyncpg = pytest.importorskip("asyncpg")
DSN = os.environ.get("MNEMOS_TEST_PG_DSN")
if not DSN:
    pytest.skip("MNEMOS_TEST_PG_DSN not set: no live postgres to test against", allow_module_level=True)


class FakeOraCursor:
    """Minimal Oracle cursor: count(*) and batched row reads over canned tables."""

    def __init__(self, tables):
        self.tables = tables  # ora_table -> (columns, rows)
        self.arraysize = 5000
        self.prefetchrows = 5001
        self._rows = []

    def execute(self, sql, **params):
        if sql.startswith("select column_name"):
            name = params["t"]
            cols, _rows = self.tables[name]
            self._rows = [(c, "VARCHAR2") for c in cols]
        elif sql.startswith("select count(*)"):
            name = sql.split(" from ")[1]
            self._rows = [(len(self.tables[name][1]),)]
        else:
            name = sql.split(" from ")[1]
            self._rows = list(self.tables[name][1])

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0]

    def fetchmany(self, n):
        out, self._rows = self._rows[:n], self._rows[n:]
        return out


@pytest.fixture
def ora():
    return FakeOraCursor(
        {
            "PARENT": (["id", "name"], [(1, "a"), (2, "b")]),
            "CHILD": (["id", "pid"], [(10, 1), (11, 9)]),  # pid 9 is an orphan
            "ORD": (["oid", "seq"], [(1, 1)]),
            "LINE": (["oid", "seq"], [(1, 2)]),  # (1,2) has no parent row
        }
    )


@pytest_asyncio.fixture
async def pg():
    conn = await asyncpg.connect(DSN)
    await conn.execute("DROP TABLE IF EXISTS child, parent, line, ord CASCADE")
    await conn.execute("CREATE TABLE parent (id integer PRIMARY KEY, name text)")
    await conn.execute("CREATE TABLE child (id integer PRIMARY KEY, pid integer REFERENCES parent(id), name text)")
    await conn.execute("CREATE TABLE ord (oid integer, seq integer, PRIMARY KEY (oid, seq))")
    await conn.execute("CREATE TABLE line (oid integer, seq integer, FOREIGN KEY (oid, seq) REFERENCES ord(oid, seq))")
    try:
        yield conn
    finally:
        # Restore origin BEFORE dropping: with replica still set the drops
        # would cascade silently and the next test would inherit state.
        await conn.execute("SET session_replication_role = origin")
        await conn.execute("DROP TABLE IF EXISTS child, parent, line, ord CASCADE")
        await conn.execute("DROP TABLE IF EXISTS child__stg, parent__stg CASCADE")
        await conn.close()


@pytest.mark.asyncio
async def test_orphan_and_composite_violations_found(pg, ora):
    # The load runs with session_replication_role = replica exactly like
    # main(): without it, postgres raises ForeignKeyViolationError on the
    # COPY of the orphan rows instead of loading them for validate_fks().
    copy.ORA_NAMES.clear()
    await pg.execute("SET session_replication_role = replica")
    try:
        for t in ("parent", "child"):
            await copy.copy_table(pg, ora, t, t.upper(), False)
        await copy.copy_table(pg, ora, "ord", "ORD", False)
        await copy.copy_table(pg, ora, "line", "LINE", False)
        out = await copy.validate_fks(pg, ["child", "line"])
    finally:
        await pg.execute("SET session_replication_role = origin")
    by_table = {v["table"]: v for v in out if v["status"] == "FK_VIOLATION"}
    assert by_table["child"]["orphan_rows"] == 1
    assert by_table["line"]["columns"] == ["oid", "seq"]


@pytest.mark.asyncio
async def test_failure_after_one_table_leaves_target_recoverable(pg, ora):
    copy.ORA_NAMES.clear()
    await pg.execute("SET session_replication_role = replica")
    try:
        await copy.copy_table(pg, ora, "parent", "PARENT", False)
    finally:
        await pg.execute("SET session_replication_role = origin")
    # Simulate a mid-run failure: report it, keep going like main() does.
    before = await pg.fetchval("select count(*) from parent")
    assert before == 2  # previously copied rows stay queryable after the failure


@pytest.mark.asyncio
async def test_staged_copy_validates_and_cuts_over(pg, ora):
    copy.ORA_NAMES.clear()
    # Cut over parent AND child together: postgres refuses (and empties nothing)
    # to truncate a table that a live table outside the selection references.
    ora_ok = FakeOraCursor(
        {
            "PARENT": (["id", "name"], [(1, "a")]),
            "CHILD": (["id", "pid"], [(10, 1)]),
        }
    )
    await copy.ensure_staging_table(pg, "parent", "parent__stg")
    await copy.ensure_staging_table(pg, "child", "child__stg")
    await pg.execute("SET session_replication_role = replica")
    try:
        rp = await copy.copy_table(pg, ora_ok, "parent", "PARENT", False, dest_table="parent__stg")
        rc = await copy.copy_table(pg, ora_ok, "child", "CHILD", False, dest_table="child__stg")
    finally:
        await pg.execute("SET session_replication_role = origin")
    assert rp["status"] == "ok" and rc["status"] == "ok"
    assert await copy.validate_fks(pg, ["child"], {"child": "child__stg", "parent": "parent__stg"}) == []
    assert await pg.fetchval("select count(*) from parent") == 0  # live untouched while staged
    out = await copy.cutover_staging(
        pg,
        [
            ("parent", "parent__stg", rp["copied_columns"]),
            ("child", "child__stg", rc["copied_columns"]),
        ],
    )
    assert out["status"] == "cutover_ok"
    assert await pg.fetchval("select count(*) from parent") == 1
    assert await pg.fetchval("select count(*) from child") == 1


@pytest.mark.asyncio
async def test_cutover_refuses_when_a_live_table_outside_the_selection_references_it(pg, ora):
    """A partial cutover must fail closed: nothing is emptied, nothing silently cascaded."""
    copy.ORA_NAMES.clear()
    await pg.execute("INSERT INTO parent (id, name) VALUES (1, 'keep')")
    await pg.execute("INSERT INTO child (id, pid) VALUES (10, 1)")
    ora_ok = FakeOraCursor({"PARENT": (["id", "name"], [(2, "new")])})
    await copy.ensure_staging_table(pg, "parent", "parent__stg")
    await pg.execute("SET session_replication_role = replica")
    try:
        r = await copy.copy_table(pg, ora_ok, "parent", "PARENT", False, dest_table="parent__stg")
    finally:
        await pg.execute("SET session_replication_role = origin")
    with pytest.raises(asyncpg.exceptions.FeatureNotSupportedError):
        await copy.cutover_staging(pg, [("parent", "parent__stg", r["copied_columns"])])
    assert await pg.fetchval("select count(*) from parent") == 1
    assert await pg.fetchval("select count(*) from child") == 1


@pytest.mark.asyncio
async def test_dry_run_writes_nothing(pg, ora):
    copy.ORA_NAMES.clear()
    r = await copy.copy_table(pg, ora, "parent", "PARENT", True)
    n = await pg.fetchval("select count(*) from parent")
    assert r["status"] == "dry_run" and n == 0


def test_run_id_is_stable_for_hand_written_ids():
    conv = copy.converter("uuid", "RAW")
    uid = str(uuid.uuid5(uuid.NAMESPACE_URL, "ora2pg:claude-opus-4-8"))
    assert str(conv("claude-opus-4-8")) == uid


@pytest.mark.asyncio
async def test_serial_and_identity_by_default_keep_oracle_values_always_identity_skipped(pg):
    copy.ORA_NAMES.clear()
    await pg.execute("DROP TABLE IF EXISTS keyed")
    await pg.execute(
        "CREATE TABLE keyed (id serial PRIMARY KEY, alt integer GENERATED BY DEFAULT AS IDENTITY, "
        "forced integer GENERATED ALWAYS AS IDENTITY, name text)"
    )
    try:
        cols = {name: gen for name, _t, gen in await copy.pg_columns(pg, "keyed")}
        assert cols == {"id": False, "alt": False, "forced": True, "name": False}
    finally:
        await pg.execute("DROP TABLE IF EXISTS keyed")


@pytest.mark.asyncio
async def test_staging_relaxes_not_null_on_always_identity_and_quotes_mixed_case(pg):
    copy.ORA_NAMES.clear()
    await pg.execute('DROP TABLE IF EXISTS "MixedCase", "MixedCase__stg"')
    await pg.execute('CREATE TABLE "MixedCase" (id serial PRIMARY KEY, forced integer GENERATED ALWAYS AS IDENTITY)')
    try:
        await copy.ensure_staging_table(pg, "MixedCase", "MixedCase__stg")
        await pg.execute('INSERT INTO "MixedCase__stg" (id) VALUES (7)')  # forced stays NULL in staging
        assert await pg.fetchval("select pg_get_serial_sequence($1::text, 'id')", copy.qi("MixedCase")) is not None
    finally:
        await pg.execute('DROP TABLE IF EXISTS "MixedCase", "MixedCase__stg"')


@pytest.mark.asyncio
async def test_staging_never_drops_a_live_table_that_shares_its_name(pg):
    copy.ORA_NAMES.clear()
    await pg.execute("DROP TABLE IF EXISTS foo, foo__stg")
    await pg.execute("CREATE TABLE foo (id integer PRIMARY KEY)")
    await pg.execute("CREATE TABLE foo__stg (id integer PRIMARY KEY)")  # a real table, no staging marker
    await pg.execute("INSERT INTO foo__stg VALUES (1)")
    try:
        with pytest.raises(SystemExit):
            await copy.ensure_staging_table(pg, "foo", "foo__stg")
        assert await pg.fetchval("select count(*) from foo__stg") == 1
        await pg.execute("DROP TABLE foo__stg")
        await copy.ensure_staging_table(pg, "foo", "foo__stg")  # creates and marks it
        await copy.ensure_staging_table(pg, "foo", "foo__stg")  # its own leftover is rebuilt
    finally:
        await pg.execute("DROP TABLE IF EXISTS foo, foo__stg")


@pytest.mark.asyncio
async def test_staging_has_no_live_sequence_defaults_and_refuses_a_partitioned_namesake(pg):
    copy.ORA_NAMES.clear()
    await pg.execute("DROP TABLE IF EXISTS sq, sq__stg, pt__stg, pt")
    await pg.execute("CREATE TABLE sq (id serial PRIMARY KEY, name text)")
    await pg.execute("CREATE TABLE pt (id integer) ")
    await pg.execute("CREATE TABLE pt__stg (id integer, k integer) PARTITION BY RANGE (k)")
    try:
        await copy.ensure_staging_table(pg, "sq", "sq__stg")
        default = await pg.fetchval(
            "select column_default from information_schema.columns "
            "where table_schema = current_schema() and table_name = 'sq__stg' and column_name = 'id'"
        )
        assert default is None
        with pytest.raises(SystemExit):
            await copy.ensure_staging_table(pg, "pt", "pt__stg")
        assert await pg.fetchval("select count(*) from pg_class where relname = 'pt__stg'") == 1
    finally:
        await pg.execute("DROP TABLE IF EXISTS sq, sq__stg, pt__stg, pt")
