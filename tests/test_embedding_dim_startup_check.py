"""M8 — startup embedding-dimension agreement on every backend.

The check is "configured dim == embedder output dim == existing column dim".
Three of those four words were already enforced (the embedder's own output
width is validated on write); the column side was not, so a deployment could
change ``MNEMOS_EMBEDDING_DIM`` and keep running against a column whose
declared width never moved. MySQL/MariaDB also sized their DDL from the
*environment only* at import time, which made a config.toml-only
``database.embedding_dim`` invisible to the schema they created.

These tests drive each backend's ``open()`` (or the schema helper it calls)
against a fake pool that records the SQL, so they run without a live server.

Unreadable-width reason codes (the documented table, matching
``schema.EMBEDDING_DIM_UNREADABLE_REASONS``): every outcome where a reader
cannot report the live column width logs exactly one WARNING carrying the
stable code ``embedding_dim_unreadable:<reason>``:

======================  ==================================================
reason                  outcome
======================  ==================================================
``no_table``            the table is absent (fresh schema / thin catalog)
``no_column``           the table exists but carries no EMBEDDING column
``not_vector``          the column exists but is not a vector type
``flexible_dimension``  the vector declaration has no fixed width (``*``)
``ambiguous``           more than one matching declaration was found
``out_of_range``        the width is not an exact int inside 1..16000
``probe_error``         the catalog probe itself failed (privileges, etc.)
``unreadable``          the shape is a vector but the width is not
                        reportable (overlong/non-ASCII digit runs)
======================  ==================================================

The mismatch contract: a width that disagrees with the configuration raises
``schema.EmbeddingDimMismatch`` (a ``RuntimeError`` subclass). The stable
human message names the two widths and ``MNEMOS_EMBEDDING_DIM``; the
machine-readable form is the instance's ``code`` attribute plus
``configured_dim`` / ``column_dim`` / ``engine``, which is what
:func:`schema.embedding_dimension_mismatch_attributes` also returns.
"""

from __future__ import annotations

import logging
import re
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

# The helpers below (the shared mismatch wording and the Oracle/Db2 catalog
# checks) do not exist on the base commit; skip the whole module there instead
# of failing collection, so the file can be run against either tree to show
# which tests are regressions.
schema = pytest.importorskip("mnemos.persistence.schema")
for _required in ("embedding_dimension_mismatch", "check_oracle_embedding_dim", "check_db2_embedding_dim"):
    if not hasattr(schema, _required):
        pytest.skip(f"M8 helper {_required} is not present on this tree", allow_module_level=True)

from mnemos.persistence import mariadb, mysql  # noqa: E402
from mnemos.persistence.mariadb import MariadbBackend
from mnemos.persistence.mysql import MysqlBackend


pytestmark = pytest.mark.asyncio


# ─── fake aiomysql pool ──────────────────────────────────────────────────────


class _CursorContext:
    def __init__(self, cursor):
        self._cursor = cursor

    async def __aenter__(self):
        return self._cursor

    async def __aexit__(self, exc_type, exc, tb):
        return None


class _FakeCursor:
    """Records every statement and replays canned response queues.

    ``column_type`` is what ``information_schema.COLUMNS`` reports for the
    vector column; ``has_vectors`` drives the "is the column populated?" probe.
    """

    def __init__(self, *, column_type: str | None = None, has_vectors: bool = False):
        self.column_type = column_type
        self.has_vectors = has_vectors
        self.executed: list[tuple[str, object]] = []

    async def execute(self, sql, params=None):
        self.executed.append((" ".join(str(sql).split()), params))

    async def fetchone(self):
        last = self.executed[-1][0] if self.executed else ""
        if "column_name = 'slug'" in last.lower():
            # The Pinakes slug and namespace collation check at open: columns are already binary.
            return ("utf8mb4_bin", "utf8mb4_bin")
        if "information_schema.columns" in last.lower():
            return (self.column_type,) if self.column_type is not None else None
        if last.lower().startswith("select 1 from "):
            return (1,) if self.has_vectors else None
        return (1,)

    async def fetchall(self):
        return []

    async def close(self):
        return None


class _FakeConn:
    def __init__(self, cursor: _FakeCursor):
        self._cursor = cursor

    def cursor(self):
        return _CursorContext(self._cursor)

    async def commit(self):
        return None


class _FakePool:
    def __init__(self, conn):
        self._conn = conn

    def acquire(self):
        return _CursorContext(self._conn)


def _settings(dim: int):
    return SimpleNamespace(database=SimpleNamespace(embedding_dim=dim))


def _ddl_vector_width(statements: list[tuple[str, object]], table: str) -> str | None:
    """Return the VECTOR(n) declaration the DDL used for ``table.embedding``."""
    for sql, _params in statements:
        if f"create table if not exists {table}" not in sql.lower():
            continue
        # Statements were whitespace-collapsed by the fake cursor, so match on
        # the declarator rather than on physical layout.
        match = re.search(r"\bembedding\s+VECTOR\((\d+)\)", sql, re.IGNORECASE)
        if match:
            return f"VECTOR({match.group(1)})"
    return None


# ─── MySQL: DDL is sized from the settings, not the environment at import ────


async def test_mysql_ddl_uses_settings_dim_not_the_import_time_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A config.toml-only dim must reach CREATE TABLE.

    The env is set to a *different* value than the settings object; the DDL has
    to follow the settings (that is the live configuration), proving the width
    is no longer baked in at import time.
    """
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "768")
    cursor = _FakeCursor(column_type=None)
    backend = MysqlBackend(_FakePool(_FakeConn(cursor)), _settings(1024))

    await backend.open()

    assert _ddl_vector_width(cursor.executed, "memories") == "VECTOR(1024)"


@pytest.mark.parametrize(
    ("column_type", "has_vectors", "expect_error"),
    [
        # Fresh install: DDL just created the column at the configured width.
        ("VECTOR(1024)", False, False),
        # Legacy column, empty: retype in place (same posture as Postgres).
        ("VECTOR(768)", False, False),
        # Legacy column holding vectors: refuse to start.
        ("VECTOR(768)", True, True),
    ],
)
async def test_mysql_startup_check_on_populated_column(
    column_type: str,
    has_vectors: bool,
    expect_error: bool,
) -> None:
    cursor = _FakeCursor(column_type=column_type, has_vectors=has_vectors)
    backend = MysqlBackend(_FakePool(_FakeConn(cursor)), _settings(1024))

    if expect_error:
        with pytest.raises(RuntimeError, match="MNEMOS_EMBEDDING_DIM=1024"):
            await backend.open()
        assert not any("modify column" in sql.lower() for sql, _ in cursor.executed)
        return

    await backend.open()
    retyped = any("modify column" in sql.lower() for sql, _ in cursor.executed)
    assert retyped is (column_type != "VECTOR(1024)")


async def test_mysql_startup_check_tolerates_absent_catalog_row() -> None:
    """An unsupported server / missing catalog row must not fail startup."""
    cursor = _FakeCursor(column_type=None)
    backend = MysqlBackend(_FakePool(_FakeConn(cursor)), _settings(1024))
    await backend.open()  # no raise
    assert not any("modify column" in sql.lower() for sql, _ in cursor.executed)


# ─── MariaDB: same check, aimed at the join table ────────────────────────────


async def test_mariadb_ddl_and_check_target_the_join_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MNEMOS_EMBEDDING_DIM", "768")
    cursor = _FakeCursor(column_type="vector(1024)")
    backend = MariadbBackend(_FakePool(_FakeConn(cursor)), _settings(1024))

    await backend.open()

    assert _ddl_vector_width(cursor.executed, "memory_embeddings") == "VECTOR(1024)"
    # The catalog probe must ask about memory_embeddings, not memories: MariaDB
    # keeps no embedding column on memories at all.
    # ``open`` also probes information_schema for the idempotent column
    # backfill, so select the dimension probe by its shape: it reads
    # COLUMN_TYPE (the backfill reads COLUMN_NAME) for one table+column pair.
    probes = [
        params
        for sql, params in cursor.executed
        if "information_schema.columns" in sql.lower()
        and "column_type" in sql.lower()
        and "collation_name" not in sql.lower()
    ]
    assert probes == [("memory_embeddings", "embedding")]


async def test_mariadb_populated_join_table_refuses_to_start() -> None:
    cursor = _FakeCursor(column_type="vector(768)", has_vectors=True)
    backend = MariadbBackend(_FakePool(_FakeConn(cursor)), _settings(1024))
    with pytest.raises(RuntimeError, match="memory_embeddings.embedding"):
        await backend.open()


async def test_mariadb_module_imports_the_schema_helpers_it_uses() -> None:
    """Regression: mariadb.py called schema helpers it never imported.

    ``MariadbBackend.open`` resolved its DDL width through the schema reader
    while the module imported only ``types``/``visibility`` from its siblings,
    so importing mariadb raised NameError before any backend could start.
    """
    assert mariadb.resolve_embedding_dim is schema.resolve_embedding_dim
    assert mariadb.warn_embedding_dimension_mismatch is schema.warn_embedding_dimension_mismatch


async def test_mysql_module_imports_the_mismatch_warner() -> None:
    """Regression: the mysql startup check called an unimported symbol."""
    assert mysql.warn_embedding_dimension_mismatch is schema.warn_embedding_dimension_mismatch


# ─── Oracle / Db2: catalog width vs configured width ─────────────────────────


class _CatalogCursor:
    def __init__(self, row):
        self._row = row
        self.executed: list[str] = []

    async def execute(self, sql, params=None):
        self.executed.append(" ".join(str(sql).split()))

    async def fetchone(self):
        return self._row

    async def fetchall(self):
        return [] if self._row is None else [self._row]

    async def close(self):
        return None


class _CatalogConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.commits = 0

    def cursor(self):
        return self._cursor

    async def commit(self):
        self.commits += 1


@pytest.mark.parametrize(
    ("checker", "row"),
    [
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(1024, FLOAT32))'},
        ),
        (schema.check_db2_embedding_dim, {"TYPENAME": "VECTOR", "LENGTH": 1024}),
    ],
)
async def test_oracle_and_db2_accept_a_matching_column(checker, row) -> None:
    conn = _CatalogConn(_CatalogCursor(row))
    await checker(conn, 1024)  # no raise


@pytest.mark.parametrize(
    ("checker", "row"),
    [
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(768, FLOAT32))'},
        ),
        (schema.check_db2_embedding_dim, {"TYPENAME": "VECTOR", "LENGTH": 768}),
    ],
)
async def test_oracle_and_db2_reject_a_stale_column_width(checker, row) -> None:
    conn = _CatalogConn(_CatalogCursor(row))
    with pytest.raises(RuntimeError, match="MNEMOS_EMBEDDING_DIM=1024"):
        await checker(conn, 1024)


@pytest.mark.parametrize(
    ("ensure", "row"),
    [
        (schema.ensure_oracle_schema, {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(768, FLOAT32))'}),
        (schema.ensure_db2_schema, {"TYPENAME": "VECTOR", "LENGTH": 768}),
    ],
)
async def test_fixed_width_checked_before_first_migration(ensure, row):
    cursor = _CatalogCursor(row)
    conn = _CatalogConn(cursor)
    with pytest.raises(schema.EmbeddingDimMismatch):
        await ensure(_FakePool(conn), _settings(1024))
    assert conn.commits == 0
    assert len(cursor.executed) == 1 and cursor.executed[0].upper().startswith("SELECT")


@pytest.mark.parametrize("checker", [schema.check_oracle_embedding_dim, schema.check_db2_embedding_dim])
async def test_oracle_and_db2_skip_when_the_table_is_absent(checker, caplog) -> None:
    """A fresh schema (migration just created it) or a thin catalog → no row.

    The skip is fail-open (no raise), but it is no longer SILENT: exactly one
    WARNING carrying the stable reason code ``embedding_dim_unreadable:
    no_table`` is logged, so an operator can see why the check did not run.
    """
    conn = _CatalogConn(_CatalogCursor(None))
    with caplog.at_level("WARNING"):
        await checker(conn, 1024)  # no raise
    reasons = _unreadable_reasons(caplog)
    assert reasons == ["no_table"], f"expected exactly one no_table reason, got {reasons}"


def _unreadable_reasons(caplog) -> list[str]:
    """The reason codes of the unreadable-width WARNINGs in a caplog run."""
    pattern = re.compile(r"embedding_dim_unreadable:(\w+)")
    reasons = []
    for record in caplog.records:
        if record.levelno != logging.WARNING:
            continue
        match = pattern.search(record.getMessage())
        if match is not None:
            reasons.append(match.group(1))
    return reasons


@pytest.mark.parametrize("checker", [schema.check_oracle_embedding_dim, schema.check_db2_embedding_dim])
async def test_oracle_and_db2_warn_and_continue_when_the_probe_fails(checker, caplog) -> None:
    """A catalog privilege error is not evidence of a mismatch.

    Fail-open stays, but the skip carries exactly one WARNING with the stable
    reason code ``embedding_dim_unreadable:probe_error``.
    """
    cursor = _CatalogCursor(None)
    cursor.execute = AsyncMock(side_effect=PermissionError("ORA-00942"))
    conn = _CatalogConn(cursor)
    with caplog.at_level("WARNING"):
        await checker(conn, 1024)  # no raise
    # Exactly one WARNING with the stable reason code — no second legacy
    # "probe failed" line for the same outcome.
    assert _unreadable_reasons(caplog) == ["probe_error"]


@pytest.mark.parametrize(
    ("checker", "row", "reason"),
    [
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(*, FLOAT32))'},
            "flexible_dimension",
        ),
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VARCHAR2(40))'},
            "not_vector",
        ),
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("ID" NUMBER)'},
            "no_column",
        ),
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(7, FLOAT32), "EMBEDDING" VECTOR(9, FLOAT32))'},
            "ambiguous",
        ),
        (
            schema.check_db2_embedding_dim,
            {"TYPENAME": "INTEGER", "LENGTH": 4},
            "not_vector",
        ),
        (
            schema.check_db2_embedding_dim,
            {"TYPENAME": "VECTOR", "LENGTH": 1000000000},
            "out_of_range",
        ),
        (
            schema.check_db2_embedding_dim,
            {"TYPENAME": "VECTOR", "LENGTH": True},
            "out_of_range",
        ),
        (
            schema.check_db2_embedding_dim,
            {"TYPENAME": "VECTOR", "LENGTH": 1024.9},
            "out_of_range",
        ),
    ],
)
async def test_unreadable_width_outcomes_log_exactly_one_reason(checker, row, reason, caplog) -> None:
    """Every unreadable-width outcome logs exactly one WARNING with its code.

    The fail-open-with-warning policy stays (no raise), but a silently-skipped
    check left zero log lines on a live Oracle with CURRENT_SCHEMA=SYSTEM;
    each outcome now carries the stable code ``embedding_dim_unreadable:
    <reason>`` so the skip is visible.
    """
    conn = _CatalogConn(_CatalogCursor(row))
    with caplog.at_level("WARNING"):
        await checker(conn, 768)  # no raise: fail-open
    reasons = _unreadable_reasons(caplog)
    assert reasons == [reason], f"expected exactly one {reason} reason, got {reasons}"


@pytest.mark.parametrize("engine", ["Oracle", "Db2"])
async def test_mismatch_error_carries_structured_attributes(engine, caplog) -> None:
    """The mismatch error carries the structured fields as attributes.

    The documented contract (:class:`schema.EmbeddingDimMismatch`) is that
    ``configured_dim``, ``column_dim``, ``engine`` and the stable code
    ``'embedding_dim_mismatch'`` are real attributes on the instance — the
    code lives on ``.code``, not in the message. The message keeps ONE
    assertion on its stable human text: it names the live column width and
    ``MNEMOS_EMBEDDING_DIM`` (so an operator reading only the log line sees
    both widths and the variable that has to change).
    """
    checker = schema.check_oracle_embedding_dim if engine == "Oracle" else schema.check_db2_embedding_dim
    row = (
        {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(768, FLOAT32))'}
        if engine == "Oracle"
        else {"TYPENAME": "VECTOR", "LENGTH": 768}
    )
    conn = _CatalogConn(_CatalogCursor(row))
    with pytest.raises(schema.EmbeddingDimMismatch) as excinfo:
        await checker(conn, 1024)
    error = excinfo.value
    # The machine-readable form: the four documented attributes.
    assert error.code == "embedding_dim_mismatch"
    assert error.configured_dim == 1024
    assert error.column_dim == 768
    assert error.engine.lower() == engine.lower()
    # ONE assertion on the stable human text: the message names the live
    # column width and the configuration variable (never a DSN, password
    # or host).
    message = str(error)
    assert "768" in message
    assert "MNEMOS_EMBEDDING_DIM=1024" in message
    # The structured companion helper agrees with the instance attributes.
    attributes = schema.embedding_dimension_mismatch_attributes(1024, 768, engine=engine)
    assert attributes == {
        "configured_dim": 1024,
        "column_dim": 768,
        "engine": engine,
        "code": "embedding_dim_mismatch",
    }


def test_validate_embedding_width_accepts_only_exact_integers_in_range() -> None:
    """One shared validator: exact int only (type(x) is int), 1..16000."""
    from decimal import Decimal

    assert schema.validate_embedding_width(1, "Db2") == 1
    assert schema.validate_embedding_width(16000, "Db2") == 16000
    assert schema.validate_embedding_width(1024, "Oracle") == 1024
    # bool is an int subclass but never a width.
    assert schema.validate_embedding_width(True, "Db2") is None
    assert schema.validate_embedding_width(False, "Db2") is None
    # All non-int types are refused (float, Decimal, strings).
    assert schema.validate_embedding_width(1024.9, "Db2") is None
    assert schema.validate_embedding_width(0.5, "Db2") is None
    assert schema.validate_embedding_width(1024.0, "Db2") is None
    assert schema.validate_embedding_width(Decimal("1024"), "Db2") is None
    assert schema.validate_embedding_width(Decimal("1024.5"), "Db2") is None
    # Out of range.
    assert schema.validate_embedding_width(0, "Db2") is None
    assert schema.validate_embedding_width(-1, "Db2") is None
    assert schema.validate_embedding_width(16001, "Db2") is None
    assert schema.validate_embedding_width(1000000000, "Db2") is None
    # Non-numeric.
    assert schema.validate_embedding_width(None, "Db2") is None
    assert schema.validate_embedding_width("1024", "Db2") is None


def test_validate_embedding_width_logs_one_bounded_warning(caplog) -> None:
    """A refused width logs exactly one WARNING with the out_of_range code."""
    with caplog.at_level("WARNING"):
        assert schema.validate_embedding_width(1000000000, "Db2") is None
    reasons = _unreadable_reasons(caplog)
    assert reasons == ["out_of_range"]


def test_embedding_width_range_constant_is_stated_once() -> None:
    """The range constant and the reason table are documented once each.

    The reason-code set is the documented table (also printed in this
    module's docstring): every outcome a reader can label. ``unreadable``
    is a real code — a vector shape whose digit run is overlong or
    non-ASCII is refused there instead of crashing the reader.
    """
    assert schema.EMBEDDING_WIDTH_MIN == 1
    assert schema.EMBEDDING_WIDTH_MAX == 16000
    assert set(schema.EMBEDDING_DIM_UNREADABLE_REASONS) == {
        "no_table",
        "no_column",
        "not_vector",
        "flexible_dimension",
        "ambiguous",
        "out_of_range",
        "probe_error",
        "unreadable",
    }


@pytest.mark.parametrize(
    ("checker", "row"),
    [
        (
            schema.check_oracle_embedding_dim,
            {"ddl": 'CREATE TABLE "MEMORIES" ("EMBEDDING" VECTOR(768, FLOAT32))'},
        ),
        (schema.check_db2_embedding_dim, {"TYPENAME": "VECTOR", "LENGTH": 768}),
    ],
)
async def test_oracle_and_db2_accept_a_mapping_row(checker, row) -> None:
    """The drivers can hand back a dict-like row; the width must still be read."""
    conn = _CatalogConn(_CatalogCursor(row))
    with pytest.raises(RuntimeError, match="768"):
        await checker(conn, 1024)


# ─── the shared mismatch wording ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("configured", "column", "warns"),
    [
        (1024, "VECTOR(1024)", False),
        (1024, "vector(1024)", False),
        (1024, "VECTOR(768)", True),
        (1024, "float[768]", True),
        (1024, 768, True),
        (1024, 1024, False),
        (1024, None, False),
        (1024, "unparsable", False),
        (None, "VECTOR(768)", True),
    ],
)
@pytest.mark.filterwarnings("ignore::pytest.PytestWarning")
def test_embedding_dimension_mismatch_table(configured, column, warns: bool) -> None:
    """Table-driven: one message shape for every backend's column reading."""
    message = schema.embedding_dimension_mismatch(configured, column)
    assert (message is not None) is warns


# ─── MariaDB/MySQL DDL placeholder (robustness of the render step) ───────────
#
# Regression: ``_init_ddls`` injects the configured width through the single
# literal placeholder ``{vector_column}``. A typo'd or duplicated placeholder
# silently produced a malformed CREATE TABLE. Assert the contract directly:
# exactly one DDL entry carries the placeholder, and no rendered statement
# keeps a ``{...}`` token.


@pytest.mark.filterwarnings("ignore:.*is marked with '\\@pytest.mark.asyncio'.*:pytest.PytestWarning")
def test_mariadb_ddl_placeholder_renders():
    holders = [ddl for ddl in mariadb._INIT_DDLS if "{vector_column}" in ddl]
    assert len(holders) == 1, f"expected exactly one DDL carrying {{vector_column}}, got {len(holders)}"
    assert holders[0] is mariadb._DDL_MEMORY_EMBEDDINGS

    rendered = mariadb._init_ddls(1024)
    assert len(rendered) == len(mariadb._INIT_DDLS)
    for stmt in rendered:
        assert "{vector_column}" not in stmt
        assert "{" not in stmt, f"unrendered template token left in DDL: {stmt[:200]!r}"
    embeddings = next(s for s in rendered if "memory_embeddings" in s)
    assert "VECTOR(1024) NOT NULL" in embeddings
    assert "VECTOR INDEX (embedding)" in embeddings


@pytest.mark.filterwarnings("ignore:.*is marked with '\\@pytest.mark.asyncio'.*:pytest.PytestWarning")
def test_mariadb_ddl_placeholder_renders_mysql_too():
    holders = [ddl for ddl in mysql._INIT_DDLS if "{vector_column}" in ddl]
    assert len(holders) == 1, f"expected exactly one DDL carrying {{vector_column}}, got {len(holders)}"
    # MySQL keeps the vector column inline on ``memories`` (MariaDB moved it to
    # ``memory_embeddings``), so anchor on that table and on the rendered width
    # rather than on MariaDB's table name.
    assert holders[0] is mysql._DDL_MEMORIES
    rendered = mysql._init_ddls(768)
    assert len(rendered) == len(mysql._INIT_DDLS)
    for stmt in rendered:
        assert "{" not in stmt, f"unrendered template token left in DDL: {stmt[:200]!r}"
    memories = next(s for s in rendered if "CREATE TABLE IF NOT EXISTS memories" in s)
    assert "VECTOR(768)" in memories
    assert "embedding_dim" not in memories


@pytest.fixture(autouse=True)
def _no_history_backfill(monkeypatch):
    """These tests drive ``open()`` with fake connections; the backfill has live tests."""
    from unittest.mock import AsyncMock

    monkeypatch.setattr("mnemos.persistence.version_snapshot.backfill_initial_versions", AsyncMock())
