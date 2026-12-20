"""Schema delivery for the PINAKES review tables, per backend.

A backend that advertises the ``pinakes_review`` capability must actually
create both tables a database will use, and it must do so through a path a
database that already exists will run:

* an engine with a numbered migration directory gets a numbered migration
  that creates ``pinakes_review`` *and* ``pinakes_review_rejections``;
* an engine that builds its schema from a startup DDL batch gets that batch;
* SQLite gets the standalone migration that upgraded databases run.

Editing an existing ``0001_core_schema.sql`` does not count: a database that
already applied ``0001`` never re-applies it, so the tables would never
appear on an upgraded node. These tests read the shipped files, so they fail
if a backend is added to the capability set without a delivery path.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
MIGRATIONS_ROOT = REPO_ROOT / "mnemos" / "db_migrations"

REVIEW_TABLE = "pinakes_review"
REJECTIONS_TABLE = "pinakes_review_rejections"

#: Backend -> numbered migration directory. Only these engines ship numbered
#: migrations in the repository.
NUMBERED_DIRS = {
    "postgres": MIGRATIONS_ROOT / "migrations",
    "oracle": MIGRATIONS_ROOT / "migrations_oracle",
    "db2": MIGRATIONS_ROOT / "migrations_db2",
    "mariadb": MIGRATIONS_ROOT / "migrations_mariadb",
    "mysql": MIGRATIONS_ROOT / "migrations_mysql",
}

_CREATE_RE = re.compile(
    r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?[\"`\[]?(?P<name>[A-Za-z0-9_]+)",
    re.IGNORECASE,
)


def _created_tables(sql: str) -> set[str]:
    return {match.group("name").lower() for match in _CREATE_RE.finditer(sql)}


_COLUMN_RE = re.compile(
    r"^\s*(?P<name>[a-z_][a-z0-9_]*)\s+(?P<type>[A-Za-z]+)",
    re.MULTILINE,
)
_COLUMN_SKIP = {
    "primary",
    "constraint",
    "unique",
    "foreign",
    "check",
    "index",
    "key",
    "create",
    "references",
}


def _review_columns(path: Path) -> tuple[str, ...]:
    """Return the column names of the first ``pinakes_review`` definition."""
    sql = path.read_text(encoding="utf-8")
    start = sql.lower().find(f"create table if not exists {REVIEW_TABLE}")
    if start < 0:
        return ()
    body = sql[start : sql.find(");", start)]
    columns = []
    for match in _COLUMN_RE.finditer(body):
        if match.group("name").lower() in _COLUMN_SKIP:
            continue
        columns.append(match.group("name").lower())
    return tuple(columns)


_ALTER_ADD_RE = re.compile(
    r"ALTER\s+TABLE\s+[\"`\[]?(?P<table>[A-Za-z0-9_]+)[\"`\]]?\s+ADD\s+COLUMN\s+[\"`\[]?(?P<col>[A-Za-z0-9_]+)",
    re.IGNORECASE,
)


def _sqlite_alter_added_columns(table: str = REVIEW_TABLE) -> set[str]:
    """Return columns a SQLite migration adds to ``table`` with ``ALTER TABLE``.

    A column introduced after the table's original creation cannot be added to
    the historical ``CREATE`` (an already-migrated database never re-runs it),
    so it arrives as a separate additive-ALTER migration. The convergence check
    replays those ALTERs before comparing shapes.
    """
    added: set[str] = set()
    for path in (MIGRATIONS_ROOT / "migrations_sqlite").glob("*.sql"):
        for match in _ALTER_ADD_RE.finditer(path.read_text(encoding="utf-8")):
            if match.group("table").lower() == table:
                added.add(match.group("col").lower())
    return added


def _pinakes_migration(directory: Path) -> Path:
    """Return the single numbered migration that ships the review tables.

    Selected by the ``CREATE TABLE`` it contains, not by any mention of the
    table name: an additive column migration necessarily names the table it
    alters, and it is not a second source of the tables.
    """
    candidates = sorted(
        path for path in directory.glob("*.sql") if REVIEW_TABLE in _created_tables(path.read_text(encoding="utf-8"))
    )
    assert candidates, f"no migration in {directory.name} creates {REVIEW_TABLE}"
    assert len(candidates) == 1, (
        f"{directory.name} ships the review tables in more than one migration: " f"{[path.name for path in candidates]}"
    )
    return candidates[0]


@pytest.mark.parametrize("backend", sorted(NUMBERED_DIRS))
def test_numbered_migration_creates_both_review_tables(backend):
    """Each numbered-migration engine delivers both tables additively."""
    migration = _pinakes_migration(NUMBERED_DIRS[backend])
    sql = migration.read_text(encoding="utf-8")
    created = _created_tables(sql)

    assert REVIEW_TABLE in created, f"{migration.name} does not create {REVIEW_TABLE}"
    assert REJECTIONS_TABLE in created, f"{migration.name} does not create {REJECTIONS_TABLE}"

    lowered = sql.lower()
    # Additive and replay-safe: nothing is dropped and the creates are
    # guarded. Engines without IF NOT EXISTS guard by catalog lookup (Oracle
    # counts USER_TABLES) or by an object-exists handler (Db2 CONTINUE
    # HANDLER FOR SQLSTATE '42710').
    assert "drop table" not in lowered, f"{migration.name} drops a table"
    guarded = (
        "if not exists" in lowered
        or "user_tables" in lowered
        or "syscat.tables" in lowered
        or "continue handler" in lowered
    )
    assert guarded, f"{migration.name} is not replay-safe"


@pytest.mark.parametrize("backend", sorted(NUMBERED_DIRS))
def test_core_schema_does_not_carry_the_review_tables(backend):
    """The tables must arrive from a numbered migration, not from ``0001``.

    A database that already ran ``0001_core_schema.sql`` never re-applies it,
    so a table defined only there is missing on every upgraded node.
    """
    profiles = [path for path in NUMBERED_DIRS[backend].glob("0001*.sql")]
    if not profiles:
        pytest.skip(f"{NUMBERED_DIRS[backend].name} ships no 0001 core schema file")
    for profile in profiles:
        created = _created_tables(profile.read_text(encoding="utf-8"))
        assert REVIEW_TABLE not in created, f"{profile.name} defines {REVIEW_TABLE}"
        assert REJECTIONS_TABLE not in created, f"{profile.name} defines {REJECTIONS_TABLE}"


def test_mysql_startup_ddl_creates_both_review_tables():
    """The MySQL family builds its schema from a startup DDL batch."""
    source = (REPO_ROOT / "mnemos" / "persistence" / "mysql.py").read_text(encoding="utf-8")
    assert REVIEW_TABLE in _created_tables(source), "startup DDL does not create pinakes_review"
    assert REJECTIONS_TABLE in _created_tables(source), "startup DDL does not create pinakes_review_rejections"


def test_sqlite_standalone_migration_creates_both_review_tables():
    """SQLite upgrades run a standalone migration, not a numbered directory."""
    migration = MIGRATIONS_ROOT / "migrations_sqlite" / "migrations_v7_6_pinakes_review_sqlite.sql"
    assert migration.is_file(), f"missing {migration.name}"
    sql = migration.read_text(encoding="utf-8")
    created = _created_tables(sql)
    assert REVIEW_TABLE in created
    assert REJECTIONS_TABLE in created
    assert "if not exists" in sql.lower()


def test_sqlite_core_schema_mirrors_the_standalone_migration():
    """A fresh SQLite database gets the same shape as an upgraded one."""
    core = (MIGRATIONS_ROOT / "migrations_sqlite" / "migrations.sql").read_text(encoding="utf-8")
    created = _created_tables(core)
    assert REVIEW_TABLE in created
    assert REJECTIONS_TABLE in created


def test_sqlite_review_tables_come_from_the_sqlite_migration_manifest():
    """SQLite delivery is the manifest, not the installer's Postgres list.

    The manifest is the ordered list ``SqliteBackend._apply_migrations``
    replays on every open, so the standalone review migration is what an
    existing SQLite database runs. ``migrations.sql`` is one entry of that
    manifest and is replayed the same way, which is why it may carry the same
    ``IF NOT EXISTS`` definition as a fresh-install mirror.
    """
    from mnemos.persistence.sqlite import SQLITE_MIGRATION_FILES

    review_migrations = [name for name in SQLITE_MIGRATION_FILES if "pinakes_review" in name]
    assert review_migrations, "the SQLite migration manifest lists no review migration"

    for name in review_migrations:
        path = MIGRATIONS_ROOT / "migrations_sqlite" / name
        assert path.is_file(), f"{name} is in the manifest but not on disk"
        created = _created_tables(path.read_text(encoding="utf-8"))
        assert REVIEW_TABLE in created, f"{name} does not create {REVIEW_TABLE}"
        assert REJECTIONS_TABLE in created, f"{name} does not create {REJECTIONS_TABLE}"

    # Whichever manifest entries create the tables use the same column set once
    # the additive-ALTER migrations that follow them are applied, so a database
    # created by one and upgraded by another converges. The source trust column
    # is added by ``migrations_v7_8_pinakes_source_trust_sqlite.sql`` on an
    # upgraded database and carried inline by ``migrations.sql`` on a fresh one;
    # the two must therefore be compared after replaying the ALTERs, not on the
    # bare ``CREATE`` alone.
    altered = _sqlite_alter_added_columns()
    shapes = {
        name: tuple(sorted(set(_review_columns(MIGRATIONS_ROOT / "migrations_sqlite" / name)) | altered))
        for name in SQLITE_MIGRATION_FILES
        if REVIEW_TABLE in _created_tables((MIGRATIONS_ROOT / "migrations_sqlite" / name).read_text(encoding="utf-8"))
    }
    assert shapes, "no SQLite manifest entry creates the review tables"
    assert len(set(shapes.values())) == 1, f"SQLite review table shapes differ: {shapes}"


def test_exposed_repository_implies_advertised_capability():
    """Every backend that exposes the repository also ships the tables.

    The facade attribute alone is not the claim: the schema is what a
    database actually needs, so the two must be checked together.
    """
    db2 = (REPO_ROOT / "mnemos" / "persistence" / "db2.py").read_text(encoding="utf-8")
    assert (
        "_supports_pinakes_review_persistence = True" in db2
    ), "Db2 exposes pinakes_review but does not advertise the capability"

    for module in ("mysql.py", "mariadb.py"):
        source = (REPO_ROOT / "mnemos" / "persistence" / module).read_text(encoding="utf-8")
        assert (
            "PINAKES_REVIEW_CAPABILITY," in source
        ), f"{module} exposes pinakes_review but does not list the capability"


#: The source trust document the publish gate reads. Every engine's review
#: table must carry it, because the neutral adapter's column list names it on
#: every SELECT and INSERT: a backend without the column does not merely lose
#: metadata, its review reads fail.
TRUST_COLUMN = "source_metadata"


def _adapter_review_columns() -> tuple[str, ...]:
    """Return the column list the neutral adapter actually reads and writes."""
    from mnemos.persistence import pinakes_review

    return tuple(column.strip() for column in pinakes_review._REVIEW_COLUMNS.split(","))


def test_adapter_column_list_names_the_trust_column():
    assert TRUST_COLUMN in _adapter_review_columns()


@pytest.mark.parametrize("backend", sorted(NUMBERED_DIRS))
def test_numbered_migrations_deliver_the_trust_column(backend):
    """A numbered-migration engine gains the column on fresh and upgraded nodes.

    ``0075`` created ``pinakes_review`` without the column, and a database that
    already ran it never re-applies it, so the column has to arrive from a
    later additive migration -- a ``CREATE`` only decides the shape of a table
    a fresh database creates.
    """
    directory = NUMBERED_DIRS[backend]
    delivered = False
    for path in sorted(directory.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        if path.name == "0075_pinakes_review_lifecycle.sql":
            assert TRUST_COLUMN not in sql, f"{path.name} predates {TRUST_COLUMN}; add a later migration"
            continue
        if TRUST_COLUMN in sql:
            delivered = True
    assert delivered, f"{directory.name} ships no migration that adds {TRUST_COLUMN}"


def test_mysql_startup_ddl_carries_the_trust_column():
    """A fresh MySQL-family database is created with the column."""
    source = (REPO_ROOT / "mnemos" / "persistence" / "mysql.py").read_text(encoding="utf-8")
    start = source.find("CREATE TABLE IF NOT EXISTS pinakes_review")
    assert start >= 0
    body = source[start : source.find(") DEFAULT CHARSET", start)]
    assert TRUST_COLUMN in body


@pytest.mark.parametrize("backend", ["mysql", "mariadb"])
def test_mysql_family_open_backfills_the_trust_column(backend):
    """An upgraded MySQL-family node gains the column at open.

    ``CREATE TABLE IF NOT EXISTS`` cannot add a column to a table that already
    exists, so the startup ensure is what upgraded nodes actually rely on.
    """
    source = (REPO_ROOT / "mnemos" / "persistence" / f"{backend}.py").read_text(encoding="utf-8")
    windows = []
    start = source.find('"pinakes_review",')
    while start >= 0:
        windows.append(source[start : start + 400])
        start = source.find('"pinakes_review",', start + 1)
    assert windows, f"{backend}.open does not ensure the review table columns"
    assert any(TRUST_COLUMN in window for window in windows), f"{backend}.open does not add {TRUST_COLUMN}"


def test_sqlite_startup_backfills_the_trust_column():
    """An existing SQLite database is repaired at open if the column is absent."""
    source = (REPO_ROOT / "mnemos" / "persistence" / "sqlite.py").read_text(encoding="utf-8")
    assert '_ensure_columns(conn, "pinakes_review", {"source_metadata": "source_metadata TEXT"})' in source
