"""The schema splitters are epimone's: every shipped migration splits to the same statements."""

from __future__ import annotations

from pathlib import Path

from epimone.migrate import split_migration_sql
from mnemos.persistence import schema

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = sorted((ROOT / "mnemos" / "db_migrations").rglob("*.sql"))


def test_the_shipped_migrations_are_found():
    assert len(MIGRATIONS) > 50


def test_every_migration_splits_identically_on_each_backend():
    for path in MIGRATIONS:
        sql = path.read_text()
        assert schema.split_postgres_statements(sql) == split_migration_sql(sql, backend="postgres"), path
        assert schema.split_oracle_statements(sql) == split_migration_sql(sql, backend="oracle"), path
        assert schema.split_db2_statements(sql) == split_migration_sql(sql, backend="db2"), path


def test_a_dollar_quoted_body_and_a_comment_with_a_semicolon_stay_whole():
    sql = "-- note; not a break\nCREATE TABLE a (x int);\nDO $$ BEGIN PERFORM 1; END $$;\n"
    statements = schema.split_postgres_statements(sql)
    assert len(statements) == 2
    assert statements[1].startswith("DO $$") and statements[1].endswith("$$")
