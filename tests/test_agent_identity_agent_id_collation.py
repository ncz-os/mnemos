"""Code-point ordering for ``agent_identities.agent_id`` on PostgreSQL.

The contract pins code-point order as the reference order for the agent-id
page and its keyset cursor. Every engine except PostgreSQL compared bytewise
by default, so the PostgreSQL arm was excluded from
``test_agent_id_order_is_code_point_order``.

Migration ``0090_agent_identity_agent_id_collation.sql`` pins the column to
``COLLATE "C"``. These tests are driver-free and server-free: they pin the
migration's shape (the collation, the catalog-guarded idempotence, the parity
basename the repository's gate requires) and prove the statement splitter
hands the whole DO block to the driver as one unit. The live proof is the
re-enabled PostgreSQL arm of the ordering contract, which runs whenever
``MNEMOS_TEST_POSTGRES_DSN`` is set.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from mnemos.persistence.schema import (
    postgres_migration_paths,
    split_db2_statements,
    split_oracle_statements,
    split_postgres_statements,
)

_REPO_ROOT = Path(__file__).resolve().parent.parent
_MIGRATIONS = _REPO_ROOT / "mnemos" / "db_migrations"
_NAME = "0090_agent_identity_agent_id_collation.sql"
_NUMBER = 90

_POSTGRES = _MIGRATIONS / "migrations" / _NAME
_ORACLE = _MIGRATIONS / "migrations_oracle" / _NAME
_DB2 = _MIGRATIONS / "migrations_db2" / _NAME


def _executable(statements: list[str]) -> list[str]:
    return [statement for statement in statements if statement.strip()]


def _first_word(statement: str) -> str:
    """First keyword of a statement, ignoring leading ``--`` comment lines."""
    lines = [line for line in statement.splitlines() if line.strip() and not line.lstrip().startswith("--")]
    return lines[0].split(None, 1)[0].upper()


class TestPostgresMigrationShape:
    def test_the_column_is_pinned_to_the_c_collation(self):
        sql = _POSTGRES.read_text(encoding="utf-8")
        assert 'ALTER TABLE agent_identities ALTER COLUMN agent_id TYPE TEXT COLLATE "C"' in sql

    def test_the_alter_is_guarded_by_a_catalog_probe(self):
        """Idempotence must come from the probe, never from error tolerance."""
        sql = _POSTGRES.read_text(encoding="utf-8")
        assert "pg_attribute" in sql and "pg_collation" in sql
        assert "IS DISTINCT FROM 'C'" in sql
        # The ALTER sits inside the guarded block: exactly one occurrence, and
        # it is after the guard's opening DO.
        assert sql.count("ALTER TABLE agent_identities") == 1
        assert sql.index("DO $$") < sql.index("ALTER TABLE agent_identities")

    def test_the_whole_block_reaches_the_driver_as_one_statement(self):
        """A dollar-quoted body must not be split at its internal semicolons."""
        sql = _POSTGRES.read_text(encoding="utf-8")
        statements = _executable(split_postgres_statements(sql))
        heads = [_first_word(statement) for statement in statements]
        assert heads == ["BEGIN", "DO", "COMMIT"]
        do_block = statements[1]
        assert do_block.startswith("DO $$") and do_block.rstrip().endswith("$$")


class TestParityBasename:
    def test_oracle_and_db2_carry_the_same_basename_and_no_statement(self):
        """The migration-parity gate needs the basename; those engines need no change."""
        for path, splitter in ((_ORACLE, split_oracle_statements), (_DB2, split_db2_statements)):
            assert path.exists(), path
            sql = path.read_text(encoding="utf-8")
            assert _executable(splitter(sql)) == [], path
            assert "no change" in sql.lower(), path

    def test_each_engine_directory_draws_the_number_once(self):
        for backend in ("migrations", "migrations_oracle", "migrations_db2"):
            names = sorted(path.name for path in (_MIGRATIONS / backend).glob(f"{_NUMBER:04d}_*.sql"))
            assert names == [_NAME], f"{backend}: {names}"

    def test_the_postgres_number_follows_the_agent_identity_table(self):
        """0090 sits after 0084 (the table) and is not a number master already holds."""
        numbered = [path.name for path in (_MIGRATIONS / "migrations").glob("*.sql")]
        numbers = [int(name[:4]) for name in numbered if re.fullmatch(r"\d{4}_.*\.sql", name)]
        assert _NUMBER in numbers
        assert _NUMBER > 84


class TestWiring:
    def test_the_runtime_applies_it_after_the_table_exists(self):
        paths = postgres_migration_paths()
        names = [path.name for path in paths]
        assert _NAME in names
        assert names.index(_NAME) > names.index("0084_agent_identities.sql")

    def test_the_installer_upgrade_list_applies_it_after_the_table_exists(self):
        source = (_REPO_ROOT / "mnemos" / "db_migrations" / "postgres_manifest.txt").read_text(encoding="utf-8")
        assert source.index("0084_agent_identities.sql") < source.index(_NAME)


class TestOrderingContract:
    def test_the_postgres_arm_is_no_longer_excluded(self):
        """The un-skip is the point of the change: guard against a silent return."""
        source = (_REPO_ROOT / "tests" / "persistence" / "test_agent_identity_contract.py").read_text(encoding="utf-8")
        assert "PostgreSQL orders agent_id by the database collation" not in source

    def test_the_live_arm_applies_the_collation_migration(self):
        source = (_REPO_ROOT / "tests" / "persistence" / "agent_identity_sql_arms.py").read_text(encoding="utf-8")
        assert _NAME in source

    @pytest.mark.parametrize(
        "agent_id",
        ["agent-1a", "agent.1a", "agent01a", "agent_1a", "agentx1a"],
    )
    def test_the_reference_order_is_code_point_order(self, agent_id):
        """The five ids differ only in the character after ``agent``."""
        order = ["agent-1a", "agent.1a", "agent01a", "agent_1a", "agentx1a"]
        assert order == sorted(order, key=lambda value: value.encode("utf-8"))
        assert agent_id in order
