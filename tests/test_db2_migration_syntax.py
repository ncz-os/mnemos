"""Db2-native migration DDL syntax probes.

Driver-free, DB-free regex assertions that verify
``mnemos/db_migrations/migrations_db2/0001_core_schema.sql`` has been rewritten to use
Db2-native types with zero Oracle-compatibility-alias tokens remaining.

The port is described in ``docs/native-db2-port-plan.md`` §2.3 and
executed in PR #10. This test file is the guardrail: it catches any
regression that reintroduces Oracle-compat tokens into the native
migration path.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from scripts.db2_apply_migration import _split_statements
from mnemos.persistence.schema import split_db2_statements

_REPO_ROOT = Path(__file__).resolve().parent.parent
_FIXTURE = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0001_core_schema.sql"
_BACKFILL_FIXTURES = (
    ("0002_graeae.sql", 10),
    ("0010_hive_mind.sql", 1),
    ("0011_hive_mind_extended_columns.sql", 1),
    ("0012_pantheon_routing_audit.sql", 5),
    ("0041_knemon_tier_assignments.sql", 3),
    ("0042_knemon_baseline_tables.sql", 7),
)


def _read() -> str:
    return _FIXTURE.read_text()


def test_publication_scope_uses_utc_for_triggers_and_withdrawals() -> None:
    sql = (_FIXTURE.parent / "0105_federation_publication_scope.sql").read_text()
    assert sql.count("CURRENT_TIMESTAMP - CURRENT_TIMEZONE") == 4
    assert "SELECT p.memory_id, CURRENT_TIMESTAMP - CURRENT_TIMEZONE," in sql


def test_no_varchar2_tokens() -> None:
    """No ``VARCHAR2`` should survive the rewrite — only ``VARCHAR``."""
    sql = _read()
    assert "VARCHAR2" not in sql, "VARCHAR2 found in native migration"


def test_no_number_tokens() -> None:
    """No ``NUMBER`` (Oracle generic numeric) should survive.

    Only Db2-native type names — DECIMAL, BIGINT, INTEGER, SMALLINT — are
    expected.
    """
    sql = _read()
    # Match NUMBER as a free-standing word (not part of another word)
    matches = [m for m in re.finditer(r"\bNUMBER\b", sql) if not sql[m.start() - 1 : m.end()].startswith(".")]
    assert not matches, f"NUMBER found in native migration at positions: {[m.start() for m in matches]}"


def test_no_nvl_function_tokens() -> None:
    """No ``NVL(`` (Oracle coalesce alias) should remain — only ``COALESCE``."""
    sql = _read()
    assert "NVL(" not in sql, "NVL( found in native migration"


def test_no_sysdate_tokens() -> None:
    """No ``SYSDATE`` should remain — only ``CURRENT DATE`` or ``CURRENT TIMESTAMP``."""
    sql = _read()
    assert "SYSDATE" not in sql, "SYSDATE found in native migration"


def test_no_systimestamp_tokens() -> None:
    """No ``SYSTIMESTAMP`` should remain — only ``CURRENT TIMESTAMP``."""
    sql = _read()
    assert "SYSTIMESTAMP" not in sql, "SYSTIMESTAMP found in native migration"


def test_no_from_dual_tokens() -> None:
    """No ``FROM DUAL`` should remain — only ``FROM SYSIBM.SYSDUMMY1``."""
    sql = _read()
    assert "FROM DUAL" not in sql, "FROM DUAL found in native migration"


def test_header_mentions_db2_native_no_ora_compat() -> None:
    """Header comment must declare native Db2, no ORA-compat required."""
    sql = _read()
    lines = sql.splitlines()[:20]
    header = "\n".join(lines)
    header_lower = header.lower()
    assert "native db2" in header_lower, "Header must mention 'native Db2'"
    assert "no ora-compat" in header_lower, "Header must mention 'no ORA-compat'"


@pytest.mark.parametrize(("basename", "expected_count"), _BACKFILL_FIXTURES)
def test_backfill_migrations_parse_with_db2_runner_splitter(basename: str, expected_count: int) -> None:
    """The Db2 runner splits on @, so backfill migrations must use @ terminators."""
    path = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / basename
    sql = path.read_text()
    percent_terminated = [
        (line_no, line)
        for line_no, line in enumerate(sql.splitlines(), 1)
        if line.strip() == "%" or line.rstrip().endswith("%")
    ]

    assert "--#SET TERMINATOR %" not in sql
    assert not percent_terminated
    statements = _split_statements(sql)
    assert len(statements) == expected_count
    assert all(not stmt.rstrip().endswith("@") for stmt in statements)


_DB2_MIGRATIONS = sorted((_REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2").glob("*.sql"))


def _db2_executable_sql(path: Path) -> str:
    """The migration without its ``--`` comment lines."""
    return "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("--"))


@pytest.mark.parametrize("path", _DB2_MIGRATIONS, ids=lambda p: p.name)
def test_db2_migrations_do_not_use_create_index_if_not_exists(path: Path) -> None:
    """Db2 rejects ``CREATE INDEX IF NOT EXISTS`` (SQL0104N).

    A replayed plain ``CREATE INDEX`` reports SQLSTATE 42710, which the
    runner already treats as done.
    """
    assert not re.search(r"CREATE\s+(UNIQUE\s+)?INDEX\s+IF\s+NOT\s+EXISTS", _db2_executable_sql(path), re.IGNORECASE)


@pytest.mark.parametrize("path", _DB2_MIGRATIONS, ids=lambda p: p.name)
def test_db2_inline_primary_key_columns_are_not_null(path: Path) -> None:
    """Db2 refuses a primary key on a nullable column (SQL0542N)."""
    for line in _db2_executable_sql(path).splitlines():
        if re.search(r"^\s*\w+\s+\w.*\bPRIMARY\s+KEY\b", line, re.IGNORECASE) and not re.match(
            r"\s*(CONSTRAINT|PRIMARY)\b", line, re.IGNORECASE
        ):
            assert re.search(r"\bNOT\s+NULL\b|\bAS\s+IDENTITY\b", line, re.IGNORECASE), line.strip()


def test_schedule_store_migration_creates_tables_and_indexes() -> None:
    path = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0093_pinakes_schedule_store.sql"
    heads = [" ".join(stmt.split()[:3]).upper() for stmt in split_db2_statements(_db2_executable_sql(path))]
    assert heads.count("CREATE TABLE IF") == 4
    assert heads.count("CREATE INDEX IX_PINAKES_SCHEDULE_CLAIMS_EXPIRY") == 1
    assert heads.count("CREATE INDEX IX_PINAKES_SCHEDULE_AUDIT_RECORDED") == 1


def test_memory_versions_trigger_is_one_complete_statement() -> None:
    path = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0048_memory_versions_visibility.sql"
    statements = split_db2_statements(path.read_text())

    assert len(statements) == 3
    assert "ALTER TABLE memory_versions" in statements[0]
    assert "UPDATE memory_versions" not in statements[0]
    assert "CREATE INDEX idx_mv_group" in statements[1]
    trigger = statements[-1].upper()
    assert trigger.startswith("CREATE TRIGGER")
    assert "BEGIN ATOMIC" in trigger
    assert trigger.rstrip().endswith("END")


def test_model_registry_sync_log_is_provisioned_for_db2() -> None:
    path = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0049_model_registry_sync_log.sql"
    sql = path.read_text().upper()

    assert "CREATE TABLE MODEL_REGISTRY_SYNC_LOG" in sql
    for column in (
        "ID",
        "PROVIDER",
        "SYNCED_AT",
        "MODELS_FOUND",
        "MODELS_ADDED",
        "MODELS_UPDATED",
        "MODELS_DEPRECATED",
        "ERROR",
    ):
        assert column in sql


# ────────────────────────────────────────────────────────────────────────────
# 0083_webhook_repository.sql — the Db2 webhook delivery-lifecycle migration.
# These are driver-free, DB-free structural probes: they pin the migration's
# shape (terminator, idempotency guards, column set, duplicate-repair form) so
# a regression that reintroduces a syntax error, a non-idempotent statement, or
# an over-broad duplicate update is caught without a live Db2.
# ────────────────────────────────────────────────────────────────────────────

_WEBHOOK_0083 = _REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0083_webhook_repository.sql"

#: The lease-aware delivery-lifecycle columns 0083 must add to
#: ``webhook_deliveries`` (mirrors Oracle 0066 / MySQL 0040).
_WEBHOOK_0083_REQUIRED_COLUMNS = (
    "payload_hash",
    "attempt_num",
    "status",
    "response_status",
    "response_body",
    "error",
    "scheduled_at",
    "delivered_at",
    "lease_token",
    "lease_expires_at",
    "writer_revision",
    "status_updated_at",
    "superseded",
)


def _webhook_0083_executable_sql() -> str:
    """0083 with ``--`` comment lines removed.

    The migration's header carries a dialect-notes block that legitimately
    names Oracle tokens (VARCHAR2, NVL, SYSDATE) and RAWTOHEX to document
    what was deliberately NOT used. Those mentions are comments, not
    executable SQL, so the structural probes below run against the
    comment-stripped text.
    """
    lines = _WEBHOOK_0083.read_text().splitlines()
    return "\n".join(line for line in lines if not line.strip().startswith("--"))


def test_webhook_0083_uses_at_terminator_and_is_db2_native() -> None:
    """0083 declares the Db2 CLP ``@`` terminator and carries no Oracle tokens
    in its executable SQL."""
    sql = _WEBHOOK_0083.read_text()
    assert "--#SET TERMINATOR @" in sql
    executable = _webhook_0083_executable_sql()
    assert "VARCHAR2" not in executable
    assert "NVL(" not in executable
    assert "SYSDATE" not in executable
    assert "FROM DUAL" not in executable


def test_webhook_0083_parses_with_db2_runner_splitter() -> None:
    """0083 splits into executable statements with the production splitter, and
    every statement is ``@``-terminated (no bare ``%`` terminators, no stray
    trailing ``@`` inside a statement body)."""
    sql = _WEBHOOK_0083.read_text()
    statements = split_db2_statements(sql)

    assert statements, "0083 produced no statements"
    # No statement may end with a bare '@' once split (the terminator is consumed).
    assert all(not stmt.rstrip().endswith("@") for stmt in statements)
    # The backfill / duplicate-repair statements are plain SQL, not '@'-terminated
    # mid-statement; every statement must be executable (no comment-only fragments).
    for stmt in statements:
        assert any(line.strip() and not line.lstrip().startswith("--") for line in stmt.splitlines())


def test_webhook_0083_adds_required_delivery_columns_idempotently() -> None:
    """Every lease-aware column is added behind a 42710-guarded
    ``ALTER TABLE ... ADD COLUMN`` so a replay is a no-op."""
    sql = _webhook_0083_executable_sql().upper()

    for column in _WEBHOOK_0083_REQUIRED_COLUMNS:
        assert f"ADD COLUMN {column.upper()}" in sql, f"0083 does not add {column}"

    # Each guarded DDL block swallows SQLSTATE 42710 (object already exists).
    assert sql.count("DECLARE CONTINUE HANDLER FOR SQLSTATE '42710'") >= len(_WEBHOOK_0083_REQUIRED_COLUMNS)


def test_webhook_0083_backfill_is_coalesce_idempotent() -> None:
    """The legacy backfill only fills columns that are still NULL: every SET is
    a COALESCE(existing, fallback) and the WHERE targets exactly the rows with a
    NULL new column, so a replay cannot overwrite live state."""
    sql = _webhook_0083_executable_sql()
    collapsed = " ".join(sql.split())

    # The backfill UPDATE must be COALESCE-driven and NULL-gated.
    assert "UPDATE webhook_deliveries" in collapsed
    assert "payload_hash = COALESCE(" in collapsed
    assert "WHERE payload_hash IS NULL" in collapsed
    # The backfill must NOT use RAWTOHEX in executable SQL (payload is a
    # character CLOB, not BLOB); it digests via a SHA-256 HASH so the value
    # fits payload_hash VARCHAR(64).
    assert "RAWTOHEX" not in collapsed
    assert "LOWER(HEX(HASH(" in collapsed


def test_webhook_0083_duplicate_repair_keeps_one_row_per_partition() -> None:
    """The duplicate repair is a MERGE ranked by ROW_NUMBER() that terminalizes
    only the redundant members (duplicate_rank > 1), never the whole group."""
    sql = _webhook_0083_executable_sql().upper()

    assert "MERGE INTO WEBHOOK_DELIVERIES" in sql
    assert "ROW_NUMBER() OVER" in sql
    assert "DUPLICATE_RANK > 1" in sql


def test_webhook_0083_installs_chain_uniqueness_and_repository_indexes() -> None:
    """0083 installs the claim/due/repair indexes and the two functional unique
    indexes that fence the live chain and the succeeded chain."""
    sql = _webhook_0083_executable_sql().upper()

    for index in (
        "idx_webhook_deliveries_pending",
        "idx_webhook_deliveries_lease_expires_at",
        "idx_webhook_deliveries_subscription",
        "uq_webhook_deliveries_live_chain_attempt",
        "uq_webhook_deliveries_succeeded_chain",
    ):
        assert index.upper() in sql, f"0083 does not create {index}"
    # The subscription index orders by the real created_at column (the
    # repository's list_deliveries orders by d.created_at), not a legacy name.
    assert "CREATED_AT DESC" in sql


def test_0083_payload_hash_backfill_is_a_sha256_digest() -> None:
    """The legacy backfill must fit payload_hash VARCHAR(64): a SHA-256 hex digest, not a hex dump."""
    from pathlib import Path

    sql = (
        Path(__file__).resolve().parents[1]
        / "mnemos"
        / "db_migrations"
        / "migrations_db2"
        / "0083_webhook_repository.sql"
    ).read_text()
    assert "LOWER(HEX(HASH(" in sql
    assert "HEX(SUBSTR(" not in sql
