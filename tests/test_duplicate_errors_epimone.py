"""Duplicate-key detection through the shared predicate: structured driver errors and the pinned text forms."""

from __future__ import annotations

import sqlite3

from mnemos.persistence import mysql, oracle, oracle_webhooks, pinakes_review
from mnemos.persistence.duplicate_errors import (
    is_mysql_unique_violation,
    is_oracle_db2_unique_violation,
)


class UniqueViolationError(Exception):
    """Name matches asyncpg's class; classified by class name without importing the driver."""


def test_every_oracle_style_backend_shares_one_predicate():
    assert oracle._is_unique_violation is is_oracle_db2_unique_violation
    assert oracle_webhooks._is_unique_violation is is_oracle_db2_unique_violation
    assert pinakes_review._is_unique_violation is is_oracle_db2_unique_violation


def test_mysql_uses_its_own_predicate():
    assert mysql._is_unique_violation is is_mysql_unique_violation


def test_sqlite_unique_error_is_detected_structurally():
    conn = sqlite3.connect(":memory:")
    conn.execute("create table t (id integer primary key)")
    conn.execute("insert into t values (1)")
    try:
        conn.execute("insert into t values (1)")
    except sqlite3.IntegrityError as exc:
        assert is_oracle_db2_unique_violation(exc) is True


def test_postgres_unique_class_is_detected():
    assert is_oracle_db2_unique_violation(UniqueViolationError("x")) is True


def test_mysql_errno_one_is_detected_as_first_argument():
    assert is_mysql_unique_violation(Exception(1062, "Duplicate entry 'a' for key 'PRIMARY'")) is True


def test_mysql_text_form_is_detected():
    assert is_mysql_unique_violation(Exception("Duplicate entry 'a' for key 'PRIMARY'")) is True


def test_mysql_digits_inside_a_value_are_not_a_duplicate():
    assert is_mysql_unique_violation(Exception("Data too long for column 'note' at row 1062")) is False
    assert is_mysql_unique_violation(Exception("table t1062 does not exist")) is False


def test_mysql_foreign_key_error_is_not_a_duplicate():
    assert is_mysql_unique_violation(Exception(1452, "Cannot add or update a child row")) is False


def test_mysql_other_duplicate_key_errnos_are_detected():
    for errno in (1022, 1169, 1586):
        assert is_mysql_unique_violation(Exception(errno, "duplicate")) is True
