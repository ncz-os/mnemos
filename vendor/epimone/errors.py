"""Classify driver exceptions without importing drivers or changing transaction state."""

from __future__ import annotations

import re
import sqlite3
from enum import Enum


class ErrorKind(Enum):
    DUPLICATE = "duplicate"
    INTEGRITY = "integrity"
    RETRYABLE = "retryable"
    OTHER = "other"


def _sqlstate(state: str) -> ErrorKind:
    if state == "23505":
        return ErrorKind.DUPLICATE
    if state.startswith("23"):
        return ErrorKind.INTEGRITY
    if state in {"40001", "40P01", "55P03", "57033"}:
        return ErrorKind.RETRYABLE
    return ErrorKind.OTHER


def _sqlite(code: int) -> ErrorKind:
    if code in {
        sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY,
        sqlite3.SQLITE_CONSTRAINT_ROWID,
        sqlite3.SQLITE_CONSTRAINT_UNIQUE,
    }:
        return ErrorKind.DUPLICATE
    # The low byte of an extended result code is its primary result code.
    primary = code & 0xFF
    if primary == sqlite3.SQLITE_CONSTRAINT:
        return ErrorKind.INTEGRITY
    if primary in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
        return ErrorKind.RETRYABLE
    return ErrorKind.OTHER


def _oracle(code: int) -> ErrorKind:
    if code == 1:
        return ErrorKind.DUPLICATE
    if code in {1400, 1407, 1438, 2290, 2291, 2292, 21525, 40479}:
        return ErrorKind.INTEGRITY
    if code in {54, 60, 8177, 30006}:
        return ErrorKind.RETRYABLE
    return ErrorKind.OTHER


def _mysql(errno: int) -> ErrorKind:
    if errno in {1022, 1062, 1169, 1586}:
        return ErrorKind.DUPLICATE
    if errno in {1048, 1216, 1217, 1451, 1452, 3819, 4025}:
        return ErrorKind.INTEGRITY
    if errno in {1205, 1213}:
        return ErrorKind.RETRYABLE
    return ErrorKind.OTHER


def _diagnostic_kind(exc: BaseException) -> ErrorKind | None:
    """Return None when there is no native diagnostic, OTHER for an unknown code."""
    code = getattr(exc, "sqlite_errorcode", None)
    if isinstance(code, int):
        return _sqlite(code)
    first = exc.args[0] if exc.args else None
    code = getattr(first, "code", None)
    if isinstance(code, int):
        return _oracle(code)

    # PyMySQL/aiomysql put the vendor error number first. Some wrappers
    # expose errno and the less-specific SQLSTATE 23000 simultaneously.
    errno = first if isinstance(first, int) else getattr(first, "errno", None)
    if errno is None:
        errno = getattr(exc, "errno", None)
    if isinstance(errno, int):
        kind = _mysql(errno)
        if kind is not ErrorKind.OTHER:
            return kind
    state = getattr(exc, "sqlstate", None) or getattr(exc, "pgcode", None)
    if isinstance(state, str):
        return _sqlstate(state)
    if isinstance(errno, int):
        return ErrorKind.OTHER

    # ibm_db_dbi often exposes only a CLI diagnostic string. Match its
    # diagnostic fields, not arbitrary numbers embedded in a query or value.
    msg = str(exc).strip()
    if msg.startswith(("[IBM]", "ibm_db_dbi::", "SQLSTATE=", "SQLCODE=", "SQL0803N")):
        if match := re.search(r"\bSQLSTATE=([0-9A-Z]{5})(?:\s+SQLCODE=-?\d+)?$", msg):
            return _sqlstate(match[1])
        if re.search(r"\bSQLCODE=-803$", msg) or re.match(
            r"(?:ibm_db_dbi::\w+:\s*)?(?:Statement Execute Failed:\s*)?"
            r"(?:\[[^\]]+\]\s*)*SQL0803N\b",
            msg,
        ):
            return ErrorKind.DUPLICATE
        return ErrorKind.OTHER
    if match := re.match(r"(?:(?:DPI|DPY)-\d+:\s*)?ORA-(\d{5})\b", msg, re.IGNORECASE):
        return _oracle(int(match[1]))
    return None


def classify_error(exc: BaseException) -> ErrorKind:
    """Classify native diagnostics first, then consult the driver's exception class.

    RETRYABLE covers known contention and serialization failures. The caller
    owns the rollback, retry budget and idempotence decision.
    """
    kind = _diagnostic_kind(exc)
    if kind is not None and kind is not ErrorKind.OTHER:
        return kind
    classes = {cls.__name__ for cls in type(exc).__mro__}
    if classes & {"UniqueViolation", "UniqueViolationError", "DuplicateKeyError"}:
        return ErrorKind.DUPLICATE
    if classes & {"IntegrityError", "IntegrityConstraintViolationError"}:
        if kind is None and re.search(
            r"\b(unique constraint|duplicate (entry|key)|primary key constraint)\b",
            str(exc),
            re.IGNORECASE,
        ):
            return ErrorKind.DUPLICATE
        return ErrorKind.INTEGRITY
    return ErrorKind.OTHER


def is_duplicate_error(exc: BaseException) -> bool:
    return classify_error(exc) is ErrorKind.DUPLICATE


def is_integrity_error(exc: BaseException) -> bool:
    return classify_error(exc) in {ErrorKind.DUPLICATE, ErrorKind.INTEGRITY}


def is_retryable_error(exc: BaseException) -> bool:
    return classify_error(exc) is ErrorKind.RETRYABLE
