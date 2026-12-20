"""One duplicate-key predicate for the SQL backends, built on the vendored epimone classifier.

epimone classifies by the driver's native diagnostic (SQLite extended code, Oracle error number,
MySQL errno, SQLSTATE, Db2 CLI fields) and then by exception class. The Oracle and Db2 backends
also keep their historical message-substring forms, because their callers have always swallowed
duplicate-key races on those and the characterisation tests pin them. MySQL keeps only the
"Duplicate entry" text form: a bare "1062" anywhere in a message is no longer enough, since a
value or identifier containing those digits is not a duplicate-key error.
"""

from __future__ import annotations

from mnemos.persistence import _epimone_path  # noqa: F401

from epimone.errors import is_duplicate_error  # noqa: E402


def is_oracle_db2_unique_violation(exc: BaseException) -> bool:
    """True for Oracle ORA-00001 and the Db2 unique-key forms (SQLSTATE 23505, SQL0803N, -803)."""
    if is_duplicate_error(exc):
        return True
    err = exc.args[0] if getattr(exc, "args", None) else None
    if getattr(err, "code", None) == 1:
        return True
    msg = str(exc)
    return "ORA-00001" in msg or "SQLSTATE=23505" in msg or "SQL0803N" in msg or "SQLCODE=-803" in msg


def is_mysql_unique_violation(exc: BaseException) -> bool:
    """True for a MySQL/MariaDB duplicate-key error.

    Covers errno 1062 (as the first argument or its errno attribute) and the other duplicate-key
    errnos epimone maps (1022, 1169, 1586), plus the historical "Duplicate entry" text form. The
    classifier is driver-agnostic, but only MySQL driver errors reach the MySQL backend.
    """
    return is_duplicate_error(exc) or "Duplicate entry" in str(exc)
