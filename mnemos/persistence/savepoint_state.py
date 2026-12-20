"""Shared state for savepoints invalidated by a fatal transaction error."""

from __future__ import annotations

_FATAL_SAVEPOINT_TXS: set[int] = set()


def mark_savepoint_fatal(tx: object) -> None:
    """Mark a transaction whose open savepoints no longer exist on the server."""
    if tx is not None:
        _FATAL_SAVEPOINT_TXS.add(id(tx))


def clear_savepoint_fatal(tx: object) -> None:
    """Clear a transaction's fatal-savepoint mark."""
    if tx is not None:
        _FATAL_SAVEPOINT_TXS.discard(id(tx))


def clear_fatal_savepoint_marks() -> None:
    """Clear all marks between isolated test scenarios."""
    _FATAL_SAVEPOINT_TXS.clear()


def savepoint_rollback_marked(tx: object) -> bool:
    """Return whether savepoint rollback must be skipped for this transaction."""
    return tx is not None and id(tx) in _FATAL_SAVEPOINT_TXS


def is_transaction_fatal_error(exc: Exception) -> bool:
    """Return whether the exception indicates that the database transaction is dead."""
    state = getattr(exc, "sqlstate", "") or getattr(exc, "pgcode", "")
    if state in {"40001", "40P01", "25P02"}:
        return True
    errno_val = getattr(exc, "errno", None)
    if errno_val is None:
        args = getattr(exc, "args", ())
        if args and isinstance(args[0], int) and not isinstance(args[0], bool):
            errno_val = args[0]
    if errno_val in {1213, 1205, 1020}:
        return True
    text = str(exc)
    return "ORA-00060" in text or "SQL0911N" in text
