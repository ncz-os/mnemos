"""Scoped test purge helpers.

Several persistence tests clean up rows they created with a ``DELETE ... LIKE
'<shared-prefix>%'`` statement. Because the shared databases are used by other
jobs at the same time, a shared prefix can match rows another job (or a
concurrent test) created. These helpers scope cleanup to a unique,
per-test-run prefix: the caller creates rows with :func:`unique_prefix` ids
and deletes only that prefix.
"""

from __future__ import annotations

import uuid


def unique_prefix(base: str = "t") -> str:
    """Return a per-run prefix that no other job can collide with."""
    return f"{base}-{uuid.uuid4().hex[:12]}-"


def scoped_like_pattern(prefix: str) -> str:
    """Turn a unique prefix into a ``LIKE`` pattern matching only its rows."""
    return f"{prefix}%"
