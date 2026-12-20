"""Read-only migration plan and status reporting helpers."""

from __future__ import annotations

from collections.abc import Iterable


def migration_report(
    engine: str,
    migrations: Iterable[str],
    *,
    applied: Iterable[str] = (),
    version: str | None = None,
) -> dict[str, object]:
    """Describe a cell's known migration state without applying SQL.

    ``applied`` must come from a trustworthy migration ledger. When no ledger
    exists, callers should leave it empty and ``version`` unset.
    """
    applied_set = set(applied)
    steps = [
        {"migration": name, "status": "applied" if name in applied_set else "pending"}
        for name in migrations
    ]
    return {
        "engine": engine,
        "status": "applied" if steps and all(step["status"] == "applied" for step in steps) else "pending",
        "version": version or "untracked",
        "dry_run": True,
        "migrations": steps,
    }
