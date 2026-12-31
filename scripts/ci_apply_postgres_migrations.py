#!/usr/bin/env python3
"""Apply the PostgreSQL bootstrap manifest in order with psql."""

from __future__ import annotations

import argparse
import ast
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def _extract_migration_list(source_path: Path, func_name: str) -> list[str]:
    """Read a legacy installer supplied with --installer."""
    tree = ast.parse(source_path.read_text())

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == func_name:
            for stmt in ast.walk(node):
                if (
                    isinstance(stmt, ast.Assign)
                    and len(stmt.targets) == 1
                    and isinstance(stmt.targets[0], ast.Name)
                    and stmt.targets[0].id == "migration_files"
                    and isinstance(stmt.value, ast.List)
                ):
                    names: list[str] = []
                    for elt in stmt.value.elts:
                        last_str: str | None = None
                        for sub in ast.walk(elt):
                            if isinstance(sub, ast.Constant) and isinstance(sub.value, str):
                                if sub.value.endswith(".sql"):
                                    last_str = sub.value
                        if last_str is None:
                            raise AssertionError(f"could not find .sql filename in list element: {ast.dump(elt)}")
                        names.append(last_str)
                    return names
    raise AssertionError(f"no migration_files list found in {source_path}::{func_name}")


def _resolve_under_db_migrations(basenames: list[str]) -> list[Path]:
    """Translate each basename into its on-disk path.

    The installer builds paths like
    ``repo_path / "mnemos" / "db_migrations" / "<file>.sql"`` for the
    pre-numbered flat files and
    ``repo_path / "mnemos" / "db_migrations" / "migrations" / "<file>.sql"``
    for the numbered-series files. We mirror that resolution so the CI
    path list matches the installer's path list exactly.
    """
    db_migrations_root = REPO / "mnemos" / "db_migrations"
    resolved: list[Path] = []
    for name in basenames:
        if name[0].isdigit():
            # numbered-series files live under mnemos/db_migrations/migrations/
            p = db_migrations_root / "migrations" / name
        else:
            p = db_migrations_root / name
        resolved.append(p)
    return resolved


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dsn",
        required=True,
        help="Postgres DSN, e.g. postgresql://postgres:<password>@postgres:5432/mnemos_test",
    )
    parser.add_argument(
        "--installer",
        default=str(REPO / "mnemos" / "installer" / "db.py"),
        help="Path to the installer module (default: mnemos/installer/db.py).",
    )
    args = parser.parse_args()

    installer = Path(args.installer).resolve()
    if not installer.exists():
        print(f"[migrate] installer not found at {installer}", file=sys.stderr)
        return 1

    sys.path.insert(0, str(REPO))
    from mnemos.db_migrations import postgres_bootstrap_paths, postgres_replay_sql

    if installer == (REPO / "mnemos" / "installer" / "db.py").resolve():
        paths = postgres_bootstrap_paths()
    else:
        basenames = _extract_migration_list(installer, "run_migrations")
        paths = _resolve_under_db_migrations(basenames)

    # F18: hard-fail on missing paths. The pre-fix CI silently skipped
    # every file because it referenced a non-existent ``db/`` directory;
    # this script makes that a CI error instead of a green light.
    missing = [str(p) for p in paths if not p.exists()]
    if missing:
        print(f"[migrate] FAIL — {len(missing)} migration path(s) missing on disk:", file=sys.stderr)
        for m in missing:
            print(f"  - {m}", file=sys.stderr)
        return 1

    # Apply. ON_ERROR_STOP=1 + non-zero exit on the first failure so a
    # bad migration aborts the whole apply sequence rather than
    # silently skipping the rest.
    #
    # ON_ERROR_STOP is a psql CLIENT variable and is passed as `-v` below.
    # It must NOT also be pushed through PGOPTIONS: PGOPTIONS is forwarded to
    # the SERVER as startup options, and a PostgreSQL 17 server rejects the
    # unknown GUC outright --
    #
    #   FATAL: unrecognized configuration parameter "ON_ERROR_STOP"
    #
    # which fails the connection before a single migration runs. Inherit the
    # ambient environment unchanged instead.
    psql_env = {**os.environ}
    psql_env.pop("PGOPTIONS", None)
    print(f"[migrate] applying {len(paths)} migration(s) from {installer}")
    for p in paths:
        rel = p.relative_to(REPO)
        print(f"[migrate] applying {rel}")
        proc = subprocess.run(
            ["psql", args.dsn, "-v", "ON_ERROR_STOP=1", "-f", "-"],
            input=postgres_replay_sql(p, p.read_text(encoding="utf-8")),
            text=True,
            env=psql_env,
        )
        if proc.returncode != 0:
            print(
                f"[migrate] FAIL — psql returned {proc.returncode} applying {rel}",
                file=sys.stderr,
            )
            return 1

    print(f"[migrate] OK — applied {len(paths)} migration(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
