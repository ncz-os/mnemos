"""Apply mnemos/db_migrations/migrations_db2/0001_core_schema.sql to a target Db2 instance.

Splits the file and judges replay errors with the rules the server uses when it
applies the same files on start: an object or column that already exists is
skipped, a missing vector-index feature is skipped for vector-index statements
only, a table waiting for a REORG gets one, and everything else is fatal.

Usage::

    .venv/bin/python scripts/db2_apply_migration.py \\
        --dsn 'db2://db2inst1:<password>@192.0.2.67:50000/MNEMOS'
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

DEFAULT_DSN = os.environ.get("DB2_PROOF_DSN", "")
DEFAULT_FILE = REPO_ROOT / "mnemos" / "db_migrations" / "migrations_db2" / "0001_core_schema.sql"


def _split_statements(sql: str) -> list[str]:
    """Split a script the way the server does when it applies it on start."""
    from mnemos.persistence.schema import split_db2_statements

    return split_db2_statements(sql)


def _default_build_parallelism() -> int:
    """~75% of host cores (min 2) for CREATE VECTOR INDEX construction."""
    import os

    cores = os.cpu_count() or 4
    return max(2, int(cores * 0.75))


async def _apply(
    dsn: str,
    path: Path,
    embedding_dim: int = 768,
    pct_comp: int = 15,
    build_parallelism: int | None = None,
    build_mem_budget: int = 4,
) -> None:
    from mnemos.persistence.db2 import create_db2_pool
    from mnemos.persistence.schema import (
        _db2_migration_call,
        _db2_reorg_pending_table,
        _is_benign_db2_error,
        _journal_replay_statements,
    )

    sql = path.read_text()
    # Template substitution: {{embedding_dim}} → caller-supplied dim
    # (default 768 for nomic-embed-text; 384 / 1536 / 3072 for others).
    sql = sql.replace("{{embedding_dim}}", str(embedding_dim))
    # CREATE VECTOR INDEX build-time tuning (Db2 12.1.5 EAP). Host-adaptive
    # defaults; ignored on 12.1.4 (whole statement is tolerated-to-fail).
    if build_parallelism is None:
        build_parallelism = _default_build_parallelism()
    sql = sql.replace("{{vector_pct_comp}}", str(pct_comp))
    sql = sql.replace("{{vector_build_parallelism}}", str(build_parallelism))
    sql = sql.replace("{{vector_build_mem_budget}}", str(build_mem_budget))
    statements = _split_statements(sql)
    pool = await create_db2_pool(dsn, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            statements = await _db2_migration_call(_journal_replay_statements, conn, path, "db2", statements)
            print(f"[migrate] {len(statements)} statements from {path.name}")
            for i, stmt in enumerate(statements, 1):
                head = stmt.splitlines()[0].strip()[:80]
                cur = conn.cursor()
                try:
                    await _db2_migration_call(cur.execute, stmt)
                    print(f"  [{i:2d}] OK  {head}")
                except Exception as exc:
                    msg = str(exc).splitlines()[0]
                    benign = _is_benign_db2_error(stmt, exc)
                    tag = "skip" if benign else "FAIL"
                    print(f"  [{i:2d}] {tag} {head} -- {msg}")
                    if not benign:
                        table = _db2_reorg_pending_table(exc)
                        if table is None:
                            raise
                        await _db2_migration_call(cur.execute, f"CALL SYSPROC.ADMIN_CMD('REORG TABLE {table}')")
                        await _db2_migration_call(cur.execute, stmt)
                        print(f"  [{i:2d}] OK  {head} (after REORG TABLE {table})")
                finally:
                    await _db2_migration_call(cur.close)
            await _db2_migration_call(conn.commit)
    finally:
        await pool.close()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--dsn",
        default=DEFAULT_DSN,
        help="Db2 DSN (or set DB2_PROOF_DSN)",
    )
    ap.add_argument("--file", default=str(DEFAULT_FILE))
    ap.add_argument(
        "--dim", type=int, default=768, help="Embedding dimension for VECTOR(dim, FLOAT32). Defaults to 768."
    )
    ap.add_argument(
        "--pct-comp",
        type=int,
        default=15,
        help="PCT_COMP_VECT_SIZE for CREATE VECTOR INDEX (percent). Higher = lower query latency, more memory. Default 15.",
    )
    ap.add_argument(
        "--build-parallelism",
        type=int,
        default=None,
        help="BUILD_PARALLELISM for CREATE VECTOR INDEX. Default: ~75%% of host cores (min 2).",
    )
    ap.add_argument(
        "--build-mem-budget",
        type=int,
        default=4,
        help="BUILD_MEM_BUDGET (GB) for CREATE VECTOR INDEX construction. Default 4.",
    )
    args = ap.parse_args()
    if not args.dsn:
        ap.error("--dsn (or DB2_PROOF_DSN) is required")
    asyncio.run(
        _apply(
            args.dsn,
            Path(args.file),
            embedding_dim=args.dim,
            pct_comp=args.pct_comp,
            build_parallelism=args.build_parallelism,
            build_mem_budget=args.build_mem_budget,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
