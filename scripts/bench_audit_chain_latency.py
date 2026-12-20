#!/usr/bin/env python3
"""Measure the write-latency cost of the audit chain on SQLite.

Each write is one transaction that inserts a memory row and then calls the
product audit hook (``write_transaction_audit``), the same sequence the
create route performs. With ``MNEMOS_AUDIT_CHAIN=off`` the hook returns at
once; with ``on`` it reads the row snapshot, derives the writer key,
signs the entry and inserts it into the chain table.

Usage:
    python scripts/bench_audit_chain_latency.py [--writes N] [--warmup N]

Only SQLite is measured. The other engines are not measured by this script.
Numbers depend on the host, the Python version and disk speed; compare the
two modes from one run, not absolute values across machines.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import secrets
import statistics
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

_ENV_NAMES = ("MNEMOS_AUDIT_CHAIN", "MNEMOS_SESSION_SECRET")


async def _one_write(backend, memory_id: str) -> None:
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

    async with backend.transactional() as tx:
        await backend.memories.insert_memory(
            tx,
            memory_id=memory_id,
            content=f"benchmark content {memory_id}",
            category="facts",
            subcategory=None,
            metadata_json=json.dumps({"bench": True}),
            quality_rating=75,
            owner_id="bench",
            namespace="bench",
            permission_mode=600,
            source_model=None,
            source_provider=None,
            source_session=None,
            source_agent=None,
            verbatim_content=None,
            created=None,
            updated=None,
        )
        snapshot = await fetch_audit_snapshot(tx, memory_id, lock=False)
        await write_transaction_audit(tx, op="create", memory_id_str=memory_id, snapshot=snapshot, writer_id="bench")


async def _count_chain_rows(backend) -> int:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    async with backend.transactional(readonly=True) as tx:
        row = await _Ops(tx, transaction_dialect(tx)).fetchone("SELECT COUNT(*) AS n FROM memory_audit_chain")
    return int(row["n"])


async def _measure(mode: str, writes: int, warmup: int) -> dict:
    from mnemos.core.config import reload_settings
    from mnemos.persistence.sqlite import SqliteBackend

    os.environ["MNEMOS_AUDIT_CHAIN"] = mode
    reload_settings()
    with tempfile.TemporaryDirectory(prefix="audit-bench-", dir=os.environ.get("BENCH_TMPDIR")) as tmp:
        settings = SimpleNamespace(database=SimpleNamespace(embedding_dim=8))
        backend = SqliteBackend(Path(tmp) / "bench.db", settings)
        await backend.open()
        try:
            for i in range(warmup):
                await _one_write(backend, f"{mode}-warm-{i}")
            samples = []
            started = time.perf_counter()
            for i in range(writes):
                t0 = time.perf_counter()
                await _one_write(backend, f"{mode}-{i}")
                samples.append((time.perf_counter() - t0) * 1000.0)
            elapsed = time.perf_counter() - started
            chain_rows = await _count_chain_rows(backend)
        finally:
            await backend.close()
    samples.sort()
    return {
        "mode": mode,
        "writes": writes,
        "mean_ms": statistics.fmean(samples),
        "median_ms": statistics.median(samples),
        "p95_ms": samples[min(len(samples) - 1, int(len(samples) * 0.95))],
        "writes_per_s": writes / elapsed,
        "chain_rows": chain_rows,
    }


async def _run(writes: int, warmup: int) -> list[dict]:
    results = []
    for mode in ("off", "on"):
        results.append(await _measure(mode, writes, warmup))
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--writes", type=int, default=2000)
    parser.add_argument("--warmup", type=int, default=50)
    args = parser.parse_args()

    saved = {name: os.environ.get(name) for name in _ENV_NAMES}
    os.environ["MNEMOS_SESSION_SECRET"] = secrets.token_hex(32)
    try:
        results = asyncio.run(_run(args.writes, args.warmup))
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value

    print(
        f"python {platform.python_version()} on {platform.machine()}, SQLite, "
        f"{args.writes} writes per mode after {args.warmup} warm-up writes"
    )
    print(f"{'mode':<5} {'mean ms':>9} {'median ms':>10} {'p95 ms':>9} {'writes/s':>10}")
    for r in results:
        print(
            f"{r['mode']:<5} {r['mean_ms']:>9.3f} {r['median_ms']:>10.3f} {r['p95_ms']:>9.3f} {r['writes_per_s']:>10.1f}"
        )
    off, on = results
    expected = args.writes + args.warmup
    print(f"signed chain rows: off={off['chain_rows']} on={on['chain_rows']} (expected 0 and {expected})")
    if off["chain_rows"] != 0 or on["chain_rows"] != expected:
        print("ERROR: chain row counts do not match; the numbers above are not a valid comparison", file=sys.stderr)
        return 1
    print(f"added per write with the chain on: {on['mean_ms'] - off['mean_ms']:.3f} ms mean")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
