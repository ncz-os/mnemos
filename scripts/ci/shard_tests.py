#!/usr/bin/env python3
"""Print the test files that belong to one CI shard.

Usage: shard_tests.py INDEX TOTAL [--ignore PATH]...

INDEX is 1-based (GitLab's CI_NODE_INDEX) and TOTAL is the shard count
(CI_NODE_TOTAL). Every test file under tests/ lands in exactly one shard, so
running all shards runs the whole suite. Files are balanced by weight: the
measured seconds in scripts/ci/test_shard_weights.json (files under half a
second are not listed and weigh 0.2), or the file size when that file is absent.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WEIGHTS = Path(__file__).with_name("test_shard_weights.json")


def test_files(ignore: list[str]) -> list[str]:
    skipped = {Path(p).as_posix() for p in ignore}
    found = []
    for path in (ROOT / "tests").rglob("test_*.py"):
        rel = path.relative_to(ROOT).as_posix()
        if rel in skipped or any(rel.startswith(s.rstrip("/") + "/") for s in skipped):
            continue
        found.append(rel)
    return sorted(found)


def weights(files: list[str]) -> dict[str, float]:
    measured: dict[str, float] = {}
    if WEIGHTS.exists():
        measured = json.loads(WEIGHTS.read_text(encoding="utf-8"))
    # Files under half a second are not listed; give them a small flat weight.
    default = 0.2
    out: dict[str, float] = {}
    for rel in files:
        if rel in measured:
            out[rel] = float(measured[rel])
        elif measured:
            out[rel] = default
        else:
            out[rel] = float((ROOT / rel).stat().st_size)
    return out


def shards(files: list[str], total: int) -> list[list[str]]:
    """Greedy longest-first packing; ties break on name so output is stable."""
    weight = weights(files)
    bins: list[list[str]] = [[] for _ in range(total)]
    load = [0.0] * total
    for rel in sorted(files, key=lambda f: (-weight[f], f)):
        slot = min(range(total), key=lambda i: (load[i], i))
        bins[slot].append(rel)
        load[slot] += weight[rel]
    return [sorted(b) for b in bins]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("index", type=int, help="1-based shard number")
    parser.add_argument("total", type=int, help="number of shards")
    parser.add_argument("--ignore", action="append", default=[], help="path to leave out")
    args = parser.parse_args(argv)
    if args.total < 1 or not 1 <= args.index <= args.total:
        parser.error("INDEX must be between 1 and TOTAL")
    files = test_files(args.ignore)
    if not files:
        print("no test files found", file=sys.stderr)
        return 1
    print(" ".join(shards(files, args.total)[args.index - 1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
