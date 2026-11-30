"""A migration number must mean one file across branches.

Two lines that each add `0074_*` with different names both apply on a shared
database and the second silently never runs (or runs in the wrong order).
This compares the working tree with the default branch: a file whose number
already exists on master under a different name is a collision.
Numbers already duplicated on master (for example the two 0054 files) are
left alone.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = Path("mnemos/db_migrations")
NUMBERED = re.compile(r"^(\d{4})_.+\.sql$")


def _git(*args: str) -> str | None:
    r = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True)
    return r.stdout if r.returncode == 0 else None


def _master_ref() -> str | None:
    for ref in ("refs/remotes/origin/master", "refs/heads/master"):
        if _git("rev-parse", "-q", "--verify", ref):
            return ref
    return None


def test_new_migration_numbers_do_not_collide_with_master():
    ref = _master_ref()
    if ref is None:
        if os.environ.get("MNEMOS_REQUIRE_MASTER_REF") == "1":
            pytest.fail("master ref missing; fetch origin master before running this guard")
        pytest.skip("no master ref available")
    listing = _git("ls-tree", "-r", "--name-only", ref, "--", str(MIGRATIONS))
    assert listing, "cannot list migrations on master (layout changed?)"
    on_master: dict[tuple[str, str], set[str]] = {}
    for path in listing.splitlines():
        p = Path(path)
        m = NUMBERED.match(p.name)
        if m:
            on_master.setdefault((str(p.parent), m.group(1)), set()).add(p.name)
    collisions = []
    for d in sorted((ROOT / MIGRATIONS).glob("migrations_*")):
        if not d.is_dir():
            continue
        rel = str(MIGRATIONS / d.name)
        for f in sorted(d.iterdir()):
            m = NUMBERED.match(f.name)
            if not m:
                continue
            names = on_master.get((rel, m.group(1)))
            if names and f.name not in names:
                collisions.append(f"{rel}/{f.name} reuses number {m.group(1)} held on master by {sorted(names)}")
    assert not collisions, "\n".join(collisions)
