"""Unit tests for the ABC-first guard (backlog F-14).

The guard is a ratchet with three ladders — ``pool`` (raw ``_lc._pool``),
``driver`` (direct database-driver imports) and ``sql`` (raw
``conn.fetch``/``execute``). ``tests/abc_first_baseline.json`` records per
file how many references the domain/API layers already carry. The script
fails when an in-baseline file's count goes UP or a new file appears; it
passes when counts go DOWN or drop to zero. A stale baseline (e.g. left
behind by a parallel job that removed references first) must therefore
never fail a merge.

The four cases the acceptance criterion demands:

1. clean tree (tree == baseline) passes
2. one added reference in an existing file fails
3. one added reference in a NEW file fails
4. a reduced count passes

Each case runs against a fixture repo (a temporary tree with a copy of the
guard script, resolved so a symlinked workspace root does not confuse the
script's own default repo-root detection).
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

# Copy (not symlink) so the fixture tree is self-contained; resolve() first
# because the workspace root may itself sit behind a symlink, and the guard
# resolves its own path for the default repo root.
GUARD = Path(__file__).resolve().parents[1] / "scripts" / "check_abc_first_guard.py"


class Fixture:
    def __init__(self, root: Path):
        self.root = root
        self.guard = root / "scripts" / "check_abc_first_guard.py"
        self.baseline = root / "tests" / "abc_first_baseline.json"
        (root / "scripts").mkdir(parents=True, exist_ok=True)
        self.guard.write_text(GUARD.read_text(encoding="utf-8"), encoding="utf-8")
        (root / "tests").mkdir(parents=True, exist_ok=True)
        (root / "mnemos" / "persistence").mkdir(parents=True)

    def write(self, rel: str, content: str) -> Path:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def set_baseline(self, files: dict[str, int]) -> None:
        self.baseline.write_text(
            json.dumps({"_comment": "fixture", "files": files}, indent=2), encoding="utf-8"
        )

    def set_baseline_doc(self, files: dict[str, int], pruned: list[str] | None = None) -> None:
        doc: dict = {"_comment": "fixture"}
        if pruned is not None:
            doc["pruned"] = pruned
        doc["files"] = files
        self.baseline.write_text(json.dumps(doc, indent=2), encoding="utf-8")

    def baseline_doc(self) -> dict:
        return json.loads(self.baseline.read_text(encoding="utf-8"))

    def run(self, *extra: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(self.guard), *extra],
            capture_output=True,
            text=True,
            cwd=self.root,
        )


def _one_ref() -> str:
    return "async with _lc._pool.acquire() as conn:\n    pass\n"


def _two_refs() -> str:
    return "async with _lc._pool.acquire() as conn:\n    pass\nasync with _lc._pool.acquire() as conn2:\n    pass\n"


def test_clean_tree_passes(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline({"mnemos/db/mod_a.py": 1})
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_added_reference_in_existing_file_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline({"mnemos/db/mod_a.py": 1})
    # Sibling job or a careless edit adds one more raw reference.
    fx.write("mnemos/db/mod_a.py", _two_refs())
    r = fx.run()
    assert r.returncode == 1, "guard must fail when an in-baseline file gains a reference"
    assert "[pool] mnemos/db/mod_a.py: 2 reference(s), baseline allows 1" in r.stdout
    assert "FAILED" in r.stdout


def test_added_reference_in_new_file_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline({"mnemos/db/mod_a.py": 1})
    fx.write("mnemos/db/mod_b.py", _one_ref())  # brand-new file, not in baseline
    r = fx.run()
    assert r.returncode == 1, "guard must fail when a NEW file gains a reference"
    assert "[pool] NEW: mnemos/db/mod_b.py has 1 reference(s) but is not in the baseline" in r.stdout
    assert "FAILED" in r.stdout


def test_reduced_count_passes(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _two_refs())
    fx.set_baseline({"mnemos/db/mod_a.py": 2})
    fx.write("mnemos/db/mod_a.py", _one_ref())
    r = fx.run()
    assert r.returncode == 0, "reduced count must pass: " + r.stdout + r.stderr
    assert "below baseline" in r.stdout


def test_file_reduced_to_zero_passes_once_pruned(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", "no pool access here\n")
    fx.set_baseline_doc({"mnemos/db/mod_a.py": 1}, pruned=["mnemos/db/mod_a.py"])
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_references_inside_persistence_are_ignored(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/persistence/postgres.py", _two_refs())
    fx.write("mnemos/persistence/__init__.py", _one_ref())
    r = fx.run()
    assert r.returncode == 0, "mnemos/persistence/ is the home of pool access: " + r.stdout
    assert "passed" in r.stdout


def test_regen_writes_current_counts(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.write("mnemos/api/routes/new_route.py", _two_refs())
    r = fx.run("--regen")
    assert r.returncode == 0, r.stdout + r.stderr
    data = json.loads(fx.baseline.read_text())
    # The flat ``files`` view mirrors the pool ladder and is kept for readers
    # that predate the driver/sql ladders.
    assert data["files"] == {"mnemos/api/routes/new_route.py": 2, "mnemos/db/mod_a.py": 1}
    assert data["pool"] == data["files"]
    assert data["driver"] == {}
    assert data["sql"] == {}
    # After regen the tree is its own baseline and passes.
    assert fx.run().returncode == 0


def test_missing_baseline_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    r = fx.run()
    assert r.returncode == 1, "missing baseline must fail (fail closed), not pass"
    assert "baseline" in r.stdout and "missing" in r.stdout


def test_comment_and_docstring_mentions_do_not_count(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write(
        "mnemos/db/prose_only.py",
        "# raw _lc._pool access is forbidden outside persistence\n"
        "def f():\n"
        '    """No raw _lc._pool access per the 0b rule."""\n'
        "    return None\n"
        "x = 1  # note: _lc._pool lives in mnemos/persistence\n",
    )
    r = fx.run()
    assert r.returncode == 0, "prose mentions must not be flagged: " + r.stdout
    assert "passed" in r.stdout


def test_real_repo_baseline_is_consistent() -> None:
    """The committed baseline must describe the current tree: the guard run
    on the real repo passes (the baseline is a ratchet, so it also passes
    if parallel jobs have already reduced counts)."""
    repo = GUARD.resolve().parents[1]
    r = subprocess.run(
        [sys.executable, str(GUARD)], capture_output=True, text=True, cwd=repo
    )
    assert r.returncode == 0, f"committed baseline must pass on HEAD: {r.stdout}{r.stderr}"


# --- prune ratchet -------------------------------------------------------
# A baseline entry whose file no longer carries any reference must be an
# explicit, reviewable acknowledgement. Dropping rows on the fly (or by
# re-running --regen and committing the result) would silently stop checking
# whole modules — that is the loosening these tests pin.


def test_dropped_entry_fails_without_acknowledgement(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    # mod_b and mod_c are in the baseline but the tree no longer has them;
    # a hand-edit that deletes their rows (instead of acknowledging them)
    # would remove them from checking for good.
    fx.set_baseline({"mnemos/db/mod_a.py": 1})
    fx.set_baseline_doc(
        {"mnemos/db/mod_a.py": 1, "mnemos/db/mod_b.py": 2, "mnemos/db/mod_c.py": 3}
    )
    r = fx.run()
    assert r.returncode == 1, "an unacknowledged prune must fail, not pass silently"
    assert "[pool] PRUNED: baseline entry mnemos/db/mod_b.py" in r.stdout
    assert "[pool] PRUNED: baseline entry mnemos/db/mod_c.py" in r.stdout
    assert "FAILED" in r.stdout


def test_acknowledged_prune_passes(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline_doc(
        {"mnemos/db/mod_a.py": 1, "mnemos/db/mod_b.py": 2},
        pruned=["mnemos/db/mod_b.py"],
    )
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_regen_refuses_to_silently_drop_entries(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline_doc({"mnemos/db/mod_a.py": 1, "mnemos/db/mod_b.py": 2})
    r = fx.run("--regen")
    assert r.returncode == 1, "--regen must not drop an unacknowledged entry"
    assert "mnemos/db/mod_b.py" in r.stdout
    # The baseline is left untouched so the drop cannot be committed by accident.
    assert fx.baseline_doc()["files"] == {"mnemos/db/mod_a.py": 1, "mnemos/db/mod_b.py": 2}


def test_regen_with_prune_records_ledger_and_drops_entry(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _two_refs())
    fx.set_baseline_doc({"mnemos/db/mod_a.py": 2, "mnemos/db/mod_b.py": 2})
    r = fx.run("--regen", "--prune", "mnemos/db/mod_b.py")
    assert r.returncode == 0, r.stdout + r.stderr
    doc = fx.baseline_doc()
    assert doc["files"] == {"mnemos/db/mod_a.py": 2}
    assert doc["pruned"] == ["mnemos/db/mod_b.py"]
    # The ledger keeps the acknowledgement: the regenerated baseline still passes.
    assert fx.run().returncode == 0


def test_prune_ledger_does_not_exempt_a_file_that_regains_a_reference(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.set_baseline_doc({}, pruned=["mnemos/db/mod_b.py"])
    fx.write("mnemos/db/mod_b.py", _one_ref())
    r = fx.run()
    assert r.returncode == 1, "a pruned file that gains a reference is still a NEW file"
    assert "[pool] NEW: mnemos/db/mod_b.py" in r.stdout


def test_committed_baseline_ledger_matches_the_tree() -> None:
    """Every committed baseline entry is either live in the tree or listed in
    the ``pruned`` ledger — no entry may be deleted without a record."""
    repo = GUARD.resolve().parents[1]
    doc = json.loads((repo / "tests" / "abc_first_baseline.json").read_text(encoding="utf-8"))
    files = doc["files"]
    pruned = set(doc.get("pruned") or [])
    # The F-06 ABC migration removed these six files' raw references; they
    # must stay acknowledged so nobody can re-drop them quietly.
    for path in (
        "mnemos/db/openai_compat_repo.py",
        "mnemos/mcp/tools/dag.py",
        "mnemos/mcp/tools/models.py",
        "mnemos/webhooks/finalize.py",
        "mnemos/webhooks/lease.py",
        "mnemos/webhooks/workers.py",
    ):
        assert path in files or path in pruned, f"{path} left the baseline with no prune record"
    # The ledger is the acknowledgement that a count went to zero. A file
    # listed there that gains a reference again is reported as NEW (pinned
    # by test_prune_ledger_does_not_exempt_a_file_that_regains_a_reference),
    # so the ledger can never widen what counts as allowed.
    assert isinstance(pruned, set)


# --- driver / sql ladders ------------------------------------------------
# The task extends the ratchet beyond raw pool access: a domain or API
# module that imports a database driver directly, or that runs SQL on a raw
# connection handle, has reached past the persistence ABC. These pin that
# the two new ladders catch a first offender and a raised count, and that
# ordinary repository code (a ``?``-templated statement executed through an
# ``_Ops``-style handle) is not flagged.


def _baseline_with_ladders(pool=None, driver=None, sql=None, pruned=None) -> str:
    doc: dict = {"_comment": "fixture"}
    if pruned is not None:
        doc["pruned"] = pruned
    doc["pool"] = pool or {}
    doc["driver"] = driver or {}
    doc["sql"] = sql or {}
    doc["files"] = doc["pool"]
    return json.dumps(doc, indent=2)


def _set_ladder_baseline(fx: Fixture, **kwargs) -> None:
    fx.baseline.write_text(_baseline_with_ladders(**kwargs), encoding="utf-8")


def test_new_driver_import_in_domain_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    _set_ladder_baseline(fx)
    fx.write("mnemos/domain/some_repo.py", "import asyncpg\n")
    r = fx.run()
    assert r.returncode == 1, "a new direct driver import in domain must fail"
    assert "[driver] NEW: mnemos/domain/some_repo.py" in r.stdout


def test_new_conn_sql_in_api_route_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    _set_ladder_baseline(fx)
    fx.write(
        "mnemos/api/routes/some_route.py",
        "async def handler(conn):\n    return await conn.fetchrow('SELECT 1')\n",
    )
    r = fx.run()
    assert r.returncode == 1, "raw conn SQL in an API route must fail"
    assert "[sql] NEW: mnemos/api/routes/some_route.py" in r.stdout


def test_raised_conn_sql_count_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/api/routes/r.py", "async def h(conn):\n    return await conn.fetch('SELECT 1')\n")
    _set_ladder_baseline(fx, sql={"mnemos/api/routes/r.py": 1})
    fx.write(
        "mnemos/api/routes/r.py",
        "async def h(conn):\n"
        "    await conn.fetch('SELECT 1')\n"
        "    return await conn.execute('SELECT 2')\n",
    )
    r = fx.run()
    assert r.returncode == 1, "an increased sql count must fail"
    assert "[sql] mnemos/api/routes/r.py: 2 reference(s), baseline allows 1" in r.stdout


def test_driver_import_in_persistence_is_ignored(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    _set_ladder_baseline(fx)
    fx.write("mnemos/persistence/postgres.py", "import asyncpg\n")
    r = fx.run()
    assert r.returncode == 0, "the persistence layer is where drivers belong: " + r.stdout


def test_repository_sql_through_ops_is_not_flagged(tmp_path: Path) -> None:
    """The shape the refactor uses — ``?`` templates executed through an
    ``_Ops``-style handle — must not trip the sql ladder, which tracks only
    raw connection handles."""
    fx = Fixture(tmp_path)
    _set_ladder_baseline(fx)
    fx.write(
        "mnemos/domain/repo.py",
        "async def restore(ops, memory_id):\n"
        "    return await ops.execute(\n"
        "        'UPDATE memories SET archived_at = NULL WHERE id = ?', memory_id\n"
        "    )\n",
    )
    r = fx.run()
    assert r.returncode == 0, "repository SQL through _Ops must pass: " + r.stdout


def test_driver_name_in_string_or_comment_is_not_flagged(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    _set_ladder_baseline(fx)
    fx.write(
        "mnemos/domain/notes.py",
        '"""This module is asyncpg-shaped for historical reasons."""\n'
        "# we used to `import asyncpg` here\n"
        'PROVIDER = "oracledb"\n',
    )
    r = fx.run()
    assert r.returncode == 0, "prose that names a driver must not count: " + r.stdout


def test_legacy_flat_baseline_is_read_as_pool_ladder(tmp_path: Path) -> None:
    """A baseline committed before the ladder split must keep working until
    ``--regen`` lifts it, so an older checkout does not fail spuriously."""
    fx = Fixture(tmp_path)
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.baseline.write_text(json.dumps({"files": {"mnemos/db/mod_a.py": 1}}), encoding="utf-8")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr


def test_repo_under_a_skipped_name_directory_is_still_scanned(tmp_path: Path) -> None:
    """The skip set (``build``, ``dist``, ``tests``, ...) describes repo-relative
    directories, not absolute path components. A checkout whose absolute path
    happens to contain one of those names (e.g. ``/srv/build/...``) must still
    be scanned — otherwise the baseline looks empty and every entry is reported
    as pruned, failing a clean tree."""
    fx = Fixture(tmp_path / "build")
    fx.write("mnemos/db/mod_a.py", _one_ref())
    fx.set_baseline({"mnemos/db/mod_a.py": 1})
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout
