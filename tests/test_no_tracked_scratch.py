"""Guard: per-run scratch files must never be tracked.

Review verdicts, verification reports, rebase notes, bench scratch and backup
files are ignored by ``.gitignore``, yet they have returned through merges
because force-added files bypass the ignore rules. This test fails when any
such path is tracked, at any depth, so the problem is caught at review. It
also fails when a tracked file matches an ignore rule and is not on the
explicit allowlist below.
"""

from __future__ import annotations

import fnmatch
import subprocess
from pathlib import Path, PurePosixPath

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent

# Matched against the basename of every tracked path.
_SCRATCH_BASENAME_PATTERNS = (
    "REVIEW_VERDICT_*",
    "VERIFY_*.json",
    "PLAN-FB*",
    "FREEBUFF-*SUMMARY*",
    "*.bak*",
    "REBASE_BLOCKER_*",
)

# Matched against every directory component of a tracked path.
_SCRATCH_DIR_PATTERNS = (".scratch", ".bench", "pytest-of-*")

# Tracked files that match an ignore rule on purpose (reviewed and kept).
_TRACKED_IGNORED_ALLOWLIST = frozenset(
    {
        "data/llm-pick.sh",
        "data/llm_provider_registry.json",
    }
)


def is_scratch_path(path: str) -> bool:
    """True when a repo-relative path is per-run scratch at any depth."""
    pure = PurePosixPath(path)
    if any(fnmatch.fnmatchcase(pure.name, pattern) for pattern in _SCRATCH_BASENAME_PATTERNS):
        return True
    if any(fnmatch.fnmatchcase(part, pattern) for part in pure.parent.parts for pattern in _SCRATCH_DIR_PATTERNS):
        return True
    return fnmatch.fnmatchcase(path, "docs/refresh-rebase-*")


def _git(*args: str) -> list[str]:
    try:
        out = subprocess.run(
            ["git", "-C", str(REPO_ROOT), *args, "-z"],
            check=True,
            capture_output=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    return [p for p in out.decode("utf-8", "replace").split("\0") if p]


def test_matcher_catches_nested_and_suffixed_scratch() -> None:
    for path in (
        "REVIEW_VERDICT_x.json",
        "a/b/VERIFY_run.json",
        "x/.scratch/notes.md",
        "x/y/.bench/bench.py",
        "conf/app.toml.bak1",
        "conf/app.bak.old",
        "tmp/pytest-of-user/a.txt",
        "FREEBUFF-FB1-SUMMARY.md",
        "REBASE_BLOCKER_REPORT.md",
        "docs/refresh-rebase-x.md",
    ):
        assert is_scratch_path(path), path
    for path in ("mnemos/persistence/base.py", "docs/refreshes/2026-11-18-x.md", "data/llm-pick.sh"):
        assert not is_scratch_path(path), path


def test_no_per_run_scratch_is_tracked() -> None:
    offenders = sorted(path for path in _git("ls-files") if is_scratch_path(path))
    assert not offenders, (
        "per-run scratch files are tracked; remove them with `git rm` (they are "
        "ignored by .gitignore and must not be force-added): " + ", ".join(offenders)
    )


def test_tracked_files_matching_ignore_rules_are_allowlisted() -> None:
    ignored = set(_git("ls-files", "-ci", "--exclude-standard"))
    unexpected = sorted(ignored - _TRACKED_IGNORED_ALLOWLIST)
    assert not unexpected, (
        "tracked files match an ignore rule; remove them from the index or add a reviewed "
        "entry to _TRACKED_IGNORED_ALLOWLIST: " + ", ".join(unexpected)
    )
