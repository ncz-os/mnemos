"""Unit tests for the orphan-module guard.

The guard builds an AST import graph over the tracked Python files, finds
modules under ``mnemos/`` and ``scripts/`` with zero production importers,
and fails when a new unreferenced module appears. The baseline
``tests/orphan_modules_baseline.json`` holds the known orphans, each with a
one-line reason (``allow_test_only``) or the consuming add-on repository
(``external_api``). It is a shrink-only ratchet: a module may leave the
baseline, a new one may not join it without a baseline entry.

The four cases the acceptance criterion demands:

1. a wired module (imported by production code) passes
2. a new orphan (no importer, no config/string reference, not baselined) fails
3. a baseline entry passes
4. a stale baseline entry is reported as information, not a failure

Each case runs against a fixture repo in ``tmp_path`` with a copy of the
guard script, so the scan never reads the real tree.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

GUARD = Path(__file__).resolve().parents[1] / "scripts" / "check_orphan_modules.py"


class Fixture:
    def __init__(self, root: Path):
        self.root = root
        self.guard = root / "scripts" / "check_orphan_modules.py"
        self.baseline = root / "tests" / "orphan_modules_baseline.json"
        (root / "scripts").mkdir(parents=True, exist_ok=True)
        self.guard.write_text(GUARD.read_text(encoding="utf-8"), encoding="utf-8")
        (root / "tests").mkdir(parents=True, exist_ok=True)
        (root / "mnemos").mkdir(parents=True, exist_ok=True)
        # Mirror the real repo: CI names the guard by path, so the fixture's
        # copy of the guard is itself referenced and not reported as an orphan.
        (root / ".gitlab-ci.yml").write_text(
            "lint:orphan-modules:\n  script:\n    - python3 scripts/check_orphan_modules.py\n",
            encoding="utf-8",
        )

    def write(self, rel: str, content: str) -> Path:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def set_baseline(
        self, allow_test_only: dict[str, str] | None = None, external_api: dict[str, str] | None = None
    ) -> None:
        doc = {
            "_comment": "fixture",
            "allow_test_only": allow_test_only or {},
            "external_api": external_api or {},
        }
        self.baseline.write_text(json.dumps(doc, indent=2), encoding="utf-8")

    def add_ci_line(self, line: str) -> None:
        """Append a line to the fixture's CI config (keeps the guard reference)."""
        ci = self.root / ".gitlab-ci.yml"
        ci.write_text(ci.read_text(encoding="utf-8") + line + "\n", encoding="utf-8")

    def run(self, *extra: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(self.guard), *extra],
            capture_output=True,
            text=True,
            cwd=self.root,
        )


def test_wired_module_passes(tmp_path: Path) -> None:
    """A module imported by production code is not an orphan."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/mod.py", "VALUE = 1\n")
    fx.write("mnemos/user.py", "from mnemos.mod import VALUE\n")
    # The entry point is named in CI, so the whole chain is wired.
    fx.add_ci_line("run: python3 -m mnemos.user")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_new_orphan_fails_with_three_resolutions(tmp_path: Path) -> None:
    """A module with no importer and no baseline entry fails the guard."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/lonely.py", "def nobody_calls_me():\n    return 1\n")
    r = fx.run()
    assert r.returncode == 1, r.stdout + r.stderr
    assert "NEW orphan: mnemos/lonely.py" in r.stdout
    assert "wire it" in r.stdout
    assert "baseline it" in r.stdout
    assert "delete it" in r.stdout
    assert "lines" in r.stdout
    assert "FAILED" in r.stdout


def test_baseline_entry_passes(tmp_path: Path) -> None:
    """A module listed in the baseline is accepted as a known orphan."""
    fx = Fixture(tmp_path)
    fx.set_baseline(allow_test_only={"mnemos/reference.py": "reference implementation used only by tests"})
    fx.write("mnemos/reference.py", "class Reference:\n    pass\n")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_external_api_baseline_entry_passes(tmp_path: Path) -> None:
    """An ``external_api`` entry also clears a known orphan."""
    fx = Fixture(tmp_path)
    fx.set_baseline(external_api={"mnemos/seam.py": "mnemos-someaddon"})
    fx.write("mnemos/seam.py", "def helper():\n    return 1\n")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_stale_baseline_entry_is_reported_not_failed(tmp_path: Path) -> None:
    """A baseline entry that is no longer an orphan is information only."""
    fx = Fixture(tmp_path)
    fx.set_baseline(allow_test_only={"mnemos/gone.py": "no longer an orphan"})
    fx.write("mnemos/gone.py", "VALUE = 1\n")
    fx.write("mnemos/user.py", "from mnemos.gone import VALUE\n")
    fx.add_ci_line("run: python3 -m mnemos.user")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "STALE: mnemos/gone.py" in r.stdout
    assert "passed" in r.stdout


def test_relative_import_wires_a_module(tmp_path: Path) -> None:
    """A relative import counts as a production importer."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/pkg/__init__.py", "")
    fx.write("mnemos/pkg/leaf.py", "VALUE = 1\n")
    fx.write("mnemos/pkg/sibling.py", "from .leaf import VALUE\n")
    fx.add_ci_line("run: python3 -m mnemos.pkg.sibling")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_in_function_import_wires_a_module(tmp_path: Path) -> None:
    """An import nested inside a function still counts."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/lazy.py", "VALUE = 1\n")
    fx.write(
        "mnemos/caller.py",
        "def load():\n    from mnemos.lazy import VALUE\n    return VALUE\n",
    )
    fx.add_ci_line("run: python3 -m mnemos.caller")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_test_only_import_does_not_wire_a_module(tmp_path: Path) -> None:
    """An import from tests/ alone leaves a module an orphan."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/only_tested.py", "VALUE = 1\n")
    fx.write("tests/test_only_tested.py", "from mnemos.only_tested import VALUE\n")
    r = fx.run()
    assert r.returncode == 1, r.stdout + r.stderr
    assert "NEW orphan: mnemos/only_tested.py" in r.stdout


def test_config_reference_wires_a_module(tmp_path: Path) -> None:
    """A module named in a tracked CI/config file is not an orphan."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("scripts/runner.py", "VALUE = 1\n")
    fx.add_ci_line("script: python3 scripts/runner.py")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_string_literal_reference_wires_a_module(tmp_path: Path) -> None:
    """A string literal in a mnemos/ module (dispatch table) wires a module."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/target.py", "VALUE = 1\n")
    fx.write("mnemos/dispatch.py", 'HANDLERS = {"x": "mnemos.target"}\n')
    fx.add_ci_line("run: python3 -m mnemos.dispatch")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_package_and_main_files_are_not_candidates(tmp_path: Path) -> None:
    """``__init__.py`` and ``__main__.py`` are never reported as orphans."""
    fx = Fixture(tmp_path)
    fx.set_baseline()
    fx.write("mnemos/pkg/__init__.py", "")
    fx.write("scripts/__main__.py", "print('hi')\n")
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_real_repo_baseline_is_consistent() -> None:
    """The committed baseline describes the current tree: the guard passes
    on HEAD and every baseline entry carries a non-empty note."""
    repo = GUARD.resolve().parents[1]
    r = subprocess.run([sys.executable, str(GUARD)], capture_output=True, text=True, cwd=repo)
    assert r.returncode == 0, f"committed baseline must pass on HEAD: {r.stdout}{r.stderr}"
    doc = json.loads((repo / "tests" / "orphan_modules_baseline.json").read_text(encoding="utf-8"))
    for section in ("allow_test_only", "external_api"):
        assert section in doc, f"baseline missing section {section}"
        for path, note in doc[section].items():
            assert isinstance(note, str) and note.strip(), f"{path} has no reason/note"
