"""The SQL construction sweep guard holds a shrink-only ratchet.

A new place where SQL text is assembled from Python string syntax must be
reviewed and listed in ``tests/sql_construction_baseline.json`` with a class
and a one-line reason. These tests exercise the guard on synthetic trees so
they do not depend on the current baseline contents.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_sql_construction_guard.py"


def _load():
    spec = importlib.util.spec_from_file_location("sql_guard", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


guard = _load()


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    for rel, body in files.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body, encoding="utf-8")
    return tmp_path


def test_a_new_fstring_sql_site_fails_the_guard(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        {
            "mnemos/sample.py": 'SQL = f"SELECT a FROM t WHERE b = {value}"\n',
        },
    )
    baseline = {"files": {}, "sites": {}}
    problems, _, _ = guard.compare(root, baseline)
    assert any("new dynamic SQL site" in p for p in problems)


def test_a_listed_site_passes_and_count_cannot_go_up(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        {
            "mnemos/sample.py": 'SQL = f"SELECT a FROM t WHERE b = {value}"\n',
        },
    )
    scanned = guard.scan_repo(root)
    line = scanned["mnemos/sample.py"][0]
    baseline = {
        "files": {"mnemos/sample.py": 1},
        "sites": {"mnemos/sample.py": {str(line): {"class": "a", "reason": "reviewed bound value"}}},
    }
    problems, _, _ = guard.compare(root, baseline)
    assert problems == []

    # A second construction in the same file raises the count -> fail.
    (root / "mnemos/sample.py").write_text(
        (root / "mnemos/sample.py").read_text() + '\nSQL2 = "SELECT x FROM y WHERE z = %s" % v\n',
        encoding="utf-8",
    )
    problems, _, _ = guard.compare(root, baseline)
    assert any("went up" in p for p in problems)


def test_a_reduced_count_is_not_a_failure(tmp_path: Path) -> None:
    root = _tree(
        tmp_path,
        {"mnemos/sample.py": 'SQL = f"SELECT a FROM t WHERE b = {value}"\n'},
    )
    line = guard.scan_repo(root)["mnemos/sample.py"][0]
    baseline = {
        "files": {"mnemos/sample.py": 3},
        "sites": {"mnemos/sample.py": {str(line): {"class": "a", "reason": "reviewed"}}},
    }
    problems, _, _ = guard.compare(root, baseline)
    assert problems == []


def test_dropped_file_entry_requires_explicit_prune(tmp_path: Path) -> None:
    root = _tree(tmp_path, {"mnemos/sample.py": "X = 1\n"})
    baseline = {"files": {"mnemos/sample.py": 1}, "sites": {"mnemos/sample.py": {}}}
    problems, _, _ = guard.compare(root, baseline)
    assert any("prune" in p for p in problems)


def test_prose_and_log_messages_are_not_sites() -> None:
    source = (
        'MSG = f"Selected {n} rows from the table"\n'
        'LOG = "inserted %d item into the set" % n\n'
        'DOC = "Set the value or clear it"\n'
    )
    assert guard._find_dynamic_sql(source) == []


def test_all_construction_forms_are_found() -> None:
    source = (
        'a = f"SELECT 1 FROM t WHERE id = {x}"\n'
        'b = "SELECT 1 FROM t WHERE id = %s" % x\n'
        'c = "SELECT 1 FROM t WHERE id = {}".format(x)\n'
        'd = "SELECT id FROM t WHERE " + "id = 1"\n'
    )
    assert guard._find_dynamic_sql(source) == [1, 2, 3, 4]


def test_the_repository_baseline_is_current() -> None:
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        capture_output=True,
        text=True,
        cwd=str(ROOT),
    )
    assert result.returncode == 0, result.stderr
    baseline = json.loads((ROOT / "tests" / "sql_construction_baseline.json").read_text())
    assert baseline["files"]
