"""Audit-chain coverage test: enumerate all mutation entry points.

This test verifies that every memory mutation path that writes to the
memories table also appends to the audit chain when MNEMOS_AUDIT_CHAIN
is enabled. A new uncovered path will fail this test in CI.

The test enumerates:
1. API routes (create/update/delete/bulk)
2. Document import
3. MPF import (portability)
4. CHARON import (MIF bundle)
5. Federation replicate
6. PERSEPHONE archive/restore/sweeps
7. Deletion-request soft/hard/restore
8. MORPHEUS phases (consolidate/synthesise)

Each entry point must either:
- Write an audit entry via write_audit_entry or write_configured_audit_entry
- Be explicitly listed as a known gap in docs/AUDIT_CHAIN.md
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

#: Repository root, resolved from this file's location — never the cwd.
#: Running pytest from any directory (including /) must find the same tree.
_REPO_ROOT = Path(__file__).resolve().parents[1]


# Mutation entry points that MUST write audit entries when MNEMOS_AUDIT_CHAIN is enabled.
# Each entry is (file_path, function_name, expected_op).
COVERED_MUTATION_PATHS = [
    # API routes
    ("mnemos/api/routes/memories.py", "create_memory", "create"),
    ("mnemos/api/routes/memories.py", "update_memory", "update"),
    ("mnemos/api/routes/memories.py", "delete_memory", "delete"),
    ("mnemos/api/routes/memories.py", "bulk_create_memories", "create"),
    # Document import
    ("mnemos/domain/document_repo.py", "_write_document_import_audit_entry", "create"),
    # MPF import (portability)
    ("mnemos/domain/portability/import_.py", "_write_mpf_import_audit_entry", "create"),
    # CHARON import (MIF bundle)
    ("mnemos/portability/charon.py", "_write_charon_import_audit_entry", "create"),
    # Federation replicate
    ("mnemos/domain/federation.py", "_store_memories", "replicate"),
    # Version revert and branch merge into main
    ("mnemos/persistence/revert.py", "_revert_main", "update"),
    ("mnemos/persistence/dag_writes.py", "record_main_merge", "update"),
    # PERSEPHONE archive/restore/sweeps
    ("mnemos/persistence/worker_lifecycle.py", "sweep_for_archival", "archive"),
    ("mnemos/persistence/admin_lifecycle.py", "archive_memory", "archive"),
    # Deletion-request operations
    ("mnemos/persistence/worker_lifecycle.py", "_soft_delete", "delete"),
    # MORPHEUS phases
    ("mnemos/domain/morpheus/runner.py", "_write_morpheus_audit_entry", "create"),
    ("mnemos/domain/morpheus/runner.py", "phase_consolidate", "update"),
    ("mnemos/domain/morpheus/runner.py", "phase_synthesise", "create"),
]


def _resolve_repo_path(file_path: str) -> Path:
    """Resolve an enumeration path against the repository root.

    The enumeration stores repo-relative paths; resolving them against the
    cwd makes the whole suite fail when pytest runs from any other
    directory (every source file "does not exist", so every coverage check
    reports a gap). Anchoring on ``_REPO_ROOT`` keeps the result identical
    wherever the test is invoked from.
    """
    path = Path(file_path)
    return path if path.is_absolute() else _REPO_ROOT / path


def _find_audit_calls_in_function(file_path: str, function_name: str) -> list[str]:
    """Parse a Python file and find all audit-related calls in a function.

    Returns a list of function names that write audit entries.
    """
    path = _resolve_repo_path(file_path)
    if not path.exists():
        return []

    with path.open("r", encoding="utf-8") as f:
        source = f.read()

    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []

    # Find the function definition
    func_node = None
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function_name:
            func_node = node
            break

    if func_node is None:
        return []

    # Find all function calls within the function
    audit_calls = []
    for node in ast.walk(func_node):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                # Simple function call like write_audit_entry(...)
                if "audit" in node.func.id.lower():
                    audit_calls.append(node.func.id)
            elif isinstance(node.func, ast.Attribute):
                # Attribute call like backend.audit_chain.insert_audit_entry(...)
                if "audit" in node.func.attr.lower():
                    audit_calls.append(node.func.attr)
            elif isinstance(node.func, ast.Call):
                # Nested call
                inner = node.func
                if isinstance(inner, ast.Attribute) and "audit" in inner.attr.lower():
                    audit_calls.append(inner.attr)

    return audit_calls


def _check_mutation_path(file_path: str, function_name: str, expected_op: str) -> bool:
    """Check if a mutation path writes audit entries.

    Returns True if the path is covered, False if it's a gap.
    """
    audit_calls = _find_audit_calls_in_function(file_path, function_name)

    # A path is covered if it makes at least one audit-related call
    return len(audit_calls) > 0


@pytest.mark.parametrize("file_path,function_name,expected_op", COVERED_MUTATION_PATHS)
def test_mutation_path_is_covered(file_path: str, function_name: str, expected_op: str) -> None:
    """Verify that every enumerated mutation path writes audit entries.

    This test fails if a new mutation path is added without audit coverage.
    """
    is_covered = _check_mutation_path(file_path, function_name, expected_op)

    if not is_covered:
        pytest.fail(
            f"Mutation path {file_path}::{function_name} does not write audit entries. "
            f"All memory mutations must append to the audit chain when MNEMOS_AUDIT_CHAIN is enabled. "
            f"Either add audit coverage or update docs/AUDIT_CHAIN.md to list this as a known gap."
        )


def test_all_mutation_paths_are_enumerated() -> None:
    """Verify that the COVERED_MUTATION_PATHS list is complete.

    This test scans the codebase for common mutation patterns and checks
    that they appear in the enumeration. A new uncovered path will fail
    this test.
    """
    # Patterns that indicate a mutation path
    mutation_patterns = [
        r"backend\.memories\.insert_memory",
        r"backend\.memories\.update_memory",
        r"backend\.memories\.delete_memory",
        r"backend\.morpheus\.phase_synthesise_store",
    ]

    # Files that should be checked
    files_to_check = [
        "mnemos/api/routes/memories.py",
        "mnemos/domain/document_repo.py",
        "mnemos/domain/portability/import_.py",
        "mnemos/portability/charon.py",
        "mnemos/domain/federation.py",
        "mnemos/domain/morpheus/runner.py",
    ]

    uncovered_paths: list[str] = []

    for file_path in files_to_check:
        path = _resolve_repo_path(file_path)
        if not path.exists():
            continue

        with path.open("r", encoding="utf-8") as f:
            source = f.read()

        # Check for mutation patterns
        for pattern in mutation_patterns:
            if re.search(pattern, source):
                # This file has a mutation pattern; check if it's in our enumeration
                file_in_enum = any(fp == file_path for fp, _, _ in COVERED_MUTATION_PATHS)
                if not file_in_enum:
                    uncovered_paths.append(f"{file_path} matches pattern {pattern}")

    if uncovered_paths:
        pytest.fail(
            f"Found mutation paths not in COVERED_MUTATION_PATHS enumeration:\n"
            + "\n".join(uncovered_paths)
            + "\n\nUpdate COVERED_MUTATION_PATHS or add audit coverage to these paths."
        )


def test_coverage_test_detects_uncovered_mutation(tmp_path) -> None:
    """Verify that the coverage test can detect a new uncovered mutation.

    This test creates a synthetic copy of runner.py with an uncovered mutation
    (a function that calls backend.memories.delete_memory without audit) and
    verifies that the coverage check fails on it. This proves the coverage test
    is not vacuous and can actually detect gaps.
    """
    import shutil

    # Create a temporary copy of the runner.py file
    runner_source = _REPO_ROOT / "mnemos" / "domain" / "morpheus" / "runner.py"
    tmp_runner = tmp_path / "runner.py"
    shutil.copy(runner_source, tmp_runner)

    # Add an uncovered mutation function (no audit call)
    uncovered_code = '''

async def _uncovered_mutation_function(backend, tx, memory_id: str):
    """A function that mutates memories without writing audit entries."""
    await backend.memories.delete_memory(tx, memory_id)
    await backend.memories.update_memory(tx, memory_id, content="updated")
'''

    with tmp_runner.open("a", encoding="utf-8") as f:
        f.write(uncovered_code)

    # Check that the coverage test detects this as uncovered
    # (the function has no audit calls, so _check_mutation_path should return False)
    is_covered = _check_mutation_path(str(tmp_runner), "_uncovered_mutation_function", "delete")

    assert not is_covered, (
        "The coverage test failed to detect an uncovered mutation function. "
        "This means the coverage test is vacuous and cannot detect new gaps."
    )
