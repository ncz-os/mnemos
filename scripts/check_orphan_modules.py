#!/usr/bin/env python3
"""Orphan-module guard (backlog: 'Proposed CI check').

A module under ``mnemos/`` or ``scripts/`` that no shipped code imports and no
configuration file names is dead weight: it looks maintained, it is covered
by nothing, and it silently drifts out of the architecture. This guard finds
those orphans and holds a shrink-only ratchet so the set never grows.

How a candidate is found
------------------------
The import graph is built from the AST of every tracked non-test ``.py``
file (``git ls-files``); tests are never counted as importers, so they are
not parsed:

  * absolute imports (``import mnemos.foo``, ``from mnemos.foo import bar``),
  * relative imports (``from . import x``, ``from ..pkg import y``), and
  * in-function imports — the ``ast`` walk does not care about scope, so an
    import nested inside a function or a ``try`` block counts like any other.

Importers are split into *prod* (everything outside ``tests/``) and *test*
(``tests/``). An import from another module under ``mnemos/`` or ``scripts/``
is a prod importer; an import from ``tests/`` is not.

Candidates are every module under ``mnemos/`` and ``scripts/`` with zero prod
importers, minus the package/entry-point files ``__init__.py`` and
``__main__.py`` (they are imported implicitly or are program entry points).

When a candidate still counts as referenced
-------------------------------------------
A candidate is NOT an orphan when any of the following holds:

  1. its dotted name, repository path, or basename appears in a tracked
     non-Python file under ``.github/``, ``.gitlab-ci.yml``, ``Dockerfile*``,
     ``docker-compose*``, ``systemd/``, ``deploy/``, ``Makefile``,
     ``pyproject.toml`` or ``.pre-commit-config.yaml`` — a loose substring
     match, no left anchor (CI invocations, Dockerfiles, systemd units,
     entry points, and console-script table rows all name their target this
     way);
  2. its dotted name, path or basename appears as a string literal inside any
     ``mnemos/`` Python file (dispatch tables, ``importlib.import_module``
     and ``__import__`` calls, lazy route loaders);
  3. it is listed in ``tests/orphan_modules_baseline.json`` under
     ``allow_test_only`` (with a one-line reason) or ``external_api`` (with
     the add-on repository name that consumes it).

Baseline sections
-----------------
``allow_test_only`` is a mapping of module path to a reason (for example a
reference implementation that only tests exercise). ``external_api`` is a
mapping of module path to the add-on repository that consumes it (for
example an add-on repo's compatibility seam). An entry naming a module that
is no longer an orphan is reported as ``STALE`` and the run passes — a
shrink-only ratchet, like ``tests/abc_first_baseline.json``: a count may fall,
never rise.

Exit status
-----------
``0``  every orphan candidate is baselined (or wired).
``1``  one or more NEW orphans, plus the three ways to resolve each one
       (wire it, baseline it with a reason, delete it). Stale baseline
       entries are printed as information only.

Usage:
  python3 scripts/check_orphan_modules.py          # CI: compare vs baseline
  python3 scripts/check_orphan_modules.py --regen  # list the live orphans per section
"""

from __future__ import annotations

import argparse
import ast
import json
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
BASELINE_PATH = REPO / "tests" / "orphan_modules_baseline.json"

#: Trees whose modules are candidates for orphaning.
CANDIDATE_ROOTS = ("mnemos", "scripts")

#: Files that are never candidates: packages are imported implicitly and
#: ``__main__`` is a program entry point reached by running the module.
_EXEMPT_BASENAMES = frozenset({"__init__.py", "__main__.py"})

#: Directory names never walked by the fallback file listing (build output,
#: caches, environments, VCS metadata). Only used when ``git`` has no
#: work-tree top matching the root.
_SKIP_DIRS = frozenset(
    {
        ".git",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        "node_modules",
        ".venv",
        "venv",
        "dist",
        "build",
    }
)

#: Where an orphan candidate's name may appear for it to count as referenced.
#: ``.github`` is a directory; the rest are exact files or path prefixes.
_REFERENCING_DIRS = (".github/", "systemd/", "deploy/")
_REFERENCING_FILES = (
    ".gitlab-ci.yml",
    "Makefile",
    "pyproject.toml",
    ".pre-commit-config.yaml",
)
_REFERENCING_PREFIXES = ("Dockerfile", "docker-compose")

#: Baseline sections, in report order.
BASELINE_SECTIONS = ("allow_test_only", "external_api")


def _iter_tracked_files(root: Path) -> list[str]:
    """Repository-relative paths of every tracked file, from ``git ls-files``.

    Tracks the index (what the repository actually contents), not untracked
    scratch files an operator happens to leave in the working tree. Falls
    back to an rglob walk when ``root`` is not itself the top of a git work
    tree or ``git`` is unavailable — a fixture repo built by a test without
    ``git init`` still has to work, and a root nested inside some other
    checkout must not silently read the enclosing repo's index.
    """
    try:
        top = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=root,
            capture_output=True,
            check=True,
            text=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        top = ""
    if top and Path(top).resolve() == root.resolve():
        proc = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=root,
            capture_output=True,
            check=True,
            text=True,
        )
        return sorted(rel for rel in proc.stdout.split("\0") if rel)
    return sorted(
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file() and not any(part in _SKIP_DIRS for part in path.relative_to(root).parts)
    )


def _dotted_name(rel: str) -> str:
    """``mnemos/api/foo.py`` -> ``mnemos.api.foo`` (``__init__`` collapses)."""
    parts = rel[:-3].split("/")
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _is_candidate(rel: str) -> bool:
    """A module under mnemos/ or scripts/ that is not an exempt name."""
    first = rel.split("/", 1)[0]
    if first not in CANDIDATE_ROOTS:
        return False
    name = rel.rsplit("/", 1)[-1]
    return name not in _EXEMPT_BASENAMES


def _is_test_file(rel: str) -> bool:
    return rel.startswith("tests/")


def _string_literals(tree: ast.AST) -> list[str]:
    """Every string constant in a parsed module (dispatch tables included)."""
    out: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            out.append(node.value)
    return out


def _package_of(rel: str) -> list[str]:
    """The dotted package parts a module's relative imports resolve against.

    A package's ``__init__.py`` and a module both live in the directory
    above the file, so the package is every path component but the file name
    (with the ``.py`` extension dropped).
    """
    return rel[:-3].split("/")[:-1]


def _imported_modules(rel: str, tree: ast.AST) -> set[str]:
    """Dotted names this module imports, absolute, relative and nested.

    ``ast.walk`` descends into function bodies and ``try`` blocks, so an
    in-function lazy import counts exactly like a module-level one.

    A relative import is resolved against the importing module's own
    package (``level=1``); each further dot climbs one parent.

    For ``from pkg import name`` the resolved targets are both ``pkg`` and
    ``pkg.name``: ``name`` may be a symbol living in ``pkg`` (importing
    ``pkg`` counts) or a submodule of ``pkg`` (importing ``pkg.name``
    counts). Both are recorded and the graph canonicalizes them against the
    known module paths.
    """
    package_parts = _package_of(rel)
    targets: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                targets.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                climb = node.level - 1
                parts = package_parts[: len(package_parts) - climb] if climb else list(package_parts)
                prefix = ".".join(parts)
                resolved = f"{prefix}.{base}" if prefix and base else (base or prefix)
            else:
                resolved = base
            if not resolved:
                continue
            targets.add(resolved)
            for alias in node.names:
                if alias.name != "*":
                    targets.add(f"{resolved}.{alias.name}")
    return targets


def _resolve_import(target: str, packages: set[str], modules: set[str]) -> set[str]:
    """The repository module dotted names an imported dotted name pins down.

    ``target`` is a dotted name an import statement names. It can be:

      * a module (``mnemos.api.routes.health``) — that module is imported;
      * a symbol inside a module (``mnemos.api.routes.health.router``) —
        the longest module prefix of the target is the one imported;
      * a package (``mnemos.api.routes``) — the package is imported, not its
        children: a bare package import only guarantees ``__init__`` ran,
        while any child module is referenced explicitly by name.

    A package import *does* mean every direct child of the package is
    reachable as an attribute of the package, but a child module that no
    code in the tree ever names is not "referenced" — Python only loads a
    child submodule when something names it. The rule here is the same one
    the orphan question asks: was the module's name written down?
    """
    if target in modules:
        return {target}
    if target in packages:
        return set()
    # Longest module/package prefix: ``pkg.mod.symbol`` imports ``pkg.mod``.
    parts = target.split(".")
    for end in range(len(parts) - 1, 0, -1):
        prefix = ".".join(parts[:end])
        if prefix in modules:
            return {prefix}
        if prefix in packages:
            return set()
    return set()


def scan(root: Path) -> dict[str, object]:
    """Build the import graph and return the orphan candidates.

    Returns a dict with:
      ``paths``      repo-relative path -> dotted name for every .py file
      ``orphans``    sorted list of candidate paths with zero prod importers
      ``importers``  path -> sorted list of prod importer paths (diagnostics)
    """
    tracked = _iter_tracked_files(root)
    py_files = [rel for rel in tracked if rel.endswith(".py")]

    # Only non-test files need their AST parsed: tests are never counted and
    # their string literals are not part of the referencing blob (only
    # mnemos/ string literals are). Skipping them keeps the run within the
    # CI time budget on a large suite.
    paths: dict[str, str] = {rel: _dotted_name(rel) for rel in py_files}
    trees: dict[str, ast.AST] = {}
    for rel in py_files:
        if _is_test_file(rel):
            continue
        path = root / rel
        try:
            source = path.read_text(encoding="utf-8", errors="replace")
            trees[rel] = ast.parse(source, filename=str(path))
        except (OSError, SyntaxError):
            # An unparseable file cannot declare imports; it is still a
            # candidate (a syntax error is caught by ruff earlier anyway).
            continue

    dotted_to_paths: dict[str, set[str]] = {}
    for rel, dotted in paths.items():
        dotted_to_paths.setdefault(dotted, set()).add(rel)

    # Package dotted names are the ``__init__.py`` modules; ``modules`` is
    # every other module. The two sets are what ``_resolve_import``
    # canonicalizes an import target against.
    packages = {_dotted_name(rel) for rel in py_files if rel.endswith("/__init__.py")}
    modules = set(dotted_to_paths) - packages

    prod_importers: dict[str, set[str]] = {}
    for rel, tree in trees.items():
        for target in _imported_modules(rel, tree):
            for module in _resolve_import(target, packages, modules):
                for imported_path in dotted_to_paths.get(module, ()):
                    if imported_path != rel:
                        prod_importers.setdefault(imported_path, set()).add(rel)

    candidates = [rel for rel in paths if _is_candidate(rel)]
    orphans = sorted(rel for rel in candidates if rel not in prod_importers)

    referencing_text = _referencing_text(root, tracked, trees)

    # A candidate still counts as referenced if its name appears in the
    # referencing config files or as a string literal in a mnemos/ module.
    remaining: list[str] = []
    for rel in orphans:
        names = _reference_names(rel, paths[rel])
        if any(_appears(name, referencing_text) for name in names):
            continue
        remaining.append(rel)

    return {
        "paths": paths,
        "orphans": remaining,
        "importers": {rel: sorted(prod_importers.get(rel, ())) for rel in paths},
    }


def _reference_names(rel: str, dotted: str) -> list[str]:
    """The names an orphan can be referred to by: dotted, path, basename."""
    basename = rel.rsplit("/", 1)[-1]
    return [dotted, rel, basename]


def _referencing_text(root: Path, tracked: list[str], trees: dict[str, ast.AST]) -> str:
    """One blob of everything that can reference a module by name.

    Non-Python config files that can name a module (CI, containers, systemd,
    deploy units, build config) plus the string literals of every ``mnemos/``
    module (dispatch tables, importlib calls). A loose substring search over
    this blob — no left anchor — is the "appears" test.
    """
    parts: list[str] = []
    for rel in tracked:
        if rel.endswith(".py"):
            continue
        if not _is_referencing_config(rel):
            continue
        try:
            parts.append((root / rel).read_text(encoding="utf-8", errors="replace"))
        except OSError:
            continue
    for rel, tree in trees.items():
        if rel.startswith("mnemos/"):
            parts.extend(_string_literals(tree))
    return "\n".join(parts)


def _is_referencing_config(rel: str) -> bool:
    if rel in _REFERENCING_FILES:
        return True
    if any(rel.startswith(prefix) for prefix in _REFERENCING_DIRS):
        return True
    base = rel.rsplit("/", 1)[-1]
    return any(base.startswith(prefix) for prefix in _REFERENCING_PREFIXES)


def _appears(name: str, blob: str) -> bool:
    """Loose substring test: the name appears anywhere in the blob."""
    return name in blob


def _load_baseline(path: Path) -> dict[str, dict[str, str]]:
    """Read the baseline into ``{section: {module_path: note}}``."""
    if not path.is_file():
        return {section: {} for section in BASELINE_SECTIONS}
    data = json.loads(path.read_text(encoding="utf-8"))
    return {section: {str(k): str(v) for k, v in (data.get(section) or {}).items()} for section in BASELINE_SECTIONS}


def _line_count(root: Path, rel: str) -> int:
    try:
        return len((root / rel).read_text(encoding="utf-8", errors="replace").splitlines())
    except OSError:
        return 0


def check(root: Path, baseline_path: Path) -> int:
    """Compare the live orphan set against the baseline; 0 = pass."""
    scanned = scan(root)
    orphans: list[str] = scanned["orphans"]  # type: ignore[assignment]
    baseline = _load_baseline(baseline_path)

    baselined: set[str] = set()
    for section in BASELINE_SECTIONS:
        baselined.update(baseline[section])

    new_orphans = sorted(rel for rel in orphans if rel not in baselined)
    stale: list[str] = []
    for section in BASELINE_SECTIONS:
        for rel in sorted(baseline[section]):
            if rel not in orphans:
                stale.append(rel)

    for rel in orphans:
        if rel in baselined:
            tag = "baselined"
        else:
            tag = "NEW"
        print(f"  {rel} ({_line_count(root, rel)} lines) — {tag}")

    if stale:
        print("\nStale baseline entries (information only; the ratchet shrinks, never grows):")
        for rel in stale:
            print(f"  STALE: {rel} — no longer an orphan; drop the entry to record the shrink")

    if new_orphans:
        print("\nOrphan-module guard FAILED — unreferenced modules under mnemos/ or scripts/:")
        for rel in new_orphans:
            lines = _line_count(root, rel)
            print(f"  NEW orphan: {rel} ({lines} lines)")
            print(f"    resolve one of three ways:")
            print(
                f"      - wire it: import {scanned['paths'][rel]} from production code, or name it in a CI/deploy config"
            )
            print(f"      - baseline it: add {rel} to tests/orphan_modules_baseline.json with a one-line reason")
            print(f"      - delete it: remove the module from the tree")
        return 1

    print(
        f"Orphan-module guard passed: {len(orphans)} orphan candidate(s), "
        f"{len(orphans) - len(new_orphans)} baselined, 0 new."
    )
    return 0


def regen(root: Path, baseline_path: Path) -> int:
    """Print the live orphan set grouped for baseline editing (non-destructive).

    The baseline carries hand-written notes (a reason per ``allow_test_only``
    entry, the consuming add-on repo per ``external_api`` entry), so a regen
    never invents them: it reports what is live and leaves the file alone.
    """
    scanned = scan(root)
    orphans: list[str] = scanned["orphans"]  # type: ignore[assignment]
    baseline = _load_baseline(baseline_path)
    for section in BASELINE_SECTIONS:
        print(f"[{section}]")
        for rel in orphans:
            note = baseline[section].get(rel)
            print(f"  {rel}: {note if note else '(add a one-line note)'}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Orphan-module guard.")
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="repository root to scan (default: this script's repo root)",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="baseline file (default: tests/orphan_modules_baseline.json)",
    )
    parser.add_argument(
        "--regen",
        action="store_true",
        help="report the live orphan set grouped by baseline section (non-destructive)",
    )
    args = parser.parse_args(argv)

    root = (args.root or REPO).resolve()
    baseline_path = (args.baseline or (root / "tests" / "orphan_modules_baseline.json")).resolve()
    if args.regen:
        return regen(root, baseline_path)
    if not baseline_path.is_file():
        print(
            f"Orphan-module guard FAILED — baseline {baseline_path} is missing. "
            "Create it with tests/orphan_modules_baseline.json before running the guard."
        )
        return 1
    return check(root, baseline_path)


if __name__ == "__main__":
    sys.exit(main())
