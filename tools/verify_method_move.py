#!/usr/bin/env python3
"""AST-level verifier for the v7 Feature 3/5 mechanical large-file split.

Confirms that a class or method moved from ``mnemos/persistence/oracle.py``
into ``mnemos/persistence/oracle_audit.py`` is byte-identical modulo
location. The comparison uses ``ast.dump`` on the function/class node, so
indentation differences from re-nesting are tolerated but any syntactic
change (different statements, arguments, decorators, default
values, etc.) is caught.

Why AST and not raw bytes?
    The moved symbol changes its nesting level: a method defined inside
    ``OracleBackend`` ends up inside ``OracleAuditJournalMixin``, and the
    latter ends up at module top level inside ``oracle_audit.py``. That
    shifts the indentation of every line by 4 or 8 spaces. A raw byte
    comparison would flag the move itself as a diff. AST comparison
    ignores whitespace/indent by definition and only flags real changes.

Usage (single symbol)::

    python tools/verify_method_move.py \
        --before 2a1356b^ \
        --before-file mnemos/persistence/oracle.py \
        --after-file mnemos/persistence/oracle_audit.py \
        --symbol OracleAuditChainRepository

Usage (summary across the split symbols and shared helpers)::

    python tools/verify_method_move.py --report

This is a structural guard, not a proof of runtime equivalence: dynamic imports,
transitive dependency changes, monkeypatching, and metaclass behavior need tests.

Exit code is 0 if every check passes and nonzero if a structural or direct-binding
difference is detected (or if a symbol cannot be located in either the BEFORE
or AFTER tree, which would itself be a bug).

The default ``--before`` is ``2a1356b^`` (the parent of the split commit).
For diffing against an older ref, pass ``--before <ref>`` explicitly. If
the split is uncommitted in your working tree, pass ``--before HEAD`` so
the BEFORE tree is the last committed snapshot rather than the split
commit itself.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import subprocess
import builtins
import symtable
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


# ---------------------------------------------------------------------------
# Default symbol catalog for the v7 Feature 3/5 split.
# ---------------------------------------------------------------------------
# Each entry pins exactly where the symbol lives in the BEFORE and AFTER
# trees. ``before_class`` and ``after_class`` let us disambiguate methods
# that have the same simple name in more than one class. ``None`` means
# "top-level in the file". ``after_file`` is relative to the repo root.

REPO_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_SYMBOLS: tuple[dict, ...] = (
    {
        "symbol": "OracleAuditChainRepository",
        "before_file": "mnemos/persistence/oracle.py",
        "after_file": "mnemos/persistence/oracle_audit.py",
        "before_class": None,
        "after_class": None,
    },
    {
        "symbol": "create_journal_entry",
        "before_file": "mnemos/persistence/oracle.py",
        "after_file": "mnemos/persistence/oracle_audit.py",
        "before_class": "OracleBackend",
        "after_class": "OracleAuditJournalMixin",
    },
    {
        "symbol": "list_journal_entries",
        "before_file": "mnemos/persistence/oracle.py",
        "after_file": "mnemos/persistence/oracle_audit.py",
        "before_class": "OracleBackend",
        "after_class": "OracleAuditJournalMixin",
    },
    {
        "symbol": "delete_journal_entry",
        "before_file": "mnemos/persistence/oracle.py",
        "after_file": "mnemos/persistence/oracle_audit.py",
        "before_class": "OracleBackend",
        "after_class": "OracleAuditJournalMixin",
    },
)


# Shared driver helpers were also extracted to break the module import cycle.
DEFAULT_SYMBOLS += tuple(
    {
        "symbol": name,
        "before_file": "mnemos/persistence/oracle.py",
        "after_file": "mnemos/persistence/oracle_helpers.py",
        "before_class": None,
        "after_class": None,
    }
    for name in ("_call", "_conn_from_tx", "_materialize_value", "_row_to_dict", "_fetch_all_dicts")
)

# Reviewed post-split edits. Each entry pins the complete current AST (and,
# where needed, a changed direct binding) by SHA-256. This keeps the move
# check strict: any further edit requires a deliberate review and an updated
# fingerprint. Reasons record why the post-split change was made.
REVIEWED_DIVERGENCES = {
    "OracleAuditChainRepository": {
        "after_ast_sha256": "776caa89c13c48f9003180e931fa430421b658c16e1ce3c8d23a18e2b8e85a4b",
        "allowed_binding_sha256": {
            "AuditChainRepository": "582bb1288236a0417670ceff12bc76493644eb0abe204bef07c42f21f989a94d",
        },
        "reason": "Include the actor column in audit-chain reads to match the actor-aware schema and row projection; resolve the repository base from the extracted base module.",
    },
    "_materialize_value": {
        "after_ast_sha256": "e6ae76ed9ce13079e26b8b25df024b8d862bc08de9e0bb973820496f85ccf8ea",
        "reason": "Normalize docstring quote style during later helper maintenance; executable statements are unchanged.",
    },
    "_row_to_dict": {
        "after_ast_sha256": "bf4c5b36b79b8de971acb57fb01453fc13271dfc10e59b857bab1a8be694c67f",
        "allowed_binding_sha256": {
            "_materialize_value": "708bcb115767a5f99c7a852472b2ebca2f17979055d49847faab946576c55a11",
        },
        "reason": "Resolve the shared helper from oracle_helpers after _materialize_value received its reviewed documentation edit.",
    },
}


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# AST helpers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SymbolLocation:
    """A resolved (file, class, name) pointer into an AST tree."""

    file: Path
    enclosing_class: str | None
    name: str

    def short(self) -> str:
        if self.enclosing_class is None:
            return f"{self.file.name}::{self.name}"
        return f"{self.file.name}::{self.enclosing_class}.{self.name}"


def _read_git_file(ref: str, repo_relative_path: str) -> str:
    """Return the contents of ``repo_relative_path`` at git ``ref``."""
    out = subprocess.run(
        ["git", "show", f"{ref}:{repo_relative_path}"],
        cwd=str(REPO_ROOT),
        check=True,
        capture_output=True,
        text=True,
    )
    return out.stdout


def _parse(path: Path, source: str | None = None) -> ast.Module:
    text = source if source is not None else path.read_text(encoding="utf-8")
    return ast.parse(text, filename=str(path))


def _find_class(tree: ast.Module, name: str) -> ast.ClassDef:
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    raise LookupError(f"class {name!r} not found at module top level")


def _find_top_level(tree: ast.Module, name: str) -> ast.ClassDef | ast.FunctionDef:
    for node in tree.body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    raise LookupError(f"top-level {name!r} not found")


def _find_method(cls: ast.ClassDef, name: str) -> ast.FunctionDef:
    for node in cls.body:
        # Both ``def`` and ``async def`` show up in the AST. ``async def``
        # is *not* a subclass of ``FunctionDef`` (PEP 492 made it a sibling),
        # so check both explicitly.
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return node
    raise LookupError(f"method {name!r} not found on class {cls.name!r}")


def _find_in_tree(
    tree: ast.Module,
    *,
    name: str,
    enclosing_class: str | None,
) -> ast.AST:
    """Locate ``name`` inside ``tree`` at the requested scope, or raise.

    Used by the absence-from-source check: it MUST raise ``LookupError``
    when the symbol is absent (so the caller treats that as PASS).
    """
    if enclosing_class is None:
        return _find_top_level(tree, name)
    cls = _find_class(tree, enclosing_class)
    return _find_method(cls, name)


def _resolve(
    *,
    label: str,
    tree: ast.Module,
    file: Path,
    name: str,
    enclosing_class: str | None,
) -> tuple[ast.AST, SymbolLocation]:
    if enclosing_class is None:
        node = _find_top_level(tree, name)
        loc = SymbolLocation(file=file, enclosing_class=None, name=name)
    else:
        cls = _find_class(tree, enclosing_class)
        node = _find_method(cls, name)
        loc = SymbolLocation(file=file, enclosing_class=enclosing_class, name=name)
    return node, loc


def _dump(node: ast.AST) -> str:
    """Stable, whitespace/indent-insensitive dump of an AST node.

    We deliberately use the default ``ast.dump`` (no
    ``include_attributes=True``) so that ``lineno``/``col_offset`` are not
    part of the comparison. The structural fingerprint is identical for
    nodes that are syntactically identical regardless
    of their position in the file or their indentation level.
    """
    return ast.dump(node, annotate_fields=True, indent=2)


def _global_names(node):
    table = symtable.symtable(ast.unparse(node), "<moved>", "exec")
    names = set()

    def walk(scope):
        for symbol in scope.get_symbols():
            if symbol.is_referenced() and symbol.is_global():
                names.add(symbol.get_name())
        for child in scope.get_children():
            walk(child)

    walk(table)
    return names - {getattr(node, "name", "")}


def _binding(name, tree, file, ref, seen=()):
    """Resolve local import re-exports without importing application code."""
    key = (file, name)
    if key in seen:
        return ("cycle", name)
    for stmt in reversed(tree.body):
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and stmt.name == name:
            return ("definition", _dump(stmt))
        if isinstance(stmt, (ast.Assign, ast.AnnAssign)):
            targets = stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
            if any(isinstance(t, ast.Name) and t.id == name for t in targets):
                return ("value", _dump(stmt.value) if stmt.value else "None")
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                if (alias.asname or alias.name.split(".")[0]) == name:
                    return ("module", alias.name)
        if isinstance(stmt, ast.ImportFrom):
            for alias in stmt.names:
                if (alias.asname or alias.name) != name:
                    continue
                module = stmt.module or ""
                if stmt.level:
                    parts = Path(file).parent.parts
                    module = ".".join((*parts[: len(parts) - stmt.level + 1], module))
                local = module.replace(".", "/") + ".py"
                try:
                    source = _read_git_file(ref, local) if ref else (REPO_ROOT / local).read_text()
                except (subprocess.CalledProcessError, OSError):
                    return ("import", module, alias.name)
                return _binding(alias.name, ast.parse(source), local, ref, (*seen, key))
    if name in vars(builtins):
        return ("builtin", name)
    return ("unresolved", name)


def _binding_differences(node, before_tree, after_tree, before_file, after_file, before_ref):
    differences = []
    for name in sorted(_global_names(node)):
        before = _binding(name, before_tree, before_file, before_ref)
        after = _binding(name, after_tree, after_file, None)
        if before != after or before[0] == "unresolved":
            differences.append(name)
    # Zero-argument super and __class__ depend on the enclosing class cell.
    if "super" in _global_names(node) or any(isinstance(n, ast.Name) and n.id == "__class__" for n in ast.walk(node)):
        differences.append("class closure requires runtime verification")
    return differences


# ---------------------------------------------------------------------------
# Per-symbol check
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CheckResult:
    symbol: str
    before_loc: SymbolLocation
    after_loc: SymbolLocation
    passed: bool
    detail: str = ""


def check_symbol(
    *,
    symbol: str,
    before_ref: str,
    before_file: str,
    after_file: str,
    before_class: str | None,
    after_class: str | None,
) -> CheckResult:
    before_path = REPO_ROOT / before_file
    after_path = REPO_ROOT / after_file

    # BEFORE: pull from git history.
    try:
        before_src = _read_git_file(before_ref, before_file)
    except subprocess.CalledProcessError as exc:
        return CheckResult(
            symbol=symbol,
            before_loc=SymbolLocation(file=before_path, enclosing_class=before_class, name=symbol),
            after_loc=SymbolLocation(file=after_path, enclosing_class=after_class, name=symbol),
            passed=False,
            detail=(f"could not read {before_ref}:{before_file} from git: {exc.stderr.strip() or exc}"),
        )

    before_tree = _parse(before_path, source=before_src)
    after_tree = _parse(after_path)

    try:
        before_node, before_loc = _resolve(
            label="before",
            tree=before_tree,
            file=before_path,
            name=symbol,
            enclosing_class=before_class,
        )
    except LookupError as exc:
        return CheckResult(
            symbol=symbol,
            before_loc=SymbolLocation(file=before_path, enclosing_class=before_class, name=symbol),
            after_loc=SymbolLocation(file=after_path, enclosing_class=after_class, name=symbol),
            passed=False,
            detail=f"BEFORE lookup failed: {exc}",
        )

    try:
        after_node, after_loc = _resolve(
            label="after",
            tree=after_tree,
            file=after_path,
            name=symbol,
            enclosing_class=after_class,
        )
    except LookupError as exc:
        return CheckResult(
            symbol=symbol,
            before_loc=before_loc,
            after_loc=SymbolLocation(file=after_path, enclosing_class=after_class, name=symbol),
            passed=False,
            detail=f"AFTER lookup failed: {exc}",
        )

    before_dump = _dump(before_node)
    after_dump = _dump(after_node)
    reviewed = REVIEWED_DIVERGENCES.get(symbol)
    reviewed_details: list[str] = []

    if before_dump != after_dump:
        if reviewed is None or _sha256(after_dump) != reviewed["after_ast_sha256"]:
            # Build a compact diff hint that points to the first divergence so a
            # reviewer can eyeball the change without diffing the full AST dump.
            diff_hint = _first_diff_hint(before_dump, after_dump)
            return CheckResult(
                symbol=symbol,
                before_loc=before_loc,
                after_loc=after_loc,
                passed=False,
                detail=f"AST bodies differ; first divergence: {diff_hint}",
            )
        reviewed_details.append(f"reviewed divergence: {reviewed['reason']}")

    changed_bindings = _binding_differences(before_node, before_tree, after_tree, before_file, after_file, before_ref)
    if changed_bindings:
        allowed = reviewed.get("allowed_binding_sha256", {}) if reviewed else {}
        if set(changed_bindings) != set(allowed):
            return CheckResult(
                symbol,
                before_loc,
                after_loc,
                False,
                "changed or unresolved global bindings: " + ", ".join(changed_bindings),
            )
        actual = {
            name: _sha256(repr(_binding(name, after_tree, after_file, None)))
            for name in changed_bindings
        }
        if actual != allowed:
            return CheckResult(
                symbol,
                before_loc,
                after_loc,
                False,
                "reviewed binding fingerprint changed: " + ", ".join(changed_bindings),
            )
        reviewed_details.append(f"reviewed binding change: {reviewed['reason']}")

    # Stronger guarantee for the mechanical split: the moved symbol must
    # also be ABSENT from its OLD location in the post-split ``oracle.py``.
    # If a reviewer accidentally reintroduces it (e.g. a half-applied
    # cherry-pick) we want a hard FAIL, not a silent PASS. Only the
    # catalog entries for the ``oracle.py`` move have a meaningful
    # ``before_file`` to check against; skips for other shapes are
    # accepted via ``post_split_file=None`` at the call site.
    if before_file == after_file:
        # Same file — the absence check is redundant (and would always
        # pass since we just resolved the symbol at this exact location).
        absence_detail = "absence-from-source check skipped (before==after file)"
    else:
        post_split_path = REPO_ROOT / before_file
        post_split_tree = _parse(post_split_path)
        try:
            _find_in_tree(
                post_split_tree,
                name=symbol,
                enclosing_class=before_class,
            )
        except LookupError:
            absence_detail = (
                f"and symbol correctly absent from post-split {before_file} at {before_class or 'top level'}"
            )
        else:
            return CheckResult(
                symbol=symbol,
                before_loc=before_loc,
                after_loc=after_loc,
                passed=False,
                detail=(
                    f"moved symbol still present at its OLD location in "
                    f"{before_file} ({before_class or 'top level'}.{symbol}); "
                    f"a mechanical move requires the symbol to be REMOVED from the source."
                ),
            )

    return CheckResult(
        symbol=symbol,
        before_loc=before_loc,
        after_loc=after_loc,
        passed=True,
        detail=("AST and direct global bindings match; " if not reviewed_details else "; ".join(reviewed_details) + "; ")
        + "runtime behavior still requires tests; " + absence_detail,
    )


def _first_diff_hint(before: str, after: str, *, context: int = 60) -> str:
    """Return the first ~``context`` chars around the first byte-level diff."""
    n = min(len(before), len(after))
    for i in range(n):
        if before[i] != after[i]:
            start = max(0, i - context // 2)
            end = min(n, i + context // 2)
            b = before[start:end].replace("\n", "\\n")
            a = after[start:end].replace("\n", "\\n")
            return f"byte {i}; BEFORE=…{b!r}…; AFTER=…{a!r}…"
    # One side is a prefix of the other.
    if len(before) != len(after):
        i = n
        start = max(0, i - context // 2)
        end = min(max(len(before), len(after)), i + context // 2)
        b = before[start:end].replace("\n", "\\n")
        a = after[start:end].replace("\n", "\\n")
        return f"length differs (before={len(before)} after={len(after)}); BEFORE=…{b!r}…; AFTER=…{a!r}…"
    return "(no diff found — should not happen)"


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _format_result(result: CheckResult) -> str:
    status = "PASS" if result.passed else "FAIL"
    return (
        f"[{status}] {result.symbol}\n"
        f"    before: {result.before_loc.short()}\n"
        f"    after:  {result.after_loc.short()}\n"
        f"    detail: {result.detail}"
    )


def _run_all(before_ref: str) -> Iterable[CheckResult]:
    for entry in DEFAULT_SYMBOLS:
        yield check_symbol(before_ref=before_ref, **entry)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Verify that symbols moved out of mnemos/persistence/oracle.py "
            "into mnemos/persistence/oracle_audit.py are AST-identical."
        )
    )
    parser.add_argument(
        "--before",
        default="2a1356b^",
        help=(
            "Git ref for the BEFORE tree (default: 2a1356b^, i.e. the parent "
            "of the split commit). The verifier is designed to compare the "
            "post-split source (read from disk / index) against the "
            "pre-split source pulled from git history. HEAD itself is the "
            "AFTER tree once the split commit is checked in, so the parent "
            "commit is what you want. Pass an older ref to diff against an "
            "explicit historical revision, or pass HEAD explicitly if you "
            "have an unusual workflow where the split is uncommitted."
        ),
    )
    parser.add_argument(
        "--before-file",
        help=("Repo-relative path of the BEFORE source file (read from git)."),
    )
    parser.add_argument(
        "--after-file",
        help=("Repo-relative path of the AFTER source file (read from disk)."),
    )
    parser.add_argument(
        "--symbol",
        help="Name of the class or method to verify.",
    )
    parser.add_argument(
        "--symbol-class",
        default=None,
        help=(
            "Enclosing class name when --symbol is a method (single-symbol "
            "mode). Default: search both BEFORE and AFTER with the same "
            "class name. To handle a class rename during the move, also "
            "pass --after-symbol-class."
        ),
    )
    parser.add_argument(
        "--after-symbol-class",
        default=None,
        help=("Enclosing class name on the AFTER side, if different from --symbol-class. Single-symbol mode only."),
    )
    parser.add_argument(
        "--report",
        action="store_true",
        help=(
            "Run every default symbol in the v7 Feature 3/5 catalog and "
            "print a summary. Returns nonzero if any symbol fails."
        ),
    )

    args = parser.parse_args(argv)

    if args.report:
        results = list(_run_all(before_ref=args.before))
        for r in results:
            print(_format_result(r))
        failed = [r for r in results if not r.passed]
        passed = [r for r in results if r.passed]
        print()
        print(f"summary: {len(passed)} passed, {len(failed)} failed (out of {len(results)})")
        return 0 if not failed else 1

    # Single-symbol mode requires the four positional fields.
    missing = [
        name
        for name, val in (
            ("--before-file", args.before_file),
            ("--after-file", args.after_file),
            ("--symbol", args.symbol),
        )
        if not val
    ]
    if missing:
        parser.error(f"single-symbol mode requires: {', '.join(missing)}; or pass --report to run all default symbols.")

    result = check_symbol(
        symbol=args.symbol,
        before_ref=args.before,
        before_file=args.before_file,
        after_file=args.after_file,
        before_class=args.symbol_class,
        after_class=args.after_symbol_class or args.symbol_class,
    )
    print(_format_result(result))
    return 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
