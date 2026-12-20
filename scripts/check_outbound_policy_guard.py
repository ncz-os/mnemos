#!/usr/bin/env python3
"""Outbound HTTP policy guard (CROSS-T23).

``mnemos/core/safe_http.py`` defines two named trust classes for every
outbound HTTP call:

  * ``WEBHOOK_POLICY`` / ``FEDERATION_POLICY`` — an **untrusted peer**
    (a subscriber URL, a federation peer). The URL is validated and its
    DNS pinned per call, redirects are never followed, and the body is
    read under a byte bound counted over the decoded bytes.
  * ``PROVIDER_POLICY`` — an **operator-configured endpoint** (an
    embedding, rerank or compression provider). It is not fenced as a
    peer; the response body is still bounded.

This guard keeps that split real. It scans every ``.py`` file under
``mnemos/`` (tests, docs and the retired services scaffold excluded) and
reports an ``httpx.AsyncClient`` built outside
``mnemos/core/safe_http.py``:

  * construction inside one of the named policy factories in
    ``mnemos/core/safe_http.py`` (``make_untrusted_client``,
    ``make_provider_client``, ``make_safe_client``) is the implementation
    of the policies — never a violation;
  * every other construction is one: a factory elsewhere that has not
    named itself in the policy module, or a call site (route, worker,
    scheduler) that has not said which policy it obeys.

Additional fences on the same files:

  * ``WEBHOOK_POLICY.accept_encoding`` (identity) must be the encoding
    the webhook client asks for — a webhook that transparently decodes
    would store decompression output rather than the peer's bytes;
  * a webhook/federation client must not be built with
    ``follow_redirects=True``: a redirect would carry the credential
    carrier to an origin the pin and validation never approved.

The guard is a **ratchet**, like ``scripts/check_abc_first_guard.py``:
the committed baseline ``tests/outbound_policy_baseline.json`` records
every already-known construction and every already-known violation. The
check FAILS when:

  * a file gains a construction it did not have in the baseline (a NEW
    call site must be a policy factory or state its policy);
  * an in-baseline violation count goes UP;
  * a baseline entry names a file that no longer has the construction
    (a dropped entry is a hand-edit that un-checks a file — prune it
    explicitly).

A count that goes DOWN never fails. Pruning is explicit, exactly as in
the ABC guard: re-run with ``--prune FILE...`` so the removal shows up
as a reviewable diff line in the baseline's ``pruned`` ledger.

Usage:
  python3 scripts/check_outbound_policy_guard.py          # CI: compare vs baseline
  python3 scripts/check_outbound_policy_guard.py --regen  # rewrite the baseline
  python3 scripts/check_outbound_policy_guard.py --prune mnemos/x.py  # ...and acknowledge
"""

from __future__ import annotations

import argparse
import ast
import json
from pathlib import Path
import sys
from typing import Dict, List, Iterable

REPO = Path(__file__).resolve().parents[1]
BASELINE_PATH = REPO / "tests" / "outbound_policy_baseline.json"

#: Directories never scanned: tests and docs do not ship, the persistence
#: layer has no outbound HTTP, and the retired services scaffold is
#: excluded from ruff and the ABC guard for the same reason.
_SKIP_DIRS = frozenset(
    {
        "tests",
        "docs",
        "archive",
        "venv",
        ".venv",
        "dist",
        "build",
        "services",
        "node_modules",
        ".pytest_cache",
        "__pycache__",
    }
)

#: The module that owns the policy layer. Client construction here IS the
#: implementation of the policies, so it is never a violation.
POLICY_MODULE = "mnemos/core/safe_http.py"

#: The named factories in :data:`POLICY_MODULE` that build a client, plus
#: the shared builder they call. Only these functions inside the policy
#: module serve a policy by construction; a ``make_*`` name elsewhere does
#: not, and an unnamed helper inside the module still must be reported.
_POLICY_MODULE_FUNCTIONS = frozenset(
    {"make_untrusted_client", "make_provider_client", "make_safe_client", "_build_client"}
)

_REDIRECT_KWARG = "follow_redirects"


class Finding:
    """One ``httpx.AsyncClient`` construction or one broken fence."""

    __slots__ = ("line", "kind", "detail")

    def __init__(self, line: int, kind: str, detail: str) -> None:
        self.line = line
        self.kind = kind
        self.detail = detail

    def as_dict(self) -> Dict[str, object]:
        return {"line": self.line, "kind": self.kind, "detail": self.detail}

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        return f"Finding({self.line}, {self.kind!r}, {self.detail!r})"


def _is_unpoliced_client(node: ast.AST, imports: dict[str, str]) -> bool:
    """True for a call that constructs an httpx AsyncClient directly.

    Matches ``httpx.AsyncClient(...)``, ``AsyncClient(...)`` (a from-import)
    and ``httpx.AsyncClient`` behind an alias only when the call's func is
    a bare name or a single attribute. A factory call (``make_*_client``)
    does not match because its name is not ``AsyncClient``.
    """
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    if isinstance(func, ast.Attribute):
        # Resolve alias: httpx.AsyncClient or h.AsyncClient
        base_name = func.value.id if isinstance(func.value, ast.Name) else None
        if base_name and imports.get(base_name) == "httpx":
            return func.attr == "AsyncClient"
        # Direct httpx.AsyncClient
        if isinstance(func.value, ast.Name) and func.value.id == "httpx":
            return func.attr == "AsyncClient"
        return False
    if isinstance(func, ast.Name):
        # Resolve alias: from httpx import AsyncClient as C
        if imports.get(func.id) == "AsyncClient":
            return True
        return func.id == "AsyncClient"
    return False


def _enclosing_function_name(ancestors: Iterable[ast.AST]) -> str | None:
    """Name of the innermost function enclosing a node, if any."""
    for ancestor in reversed(list(ancestors)):
        if isinstance(ancestor, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return ancestor.name
    return None


def _classify(node: ast.Call, ancestors: List[ast.AST], path: Path) -> str | None:
    """Return a violation kind for one construction, or None if policed.

    Only the named factories (and their shared builder) inside the policy
    module are policed by construction. Anywhere else — including a
    ``make_*``-named function in another module, or an unnamed helper
    inside the policy module — the construction has not named the policy
    it serves, so it is reported.
    """
    enclosing = _enclosing_function_name(ancestors)
    if enclosing is not None and enclosing in _POLICY_MODULE_FUNCTIONS and path.as_posix().endswith(POLICY_MODULE):
        return None
    kind = "unpoliced-client"
    if enclosing is not None:
        kind = f"{kind}:{enclosing}"
    return kind


def _redirects_true(node: ast.Call) -> bool:
    for kw in node.keywords:
        if kw.arg == _REDIRECT_KWARG and isinstance(kw.value, ast.Constant) and kw.value.value is True:
            return True
    return False


def scan_file(path: Path) -> List[Finding]:
    """Every finding in one source file."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"), filename=str(path))
    except SyntaxError as exc:  # pragma: no cover - CI would fail on ruff first
        raise SystemExit(f"outbound-policy guard: cannot parse {path}: {exc}") from exc

    findings: List[Finding] = []

    # Build import alias map
    imports: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "httpx":
                    imports[alias.asname or "httpx"] = "httpx"
        elif isinstance(node, ast.ImportFrom):
            if node.module == "httpx":
                for alias in node.names:
                    name = alias.asname or alias.name
                    # Map alias to original name for from-imports
                    imports[name] = alias.name

    def _find_accept_encoding(node: ast.AST) -> str | None:
        """Recursively find accept_encoding value in AST node."""
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "accept_encoding":
                    if isinstance(kw.value, ast.Constant):
                        return kw.value.value
                    if isinstance(kw.value, ast.Name):
                        # Allow variable reference to IDENTITY_ENCODING_HEADER
                        return kw.value.id
                    # Handle variable reference - can't resolve statically
                    return None
        # Recurse into children
        for child in ast.iter_child_nodes(node):
            result = _find_accept_encoding(child)
            if result is not None:
                return result
        return None

    def walk(node: ast.AST, ancestors: List[ast.AST]) -> None:
        if _is_unpoliced_client(node, imports):
            kind = _classify(node, ancestors, path)
            if kind is not None:
                findings.append(
                    Finding(
                        getattr(node, "lineno", 0),
                        kind,
                        "httpx.AsyncClient built outside a policy factory; "
                        "use make_untrusted_client()/make_provider_client() or "
                        "pass a policed client through",
                    )
                )
            if _redirects_true(node):
                findings.append(
                    Finding(
                        getattr(node, "lineno", 0),
                        "follows-redirects",
                        "outbound client allows redirects; a validated target must not be redirected to another origin",
                    )
                )
        # Check webhook encoding fence: WEBHOOK_POLICY must use identity encoding
        if path.as_posix().endswith("safe_http.py"):
            # Look for WEBHOOK_POLICY definition and check accept_encoding
            is_assign = isinstance(node, (ast.Assign, ast.AnnAssign))
            if is_assign:
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    if isinstance(target, ast.Name) and target.id == "WEBHOOK_POLICY":
                        value = node.value if isinstance(node, ast.Assign) else node.value
                        accept_enc = _find_accept_encoding(value)
                        if accept_enc is not None:
                            # Accept identity string or IDENTITY_ENCODING_HEADER constant
                            if accept_enc != "identity" and accept_enc != "IDENTITY_ENCODING_HEADER":
                                findings.append(
                                    Finding(
                                        getattr(node, "lineno", 0),
                                        "webhook-encoding",
                                        "WEBHOOK_POLICY must use identity encoding for audit capture",
                                    )
                                )
        for child in ast.iter_child_nodes(node):
            ancestors.append(node)
            walk(child, ancestors)
            ancestors.pop()

    walk(tree, [])
    return findings


def scan_repo(root: Path) -> Dict[str, List[Finding]]:
    """Findings per repository-relative path, for every shipped module.

    The policy module itself is scanned — but only its named policy
    factories are policed by construction; any other construction inside
    it is reported like anywhere else.
    """
    results: Dict[str, List[Finding]] = {}
    mnemos_dir = root / "mnemos"
    if not mnemos_dir.is_dir():
        return results
    for path in sorted(mnemos_dir.rglob("*.py")):
        rel = path.relative_to(root).as_posix()
        # Compare parts relative to the repo root: an absolute path may
        # legitimately contain a skipped name (e.g. a checkout under
        # ``/srv/build/...``), which must not exclude the whole tree.
        if any(part in _SKIP_DIRS for part in path.relative_to(root).parts):
            continue
        findings = scan_file(path)
        if findings:
            results[rel] = findings
    return results


def _counts(findings: Dict[str, List[Finding]]) -> Dict[str, int]:
    return {rel: len(items) for rel, items in findings.items()}


def _load_baseline(path: Path) -> Dict[str, object] | None:
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _write_baseline(path: Path, findings: Dict[str, List[Finding]], pruned: List[str]) -> None:
    counts = _counts(findings)
    # The pruned ledger holds files whose constructions are gone from the
    # tree; a file that is actively counted is not pruned, so dropping it
    # here keeps the baseline consistent (no entry in both ledgers).
    ledger = sorted({p for p in pruned if p not in counts})
    payload = {
        "description": (
            "Outbound-policy guard baseline: per-file counts of "
            "httpx.AsyncClient constructions outside a make_* factory and of "
            "redirect-following/fence violations. Maintained by "
            "scripts/check_outbound_policy_guard.py; a count may fall, never rise."
        ),
        "files": counts,
        "pruned": ledger,
    }
    if not ledger:
        payload = {k: v for k, v in payload.items() if k != "pruned"}
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Outbound HTTP policy guard.")
    parser.add_argument("--regen", action="store_true", help="rewrite the baseline from the tree")
    parser.add_argument("--prune", nargs="*", default=[], help="acknowledge dropped baseline files")
    parser.add_argument("--root", type=Path, default=REPO, help="repository root to scan")
    parser.add_argument("--baseline", type=Path, default=None, help="baseline file path")
    args = parser.parse_args(argv)

    root: Path = args.root.resolve()
    baseline_path = (args.baseline or (root / "tests" / "outbound_policy_baseline.json")).resolve()
    findings = scan_repo(root)
    counts = _counts(findings)

    baseline = _load_baseline(baseline_path)
    if baseline is None and not args.regen:
        # A missing baseline must not be silently created in CI mode:
        # that would turn an empty tree into a passing check.
        print(
            f"outbound-policy guard FAILED: baseline {baseline_path} is missing — "
            "run with --regen to create it, or restore the committed baseline",
            file=sys.stderr,
        )
        return 1

    if args.regen:
        pruned = list(baseline.get("pruned", [])) if baseline else []
        _write_baseline(baseline_path, findings, pruned)
        print(f"outbound-policy guard: wrote baseline {baseline_path} ({sum(counts.values())} findings)")
        return 0

    known: Dict[str, int] = dict(baseline.get("files", {}))
    pruned = set(baseline.get("pruned", []))
    failures: List[str] = []

    for rel, count in sorted(counts.items()):
        previous = known.get(rel)
        if previous is None:
            failures.append(
                f"{rel}: {count} new outbound-policy finding(s) — a new client must be "
                "built by a make_* factory or state its policy"
            )
        elif count > previous:
            failures.append(f"{rel}: outbound-policy findings rose {previous} -> {count}")

    # A baseline entry is "dropped" only when the tree no longer carries
    # the construction; an entry that still matches is not a drop, so
    # --prune cannot acknowledge it.
    dropped = sorted(set(known) - set(counts))
    prune_requested = set(args.prune)
    for rel in dropped:
        if rel in pruned:
            continue
        if rel in prune_requested:
            pruned.add(rel)
            continue
        failures.append(
            f"{rel}: baseline entry no longer matches the tree — re-run with --prune {rel} "
            "to acknowledge, or restore the reference"
        )

    for p in sorted(prune_requested):
        if p in counts:
            failures.append(f"{p}: --prune named a file that still has findings in the tree; the entry is not dropped")
        elif p not in known:
            failures.append(f"{p}: --prune named a file that is not in the baseline")

    # Persist an acknowledged prune into the baseline immediately: the
    # pruned files leave the active counts (their constructions are gone
    # from the tree), and the pruned ledger records them. Leaving this in
    # memory only would make the next plain run re-report the same drop.
    # A failing run never writes: otherwise a new finding present in the same
    # run would be recorded and pass the next check.
    if not failures and prune_requested & set(dropped):
        pruned_findings = {rel: items for rel, items in findings.items() if rel not in pruned}
        _write_baseline(baseline_path, pruned_findings, sorted(pruned))

    if failures:
        print("outbound-policy guard FAILED:", file=sys.stderr)
        for line in failures:
            print(f"  - {line}", file=sys.stderr)
        print(
            "\nPolicy layer: mnemos/core/safe_http.py (WEBHOOK_POLICY, FEDERATION_POLICY, PROVIDER_POLICY).",
            file=sys.stderr,
        )
        return 1

    lowered = [
        f"{rel}: {known[rel]} -> {count}" for rel, count in sorted(counts.items()) if count < known.get(rel, count)
    ]
    if lowered:
        print("outbound-policy guard: passed (counts fell; re-run --regen to record):")
        for line in lowered:
            print(f"  - {line}")
    else:
        print(f"outbound-policy guard: passed ({sum(counts.values())} known findings)")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
