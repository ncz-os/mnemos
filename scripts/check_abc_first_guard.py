#!/usr/bin/env python3
"""ABC-first persistence guard (backlog F-14).

Enforces the governing rule from ``docs/FEATURES_TO_BE_DONE.md`` section 0b:

    A new or repaired storage capability is delivered as:
    ABC method -> implementation on all six backends -> facade exposure
    -> route calls the ABC.

    Raw ``_lc._pool`` access outside ``mnemos/persistence/`` is the defect,
    not the shortcut.

This guard is a **ratchet** with three independent ladders, each measured
against the committed baseline ``tests/abc_first_baseline.json``:

  ``pool``    raw ``_lc._pool`` / ``_lc._raw_pool`` references in
              ``mnemos/`` outside ``mnemos/persistence/``.
  ``driver``  a direct database-driver import in ``mnemos/domain/`` or
              ``mnemos/api/`` (``asyncpg``, ``oracledb``, ``ibm_db``,
              ``aiomysql``, ``psycopg``). A domain/API module that names a
              driver has reached past the ABC.
  ``sql``     a ``conn.fetch`` / ``conn.fetchrow`` / ``conn.fetchval`` /
              ``conn.execute`` call in ``mnemos/domain/`` or ``mnemos/api/``
              — SQL executed on a raw connection handle rather than through
              a repository method.

Every ladder is a ratchet: a count may hold or fall, never rise, and a file
that gains its first reference is a new defect. The check FAILS when:

  * an in-baseline file's count goes UP,
  * a file not in the baseline gains a reference, or
  * a baseline entry names a file that still has no reference in the tree
    (a dropped entry is either a legitimately finished removal, which
    belongs in ``--prune``, or a hand-edit that un-checks a file — see
    below).

and it PASSES when an in-baseline file's count goes DOWN while it stays in
the baseline (a stale-but-lower entry never breaks a merge; ``--regen``
records it).

Pruning is explicit, never implicit. Dropping rows on the fly — or re-running
``--regen`` and committing the result — turns "silently stop checking this
file" into a one-command operation, so an unrelated edit can drop six
subsystems' entries and the guard still prints "passed". Every prune
therefore has to be declared:

  * newly-dropped entries are reported and FAIL the run (exit 1); and
  * an entry may only be pruned by re-running with ``--prune FILE...``; the
    acknowledgement is written to the baseline's ``pruned`` ledger, so the
    removal is a reviewable diff line and not a side effect of ``--regen``.

Usage:
  python3 scripts/check_abc_first_guard.py          # CI: compare vs baseline
  python3 scripts/check_abc_first_guard.py --regen  # rewrite the baseline
  python3 scripts/check_abc_first_guard.py --prune mnemos/db/old.py  # ...and acknowledge one prune
"""

from __future__ import annotations

import argparse
import io
import json
import re
import sys
from pathlib import Path
from token import COMMENT, DEDENT, ENCODING, INDENT, NEWLINE, NL, OP, STRING
from tokenize import generate_tokens, tokenize

REPO = Path(__file__).resolve().parents[1]
BASELINE_PATH = REPO / "tests" / "abc_first_baseline.json"

# Raw pool access on the lifecycle object: ``_lc._pool`` and
# ``_lc._raw_pool``. A preceding identifier character (``x_lc._pool``) is a
# different attribute chain and is excluded, as is ``_lcs._pool``-style
# pluralization.
RAW_POOL_RE = re.compile(r"(?<![\w])_lc\._(?:raw_)?pool")

# A direct driver import. Matched against the tokenized name after an
# ``import`` / ``from`` keyword, so a string that merely names a driver
# ("asyncpg-shaped") is not counted. ``ibm_db_dbi``/``ibm_db*`` and the
# ``psycopg`` family are included because they are the shipped backends'
# drivers.
DRIVER_MODULES = frozenset(
    {
        "asyncpg",
        "oracledb",
        "ibm_db",
        "ibm_db_dbi",
        "aiomysql",
        "psycopg",
        "psycopg2",
        "psycopg2_binary",
    }
)

# SQL executed on a raw connection handle. Matches the method name on any
# ``*.conn``-derived attribute chain (``conn.fetch``, ``self.conn.fetchrow``,
# ``tx.conn.execute``). Cursor use is not counted — a cursor is already a
# repository-level construct; the defect is reaching for the *connection*'s
# own SQL entry points.
CONN_SQL_RE = re.compile(r"(?<![\w])conn\.(?:fetch|fetchrow|fetchval|execute)\s*\(")

TQD = '"""'
TQS = "'''"

# A bare docstring-delimiter line: whitespace, then one (or two) triple
# quotes, optionally followed by more prose on the same line.
_DOCSTRING_LINE_RE = re.compile(r"^\s*(?:\"\"\"|''')")

# Never scanned: the persistence layer itself (where pool access belongs),
# tests (fixtures), docs, venvs, build output, and the retired services
# scaffold (also excluded from ruff).
_SKIP_DIRS = frozenset(
    {
        "persistence",  # under mnemos/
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

# Ladders scanned over this subtree only. The driver/SQL ladders describe
# what the domain and API layers may do, so they are not applied to
# ``mnemos/core/`` (the legacy pool bridge lives there and is tracked by the
# pool ladder) or to the driver adapters themselves.
DOMAIN_API_PREFIXES = ("mnemos/domain/", "mnemos/api/")

LADDERS = ("pool", "driver", "sql")

# Human-facing text per ladder, used in the failure banner.
_LADDER_TEXT = {
    "pool": "raw _lc._pool references outside mnemos/persistence/",
    "driver": "direct database-driver imports in mnemos/domain/ or mnemos/api/",
    "sql": "raw conn.fetch/execute SQL in mnemos/domain/ or mnemos/api/",
}


def _repo_root(script_path: Path) -> Path:
    """Repo root for this script; overridable so unit tests can run the
    scan against a fixture tree without touching the real repo."""
    return script_path.resolve().parents[1]


def _count_raw_pool(text: str) -> int:
    """Count raw pool references (see ``_raw_pool_lines``)."""
    return len(_raw_pool_lines(text))


def scan_repo(root: Path) -> dict[str, list[int]]:
    """Raw ``_lc._pool`` reference line numbers per .py file under
    ``mnemos/`` (prose mentions skipped — see ``_count_raw_pool``)."""
    counts: dict[str, list[int]] = {}
    mnemos_dir = root / "mnemos"
    if not mnemos_dir.is_dir():
        return counts
    for path in sorted(mnemos_dir.rglob("*.py")):
        # Compare parts relative to the repo root: an absolute path may
        # legitimately contain a skipped name (e.g. a checkout under
        # ``/srv/build/...``), which must not exclude the whole tree.
        if any(part in _SKIP_DIRS for part in path.relative_to(root).parts):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        lines = _raw_pool_lines(text)
        if lines:
            counts[path.relative_to(root).as_posix()] = lines
    return counts


def scan_drivers(root: Path) -> dict[str, list[int]]:
    """Bare driver-import line numbers per domain/API .py file."""
    counts: dict[str, list[int]] = {}
    for rel, path in _iter_domain_api(root):
        lines = _driver_import_lines(path.read_text(encoding="utf-8", errors="replace"))
        if lines:
            counts[rel] = lines
    return counts


def scan_conn_sql(root: Path) -> dict[str, list[int]]:
    """Raw ``conn.<sql>`` call line numbers per domain/API .py file."""
    counts: dict[str, list[int]] = {}
    for rel, path in _iter_domain_api(root):
        lines = _conn_sql_lines(path.read_text(encoding="utf-8", errors="replace"))
        if lines:
            counts[rel] = lines
    return counts


def scan_all(root: Path) -> dict[str, dict[str, list[int]]]:
    """Every ladder's per-file line numbers: ``{ladder: {file: lines}}``."""
    return {
        "pool": scan_repo(root),
        "driver": scan_drivers(root),
        "sql": scan_conn_sql(root),
    }


def _iter_domain_api(root: Path):
    """Yield ``(relative_posix_path, absolute_path)`` for each domain/API
    module, honouring the same skip set as the pool ladder."""
    for prefix in DOMAIN_API_PREFIXES:
        base = root / prefix
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.py")):
            # Compare parts relative to the repo root: an absolute path may
            # legitimately contain a skipped name (e.g. a checkout under
            # ``/srv/build/...``), which must not exclude the whole tree.
            if any(part in _SKIP_DIRS for part in path.relative_to(root).parts):
                continue
            yield path.relative_to(root).as_posix(), path


def _driver_import_lines(text: str) -> list[int]:
    """Line numbers of direct driver imports.

    Parsed from the ``import`` / ``from`` statements the tokenizer reports,
    so the literal text of an SQL string, a docstring, or a comment that
    names a driver ("asyncpg-shaped") never counts — only an actual import
    of the module does.
    """
    in_string_lines = _docstring_line_spans(text)
    lines = text.splitlines()
    out: list[int] = []
    for lineno, line in enumerate(lines, start=1):
        if lineno in in_string_lines:
            continue
        code = _code_portion(line).strip()
        if not code.startswith(("import ", "from ")):
            continue
        if _names_driver_module(code):
            out.append(lineno)
    return out


def _names_driver_module(code: str) -> bool:
    """True when an ``import``/``from`` statement targets a driver module.

    Accepts ``from asyncpg import x``, ``from asyncpg.pool import y``,
    ``import asyncpg``, ``import asyncpg as a``, ``import psycopg`` and
    comma-separated ``import a, asyncpg`` forms. A module is matched on its
    first dotted component so a submodule import counts too.
    """
    statement = code
    if statement.startswith("from "):
        rest = statement[len("from ") :]
        # Drop an optional leading-dot relative prefix, then take the module.
        module = rest.lstrip(".").split(None, 1)[0] if rest.lstrip(".").strip() else ""
        return _module_root(module) in DRIVER_MODULES
    # ``import`` form: every comma-separated target, before any ``as``.
    rest = statement[len("import ") :]
    for piece in rest.split(","):
        target = piece.strip().split(None, 1)[0] if piece.strip() else ""
        if _module_root(target) in DRIVER_MODULES:
            return True
    return False


def _module_root(module: str) -> str:
    """First dotted component of a module path (``a.b.c`` -> ``a``)."""
    return module.split(".", 1)[0].strip()


def _conn_sql_lines(text: str) -> list[int]:
    """Line numbers of raw connection SQL calls (prose and strings skipped)."""
    in_string_lines = _docstring_line_spans(text)
    out: list[int] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        if lineno in in_string_lines:
            continue
        code = _code_portion(line)
        if CONN_SQL_RE.search(code):
            out.append(lineno)
    return out


def _raw_pool_lines(text: str) -> list[int]:
    """Line numbers (1-based) of every counted raw reference.

    A *reference* is a bare ``_lc._pool`` / ``_lc._raw_pool`` token in
    code. Lines that merely *mention* the pattern are skipped: whole-line
    ``#`` comments, and any line the tokenizer places inside a string or
    docstring (this catches the F-15 docstrings that say "no raw
    ``_lc._pool`` access"). The docstring state comes from the real
    Python tokenizer, not a per-line quote-count heuristic, so nested or
    multi-line docstrings cannot desync the scan.
    """
    in_string_lines = _docstring_line_spans(text)
    out: list[int] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        if lineno in in_string_lines:
            continue
        code = _code_portion(line)
        out.extend(lineno for _ in RAW_POOL_RE.findall(code))
    return out


def _code_portion(line: str) -> str:
    """The code portion of a line. A whole-line ``#`` comment or ``>>>``
    doctest prompt is prose; a trailing ``#`` comment after code
    (x = 1  # see _lc._pool) is stripped so a doc mention does not
    count."""
    stripped = line.lstrip()
    if stripped.startswith("#") or stripped.startswith(">>>"):
        return ""
    return line.split("#", 1)[0]


def _docstring_line_spans(text: str) -> set[int]:
    """Line numbers (1-based) of the prose inside docstrings.

    This is what the original F-15 docstrings need: a docstring that talks
    about a forbidden pattern ("no raw ``_lc._pool`` access") must not have
    its prose counted as code.

    It is deliberately narrow. An earlier form marked every line occupied by
    *any* string token, which silently blanked out every line containing a
    string literal — i.e. most SQL statements — and made the ladder blind to
    exactly the code it exists to find. Here a STRING token is prose only
    when it is a statement in its own right (a module/class/function
    docstring or a bare constant, single- or multi-line, rather than an
    argument or an assigned value). A string passed straight to
    ``conn.fetch(...)`` is code and never marks a line.
    """
    spans: set[int] = set()
    try:
        tokens = list(generate_tokens(io.StringIO(text).readline))
    except (tokenize.TokenError, IndentationError, SyntaxError):
        # Unparseable source: the tokenizer gave up; nothing to mark, so
        # every line is scanned as code (the stricter choice).
        return spans
    for index, tok in enumerate(tokens):
        if tok.type != STRING:
            continue
        if _is_statement_string(tokens, index):
            spans.update(range(tok.start[0], tok.end[0] + 1))
    return spans


# Token types that carry no statement structure; skipped when looking back
# for the start of the statement a STRING token belongs to.
_NON_SIGNIFICANT = frozenset({NEWLINE, NL, INDENT, DEDENT, COMMENT, ENCODING})


def _is_statement_string(tokens: list, index: int) -> bool:
    """True when ``tokens[index]`` opens a statement of its own.

    That is the docstring / bare-string-expression shape: the previous
    significant token ends a statement (NEWLINE, INDENT, DEDENT, a ``:``
    block opener, or the module start). A string passed to a call or bound
    to a name is preceded by an operator or identifier and is therefore
    *code*, not prose.
    """
    if index == 0:
        return True
    for prev in reversed(tokens[:index]):
        if prev.type in _NON_SIGNIFICANT:
            continue
        if prev.type == NEWLINE:
            return True
        return prev.type == OP and prev.string == ":"
    return True


def _load_baseline(baseline_path: Path) -> dict[str, dict[str, int]]:
    """Read the baseline into ``{ladder: {file: count}}``.

    The original baseline was a flat ``files`` mapping holding the pool
    ladder. A baseline with no ladder keys is read as pool-only, so an
    older committed file keeps working until ``--regen`` lifts it to the
    laddered shape.
    """
    data = json.loads(baseline_path.read_text(encoding="utf-8"))
    if any(ladder in data for ladder in LADDERS):
        return {ladder: dict(data.get(ladder) or {}) for ladder in LADDERS}
    return {"pool": dict(data.get("files") or {}), "driver": {}, "sql": {}}


def _compare(
    live: dict[str, list[int]],
    allowed_map: dict[str, int],
    ladder: str,
    pruned: frozenset[str],
) -> list[str]:
    """Problems for one ladder: new files, raised counts, unacknowledged
    prunes."""
    problems: list[str] = []
    for f, lines in sorted(live.items()):
        count = len(lines)
        allowed = allowed_map.get(f)
        if allowed is None:
            problems.append(
                f"[{ladder}] NEW: {f} has {count} reference(s) but is not in the baseline "
                + "(line(s): " + ", ".join(map(str, lines)) + ")"
            )
        elif count > allowed:
            problems.append(
                f"[{ladder}] {f}: {count} reference(s), baseline allows {allowed} "
                + "(line(s): " + ", ".join(map(str, lines)) + ")"
            )
    for f in sorted(set(allowed_map) - set(live)):
        if f in pruned:
            continue
        problems.append(
            f"[{ladder}] PRUNED: baseline entry {f} has no reference left in the tree. "
            "If the references really are gone, acknowledge the prune with "
            f"`--prune {f}` (which records it in the ledger) in the same commit; "
            "never drop the entry by hand."
        )
    return problems


def check(repo: Path, baseline_path: Path, pruned: frozenset[str] = frozenset()) -> int:
    """Compare the live tree against the baseline; return 0 = pass."""
    baseline = _load_baseline(baseline_path)
    live = scan_all(repo)

    problems: list[str] = []
    for ladder in LADDERS:
        problems.extend(_compare(live[ladder], baseline[ladder], ladder, pruned))
        _report_ladder(ladder, live[ladder], baseline[ladder], pruned)
    return _report(problems)


def _report_ladder(
    ladder: str,
    live: dict[str, list[int]],
    allowed_map: dict[str, int],
    pruned: frozenset[str],
) -> None:
    print(f"[{ladder}] {_LADDER_TEXT[ladder]}")
    for f, lines in sorted(live.items()):
        count = len(lines)
        allowed = allowed_map.get(f)
        if allowed is None:
            tag = "NEW"
        elif count > allowed:
            tag = "OVER"
        elif count < allowed:
            tag = "below baseline (good — re-run with --regen to record the lower count)"
        else:
            tag = "at baseline"
        print(f"  {f}: {count} (baseline {allowed if allowed is not None else 'absent'}) — {tag}")
    removed = [f for f in sorted(set(allowed_map) - set(live)) if f not in pruned]
    if removed:
        print(
            "  baseline entries with nothing left in the tree: "
            + ", ".join(removed)
            + " (acknowledge with --prune <file> when the removal is real)"
        )


def _report(problems: list[str]) -> int:
    if problems:
        print("\nABC-first guard FAILED — storage work is bypassing the persistence ABC:")
        for p in problems:
            print(f"  {p}")
        print(
            "\nThe rule (docs/FEATURES_TO_BE_DONE.md §0b): deliver storage work as "
            "ABC method -> all six backends -> facade exposure -> route calls the ABC. "
            "Do not add raw pool references, driver imports, or raw connection SQL; "
            "route through the persistence ABC instead."
        )
        return 1
    print(
        "ABC-first guard passed: no increase in raw pool references, driver imports, "
        "or raw connection SQL outside mnemos/persistence/."
    )
    return 0


def regen(repo: Path, baseline_path: Path, pruned: frozenset[str] = frozenset()) -> int:
    """Rewrite the baseline to the current tree state.

    Counts always follow the tree (that is the point of ``--regen``), but a
    file that dropped out of the tree is only dropped from the baseline when
    its prune is acknowledged — via ``--prune FILE`` or the committed ledger.
    Otherwise the run FAILS and leaves the baseline untouched, because
    re-running ``--regen`` and committing the result is exactly how the
    guard's coverage gets silently hollowed out."""
    baseline: dict[str, dict[str, int]] = {ladder: {} for ladder in LADDERS}
    if baseline_path.is_file():
        baseline = _load_baseline(baseline_path)
    live = scan_all(repo)
    unacknowledged: list[str] = []
    for ladder in LADDERS:
        unacknowledged.extend(
            f"[{ladder}] {f}" for f in sorted(set(baseline[ladder]) - set(live[ladder])) if f not in pruned
        )
    if unacknowledged:
        print(
            "ABC-first guard FAILED — --regen would drop baseline entries that still "
            "have no acknowledged prune:"
        )
        for entry in unacknowledged:
            print(f"  PRUNED: {entry}")
        print("Confirm each removal really happened, then pass `--prune <file>` for it; the baseline is left unchanged.")
        return 1
    data = {
        "_comment": (
            "ABC-first guard (F-14) baseline. Three ratcheting ladders, per file: "
            "'pool' = raw _lc._pool / _lc._raw_pool references anywhere under mnemos/ "
            "outside mnemos/persistence/; 'driver' = direct database-driver imports in "
            "mnemos/domain/ or mnemos/api/; 'sql' = raw conn.fetch/fetchrow/fetchval/"
            "execute calls in mnemos/domain/ or mnemos/api/. Ratchet — lower a count "
            "when a reference is removed; never raise one. "
            "Regenerate with: python3 scripts/check_abc_first_guard.py --regen"
        ),
        "pruned": sorted(pruned),
        "pool": {k: len(v) for k, v in sorted(live["pool"].items())},
        "driver": {k: len(v) for k, v in sorted(live["driver"].items())},
        "sql": {k: len(v) for k, v in sorted(live["sql"].items())},
        # Kept in lockstep with ``pool`` so any reader that still expects the
        # original flat shape sees the same numbers.
        "files": {k: len(v) for k, v in sorted(live["pool"].items())},
    }
    baseline_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    totals = ", ".join(f"{ladder}={sum(len(v) for v in live[ladder].values())}" for ladder in LADDERS)
    print(f"baseline regenerated: {len(live['pool'])} pool files; totals {totals}")
    return 0


def load_pruned(baseline_path: Path) -> frozenset[str]:
    """Baseline entries whose removal was acknowledged (``pruned``)."""
    try:
        data = json.loads(baseline_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return frozenset()
    return frozenset(str(f) for f in (data.get("pruned") or []))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ABC-first persistence guard (F-14).")
    parser.add_argument(
        "--regen",
        action="store_true",
        help="rewrite the baseline to the current tree state instead of checking",
    )
    parser.add_argument(
        "--prune",
        nargs="+",
        default=[],
        metavar="FILE",
        help="acknowledge that FILE's raw references are gone (recorded in the ledger)",
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=None,
        help="repository root to scan (default: this script's repo root)",
    )
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="baseline file (default: tests/abc_first_baseline.json under the repo)",
    )
    args = parser.parse_args(argv)

    repo = (args.repo or _repo_root(Path(__file__))).resolve()
    baseline_path = (args.baseline or (repo / "tests" / "abc_first_baseline.json")).resolve()
    pruned = frozenset(args.prune) | load_pruned(baseline_path)
    if args.regen:
        return regen(repo, baseline_path, pruned)
    if not baseline_path.is_file():
        print(
            f"ABC-first guard FAILED — baseline {baseline_path} is missing. "
            f"Create it with: python3 scripts/check_abc_first_guard.py --regen"
        )
        return 1
    return check(repo, baseline_path, pruned)


if __name__ == "__main__":
    sys.exit(main())
