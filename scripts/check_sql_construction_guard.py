#!/usr/bin/env python3
"""SQL construction sweep guard.

Every place SQL text is assembled in Python -- with an f-string,
``%``-formatting, ``str.format()`` or ``+`` concatenation -- is a reviewed
site. This guard finds them in shipped code and holds a shrink-only
ratchet against the committed baseline ``tests/sql_construction_baseline.json``.

A site is recorded by ``path:line`` together with a class letter and a
one-line reason:

  ``a``  the statement text interpolates only module constants, a fixed
         column list, a fixed predicate list or a placeholder count, and
         every runtime value travels as a bound parameter;
  ``b``  the statement text interpolates an identifier, table name,
         ordering or row bound that reaches the text through a helper or a
         runtime value, so the site names the allow-list or validator that
         pins it.

The check FAILS when:

  * a file gains a construction it did not have in the baseline (a new
    site must be reviewed and listed);
  * an in-baseline count goes UP;
  * a baseline entry names a file that no longer carries the site (prune it
    explicitly with ``--prune`` so the removal is a reviewable diff line);
  * a scanned line has no reviewed site entry.

A count that goes DOWN never fails while the site still exists; when the
site is gone the entry must be pruned, exactly as in
``scripts/check_abc_first_guard.py``.

Tests are never scanned, so a test that exercises a statement builder does
not have to be listed.

Usage:
  python3 scripts/check_sql_construction_guard.py          # CI: compare vs baseline
  python3 scripts/check_sql_construction_guard.py --regen  # rewrite the baseline
  python3 scripts/check_sql_construction_guard.py --prune FILE...  # acknowledge
"""

from __future__ import annotations

import argparse
import io
import json
import re
import sys
from pathlib import Path
from token import COMMENT, DEDENT, ENCODING, FSTRING_END, FSTRING_MIDDLE, FSTRING_START, INDENT, NEWLINE, NL, OP, STRING
from tokenize import generate_tokens

REPO = Path(__file__).resolve().parents[1]
BASELINE_PATH = REPO / "tests" / "sql_construction_baseline.json"

#: Tests and docs do not ship; the retired services scaffold is excluded from
#: ruff and from the sibling guards for the same reason. ``archive`` and the
#: virtualenvs are build output.
_SKIP_DIRS = frozenset(
    {
        "tests",
        "docs",
        "archive",
        "venv",
        ".venv",
        "node_modules",
        "__pycache__",
        ".git",
    }
)

#: Modules scanned: every shipped package plus the production scripts.
_SCAN_ROOTS = (
    "mnemos",
    "scripts",
)

#: Statement keywords a template can open with. A template whose first static
#: literal opens with one of these (as a whole word) is SQL text, not prose.
_SQL_KEYWORDS = (
    "SELECT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "CREATE",
    "ALTER",
    "DROP",
    "MERGE",
    "WITH",
    "EXISTS",
    "TRUNCATE",
    "GRANT",
    "REVOKE",
    "SHOW",
    "EXPLAIN",
)

#: SQL markers that keep a fragment classified as SQL when its first literal
#: does not open with a statement keyword (a leading column list, a WHERE
#: fragment assembled apart from its SELECT, etc.).
_SQL_MARKERS = re.compile(
    r"\b(?:FROM|WHERE|INTO|VALUES|JOIN|UNION|GROUP\s+BY|ORDER\s+BY|LIMIT|"
    r"HAVING|OFFSET|EXISTS|SET|FETCH\s+FIRST)\b",
    re.IGNORECASE,
)

#: ``{expr}`` / ``{field!r:spec}`` holes in an f-string literal.
_FSTRING_HOLE = re.compile(r"\{\{|\}\}|\{[^{}]*\}")


def _fstring_skeleton(body: str) -> str:
    """Replace f-string holes with a neutral marker so the head is visible."""
    return _FSTRING_HOLE.sub(" ? ", body)


def _literal_prefix(kind: str, raw: str) -> tuple[str, str, str]:
    """Split a STRING token into ``(prefix, quote, body)``.

    ``kind`` is the ``STRING`` token's text. A literal may carry an ``r`` and
    an ``f``/``b``/``u`` prefix; the quote is one or three characters.
    """
    prefix = ""
    rest = raw
    while rest and rest[0].isalpha():
        prefix += rest[0]
        rest = rest[1:]
    quote = ""
    for candidate in ('"""', "'''", '"', "'"):
        if rest.startswith(candidate):
            quote = candidate
            break
    body = rest[len(quote) :]
    if quote and body.endswith(quote):
        body = body[: -len(quote)]
    return prefix.lower(), quote, body


def _static_head(body: str) -> str:
    """An f-string body with its holes replaced; a plain body unchanged."""
    return _fstring_skeleton(body)


def _is_sql_head(text: str) -> bool:
    """True when *text* opens a SQL statement (whole-word keyword match)."""
    head = text.lstrip("( \t\r\n")
    if not head:
        return False
    upper = head.upper()
    for keyword in _SQL_KEYWORDS:
        if not upper.startswith(keyword):
            continue
        rest = upper[len(keyword) : len(keyword) + 1]
        if rest == "" or not (rest.isalnum() or rest == "_"):
            return True
    return False


def _looks_like_sql(static_text: str) -> bool:
    """True for a static skeleton that carries a SQL statement or fragment.

    The head test (a statement keyword opening the text) covers every
    statement. A fragment that is assembled apart from its statement -- a
    leading column list, a leading predicate, a CTE tail -- is recognised by
    the *shape* of its opening: an identifier (or a comma-separated list of
    identifiers) followed by a structural SQL keyword. Prose that happens to
    contain a preposition ("from", "into") never matches because the opening
    words are ordinary English, not a column list.
    """
    stripped = static_text.strip()
    if not stripped:
        return False
    if _is_sql_head(stripped):
        return True
    head = stripped[:400]
    # A leading column list joined onto a FROM: ``id, content FROM memories``.
    if re.match(r"^\s*[A-Za-z_][\w.]*(?:\s+AS\s+\w+)?\s*(?:,|\bFROM\b)", head):
        if re.search(r"\bFROM\b", head, re.IGNORECASE):
            return True
    # A leading predicate joined onto a WHERE/AND: ``owner_id = ? AND ...``.
    # The fragment must carry a SQL structural word as well as the operator,
    # so an environment assignment (``MNEMOS_X=1 ...``) is not a match.
    if re.match(
        r"^\s*\(?[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)?\s*"
        r"(?:=|<>|!=|<=|>=|<|>|\bIN\b)\s*",
        head,
    ) and _SQL_MARKERS.search(head):
        return True
    # A leading SET/WHERE/AND/ORDER/values fragment.
    if re.match(
        r"^\s*(?:WHERE|AND|OR|ORDER\s+BY|GROUP\s+BY|SET|VALUES|HAVING|LIMIT|"
        r"OFFSET|FETCH\s+FIRST|JOIN|LEFT\s+JOIN|INNER\s+JOIN|UNION)\b",
        head,
    ):
        return True
    return False


class _Token:
    __slots__ = ("type", "string", "line")

    def __init__(self, type_: int, string: str, line: int) -> None:
        self.type = type_
        self.string = string
        self.line = line


def _tokens(source: str) -> list[_Token]:
    """Tokenize *source*, dropping layout tokens and collapsing f-strings.

    CPython 3.12+ splits an f-string into FSTRING_START / FSTRING_MIDDLE /
    (expression tokens) / FSTRING_END. The scanner wants one literal per
    f-string, so a run is folded into a synthetic ``STRING`` token whose
    text keeps the prefix and the static middle text separated by a hole
    marker. Nested f-strings are folded depth-first.
    """
    out: list[_Token] = []
    try:
        stream = list(generate_tokens(io.StringIO(source).readline))
    except (IndentationError, SyntaxError):  # pragma: no cover - ruff gates first
        return []
    index = 0
    total = len(stream)
    while index < total:
        token = stream[index]
        name = token.type
        if name in (COMMENT, NL, NEWLINE, INDENT, DEDENT, ENCODING):
            index += 1
            continue
        if name == FSTRING_START:
            # Fold until the matching FSTRING_END, tracking nesting.
            depth = 0
            parts: list[str] = [token.string]
            line = token.start[0]
            index += 1
            while index < total:
                inner = stream[index]
                if inner.type == FSTRING_START:
                    depth += 1
                    parts.append(" ? ")
                elif inner.type == FSTRING_END:
                    if depth == 0:
                        parts.append(inner.string)
                        index += 1
                        break
                    depth -= 1
                elif inner.type == FSTRING_MIDDLE and depth == 0:
                    parts.append(inner.string)
                index += 1
            out.append(_Token(STRING, "".join(parts), line))
            continue
        if name == OP:
            out.append(_Token(OP, token.string, token.start[0]))
            index += 1
            continue
        out.append(_Token(name, token.string, token.start[0]))
        index += 1
    return out


def _is_string(token: _Token) -> bool:
    return token.type == STRING


def _string_is_dynamic(raw: str) -> bool:
    """True for an f-string literal (a literal whose prefix carries ``f``)."""
    prefix, _, _ = _literal_prefix(STRING, raw)
    return "f" in prefix


def _string_is_sql(raw: str) -> bool:
    """True when a string literal opens with a SQL statement or fragment."""
    prefix, _, body = _literal_prefix(STRING, raw)
    if "b" in prefix:
        return False
    return _looks_like_sql(_static_head(body))


def _find_dynamic_sql(source: str) -> list[int]:
    """Return the line numbers of dynamic SQL construction sites in *source*.

    A site is one dynamic construction whose static skeleton reads as SQL:

      * an f-string literal (prefix carries ``f``) whose skeleton is SQL;
      * a ``%``-format or ``str.format()`` call whose template is SQL;
      * a run of adjacent literals and ``+``-joined literals whose combined
        skeleton is SQL (``"SELECT ... " f"...{x}" " ..."``), whether or not
        one of the run's literals is an f-string.

    A message or a log line never matches: the test is on SQL structure (a
    statement keyword at the head, or a structural SQL marker inside the
    template), not on the word appearing anywhere in prose.
    """
    tokens = _tokens(source)
    hits: list[int] = []
    seen: set[int] = set()

    def _add(line: int) -> None:
        if line not in seen:
            seen.add(line)
            hits.append(line)

    index = 0
    total = len(tokens)
    while index < total:
        token = tokens[index]
        if not _is_string(token):
            index += 1
            continue
        # A literal run: adjacent literals and +-joined literals.
        chain_end = _additive_chain_end(tokens, index)
        if chain_end > index:
            if _chain_is_sql(tokens[index:chain_end]):
                _add(token.line)
            index = chain_end
            continue
        # A lone literal: dynamic only as an f-string, a % or .format() call.
        following = tokens[index + 1] if index + 1 < total else None
        if _string_is_dynamic(token.string) and _string_is_sql(token.string):
            _add(token.line)
            index += 1
            continue
        if following is not None and following.type == OP:
            if following.string == "%" and _string_is_sql(token.string):
                _add(token.line)
                index += 1
                continue
            if (
                following.string == "."
                and index + 2 < total
                and tokens[index + 2].string == "format"
                and _string_is_sql(token.string)
            ):
                _add(token.line)
                index += 1
                continue
        index += 1
    return sorted(hits)


def _additive_chain_end(tokens: list[_Token], start: int) -> int:
    """Index just past the literal run that opens at *start*.

    A run is a sequence of adjacent string literals (implicit concatenation)
    and string literals joined by ``+``. Returns *start* when the literal is
    not part of a run (a lone literal is handled by the caller), and
    *start + 1* or more for a run. The run is a candidate site only when it
    holds more than one literal or a ``+`` -- a lone literal that is not an
    f-string is not dynamic text.
    """
    index = start
    total = len(tokens)
    end = start
    count = 0
    saw_plus = False
    while index < total:
        if not _is_string(tokens[index]):
            break
        count += 1
        index += 1
        end = index
        if index < total and tokens[index].type == OP and tokens[index].string == "+":
            saw_plus = True
            index += 1
            continue
        if index < total and _is_string(tokens[index]):
            continue
        break
    if count <= 1 and not saw_plus:
        return start
    return end


def _chain_is_sql(tokens: list[_Token]) -> bool:
    """True when the static text of a literal run reads as SQL."""
    pieces: list[str] = []
    for token in tokens:
        if not _is_string(token):
            continue
        _, _, body = _literal_prefix(STRING, token.string)
        pieces.append(_static_head(body))
    return _looks_like_sql("".join(pieces))


def scan_file(path: Path) -> list[int]:
    """Every dynamic SQL construction site in one source file, by line."""
    try:
        source = path.read_text(encoding="utf-8", errors="replace")
    except OSError:  # pragma: no cover - a vanished file is pruned, not crashed
        return []
    return _find_dynamic_sql(source)


def scan_repo(root: Path) -> dict[str, list[int]]:
    """Sites per repository-relative path, for every shipped module."""
    results: dict[str, list[int]] = {}
    for scan_root in _SCAN_ROOTS:
        base = root / scan_root
        if not base.is_dir():
            continue
        for path in sorted(base.rglob("*.py")):
            rel_parts = path.relative_to(root).parts
            if any(part in _SKIP_DIRS for part in rel_parts):
                continue
            hits = scan_file(path)
            if hits:
                results[path.relative_to(root).as_posix()] = hits
    return results


def _load_baseline(path: Path) -> dict:
    if not path.is_file():
        return {"_comment": "fixture", "files": {}, "sites": {}}
    return json.loads(path.read_text(encoding="utf-8"))


def _write_baseline(path: Path, files: dict[str, int], sites: dict[str, dict]) -> None:
    doc = {
        "_comment": (
            "SQL construction sweep guard baseline. Per file, the count of dynamic SQL "
            "construction sites; 'sites' records each reviewed site by line with its "
            "class and a one-line reason. Ratchet: never raise a count and never add a "
            "site without a reviewed entry. Regenerate with: "
            "python3 scripts/check_sql_construction_guard.py --regen"
        ),
        "files": dict(sorted(files.items())),
        "sites": dict(sorted(sites.items())),
    }
    path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")


def _site_key(rel: str, line: int) -> str:
    return f"{rel}:{line}"


def compare(root: Path, baseline: dict) -> tuple[list[str], dict[str, int], dict[str, dict]]:
    """Return ``(problems, files, sites)`` for the tree against *baseline*."""
    scanned = scan_repo(root)
    problems: list[str] = []
    baseline_files = baseline.get("files", {}) or {}
    baseline_sites = baseline.get("sites", {}) or {}
    pruned = set(baseline.get("pruned", []) or [])
    new_files = {rel: len(lines) for rel, lines in scanned.items()}
    for rel, count in new_files.items():
        old = baseline_files.get(rel)
        if old is None:
            problems.append(
                f"new dynamic SQL site(s) in {rel} ({count} site(s)); review and add "
                f"a classified entry to the baseline: "
                f"python3 scripts/check_sql_construction_guard.py --regen"
            )
            continue
        if count > old:
            problems.append(
                f"{rel}: dynamic SQL site count went up ({old} -> {count}); every "
                f"new site needs a reviewed baseline entry"
            )
    for rel, count in baseline_files.items():
        if rel in pruned:
            continue
        now = new_files.get(rel)
        if now is None:
            problems.append(
                f"{rel}: baseline names a file with no dynamic SQL site now; "
                f"prune it explicitly: "
                f"python3 scripts/check_sql_construction_guard.py --prune {rel}"
            )
        elif now < count:
            # A reduced count is fine; the stale entry is recorded by --regen.
            pass
    scanned_sites: dict[str, dict] = {}
    for rel, lines in scanned.items():
        recorded = baseline_sites.get(rel, {}) or {}
        entries: dict[str, dict] = {}
        for line in lines:
            key = str(line)
            entry = recorded.get(key)
            if entry is None:
                problems.append(
                    f"{_site_key(rel, line)}: unreviewed dynamic SQL site; add a "
                    f"classified entry with a one-line reason to the baseline: "
                    f"python3 scripts/check_sql_construction_guard.py --regen"
                )
            else:
                entries[key] = entry
        scanned_sites[rel] = entries
    return problems, new_files, scanned_sites


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--regen", action="store_true", help="rewrite the baseline from the tree")
    parser.add_argument("--prune", nargs="*", default=[], metavar="FILE", help="acknowledge a dropped file entry")
    parser.add_argument("--root", default=str(REPO), help="repository root (default: this checkout)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _arg_parser().parse_args(argv)
    root = Path(args.root).resolve()
    baseline_path = root / "tests" / "sql_construction_baseline.json"
    baseline = _load_baseline(baseline_path)
    if args.regen:
        scanned = scan_repo(root)
        files = {rel: len(lines) for rel, lines in scanned.items()}
        old_sites = baseline.get("sites", {}) or {}
        sites: dict[str, dict] = {}
        for rel, lines in scanned.items():
            recorded = old_sites.get(rel, {}) or {}
            per_file: dict[str, dict] = {}
            for line in lines:
                entry = recorded.get(str(line))
                if entry is not None:
                    per_file[str(line)] = entry
            if per_file:
                sites[rel] = per_file
        _write_baseline(baseline_path, files, sites)
        print(f"sql-construction guard: regenerated {baseline_path} ({len(files)} files)")
        return 0
    if args.prune:
        for rel in args.prune:
            files = baseline.get("files", {}) or {}
            files.pop(rel, None)
            (baseline.get("sites", {}) or {}).pop(rel, None)
            pruned = baseline.get("pruned", []) or []
            if rel not in pruned:
                pruned.append(rel)
            baseline["pruned"] = sorted(pruned)
        baseline["files"] = dict(sorted((baseline.get("files", {}) or {}).items()))
        baseline["sites"] = dict(sorted((baseline.get("sites", {}) or {}).items()))
        baseline_path.write_text(json.dumps(baseline, indent=2) + "\n", encoding="utf-8")
        print(f"sql-construction guard: pruned {', '.join(args.prune)}")
        return 0
    problems, _, _ = compare(root, baseline)
    if problems:
        print("sql-construction guard: FAILED", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 1
    print("sql-construction guard: passed")
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI entry point
    raise SystemExit(main())
