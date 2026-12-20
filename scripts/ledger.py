#!/usr/bin/env python3
"""Living feature ledger for MNEMOS.

The operator rule is: track features as code merges, then pin at major
milestones. This script keeps that ledger honest by deriving everything it can
from git instead of storing it:

  * **The change fragment** — one JSON file per change under
    ``docs/ledger/entries/<id>.json``, exactly like a changelog fragment. Two
    branches that land the same day never touch the same file, so the ledger
    never merges badly.
  * **The merge commit** — derived: the first commit on ``master``'s
    first-parent history that added the fragment. It is not stored, so it
    cannot drift.
  * **The release** — derived: the first ``v*`` tag whose history contains
    that merge commit. Also not stored.
  * **Consumer pins** — ``docs/ledger/pins.json``, append-only records of which
    artifact version a consumer (image digest, downstream pin, ...) took.

Fragment fields (all required unless marked):

    id      slug, matches the file stem
    title   one neutral line
    kind    feature | fix | hardening | port | refactor | docs
    status  open | merged | ported | n-a
    area    short subsystem name (e.g. "api", "persistence", "docs")
    refs    list of free-text refs (v8 ids, branch names); no hosts/addresses
    note    free-text context, optional

``docs/LEDGER.md`` is rendered from these fragments plus git, and
``docs/ledger/frozen/<tag>.json`` is the milestone snapshot written by
``freeze``.

This file extends the ``docs/v8-status/`` audit mechanism rather than
duplicating it: fragments carry the same ids the audits use in ``refs``, and
the rendered page links to the audits.

Subcommands:

  new --from-title TEXT    scaffold a fragment (or --from-commit SHA)
  backfill --range A..B    scaffold a fragment per unledgered code commit
  check [--range A..B]     validate every fragment (fails on error); report
                           missing fragments as a warning that never fails
  render                   write docs/LEDGER.md (deterministic)
  freeze <tag>             write the milestone snapshot for <tag>
  pin <tag> --consumer N --ref V
                           append a consumer pin

A missing fragment is never a merge blocker. ``check`` only fails on
structural problems in the fragments that do exist.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

ENTRY_DIR = Path("docs/ledger/entries")
FROZEN_DIR = Path("docs/ledger/frozen")
PINS_PATH = Path("docs/ledger/pins.json")
LEDGER_MD = Path("docs/LEDGER.md")

KINDS = ("feature", "fix", "hardening", "port", "refactor", "docs")
STATUSES = ("open", "merged", "ported", "n-a")
# check rejects a longer title; scaffolding must produce valid fragments.
MAX_TITLE = 120

# A change is worth a fragment when it touches product code under mnemos/.
CODE_PREFIX = "mnemos/"
# Commits that only touch these are documentation, packaging, or CI work and
# do not need a ledger fragment.
EXEMPT_PREFIXES = ("tests/", "docs/", "ops/", ".github/", ".gitlab-ci.yml", ".gitlab/")

# A ref is free text ("CROSS-T01", "hv/some-branch", "v7.3.4"). Anything that
# looks like a URL, an address, or a mailbox is refused: the ledger is a
# published page, not a place for hosts or addresses.
ADDRESS_RE = re.compile(
    r"(?://"
    r"|\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b"
    r"|\buser@"
    r"|[\w.+-]+@[\w-]+\.[a-z]{2,}\b"
    r"|@[\w.-]+\.(?:lan|local|internal)\b)",
    re.IGNORECASE,
)
SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


# --------------------------------------------------------------------------
# git helpers
# --------------------------------------------------------------------------


def _git(repo: Path, *args: str, check: bool = True) -> str:
    """Run git in ``repo`` and return stripped stdout."""
    proc = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.strip() or proc.stdout.strip()}")
    return proc.stdout.strip()


def _is_git_repo(repo: Path) -> bool:
    return (repo / ".git").exists()


def _tag_exists(repo: Path, tag: str) -> bool:
    return bool(_git(repo, "rev-parse", "-q", "--verify", f"refs/tags/{tag}^{{commit}}", check=False))


def _head_branch(repo: Path) -> str | None:
    out = _git(repo, "symbolic-ref", "--short", "-q", "HEAD", check=False)
    return out or None


def master_ref(repo: Path) -> str:
    """The branch the ledger derives from.

    ``master`` when it exists, otherwise the checked-out branch — so the tool
    works on a work branch that has no local ``master`` ref.
    """
    if _git(repo, "rev-parse", "-q", "--verify", "refs/heads/master", check=False):
        return "master"
    if _git(repo, "rev-parse", "-q", "--verify", "refs/remotes/origin/master", check=False):
        return "origin/master"
    branch = _head_branch(repo)
    if branch:
        return branch
    return "HEAD"


def _commit_exists(repo: Path, rev: str) -> bool:
    return bool(_git(repo, "rev-parse", "-q", "--verify", f"{rev}^{{commit}}", check=False))


def _fragment_add_commits(repo: Path, relpath: str, ref: str) -> list[str]:
    """Commits on ``ref``'s first-parent history that added ``relpath``.

    Ordered oldest first. A file added once has exactly one; a file re-added
    after a revert has several, and the first (the original landing) is the
    merge commit the ledger wants.
    """
    out = _git(
        repo,
        "log",
        "--first-parent",
        "--diff-filter=A",
        "--format=%H",
        "--reverse",
        ref,
        "--",
        relpath,
        check=False,
    )
    return [line.strip() for line in out.splitlines() if line.strip()]


def _tags_containing(repo: Path, commit: str) -> list[str]:
    """``v*`` tags whose history contains ``commit``, lowest version first."""
    out = _git(repo, "tag", "--sort=v:refname", "--contains", commit, check=False)
    tags = [line.strip() for line in out.splitlines() if line.strip()]
    return [t for t in tags if t.startswith("v") and re.match(r"^v\d+\.\d+", t)]


def derive_version(repo: Path, commit: str | None) -> str | None:
    """First release version whose history contains ``commit``."""
    if not commit:
        return None
    contained = _tags_containing(repo, commit)
    return contained[0] if contained else None


def derive_merge_commit(repo: Path, entry_id: str, ref: str | None = None) -> str | None:
    """First commit on the derived history that added the fragment."""
    relpath = (ENTRY_DIR / f"{entry_id}.json").as_posix()
    commits = _fragment_add_commits(repo, relpath, ref or master_ref(repo))
    return commits[0] if commits else None


def short(sha: str | None) -> str:
    return sha[:12] if sha else "—"


# --------------------------------------------------------------------------
# fragments
# --------------------------------------------------------------------------


def entry_paths(repo: Path) -> list[Path]:
    directory = repo / ENTRY_DIR
    if not directory.is_dir():
        return []
    return sorted(p for p in directory.glob("*.json"))


def load_entry(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("fragment must be a JSON object")
    return data


def load_entries(repo: Path) -> list[dict]:
    """Every fragment in the working tree; an unparsable one is kept as a stub
    so ``check`` reports it instead of crashing."""
    out = []
    for path in entry_paths(repo):
        relpath = path.relative_to(repo).as_posix()
        try:
            entry = load_entry(path)
        except (ValueError, OSError) as exc:
            entry = {"_error": str(exc)}
        entry["_path"] = relpath
        entry["_id_from_file"] = path.stem
        out.append(entry)
    return out


def validate_entries(entries: list[dict]) -> list[str]:
    """Structural problems that must fail the check. Empty list == clean."""
    problems: list[str] = []
    seen: dict[str, str] = {}
    for entry in entries:
        where = entry.get("_path", "?")
        if entry.get("_error"):
            problems.append(f"{where}: not valid JSON ({entry['_error']})")
            continue
        entry_id = entry.get("id")
        stem = entry.get("_id_from_file")
        if not isinstance(entry_id, str) or not SLUG_RE.match(entry_id or ""):
            problems.append(f"{where}: id must be a lowercase slug")
        elif entry_id != stem:
            problems.append(f"{where}: id '{entry_id}' must match the file stem '{stem}'")
        if isinstance(entry_id, str):
            if entry_id in seen:
                problems.append(f"{where}: duplicate id '{entry_id}' (also {seen[entry_id]})")
            else:
                seen[entry_id] = where
        if not isinstance(entry.get("title"), str) or not entry["title"].strip():
            problems.append(f"{where}: title is required")
        elif len(entry["title"]) > MAX_TITLE:
            problems.append(f"{where}: title must be at most {MAX_TITLE} characters")
        elif "|" in entry["title"] or "\n" in entry["title"] or "\r" in entry["title"]:
            problems.append(f"{where}: title must not contain '|' or newlines")
        if entry.get("kind") not in KINDS:
            problems.append(f"{where}: kind '{entry.get('kind')}' not one of {', '.join(KINDS)}")
        if entry.get("status") not in STATUSES:
            problems.append(f"{where}: status '{entry.get('status')}' not one of {', '.join(STATUSES)}")
        if not isinstance(entry.get("area"), str) or not entry["area"].strip():
            problems.append(f"{where}: area is required")
        elif "|" in entry["area"] or "\n" in entry["area"] or "\r" in entry["area"]:
            problems.append(f"{where}: area must not contain '|' or newlines")
        refs = entry.get("refs")
        if not isinstance(refs, list) or any(not isinstance(r, str) for r in refs):
            problems.append(f"{where}: refs must be a list of strings")
        else:
            for ref in refs:
                if ADDRESS_RE.search(ref):
                    problems.append(f"{where}: ref '{ref}' looks like a host name or address")
                if "|" in ref or "\n" in ref or "\r" in ref:
                    problems.append(f"{where}: ref '{ref}' must not contain '|' or newlines")
        note = entry.get("note")
        if note is not None and not isinstance(note, str):
            problems.append(f"{where}: note must be a string when present")
        extra = set(entry) - {
            "id",
            "title",
            "kind",
            "status",
            "area",
            "refs",
            "note",
            "_path",
            "_id_from_file",
            "_error",
        }
        if extra:
            problems.append(f"{where}: unknown field(s) {', '.join(sorted(extra))}")
    return problems


def _slugify(text: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
    return slug or "change"


def _title_from_subject(subject: str) -> str:
    """Commit subject -> fragment title, without the common type prefix."""
    title = re.sub(r"^(?:feat|fix|chore|docs|refactor|perf|test|build|ci|revert)(?:\([^)]*\))?!?:\s*", "", subject)
    return title.strip() or subject.strip()


def _fit_title(title: str, limit: int = MAX_TITLE) -> str:
    """Trim a title to the validated length on a word boundary where possible."""
    title = " ".join(title.split())
    if len(title) <= limit:
        return title
    clipped = title[: limit - 1].rstrip()
    if " " in clipped:
        clipped = clipped.rsplit(" ", 1)[0]
    return (clipped or title[: limit - 1]).rstrip() + "…"


def _area_from_paths(paths: list[str]) -> str:
    """Best-effort area: the first package under ``mnemos/`` in the diff, else
    the top-level docs/tests/ops area, else ``core``.

    A package directory names the area (``mnemos/api/routes.py`` -> ``api``).
    A module sitting directly under ``mnemos/`` or a ``__init__`` has no
    package of its own and falls back to ``core``, which keeps the area set
    small and stable rather than growing a value per top-level module.
    """
    for path in paths:
        if path.startswith(CODE_PREFIX):
            parts = path.split("/")
            if len(parts) < 3:
                # ``mnemos/foo.py`` / ``mnemos/__init__.py`` sit in the package
                # root and have no area of their own.
                return "core"
            name = parts[1]
            return name if name and not name.startswith("__") else "core"
    for path in paths:
        if path.startswith("docs/"):
            return "docs"
        if path.startswith("tests/"):
            return "tests"
        if path.startswith("ops/"):
            return "ops"
    return "core"


def _kind_from_subject(subject: str) -> str:
    match = re.match(r"^(feat|fix|chore|docs|refactor|perf|test|build|ci|revert)", subject.lower())
    prefix = match.group(1) if match else ""
    return {
        "feat": "feature",
        "fix": "fix",
        "docs": "docs",
        "refactor": "refactor",
        "perf": "hardening",
        "chore": "docs",
        "build": "docs",
        "ci": "docs",
        "test": "docs",
        "revert": "fix",
    }.get(prefix, "feature")


def _unique_id(repo: Path, base: str) -> str:
    return _unique_id_from(base, {p.stem for p in entry_paths(repo)})


def _unique_id_from(base: str, taken: set[str]) -> str:
    candidate = base
    n = 2
    while candidate in taken:
        candidate = f"{base}-{n}"
        n += 1
    return candidate


def _write_entry(repo: Path, entry: dict) -> Path:
    path = repo / ENTRY_DIR / f"{entry['id']}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(entry, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    return path


def _make_entry(repo: Path, title: str, kind: str, area: str, refs: list[str], note: str) -> dict:
    # Truncate first, then strip hyphens: if char 60 is a separator, truncation
    # can leave a trailing '-' that SLUG_RE would reject. Strip after truncating.
    entry_id = _unique_id(repo, (_slugify(title)[:60].strip("-") or "change"))
    return {
        "id": entry_id,
        # check caps titles at MAX_TITLE; a long commit subject must not write
        # a fragment that fails validation the moment it is scaffolded.
        "title": _fit_title(title),
        "kind": kind,
        "status": "merged",
        "area": area,
        "refs": refs,
        "note": note,
    }


def cmd_new(repo: Path, args: argparse.Namespace) -> int:
    """Scaffold one fragment, optionally filled from a commit or a title."""
    if args.from_commit:
        if not _commit_exists(repo, args.from_commit):
            print(f"ledger new: commit '{args.from_commit}' does not exist", file=sys.stderr)
            return 2
        commit = _git(repo, "rev-parse", f"{args.from_commit}^{{commit}}")
        subject = _git(repo, "log", "-1", "--format=%s", commit)
        paths = [p for p in _git(repo, "show", "--name-only", "--pretty=format:%n", commit).splitlines() if p]
        title = _title_from_subject(subject)
        kind = _kind_from_subject(subject)
        area = _area_from_paths(paths)
        note = f"Backfilled from commit {commit}."
    elif args.from_title:
        title = args.from_title.strip()
        kind = args.kind or "feature"
        area = args.area or "core"
        note = ""
    else:
        print("ledger new: pass --from-title TEXT or --from-commit SHA", file=sys.stderr)
        return 2
    entry = _make_entry(
        repo, title, args.kind or kind, args.area or area, [], args.note if args.note is not None else note
    )
    if args.status:
        entry["status"] = args.status
    elif args.from_title:
        # The author workflow adds the fragment in the same, still-unmerged
        # change, so it starts open. A backfill describes commits that already
        # landed and keeps the "merged" default from _make_entry.
        entry["status"] = "open"
    if args.ref:
        entry["refs"] = args.ref
    path = _write_entry(repo, entry)
    print(f"wrote {path.relative_to(repo).as_posix()}")
    return 0


def _commit_paths(repo: Path, commit: str) -> list[str]:
    out = _git(repo, "show", "--name-only", "--pretty=format:%n", commit, check=False)
    return [p for p in out.splitlines() if p]


def _is_exempt_path(path: str) -> bool:
    """True when ``path`` is a docs/tests/ops/CI path (whole path segments)."""
    for prefix in EXEMPT_PREFIXES:
        if path == prefix:
            return True
        if prefix.endswith("/") and path.startswith(prefix):
            return True
    return False


def _is_exempt(paths: list[str]) -> bool:
    """True when every changed path is docs/tests/ops/CI (or there is none)."""
    return all(_is_exempt_path(p) for p in paths)


def _range_commits(repo: Path, spec: str) -> list[str]:
    out = _git(repo, "rev-list", "--reverse", spec, check=False)
    if not out:
        return []
    return [line for line in out.splitlines() if line]


def parse_range(repo: Path, spec: str) -> list[str]:
    if ".." not in spec:
        raise ValueError(f"range '{spec}' must be BASE..HEAD")
    base, head = spec.split("..", 1)
    for rev in (base or "HEAD", head or "HEAD"):
        if not _commit_exists(repo, rev):
            raise ValueError(f"range '{spec}': ref '{rev}' does not exist")
    return _range_commits(repo, spec)


def unledgered_commits(repo: Path, commits: list[str]) -> list[tuple[str, list[str]]]:
    """Commits that change mnemos/ without a fragment in the same change.

    Attribution is asked of git per commit (``git log --diff-filter=A``)
    rather than of the range as a whole. The range-wide rule this replaces
    returned nothing as soon as *any* fragment appeared anywhere in the
    range, so a release range holding a single fragment silently dropped
    every other code commit from the freeze.
    """
    prefix = ENTRY_DIR.as_posix() + "/"
    # A change may edit code in one commit and add the fragment in the next,
    # so a fragment covers the code commits since the previous fragment (or
    # since the start of the range). This is a deliberate trade-off: a
    # backfill range of N fragment-less commits must yield N fragments, which
    # is indistinguishable from a change split across several commits, so a
    # fragment is allowed to cover the commits that precede it up to the
    # previous fragment boundary. `backfill` still names every commit it
    # scaffolds for, so nothing is lost silently -- it is written down.
    unledgered: list[tuple[str, list[str]]] = []
    pending: list[tuple[str, list[str]]] = []
    for commit in commits:
        paths = _commit_paths(repo, commit)
        introduced = any(
            p.startswith(prefix) and p.endswith(".json")
            for p in _git(
                repo, "log", "-1", "--format=", "--name-only", "--diff-filter=A", commit, check=False
            ).splitlines()
        )
        if introduced:
            pending = []
            continue
        if any(p.startswith(CODE_PREFIX) for p in paths):
            pending.append((commit, paths))
    unledgered.extend(pending)
    return unledgered


def cmd_backfill(repo: Path, args: argparse.Namespace) -> int:
    """Scaffold a fragment for every unledgered code commit in a range.

    Ids are allocated on top of the fragments the range's head already has,
    then assigned oldest commit first so the derived "first commit that added
    the fragment" is the right one.
    """
    try:
        commits = parse_range(repo, args.range)
    except ValueError as exc:
        print(f"ledger backfill: {exc}", file=sys.stderr)
        return 2
    missing = unledgered_commits(repo, commits)
    if not missing:
        print("ledger backfill: nothing to backfill")
        return 0
    head = args.range.split("..", 1)[1] or "HEAD"
    taken = {e["id"] for e in _entries_at(repo, head)}
    for commit, paths in missing:
        subject = _git(repo, "log", "-1", "--format=%s", commit)
        entry = _make_entry(
            repo,
            _title_from_subject(subject),
            _kind_from_subject(subject),
            _area_from_paths(paths),
            [],
            f"Backfilled from commit {commit}.",
        )
        entry["id"] = _unique_id_from(entry["id"], taken)
        taken.add(entry["id"])
        path = _write_entry(repo, entry)
        print(f"wrote {path.relative_to(repo).as_posix()} ({commit[:12]})")
    return 0


def cmd_check(repo: Path, args: argparse.Namespace) -> int:
    """Validate fragments; report missing fragments as a warning only."""
    entries = load_entries(repo)
    problems = validate_entries(entries)
    if problems:
        print("ledger check FAILED:")
        for problem in problems:
            print(f"  {problem}")
        return 1
    if args.range:
        try:
            commits = parse_range(repo, args.range)
        except ValueError as exc:
            print(f"ledger check: {exc}", file=sys.stderr)
            return 2
        missing = unledgered_commits(repo, commits)
        if missing:
            # A warning, never a failure: a missing fragment must not block a
            # merge or add a review round. Freeze backfills it at release time.
            print(
                f"ledger check: warning — {len(missing)} commit(s) in {args.range} "
                "change mnemos/ without a ledger fragment (backfilled at release freeze):"
            )
            for commit, _paths in missing:
                subject = _git(repo, "log", "-1", "--format=%s", commit)
                print(f"  {commit[:12]} {subject}")
        else:
            print(f"ledger check: {args.range} — every code commit carries a fragment")
    counts = _status_counts(entries)
    summary = ", ".join(f"{k} {counts[k]}" for k in STATUSES if counts[k])
    print(f"ledger check passed: {len(entries)} fragment(s); {summary or 'none'}")
    return 0


# --------------------------------------------------------------------------
# render
# --------------------------------------------------------------------------


def _status_counts(entries: list[dict]) -> dict[str, int]:
    counts = {status: 0 for status in STATUSES}
    for entry in entries:
        # Count under the known statuses only. ``check`` rejects an unknown
        # status before render ever runs, and render must not crash (or grow
        # an unexpected row) when it meets one.
        status = entry.get("status", "open")
        if status not in counts:
            status = "open"
        counts[status] += 1
    return counts


def _frozen_attribution(repo: Path) -> dict[str, dict]:
    """id -> frozen snapshot record, from every ``docs/ledger/frozen/*.json``.

    A freeze backfills fragments for commits that landed without one, and
    those files are written after the tag. Re-deriving from ``master`` alone
    would file such an entry under Unreleased (or a later tag) and contradict
    the snapshot, so a id that a snapshot names keeps the snapshot's version
    and commit.
    """
    frozen: dict[str, dict] = {}
    directory = repo / FROZEN_DIR
    if not directory.is_dir():
        return frozen
    records = []
    for path in sorted(directory.glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        tag = data.get("tag") or path.stem
        for record in data.get("entries") or []:
            if isinstance(record, dict) and record.get("id"):
                records.append((_version_key(tag), tag, record))
    # Oldest release wins: a change belongs to the first tag that contained it.
    for _key, tag, record in sorted(records, key=lambda item: item[0]):
        frozen.setdefault(record["id"], {**record, "_version": tag})
    return frozen


def _derived_rows(repo: Path, entries: list[dict], ref: str) -> list[dict]:
    """Attach derived commit/version data to each entry, sorted by commit."""
    frozen = _frozen_attribution(repo)
    rows = []
    for entry in entries:
        snapshot = frozen.get(entry["id"])
        if snapshot:
            rows.append({**entry, "_commit": snapshot.get("commit"), "_version": snapshot["_version"]})
            continue
        commit = derive_merge_commit(repo, entry["id"], ref)
        version = derive_version(repo, commit) if commit else None
        rows.append({**entry, "_commit": commit, "_version": version})
    rows.sort(key=lambda row: (row["_commit"] or "~", row["id"]))
    return rows


def render_markdown(repo: Path, entries: list[dict] | None = None, ref: str | None = None) -> str:
    """Deterministic rendering of docs/LEDGER.md."""
    ref = ref or master_ref(repo)
    entries = entries if entries is not None else load_entries(repo)
    rows = _derived_rows(repo, entries, ref)
    counts = _status_counts(entries)

    lines: list[str] = []
    lines.append("# Feature ledger")
    lines.append("")
    lines.append("Living ledger of MNEMOS features and changes. Generated — do not edit by hand.")
    lines.append("")
    lines.append("Each change is one fragment under `docs/ledger/entries/`; the merge commit below is")
    lines.append("derived from git (the first commit on `master`'s first-parent history that added the")
    lines.append("fragment) and the version is the first `v*` tag containing it. Rebuild this page with")
    lines.append("`python3 scripts/ledger.py render` at release freeze, alongside")
    lines.append("`python3 scripts/ledger.py freeze <tag>`. The commit column is ref-relative, so the page")
    lines.append("is regenerated when the ledger is pinned rather than drift-checked in CI.")
    lines.append("")
    lines.append("Per-area status audits: [CROSS](v8-status/CROSS.md) (`docs/v8-status/CROSS.md`).")
    lines.append("")
    lines.append("## Status")
    lines.append("")
    lines.append("| status | count |")
    lines.append("| --- | --- |")
    for status in STATUSES:
        lines.append(f"| {status} | {counts[status]} |")
    lines.append(f"| **total** | **{len(entries)}** |")
    lines.append("")

    released: dict[str, list[dict]] = {}
    unreleased: list[dict] = []
    for row in rows:
        if row["_version"]:
            released.setdefault(row["_version"], []).append(row)
        else:
            unreleased.append(row)

    def _escape_cell(text: str) -> str:
        """Escape markdown table cell text: pipes become \\|, newlines become spaces."""
        return text.replace("|", "\\|").replace("\n", " ").replace("\r", " ")

    def _table(items: list[dict]) -> list[str]:
        out = ["| id | title | kind | status | area | refs | commit |", "| --- | --- | --- | --- | --- | --- | --- |"]
        for row in items:
            refs = ", ".join(row.get("refs") or []) or "—"
            out.append(
                f"| `{row['id']}` | {_escape_cell(row.get('title', ''))} | {_escape_cell(row.get('kind', ''))} "
                f"| {_escape_cell(row.get('status', ''))} | {_escape_cell(row.get('area', ''))} | {_escape_cell(refs)} "
                f"| {short(row['_commit'])} |"
            )
        return out

    lines.append("## Unreleased")
    lines.append("")
    if unreleased:
        lines.extend(_table(unreleased))
    else:
        lines.append("_No unreleased fragments._")
    lines.append("")

    for version in sorted(released, key=_version_key, reverse=True):
        lines.append(f"## {version}")
        lines.append("")
        lines.extend(_table(released[version]))
        lines.append("")

    return "\n".join(lines).rstrip("\n") + "\n"


def _version_key(tag: str) -> tuple[int, ...]:
    parts = re.findall(r"\d+", tag)
    return tuple(int(p) for p in parts) or (0,)


def cmd_render(repo: Path, args: argparse.Namespace) -> int:
    text = render_markdown(repo)
    path = repo / LEDGER_MD
    if getattr(args, "check", False):
        # Drift check for CI: the committed page must match a fresh render.
        if not path.is_file() or path.read_text(encoding="utf-8") != text:
            print(f"{LEDGER_MD.as_posix()} is out of date — run: python3 scripts/ledger.py render")
            return 1
        print(f"{LEDGER_MD.as_posix()} is up to date")
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    print(f"wrote {LEDGER_MD.as_posix()}")
    return 0


# --------------------------------------------------------------------------
# freeze / pin
# --------------------------------------------------------------------------


def _previous_tags(repo: Path) -> list[str]:
    out = _git(repo, "tag", "-l", "v*", "--sort=v:refname", check=False)
    return [t for t in out.splitlines() if re.match(r"^v\d+\.\d+", t)]


def cmd_freeze(repo: Path, args: argparse.Namespace) -> int:
    """Write the milestone snapshot for a tag; backfill it first."""
    tag = args.tag
    if not _tag_exists(repo, tag):
        print(f"ledger freeze: tag '{tag}' does not exist", file=sys.stderr)
        return 2
    tag_commit = _git(repo, "rev-parse", f"{tag}^{{commit}}")
    master = master_ref(repo)
    inside = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", tag_commit, master],
        capture_output=True,
        text=True,
    )
    if inside.returncode != 0:
        print(f"ledger freeze: tag '{tag}' is not contained in {master}", file=sys.stderr)
        return 2
    out_path = repo / FROZEN_DIR / f"{tag}.json"
    if out_path.exists():
        print(
            f"ledger freeze: {out_path.relative_to(repo).as_posix()} already exists (frozen files are never rewritten)",
            file=sys.stderr,
        )
        return 2

    # Backfill anything unledgered since the previous tag so the frozen
    # section is complete.
    previous = [t for t in _previous_tags(repo) if _version_key(t) < _version_key(tag)]
    if previous:
        base = _git(repo, "rev-parse", f"{previous[-1]}^{{commit}}")
        commits = _range_commits(repo, f"{base}..{tag_commit}")
    else:
        # No earlier release: every commit up to the tag belongs to this
        # snapshot, including the repository's first commit -- it can already
        # touch mnemos/, so it must not be treated as scaffolding and dropped.
        # An empty repository (no commits reachable from the tag) yields no
        # commits rather than raising on an empty list.
        commits = _range_commits(repo, tag_commit)
    missing = unledgered_commits(repo, commits)
    entries = {e["id"]: e for e in _entries_at(repo, tag_commit)}
    taken = set(entries)
    # Backfilled fragments carry the code commit they were scaffolded from as
    # an explicit attribution: they are not in the tag's history yet.
    backfilled: dict[str, str] = {}
    for commit, paths in missing:
        subject = _git(repo, "log", "-1", "--format=%s", commit)
        entry = _make_entry(
            repo,
            _title_from_subject(subject),
            _kind_from_subject(subject),
            _area_from_paths(paths),
            [],
            f"Backfilled from commit {commit}.",
        )
        entry["id"] = _unique_id_from(entry["id"], taken)
        taken.add(entry["id"])
        backfilled[entry["id"]] = commit
        entries[entry["id"]] = entry
        path = _write_entry(repo, entry)
        print(f"backfilled {path.relative_to(repo).as_posix()} ({commit[:12]})")

    # The snapshot is the tag tree plus exactly the fragments this run
    # backfilled -- never whatever else happens to sit in the working tree.
    ordered = [entries[k] for k in sorted(entries)]
    rows = _derived_rows(repo, ordered, tag_commit)
    for row in rows:
        row["_commit"] = backfilled.get(row["id"]) or row["_commit"]
    rows.sort(key=lambda row: (row["_commit"] or "~", row["id"]))
    payload = {
        "tag": tag,
        "commit": tag_commit,
        "entries": [
            {
                "id": row["id"],
                "title": row.get("title", ""),
                "kind": row.get("kind", ""),
                "status": row.get("status", ""),
                "area": row.get("area", ""),
                "commit": row["_commit"],
            }
            for row in rows
        ],
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out_path.relative_to(repo).as_posix()} ({len(payload['entries'])} entries)")
    return 0


def _entries_at(repo: Path, rev: str) -> list[dict]:
    """Fragments present in ``rev``'s tree (not the working tree)."""
    out = _git(repo, "ls-tree", "-r", "--name-only", rev, "--", ENTRY_DIR.as_posix(), check=False)
    entries = []
    for relpath in out.splitlines():
        if not relpath.endswith(".json"):
            continue
        raw = _git(repo, "show", f"{rev}:{relpath}", check=False)
        if not raw:
            continue
        entry = json.loads(raw)
        entry["_path"] = relpath
        entry["_id_from_file"] = Path(relpath).stem
        entries.append(entry)
    entries.sort(key=lambda e: e.get("id", ""))
    return entries


def _load_pins(repo: Path) -> list[dict]:
    path = repo / PINS_PATH
    if not path.is_file():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    return data.get("pins", []) if isinstance(data, dict) else []


def cmd_pin(repo: Path, args: argparse.Namespace) -> int:
    """Append a consumer pin record; never rewrite existing records."""
    if not _tag_exists(repo, args.tag):
        print(f"ledger pin: tag '{args.tag}' does not exist", file=sys.stderr)
        return 2
    pins = _load_pins(repo)
    # Append-only: a consumer's latest pin for a tag is the one that counts,
    # but the record it superseded is kept with a `superseded` timestamp
    # rather than overwritten, so the history of what a consumer took is
    # never lost.
    for pin in pins:
        if pin.get("tag") == args.tag and pin.get("consumer") == args.consumer and not pin.get("superseded"):
            if pin.get("ref") == args.ref:
                print(f"ledger pin: '{args.consumer}' already pinned to '{args.ref}' for {args.tag}")
                return 0
            pin["superseded"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    pins.append(
        {
            "tag": args.tag,
            "consumer": args.consumer,
            "ref": args.ref,
            "recorded": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
    )
    path = repo / PINS_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"pins": pins}, indent=2) + "\n", encoding="utf-8")
    print(f"pinned {args.consumer} -> {args.ref} at {args.tag}")
    return 0


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Living feature ledger for MNEMOS.")
    parser.add_argument(
        "--repo",
        type=Path,
        default=None,
        help="repository root (default: this script's repo root)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_new = sub.add_parser("new", help="scaffold a fragment")
    p_new.add_argument("--from-commit", default=None, help="fill from a commit subject")
    p_new.add_argument("--from-title", default=None, help="fill from a plain title")
    p_new.add_argument("--kind", choices=KINDS, default=None)
    p_new.add_argument("--area", default=None)
    p_new.add_argument("--status", choices=STATUSES, default=None)
    p_new.add_argument("--ref", action="append", default=[], help="add a ref (repeatable)")
    p_new.add_argument("--note", default=None)

    p_backfill = sub.add_parser("backfill", help="scaffold fragments for a commit range")
    p_backfill.add_argument("--range", required=True, dest="range", help="BASE..HEAD")

    p_check = sub.add_parser("check", help="validate fragments")
    p_check.add_argument("--range", default=None, help="report unledgered commits in BASE..HEAD (warning only)")

    p_render = sub.add_parser("render", help="write docs/LEDGER.md")
    p_render.add_argument("--check", action="store_true", help="fail when the committed page is stale")

    p_freeze = sub.add_parser("freeze", help="write the milestone snapshot for a tag")
    p_freeze.add_argument("tag")

    p_pin = sub.add_parser("pin", help="record a consumer pin for a tag")
    p_pin.add_argument("tag")
    p_pin.add_argument("--consumer", required=True)
    p_pin.add_argument("--ref", required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    repo = (args.repo or Path(os.environ.get("MNEMOS_LEDGER_REPO", "") or REPO)).resolve()
    if not _is_git_repo(repo):
        print(f"ledger: {repo} is not a git repository", file=sys.stderr)
        return 2
    handlers = {
        "new": cmd_new,
        "backfill": cmd_backfill,
        "check": cmd_check,
        "render": cmd_render,
        "freeze": cmd_freeze,
        "pin": cmd_pin,
    }
    return handlers[args.command](repo, args)


if __name__ == "__main__":
    sys.exit(main())
