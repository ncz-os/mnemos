"""Unit tests for the living feature ledger (``scripts/ledger.py``).

Every case builds a throwaway git repository, so the script under test uses
only git commands the fixture owns: derivation of the merge commit and release
version, the missing-fragment report (a warning, never a failure), fragment
scaffolding, freeze refusals, deterministic rendering, and append-only pins.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

LEDGER = Path(__file__).resolve().parents[1] / "scripts" / "ledger.py"

GIT_ENV = {
    "GIT_AUTHOR_NAME": "Ledger Fixture",
    "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
    "GIT_COMMITTER_NAME": "Ledger Fixture",
    "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
}


class Fixture:
    """A minimal repository with the ledger script copied in."""

    def __init__(self, root: Path):
        self.root = root
        (root / "scripts").mkdir(parents=True, exist_ok=True)
        script = root / "scripts" / "ledger.py"
        script.write_text(LEDGER.read_text(encoding="utf-8"), encoding="utf-8")
        (root / "mnemos").mkdir()
        self.git("init", "-q", "-b", "master")

    # -- git ---------------------------------------------------------

    def git(self, *args: str) -> str:
        env = dict(os.environ)
        env.update(GIT_ENV)
        proc = subprocess.run(
            ["git", "-c", "commit.gpgsign=false", *args],
            cwd=self.root,
            capture_output=True,
            text=True,
            env=env,
        )
        assert proc.returncode == 0, proc.stderr
        return proc.stdout.strip()

    def commit(self, relpath: str, content: str, message: str) -> str:
        path = self.root / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        self.git("add", relpath)
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")

    def tag(self, name: str) -> None:
        self.git("tag", name)

    # -- ledger ------------------------------------------------------

    def run(self, *args: str, check: bool = False) -> subprocess.CompletedProcess:
        proc = subprocess.run(
            [sys.executable, str(self.root / "scripts" / "ledger.py"), *args],
            cwd=self.root,
            capture_output=True,
            text=True,
            env={**os.environ, **GIT_ENV},
        )
        if check:
            assert proc.returncode == 0, proc.stdout + proc.stderr
        return proc

    def write_fragment(self, entry: dict) -> Path:
        path = self.root / "docs" / "ledger" / "entries" / f"{entry['id']}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(entry, indent=2) + "\n", encoding="utf-8")
        return path

    def commit_fragment(self, entry: dict, message: str = "Add ledger fragment") -> str:
        self.write_fragment(entry)
        self.git("add", str(Path("docs/ledger/entries") / f"{entry['id']}.json"))
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")


def fragment(entry_id: str, **overrides) -> dict:
    entry = {
        "id": entry_id,
        "title": "Add a capability",
        "kind": "feature",
        "status": "merged",
        "area": "api",
        "refs": [],
        "note": "",
    }
    entry.update(overrides)
    return entry


def base_repo(tmp_path: Path) -> Fixture:
    fx = Fixture(tmp_path / "repo")
    fx.commit("README.md", "base\n", "Initial commit")
    return fx


# --------------------------------------------------------------------------
# derivation
# --------------------------------------------------------------------------


def test_derives_merge_commit_from_first_parent_master(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    # A feature branch lands with a merge commit; the fragment is added on the
    # side branch, so the first commit on master's first-parent history that
    # adds it is the merge.
    fx.git("checkout", "-q", "-b", "feat/x")
    fx.commit("mnemos/feature.py", "x = 1\n", "feat: add feature module")
    fx.commit_fragment(fragment("add-feature-module"))
    fx.git("checkout", "-q", "master")
    fx.commit("README.md", "base\nmore\n", "Unrelated master commit")
    fx.git("merge", "-q", "--no-ff", "-m", "Merge feat/x", "feat/x")
    merge_commit = fx.git("rev-parse", "HEAD")

    data = ledger_module(fx)
    assert data.derive_merge_commit(fx.root, "add-feature-module") == merge_commit


def test_derives_first_version_containing_the_fragment(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    commit = fx.commit_fragment(fragment("first-release-item"))
    fx.tag("v7.4.0")
    fx.commit("README.md", "later\n", "Later commit")
    fx.tag("v7.5.0")

    data = ledger_module(fx)
    assert data.derive_version(fx.root, commit) == "v7.4.0"


def test_version_is_unreleased_before_any_tag(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    commit = fx.commit_fragment(fragment("pending-item"))
    data = ledger_module(fx)
    assert data.derive_version(fx.root, commit) is None


def ledger_module(fx: Fixture):
    """Import the fixture's copy of the script so the module under test and
    the CLI are the same code."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("ledger_fixture", fx.root / "scripts" / "ledger.py")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


# --------------------------------------------------------------------------
# check --range: report, never block
# --------------------------------------------------------------------------


def test_range_report_warns_without_fragment_and_exits_zero(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("mnemos/api/route.py", "route = 1\n", "feat: add a route")

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0, "a missing fragment must never fail the check"
    assert "warning" in proc.stdout
    assert "add a route" in proc.stdout


def test_range_report_is_quiet_with_a_fragment(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("mnemos/api/route.py", "route = 1\n", "feat: add a route")
    fx.commit_fragment(fragment("add-a-route"))

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0
    assert "warning" not in proc.stdout
    assert "every code commit carries a fragment" in proc.stdout


def test_range_report_is_quiet_for_test_only_changes(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("tests/test_route.py", "def test_x():\n    assert True\n", "test: cover the route")
    fx.commit("docs/GUIDE.md", "guide\n", "docs: describe the route")
    fx.commit(".gitlab-ci.yml", "stages: []\n", "ci: touch pipeline")

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0
    assert "warning" not in proc.stdout


def test_range_report_names_a_code_commit_that_follows_a_fragment(tmp_path: Path) -> None:
    # A fragment must not hide a code commit that lands after it.
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("mnemos/api/route.py", "route = 1\n", "feat: add a route")
    fx.commit_fragment(fragment("add-a-route"))
    fx.commit("mnemos/api/later.py", "later = 1\n", "feat: add a later route")

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0
    assert "add a later route" in proc.stdout


def test_range_report_accepts_a_fragment_added_after_its_code_commit(tmp_path: Path) -> None:
    # The split-change pattern: edit code, then add the fragment in the next
    # commit. The fragment covers the change it was added for.
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("mnemos/api/route.py", "route = 1\n", "feat: add a route")
    fx.commit_fragment(fragment("add-a-route"))

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0
    assert "warning" not in proc.stdout


def test_check_fails_on_invalid_status(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("bad-status", status="done"))

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "bad-status" in proc.stdout


def test_check_fails_on_duplicate_id(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.write_fragment(fragment("dup"))
    # Two files, different stems, both claiming the same id. The second one
    # must be reported as a duplicate even though its stem differs.
    dup_two = fx.root / "docs" / "ledger" / "entries" / "dup-two.json"
    dup_two.write_text(json.dumps(fragment("dup")), encoding="utf-8")

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "duplicate id" in proc.stdout


def test_check_fails_on_missing_required_field(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    broken = fragment("missing-title")
    del broken["title"]
    fx.commit_fragment(broken)

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "title is required" in proc.stdout


def test_check_fails_on_pipe_in_title(tmp_path: Path) -> None:
    # A pipe in the title breaks markdown table rendering; check must reject it.
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("pipe-title", title="Fix a | b table"))

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "title must not contain '|' or newlines" in proc.stdout


def test_check_fails_on_newline_in_area(tmp_path: Path) -> None:
    # A newline in the area breaks markdown table rendering; check must reject it.
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("newline-area", area="api\ncore"))

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "area must not contain '|' or newlines" in proc.stdout


def test_check_fails_on_pipe_in_refs(tmp_path: Path) -> None:
    # A pipe in a ref breaks markdown table rendering; check must reject it.
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("pipe-refs", refs=["v8-T01", "broken|ref"]))

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "must not contain '|' or newlines" in proc.stdout


# --------------------------------------------------------------------------
# new / backfill
# --------------------------------------------------------------------------


def test_new_from_commit_fills_fields(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit("mnemos/persistence/store.py", "store = 1\n", "feat: add a portable store")

    proc = fx.run("new", "--from-commit", "HEAD", check=True)
    assert "wrote" in proc.stdout
    entries = list((fx.root / "docs" / "ledger" / "entries").glob("*.json"))
    assert len(entries) == 1
    entry = json.loads(entries[0].read_text(encoding="utf-8"))
    assert entry["id"] == "add-a-portable-store"
    assert entry["title"] == "add a portable store"
    assert entry["kind"] == "feature"
    assert entry["area"] == "persistence"


def test_new_from_title_scaffolds_a_valid_fragment(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.run("new", "--from-title", "Pin consumer images", "--area", "ops", check=True)
    entries = list((fx.root / "docs" / "ledger" / "entries").glob("*.json"))
    entry = json.loads(entries[0].read_text(encoding="utf-8"))
    assert entry["id"] == "pin-consumer-images"
    assert entry["area"] == "ops"
    assert fx.run("check").returncode == 0


def test_new_from_title_defaults_to_open(tmp_path: Path) -> None:
    # The author adds the fragment in the same, still-unmerged change.
    fx = base_repo(tmp_path)
    fx.run("new", "--from-title", "Add a route", check=True)
    entry = json.loads(next((fx.root / "docs" / "ledger" / "entries").glob("*.json")).read_text(encoding="utf-8"))
    assert entry["status"] == "open"


def test_new_from_commit_stays_merged(tmp_path: Path) -> None:
    # A backfill describes a commit that already landed.
    fx = base_repo(tmp_path)
    fx.commit("mnemos/store.py", "s = 1\n", "feat: add a store")
    fx.run("new", "--from-commit", "HEAD", check=True)
    entry = json.loads(next((fx.root / "docs" / "ledger" / "entries").glob("*.json")).read_text(encoding="utf-8"))
    assert entry["status"] == "merged"


def test_new_from_a_commit_with_a_long_subject_writes_a_valid_fragment(tmp_path: Path) -> None:
    # _title_from_subject copies the subject verbatim; a long one must not
    # produce a fragment that check then rejects.
    fx = base_repo(tmp_path)
    fx.commit("mnemos/store.py", "s = 1\n", "feat: " + "a very wordy subject " * 12)
    fx.run("new", "--from-commit", "HEAD", check=True)
    entry = json.loads(next((fx.root / "docs" / "ledger" / "entries").glob("*.json")).read_text(encoding="utf-8"))
    assert len(entry["title"]) <= 120
    assert fx.run("check").returncode == 0


def test_new_from_title_with_separator_at_truncation_boundary(tmp_path: Path) -> None:
    # If char 60 of the slug is a separator (hyphen), truncation can leave a
    # trailing '-' that SLUG_RE rejects. The fix strips hyphens after truncating.
    fx = base_repo(tmp_path)
    # 59 x's + space + y = 61 chars; slug will be 61 chars, truncating at 60
    # leaves a trailing separator that must be stripped.
    title = "x" * 59 + " y"
    fx.run("new", "--from-title", title, check=True)
    entry_path = next((fx.root / "docs" / "ledger" / "entries").glob("*.json"))
    entry = json.loads(entry_path.read_text(encoding="utf-8"))
    # The id must be a valid slug with no trailing hyphen.
    assert entry["id"] == entry_path.stem
    assert not entry["id"].endswith("-")
    # check must accept what new produced.
    assert fx.run("check").returncode == 0


def test_new_rejects_unknown_commit(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    proc = fx.run("new", "--from-commit", "0" * 40)
    assert proc.returncode == 2


def test_backfill_covers_every_unledgered_commit(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("mnemos/a.py", "a = 1\n", "feat: first module")
    fx.commit("mnemos/b.py", "b = 1\n", "fix: second module")
    fx.commit("tests/test_a.py", "def test_a():\n    pass\n", "test: cover a")

    proc = fx.run("backfill", "--range", f"{base}..HEAD", check=True)
    assert proc.stdout.count("wrote") == 2, proc.stdout

    # The report reads the range's commits, so commit the backfilled files.
    fx.git("add", "docs/ledger/entries")
    fx.git("commit", "-q", "-m", "Backfill ledger fragments")
    quiet = fx.run("check", "--range", f"{base}..HEAD")
    assert quiet.returncode == 0
    assert "warning" not in quiet.stdout


# --------------------------------------------------------------------------
# freeze
# --------------------------------------------------------------------------


def test_freeze_writes_ordered_snapshot(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    first = fx.commit_fragment(fragment("first-item"))
    fx.tag("v7.4.0")

    proc = fx.run("freeze", "v7.4.0", check=True)
    assert "wrote" in proc.stdout
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert frozen["tag"] == "v7.4.0"
    assert frozen["entries"][0]["id"] == "first-item"
    assert frozen["entries"][0]["commit"] == first


def test_freeze_refuses_unknown_tag(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    proc = fx.run("freeze", "v9.9.9")
    assert proc.returncode == 2
    assert "does not exist" in proc.stderr


def test_freeze_refuses_tag_outside_master(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.git("checkout", "-q", "-b", "side")
    fx.commit("README.md", "side\n", "Side commit")
    fx.tag("v7.4.0")
    fx.git("checkout", "-q", "master")

    proc = fx.run("freeze", "v7.4.0")
    assert proc.returncode == 2
    assert "not contained" in proc.stderr


def test_freeze_refuses_to_overwrite(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("first-item"))
    fx.tag("v7.4.0")
    fx.run("freeze", "v7.4.0", check=True)
    frozen = fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json"
    before = frozen.read_text(encoding="utf-8")

    proc = fx.run("freeze", "v7.4.0")
    assert proc.returncode == 2
    assert "already exists" in proc.stderr
    assert frozen.read_text(encoding="utf-8") == before


def test_freeze_backfills_an_unledgered_commit(tmp_path: Path) -> None:
    # A release cut after a previous tag ranges from that tag, so only the
    # commits since then are candidates for backfill.
    fx = base_repo(tmp_path)
    fx.tag("v7.3.0")
    fx.commit("mnemos/new.py", "new = 1\n", "feat: late module")
    fx.tag("v7.4.0")

    late = fx.git("rev-parse", "HEAD^{commit}")
    proc = fx.run("freeze", "v7.4.0", check=True)
    assert "backfilled" in proc.stdout
    entries = list((fx.root / "docs" / "ledger" / "entries").glob("*.json"))
    assert len(entries) == 1
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert [e["id"] for e in frozen["entries"]] == ["late-module"]
    assert frozen["entries"][0]["commit"] == late


# --------------------------------------------------------------------------
# render / pin
# --------------------------------------------------------------------------


def test_render_is_deterministic_and_groups_by_version(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("released-item"))
    fx.tag("v7.4.0")
    fx.commit_fragment(fragment("pending-item", title="Pending work"))
    fx.commit("mnemos/later.py", "later = 1\n", "feat: later")
    fx.write_fragment(fragment("later-change"))

    fx.run("render", check=True)
    first = (fx.root / "docs" / "LEDGER.md").read_text(encoding="utf-8")
    fx.run("render", check=True)
    second = (fx.root / "docs" / "LEDGER.md").read_text(encoding="utf-8")

    assert first == second
    assert "## Unreleased" in first
    assert "## v7.4.0" in first
    assert "CROSS.md" in first
    released_block = first.split("## v7.4.0", 1)[1]
    assert "released-item" in released_block
    unreleased_block = first.split("## Unreleased", 1)[1].split("## v7.4.0", 1)[0]
    assert "pending-item" in unreleased_block


def test_pin_is_append_only(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("pin-item"))
    fx.tag("v7.4.0")

    fx.run("pin", "v7.4.0", "--consumer", "server-image", "--ref", "sha256:aaa", check=True)
    fx.run("pin", "v7.4.0", "--consumer", "knemon", "--ref", "7.4.0", check=True)
    first = json.loads((fx.root / "docs" / "ledger" / "pins.json").read_text(encoding="utf-8"))
    assert [p["consumer"] for p in first["pins"]] == ["server-image", "knemon"]

    # A new consumer never rewrites the earlier records.
    fx.run("pin", "v7.4.0", "--consumer", "ncz-image", "--ref", "ghcr@sha256:bbb", check=True)
    second = json.loads((fx.root / "docs" / "ledger" / "pins.json").read_text(encoding="utf-8"))
    assert second["pins"][:2] == first["pins"]
    assert len(second["pins"]) == 3


def test_pin_repin_supersedes_the_consumer_record(tmp_path: Path) -> None:
    # Re-pinning a consumer keeps the record it replaces (marked superseded)
    # instead of overwriting it: pins are append-only.
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("pin-item"))
    fx.tag("v7.4.0")
    fx.run("pin", "v7.4.0", "--consumer", "server-image", "--ref", "sha256:aaa", check=True)
    fx.run("pin", "v7.4.0", "--consumer", "server-image", "--ref", "sha256:bbb", check=True)

    pins = json.loads((fx.root / "docs" / "ledger" / "pins.json").read_text(encoding="utf-8"))["pins"]
    assert [(p["consumer"], p["ref"]) for p in pins] == [("server-image", "sha256:aaa"), ("server-image", "sha256:bbb")]
    assert pins[0]["superseded"], "the superseded record keeps its timestamp"
    assert "superseded" not in pins[1], "the live record is not marked superseded"


def test_pin_same_ref_twice_is_a_no_op(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("pin-item"))
    fx.tag("v7.4.0")
    fx.run("pin", "v7.4.0", "--consumer", "server-image", "--ref", "sha256:aaa", check=True)
    fx.run("pin", "v7.4.0", "--consumer", "server-image", "--ref", "sha256:aaa", check=True)

    pins = json.loads((fx.root / "docs" / "ledger" / "pins.json").read_text(encoding="utf-8"))["pins"]
    assert len(pins) == 1


def test_pin_refuses_unknown_tag(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    proc = fx.run("pin", "v9.9.9", "--consumer", "server-image", "--ref", "x")
    assert proc.returncode == 2


def test_check_reports_unparsable_fragment(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    broken = fx.root / "docs" / "ledger" / "entries" / "broken.json"
    broken.parent.mkdir(parents=True, exist_ok=True)
    broken.write_text("{not json", encoding="utf-8")

    proc = fx.run("check")
    assert proc.returncode == 1
    assert "not valid JSON" in proc.stdout


def test_exempt_paths_respect_segment_boundaries(tmp_path: Path) -> None:
    # Exempt roots are matched on whole segments: `tests/` is exempt but
    # `tests_helper.py` at the root is not, so the near-miss is still judged
    # by the code rule.
    fx = base_repo(tmp_path)
    fx.commit("tests_helper.py", "x = 1\n", "chore: add a root helper module")

    data = ledger_module(fx)
    assert data._is_exempt_path("tests_helper.py") is False
    assert data._is_exempt_path("tests/test_a.py") is True


def test_a_file_outside_the_package_is_not_product_code(tmp_path: Path) -> None:
    # Only mnemos/ is product code: a root README or packaging change is not
    # a missing ledger fragment.
    fx = base_repo(tmp_path)
    base = fx.git("rev-parse", "HEAD")
    fx.commit("README.md", "readme\n", "docs: update the readme")
    fx.commit("pyproject.toml", "[project]\n", "build: bump metadata")

    proc = fx.run("check", "--range", f"{base}..HEAD")
    assert proc.returncode == 0
    assert "warning" not in proc.stdout


def test_freeze_snapshot_ignores_unrelated_working_tree_fragments(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit_fragment(fragment("in-tag"))
    fx.tag("v7.4.0")
    # A fragment present only in the working tree belongs to no tag.
    fx.write_fragment(fragment("not-in-tag"))

    fx.run("freeze", "v7.4.0", check=True)
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert [e["id"] for e in frozen["entries"]] == ["in-tag"]


def test_freeze_records_full_commit_shas(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    commit = fx.commit_fragment(fragment("full-sha"))
    fx.tag("v7.4.0")

    fx.run("freeze", "v7.4.0", check=True)
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert frozen["entries"][0]["commit"] == commit
    assert len(frozen["entries"][0]["commit"]) == 40


def test_render_check_reports_drift(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.run("render", check=True)
    assert fx.run("render", "--check").returncode == 0

    fx.commit_fragment(fragment("after-render"))
    proc = fx.run("render", "--check")
    assert proc.returncode == 1
    assert "out of date" in proc.stdout


def test_new_from_commit_writes_a_full_sha_note(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    commit = fx.commit("mnemos/store.py", "s = 1\n", "feat: add a store")
    fx.run("new", "--from-commit", "HEAD", check=True)
    entries = list((fx.root / "docs" / "ledger" / "entries").glob("*.json"))
    entry = json.loads(entries[0].read_text(encoding="utf-8"))
    assert entry["note"] == f"Backfilled from commit {commit}."


def test_area_is_the_package_under_mnemos(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit("mnemos/persistence/store.py", "s = 1\n", "feat: add a store")
    fx.run("new", "--from-commit", "HEAD", check=True)
    entry = json.loads(next((fx.root / "docs" / "ledger" / "entries").glob("*.json")).read_text(encoding="utf-8"))
    assert entry["area"] == "persistence"


def test_area_for_a_module_in_the_package_root_is_core(tmp_path: Path) -> None:
    fx = base_repo(tmp_path)
    fx.commit("mnemos/module.py", "m = 1\n", "feat: add a module")
    fx.run("new", "--from-commit", "HEAD", check=True)
    entry = json.loads(next((fx.root / "docs" / "ledger" / "entries").glob("*.json")).read_text(encoding="utf-8"))
    assert entry["area"] == "core"


def test_freeze_keeps_every_code_commit_when_one_fragment_exists(tmp_path: Path) -> None:
    # One fragment in the range must not mark every other code commit as
    # ledgered: that silently empties the frozen section.
    fx = Fixture(tmp_path / "repo")
    fx.commit("mnemos/a.py", "a = 1\n", "feat: add a")
    fx.tag("v7.3.0")
    fx.commit("mnemos/b.py", "b = 1\n", "feat: add b")
    fx.commit_fragment(fragment("add-b"))
    fx.commit("mnemos/c.py", "c = 1\n", "feat: add c")
    fx.tag("v7.4.0")

    fx.run("freeze", "v7.4.0", check=True)
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert sorted(e["id"] for e in frozen["entries"]) == ["add-b", "add-c"]


def test_freeze_then_render_files_a_backfilled_entry_under_its_tag(tmp_path: Path) -> None:
    # The freeze backfills a fragment after the tag; render must take the
    # snapshot's attribution instead of filing the entry under Unreleased.
    fx = base_repo(tmp_path)
    fx.commit("mnemos/late.py", "late = 1\n", "feat: late module")
    fx.tag("v7.4.0")

    fx.run("freeze", "v7.4.0", check=True)
    fx.run("render", check=True)
    page = (fx.root / "docs" / "LEDGER.md").read_text(encoding="utf-8")
    released = page.split("## v7.4.0", 1)[1]
    assert "late-module" in released
    assert "late-module" not in page.split("## v7.4.0", 1)[0]


def test_freeze_of_the_first_tag_covers_the_repository_root_commit(tmp_path: Path) -> None:
    # With no earlier v* tag there is no previous release to range against, so
    # the snapshot must cover the whole history. Dropping the root commit
    # silently loses the first change that touched mnemos/.
    fx = Fixture(tmp_path / "repo")
    root = fx.commit("mnemos/first.py", "first = 1\n", "feat: first module")
    fx.tag("v7.4.0")

    proc = fx.run("freeze", "v7.4.0", check=True)
    assert "backfilled" in proc.stdout
    frozen = json.loads((fx.root / "docs" / "ledger" / "frozen" / "v7.4.0.json").read_text(encoding="utf-8"))
    assert [e["commit"] for e in frozen["entries"]] == [root]


def test_status_counts_tolerates_a_status_outside_the_known_set(tmp_path: Path) -> None:
    # check rejects an unknown status before render runs, but render must not
    # raise or grow an unexpected row if it meets one.
    fx = base_repo(tmp_path)
    data = ledger_module(fx)
    assert data._status_counts([{"status": "bogus"}, {"status": None}, {}]) == {
        "open": 3,
        "merged": 0,
        "ported": 0,
        "n-a": 0,
    }
