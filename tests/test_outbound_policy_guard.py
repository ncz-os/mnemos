"""Unit tests for the outbound-policy guard (CROSS-T23).

``mnemos/core/safe_http.py`` splits every outbound ``httpx.AsyncClient``
into two trust classes — untrusted peers (``WEBHOOK_POLICY`` /
``FEDERATION_POLICY``) and operator-configured endpoints
(``PROVIDER_POLICY``). The guard scans shipped modules and fails when a
client is built outside the policy factories, or when an untrusted-peer
client allows redirects.

The guard is a ratchet with a committed baseline
(``tests/outbound_policy_baseline.json``): it fails when an in-baseline
file's count goes UP or a new file gains a construction, and it passes
when counts go DOWN. A dropped baseline entry is acknowledged with
``--prune`` and must be recorded in the baseline's pruned ledger.

Each case runs against a fixture repo (a temporary tree with a copy of
the guard script) so the real baseline and tree are never touched.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

# Copy (not symlink) so the fixture tree is self-contained; resolve() first
# because the workspace root may itself sit behind a symlink, and the guard
# resolves its own path for the default repo root.
GUARD = Path(__file__).resolve().parents[1] / "scripts" / "check_outbound_policy_guard.py"


def _load_guard_module():
    """Import the guard script as a module for direct API tests."""
    spec = importlib.util.spec_from_file_location("check_outbound_policy_guard", GUARD)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Fixture:
    def __init__(self, root: Path):
        self.root = root
        self.guard = root / "scripts" / "check_outbound_policy_guard.py"
        self.baseline = root / "tests" / "outbound_policy_baseline.json"
        (root / "scripts").mkdir(parents=True, exist_ok=True)
        self.guard.write_text(GUARD.read_text(encoding="utf-8"), encoding="utf-8")
        (root / "tests").mkdir(parents=True, exist_ok=True)
        (root / "mnemos").mkdir(parents=True, exist_ok=True)

    def write(self, rel: str, content: str) -> Path:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def set_baseline(self, files: dict[str, int], pruned: list[str] | None = None) -> None:
        doc: dict = {"description": "fixture baseline"}
        doc["files"] = files
        if pruned is not None:
            doc["pruned"] = pruned
        self.baseline.write_text(json.dumps(doc, indent=2, sort_keys=True), encoding="utf-8")

    def baseline_doc(self) -> dict:
        return json.loads(self.baseline.read_text(encoding="utf-8"))

    def run(self, *extra: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(self.guard), "--root", str(self.root), "--baseline", str(self.baseline), *extra],
            capture_output=True,
            text=True,
            cwd=self.root,
        )


def _direct_client_body() -> str:
    """A shipped module that builds one httpx client with no policy factory."""
    return (
        "import httpx\n"
        "\n"
        "\n"
        "async def call_outbound(url):\n"
        "    async with httpx.AsyncClient(timeout=2.0) as client:\n"
        "        return await client.get(url)\n"
    )


def _factory_body() -> str:
    """A shipped module that builds a client inside an unnamed helper.

    Round 3 removed the blanket ``make_*`` prefix exemption: a factory name
    alone does not state the policy it serves. Only the named policy
    factories inside the policy module are accepted.
    """
    return (
        "import httpx\n"
        "\n"
        "\n"
        "def make_client(timeout=5.0):\n"
        "    return httpx.AsyncClient(timeout=timeout, headers={'Accept': 'application/json'})\n"
    )


def _policy_module_factory_body(name: str = "make_untrusted_client") -> str:
    """A named policy factory inside the policy module."""
    return (
        "import httpx\n"
        "\n"
        "\n"
        f"def {name}(timeout=5.0):\n"
        "    return httpx.AsyncClient(timeout=timeout, headers={'Accept': 'application/json'})\n"
    )


def _redirect_body() -> str:
    """An untrusted-peer client that allows redirects — must be flagged."""
    return (
        "import httpx\n"
        "\n"
        "\n"
        "async def call_outbound(url):\n"
        "    async with httpx.AsyncClient(timeout=2.0, follow_redirects=True) as client:\n"
        "        return await client.get(url)\n"
    )


# ---------------------------------------------------------------------------
# The guard itself: flag, accept, redirect fence
# ---------------------------------------------------------------------------


def test_unpoliced_client_is_flagged_and_exits_nonzero(tmp_path: Path) -> None:
    """A NEW direct construction in a file not in the baseline fails."""
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/mod/direct.py", _direct_client_body())
    r = fx.run()
    assert r.returncode == 1, "guard must exit non-zero on a new unpoliced construction"
    assert "mnemos/mod/direct.py" in r.stderr
    assert "new outbound-policy finding" in r.stderr


def test_policed_factory_is_flagged_outside_policy_module(tmp_path: Path) -> None:
    """An unnamed ``make_*`` factory OUTSIDE the policy module is now flagged.

    Updated reason: round 3 dropped the blanket ``make_*`` prefix exemption.
    A factory name alone does not state which policy it serves, so direct
    construction inside an ordinary module is reported.
    """
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/mod/factory.py", _factory_body())
    r = fx.run()
    assert r.returncode == 1, "guard must flag direct construction in an unnamed factory"
    assert "mnemos/mod/factory.py" in r.stderr
    assert "new outbound-policy finding" in r.stderr


def test_named_policy_factories_in_policy_module_are_not_flagged(tmp_path: Path) -> None:
    """The named factories inside ``mnemos/core/safe_http.py`` are never flagged."""
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/core/safe_http.py", _policy_module_factory_body("make_untrusted_client"))
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "mnemos/core/safe_http.py" not in r.stderr
    fx.write("mnemos/core/safe_http.py", _policy_module_factory_body("make_provider_client"))
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr


def test_unnamed_helper_in_policy_module_is_flagged(tmp_path: Path) -> None:
    """Only the named factories are exempt; an unnamed helper is not."""
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/core/safe_http.py", _factory_body())
    r = fx.run()
    assert r.returncode == 1, "guard must flag unnamed helpers inside the policy module"
    assert "mnemos/core/safe_http.py" in r.stderr
    assert "new outbound-policy finding" in r.stderr


def test_named_provider_factory_outside_policy_module_is_flagged(tmp_path: Path) -> None:
    """Even a named factory is flagged OUTSIDE the policy module.

    Updated reason: round 3 scopes the exemption to the named factories
    INSIDE ``mnemos/core/safe_http.py`` only. The name states intent, but
    the construction must live in the policy layer to be policed.
    """
    fx = Fixture(tmp_path)
    fx.set_baseline({})
    fx.write("mnemos/mod/provider_factory.py", _factory_body().replace("make_client", "make_provider_client"))
    r = fx.run()
    assert r.returncode == 1, "guard must flag named factories outside the policy module"
    assert "mnemos/mod/provider_factory.py" in r.stderr
    assert "new outbound-policy finding" in r.stderr


def test_follow_redirects_true_is_flagged(tmp_path: Path) -> None:
    """A client that allows redirects breaks the pin/fence contract."""
    guard = _load_guard_module()
    path = tmp_path / "redirect.py"
    path.write_text(_redirect_body(), encoding="utf-8")
    findings = guard.scan_file(path)
    kinds = {f.kind for f in findings}
    assert "follows-redirects" in kinds
    assert any("unpoliced" in k for k in kinds)


def test_unpoliced_client_without_redirect_flag(tmp_path: Path) -> None:
    """A direct client that does not allow redirects is still flagged.

    Updated reason: round 3 removed the factory-name exemption, so an
    unnamed ``make_client`` factory no longer suppresses the finding —
    only the named policy factories inside the policy module do.
    """
    guard = _load_guard_module()
    path = tmp_path / "mnemos/mod/factory.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_factory_body(), encoding="utf-8")
    findings = guard.scan_file(path)
    kinds = {f.kind for f in findings}
    assert "follows-redirects" not in kinds
    assert any("unpoliced" in k for k in kinds)


def test_named_policy_factory_in_policy_module_is_clean(tmp_path: Path) -> None:
    """A named factory inside the policy module produces no findings."""
    guard = _load_guard_module()
    path = tmp_path / "mnemos/core/safe_http.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_policy_module_factory_body(), encoding="utf-8")
    assert guard.scan_file(path) == []


def test_unpoliced_finding_names_the_policy_factories(tmp_path: Path) -> None:
    """The finding text tells the caller which policy factory to use."""
    guard = _load_guard_module()
    path = tmp_path / "direct.py"
    path.write_text(_direct_client_body(), encoding="utf-8")
    findings = guard.scan_file(path)
    assert len(findings) == 1
    assert "unpoliced" in findings[0].kind
    assert "make_untrusted_client" in findings[0].detail
    assert "make_provider_client" in findings[0].detail


def test_policy_module_named_factories_excluded_from_scan(tmp_path: Path) -> None:
    """Only the named factories inside the policy module are excluded.

    Updated reason: round 3 scopes the exemption to ``make_untrusted_client``,
    ``make_provider_client`` and ``make_safe_client`` inside
    ``mnemos/core/safe_http.py`` — not to the whole file, and not to
    ``make_*`` names elsewhere.
    """
    guard = _load_guard_module()
    path = tmp_path / "mnemos/core/safe_http.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    for name in ("make_untrusted_client", "make_provider_client", "make_safe_client"):
        path.write_text(_policy_module_factory_body(name), encoding="utf-8")
        assert guard.scan_file(path) == [], name
    # An unnamed helper in the same file is NOT excluded.
    path.write_text(_factory_body(), encoding="utf-8")
    findings = guard.scan_file(path)
    assert len(findings) == 1
    assert "unpoliced" in findings[0].kind


# ---------------------------------------------------------------------------
# The ratchet: baseline compare
# ---------------------------------------------------------------------------


def test_in_baseline_file_rising_count_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1})
    fx.write(
        "mnemos/mod/a.py",
        _direct_client_body()
        + "\n\nasync def call_second(url):\n    async with httpx.AsyncClient(timeout=2.0) as client:\n        return await client.get(url)\n",
    )
    r = fx.run()
    assert r.returncode == 1
    assert "mnemos/mod/a.py" in r.stderr
    assert "rose" in r.stderr


def test_clean_tree_matching_baseline_passes(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1})
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
    assert "passed" in r.stdout


def test_reduced_count_passes(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 2})
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr


def test_new_file_with_construction_fails(tmp_path: Path) -> None:
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1})
    fx.write("mnemos/mod/b.py", _direct_client_body())
    r = fx.run()
    assert r.returncode == 1
    assert "mnemos/mod/b.py" in r.stderr


# ---------------------------------------------------------------------------
# Prune flow: acknowledge a dropped entry
# ---------------------------------------------------------------------------


def test_dropped_entry_requires_prune_and_persists(tmp_path: Path) -> None:
    """A removed construction is acknowledged with --prune and written to
    the baseline: the file leaves the active counts and joins the ledger."""
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.write("mnemos/mod/b.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1, "mnemos/mod/b.py": 1})

    # Remove the construction from b.py.
    fx.write("mnemos/mod/b.py", "import httpx\n")

    # Without --prune the drop is a failure.
    r = fx.run()
    assert r.returncode == 1
    assert "mnemos/mod/b.py" in r.stderr
    assert "--prune" in r.stderr

    # With --prune it is acknowledged and persisted.
    r = fx.run("--prune", "mnemos/mod/b.py")
    assert r.returncode == 0, r.stdout + r.stderr
    doc = fx.baseline_doc()
    assert "mnemos/mod/b.py" not in doc["files"]
    assert doc["pruned"] == ["mnemos/mod/b.py"]

    # A subsequent plain run does not re-report the acknowledged drop.
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr


def test_prune_of_file_still_in_tree_fails(tmp_path: Path) -> None:
    """--prune for a file that still carries the construction is rejected."""
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1})
    r = fx.run("--prune", "mnemos/mod/a.py")
    assert r.returncode == 1
    assert "still has findings" in r.stderr
    # The baseline is untouched: the entry stays counted, not pruned.
    doc = fx.baseline_doc()
    assert "mnemos/mod/a.py" not in doc.get("pruned", [])
    assert doc["files"].get("mnemos/mod/a.py") == 1


def test_prune_of_unknown_file_fails(tmp_path: Path) -> None:
    """--prune for a file that was never in the baseline is rejected."""
    fx = Fixture(tmp_path)
    fx.write("mnemos/mod/a.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/a.py": 1})
    r = fx.run("--prune", "mnemos/mod/never.py")
    assert r.returncode == 1
    assert "not in the baseline" in r.stderr


def test_baseline_file_committed_and_consistent(tmp_path: Path) -> None:
    """The committed baseline records the known residue and is self-consistent
    (no file is both counted and pruned)."""
    real_root = Path(__file__).resolve().parents[1]
    baseline = real_root / "tests" / "outbound_policy_baseline.json"
    assert baseline.is_file(), "the guard baseline must be committed"
    doc = json.loads(baseline.read_text(encoding="utf-8"))
    files = doc.get("files", {})
    pruned = doc.get("pruned", [])
    assert files, "the baseline must record the known outbound constructions"
    assert not (set(files) & set(pruned)), "a file may not be both counted and pruned"


def test_repo_under_a_skipped_name_directory_is_still_scanned(tmp_path: Path) -> None:
    """The skip set (``build``, ``dist``, ``tests``, ...) describes repo-relative
    directories, not absolute path components. A checkout whose absolute path
    happens to contain one of those names (e.g. ``/srv/build/...``) must still
    be scanned — otherwise every baseline entry looks pruned and a clean tree
    fails."""
    fx = Fixture(tmp_path / "build")
    fx.write("mnemos/mod/outbound.py", _direct_client_body())
    fx.set_baseline({"mnemos/mod/outbound.py": 1})
    r = fx.run()
    assert r.returncode == 0, r.stdout + r.stderr
