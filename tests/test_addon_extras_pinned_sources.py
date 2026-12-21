"""First-party add-on extras must name an explicit source, never an index.

The add-ons (mnemos-pantheon, mnemos-knemon, mnemos-graeae, mnemos_hot) are
not published on a package index. Every extra that pulls one in names its
repository and commit, and pins the first-party add-ons it depends on, so
pip never looks those names up on an index. A pin repeats across extras
(pip does not apply an extra that refers to another of this project's own
extras), so this test also keeps every copy of a pin identical.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"
ADDONS = {"mnemos-pantheon", "mnemos-knemon", "mnemos-graeae", "mnemos-hot"}
DIRECT_REF = re.compile(r"^\s*([A-Za-z0-9_.-]+)\s*@\s*git\+https://\S+@[0-9a-f]{40}\s*$")
# pantheon depends on graeae and knemon; graeae depends on knemon.
ADDON_DEPS = {"mnemos-pantheon": {"mnemos-graeae", "mnemos-knemon"}, "mnemos-graeae": {"mnemos-knemon"}}


def _norm(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _extras() -> dict[str, list[str]]:
    with PYPROJECT.open("rb") as fh:
        return tomllib.load(fh)["project"]["optional-dependencies"]


def _pinned(reqs: list[str]) -> dict[str, str]:
    out = {}
    for req in reqs:
        m = DIRECT_REF.match(req)
        if m:
            out[_norm(m.group(1))] = req.split("@", 1)[1].strip()
    return out


def test_every_addon_requirement_is_a_commit_pinned_git_source():
    offenders = []
    for extra, reqs in _extras().items():
        for req in reqs:
            name = _norm(re.split(r"[\s\[<>=!~;@]", req.strip(), maxsplit=1)[0])
            if name in ADDONS and not DIRECT_REF.match(req):
                offenders.append(f"[{extra}] {req}")
    assert not offenders, "add-on extras must be 'name @ git+https://...@<40-hex commit>': " + "; ".join(offenders)


def test_each_addon_is_pinned_to_one_source_everywhere():
    seen: dict[str, set[str]] = {}
    for reqs in _extras().values():
        for name, src in _pinned(reqs).items():
            seen.setdefault(name, set()).add(src)
    drift = {name: sorted(srcs) for name, srcs in seen.items() if len(srcs) > 1}
    assert not drift, f"one add-on pinned to different sources across extras: {drift}"


def test_extras_pin_the_addons_their_addons_depend_on():
    for extra, reqs in _extras().items():
        pinned = set(_pinned(reqs))
        for addon, deps in ADDON_DEPS.items():
            if addon in pinned:
                assert deps <= pinned, f"[{extra}] pins {addon} but not {sorted(deps - pinned)}"
