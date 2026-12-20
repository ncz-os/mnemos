"""The vendored epimone copy imports and still matches the digest recorded in its VERSION file.

The full comparison against the tagged source needs an epimone clone:
``scripts/check_vendored_epimone.py`` in the epimone repository. This test is the offline
half: it catches a hand edit, an added file or a lost file without any network or clone.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import epimone
from epimone import backends

ROOT = Path(__file__).resolve().parents[1]
VENDORED = ROOT / "vendor" / "epimone"


def _pin() -> dict[str, str]:
    pin = {}
    for line in (VENDORED / "VERSION").read_text().splitlines():
        key, _, value = line.partition(": ")
        pin[key] = value
    return pin


def _digest() -> str:
    # Same recipe as the vendoring tool: sha256sum over the sorted file list, top-level VERSION excluded.
    # Interpreter caches are not part of the vendored tree; git ignores them.
    files = sorted(
        p for p in VENDORED.rglob("*") if p.is_file() and p != VENDORED / "VERSION" and "__pycache__" not in p.parts
    )
    lines = b""
    for path in files:
        rel = "./" + path.relative_to(VENDORED).as_posix()
        lines += f"{hashlib.sha256(path.read_bytes()).hexdigest()}  {rel}\n".encode()
    return hashlib.sha256(lines).hexdigest()


def test_pin_records_tag_sha_and_digest():
    pin = _pin()
    assert set(pin) == {"tag", "sha", "sha256"}
    assert len(pin["sha"]) == 40


def test_vendored_tree_matches_recorded_digest():
    assert _digest() == _pin()["sha256"]


def test_epimone_resolves_to_the_vendored_copy():
    assert Path(epimone.__file__).resolve().parent == VENDORED.resolve()


def test_importing_backends_opens_no_driver():
    assert backends.normalize_backend("postgresql") == "postgres"
