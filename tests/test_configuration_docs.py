"""Gate for docs/CONFIGURATION.md and the configuration guidance in AGENTS.md.

The reference is generated from the typed settings, so the checks here make
sure it stays generated: it must match what the script produces now, every
settings section must be placed in a group, and every environment variable
named in AGENTS.md must be documented in the reference.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "generate_configuration_reference.py"
REFERENCE = REPO / "docs" / "CONFIGURATION.md"
AGENTS = REPO / "AGENTS.md"
ENV_NAME = re.compile(r"\bMNEMOS_[A-Z0-9_]+\b")


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("MNEMOS_")}
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def test_reference_matches_the_settings_in_code():
    result = _run("--check")
    assert result.returncode == 0, (
        "docs/CONFIGURATION.md is stale. Run "
        "`python scripts/generate_configuration_reference.py` and commit the result.\n" + result.stderr
    )


def test_every_settings_section_is_placed_in_exactly_one_group():
    # The generator exits with a message when a section is missing or repeated;
    # a clean --check therefore proves the grouping is complete.
    result = _run("--check")
    assert "not placed in any group" not in result.stderr
    assert "more than one group" not in result.stderr


def test_a_stale_reference_is_detected(tmp_path):
    stale = REFERENCE.read_text(encoding="utf-8") + "\nmanual edit\n"
    original = REFERENCE.read_text(encoding="utf-8")
    try:
        REFERENCE.write_text(stale, encoding="utf-8")
        assert _run("--check").returncode == 1
    finally:
        REFERENCE.write_text(original, encoding="utf-8")


def test_secret_settings_never_print_a_value():
    text = REFERENCE.read_text(encoding="utf-8")
    for row in text.splitlines():
        if re.search(r"(PASSPHRASE|PASSWORD|SECRET|API_KEY|_TOKEN)", row.split("|")[1] if row.count("|") >= 5 else ""):
            default = row.split("|")[2].strip()
            # Token budgets and allow switches match the pattern but are not secrets.
            if re.search(r"(TOKEN_BUDGET|_TOKENS`|ALLOW_PRIVATE)", row.split("|")[1]):
                continue
            assert "`" not in default, f"a value is printed for a secret-looking setting: {row}"


def test_every_variable_named_in_agents_md_is_documented():
    documented = set(ENV_NAME.findall(REFERENCE.read_text(encoding="utf-8")))
    named = set(ENV_NAME.findall(AGENTS.read_text(encoding="utf-8")))
    # Names that appear in AGENTS.md only as prefixes or wildcards are not variables.
    named = {name for name in named if not name.endswith("_")}
    missing = sorted(named - documented)
    assert not missing, f"AGENTS.md names variables that docs/CONFIGURATION.md does not document: {missing}"


def test_agents_md_has_a_configuration_section_that_links_the_reference():
    text = AGENTS.read_text(encoding="utf-8")
    assert "## Configuration (ask the operator)" in text
    assert "docs/CONFIGURATION.md" in text
    assert "scripts/generate_configuration_reference.py" in text
