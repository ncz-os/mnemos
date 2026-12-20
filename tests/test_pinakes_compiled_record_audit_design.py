"""Contract checks for the V8-P06 compiled-record audit design."""

from pathlib import Path


DESIGN = Path(__file__).parents[1] / "docs/design/COMPILED_RECORD_AUDIT.md"


def test_design_covers_required_contract_sections() -> None:
    text = DESIGN.read_text(encoding="utf-8")
    required = (
        "## 3. Mutations and audit entries",
        "## 4. Stale detection and source deletion",
        "## 5. Marking, refusal, and refresh",
        "## 6. Per-engine behavior",
        "## 7. Kill switch and default",
        "## 8. Test plan",
        "## 9. Numbered implementation jobs",
        "SQLite",
        "PostgreSQL",
        "Oracle",
        "Db2",
        "MySQL",
        "MariaDB",
    )
    assert all(heading in text for heading in required)


def test_design_distinguishes_shipped_behavior_from_proposal() -> None:
    text = " ".join(DESIGN.read_text(encoding="utf-8").lower().split())
    assert "do not currently invoke that writer" in text
    assert "this design therefore proposes" in text
    assert "mark_records_stale_for_sources" in text
    assert "stale_at" in text
    assert "mnemos_pinakes_compiled_audit_enabled`, default `true`" in text
