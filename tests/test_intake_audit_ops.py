from mnemos.audit import INTAKE_AUDIT_OPS
from pathlib import Path


def test_intake_audit_operations_cover_design_and_pipeline_events():
    assert INTAKE_AUDIT_OPS == {
        "intake_pulled",
        "intake_created",
        "intake_unchanged",
        "intake_dedup_hit",
        "intake_skipped",
        "intake_refused",
        "intake_failed",
    }
    pipeline = Path(__file__).parents[1] / "mnemos/domain/intake/pipeline.py"
    source = pipeline.read_text()
    assert all(f'"{op}"' in source for op in INTAKE_AUDIT_OPS)
