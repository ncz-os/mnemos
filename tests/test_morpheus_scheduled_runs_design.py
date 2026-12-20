from pathlib import Path


def test_scheduled_runs_design_matches_current_queue_and_pinakes_contracts():
    design = Path("docs/design/MORPHEUS_SCHEDULED_RUNS.md").read_text()
    queue_doc = Path("docs/MORPHEUS_JOBS.md").read_text()

    assert "default `off`" in design
    assert "MNEMOS_MORPHEUS_SCHEDULED_ENABLED" in design
    assert "600-second execution timeout" in design
    assert "expired worker lease is not permission to replay" in design
    assert "compile_context" in design
    assert "COMPILED_RECORD_AUDIT.md" in design
    assert "600 seconds" in queue_doc
    for job in range(1, 10):
        assert f"{job}. **" in design
