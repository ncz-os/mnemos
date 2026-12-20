import json
from pathlib import Path

from benchmarks.compiled_retrieval.eval import (
    FIXTURE,
    evaluate,
    fixture_bytes,
    load_fixture,
    write_reports,
)


def test_fixture_regeneration_is_byte_stable():
    assert FIXTURE.read_bytes() == fixture_bytes()


def test_fixture_schema_and_strata():
    rows = load_fixture()
    assert all(set(row) == {"fixture_version", "id", "namespace", "raw", "compiled", "question"} for row in rows)
    assert {row["question"]["stratum"] for row in rows} >= {
        "direct",
        "paraphrase",
        "multi_claim",
        "temporal",
        "linked",
        "unanswerable",
        "compression_challenge",
    }


def test_metrics_and_seeded_paired_resampling_are_deterministic(tmp_path: Path):
    rows = load_fixture()
    first, trace = evaluate(rows, replicates=100)
    second, _ = evaluate(rows, replicates=100)
    assert first == second
    assert first["methods"]["raw"]["overall"]["n"] == len(rows)
    # Raw readers lift only verbatim spans, so multi-part answers are missed.
    assert first["methods"]["raw"]["overall"]["accuracy"] == 0.75
    assert first["methods"]["compiled"]["overall"]["accuracy"] == 1.0
    assert first["methods"]["raw"]["by_stratum"]["unanswerable"]["unanswerable_specificity"] == 1.0
    assert first["paired"]["accuracy_difference_weighted"] > 0
    assert first["paired"]["discordant_raw_only"] == 0
    assert first["paired"]["discordant_compiled_only"] + first["paired"]["discordant_raw_only"] <= len(rows)
    assert len(first["paired"]["accuracy_difference_ci95"]) == 2
    assert first["decision"]["performance_gate"] is False
    write_reports(first, trace, tmp_path)
    assert json.loads((tmp_path / "report.json").read_text())["schema_version"] == 1
    assert len((tmp_path / "trace.jsonl").read_text().splitlines()) == len(rows)
    assert "estimates" in (tmp_path / "summary.md").read_text()
    assert "Per-stratum" in (tmp_path / "summary.md").read_text()


def test_smoke_run_uses_fixture_only_and_emits_complete_trace():
    report, trace = evaluate(load_fixture(), replicates=20)
    assert report["sample_size"] == len(trace)
    assert all(set(row) >= {"question_id", "raw", "compiled", "stratum"} for row in trace)
    assert all(not row["raw"]["error"] and not row["compiled"]["error"] for row in trace)


def test_adapters_do_not_read_gold_or_the_other_arm():
    from benchmarks.compiled_retrieval.eval import compiled_adapter, raw_adapter

    row = dict(load_fixture()[2])  # multi_claim: raw text lacks the joined answer
    poisoned = {**row, "question": {**row["question"], "gold": "POISON"}}
    assert compiled_adapter(poisoned)["items"][0]["answer"] is None
    assert raw_adapter(poisoned)["items"][0]["answer"] is None
    swapped = {**row, "compiled": {**row["compiled"], "claims": [{"claim": "x", "answer_key": "k", "answer": "ZZ"}]}}
    assert raw_adapter(swapped)["items"][0]["answer"] == raw_adapter(row)["items"][0]["answer"]
