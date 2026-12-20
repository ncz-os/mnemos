from pathlib import Path

DESIGN = Path(__file__).parents[1] / "docs/design/COMPILED_RETRIEVAL_EVAL.md"


def test_compiled_retrieval_evaluation_design_covers_protocol():
    document = DESIGN.read_text()

    required_sections = (
        "## 1. Question and comparison",
        "## 2. Deterministic offline data",
        "## 3. Metrics and token accounting",
        "## 4. Statistical method",
        "## 5. Reproducibility and report",
        "## 6. CI placement",
        "## 7. Job breakdown",
        "equal answer accuracy",
        "estimate_tokens",
        "J5 — CI and acceptance",
    )
    for section in required_sections:
        assert section in document


def test_compiled_retrieval_design_does_not_claim_results_or_model_exact_tokens():
    document = DESIGN.read_text()

    assert "does not change retrieval behavior or claim a measured result" in document
    assert "not model-exact token counts" in document
