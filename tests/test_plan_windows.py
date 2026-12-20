from __future__ import annotations

from datetime import datetime, timezone

from mnemos.core.plan_windows import compute_plan_window_id, plan_path_kind


def test_chatgpt_codex_rows_use_rolling_interactive_windows() -> None:
    ts = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)

    for plan_name in (
        "chatgpt_plus",
        "chatgpt_pro",
        "chatgpt_pro_100_codex_promo",
        "chatgpt_pro_100_codex",
        "chatgpt_pro_200_codex",
    ):
        assert compute_plan_window_id("openai", plan_name, ts).startswith(f"openai-{plan_name}-2026-W22")
        assert plan_path_kind("openai", plan_name) == "interactive"


def test_head_only_chatgpt_pro_variants_keep_monthly_unmetered_windows() -> None:
    ts = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)

    for plan_name in ("chatgpt_pro_100", "chatgpt_pro_200"):
        assert compute_plan_window_id("openai", plan_name, ts) == f"openai-{plan_name}-2026-05"
        assert plan_path_kind("openai", plan_name) == "unmetered"


def test_explicit_path_kind_overrides_known_plan_default() -> None:
    assert plan_path_kind("openai", "chatgpt_plus", "api") == "api"


def test_compute_plan_window_id_naive_datetime_is_normalized() -> None:
    # Naive datetime should be treated as UTC
    ts_naive = datetime(2026, 5, 28, 18, 30)
    ts_aware = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)
    id_naive = compute_plan_window_id("openai", "chatgpt_plus", ts_naive)
    id_aware = compute_plan_window_id("openai", "chatgpt_plus", ts_aware)
    assert id_naive == id_aware


def test_compute_plan_window_id_unknown_provider_defaults_monthly() -> None:
    ts = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)
    window_id = compute_plan_window_id("unknown", "unknown_plan", ts)
    assert window_id == "unknown-unknown_plan-2026-05"
    assert plan_path_kind("unknown", "unknown_plan") == "api"


def test_compute_plan_window_id_reset_anchor_overrides_to_daily() -> None:
    ts = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)
    window_id = compute_plan_window_id("openai", "chatgpt_plus", ts, reset_anchor="daily")
    assert window_id == "openai-chatgpt_plus-2026-05-28"


def test_compute_plan_window_id_window_seconds_override_changes_index() -> None:
    ts = datetime(2026, 5, 28, 18, 30, tzinfo=timezone.utc)
    id_default = compute_plan_window_id("openai", "chatgpt_plus", ts)
    id_override = compute_plan_window_id("openai", "chatgpt_plus", ts, window_seconds=3600)
    # Different window_seconds should change the window index suffix
    assert id_default != id_override
    assert id_override.startswith("openai-chatgpt_plus-2026-W22-d4-w")


def test_plan_path_kind_whitespace_and_case_insensitive() -> None:
    assert plan_path_kind("  OpenAI  ", "  ChatGPT_Plus  ") == "interactive"
    assert plan_path_kind("openai", "chatgpt_plus", "  API  ") == "api"


def test_plan_path_kind_empty_requested_uses_default() -> None:
    assert plan_path_kind("openai", "chatgpt_plus", "") == "interactive"
    assert plan_path_kind("openai", "chatgpt_plus", None) == "interactive"
