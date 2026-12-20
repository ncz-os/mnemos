"""Portable consultation selection tests using [project].dependencies only."""

import pytest
from mnemos.persistence.consultation_selection import _REQUIRED_COLUMNS, select_tier_lineup


def _mkrow(provider, model_id, w, r):
    return {
        "provider": provider,
        "model_id": model_id,
        "input_cost_per_mtok": 0.0,
        "output_cost_per_mtok": 0.0,
        "graeae_weight": w,
        "arena_rank": r,
        "available": True,
        "deprecated": False,
    }


def test_select_tier_lineup_one_model_per_provider():
    rows = [
        _mkrow("hanzo", "hanzo-1", 0.9, 7),
        _mkrow("hanzo", "hanzo-2", 0.85, 6),
    ]
    out = select_tier_lineup(rows, "premium")
    assert [r["model_id"] for r in out] == ["hanzo-1"]


def test_select_tier_lineup_extracts_only_supported_rows():
    rows = [
        _mkrow("hanzo", "hanzo-1", 1.0, 7),
        _mkrow("zed", "zed-1", 0.95, 3),
        _mkrow("zen", "zen-1", 0.9, 6),
    ]
    out = select_tier_lineup(rows, "frontier")
    assert [r["model_id"] for r in out] == ["hanzo-1", "zed-1"]


def test_select_tier_lineup_respects_available_and_deprecated():
    rows = [_mkrow("hanzo", "hanzo-1", 0.9, 7), _mkrow("zed", "zed-1", 0.95, 3)]
    rows[0]["available"] = False
    rows[1]["deprecated"] = True
    assert select_tier_lineup(rows, "frontier") == []


def test_select_tier_lineup_canonicalizes_keys():
    upper = {k.upper(): v for k, v in _mkrow("hanzo", "hanzo-1", 0.9, 7).items()}
    out = select_tier_lineup([upper], "premium")
    assert set(out[0]) == set(_REQUIRED_COLUMNS) | {"available", "deprecated"}


def test_select_tier_lineup_missing_column_raises():
    row = _mkrow("hanzo", "hanzo-1", 0.9, 7)
    del row["arena_rank"]
    with pytest.raises(ValueError, match="arena_rank"):
        select_tier_lineup([row], "universal")
