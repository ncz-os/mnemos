from __future__ import annotations

import logging

import pytest

from mnemos.core import native_accel
from mnemos.persistence import hot_search, postgres
from mnemos.persistence.hot_search import HotSearchMixin


@pytest.fixture(autouse=True)
def _reset_fallback_warning_state(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(native_accel, "_FALLBACK_WARNINGS_EMITTED", set())


def test_postgres_rerank_native_failure_logs_once_and_falls_back(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenNative:
        def rerank_composite(self, *_args, **_kwargs):
            raise RuntimeError("synthetic native failure")

    query = [1.0, 0.0, 0.0]
    candidates = [[0.9, 0.1, 0.0], [0.0, 1.0, 0.0], [1.0, 0.0, 0.0]]
    recency_boost = [0.1, 0.5, 0.0]
    expected = postgres._rerank_composite_python(
        query,
        candidates,
        recency_boost,
        0.85,
        0.15,
        2,
    )

    monkeypatch.setattr(postgres, "_HOT_RS", BrokenNative())
    caplog.set_level(logging.DEBUG, logger="mnemos.persistence.postgres")

    first = postgres._rerank_composite(query, candidates, recency_boost, 0.85, 0.15, 2)
    second = postgres._rerank_composite(query, candidates, recency_boost, 0.85, 0.15, 2)

    assert first == expected
    assert second == expected

    records = [record for record in caplog.records if record.name == "mnemos.persistence.postgres"]
    warnings = [record for record in records if record.levelno == logging.WARNING]
    debugs = [record for record in records if record.levelno == logging.DEBUG]
    assert len(warnings) == 1
    assert len(debugs) == 1
    assert warnings[0].exc_info is not None
    assert debugs[0].exc_info is not None
    assert "rerank_composite" in warnings[0].getMessage()


def test_hot_search_native_failure_logs_once_and_falls_back(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenNative:
        def batch_cosine_similarity(self, *_args, **_kwargs):
            raise RuntimeError("synthetic native failure")

    query = [1.0, 0.0]
    rows = [{"embedding": [1.0, 0.0]}, {"embedding": [0.0, 1.0]}]
    expected = [hot_search._cosine_distance_python(query, row["embedding"]) for row in rows]

    monkeypatch.setattr(hot_search, "_HOT_RS", BrokenNative())
    caplog.set_level(logging.DEBUG, logger="mnemos.persistence.hot_search")
    mixin = HotSearchMixin()

    first = mixin._cosine_rank_rows(query, rows, "embedding")
    second = mixin._cosine_rank_rows(query, rows, "embedding")

    assert first == expected
    assert second == expected

    records = [record for record in caplog.records if record.name == "mnemos.persistence.hot_search"]
    warnings = [record for record in records if record.levelno == logging.WARNING]
    debugs = [record for record in records if record.levelno == logging.DEBUG]
    assert len(warnings) == 1
    assert len(debugs) == 1
    assert warnings[0].exc_info is not None
    assert debugs[0].exc_info is not None
    assert "cosine batch similarity" in warnings[0].getMessage()
