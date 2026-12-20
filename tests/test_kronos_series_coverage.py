from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncpg
import pytest

from mnemos.domain.kronos.anomaly import detect_namespace_drift
from mnemos.domain.kronos.series import detect_namespace_drift_series, forecast_recall_load_series
from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _series(**kwargs):
    defaults = dict(
        namespace="ns",
        since=NOW - timedelta(days=40),
        until=NOW + timedelta(seconds=1),
        limit=1,
        truncated=False,
        source="events",
    )
    return RecallSeries(**(defaults | kwargs))


@pytest.mark.parametrize("offset", [0, 1])
def test_capped_history_boundary(offset):
    def capped(start):
        row = RecallObservation(memory_id="m", recalled_at=start - timedelta(seconds=offset), recall_count=1)
        return _series(truncated=True, rows=[row])

    drift = detect_namespace_drift_series(capped(NOW - timedelta(days=30)), namespace="ns", now=NOW)
    assert drift.insufficient_coverage is (offset == 0)
    forecast = forecast_recall_load_series(capped(NOW - timedelta(hours=167)), namespace="ns", now=NOW)
    assert forecast.available is (offset == 1)


@pytest.mark.parametrize("bounds", [{"since": NOW - timedelta(hours=1)}, {"until": NOW - timedelta(hours=1)}])
def test_forecast_requires_read_window(bounds):
    result = forecast_recall_load_series(_series(**bounds), namespace="ns", now=NOW)
    assert not result.available
    assert not result.truncated
    assert result.reason


@pytest.mark.asyncio
async def test_event_read_errors_propagate():
    fetch = AsyncMock(side_effect=[RuntimeError("read failed"), []])
    pool = SimpleNamespace(acquire=lambda: nullcontext(SimpleNamespace(fetch=fetch)))
    with pytest.raises(RuntimeError, match="read failed"):
        await detect_namespace_drift(pool, "ns")
    fetch.assert_awaited_once()


@pytest.mark.asyncio
async def test_missing_event_table_uses_counters():
    fetch = AsyncMock(
        side_effect=[
            asyncpg.UndefinedTableError(),
            [{"last_recalled_at": datetime.now(timezone.utc), "recall_count": 2}],
        ]
    )
    pool = SimpleNamespace(acquire=lambda: nullcontext(SimpleNamespace(fetch=fetch)))
    result = await detect_namespace_drift(pool, "ns")
    assert result.recent_average_recall_count == 2
