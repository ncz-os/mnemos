"""KRONOS MCP tools answer honestly on backends that do not serve the series.

This file used to pin the *Postgres-only* classification: the tools took a
direct ``_lc._pool`` path on Postgres and refused every other backend because
the domain SQL was genuinely Postgres-shaped (``date_trunc`` / ``AT TIME
ZONE`` / ``INTERVAL`` plus a two-stage ``memory_recall_log`` -> ``memories``
fallback). That premise is gone: the recall series is now read through the
``KronosRepository`` ABC (``mnemos/persistence/kronos_repository.py``) and
bucketed in Python, so SQLite and Postgres serve KRONOS identically and every
other engine answers with the same honesty contract.

What survives is the honesty contract, and it is what this file pins now:

* a backend that advertises ``kronos_series`` may answer (a SQLite backend
  with no rows is an honest empty result, never a fabricated value);
* a backend that does not serve the series (Oracle / Db2 until their
  repositories land) answers with a null-valued, reason-bearing error —
  never a fabricated 0-count success and never a stray pool read;
* with no backend at all the tools still report that truth.

The SQLite backend is real; no Postgres pool is involved anywhere here.
"""

from __future__ import annotations

import os

import pytest
import pytest_asyncio

from mnemos.core.auth_context import UserContext
from mnemos.core.config import _reset_settings_for_tests, get_settings
from mnemos.mcp.tools import kronos as mcp_kronos
from mnemos.persistence.sqlite import SqliteBackend

pytestmark = pytest.mark.asyncio

ROOT = UserContext(user_id="root", group_ids=[], role="root", namespace="root", authenticated=True)


@pytest_asyncio.fixture
async def sqlite_backend(monkeypatch, tmp_path):
    """A real SQLite backend as the active persistence facade, with no pool."""
    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", None, raising=False)

    backend = SqliteBackend(str(tmp_path / "kronos_test.db"), get_settings())
    await backend.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend, raising=False)
    yield backend
    await backend.close()
    os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
    _reset_settings_for_tests()


def _enable_kronos(monkeypatch) -> None:
    os.environ["MNEMOS_KRONOS_ENABLED"] = "true"
    _reset_settings_for_tests()


class _NoSeriesBackend:
    """A facade for an engine whose repository has no ``recall_series`` yet
    (Oracle / Db2). It advertises no capability details and exposes no
    ``kronos_series`` repository."""

    @property
    def capability_details(self) -> set[str]:
        return set()


async def test_kronos_anomalies_runs_on_sqlite_with_an_empty_series(sqlite_backend):
    """A served engine with no rows answers a real zero, not an error."""
    result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)

    assert result["success"] is True, result
    assert result["count"] == 0, result
    assert result["truncated"] is False, result
    assert "recall series" not in result.get("error", ""), result


async def test_kronos_forecast_runs_on_sqlite_with_an_empty_series(sqlite_backend):
    result = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=ROOT)

    assert result["success"] is True, result
    assert result["forecast_window_hours"] == 12, result
    assert result["predicted_total_recalls"] == 0.0, result
    assert result["truncated"] is False, result


async def test_kronos_anomalies_reports_unsupported_on_an_engine_without_the_series(monkeypatch):
    _enable_kronos(monkeypatch)
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", _NoSeriesBackend(), raising=False)
    try:
        result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    # Not a fabricated empty success, and not a generic "Database
    # unavailable" — a reason-bearing unsupported-backend error.
    assert result["success"] is False, result
    assert "recall series" in result["error"], result
    assert "count" not in result, result


async def test_kronos_forecast_reports_unsupported_on_an_engine_without_the_series(monkeypatch):
    _enable_kronos(monkeypatch)
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", _NoSeriesBackend(), raising=False)
    try:
        result = await mcp_kronos.tool_kronos_forecast("root", hours_ahead=12, user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is False, result
    assert "recall series" in result["error"], result
    assert "predicted_total_recalls" not in result, result


async def test_kronos_reports_unsupported_without_any_backend(monkeypatch):
    """A backend that is transiently None (startup race / teardown) still
    reports the truth, not a fabricated answer."""
    _enable_kronos(monkeypatch)
    import mnemos.core.lifecycle as lifecycle

    monkeypatch.setattr(lifecycle, "_pool", None, raising=False)
    monkeypatch.setattr(lifecycle, "_persistence_backend", None, raising=False)
    try:
        result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)
    finally:
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is False, result
    assert "no backend" in result["error"], result


async def test_kronos_never_reads_a_pool(monkeypatch):
    """A pool object present while the backend serves the series must not be
    consulted: the read is the backend ABC, not ``_lc._pool``."""
    _enable_kronos(monkeypatch)
    import mnemos.core.lifecycle as lifecycle

    calls: list[str] = []

    class _RecordingPool:
        def acquire(self):
            calls.append("acquire")
            raise AssertionError("KRONOS must not read the raw pool")

    monkeypatch.setattr(lifecycle, "_pool", _RecordingPool(), raising=False)
    backend = SqliteBackend(":memory:", get_settings())
    await backend.open()
    monkeypatch.setattr(lifecycle, "_persistence_backend", backend, raising=False)
    try:
        result = await mcp_kronos.tool_kronos_anomalies("root", user=ROOT)
    finally:
        await backend.close()
        os.environ.pop("MNEMOS_KRONOS_ENABLED", None)
        _reset_settings_for_tests()

    assert result["success"] is True, result
    assert calls == [], calls
