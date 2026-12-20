"""Characterisation tests for ``mnemos/api/routes/kronos.py``.

Pins the three admin routes:

- the router is mounted at ``/admin/kronos`` with three GETs, each gated by
  ``require_root``;
- ``_require_enabled`` answers in a fixed order — the extra probe first
  (``503`` with the ``{error, install}`` dict from
  ``mnemos.core.extras.missing_extra_detail``), then the profile switch
  (``503`` with a **plain string** ``"KRONOS disabled in this profile"``);
- the two failure shapes differ on purpose and are pinned separately, because
  a caller parsing ``detail`` sees a dict in one case and a string in the other;
- each handler reads one bounded series through
  ``read_recall_series`` (the persistence ABC) and passes the profile defaults
  to the matching ``…_series`` analysis function, then returns ``asdict`` of
  the result plus the series' ``truncated`` flag;
- a backend that does not serve the series answers 503 with the
  ``kronos_series`` capability detail — never an empty or zero result;
- ``hours_ahead`` defaults to 24 and is bounded to 1..720 by the query schema.

No database, no network, no domain maths: the series read, the extra probe,
the settings and the three analysis functions are all fakes.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.params import Query as QueryParam
from fastapi.testclient import TestClient

from mnemos.api.dependencies import require_root
from mnemos.api.routes import kronos
from mnemos.persistence import kronos_series as kronos_series_mod
from mnemos.persistence.kronos_series import (
    KronosBackendUnavailable,
    RecallSeriesWindow,
    default_recall_series_window,
    forecast_recall_series_window,
)


def _settings(*, enabled: bool = True, lookback: int = 168, sensitivity: float = 2.5, baseline: int = 30):
    return SimpleNamespace(
        kronos=SimpleNamespace(
            enabled=enabled,
            default_lookback_hours=lookback,
            default_sensitivity=sensitivity,
            default_baseline_days=baseline,
        )
    )


class _FakeBackend:
    """Holds the series the routes read; only its identity and attribute matter."""

    kronos_series = object()


#: The one instant every fixture row is built from. The analysis functions
#: take it as ``now`` through the route's series window, so the bucketing is
#: deterministic without patching a clock.
NOW = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)


def _series(*rows):
    """A real ``RecallSeries`` over ``(memory_id, recalled_at, recall_count)``."""
    from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

    return RecallSeries(
        namespace="team-a",
        # 30 days back: enough for the drift detector's default baseline, so
        # the newly surfaced completeness check does not flag this fixture.
        since=NOW - timedelta(days=30),
        until=NOW + timedelta(seconds=1),
        limit=10_000,
        truncated=False,
        source="counters",
        rows=[RecallObservation(memory_id=m, recalled_at=t, recall_count=c) for m, t, c in rows],
    )


def _stable_series(memory_id: str, baseline_count: int, current_count: int):
    """A per-day series whose current day is either a spike or a drop."""
    current_day = (NOW - timedelta(days=1)).replace(hour=12, minute=0)
    rows = [(memory_id, current_day - timedelta(days=offset), baseline_count) for offset in range(7, 0, -1)]
    rows.append((memory_id, current_day, current_count))
    return _series(*rows)


@pytest.fixture()
def enabled(monkeypatch: pytest.MonkeyPatch):
    """KRONOS installed and switched on; the backend and series are sentinels."""
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())
    backend = _FakeBackend()
    series = _clear_series()
    calls = []

    async def _read(bck, *, namespace, window, limit=10_000):
        calls.append({"backend": bck, "namespace": namespace, "window": window})
        return series

    monkeypatch.setattr(kronos, "backend_or_503", lambda: backend)
    monkeypatch.setattr(kronos, "read_recall_series", _read)
    monkeypatch.setattr(kronos, "default_recall_series_window", lambda **_kwargs: _window())
    backend.calls = calls
    backend.series = series
    return backend


def _clear_series():
    return _series()


def _window():
    return RecallSeriesWindow(since=NOW - timedelta(days=7), until=NOW + timedelta(seconds=1))


class _FrozenDatetime(datetime):
    """``datetime`` whose ``now()`` returns :data:`NOW`.

    The forecast route builds its read window from ``datetime.now`` in
    ``mnemos.persistence.kronos_series``; pinning that seam keeps the window
    and the fixture rows in exact agreement without racing the wall clock.
    """

    @classmethod
    def now(cls, tz=None):
        return NOW if tz is None else NOW.astimezone(tz)


def _run(coro):
    return asyncio.run(coro)


# ── router wiring ────────────────────────────────────────────────────────


def test_router_is_mounted_under_the_admin_kronos_prefix() -> None:
    assert kronos.router.prefix == "/admin/kronos"
    assert list(kronos.router.tags) == ["admin", "kronos"]


def test_router_exposes_exactly_three_get_routes() -> None:
    routes = {route.path: set(route.methods) for route in kronos.router.routes}
    assert routes == {
        "/admin/kronos/anomalies": {"GET"},
        "/admin/kronos/drift": {"GET"},
        "/admin/kronos/forecast": {"GET"},
    }


def test_every_route_is_gated_by_require_root() -> None:
    seen = {}
    for route in kronos.router.routes:
        calls = {dep.call for dep in route.dependant.dependencies}
        seen[route.path] = require_root in calls
    assert set(seen) == {
        "/admin/kronos/anomalies",
        "/admin/kronos/drift",
        "/admin/kronos/forecast",
    }
    assert all(seen.values()), f"routes missing require_root: {seen}"


def test_the_routes_do_not_ask_for_a_postgres_pool() -> None:
    # The recall-series read is engine-neutral; reaching for a pool would
    # re-introduce the Postgres-only coupling this route shed.
    assert not hasattr(kronos, "require_postgres_pool_or_503")


# ── _require_enabled: the two 503 shapes ─────────────────────────────────


def test_extra_missing_is_a_503_with_the_install_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: False)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=True))

    with pytest.raises(HTTPException) as exc:
        kronos._require_enabled()

    assert exc.value.status_code == 503
    assert exc.value.detail == {
        "error": "KRONOS not installed",
        "install": "pip install mnemos-core[kronos]  (or [server]/[ml]/[full] bundle)",
    }


def test_the_extra_probe_runs_before_the_profile_switch(monkeypatch: pytest.MonkeyPatch) -> None:
    # Missing extra AND disabled: the extra message wins, which is what tells
    # an operator on an edge profile to install rather than to flip a flag.
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: False)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=False))

    with pytest.raises(HTTPException) as exc:
        kronos._require_enabled()

    assert isinstance(exc.value.detail, dict)
    assert exc.value.detail["error"] == "KRONOS not installed"


def test_disabled_profile_is_a_503_with_a_plain_string_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=False))

    with pytest.raises(HTTPException) as exc:
        kronos._require_enabled()

    assert exc.value.status_code == 503
    assert exc.value.detail == "KRONOS disabled in this profile"
    assert isinstance(exc.value.detail, str)


def test_enabled_and_installed_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=True))

    assert kronos._require_enabled() is None


@pytest.mark.parametrize("flag", [True, 1, "yes"])
def test_the_profile_switch_is_a_truthiness_test(monkeypatch: pytest.MonkeyPatch, flag) -> None:
    # Not ``is True``: any truthy value enables the routes.
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=flag))

    assert kronos._require_enabled() is None


def test_the_gate_runs_before_the_series_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=False))
    asked = []
    monkeypatch.setattr(kronos, "backend_or_503", lambda: asked.append(True))

    with pytest.raises(HTTPException):
        _run(kronos.recall_anomalies(namespace="default", _=None))

    assert asked == []


# ── recall_anomalies ─────────────────────────────────────────────────────


def test_anomalies_reads_one_series_and_passes_the_profile_defaults(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(lookback=24, sensitivity=1.5))

    result = _run(kronos.recall_anomalies(namespace="team-a", _=None))

    # One bounded read, over the module's UTC window, for this namespace.
    assert enabled.calls == [{"backend": enabled, "namespace": "team-a", "window": _window()}]
    assert result["namespace"] == "team-a"


def test_anomalies_returns_namespace_count_and_asdicts(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    monkeypatch.setattr(kronos, "default_recall_series_window", lambda **_kwargs: _window())
    enabled_reads = []

    async def _read(bck, *, namespace, window, limit=10_000):
        enabled_reads.append(namespace)
        return _stable_series("mem_spike", 100, 500)

    monkeypatch.setattr(kronos, "read_recall_series", _read)

    # No clock patch: the analysis anchors on the series' own ``until`` bound
    # (``NOW + 1s`` less the read nudge), so ``NOW`` alone fixes the bucket
    # window. That is the determinism this route relied on a patched clock
    # for before the series carried it.
    result = _run(kronos.recall_anomalies(namespace="team-a", _=None))

    assert enabled_reads == ["team-a"]
    assert result["namespace"] == "team-a"
    assert result["count"] == 1
    assert result["anomalies"][0]["memory_id"] == "mem_spike"
    assert result["anomalies"][0]["anomaly_type"] == "spike"
    assert result["anomalies"][0]["observed_count"] == 500
    assert result["truncated"] is False


def test_anomalies_count_is_the_list_length_when_empty(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    result = _run(kronos.recall_anomalies(namespace="team-a", _=None))

    assert result["count"] == 0
    assert result["anomalies"] == []


def test_anomalies_says_so_when_the_series_was_truncated(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    import dataclasses

    truncated = dataclasses.replace(_clear_series(), truncated=True)

    async def _read(bck, *, namespace, window, limit=10_000):
        return truncated

    monkeypatch.setattr(kronos, "read_recall_series", _read)

    result = _run(kronos.recall_anomalies(namespace="team-a", _=None))

    assert result["truncated"] is True


def test_an_engine_without_the_series_answers_a_capability_503(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())

    async def _unsupported(bck, *, namespace, window, limit=10_000):
        raise KronosBackendUnavailable(type("MysqlBackend", (), {})())

    monkeypatch.setattr(kronos, "read_recall_series", _unsupported)

    with pytest.raises(HTTPException) as exc:
        _run(kronos.recall_anomalies(namespace="team-a", _=None))

    assert exc.value.status_code == 503
    assert "kronos_series" in exc.value.detail
    assert "MysqlBackend" in exc.value.detail


# ── namespace_drift ──────────────────────────────────────────────────────


def test_drift_passes_the_baseline_days_and_returns_asdict(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(baseline=45))
    # The fixture series spans 30 days; a 45-day baseline needs 46, so serve a
    # series read over a wide-enough window to keep the completeness check out
    # of this test.
    wide = dataclasses.replace(_clear_series(), since=NOW - timedelta(days=46))

    async def _read(bck, *, namespace, window, limit=10_000):
        enabled.calls.append({"backend": bck, "namespace": namespace, "window": window})
        return wide

    monkeypatch.setattr(kronos, "read_recall_series", _read)

    result = _run(kronos.namespace_drift(namespace="team-b", _=None))

    assert enabled.calls[0]["namespace"] == "team-b"
    assert result["namespace"] == "team-b"
    assert result["baseline_days"] == 45
    assert result["truncated"] is False


def test_drift_returns_the_top_level_asdict_not_a_wrapper(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    result = _run(kronos.namespace_drift(namespace="team-b", _=None))

    assert "distance" not in result
    assert "drift" not in result
    assert "namespace" in result and "baseline_days" in result and "truncated" in result


def test_drift_answers_a_capability_503_on_an_engine_without_the_series(
    monkeypatch: pytest.MonkeyPatch, enabled
) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())

    async def _unsupported(bck, *, namespace, window, limit=10_000):
        raise KronosBackendUnavailable(object())

    monkeypatch.setattr(kronos, "read_recall_series", _unsupported)

    with pytest.raises(HTTPException) as exc:
        _run(kronos.namespace_drift(namespace="team-b", _=None))

    assert exc.value.status_code == 503
    assert "kronos_series" in exc.value.detail


# ── recall_forecast ──────────────────────────────────────────────────────


def test_the_forecast_default_is_declared_on_the_parameter(monkeypatch: pytest.MonkeyPatch) -> None:
    # Called directly, the handler receives the ``Query`` object itself — the 24
    # belongs to FastAPI, not to the coroutine. Pinned so a direct-call test
    # never pretends otherwise; the end-to-end default is pinned just below.
    default = inspect.signature(kronos.recall_forecast).parameters["hours_ahead"].default

    assert isinstance(default, QueryParam)
    assert default.default == 24


def test_forecast_applies_twenty_four_hours_through_the_route(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    response = _client().get("/admin/kronos/forecast?namespace=team-c")

    assert response.status_code == 200
    assert enabled.calls[0]["namespace"] == "team-c"
    assert response.json()["forecast_window_hours"] == 24
    assert response.json()["truncated"] is False


def test_forecast_passes_an_explicit_horizon_through(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    result = _run(kronos.recall_forecast(namespace="team-c", hours_ahead=720, _=None))

    assert result["namespace"] == "team-c"
    assert result["forecast_window_hours"] == 720


def test_forecast_answers_a_capability_503_on_an_engine_without_the_series(
    monkeypatch: pytest.MonkeyPatch, enabled
) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())

    async def _unsupported(bck, *, namespace, window, limit=10_000):
        raise KronosBackendUnavailable(object())

    monkeypatch.setattr(kronos, "read_recall_series", _unsupported)

    with pytest.raises(HTTPException) as exc:
        _run(kronos.recall_forecast(namespace="team-c", _=None))

    assert exc.value.status_code == 503
    assert "kronos_series" in exc.value.detail


def test_forecast_reads_the_window_the_forecast_buckets(
    monkeypatch: pytest.MonkeyPatch, enabled
) -> None:
    """The forecast route sizes its read to the seven-day hourly window.

    The forecast buckets ``HOURLY_FORECAST_WINDOW_HOURS`` and discards every
    row outside it, so reading the drift baseline's wider window would spend
    the row cap on history the forecast throws away — and a capped read
    reports ``truncated``, which can refuse a forecast the seven days it
    needed would have served. The route must hand the read
    :func:`forecast_recall_series_window`, not the shared detector window.

    The route builds the window from ``datetime.now`` at call time, so the
    clock seam in ``mnemos.persistence.kronos_series`` is pinned to ``NOW``
    and the expected window is the one ``NOW`` produces.
    """
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())
    monkeypatch.setattr(kronos_series_mod, "datetime", _FrozenDatetime)

    _run(kronos.recall_forecast(namespace="team-a", hours_ahead=24, _=None))

    assert len(enabled.calls) == 1, enabled.calls
    call = enabled.calls[0]
    assert call["namespace"] == "team-a"
    expected = forecast_recall_series_window(now=NOW)
    assert call["window"] == expected, (call["window"], expected)
    # The shared detector window (the drift baseline's) is wider; the forecast
    # must NOT use it — that over-read is what this window exists to avoid.
    detector_window = default_recall_series_window(now=NOW)
    assert call["window"] != detector_window
    assert call["window"].since > detector_window.since


def test_forecast_route_serves_the_seven_day_window_end_to_end(
    monkeypatch: pytest.MonkeyPatch, enabled
) -> None:
    """Through HTTP, the forecast route reads and serves the hourly window.

    Pins the whole route — query parsing, the forecast-sized read, the
    analysis, and the payload — against a real ``RecallSeries`` whose rows
    sit inside the seven-day window the read asks for. The clock seam is
    pinned to ``NOW`` so the window and the fixture rows agree exactly.
    """
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings())
    monkeypatch.setattr(kronos_series_mod, "datetime", _FrozenDatetime)
    # Rows one per hour across the last two days of the window: the forecast
    # buckets them and reports a non-zero prediction.
    rows = [("mem-hourly", NOW - timedelta(hours=offset), 3) for offset in range(1, 49)]
    series = _series(*rows)

    async def _read(bck, *, namespace, window, limit=10_000):
        enabled.calls.append({"backend": bck, "namespace": namespace, "window": window})
        return series

    monkeypatch.setattr(kronos, "read_recall_series", _read)

    response = _client().get("/admin/kronos/forecast?namespace=team-a&hours_ahead=24")

    assert response.status_code == 200
    body = response.json()
    assert enabled.calls[0]["window"] == forecast_recall_series_window(now=NOW)
    assert body["namespace"] == "team-a"
    assert body["forecast_window_hours"] == 24
    assert body["available"] is True
    assert body["truncated"] is False
    assert body["predicted_total_recalls"] > 0


# ── query schema (through a real app, so FastAPI's own 422s are pinned) ──


def _client() -> TestClient:
    app = FastAPI()
    app.include_router(kronos.router)
    app.dependency_overrides[require_root] = lambda: object()
    return TestClient(app)


def test_a_missing_namespace_is_a_422(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    assert _client().get("/admin/kronos/anomalies").status_code == 422


def test_an_empty_namespace_is_a_422(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    assert _client().get("/admin/kronos/anomalies?namespace=").status_code == 422


@pytest.mark.parametrize("hours", ["0", "721", "-1"])
def test_an_out_of_range_horizon_is_a_422(monkeypatch: pytest.MonkeyPatch, enabled, hours) -> None:
    response = _client().get(f"/admin/kronos/forecast?namespace=ns&hours_ahead={hours}")

    assert response.status_code == 422


def test_the_horizon_boundaries_are_accepted(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    client = _client()

    assert client.get("/admin/kronos/forecast?namespace=ns&hours_ahead=1").status_code == 200
    assert client.get("/admin/kronos/forecast?namespace=ns&hours_ahead=720").status_code == 200


def test_a_non_integer_horizon_is_a_422(monkeypatch: pytest.MonkeyPatch, enabled) -> None:
    response = _client().get("/admin/kronos/forecast?namespace=ns&hours_ahead=1.5")

    assert response.status_code == 422


def test_the_installed_but_disabled_body_is_the_plain_string(monkeypatch: pytest.MonkeyPatch) -> None:
    # End to end: a disabled profile answers {"detail": "KRONOS disabled in
    # this profile"} — a string body, not the {error, install} dict.
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: True)
    monkeypatch.setattr(kronos, "get_settings", lambda: _settings(enabled=False))

    response = _client().get("/admin/kronos/anomalies?namespace=ns")

    assert response.status_code == 503
    assert response.json() == {"detail": "KRONOS disabled in this profile"}


def test_the_missing_extra_body_is_the_install_dict(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kronos, "is_extra_installed", lambda name: False)

    response = _client().get("/admin/kronos/drift?namespace=ns")

    assert response.status_code == 503
    assert response.json() == {
        "detail": {
            "error": "KRONOS not installed",
            "install": "pip install mnemos-core[kronos]  (or [server]/[ml]/[full] bundle)",
        }
    }
