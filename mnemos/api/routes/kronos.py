"""KRONOS admin routes.

Backend selection is by advertised capability, so a read is served exactly
where the backend claims it:

* a backend that advertises ``kronos_series`` (SQLite, Postgres, MySQL,
  MariaDB and Db2 in this slice) is read through the persistence ABC
  (:func:`mnemos.persistence.kronos_series.read_recall_series`) and bucketed
  in Python by :mod:`mnemos.domain.kronos.series`;
* any other backend answers :class:`~mnemos.persistence.base.BackendCapabilityMissing`
  (503) rather than an empty or zero result, which would read as "no recall
  traffic".

Every payload names the ``source`` that fed it — ``'events'`` for the
per-recall recall log, ``'counters'`` for the per-memory recall counters,
which a served engine reports only when its event log holds nothing for the
window.
"""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Depends, HTTPException, Query

from mnemos.api.dependencies import UserContext, require_root
from mnemos.api.persistence_helpers import backend_or_503
from mnemos.core.config import get_settings
from mnemos.core.extras import is_extra_installed, missing_extra_detail
from mnemos.persistence.base import BackendCapabilityMissing, KRONOS_SERIES_CAPABILITY
from mnemos.persistence.kronos_series import (
    KronosBackendUnavailable,
    RecallSeriesWindow,
    default_recall_series_window,
    forecast_recall_series_window,
    read_recall_series,
)

router = APIRouter(prefix="/admin/kronos", tags=["admin", "kronos"])


def _require_enabled() -> None:
    if not is_extra_installed("kronos"):
        raise HTTPException(
            status_code=503,
            detail=missing_extra_detail("kronos", label="KRONOS"),
        )
    if not get_settings().kronos.enabled:
        raise HTTPException(status_code=503, detail="KRONOS disabled in this profile")


def _series_window() -> RecallSeriesWindow:
    """Size the read from the configured detector windows.

    The anomaly detector needs ``ceil(default_lookback_hours / 24) + 1``
    complete days and the drift detector needs ``default_baseline_days + 1``;
    the read starts at the earliest UTC day boundary those need (and never
    after the seven-day forecast window), so neither detector sees a partially
    omitted first day.
    """
    settings = get_settings().kronos
    return default_recall_series_window(
        lookback_hours=settings.default_lookback_hours,
        drift_baseline_days=settings.default_baseline_days,
    )


async def _load_series(namespace: str):
    """Read the bounded recall series, or answer 503 on an unserved backend."""
    backend = backend_or_503()
    try:
        return await read_recall_series(
            backend,
            namespace=namespace,
            window=_series_window(),
        )
    except KronosBackendUnavailable as exc:
        raise BackendCapabilityMissing(KRONOS_SERIES_CAPABILITY, exc.backend_name) from exc


async def _load_forecast_series(namespace: str):
    """Read the series the forecast buckets, sized to that window only.

    The forecast reads seven days and discards everything outside them, so
    sizing this read from the drift baseline would spend the row cap on rows it
    throws away — and a capped read reports ``truncated``, which can refuse a
    forecast the seven days it needed would have served.
    """
    backend = backend_or_503()
    try:
        return await read_recall_series(
            backend,
            namespace=namespace,
            window=forecast_recall_series_window(),
        )
    except KronosBackendUnavailable as exc:
        raise BackendCapabilityMissing(KRONOS_SERIES_CAPABILITY, exc.backend_name) from exc


@router.get("/anomalies")
async def recall_anomalies(
    namespace: str = Query(..., min_length=1),
    _: UserContext = Depends(require_root),
) -> dict:
    _require_enabled()
    from mnemos.domain.kronos import detect_recall_anomaly_series

    settings = get_settings().kronos
    series = await _load_series(namespace)
    result = detect_recall_anomaly_series(
        series,
        namespace=namespace,
        lookback_hours=settings.default_lookback_hours,
        sensitivity=settings.default_sensitivity,
    )
    return {
        "namespace": namespace,
        "count": len(result.anomalies),
        "truncated": result.truncated,
        "source": result.source,
        "anomalies": [asdict(item) for item in result.anomalies],
    }


@router.get("/drift")
async def namespace_drift(
    namespace: str = Query(..., min_length=1),
    _: UserContext = Depends(require_root),
) -> dict:
    _require_enabled()
    from mnemos.domain.kronos import detect_namespace_drift_series

    settings = get_settings().kronos
    series = await _load_series(namespace)
    result = detect_namespace_drift_series(
        series,
        namespace=namespace,
        baseline_days=settings.default_baseline_days,
    )
    payload = asdict(result.drift)
    payload["truncated"] = result.truncated
    payload["source"] = result.source
    return payload


@router.get("/forecast")
async def recall_forecast(
    namespace: str = Query(..., min_length=1),
    hours_ahead: int = Query(24, ge=1, le=24 * 30),
    _: UserContext = Depends(require_root),
) -> dict:
    _require_enabled()
    from mnemos.domain.kronos import forecast_recall_load_series

    series = await _load_forecast_series(namespace)
    result = forecast_recall_load_series(series, namespace=namespace, hours_ahead=hours_ahead)
    payload = asdict(result.forecast)
    payload["truncated"] = result.truncated
    payload["source"] = result.source
    payload["available"] = result.available
    payload["reason"] = result.reason
    return payload
