"""KRONOS v0.1 — recall-pattern analysis over engine-neutral series."""

from __future__ import annotations

from mnemos.core.extras import require_extra

require_extra("kronos")

from mnemos.domain.kronos.anomaly import (
    NamespaceDrift,
    RecallAnomaly,
    detect_namespace_drift,
    detect_recall_anomalies,
)
from mnemos.domain.kronos.forecast import ForecastResult, forecast_persephone_eligibility, forecast_recall_load
from mnemos.domain.kronos.series import (
    AnomalySeriesResult,
    DriftSeriesResult,
    ForecastSeriesResult,
    detect_namespace_drift_series,
    detect_recall_anomaly_series,
    forecast_recall_load_series,
)
from mnemos.persistence.kronos_repository import RecallObservation, RecallSeries

__all__ = [
    "AnomalySeriesResult",
    "DriftSeriesResult",
    "ForecastResult",
    "ForecastSeriesResult",
    "NamespaceDrift",
    "RecallAnomaly",
    "RecallObservation",
    "RecallSeries",
    "detect_namespace_drift",
    "detect_namespace_drift_series",
    "detect_recall_anomalies",
    "detect_recall_anomaly_series",
    "forecast_persephone_eligibility",
    "forecast_recall_load",
    "forecast_recall_load_series",
]
