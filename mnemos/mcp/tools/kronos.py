"""MCP KRONOS tool handlers.

KRONOS analysis runs over the engine-neutral recall series
(``mnemos.persistence.kronos_repository.KronosRepository``), read through
:func:`mnemos.persistence.kronos_series.read_recall_series` and bucketed in
Python by :mod:`mnemos.domain.kronos.series`. No tool touches a raw pool, so
SQLite and Postgres deployments produce the same buckets for the same rows.

Backend selection is capability-based, and a claim implies it is served:

* a backend that advertises ``kronos_series`` (SQLite, Postgres, MySQL,
  MariaDB, Oracle and Db2 in this slice) is read through the ABC and
  analysed by :mod:`mnemos.domain.kronos.series`;
* any other backend returns a null-valued, reason-bearing error instead
  of a fabricated 0-count success.

Every answer names the ``source`` that fed it: ``'events'`` for the per-recall
recall log, ``'counters'`` for the per-memory recall counters.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

import mnemos.core.lifecycle as _lc
from mnemos.core.auth_context import UserContext
from mnemos.core.config import get_settings
from mnemos.domain.kronos import (
    detect_recall_anomaly_series,
    forecast_recall_load_series,
)
from mnemos.persistence.kronos_series import (
    KronosBackendUnavailable,
    default_recall_series_window,
    forecast_recall_series_window,
    read_recall_series,
)

from ._runtime import (
    _bounded_int,
    _mcp_is_root,
    _mcp_user_required,
    _rest_get,
    _safe_path_value,
    _tool,
)

MCP_KRONOS_HOURS_AHEAD_MAX = 24 * 30


async def tool_kronos_anomalies(
    namespace: str,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Return recall anomalies for a namespace without cross-namespace leaks."""
    _safe_path_value(namespace, label="namespace", max_length=128)
    if user is None:
        return await _rest_get("/admin/kronos/anomalies", params={"namespace": namespace})
    if not get_settings().kronos.enabled:
        return {"success": False, "error": "KRONOS disabled"}

    try:
        user = _mcp_user_required(user)
    except PermissionError as e:
        return {"success": False, "error": str(e)}

    if not _mcp_is_root(user) and user.namespace != namespace:
        return {
            "success": True,
            "namespace": namespace,
            "count": 0,
            "anomalies": [],
            "truncated": False,
            "source": "events",
        }

    backend = _active_backend()
    settings = get_settings().kronos
    try:
        series = await read_recall_series(
            backend,
            namespace=namespace,
            window=default_recall_series_window(
                lookback_hours=settings.default_lookback_hours,
                drift_baseline_days=settings.default_baseline_days,
            ),
        )
    except KronosBackendUnavailable:
        return _kronos_unsupported("kronos_anomalies", backend)
    result = detect_recall_anomaly_series(
        series,
        namespace=namespace,
        lookback_hours=settings.default_lookback_hours,
        sensitivity=settings.default_sensitivity,
    )
    return {
        "success": True,
        "namespace": namespace,
        "count": len(result.anomalies),
        "truncated": result.truncated,
        "source": result.source,
        "anomalies": [asdict(item) for item in result.anomalies],
    }


async def tool_kronos_forecast(
    namespace: str,
    hours_ahead: int = 24,
    user: UserContext | None = None,
) -> dict[str, Any]:
    """Return a recall-load forecast for a namespace."""
    _safe_path_value(namespace, label="namespace", max_length=128)
    hours_ahead = _bounded_int(
        hours_ahead,
        label="hours_ahead",
        minimum=1,
        maximum=MCP_KRONOS_HOURS_AHEAD_MAX,
    )
    if user is None:
        return await _rest_get(
            "/admin/kronos/forecast",
            params={"namespace": namespace, "hours_ahead": hours_ahead},
        )
    if not get_settings().kronos.enabled:
        return {"success": False, "error": "KRONOS disabled"}

    try:
        user = _mcp_user_required(user)
    except PermissionError as e:
        return {"success": False, "error": str(e)}

    if not _mcp_is_root(user) and user.namespace != namespace:
        return {
            "success": True,
            "namespace": namespace,
            "forecast_window_hours": hours_ahead,
            "predicted_total_recalls": 0.0,
            "predicted_p95_per_hour": 0.0,
            "ci_lower": 0.0,
            "ci_upper": 0.0,
            "truncated": False,
            "source": "events",
        }

    backend = _active_backend()
    try:
        # The forecast buckets HOURLY_FORECAST_WINDOW_HOURS (seven days) and
        # drops every row outside it, so the read is sized to that stretch
        # rather than to the configured drift baseline. Reading the baseline's
        # 31 days would spend the row cap on history the forecast discards,
        # and a capped read reports `truncated` — refusing a forecast the
        # seven days it actually needed would have served.
        series = await read_recall_series(backend, namespace=namespace, window=forecast_recall_series_window())
    except KronosBackendUnavailable:
        return _kronos_unsupported("kronos_forecast", backend)
    result = forecast_recall_load_series(series, namespace=namespace, hours_ahead=hours_ahead)
    return {
        "success": True,
        **asdict(result.forecast),
        "truncated": result.truncated,
        "source": result.source,
        "available": result.available,
        "reason": result.reason,
    }


def _active_backend():
    """Active backend facade, or None (startup race / no backend).

    Reads the module-level ``_lc`` binding of ``mnemos.core.lifecycle``
    directly instead of ``get_persistence_backend()``: that helper raises
    an HTTP framework exception when no backend is active, and the MCP
    tool layer must not couple to it (stdio transport, CLI, and tests
    run without FastAPI).
    """
    return _lc._persistence_backend


def _kronos_unsupported(tool_name: str, backend: Any = None) -> dict[str, Any]:
    """Null-valued, reason-bearing error for backends that do not serve KRONOS.

    Reporting ``{"success": True, "count": 0, ...}`` here would fabricate an
    "all quiet" answer the backend cannot actually supply. A backend that
    cannot supply a value reports null with a reason, never a fabricated
    default.
    """
    if backend is None:
        # No backend at all (startup race / edge profile): still report the
        # capability truth, not a fabricated answer.
        backend_name = "no backend"
    else:
        backend_name = type(backend).__name__
    return {
        "success": False,
        "error": (
            f"{tool_name} requires a backend that serves the KRONOS recall series "
            f"(SQLite, Postgres, MySQL, MariaDB, Oracle or Db2 through the recall-series repository); "
            f"this deployment is configured with {backend_name}."
        ),
    }


TOOLS: dict[str, dict[str, Any]] = {
    "kronos_anomalies": _tool(
        "Detect recall-pattern anomalies for a namespace.",
        {
            "namespace": {"type": "string", "description": "Namespace to inspect"},
        },
        ["namespace"],
        tool_kronos_anomalies,
    ),
    "kronos_forecast": _tool(
        "Forecast recall load for a namespace.",
        {
            "namespace": {"type": "string", "description": "Namespace to forecast"},
            "hours_ahead": {
                "type": "integer",
                "default": 24,
                "minimum": 1,
                "maximum": MCP_KRONOS_HOURS_AHEAD_MAX,
            },
        },
        ["namespace"],
        tool_kronos_forecast,
    ),
}
