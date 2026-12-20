"""Small helpers for KRONOS."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import numpy as np

from mnemos.domain.kronos.backends.cpu import ewma as ewma


def z_score(value: float, mean: float, std: float) -> float:
    """Return a finite z-like score, preserving direction when variance is zero."""
    diff = float(value) - float(mean)
    std = float(std)
    if abs(std) <= 1e-12:
        return 0.0 if abs(diff) <= 1e-12 else diff
    return diff / std


def hourly_buckets(timestamps: list[datetime], window_hours: int) -> np.ndarray:
    """Count timestamps into hour buckets, oldest first.

    The window ends at the latest timestamp's hour. This keeps the helper pure
    while making fixed-timestamp tests deterministic.
    """
    if window_hours <= 0:
        raise ValueError("window_hours must be positive")
    buckets = np.zeros(window_hours, dtype=float)
    if not timestamps:
        return buckets

    normalized = [_as_utc(ts) for ts in timestamps]
    end_hour = _floor_hour(max(normalized))
    start_hour = end_hour - timedelta(hours=window_hours - 1)
    for ts in normalized:
        bucket_hour = _floor_hour(ts)
        idx = int((bucket_hour - start_hour).total_seconds() // 3600)
        if 0 <= idx < window_hours:
            buckets[idx] += 1.0
    return buckets


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _floor_hour(value: datetime) -> datetime:
    return value.replace(minute=0, second=0, microsecond=0)


def bucket_observations_hourly(
    observations: list[tuple[datetime, int]],
    window_hours: int,
    *,
    now: datetime | None = None,
) -> np.ndarray:
    """Count weighted observations into UTC hour buckets, oldest first.

    Unlike :func:`hourly_buckets` (one unit per timestamp, windowed from the
    latest sample), this form is anchored by the caller: the window is the
    ``window_hours`` hours ending at ``now``'s hour. Each observation is
    ``(recalled_at, recall_count)`` and contributes its count to its own UTC
    hour. Observations outside the window are dropped.

    ``now`` is required for determinism in analysis code: a wall-clock
    default would move the window between runs. When omitted it defaults to
    the current UTC hour, which is only appropriate for an ad-hoc read.
    """
    if window_hours <= 0:
        raise ValueError("window_hours must be positive")
    buckets = np.zeros(window_hours, dtype=float)
    if not observations:
        return buckets
    anchor = datetime.now(timezone.utc) if now is None else _as_utc(now)
    now_hour = _floor_hour(anchor)
    start_hour = now_hour - timedelta(hours=window_hours - 1)
    for recalled_at, count in observations:
        bucket_hour = _floor_hour(_as_utc(recalled_at))
        idx = int((bucket_hour - start_hour).total_seconds() // 3600)
        if 0 <= idx < window_hours:
            buckets[idx] += float(count)
    return buckets
