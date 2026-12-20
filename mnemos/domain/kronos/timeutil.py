"""Engine-neutral time helpers for KRONOS bucketing.

Bucketing lives here, in Python, and nowhere else. A backend hands KRONOS
plain observations; every hour/day floor is computed by these functions so two
engines cannot disagree about a bucket because one used ``date_trunc`` under a
session timezone and the other compared strings.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta

from mnemos.core.timestamps import coerce_utc

UTC = timezone.utc


def floor_hour(value: datetime) -> datetime:
    """Floor an instant to the top of its UTC hour."""
    utc = coerce_utc(value)
    if utc is None:
        raise ValueError("value does not name an instant")
    return utc.replace(minute=0, second=0, microsecond=0)


def floor_day(value: datetime) -> datetime:
    """Floor an instant to 00:00 UTC of its calendar day."""
    utc = coerce_utc(value)
    if utc is None:
        raise ValueError("value does not name an instant")
    return utc.replace(hour=0, minute=0, second=0, microsecond=0)


def floor_span_start(value: datetime, span_days: int) -> datetime:
    """Midnight UTC of the first day in the ``span_days`` stretch ending at ``value``.

    The stretch *includes* the calendar day containing ``value`` as its last
    day, so it begins ``span_days - 1`` days earlier at 00:00 UTC. With
    ``span_days=1`` the answer is that day's own midnight; with
    ``span_days=7`` it is six days before, i.e. seven whole UTC days.
    """
    if span_days <= 0:
        raise ValueError("span_days must be positive")
    return floor_day(value) - timedelta(days=span_days - 1)
