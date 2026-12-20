"""Convert storage timestamps to UTC."""

from __future__ import annotations

from datetime import date, datetime, timezone

UTC = timezone.utc


def coerce_utc(value: object) -> datetime | None:
    """Best-effort conversion of a driver value to an aware UTC datetime.

    Accepts aware :class:`datetime` values, naive ones (read as UTC — every
    MNEMOS timestamp column stores UTC), ISO-8601 strings (SQLite's storage
    form — space- or ``T``-separated, with or without an offset), and
    ``date`` values (midnight UTC of that day).

    Returns ``None`` for a value that names no instant. The result is always
    timezone-aware and already converted to UTC, so it compares cleanly with
    any other :func:`coerce_utc` result regardless of the source engine.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, str):
        # SQLite hands back ``YYYY-MM-DD HH:MM:SS[.ffffff]``; ``fromisoformat``
        # accepts the space separator on 3.11+, but normalize anyway so the
        # same text parses on every supported interpreter.
        text = value.strip().replace(" ", "T", 1)
        if not text:
            return None
        try:
            naive = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
        if naive.tzinfo is None or naive.utcoffset() is None:
            return naive.replace(tzinfo=UTC)
        return naive.astimezone(UTC)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=UTC)
    return None
