"""Shared Oracle driver helpers; independent of repository import order."""

from __future__ import annotations

import inspect
from typing import Any

from mnemos.persistence.row_types import normalize_row_value


def _conn_from_tx(tx: Any) -> Any:
    """Resolve an oracledb connection from a backend-neutral tx handle."""
    if tx is None:
        return None
    return getattr(tx, "conn", tx)


async def _call(value: Any, *args: Any, **kwargs: Any) -> Any:
    result = value(*args, **kwargs) if callable(value) else value
    return await result if inspect.isawaitable(result) else result


async def clob_filter_value(conn: Any, value: Any) -> Any:
    """Return ``value`` in a form usable as a CLOB operand in ``WHERE``.

    A ``str`` over 32767 bytes cannot be bound directly to a function
    argument (ORA-01460), even when declared as CLOB; it has to be passed
    as a temporary LOB. Shorter values are bound unchanged.
    """
    if isinstance(value, str) and len(value.encode("utf-8")) > 32767:
        import oracledb

        return await _call(conn.createlob, oracledb.DB_TYPE_CLOB, value)
    return value


async def _materialize_value(value: Any) -> Any:
    """Resolve oracledb async LOBs into plain strings/bytes.

    The python-oracledb async driver returns CLOB / BLOB columns as
    :class:`AsyncLOB` whose ``read()`` is a coroutine. The sync driver
    returns LOB objects whose ``read()`` is synchronous. This helper
    handles both shapes so callers always see a materialized value.

    NUMBER columns come back as :class:`decimal.Decimal` (the driver's
    default fetch behavior); integral Decimals are normalized to ``int``
    here so every consumer of a row dict — the API projections, the
    portability serializers, and the MPF importer — sees the same numeric
    types the other shipped engines produce. A non-integral Decimal is KEPT
    as ``Decimal`` (it is NOT converted to ``float``, which would silently
    lose precision, and never rounded): rounding or a lossy float would
    rewrite a stored ``50.5`` and defeat the loud refusal the integer-typed
    consumers apply downstream. No caller of this helper requires a float —
    the row-dict consumers either serialize the value (where ``Decimal``
    renders faithfully) or pass it through the integer-typed normalizer,
    which refuses a non-integral value rather than coercing it.
    """
    read = getattr(value, "read", None)
    if callable(read):
        result = read()
        if inspect.isawaitable(result):
            result = await result
        return result
    return normalize_row_value(value)


async def _row_to_dict(cursor: Any, row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    names = [col[0].lower() for col in cursor.description]
    out: dict[str, Any] = {}
    for name, value in zip(names, row):
        out[name] = await _materialize_value(value)
    return out


async def _fetch_all_dicts(cursor: Any) -> list[dict[str, Any]]:
    rows = await _call(cursor.fetchall)
    out: list[dict[str, Any]] = []
    for raw in rows or []:
        d = await _row_to_dict(cursor, raw)
        if d is not None:
            out.append(d)
    return out
