"""JSON bind preparation and LOB result conversion for Oracle and Db2."""

from __future__ import annotations

import asyncio
import inspect
import json
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from .backends import require_driver


def set_clob_inputs(cursor: Any, backend: str, *names: str) -> None:
    """Hint named Oracle binds as CLOB. Db2 infers CLOB from Python strings."""
    if backend == "db2":
        return
    if backend != "oracle":
        raise ValueError("CLOB input sizing supports oracle and db2")
    clob = require_driver("oracle").DB_TYPE_CLOB
    cursor.setinputsizes(**dict.fromkeys(names, clob))


def oracle_json_text(value: Any, default: Any = None) -> str:
    """Encode a compact JSON text bind, substituting default for None."""
    return json.dumps(default if value is None else value, separators=(",", ":"))


def oracle_json_value(value: Any, default: Any = None) -> Any:
    """Decode an Oracle JSON value, using default for absent or malformed text."""
    if value in (None, ""):
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    try:
        return json.loads(str(value))
    except (TypeError, ValueError):
        return default


def oracle_json_list_text(value: Any) -> str:
    """Prepare a JSON array bind, treating any non-array as an empty list."""
    parsed = oracle_json_value(value, [])
    return oracle_json_text(parsed if isinstance(parsed, list) else [])


async def materialize_value(value: Any, *, threaded: bool = False) -> Any:
    """Read a LOB handle while its cursor is open. Offload blocking Db2 reads."""
    read = getattr(value, "read", None)
    if callable(read):
        result = await asyncio.to_thread(read) if threaded else read()
        return await result if inspect.isawaitable(result) else result
    return value


async def row_to_dict(cursor: Any, row: Any) -> dict[str, Any] | None:
    """Map a driver row to its lowercase column names and materialize its LOBs."""
    if row is None:
        return None
    return {
        column[0].lower(): await materialize_value(value)
        for column, value in zip(cursor.description, row)
    }


async def fetch_all_dicts(cursor: Any) -> list[dict[str, Any]]:
    """Read a sync or async Oracle cursor and materialize its rows in order."""
    fetch = cursor.fetchall
    rows = fetch() if callable(fetch) else fetch
    if inspect.isawaitable(rows):
        rows = await rows
    result = []
    for row in rows or ():
        mapped = await row_to_dict(cursor, row)
        if mapped is not None:
            result.append(mapped)
    return result


def coerce_text(value: Any) -> str | None:
    """Convert a materialized text value to str, replacing invalid UTF-8 bytes."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).decode("utf-8", errors="replace")
    return str(value)


def coerce_json(value: Any) -> Any:
    """Parse a materialized JSON column, retaining malformed input as text."""
    if value is None or isinstance(value, (dict, list)):
        return value
    text = coerce_text(value)
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return text


def _plain_json(value: Any) -> bool:
    """Recognize native JSON that can bypass a codec round trip."""
    if type(value) is dict:
        return all(type(k) is str and _plain_json(v) for k, v in value.items())
    if type(value) is list:
        return all(_plain_json(v) for v in value)
    if type(value) is int:
        return -(2**63) <= value < 2**64
    return value is None or type(value) in (str, bool, float)


def _number(value: Decimal) -> int | float:
    return int(value) if value == value.to_integral_value() else float(value)


def _db2_json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return _number(value)
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"unhandled type {type(value).__name__}")


def _oracle_json_default(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)) and len(value) == 16:
        return str(UUID(bytes=bytes(value)))
    return _db2_json_default(value)


async def _normalize_row(
    row: Iterable[Any] | None, *, oracle: bool, preserve_json: bool
) -> tuple[Any, ...] | None:
    if row is None:
        return None
    json_default = _oracle_json_default if oracle else _db2_json_default
    out = []
    for value in row:
        if isinstance(value, (dict, list)):
            if not (preserve_json and _plain_json(value)):
                value = json.dumps(value, separators=(",", ":"), default=json_default)
        elif callable(getattr(value, "read", None)):
            value = await materialize_value(value, threaded=not oracle)
        elif isinstance(value, Decimal):
            value = _number(value)
        elif isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=UTC)
            value = value.timestamp()
        elif isinstance(value, (bytes, bytearray)):
            if not oracle:
                value = value.decode("utf-8", errors="replace")
            elif len(value) == 16:
                value = str(UUID(bytes=bytes(value)))
        out.append(value)
    return tuple(out)


async def normalize_oracle_row(
    row: Iterable[Any] | None, *, preserve_json: bool = False
) -> tuple[Any, ...] | None:
    """Normalize Oracle result columns, optionally retaining plain JSON containers."""
    return await _normalize_row(row, oracle=True, preserve_json=preserve_json)


async def normalize_db2_row(row: Iterable[Any] | None) -> tuple[Any, ...] | None:
    """Normalize Db2 result columns, offloading blocking LOB reads to a thread."""
    return await _normalize_row(row, oracle=False, preserve_json=False)
