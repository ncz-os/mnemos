"""Deterministic consultation model selection."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

# Columns the tier rules read. A caller that missed one (a legacy registry
# projection, a test double) is rejected up front: treating an absent cost /
# weight / rank column as "no data" would return an empty or wrong lineup
# for a reason that has nothing to do with what is seeded.
_REQUIRED_COLUMNS = (
    "provider",
    "model_id",
    "input_cost_per_mtok",
    "output_cost_per_mtok",
    "graeae_weight",
    "arena_rank",
)

# Selection happens in the repository SQL for every backend. These helpers act
# as a second, deliberate filter so a projection that carries the flags can
# never emit an unavailable or deprecated model, whichever driver's boolean
# representation reaches the row (SQLite 1/0, MySQL BOOLEAN, Db2 SMALLINT).
_ROW_FLAGS = ("available", "deprecated")


def _keys(row: Mapping[Any, Any]) -> set[str]:
    # ``sqlite3.Row`` iterates its values, so its column names must come from
    # ``keys()``; plain mappings iterate their keys.
    keys = getattr(row, "keys", None)
    if callable(keys):
        return {str(key).lower() for key in keys()}
    return {str(key).lower() for key in row}


def _has_column(row: Mapping[Any, Any], name: str) -> bool:
    return name.lower() in _keys(row)


def _field(row: Mapping[Any, Any], name: str) -> Any:
    """Case-insensitive column access.

    SQLite and Postgres return lowercase keys; Oracle rows are lowercased by
    ``_row_to_dict`` while Db2 keeps the driver's (upper) casing. The tier
    rules must not depend on which of those a caller happens to hand over.
    """

    if name.lower() not in _keys(row):
        return None
    getter = getattr(row, "keys", None)
    originals = list(getter()) if callable(getter) else list(row)
    for original in originals:
        if str(original).lower() == name.lower():
            return row[original]
    return None


def _truthy(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"1", "t", "true", "y", "yes"}
    return bool(value)


def _as_dict(row: Any) -> dict[Any, Any]:
    """Normalise a row-like object to a plain dict.

    ``sqlite3.Row`` iterates its values, not its column names, so ``dict(row)``
    fails on it; ``.keys()`` is the portable accessor for both shapes.
    """

    keys = getattr(row, "keys", None)
    if callable(keys):
        return {key: row[key] for key in keys()}
    return dict(row)


def _canonical(row: Mapping[Any, Any]) -> dict[str, Any]:
    out = {name: _field(row, name) for name in _REQUIRED_COLUMNS}
    if _has_column(row, "available"):
        out["available"] = _field(row, "available")
    if _has_column(row, "deprecated"):
        out["deprecated"] = _field(row, "deprecated")
    return out


def _selectable(row: Mapping[str, Any]) -> bool:
    """Drop explicitly unavailable or deprecated rows.

    A registry row seeded by the sync job always carries both flags. A
    projection that does not carry them has no unavailability signal, so the
    row stays a candidate; when they are present, the flag decides.
    """

    if "deprecated" in row and _truthy(row["deprecated"]):
        return False
    if "available" in row and not _truthy(row["available"]):
        return False
    return True


def select_tier_lineup(rows: Sequence[Mapping[Any, Any]] | None, tier: str) -> list[dict[str, Any]]:
    """Pick one model per provider for ``tier``.

    Returns ``[]`` for an empty registry. Raises ``ValueError`` when any row is
    missing one of ``_REQUIRED_COLUMNS`` so a projection mismatch cannot
    masquerade as "no models seeded".

    Returned rows carry the documented column set (lowercase keys): the six
    ``_REQUIRED_COLUMNS`` plus ``available`` / ``deprecated`` when the input
    carried them.
    """

    originals = [dict(row) if isinstance(row, dict) else _as_dict(row) for row in (rows or [])]
    for index, original in enumerate(originals):
        present = _keys(original)
        missing = [name for name in _REQUIRED_COLUMNS if name not in present]
        if missing:
            raise ValueError(f"select_tier_lineup: row {index} is missing columns: {', '.join(missing)}")
    source = [_canonical(original) for original in originals]

    rows = [row for row in source if _selectable(row)]
    if tier == "frontier":
        rows = [
            r
            for r in rows
            if (r.get("arena_rank") is not None and r["arena_rank"] <= 5) or (r["graeae_weight"] or 0) >= 0.95
        ]
    elif tier == "premium":
        rows = [
            r
            for r in rows
            if (r.get("arena_rank") is not None and 6 <= r["arena_rank"] <= 15)
            or (0.85 <= (r["graeae_weight"] or 0) < 0.95)
        ]
    else:
        rows = [
            r
            for r in rows
            if (r["graeae_weight"] or 0) >= 0.75
            and r["input_cost_per_mtok"] is not None
            and r["output_cost_per_mtok"] is not None
        ]
    seen: set[str] = set()
    out: list[dict[str, Any]] = []

    def rank(row):
        weight = -(row["graeae_weight"] or 0)
        arena = row.get("arena_rank") if row.get("arena_rank") is not None else float("inf")
        price = (row["input_cost_per_mtok"] or 0) + (row["output_cost_per_mtok"] or 0)
        return (
            (row["provider"], price, weight, arena, row["model_id"])
            if tier not in {"frontier", "premium"}
            else (row["provider"], weight, arena, row["model_id"])
        )

    for row in sorted(rows, key=rank):
        if row["provider"] not in seen:
            out.append(row)
            seen.add(row["provider"])
    return out
