"""Reader for the stored ``metadata`` column, usable from any layer."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from mnemos.core.json_depth import load_stored_json

_MAX_META_JSON_PARSE_BYTES = 1024 * 1024
UNREADABLE_METADATA = object()


def read_metadata(value: Any) -> Any:
    """Read metadata for display with the same size and depth limits on every path."""
    if isinstance(value, Mapping):
        return value
    if value is None or value is UNREADABLE_METADATA:
        return value
    if isinstance(value, (str, bytes, bytearray)) and len(value) <= _MAX_META_JSON_PARSE_BYTES:
        if (
            isinstance(value, str) and not value.isascii()
            and len(value.encode("utf-8", "surrogatepass")) > _MAX_META_JSON_PARSE_BYTES
        ):
            return UNREADABLE_METADATA
        try:
            parsed = load_stored_json(value)
        except ValueError:
            return UNREADABLE_METADATA
        if isinstance(parsed, dict) or parsed is None:
            return parsed
    return UNREADABLE_METADATA


class StoredMetadataError(ValueError):
    """Raised when a stored metadata value cannot be read as an object.

    The merge path reads the metadata column of an existing row. On most
    engines that column arrives as a mapping, but the JSON channel hands a
    ``TEXT`` / ``CLOB`` column back as a JSON STRING on several of them
    (Oracle and Db2 carry the column as text; the contract test's stored row
    documents the same shape). Such a value must be parsed before it is
    merged, never treated as "no metadata": a non-mapping that is not the
    text of a JSON object is refused here with a clear message and NOTHING
    is written, so a merge can never silently drop the row's other keys.
    """

    def __init__(self, message: str, *, field: str = "metadata") -> None:
        super().__init__(message)
        self.field = field


def normalize_stored_metadata(value: Any) -> dict[str, Any]:
    """Normalize a stored metadata value into a fresh mapping.

    The single reader of a row's stored metadata on every merge path. It
    accepts the three shapes the metadata channel can hand back:

    * a mapping (any :class:`~collections.abc.Mapping`, not only ``dict``) —
      copied into a new dict;
    * ``None`` — an empty dict: the row carried no metadata yet, which is the
      origin-only write case;
    * a string holding the text of a JSON object — parsed. The engines whose
      JSON channel returns the column as text (Oracle, Db2) land here.

    Anything else — an empty or whitespace-only string, a string holding
    anything but a JSON object (a bare scalar, a JSON array, malformed text),
    or a non-mapping non-string value — raises :class:`StoredMetadataError`.
    It is never read as empty: treating an unreadable value as "no metadata"
    would let the merge write a metadata object that drops every other key
    the row carried, which is silent data loss.

    The caller's value is never mutated; the returned dict is always new.
    """
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        if not value.strip():
            raise StoredMetadataError(
                "stored metadata is an empty string; expected a JSON object or no metadata at all",
            )
        try:
            parsed = load_stored_json(value)
        except ValueError as exc:
            raise StoredMetadataError(
                f"stored metadata is not valid JSON: {exc}",
            ) from exc
        if not isinstance(parsed, dict):
            raise StoredMetadataError(
                "stored metadata must be a JSON object, not " + _json_shape_name(parsed),
            )
        return parsed
    raise StoredMetadataError(
        "stored metadata must be a mapping or the text of a JSON object, not " + _json_shape_name(value),
    )


def _json_shape_name(value: Any) -> str:
    """A safe, value-free name for a non-object JSON value's shape."""
    if isinstance(value, bool):
        return "a JSON boolean"
    if isinstance(value, (int, float)):
        return "a JSON number"
    if isinstance(value, list):
        return "a JSON array"
    if isinstance(value, str):
        return "a JSON string"
    if value is None:
        return "JSON null"
    return f"a {type(value).__name__}"
