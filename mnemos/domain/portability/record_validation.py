"""Shared validation of memory records for MPF import and backup preflight."""

from typing import Any

from mnemos.domain.memory_origin import OriginValidationError, extract_origin, origin_metadata_update, validate_origin

from .archives import read_archive
from .schemas import MEMORY_PAYLOAD_VERSION


def validate_memory_payload(payload_version: Any, payload: Any) -> dict[str, Any] | None:
    """Check the record version and read its optional archive."""
    if payload_version != MEMORY_PAYLOAD_VERSION:
        raise ValueError(f"unsupported payload_version {payload_version!r}; expected {MEMORY_PAYLOAD_VERSION}")
    if not isinstance(payload, dict):
        raise ValueError("kind 'memory' payload must be an object")
    return read_archive(payload)


def validate_memory_fields(
    payload: dict[str, Any], *, native_restore: bool, ordinary_import: bool = False,
) -> dict[str, Any]:
    """Check the body and persisted fields and return a copy of its metadata."""
    content = payload.get("content")
    if not isinstance(content, str) or (not native_restore and not content.strip()):
        raise ValueError("empty content")
    permission = payload.get("permission_mode")
    if permission is not None and (
        not isinstance(permission, int) or isinstance(permission, bool)
        or not 0 <= permission <= 777
        or any(digit not in "01234567" for digit in str(permission))
    ):
        raise ValueError("permission_mode must be octal-style 0-777")
    group = payload.get("group_id")
    if not ordinary_import and group is not None and (not isinstance(group, str) or not group):
        raise ValueError("group_id must be a non-empty string")
    quality = payload.get("quality_rating")
    if quality is not None and (
        not isinstance(quality, int) or isinstance(quality, bool) or not 0 <= quality <= 100
    ):
        raise ValueError("quality_rating must be an integer from 0 to 100")

    stored = payload.get("metadata") or {}
    if not isinstance(stored, dict):
        raise ValueError("metadata must be an object")
    metadata = dict(stored)
    origin = payload.get("origin")
    if origin is not None:
        try:
            validated = validate_origin(origin)
        except OriginValidationError as exc:
            raise ValueError(f"origin validation failed: {exc}") from exc
        if not native_restore or extract_origin(metadata) != validated:
            metadata = origin_metadata_update(metadata, validated)
    elif "origin" in metadata:
        try:
            validated = validate_origin(metadata["origin"])
        except OriginValidationError as exc:
            raise ValueError(f"metadata.origin validation failed: {exc}") from exc
        if not native_restore:
            metadata = origin_metadata_update(metadata, validated)
    return metadata
