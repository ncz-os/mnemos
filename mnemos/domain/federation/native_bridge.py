"""Optional native federation feed serialization helpers."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

try:
    import mnemos_native_search as _NATIVE_FEDERATION  # type: ignore[import-not-found]
except ImportError:
    _NATIVE_FEDERATION = None

NATIVE_AVAILABLE = _NATIVE_FEDERATION is not None


def _iso_value(value: Any) -> Any:
    if value is None:
        return None
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        return isoformat()
    return value


def _first_present(row: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        value = row.get(key)
        if value is not None:
            return value
    raise KeyError(keys[0])


def _first_optional(row: Mapping[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        value = row.get(key)
        if value is not None:
            return value
    return default


def _feed_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    payload = {
        "id": _first_present(row, "id"),
        "content": _first_present(row, "content"),
        "category": _first_present(row, "category"),
        "tags": row["tags"] if row.get("tags") is not None else [],
    }
    if row.get("embedding") is not None:
        payload["embedding"] = row["embedding"]
    payload.update(
        {
            "refs": _first_optional(row, "refs", "source_memory_ids", "memory_refs", default=[]),
            "created_at": _iso_value(_first_present(row, "created_at", "created")),
            "updated_at": _iso_value(_first_present(row, "updated_at", "updated")),
        }
    )
    return payload


def _redact_field(value: Any) -> Any:
    if value is None:
        return None
    from mnemos.core.secret_detection import redact_content

    return redact_content(str(value))


def redacted_feed_metadata(value: Any, *, source: Mapping[str, Any] | None = None) -> dict[str, Any] | None:
    """A row's metadata as a peer may receive it.

    Leaves flagged when the row was written are masked first, then every
    remaining string is redacted the way a shareable export redacts it.
    Metadata that is not a JSON object is left out: a replica could not merge
    it, and its content cannot be checked.
    """
    from mnemos.domain.portability.serializers import redact_metadata

    cleaned = redact_metadata(dict(value) if isinstance(value, Mapping) else value, source=source)
    return cleaned if isinstance(cleaned, dict) and cleaned else None


def _is_vault_row(row: Mapping[str, Any]) -> bool:
    from mnemos.core.secret_detection import is_vault_designated

    return is_vault_designated(row)


def _redacted_row(row: Mapping[str, Any]) -> dict[str, Any]:
    # Native serializers receive raw DB rows and bypass the Pydantic
    # _memory_item_from_row redaction path.  Apply the same federation
    # retrieval policy here before either the Rust extension or pure-Python
    # serializer can emit bytes: vault rows never leave the node, and every
    # content-bearing field is span-redacted for credentials.
    out = dict(row)
    if out.get("type") in ("consolidation", "withdrawal"):
        # Tombstone variants carry no live content — they exist only to
        # tell the receiver "drop this id" or "redirect to canonical".
        # No redaction needed; the receiver applies its own deletion.
        return out
    from mnemos.core.secret_detection import HISTORY_TEXT_FIELDS, redact_transfer_field
    from mnemos.core.stored_metadata import read_metadata

    # Keep each field in its own coordinates through masking. Identical
    # copies also share any spans recorded under the other field name.
    if "metadata" in out:
        out["metadata"] = read_metadata(out["metadata"])
    row = dict(out)
    out.pop("stored_compressed_content", None)
    journal_variant = out.pop("journal_compressed", None)
    for key in ("content", "compressed_content", "verbatim_content"):
        if row.get(key) is not None:
            out[key] = redact_transfer_field(row, key)
    if (
        journal_variant and row.get("compressed_content") == journal_variant
        and out["compressed_content"] != "[REDACTED]"
    ):
        out["content"] = out["compressed_content"]
        out["verbatim_content"] = None
    for key in HISTORY_TEXT_FIELDS:
        if key in out:
            out[key] = _redact_field(out[key])
    # Both serializers serve the same string category for uncategorized rows.
    if "category" in out and out["category"] is None:
        out["category"] = ""
    if "metadata" in out:
        metadata = out["metadata"]
        out["metadata"] = redacted_feed_metadata(metadata, source=row) if isinstance(metadata, Mapping) else None
    return out


def _redacted_non_vault_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [_redacted_row(row) for row in rows if not _is_vault_row(row)]


def _memory_item_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    archived_at = _first_optional(row, "archived_at")
    metadata = row.get("metadata")
    if isinstance(metadata, str):
        metadata = json.loads(metadata) if metadata else None
    elif metadata is not None:
        metadata = dict(metadata)
    return {
        "id": row["id"],
        "content": row["content"],
        "category": row["category"],
        "subcategory": row.get("subcategory"),
        "created": _iso_value(_first_present(row, "created", "created_at")) or "",
        "updated": _iso_value(_first_optional(row, "updated", "updated_at")),
        "metadata": metadata,
        "quality_rating": row.get("quality_rating"),
        "compressed_content": row.get("compressed_content"),
        "verbatim_content": row.get("verbatim_content"),
        "source": "openclaw",
        "owner_id": row.get("owner_id"),
        "group_id": row.get("group_id"),
        "namespace": row.get("namespace"),
        "permission_mode": row.get("permission_mode"),
        "source_model": row.get("source_model"),
        "source_provider": row.get("source_provider"),
        "source_session": row.get("source_session"),
        "source_agent": row.get("source_agent"),
        "archived_at": _iso_value(archived_at),
        "archived": archived_at is not None,
        "embedding": row.get("embedding"),
        "embedding_model": row.get("embedding_model"),
        "embedding_model_source": row.get("embedding_model_source"),
        "embedding_dim": row.get("embedding_dim"),
        "audit_latest_entry_id": row.get("audit_latest_entry_id"),
        "audit_latest_entry_hash": row.get("audit_latest_entry_hash"),
    }


def _wire_payload(row: Mapping[str, Any]) -> dict[str, Any]:
    if row.get("type") == "consolidation":
        result = {
            "type": "consolidation",
            "id": row["id"],
            "consolidated_into": row["consolidated_into"],
            "consolidated_at": _iso_value(row["consolidated_at"]) or "",
        }
    elif row.get("type") == "withdrawal":
        # F07: explicit withdrawal/tombstone signal. Receivers drop the
        # local copy of `id` on receipt. See FederationWithdrawalEvent
        # for the wire-shape contract.
        namespace_val = row.get("namespace")
        result = {
            "type": "withdrawal",
            "id": row["id"],
            "namespace": namespace_val if namespace_val else None,
            "withdrawn_at": _iso_value(row.get("updated") or row.get("created")) or "",
            "reason": "ineligible",
        }
    else:
        result = _memory_item_payload(row)
    result["federation_sequence"] = row.get("federation_sequence")
    if row.get("federation_event_sequence") is not None:
        result["federation_event_sequence"] = row["federation_event_sequence"]
    return result


def pure_python_serialize_memory_for_feed(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    return _feed_lines(_redacted_non_vault_rows(rows))


def _feed_lines(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    return [json.dumps(_feed_payload(row), separators=(",", ":"), ensure_ascii=False) for row in rows]


def serialize_memory_for_feed(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    # Apply the same federation retrieval policy as serialize_memory_rows before
    # any serializer (native extension or pure-Python) can emit bytes: vault
    # rows never leave the node and content-bearing fields are span-redacted.
    # Previously the native branch forwarded the caller's raw rows, so with a
    # native extension installed vault-namespace rows and unredacted secrets
    # reached native code (latent: no non-test caller, but the route that does
    # serialize memories uses the redacting rows path).
    dict_rows = _redacted_non_vault_rows(rows)
    if _NATIVE_FEDERATION is not None:
        try:
            return list(_NATIVE_FEDERATION.serialize_memory_for_feed(dict_rows))
        except Exception:
            pass
    return _feed_lines(dict_rows)


def pure_python_serialize_memory_rows(rows: Sequence[Mapping[str, Any]]) -> bytes:
    dict_rows = _redacted_non_vault_rows(rows)
    return json.dumps(
        [_wire_payload(row) for row in dict_rows],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def serialize_memory_rows(rows: Sequence[Mapping[str, Any]]) -> bytes:
    dict_rows = _redacted_non_vault_rows(rows)
    if _NATIVE_FEDERATION is not None and not any(r.get("federation_sequence") is not None for r in dict_rows):
        try:
            return bytes(_NATIVE_FEDERATION.serialize_memory_rows(dict_rows))
        except Exception:
            pass
    return json.dumps(
        [_wire_payload(row) for row in dict_rows],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def serialize_feed_response(rows: Sequence[Mapping[str, Any]], *, next_cursor: str | None, has_more: bool) -> bytes:
    return (
        b'{"memories":'
        + serialize_memory_rows(rows)
        + b',"next_cursor":'
        + json.dumps(next_cursor, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        + b',"has_more":'
        + (b"true" if has_more else b"false")
        + b"}"
    )
