"""Origin of a memory: where the content came from (V8-O01).

A memory records WHO wrote it (``source_agent`` / ``source_model`` /
``source_provider`` / ``source_session``) but not WHERE the content came
from. This module defines the small, bounded ``origin`` object that answers
that question: what kind of source produced the content (a URL, a document,
a tool result, a conversation, or a human's manual entry), the reference that
locates it, an optional title, the optional retrieval timestamp, and an
optional SHA-256 of the source bytes.

Storage contract
----------------

``origin`` is stored under the reserved metadata key ``origin`` — there is no
schema change, so there is no six-engine migration and the value is
engine-neutral: every shipped backend (sqlite, postgres, mysql, mariadb,
oracle, db2) persists it through the existing ``metadata`` JSON channel.
One shared validator (:func:`validate_origin`) is the only writer of that
shape: the REST create / bulk-create / PATCH surfaces route their ``origin``
input through it, and a caller may NOT write ``metadata.origin`` directly
through the generic metadata field with a different shape —
:func:`reject_malformed_reserved_origin` refuses such writes at the edge
with a clear 4xx instead of dropping them silently.

The read side of that channel is one helper too:
:func:`normalize_stored_metadata` turns whatever the engine hands back for
the ``metadata`` column (a mapping, ``None``, or the text of a JSON object
on the engines whose column is text) into a mapping before a merge reads
it, and refuses anything else instead of treating it as empty.

Audit chain
-----------

Metadata is part of the signed audit payload
(:func:`mnemos.audit.crypto.canonical_payload_hash`), so a stored ``origin``
is covered by the per-memory Ed25519 chain whenever ``MNEMOS_AUDIT_CHAIN`` is
on: recomputing the payload hash over a tampered ``origin`` cannot match the
stored ``payload_hash``, and the chain verification fails.
"""

from __future__ import annotations

import json
import re
import unicodedata
from datetime import datetime, timezone
from typing import Any, Mapping

#: The reserved metadata key this module owns. A memory's origin lives here
#: and nowhere else; the generic metadata field may not carry it directly.
ORIGIN_METADATA_KEY = "origin"

#: The closed set of origin kinds.
ORIGIN_KINDS: tuple[str, ...] = ("url", "document", "tool", "conversation", "manual")

#: Bounds for the reference and title strings.
ORIGIN_REF_MAX_LENGTH = 2048
ORIGIN_TITLE_MAX_LENGTH = 256

#: The ``origin`` block may carry no keys beyond these.
ORIGIN_BLOCK_KEYS: frozenset[str] = frozenset({"kind", "ref", "title", "retrieved_at", "content_hash"})

_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class OriginValidationError(ValueError):
    """Raised when an ``origin`` value is malformed.

    Carries a machine-readable ``field`` (the offending sub-field, e.g.
    ``"kind"``, ``"ref"``, ``"title"``, ``"retrieved_at"``,
    ``"content_hash"``, or ``"<block>"``) so the REST and MCP surfaces can
    render a clear 4xx naming the problem instead of a generic 500. The
    message is safe to log: it never echoes the rejected value back.
    """

    def __init__(self, message: str, *, field: str = "<block>") -> None:
        super().__init__(message)
        self.field = field


def _has_control_characters(value: str) -> bool:
    return any(unicodedata.category(ch) == "Cc" for ch in value)


def _validate_kind(value: Any) -> str:
    if not isinstance(value, str) or value not in ORIGIN_KINDS:
        raise OriginValidationError(
            "kind must be one of: " + ", ".join(ORIGIN_KINDS),
            field="kind",
        )
    return value


def _validate_ref(value: Any) -> str:
    if not isinstance(value, str):
        raise OriginValidationError("ref must be a string", field="ref")
    # Reject strings that cannot be encoded to UTF-8 (e.g., lone surrogates)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise OriginValidationError("ref must be valid UTF-8", field="ref")
    if not value or not value.strip():
        raise OriginValidationError("ref must not be blank", field="ref")
    if len(value) > ORIGIN_REF_MAX_LENGTH:
        raise OriginValidationError(
            f"ref must be at most {ORIGIN_REF_MAX_LENGTH} characters",
            field="ref",
        )
    if _has_control_characters(value):
        raise OriginValidationError("ref must not contain control characters", field="ref")
    return value


def _validate_title(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise OriginValidationError("title must be a string", field="title")
    # Reject strings that cannot be encoded to UTF-8 (e.g., lone surrogates)
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise OriginValidationError("title must be valid UTF-8", field="title")
    if len(value) > ORIGIN_TITLE_MAX_LENGTH:
        raise OriginValidationError(
            f"title must be at most {ORIGIN_TITLE_MAX_LENGTH} characters",
            field="title",
        )
    if _has_control_characters(value):
        raise OriginValidationError("title must not contain control characters", field="title")
    return value


def _validate_retrieved_at(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise OriginValidationError(
            "retrieved_at must be an ISO 8601 timestamp string",
            field="retrieved_at",
        )
    # Accept only full ISO 8601 date-time with timezone designator.
    # Reject date-only or week-date forms like '2026-W50-1' or '20261211'.
    raw = value.strip()
    if len(raw) < 2:
        raise OriginValidationError(
            "retrieved_at must be a full date-time with timezone",
            field="retrieved_at",
        )
    # Require a time separator in the raw input to reject date-only forms.
    if "T" not in raw and " " not in raw:
        raise OriginValidationError(
            "retrieved_at must be a full date-time with timezone",
            field="retrieved_at",
        )
    # Normalize a trailing Z to +00:00 for parsing without accepting an
    # embedded letter Z elsewhere in the string.
    parseable = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        dt = datetime.fromisoformat(parseable)
    except ValueError:
        raise OriginValidationError(
            "retrieved_at must be an ISO 8601 timestamp string",
            field="retrieved_at",
        )
    # Must be a full date-time with timezone.
    if dt.tzinfo is None:
        raise OriginValidationError(
            "retrieved_at must include a timezone designator",
            field="retrieved_at",
        )
    # Normalize to UTC and store in canonical RFC3339 form. The UTC designator
    # is always ``Z`` so the stored shape is identical on every backend and
    # remains byte-stable through portability round trips.
    dt_utc = dt.astimezone(timezone.utc)
    normalized = dt_utc.isoformat().replace("+00:00", "Z")
    return normalized


def _validate_content_hash(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise OriginValidationError(
            "content_hash must be a sha256 hex digest (64 hex characters)",
            field="content_hash",
        )
    # Uppercase input is normalized to the canonical lowercase form rather
    # than refused: a hex digest is case-insensitive by definition, and the
    # stored block is always the canonical shape either way.
    candidate = value.lower()
    if not _SHA256_HEX_RE.fullmatch(candidate):
        raise OriginValidationError(
            "content_hash must be a sha256 hex digest (64 hex characters)",
            field="content_hash",
        )
    return candidate


def validate_origin(value: Any) -> dict[str, Any] | None:
    """Validate one ``origin`` value and return its canonical dict.

    Returns ``None`` for ``None`` / absent input (origin is OPTIONAL).
    Accepts the raw mapping a client sent (extra keys are rejected — the
    block is closed) and returns a NEW dict with exactly the validated
    fields; the caller's mapping is never mutated.

    Raises :class:`OriginValidationError` with a clear message for every
    malformed shape: a non-object block, an unknown key, a blank or
    oversized ``ref`` with control characters, an unknown ``kind``, a
    malformed ``retrieved_at`` or ``content_hash``. Malformed input is
    rejected at the edge, never silently dropped.
    """
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise OriginValidationError(
            "origin must be an object with a kind and a ref",
            field="<block>",
        )
    unknown = sorted(str(key) for key in value.keys() if str(key) not in ORIGIN_BLOCK_KEYS)
    if unknown:
        raise OriginValidationError(
            "origin has unsupported keys: " + ", ".join(unknown),
            field="<block>",
        )
    if "kind" not in value:
        raise OriginValidationError("origin.kind is required", field="kind")
    if "ref" not in value:
        raise OriginValidationError("origin.ref is required", field="ref")
    kind = _validate_kind(value.get("kind"))
    ref = _validate_ref(value.get("ref"))
    title = _validate_title(value.get("title"))
    retrieved_at = _validate_retrieved_at(value.get("retrieved_at"))
    content_hash = _validate_content_hash(value.get("content_hash"))
    block: dict[str, Any] = {"kind": kind, "ref": ref}
    if title is not None:
        block["title"] = title
    if retrieved_at is not None:
        block["retrieved_at"] = retrieved_at
    if content_hash is not None:
        block["content_hash"] = content_hash
    return block


def reject_malformed_reserved_origin(
    metadata: Any,
    *,
    field: str = "metadata.origin",
) -> None:
    """Refuse a generic metadata write that carries a malformed ``origin``.

    ``origin`` is a reserved metadata key: clients route it through
    :func:`validate_origin` (the REST/MCP ``origin`` argument), never
    through the generic ``metadata`` field. A metadata write whose
    ``origin`` key does not carry the exact validated shape is refused
    here with a clear message — it is never silently dropped, and a
    client-supplied block of a different shape can never reach storage
    or the signed audit payload under the reserved key.
    """
    if not isinstance(metadata, Mapping):
        return
    if ORIGIN_METADATA_KEY not in metadata:
        return
    try:
        validate_origin(metadata[ORIGIN_METADATA_KEY])
    except OriginValidationError as exc:
        raise OriginValidationError(
            f"{field} is reserved and must be written through the origin " f"argument: {exc}",
            field=field,
        ) from exc


def extract_origin(metadata: Any) -> dict[str, Any] | None:
    """Read the ``origin`` block out of a stored metadata mapping.

    Engine-neutral read helper for the response surfaces (get / list /
    search results). Returns ``None`` when the row carries no origin.

    Read-side contract: a stored block that is NOT the validated shape is
    treated as absent here — a legacy or foreign row is never surfaced as
    a malformed object, and the raw block stays visible inside ``metadata``
    so nothing is hidden. This is the opposite of the write-side rule
    (:func:`reject_malformed_reserved_origin`), which refuses a malformed
    block at the edge instead of dropping it: malformed input is rejected
    when it is WRITTEN, and only pre-existing foreign data is tolerated on
    READ. The raw block is never discarded — the caller still sees it in
    ``metadata`` — so a corruption investigation can always find it there.
    """
    if not isinstance(metadata, Mapping):
        return None
    block = metadata.get(ORIGIN_METADATA_KEY)
    if block is None:
        return None
    try:
        return validate_origin(block)
    except OriginValidationError:
        return None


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
            parsed = json.loads(value)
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


def origin_metadata_update(existing_metadata: Any, origin: Any) -> dict[str, Any]:
    """Merge an ``origin`` into a metadata mapping, validated here.

    ``origin`` is validated through :func:`validate_origin` inside this
    function, so the reserved-key integrity cannot be bypassed by a caller
    that skips the edge validator: a malformed block raises
    :class:`OriginValidationError` and nothing is written. ``None`` leaves
    the mapping untouched so a PATCH that omits ``origin`` keeps the stored
    block. The returned dict is a NEW mapping; the caller's mapping is
    never mutated.

    ``existing_metadata`` is the row's STORED metadata, read through
    :func:`normalize_stored_metadata`: a mapping, ``None`` (the row carried
    no metadata yet — the origin-only write case, where the reserved key is
    still written rather than the merge failing), or the text of a JSON
    object as the JSON channel hands it back on the engines whose column is
    text. Any other value raises :class:`StoredMetadataError` and nothing is
    written — it is never read as an empty mapping, because the UPDATE that
    follows would then persist only the reserved key and drop every other
    metadata key the row carried.
    """
    block = validate_origin(origin)
    metadata = normalize_stored_metadata(existing_metadata)
    if block is not None:
        metadata[ORIGIN_METADATA_KEY] = block
    return metadata
