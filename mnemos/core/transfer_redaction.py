"""The redaction applied to stored values before they leave this node."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Dict

from mnemos.core.json_depth import load_stored_json
from mnemos.core.memory_origin import OriginValidationError, validate_origin
from mnemos.core.secret_detection import SECRET_CLEAN_MARKER_KEY, redact_content, redact_derived_text
from mnemos.core.stored_metadata import read_metadata

ARCHIVE_FIELD = "archive"


def _bounded_meta_json_loads(raw_meta: Any) -> dict | None:
    """Read a bounded JSON metadata object."""
    parsed = read_metadata(raw_meta)
    return dict(parsed) if isinstance(parsed, Mapping) else None


def redact_metadata_with_stored(raw_meta: Any, stored_meta: Any = None) -> Any:
    """Mask metadata leaves selected by stored paths and current classification.

    Memory responses pass the bounded, parsed metadata object here. Direct
    callers that pass unreadable JSON text receive that input unchanged.
    Stored paths name keys and indices. Paths absent from the object are ignored.
    """
    if isinstance(raw_meta, (str, bytes, bytearray)):
        parsed = _bounded_meta_json_loads(raw_meta)
        if parsed is None:
            return raw_meta
        raw_meta = parsed
    if not isinstance(raw_meta, dict) or not raw_meta:
        return raw_meta
    stored = raw_meta if stored_meta is None else stored_meta
    if isinstance(stored, (str, bytes, bytearray)):
        # FB118: the stored marker parses itself too (bounded); when it does
        # not resolve, fall back to raw's own marker — masking still applies.
        # Falling back narrows the marker source to the record's own copy, so
        # it can mask MORE than the old code (never less): pre-FB118 a string
        # ``stored_meta`` never yielded a marker at all.
        parsed_stored = _bounded_meta_json_loads(stored)
        stored = parsed_stored if parsed_stored is not None else raw_meta
    recorded = stored.get("secret_redact_metadata") if isinstance(stored, dict) else None
    # Nothing records that a stored row's metadata was classified as a whole:
    # rows of earlier versions, restored snapshots and keys added after the
    # write carry no paths or only some of them. The values are classified on
    # every masked read and the recorded paths are kept as well.
    from mnemos.core.persisted_text_classification import metadata_redaction_paths

    paths = [*(recorded if isinstance(recorded, (list, tuple)) else ()), *metadata_redaction_paths(raw_meta)]
    if not paths:
        return raw_meta
    import copy as _copy

    out = _copy.deepcopy(raw_meta)
    for path in paths:
        if not isinstance(path, (list, tuple)) or len(path) < 1:
            continue
        node: Any = out
        try:
            for key in path[:-1]:
                node = node[key]
            final = path[-1]
            value = node[final]
            # A container path marks a subtree nested too deep to classify.
            if isinstance(value, (str, dict, list)):
                node[final] = "[REDACTED]"
        except (KeyError, IndexError, TypeError):
            continue
    return out


def _redact_secret_strings(value: Any) -> Any:
    """Recursively redact credential-shaped spans from JSON-ish export data.

    Mapping keys are redacted as well as values. Two keys that redact to the
    same text are kept apart with a numeric suffix, so no entry is dropped.
    """
    if isinstance(value, str):
        return redact_content(value)
    if isinstance(value, dict):
        out: Dict[Any, Any] = {}
        for key, item in value.items():
            clean_key = redact_content(key) if isinstance(key, str) and key else key
            if clean_key != key:
                base, serial = clean_key, 2
                while clean_key in out or clean_key in value:
                    clean_key = f"{base}_{serial}"
                    serial += 1
            out[clean_key] = _redact_secret_strings(item)
        return out
    if isinstance(value, list):
        return [_redact_secret_strings(v) for v in value]
    if isinstance(value, tuple):
        return tuple(_redact_secret_strings(v) for v in value)
    return value


def redact_metadata(metadata: Any, *, source: Any = None) -> Any:
    """Apply recorded paths and current classification before exporting metadata."""
    if isinstance(metadata, (str, bytes, bytearray)):
        try:
            metadata = load_stored_json(metadata)
        except ValueError:
            return None
    if not isinstance(metadata, dict):
        return _redact_secret_strings(metadata)
    original = metadata
    metadata = redact_metadata_with_stored(metadata)
    # An imported MIF concept can retain its own summary and embedding
    # source text alongside the variant table. Apply the body's coordinates
    # before stripping the recorded spans or projecting the concept again.
    envelope = metadata.get("mif")
    if isinstance(envelope, dict):
        row = {**dict(source or {}), "metadata": original}
        sources = [row]
        archive = row.get(ARCHIVE_FIELD)
        if isinstance(archive, dict) and isinstance(archive.get("memory"), dict):
            sources.append(archive["memory"])
        envelope = dict(envelope)
        if isinstance(envelope.get("summary"), str):
            summary = redact_derived_text(envelope["summary"], *sources)
            envelope["summary"] = "[REDACTED]" if summary is None else summary
        embedding = envelope.get("embedding")
        if isinstance(embedding, dict) and isinstance(embedding.get("sourceText"), str):
            text = redact_derived_text(embedding["sourceText"], *sources)
            envelope["embedding"] = {**embedding, "sourceText": "[REDACTED]" if text is None else text}
        metadata = {**metadata, "mif": envelope}
    # These markers describe the original text and metadata paths. The
    # exported copy may have different offsets, keys and classification.
    markers = {"secret_redact_fields", "secret_redact_spans", "secret_redact_metadata", SECRET_CLEAN_MARKER_KEY}
    metadata = _redact_secret_strings({key: value for key, value in metadata.items() if key not in markers})
    # The origin block's own string fields (ref, title, ...) were just
    # redacted along with the rest of the metadata. Rebuild the block
    # from the redacted values and re-validate it, so that a default export
    # carries only redacted text in the origin block.
    #
    # The optional content_hash is always dropped here: it is a sha256
    # hex digest, which the redactor masks as a credential-shaped span,
    # so it cannot survive validation and is never emitted by a
    # non-secret-inclusive export anyway. The rest of the block is
    # re-validated; if redaction left it malformed (e.g. a ref that was
    # entirely a secret), the block is dropped rather than emitted
    # unredacted or invalid.
    stored_origin = metadata.get("origin")
    if isinstance(stored_origin, dict):
        redacted_origin = {key: value for key, value in stored_origin.items() if key != "content_hash"}
        try:
            validated = validate_origin(redacted_origin)
        except OriginValidationError:
            # A stored block that no longer validates is left out of the
            # export; the rest of the metadata is still emitted.
            validated = None
        if validated is not None:
            metadata["origin"] = validated
        else:
            metadata.pop("origin", None)
    elif stored_origin is not None:
        metadata.pop("origin", None)
    return metadata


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
    cleaned = redact_metadata(dict(value) if isinstance(value, Mapping) else value, source=source)
    return cleaned if isinstance(cleaned, dict) and cleaned else None


def redacted_row(row: Mapping[str, Any]) -> dict[str, Any]:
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
