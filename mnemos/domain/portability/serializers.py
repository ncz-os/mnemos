"""DB-row to MPF-entry serializers."""

from __future__ import annotations

from decimal import Decimal

import hashlib
import hmac
import json
import math
import re
import secrets
from typing import Any, Dict, Optional, Sequence

from mnemos.core.json_depth import load_stored_json
from mnemos.core.secret_detection import SECRET_CLEAN_MARKER_KEY, redact_content, redact_derived_text, redact_transfer_field
from mnemos.domain.memory_origin import OriginValidationError, extract_origin, validate_origin
from mnemos.domain.models import redact_metadata_with_stored
from mnemos.persistence.memory_references import deletion_source_entries
from mnemos.persistence.row_types import NonIntegralValueError, normalize_integer_row_value

from .archives import ARCHIVE_FIELD, is_archive_stub, read_archive, read_protected_memories, redact_archive
from .schemas import (
    MEMORY_PAYLOAD_VERSION,
    MPF_VERSION_PREFIX_V0_2,
    MPF_VERSION_PREFIX_V0_3,
    MPFRecord,
)
from .timestamps import _iso, _parse_iso


# Mapping of MNEMOS source_provider / source_agent string fragments to
# PROV-DM activity-type discriminators per the MPF v0.2 spec. Order
# matters — first match wins. Used as the fallback heuristic when the
# row doesn't carry first-class provenance columns (federation_source,
# morpheus_run_id, provenance='morpheus_local').
_ACTIVITY_TYPE_HINTS = (
    ("morpheus", "distillation"),
    ("apollo", "distillation"),
    ("artemis", "distillation"),
    ("federation", "federation_pull"),
    ("graeae", "etl_job"),
    ("docling", "etl_job"),
    ("ingest", "etl_job"),
)


def _int_field(field: str, value: Any) -> Any:
    """Normalize an integer-typed export field, refusing a fractional value.

    Oracle's ``NUMBER`` and Db2's ``DECIMAL`` columns reach this serializer
    as :class:`decimal.Decimal` on the engines whose drivers return them;
    the repository row boundary already normalizes integral Decimals to
    ``int``, and this guard is the second line of defense for any producer
    that hands the serializer a raw row. ``None`` passes through (the
    envelope drops it); a non-integral value raises instead of being
    rounded, so an unusable number is never emitted as if it were sound.
    """
    try:
        return normalize_integer_row_value(field, value)
    except NonIntegralValueError as exc:
        raise ValueError(
            f"{field} is not an integer (got {value!r}); refusing to round a fractional value into an integer field"
        ) from exc


# The memories schema has no columns for MPF's structured provenance or
# bi-temporal fields.  Import stores those fields in this namespaced metadata
# bridge; export removes the bridge from payload.metadata and restores the
# original record-level values.  This keeps an MPF round-trip lossless without
# inventing backend-specific columns or exposing implementation metadata.
_MPF_V0_2_RECORD_FIELDS_METADATA_KEY = "_mnemos_charon_mpf_v0_2_record_fields"


#: Free-text columns that a default (not secret-inclusive) export redacts on
#: memory and memory-version rows. One list for the MPF serializer and the
#: MIF bundle writer, so the two formats apply the same policy.
REDACTABLE_TEXT_FIELDS = (
    "category",
    "subcategory",
    "source_model",
    "source_provider",
    "source_session",
    "source_agent",
)

#: Free-text columns of a compression row. They are written by whoever stored
#: the variant, so they are redacted like any other free text.
REDACTABLE_COMPRESSION_TEXT_FIELDS = (
    "engine_id",
    "engine_version",
    "scoring_profile",
    "judge_model",
)

#: Additional free-text columns on dependent rows (graph, history and
#: compression) that the same policy covers.
REDACTABLE_SIDECAR_TEXT_FIELDS = (
    "subject",
    "predicate",
    "object",
    "subject_type",
    "object_type",
    "snapshot_by",
    "change_type",
    *REDACTABLE_COMPRESSION_TEXT_FIELDS,
)


def decode_json_container(value: Any) -> Any:
    """Return the parsed form of a JSON array or object stored as text.

    Some engines hand JSON columns back as text. Callers that iterate the
    value need the container, not its characters. Anything that is not a
    JSON array or object is returned unchanged.
    """
    if not isinstance(value, str):
        return value
    stripped = value.strip()
    if not stripped or stripped[0] not in "[{":
        return value
    try:
        return json.loads(stripped)
    except (TypeError, ValueError):
        return value


#: Fields of a row's carried restore state that hold free text. A default
#: export redacts them; ids and times in the state are left as they are.
_RESTORE_STATE_TEXT_FIELDS = ("derivation", "memory_tags", "source_memory_ids", "source_memories")

#: Row columns the v0.2 provenance block quotes.
_PROVENANCE_TEXT_COLUMNS = ("federation_source", "morpheus_run_id", "prov_kind", "provenance")


def redact_restore_state(row: dict[str, Any]) -> None:
    """Apply the same text and time policy to MPF payloads and MIF rows."""
    for name in (*_RESTORE_STATE_TEXT_FIELDS, *_PROVENANCE_TEXT_COLUMNS):
        if row.get(name) is not None:
            row[name] = _redact_secret_strings(_plain(row[name]))
    for name in ("consolidated_at", "federation_remote_updated"):
        if row.get(name) is not None:
            try:
                if _parse_iso(_iso(row[name])) is None:
                    row.pop(name)
            except (ValueError, OverflowError):
                row.pop(name)


def _plain(value: Any) -> Any:
    """``value`` with tuples and sets as lists, so it serializes as JSON."""
    return list(value) if isinstance(value, (tuple, set, frozenset)) else value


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


def _derive_prov_activity_type(row) -> str:
    """Derive a PROV activity-type discriminator from MNEMOS row context.

    Defaults to 'chat_session' which is the most common shape for
    MNEMOS-stored memories (operator-driven Claude/openclaw chat).
    """
    haystack = " ".join(
        str(row.get(field) or "") for field in ("source_provider", "source_agent", "source_session")
    ).lower()
    for hint, activity_type in _ACTIVITY_TYPE_HINTS:
        if hint in haystack:
            return activity_type
    return "chat_session"


#: Metadata key that carries a graph confidence outside the published range.
RAW_CONFIDENCE_KEY = "_mnemos_raw_confidence"

#: Used when no session secret is configured; names then agree within a process.
_BRANCH_NAME_FALLBACK_KEY = secrets.token_bytes(32)


def redact_branch_name(name: Any, memory_id: Any) -> Any:
    """A branch name for a default export: as stored, or a keyed stand-in.

    Text redaction would map different names to the same text and join their
    histories. The stand-in is derived from the memory and the name with the
    server's own key, so version rows and branch heads of one branch agree on
    every page, and different branches stay different.
    """
    if not isinstance(name, str) or redact_content(name) == name:
        return name
    from mnemos.core.config import get_settings

    configured = getattr(get_settings().server, "session_secret", "") or ""
    key = str(configured).encode("utf-8") or _BRANCH_NAME_FALLBACK_KEY
    message = json.dumps(["export-branch-name", str(memory_id), name]).encode("utf-8")
    return "redacted-" + hmac.new(key, message, hashlib.sha256).hexdigest()[:16]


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


def _record_provenance_v0_2(row) -> Dict[str, Any]:
    """Build the W3C PROV-DM provenance dict per MPF v0.2 spec.

    Required fields: wasAttributedTo (agent/user/system), wasGeneratedBy
    (activity), generatedAtTime (ISO datetime). Optional: wasInfluencedBy
    (memories or external URIs).

    The export query SELECTs provenance-bearing columns first-class:
        prov_kind        — postgres `provenance` column. 'morpheus_local'
                           for morpheus-synthesized memories, otherwise
                           NULL for chat/etl/etc.
        morpheus_run_id  — UUID of the morpheus run that produced this row
        source_memories  — text[] of memory IDs this row was distilled from
        federation_source— peer name when this row was pulled from a
                           federated peer

    Use those for high-fidelity PROV when present; fall back to the
    source_provider/agent heuristic otherwise.
    """
    owner_id = row.get("owner_id") or "default"
    if str(owner_id).lower() in {"default", "system", "mnemos"}:
        attributed_type = "system"
    else:
        attributed_type = "user"

    # 1) Federation: peer pull. Authoritatively a federation_pull
    #    activity attributed to the system (federation worker), not the
    #    original owner.
    federation_source = row.get("federation_source")
    if federation_source:
        prov: Dict[str, Any] = {
            "wasAttributedTo": {"type": "system", "id": f"federation:{federation_source}"},
            "wasGeneratedBy": {
                "type": "federation_pull",
                "id": f"federation:{federation_source}",
            },
            "generatedAtTime": (_iso(row.get("created")) or _iso(row.get("updated")) or ""),
        }
        return prov

    # 2) Morpheus distillation: prov_kind/provenance must be set to
    #    'morpheus_local' (the deterministic signal that this row was
    #    GENERATED by Morpheus). morpheus_run_id alone is NOT sufficient
    #    — `phase_consolidate` updates EXISTING user-authored memories
    #    with the run_id to track which run touched them, but leaves
    #    provenance non-morpheus_local and source_memories unset. Those
    #    rows must keep their original user attribution, not become
    #    "synthesized by mnemos:morpheus".
    morpheus_run_id = row.get("morpheus_run_id")
    prov_kind = row.get("prov_kind") or row.get("provenance")
    is_morpheus = isinstance(prov_kind, str) and "morpheus" in prov_kind.lower()
    if is_morpheus:
        activity_id = morpheus_run_id or "morpheus_local"
        # Cross-backend column shape:
        # - Postgres: `source_memories` (text[])
        # - SQLite:   `source_memory_ids` (TEXT, JSON-encoded array)
        # Read both keys with explicit fallback so neither backend's
        # naming silently drops the lineage.
        source_memories = row.get("source_memories") or row.get("source_memory_ids") or []
        if isinstance(source_memories, str):
            try:
                parsed = json.loads(source_memories)
                if isinstance(parsed, list):
                    source_memories = parsed
                else:
                    source_memories = []
            except (json.JSONDecodeError, TypeError):
                source_memories = []
        prov = {
            "wasAttributedTo": {"type": "system", "id": "mnemos:morpheus"},
            "wasGeneratedBy": {
                "type": "distillation",
                "id": f"morpheus:{activity_id}",
            },
            "generatedAtTime": (_iso(row.get("created")) or _iso(row.get("updated")) or ""),
        }
        if source_memories:
            prov["wasInfluencedBy"] = [{"type": "memory", "id": str(mid)} for mid in source_memories]
        return prov

    # 3) Default heuristic path (chat / graeae / etl / etc).
    activity_id = (
        row.get("source_session") or row.get("source_agent") or row.get("source_provider") or f"mem:{row['id']}"
    )

    prov = {
        "wasAttributedTo": {"type": attributed_type, "id": owner_id},
        "wasGeneratedBy": {
            "type": _derive_prov_activity_type(row),
            "id": str(activity_id),
        },
        "generatedAtTime": _iso(row.get("created")) or _iso(row.get("updated")) or "",
    }
    return prov


def _memory_to_record(
    row,
    *,
    mpf_version: str = "0.1.1",
    redact_secrets: bool = False,
) -> MPFRecord:
    """Serialize a memories row to an MPF record.

    ``mpf_version`` selects the emission shape. v0.1.x: legacy payload
    only, no record-level provenance / bi-temporal fields. v0.2.x: adds
    ``provenance`` (required for kind=memory), ``transaction_time``
    (defaults to created), and optional ``valid_time_start`` /
    ``valid_time_end`` (sourced from metadata.valid_time.* if present).
    """
    metadata = row.get("metadata") or row.get("metadata_json") or {}
    if not redact_secrets and isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except Exception:
            metadata = {"_raw": metadata}

    if isinstance(metadata, dict):
        metadata = dict(metadata)

    content = row.get("content")
    verbatim_content = row.get("verbatim_content")
    if redact_secrets:
        content = redact_transfer_field(row, "content")
        if verbatim_content is not None:
            verbatim_content = redact_transfer_field(row, "verbatim_content")
        metadata = redact_metadata(metadata, source=row) or {}
    text_fields = {
        field: _redact_secret_strings(row.get(field)) if redact_secrets else row.get(field)
        for field in REDACTABLE_TEXT_FIELDS
    }

    payload: Dict[str, Any] = {
        "content": content,
        "verbatim_content": verbatim_content,
        "category": text_fields["category"],
        "subcategory": text_fields["subcategory"],
        "created": _iso(row.get("created")),
        "updated": _iso(row.get("updated")),
        "owner_id": row.get("owner_id"),
        "namespace": row.get("namespace"),
        "permission_mode": _int_field("permission_mode", row.get("permission_mode")),
        # Group ownership is part of who can read the row; a trusted restore
        # puts it back, any other import ignores it.
        "group_id": row.get("group_id"),
        "quality_rating": _int_field("quality_rating", row.get("quality_rating")),
        "source_model": text_fields["source_model"],
        "source_provider": text_fields["source_provider"],
        "source_session": text_fields["source_session"],
        "source_agent": text_fields["source_agent"],
        "metadata": metadata,
    }
    # Emit the reserved metadata key ``origin`` as a first-class payload
    # field so an MPF round trip carries the origin explicitly.
    origin_block = extract_origin(metadata)
    if origin_block is not None:
        payload["origin"] = origin_block
    if row.get(ARCHIVE_FIELD) is not None:
        payload[ARCHIVE_FIELD] = redact_archive(row[ARCHIVE_FIELD]) if redact_secrets else row[ARCHIVE_FIELD]
    elif row.get("archived_at") is not None:
        # No entry to travel with it: the row still states that it is archived.
        payload["archived_at"] = _iso(row.get("archived_at"))
    elif (
        "archived_at" in row.keys()
        and row["archived_at"] is None
        and is_archive_stub(row["id"], row.get("content"))
    ):
        # The text reads like the archive placeholder and is the memory's own.
        payload["archive_state"] = "live"
    state = row.get("restore_state")
    if state:
        payload.update(state)
        if redact_secrets and row.get("archived_at"):
            # A default export states only known archive fields.
            payload.pop("derivation", None)
        if redact_secrets:
            redact_restore_state(payload)
    payload = {k: v for k, v in payload.items() if v is not None}

    record_kwargs: Dict[str, Any] = dict(
        id=row["id"],
        kind="memory",
        payload_version=MEMORY_PAYLOAD_VERSION,
        payload=payload,
    )

    # v0.2 record-level fields. Operators can override valid_time_* via
    # metadata.valid_time.{start,end}; otherwise defaults to created /
    # null per the spec's "MNEMOS importers default valid_time_start to
    # transaction_time" guidance.
    if mpf_version.startswith(MPF_VERSION_PREFIX_V0_2) or mpf_version.startswith(MPF_VERSION_PREFIX_V0_3):
        # Metadata is user-controlled, including the key used by older
        # import builds as a v0.2 record-field bridge.  It cannot authenticate
        # provenance.  Preserve it as payload metadata, but
        # never promote values from it into trusted record-level fields.
        provenance_row = {**row, **((state or {}).get("derivation") or {})}
        if state and "federation_source" in state:
            provenance_row["federation_source"] = state["federation_source"]
        if redact_secrets:
            provenance_row.update(text_fields)
            redact_restore_state(provenance_row)
        record_kwargs["provenance"] = _record_provenance_v0_2(provenance_row)
        record_kwargs["transaction_time"] = _iso(row.get("created"))
        valid_time_meta = metadata.get("valid_time") if isinstance(metadata, dict) else None
        if isinstance(valid_time_meta, dict):
            vt_start = _iso(valid_time_meta.get("start"))
            vt_end = _iso(valid_time_meta.get("end"))
            record_kwargs["valid_time_start"] = vt_start or _iso(row.get("created"))
            record_kwargs["valid_time_end"] = vt_end  # may be None
        else:
            record_kwargs["valid_time_start"] = _iso(row.get("created"))
            # valid_time_end stays None (open-ended/current)

    return MPFRecord(**record_kwargs)


def _normalize_confidence_for_mpf(raw: Any) -> tuple[Any, Any]:
    """Clamp `confidence` to [0.0, 1.0] for MPF v0.2 schema conformance.

    Returns (normalized, original_if_clamped_else_None). DB-side rows can
    legitimately carry out-of-range values (e.g. accumulated weight
    rather than a probability) — preserve the original in metadata so
    importers that round-trip back can recover. A stored value that is not a
    finite number is no confidence at all and is left out. Only the name of a
    float (``nan``, ``inf``) is noted; text is never copied into the metadata.
    """
    f = finite_confidence(raw)
    if f is None:
        return (None, str(raw) if isinstance(raw, float) else None)
    if 0.0 <= f <= 1.0:
        return (f, None)
    return (0.0 if f < 0.0 else 1.0, f)


def is_confidence(value: Any) -> bool:
    """Whether a file states a usable confidence: a finite number, not text."""
    return isinstance(value, (int, float)) and finite_confidence(value) is not None


def finite_confidence(raw: Any) -> Any:
    """A stored or stated confidence as a finite float, or ``None``.

    An engine with untyped columns can hold anything here; only a number is
    exported or stored.
    """
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def _kg_triple_to_entry(
    row,
    *,
    mpf_version: str = "0.1.1",
    redact_secrets: bool = False,
) -> Dict[str, Any]:
    """Serialize a kg_triples row for MPF.

    v0.1.x emits raw DB values verbatim (backward-compat). v0.2.x clamps
    `confidence` to [0, 1] and stashes any clamped raw value in
    metadata._mnemos_raw_confidence for round-trip fidelity.
    """
    metadata = row.get("metadata") or {}
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except Exception:
            metadata = {"_raw": metadata}
    if redact_secrets:
        metadata = _redact_secret_strings(metadata)

    is_v0_2 = mpf_version.startswith(MPF_VERSION_PREFIX_V0_2) or mpf_version.startswith(MPF_VERSION_PREFIX_V0_3)
    if is_v0_2:
        norm_conf, raw_conf = _normalize_confidence_for_mpf(row.get("confidence"))
        if raw_conf is not None and (not isinstance(metadata, dict) or metadata.get(RAW_CONFIDENCE_KEY) != raw_conf):
            if not isinstance(metadata, dict):
                metadata = {}
            metadata = {**metadata, RAW_CONFIDENCE_KEY: raw_conf}
        confidence_value = norm_conf
    else:
        confidence_value = finite_confidence(row.get("confidence"))

    subject_literal = row.get("subject")
    object_literal = row.get("object")
    predicate = row["predicate"]
    subject_type = row.get("subject_type")
    object_type = row.get("object_type")
    if redact_secrets:
        subject_literal = redact_content(subject_literal)
        object_literal = redact_content(object_literal)
        predicate = redact_content(predicate)
        subject_type = _redact_secret_strings(subject_type)
        object_type = _redact_secret_strings(object_type)

    entry: Dict[str, Any] = {
        "id": row["id"],
        "predicate": predicate,
        "subject_literal": subject_literal,
        "object_literal": object_literal,
        "subject_type": subject_type,
        "object_type": object_type,
        "memory_id": row.get("memory_id"),
        "confidence": confidence_value,
        "valid_from": _iso(row.get("valid_from")),
        "valid_until": _iso(row.get("valid_until")),
        "created": _iso(row.get("created")),
        "owner_id": row.get("owner_id"),
        "namespace": row.get("namespace"),
    }
    if metadata:
        entry["metadata"] = metadata
    return {k: v for k, v in entry.items() if v is not None}


_MPF_V0_2_CHANGE_TYPES = frozenset({"create", "update", "delete", "revert", "merge", "branch"})


def _normalize_change_type_for_mpf(raw: Any) -> Any:
    """Map MNEMOS-internal change_type values to the MPF v0.2 spec set.

    The v0.2 spec (mnemos-os/mpf/blob/master/schema/mpf-v0.2.json) limits
    memory_versions[].change_type to {create, update, delete, revert,
    merge, branch}. MNEMOS's internal compression DAG also uses 'compress',
    which would fail validation. Normalize unrecognized values to 'update'
    (the closest semantic — a row mutation that produced a new version)
    so v0.2 envelopes stay schema-conformant. The version's
    `native_change_type` field carries the original value.
    """
    if raw is None:
        return None
    if raw in _MPF_V0_2_CHANGE_TYPES:
        return raw
    return "update"


def _memory_version_to_entry(
    row,
    *,
    mpf_version: str = "0.1.1",
    redact_secrets: bool = False,
) -> Dict[str, Any]:
    """Serialize a memory_versions row for MPF.

    v0.1.x emits change_type verbatim (backward-compat — the v0.1 schema
    didn't restrict the value set). v0.2.x normalizes unrecognized
    values to 'update' and carries the original in a version field.
    """
    metadata = row.get("metadata") or row.get("metadata_json") or {}
    if not redact_secrets and isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except Exception:
            metadata = {"_raw": metadata}
    content = row["content"]
    verbatim_content = row.get("verbatim_content")
    commit_hash = row.get("commit_hash")
    if redact_secrets:
        content = redact_transfer_field(row, "content")
        if verbatim_content is not None:
            verbatim_content = redact_transfer_field(row, "verbatim_content")
        metadata = redact_metadata(metadata, source=row)
        if not isinstance(commit_hash, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", commit_hash):
            commit_hash = None
    merge_parents = decode_json_container(row.get("merge_parents")) or None
    if merge_parents is not None:
        if isinstance(merge_parents, (str, bytes)) or not hasattr(merge_parents, "__iter__"):
            merge_parents = [merge_parents]
        merge_parents = [str(p) for p in merge_parents]
    parent_version_id = row.get("parent_version_id")
    if parent_version_id is not None:
        parent_version_id = str(parent_version_id)
    raw_change_type = row.get("change_type")
    if redact_secrets:
        raw_change_type = _redact_secret_strings(raw_change_type)
    is_v0_2 = mpf_version.startswith(MPF_VERSION_PREFIX_V0_2) or mpf_version.startswith(MPF_VERSION_PREFIX_V0_3)
    if is_v0_2:
        change_type_out = _normalize_change_type_for_mpf(raw_change_type)
    else:
        change_type_out = raw_change_type
    text_fields = {
        field: _redact_secret_strings(row.get(field)) if redact_secrets else row.get(field)
        for field in REDACTABLE_TEXT_FIELDS
    }
    entry: Dict[str, Any] = {
        "id": str(row["id"]),
        "record_id": row["memory_id"],
        "version_num": _int_field("version_num", row["version_num"]),
        "commit_hash": commit_hash,
        "branch": redact_branch_name(row.get("branch"), row["memory_id"]) if redact_secrets else row.get("branch"),
        "parent_version_id": parent_version_id,
        "merge_parents": merge_parents,
        "content": content,
        "category": text_fields["category"],
        "subcategory": text_fields["subcategory"],
        "metadata": metadata or None,
        "verbatim_content": verbatim_content,
        "owner_id": row.get("owner_id"),
        "namespace": row.get("namespace"),
        "permission_mode": _int_field("permission_mode", row.get("permission_mode")),
        "source_model": text_fields["source_model"],
        "source_provider": text_fields["source_provider"],
        "source_session": text_fields["source_session"],
        "source_agent": text_fields["source_agent"],
        "snapshot_at": _iso(row.get("snapshot_at")),
        "snapshot_by": _redact_secret_strings(row.get("snapshot_by")) if redact_secrets else row.get("snapshot_by"),
        "change_type": change_type_out,
        "native_change_type": raw_change_type if raw_change_type != change_type_out else None,
        "group_id": row.get("group_id"),
    }
    return {k: v for k, v in entry.items() if v is not None}


_MAX_TOKEN_COUNT = 2**31 - 1


def token_count(raw: Any) -> Optional[int]:
    """``raw`` as a stored token count, or ``None``: the column may hold other text.

    ``-1`` is the earlier sentinel for "not measured".
    """
    if isinstance(raw, Decimal) and raw.is_finite() and raw == raw.to_integral_value():
        raw = int(raw)
    if not isinstance(raw, int) or isinstance(raw, bool) or not -1 <= raw <= _MAX_TOKEN_COUNT:
        return None
    return raw


def _clamp_non_negative_int(raw: Any) -> Any:
    """Clamp an int-typed field to >= 0 for MPF v0.2 schema conformance.

    The v0.2 spec requires compressed_tokens >= 0; legacy DB rows can
    carry -1 as a sentinel for "unknown" or "not yet measured". Map
    those to None so the field is omitted from the envelope rather than
    failing schema validation. Non-numeric values become None too.
    """
    n = token_count(raw)
    return n if n is not None and n >= 0 else None


def _deletion_log_to_entry(
    row,
    *,
    mpf_version: str = "0.1.1",
    redact_secrets: bool = False,
) -> Dict[str, Any]:
    """Serialize a deletion_log row for the MPF v0.2 deletion_log sidecar.

    Spec required fields (per mnemos-os/mpf v0.2.0 schema): id, record_id,
    deleted_at. Optional: deleted_by, reason, tombstone_hash, provenance.

    Mapping from MNEMOS deletion_log table:
        id          -> id (UUID stringified)
        memory_id   -> record_id (the deleted memory's id)
        executed_at -> deleted_at (when MNEMOS recorded the deletion)
        requested_by-> deleted_by (the user/agent that asked)
        reason      -> reason (verbatim)
        content_hash is not emitted: no digest of erased content is exported.

    Extra MNEMOS-specific fields (request_kind, requested_at, source[])
    go in metadata for round-trip fidelity. v0.1 emission is a no-op
    since the v0.1 envelope has no deletion_log sidecar.
    """
    if not (mpf_version.startswith(MPF_VERSION_PREFIX_V0_2) or mpf_version.startswith(MPF_VERSION_PREFIX_V0_3)):
        return {}

    deleted_at = _iso(row.get("executed_at"))
    if not deleted_at:
        # Required field — fall back to requested_at if executed_at is
        # somehow missing. If both are missing, skip the row entirely
        # (caller should drop the entry).
        deleted_at = _iso(row.get("requested_at"))
    reason = row.get("reason")
    if redact_secrets:
        reason = redact_content(reason)
    entry: Dict[str, Any] = {
        "id": str(row["id"]),
        "record_id": row["memory_id"],
        "deleted_at": deleted_at,
        "deleted_by": _redact_secret_strings(row.get("requested_by")) if redact_secrets else row.get("requested_by"),
        "reason": reason,
    }
    # Extra context for round-trip / audit replay.
    extra_metadata: Dict[str, Any] = {}
    if row.get("request_kind"):
        extra_metadata["_mnemos_request_kind"] = row["request_kind"]
    if row.get("requested_at"):
        extra_metadata["_mnemos_requested_at"] = _iso(row.get("requested_at"))
    if row.get("source"):
        source = deletion_source_entries(row["source"])
        if redact_secrets:
            source = _redact_secret_strings(source)
        extra_metadata["_mnemos_source"] = source
    # The scope the deleted memory lived in. A trusted restore needs it to
    # put the record back where scoped exports and deletion checks find it.
    if row.get("owner_id"):
        extra_metadata["_mnemos_owner_id"] = row["owner_id"]
    if row.get("namespace"):
        extra_metadata["_mnemos_namespace"] = row["namespace"]
    if extra_metadata:
        entry["metadata"] = extra_metadata
    return {k: v for k, v in entry.items() if v is not None}


async def redact_compression_variants(
    backend: Any, tx: Any, rows: Sequence[Any], *, withheld: str | None = "[REDACTED]",
) -> list[dict[str, Any]]:
    """Read source text and classification in the same snapshot as its variants."""
    if not rows:
        return []
    parents = await read_protected_memories(backend, tx, (str(row["memory_id"]) for row in rows))
    out = []
    for row in rows:
        parent, protected = parents[str(row["memory_id"])]
        if protected:
            continue
        try:
            archive = read_archive(parent)
        except ValueError:
            content = None
        else:
            sources = (parent, archive["memory"]) if archive else (parent,)
            content = redact_derived_text(row.get("compressed_content"), *sources)
        out.append({**dict(row), "compressed_content": content if content is not None else withheld})
    return out


def _compression_variant_to_entry(
    row,
    *,
    mpf_version: str = "0.1.1",
    redact_secrets: bool = False,
) -> Dict[str, Any]:
    """Serialize a memory_compressed_variants row for MPF.

    v0.1.x emits compressed_tokens verbatim (backward-compat — legacy
    DBs use -1 as a "not measured" sentinel). v0.2.x clamps to >= 0 per
    the v0.2 spec.
    """
    winner_id = row.get("winner_candidate_id")
    if winner_id is not None:
        winner_id = str(winner_id)
    is_v0_2 = mpf_version.startswith(MPF_VERSION_PREFIX_V0_2) or mpf_version.startswith(MPF_VERSION_PREFIX_V0_3)
    if is_v0_2:
        compressed_tokens_out = _clamp_non_negative_int(row.get("compressed_tokens"))
    else:
        compressed_tokens_out = token_count(row.get("compressed_tokens"))
    compressed_content = row.get("compressed_content")
    if redact_secrets:
        compressed_content = redact_content(compressed_content)
    text_fields = {
        field: _redact_secret_strings(row.get(field)) if redact_secrets else row.get(field)
        for field in REDACTABLE_COMPRESSION_TEXT_FIELDS
    }
    entry: Dict[str, Any] = {
        "record_id": row["memory_id"],
        "engine_id": text_fields["engine_id"],
        "engine_version": text_fields["engine_version"],
        "compressed_content": compressed_content,
        "compressed_tokens": compressed_tokens_out,
        "compression_ratio": finite_confidence(row.get("compression_ratio")),
        "quality_score": finite_confidence(row.get("quality_score")),
        "composite_score": finite_confidence(row.get("composite_score")),
        "scoring_profile": text_fields["scoring_profile"],
        "judge_model": text_fields["judge_model"],
        "selected_at": _iso(row.get("selected_at")),
        "winner_contest_id": winner_id,
        "owner_id": row.get("owner_id"),
    }
    return {k: v for k, v in entry.items() if v is not None}
