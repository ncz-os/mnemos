"""CHARON — MIF bundle export/import for MNEMOS.

A MIF bundle is a directory of canonical Markdown concept files laid out by
base type (``<conceptType>/<uuid>.md`` — matching MIF's path-style relationship
targets like ``/semantic/other-concept.md``), plus a ``mif-manifest.json`` index
that names the spec version, the schema ``$id``, and every concept's id/type/
path/source. This is the format CHARON reads and writes, replacing the legacy
MPF envelope.

The row→concept mapping (incl. the vault redaction rule) lives in
:mod:`mnemos.portability.mif`; this module is the file-tree layer on top.

Backend-aware CHARON — the EXPORT/IMPORT flow that talks to a real
``PersistenceBackend`` (SQLite, Postgres, Oracle, Db2, MySQL/MariaDB) lives
below in :func:`export_bundle_from_backend` / :func:`import_bundle_to_backend`.
Sidecar design choice
---------------------
KG triples, memory versions and compressed variants are MNEMOS-native rows
that the MIF *concept* schema has no clean home for:

* KG triples can target any string (``subject`` / ``object`` may be literals
  like ``"Ithaca"`` or unattached entity names), and a MIF ``Relationship``
  requires a ``target`` that is either a bundle-relative concept path or a
  ``urn:mif:`` identifier. MIF also requires a strength in [0,1] and forbids
  arbitrary top-level keys (``additionalProperties: false``). A round-trip
  through ``Relationship`` would be lossy and break schema validation for the
  unattached/literal-object case that MNEMOS actively supports.
* Memory version rows carry commit-graph fields (``commit_hash``,
  ``parent_version_id``, ``branch``, ``merge_parents``) — git-style memory
  history. There is no MIF concept type for that.
* Compressed variants are MNEMOS distillation-pipeline rows with no MIF
  counterpart (MIF's ``summary`` field is a per-concept summary string, not
  a compression-engine audit row).

So CHARON persists these as a sidecar directory under the bundle::

    <out_dir>/_sidecars/{
        memories.jsonl,          # one JSON object per full memory row
        kg_triples.jsonl,        # one JSON object per KG triple row
        memory_versions.jsonl,   # one JSON object per memory_version row
        compression.jsonl,       # one JSON object per memory_compressed_variants row
    }

JSONL is the natural choice: line-oriented so a streaming reader can
re-insert without holding the whole bundle in memory, and a JSON object per
row maps 1:1 onto the backend-neutral ``Row`` shape the export/import repos
already return. The manifest records sidecar presence + counts so an
importer can refuse a bundle whose sidecars are missing.

The memory *concept* format (and the validation envelope in
:func:`validate_concept`) is unchanged.

ADR: MNEMOS ``mem_1782679514682_85c817`` (2026-06-28).
"""

from __future__ import annotations

import array as _array
import asyncio
import json
import math
import logging
import os
import re
import sqlite3
import sys
import tempfile
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager, closing, contextmanager, suppress
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from time import time
from typing import Any

import yaml

from mnemos.core.config import (
    embed_gguf_configured,
    embed_producer_model_env,
    embed_space_model_env,
    embed_uses_http,
)
from mnemos.core.embedding_identity import (
    ATTRIBUTION_STATED,
    VectorIdentity,
    admit_vector,
    checked_vector,
    endpoint_needs_answer,
    identity_record,
    known_width,
    local_producer_can_serve,
    producer_can_serve,
    record_vector_model,
    space_satisfies,
    vector_space,
    verified_identity,
)
from mnemos.core.json_depth import load_stored_json
from mnemos.core.secret_detection import VAULTED_METADATA_KEY, is_vault_designated, with_vault_designation
from mnemos.core.server_metadata import REPLICA_METADATA_KEYS, metadata_for_import, same_versioned_fields
from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.domain.compression_import import compressed_content_for_import
from mnemos.domain.deletion_fence import (
    assert_no_active_deletion_for_scopes,
    deleted_memory_ids,
    lock_memory_identities,
)
from mnemos.domain.portability.archives import (
    ARCHIVE_FIELD,
    attach_archives,
    is_unbacked_archive,
    concept_only_row,
    fetch_archives,
    holds_only_placeholder,
    is_archive_stub,
    read_archive,
    redact_archive,
    same_archived_text,
    with_archived_body,
)
from mnemos.domain.portability.concept_ids import (
    ConceptIndex,
    CopyIndex,
    concept_memory_id,
    deleted_memories_by_urn,
    earlier_concept_memory_ids,
    fresh_concept_memory_id,
    holds_live_memory,
    live_memories_by_urn,
    public_deletion_index,
    public_memory_id,
    record_aliases,
    record_keys,
    destination_memory_id,
)
from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE, deletion_source_entries, is_vault_deletion
from mnemos.persistence.archive_format import ARCHIVE_CONTENT_PREFIX
from mnemos.persistence.base import AuditPersistence, Transaction, is_duplicate_memory_error, memory_insert_succeeded
from mnemos.persistence.deletion_log import VALID_REQUEST_KINDS
from mnemos.persistence.embedding_models import embeddable_text
from mnemos.persistence.portability_rows import required_version_commit
from mnemos.persistence.row_types import normalize_integer_row_value
from mnemos.persistence.version_snapshot import VERSIONED_COLUMNS
from mnemos.persistence.stored_width import store_spaces
from mnemos.portability import bundle_state, compiled_state, mif
from mnemos.portability.limits import (
    ImportLimitError,
    bounded_lines,
    check_file_size,
    concept_export_row,
    decode_row_metadata,
    import_limits,
    loads_strict,
    read_json,
)

logger = logging.getLogger(__name__)

MANIFEST_NAME = "mif-manifest.json"
_INCOMPLETE_EXPORT = ".mif-incomplete"
MIF_VERSION = "1.5.0"
CONFORMANCE_LEVEL = 3
CONFIG_PATH = ".mif/config.yaml"
MIF_SCHEMA_ID = "https://mif-spec.dev/schema/mif.schema.json"

#: Directory inside a CHARON bundle that holds the non-concept sidecars
#: (KG triples, memory versions, compressed variants). Leading underscore so
#: it sorts to the top of an `ls` and is unmistakably MNEMOS-native, not
#: part of the MIF concept tree.
SIDECAR_DIR = "_sidecars"

#: Sidecar filenames inside :data:`SIDECAR_DIR`. Stable across versions; the
#: manifest points at these by relative path so consumers don't guess.
MEMORIES_SIDECAR = "memories.jsonl"
KG_TRIPLES_SIDECAR = "kg_triples.jsonl"
MEMORY_VERSIONS_SIDECAR = "memory_versions.jsonl"
COMPRESSION_SIDECAR = "compression.jsonl"
BRANCHES_SIDECAR = "memory_branches.jsonl"
#: Key of a memories-sidecar row that names the model of its vector.
EMBEDDING_IDENTITY_KEY = "embedding_identity"
TOMBSTONES_SIDECAR = "tombstones.jsonl"
SIDECAR_FILES = {
    "memories": MEMORIES_SIDECAR,
    "kg_triples": KG_TRIPLES_SIDECAR,
    "memory_versions": MEMORY_VERSIONS_SIDECAR,
    "memory_branches": BRANCHES_SIDECAR,
    "compression": COMPRESSION_SIDECAR,
    "tombstones": TOMBSTONES_SIDECAR,
    "compiled_records": compiled_state.RECORDS_SIDECAR,
    "compiled_audit": compiled_state.AUDIT_SIDECAR,
}

#: Pagination size for the export-side ``list_memories`` walk. Sized so a
#: typical backend round-trips ~200 rows; small enough to keep peak memory
#: bounded on multi-million-row stores.
DEFAULT_PAGE_SIZE = 200

#: A hard cap on the count per sidecar file, mirroring the
#: ``hard_limit`` parameter on the backend export repos. The repos always
#: return ``hard_limit + 1`` rows when they're at the limit (their existing
#: "more-rows-present" sentinel); we surface that to the caller via the
#: returned manifest's ``sidecars[*].truncated`` flag instead of silently
#: dropping rows.
SIDECAR_HARD_LIMIT = 1_000_000

# Oracle's IN-list limit is 1000. Keep CHARON sidecar fetches comfortably
# below that across every backend.
DEFAULT_SIDECAR_BATCH_SIZE = 500

_MEMORY_INSERT_KEYS = frozenset(
    {
        "content",
        "category",
        "subcategory",
        "metadata",
        "metadata_json",
        "quality_rating",
        "owner_id",
        "namespace",
        "permission_mode",
        "source_model",
        "source_provider",
        "source_session",
        "source_agent",
        "verbatim_content",
        "embedding",
        "created",
        "updated",
    }
)

_MEMORY_POST_INSERT_UPDATE_KEYS = frozenset(
    {
        # insert_memory has no group_id / archived_at parameters today, but
        # update_memory exposes them on the backend-neutral memories repo.
        "group_id",
        "archived_at",
        "consolidated_into",
        "consolidated_at",
    }
)

_MEMORY_CONCEPT_AUTHORITY_KEYS = frozenset(
    {
        # The Markdown concept is the operator-editable source of truth for
        # visible memory text and taxonomy. The hidden sidecar must not win
        # conflicts for these fields on import.
        "content",
        "category",
        "subcategory",
    }
)

_TIMESTAMP_FIELDS = frozenset(
    {
        "created",
        "updated",
        "valid_from",
        "valid_until",
        "snapshot_at",
        "selected_at",
        "archived_at",
        "consolidated_at",
        "created_at",
    }
)


def _concept_uuid(concept: dict[str, Any]) -> str:
    """The bare UUID from a concept's ``@id`` (``urn:mif:<uuid>``)."""
    at_id = concept["@id"]
    return at_id[len("urn:mif:") :] if at_id.startswith("urn:mif:") else at_id


def _jsonable(value: Any) -> Any:
    """Recursively coerce a backend ``Row`` value into something
    :func:`json.dumps` accepts.

    Backend rows commonly carry :class:`datetime.datetime` /
    :class:`datetime.date` (from SQLite ``CURRENT_TIMESTAMP``) or already-
    serialised JSON strings (e.g. ``merge_parents`` and ``metadata`` on
    several backends). We normalise both so the sidecar JSONL is portable
    and human-readable.
    """
    if isinstance(value, float) and not math.isfinite(value):
        # JSON has no such number, and the reader refuses one.
        return None
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()
    # aiosqlite's ``Row`` acts dict-like but isn't a dict; fall back to
    # dict() which aiosqlite implements.
    if hasattr(value, "keys"):
        return {str(k): _jsonable(value[k]) for k in value.keys()}
    return str(value)


def _coerce_json_text(value: Any, *, bounded: bool = False) -> Any:
    """For columns the backend stores as JSON *strings* (Postgres ``jsonb``,
    SQLite ``TEXT``-backed JSON, MySQL ``JSON``), ``_fetch_*`` may return
    either the parsed object (aiosqlite ``jsonb`` is text-only, asyncpg /
    aiomysql parse), or a string. On the import path we want the parsed
    object so we can serialise it back to the backend's preferred form.

    Heuristic: a ``str`` that parses as a JSON object or array is converted;
    a plain string stays a string.
    """
    if not isinstance(value, str):
        return value
    stripped = value.strip()
    if not stripped or stripped[0] not in "[{":
        return value
    try:
        return load_stored_json(value) if bounded else json.loads(value)
    except ValueError:
        return value


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    if hasattr(row, "keys"):
        try:
            if key in row.keys():
                return row[key]
        except Exception:  # noqa: BLE001 - backend Row implementations vary
            return default
    return getattr(row, key, default)


def _plain_row(row: Any) -> dict[str, Any]:
    from mnemos.domain.portability.serializers import token_count

    if hasattr(row, "keys"):
        row = dict(row)
        for key in ("quality_rating", "permission_mode", "version_num"):
            if key in row:
                row[key] = normalize_integer_row_value(key, row[key])
        if "compressed_tokens" in row:
            row["compressed_tokens"] = token_count(row["compressed_tokens"])
    out = _jsonable(row)
    return out if isinstance(out, dict) else {"value": out}


#: The one vault test of the whole package: namespace or metadata marker.
_is_vault_namespace = is_vault_designated


#: Bookkeeping a redacted vault row keeps. Everything else on the row (its
#: metadata, tags, source labels, lineage and derived texts) is written by
#: whoever stored the memory and may quote it, so it does not travel.
_VAULT_KEPT_FIELDS = frozenset(
    {
        "id",
        "namespace",
        "owner_id",
        "group_id",
        "permission_mode",
        "quality_rating",
        "created",
        "updated",
        "archived_at",
        "deleted_at",
        "consolidated_into",
        "consolidated_at",
    }
)


#: Built-in category names; any other category is free text.
_VAULT_KEPT_CATEGORIES = frozenset(mif.BUILTIN_CATEGORIES)


def _redact_vault_row(row: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of ``row`` with its secret-bearing payload removed.

    Used when a caller asks for vault rows to be *present* in the bundle
    (``include_vault=True``) but still *redacted* (``redact_vault=True``) —
    i.e. "record that this vault memory exists, and its bookkeeping, but
    never its secret". Only :data:`_VAULT_KEPT_FIELDS` survive, plus the
    category when it is one of the store's own plain labels and the marker
    that says the row belongs to the vault.
    """
    from mnemos.domain.portability.serializers import redact_restore_state

    out = {field: value for field, value in row.items() if field in _VAULT_KEPT_FIELDS}
    redact_restore_state(out)
    out["content"] = mif.VAULT_REDACTED_BODY
    if row.get("verbatim_content") is not None:
        out["verbatim_content"] = mif.VAULT_REDACTED_BODY
    if row.get("source_session") is not None:
        out["source_session"] = mif.VAULT_REDACTED_REF
    if row.get("category") in _VAULT_KEPT_CATEGORIES:
        out["category"] = row["category"]
    out["metadata"] = {VAULTED_METADATA_KEY: True}
    return out


def _redact_row(row: dict[str, Any]) -> dict[str, Any]:
    """Apply the export redaction policy to one memory or sidecar row.

    The field lists and the recursive redactor are the MPF serializer's, so a
    MIF bundle and an MPF envelope of the same rows redact the same things.
    """
    from mnemos.core.secret_detection import redact_derived_text, redact_transfer_field
    from mnemos.domain.portability.serializers import (
        REDACTABLE_SIDECAR_TEXT_FIELDS,
        REDACTABLE_TEXT_FIELDS,
        _redact_secret_strings,
        finite_confidence,
        redact_branch_name,
        redact_metadata,
        redact_restore_state,
    )

    out = dict(row)
    redact_restore_state(out)
    if isinstance(out.get("restore_state"), dict):
        out["restore_state"] = dict(out["restore_state"])
        redact_restore_state(out["restore_state"])
    original_content = row.get("content")
    if isinstance(out.get("branch"), str):
        out["branch"] = redact_branch_name(out["branch"], out.get("memory_id"))
    if isinstance(out.get("memory_tags"), list):
        out["memory_tags"] = _redact_tags(out["memory_tags"])
    if out.get(ARCHIVE_FIELD) is not None:
        out[ARCHIVE_FIELD] = redact_archive(out[ARCHIVE_FIELD])
    if "confidence" in out:
        out["confidence"] = finite_confidence(out["confidence"])
    for field in ("content", "verbatim_content"):
        if isinstance(out.get(field), str):
            out[field] = redact_transfer_field(row, field)
    if isinstance(out.get("compressed_content"), str):
        compressed = redact_derived_text(out["compressed_content"], row)
        out["compressed_content"] = "[REDACTED]" if compressed is None else compressed
    for field in (*REDACTABLE_TEXT_FIELDS, *REDACTABLE_SIDECAR_TEXT_FIELDS, "embedding_model"):
        if out.get(field) is not None:
            out[field] = _redact_secret_strings(out[field])
    for field in ("metadata", "metadata_json"):
        value = out.get(field)
        if value is None:
            continue
        parsed = _coerce_json_text(value, bounded=True)
        cleaned = redact_metadata(parsed, source=row)
        if isinstance(parsed, dict):
            mif.carry_content_digest(parsed, cleaned, original_content, out.get("content"))
        out[field] = json.dumps(cleaned) if cleaned is not None and isinstance(value, str) else cleaned
    return out


def _redact_tags(tags: Iterable[Any]) -> list[str]:
    from mnemos.core.secret_detection import redact_content

    return list(dict.fromkeys(redact_content(str(tag)) for tag in tags))


class BundleImportConflict(RuntimeError):
    """The destination could not preserve the verified bundle state. The import rolls back."""


def _assign_ownership(row: dict[str, Any], owner_id: str, *, kind: str, namespace: str) -> None:
    """Replace a bundle row's storage attributes with the caller's.

    Applied by row type, whatever keys the row happens to carry: every row
    gets the caller's owner; memory and version rows get the owner-only mode
    and no group; rows with a namespace column move to the caller's namespace.
    A vault row keeps its namespace: whether it is imported at all is decided
    separately, by the vault restore consent.
    """
    row["owner_id"] = owner_id
    if kind in {"memory", "version"}:
        row["permission_mode"] = 600
        if "group_id" in row:
            row["group_id"] = None
    if kind != "compression" and not _is_vault_namespace(row):
        row["namespace"] = namespace


def _validate_legacy_vault_bundle(
    manifest: dict[str, Any],
    memory_sidecar_rows: list[dict[str, Any]],
    *,
    redact_vault: bool,
    preserve_owner: bool,
) -> None:
    """Check a bundle written before the manifest carried vault flags.

    Such a bundle cannot state whether its vault rows are complete, so a
    restore of them is accepted only as an explicit trusted restore and only
    when every vault row in the memories sidecar still carries a real body.
    """
    if redact_vault is not False or not preserve_owner:
        raise ValueError("legacy_vault_bundle requires redact_vault=False and preserve_owner=True")
    if "vault_included" in manifest or "vault_redacted" in manifest:
        raise ValueError("legacy_vault_bundle applies only to a bundle whose manifest carries no vault flags")
    vault_rows = [row for row in memory_sidecar_rows if _is_vault_namespace(row)]
    if not vault_rows:
        raise ValueError("legacy_vault_bundle: the memories sidecar holds no vault rows to restore")
    for row in vault_rows:
        body = row.get("content")
        if not isinstance(body, str) or not body.strip() or body == mif.VAULT_REDACTED_BODY:
            raise ValueError(
                f"legacy_vault_bundle: vault row {row.get('id')!r} carries no complete body; "
                "the bundle is not a complete copy"
            )


def _chunks(items: Sequence[str], size: int) -> Iterable[tuple[str, ...]]:
    for idx in range(0, len(items), size):
        yield tuple(items[idx : idx + size])


def _safe_sidecar_batch_size(value: int) -> int:
    return max(1, min(int(value), DEFAULT_SIDECAR_BATCH_SIZE))


def _resolve_bundle_path(root: Path, manifest_path: str) -> Path:
    """Resolve a manifest-controlled path and ensure it stays under root.

    Paths are normalised lexically before containment is checked, so a benign
    component such as ``sub/../ok.md`` resolves to ``<root>/ok.md`` and is
    accepted; only a path whose normalised form leaves ``root`` (e.g.
    ``../secret.md``) is rejected. Symlinks are then resolved with
    ``os.path.realpath`` (``strict=False``) so a link inside the bundle that
    points outside it is detected by its resolved location and rejected — the
    target need not exist.
    """
    rel = Path(manifest_path)
    if rel.is_absolute():
        raise ValueError(f"bundle path must be relative: {manifest_path!r}")

    base = root.resolve(strict=False)
    try:
        resolved = Path(os.path.realpath((base / rel).as_posix(), strict=False))
        resolved.relative_to(base)
    except ValueError as exc:
        raise ValueError(f"bundle path escapes root: {manifest_path!r}") from exc
    return resolved


def _int_or_default(value: Any, field: str, default: int | None) -> int | None:
    """Normalize an integer-typed insert value, refusing a fractional value.

    ``None`` becomes ``default``; an integral ``Decimal``/``float`` becomes
    ``int``; anything else passes through ``normalize_integer_row_value``,
    which raises :class:`NonIntegralValueError` on a fractional number so a
    corrupt stored value is never silently rounded into an integer column.
    """
    if value is None:
        return default
    return normalize_integer_row_value(field, value)


def _parse_datetime(value: Any, *, field: str) -> Any:
    """Parse JSON ISO timestamp strings back to aware datetimes."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    if not isinstance(value, str):
        return value
    raw = value.strip()
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid ISO timestamp for {field}: {value!r}") from exc
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _parse_timestamp_fields(row: dict[str, Any]) -> dict[str, Any]:
    out = dict(row)
    for field in _TIMESTAMP_FIELDS:
        if field in out:
            out[field] = _parse_datetime(out[field], field=field)
    return out


def _json_metadata(value: Any) -> str:
    parsed = _coerce_json_text(value)
    if parsed is None:
        return "{}"
    if isinstance(parsed, str):
        return parsed
    return json.dumps(parsed, ensure_ascii=False)


def _coerce_merge_parents(value: Any) -> list[str]:
    parsed = _coerce_json_text(value)
    if parsed in (None, ""):
        return []
    if isinstance(parsed, (list, tuple)):
        return [str(item) for item in parsed if item]
    return [str(parsed)]


def _coerce_embedding(value: Any) -> list[float] | None:
    # array.array first: python-oracledb returns VECTOR columns as array.array
    # ('f'/'d') by default. Handle it before _coerce_json_text / the `in (None,"")`
    # membership test (which would do an elementwise/ambiguous compare on
    # array-likes) so Oracle->Oracle migrations don't silently drop embeddings.
    if isinstance(value, _array.array):
        return [float(item) for item in value]
    parsed = _coerce_json_text(value)
    if parsed is None or parsed == "":
        return None
    if isinstance(parsed, _array.array):
        return [float(item) for item in parsed]
    if isinstance(parsed, str):
        stripped = parsed.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            parsed = [part.strip() for part in stripped[1:-1].split(",") if part.strip()]
        else:
            return None
    if isinstance(parsed, (list, tuple)):
        seq: Any = parsed
    elif isinstance(parsed, (dict, bytes, bytearray)):
        return None
    elif hasattr(parsed, "__iter__"):
        # generic numeric sequence (e.g. numpy array, memoryview-of-floats)
        seq = list(parsed)
    else:
        return None
    try:
        return [float(item) for item in seq]
    except (TypeError, ValueError, OverflowError):
        return None


def _import_bundle_scopes(
    memories: list[dict[str, Any]],
    *,
    memory_rows_by_id: dict[str, dict[str, Any]],
) -> set[tuple[str, str | None]]:
    """Every ``(owner_id, namespace)`` an import will write memory rows to.

    Resolves each concept row the same way the insert loop does (the merged
    ``_merge_memory_import_row`` row, with the same ``"default"`` fallbacks),
    so the CF-09 fence probes exactly the scopes that are about to be written.
    """
    scopes: set[tuple[str, str | None]] = set()
    for concept_memory in memories:
        old_mid = concept_memory.get("id")
        base_row = memory_rows_by_id.get(str(old_mid)) if old_mid is not None else None
        memory = _merge_memory_import_row(concept_memory, base_row)
        scopes.add(
            (
                memory.get("owner_id") or "default",
                memory.get("namespace") or "default",
            )
        )
    return scopes


def _body_edited(concept_memory: dict[str, Any], base_row: dict[str, Any] | None) -> bool:
    """Whether the Markdown body no longer matches the exported row."""
    stored = (base_row or {}).get("content")
    if not isinstance(stored, str):
        return False
    return _file_text(stored) != _file_text(str(concept_memory.get("content") or ""))


def _file_text(text: str) -> str:
    """``text`` as it reads back from a concept file: a file keeps neither the
    kind of line break nor the whitespace around the body."""
    return text.replace("\r\n", "\n").replace("\r", "\n").strip()


def restored_tags(memory: dict[str, Any], row: dict[str, Any], tags: list[str] | None) -> list[str]:
    """Apply edits to the concept's tag list to the independently stored tags."""
    native = row.get("memory_tags") or []
    if not isinstance(native, list) or not all(isinstance(tag, str) for tag in native):
        raise ValueError("memory_tags must be a list of strings")
    if tags is None:
        return native
    projected = row.get("projected_tags")
    if projected is None:
        # Earlier bundles kept just the inputs to the projection.
        metadata = bundle_state.json_dict(row.get("metadata") or row.get("metadata_json"))
        extra = metadata.get("tags")
        projected = [str(row[key]) for key in ("category", "subcategory") if row.get(key)]
        projected.extend(native)
        if isinstance(extra, list):
            projected.extend(map(str, extra))
    elif not isinstance(projected, list) or not all(isinstance(tag, str) for tag in projected):
        raise ValueError("projected_tags must be a list of strings")
    before = set(projected)
    removed = before.difference(tags)
    added = [tag for tag in memory.get("memory_tags") or [] if tag not in before]
    return [tag for tag in native if tag not in removed] + added


def _merge_memory_import_row(
    concept_memory: dict[str, Any],
    base_row: dict[str, Any] | None,
    *,
    citations_projected: bool = True,
    restore_vault_citations: bool = False,
) -> dict[str, Any]:
    """Layer the full exported memory row onto concept-derived data.

    The concept remains authoritative for visible content and taxonomy; the
    sidecar restores backend-native fields that MIF cannot represent.
    ``citations_projected`` says the exporter wrote the row's citations to the
    concept file, so a file without any had them removed. The importers pass
    ``restore_vault_citations`` after checking consent and the concept's marker.
    """
    memory = dict(concept_memory)
    preserved = (concept_memory.get("metadata") or {}).get(mif.ENVELOPE_KEY)
    if base_row:
        base = _parse_timestamp_fields(base_row)
        for key in (
            "archive_state", "archived_at", "federation_source", "federation_remote_updated",
            "prov_kind", "morpheus_run_id", "source_memory_ids", "source_memories",
        ):
            if key in base:
                memory[key] = base[key]
        for key in _MEMORY_INSERT_KEYS | _MEMORY_POST_INSERT_UPDATE_KEYS:
            if key in _MEMORY_CONCEPT_AUTHORITY_KEYS:
                continue
            if key in base and (base[key] is not None or key == "verbatim_content"):
                memory[key] = base[key]
        if _body_edited(concept_memory, base_row):
            # Data derived from the old text no longer describes this memory.
            memory.pop("embedding", None)
            memory.pop("verbatim_content", None)
        elif isinstance(base.get("content"), str):
            # An unedited body is the exported text; the row has it exactly.
            memory["content"] = base["content"]
        if "embedding" in memory:
            # Check the original JSON types before any driver conversion.
            vector = memory["embedding"]
            try:
                if isinstance(vector, str):
                    vector = loads_strict(vector, label="embedding")
                memory["embedding"] = checked_vector(vector)
            except ImportLimitError:
                raise
            except (ValueError, OverflowError):
                memory["embedding"] = None
        if "metadata" in base and base["metadata"] is not None:
            memory["metadata"] = _coerce_json_text(base["metadata"])
        if "metadata_json" in base and "metadata" not in memory:
            memory["metadata"] = _coerce_json_text(base["metadata_json"])
        concept_type = concept_memory.get("metadata", {}).get("mif_type")
        if concept_type and concept_type != mif.category_to_mif_type(memory.get("category")):
            metadata = _coerce_json_text(memory.get("metadata_json") or memory.get("metadata"))
            if isinstance(metadata, dict) and "mif_type" not in metadata:
                memory["metadata"] = {**metadata, "mif_type": concept_type}
                memory.pop("metadata_json", None)
        # The concept file stays authoritative for preserved MIF fields.
        if preserved and (preserved.get("foreign") or preserved.get("fields")):
            metadata = _coerce_json_text(memory.get("metadata_json") or memory.get("metadata"))
            memory["metadata"] = {**(metadata if isinstance(metadata, dict) else {}), mif.ENVELOPE_KEY: preserved}
            memory.pop("metadata_json", None)
        if restore_vault_citations or not (is_vault_designated(concept_memory) or is_vault_designated(base_row)):
            _apply_concept_citations(memory, concept_memory, projected=citations_projected)
    return _parse_timestamp_fields(memory)


def _apply_concept_citations(memory: dict[str, Any], concept_memory: dict[str, Any], *, projected: bool = True) -> None:
    """Keep the concept file authoritative for a memory's citations.

    ``memory`` carries the sidecar row's metadata at this point. The valid
    citations stored there were written to the concept file on export, so
    the list the concept states now replaces them: the same list when the
    file was not edited, the edited one otherwise, none when the file
    states none. A file whose exporter did not write citations (``projected``
    false: an older bundle, or a row kept only in the sidecar) says nothing
    about them, so the stored list stays. Stored entries that are not valid citations were never
    part of the concept and stay as they are.
    """
    from mnemos.domain.memory_citations import (
        CITATIONS_MAX_ITEMS,
        CITATIONS_METADATA_KEY,
        CitationValidationError,
        extract_citations,
        validate_citation,
    )

    def _invalid(item: Any) -> bool:
        try:
            validate_citation(item)
        except CitationValidationError:
            return True
        return False

    concept_metadata = concept_memory.get("metadata") or {}
    stated = concept_metadata.get(CITATIONS_METADATA_KEY)
    preserved = concept_metadata.get(mif.ENVELOPE_KEY)
    fields = preserved.get("fields") if isinstance(preserved, dict) else None
    extended = isinstance(fields, dict) and bool(fields.get(CITATIONS_METADATA_KEY))
    metadata = _coerce_json_text(memory.get("metadata_json") or memory.get("metadata"))
    metadata = dict(metadata) if isinstance(metadata, dict) else {}
    # An extended list may have been the only preserved field in the
    # sidecar. A removal then leaves no new envelope to replace the old one.
    prior = metadata.get(mif.ENVELOPE_KEY)
    prior_fields = prior.get("fields") if isinstance(prior, dict) else None
    if (
        (projected or stated)
        and not extended
        and isinstance(prior_fields, dict)
        and CITATIONS_METADATA_KEY in prior_fields
    ):
        remaining = {key: value for key, value in prior_fields.items() if key != CITATIONS_METADATA_KEY}
        metadata[mif.ENVELOPE_KEY] = {**prior, "fields": remaining}
        memory["metadata"] = metadata
        memory.pop("metadata_json", None)
    exported = extract_citations(metadata)
    if stated == exported or (not stated and (not exported or not (projected or extended))):
        return
    stored = metadata.get(CITATIONS_METADATA_KEY)
    kept = [
        item
        for index, item in enumerate(stored if isinstance(stored, list) else ())
        # Past this bound the export read nothing, so the file cannot have
        # changed it.
        if index >= CITATIONS_MAX_ITEMS or _invalid(item)
    ]
    merged = [*(stated or []), *kept]
    if merged:
        metadata[CITATIONS_METADATA_KEY] = merged
    else:
        metadata.pop(CITATIONS_METADATA_KEY, None)
    memory["metadata"] = metadata
    memory.pop("metadata_json", None)


def _stated_vector_identity(base_row: dict[str, Any] | None) -> VectorIdentity | None:
    """The model a bundle row names for its vector, or ``None``."""
    stated = (base_row or {}).get(EMBEDDING_IDENTITY_KEY)
    if not isinstance(stated, dict) or not isinstance(stated.get("model"), str):
        return None
    version = stated.get("model_version")
    if version is not None and not isinstance(version, str):
        return None
    return VectorIdentity(model=stated["model"], model_version=version)


async def _restore_embedding_identity(
    backend: Any, tx: Any, memory_id: str, vector: Any, base_row: dict[str, Any] | None
) -> None:
    """Record the model the bundle names for a vector this import restored.

    Only when the sidecar row carries the vector and names its model. The
    record is tied to the vector as written here. A vector dropped because
    the body was edited, or a bundle that names no model, records nothing.
    """
    stated = (base_row or {}).get(EMBEDDING_IDENTITY_KEY)
    if not vector or not isinstance(stated, dict) or not isinstance(stated.get("model"), str):
        return
    identity = _stated_vector_identity(base_row)
    if identity is None:
        return
    await record_vector_model(backend.memories, tx, memory_id, vector, identity, attribution=ATTRIBUTION_STATED)


@dataclass(frozen=True)
class _ImportSpaces:
    """Exact recorded spaces and the configured constraint on incoming vectors."""

    recorded: tuple[str, ...] = ()
    pin: str | None = None
    endpoint: str | None = None
    local: str | None = None
    awaits_metadata: bool = False


async def _accepted_spaces(backend: Any) -> _ImportSpaces:
    """Read the store before the import transaction. A pin also applies to a claimed store."""
    recorded = await store_spaces(backend) if hasattr(backend.memories, "_VECTOR_FROM") else ()
    pinned = vector_space(embed_space_model_env())
    if embed_uses_http():
        return _ImportSpaces(recorded, pinned, endpoint=vector_space(embed_producer_model_env()))
    local = embed_producer_model_env()
    if local and embed_gguf_configured():
        return _ImportSpaces(recorded, pinned, local=local, awaits_metadata=True)
    return _ImportSpaces(recorded, pinned, local=vector_space(local))


def _vector_fits(vector: Any, base_row: dict[str, Any] | None, width: int | None, spaces: _ImportSpaces) -> bool:
    """Whether a bundle's vector can be stored beside this store's own.

    Decided before the row is written: a vector that is not one of finite
    numbers, of another width, or of a model outside ``spaces``, is left out.
    Backfill requires usable text. The importer checks that separately.
    """
    try:
        numbers = checked_vector(vector)
    except (ValueError, OverflowError):
        return False
    if width and len(numbers) != width:
        return False
    identity = _stated_vector_identity(base_row)
    if identity is None or identity_record(numbers, identity) is None:
        return False
    space = vector_space(identity.model, identity.model_version)
    if space is None or (spaces.recorded and space not in spaces.recorded):
        return False
    if spaces.pin and not space_satisfies(space, spaces.pin):
        return False
    # An endpoint may have answered while the importer prepared the rows.
    from mnemos.runtime.embedder import producer_identity, producer_unresolved

    if producer_unresolved():
        return False
    producer = producer_identity()
    if producer is not None:
        return space == vector_space(producer.model, producer.model_version)
    if spaces.endpoint:
        if spaces.recorded:
            return producer_can_serve(spaces.endpoint, space)
        return not endpoint_needs_answer(spaces.pin or spaces.endpoint) and space == spaces.endpoint
    if spaces.awaits_metadata:
        return bool(spaces.recorded) and local_producer_can_serve(spaces.local, space, gguf=True)
    if spaces.local is None:
        return bool(spaces.recorded)
    return space == spaces.local and known_width(spaces.local) in (None, len(numbers))


async def _target_vector_width(backend: Any, tx: Any) -> int | None:
    """The width the store's vector column (or its configuration) requires."""
    read = getattr(backend.memories, "embedding_column_dim", None)
    width = await read(tx) if read is not None else None
    if width is None:
        width = getattr(backend.memories, "_expected_embedding_dim", None)
    return width if type(width) is int and width > 0 else None


def _memory_metadata_json(memory: dict[str, Any]) -> str:
    if "metadata_json" in memory and memory["metadata_json"] is not None:
        return _json_metadata(memory["metadata_json"])
    return _json_metadata(memory.get("metadata"))


def _read_manifest(src: Path) -> dict[str, Any] | None:
    """The bundle's manifest, or ``None`` for a plain directory of concepts."""
    path = _resolve_bundle_path(src, MANIFEST_NAME)
    if not path.is_file():
        return None
    manifest = read_json(path, limit=import_limits().file_bytes, label=MANIFEST_NAME)
    if not isinstance(manifest, dict):
        raise ValueError("manifest must be a JSON object")
    return manifest


def _read_jsonl(
    path: Path,
    *,
    root: Path,
    required: bool = False,
    expected_count: int | None = None,
    label: str = "sidecar",
) -> list[dict[str, Any]]:
    """Read a JSONL file. Declared sidecars are required and count-checked."""
    resolved_root = root.resolve(strict=False)
    # Anchor relative paths to the bundle root (not the process CWD) so a
    # relative sidecar path resolves inside the bundle regardless of where the
    # importer runs.
    candidate = path if path.is_absolute() else (resolved_root / path)
    try:
        resolved_path = candidate.resolve(strict=False)
        relative_path = resolved_path.relative_to(resolved_root)
    except ValueError:
        raise ValueError(f"{label} path is outside the bundle root: {path}")
    path = _resolve_bundle_path(resolved_root, relative_path.as_posix())
    if not path.is_file():
        if required:
            raise ValueError(f"manifest declares {label} at {path}, but the file is missing")
        return []
    bounds = import_limits()
    check_file_size(path, bounds.total_bytes, label)
    out: list[dict[str, Any]] = []
    for row_no, line in enumerate(bounded_lines(path, bounds.record_bytes, label), start=1):
        if row_no > bounds.sidecar_rows:
            raise ImportLimitError(f"{label} holds more than {bounds.sidecar_rows} rows")
        row = loads_strict(line, label=f"{label} row {row_no}", depth=bounds.depth)
        if not isinstance(row, dict):
            raise ValueError(f"{label} row {row_no} is not a JSON object")
        out.append(row)
    if expected_count is not None and len(out) != expected_count:
        raise ValueError(f"manifest declares {expected_count} {label} rows, but {path} yielded {len(out)}")
    return out


def _sidecar_rows(
    src: Path,
    sidecars: dict[str, Any],
    name: str,
    filename: str,
) -> list[dict[str, Any]]:
    if name not in sidecars:
        return []
    spec = sidecars[name]
    path = _sidecar_path(src, name, spec, filename)
    # Even a capped export declares the number actually written.
    expected = spec.get("count")
    if type(expected) is not int or expected < 0:
        raise ValueError(f"manifest sidecar {name} requires a nonnegative row count")
    rows = _read_jsonl(path, root=src, required=True, expected_count=expected, label=name)
    if name in ("memories", "memory_versions", "kg_triples", "compression", "tombstones"):
        for row in rows:
            decode_row_metadata(row)
    if name in ("memories", "memory_versions", "kg_triples"):
        seen: set[str] = set()
        for number, row in enumerate(rows, start=1):
            if row.get("id") is None:
                continue
            if str(row["id"]) in seen:
                raise ValueError(f"{name} row {number} repeats the id {str(row['id'])[:80]!r}")
            seen.add(str(row["id"]))
    return rows


def _declared_sidecars(manifest: dict[str, Any]) -> dict[str, Any]:
    if manifest.get("sidecars_included") is not True:
        if manifest.get("sidecars"):
            raise ValueError("the manifest lists sidecars but does not state that they are included")
        return {}
    sidecars = manifest.get("sidecars", {}) or {}
    if not isinstance(sidecars, dict):
        raise ValueError("manifest sidecars block must be a JSON object")
    return sidecars


async def _fetch_and_write_sidecar_batch(
    backend: Any,
    fh: Any,
    batch: tuple[str, ...],
    first: bool,
    remaining: int,
    fetch_batch: Callable[[Any, tuple[str, ...], bool, int], Any],
    include_vault: bool,
    redact: bool = False,
    transform: Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]] | None = None,
) -> tuple[int, bool]:
    """Fetch one memory-id batch and append its rows to ``fh``.

    Returns ``(rows_written, truncated)``. Honors the caller's remaining
    budget via the repos' ``hard_limit + 1`` sentinel convention, and
    restores the historical exact-limit edge: when the budget is already
    exhausted (``remaining <= 0``) this reports ``truncated=True`` without
    issuing a zero-budget fetch.
    """
    produced = 0
    if remaining <= 0:
        return produced, True
    async with backend.transactional() as tx:
        rows = await fetch_batch(tx, batch, first, remaining)
    if len(rows) > remaining:
        rows = rows[:remaining]
        truncated_tail = True
    else:
        truncated_tail = False
    requested = set(batch)
    for row in rows:
        plain = _plain_row(row)
        if not include_vault and _is_vault_namespace(plain):
            continue
        parent = plain.get("memory_id")
        if parent is not None and str(parent) not in requested:
            # Only rows of the memories this batch names travel with it.
            continue
        if produced >= remaining:
            return produced, True
        original = plain
        if redact:
            plain = _redact_row(plain)
        if transform is not None:
            plain = transform(plain, original)
        fh.write(json.dumps(plain, ensure_ascii=False))
        fh.write("\n")
        produced += 1
    return produced, truncated_tail


def _finite_metrics(transform: Callable[..., dict[str, Any]] | None) -> Callable[..., dict[str, Any]]:
    """``transform``, with compression scores that are not finite numbers left empty."""
    from mnemos.domain.portability.serializers import finite_confidence

    def apply(row: dict[str, Any], original: dict[str, Any]) -> dict[str, Any]:
        row = dict(row)
        for name in ("compression_ratio", "quality_score", "composite_score"):
            if row.get(name) is not None:
                row[name] = finite_confidence(row[name])
        return transform(row, original) if transform else row

    return apply


async def _write_batched_sidecar(
    backend: Any,
    path: Path,
    *,
    memory_ids: Sequence[str] | Path,
    batch_size: int,
    include_empty_batch: bool,
    fetch_batch: Callable[[Any, tuple[str, ...], bool, int], Any],
    include_vault: bool = False,
    on_progress: Callable[[int], Any] | None = None,
    redact: bool = False,
    transform: Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]] | None = None,
) -> tuple[int, bool]:
    """Fetch sidecar rows in bounded memory-id chunks and stream JSONL.

    ``include_vault`` defaults to ``False``, which drops vault-namespace rows
    exactly as this function always has. A caller taking a complete backup
    passes ``True`` to keep them. Vault rows are carried or dropped whole.
    ``redact`` applies the export redaction policy to the rows that are kept.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    truncated = False
    size = _safe_sidecar_batch_size(batch_size)
    try:
        with _private_export_open(path, encoding="utf-8") as fh:
            if isinstance(memory_ids, Path):
                # Disk-spooled ID index: read back in ``size`` chunks so the
                # full id list never materialises in memory. Batched fetches
                # already yield ``await`` points for the event loop, but a
                # stall between them is silent; ``await asyncio.sleep(0)``
                # after each chunk guarantees the loop still runs callbacks
                # (an operator heartbeat) on an otherwise synchronous-looking
                # file write.
                first = True
                batch: list[str] = []
                with memory_ids.open("r", encoding="utf-8") as index:
                    for line in index:
                        # One JSON string per line: an id is any text.
                        batch.append(json.loads(line))
                        if len(batch) >= size:
                            produced, done = await _fetch_and_write_sidecar_batch(
                                backend,
                                fh,
                                tuple(batch),
                                first,
                                SIDECAR_HARD_LIMIT - count,
                                fetch_batch,
                                include_vault,
                                redact,
                                transform,
                            )
                            count += produced
                            if done:
                                truncated = True
                                return count, truncated
                            first = False
                            batch = []
                            if on_progress is not None:
                                maybe = on_progress(count)
                                if asyncio.iscoroutine(maybe):
                                    await maybe
                            await asyncio.sleep(0)
                    if batch or (first and include_empty_batch):
                        _batch = tuple(batch)
                        if _batch or first:
                            produced, done = await _fetch_and_write_sidecar_batch(
                                backend,
                                fh,
                                _batch,
                                first,
                                SIDECAR_HARD_LIMIT - count,
                                fetch_batch,
                                include_vault,
                                redact,
                                transform,
                            )
                            count += produced
                            if done:
                                truncated = True
                            if on_progress is not None:
                                maybe = on_progress(count)
                                if asyncio.iscoroutine(maybe):
                                    await maybe
                            await asyncio.sleep(0)
            else:
                batches = _chunks(memory_ids, size)
                if not memory_ids and include_empty_batch:
                    batches = ((),)
                for index, id_batch in enumerate(batches):
                    if count >= SIDECAR_HARD_LIMIT:
                        truncated = True
                        break
                    produced, done = await _fetch_and_write_sidecar_batch(
                        backend,
                        fh,
                        id_batch,
                        index == 0,
                        SIDECAR_HARD_LIMIT - count,
                        fetch_batch,
                        include_vault,
                        redact,
                        transform,
                    )
                    count += produced
                    if done:
                        truncated = True
                        break
                    if on_progress is not None:
                        maybe = on_progress(count)
                        if asyncio.iscoroutine(maybe):
                            await maybe
                    await asyncio.sleep(0)
    except (asyncio.CancelledError, GeneratorExit):
        # A cancelled export must not leave a half-written sidecar that a
        # later import would mistake for complete.
        path.unlink(missing_ok=True)
        raise
    return count, truncated


_CANONICAL_CONCEPT = "mnemos:canonicalConcept"


class _BundleWriter:
    """Writes concept files and collects what the conformance statement needs.

    Ids and paths are claimed in a private on-disk SQLite database so two
    memories never overwrite each other's file. The plan itself (one short
    entry per memory) is kept in memory: every relationship needs its target's
    final name before the first concept is written.
    """

    def __init__(self, out: Path, mode: str) -> None:
        self.out = out
        self.mode = mode
        self.planned: dict[str, tuple[str, str]] = {}
        self.native_names: dict[str, str] = {}
        self.generated_names: dict[str, str] = {}
        self.copies = CopyIndex()
        self._deferred: list[tuple[str, str, str, str | None]] = []
        self.supersedes: dict[str, list[str]] = {}
        self._created: dict[str, datetime | None] = {}
        self.custom_types: set[str] = set()
        self.mirrors_complete = True
        self._claims = sqlite3.connect("")
        self._claims.execute("CREATE TABLE claims (key TEXT PRIMARY KEY)")

    def close(self) -> None:
        self._claims.close()

    def _claim(self, key: str) -> bool:
        # Case-folded, as the container unpacker compares paths.
        cursor = self._claims.execute("INSERT OR IGNORE INTO claims VALUES (?)", (key.casefold(),))
        return cursor.rowcount == 1

    def plan(self, memory_id: str, concept_id: str, ctype: str, preferred: str | None) -> tuple[str, str]:
        """Settle the ``@id`` and path a memory will be written under."""
        attempt = 0
        while (
            self.native_names.get(concept_id, memory_id) != memory_id
            or self.generated_names.get(concept_id, memory_id) != memory_id
            or not self._claim(concept_id)
        ):
            attempt += 1
            canonical = mif.concept_urn(memory_id)
            if self.mode == mif.SHAREABLE and attempt == 1 and concept_id != canonical:
                concept_id = canonical
            else:
                concept_id = mif.concept_urn(f"{memory_id}#{attempt}")
        default = f"{ctype}/{_concept_uuid({'@id': concept_id})}.md"
        rel = preferred
        if rel is not None:
            try:
                safe = _resolve_bundle_path(self.out, rel) == self.out.resolve() / rel
            except (ValueError, OSError):
                safe = False
            if not safe or f"/{rel}" in self.native_names or not self._claim(rel):
                rel = None
        if rel is None:
            rel, attempt = default, 0
            while f"/{rel}" in self.native_names or not self._claim(rel):
                attempt += 1
                rel = f"{default.removesuffix('.md')}-{attempt}.md"
        self.planned[memory_id] = (concept_id, rel)
        return concept_id, rel

    def reserve(self, memory_id: str) -> None:
        """Reserve native and generated references, including sidecar-only rows."""
        if not self._claim(f"memory-id:{memory_id.encode('utf-8', 'surrogatepass').hex()}"):
            raise ValueError(f"two records have the memory id {memory_id!r}")
        if self.mode == mif.FULL:
            self.native_names[memory_id] = memory_id
        self.generated_names[mif.concept_urn(memory_id)] = memory_id

    def add(self, memory: dict[str, Any]) -> None:
        """First pass: plan one memory and remember what it replaced."""
        memory_id = str(memory["id"])
        self.reserve(memory_id)
        ctype = mif.resolve_mif_type(memory)
        preferred = mif.preferred_path(memory, ctype)
        foreign_id = mif.foreign_concept_id(memory.get("metadata"))
        concept_id = foreign_id or mif.concept_urn(memory_id)
        self._deferred.append((memory_id, concept_id, ctype, preferred))
        if self.mode == mif.SHAREABLE:
            self.copies.add(memory_id, str(memory.get("owner_id") or "default"), concept_id, str(memory.get("content")))
        successor = mif.successor_id(memory)
        record = bundle_state.json_dict(memory.get("metadata")).get("supersession")
        if successor and isinstance(record, dict) and record.get("by") == successor:
            if not mif.supersession_from_link(memory):
                self.supersedes.setdefault(successor, []).append(memory_id)
                self._created[memory_id] = mif.concept_created(memory)

    def predecessors(self, memory: dict[str, Any]) -> list[str]:
        """The memories ``memory`` replaced that its concept names as ``supersedes``.

        MIF reads ``supersedes`` as built on an earlier concept. A memory
        replaced by one created before it is named from its own side only
        (``superseded-by``), which import reads the same way.
        """
        replaced = self.supersedes.get(str(memory["id"])) or []
        if not replaced:
            return replaced
        created = mif.concept_created(memory)
        return [
            item
            for item in replaced
            if created is None or self._created.get(item) is None or self._created[item] <= created
        ]

    def settle(self) -> None:
        """Give native names and paths priority over retained names."""
        deferred, self._deferred = self._deferred, []
        deferred.sort(key=lambda spec: spec[3] is not None or spec[1] != mif.concept_urn(spec[0]))
        for memory_id, concept_id, ctype, preferred in deferred:
            self.plan(memory_id, concept_id, ctype, preferred)
        for mid, (urn, rel) in self.planned.items():
            _reserve_reference(self.native_names, urn, mid)
            _reserve_reference(self.native_names, f"/{rel}", mid)

    def ref(self, memory_id: str) -> str | None:
        """Relationship target for a memory, or ``None`` when it may not be named."""
        planned = self.planned.get(memory_id)
        if planned is not None:
            return f"/{planned[1]}"
        return mif.concept_urn(memory_id) if self.mode == mif.FULL else None

    def write(self, memory: dict[str, Any], concept: dict[str, Any]) -> str:
        """Write ``concept`` under its planned name and return the path."""
        concept_id, rel = self.planned[str(memory["id"])]
        concept["@id"] = concept_id
        if self.mode == mif.SHAREABLE:
            concept.setdefault("properties", {})[_CANONICAL_CONCEPT] = mif.concept_urn(str(memory["id"]))
        path = self.out / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        text = mif.concept_to_markdown(concept)
        if len(text.encode("utf-8")) > import_limits().record_bytes:
            raise ImportLimitError(f"MIF concept {rel} exceeds the record size limit")
        mif._split_frontmatter(text)
        _private_export_text(path, text, encoding="utf-8", newline="")
        self.mirrors_complete = self.mirrors_complete and mif.relationships_mirrored(concept)
        for relationship in concept.get("relationships") or []:
            if isinstance(relationship, dict) and ":" in str(relationship.get("type") or ""):
                self.custom_types.add(str(relationship["type"]))
        return rel

    def write_config(self) -> None:
        """Write the conformance statement (MIF specification 13.4).

        With a config file present the official validator requires every custom
        relationship type to be declared. A type whose token the declaration
        schema cannot express means no statement is written.
        """
        config: dict[str, Any] = {
            "mif_version": MIF_VERSION,
            "conformance_level": CONFORMANCE_LEVEL,
            # Every key MNEMOS adds under ``extensions`` and ``properties``
            # carries this prefix.
            "extensions": ["mnemos"],
        }
        declared = []
        path = self.out / CONFIG_PATH
        if not self.mirrors_complete:
            logger.warning("MIF: relationship mirrors are incomplete, so %s was omitted", CONFIG_PATH)
            path.unlink(missing_ok=True)
            return
        for token in sorted(self.custom_types):
            match = re.fullmatch(r"([a-z][a-z0-9]*):([a-z][a-z0-9]*(?:-[a-z][a-z0-9]*)*)", token)
            if match is None:
                logger.warning("MIF: relationship type %r cannot be declared; %s not written", token, CONFIG_PATH)
                path.unlink(missing_ok=True)
                return
            name = "".join(part.capitalize() for part in match.group(2).split("-"))
            declared.append({"name": name, "namespace": match.group(1)})
        if declared:
            config["relationship_types"] = declared
        path.parent.mkdir(parents=True, exist_ok=True)
        _private_export_text(path, yaml.safe_dump(config, sort_keys=False), encoding="utf-8")


def export_bundle(
    memories: Iterable[dict[str, Any]],
    out_dir: str | Path,
    *,
    redact_vault: bool = True,
    validate: bool = True,
    stream_manifest: bool = False,
    mode: str = mif.SHAREABLE,
    strict: bool = False,
    include_secrets: bool | None = None,
) -> dict[str, Any]:
    """Write `memories` as a MIF bundle under `out_dir`. Returns the manifest.

    Each memory becomes ``<out_dir>/<conceptType>/<uuid>.md``. With
    ``validate`` (default on) every concept is checked against the published
    MIF JSON Schema; one that fails is left out and counted under
    ``skipped_invalid`` (``strict=True`` raises instead). Memories with an
    empty body cannot be MIF concepts: they are skipped and counted under
    ``skipped_empty``.

    ``mode="shareable"`` (default) omits vault memories, ownership, access and
    internal provenance. ``mode="full"`` keeps them; vault bodies are then
    redacted unless ``redact_vault=False``.

    The export redaction policy is applied to every memory unless
    ``include_secrets`` is true; it defaults to true only for ``mode="full"``
    and is never honored in ``shareable`` mode. When the output holds vault
    memories the manifest records ``vault_included`` and ``vault_redacted``,
    as the backend exporter does.
    """
    out = Path(out_dir)
    _create_output(out)
    entries: list[dict[str, Any]] = []
    count = 0
    saw_vault = False
    vault_omitted = 0
    skipped = 0
    invalid = 0
    archives_missing = 0
    unbacked = 0
    _check_mode(mode)
    if include_secrets is None:
        include_secrets = mode == mif.FULL
    # Disk-spooled index is opt-in; default return shape remains unchanged.
    with (
        tempfile.TemporaryFile(mode="w+t", encoding="utf-8", dir=out) as index,
        closing(_BundleWriter(out, mode)) as writer,
    ):
        pending = []
        for memory in memories:
            memory = concept_export_row(memory)
            if _is_vault_namespace(memory):
                if mode == mif.SHAREABLE:
                    vault_omitted += 1
                    continue
                saw_vault = True
                if redact_vault:
                    # Before anything is planned or linked, so the row's
                    # lineage and preserved fields are gone as well.
                    memory = _redact_vault_row(dict(memory))
            if mode == mif.SHAREABLE or not include_secrets:
                memory = _redact_row(memory if isinstance(memory, dict) else dict(memory))
            unbacked += is_unbacked_archive(memory)
            flat = concept_only_row(memory)
            if flat is None:
                archives_missing += 1
                continue
            memory = flat
            if not mif.has_body(memory, redact_vault=redact_vault):
                skipped += 1
                continue
            writer.add(memory)
            pending.append(memory)
        writer.settle()
        for memory in pending:
            context = {
                "refs": writer.ref,
                "supersedes": writer.predecessors(memory),
                "tags": memory.get("memory_tags"),
            }
            concept = mif.export_concept(memory, redact_vault=redact_vault, context=context, mode=mode)
            if validate:
                errors = mif.validate_concept(concept)
                if errors:
                    if strict:
                        raise ValueError(
                            f"memory {memory.get('id')!r} produced a non-conformant MIF concept: " + "; ".join(errors)
                        )
                    logger.warning("MIF: memory %r left out: %s", memory.get("id"), "; ".join(errors))
                    invalid += 1
                    continue
            ctype = concept["conceptType"]
            rel = writer.write(memory, concept)
            entry = {
                "@id": concept["@id"],
                "conceptType": ctype,
                "path": rel,
                "mnemos_id": (concept.get("properties") or {}).get("mnemos:id"),
            }
            count += 1
            if stream_manifest:
                index.write(json.dumps(entry, ensure_ascii=False) + "\n")
            else:
                entries.append(entry)
        manifest = {
            "mif_version": MIF_VERSION,
            "schema": MIF_SCHEMA_ID,
            "context": mif.MIF_CONTEXT_URI,
            "generator": "mnemos-core",
            "mode": mode,
            "count": count,
        }
        if saw_vault:
            manifest["vault_included"] = True
            manifest["vault_redacted"] = bool(redact_vault)
        if skipped:
            manifest["skipped_empty"] = skipped
        if invalid:
            manifest["skipped_invalid"] = invalid
        if archives_missing:
            manifest["archives_missing"] = archives_missing
        if unbacked:
            manifest["archives_without_entry"] = unbacked
        if validate:
            writer.write_config()
        if stream_manifest:
            # Keep the on-disk schema identical without constructing concepts[].
            index.seek(0)
            with _private_export_open(out / MANIFEST_NAME, encoding="utf-8") as target:
                target.write(json.dumps(manifest, ensure_ascii=False)[:-1] + ',"concepts":[')
                separator = ""
                for entry in index:
                    target.write(separator + entry.rstrip("\n"))
                    separator = ","
                target.write("]}\n")
        else:
            manifest["concepts"] = entries
            _private_export_text(
                out / MANIFEST_NAME, json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
            )
    if vault_omitted:
        # Reported to the caller only; never written into a shareable bundle.
        manifest["vault_memories_omitted"] = vault_omitted
    return manifest


def _check_mode(mode: str) -> None:
    if mode not in (mif.SHAREABLE, mif.FULL):
        raise ValueError(f"unknown export mode: {mode!r}")


def import_bundle(in_dir: str | Path) -> list[dict[str, Any]]:
    """Read a MIF bundle (or any directory of MIF ``.md`` concept files) back
    into MNEMOS memory rows. Prefers the manifest's concept list for ordering
    and completeness; falls back to a recursive ``*.md`` walk when no manifest
    is present (so a hand-authored MIF directory imports too).

    Every concept is validated against the MIF schema first; any invalid file
    rejects the whole import (``ValueError`` naming every such file)."""
    loaded = _load_bundle(in_dir)
    if loaded.extended_vault_citations:
        raise mif.VaultCitationError()
    return [entry[0] for entry in loaded]


def _is_container(path: str | Path) -> bool:
    return str(path).endswith(".corpus.json") and Path(path).is_file()


def _sidecar_path(src: Path, name: str, spec: Any, filename: str | None = None) -> Path:
    if not isinstance(spec, dict):
        raise ValueError(f"manifest sidecar {name} must be an object")
    rel = spec.get("path") or f"{SIDECAR_DIR}/{filename or SIDECAR_FILES[name]}"
    return _resolve_bundle_path(src, str(rel))


def _check_bundle_bytes(src: Path, manifest: dict[str, Any] | None, concept_paths: Iterable[Path]) -> int:
    """Charge each input once per use, including implicit sidecar paths."""
    paths = list(concept_paths)
    if manifest is not None:
        paths.append(_resolve_bundle_path(src, MANIFEST_NAME))
        for name, spec in _declared_sidecars(manifest).items():
            if name in SIDECAR_FILES or (isinstance(spec, dict) and spec.get("path")):
                paths.append(_sidecar_path(src, name, spec))
    limit = import_limits().total_bytes
    total = 0
    for path in paths:
        if path.is_file():
            total += path.stat().st_size
            if total > limit:
                raise ImportLimitError(f"bundle is larger than {limit} bytes")
    return total


def _charge_concept(total: int, physical: int, concept: dict[str, Any], limit: int) -> int:
    """Charge the larger of the concept file and its expanded representation."""
    expanded = len(json.dumps(concept, ensure_ascii=False, default=str).encode("utf-8", "surrogatepass"))
    total += max(0, expanded - physical)
    if total > limit:
        raise ImportLimitError(f"bundle expands to more than {limit} bytes")
    return total


#: The links a platform ships itself, with where each one leads.
_PLATFORM_ALIASES = {"/tmp": "/private/tmp", "/var": "/private/var", "/etc": "/private/etc"}


def _require_unlinked_ancestors(out: Path) -> None:
    """Refuse an output path that a link above it would redirect."""
    if ".." in out.parts:
        raise ValueError("output path contains a parent component")
    for parent in Path(os.path.abspath(out)).parents:
        if parent.is_symlink() and not (
            sys.platform == "darwin" and os.path.realpath(parent) == _PLATFORM_ALIASES.get(str(parent))
        ):
            raise ValueError(f"output path goes through a link ({parent}); give the resolved path")


def _require_fresh_output(out: Path) -> None:
    """Refuse a directory that holds anything, so nothing older joins the bundle.

    That covers a finished bundle, one whose export was interrupted, and any
    other file: a reader of the result could not tell it from bundle content.
    """
    if out.is_symlink():
        raise ValueError(f"output directory is a link: {out}")
    _require_unlinked_ancestors(out)
    if not out.exists():
        return
    if not out.is_dir():
        raise ValueError(f"output is not a directory: {out}")
    if (out / MANIFEST_NAME).exists():
        raise ValueError(f"output directory already holds a MIF bundle: {out}")
    if (out / _INCOMPLETE_EXPORT).exists():
        raise ValueError(f"output directory holds an interrupted MIF export: {out}")
    if any(out.iterdir()):
        raise ValueError(f"output directory is not empty: {out}")


def _create_output(out: Path) -> None:
    """Make ``out`` a fresh directory; one created here is private to its owner."""
    _require_fresh_output(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.mkdir(mode=0o700, exist_ok=True)


@contextmanager
def open_bundle(source: str | Path) -> Iterator[Path]:
    """The bundle directory of ``source``; a container is expanded once for it."""
    if not _is_container(source):
        yield Path(source)
        return
    from mnemos.portability.container import unpack_container

    with tempfile.TemporaryDirectory(prefix="mif-container-") as tmp:
        unpack_container(source, tmp)
        yield Path(tmp)


def read_bundle(
    src: Path,
) -> tuple[_LoadedConcepts, list[dict[str, Any]], dict[str, Any]]:
    """``(concepts, memory rows, manifest)`` of a bundle directory, as written."""
    loaded = _load_bundle(src)
    manifest = _read_manifest(src) or {}
    return loaded, _sidecar_rows(src, _declared_sidecars(manifest), "memories", MEMORIES_SIDECAR), manifest


def bundle_deletion_records(src: Path) -> list[dict[str, Any]]:
    """The deletion records a bundle directory carries, as written."""
    return _sidecar_rows(src, _declared_sidecars(_read_manifest(src) or {}), "tombstones", TOMBSTONES_SIDECAR)


def _public_deletion_names(record: dict[str, Any]) -> set[str]:
    """The concept names stated by one deletion."""
    related = record.get("mnemos:concepts", [])
    if not isinstance(related, list) or not all(isinstance(urn, str) and urn for urn in related):
        raise ValueError("a deletion's mnemos:concepts must be a list of concept names")
    names = set(related)
    if record.get("concept"):
        names.add(str(record["concept"]))
    return names


def _deletion_names(record: dict[str, Any]) -> set[str]:
    """Every native or public identity stated by one deletion."""
    names = _public_deletion_names(record)
    if record.get("mnemos:id"):
        mid = str(record["mnemos:id"])
        names.update((mid, mif.concept_urn(mid)))
    return names


def vault_designations(
    loaded: Iterable[tuple[dict[str, Any], str, str, list[Any]]], memory_rows: Iterable[dict[str, Any]]
) -> tuple[set[str], set[str]]:
    """``(row ids, concept ids)`` a bundle designates as vault data.

    Read from the files as they are, before ownership is assigned and before
    any row is classified. Either half of the bundle can state a designation,
    and the other half follows it. Every importer of a bundle asks here.

    A concept follows its row by the id it states, and also by its own id: the
    concept made from a memory carries the URN of that memory's id whether or
    not the file still states the memory.
    """
    row_ids = {str(row["id"]) for row in memory_rows if row.get("id") is not None and _is_vault_namespace(row)}
    row_urns = {mif.concept_urn(row_id) for row_id in row_ids}
    concepts: set[str] = set()
    for memory, concept_id, _rel, _claims in loaded:
        row_id = str(memory["id"]) if memory.get("id") is not None else None
        if _is_vault_namespace(memory) or row_id in row_ids or concept_id in row_urns:
            concepts.add(concept_id)
            if row_id is not None:
                row_ids.add(row_id)
    return row_ids, concepts


def attach_bundle_archives(
    loaded: Iterable[tuple[dict[str, Any], str, str, list[Any]]], memory_rows: Iterable[dict[str, Any]]
) -> None:
    """Give each concept the archive entry its unedited memory row carries."""
    archived = {str(row["id"]): row for row in memory_rows if row.get("id") and row.get(ARCHIVE_FIELD) is not None}
    for memory, _concept_id, _rel, _claims in loaded:
        row = archived.get(str(memory.get("id")))
        if row is not None and not _body_edited(memory, row):
            memory[ARCHIVE_FIELD] = row[ARCHIVE_FIELD]


def states_unredacted_vault(manifest: Any) -> bool:
    """Whether a manifest states that its bundle holds the vault unredacted."""
    return (
        isinstance(manifest, dict)
        and manifest.get("vault_included") is True
        and manifest.get("vault_redacted") is False
    )


class _LoadedConcepts(list):
    """The loaded concepts, and the paths of those left out as empty."""

    def __init__(self) -> None:
        super().__init__()
        self.empty_skipped: list[str] = []
        self.tags: dict[str, list[str]] = {}
        self.explicit_categories: set[str] = set()
        self.redacted_vault: set[str] = set()
        self.extended_vault_citations: set[str] = set()
        self.public_aliases: dict[str, str] = {}

    def require_representable_vault_citations(self, vault_concepts: set[str]) -> None:
        if self.extended_vault_citations & vault_concepts:
            raise mif.VaultCitationError()


def _is_legacy_empty(manifest: Any, concept: dict[str, Any]) -> bool:
    """A blank memory as MIF 1.0 bundles of earlier releases wrote it.

    Nothing else may be wrong with the concept: only the body is excused.
    """
    return (
        isinstance(manifest, dict)
        and str(manifest.get("mif_version", "")).startswith("1.0")
        and not str(concept.get("content") or "").strip()
        and not mif.validate_concept({**concept, "content": "blank"})
    )


def _load_bundle(in_dir: str | Path) -> _LoadedConcepts:
    """``(memory, concept @id, path, replacement claims)`` per concept."""
    if _is_container(in_dir):
        with open_bundle(in_dir) as unpacked:
            return _load_bundle(unpacked)
    src = Path(in_dir)
    if (src / _INCOMPLETE_EXPORT).exists():
        raise ValueError("incomplete MIF export")
    bounds = import_limits()
    md_paths: list[Path]
    manifest = _read_manifest(src)
    if manifest is not None:
        concepts = manifest.get("concepts")
        if not isinstance(concepts, list):
            raise ValueError("manifest requires a concepts array")
        if "count" in manifest and (type(manifest["count"]) is not int or manifest["count"] != len(concepts)):
            raise ValueError("manifest count does not match concepts")
        if not all(isinstance(e, dict) and isinstance(e.get("path"), str) for e in concepts):
            raise ValueError("every manifest concept requires a path")
        md_paths = [_resolve_bundle_path(src, e["path"]) for e in concepts]
        recorded = dict(zip(md_paths, concepts))
        reserved = [p.name for p in md_paths if p.name in mif.RESERVED_FILENAMES]
        if reserved:
            raise ValueError(f"manifest lists a reserved filename as a concept: {reserved[0]}")
    else:
        md_paths = sorted(
            _resolve_bundle_path(src, str(p.relative_to(src)))
            for p in src.rglob("*.md")
            if p.name not in mif.RESERVED_FILENAMES
        )
    if len(md_paths) > bounds.records:
        raise ImportLimitError(f"bundle holds more than {bounds.records} concepts")
    total = _check_bundle_bytes(src, manifest, md_paths)
    base = src.resolve()
    loaded = _LoadedConcepts()
    problems: list[str] = []
    if manifest is None:
        recorded = {}
    seen: dict[str, str] = {}
    native_ids: dict[str, str] = {}
    for path in md_paths:
        rel = path.relative_to(base).as_posix()
        if not path.is_file():
            raise ValueError(f"invalid MIF concept {rel}: expected a regular file")
        physical = check_file_size(path, bounds.record_bytes, rel)
        try:
            concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
            total = _charge_concept(total, physical, concept, bounds.total_bytes)
            if _is_legacy_empty(manifest, concept):
                logger.warning("MIF: %s is blank and is left out; every other memory is read", rel)
                loaded.empty_skipped.append(rel)
                continue
            errors = mif.validate_concept(concept)
            if not errors and not concept["content"].strip():
                errors = ["content: the Markdown body is empty"]
        except ImportLimitError:
            raise
        except (ValueError, yaml.YAMLError) as exc:
            errors = [str(exc)]
        if not errors and concept["@id"] in seen:
            errors = [f"duplicate @id, also used by {seen[concept['@id']]}"]
        if errors:
            problems.append(f"invalid MIF concept {rel}: " + "; ".join(errors))
            continue
        seen[concept["@id"]] = rel
        claims = mif.relationship_claims(concept)
        try:
            memory = mif.concept_to_memory(concept)
        except mif.VaultCitationError:
            # Selective readers can skip this concept. Require a storable
            # list before returning it or restoring the vault.
            loaded.extended_vault_citations.add(concept["@id"])
            memory = mif.concept_to_memory({key: value for key, value in concept.items() if key != "citations"})
        loaded.tags[concept["@id"]] = concept.get("tags") or []
        if (concept.get("properties") or {}).get("mnemos:category") is not None:
            loaded.explicit_categories.add(concept["@id"])
        canonical = (concept.get("properties") or {}).get(_CANONICAL_CONCEPT)
        if (
            memory.get("id") is None
            and isinstance(canonical, str)
            and mif._CONCEPT_URN_RE.fullmatch(canonical)
        ):
            loaded.public_aliases[concept["@id"]] = canonical
        if (concept.get("properties") or {}).get("mnemos:redacted") is True:
            loaded.redacted_vault.add(concept["@id"])
        mismatch = _manifest_mismatch(recorded.get(path) or {}, memory)
        if mismatch:
            problems.append(f"invalid MIF concept {rel}: {mismatch}")
            continue
        if memory.get("id") is not None:
            other = native_ids.setdefault(str(memory["id"]), rel)
            if other != rel:
                problems.append(f"invalid MIF concept {rel}: names the same memory id as {other}")
                continue
        env = memory.get("metadata", {}).get(mif.ENVELOPE_KEY)
        if env and env.get("foreign") and rel != f"{concept['conceptType']}/{_concept_uuid(concept)}.md":
            env["path"] = rel
        loaded.append((memory, concept["@id"], rel, claims))
    if problems:
        raise ValueError("\n".join(problems))
    return loaded


def _manifest_mismatch(entry: dict[str, Any], memory: dict[str, Any]) -> str | None:
    """How a concept file departs from the memory id its manifest entry records, if it does.

    The manifest records which memory each file is. A file that no longer
    states that memory, or states another, would be read as a different one
    than the rows the bundle keeps for it, so the bundle is not read at all.
    """
    native = entry.get("mnemos_id")
    held = memory.get("id")
    if native is not None and (held is None or str(held) != str(native)):
        return (
            "the manifest records a memory id for this file that the file "
            f"{'does not state' if held is None else 'states differently'}; restore the file's "
            "mnemos:id property or export the bundle again"
        )
    return None


def _reserve_reference(names: dict[str, str], key: str, mid: str) -> None:
    if names.setdefault(key, mid) != mid:
        raise ValueError(f"invalid MIF bundle: reference {key!r} names more than one memory")


def check_native_mapping(
    loaded: Iterable[tuple[dict[str, Any], str, str, list[Any]]], memory_rows: Iterable[dict[str, Any]]
) -> None:
    """Refuse a bundle in which a concept and a memory row no longer correspond.

    A concept made from a memory carries the URN of that memory's id and
    states the id. One that carries the URN of a row in the bundle without
    stating that row's id cannot be told apart from an unrelated concept by
    its id, and the row's state would not follow it.
    """
    loaded = list(loaded)
    native = {str(row["id"]) for row in memory_rows if row.get("id") is not None}
    native.update(str(memory["id"]) for memory, _, _, _ in loaded if memory.get("id") is not None)
    by_urn = {mif.concept_urn(mid): mid for mid in native}
    references = {mid: mid for mid in native}
    for memory, concept_id, rel, _claims in loaded:
        row_id = by_urn.get(concept_id, references.get(concept_id))
        held = memory.get("id")
        if row_id is not None and (held is None or str(held) != row_id):
            raise ValueError(
                f"invalid MIF concept {rel or concept_id}: it carries the concept id of a memory row in this "
                "bundle and does not state that memory's id; restore the file's mnemos:id property or "
                "export the bundle again"
            )
        mid = str(held) if held is not None else concept_id
        _reserve_reference(references, concept_id, mid)
        if rel:
            _reserve_reference(references, f"/{rel}", mid)


# ── Backend-aware export / import ────────────────────────────────────────────
# These functions talk to a real :class:`PersistenceBackend` (via the
# backend-neutral repository accessors — memories / kg_triples /
# memory_versions / compression — and ``backend.transactional()`` for the
# tx handle). They contain NO backend-specific SQL; backend-specific code
# lives in each backend's repository implementation in mnemos.persistence.*.

# The set of "sidecar" fields we strip from a memory concept before passing
# it through ``mif.memory_to_concept`` for an export — these come from the
# backend ``Row`` but aren't user-facing on the MIF concept side. Keeping
# them on the row so the round-trip loses nothing; the MIF mapping already
# does its own field selection.
_NON_CONCEPT_ROW_KEYS = frozenset(
    {
        # present on backend rows but ignored by memory_to_concept (or absent
        # from the MIF concept schema). Listing them here documents the
        # intent — the mapping layer is the source of truth, this is a
        # defensive note.
    }
)


def _row_to_memory_dict(row: Any, *, redact: bool = False) -> dict[str, Any]:
    """Normalise a backend ``Row`` into a plain dict suitable for
    :func:`mif.memory_to_concept` and JSONL sidecars.

    * Coerces JSON-shaped strings (``metadata``, ``merge_parents``) to dicts
      so the concept mapping sees the parsed object.
    * Strips backend-only metadata (``Row`` proxies from aiosqlite carry a
      ``keys()`` interface — we collapse to ``dict`` so callers can mutate).
    """
    out: dict[str, Any] = {}
    for key in row.keys():
        value = row[key]
        if key in {"metadata", "merge_parents"}:
            value = _coerce_json_text(value, bounded=redact and key == "metadata")
        elif key == "embedding":
            value = _coerce_embedding(value)
        out[key] = value
    return out


def _new_memory_id() -> str:
    return f"mem_{int(time() * 1_000_000)}_{uuid.uuid4().hex[:6]}"


def _new_kg_triple_id(*, requires_uuid: bool = False) -> str:
    if requires_uuid:
        return str(uuid.uuid4())
    return f"kg_{uuid.uuid4().hex}"


def _new_version_id() -> str:
    return str(uuid.uuid4())


def _is_valid_uuid(value: Any) -> bool:
    try:
        uuid.UUID(str(value))
    except (TypeError, ValueError, AttributeError):
        return False
    return True


def _repo_requires_uuid_ids(repo: Any) -> bool:
    override = getattr(repo, "requires_uuid_ids", None)
    if override is not None:
        return bool(override)
    repo_type = type(repo)
    return repo_type.__module__ == "mnemos.persistence.postgres" and repo_type.__name__ == "PostgresVersionRepository"


def _sidecar_id_for_insert(
    original_id: Any,
    *,
    preserve_ids: bool,
    requires_uuid: bool,
    new_id: Callable[[], str],
) -> str:
    if preserve_ids and (not requires_uuid or _is_valid_uuid(original_id)):
        return str(original_id)
    return new_id()


def _concept_to_memory_row(concept: dict[str, Any], base: dict[str, Any] | None = None) -> dict[str, Any]:
    """Reverse of :func:`_row_to_memory_dict`: turn a MIF concept back into
    a dict shaped like a memory ``insert_memory`` call wants.

    The MIF mapping (see :func:`mif.concept_to_memory`) is authoritative
    for the user-visible fields; here we layer in the backend-required
    columns (``metadata_json``, ``quality_rating``, ``verbatim_content``,
    ``source_provider``, ``source_model``) from the original ``base`` row
    when one is provided (preserve-on-import semantics), or sensible
    defaults when not.
    """
    memory = mif.concept_to_memory(concept)
    # Concept-derived embeddings are a reference, not a vector — drop them.
    memory.pop("embedding_model", None)
    memory.pop("embedding_dim", None)

    # Default the backend-mandatory columns.
    memory.setdefault("metadata_json", "{}")
    memory.setdefault("quality_rating", 50)
    memory.setdefault("verbatim_content", memory.get("content", ""))
    memory.setdefault("source_provider", None)
    memory.setdefault("source_model", None)
    memory.setdefault("group_id", None)
    memory.setdefault("source_session", memory.get("source_session"))
    memory.setdefault("source_agent", memory.get("source_agent"))

    if base:
        # Preserve-on-import: layer backend-only fields back on top so an
        # identical-shaped insert lands the same data.
        for key in (
            "metadata",
            "metadata_json",
            "quality_rating",
            "verbatim_content",
            "source_provider",
            "source_model",
            "source_session",
            "source_agent",
            "group_id",
            "permission_mode",
        ):
            if key in base and base[key] is not None:
                memory[key] = base[key]
    return memory


def _private_export_open(path, mode="w", **kwargs):
    import os

    def open_private(name, flags):
        fd = os.open(name, flags | os.O_NOFOLLOW, 0o600)
        try:
            # The creation mode has no effect when overwriting an existing file.
            os.fchmod(fd, 0o600)
        except BaseException:
            os.close(fd)
            raise
        return fd

    return open(path, mode, opener=open_private, **kwargs)


def _private_export_text(path, text, **kwargs):
    with _private_export_open(path, **kwargs) as handle:
        return handle.write(text)


def _write_jsonl(rows: Iterable[Any], path: Path) -> int:
    """Write one JSON object per row to ``path``. Returns the count written."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with _private_export_open(path, encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(_jsonable(row), ensure_ascii=False))
            fh.write("\n")
            count += 1
    return count


class _SnapshotReads:
    """A backend view whose every read runs in one open transaction.

    The export opens many short read transactions; handing it this view makes
    each of them the same snapshot, so pages and sidecars describe one state
    of the store. Everything except ``transactional`` is the real backend.
    """

    def __init__(self, backend: Any, tx: Any, stack: AsyncExitStack) -> None:
        self._backend = backend
        self._tx = tx
        self._stack = stack

    def __getattr__(self, name: str) -> Any:
        return getattr(self._backend, name)

    def transactional(self, **options: Any) -> Any:
        if self._tx is None:
            return self._backend.transactional(**options)
        return self._shared()

    @asynccontextmanager
    async def _shared(self):
        yield self._tx

    async def release(self) -> None:
        """End the snapshot; later reads open their own transactions."""
        self._tx = None
        await self._stack.aclose()


async def export_bundle_from_backend(
    backend: Any,
    out_dir: str | Path,
    *,
    consistent_snapshot: bool = True,
    **options: Any,
) -> dict[str, Any]:
    """Export a MIF bundle from ``backend``; see :func:`_export_bundle_from_backend`.

    With ``consistent_snapshot`` (the default) every read of the export runs
    in one read-only ``repeatable_read`` transaction, so concept pages and
    sidecars are taken from the same state of the store even while it is being
    written to. A backend that cannot open such a transaction is read
    page by page. The manifest records
    which of the two happened under ``consistent_snapshot``.
    """
    name = type(backend).__name__
    if consistent_snapshot:
        async with AsyncExitStack() as stack:
            try:
                tx = await stack.enter_async_context(backend.transactional(isolation="repeatable_read", readonly=True))
            except (ValueError, TypeError, NotImplementedError):
                tx = None
            if tx is not None:
                return await _export_bundle_from_backend(
                    _SnapshotReads(backend, tx, stack), out_dir, backend_name=name, snapshot=True, **options
                )
    return await _export_bundle_from_backend(backend, out_dir, backend_name=name, snapshot=False, **options)


async def _export_bundle_from_backend(
    backend: Any,
    out_dir: str | Path,
    *,
    backend_name: str,
    snapshot: bool,
    owner_id: str | None = None,
    namespace: str | None = None,
    include_sidecars: bool = True,
    redact_vault: bool = True,
    include_vault: bool = False,
    mode: str | None = None,
    include_history: bool = False,
    page_size: int = DEFAULT_PAGE_SIZE,
    sidecar_batch_size: int = DEFAULT_SIDECAR_BATCH_SIZE,
    include_archived: bool = False,
    include_compiled: bool = True,
    on_progress: Callable[[int], Any] | None = None,
) -> dict[str, Any]:
    """Export every visible memory from ``backend`` as a MIF bundle under

    The export is backend-agnostic: it walks memory rows page by page via
    ``backend.memories.fetch_memory_export`` and applies CHARON's vault /
    archive policy in this orchestration layer, then pulls each sidecar
    slice via the corresponding repo's ``fetch_*_for_export`` method. No
    backend-specific SQL appears in this module.

    Streaming behaviour: the core MIF concept layer and the full-row
    ``memories.jsonl`` sidecar are written one row at a time — neither the
    full-row list nor the full concept entry list is ever retained. The
    memory-id index is spooled to a temporary file under ``out_dir`` and
    re-read in batches for the id-bound sidecars (versions / compression),
    so peak memory scales with ``page_size`` / ``sidecar_batch_size``, not
    with corpus size.

    Keyset paging: the walk starts at the beginning of the ordered row
    set (``offset=0``) and every later page resumes strictly after the
    last raw row via the repo's ``record_cursor`` (``(created, id)`` is a
    total order), so OFFSET row visits stay O(N) and cannot skip or repeat
    rows the way a growing OFFSET would.

    Parameters
    ----------
    backend:
        Any :class:`PersistenceBackend` — SQLite, Postgres, Oracle, Db2,
        MySQL/MariaDB all expose the same ``memories`` / ``kg_triples`` /
        ``memory_versions`` / ``compression`` / ``transactional()`` shape.
    out_dir:
        Bundle root. Will be created if missing.
    owner_id, namespace:
        Optional owner / namespace narrowing. Both ``None`` → cross-tenant
        ROOT_BYPASS export. Vault-namespace memories are excluded unless
        ``include_vault=True`` (see below).
    mode:
        ``"shareable"`` omits vault memories, ownership, access, session and
        other internal provenance, and applies the MPF redaction policy.
        ``"full"`` is for an authorized restore and keeps everything. Defaults
        to ``"full"`` only for a complete backup (``include_vault=True,
        redact_vault=False``), else ``"shareable"``.
    include_history:
        Write version history and branch heads. Off by default.
    include_sidecars:
        When ``True`` (default) emit ``_sidecars/{kg_triples,memory_versions,
        compression}.jsonl`` and record their counts in the manifest. The
        three repos' ``hard_limit + 1`` sentinel row surfaces as the
        manifest's ``sidecars[*].truncated`` flag.
    redact_vault:
        Controls how vault content is RENDERED, not whether vault rows are
        present — see ``include_vault`` for that. Forwarded to
        :func:`mif.memory_to_concept`. Default ``True`` — vault memories are
        written as ``[CONTENT ENCRYPTED]`` with their provenance masked. Set
        ``False`` only for a trusted restore-to-same-operator flow (CHARON
        itself does not redact on import — the caller controls vault
        semantics on the target backend).
    include_vault:
        Whether vault-namespace memories appear in the bundle at all.
        Default ``False``, which preserves the historical behaviour: vault
        rows are filtered out of the concept layer and every sidecar, and no
        combination of other arguments could get them back.

        Set ``True`` for a genuine backup, where an export that silently
        drops the operator's own secrets is not a backup. The two flags
        compose:

        =================  ================  ====================================
        ``include_vault``  ``redact_vault``  Result for a vault memory
        =================  ================  ====================================
        ``False`` (dflt)   any               Absent from the bundle entirely.
        ``True``           ``True``          Present, but body is
                                             ``[CONTENT ENCRYPTED]`` and the
                                             secret-bearing row fields are
                                             stripped. Version / compression /
                                             KG sidecar rows are dropped,
                                             because those *are* content.
        ``True``           ``False``         Present in full, plaintext secret
                                             included. This is the complete
                                             backup; the caller is responsible
                                             for encrypting the bundle at rest.
        =================  ================  ====================================

        ``include_vault=True, redact_vault=False`` writes live credentials to
        disk in cleartext. Callers must treat the resulting directory as
        secret material.
    page_size:
        Page size for the ``fetch_memory_export`` walk. Bounded so peak memory
        scales with the page, not the corpus. The walk uses LIMIT plus a
        ``(created, id)`` keyset cursor (``offset`` is always 0 on this entry
        point), so later pages never re-visit earlier rows.
    sidecar_batch_size:
        Maximum memory ids per sidecar repository fetch. Capped at 500 to
        stay below Oracle's IN-list limit and to keep bind arrays bounded.
    include_archived:
        Defaults to ``False`` to mirror the existing memory list semantics
        — archived memories are operator-visible, but the default CHARON
        export is the live set.
    on_progress:
        Optional per-page callback receiving a progress count so far: the
        exported concept count during the memory walk, and sidecar row
        counts while the kg/ver/comp/memories sidecars stream. May be sync
        or async. Awaiting it after every page keeps the event loop
        responsive (an async heartbeat progresses) during large file
        writes. Cancellation from inside the callback propagates and
        removes partial outputs (see below).

    Cancellation removes the spooled indexes, the concept manifest (if
    written), and the sidecar file currently being written, so a later
    import never mistakes a half-written bundle for complete. Concept
    ``.md`` files already written, and sidecar files completed before the
    cancel, are NOT removed — retry into a clean ``out_dir``.

    Returns a small manifest dict (``count``, ``backend``,
    ``sidecars``/``sidecars_included``, vault flags) plus the generator
    metadata. Unlike the sync :func:`export_bundle`, the returned dict
    carries NO ``"concepts"`` list — that list is O(N) and would defeat
    the streaming bound. The on-disk ``mif-manifest.json`` DOES contain
    the full ``"concepts"`` array (streamed back from the spool), and
    :func:`import_bundle` reads concepts from disk, so round-trips are
    unaffected.
    """
    out = Path(out_dir)
    _create_output(out)

    # Version / compression / KG sidecar rows for a vault memory are raw
    # content, so they ride along only in the complete-backup mode. Under
    # redaction they are dropped — see _write_batched_sidecar's docstring.
    mode = mode or (mif.FULL if include_vault and not redact_vault else mif.SHAREABLE)
    _check_mode(mode)
    shareable = mode == mif.SHAREABLE
    include_vault = include_vault and not shareable
    sidecar_vault = include_vault and not redact_vault
    redact = shareable

    page_size = max(1, int(page_size))
    # Disk-spooled memory-id index: the id-bound sidecars (versions /
    # compression) need every exported id, but the full list must not be
    # retained in memory. Spooled under ``out_dir`` so it lives on the same
    # filesystem as the bundle (no /tmp dependency).
    marker = out / _INCOMPLETE_EXPORT
    spools: list[Path] = []
    writing_memories = False

    def open_index(stack: ExitStack, prefix: str):
        handle = tempfile.NamedTemporaryFile(
            mode="w+", encoding="utf-8", dir=out, prefix=prefix, suffix=".tmp", delete=False
        )
        spools.append(Path(handle.name))
        return stack.enter_context(handle)

    try:
        with ExitStack() as stack:
            writer = stack.enter_context(closing(_BundleWriter(out, mode)))
            rows_spool = open_index(stack, ".charon-rows-")
            id_index = open_index(stack, ".charon-ids-")
            entry_index = open_index(stack, ".charon-entries-")
            rows_spool_path, id_index_path, entry_index_path = spools
            marker.touch()
            writing_memories = include_sidecars and not shareable
            left_out = await _spool_export_rows(
                backend,
                writer,
                rows_spool,
                owner_id=owner_id,
                namespace=namespace,
                include_vault=include_vault,
                redact_vault=redact_vault,
                redact=redact,
                page_size=page_size,
                include_archived=include_archived,
                keeps_archive=writing_memories,
            )
            skipped, invalid, sidecar_only = await _stream_concepts_and_memories_sidecar(
                backend,
                writer,
                rows_spool_path,
                id_index=id_index,
                entry_index=entry_index,
                redact_vault=redact_vault,
                page_size=page_size,
                include_memories_sidecar=include_sidecars and not shareable,
                on_progress=on_progress,
                scope=_DependentScope(owner_id, namespace, sidecar_vault),
            )
        writing_memories = False
        count = _count_index_lines(entry_index_path)

        manifest: dict[str, Any] = {
            "mif_version": MIF_VERSION,
            "schema": MIF_SCHEMA_ID,
            "context": mif.MIF_CONTEXT_URI,
            "generator": "mnemos-core",
            "mode": mode,
            "history": bool(include_history),
            "consistent_snapshot": snapshot,
            "count": count,
            # Row fields the concept files state in full, so that a file
            # without one had it removed.
            "projected": ["citations"],
        }
        if skipped:
            manifest["skipped_empty"] = skipped
        if left_out["archived"]:
            manifest["skipped_archived"] = left_out["archived"]
        archives_missing = left_out["archives_missing"]
        if archives_missing:
            # Archived memories whose text this bundle does not hold.
            manifest["archives_missing"] = archives_missing
        if left_out["unbacked"] and not shareable:
            manifest["archives_without_entry"] = left_out["unbacked"]
        if left_out["vault"] and not shareable:
            manifest["vault_memories_omitted"] = left_out["vault"]
        if invalid:
            manifest["skipped_invalid"] = invalid
        if sidecar_only and include_sidecars and not shareable:
            manifest["sidecar_only"] = sidecar_only
        writer.write_config()
        concept_ids = {memory_id: planned[0] for memory_id, planned in writer.planned.items()}
        public = None
        public_history = None
        if shareable:

            def public(row, _original):
                return bundle_state.public_row(row, concept_ids)

            def public_history(row, original):
                return bundle_state.public_version(row, original, concept_ids)

        from mnemos.domain.portability.serializers import redact_branch_name, redact_compression_variants

        sidecar_block: dict[str, Any] = {}
        if include_sidecars:
            sidecar_dir = out / SIDECAR_DIR
            sidecar_dir.mkdir(parents=True, exist_ok=True)

            if not shareable:
                sidecar_block["memories"] = {
                    "path": f"{SIDECAR_DIR}/{MEMORIES_SIDECAR}",
                    "count": count + len(sidecar_only),
                    "truncated": False,
                }

            # The spooled id index is read back in batches by the
            # id-bound sidecars, so it is never materialised in memory.

            # KG triples: include_unattached=True so cross-entity facts (no
            # backing memory) survive a round-trip. Only the first batch asks
            # for unattached rows, preventing duplicates across chunks.
            async def _fetch_kg_batch(tx: Any, batch: tuple[str, ...], first: bool, hard_limit: int) -> list[Any]:
                return await backend.kg_triples.fetch_kg_triples_for_export(
                    tx,
                    memory_ids=batch,
                    effective_owner=owner_id,
                    effective_ns=namespace,
                    include_unattached=first,
                    hard_limit=hard_limit,
                    include_secrets=sidecar_vault,
                )

            kg_count, kg_truncated = await _write_batched_sidecar(
                backend,
                sidecar_dir / KG_TRIPLES_SIDECAR,
                memory_ids=id_index_path,
                batch_size=sidecar_batch_size,
                include_empty_batch=True,
                fetch_batch=_fetch_kg_batch,
                include_vault=sidecar_vault,
                on_progress=on_progress,
                redact=redact,
                transform=public,
            )
            sidecar_block["kg_triples"] = {
                "path": f"{SIDECAR_DIR}/{KG_TRIPLES_SIDECAR}",
                "count": kg_count,
                "truncated": kg_truncated,
            }

            # Memory versions: bound to a known memory set (an unattached
            # version row is not a thing — versions always hang off a memory).
            exported_memories: Iterator[str] = iter(())

            async def _fetch_version_batch(tx: Any, batch: tuple[str, ...], _first: bool, hard_limit: int) -> list[Any]:
                if not batch:
                    return []
                rows = await backend.memory_versions.fetch_memory_versions_for_export(
                    tx,
                    memory_ids=batch,
                    effective_owner=owner_id,
                    effective_ns=namespace,
                    hard_limit=hard_limit,
                    include_secrets=sidecar_vault,
                )
                version_owners.update((str(row["id"]), str(row["memory_id"])) for row in map(dict, rows or ()))
                if not shareable:
                    from mnemos.domain.portability.version_topology import (
                        declare_omitted_parents,
                        mark_divergent_heads,
                        mark_omitted_heads,
                    )

                    # Both files follow the memory export order. Compare with
                    # the rows written to this bundle even if the store has
                    # advanced since the memory pages were read.
                    wanted = set(batch)
                    memories = {}
                    for line in exported_memories:
                        memory = json.loads(line)
                        mid = str(memory["id"])
                        if mid in wanted:
                            memories[mid] = memory
                            if len(memories) == len(wanted):
                                break
                    if len(memories) != len(wanted):
                        raise ValueError("The memory sidecar and history inventory differ")

                    rows = [dict(row) for row in rows]
                    eligible = [row for row in rows if sidecar_vault or not _is_vault_namespace(row)]
                    # Each memory's history is fetched in one batch. Mark both
                    # kinds of parent at the boundary of the exported history.
                    references = [
                        {**row, "merge_parents": _coerce_merge_parents(row.get("merge_parents"))}
                        for row in eligible
                    ]
                    declare_omitted_parents(references)
                    for row, refs in zip(eligible, references):
                        if refs.get("omitted_parents"):
                            row["omitted_parents"] = refs["omitted_parents"]
                    await mark_omitted_heads(backend, tx, eligible, "memory_id")
                    mark_divergent_heads(eligible, "memory_id", memories)
                return rows

            version_owners: dict[str, str] = {}
            if include_history:
                with ExitStack() as history_files:
                    if not shareable:
                        exported_memories = history_files.enter_context(
                            (sidecar_dir / MEMORIES_SIDECAR).open(encoding="utf-8")
                        )
                    ver_count, ver_truncated = await _write_batched_sidecar(
                        backend,
                        sidecar_dir / MEMORY_VERSIONS_SIDECAR,
                        memory_ids=id_index_path,
                        batch_size=sidecar_batch_size,
                        include_empty_batch=False,
                        fetch_batch=_fetch_version_batch,
                        include_vault=sidecar_vault,
                        on_progress=on_progress,
                        redact=redact,
                        transform=public_history,
                    )
                sidecar_block["memory_versions"] = {
                    "path": f"{SIDECAR_DIR}/{MEMORY_VERSIONS_SIDECAR}",
                    "count": ver_count,
                    "truncated": ver_truncated,
                }

                fetch_branches = (
                    getattr(backend.memory_branches, "fetch_memory_branches_for_export", None)
                    if getattr(backend, "memory_branches", None)
                    else None
                )
                if fetch_branches is not None:

                    def _branch_row(row, original):
                        # One spelling on every engine, so a restored store
                        # exports the same bytes.
                        row = {**row, "created_at": mif._iso(row.get("created_at"))}
                        if redact:
                            row["name"] = redact_branch_name(row.get("name"), original.get("memory_id"))
                            row["created_by"] = None
                        return public(row, original) if public else row

                    # A branch is named only when the history its head is in
                    # travels: the version query applied the export's owner,
                    # namespace and vault scope, the branch query does not.
                    with (sidecar_dir / MEMORY_VERSIONS_SIDECAR).open(encoding="utf-8") as written:
                        exported_versions = {str(json.loads(line).get("id")) for line in written}
                    branches_omitted = 0

                    async def _fetch_branch_batch(tx: Any, batch: tuple[str, ...], _first: bool, _limit: int):
                        nonlocal branches_omitted
                        rows = [dict(row) for row in await fetch_branches(tx, batch) or ()] if batch else []
                        # A head is a version of the branch's own memory.
                        kept = [
                            row
                            for row in rows
                            if (head := str(row.get("head_version_id"))) in exported_versions
                            and version_owners.get(head, str(row.get("memory_id"))) == str(row.get("memory_id"))
                        ]
                        branches_omitted += len(rows) - len(kept)
                        return kept

                    branch_count, branch_truncated = await _write_batched_sidecar(
                        backend,
                        sidecar_dir / BRANCHES_SIDECAR,
                        memory_ids=id_index_path,
                        batch_size=sidecar_batch_size,
                        include_empty_batch=False,
                        fetch_batch=_fetch_branch_batch,
                        include_vault=True,
                        transform=_branch_row,
                    )
                    sidecar_block["memory_branches"] = {
                        "path": f"{SIDECAR_DIR}/{BRANCHES_SIDECAR}",
                        "count": branch_count,
                        "truncated": branch_truncated,
                    }
                    if branches_omitted:
                        sidecar_block["memory_branches"]["omitted"] = branches_omitted

            # Compressed variants: also memory-bound.
            async def _fetch_compression_batch(
                tx: Any, batch: tuple[str, ...], _first: bool, hard_limit: int
            ) -> list[Any]:
                if not batch:
                    return []
                rows = await backend.compression.fetch_compressed_variants_for_export(
                    tx,
                    memory_ids=batch,
                    effective_owner=owner_id,
                    hard_limit=hard_limit,
                )
                return await redact_compression_variants(backend, tx, rows) if redact else rows

            comp_count, comp_truncated = await _write_batched_sidecar(
                backend,
                sidecar_dir / COMPRESSION_SIDECAR,
                memory_ids=id_index_path,
                batch_size=sidecar_batch_size,
                include_empty_batch=False,
                fetch_batch=_fetch_compression_batch,
                include_vault=sidecar_vault,
                on_progress=on_progress,
                redact=redact,
                transform=_finite_metrics(public),
            )
            sidecar_block["compression"] = {
                "path": f"{SIDECAR_DIR}/{COMPRESSION_SIDECAR}",
                "count": comp_count,
                "truncated": comp_truncated,
            }

            tombstone_count = await _export_tombstones(
                backend,
                sidecar_dir / TOMBSTONES_SIDECAR,
                writer=writer,
                owner_id=owner_id,
                namespace=namespace,
                mode=mode,
                include_vault=include_vault,
                redact_vault=redact_vault,
            )
            if tombstone_count:
                sidecar_block["tombstones"] = {
                    "path": f"{SIDECAR_DIR}/{TOMBSTONES_SIDECAR}",
                    "count": tombstone_count,
                    "truncated": False,
                }

            # Compiled records belong to a namespace, not to an owner, so
            # only an export that is not narrowed to one owner carries them.
            if include_compiled and not shareable and owner_id in (None, ""):
                namespaces = set(left_out["namespaces"])
                if namespace:
                    namespaces.add(namespace)
                compiled = await compiled_state.export_compiled_records(
                    backend, namespaces, sidecar_dir, include_vault=sidecar_vault
                )
                if compiled:
                    sidecar_block.update(compiled)
                    # The signed history is read once the snapshot is closed:
                    # nothing below reads the store's memories again.
                    release = getattr(backend, "release", None)
                    if release is not None:
                        await release()
                    sidecar_block.update(await compiled_state.export_compiled_audit(backend, sidecar_dir))

            manifest["sidecars"] = sidecar_block
            manifest["sidecars_included"] = True
            manifest["backend"] = backend_name
        else:
            manifest["sidecars_included"] = False
            manifest["backend"] = backend_name

        # Additive, and only in the new mode, so a default export's manifest is
        # byte-identical to what it was before this parameter existed. A restorer
        # (and STYX's own integrity gate) needs to be able to tell a complete
        # backup from one that silently dropped the vault.
        if include_vault:
            manifest["vault_included"] = True
            manifest["vault_redacted"] = bool(redact_vault)

        # The manifest is written last, streaming the spooled entries back from
        # disk into the on-disk ``"concepts"`` array, then the spool is removed.
        # The RETURNED manifest carries no ``"concepts"`` list: that list is
        # O(N) and would defeat the streaming bound for any caller holding the
        # return value. Import reads concepts from disk
        # (:func:`import_bundle` prefers the on-disk manifest), and every
        # in-repo consumer only needs ``count`` / ``sidecars`` / vault keys.
        _write_spooled_manifest(out / MANIFEST_NAME, manifest, entry_index_path)
        marker.unlink()
        if left_out["vault"] and shareable:
            # Reported to the caller only: a shareable bundle says nothing
            # about the vault, not even how much of it there is.
            manifest["vault_memories_omitted"] = left_out["vault"]
        return manifest
    except BaseException:
        if marker.exists():
            with suppress(OSError):
                (out / MANIFEST_NAME).unlink(missing_ok=True)
        if writing_memories:
            with suppress(OSError):
                (out / SIDECAR_DIR / MEMORIES_SIDECAR).unlink(missing_ok=True)
        raise
    finally:
        for spool in spools:
            with suppress(OSError):
                spool.unlink(missing_ok=True)


def _write_spooled_manifest(manifest_path: Path, manifest: dict[str, Any], entry_index_path: Path) -> None:
    """Write the manifest without building a concepts list in memory.

    Entries spooled by the concept walk are streamed back from disk into
    the on-disk ``"concepts"`` array, keeping the on-disk schema identical.
    """
    full = dict(manifest)
    full["concepts"] = []
    prefix, _suffix = json.dumps(full, indent=2, ensure_ascii=False).rsplit("]", 1)
    with _private_export_open(manifest_path, encoding="utf-8") as target:
        target.write(prefix)
        with entry_index_path.open("r", encoding="utf-8") as index:
            first = True
            for entry in index:
                line = entry.strip()
                if not line:
                    continue
                if not first:
                    target.write(",")
                target.write("\n    " + line)
                first = False
        target.write("\n  ]\n}\n")


def _count_index_lines(path: Path) -> int:
    count = 0
    with path.open("r", encoding="utf-8") as fh:
        for _ in fh:
            count += 1
    return count


async def _spool_export_rows(
    backend: Any,
    writer: _BundleWriter,
    spool: Any,
    *,
    owner_id: str | None,
    namespace: str | None,
    include_vault: bool,
    redact_vault: bool,
    redact: bool,
    page_size: int,
    include_archived: bool,
    keeps_archive: bool,
) -> dict[str, Any]:
    """Walk the store once, planning names and spooling the rows to disk.

    Returns how many memories were left out, by reason (``vault``,
    ``archived``), so the export report accounts for every row in scope, and
    the namespaces the exported memories live in.

    Keyset walk: the first page starts at offset 0 and every later page resumes
    strictly after the last raw row via the cursor (re-applying OFFSET after a
    cursor would skip rows twice).
    """
    left_out: dict[str, Any] = {"vault": 0, "archived": 0, "archives_missing": 0, "unbacked": 0, "namespaces": set()}
    cursor: tuple[Any, str] | None = None
    while True:
        async with backend.transactional() as tx:
            rows = await backend.memories.fetch_memory_export(
                tx,
                effective_owner=owner_id,
                effective_ns=namespace,
                category=None,
                limit=page_size,
                offset=0,
                include_secrets=include_vault,
                record_cursor=cursor,
            )
            page = [_row_to_memory_dict(row, redact=redact) for row in rows or ()]
            fetch_state = getattr(backend.memories, "fetch_restore_state", None)
            if keeps_archive and page and fetch_state is not None:
                states = await fetch_state(tx, [str(memory["id"]) for memory in page])
                for memory in page:
                    state = (states or {}).get(str(memory["id"])) or {}
                    for key in ("federation_source", "federation_remote_updated"):
                        if key in state:
                            memory[key] = state[key]
            if include_archived:
                exported = [memory for memory in page if include_vault or not _is_vault_namespace(memory)]
                left_out["archives_missing"] += await attach_archives(backend, tx, exported)
                left_out["unbacked"] += sum(map(is_unbacked_archive, exported))
        if not rows:
            break
        for memory in page:
            if _is_vault_namespace(memory):
                if not include_vault:
                    left_out["vault"] += 1
                    continue
                if redact_vault:
                    memory = _redact_vault_row(memory)
            if redact:
                memory = _redact_row(memory)
            if not include_archived and memory.get("archived_at") is not None:
                left_out["archived"] += 1
                continue
            if not keeps_archive:
                # No sidecar holds the archive entry: its text is the body. A
                # row without one was counted when the entries were read.
                memory = concept_only_row(memory)
                if memory is None:
                    continue
            if mif.has_body(memory, redact_vault=redact_vault):
                writer.add(memory)
            elif keeps_archive:
                writer.reserve(str(memory["id"]))
            left_out["namespaces"].add(str(memory.get("namespace") or "default"))
            spool.write(json.dumps(_plain_row(memory), ensure_ascii=False) + "\n")
        # Advance from the raw row: filtered rows still occupy keyset space.
        raw_last = rows[-1]
        try:
            cursor = (raw_last["created"], raw_last["id"])
        except (KeyError, IndexError, TypeError):
            cursor = (_row_get(raw_last, "created"), _row_get(raw_last, "id"))
        await asyncio.sleep(0)
        if len(rows) < page_size:
            break
    spool.flush()
    writer.settle()
    if not include_vault and namespace in (None, "", mif.VAULT_NAMESPACE):
        # The page reader leaves the vault out in SQL, so the rows it never
        # returned are counted here; nothing of them is kept.
        left_out["vault"] += await _count_vault_rows(backend, owner_id=owner_id, include_archived=include_archived)
    return left_out


async def _count_vault_rows(backend: Any, *, owner_id: str | None, include_archived: bool) -> int:
    """How many vault memories are in the export's owner scope.

    One count statement: no vault row is read. A store without the count
    reports none.
    """
    count = getattr(backend.memories, "count_vault_memories_for_export", None)
    if count is None:
        return 0
    async with backend.transactional() as tx:
        return int(await count(tx, effective_owner=owner_id, include_archived=include_archived) or 0)


@dataclass(frozen=True)
class _DependentScope:
    """What an export may read beside its memories: the sidecars' own filters."""

    owner_id: str | None
    namespace: str | None
    include_vault: bool


async def _concept_contexts(
    backend: Any, batch: list[dict[str, Any]], writer: _BundleWriter, scope: _DependentScope
) -> list[dict[str, Any]]:
    """Tags, graph edges, decay policy and compression time for a page.

    The dependent rows are read under the same owner, namespace and vault
    filters as the sidecars, so a concept states nothing its bundle leaves
    out. Nothing is read for a vault memory that travels redacted.
    """
    open_rows = [memory for memory in batch if scope.include_vault or not is_vault_designated(memory)]
    ids = [str(memory["id"]) for memory in open_rows]
    memories = backend.memories
    tags: dict[str, list[str]] = {}
    triples: dict[str, list[Any]] = {}
    compressed: dict[str, str] = {}
    summaries: dict[str, str] = {}
    decay: dict[str, Any] = {}
    models: dict[str, dict[str, Any]] = {}
    fetch_tags = getattr(memories, "fetch_memory_tags", None)
    fetch_models = getattr(memories, "fetch_embedding_models", None)
    fetch_triples = getattr(getattr(backend, "kg_triples", None), "fetch_kg_triples_for_export", None)
    fetch_variants = getattr(getattr(backend, "compression", None), "fetch_compressed_variants_for_export", None)
    fetch_decay = getattr(backend, "fetch_category_decay_rows", None)
    async with backend.transactional() as tx:
        if fetch_tags is not None and ids:
            tags = await fetch_tags(tx, ids) or {}
            if writer.mode == mif.SHAREABLE:
                tags = {key: _redact_tags(values) for key, values in tags.items()}
        with_vector = [str(memory["id"]) for memory in open_rows if memory.get("embedding")]
        if fetch_models is not None and with_vector:
            models = await fetch_models(tx, with_vector) or {}
        if fetch_triples is not None and ids:
            rows = await fetch_triples(
                tx,
                memory_ids=tuple(ids),
                effective_owner=scope.owner_id,
                effective_ns=scope.namespace,
                include_unattached=False,
                hard_limit=SIDECAR_HARD_LIMIT,
                include_secrets=scope.include_vault,
            )
            for row in rows or ():
                if not scope.include_vault and is_vault_designated(row):
                    continue
                triples.setdefault(str(row["memory_id"]), []).append(row)
        if fetch_variants is not None and ids:
            variants = [
                dict(row)
                for row in await fetch_variants(
                    tx, memory_ids=tuple(ids), effective_owner=scope.owner_id, hard_limit=SIDECAR_HARD_LIMIT
                )
                or ()
            ]
            if writer.mode == mif.SHAREABLE:
                from mnemos.domain.portability.serializers import redact_compression_variants

                variants = await redact_compression_variants(backend, tx, variants, withheld=None)
            compressed = bundle_state.compressed_times(variants)
            summaries = bundle_state.compressed_summaries(variants, mif.SUMMARY_MAX)
        if fetch_decay is not None:
            decay = {str(row["category"]): dict(row) for row in await fetch_decay(tx) or ()}
    contexts = []
    for memory in batch:
        memory_id = str(memory["id"])
        mine = triples.get(memory_id, [])
        if writer.mode == mif.SHAREABLE:
            mine = [_redact_row(dict(row)) for row in mine]
        identity = verified_identity(models.get(memory_id), memory.get("embedding"))
        if identity and writer.mode == mif.SHAREABLE:
            from mnemos.domain.portability.serializers import _redact_secret_strings

            identity = _redact_secret_strings(identity)
        edges, entities = bundle_state.graph_context(
            mine, memory_id, writer.ref, writer.planned.__contains__, public=writer.mode == mif.SHAREABLE
        )
        contexts.append(
            {
                "refs": writer.ref,
                "supersedes": writer.predecessors(memory),
                "tags": tags.get(memory_id),
                "edges": edges,
                "entities": entities,
                "decay": bundle_state.decay_for(memory.get("category"), decay),
                "compressed_at": compressed.get(memory_id) or memory.get("compressed_at"),
                "compressed_summary": summaries.get(memory_id),
                # The recorded model, only while it still describes the
                # vector this row holds.
                "embedding_identity": identity,
            }
        )
    return contexts


async def _export_tombstones(
    backend: Any,
    path: Path,
    *,
    writer: _BundleWriter,
    owner_id: str | None,
    namespace: str | None,
    mode: str,
    include_vault: bool = False,
    redact_vault: bool = True,
) -> int:
    """Write the deletion records in scope to ``path``, under the export's own vault flags.

    Records are written a page at a time. Returns their count; no file is
    made when there are none.
    """
    fetch = getattr(backend.memories, "fetch_deletion_log_for_export", None)
    if fetch is None:
        return 0
    count = 0
    cursor: tuple[Any, str] | None = None
    page_size = 1000
    while True:
        async with backend.transactional() as tx:
            rows = await fetch(
                tx,
                effective_owner=owner_id,
                effective_ns=namespace,
                hard_limit=page_size,
                cursor_executed_at=cursor[0] if cursor else None,
                cursor_id=cursor[1] if cursor else None,
                include_secrets=include_vault,
            )
        rows = list(rows or ())
        page = rows[:page_size]
        records: list[dict[str, Any]] = []
        for row in page:
            if is_vault_deletion(row):
                if not include_vault:
                    continue
                if redact_vault:
                    # Free text written with the deletion may quote the memory.
                    row = {**dict(row), "reason": None, "requested_by": None, "source": [VAULT_DELETION_SOURCE]}
            record = bundle_state.tombstone_record(row, mode)
            if mode == mif.SHAREABLE:
                # Only public names of concepts already in this bundle travel.
                originals = writer.copies.originals(str(row["memory_id"]))
                if originals:
                    record["mnemos:concepts"] = sorted(writer.planned[mid][0] for mid in originals)
            records.append(_jsonable(record))
        if records:
            if not count:
                path.parent.mkdir(parents=True, exist_ok=True)
            with _private_export_open(path, "a" if count else "w", encoding="utf-8") as handle:
                handle.writelines(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
            count += len(records)
        if len(rows) <= page_size:
            return count
        cursor = (page[-1]["executed_at"], str(page[-1]["id"]))


async def _stream_concepts_and_memories_sidecar(
    backend: Any,
    writer: _BundleWriter,
    rows_spool: Path,
    *,
    id_index: Any,
    entry_index: Any,
    redact_vault: bool,
    page_size: int,
    include_memories_sidecar: bool,
    on_progress: Callable[[int], Any] | None,
    scope: _DependentScope,
) -> tuple[int, int, list[str]]:
    """Write concept files, the spooled index and the sidecar from the spool.

    Only one page of rows is retained. Returns how many memories were skipped
    for an empty body, how many did not yield a valid concept, and the ids kept
    only in the sidecar.
    """
    out = writer.out
    count = 0
    skipped = 0
    invalid = 0
    sidecar_only: list[str] = []
    sidecar_path: Path | None = None
    sidecar_fh: Any = None

    async def emit(batch: list[dict[str, Any]]) -> None:
        nonlocal count, skipped, invalid
        # A row kept only in the sidecar has tags and a vector identity too.
        wanted = batch if sidecar_fh is not None else [m for m in batch if str(m.get("id")) in writer.planned]
        contexts = dict(zip((str(m["id"]) for m in wanted), await _concept_contexts(backend, wanted, writer, scope)))
        for memory in batch:
            memory_id = str(memory.get("id"))
            concept = None
            if memory_id not in writer.planned:
                skipped += 1
            else:
                concept = mif.export_concept(
                    memory, redact_vault=redact_vault, context=contexts[memory_id], mode=writer.mode
                )
                errors = mif.validate_concept(concept)
                if errors:
                    logger.warning("MIF: memory %r left out: %s", memory.get("id"), "; ".join(errors))
                    invalid += 1
                    concept = None
            if concept is None and sidecar_fh is None:
                continue
            tags = contexts.get(memory_id, {}).get("tags")
            if concept is None:
                sidecar_only.append(memory_id)
            else:
                rel = writer.write(memory, concept)
                entry = {
                    "@id": concept["@id"],
                    "conceptType": concept["conceptType"],
                    "path": rel,
                    "mnemos_id": (concept.get("properties") or {}).get("mnemos:id"),
                }
                entry_index.write(json.dumps(entry, ensure_ascii=False) + "\n")
                count += 1
            # A redacted vault row contributes no dependent rows.
            if not (redact_vault and _is_vault_namespace(memory)):
                id_index.write(json.dumps(memory_id) + "\n")
            if sidecar_fh is not None:
                row = dict(memory)
                if tags:
                    row["memory_tags"] = list(tags)
                if concept is not None:
                    row["projected_tags"] = concept.get("tags") or []
                identity = contexts.get(memory_id, {}).get("embedding_identity")
                if identity and row.get("embedding"):
                    row[EMBEDDING_IDENTITY_KEY] = identity
                sidecar_fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        if on_progress is not None:
            maybe = on_progress(count)
            if asyncio.iscoroutine(maybe):
                await maybe
        # Yield so an async heartbeat progresses during large file writes.
        await asyncio.sleep(0)

    try:
        if include_memories_sidecar:
            sidecar_dir = out / SIDECAR_DIR
            sidecar_dir.mkdir(parents=True, exist_ok=True)
            sidecar_path = sidecar_dir / MEMORIES_SIDECAR
            sidecar_fh = _private_export_open(sidecar_path, encoding="utf-8")
        with rows_spool.open(encoding="utf-8") as spool:
            batch: list[dict[str, Any]] = []
            for line in spool:
                batch.append(json.loads(line))
                if len(batch) >= page_size:
                    await emit(batch)
                    batch = []
            if batch:
                await emit(batch)
    except BaseException:
        if sidecar_fh is not None:
            with suppress(OSError):
                sidecar_fh.close()
        raise
    else:
        if sidecar_fh is not None:
            sidecar_fh.close()
    id_index.flush()
    entry_index.flush()
    return skipped, invalid, sidecar_only


async def import_bundle_to_backend(
    backend: Any,
    in_dir: str | Path,
    *,
    preserve_ids: bool = True,
    redact_vault: bool = True,
    preserve_owner: bool = False,
    owner_id: str | None = None,
    namespace: str | None = None,
    import_unattached_kg: bool | None = None,
    legacy_vault_bundle: bool = False,
    restore_compiled: bool = False,
    accept_unattested_compiled: bool = False,
    discard_unreproducible: bool = False,
) -> dict[str, Any]:
    """Import a MIF bundle (with optional sidecars) into ``backend``.

    Reuses the pure :func:`import_bundle` to parse the concept layer, then
    re-inserts every memory via ``backend.memories.insert_memory``, and
    replays each present sidecar (``kg_triples`` / ``memory_versions`` /
    ``compression``) through the corresponding ``insert_*`` repo method.

    All inserts run inside a single ``backend.transactional()`` so a
    mid-import failure rolls back cleanly. ``backend.memories.insert_memory``
    raises :class:`DuplicateMemoryError` on a re-import — we treat the
    existing-row case as an idempotent skip rather than a fatal, so a
    bundle can be re-applied safely.

    Parameters
    ----------
    backend:
        Any :class:`PersistenceBackend` — same contract as
        :func:`export_bundle_from_backend`.
    in_dir:
        Bundle root. The manifest is read if present; otherwise the
        ``.md`` walk from :func:`import_bundle` is used.
    preserve_ids:
        When ``True`` (default) the original ``mem_…`` ids round-trip —
        CHARON maps MIF ``@id`` → MNEMOS id via the ``properties.mnemos:id``
        extension, so a re-import lands on the same row identity. When
        ``False`` the caller wants fresh ids; CHARON leaves ``id`` unset
        on the row and the backend's insert assigns one. The current
        backend contract requires a caller-supplied id, so ``preserve_ids=
        False`` falls back to minting a fresh ``mem_…`` id (UUID4-hex).
    redact_vault:
        Set to ``False`` for an authorized complete restore. Vault sidecars
        are restored only when the manifest explicitly includes the vault
        without redaction. Vault memories left out for lack of that consent
        are counted under ``vault_memories_skipped``.

    preserve_owner:
        When ``False`` (default) storage attributes come from the caller:
        every row is written for ``owner_id`` (or ``"default"``) in
        ``namespace`` (or ``"default"``) with mode 600 and no group, whatever
        the bundle says, and each memory passes the same text classification
        an ordinary write does. Version history is not replayed from the
        bundle (each memory starts its own), and graph rows that belong to no
        imported memory are left out. Set ``True`` for an authorized restore
        that keeps the bundle's owners, namespaces, groups, modes and history.

    namespace:
        Target namespace for an ordinary import. Ignored with
        ``preserve_owner=True``.

    import_unattached_kg:
        Whether graph rows attached to no memory are imported. Defaults to
        ``preserve_owner``.

    legacy_vault_bundle:
        For a complete bundle written before manifests carried
        ``vault_included`` / ``vault_redacted``. Requires
        ``redact_vault=False`` and ``preserve_owner=True``; the bundle's vault
        rows are checked for complete bodies before anything is written.

    restore_compiled:
        Restore the compiled records a complete bundle carries. Requires
        ``preserve_owner=True``. A record is written only when the signed
        history in the bundle verifies, was signed by this deployment's own
        compiled-record key, names the record's content hash, and every
        memory the record cites is live in the target; the report counts
        each outcome. The bundle's history is checked, not stored: the
        target's own history records the restore.

    accept_unattested_compiled:
        With ``restore_compiled``, also write records whose history is
        absent, was cut by the export, or was signed by another deployment's
        key. They come back in a state that is not served. A history that is
        present but does not verify is never accepted.

    discard_unreproducible:
        Allow a memory without usable text to be inserted without its
        incompatible vector. The default rolls back the import.

    Memories recorded in the deletion log are not imported; when any are
    skipped the report counts them under ``memories_deleted_skipped``.

    Returns a small report: ``{"memories_inserted": N, "memories_skipped":
    N, "kg_triples_inserted": N, "memory_versions_inserted": N,
    "compressed_variants_inserted": N}``. Sidecars absent from the bundle
    are simply omitted from the report (count == 0).

    Idempotent replay contract: a memory whose row already exists is counted
    in ``memories_skipped``. An authorized restore (``preserve_owner=True``)
    still replays its sidecar rows through their own duplicate-guarded inserts;
    any other import writes nothing against a row it did not create.

    Vault memories are imported only under the same conditions that restore
    vault sidecars.
    """
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    if _is_container(in_dir):
        from mnemos.portability.container import unpack_container

        with tempfile.TemporaryDirectory(prefix="mif-container-") as tmp:
            counts = unpack_container(in_dir, tmp)
            report = await import_bundle_to_backend(
                backend,
                tmp,
                preserve_ids=preserve_ids,
                redact_vault=redact_vault,
                preserve_owner=preserve_owner,
                owner_id=owner_id,
                namespace=namespace,
                import_unattached_kg=import_unattached_kg,
                legacy_vault_bundle=legacy_vault_bundle,
                restore_compiled=restore_compiled,
                accept_unattested_compiled=accept_unattested_compiled,
                discard_unreproducible=discard_unreproducible,
            )
        if counts["documents"]:
            # Document records have no store of their own here.
            report["documents_not_stored"] = counts["documents"]
        return report

    src = Path(in_dir)
    manifest: dict[str, Any] = {}
    manifest = _read_manifest(src) or {}

    loaded = loaded_concepts = _load_bundle(src)
    # Vault rows are restored only by a trusted restore that also consents to
    # them, from a bundle that states it holds them unredacted.
    restore_vault = preserve_owner and redact_vault is False and states_unredacted_vault(manifest)
    sidecars = _declared_sidecars(manifest)
    if preserve_owner and manifest.get("mode") == mif.SHAREABLE:
        raise ValueError("a shareable bundle cannot be imported as a restore")
    memory_sidecar_rows = _sidecar_rows(src, sidecars, "memories", MEMORIES_SIDECAR)
    if legacy_vault_bundle:
        _validate_legacy_vault_bundle(
            manifest, memory_sidecar_rows, redact_vault=redact_vault, preserve_owner=preserve_owner
        )
        restore_vault = True
    check_native_mapping(loaded, memory_sidecar_rows)
    vault_rows, vault_concepts = vault_designations(loaded, memory_sidecar_rows)
    if restore_vault:
        loaded.require_representable_vault_citations(vault_concepts)
    memory_rows_by_id = {
        str(row["id"]): row
        for row in memory_sidecar_rows
        if row.get("id") is not None and (restore_vault or str(row["id"]) not in vault_rows)
    }

    if preserve_owner:
        # Compiled histories are verified one by one below; the others have no
        # such check, so a cut one makes the whole restore incomplete.
        cut = sorted(
            name
            for name, spec in sidecars.items()
            if name != "compiled_audit" and isinstance(spec, dict) and spec.get("truncated")
        )
        if cut:
            raise ValueError(f"bundle is incomplete, so it cannot be restored: {', '.join(cut)} truncated")
    kg_rows = _sidecar_rows(src, sidecars, "kg_triples", KG_TRIPLES_SIDECAR)
    version_rows = _sidecar_rows(src, sidecars, "memory_versions", MEMORY_VERSIONS_SIDECAR)
    branch_rows = _sidecar_rows(src, sidecars, "memory_branches", BRANCHES_SIDECAR)
    recorded_branches = "memory_branches" in sidecars
    legacy_sqlite_history = (
        preserve_owner and manifest.get("mif_version") == "1.0.0"
        and manifest.get("backend") == "SqliteBackend" and manifest.get("generator") == "mnemos-core"
        and "mode" not in manifest and not recorded_branches
    )
    compression_rows = _sidecar_rows(src, sidecars, "compression", COMPRESSION_SIDECAR)
    tombstones = _sidecar_rows(src, sidecars, "tombstones", TOMBSTONES_SIDECAR)
    if (restore_compiled or accept_unattested_compiled) and not preserve_owner:
        raise ValueError("compiled records are restored only with preserve_owner=True")
    compiled_rows = _sidecar_rows(src, sidecars, "compiled_records", compiled_state.RECORDS_SIDECAR)
    compiled_audit_rows = (
        _sidecar_rows(src, sidecars, "compiled_audit", compiled_state.AUDIT_SIDECAR) if restore_compiled else []
    )
    compiled_source_ids = compiled_state.bundle_source_ids(compiled_rows) if restore_compiled else set()
    restored_compiled_sources: dict[str, bool] = {}
    compiled_counts: dict[str, int] = {}

    if not restore_vault:
        kg_rows = [row for row in kg_rows if not _is_vault_namespace(row)]
        compression_rows = [row for row in compression_rows if not _is_vault_namespace(row)]

    if import_unattached_kg is None:
        import_unattached_kg = preserve_owner
    version_rows_not_replayed = 0
    # Rows the bundle keeps only in the sidecar (no valid concept for them).
    sidecar_only: set[str] = set()
    vault_memories_skipped = 0
    concept_native_ids = {str(entry[0]["id"]) for entry in loaded if entry[0].get("id") is not None}
    listed = [str(item) for item in manifest.get("sidecar_only") or ()]
    if len(set(listed)) != len(listed) or concept_native_ids.intersection(listed):
        raise ValueError("sidecar_only repeats a memory id or names one that has a concept file")
    reserved = concept_native_ids | set(listed) | {entry[1] for entry in loaded}
    for memory_id in manifest.get("sidecar_only") or ():
        row = memory_rows_by_id.get(str(memory_id))
        if row is None:
            vault_memories_skipped += str(memory_id) in vault_rows
            continue
        memory = {"id": str(memory_id)}
        for key in ("content", "category", "subcategory", "namespace", "memory_tags"):
            if row.get(key) is not None:
                memory[key] = row[key]
        sidecar_only.add(str(memory_id))
        concept_id = mif.concept_urn(str(memory_id))
        attempt = 0
        while concept_id in reserved:
            attempt += 1
            concept_id = mif.concept_urn(f"{memory_id}#{attempt}")
        reserved.add(concept_id)
        loaded.append((memory, concept_id, "", []))

    caller = owner_id or "default"
    caller_namespace = namespace or "default"
    source_owners = {
        urn: str(owner)
        for memory, urn, _rel, _claims in loaded
        if (owner := memory.get("owner_id") or (memory_rows_by_id.get(str(memory.get("id"))) or {}).get("owner_id"))
    }
    if not preserve_owner:
        # A file states no local rating or internal lineage of its own.
        for row in [*memory_rows_by_id.values(), *(entry[0] for entry in loaded)]:
            for key in (
                "quality_rating", "federation_source", "federation_remote_updated", "prov_kind",
                "morpheus_run_id", "source_memory_ids", "source_memories",
                "consolidated_into", "consolidated_at",
            ):
                row.pop(key, None)
        for kind, rows in (
            ("memory", [*memory_rows_by_id.values(), *(entry[0] for entry in loaded)]),
            ("kg", kg_rows),
            ("compression", compression_rows),
        ):
            for row in rows:
                _assign_ownership(row, caller, kind=kind, namespace=caller_namespace)
        # History in the file is authoritative state; only a trusted restore
        # replays it. Each memory written here starts its own history.
        version_rows_not_replayed = len(version_rows)
        version_rows = []
        branch_rows = []

    projected = manifest.get("projected")
    citations_projected = isinstance(projected, list) and "citations" in projected

    # The caller's own memories each unnamed concept describes, the canonical
    # one first. They stay the concept's identity even when the row gets a new
    # id, and are looked up again inside the write transaction.
    public_aliases = loaded_concepts.public_aliases
    existing = await _rows_by_concept_id(backend, loaded, owner_id=caller, public_aliases=public_aliases)
    vector_width: int | None = None
    vector_spaces = _ImportSpaces()
    if any(row.get("embedding") for row in [*memory_rows_by_id.values(), *(entry[0] for entry in loaded)]):
        # Read ahead of the write transaction, which SQLite allows only one of.
        async with backend.transactional() as tx:
            vector_width = await _target_vector_width(backend, tx)
        vector_spaces = await _accepted_spaces(backend)

    # Settle every memory's id before anything refers to it.
    refs: dict[str, str] = {}
    # ``{concept urn: owner}`` of the rows that bring an id of their own.
    named: dict[str, str] = {}
    prepared: list[tuple[str | None, dict[str, Any], str, list[Any]]] = []
    # Rows of the caller already stored under the id the bundle states.
    held: set[str] = set()
    fetch_row = getattr(backend.memories, "fetch_memory_by_id", None)
    if not preserve_owner and preserve_ids and fetch_row is not None:
        async with backend.transactional() as tx:
            for memory, concept_id, _rel, _claims in loaded:
                if memory.get("id") is None:
                    continue
                row = await fetch_row(tx, str(memory["id"]))
                if row is not None and row["owner_id"] == caller:
                    held.add(str(memory["id"]))
    destinations: set[str] = set()
    for memory, concept_id, rel, claims in loaded:
        old_mid = str(memory["id"]) if memory.get("id") is not None else None
        if old_mid is None:
            # The id names the concept, so a deletion of the row is still
            # recognized when the same concept is imported again.
            prior = next(iter(existing.get(concept_id) or ()), None) if preserve_ids else None
            memory["id"] = prior or public_memory_id(
                caller, concept_id, public_aliases.get(concept_id), fresh=not preserve_ids,
            )
        else:
            stated_owner = memory.get("owner_id") or (memory_rows_by_id.get(old_mid) or {}).get("owner_id")
            named[concept_id] = str(stated_owner or "default") if preserve_owner else caller
            content = str(memory.get("content") or "")
            if not preserve_ids:
                memory["id"] = fresh_concept_memory_id(named[concept_id], concept_id, (old_mid, content))
            elif not preserve_owner and old_mid not in held:
                memory["id"] = destination_memory_id(caller, caller_namespace, concept_id, old_mid, content)
        mid = str(memory["id"])
        if mid in destinations:
            raise ValueError(f"invalid MIF bundle: two concepts resolve to memory {mid!r}")
        destinations.add(mid)
        for key in (concept_id, f"/{rel}" if rel else None, old_mid):
            if key:
                _reserve_reference(refs, key, mid)
        prepared.append((old_mid, memory, concept_id, claims))

    # Literal row ids take priority over generated aliases. Published names
    # and paths have already been checked for a unique destination.
    literal_ids = concept_native_ids | sidecar_only
    for old_mid, memory, _, _ in prepared:
        if old_mid is not None and mif.concept_urn(old_mid) not in literal_ids:
            _reserve_reference(refs, mif.concept_urn(old_mid), str(memory["id"]))
    # A resolved destination can be a literal URN that the bundle publishes
    # for another row. File references take precedence over local IDs.
    for mid in destinations:
        refs.setdefault(mid, mid)

    # Refused before anything is written.
    if restore_compiled and compiled_rows and not preserve_ids:
        raise ValueError(
            "compiled records name their source memories by id and cannot be restored under new ids; "
            "keep the ids or leave the compiled records out"
        )
    if preserve_owner:
        for old_mid, memory, _concept_id, _claims in prepared:
            row = memory_rows_by_id.get(old_mid) if old_mid is not None else None
            if row is None or not (row.get("archived_at") or row.get(ARCHIVE_FIELD)):
                continue
            if _body_edited(memory, row):
                # Restored as archived, the edit would be hidden and lost at
                # the next unarchive; restored as live, the archived text would be.
                raise ValueError(
                    f"the concept of archived memory {old_mid!r} was edited; a restore cannot keep both "
                    "texts. Undo the edit, or import without preserving ownership to get the edited text "
                    "as a live memory."
                )

    blocked: set[str] = set()
    protected_names = vault_rows | vault_concepts | {mif.concept_urn(mid) for mid in vault_rows}
    unscoped_protected_names = set(protected_names)
    public_deletions: set[str] = set()
    public_deletion_scopes: dict[str, set[str]] = {}
    deletion_origins: dict[str, set[str | None]] = {}
    native_deletions: dict[str, set[str]] = {}
    for row in tombstones:
        names = _public_deletion_names(row)
        scope_owner = (row.get("scope") or {}).get("owner")
        native_id = str(row["mnemos:id"]) if row.get("mnemos:id") else None
        identities = _deletion_names(row)
        if native_id is not None:
            native_deletions.setdefault(native_id, set()).update(names)
        else:
            public_deletions.update(names)
        for name in identities:
            deletion_origins.setdefault(name, set()).add(native_id)
            if isinstance(scope_owner, str) and scope_owner:
                public_deletion_scopes.setdefault(name, set()).add(scope_owner)
        if is_vault_deletion(row) or _is_vault_namespace(row.get("scope") or {}):
            protected_names.update(identities)
            if not isinstance(scope_owner, str) or not scope_owner:
                unscoped_protected_names.update(identities)
    blocked.update(public_deletions)
    # A file may state another concept id for a memory its deletion records name.
    tombstoned = set(native_deletions)

    memories_inserted = 0
    memories_skipped = 0
    memories_conflicting = 0
    versions_conflicting = 0
    branches_conflicting = 0
    archives_missing = 0
    vectors_left_out = 0
    unreproducible_left_out = 0
    kg_unattached_skipped = 0
    memory_namespace_by_id: dict[str, str] = {}
    inserted_memory_ids: list[str] = []
    kg_inserted = 0
    ver_inserted = 0
    comp_inserted = 0
    deleted_count = 0
    unapplied = 0
    admitted_native: dict[str, str] = {}
    admitted_concepts: dict[str, str] = {}
    # Full and legacy sidecars refer to native rows. Only shareable sidecars
    # replace those references with the published concept names.
    dependent_ids = admitted_concepts if manifest.get("mode") == mif.SHAREABLE else admitted_native
    created: dict[str, dict[str, Any]] = {}
    claims_found: list[tuple[str, str, dict[str, Any]]] = []
    from mnemos.domain.portability.serializers import finite_confidence, token_count
    from mnemos.domain.portability.version_topology import (
        _as_version_uuid,
        branch_head_ids,
        group_first_version,
        live_version_parents,
        main_history_heads,
        may_set_branch_head,
        snapshot_after_cut,
    )

    kg_ids_require_uuid = _repo_requires_uuid_ids(backend.kg_triples)
    version_ids_require_uuid = _repo_requires_uuid_ids(backend.memory_versions)
    if version_ids_require_uuid:
        _spell_version_ids(version_rows, branch_rows)
    pending_memory_updates: list[tuple[str, dict[str, Any]]] = []
    versioned_branch_keys_for_head_rebuild: set[tuple[str, str]] = set()
    parents_omitted = 0

    # Resolve audit configuration once before the loop to avoid repeated overhead
    # on every iteration. This is a performance optimization for large bundles.
    audit_chain_active = False
    session_secret = b""
    if getattr(backend, "audit_chain", None) is not None:
        from mnemos.core.config import get_settings
        from mnemos.workers.audit_sealer import audit_chain_enabled

        if audit_chain_enabled():
            audit_chain_active = True
            session_secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
            if not session_secret:
                raise RuntimeError(
                    "MNEMOS_AUDIT_CHAIN is enabled but session_secret is empty; "
                    "refusing to import without a signing secret (set "
                    "MNEMOS_SESSION_SECRET or unset MNEMOS_AUDIT_CHAIN)."
                )

    root_visibility = VisibilityFilter(
        scope=VisibilityScope.ROOT_BYPASS,
        user_id=None,
        group_ids=(),
        namespace=None,
        exclude_namespaces=(),
    )

    # Check the memory scopes at preflight and hold the transaction's scope
    # fences before taking identity locks, in the same order as a sweep.
    memory_scopes = _import_bundle_scopes(
        [entry[1] for entry in prepared], memory_rows_by_id=memory_rows_by_id,
    )
    await assert_no_active_deletion_for_scopes(backend, memory_scopes)

    # Compiled sources are read after taking the identity locks. Use a
    # current view even when the backend defaults to a transaction snapshot.
    transaction_options = {"isolation": "read_committed"} if compiled_source_ids else {}
    async with backend.transactional(**transaction_options) as tx:
        fenced_scopes = memory_scopes | {
            (row.get("owner_id") or "default", row.get("namespace") or "default") for row in kg_rows
        }
        await assert_no_active_deletion_for_scopes(backend, fenced_scopes, tx=tx)
        # Every source identity in the bundle is held from here to commit, so
        # a deletion of one either finished first, and is seen below, or waits.
        # That covers the id in the file, the id each row is stored under, the
        # memory every dependent row attaches to and each deletion record a
        # restore writes back.
        source_memory_ids = [str(entry[1]["id"]) for entry in prepared] + [entry[0] for entry in prepared if entry[0]]
        unnamed = {entry[2]: caller for entry in prepared if entry[0] is None}
        found_now = await live_memories_by_urn(backend, tx, unnamed, owner_id=caller, public_aliases=public_aliases)
        if any(set(found_now.get(urn, ())) - set(existing.get(urn, ())) for urn in unnamed):
            raise BundleImportConflict(
                "a memory this bundle describes was written while the import was starting; "
                "nothing was imported. Retry the import."
            )
        # Every id a concept without a row id is or was stored under here.
        aliases: dict[str, set[str]] = {
            entry[2]: {
                *existing.get(entry[2], ()),
                concept_memory_id(caller, entry[2]),
                *earlier_concept_memory_ids(caller, caller_namespace, entry[2], str(entry[1].get("content") or "")),
            }
            for entry in prepared
            if entry[0] is None
        }
        for urn, ids in found_now.items():
            if urn in aliases:
                aliases[urn].update(ids)
        for _, memory, urn, _claims in prepared:
            canonical = public_aliases.get(urn)
            if urn in aliases and canonical and canonical != urn:
                aliases[urn].add(concept_memory_id(caller, canonical))
                aliases[urn].update(
                    earlier_concept_memory_ids(caller, caller_namespace, canonical, str(memory.get("content") or ""))
                )
        # The same for a row that brings its id: another importer may have
        # stored the concept under an id derived from its URN.
        aliases.update(
            {
                concept_id: record_aliases(
                    named[concept_id],
                    str(memory.get("namespace") or "default"),
                    concept_id,
                    old_mid,
                    str(memory.get("content") or ""),
                )
                for old_mid, memory, concept_id, _claims in prepared
                if old_mid is not None
            }
        )
        # Copies already here under ids of their own are held as well, so none
        # of them can be deleted unseen while this import runs.
        named_scope = None if preserve_owner else caller
        native_names = {mid: urn for mid, _, urn, _ in prepared if mid is not None}
        held_copies = await live_memories_by_urn(backend, tx, named, owner_id=named_scope, native=native_names)
        for urn, ids in held_copies.items():
            if urn in aliases:
                aliases[urn].update(ids)
        source_memory_ids += [memory_id for ids in aliases.values() for memory_id in ids]
        # ``{record key: concept}``: a deletion of an earlier copy is
        # recognized also when this bundle revises the text, or states another
        # concept, or none.
        named_keys = {
            key: concept_id
            for old_mid, memory, concept_id, _claims in prepared
            if old_mid is not None
            for key in record_keys(named[concept_id], old_mid, str(memory.get("content") or ""))
        }
        # The bundle's own deletion records are read the way the ones already
        # here are: under every id a concept may be stored as, the copies made
        # from it included. ``{concept: ids its deletion is recorded under}``.
        bundle_index = ConceptIndex({**unnamed, **named}, named_keys, native_names, public_aliases)
        removed_by_bundle: dict[str, set[str]] = {}
        bundle_names = unnamed.keys() | named.keys()
        for memory_id in tombstoned:
            for urn in bundle_index.named_by(memory_id) | (native_deletions[memory_id] & bundle_names):
                removed_by_bundle.setdefault(urn, set()).add(memory_id)
        for urn, ids in aliases.items():
            if ids & tombstoned:
                removed_by_bundle.setdefault(urn, set()).update(ids & tombstoned)
        if deletion_origins:
            from functools import lru_cache

            @lru_cache(maxsize=8)
            def incoming_index(owner: str) -> ConceptIndex:
                return public_deletion_index(deletion_origins, owner)

            scoped_index = public_deletion_index((), scopes=public_deletion_scopes)
            for old_mid, memory, urn, _claims in prepared:
                candidates = aliases[urn] | {old_mid, str(memory["id"])}
                indexes = [incoming_index(named.get(urn, caller)), scoped_index]
                if urn in source_owners and source_owners[urn] != named.get(urn, caller):
                    indexes.append(incoming_index(source_owners[urn]))
                names = {urn, public_aliases.get(urn)} & deletion_origins.keys()
                for mid in candidates:
                    if mid:
                        for index in indexes:
                            names.update(index.named_by(mid))
                for name in names:
                    for origin in deletion_origins[name]:
                        if origin is None:
                            blocked.add(urn)
                        else:
                            removed_by_bundle.setdefault(urn, set()).add(origin)
        # Deletion records that do not keep a memory out: see the check below.
        kept_despite: set[str] = set()
        surviving_sources: dict[str, set[str]] = {}
        await lock_memory_identities(
            backend,
            {
                *source_memory_ids,
                *compiled_source_ids,
                *(f"record:{key}" for key in named_keys),
                *(
                    str(row["memory_id"])
                    for row in (*kg_rows, *version_rows, *branch_rows, *compression_rows)
                    if row.get("memory_id") is not None
                ),
                *(str(row["mnemos:id"]) for row in tombstones if row.get("mnemos:id")),
            },
            tx=tx,
        )
        # Inside the write transaction, so a deletion that completes first wins.
        deleted = await deleted_memory_ids(backend, source_memory_ids, tx=tx)
        blocked |= set(await deleted_memories_by_urn(
            backend, tx, unnamed, owner_id=caller, public_aliases=public_aliases
        ))
        blocked |= {concept_id for concept_id in unnamed if aliases[concept_id] & deleted}
        named_removed = await deleted_memories_by_urn(
            backend, tx, named, owner_id=named_scope, records=named_keys, native=native_names
        )
        match_only: set[str] = set()
        for old_mid, memory, concept_id, _claims in prepared:
            if old_mid is None or not (concept_id in named_removed or aliases[concept_id] & deleted):
                continue
            destination = str(memory["id"])
            if await holds_live_memory(backend, tx, [destination], owner_id=named[concept_id]):
                match_only.add(destination)
            else:
                blocked.add(concept_id)
        # Only a main line that will be replayed replaces the first snapshot.
        eligible_history = (
            row for row in version_rows
            if (restore_vault or not _is_vault_namespace(row)) and row.get("state") != "withheld"
        )
        versioned = main_history_heads(eligible_history, "memory_id")
        live_requires_category = not getattr(backend.memories, "supports_null_category", False)
        supports_empty_category = getattr(backend.memories, "supports_empty_category", True)
        version_requires_category = getattr(backend.memory_versions, "requires_category", False)
        category_defaults: set[str] = set()
        unnumbered = {
            (str(row.get("memory_id")), str(row["id"]))
            for row in version_rows
            if row.get("id") and row.get("version_num", 1) in (None, "")
        }
        # When a recorded head has no number, keep any earlier numbered
        # history and start a segment at the restored live row.
        recorded_main_heads: dict[str, str] = {}
        for branch_row in branch_rows:
            mid = str(branch_row.get("memory_id"))
            if (branch_row.get("name") or "main") != "main" or branch_row.get("deleted_at") is not None:
                continue
            head_id = str(branch_row.get("head_version_id"))
            recorded_main_heads[mid] = head_id
            if mid in versioned and (mid, head_id) in unnumbered:
                versioned[mid]["main_head_omitted"] = True
        history_vault_skipped = 0 if restore_vault else sum(1 for row in version_rows if _is_vault_namespace(row))
        if history_vault_skipped:
            # The restore can have a narrower vault scope than the export.
            carried = main_history_heads(version_rows, "memory_id")
            for mid, head in versioned.items():
                if head["version_num"] < carried[mid]["version_num"]:
                    head["main_head_omitted"] = True
        history_required: list[str] = []
        matched_history: dict[str, dict[str, Any]] = {}
        prepared.sort(key=lambda entry: entry[0] in versioned)
        suppressed = False
        edited: set[str] = set()
        edited_rows: set[str | None] = set()
        restore_deletion = getattr(backend.memories, "restore_deletion_record", None)
        tombstones_withheld = 0
        deletion_outcomes = {"inserted": 0, "exists": 0, "live": 0}
        restored_deletions: set[str] = set()
        if preserve_owner and restore_deletion is not None:
            for record in tombstones:
                if not record.get("mnemos:id"):
                    continue
                scope = record.get("scope") or {}
                kind = record.get("kind")
                if not restore_vault and protected_names.intersection(_deletion_names(record)):
                    # Vault text is restored only with consent: the deletion
                    # keeps its identity, not who asked for it or why.
                    if record.get("requestedBy") or record.get("reason"):
                        tombstones_withheld += 1
                    # The designation itself travels on with the record.
                    record = {**record, "requestedBy": None, "reason": None, "source": [VAULT_DELETION_SOURCE]}
                outcome = await restore_deletion(
                    tx,
                    memory_id=str(record["mnemos:id"]),
                    owner_id=scope.get("owner"),
                    namespace=scope.get("namespace"),
                    requested_by=record.get("requestedBy") or "restore",
                    requested_at=record.get("requestedAt") or record.get("deletedAt"),
                    executed_at=record.get("deletedAt"),
                    request_kind=kind if kind in VALID_REQUEST_KINDS else "admin_purge",
                    reason=record.get("reason"),
                    source=deletion_source_entries(record["source"]) if record.get("source") else None,
                )
                deletion_outcomes[outcome] = deletion_outcomes.get(outcome, 0) + 1
                if outcome == "inserted":
                    restored_deletions.add(str(record["mnemos:id"]))

        # ── memories ───────────────────────────────────────────────────
        # Each target scope is probed on this transaction before the first
        # row is written into it.
        for old_mid, concept_memory, concept_id, claims in prepared:
            if not restore_vault and concept_id in vault_concepts:
                vault_memories_skipped += 1
                continue
            mid = str(concept_memory["id"])
            # A trusted backup's native row establishes that a deletion under
            # a distinct ID coexisted with it. Apply destination deletion
            # checks separately from that backup's statement.
            copy_removed = bool(removed_by_bundle.get(concept_id))
            if (
                copy_removed and preserve_owner and preserve_ids and old_mid in memory_rows_by_id
                and (mid in match_only or removed_by_bundle[concept_id] <= restored_deletions)
            ):
                restored_aliases = removed_by_bundle[concept_id] & restored_deletions
                kept_despite |= restored_aliases
                if restored_aliases:
                    surviving_sources[mid] = restored_aliases
                copy_removed = False
            if (
                mid in deleted
                or old_mid in deleted
                or concept_id in blocked
                or {mid, old_mid} & tombstoned
                or copy_removed
            ):
                deleted_count += 1
                continue
            base_row = memory_rows_by_id.get(old_mid) if old_mid is not None else None
            if _body_edited(concept_memory, base_row):
                edited.add(mid)
                edited_rows.add(old_mid)
            if old_mid in versioned and not suppressed:
                await backend.memories.set_suppress_version_snapshot(tx)
                suppressed = True
            memory = _merge_memory_import_row(
                concept_memory,
                base_row,
                citations_projected=citations_projected and old_mid not in sidecar_only,
                restore_vault_citations=restore_vault and concept_id not in loaded_concepts.redacted_vault,
            )
            memory["id"] = mid
            archive = read_archive(base_row or {}) if old_mid not in edited_rows else None
            if old_mid in edited_rows:
                # An edited body is a live memory's text, not an archived one.
                memory.pop("archived_at", None)
            if archive is not None and not preserve_owner:
                # An ordinary import makes a new live memory from the text.
                memory, archive = with_archived_body(memory, archive, memory_id=old_mid), None
            elif archive is None and holds_only_placeholder(memory, old_mid):
                archives_missing += 1
                if not preserve_owner:
                    # There is no text to make a live memory from.
                    continue
            if not preserve_owner:
                memory.pop("archived_at", None)
            if preserve_owner and (is_vault_designated(concept_memory) or is_vault_designated(base_row)):
                # Any copy in the bundle can hold the designation; the merge
                # above keeps the metadata of only one.
                memory["metadata"] = with_vault_designation(
                    memory.pop("metadata_json", None) or memory.get("metadata"),
                    memory.get("namespace"),
                    concept_memory,
                    base_row,
                )
            # Recheck the store claim under the write transaction's lock.
            vector = memory.get("embedding")
            omitted = False
            if vector:
                omitted = not _vector_fits(vector, base_row, vector_width, vector_spaces) or not await admit_vector(
                    backend.memories, tx, checked_vector(vector), _stated_vector_identity(base_row)
                )
            elif vector is None and mid not in edited and base_row:
                # A populated vector field can also fail numeric conversion.
                omitted = bool(base_row.get("embedding"))
            if omitted:
                memory["embedding"] = None
            tags = memory.pop("memory_tags", None)
            if preserve_owner and base_row is not None:
                tags = restored_tags(concept_memory, base_row, getattr(loaded, "tags", {}).get(concept_id))

            # The concept mapping may have left ``embedding_model`` /
            # ``embedding_dim`` keys behind (it strips them in
            # ``_concept_to_memory_row`` but the pure ``import_bundle``
            # path doesn't); the backend doesn't want them as kwargs.
            memory.pop("embedding_model", None)
            memory.pop("embedding_dim", None)
            # Backend-required scalar defaults. Oracle's NUMBER and Db2's
            # DECIMAL columns reach the insert as decimal.Decimal on the
            # engines whose drivers return them; normalize them to int
            # here so the backend's integer-typed columns receive a plain
            # Python int. A non-integral value is refused (raise) rather
            # than rounded, so a corrupt stored value is never silently
            # rewritten on import.
            if preserve_owner:
                if (
                    base_row is not None and "category" in base_row and base_row["category"] is None
                    and concept_id not in loaded_concepts.explicit_categories
                ):
                    # Tags can supply a category for a foreign concept. A native
                    # row with a NULL category keeps its recorded taxonomy.
                    memory["category"] = None
                if memory.get("category") is None and live_requires_category:
                    memory["category"] = "facts"
                    if old_mid is not None:
                        category_defaults.add(old_mid)
                else:
                    memory.setdefault("category", None)
            elif memory.get("category") is None:
                memory["category"] = "facts"
            if memory["category"] == "" and not supports_empty_category:
                memory["category"] = None
            memory.setdefault("namespace", "default")
            memory["permission_mode"] = _int_or_default(memory.get("permission_mode"), "permission_mode", 0)
            memory["quality_rating"] = _int_or_default(memory.get("quality_rating"), "quality_rating", 50)

            metadata = bundle_state.json_dict(_memory_metadata_json(memory))
            if mid != old_mid:
                # Fresh IDs do not participate in the source replica receive state.
                memory.pop("federation_source", None)
                memory.pop("federation_remote_updated", None)
                for key in REPLICA_METADATA_KEYS:
                    metadata.pop(key, None)
                if archive is not None:
                    archived = archive["memory"]
                    archive_metadata = bundle_state.json_dict(archived.get("metadata") or archived.get("metadata_json"))
                    for key in REPLICA_METADATA_KEYS:
                        archive_metadata.pop(key, None)
                    archived.pop("metadata_json", None)
                    archived["metadata"] = archive_metadata
            if not preserve_owner:
                metadata = metadata_for_import(metadata)
            # Replacement is decided below, from every statement in the bundle.
            replaced_by = memory.pop("consolidated_into", None)
            replaced_at = memory.pop("consolidated_at", None)
            record = metadata.get("supersession")
            record = record if isinstance(record, dict) else {}
            native = (
                preserve_owner
                and replaced_by is not None
                and str((memory_rows_by_id.get(old_mid) or {}).get("consolidated_into")) == str(replaced_by)
            )
            if replaced_by is not None:
                stated = {"at": record.get("at") or replaced_at, "reason": record.get("reason")}
                if record.get("by") == replaced_by:
                    stated["actor"] = record.get("actor") if preserve_owner else None
                else:
                    stated = {"consolidation": True, "at": replaced_at}
                    if not native:
                        stated["from"] = "mif-link"
                if native:
                    stated["native"] = True
                target = refs.get(str(replaced_by))
                if target is None and preserve_owner:
                    target = str(replaced_by)
                if target is None:
                    unapplied += 1
                else:
                    claims_found.append((mid, target, stated))
            for old_ref, new_ref, stated in claims:
                if not preserve_owner:
                    # Shareable links and authored links may relate new
                    # memories. Native details belong to a restore.
                    if stated.get("consolidation") or (
                        manifest.get("mode") != mif.SHAREABLE and stated.get("from") != "mif-link"
                    ):
                        continue
                    # Authored links stay in the concept. A generated link
                    # has been removed from it and must be projected again
                    # from the new local relationship on the next export.
                    stated = {"from": "mif-link"} if stated.get("from") == "mif-link" else {}
                old = mid if old_ref is None else refs.get(old_ref)
                new = mid if new_ref is None else refs.get(new_ref)
                if old is None or new is None:
                    unapplied += 1
                else:
                    claims_found.append((old, new, stated))
            verbatim = memory.get("verbatim_content", memory.get("content") or "")
            memory["verbatim_content"] = verbatim
            if not preserve_owner:
                # The same classification an ordinary write gets: it settles
                # the namespace the row is stored in and stamps the markers.
                classified = classify_persisted_text_fields(
                    content=memory.get("content") or "",
                    verbatim_content=verbatim,
                    metadata=metadata,
                    namespace=memory.get("namespace") or "default",
                    classified_at="charon_bundle_import",
                    memory_id=mid,
                )
                memory["namespace"] = classified.namespace
                metadata = classified.metadata
            metadata_json = json.dumps(metadata, ensure_ascii=False)
            scope = (memory.get("owner_id") or "default", memory.get("namespace") or "default")
            memory["owner_id"], memory["namespace"] = scope
            if scope not in fenced_scopes:
                await assert_no_active_deletion_for_scopes(backend, {scope}, tx=tx)
                fenced_scopes.add(scope)
            memory_namespace_by_id[mid] = scope[1]
            first_group = memory.get("group_id") if preserve_owner and not suppressed else None
            heads_before = await branch_head_ids(backend, tx, mid) if first_group else set()

            try:
                insert_result = await backend.memories.insert_memory(
                    tx,
                    memory_id=mid,
                    content=memory.get("content") or "",
                    category=memory["category"],
                    subcategory=memory.get("subcategory"),
                    metadata_json=metadata_json,
                    quality_rating=memory["quality_rating"],
                    owner_id=memory.get("owner_id") or "default",
                    namespace=memory.get("namespace") or "default",
                    permission_mode=memory["permission_mode"],
                    source_model=memory.get("source_model"),
                    source_provider=memory.get("source_provider"),
                    source_session=memory.get("source_session"),
                    source_agent=memory.get("source_agent"),
                    verbatim_content=verbatim,
                    embedding=memory.get("embedding"),
                    created=_parse_datetime(memory.get("created"), field="created"),
                    updated=_parse_datetime(memory.get("updated"), field="updated"),
                )
                duplicate = not memory_insert_succeeded(insert_result)
            except Exception as exc:  # noqa: BLE001 — see below
                # Idempotent re-import: a pre-existing row is fine. The
                # backend raises DuplicateMemoryError, but some backends
                # use a different signal — anything that clearly indicates
                # "row already exists" counts as a skip.
                if not _is_duplicate_memory_error(exc):
                    raise
                duplicate = True
            if not duplicate and mid in match_only:
                raise BundleImportConflict("Existing destination changed during import. Retry the import.")
            if duplicate:
                memories_skipped += 1
                # Only an authorized restore may write against a row that was
                # already here, and only when it is the row the bundle holds.
                if preserve_owner:
                    stated_row = {**memory, "group_id": memory.get("group_id")}
                    if not await _same_stored_memory(backend, tx, mid, stated_row) or (
                        archive is not None
                        and not same_archived_text((await fetch_archives(backend, tx, [mid])).get(mid), archive)
                    ):
                        memories_conflicting += 1
                        continue
                else:
                    continue

            admitted_concepts[concept_id] = mid
            if old_mid is not None:
                admitted_native[old_mid] = mid
            state = {
                "namespace": memory.get("namespace"),
                "metadata": metadata,
                "memory": memory,
                "native_row": base_row if preserve_owner else None,
                "archive": archive,
                "edited_since_archived": not is_archive_stub(old_mid, memory.get("content")),
            }
            if duplicate:
                if old_mid in versioned:
                    matched_history[mid] = state
                continue
            if omitted:
                vectors_left_out += 1
                live = {**memory, "metadata": metadata}
                if archive is not None:
                    live = with_archived_body(live, archive, memory_id=old_mid)
                if holds_only_placeholder(live, old_mid) or not embeddable_text(live).strip():
                    if discard_unreproducible is not True:
                        raise ValueError(
                            "A bundle vector cannot be stored and its memory has no text for backfill. "
                            "Pass discard_unreproducible=True to import without that vector."
                        )
                    unreproducible_left_out += 1
            created[mid] = state
            if first_group:
                # The insert recorded the first version; the row's group
                # follows below and leaves that version as it is.
                await group_first_version(backend, tx, mid, first_group, before=heads_before)
            memories_inserted += 1
            inserted_memory_ids.append(mid)
            if suppressed:
                history_required.append(mid)
            await _restore_embedding_identity(backend, tx, mid, memory.get("embedding"), base_row)
            if tags:
                replace_tags = getattr(backend.memories, "replace_memory_tags", None)
                cleaned = list(dict.fromkeys(str(tag).strip() for tag in tags if str(tag).strip()))
                if replace_tags is not None and cleaned:
                    await replace_tags(tx, mid, cleaned)
            update_fields = {
                key: memory[key] for key in _MEMORY_POST_INSERT_UPDATE_KEYS if key in memory and memory[key] is not None
            }
            if update_fields:
                if memory.get("updated") is not None:
                    update_fields["updated"] = memory["updated"]
                pending_memory_updates.append((mid, update_fields))

        # ── lineage and replacement (every memory exists now) ──────────
        restore_lineage = getattr(backend.memories, "restore_memory_lineage", None)
        if preserve_owner and restore_lineage is not None:
            for mid, state in created.items():
                memory = state["memory"]
                sources = [refs.get(item, item) for item in mif.source_ids(memory)]
                lineage = (memory.get("prov_kind"), memory.get("morpheus_run_id"), memory.get("federation_source"))
                if sources or any(value is not None for value in lineage):
                    await restore_lineage(
                        tx,
                        mid,
                        provenance=lineage[0],
                        morpheus_run_id=lineage[1],
                        source_memory_ids=sources,
                        federation_source=lineage[2],
                    )
                if memory.get("federation_remote_updated") is not None:
                    await backend.memories.restore_memory_state(
                        tx, mid, {"federation_remote_updated": memory["federation_remote_updated"]}
                    )

        # Outside a restore, only memories this import created are related.
        applicable = dict(created)
        if preserve_owner and fetch_row is not None:
            for new in {new for old, new, _ in claims_found if old in created and new not in created}:
                stored = await fetch_row(tx, new)
                if stored is None or _row_get(stored, "id") != new or _row_get(stored, "deleted_at") is not None:
                    continue
                owner, ns = _row_get(stored, "owner_id"), _row_get(stored, "namespace")
                if owner and ns and (restore_vault or not is_vault_designated(stored)):
                    applicable[new] = {"namespace": ns, "memory": {"owner_id": owner}}
        accepted, refused = bundle_state.resolve_replacements(claims_found, applicable)
        unapplied += refused
        replacements = dict(pending_memory_updates)
        for old, (new, stated) in accepted.items():
            if old not in created:
                continue
            fields = replacements.setdefault(old, {})
            fields["consolidated_into"] = new
            if stated.get("at"):
                fields["consolidated_at"] = stated["at"]
            if not stated.get("consolidation"):
                metadata = dict(created[old]["metadata"])
                metadata["supersession"] = {
                    "by": new,
                    "at": stated.get("at"),
                    "reason": stated.get("reason"),
                    "actor": stated.get("actor"),
                    **({"from": stated["from"]} if stated.get("from") else {}),
                }
                fields["metadata"] = json.dumps(metadata, ensure_ascii=False)
                created[old]["metadata"] = metadata

        for mid, update_fields in replacements.items():
            for name in ("archived_at", "updated", "consolidated_at"):
                if name in update_fields:
                    update_fields[name] = _parse_datetime(update_fields[name], field=name)
            await backend.memories.update_memory(
                tx,
                mid,
                visibility=root_visibility,
                fields=update_fields,
            )

        for mid, state in created.items():
            if state["archive"] is not None:
                await backend.memories.restore_memory_archive(
                    tx, mid, state["archive"], keep_text=state["edited_since_archived"]
                )
                if not state["edited_since_archived"]:
                    # The row now holds the placeholder of its own id, which
                    # may differ from the bundle's.
                    state["memory"]["content"] = f"{ARCHIVE_CONTENT_PREFIX}{mid}"
            # The entry records the row as this import leaves it, so it is
            # written after the updates above. It is outside any handler for
            # duplicate rows: in ``required`` mode a failure rolls back the
            # entire import, in ``on`` mode the savepoint isolates the audit SQL.
            if audit_chain_active:
                memory = state["memory"]
                await _write_charon_import_audit_entry(
                    backend,
                    tx,
                    memory_id=mid,
                    content=memory.get("content") or "",
                    category=memory["category"],
                    subcategory=memory.get("subcategory"),
                    metadata=state["metadata"],
                    embedding=None,
                    writer_id=memory.get("owner_id") or "default",
                )

        # ── KG triples sidecar ─────────────────────────────────────────
        for row in kg_rows:
            if not restore_vault and _is_vault_namespace(row):
                continue
            memory_id = row.get("memory_id")
            if memory_id is not None:
                memory_id = dependent_ids.get(str(memory_id))
                if memory_id is None:
                    continue
                if not preserve_owner:
                    # The row follows its memory into the namespace
                    # classification settled on.
                    row["namespace"] = memory_namespace_by_id.get(memory_id, row.get("namespace"))
            elif not import_unattached_kg:
                kg_unattached_skipped += 1
                continue
            subject = str(row.get("subject") or "")
            obj = str(row.get("object") or "")
            if memory_id is not None and not preserve_owner:
                # The row belongs to the memory this import created, so its id
                # is derived from that memory: importing the same bundle again
                # finds the same row, and another caller's copy has its own.
                triple_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"mnemos:kg:{memory_id}:{row['id']}"))
            else:
                triple_id = _sidecar_id_for_insert(
                    row["id"],
                    preserve_ids=preserve_ids,
                    requires_uuid=kg_ids_require_uuid,
                    new_id=lambda: _new_kg_triple_id(requires_uuid=kg_ids_require_uuid),
                )
            status = await backend.kg_triples.insert_kg_triple(
                tx,
                triple_id=triple_id,
                subject=dependent_ids.get(subject, subject),
                predicate=row.get("predicate") or "",
                obj=dependent_ids.get(obj, obj),
                subject_type=row.get("subject_type"),
                object_type=row.get("object_type"),
                valid_from=_parse_datetime(row.get("valid_from"), field="valid_from"),
                valid_until=_parse_datetime(row.get("valid_until"), field="valid_until"),
                memory_id=memory_id,
                confidence=finite_confidence(row.get("confidence")),
                created=_parse_datetime(row.get("created"), field="created"),
                owner_id=row.get("owner_id") or "default",
                namespace=row.get("namespace") or "default",
            )
            if memory_insert_succeeded(status):
                kg_inserted += 1

        # ── memory versions sidecar ────────────────────────────────────
        new_segments: set[str] = set()
        legacy_segments = 0
        for old_mid, head in versioned.items():
            mid = dependent_ids.get(old_mid)
            if mid is None:
                continue
            # A repeat restore uses the same segment when checking the stored head.
            state = created.get(mid) or matched_history.get(mid)
            if state is None:
                continue
            row = {**state["memory"], "metadata": state["metadata"]}
            native = state["native_row"]
            if native and "category" in native:
                if native["category"] is None and live_requires_category:
                    native = {**native, "category": "facts"}
                elif native["category"] == "" and not supports_empty_category:
                    native = {**native, "category": None}
            changed = mid in edited or (
                native and not state["archive"] and all(key in native for key in VERSIONED_COLUMNS)
                and not same_versioned_fields(native, {key: row.get(key) for key in VERSIONED_COLUMNS})
            )
            omitted_head = head.get("main_head_omitted") is True
            legacy_diverged = False
            if legacy_sqlite_history and native and not state["archive"] and not (omitted_head or changed):
                legacy_head = head
                if head.get("category") == "" and not supports_empty_category:
                    legacy_head = {**head, "category": None}
                elif head.get("category") is None and (version_requires_category or old_mid in category_defaults):
                    legacy_head = {**head, "category": "facts"}
                legacy_diverged = (
                    all(key in native and key in legacy_head for key in VERSIONED_COLUMNS)
                    and not same_versioned_fields(native, legacy_head)
                )
            if not (omitted_head or changed or legacy_diverged):
                continue
            snapshot = snapshot_after_cut(old_mid, head, row)
            if mid in matched_history:
                # Recognize a segment from a previous restore. An existing memory
                # may already represent this state in its own history.
                if await backend.memory_versions.fetch_memory_version_by_id(tx, snapshot["id"]) is None:
                    continue
            version_rows.append({"memory_id": old_mid, **snapshot})
            new_segments.add(mid)
            if legacy_diverged and mid in created:
                legacy_segments += 1
        versions = []
        version_id_map: dict[str, str] = {}
        version_memory: dict[str, str] = {}
        unnumbered_skipped = 0
        for row in _parents_first(version_rows):
            if not restore_vault and _is_vault_namespace(row):
                continue
            source_id = str(row.get("memory_id"))
            memory_id = dependent_ids.get(source_id)
            if memory_id is None or row.get("state") == "withheld" or row.get("id") is None:
                continue
            if (source_id, str(row["id"])) in unnumbered:
                # A version without a number has no place in a branch; giving
                # it one here could collide with a numbered version.
                unnumbered_skipped += 1
                continue
            old_version = str(row["id"])
            if row.get("category") == "" and not supports_empty_category:
                row = {**row, "category": None}
            if row.get("category") is None:
                head_id = (
                    recorded_main_heads.get(source_id) if recorded_branches
                    else str(versioned.get(source_id, {}).get("id"))
                )
                if version_requires_category or (
                    source_id in category_defaults and head_id == old_version
                ):
                    row = {**row, "category": "facts"}
            if manifest.get("mode") == mif.SHAREABLE:
                # A shareable bundle carries neither labels nor reusable ids.
                new_version = bundle_state.derived_version_id(memory_id, old_version)
                row = {**row, "commit_hash": bundle_state.derived_commit(memory_id, old_version)}
            elif preserve_ids and version_ids_require_uuid:
                # Derived from the id, so a repeated restore finds its own rows.
                new_version = _as_version_uuid(old_version)
            else:
                new_version = _sidecar_id_for_insert(
                    old_version,
                    preserve_ids=preserve_ids,
                    requires_uuid=version_ids_require_uuid,
                    new_id=_new_version_id,
                )
            if row.get("commit_hash") is None and getattr(backend.memory_versions, "requires_commit_hash", False):
                row = {**row, "commit_hash": required_version_commit(memory_id, new_version)}
            version_id_map[old_version] = new_version
            version_memory[new_version] = memory_id
            versions.append((memory_id, old_version, row))
        # A version can belong to a scope its memory has since left. A refusal
        # rolls back everything written above.
        await assert_no_active_deletion_for_scopes(
            backend,
            {(row.get("owner_id") or "default", row.get("namespace") or "default") for _mid, _old, row in versions},
            tx=tx,
        )

        conflicting_versions: set[str] = set()
        accepted_versions: set[str] = set()
        # Only history this import replays; a row left out is no parent.
        bundle_versions = {old_version for _memory_id, old_version, _row in versions}
        # The newest version of each branch that is in place as the bundle has it.
        restored_heads: dict[tuple[str, str], tuple[int, str]] = {}
        ambiguous_heads: set[tuple[str, str]] = set()
        withheld = {str(row.get("id")) for row in version_rows if row.get("state") == "withheld"}

        def _mapped_version_ref(value: Any) -> str | None:
            if value is None:
                return None
            ref = str(value)
            mapped = version_id_map.get(ref)
            if mapped is not None:
                return mapped
            if version_ids_require_uuid:
                # A version restored earlier under this id got the derived one.
                if preserve_ids and manifest.get("mode") != mif.SHAREABLE:
                    return _as_version_uuid(ref)
                return ref if _is_valid_uuid(ref) else None
            return ref

        lookup_states = getattr(backend.memory_versions, "fetch_version_parent_states", None)
        parent_states = {}
        if lookup_states is not None and versions:
            wanted_parents = {
                ref
                for _, _, row in versions
                for value in (row.get("parent_version_id"), *_coerce_merge_parents(row.get("merge_parents")))
                if value and (ref := _mapped_version_ref(value)) is not None
            }
            if wanted_parents:
                parent_states = await lookup_states(tx, sorted(wanted_parents))

        async def _foreign_version(version_id: str | None, memory_id: str) -> bool:
            """Whether a referenced version is known and is not a live version of ``memory_id``."""
            if version_id is None:
                return False
            if version_id in parent_states and parent_states[version_id] != memory_id:
                return True
            if version_id in version_memory:
                return version_memory[version_id] != memory_id
            fetch_version = getattr(backend.memory_versions, "fetch_memory_version_by_id", None)
            if fetch_version is None or await fetch_version(tx, version_id) is None:
                return False
            return (await live_version_parents(backend, tx, [version_id])).get(version_id) != memory_id

        async def _held(value: Any, memory_id: str, omitted: set[str]) -> bool:
            """Whether a parent is in the bundle or stored here."""
            nonlocal parents_omitted
            ref = _mapped_version_ref(value)
            if ref in parent_states and parent_states[ref] != memory_id:
                # Keep the reference for the conflict check, including when
                # the parent was withheld by the exporter.
                return True
            if str(value) in withheld:
                parents_omitted += 1
                return False
            if str(value) in bundle_versions or ref in parent_states:
                return True
            if lookup_states is not None and str(value) in omitted:
                parents_omitted += 1
                return False
            fetch_version = getattr(backend.memory_versions, "fetch_memory_version_by_id", None)
            if fetch_version is None or (ref is not None and await fetch_version(tx, ref) is not None):
                return True
            # An export limited to a scope, or a vault row left out, cuts
            # earlier history. The history restored here starts after the cut.
            parents_omitted += 1
            return False

        for memory_id, old_version, row in versions:
            stated_parents = [row.get("parent_version_id"), *_coerce_merge_parents(row.get("merge_parents"))]
            if any(parent and str(parent) in conflicting_versions for parent in stated_parents):
                # Its history would continue from a row that is not the one
                # the bundle describes.
                conflicting_versions.add(old_version)
                version_id_map.pop(old_version, None)
                versions_conflicting += 1
                continue
            omitted = {str(item) for item in row.get("omitted_parents") or ()}
            merge_parents = [
                mapped_parent
                for parent in _coerce_merge_parents(row.get("merge_parents"))
                if await _held(parent, memory_id, omitted) and (mapped_parent := _mapped_version_ref(parent))
            ]
            parent_version_id = row.get("parent_version_id")
            if parent_version_id and await _held(parent_version_id, memory_id, omitted):
                parent_version_id = _mapped_version_ref(parent_version_id)
            else:
                parent_version_id = None
            foreign = [ref for ref in (parent_version_id, *merge_parents) if await _foreign_version(ref, memory_id)]
            if foreign:
                conflicting_versions.add(old_version)
                version_id_map.pop(old_version, None)
                versions_conflicting += 1
                continue
            branch = str(row.get("branch") or "main")
            status = await backend.memory_versions.insert_memory_version(
                tx,
                version_id=version_id_map[old_version],
                memory_id=memory_id,
                version_num=_int_or_default(row.get("version_num"), "version_num", 1),
                content=row.get("content") or "",
                category=row.get("category"),
                subcategory=row.get("subcategory"),
                metadata_json=_json_metadata(row.get("metadata")),
                verbatim_content=row.get("verbatim_content"),
                owner_id=row.get("owner_id") or "default",
                namespace=row.get("namespace"),
                permission_mode=_int_or_default(row.get("permission_mode"), "permission_mode", None),
                source_model=row.get("source_model"),
                source_provider=row.get("source_provider"),
                source_session=row.get("source_session"),
                source_agent=row.get("source_agent"),
                snapshot_at=_parse_datetime(row.get("snapshot_at"), field="snapshot_at"),
                snapshot_by=row.get("snapshot_by"),
                change_type=row.get("change_type"),
                commit_hash=row.get("commit_hash"),
                parent_version_id=parent_version_id,
                branch=branch,
                merge_parents=merge_parents,
                group_id=(row.get("group_id") or None) if preserve_owner else None,
            )
            if not memory_insert_succeeded(status) and not await _same_stored_version(
                backend,
                tx,
                version_id_map[old_version],
                {
                    **row,
                    "memory_id": memory_id,
                    "branch": branch,
                    "parent_version_id": parent_version_id,
                    "merge_parents": merge_parents,
                    "owner_id": row.get("owner_id") or "default",
                },
                compare_group=preserve_owner,
            ):
                conflicting_versions.add(old_version)
                version_id_map.pop(old_version, None)
                versions_conflicting += 1
                continue
            versioned_branch_keys_for_head_rebuild.add((memory_id, branch))
            accepted_versions.add(version_id_map[old_version])
            key = (memory_id, branch)
            number = _int_or_default(row.get("version_num"), "version_num", 1)
            prior = restored_heads.get(key)
            if prior is None or number > prior[0]:
                restored_heads[key] = (number, version_id_map[old_version])
                ambiguous_heads.discard(key)
            elif number == prior[0] and version_id_map[old_version] != prior[1]:
                ambiguous_heads.add(key)
            if memory_insert_succeeded(status):
                ver_inserted += 1
                if preserve_owner and not row.get("group_id"):
                    # The snapshot had no group, whether the bundle says so or
                    # leaves the column out. The store fills a missing group
                    # from the live memory, so put the recorded state back.
                    await backend.memory_versions.restore_memory_version_group(
                        tx, version_id=version_id_map[old_version], group_id=None
                    )

        async def _may_move_branch(memory_id: str, name: str, head: str) -> bool:
            """A memory that was here before keeps a branch that is ahead or has diverged."""
            nonlocal branches_conflicting
            if memory_id in created:
                state = created[memory_id]
                if name == "main" and not state["archive"] and not await _head_matches_memory(
                    backend, tx, memory_id, head
                ):
                    raise BundleImportConflict(f"Restored main head differs from memory {memory_id!r}")
                return True
            move, conflict = await may_set_branch_head(backend, tx, memory_id=memory_id, name=name, head=head)
            if move and name == "main" and not await _head_matches_memory(backend, tx, memory_id, head):
                # The live memory is left as it is, so main stays with it.
                move, conflict = False, 1
            branches_conflicting += conflict
            return move

        # A branch inventory is authoritative even when it is empty. Only
        # older bundles without one infer heads from numbered history.
        if recorded_branches:
            versioned_branch_keys_for_head_rebuild.intersection_update((mid, "main") for mid in new_segments)
            named_main = {
                dependent_ids.get(str(row.get("memory_id")))
                for row in branch_rows
                if (row.get("name") or "main") == "main" and row.get("deleted_at") is None
            }
            history_required = [
                mid for mid in history_required
                if mid in named_main or mid in new_segments or (mid, "main") not in restored_heads
            ]
        restore_branch = getattr(getattr(backend, "memory_branches", None), "restore_memory_branch", None)
        if restore_branch is not None:
            for row in branch_rows:
                memory_id = dependent_ids.get(str(row.get("memory_id")))
                head = version_id_map.get(str(row.get("head_version_id")))
                if memory_id is None or row.get("name") is None:
                    continue
                name = str(row["name"] or "main")
                if row.get("deleted_at") is not None:
                    versioned_branch_keys_for_head_rebuild.discard((memory_id, name))
                    continue
                if name == "main" and memory_id in new_segments:
                    continue
                if str(row.get("head_version_id")) in conflicting_versions and memory_id not in created:
                    # The recorded head was refused; an older version is not
                    # put in its place.
                    versioned_branch_keys_for_head_rebuild.discard((memory_id, name))
                    branches_conflicting += 1
                    continue
                if head is None:
                    continue
                if (memory_id, name) not in versioned_branch_keys_for_head_rebuild and not (
                    # A new branch may start at a commit of another one.
                    memory_id in created or head in accepted_versions
                ):
                    continue
                versioned_branch_keys_for_head_rebuild.discard((memory_id, name))
                if version_memory.get(head) != memory_id:
                    branches_conflicting += 1
                    continue
                if not await _may_move_branch(memory_id, name, head):
                    continue
                await restore_branch(
                    tx,
                    memory_id=memory_id,
                    name=name,
                    head_version_id=head,
                    created_by=row.get("created_by"),
                    created_at=_parse_datetime(row.get("created_at"), field="created_at"),
                )

        for memory_id, branch in sorted(versioned_branch_keys_for_head_rebuild):
            if (memory_id, branch) in ambiguous_heads:
                raise BundleImportConflict(f"Branch {branch!r} of {memory_id} needs an explicit head")
            _number, head_version_id = restored_heads[(memory_id, branch)]
            if not await _may_move_branch(memory_id, branch, head_version_id):
                continue
            await backend.memory_branches.upsert_memory_branch_head(
                tx,
                memory_id=memory_id,
                branch=branch,
                head_version_id=head_version_id,
            )

        # A memory written with the first snapshot turned off must have got a
        # history from the bundle.
        head_checks = getattr(backend.memories, "fetch_memory_head_checks", None)
        if history_required and head_checks is not None:
            checks = await head_checks(tx, history_required)
            headless = sorted(str(row["id"]) for row in checks if row["head_content"] is None)
            if headless:
                raise BundleImportConflict(
                    f"the bundle's history could not be replayed for {len(headless)} new memory row(s), "
                    f"first {headless[0]!r}; nothing was imported."
                )

        # ── compression sidecar ────────────────────────────────────────
        for row in compression_rows:
            if not restore_vault and _is_vault_namespace(row):
                continue
            memory_id = dependent_ids.get(str(row.get("memory_id")))
            if memory_id is None:
                continue
            if memory_id in edited:
                continue
            status = await backend.compression.insert_compressed_variant(
                tx,
                memory_id=memory_id,
                owner_id=row.get("owner_id") or "default",
                # Candidates do not travel; a reference to one would dangle.
                winner_candidate_id=None,
                engine_id=row.get("engine_id") or "unknown",
                engine_version=row.get("engine_version"),
                compressed_content=compressed_content_for_import(
                    row.get("compressed_content"),
                    trusted_restore=preserve_owner,
                    namespace=memory_namespace_by_id.get(memory_id) or row.get("namespace") or "default",
                    classified_at="charon_bundle_import",
                    memory_id=memory_id,
                ),
                compressed_tokens=token_count(row.get("compressed_tokens")),
                compression_ratio=finite_confidence(row.get("compression_ratio")),
                quality_score=finite_confidence(row.get("quality_score")),
                composite_score=finite_confidence(row.get("composite_score")),
                scoring_profile=row.get("scoring_profile"),
                judge_model=row.get("judge_model"),
                selected_at=_parse_datetime(row.get("selected_at"), field="selected_at"),
            )
            if memory_insert_succeeded(status):
                comp_inserted += 1

        # ── compiled records ───────────────────────────────────────────
        if restore_compiled and compiled_rows:
            deleted_names = blocked | deletion_origins.keys()
            for old_mid, memory, urn, _claims in prepared:
                names = aliases[urn] | {urn, str(memory["id"])}
                if old_mid is not None:
                    names.update((old_mid, mif.concept_urn(old_mid)))
                if urn in blocked or old_mid in tombstoned or (
                    urn in removed_by_bundle and str(memory["id"]) not in surviving_sources
                ):
                    deleted_names.update(names)
                if protected_names.intersection(names):
                    protected_names.update(names)

            async def live_memory_ids(tx_: Any, ids: Sequence[str]) -> set[str]:
                found: set[str] = set()
                for chunk in _chunks(list(ids), 500):
                    found |= {
                        str(item)
                        for item in await backend.memories.fetch_visible_export_memory_ids(
                            tx_,
                            memory_ids=list(chunk),
                            effective_owner=None,
                            effective_ns=None,
                            include_secrets=restore_vault,
                        )
                    }
                if found:
                    found -= await deleted_memory_ids(backend, found, tx=tx_, current=True)
                return found

            source_deletion_exceptions = {}
            for mid, kept in surviving_sources.items():
                names = kept | {mif.concept_urn(origin) for origin in kept}
                names.update(name for origin in kept for name in native_deletions[origin])
                source_deletion_exceptions[mid] = {name for name in names if deletion_origins[name] <= kept}
            compiled_counts = await compiled_state.restore_compiled(
                backend,
                tx,
                compiled_rows,
                compiled_audit_rows,
                live_memory_ids=live_memory_ids,
                restored_sources=restored_compiled_sources,
                accept_unattested=accept_unattested_compiled,
                restore_vault=restore_vault,
                includes_unredacted_vault=states_unredacted_vault(manifest),
                bundled_memory_ids=memory_rows_by_id.keys(),
                protected_source_ids=protected_names,
                deleted_source_ids=deleted_names,
                source_deletion_scopes=public_deletion_scopes,
                unscoped_protected_names=unscoped_protected_names,
                source_deletion_exceptions=source_deletion_exceptions,
                parse_time=lambda value: _parse_datetime(value, field="compiled record time"),
            )
            if restored_compiled_sources:
                from mnemos.domain.portability.archives import read_protected_memories

                still_live = await live_memory_ids(tx, sorted(restored_compiled_sources))
                checked = await read_protected_memories(backend, tx, still_live)
                if restored_compiled_sources.keys() - still_live or any(
                    row is None or (
                        compiled_state.source_is_protected(row, protected) and not restored_compiled_sources[mid]
                    )
                    for mid, (row, protected) in checked.items()
                ):
                    raise BundleImportConflict("A compiled source changed during restore. Retry the import.")

        # Both identities of every memory this import wrote or attached rows
        # to: the id in the bundle and the id the row is stored under.
        written_concepts = {urn: owner for urn, owner in unnamed.items() if urn in admitted_concepts}
        written_identities = {*inserted_memory_ids, *admitted_native, *admitted_concepts.values()}
        written_identities |= written_concepts.keys() - public_aliases.keys()
        written_identities |= {memory_id for urn in written_concepts for memory_id in aliases[urn]}
        if written_identities:
            # A deletion that completed while this import was running is
            # honored: the log is read again as of now, after the inserts, and
            # a hit rolls the whole import back.
            overlapping = await deleted_memory_ids(backend, written_identities, tx=tx, current=True)
            overlapping |= set(
                (await deleted_memories_by_urn(
                    backend, tx, written_concepts, owner_id=caller, current=True, public_aliases=public_aliases
                )).values()
            )
            # Only the deletion records this import let a memory past, each
            # for the reason given there, are set aside; any other one that
            # names what was written is an overlap like a deletion made now.
            written_named = {urn: owner for urn, owner in named.items() if urn in admitted_concepts}
            named_now = await deleted_memories_by_urn(
                backend, tx, written_named, owner_id=named_scope, current=True, records=named_keys, native=native_names
            )
            overlapping |= {
                memory_id
                for urn, memory_id in named_now.items()
                if named_removed.get(urn) != memory_id and memory_id not in kept_despite
            }
            written_aliases = {item for urn, ids in aliases.items() if urn in admitted_concepts for item in ids}
            overlapping |= (
                await deleted_memory_ids(backend, written_aliases, tx=tx, current=True) - deleted - kept_despite
            )
            if overlapping:
                raise BundleImportConflict(
                    f"import overlapped a deletion of {len(overlapping)} memory row(s) it was writing; "
                    "nothing was imported. Retry the import."
                )

    report = {
        "memories_inserted": memories_inserted,
        "memories_skipped": memories_skipped,
        "kg_triples_inserted": kg_inserted,
        "memory_versions_inserted": ver_inserted,
        "compressed_variants_inserted": comp_inserted,
    }
    if memories_conflicting:
        report["memories_conflicting"] = memories_conflicting
    if versions_conflicting:
        report["memory_versions_conflicting"] = versions_conflicting
    if parents_omitted:
        report["version_parents_omitted"] = parents_omitted
    if tombstones_withheld:
        report["deletion_record_text_withheld"] = tombstones_withheld
    for outcome, key in (
        ("inserted", "deletion_records_restored"),
        ("exists", "deletion_records_existing"),
        # The id is still held by a live memory or one in its grace period.
        ("live", "deletion_records_conflicting"),
    ):
        if deletion_outcomes[outcome]:
            report[key] = deletion_outcomes[outcome]
    if getattr(loaded_concepts, "empty_skipped", None):
        report["empty_concepts_skipped"] = len(loaded_concepts.empty_skipped)
    if history_vault_skipped:
        report["vault_versions_skipped"] = history_vault_skipped
    if unnumbered_skipped:
        report["unnumbered_versions_skipped"] = unnumbered_skipped
    if legacy_segments:
        report["legacy_main_segments_started"] = legacy_segments
    if branches_conflicting:
        report["memory_branches_conflicting"] = branches_conflicting
    if archives_missing:
        report["archives_missing"] = archives_missing
    if vectors_left_out:
        report["embeddings_left_out"] = vectors_left_out
    if unreproducible_left_out:
        report["unreproducible_embeddings_left_out"] = unreproducible_left_out
    if deleted_count:
        report["memories_deleted_skipped"] = deleted_count
    if unapplied:
        report["supersessions_unapplied"] = unapplied
    if vault_memories_skipped:
        report["vault_memories_skipped"] = vault_memories_skipped
    if kg_unattached_skipped:
        report["kg_triples_unattached_skipped"] = kg_unattached_skipped
    if version_rows_not_replayed:
        report["memory_versions_not_replayed"] = version_rows_not_replayed
    if compiled_rows and not restore_compiled:
        report["compiled_records_not_restored"] = len(compiled_rows)
    report.update(compiled_counts)
    return report


_is_duplicate_memory_error = is_duplicate_memory_error


async def _same_stored_memory(backend: Any, tx: Any, memory_id: str, stated: dict[str, Any]) -> bool:
    """Whether the stored row is the memory the bundle states under this id.

    The proposed row includes the defaults used by the insert. Every access
    field must be known, including an explicitly empty group.
    """
    stored = await backend.memories.fetch_memory_by_id(tx, memory_id)
    if stored is None or _row_get(stored, "id") != memory_id:
        return False
    if str(_row_get(stored, "content") or "") != str(stated.get("content") or ""):
        return False
    if is_vault_designated(stored) != is_vault_designated(stated):
        return False
    for field in ("owner_id", "namespace"):
        if not stated.get(field) or _row_get(stored, field) != stated[field]:
            return False
    if stated.get("permission_mode") is None or _int_or_default(
        _row_get(stored, "permission_mode"), "permission_mode", None
    ) != _int_or_default(stated["permission_mode"], "permission_mode", None):
        return False
    missing = object()
    group = _row_get(stored, "group_id", missing)
    return "group_id" in stated and group is not missing and (group or None) == (stated["group_id"] or None)


async def _head_matches_memory(backend: Any, tx: Any, memory_id: str, version_id: str) -> bool:
    """Whether a version holds the versioned fields of the live memory."""
    fetch = getattr(backend.memory_versions, "fetch_memory_version_by_id", None)
    if fetch is None:
        return True
    head = await fetch(tx, version_id)
    live = await backend.memories.fetch_memory_by_id(tx, memory_id)
    if head is None or live is None:
        return False
    return same_versioned_fields(live, head)


async def _same_stored_version(
    backend: Any, tx: Any, version_id: str, stated: dict[str, Any], *, compare_group: bool
) -> bool:
    """Whether the stored version row is the snapshot the bundle states under this id."""
    from mnemos.domain.portability.version_topology import live_version_parents

    fetch = getattr(backend.memory_versions, "fetch_memory_version_by_id", None)
    stored = await fetch(tx, version_id) if fetch is not None else None
    if stored is None:
        return False
    # A snapshot keeps its own vault designation, apart from its memory's.
    if is_vault_designated(stored) != is_vault_designated(stated):
        return False
    expected = {
        "owner_id": stated["owner_id"],
        "namespace": stated.get("namespace"),
        "permission_mode": _int_or_default(stated.get("permission_mode"), "permission_mode", 600),
        "content": stated.get("content") or "",
        "category": stated.get("category"),
        "subcategory": stated.get("subcategory"),
        "metadata": _json_metadata(stated.get("metadata")),
        "verbatim_content": stated.get("verbatim_content"),
    }
    if not same_versioned_fields(stored, expected):
        return False
    # A deleted version keeps its row; no history can continue from it.
    if (await live_version_parents(backend, tx, [version_id])).get(version_id) != stated["memory_id"]:
        return False
    if _int_or_default(_row_get(stored, "version_num"), "version_num", 1) != _int_or_default(
        stated.get("version_num"), "version_num", 1
    ):
        return False
    for field in ("memory_id", "commit_hash", "parent_version_id"):
        if field == "commit_hash" and stated.get(field) is None:
            continue
        left, right = _row_get(stored, field), stated.get(field)
        if (str(left) if left else None) != (str(right) if right else None):
            return False
    if (_row_get(stored, "branch") or "main") != stated["branch"]:
        return False
    if [str(item) for item in _coerce_merge_parents(_row_get(stored, "merge_parents"))] != [
        str(item) for item in stated["merge_parents"]
    ]:
        return False
    if not compare_group:
        return True
    groups = await backend.memory_versions.fetch_memory_version_groups(tx, [version_id])
    return (groups.get(version_id) or None) == (stated.get("group_id") or None)


def _spell_version_ids(version_rows: list[dict[str, Any]], branch_rows: list[dict[str, Any]]) -> None:
    """Give every version id and reference the one spelling a UUID column returns.

    A file may write one id in upper case, or without hyphens, in one place and
    not in another. Ids that are not UUIDs are left as they are.
    """

    def spelled(value: Any) -> Any:
        if value is None or not _is_valid_uuid(str(value)):
            return value
        return str(uuid.UUID(str(value)))

    from mnemos.domain.portability.version_topology import _as_version_uuid

    seen: dict[str, int] = {}
    for number, row in enumerate(version_rows, start=1):
        if row.get("id") is not None:
            canonical = _as_version_uuid(row["id"])
            if canonical in seen:
                raise ValueError(f"memory_versions rows {seen[canonical]} and {number} have the same UUID {canonical}")
            seen[canonical] = number
        for key in ("id", "parent_version_id"):
            if row.get(key):
                row[key] = spelled(row[key])
        if row.get("merge_parents"):
            row["merge_parents"] = [spelled(item) for item in _coerce_merge_parents(row["merge_parents"])]
        if row.get("omitted_parents"):
            row["omitted_parents"] = [spelled(item) for item in row["omitted_parents"]]
    for row in branch_rows:
        for key in ("head_version_id", "head"):
            if row.get(key):
                row[key] = spelled(row[key])


def _parents_first(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Version rows ordered so that every parent precedes its children."""
    by_id = {str(row.get("id")): row for row in rows}
    done: set[str] = set()
    ordered: list[dict[str, Any]] = []
    for row in rows:
        stack = [row]
        while stack:
            current = stack[-1]
            key = str(current.get("id"))
            if key in done:
                stack.pop()
                continue
            parents = [current.get("parent_version_id"), *_coerce_merge_parents(current.get("merge_parents"))]
            pending = [
                by_id[str(parent)]
                for parent in parents
                if parent and str(parent) in by_id and str(parent) not in done and by_id[str(parent)] not in stack
            ]
            if pending:
                stack.extend(reversed(pending))
                continue
            stack.pop()
            done.add(key)
            ordered.append(current)
    return ordered


async def _rows_by_concept_id(
    backend: Any, loaded: list[Any], *, owner_id: str, public_aliases: dict[str, str] | None = None
) -> dict[str, list[str]]:
    """The caller's existing memories that concepts without a row id describe.

    A shareable bundle publishes only ``@id``, so importing one back into the
    store it came from must still recognize its own rows.
    """
    wanted = {entry[1]: owner_id for entry in loaded if entry[0].get("id") is None}
    if not wanted:
        return {}
    async with backend.transactional() as tx:
        return await live_memories_by_urn(backend, tx, wanted, owner_id=owner_id, public_aliases=public_aliases)


async def _write_charon_import_audit_entry(
    backend: AuditPersistence,
    tx: Transaction,
    *,
    memory_id: str,
    content: str,
    category: str | None,
    subcategory: str | None,
    metadata: dict[str, Any] | None,
    embedding: bytes | None,
    writer_id: str,
) -> None:
    """Write one audit entry for a CHARON-imported memory.

    Mirrors the MPF import audit contract: audit write happens inside the
    caller's transaction so a chain failure rolls back the memory insert.
    Honors MNEMOS_AUDIT_CHAIN=on/required semantics:
    - ``on``: best-effort — errors are logged and the data transaction is
      unharmed (the savepoint isolates the audit SQL).
    - ``required``: hard fail — the error propagates and the entire
      transaction (data + audit) rolls back.
    """
    if getattr(backend, "audit_chain", None) is None:
        return
    from mnemos.audit import write_audit_entry
    from mnemos.core.config import audit_chain_required_flag, get_settings
    from mnemos.workers.audit_sealer import audit_chain_enabled

    if not audit_chain_enabled():
        return
    session_secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
    if not session_secret:
        raise RuntimeError(
            "MNEMOS_AUDIT_CHAIN is enabled but session_secret is empty; "
            "refusing to import without a signing secret (set "
            "MNEMOS_SESSION_SECRET or unset MNEMOS_AUDIT_CHAIN)."
        )
    from mnemos.domain.morpheus.runner import (
        _clear_savepoint_fatal,
        _is_transaction_fatal_error,
        _mark_savepoint_fatal,
    )

    required = audit_chain_required_flag()
    try:
        async with tx.savepoint():
            try:
                await write_audit_entry(
                    backend,
                    tx,
                    op="create",
                    memory_id_str=memory_id,
                    content=content,
                    category=category if category is not None else "",
                    subcategory=subcategory,
                    metadata=metadata,
                    embedding=embedding,
                    writer_id=writer_id,
                    session_secret=session_secret,
                    enforce_continuity=True,
                )
            except Exception as exc:
                # A transaction-fatal error (MySQL/MariaDB 1213/1205/1020,
                # Db2 SQL0911N, ...) leaves the savepoint GONE: the server
                # already rolled the whole transaction back. The mark has to
                # be set HERE, inside the savepoint block, so the savepoint
                # context manager sees it when it unwinds and skips its
                # ROLLBACK TO SAVEPOINT; otherwise that step fails (1305 on
                # MySQL/MariaDB, SQL0880N on Db2) and the masking error
                # replaces the deadlock the caller must see.
                if _is_transaction_fatal_error(exc):
                    _mark_savepoint_fatal(tx)
                raise
    except Exception as exc:
        if _is_transaction_fatal_error(exc):
            # The server already rolled the whole transaction back: re-raise
            # in BOTH modes. Continuing in mode on would report a successful
            # import whose earlier inserts no longer exist.
            raise
        if required:
            raise
        logger.warning(
            "[AUDIT_CHARON] best-effort audit write failed op=create memory=%s — "
            "data transaction unaffected (code=O04-FIX9)",
            memory_id,
        )
    finally:
        # The mark only has to survive until the savepoint has unwound.
        _clear_savepoint_fatal(tx)
