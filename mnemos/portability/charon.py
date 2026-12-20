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
that the MIF 1.0 *concept* schema has no clean home for:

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
import logging
import os
import tempfile
import uuid
from collections.abc import Callable, Iterable, Sequence
from contextlib import ExitStack, suppress
from datetime import date, datetime, timezone
from pathlib import Path
from time import time
from typing import Any

from mnemos.domain.deletion_fence import assert_no_active_deletion_for_scopes
from mnemos.persistence.base import AuditPersistence, Transaction, is_duplicate_memory_error, memory_insert_succeeded
from mnemos.persistence.row_types import normalize_integer_row_value
from mnemos.portability import mif

logger = logging.getLogger(__name__)

MANIFEST_NAME = "mif-manifest.json"
_INCOMPLETE_EXPORT = ".mif-incomplete"
MIF_VERSION = "1.0.0"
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


def _coerce_json_text(value: Any) -> Any:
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
        return json.loads(value)
    except json.JSONDecodeError:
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
    if hasattr(row, "keys"):
        row = dict(row)
        for key in ("quality_rating", "permission_mode", "version_num", "compressed_tokens"):
            if key in row:
                row[key] = normalize_integer_row_value(key, row[key])
    out = _jsonable(row)
    return out if isinstance(out, dict) else {"value": out}


def _is_vault_namespace(row: Any) -> bool:
    return _row_get(row, "namespace") == mif.VAULT_NAMESPACE


#: Row fields that can carry a vault memory's secret payload. Mirrors the
#: redaction rule in :func:`mif.memory_to_concept`, which blanks the body,
#: masks the provenance ref, and omits the embedding ``sourceText`` and the
#: compression summary for a vault concept. Keeping the two in lockstep is
#: the whole point: a redacted sidecar row must not carry more secret
#: material than the redacted concept file next to it.
#:
#: ``verbatim_content`` is the subtle one and is here because a live export
#: proved it: it is the untransformed original body, so redacting ``content``
#: alone still shipped the plaintext secret in the memories sidecar. The
#: concept layer never emits it, which is exactly why it is easy to miss.
_VAULT_BLANKED_FIELDS = ("content", "verbatim_content")
_VAULT_DROPPED_FIELDS = ("compressed_content", "embedding")


def _redact_vault_row(row: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of ``row`` with its secret-bearing payload removed.

    Used when a caller asks for vault rows to be *present* in the bundle
    (``include_vault=True``) but still *redacted* (``redact_vault=True``) —
    i.e. "record that this vault memory exists, and its bookkeeping, but
    never its secret". The surviving fields (id, namespace, category,
    timestamps, metadata) are exactly the ones the MIF concept layer already
    emits for a redacted vault concept.
    """
    out = dict(row)
    for field in _VAULT_BLANKED_FIELDS:
        if field in out and out[field] is not None:
            out[field] = mif.VAULT_REDACTED_BODY
    if out.get("source_session") is not None:
        out["source_session"] = mif.VAULT_REDACTED_REF
    for field in _VAULT_DROPPED_FIELDS:
        if field in out:
            out[field] = None
    return out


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
    except (TypeError, ValueError):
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


def _merge_memory_import_row(concept_memory: dict[str, Any], base_row: dict[str, Any] | None) -> dict[str, Any]:
    """Layer the full exported memory row onto concept-derived data.

    The concept remains authoritative for visible content and taxonomy; the
    sidecar restores backend-native fields that MIF cannot represent.
    """
    memory = dict(concept_memory)
    if base_row:
        base = _parse_timestamp_fields(base_row)
        for key in _MEMORY_INSERT_KEYS | _MEMORY_POST_INSERT_UPDATE_KEYS:
            if key in _MEMORY_CONCEPT_AUTHORITY_KEYS:
                continue
            if key in base and base[key] is not None:
                memory[key] = base[key]
        if "embedding" in memory:
            memory["embedding"] = _coerce_embedding(memory["embedding"])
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
    return _parse_timestamp_fields(memory)


def _memory_metadata_json(memory: dict[str, Any]) -> str:
    if "metadata_json" in memory and memory["metadata_json"] is not None:
        return _json_metadata(memory["metadata_json"])
    return _json_metadata(memory.get("metadata"))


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
    out: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line_no, line in enumerate(fh, start=1):
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"{label} row {line_no} is not a JSON object")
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
    default_rel = f"{SIDECAR_DIR}/{filename}"
    if name not in sidecars:
        return []
    spec = sidecars.get(name) or {}
    rel = spec.get("path") or default_rel
    path = _resolve_bundle_path(src, str(rel))
    expected = None if spec.get("truncated") else int(spec.get("count", 0))
    return _read_jsonl(path, root=src, required=True, expected_count=expected, label=name)


def _declared_sidecars(manifest: dict[str, Any]) -> dict[str, Any]:
    if manifest.get("sidecars_included") is not True:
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
    for row in rows:
        plain = _plain_row(row)
        if not include_vault and _is_vault_namespace(plain):
            continue
        if produced >= remaining:
            return produced, True
        fh.write(json.dumps(plain, ensure_ascii=False))
        fh.write("\n")
        produced += 1
    return produced, truncated_tail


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
) -> tuple[int, bool]:
    """Fetch sidecar rows in bounded memory-id chunks and stream JSONL.

    ``include_vault`` defaults to ``False``, which drops vault-namespace rows
    exactly as this function always has. A caller taking a complete backup
    passes ``True`` to keep them. There is deliberately no "redact" middle
    ground here: a memory-version row *is* a historical content snapshot and
    a compression row *is* derived content, so for these sidecars the only
    two honest options are carry the secret or drop the row.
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
                        line = line.strip()
                        if line:
                            batch.append(line)
                        if len(batch) >= size:
                            produced, done = await _fetch_and_write_sidecar_batch(
                                backend,
                                fh,
                                tuple(batch),
                                first,
                                SIDECAR_HARD_LIMIT - count,
                                fetch_batch,
                                include_vault,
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


def export_bundle(
    memories: Iterable[dict[str, Any]],
    out_dir: str | Path,
    *,
    redact_vault: bool = True,
    validate: bool = True,
    stream_manifest: bool = False,
) -> dict[str, Any]:
    """Write `memories` as a MIF bundle under `out_dir`. Returns the manifest.

    Each memory becomes ``<out_dir>/<conceptType>/<uuid>.md``. With
    ``validate`` (default on) every concept is checked against the published
    MIF JSON Schema before it is written, so an export is conformant or it
    raises. Vault memories are redacted per the mapping rule.
    """
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    entries: list[dict[str, Any]] = []
    count = 0
    # Disk-spooled index is opt-in; default return shape remains unchanged.
    with tempfile.TemporaryFile(mode="w+t", encoding="utf-8", dir=out) as index:
        for memory in memories:
            concept = mif.memory_to_concept(memory, redact_vault=redact_vault)
            if validate:
                errors = mif.validate_concept(concept)
                if errors:
                    raise ValueError(
                        f"memory {memory.get('id')!r} produced a non-conformant MIF concept: " + "; ".join(errors)
                    )
            uuid = _concept_uuid(concept)
            ctype = concept["conceptType"]
            rel = f"{ctype}/{uuid}.md"
            path = out / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            _private_export_text(path, mif.concept_to_markdown(concept), encoding="utf-8")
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
            "count": count,
        }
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
    return manifest


def import_bundle(in_dir: str | Path) -> list[dict[str, Any]]:
    """Read a MIF bundle (or any directory of MIF ``.md`` concept files) back
    into MNEMOS memory rows. Prefers the manifest's concept list for ordering
    and completeness; falls back to a recursive ``*.md`` walk when no manifest
    is present (so a hand-authored MIF directory imports too)."""
    src = Path(in_dir)
    manifest_path = src / MANIFEST_NAME
    if (src / _INCOMPLETE_EXPORT).exists():
        raise ValueError("incomplete MIF export")
    md_paths: list[Path]
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        concepts = manifest.get("concepts") if isinstance(manifest, dict) else None
        if not isinstance(concepts, list):
            raise ValueError("manifest requires a concepts array")
        if "count" in manifest and (type(manifest["count"]) is not int or manifest["count"] != len(concepts)):
            raise ValueError("manifest count does not match concepts")
        md_paths = [_resolve_bundle_path(src, str(e["path"])) for e in concepts]
    else:
        md_paths = sorted(p for p in src.rglob("*.md"))
    memories: list[dict[str, Any]] = []
    for path in md_paths:
        concept = mif.markdown_to_concept(path.read_text(encoding="utf-8"))
        memories.append(mif.concept_to_memory(concept))
    return memories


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


def _row_to_memory_dict(row: Any) -> dict[str, Any]:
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
            value = _coerce_json_text(value)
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


async def export_bundle_from_backend(
    backend: Any,
    out_dir: str | Path,
    *,
    owner_id: str | None = None,
    namespace: str | None = None,
    include_sidecars: bool = True,
    redact_vault: bool = True,
    include_vault: bool = False,
    page_size: int = DEFAULT_PAGE_SIZE,
    sidecar_batch_size: int = DEFAULT_SIDECAR_BATCH_SIZE,
    include_archived: bool = False,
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
    out.mkdir(parents=True, exist_ok=True)

    # Version / compression / KG sidecar rows for a vault memory are raw
    # content, so they ride along only in the complete-backup mode. Under
    # redaction they are dropped — see _write_batched_sidecar's docstring.
    sidecar_vault = include_vault and not redact_vault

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
            id_index = open_index(stack, ".charon-ids-")
            entry_index = open_index(stack, ".charon-entries-")
            id_index_path, entry_index_path = spools
            marker.touch()
            writing_memories = include_sidecars
            await _stream_concepts_and_memories_sidecar(
                backend,
                out,
                id_index=id_index,
                entry_index=entry_index,
                owner_id=owner_id,
                namespace=namespace,
                include_vault=include_vault,
                redact_vault=redact_vault,
                page_size=page_size,
                include_archived=include_archived,
                include_memories_sidecar=include_sidecars,
                on_progress=on_progress,
            )
        writing_memories = False
        count = _count_index_lines(entry_index_path)

        manifest: dict[str, Any] = {
            "mif_version": MIF_VERSION,
            "schema": MIF_SCHEMA_ID,
            "context": mif.MIF_CONTEXT_URI,
            "generator": "mnemos-core",
            "count": count,
        }

        sidecar_block: dict[str, Any] = {}
        if include_sidecars:
            sidecar_dir = out / SIDECAR_DIR
            sidecar_dir.mkdir(parents=True, exist_ok=True)

            memory_count = count
            sidecar_block["memories"] = {
                "path": f"{SIDECAR_DIR}/{MEMORIES_SIDECAR}",
                "count": memory_count,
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
            )
            sidecar_block["kg_triples"] = {
                "path": f"{SIDECAR_DIR}/{KG_TRIPLES_SIDECAR}",
                "count": kg_count,
                "truncated": kg_truncated,
            }

            # Memory versions: bound to a known memory set (an unattached
            # version row is not a thing — versions always hang off a memory).
            async def _fetch_version_batch(tx: Any, batch: tuple[str, ...], _first: bool, hard_limit: int) -> list[Any]:
                if not batch:
                    return []
                return await backend.memory_versions.fetch_memory_versions_for_export(
                    tx,
                    memory_ids=batch,
                    effective_owner=owner_id,
                    effective_ns=namespace,
                    hard_limit=hard_limit,
                    include_secrets=sidecar_vault,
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
            )
            sidecar_block["memory_versions"] = {
                "path": f"{SIDECAR_DIR}/{MEMORY_VERSIONS_SIDECAR}",
                "count": ver_count,
                "truncated": ver_truncated,
            }

            # Compressed variants: also memory-bound.
            async def _fetch_compression_batch(
                tx: Any, batch: tuple[str, ...], _first: bool, hard_limit: int
            ) -> list[Any]:
                if not batch:
                    return []
                return await backend.compression.fetch_compressed_variants_for_export(
                    tx,
                    memory_ids=batch,
                    effective_owner=owner_id,
                    hard_limit=hard_limit,
                )

            comp_count, comp_truncated = await _write_batched_sidecar(
                backend,
                sidecar_dir / COMPRESSION_SIDECAR,
                memory_ids=id_index_path,
                batch_size=sidecar_batch_size,
                include_empty_batch=False,
                fetch_batch=_fetch_compression_batch,
                include_vault=sidecar_vault,
                on_progress=on_progress,
            )
            sidecar_block["compression"] = {
                "path": f"{SIDECAR_DIR}/{COMPRESSION_SIDECAR}",
                "count": comp_count,
                "truncated": comp_truncated,
            }

            manifest["sidecars"] = sidecar_block
            manifest["sidecars_included"] = True
            manifest["backend"] = type(backend).__name__
        else:
            manifest["sidecars_included"] = False
            manifest["backend"] = type(backend).__name__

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


async def _stream_concepts_and_memories_sidecar(
    backend: Any,
    out: Path,
    *,
    id_index: Any,
    entry_index: Any,
    owner_id: str | None,
    namespace: str | None,
    include_vault: bool,
    redact_vault: bool,
    page_size: int,
    include_archived: bool,
    include_memories_sidecar: bool,
    on_progress: Callable[[int], Any] | None,
) -> int:
    """Walk pages, writing concept files, a spooled index and the sidecar.

    Each fetched row is converted, validated and written, then dropped —
    only one page of rows is ever retained. Concept files, the
    ``memories.jsonl`` sidecar row, the spooled manifest entry and the
    spooled memory id are all emitted per row so a fixed-size page bounds
    peak memory regardless of corpus size. Returns the exported count.
    """
    count = 0
    sidecar_path: Path | None = None
    sidecar_fh: Any = None
    try:
        if include_memories_sidecar:
            sidecar_dir = out / SIDECAR_DIR
            sidecar_dir.mkdir(parents=True, exist_ok=True)
            sidecar_path = sidecar_dir / MEMORIES_SIDECAR
            sidecar_fh = _private_export_open(sidecar_path, encoding="utf-8")
        # Keyset walk: the first page starts at offset 0 and every later
        # page resumes strictly after the last raw row via the cursor.
        # Re-applying OFFSET after a cursor would skip rows a second time
        # (and a growing OFFSET makes the DB revisit O(N^2/page) rows).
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
            if not rows:
                break
            for row in rows:
                memory = _row_to_memory_dict(row)
                if _is_vault_namespace(memory):
                    if not include_vault:
                        continue
                    if redact_vault:
                        memory = _redact_vault_row(memory)
                if not include_archived and memory.get("archived_at") is not None:
                    continue
                concept = mif.memory_to_concept(memory, redact_vault=redact_vault)
                errors = mif.validate_concept(concept)
                if errors:
                    raise ValueError(
                        f"memory {memory.get('id')!r} produced a non-conformant MIF concept: " + "; ".join(errors)
                    )
                uuid = _concept_uuid(concept)
                ctype = concept["conceptType"]
                rel = f"{ctype}/{uuid}.md"
                concept_path = out / rel
                concept_path.parent.mkdir(parents=True, exist_ok=True)
                _private_export_text(concept_path, mif.concept_to_markdown(concept), encoding="utf-8")
                entry = {
                    "@id": concept["@id"],
                    "conceptType": ctype,
                    "path": rel,
                    "mnemos_id": (concept.get("properties") or {}).get("mnemos:id"),
                }
                entry_index.write(json.dumps(entry, ensure_ascii=False) + "\n")
                mid = memory.get("id")
                if mid is not None:
                    id_index.write(str(mid) + "\n")
                if sidecar_fh is not None:
                    sidecar_fh.write(json.dumps(_plain_row(memory), ensure_ascii=False) + "\n")
                count += 1
            # Advance the keyset from the raw row, not the filtered memory:
            # filtered-out rows (vault / archived) still occupy keyset space
            # and must not be re-fetched.
            raw_last = rows[-1]
            try:
                cursor = (raw_last["created"], raw_last["id"])
            except (KeyError, IndexError, TypeError):
                cursor = (_row_get(raw_last, "created"), _row_get(raw_last, "id"))
            if on_progress is not None:
                maybe = on_progress(count)
                if asyncio.iscoroutine(maybe):
                    await maybe
            # Yield to the event loop after every page so an async
            # heartbeat progresses during large file writes.
            await asyncio.sleep(0)
            if len(rows) < page_size:
                break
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
    return count


async def import_bundle_to_backend(
    backend: Any,
    in_dir: str | Path,
    *,
    preserve_ids: bool = True,
    redact_vault: bool = True,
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
        without redaction.

    Returns a small report: ``{"memories_inserted": N, "memories_skipped":
    N, "kg_triples_inserted": N, "memory_versions_inserted": N,
    "compressed_variants_inserted": N}``. Sidecars absent from the bundle
    are simply omitted from the report (count == 0).

    Idempotent replay contract: a memory whose row already exists is
    counted in ``memories_skipped`` (not deleted and not re-inserted),
    but its identity mapping is recorded regardless, so its sidecar rows
    are still replayed through their own insert paths (each
    duplicate-guarded there). Re-applying a bundle is therefore safe and
    never silently drops sidecar content.
    """
    from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope

    src = Path(in_dir)
    manifest_path = src / MANIFEST_NAME
    manifest: dict[str, Any] = {}
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    memories = import_bundle(src)
    restore_vault = (
        redact_vault is False and manifest.get("vault_included") is True and manifest.get("vault_redacted") is False
    )
    sidecars = _declared_sidecars(manifest)
    memory_sidecar_rows = _sidecar_rows(src, sidecars, "memories", MEMORIES_SIDECAR)
    memory_rows_by_id = {
        str(row["id"]): row
        for row in memory_sidecar_rows
        if row.get("id") is not None and (restore_vault or not _is_vault_namespace(row))
    }

    versions_sidecar_declared = "memory_versions" in sidecars
    kg_rows = _sidecar_rows(src, sidecars, "kg_triples", KG_TRIPLES_SIDECAR)
    version_rows = _sidecar_rows(src, sidecars, "memory_versions", MEMORY_VERSIONS_SIDECAR)
    compression_rows = _sidecar_rows(src, sidecars, "compression", COMPRESSION_SIDECAR)

    memories_inserted = 0
    memories_skipped = 0
    kg_inserted = 0
    ver_inserted = 0
    comp_inserted = 0
    memory_id_map: dict[str, str] = {}
    kg_ids_require_uuid = _repo_requires_uuid_ids(backend.kg_triples)
    version_ids_require_uuid = _repo_requires_uuid_ids(backend.memory_versions)
    version_id_map = {
        str(row["id"]): _sidecar_id_for_insert(
            row["id"],
            preserve_ids=preserve_ids,
            requires_uuid=version_ids_require_uuid,
            new_id=_new_version_id,
        )
        for row in version_rows
        if row.get("id") is not None
    }
    pending_memory_updates: list[tuple[str, dict[str, Any]]] = []
    versioned_branch_keys_for_head_rebuild: set[tuple[str, str]] = set()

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

    def _mapped_version_ref(value: Any) -> str | None:
        if value is None:
            return None
        ref = str(value)
        mapped = version_id_map.get(ref)
        if mapped is not None:
            return mapped
        if version_ids_require_uuid and not _is_valid_uuid(ref):
            return None
        return ref

    # CF-09 GDPR fence (MN-05): a bundle import is a write path like any
    # other, and it used to insert straight through a scope whose deletion
    # request is inside its 30-day grace window. The rows it lands carry
    # ``deleted_at IS NULL``, so the next sweep cannot see them and the
    # hard-delete phase (which only removes rows already carrying
    # ``deleted_at IS NOT NULL``) skips them -- they survive while the request
    # records the scope as ``hard_deleted``. Probe every DISTINCT target scope
    # of this bundle, before the first insert.
    #
    # The probe runs BEFORE ``backend.transactional()`` opens the import
    # transaction, deliberately: ``active_deletion_for_scope`` reads through its
    # own ``backend.transactional()``, so calling it from inside this one asks
    # the backend for a second transactional handle while the first is open.
    # SQLite serialises on the file lock and the import hangs forever (the
    # round-trip tests deadlock); on the server backends it would at best hold
    # two connections. Probing first costs one read before the write lock is
    # taken -- a write that loses the race to a deletion starting in between is
    # still caught by the hard-delete resweep+verify loop, which refuses to
    # mark a request complete while live rows remain. Refusing here (before the
    # first insert) rather than per record: the caller has no per-record error
    # channel, and a partial import would report success while silently
    # dropping part of the bundle. There is no root bypass on this API surface
    # -- the import carries no authenticated principal.
    await assert_no_active_deletion_for_scopes(
        backend,
        _import_bundle_scopes(memories, memory_rows_by_id=memory_rows_by_id),
    )

    async with backend.transactional() as tx:
        await assert_no_active_deletion_for_scopes(
            backend,
            (
                (row.get("owner_id") or "default", row.get("namespace") or "default")
                for row in kg_rows
                if restore_vault or not _is_vault_namespace(row)
            ),
            tx=tx,
        )
        if versions_sidecar_declared:
            await backend.memories.set_suppress_version_snapshot(tx)

        # ── memories ───────────────────────────────────────────────────
        for concept_memory in memories:
            old_mid = concept_memory.get("id")
            base_row = memory_rows_by_id.get(str(old_mid)) if old_mid is not None else None
            memory = _merge_memory_import_row(concept_memory, base_row)
            mid = memory.get("id") if preserve_ids else None
            if not mid:
                # Backend contract requires a caller-supplied id; mint a
                # fresh ``mem_<ts>_<hex>`` so we stay schema-conformant.
                mid = _new_memory_id()
                memory["id"] = mid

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
            memory.setdefault("category", "facts")
            memory.setdefault("namespace", "default")
            memory["permission_mode"] = _int_or_default(memory.get("permission_mode"), "permission_mode", 0)
            memory["quality_rating"] = _int_or_default(memory.get("quality_rating"), "quality_rating", 50)
            # Record the old -> new identity mapping BEFORE the insert,
            # whether or not the row lands: a memory the backend already
            # holds (DuplicateMemoryError / 0 0 skip branch) is skipped as
            # a row, but its sidecar rows (KG triples, versions,
            # compression) still resolve through this map and replay —
            # each replay is independently duplicate-guarded by its own
            # insert path. Dropping the mapping for skipped memories
            # silently discarded every sidecar row for them.
            if old_mid is not None:
                memory_id_map[str(old_mid)] = str(mid)
            metadata_json = _memory_metadata_json(memory)
            try:
                insert_result = await backend.memories.insert_memory(
                    tx,
                    memory_id=mid,
                    content=memory.get("content") or "",
                    category=memory.get("category") or "facts",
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
                    verbatim_content=memory.get("verbatim_content") or memory.get("content") or "",
                    embedding=memory.get("embedding"),
                    created=_parse_datetime(memory.get("created"), field="created"),
                    updated=_parse_datetime(memory.get("updated"), field="updated"),
                )
                if not memory_insert_succeeded(insert_result):
                    memories_skipped += 1
                    continue
                update_fields = {
                    key: memory[key]
                    for key in _MEMORY_POST_INSERT_UPDATE_KEYS
                    if key in memory and memory[key] is not None
                }
                if update_fields:
                    if memory.get("updated") is not None:
                        update_fields["updated"] = memory["updated"]
                    pending_memory_updates.append((str(mid), update_fields))
                memories_inserted += 1

            except Exception as exc:  # noqa: BLE001 — see below
                # Idempotent re-import: a pre-existing row is fine. The
                # backend raises DuplicateMemoryError, but some backends
                # use a different signal — anything that clearly indicates
                # "row already exists" counts as a skip.
                if _is_duplicate_memory_error(exc):
                    memories_skipped += 1
                    continue
                raise

            # Audit write is OUTSIDE the insert try/except so that audit
            # uniqueness failures are not swallowed as duplicate memory errors.
            # In ``required`` mode, audit failure propagates and rolls back the
            # entire import. In ``on`` mode, the savepoint isolates the audit SQL.
            if audit_chain_active:
                await _write_charon_import_audit_entry(
                    backend,
                    tx,
                    memory_id=mid,
                    content=memory.get("content") or "",
                    category=memory.get("category") or "facts",
                    subcategory=memory.get("subcategory"),
                    metadata=json.loads(metadata_json),
                    embedding=None,
                    writer_id=memory.get("owner_id") or "default",
                )

        for mid, update_fields in pending_memory_updates:
            if "archived_at" in update_fields:
                update_fields["archived_at"] = _parse_datetime(update_fields["archived_at"], field="archived_at")
            if "updated" in update_fields:
                update_fields["updated"] = _parse_datetime(update_fields["updated"], field="updated")
            if "consolidated_into" in update_fields:
                target = update_fields["consolidated_into"]
                if target is not None:
                    update_fields["consolidated_into"] = memory_id_map.get(str(target), str(target))
            await backend.memories.update_memory(
                tx,
                mid,
                visibility=root_visibility,
                fields=update_fields,
            )

        # ── KG triples sidecar ─────────────────────────────────────────
        for row in kg_rows:
            if not restore_vault and _is_vault_namespace(row):
                continue
            memory_id = row.get("memory_id")
            if memory_id is not None:
                memory_id = memory_id_map.get(str(memory_id))
                if memory_id is None:
                    continue
            status = await backend.kg_triples.insert_kg_triple(
                tx,
                triple_id=_sidecar_id_for_insert(
                    row["id"],
                    preserve_ids=preserve_ids,
                    requires_uuid=kg_ids_require_uuid,
                    new_id=lambda: _new_kg_triple_id(requires_uuid=kg_ids_require_uuid),
                ),
                subject=row.get("subject") or "",
                predicate=row.get("predicate") or "",
                obj=row.get("object") or "",
                subject_type=row.get("subject_type"),
                object_type=row.get("object_type"),
                valid_from=_parse_datetime(row.get("valid_from"), field="valid_from"),
                valid_until=_parse_datetime(row.get("valid_until"), field="valid_until"),
                memory_id=memory_id,
                confidence=row.get("confidence"),
                created=_parse_datetime(row.get("created"), field="created"),
                owner_id=row.get("owner_id") or "default",
                namespace=row.get("namespace") or "default",
            )
            if memory_insert_succeeded(status):
                kg_inserted += 1

        # ── memory versions sidecar ────────────────────────────────────
        for row in version_rows:
            if not restore_vault and _is_vault_namespace(row):
                continue
            memory_id = memory_id_map.get(str(row.get("memory_id")))
            if memory_id is None:
                continue
            version_id = version_id_map.get(str(row["id"]), str(row["id"]))
            merge_parents = [
                mapped_parent
                for parent in _coerce_merge_parents(row.get("merge_parents"))
                if (mapped_parent := _mapped_version_ref(parent))
            ]
            parent_version_id = row.get("parent_version_id")
            if parent_version_id:
                parent_version_id = _mapped_version_ref(parent_version_id)
            branch_value = row.get("branch")
            branch = str(branch_value) if branch_value is not None else "main"
            status = await backend.memory_versions.insert_memory_version(
                tx,
                version_id=version_id,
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
                branch=branch_value,
                merge_parents=merge_parents,
            )
            versioned_branch_keys_for_head_rebuild.add((memory_id, branch))
            if memory_insert_succeeded(status):
                ver_inserted += 1

        if versioned_branch_keys_for_head_rebuild:
            memory_ids_for_head_rebuild = sorted(
                {memory_id for memory_id, _branch in versioned_branch_keys_for_head_rebuild}
            )
            branch_heads = await backend.memory_branches.fetch_memory_branch_heads(
                tx,
                memory_ids_for_head_rebuild,
            )
            for head in branch_heads:
                memory_id = _row_get(head, "memory_id")
                branch = _row_get(head, "branch")
                head_version_id = _row_get(head, "head_version_id")
                if memory_id is None or branch is None or head_version_id is None:
                    continue
                if (str(memory_id), str(branch)) not in versioned_branch_keys_for_head_rebuild:
                    continue
                await backend.memory_branches.upsert_memory_branch_head(
                    tx,
                    memory_id=str(memory_id),
                    branch=str(branch),
                    head_version_id=head_version_id,
                )

        # ── compression sidecar ────────────────────────────────────────
        for row in compression_rows:
            if not restore_vault and _is_vault_namespace(row):
                continue
            memory_id = memory_id_map.get(str(row.get("memory_id")))
            if memory_id is None:
                continue
            status = await backend.compression.insert_compressed_variant(
                tx,
                memory_id=memory_id,
                owner_id=row.get("owner_id") or "default",
                winner_candidate_id=row.get("winner_candidate_id"),
                engine_id=row.get("engine_id") or "unknown",
                engine_version=row.get("engine_version"),
                compressed_content=row.get("compressed_content"),
                compressed_tokens=row.get("compressed_tokens"),
                compression_ratio=row.get("compression_ratio"),
                quality_score=row.get("quality_score"),
                composite_score=row.get("composite_score"),
                scoring_profile=row.get("scoring_profile"),
                judge_model=row.get("judge_model"),
                selected_at=_parse_datetime(row.get("selected_at"), field="selected_at"),
            )
            if memory_insert_succeeded(status):
                comp_inserted += 1

    return {
        "memories_inserted": memories_inserted,
        "memories_skipped": memories_skipped,
        "kg_triples_inserted": kg_inserted,
        "memory_versions_inserted": ver_inserted,
        "compressed_variants_inserted": comp_inserted,
    }


_is_duplicate_memory_error = is_duplicate_memory_error


async def _write_charon_import_audit_entry(
    backend: AuditPersistence,
    tx: Transaction,
    *,
    memory_id: str,
    content: str,
    category: str,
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
                    category=category,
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
