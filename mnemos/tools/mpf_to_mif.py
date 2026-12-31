"""Offline MPF → MIF 1.5 migration.

Converts an existing **MPF** archive (the legacy Memory Portability Format
envelope, or its JSONL form) into a **MIF 1.5 bundle** (a directory of concept
files + manifest), with no running MNEMOS server required. This is the one-time
migration path for archives produced before the MIF cut-over; live data is
migrated by re-exporting with ``--format mif``.

Usage:
    python -m mnemos.tools.mpf_to_mif --file memories.json  --out ./mif-bundle
    python -m mnemos.tools.mpf_to_mif --file memories.jsonl --out ./mif-bundle

By default this tool FAILS if the input carries any CHARON surface that
MIF 1.5 does not preserve — v0.2 record-level fields (provenance,
valid_time_*, transaction_time), KG triples, memory_versions,
compression_manifest / compression_candidates, embeddings, attestations,
relations, or deletion_log. These either become concept metadata or
cannot be represented in the MIF directory layout at all. Pass
``--drop-unsupported-sidecars`` to authorize the loss explicitly and
proceed with conversion (sidecars are dropped; v0.2 record fields are
discarded).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from mnemos.portability.limits import (
    MPF_SIDECARS,
    ImportLimitError,
    check_file_size,
    decode_row_metadata,
    import_limits,
    numbered_lines,
    read_json,
)
from mnemos.tools.mpf_records import MIF_LINEAGE_FIELDS, flatten_memory_record, project_mif_derivation


# MPF record-level v0.2 fields that are dropped on a default conversion
# because MIF concepts don't have first-class slots for them.
_UNSUPPORTED_V02_RECORD_FIELDS = (
    "provenance",
    "valid_time_start",
    "valid_time_end",
    "transaction_time",
)


def _memory_from_record(rec: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Flatten one MPF record to a memory row (kind=='memory' only)."""
    if rec.get("kind") != "memory":
        return None
    from mnemos.domain.portability.archives import read_archive
    # The record's own id names the memory; a differing payload id is refused.
    memory = project_mif_derivation(flatten_memory_record(rec))
    if not isinstance(memory.get("id"), str) or not memory["id"].strip():
        raise ValueError("MPF memory requires a record id")
    if not _valid_tags(memory.get("memory_tags")):
        memory.pop("memory_tags", None)
    # Keep the archive with its own classification until the bundle writer
    # applies the export policy and chooses the visible body.
    read_archive(memory)
    return memory


def _surface_losses(obj: Dict[str, Any], label: str = "") -> List[str]:
    """The populated sidecars of an envelope or JSONL trailer.

    Sidecars are lists, except ``embeddings``, which a producer may also write
    as a mapping of record id to vector.
    """
    lost: List[str] = []
    for name in MPF_SIDECARS:
        rows = obj.get(name)
        if rows:
            lost.append(f"{label}{name}={len(rows) if isinstance(rows, (list, dict)) else 1}")
    return lost


def _valid_tags(tags: Any) -> bool:
    return tags is None or (isinstance(tags, list) and all(isinstance(tag, str) and tag.strip() for tag in tags))


def _record_losses(record: Dict[str, Any]) -> List[str]:
    from mnemos.domain.portability.archives import ARCHIVE_FIELD, holds_only_placeholder

    lost = [f"v0.2 record field {name!r}" for name in _UNSUPPORTED_V02_RECORD_FIELDS if record.get(name) is not None]
    payload = record.get("payload")
    if isinstance(payload, dict) and record.get("kind") == "memory":
        decode_row_metadata(payload)
        if "verbatim_content" in payload and payload["verbatim_content"] != payload.get("content"):
            lost.append("distinct verbatim_content")
        for key in ("embedding", "embedding_identity"):
            if payload.get(key) is not None:
                lost.append(f"inline {key}")
        metadata = [payload[key] for key in ("metadata", "metadata_json") if isinstance(payload.get(key), dict)]
        # Concept-only conversion has a single tag list. Metadata labels
        # would also become independent tags on the next import.
        if any(value.get("tags") for value in metadata):
            lost.append("separate metadata tags")
        if not _valid_tags(payload.get("memory_tags")):
            lost.append("unsupported memory_tags")
        else:
            labels = (payload.get("category"), payload.get("subcategory"))
            if any(tag in labels for tag in payload.get("memory_tags") or ()):
                lost.append("memory_tags overlapping taxonomy")
            if payload.get("memory_tags") and not payload.get("category"):
                lost.append("memory_tags without a category")
        derivation = payload.get("derivation")
        if derivation is not None and (not isinstance(derivation, dict) or derivation.keys() - MIF_LINEAGE_FIELDS.keys()):
            lost.append("unsupported derivation fields")
        lineage = (*MIF_LINEAGE_FIELDS.values(), "federation_source", "source_memories")
        if (derivation or any(payload.get(key) for key in lineage)) and any(
            isinstance(env, dict) and env.get("v") == 1 and env.get("foreign")
            for env in (value.get("mif") for value in metadata)
        ):
            lost.append("native derivation on a foreign concept")
        if payload.get("federation_remote_updated") is not None:
            lost.append("federation_remote_updated")
        if payload.get(ARCHIVE_FIELD) is not None or payload.get("archived_at") is not None:
            lost.append("archived state")
        if payload.get(ARCHIVE_FIELD) is None:
            if payload.get("archived_at") is not None:
                lost.append("missing archive entry")
            if holds_only_placeholder(payload, record.get("id")):
                lost.append("archived text, which the file does not hold")
    return lost


def _starts_with_object(path: Path) -> bool:
    """Whether the first character that is not white space opens an object."""
    with path.open(encoding="utf-8") as handle:
        while chunk := handle.read(4096):
            if text := chunk.lstrip():
                return text.startswith("{")
    return False


def _read_mpf(path: Path) -> Tuple[List[Dict[str, Any]], List[str]]:
    """The memory rows of an MPF envelope or JSONL file, and what MIF would lose."""
    bounds = import_limits()
    check_file_size(path, bounds.file_bytes, path.name)
    lost: set[str] = set()
    memories: List[Dict[str, Any]] = []
    if path.suffix.lower() == ".jsonl" or not _starts_with_object(path):
        # JSONL: one MPF record per line; a trailing {"mpf_sidecars": true,...}
        # trailer carries any populated sidecar arrays.
        for _, obj in numbered_lines(path, label=path.name):
            if obj.get("mpf_sidecars") is True:
                lost.update(_surface_losses(obj, "jsonl trailer "))
                continue
            if obj.get("deletion_log") is not None:
                raise ValueError("JSONL deletion records require a sidecar trailer")
            if "records" in obj:
                raise ValueError("expected individual MPF records in JSONL")
            lost.update(_record_losses(obj))
            mem = _memory_from_record(obj)
            if mem is not None:
                memories.append(mem)
    else:
        # Single MPF envelope object with a records[] array.
        envelope = read_json(path, limit=bounds.file_bytes, label=path.name)
        if not isinstance(envelope, dict):
            raise ValueError(f"{path.name}: expected an MPF envelope")
        records = envelope.get("records")
        if not isinstance(records, list) or not all(isinstance(rec, dict) for rec in records):
            raise ValueError(f"{path.name}: records is not a list of objects")
        if len(records) > bounds.records:
            raise ImportLimitError(f"{path.name} holds more than {bounds.records} records")
        count = envelope.get("record_count")
        if count is not None and (type(count) is not int or count != len(records)):
            raise ValueError(f"{path.name}: record_count differs from records")
        lost.update(_surface_losses(envelope))
        for index, rec in enumerate(records):
            if len(json.dumps(rec, ensure_ascii=False).encode("utf-8", "surrogatepass")) > bounds.record_bytes:
                raise ImportLimitError(f"{path.name}: records[{index}] is larger than {bounds.record_bytes} bytes")
            lost.update(_record_losses(rec))
            mem = _memory_from_record(rec)
            if mem is not None:
                memories.append(mem)
    return memories, sorted(lost)


def _load_mpf_memories(path: Path) -> List[Dict[str, Any]]:
    """Read an MPF envelope (JSON) or JSONL file into a list of memory rows."""
    return _read_mpf(path)[0]


def _validate_mpf_mif_surfaces(lost: List[str], *, drop_unsupported_sidecars: bool) -> None:
    """Refuse conversion when the input carries CHARON surfaces that MIF
    cannot preserve, unless the operator has explicitly authorized the loss.

    Surfaces checked:
    - MPF envelope top-level sidecars (``kg_triples``, ``relations``,
      ``memory_versions``, ``compression_manifest``, ``compression_candidates``,
      ``embeddings``, ``attestations``, ``deletion_log``).
    - MPF v0.2 record-level fields (``provenance``, ``valid_time_start``,
      ``valid_time_end``, ``transaction_time``).
    - JSONL trailer ``mpf_sidecars=true`` line, if present.

    Raises ``RuntimeError`` listing the surfaces that would be lost.
    """
    if lost and not drop_unsupported_sidecars:
        raise RuntimeError(
            "MPF→MIF conversion would lose CHARON surfaces that MIF 1.5 "
            "cannot preserve: " + ", ".join(sorted(set(lost))) + ". "
            "Re-run with --drop-unsupported-sidecars to authorize the "
            "loss, or migrate these surfaces via a live /v1/import round-trip "
            "instead of the offline MIF path."
        )


def convert(
    mpf_file: str,
    out_dir: str,
    *,
    redact_vault: bool = True,
    drop_unsupported_sidecars: bool = False,
    include_secrets: bool = False,
) -> Dict[str, Any]:
    """Convert an MPF file to a MIF bundle; returns the bundle manifest."""
    from mnemos.portability import charon as mif_charon

    path = Path(mpf_file)
    memories, lost = _read_mpf(path)
    _validate_mpf_mif_surfaces(lost, drop_unsupported_sidecars=drop_unsupported_sidecars)
    return mif_charon.export_bundle(
        memories, Path(out_dir), redact_vault=redact_vault, mode="full", include_secrets=include_secrets
    )


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(
        prog="mpf_to_mif",
        description=(
            "Convert a legacy MPF envelope/JSONL file to a MIF 1.5 bundle. "
            "Refuses by default when the input carries sidecars, tags, "
            "lineage or other fields that the conversion cannot preserve. Pass "
            "--drop-unsupported-sidecars to authorize their loss."
        ),
    )
    parser.add_argument("--file", required=True, metavar="PATH", help="MPF envelope (.json) or .jsonl file")
    parser.add_argument("--out", required=True, metavar="DIR", help="Output MIF bundle directory")
    parser.add_argument(
        "--include-vault",
        action="store_true",
        help="Emit vault (secret) content instead of redacting it (authorized migrations only).",
    )
    parser.add_argument(
        "--include-secrets",
        action="store_true",
        help="Write content as it is in the input instead of applying export redaction (trusted copies only).",
    )
    parser.add_argument(
        "--drop-unsupported-sidecars",
        action="store_true",
        help=(
            "Authorize the loss of sidecars and record fields that the "
            "conversion cannot preserve. By default the tool refuses "
            "such inputs with a list of what would be dropped."
        ),
    )
    args = parser.parse_args(argv)
    try:
        manifest = convert(
            args.file,
            args.out,
            redact_vault=not args.include_vault,
            drop_unsupported_sidecars=args.drop_unsupported_sidecars,
            include_secrets=args.include_secrets,
        )
    except (RuntimeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(2)
    print(f"Converted {manifest['count']} memories: MPF {args.file} → MIF {manifest['mif_version']} bundle {args.out}")


if __name__ == "__main__":
    sys.exit(main())
