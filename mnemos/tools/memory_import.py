#!/usr/bin/env python3
"""
memory_import.py — CHARON import side (MNEMOS memory portability).

Part of CHARON, MNEMOS's memory portability subsystem (ferrying
memories between instances and across version boundaries). The
companion is memory_export.py; together they anchor the round-trip
that makes migrations repeatable.

Generic memory importers for common formats into MNEMOS.

Subcommands:
  json      Import from MNEMOS JSON export or simplified array
  csv       Import from CSV with column mapping
  chatgpt   Import from OpenAI conversations.json export
  obsidian  Import from Obsidian vault (.md files with YAML frontmatter)
  text      Import plain text files (one per file or per paragraph)
  stats     Show current MNEMOS memory statistics

Usage:
  python -m mnemos.tools.memory_import json     --file memories.json --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import json     --file memories.jsonl --jsonl --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import json     --file memories.jsonl --jsonl --preserve-metadata \
                                         --api-key $MNEMOS_API_KEY --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import csv      --file data.csv --content-col text --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import chatgpt  --file conversations.json --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import obsidian --vault /path/to/vault --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import text     --source /path --category notes --endpoint http://localhost:5002
  python -m mnemos.tools.memory_import stats    --endpoint http://localhost:5002

Preserve-metadata mode (the cross-version-migration path):
  When --preserve-metadata is set, the importer posts an MPF envelope
  to /v1/import?preserve_owner=true instead of /memories POSTs. This
  keeps the original id, owner_id, namespace, subcategory, created,
  updated, quality_rating, and source_* provenance fields. Requires
  root-tier bearer token (the endpoint refuses preserve_owner=true
  for non-root callers). Batched to keep request bodies bounded.
"""

import argparse
import contextlib
import csv
import hashlib
import json
import re
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

try:
    from mnemos.core.secret_detection import (
        VAULT_NAMESPACE,
        VAULTED_METADATA_KEY,
        is_vault_designated,
        with_vault_designation,
    )
    from mnemos.portability.limits import import_limit_env, import_limits, loads_strict, numbered_lines, read_bounded_text
    from mnemos.tools.mpf_records import MpfRecordIdConflict, flatten_memory_record
except ImportError:  # run as a plain script from the tools directory
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from mnemos.core.secret_detection import (
        VAULT_NAMESPACE,
        VAULTED_METADATA_KEY,
        is_vault_designated,
        with_vault_designation,
    )
    from mnemos.portability.limits import import_limit_env, import_limits, loads_strict, numbered_lines, read_bounded_text
    from mnemos.tools.mpf_records import MpfRecordIdConflict, flatten_memory_record


# Complete set of MPF envelope sidecar arrays (CHARON v0.2). The
# passthrough path forwards every one of these to /v1/import so the
# server can fail-closed on individual sidecars instead of having
# the client silently flatten them to records. Keep in sync with
# MPFEnvelope in mnemos.domain.portability.schemas.
_SIDECAR_KEYS = (
    "kg_triples",
    "relations",
    "memory_versions",
    "compression_manifest",
    "compression_candidates",
    "embeddings",
    "attestations",
    "deletion_log",
)


#: The largest MPF request the importer sends. The server refuses a body
#: over ``MAX_BODY_BYTES`` (5 MiB unless raised).
_DEFAULT_REQUEST_BYTES = 4 * 1024 * 1024

#: Sidecars whose rows travel with one memory, and the field naming it.
_MEMORY_SIDECAR_KEYS = {
    "kg_triples": "memory_id",
    "memory_versions": "record_id",
    "compression_manifest": "record_id",
}


def _request_bytes() -> int:
    return import_limit_env("MNEMOS_IMPORT_REQUEST_BYTES", _DEFAULT_REQUEST_BYTES)


def _encoded(value: Any) -> int:
    return len(json.dumps(value).encode("utf-8")) + 2


def split_envelope(envelope: dict, limit: int) -> list[dict]:
    """``envelope`` as requests of at most ``limit`` bytes each.

    Independent deletions go first. Every memory travels with its history, graph
    and compression rows, related deletions, and its consolidation group.
    Raises ``ValueError`` when one such group alone is over the limit, so that
    nothing is sent of a file that cannot be restored whole.
    """
    if _encoded(envelope) <= limit:
        return [envelope]
    header = {key: value for key, value in envelope.items() if key not in (*_SIDECAR_KEYS, "records")}
    unsupported = [key for key in _SIDECAR_KEYS if envelope.get(key) and key not in _MEMORY_SIDECAR_KEYS]
    unsupported = [key for key in unsupported if key != "deletion_log"]
    if unsupported:
        raise ValueError(f"the file is over the request limit and cannot be split: it carries {unsupported}")
    records = list(envelope.get("records") or [])
    group = {str(record.get("id")): str(record.get("id")) for record in records}

    def root(key: str) -> str:
        while group[key] != key:
            group[key] = group[group[key]]
            key = group[key]
        return key

    from mnemos.domain.portability.concept_ids import ConceptIndex, CopyIndex, described_concept, record_aliases

    copies = CopyIndex()
    native_names: dict[str, str] = {}
    concept_owners: dict[str, str] = {}
    records_by_concept: dict[str, set[str]] = {}
    records_by_alias: dict[str, set[str]] = {}
    deletion_log = envelope.get("deletion_log") or ()
    native_restore = envelope.get("source_system") == "mnemos"
    deletion_ids = {str(entry.get("record_id")) for entry in deletion_log} if native_restore else set()
    for record in records:
        payload = record.get("payload")
        if isinstance(payload, dict) and deletion_log:
            rid = str(record.get("id"))
            owner = str(payload.get("owner_id") or "default")
            concept = described_concept(rid, payload.get("metadata"))
            content = str(payload.get("content") or "")
            copies.add(rid, owner, concept, content)
            if native_restore:
                native_names[rid] = concept
                concept_owners[concept] = owner
                records_by_concept.setdefault(concept, set()).add(rid)
                namespace = str(payload.get("namespace") or "default")
                for alias in record_aliases(owner, namespace, concept, rid, content) & deletion_ids:
                    records_by_alias.setdefault(alias, set()).add(rid)
        target = str(payload.get("consolidated_into")) if isinstance(payload, dict) else ""
        if target in group:
            group[root(str(record.get("id")))] = root(target)
    independent = []
    linked = []
    native_index = ConceptIndex(concept_owners, native=native_names)
    for entry in deletion_log:
        removed = str(entry.get("record_id"))
        originals = copies.originals(removed)
        originals.update(records_by_alias.get(removed, ()))
        originals.discard(removed)
        for concept in native_index.named_by(removed):
            originals.update(records_by_concept[concept] - {removed})
        if not originals:
            independent.append({"deletion_log": [entry]})
            continue
        # A live original and the deletion of its copy form one assertion.
        owner = min(originals)
        if removed in group:
            originals.add(removed)
        for rid in originals:
            group[root(rid)] = root(owner)
        linked.append((owner, entry))
    units: dict[str, dict[str, list]] = {}
    for record in records:
        units.setdefault(root(str(record.get("id"))), {}).setdefault("records", []).append(record)
    #: Rows of memories that are not in this file. Those of one memory stay
    #: together; a row that names no memory stands alone.
    unattached: dict[tuple[str, int], dict[str, list]] = {}
    for surface, field in _MEMORY_SIDECAR_KEYS.items():
        for row in envelope.get(surface) or []:
            owner = str(row.get(field))
            if owner in group:
                unit = units.setdefault(root(owner), {})
            else:
                key = (owner, 0) if row.get(field) is not None else ("", len(unattached))
                unit = unattached.setdefault(key, {})
            unit.setdefault(surface, []).append(row)
    for owner, entry in linked:
        units[root(owner)].setdefault("deletion_log", []).append(entry)
    ordered = independent
    deletions = len(ordered)
    ordered += [*units.values(), *unattached.values()]
    room = limit - _encoded(header) - 200
    requests: list[dict] = []
    size = 0
    for index, unit in enumerate(ordered):
        cost = _encoded(unit)
        if cost > room:
            named = [str(record.get("id")) for record in unit.get("records", [])][:3]
            raise ValueError(
                f"one restore group with its history, graph rows and deletions ({', '.join(named) or 'unattached rows'}) "
                f"is {cost} bytes, over the {limit} byte request limit; raise MAX_BODY_BYTES on the server "
                "and MNEMOS_IMPORT_REQUEST_BYTES here"
            )
        # Finish independent deletion requests before starting memory groups.
        if not requests or size + cost > room or index == deletions:
            requests.append(dict(header))
            size = 0
        for surface, rows in unit.items():
            requests[-1].setdefault(surface, []).extend(rows)
        size += cost
    for request in requests:
        request.setdefault("records", [])
        if "record_count" in request:
            request["record_count"] = len(request["records"])
    return requests


#: Payload fields an ordinary (non-preserving) import carries for a record
#: that has a source id. Owner, namespace and access mode are not among them:
#: the server assigns those.
_PORTABLE_PAYLOAD_FIELDS = (
    "subcategory",
    "created",
    "updated",
    "quality_rating",
    "verbatim_content",
    "source_model",
    "source_provider",
    "source_session",
    "source_agent",
    # The text of an archived memory; the server puts it back.
    "archive",
)


#: Whether the source designates this record as vault data.
_marks_vault = is_vault_designated


#: Payload fields a trusted restore carries as the source states them.
_TRUSTED_PAYLOAD_FIELDS = (
    "content",
    "verbatim_content",
    "subcategory",
    "created",
    "updated",
    "group_id",
    "permission_mode",
    "quality_rating",
    "source_model",
    "source_provider",
    "source_session",
    "source_agent",
    "origin",
    # Archive, consolidation, tag, lineage and replica state of the row.
    "archive",
    "archived_at",
    "archive_state",
    "consolidated_into",
    "consolidated_at",
    "memory_tags",
    "derivation",
    "federation_source",
    "federation_remote_updated",
)


def _targets_first(memories: list) -> list:
    """``memories`` with each consolidation target ahead of what points at it."""
    by_id = {str(mem.get("id")): mem for mem in memories if mem.get("id") is not None}

    def depth(mem: dict) -> int:
        seen: set[str] = set()
        while mem is not None and mem.get("consolidated_into") is not None:
            target = str(mem["consolidated_into"])
            if target in seen:
                break
            seen.add(target)
            mem = by_id.get(target)
        return len(seen)

    return sorted(memories, key=depth)


def _trusted_payload(
    mem: dict, *, category: str, owner_id: Optional[str] = None, namespace: Optional[str] = None
) -> dict:
    """The MPF payload of one memory for a trusted restore.

    Every trusted path (JSON, JSONL beside a sidecar trailer, MIF) goes
    through here, so none of them loses a field another keeps. Text is
    carried exactly as it is in the source.
    """
    payload = {field: mem[field] for field in _TRUSTED_PAYLOAD_FIELDS if mem.get(field) is not None}
    if "verbatim_content" in mem:
        payload["verbatim_content"] = mem["verbatim_content"]
    payload["category"] = mem.get("category") or category
    payload["owner_id"] = owner_id or mem.get("owner_id") or "default"
    payload["namespace"] = namespace or mem.get("namespace") or "default"
    # The designation is read from the source, before the overrides above.
    payload["metadata"] = with_vault_designation(mem.get("metadata") or {}, payload["namespace"], mem)
    return payload


#: Counts of the import response that say what a restore left out or matched.
_RECONCILIATION_COUNTS = (
    "skipped",
    "deleted_skipped",
    "vault_skipped",
    "kg_triples_unattached_skipped",
    "sidecars_imported",
    "sidecars_skipped",
    "sidecars_failed",
    "sidecars_deleted_skipped",
    "sidecars_vault_skipped",
)


#: The fields of a sidecar entry that name a memory, and the ones only a graph
#: row has.
_REFERENCE_FIELDS = ("record_id", "memory_id", "source_memory_id")
_GRAPH_REFERENCE_FIELDS = ("subject_id", "object_id")


def _names_refused(surface: str, row: Any, refused: set) -> bool:
    if not isinstance(row, dict):
        return False
    fields = _REFERENCE_FIELDS + (_GRAPH_REFERENCE_FIELDS if surface in ("kg_triples", "relations") else ())
    return any(isinstance(row.get(field), (str, int)) and str(row[field]) in refused for field in fields)


def _drop_refused_references(sidecars: Dict[str, Any], refused: set) -> tuple:
    """``(sidecars, dropped)`` without the entries that name a refused record.

    A record whose two ids disagree is refused, and its dependent rows could
    belong to either id, so an entry naming one of them is left out as well.
    """
    kept: Dict[str, Any] = {}
    dropped = 0
    for name, rows in sidecars.items():
        if isinstance(rows, dict):
            kept[name] = {key: value for key, value in rows.items() if str(key) not in refused}
        elif isinstance(rows, list):
            kept[name] = [row for row in rows if not _names_refused(name, row, refused)]
        else:
            kept[name] = rows
            continue
        dropped += len(rows) - len(kept[name])
    return kept, dropped


def _stable_id_from_mem(mem: dict) -> str:
    """Derive a deterministic, content-addressed id for a memory dict
    that came in without one. Hashing the canonical payload keeps
    re-imports of the same source idempotent — same input yields
    same id, so ON CONFLICT DO NOTHING does the right thing.

    Older versions used `f"imported_{id(mem):x}"` which is a Python
    process-local pointer address. Two runs against the same JSONL
    produced different ids and bypassed ON CONFLICT — Codex round-5
    finding. The hash is content-only (no timestamp, no source path),
    so it's stable across machines and Python versions, and identical
    content from any source dedupes naturally.
    """
    canonical = json.dumps(
        {k: mem.get(k) for k in sorted(mem.keys()) if mem.get(k) is not None},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]
    return f"imported_{digest}"


# ---------------------------------------------------------------------------
# Base importer
# ---------------------------------------------------------------------------


class BaseImporter:
    """Shared HTTP posting logic for all importers."""

    # MPF envelope constants (must match api/handlers/portability.py).
    MPF_VERSION = "0.1.1"
    MEMORY_PAYLOAD_VERSION = "mnemos-3.1"
    # Keep envelope bodies small enough to avoid request-size limits.
    MPF_BATCH_SIZE = 200

    def __init__(
        self,
        endpoint: str = "http://localhost:5002",
        api_key: str = None,
        category: str = "imported",
        dry_run: bool = False,
        preserve_metadata: bool = False,
        owner_id: str = None,
        namespace: str = None,
    ):
        self.endpoint = endpoint.rstrip("/")
        self.api_key = api_key
        self.category = category
        self.dry_run = dry_run
        self.owner_id = owner_id
        self.namespace = namespace
        # preserve_metadata routes through /v1/import (MPF envelope)
        # with preserve_owner=true, which requires a root bearer token
        # and keeps id/owner_id/namespace/timestamps verbatim.
        self.preserve_metadata = preserve_metadata
        # CHARON sidecar passthrough: when the input file is an MPF
        # envelope with kg_triples / memory_versions /
        # compression_manifest populated, _parse_source stashes the
        # original envelope here. Each request keeps the memory and its
        # history in the same transaction for the version snapshot trigger.
        self.source_envelope: Optional[Dict[str, Any]] = None
        self._source_system = "memory_import"
        self._public_aliases: dict[str, str] = {}
        # Records the source marks as vault data that an ordinary import
        # left out. Only a trusted restore (--preserve-metadata) carries them.
        self.vault_excluded = 0
        # What the server reported beside the imported and failed counts,
        # summed over all requests.
        self.reconciliation: Dict[str, int] = {}

    def _reconcile(self, body: dict) -> None:
        for name in _RECONCILIATION_COUNTS:
            value = body.get(name)
            entries = (
                {f"{name}.{key}": count for key, count in value.items()} if isinstance(value, dict) else {name: value}
            )
            for key, count in entries.items():
                if isinstance(count, int) and count:
                    self.reconciliation[key] = self.reconciliation.get(key, 0) + count

    def _with_reconciliation(self, stats: dict) -> dict:
        if self.reconciliation:
            stats["reconciliation"] = dict(self.reconciliation)
        return stats

    def _apply_scope_overrides(self, mem: dict) -> dict:
        if self.owner_id is None and self.namespace is None:
            return mem
        scoped = dict(mem)
        if self.owner_id is not None:
            scoped["owner_id"] = self.owner_id
        if self.namespace is not None:
            scoped["namespace"] = self.namespace
        return scoped

    def _post(self, memories: list) -> tuple:
        """POST a list of memories to MNEMOS.

        When ``preserve_metadata=True`` was set on the importer, routes
        through ``/v1/import`` (MPF envelope, batched) instead of the
        per-memory ``/memories`` path. The MPF path keeps the original
        id, owner_id, namespace, subcategory, timestamps, and
        provenance fields — needed for cross-version migrations.

        Returns:
            (ok_count, fail_count)
        """
        if self.preserve_metadata:
            # CHARON sidecar passthrough: if the source was an MPF
            # envelope WITH sidecars, preserve its restore groups.
            # The reconstruct-and-batch path (_post_mpf)
            # would split records and sidecars across multiple POSTs,
            # which leaves a window where the version-snapshot
            # trigger fires on the records batch before the sidecar
            # trailer arrives — collisions on (memory_id, version_num).
            if self.source_envelope is not None:
                if self.owner_id is not None or self.namespace is not None:
                    print(
                        "ERROR: --owner-id/--namespace cannot be applied to a source that carries sidecars "
                        "(history, graph, compression or deletion records); nothing was imported. "
                        "Restore it without the override.",
                        file=sys.stderr,
                    )
                    return 0, max(1, len(memories))
                return self._post_mpf_passthrough(memories)
            return self._post_mpf(memories)

        # A record that carries the id it had at its source goes through the
        # import endpoint without owner preservation, so the server applies
        # its deletion, ownership and classification rules to it under that
        # identity. Data that never had an id is created as new memories.
        vault_marked = [mem for mem in memories if _marks_vault(mem)]
        if vault_marked:
            self.vault_excluded += len(vault_marked)
            print(
                f"WARNING: {len(vault_marked)} record(s) are marked as vault data in the source and were "
                "NOT imported. Vault records are carried only by a trusted restore (--preserve-metadata "
                "with a root token).",
                file=sys.stderr,
            )
            memories = [mem for mem in memories if not _marks_vault(mem)]
        identified = [mem for mem in memories if mem.get("id")]
        ok = 0
        fail = 0
        if identified:
            if self.owner_id is not None or self.namespace is not None:
                print(
                    "WARNING: --owner-id/--namespace do not apply to records that carry a source id "
                    "unless --preserve-metadata is set; they are imported into the caller's own scope.",
                    file=sys.stderr,
                )
            ok, fail = self._post_mpf(identified, preserve_owner=False)
        for mem in memories:
            if mem.get("id"):
                continue
            mem = self._apply_scope_overrides(mem)
            if self.dry_run:
                preview = str(mem.get("content", ""))[:100].replace("\n", " ")
                cat = mem.get("category", self.category)
                tags = mem.get("tags", [])
                print(f"  DRY RUN  cat={cat!r} tags={tags}  content={preview!r}")
                ok += 1
                continue

            url = f"{self.endpoint}/v1/memories"
            data = json.dumps(mem).encode("utf-8")
            headers = {"Content-Type": "application/json"}
            if self.api_key:
                headers["Authorization"] = f"Bearer {self.api_key}"

            req = urllib.request.Request(url, data=data, headers=headers, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    if 200 <= resp.status < 300:
                        ok += 1
                    else:
                        print(f"  WARNING  HTTP {resp.status} for memory")
                        fail += 1
            except urllib.error.HTTPError as exc:
                print(f"  WARNING  POST failed {exc.code}: {exc.reason}")
                fail += 1
            except urllib.error.URLError as exc:
                print(f"  WARNING  POST error: {exc.reason}")
                fail += 1
            except Exception as exc:
                print(f"  WARNING  POST exception: {exc}")
                fail += 1

        return ok, fail

    def _post_mpf(self, memories: list, *, preserve_owner: bool = True) -> tuple:
        """POST memories as MPF envelope batches to /v1/import.

        Each entry in ``memories`` is the raw memory dict shape (with
        id, owner_id, namespace, created, ...). We wrap it into an
        MPFRecord with kind="memory" and payload_version matching the
        server's. Each batch respects the record count and encoded byte limits.

        ``preserve_owner=True`` is the trusted restore (root token; ids,
        owners and namespaces kept). ``False`` is the ordinary import: the
        server writes the records into the caller's own scope.
        """
        url = f"{self.endpoint}/v1/import" + ("?preserve_owner=true" if preserve_owner else "")
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        def _record(mem: dict) -> dict:
            # Absent fields are left out; the server defaults them.
            payload = _trusted_payload(mem, category=self.category, owner_id=self.owner_id, namespace=self.namespace)
            if preserve_owner and self._source_system == "mnemos":
                payload["category"] = mem.get("category")
            if not preserve_owner:
                # The server assigns an ordinary import its owner, namespace,
                # group and access mode. A vault designation is still passed
                # on so the server can refuse the record.
                for field in ("owner_id", "group_id", "permission_mode"):
                    payload.pop(field, None)
                payload.pop("namespace")
                if _marks_vault(mem):
                    payload["namespace"] = VAULT_NAMESPACE
            return {
                "id": mem.get("id") or _stable_id_from_mem(mem),
                "kind": "memory",
                "payload_version": self.MEMORY_PAYLOAD_VERSION,
                "payload": payload,
            }

        ok = 0
        fail = 0
        if preserve_owner:
            memories = _targets_first(memories)
        if self.dry_run:
            for mem in memories:
                preview = str(mem.get("content", ""))[:80].replace("\n", " ")
                print(f"  DRY RUN  id={mem.get('id')!r}  content={preview!r}")
            return len(memories), 0

        exported_at = datetime.now(timezone.utc).isoformat()

        def _envelope(batch: list) -> dict:
            envelope = {
                "mpf_version": self.MPF_VERSION,
                "source_system": self._source_system,
                "source_version": self.MEMORY_PAYLOAD_VERSION,
                # Required by both docs/mpf_v0.1.json and tools/mpf_validate.py.
                # Earlier importers omitted this and produced envelopes that
                # failed our own validator — added so the importer's output
                # round-trips through the schema check.
                "exported_at": exported_at,
                "records": [_record(m) for m in batch],
            }
            if self._public_aliases:
                from mnemos.domain.portability.schemas import MIF_BRIDGE_VERSION

                envelope["mpf_version"] = MIF_BRIDGE_VERSION
                envelope["public_aliases"] = {
                    record["id"]: self._public_aliases[record["id"]]
                    for record in envelope["records"] if record["id"] in self._public_aliases
                }
            return envelope

        # Preflight the encoded records, including each batch's alias map.
        # Keep only boundaries so a large file needs no second in-memory copy.
        limit = _request_bytes()
        overhead = len(json.dumps(_envelope([])).encode("utf-8"))
        bounds = [0]
        size = overhead
        for index, mem in enumerate(memories):
            cost = len(json.dumps(_envelope([mem])).encode("utf-8")) - overhead
            if overhead + cost > limit:
                print(f"  ERROR    record {index + 1} exceeds the {limit} byte import request limit", file=sys.stderr)
                return 0, len(memories)
            # Each additional list item and alias pair can add a comma and space.
            separators = (4 if self._public_aliases else 2) if index > bounds[-1] else 0
            if index - bounds[-1] >= self.MPF_BATCH_SIZE or size + separators + cost > limit:
                bounds.append(index)
                size = overhead
                separators = 0
            size += separators + cost
        bounds.append(len(memories))
        for number, (start, end) in enumerate(zip(bounds, bounds[1:]), 1):
            batch = memories[start:end]
            if not batch:
                continue
            data = json.dumps(_envelope(batch)).encode("utf-8")
            req = urllib.request.Request(url, data=data, headers=headers, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=120) as resp:
                    body = json.loads(resp.read())
                    self._reconcile(body)
                    imported = int(body.get("imported", 0))
                    skipped = int(body.get("skipped", 0))
                    failed = int(body.get("failed", 0))
                    failed += sum(int(v) for v in (body.get("sidecars_failed") or {}).values())
                    failed += sum(int(v) for v in (body.get("unsupported_kinds") or {}).values())
                    deleted_skipped = int(body.get("deleted_skipped", 0))
                    vault_skipped = int(body.get("vault_skipped", 0))
                    self.vault_excluded += vault_skipped
                    ok += imported
                    fail += failed
                    print(
                        f"  batch {number}: "
                        f"imported={imported} skipped={skipped} failed={failed}"
                        + (f" previously_deleted={deleted_skipped}" if deleted_skipped else "")
                        + (f" vault_excluded={vault_skipped}" if vault_skipped else "")
                    )
            except urllib.error.HTTPError as exc:
                detail = exc.read().decode("utf-8", "replace")[:300]
                print(f"  WARNING  /v1/import HTTP {exc.code}: {detail}")
                if self._public_aliases and exc.code == 415:
                    print("  ERROR    The destination must support MIF canonical identities.", file=sys.stderr)
                    return ok, fail + len(memories) - start
                fail += len(batch)
            except urllib.error.URLError as exc:
                print(f"  WARNING  /v1/import error: {exc.reason}")
                fail += len(batch)
            except Exception as exc:
                print(f"  WARNING  /v1/import exception: {exc}")
                fail += len(batch)

        return ok, fail

    def _post_mpf_passthrough(self, memories: list) -> tuple:
        """POST the source MPF envelope, splitting it by memory when large.

        Used when the parsed source was an MPF envelope WITH sidecars.
        A memory and its sidecar rows are always in the same request: the
        server's per-transaction version-snapshot trigger guard needs them
        together. Each request is its own transaction; after a failure the
        same file can be imported again, and rows already there are skipped.

        A request that fails counts as at least one failure even when the
        envelope carries no memory records (a deletion-log-only restore, for
        example), so the caller never reports it as a success.
        """
        url = f"{self.endpoint}/v1/import?preserve_owner=true"
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        if self.dry_run:
            for mem in memories:
                preview = str(mem.get("content", ""))[:80].replace("\n", " ")
                print(f"  DRY RUN  id={mem.get('id')!r}  content={preview!r}")
            sidecar_summary = ", ".join(
                f"{k}={len(self.source_envelope.get(k) or [])}" for k in _SIDECAR_KEYS if self.source_envelope.get(k)
            )
            if sidecar_summary:
                print(f"  DRY RUN  sidecars: {sidecar_summary}")
            return len(memories), 0

        try:
            requests = split_envelope(self.source_envelope, _request_bytes())
        except ValueError as exc:
            print(f"  ERROR    {exc}; nothing was imported", file=sys.stderr)
            return 0, max(1, len(memories))
        imported = failures = 0
        for number, envelope in enumerate(requests, 1):
            got, failed, sent = self._post_envelope(url, headers, envelope, max(1, len(envelope.get("records") or [])))
            imported += got
            failures += failed
            if not sent:
                # What follows may depend on this request; stop here.
                if number < len(requests):
                    print(f"  WARNING  stopped after request {number} of {len(requests)}; import the file again")
                    failures += sum(len(rest.get("records") or []) for rest in requests[number:])
                break
        return imported, failures

    def _post_envelope(self, url: str, headers: dict, envelope: dict, records: int) -> tuple:
        """Send one request; returns ``(imported, failures, accepted)``."""
        data = json.dumps(envelope).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                body = json.loads(resp.read())
                self._reconcile(body)
                imported = int(body.get("imported", 0))
                skipped = int(body.get("skipped", 0))
                failed = int(body.get("failed", 0))
                s_imp = body.get("sidecars_imported") or {}
                s_skip = body.get("sidecars_skipped") or {}
                s_fail = body.get("sidecars_failed") or {}
                print(f"  envelope: imported={imported} skipped={skipped} failed={failed}")
                for k in ("kg_triples", "memory_versions", "compression_manifest", "deletion_log"):
                    if s_imp.get(k) or s_skip.get(k) or s_fail.get(k):
                        print(
                            f"  sidecar  {k}: imported={s_imp.get(k, 0)} "
                            f"skipped={s_skip.get(k, 0)} failed={s_fail.get(k, 0)}"
                        )
                if body.get("deleted_skipped"):
                    print(f"  left out (recorded as deleted): {int(body['deleted_skipped'])} record(s)")
                diagnostics = [str(item) for item in body.get("errors") or []]
                for line in diagnostics[:20]:
                    print(f"  note     {line[:300]}")
                if len(diagnostics) > 20:
                    print(f"  note     ... {len(diagnostics) - 20} more")
                reported_failures = failed
                reported_failures += sum(int(v) for v in s_fail.values())
                reported_failures += sum(int(v) for v in (body.get("unsupported_kinds") or {}).values())
                # Later requests rely on the deletion records sent before them.
                return imported, reported_failures, not int(s_fail.get("deletion_log") or 0)
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")[:300]
            print(f"  WARNING  /v1/import HTTP {exc.code}: {detail}")
            return 0, records, False
        except urllib.error.URLError as exc:
            print(f"  WARNING  /v1/import error: {exc.reason}")
            return 0, records, False
        except Exception as exc:
            print(f"  WARNING  /v1/import exception: {exc}")
            return 0, records, False

    def run(self) -> dict:
        """Execute the import. Override in subclasses.

        Returns:
            {"imported": N, "failed": N, "skipped": N}
        """
        raise NotImplementedError


# ---------------------------------------------------------------------------
# JSON importer
# ---------------------------------------------------------------------------


class JsonImporter(BaseImporter):
    """Import MNEMOS JSON / JSONL export or simplified array of memory objects.

    Accepts three wire shapes:

    1. A plain JSON array of memory dicts.
    2. A wrapped object: ``{"memories": [...]}`` or ``{"data": [...]}``.
    3. An MPF envelope: ``{"mpf_version": "0.1.0", "records": [...]}``.
    4. JSONL — one memory dict per line. Enable with ``jsonl=True`` or
       by passing a file with a ``.jsonl`` suffix.

    When ``preserve_metadata=True`` the importer routes through
    ``/v1/import`` (MPF envelope, batched) so the original id,
    owner_id, namespace, subcategory, timestamps, and provenance
    fields are kept verbatim. Required for cross-version MNEMOS
    migrations.
    """

    def __init__(self, file_path: str, jsonl: bool = False, **kwargs):
        super().__init__(**kwargs)
        self.file_path = Path(file_path)
        # Explicit jsonl flag wins; otherwise infer from extension.
        self.jsonl = jsonl or self.file_path.suffix.lower() == ".jsonl"
        self._input_failures = 0
        # Every id a refused record states, on the record or in its payload.
        self._refused_ids: set = set()

    def _refuse(self, record: dict, reason: object) -> None:
        """Count one record as refused and remember the ids it states."""
        print(f"WARNING: {reason}; record refused", file=sys.stderr)
        self._input_failures += 1
        for value in (record.get("id"), record["payload"].get("id")):
            if value is not None:
                self._refused_ids.add(str(value))

    def _refuse_unapplied_deletions(self, records: int) -> list:
        """Refuse an input whose deletion records this run would not send.

        Records are not imported apart from the deletion records their file
        states for them.
        """
        print(
            "ERROR: the input carries deletion records, which are applied only with --preserve-metadata; "
            "nothing was imported.",
            file=sys.stderr,
        )
        self._input_failures += max(1, records)
        return []

    def _without_refused(self, sidecars: Dict[str, Any]) -> Dict[str, Any]:
        if not self._refused_ids:
            return sidecars
        kept, dropped = _drop_refused_references(sidecars, self._refused_ids)
        if dropped:
            print(f"WARNING: {dropped} sidecar row(s) belong to refused records and are left out", file=sys.stderr)
            self._input_failures += dropped
        return kept

    def _parse_source(self) -> list:
        """Return a list of raw memory dicts regardless of input shape."""
        try:
            return self._read_source()
        except json.JSONDecodeError as exc:
            print(f"ERROR: Cannot parse JSON in {self.file_path}: {exc}. Nothing was imported.", file=sys.stderr)
            self._input_failures += 1
            return []
        except (OSError, ValueError) as exc:
            print(f"ERROR: Cannot read {self.file_path}: {exc}. Nothing was imported.", file=sys.stderr)
            self._input_failures += 1
            return []

    def _check_deletions(self, source: dict) -> None:
        entries = source.get("deletion_log")
        if entries is None or entries == []:
            return
        if not isinstance(entries, list):
            raise ValueError("deletion_log must be an array")
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("record_id"), str) or not entry["record_id"].strip():
                raise ValueError("each deletion needs a record_id")
            if not isinstance(entry.get("deleted_at"), str):
                raise ValueError("each deletion needs a deleted_at timestamp")
            try:
                moment = datetime.fromisoformat(entry["deleted_at"].replace("Z", "+00:00"))
                if moment.tzinfo:
                    moment.astimezone(timezone.utc)
            except (ValueError, OverflowError) as exc:
                raise ValueError("each deletion needs a valid deleted_at timestamp") from exc
        if self._refused_ids:
            raise ValueError("the file contains deletions and conflicting record identities")

    def _read_source(self) -> list:
        if self.jsonl:
            items = []
            # mpf_records — lines that were already MPF-shaped
            # ({id, kind, payload_version, payload}). Pass through
            # verbatim when building the passthrough envelope.
            mpf_records: list = []
            # flat_memory_lines — flat memory-dict lines with no
            # MPF wrapping. If a sidecar trailer arrives later,
            # these get converted to MPF records on the fly so
            # they reach the passthrough envelope (Codex round-4
            # finding: silently dropping these is wrong).
            flat_memory_lines: list = []
            jsonl_sidecars: Dict[str, Any] = {}

            def bad_line(number: int, exc: json.JSONDecodeError) -> None:
                print(f"WARNING: line {number}: bad JSON ({exc})", file=sys.stderr)
                self._input_failures += 1

            lines = numbered_lines(
                self.file_path, label=self.file_path.name, on_bad_line=None if self.preserve_metadata else bad_line
            )
            with contextlib.closing(lines):
                for line_num, parsed in lines:
                    # CHARON sidecar trailer:
                    # memory_export.py jsonl mode emits a final line
                    # {"mpf_sidecars": true, "kg_triples": [...], ...}
                    # carrying any populated sidecar arrays. Detect
                    # and capture into source_envelope so the
                    # passthrough path picks them up.
                    if isinstance(parsed, dict) and parsed.get("mpf_sidecars") is True:
                        self._check_deletions(parsed)
                        for k in _SIDECAR_KEYS:
                            arr = parsed.get(k)
                            if arr:
                                jsonl_sidecars[k] = arr
                        continue
                    if parsed.get("deletion_log") is not None:
                        raise ValueError("JSONL deletion records require a sidecar trailer")
                    # Per-line MPF record unwrap:
                    # memory_export.py emits one full MPF record per
                    # line ({id, kind, payload_version, payload}),
                    # not a flat memory dict. Detect that shape and
                    # unwrap the payload (promoting envelope id into
                    # the payload) so the rest of the pipeline treats
                    # it uniformly with the one-shot JSON path. Codex
                    # caught the asymmetry: exporter said "round-trips
                    # via memory_import --jsonl", but every line was
                    # getting dropped as empty because content lived
                    # at payload.content, not top-level content.
                    if (
                        isinstance(parsed, dict)
                        and parsed.get("kind") == "memory"
                        and isinstance(parsed.get("payload"), dict)
                    ):
                        try:
                            payload = flatten_memory_record(parsed)
                        except MpfRecordIdConflict as exc:
                            self._refuse(parsed, f"line {line_num}: {exc}")
                            continue
                        items.append(payload)
                        # Keep the original record shape so we can
                        # rebuild a verbatim envelope below if a
                        # trailer was seen.
                        mpf_records.append(parsed)
                    else:
                        items.append(parsed)
                        # Track flat memory dicts in case a trailer
                        # arrives later and we need to lift them
                        # into MPF shape.
                        if isinstance(parsed, dict) and parsed.get("content"):
                            flat_memory_lines.append(parsed)
            # Trailer-aware source_envelope construction (Codex
            # round-3 finding): always materialize the passthrough
            # envelope when sidecars are present in preserve_metadata
            # mode, even if the records list is empty (sidecar-only
            # input) or the JSONL has flat memory dicts rather than
            # MPF record lines. Otherwise sidecars get silently
            # dropped on these shapes.
            jsonl_sidecars = self._without_refused(jsonl_sidecars)
            if self.preserve_metadata and mpf_records and len(mpf_records) == len(items):
                self._source_system = "mnemos"
            if jsonl_sidecars and self.preserve_metadata:
                # When a sidecar trailer is present, both MPF-shaped
                # lines AND flat memory dicts must reach the
                # passthrough envelope. Lift the flat dicts into MPF
                # records here using the same wrapping logic the
                # JSON envelope path uses, so a flat-records-plus-
                # trailer JSONL imports identically to one-shot JSON.
                lifted: list = []
                for mem in flat_memory_lines:
                    payload = _trusted_payload(mem, category=self.category)
                    lifted.append(
                        {
                            "id": mem.get("id") or _stable_id_from_mem(mem),
                            "kind": "memory",
                            "payload_version": self.MEMORY_PAYLOAD_VERSION,
                            "payload": payload,
                        }
                    )

                all_records = mpf_records + lifted
                has_provenance = any(r.get("provenance") is not None for r in mpf_records)
                self.source_envelope = {
                    "mpf_version": "0.2.0" if has_provenance else self.MPF_VERSION,
                    "source_system": self._source_system,
                    "source_version": self.MEMORY_PAYLOAD_VERSION,
                    "exported_at": datetime.now(timezone.utc).isoformat(),
                    # Carry MPF-shaped + lifted-flat records. May be
                    # empty for trailer-only inputs. The server
                    # accepts records=[] as valid (sidecar-only
                    # imports are a documented use-case).
                    "records": all_records,
                    **jsonl_sidecars,
                }
                if not all_records:
                    print(
                        f"  passthrough: trailer-only ({', '.join(jsonl_sidecars)})",
                        file=sys.stderr,
                    )
                elif lifted:
                    print(
                        f"  passthrough: {len(mpf_records)} MPF records + "
                        f"{len(lifted)} flat-memory-records lifted into MPF",
                        file=sys.stderr,
                    )
            elif jsonl_sidecars and not self.preserve_metadata:
                # Without preserve_metadata the per-record path is
                # used, which can't carry sidecars. Warn loudly so
                # operators don't get a silent partial import.
                kinds = ", ".join(jsonl_sidecars.keys())
                print(
                    f"WARNING: input JSONL contains sidecars ({kinds}) "
                    "but --preserve-metadata is not set; sidecars will "
                    "NOT be imported. Re-run with --preserve-metadata "
                    "to use the CHARON envelope passthrough path.",
                    file=sys.stderr,
                )
                if not items:
                    # Nothing but sidecars, and none of them was submitted.
                    self._input_failures += 1
                if jsonl_sidecars.get("deletion_log"):
                    return self._refuse_unapplied_deletions(len(items))
            return items

        raw = read_bounded_text(self.file_path, label=self.file_path.name)
        data = loads_strict(raw, label=self.file_path.name)

        # MPF envelope → flatten records back to payload dicts
        # (with the envelope id promoted into the payload).
        if isinstance(data, dict) and "records" in data and "mpf_version" in data:
            if self.preserve_metadata and data.get("source_system") == "mnemos":
                self._source_system = "mnemos"
            if not isinstance(data["records"], list):
                raise ValueError("records must be an array")
            flat = []
            refused: list = []
            for rec in data.get("records", []):
                if not isinstance(rec, dict):
                    continue
                if rec.get("kind") != "memory":
                    continue
                try:
                    payload = flatten_memory_record(rec)
                except MpfRecordIdConflict as exc:
                    self._refuse(rec, exc)
                    refused.append(id(rec))
                    continue
                flat.append(payload)
            self._check_deletions(data)
            if refused:
                # A refused record is not forwarded on the passthrough path
                # either.
                data = {
                    **data,
                    "records": [rec for rec in data.get("records", []) if id(rec) not in refused],
                    **self._without_refused({key: data[key] for key in _SIDECAR_KEYS if data.get(key)}),
                }
            # CHARON sidecar passthrough: if any sidecar array is
            # present in the source envelope, keep the whole envelope
            # for grouping records with their dependent rows.
            # This is what guarantees the records and the sidecars hit
            # the server inside one transaction — required for the
            # version-snapshot-trigger guard to scope correctly.
            has_sidecars = any(data.get(k) for k in _SIDECAR_KEYS)
            if has_sidecars and self.preserve_metadata:
                self.source_envelope = data
            elif has_sidecars and not self.preserve_metadata:
                # Symmetric with the JSONL trailer warning — the
                # records-only path can't carry sidecars, so we'd
                # silently drop them. Emit a loud warning so the
                # operator knows their export+import round-trip
                # lost data (Codex round-27 finding). Mirror's the
                # JSONL trailer-without-preserve-metadata warning.
                kinds = ", ".join(k for k in _SIDECAR_KEYS if data.get(k))
                print(
                    f"WARNING: input MPF envelope contains sidecars "
                    f"({kinds}) but --preserve-metadata is not set; "
                    "sidecars will NOT be imported. Re-run with "
                    "--preserve-metadata to use the CHARON envelope "
                    "passthrough path.",
                    file=sys.stderr,
                )
                if not flat:
                    # Nothing but sidecars, and none of them was submitted.
                    self._input_failures += 1
                if data.get("deletion_log"):
                    return self._refuse_unapplied_deletions(len(flat))
            return flat

        # Wrapped export format: {"memories": [...]}
        if isinstance(data, dict):
            if data.get("deletion_log") is not None:
                raise ValueError("deletion records require an MPF envelope")
            if "memories" in data or "data" in data:
                data = data.get("memories", data.get("data"))
            else:
                bounds = import_limits()
                if len(data) > bounds.records:
                    raise ValueError(f"more than {bounds.records} records")
                for item in data.values():
                    if len(json.dumps(item, ensure_ascii=False).encode("utf-8", "surrogatepass")) > bounds.record_bytes:
                        raise ValueError(f"record exceeds {bounds.record_bytes} bytes")
                data = list(data.values())

        if not isinstance(data, list):
            print("ERROR: JSON must be an array, wrapped object, or MPF envelope", file=sys.stderr)
            self._input_failures += 1
            return []
        return data

    def run(self) -> dict:
        stats = {"imported": 0, "failed": 0, "skipped": 0}
        raw_items = self._parse_source()
        if self._input_failures and not raw_items:
            stats["failed"] = self._input_failures
            print(f"Result: 0 imported, {stats['failed']} failed")
            return stats

        memories = []
        native_restore = self.preserve_metadata and self._source_system == "mnemos"
        for item in raw_items:
            if not isinstance(item, dict):
                stats["skipped"] += 1
                continue
            content = item.get("content", "")
            if not (native_restore and isinstance(item.get("content"), str)) and not str(content or "").strip():
                stats["skipped"] += 1
                continue

            if self.preserve_metadata:
                # Pass-through the whole record; BaseImporter._post_mpf
                # pulls what it needs.
                mem = dict(item)
                mem["content"] = str(content)
                if not native_restore:
                    mem.setdefault("category", self.category)
            else:
                # Ordinary path — content/cat/tags/metadata. A record that
                # carries a source id keeps it, with the portable fields the
                # import endpoint accepts, so it is imported under that
                # identity instead of being created as an unrelated memory.
                mem = {
                    "content": str(content).strip(),
                    "category": item.get("category", self.category),
                    "tags": item.get("tags", []),
                    "metadata": item.get("metadata", {}),
                }
                if _marks_vault(item):
                    # Keep the designation so the record is refused, not
                    # filed in an open namespace.
                    mem["namespace"] = VAULT_NAMESPACE
                if item.get("id"):
                    mem["id"] = str(item["id"])
                    for key in _PORTABLE_PAYLOAD_FIELDS:
                        if item.get(key) is not None:
                            mem[key] = item[key]
                    tags = mem.pop("tags") or []
                    if tags and isinstance(mem["metadata"], dict) and "tags" not in mem["metadata"]:
                        mem["metadata"] = {**mem["metadata"], "tags": tags}
            memories.append(mem)

        print(f"Loaded {len(memories)} memories from {self.file_path.name} ({stats['skipped']} skipped)")

        ok, fail = self._post(memories)
        stats["imported"] = ok
        stats["failed"] = fail + self._input_failures
        if self.vault_excluded:
            stats["vault_excluded"] = self.vault_excluded
        print(
            f"Result: {ok} imported, {stats['failed']} failed"
            + (f", {self.vault_excluded} vault record(s) excluded" if self.vault_excluded else "")
        )
        return self._with_reconciliation(stats)


# ---------------------------------------------------------------------------
# CSV importer
# ---------------------------------------------------------------------------


class CsvImporter(BaseImporter):
    """Import rows from a CSV file with configurable column mapping."""

    def __init__(
        self,
        file_path: str,
        content_col: str,
        category_col: str = None,
        tags_col: str = None,
        id_col: str = None,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.file_path = Path(file_path)
        self.content_col = content_col
        self.category_col = category_col
        self.tags_col = tags_col
        self.id_col = id_col

    def run(self) -> dict:
        stats = {"imported": 0, "failed": 0, "skipped": 0}

        try:
            fh = self.file_path.open(newline="", encoding="utf-8-sig")
        except OSError as exc:
            print(f"ERROR: Cannot read {self.file_path}: {exc}", file=sys.stderr)
            stats["failed"] = 1
            return stats

        with fh:
            reader = csv.DictReader(fh)
            if self.content_col not in (reader.fieldnames or []):
                print(f"ERROR: Column '{self.content_col}' not in CSV. Available: {reader.fieldnames}", file=sys.stderr)
                stats["failed"] = 1
                return stats

            memories = []
            for row_num, row in enumerate(reader, start=2):
                content = (row.get(self.content_col) or "").strip()
                if not content:
                    stats["skipped"] += 1
                    continue

                category = self.category
                if self.category_col:
                    category = (row.get(self.category_col) or self.category).strip()

                tags = []
                if self.tags_col:
                    raw_tags = row.get(self.tags_col, "")
                    tags = [t.strip() for t in raw_tags.split(",") if t.strip()]

                meta = {"source_file": self.file_path.name, "row": row_num}
                if self.id_col:
                    meta["original_id"] = row.get(self.id_col, "")

                memories.append(
                    {
                        "content": content,
                        "category": category,
                        "tags": tags,
                        "metadata": meta,
                    }
                )

        print(f"Loaded {len(memories)} rows from {self.file_path.name} ({stats['skipped']} skipped)")

        ok, fail = self._post(memories)
        stats["imported"] = ok
        stats["failed"] = fail
        print(f"Result: {ok} imported, {fail} failed")
        return stats


# ---------------------------------------------------------------------------
# ChatGPT importer
# ---------------------------------------------------------------------------

# Keywords that suggest a decision-type memory
_DECISION_KEYWORDS = re.compile(
    r"\b(decide[ds]?|decision|chose|chosen|pick|picked|select|selected|opt|opted|"
    r"go with|going with|prefer|preferred|recommend|recommended|should|must|will use|"
    r"architecture|strategy|approach|plan|design)\b",
    re.IGNORECASE,
)


class ChatGPTImporter(BaseImporter):
    """Import OpenAI conversations.json export into MNEMOS memories."""

    def __init__(self, file_path: str, **kwargs):
        super().__init__(**kwargs)
        self.file_path = Path(file_path)

    def _parse_message_content(self, content_obj) -> str:
        """Extract text from a message content object (parts array or string)."""
        if isinstance(content_obj, str):
            return content_obj
        if isinstance(content_obj, dict):
            parts = content_obj.get("parts", [])
            texts = []
            for p in parts:
                if isinstance(p, str):
                    texts.append(p)
                elif isinstance(p, dict):
                    texts.append(p.get("text", "") or p.get("content", ""))
            return "\n".join(t for t in texts if t)
        return ""

    def _classify_category(self, text: str) -> str:
        """Classify memory as 'decisions' or 'patterns' based on content."""
        if _DECISION_KEYWORDS.search(text):
            return "decisions"
        return "patterns"

    def run(self) -> dict:
        stats = {"imported": 0, "failed": 0, "skipped": 0}

        try:
            raw = read_bounded_text(self.file_path, label=self.file_path.name)
        except (OSError, ValueError) as exc:
            print(f"ERROR: Cannot read {self.file_path}: {exc}", file=sys.stderr)
            stats["failed"] = 1
            return stats

        try:
            conversations = loads_strict(raw)
        except json.JSONDecodeError as exc:
            print(f"ERROR: Cannot parse JSON: {exc}", file=sys.stderr)
            stats["failed"] = 1
            return stats

        if not isinstance(conversations, list):
            print("ERROR: Expected a top-level JSON array of conversations", file=sys.stderr)
            stats["failed"] = 1
            return stats

        memories = []

        for conv in conversations:
            title = conv.get("title", "Untitled")
            create_time = conv.get("create_time")
            conv_date = None
            if create_time:
                try:
                    conv_date = datetime.fromtimestamp(float(create_time), tz=timezone.utc).isoformat()
                except (ValueError, TypeError, OSError):
                    conv_date = None

            mapping = conv.get("mapping", {})
            if not mapping:
                stats["skipped"] += 1
                continue

            # Build ordered list of messages from the mapping
            # mapping is {node_id: {id, message, parent, children}}
            ordered_nodes = []
            node_map = {}
            for node_id, node in mapping.items():
                msg = node.get("message")
                if msg:
                    node_map[node_id] = msg

            # Walk tree to get ordered messages (find root then traverse)
            # Find nodes with no parent or parent not in mapping
            child_ids = set()
            for node in mapping.values():
                for cid in node.get("children", []):
                    child_ids.add(cid)

            roots = [nid for nid in mapping if nid not in child_ids]

            def _walk(nid, depth=0):
                node = mapping.get(nid, {})
                msg = node.get("message")
                if msg:
                    ordered_nodes.append(msg)
                for child_id in node.get("children", []):
                    _walk(child_id, depth + 1)

            for root in roots:
                _walk(root)

            # Pair user → assistant messages
            prev_user_text = None
            for msg in ordered_nodes:
                author = (msg.get("author") or {}).get("role", "")
                content_obj = msg.get("content") or {}
                text = self._parse_message_content(content_obj).strip()

                if author == "user":
                    prev_user_text = text
                elif author == "assistant" and text and len(text) >= 100:
                    combined = text
                    if prev_user_text:
                        combined = f"Q: {prev_user_text}\nA: {text}"
                        prev_user_text = None

                    # Honor an explicit --category override; only auto-classify
                    # when the operator left the flag unset (CLI default for
                    # the chatgpt subcommand is None). Earlier behaviour
                    # silently reclassified every assistant turn as
                    # `decisions` / `patterns`, ignoring the operator's
                    # explicit lineage choice.
                    category = self.category if self.category else self._classify_category(combined)
                    meta = {
                        "conversation_title": title,
                        "source_file": self.file_path.name,
                        "import_tool": "chatgpt_import",
                    }
                    if conv_date:
                        meta["conversation_date"] = conv_date

                    memories.append(
                        {
                            "content": combined,
                            "category": category,
                            "tags": ["chatgpt", "conversation"],
                            "metadata": meta,
                        }
                    )

        print(f"Extracted {len(memories)} assistant messages from {len(conversations)} conversation(s)")

        ok, fail = self._post(memories)
        stats["imported"] = ok
        stats["failed"] = fail
        stats["skipped"] += len(conversations) - ok - fail
        print(f"Result: {ok} imported, {fail} failed")
        return stats


# ---------------------------------------------------------------------------
# Obsidian importer
# ---------------------------------------------------------------------------


def _parse_yaml_frontmatter(text: str) -> tuple:
    """Parse YAML frontmatter delimited by '---'.

    Returns:
        (frontmatter_dict, body_text)  — frontmatter_dict is {} if not present.
    """
    if not text.startswith("---"):
        return {}, text

    end_idx = text.find("\n---", 3)
    if end_idx == -1:
        return {}, text

    fm_text = text[3:end_idx].strip()
    body = text[end_idx + 4 :].strip()

    fm = {}
    for line in fm_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if ":" in line:
            key, _, value = line.partition(":")
            key = key.strip()
            value = value.strip()

            # Handle inline list: [a, b, c]
            if value.startswith("[") and value.endswith("]"):
                inner = value[1:-1]
                fm[key] = [v.strip().strip("\"'") for v in inner.split(",") if v.strip()]
            # Handle quoted string
            elif value.startswith('"') and value.endswith('"'):
                fm[key] = value[1:-1]
            elif value.startswith("'") and value.endswith("'"):
                fm[key] = value[1:-1]
            # Handle YAML list continuation (simple single-line case)
            else:
                fm[key] = value

    return fm, body


class ObsidianImporter(BaseImporter):
    """Import Obsidian vault (.md files with optional YAML frontmatter)."""

    def __init__(self, vault_path: str, **kwargs):
        super().__init__(**kwargs)
        self.vault_path = Path(vault_path)

    def run(self) -> dict:
        stats = {"imported": 0, "failed": 0, "skipped": 0}

        if not self.vault_path.is_dir():
            print(f"ERROR: Not a directory: {self.vault_path}", file=sys.stderr)
            stats["failed"] = 1
            return stats

        md_files = [p for p in self.vault_path.rglob("*.md") if ".obsidian" not in p.parts]
        md_files.sort()
        print(f"Found {len(md_files)} markdown file(s) in vault (excluding .obsidian/)")

        memories = []
        for fpath in md_files:
            try:
                text = fpath.read_text(encoding="utf-8")
            except Exception as exc:
                print(f"  SKIP  {fpath.name}: cannot read ({exc})")
                stats["skipped"] += 1
                stats["failed"] += 1
                continue

            fm, body = _parse_yaml_frontmatter(text)

            if not body.strip():
                stats["skipped"] += 1
                continue

            # Tags from frontmatter
            raw_tags = fm.get("tags", fm.get("tag", []))
            if isinstance(raw_tags, str):
                tags = [t.strip() for t in raw_tags.split(",") if t.strip()]
            elif isinstance(raw_tags, list):
                tags = [str(t).strip() for t in raw_tags if t]
            else:
                tags = []

            # Category from frontmatter, else parent directory name
            category = fm.get("category", fm.get("type", None))
            if not category:
                parent = fpath.parent
                if parent != self.vault_path:
                    category = parent.name
                else:
                    category = self.category

            meta = {
                "source_file": fpath.name,
                "source_path": str(fpath.resolve()),
                "vault": str(self.vault_path.resolve()),
                "import_tool": "obsidian_import",
                "import_date": datetime.now(timezone.utc).isoformat(),
            }
            # Carry over any other frontmatter fields as metadata
            for k, v in fm.items():
                if k not in ("tags", "tag", "category", "type"):
                    meta[f"fm_{k}"] = v

            memories.append(
                {
                    "content": body.strip(),
                    "category": str(category),
                    "tags": tags,
                    "metadata": meta,
                }
            )

        print(f"Prepared {len(memories)} memories ({stats['skipped']} files skipped)")

        ok, fail = self._post(memories)
        stats["imported"] = ok
        stats["failed"] += fail
        print(f"Result: {ok} imported, {stats['failed']} failed")
        return stats


# ---------------------------------------------------------------------------
# Text importer
# ---------------------------------------------------------------------------


class TextImporter(BaseImporter):
    """Import plain .txt or .md files — one memory per file or per paragraph."""

    SUPPORTED_EXTENSIONS = {".txt", ".md"}

    def __init__(
        self,
        source: str,
        per_paragraph: bool = False,
        min_paragraph_chars: int = 50,
        recursive: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.source = Path(source)
        self.per_paragraph = per_paragraph
        self.min_paragraph_chars = min_paragraph_chars
        self.recursive = recursive
        self._invalid_source = False

    def _collect_files(self) -> list:
        if self.source.is_file():
            return [self.source]
        if not self.source.is_dir():
            print(f"ERROR: Not a file or directory: {self.source}", file=sys.stderr)
            self._invalid_source = True
            return []
        glob = "**/*" if self.recursive else "*"
        return sorted(
            p for p in self.source.glob(glob) if p.is_file() and p.suffix.lower() in self.SUPPORTED_EXTENSIONS
        )

    def run(self) -> dict:
        stats = {"imported": 0, "failed": 0, "skipped": 0}

        files = self._collect_files()
        if not files:
            print(f"No supported files found in {self.source}")
            if self._invalid_source:
                stats["failed"] = 1
            return stats

        print(f"Found {len(files)} file(s)")
        memories = []

        for fpath in files:
            try:
                text = fpath.read_text(encoding="utf-8").strip()
            except Exception as exc:
                print(f"  SKIP  {fpath.name}: cannot read ({exc})")
                stats["skipped"] += 1
                stats["failed"] += 1
                continue

            if not text:
                stats["skipped"] += 1
                continue

            meta = {
                "source_file": fpath.name,
                "source_path": str(fpath.resolve()),
                "import_tool": "text_import",
                "import_date": datetime.now(timezone.utc).isoformat(),
            }

            if self.per_paragraph:
                paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
                for para in paragraphs:
                    if len(para) < self.min_paragraph_chars:
                        continue
                    memories.append(
                        {
                            "content": para,
                            "category": self.category,
                            "tags": [fpath.suffix.lstrip("."), "text"],
                            "metadata": dict(meta),
                        }
                    )
            else:
                memories.append(
                    {
                        "content": text,
                        "category": self.category,
                        "tags": [fpath.suffix.lstrip("."), "text"],
                        "metadata": meta,
                    }
                )

        print(f"Prepared {len(memories)} memories")

        ok, fail = self._post(memories)
        stats["imported"] = ok
        stats["failed"] += fail
        print(f"Result: {ok} imported, {stats['failed']} failed")
        return stats


# ---------------------------------------------------------------------------
# MIF bundle import
# ---------------------------------------------------------------------------


class MifImporter(BaseImporter):
    """Import a MIF 1.5 bundle (directory of concept files) into MNEMOS, via the
    mnemos-core CHARON MIF primitives. The concept's base type (``mif_type``) is
    folded into ``metadata.mif_type`` so it persists on every backend (Phase 2a)
    and round-trips on a later export."""

    def __init__(self, source: str, restore_vault: bool = False, **kwargs):
        super().__init__(**kwargs)
        self.source = source
        self.restore_vault = restore_vault
        self._deletion_records = 0
        self._sidecar_only = 0
        self._sidecar_vault = 0
        self._citations_projected = False

    def _with_memory_row(
        self, mem: dict, row: Optional[dict], tags: Optional[list] = None, *, restore_vault_citations: bool = False
    ) -> dict:
        """``mem`` with the exact row a full bundle holds, for a trusted restore.

        The same authority as the store-side importer: the concept states what
        is visible; an unedited body takes the row's own text and fields.
        """
        from mnemos.portability import charon as mif_charon

        if not self.preserve_metadata:
            return mem
        if row and mif_charon._body_edited(mem, row):
            if row.get("archived_at") or row.get(mif_charon.ARCHIVE_FIELD) is not None:
                raise ValueError(f"the concept of archived memory {row.get('id')!r} was edited")
        merged = mif_charon._jsonable(mif_charon._merge_memory_import_row(
            mem,
            row,
            citations_projected=getattr(self, "_citations_projected", False),
            restore_vault_citations=restore_vault_citations,
        ))
        if row is not None:
            merged["memory_tags"] = mif_charon.restored_tags(mem, row, tags)
        derivation = dict(merged.get("derivation") or {})
        for source, field in (("prov_kind", "provenance"), ("morpheus_run_id", "morpheus_run_id")):
            if merged.get(source) is not None:
                derivation[field] = merged[source]
        sources = merged.get("source_memory_ids") or merged.get("source_memories")
        if sources:
            if isinstance(sources, str):
                sources = json.loads(sources)
            if not isinstance(sources, list) or not all(isinstance(item, str) for item in sources):
                raise ValueError("MIF lineage requires a list of source memory ids")
            derivation["source_memory_ids"] = sources
        if derivation:
            merged["derivation"] = derivation
        if row and row.get("embedding"):
            print(
                f"WARNING: {row.get('id')}: this command does not restore embedding; "
                "use the store-side bundle restore to keep them.",
                file=sys.stderr,
            )
        return merged

    def _read(self) -> tuple:
        """``([(memory, is vault), ...], vault restore allowed)`` of the source.

        A container is expanded once, and its manifest, concepts and memory
        rows are read from that one copy. Vault concepts are imported only as
        a consenting trusted restore: the operator asks for it
        (``--restore-vault`` together with ``--preserve-metadata``) and the
        bundle's manifest states that it holds the vault unredacted.
        """
        from mnemos.portability import charon as mif_charon

        with mif_charon.open_bundle(self.source) as bundle:
            loaded, memory_rows, manifest = mif_charon.read_bundle(bundle)
            self._deletion_records = len(mif_charon.bundle_deletion_records(bundle))
        allowed = self.restore_vault and self.preserve_metadata and mif_charon.states_unredacted_vault(manifest)
        mif_charon.check_native_mapping(loaded, memory_rows)
        vault_rows, vault_concepts = mif_charon.vault_designations(loaded, memory_rows)
        if allowed:
            loaded.require_representable_vault_citations(vault_concepts)
        inventory = manifest.get("sidecar_only") or []
        if not isinstance(inventory, list):
            raise ValueError("sidecar_only must be a list of memory ids")
        self._sidecar_only = len(inventory)
        self._sidecar_vault = sum(str(mid) in vault_rows for mid in inventory)
        if self.preserve_metadata and manifest.get("mode") == "full":
            self._source_system = "mnemos"
        projected = manifest.get("projected")
        self._citations_projected = isinstance(projected, list) and "citations" in projected
        mif_charon.attach_bundle_archives(loaded, memory_rows)
        rows = {str(row["id"]): row for row in memory_rows if row.get("id") is not None}
        tags = getattr(loaded, "tags", {})
        redacted_vault = getattr(loaded, "redacted_vault", ())
        self._public_aliases = dict(getattr(loaded, "public_aliases", {}))
        concepts = []
        for mem, urn, _, _ in loaded:
            row = rows.get(str(mem.get("id")))
            memory = self._with_memory_row(
                mem, row, tags.get(urn), restore_vault_citations=allowed and urn not in redacted_vault,
            )
            if urn in self._public_aliases:
                memory = {**memory, "id": urn}
            elif self.preserve_metadata and row and "category" in row and row["category"] is None:
                if urn not in loaded.explicit_categories:
                    memory["category"] = None
            concepts.append((memory, urn in vault_concepts))
        return concepts, allowed

    def run(self) -> dict:
        source_path = Path(self.source)
        is_container = source_path.name.endswith(".corpus.json") and source_path.is_file()
        if not (source_path.is_dir() or is_container):
            print(f"ERROR: Not a MIF bundle directory or container: {source_path}", file=sys.stderr)
            return {"imported": 0, "failed": 1, "skipped": 0}

        from mnemos.portability import mif as mif_format

        try:
            loaded, vault_allowed = self._read()
        except (OSError, ValueError) as exc:
            print(f"ERROR: Cannot read MIF bundle {source_path}: {exc}", file=sys.stderr)
            return {"imported": 0, "failed": 1, "skipped": 0}
        if self._sidecar_only and self.preserve_metadata:
            excluded = self._sidecar_vault + sum(vault for _, vault in loaded)
            print(
                f"ERROR: This bundle includes {self._sidecar_only} memory row(s) only in the sidecar. "
                f"Nothing was imported. Use the store-side bundle restore. Vault rows left out: {excluded}.",
                file=sys.stderr,
            )
            return {
                "imported": 0, "failed": len(loaded) + self._sidecar_only, "skipped": 0,
                "vault_skipped": excluded, "vault_excluded": excluded,
            }
        if self._deletion_records:
            # This command sends concepts only. A bundle that also states
            # deletions is restored where both are applied together.
            print(
                f"ERROR: MIF bundle {source_path} carries {self._deletion_records} deletion record(s), which this "
                "command cannot apply; nothing was imported. Use the store-side bundle restore.",
                file=sys.stderr,
            )
            return {"imported": 0, "failed": max(1, len(loaded)), "skipped": 0}
        if self.restore_vault and not vault_allowed:
            print(
                "WARNING: --restore-vault needs --preserve-metadata and a bundle whose manifest states "
                "vault_included=true and vault_redacted=false; vault concepts are left out.",
                file=sys.stderr,
            )
        vault_skipped = 0
        payloads = []
        for mem, is_vault in loaded:
            if is_vault and not vault_allowed:
                vault_skipped += 1
                continue
            mif_type = mem.pop("mif_type", None)
            meta = mem.get("metadata") if isinstance(mem.get("metadata"), dict) else {}
            if is_vault and not _marks_vault(mem):
                # Only the bundle's memory row states it; the restored record
                # keeps the designation.
                meta = {**meta, VAULTED_METADATA_KEY: True}
            if mif_type:
                meta = {**meta, "mif_type": mif_type}
            payload = {
                "content": mem.get("content", ""),
                "category": mem.get("category") or self.category,
                "namespace": self.namespace or mem.get("namespace") or "default",
            }
            if mem.get("subcategory"):
                payload["subcategory"] = mem["subcategory"]
            if self.owner_id:
                payload["owner_id"] = self.owner_id
            if meta:
                payload["metadata"] = meta
            preserved = meta.get(mif_format.ENVELOPE_KEY)
            source_id = mem.get("id") or (preserved.get("id") if isinstance(preserved, dict) else None)
            if not self.preserve_metadata and source_id:
                # Keep the source identity so the record goes through the
                # import endpoint, which applies the server's rules to it. A
                # shareable bundle publishes only the concept id.
                payload["id"] = source_id
                for key in _PORTABLE_PAYLOAD_FIELDS:
                    if mem.get(key) is not None:
                        payload[key] = mem[key]
            if self.preserve_metadata:
                payload = _trusted_payload(
                    {**mem, "metadata": meta},
                    category=self.category,
                    owner_id=self.owner_id,
                    namespace=self.namespace,
                )
                if source_id:
                    payload["id"] = source_id
                if self._source_system == "mnemos":
                    payload["category"] = mem.get("category")
            payloads.append(payload)
        # One count for what this command and the server left out.
        self.vault_excluded += vault_skipped
        ok, fail = self._post(payloads)
        print(
            f"Imported {ok} concept(s) from MIF bundle {self.source} ({fail} failed"
            + (f", {vault_skipped} vault concept(s) left out" if vault_skipped else "")
            + ")"
        )
        stats = {"imported": ok, "failed": fail, "vault_skipped": vault_skipped}
        if self.vault_excluded:
            stats["vault_excluded"] = self.vault_excluded
        return self._with_reconciliation(stats)


# ---------------------------------------------------------------------------
# Stats command
# ---------------------------------------------------------------------------


class StatsCommand:
    """Fetch and pretty-print MNEMOS statistics."""

    def __init__(self, endpoint: str = "http://localhost:5002", api_key: str = None):
        self.endpoint = endpoint.rstrip("/")
        self.api_key = api_key

    def run(self) -> int:
        url = f"{self.endpoint}/stats"
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"

        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            print(f"ERROR: HTTP {exc.code}: {exc.reason}", file=sys.stderr)
            return 1
        except urllib.error.URLError as exc:
            print(f"ERROR: {exc.reason}", file=sys.stderr)
            return 1

        # Pretty-print
        print("\n=== MNEMOS Statistics ===\n")
        total = data.get("total_memories", data.get("total", "?"))
        print(f"  Total memories : {total}")

        by_category = data.get("by_category", data.get("categories", {}))
        if by_category:
            print("\n  By category:")
            max_key = max((len(k) for k in by_category), default=10)
            for cat, count in sorted(by_category.items(), key=lambda x: -x[1]):
                print(f"    {cat:<{max_key}}  {count}")

        compressions = data.get("compressions", data.get("compression_runs"))
        if compressions is not None:
            print(f"\n  Compression runs: {compressions}")

        last_compression = data.get("last_compression")
        if last_compression:
            print(f"  Last compression: {last_compression}")

        # Print any other top-level keys we haven't handled
        known = {
            "total_memories",
            "total",
            "by_category",
            "categories",
            "compressions",
            "compression_runs",
            "last_compression",
        }
        extras = {k: v for k, v in data.items() if k not in known}
        if extras:
            print("\n  Additional info:")
            for k, v in extras.items():
                print(f"    {k}: {v}")

        print()
        return 0


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    """Add endpoint / api-key / dry-run to a subparser."""
    parser.add_argument(
        "--endpoint", default="http://localhost:5002", help="MNEMOS API base URL (default: http://localhost:5002)"
    )
    parser.add_argument("--api-key", metavar="KEY", default=None, help="Optional Bearer token for MNEMOS auth")
    parser.add_argument("--dry-run", action="store_true", help="Print what would be imported without POSTing")
    parser.add_argument(
        "--preserve-metadata",
        action="store_true",
        help="Route through /v1/import (MPF envelope, batched) "
        "keeping id/owner_id/namespace/timestamps verbatim. "
        "Requires root bearer token.",
    )
    parser.add_argument("--owner-id", default=None, help="Override owner_id on imported memories when supported")
    parser.add_argument("--namespace", default=None, help="Override namespace on imported memories when supported")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="memory_import",
        description="Import memories into MNEMOS from various formats.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="subcommand", required=True)

    # --- json ---
    p_json = sub.add_parser("json", help="Import from MNEMOS JSON / JSONL export, array, or MPF envelope")
    p_json.add_argument("--file", required=True, metavar="PATH", help="Path to JSON or JSONL file")
    p_json.add_argument("--category", default="imported", help="Default category if not present in records")
    p_json.add_argument(
        "--jsonl", action="store_true", help="Parse as JSONL (one memory per line). Auto-enabled for *.jsonl files."
    )
    _add_common_args(p_json)

    # --- csv ---
    p_csv = sub.add_parser("csv", help="Import from CSV with column mapping")
    p_csv.add_argument("--file", required=True, metavar="PATH", help="Path to CSV file")
    p_csv.add_argument("--content-col", required=True, metavar="COL", help="Column name containing the memory content")
    p_csv.add_argument("--category-col", default=None, metavar="COL", help="Column name for category (optional)")
    p_csv.add_argument(
        "--tags-col", default=None, metavar="COL", help="Column name for comma-separated tags (optional)"
    )
    p_csv.add_argument(
        "--id-col", default=None, metavar="COL", help="Column name for an ID to store in metadata (optional)"
    )
    p_csv.add_argument("--category", default="imported", help="Default category when --category-col absent or empty")
    _add_common_args(p_csv)

    # --- chatgpt ---
    p_cgpt = sub.add_parser("chatgpt", help="Import from OpenAI conversations.json export")
    p_cgpt.add_argument("--file", required=True, metavar="PATH", help="Path to conversations.json")
    p_cgpt.add_argument("--category", default=None, help="Override auto-detected category (decisions/patterns)")
    _add_common_args(p_cgpt)

    # --- obsidian ---
    p_obs = sub.add_parser("obsidian", help="Import from Obsidian vault directory")
    p_obs.add_argument("--vault", required=True, metavar="DIR", help="Path to Obsidian vault root directory")
    p_obs.add_argument("--category", default="notes", help="Default category when not set in frontmatter")
    _add_common_args(p_obs)

    # --- text ---
    p_txt = sub.add_parser("text", help="Import plain .txt or .md files")
    p_txt.add_argument("--source", required=True, metavar="PATH", help="File or directory to import")
    p_txt.add_argument("--category", default="notes", help="Memory category (default: notes)")
    p_txt.add_argument(
        "--per-paragraph",
        action="store_true",
        help="Create one memory per paragraph (min 50 chars) instead of per file",
    )
    p_txt.add_argument("--recursive", action="store_true", help="Recurse into sub-directories")
    _add_common_args(p_txt)

    # --- mif ---
    p_mif = sub.add_parser("mif", help="Import a MIF 1.5 bundle (directory of concept files)")
    p_mif.add_argument("--source", required=True, metavar="DIR", help="MIF bundle directory to import")
    p_mif.add_argument(
        "--restore-vault",
        action="store_true",
        help="Also import vault concepts. Only as a trusted restore: needs --preserve-metadata and a "
        "bundle whose manifest states vault_included=true and vault_redacted=false.",
    )
    _add_common_args(p_mif)

    # --- stats ---
    p_stats = sub.add_parser("stats", help="Show MNEMOS memory statistics")
    p_stats.add_argument("--endpoint", default="http://localhost:5002", help="MNEMOS API base URL")
    p_stats.add_argument("--api-key", metavar="KEY", default=None, help="Optional Bearer token for MNEMOS auth")

    return parser


def main(argv=None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    common = dict(
        endpoint=args.endpoint,
        api_key=args.api_key,
    )
    if hasattr(args, "preserve_metadata"):
        common["preserve_metadata"] = args.preserve_metadata
    if hasattr(args, "owner_id"):
        common["owner_id"] = args.owner_id
    if hasattr(args, "namespace"):
        common["namespace"] = args.namespace

    if args.subcommand == "json":
        importer = JsonImporter(
            file_path=args.file,
            category=args.category,
            dry_run=args.dry_run,
            jsonl=getattr(args, "jsonl", False),
            **common,
        )
        result = importer.run()

    elif args.subcommand == "csv":
        importer = CsvImporter(
            file_path=args.file,
            content_col=args.content_col,
            category_col=args.category_col,
            tags_col=args.tags_col,
            id_col=args.id_col,
            category=args.category,
            dry_run=args.dry_run,
            **common,
        )
        result = importer.run()

    elif args.subcommand == "chatgpt":
        kwargs = dict(dry_run=args.dry_run, **common)
        if args.category:
            kwargs["category"] = args.category
        importer = ChatGPTImporter(file_path=args.file, **kwargs)
        result = importer.run()

    elif args.subcommand == "obsidian":
        importer = ObsidianImporter(
            vault_path=args.vault,
            category=args.category,
            dry_run=args.dry_run,
            **common,
        )
        result = importer.run()

    elif args.subcommand == "text":
        importer = TextImporter(
            source=args.source,
            category=args.category,
            per_paragraph=args.per_paragraph,
            recursive=args.recursive,
            dry_run=args.dry_run,
            **common,
        )
        result = importer.run()

    elif args.subcommand == "mif":
        importer = MifImporter(
            source=args.source,
            restore_vault=getattr(args, "restore_vault", False),
            dry_run=getattr(args, "dry_run", False),
            **common,
        )
        result = importer.run()

    elif args.subcommand == "stats":
        cmd = StatsCommand(endpoint=args.endpoint, api_key=args.api_key)
        return cmd.run()

    if getattr(args, "restore_vault", False) and int((result or {}).get("vault_excluded", 0)):
        # What was asked for was not restored.
        print("ERROR: --restore-vault was given and vault records were left out", file=sys.stderr)
        return 1
    return 1 if int((result or {}).get("failed", 0)) else 0


if __name__ == "__main__":
    raise SystemExit(main())
