"""MPF import phases for sidecar tables."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from contextlib import nullcontext
from typing import Any, Dict, List, Optional

from fastapi import HTTPException

from mnemos.persistence.portability_rows import required_version_commit
from mnemos.persistence.row_types import normalize_integer_row_value

from .allowlist import _is_allowed_reference
from mnemos.domain.compression_import import compressed_content_for_import
from .ids import _derive_caller_scoped_uuid, _row_owner_ns
from .schemas import ImportStats
from .serializers import token_count, RAW_CONFIDENCE_KEY, decode_json_container, is_confidence
from .timestamps import _parse_iso, _same_instant
from .serializers import finite_confidence
from .version_topology import (
    _map_version_ids_to_uuids,
    detach_omitted_parents,
    _topo_sort_versions,
    _validate_version_parents,
    live_version_parents,
    may_set_branch_head,
)

logger = logging.getLogger(__name__)


_EXISTING_RECORD_REFUSAL = (
    "the record already existed before this import; new dependent rows for it "
    "need a trusted restore (root with preserve_owner=true); skipped"
)


def _bump(counter: Dict[str, int], key: str) -> None:
    counter[key] = counter.get(key, 0) + 1


async def _import_kg_triples(
    backend,
    tx,
    sidecar: List[Dict[str, Any]],
    *,
    caller_user_id: str,
    caller_namespace: str,
    preserve_owner: bool,
    stats: ImportStats,
    allowlist: Dict[str, tuple],
    inserted_record_ids: Optional[set] = None,
    existing_only_record_ids: Optional[set] = None,
) -> None:
    surface = "kg_triples"
    if not preserve_owner:
        for entry in sidecar:
            eid = entry.get("id")
            if eid:
                entry["id"] = _derive_caller_scoped_uuid(
                    str(eid),
                    caller_owner=caller_user_id,
                    caller_namespace=caller_namespace,
                    extra="kg_triples",
                )

    for entry in sidecar:
        if preserve_owner and isinstance(entry.get("metadata"), dict) and RAW_CONFIDENCE_KEY in entry["metadata"]:
            # Written by this store's own export for a confidence outside the
            # published 0 to 1 range; a restore puts the value back. Earlier
            # exports also kept values that are not numbers: those cannot be
            # stored, so the row gets the default confidence.
            metadata = dict(entry["metadata"])
            raw = metadata.pop(RAW_CONFIDENCE_KEY)
            entry["metadata"] = metadata or None
            if is_confidence(raw):
                entry["confidence"] = raw
            else:
                stats.errors.append(
                    f"[{surface}] {entry.get('id', '<missing id>')}: the recorded confidence is not a "
                    "finite number; restored with the default"
                )
        if entry.get("metadata"):
            # The kg_triples persistence layer has no metadata column
            # and the bundled schema permits metadata as a free-form
            # extension slot emitted by Graphiti/Cognee. Graphiti
            # direct migrations would otherwise reject every edge,
            # leaving previously-batched records committed without
            # their graph. Rather than silently drop the metadata
            # (data loss) or partially skip the edge (records
            # committed but graph lost), fail the entire migration
            # before committing any records. Operators must either
            # strip metadata from the envelope or pre-upgrade the
            # target's kg_triples schema to a metadata column.
            raise HTTPException(
                status_code=415,
                detail=(
                    f"[{surface}] {entry.get('id', '<missing id>')}: "
                    "kg_triples metadata is not supported by CHARON "
                    "kg persistence; refusing the entire migration to "
                    "avoid committing records without their graph. "
                    "Strip metadata from the envelope or upgrade the "
                    "target's kg_triples schema to a metadata column."
                ),
            )
        if not entry.get("id") or not entry.get("predicate"):
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] missing required id/predicate; skipped")
            continue
        if entry.get("confidence") is not None and not is_confidence(entry["confidence"]):
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] {entry['id']}: confidence must be a finite number; skipped")
            continue
        subject = entry.get("subject_literal") or entry.get("subject_id")
        obj = entry.get("object_literal") or entry.get("object_id")
        if not subject:
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] {entry['id']}: missing subject_literal/subject_id; skipped")
            continue
        if not obj:
            obj = ""
        row_owner, row_ns = _row_owner_ns(
            entry,
            caller_user_id=caller_user_id,
            caller_namespace=caller_namespace,
            preserve_owner=preserve_owner,
        )
        allowed, reason = _is_allowed_reference(
            entry.get("memory_id"),
            effective_owner=row_owner,
            effective_namespace=row_ns,
            allowlist=allowlist,
        )
        if not allowed:
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] {entry['id']}: {reason}")
            continue
        compare_only = entry.get("memory_id") in (existing_only_record_ids or ())
        try:
            if not compare_only:
                async with tx.savepoint():
                    row = await backend.kg_triples.insert_kg_triple(
                        tx,
                        triple_id=entry["id"],
                        subject=subject,
                        predicate=entry["predicate"],
                        obj=obj,
                        subject_type=entry.get("subject_type"),
                        object_type=entry.get("object_type"),
                        valid_from=_parse_iso(entry.get("valid_from")),
                        valid_until=_parse_iso(entry.get("valid_until")),
                        memory_id=entry.get("memory_id"),
                        confidence=entry.get("confidence"),
                        created=_parse_iso(entry.get("created")),
                        owner_id=row_owner,
                        namespace=row_ns,
                    )
            if compare_only or row == "INSERT 0 0":
                existing = await backend.kg_triples.fetch_kg_triple_by_id(tx, entry["id"])
                if compare_only and existing is None:
                    _bump(stats.sidecars_failed, surface)
                    stats.errors.append(f"[{surface}] {entry['id']}: {_EXISTING_RECORD_REFUSAL}")
                    continue
                expected_valid_from = _parse_iso(entry.get("valid_from"))
                expected_valid_until = _parse_iso(entry.get("valid_until"))
                expected_created = _parse_iso(entry.get("created"))
                referenced_memory_id = entry.get("memory_id")
                fresh_memory = (
                    inserted_record_ids is not None
                    and referenced_memory_id is not None
                    and referenced_memory_id in inserted_record_ids
                )
                tolerate_valid_from = not fresh_memory and entry.get("valid_from") is None
                tolerate_created = not fresh_memory and entry.get("created") is None
                if existing is None or (
                    existing["subject"] != subject
                    or existing["predicate"] != entry["predicate"]
                    or existing["object"] != obj
                    or existing["subject_type"] != entry.get("subject_type")
                    or existing["object_type"] != entry.get("object_type")
                    or existing["memory_id"] != entry.get("memory_id")
                    or existing["confidence"] != (entry["confidence"] if entry.get("confidence") is not None else 1.0)
                    or existing["owner_id"] != row_owner
                    or existing["namespace"] != row_ns
                    or (not tolerate_valid_from and not _same_instant(existing["valid_from"], expected_valid_from))
                    or not _same_instant(existing["valid_until"], expected_valid_until)
                    or (not tolerate_created and not _same_instant(existing["created"], expected_created))
                ):
                    _bump(stats.sidecars_failed, surface)
                    stats.errors.append(
                        f"[{surface}] {entry['id']}: existing row doesn't match envelope "
                        "claim (likely stale or orphaned triple); rejected"
                    )
                    continue
                _bump(stats.sidecars_skipped, surface)
            else:
                _bump(stats.sidecars_imported, surface)
        except Exception as exc:
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] {entry['id']}: {type(exc).__name__}: {exc}")
            logger.exception("MPF kg_triples import failed for entry %s", entry.get("id"))


async def _restore_memory_branches(
    backend,
    tx,
    memory_ids: List[str],
    *,
    authorized_version_uuids: Optional[List[str]] = None,
    new_record_ids: Optional[set] = None,
) -> List[tuple]:
    """Point each branch at its newest restored version.

    A memory outside ``new_record_ids`` was here before the import and can have
    newer history of its own; its branches only move forward. Returns the
    ``(memory id, branch)`` pairs left alone because the histories diverge.
    """
    if not memory_ids:
        return []
    if authorized_version_uuids is not None and not authorized_version_uuids:
        return []
    conflicts: List[tuple] = []
    rows = await backend.memory_branches.fetch_memory_branch_heads(
        tx,
        memory_ids,
        authorized_version_uuids=authorized_version_uuids,
    )
    for r in rows:
        if new_record_ids is not None and r["memory_id"] not in new_record_ids:
            move, conflict = await may_set_branch_head(
                backend, tx, memory_id=r["memory_id"], name=r["branch"], head=str(r["head_version_id"])
            )
            if conflict:
                conflicts.append((r["memory_id"], r["branch"]))
            if not move:
                continue
        await backend.memory_branches.upsert_memory_branch_head(
            tx,
            memory_id=r["memory_id"],
            branch=r["branch"],
            head_version_id=r["head_version_id"],
        )
    return conflicts


async def _import_memory_versions(
    backend,
    tx,
    sidecar: List[Dict[str, Any]],
    *,
    caller_user_id: str,
    caller_namespace: str,
    preserve_owner: bool,
    stats: ImportStats,
    allowlist: Dict[str, tuple],
    inserted_record_ids: Optional[set] = None,
    allow_blank_content: bool = False,
) -> tuple:
    surface = "memory_versions"
    authorized_record_ids: set = set()
    failed_record_ids: set = set()
    authorized_version_uuids: set = set()
    freshly_inserted_version_uuids: set = set()

    non_root_pk_rewrite = not preserve_owner
    version_id_remap: Dict[str, str] = {}
    if non_root_pk_rewrite:
        for entry in sidecar:
            eid = entry.get("id")
            if eid:
                version_id_remap[str(eid)] = _derive_caller_scoped_uuid(
                    str(eid),
                    caller_owner=caller_user_id,
                    caller_namespace=caller_namespace,
                    extra="memory_versions",
                )
        for entry in sidecar:
            if entry.get("id") in version_id_remap:
                entry["id"] = version_id_remap[entry["id"]]
            pv = entry.get("parent_version_id")
            if pv and str(pv) in version_id_remap:
                entry["parent_version_id"] = version_id_remap[str(pv)]
            mp_list = entry.get("merge_parents")
            if mp_list:
                entry["merge_parents"] = [version_id_remap.get(str(mp), str(mp)) for mp in mp_list]
            ch = entry.get("commit_hash")
            if ch:
                entry["commit_hash"] = hashlib.sha256(
                    b"\x00".join(
                        [
                            caller_user_id.encode("utf-8"),
                            caller_namespace.encode("utf-8"),
                            str(ch).encode("utf-8"),
                        ]
                    )
                ).hexdigest()

    elif getattr(backend.memory_versions, "requires_uuid_ids", False):
        _map_version_ids_to_uuids(sidecar)

    sidecar = _topo_sort_versions(sidecar)
    in_envelope_index = {str(e["id"]): e for e in sidecar if e.get("id")}
    # Resolve every external or potentially shadowed parent in one query.
    # Validation still consults DB truth before envelope claims, but avoids a
    # fetch for every version entry in a large import.
    parent_ids = {
        str(parent_id)
        for entry in sidecar
        for parent_id in ([entry.get("parent_version_id")] + list(entry.get("merge_parents") or []))
        if parent_id
    }
    # One query covers the parents and, for a trusted restore that is run
    # again, the versions already stored under the ids it brings.
    entry_ids = set(in_envelope_index) if preserve_owner else set()
    wanted_ids = sorted(parent_ids | entry_ids)
    found_rows = await backend.memory_versions.fetch_memory_versions_by_ids(tx, wanted_ids) if wanted_ids else []
    parent_db_truth: Dict[str, tuple] = {
        str(row["id"]): (row["memory_id"], row["owner_id"], row["namespace"])
        for row in found_rows
        if str(row["id"]) in parent_ids
    }
    stored_entries: Dict[str, tuple] = {
        str(row["id"]): (row["memory_id"], row["owner_id"], row["namespace"])
        for row in found_rows
        if str(row["id"]) in entry_ids
    }
    # A deleted version keeps its row, but no history continues from it.
    deleted_parents: set = set()
    lookup = getattr(backend.memory_versions, "fetch_version_parent_states", None)
    if parent_ids and lookup is not None:
        states = await lookup(tx, sorted(parent_ids))
        deleted_parents = {key for key, memory_id in states.items() if memory_id is None}
        for key, memory_id in states.items():
            parent_db_truth.setdefault(key, (memory_id, None, None))
    elif parent_db_truth and getattr(backend.memories, "fetch_current_dependent_rows", None) is not None:
        live = await live_version_parents(backend, tx, [str(key) for key in parent_db_truth])
        deleted_parents = {str(key) for key in parent_db_truth} - set(live)
    detach_omitted_parents(
        sidecar,
        carried=in_envelope_index,
        stored=parent_db_truth,
    )
    for entry in sidecar:
        record_id_for_tracking = entry.get("record_id")
        # version_num / permission_mode are integer-typed on every engine.
        # An envelope entry that carries them as a fractional number is
        # refused here instead of being bound to an integer column (which
        # the driver would reject) or silently rounded.
        try:
            entry["version_num"] = normalize_integer_row_value("version_num", entry.get("version_num"))
            entry["permission_mode"] = normalize_integer_row_value("permission_mode", entry.get("permission_mode"))
        except ValueError as exc:
            _bump(stats.sidecars_failed, surface)
            stats.errors.append(f"[{surface}] {entry.get('id')}: {exc}; skipped")
            if record_id_for_tracking:
                failed_record_ids.add(record_id_for_tracking)
            continue
        for required in ("id", "record_id", "version_num", "content"):
            value = entry.get(required)
            if required == "content":
                valid = isinstance(value, str) and (bool(value) or allow_blank_content)
            else:
                valid = value not in (None, "")
            if not valid:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] missing required field {required!r}; skipped")
                if record_id_for_tracking:
                    failed_record_ids.add(record_id_for_tracking)
                break
        else:
            row_owner, row_ns = _row_owner_ns(
                entry,
                caller_user_id=caller_user_id,
                caller_namespace=caller_namespace,
                preserve_owner=preserve_owner,
            )
            # A record this trusted restore just inserted gets its history as
            # recorded: the owner or namespace may have changed between two of
            # its versions. The caller has fenced every scope they name.
            # So is one that is stored already, when a restore is run again:
            # the full comparison below holds it to what the file states.
            own_history = preserve_owner and (
                entry["record_id"] in (inserted_record_ids or ())
                or stored_entries.get(str(entry["id"])) == (entry["record_id"], row_owner, row_ns)
            )
            if own_history and entry["record_id"] in allowlist:
                allowed, reason = True, ""
            else:
                allowed, reason = _is_allowed_reference(
                    entry.get("record_id"),
                    effective_owner=row_owner,
                    effective_namespace=row_ns,
                    allowlist=allowlist,
                )
            if not allowed:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] {entry['id']}: {reason}")
                failed_record_ids.add(entry["record_id"])
                continue

            parent_uuids: List[str] = []
            if entry.get("parent_version_id"):
                parent_uuids.append(str(entry["parent_version_id"]))
            for mp in entry.get("merge_parents") or []:
                if mp:
                    parent_uuids.append(str(mp))
            # A deleted version, or an entry refused above, is no parent for
            # the ones that follow it.
            unusable = [
                parent
                for parent in parent_uuids
                if parent in deleted_parents or (parent in in_envelope_index and parent not in authorized_version_uuids)
            ]
            if unusable:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(
                    f"[{surface}] {entry['id']}: parent_version_id/merge_parents reference foreign-tenant or "
                    f"foreign-record version(s), or ones that were not restored: {unusable}; rejected"
                )
                failed_record_ids.add(entry["record_id"])
                continue
            if parent_uuids:
                require_in_envelope = inserted_record_ids is not None and entry["record_id"] in inserted_record_ids
                ok, bad = await _validate_version_parents(
                    backend,
                    tx,
                    parent_uuids,
                    expected_record_id=entry["record_id"],
                    effective_owner=row_owner,
                    effective_ns=row_ns,
                    in_envelope_index=in_envelope_index,
                    preserve_owner=preserve_owner,
                    require_in_envelope=require_in_envelope,
                    freshly_inserted_uuids=freshly_inserted_version_uuids,
                    db_truth=parent_db_truth,
                    any_scope=own_history,
                )
                if not ok:
                    _bump(stats.sidecars_failed, surface)
                    stats.errors.append(
                        f"[{surface}] {entry['id']}: parent_version_id/"
                        f"merge_parents reference foreign-tenant or foreign-record "
                        f"version(s) {bad}; rejected"
                    )
                    failed_record_ids.add(entry["record_id"])
                    continue

            metadata = entry.get("metadata") or {}
            expected_branch = entry.get("branch") or "main"
            commit_hash = entry.get("commit_hash")
            if commit_hash is None and getattr(backend.memory_versions, "requires_commit_hash", False):
                commit_hash = required_version_commit(entry["record_id"], entry["id"])
            try:
                async with tx.savepoint():
                    row = await backend.memory_versions.insert_memory_version(
                        tx,
                        version_id=entry["id"],
                        memory_id=entry["record_id"],
                        version_num=entry["version_num"],
                        content=entry["content"],
                        category=entry.get("category"),
                        subcategory=entry.get("subcategory"),
                        metadata_json=json.dumps(metadata),
                        verbatim_content=entry.get("verbatim_content"),
                        owner_id=row_owner,
                        namespace=row_ns,
                        permission_mode=entry.get("permission_mode"),
                        source_model=entry.get("source_model"),
                        source_provider=entry.get("source_provider"),
                        source_session=entry.get("source_session"),
                        source_agent=entry.get("source_agent"),
                        snapshot_at=_parse_iso(entry.get("snapshot_at")),
                        snapshot_by=entry.get("snapshot_by"),
                        change_type=entry.get("change_type"),
                        commit_hash=commit_hash,
                        parent_version_id=entry.get("parent_version_id"),
                        branch=expected_branch,
                        merge_parents=entry.get("merge_parents"),
                        # Historical group ownership is storage state: only a
                        # trusted restore may carry it across.
                        group_id=entry.get("group_id") if preserve_owner else None,
                    )
                    if preserve_owner and row != "INSERT 0 0" and entry.get("group_id") is None:
                        # The snapshot had no group. The store fills a missing
                        # group from the live memory, so state it exactly.
                        await backend.memory_versions.restore_memory_version_group(
                            tx, version_id=entry["id"], group_id=None
                        )
                if row == "INSERT 0 0":
                    existing = await backend.memory_versions.fetch_memory_version_by_id(tx, entry["id"])
                    expected_parent = str(entry["parent_version_id"]) if entry.get("parent_version_id") else None
                    expected_merge_parents = entry.get("merge_parents") or None
                    expected_change_type = entry.get("change_type") or "create"
                    expected_permission_mode = 600 if entry.get("permission_mode") is None else entry["permission_mode"]
                    actual_merge_parents = existing["merge_parents"] if existing else None

                    def _norm_mp(mp):
                        if isinstance(mp, (str, bytes)):
                            # A backend without an array type stores the list as JSON text.
                            mp = decode_json_container(mp)
                        if not mp:
                            return None
                        return [str(x) for x in mp]

                    def _norm_jsonb(j):
                        if j is None:
                            return None
                        if isinstance(j, str):
                            try:
                                return json.loads(j)
                            except Exception:
                                return j
                        return j

                    expected_metadata = entry.get("metadata") or {}
                    actual_metadata = _norm_jsonb(existing["metadata"]) if existing else None
                    expected_snapshot_at = _parse_iso(entry.get("snapshot_at"))
                    actual_snapshot_at = existing["snapshot_at"] if existing else None
                    fresh_memory = inserted_record_ids is not None and entry.get("record_id") in inserted_record_ids
                    tolerate_snapshot_at = not fresh_memory and entry.get("snapshot_at") is None
                    group_differs = False
                    if preserve_owner and existing is not None:
                        stored_groups = await backend.memory_versions.fetch_memory_version_groups(tx, [entry["id"]])
                        group_differs = stored_groups.get(str(entry["id"])) != (entry.get("group_id") or None)
                    # A deleted version keeps its row and its id, but it is no
                    # longer part of any history a restore could continue.
                    live = str(entry["id"]) in await live_version_parents(backend, tx, [str(entry["id"])])
                    if (
                        existing is None
                        or not live
                        or existing["memory_id"] != entry["record_id"]
                        or existing["owner_id"] != row_owner
                        or existing["namespace"] != row_ns
                        or existing["version_num"] != entry["version_num"]
                        or existing["content"] != entry["content"]
                        or existing["commit_hash"] != commit_hash
                        or existing["parent_version_id"] != expected_parent
                        or existing["branch"] != expected_branch
                        or _norm_mp(actual_merge_parents) != _norm_mp(expected_merge_parents)
                        or existing["category"] != entry.get("category")
                        or existing["subcategory"] != entry.get("subcategory")
                        or actual_metadata != expected_metadata
                        or existing["verbatim_content"] != entry.get("verbatim_content")
                        or existing["permission_mode"] != expected_permission_mode
                        or existing["source_model"] != entry.get("source_model")
                        or existing["source_provider"] != entry.get("source_provider")
                        or existing["source_session"] != entry.get("source_session")
                        or existing["source_agent"] != entry.get("source_agent")
                        or (not tolerate_snapshot_at and not _same_instant(actual_snapshot_at, expected_snapshot_at))
                        or existing["snapshot_by"] != entry.get("snapshot_by")
                        or existing["change_type"] != expected_change_type
                        or group_differs
                    ):
                        _bump(stats.sidecars_failed, surface)
                        stats.errors.append(
                            f"[{surface}] {entry['id']}: existing row doesn't match "
                            "envelope claim (likely prior-lifetime stale row); rejected"
                        )
                        failed_record_ids.add(entry["record_id"])
                        continue
                    _bump(stats.sidecars_skipped, surface)
                else:
                    _bump(stats.sidecars_imported, surface)
                    if entry.get("id"):
                        freshly_inserted_version_uuids.add(str(entry["id"]))
                authorized_record_ids.add(entry["record_id"])
                if entry.get("id"):
                    authorized_version_uuids.add(str(entry["id"]))
            except Exception as exc:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] {entry['id']}: {type(exc).__name__}: {exc}")
                logger.exception(
                    "MPF memory_versions import failed for entry %s",
                    entry.get("id"),
                )
                failed_record_ids.add(entry["record_id"])
    return authorized_record_ids, failed_record_ids, authorized_version_uuids


async def _import_compression_manifest(
    backend,
    tx,
    sidecar: List[Dict[str, Any]],
    *,
    caller_user_id: str,
    caller_namespace: str,
    preserve_owner: bool,
    stats: ImportStats,
    allowlist: Dict[str, tuple],
    inserted_record_ids: Optional[set] = None,
    existing_only_record_ids: Optional[set] = None,
) -> None:
    surface = "compression_manifest"
    for entry in sidecar:
        for required in ("record_id", "engine_id"):
            if entry.get(required) in (None, ""):
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] missing required field {required!r}; skipped")
                break
        else:
            row_owner, _ = _row_owner_ns(
                entry,
                caller_user_id=caller_user_id,
                caller_namespace=caller_namespace,
                preserve_owner=preserve_owner,
                has_namespace_column=False,
            )
            ref_namespace = None if preserve_owner else caller_namespace
            allowed, reason = _is_allowed_reference(
                entry.get("record_id"),
                effective_owner=row_owner,
                effective_namespace=ref_namespace,
                allowlist=allowlist,
                require_namespace_match=not preserve_owner,
            )
            if not allowed:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] {entry.get('record_id')}: {reason}")
                continue
            compare_only = entry["record_id"] in (existing_only_record_ids or ())

            compressed_content = compressed_content_for_import(
                entry.get("compressed_content"),
                trusted_restore=preserve_owner,
                namespace=caller_namespace,
                classified_at="mpf_compression_manifest",
                memory_id=entry.get("record_id"),
            )

            # Only a finite number is a score; anything else is stored as none.
            for metric in ("compression_ratio", "quality_score", "composite_score"):
                entry[metric] = finite_confidence(entry.get(metric))

            winner_id_raw = entry.get("winner_contest_id")
            winner_id: Optional[str] = None
            if winner_id_raw:
                try:
                    winner_id = str(uuid.UUID(str(winner_id_raw)))
                except (ValueError, AttributeError):
                    winner_id = None
            try:
                existing = None
                if compare_only:
                    existing = await backend.compression.fetch_compressed_variant_by_memory_id(tx, entry["record_id"])
                    if existing is None:
                        _bump(stats.sidecars_failed, surface)
                        stats.errors.append(f"[{surface}] {entry['record_id']}: {_EXISTING_RECORD_REFUSAL}")
                        continue
                missing_winner = False
                row = None
                async with (nullcontext() if compare_only else tx.savepoint()):
                    if winner_id is not None:
                        exists = await backend.compression.compression_candidate_exists(
                            tx,
                            candidate_id=winner_id,
                            memory_id=entry["record_id"],
                            owner_id=row_owner,
                        )
                        if not exists:
                            # Match the foreign key's ON DELETE SET NULL behavior.
                            missing_winner = True
                            winner_id = None
                    if entry.get("compressed_tokens") is not None and token_count(entry["compressed_tokens"]) is None:
                        _bump(stats.sidecars_failed, surface)
                        stats.errors.append(
                            f"[{surface}] {entry.get('record_id')}: compressed_tokens must be a bounded integer"
                        )
                        continue
                    if not compare_only:
                        row = await backend.compression.insert_compressed_variant(
                            tx,
                            memory_id=entry["record_id"],
                            owner_id=row_owner,
                            winner_candidate_id=winner_id,
                            engine_id=entry["engine_id"],
                            engine_version=entry.get("engine_version"),
                            compressed_content=compressed_content,
                            compressed_tokens=entry.get("compressed_tokens"),
                            compression_ratio=entry.get("compression_ratio"),
                            quality_score=entry.get("quality_score"),
                            composite_score=entry.get("composite_score"),
                            scoring_profile=entry.get("scoring_profile"),
                            judge_model=entry.get("judge_model"),
                            selected_at=_parse_iso(entry.get("selected_at")),
                        )
                if row == "INSERT 0 0":
                    existing = await backend.compression.fetch_compressed_variant_by_memory_id(
                        tx,
                        entry["record_id"],
                    )
                if compare_only or row == "INSERT 0 0":
                    expected_winner = str(winner_id) if winner_id else None
                    expected_scoring = entry.get("scoring_profile") or "balanced"
                    expected_selected_at = _parse_iso(entry.get("selected_at"))
                    fresh_memory = inserted_record_ids is not None and entry.get("record_id") in inserted_record_ids
                    tolerate_selected_at = not fresh_memory and entry.get("selected_at") is None
                    if existing is None or (
                        existing["owner_id"] != row_owner
                        or existing["winner_candidate_id"] != expected_winner
                        or existing["engine_id"] != entry["engine_id"]
                        or existing["engine_version"] != entry.get("engine_version")
                        or existing["compressed_content"] != compressed_content
                        or existing["compressed_tokens"] != entry.get("compressed_tokens")
                        or existing["compression_ratio"] != entry.get("compression_ratio")
                        or existing["quality_score"] != entry.get("quality_score")
                        or existing["composite_score"] != entry.get("composite_score")
                        or existing["scoring_profile"] != expected_scoring
                        or existing["judge_model"] != entry.get("judge_model")
                        or (
                            not tolerate_selected_at
                            and not _same_instant(existing["selected_at"], expected_selected_at)
                        )
                    ):
                        _bump(stats.sidecars_failed, surface)
                        stats.errors.append(
                            f"[{surface}] {entry.get('record_id')}: existing variant "
                            "doesn't match envelope claim (likely stale prior-lifetime "
                            "row); rejected"
                        )
                        continue
                    _bump(stats.sidecars_skipped, surface)
                else:
                    _bump(stats.sidecars_imported, surface)
                    if missing_winner:
                        stats.errors.append(
                            f"[{surface}] {entry['record_id']}: "
                            f"winner_contest_id ({winner_id_raw}) references a "
                            "compression candidate that is not present in "
                            "this database; imported the variant with a NULL "
                            "winner (schema FK is ON DELETE SET NULL). "
                            "Compression lineage for this record is not "
                            "preserved across this restore."
                        )
            except Exception as exc:
                _bump(stats.sidecars_failed, surface)
                stats.errors.append(f"[{surface}] {entry.get('record_id')}: {type(exc).__name__}: {exc}")
                logger.exception(
                    "MPF compression_manifest import failed for record_id %s",
                    entry.get("record_id"),
                )
