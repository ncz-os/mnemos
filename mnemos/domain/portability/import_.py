"""MPF import orchestration."""

from __future__ import annotations

import json
import logging
from typing import Any

from fastapi import HTTPException
from mnemos.core.persisted_text_classification import (
    classify_persisted_text_fields,
    strip_caller_secret_metadata,
)
from mnemos.core.secret_detection import is_vault_designated, with_vault_designation
from mnemos.core.server_metadata import metadata_for_import, same_versioned_fields, same_versioned_metadata
from mnemos.domain.portability.concept_ids import (
    CopyIndex,
    concept_memory_id,
    concept_urns,
    deleted_memories_by_urn,
    described_concept,
    earlier_concept_memory_ids,
    holds_live_memory,
    live_memories_by_urn,
    public_memory_id,
    earlier_recorded_memory_id,
    record_aliases,
    record_keys,
    recorded_memory_id,
)
from mnemos.core.security import is_root
from mnemos.domain.deletion_fence import (
    assert_no_active_deletion_for_scopes,
    deleted_memory_ids,
    lock_memory_identities,
)
from mnemos.core.provenance import PROVENANCE_KEY
from mnemos.persistence.portability_state import RESTORE_STATE_COLUMNS
from mnemos.persistence.deletion_log import VALID_REQUEST_KINDS
from mnemos.persistence.memory_references import deletion_source_entries
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.persistence.base import (
    AuditPersistence,
    Transaction,
    is_duplicate_memory_error,
)

from .version_topology import declare_omitted_parents, main_history_heads, snapshot_after_cut
from .archives import fetch_archives, is_archive_stub, same_archived_text, with_archived_body
from .allowlist import _build_referenced_memory_allowlist
from .ids import _row_owner_ns
from .record_validation import validate_memory_fields, validate_memory_payload
from .phases import (
    _import_compression_manifest,
    _import_kg_triples,
    _import_memory_versions,
    _restore_memory_branches,
)
from .schemas import (
    MIF_BRIDGE_VERSION,
    MPF_VERSION_PREFIX,
    MPF_VERSION_PREFIX_V0_2,
    ImportStats,
    SOURCE_SYSTEM,
    MPFEnvelope,
)
from .serializers import _MPF_V0_2_RECORD_FIELDS_METADATA_KEY, _normalize_change_type_for_mpf
from .timestamps import _parse_iso, _parse_iso_naive, _same_instant
from .version_topology import branch_head_ids, group_first_version

logger = logging.getLogger(__name__)


def _new_stats() -> ImportStats:
    return ImportStats(
        imported=0,
        skipped=0,
        failed=0,
        unsupported_kinds={},
        sidecars_imported={},
        sidecars_skipped={},
        sidecars_failed={},
        errors=[],
    )


# NOTE: `_fetch_verbatim_content_for_legacy_core` used to live here. It was a
# raw asyncpg ``$1`` query -- the compatibility shim for core projections that
# omitted verbatim_content from fetch_memory_by_id. That column is now part of
# the projection on all six backends, so the shim is deleted rather than
# translated, and with it the last driver-specific SQL in the import path.


def _target_scopes(envelope: MPFEnvelope, *, preserve_owner: bool, user) -> set[tuple[str, str | None]]:
    """Every ``(owner_id, namespace)`` the envelope will write memory rows to.

    Mirrors the per-record resolution the insert loop performs:
    ``preserve_owner`` (root only, enforced by ``_validate_import_request``)
    keeps each record's own pair, otherwise everything lands on the caller's.
    Resolved from the ENVELOPE PAYLOAD, not from the classified namespace: a
    secret-bearing record is vaulted, which is a per-record move into the
    ``vault`` namespace, so fencing the payload namespace is what covers the
    scope the deletion request actually names.
    """
    scopes: set[tuple[str, str | None]] = set()
    for record in envelope.records:
        if record.kind != "memory":
            continue
        p = record.payload if isinstance(record.payload, dict) else {}
        if preserve_owner:
            scopes.add((p.get("owner_id") or user.user_id, p.get("namespace") or user.namespace))
        else:
            scopes.add((user.user_id, user.namespace))
    return scopes


async def preflight_import_scope_fence(
    backend,
    *,
    envelope: MPFEnvelope,
    preserve_owner: bool,
    user,
) -> None:
    """CF-09 fence for an MPF import, probed BEFORE the caller's transaction.

    An import is a write path like any other, but it used to insert straight
    through a scope whose deletion request is inside its 30-day grace window.
    The rows it lands carry ``deleted_at IS NULL``, so the next sweep cannot
    see them and the hard-delete phase (which only removes rows already
    carrying ``deleted_at IS NOT NULL``) skips them -- they survive while the
    request and the audit log record the scope as ``hard_deleted``.

    Probe every DISTINCT target scope up front:

      * non-root (or no ``preserve_owner``): one scope, the caller's own;
      * root + ``preserve_owner``: each record's own (owner_id, namespace),
        since a restore writes rows into OTHER tenants' scopes.

    Up front, not per record, for two reasons: a 10k-record envelope must not
    become 10k probes, and a partial import that silently skipped the fenced
    scopes would report success while writing only half the envelope. The
    refusal is the same 409 the single create returns. Root's documented
    tombstone-injection bypass stays, but only for the ROOT CALLER'S OWN
    scope -- a root restore into another tenant's mid-deletion scope is a
    repopulation the fence must still stop.

    This is a SEPARATE, caller-invoked step rather than part of
    :func:`import_memories` because that function runs inside the route's open
    transaction, and the fence's own read transaction cannot nest inside it.
    """
    fence_skip: set[tuple[str, str | None]] = set()
    if is_root(user) and preserve_owner:
        fence_skip.add((user.user_id, user.namespace))
    await assert_no_active_deletion_for_scopes(
        backend,
        _target_scopes(envelope, preserve_owner=preserve_owner, user=user),
        skip=fence_skip,
    )


def _deletion_entry_is_complete(entry: Any) -> bool:
    """Whether a deletion record names its memory and the time it was deleted."""
    if not isinstance(entry, dict) or not isinstance(entry.get("record_id"), str) or not entry["record_id"].strip():
        return False
    try:
        return _parse_iso(entry.get("deleted_at")) is not None
    except (TypeError, ValueError):
        return False


def _validate_import_request(envelope: MPFEnvelope, preserve_owner: bool, user) -> None:
    supported_prefixes = (MPF_VERSION_PREFIX, MPF_VERSION_PREFIX_V0_2)
    if envelope.mpf_version == MIF_BRIDGE_VERSION:
        from mnemos.portability.mif import _CONCEPT_URN_RE

        memory_ids = {record.id for record in envelope.records if record.kind == "memory"}
        aliases = envelope.public_aliases
        if envelope.source_system == SOURCE_SYSTEM or aliases is None or any(
            public not in memory_ids or not _CONCEPT_URN_RE.fullmatch(public) or not _CONCEPT_URN_RE.fullmatch(canonical)
            for public, canonical in aliases.items()
        ):
            raise HTTPException(status_code=422, detail="Invalid MIF bridge concept identities")
    elif envelope.public_aliases is not None or not envelope.mpf_version.startswith(supported_prefixes):
        raise HTTPException(
            status_code=415,
            detail=(
                f"Unsupported MPF version {envelope.mpf_version!r}; "
                f"expected {MPF_VERSION_PREFIX}x or {MPF_VERSION_PREFIX_V0_2}x"
            ),
        )

    if envelope.deletion_log and not (preserve_owner and is_root(user)):
        # Deletion records are instructions about other data. They are taken
        # only from a trusted restore; any other import carrying them is
        # refused whole.
        raise HTTPException(
            status_code=415,
            detail=(
                "MPF deletion_log sidecar import is supported only for a trusted restore "
                "(root with preserve_owner=true)"
            ),
        )

    # Every deletion record is checked before anything is written: a record
    # that cannot be applied means the whole envelope is refused, so no memory
    # is stored without the deletion the file states for it.
    for position, entry in enumerate(envelope.deletion_log or []):
        if not _deletion_entry_is_complete(entry):
            raise HTTPException(
                status_code=422,
                detail=(
                    f"MPF deletion_log entry {position} needs a record_id and a valid deleted_at; nothing was imported"
                ),
            )

    unsupported_envelope_fields = [
        field
        for field in (
            "relations",
            "compression_candidates",
            "attestations",
        )
        if getattr(envelope, field)
    ]
    if envelope.embeddings is not None:
        unsupported_envelope_fields.append("embeddings")
    if unsupported_envelope_fields:
        raise HTTPException(
            status_code=415,
            detail=(
                "MPF envelope fields are not supported for import without "
                "data loss: " + ", ".join(sorted(unsupported_envelope_fields))
            ),
        )

    if preserve_owner and not is_root(user):
        raise HTTPException(status_code=403, detail="preserve_owner=true requires root")

    if envelope.memory_versions and not (preserve_owner and is_root(user)):
        raise HTTPException(
            status_code=403,
            detail=(
                "memory_versions sidecar import requires root + "
                "preserve_owner=true (the admin/migration path; "
                "use --preserve-metadata in tools/memory_import.py "
                "with a root bearer token). Non-root callers can "
                "import records and rely on the trigger-fired "
                "default v1 history, or ship kg_triples / "
                "compression_manifest sidecars without restriction. "
                "The non-root + memory_versions sidecar combination "
                "is not supported under CHARON v0.2 due to "
                "deterministic-id stale-state interactions."
            ),
        )


async def import_memories(
    backend,
    tx: Transaction,
    *,
    envelope: MPFEnvelope,
    preserve_owner: bool,
    user,
    import_unattached_kg: bool | None = None,
) -> ImportStats:
    """Import one MPF envelope inside the caller's transaction.

    ``import_unattached_kg`` says whether graph rows that belong to no memory
    are imported. It defaults to the trusted restore (root with
    ``preserve_owner``); any other import leaves them out, counted in
    ``kg_triples_unattached_skipped``, unless it asks for them.
    """
    _validate_import_request(envelope, preserve_owner, user)
    stats = _new_stats()
    if import_unattached_kg is None:
        import_unattached_kg = bool(preserve_owner and is_root(user))
    if envelope.kg_triples and not import_unattached_kg:
        attached = [entry for entry in envelope.kg_triples if entry.get("memory_id")]
        stats.kg_triples_unattached_skipped = len(envelope.kg_triples) - len(attached)
        envelope.kg_triples = attached
    ordinary_import = not (preserve_owner and is_root(user))
    native_restore = not ordinary_import and envelope.source_system == SOURCE_SYSTEM
    native_id_restore = native_restore and "source_system" in envelope.model_fields_set
    public_aliases = envelope.public_aliases or {}
    if ordinary_import:
        _leave_out_vault_rows(envelope, stats)
    if envelope.kg_triples or envelope.memory_versions:
        # History rows are fenced as well: a version can belong to a scope its
        # memory has since left.
        await assert_no_active_deletion_for_scopes(
            backend,
            {
                _row_owner_ns(
                    entry,
                    caller_user_id=user.user_id,
                    caller_namespace=user.namespace,
                    preserve_owner=preserve_owner,
                )
                for entry in (*(envelope.kg_triples or ()), *(envelope.memory_versions or ()))
            },
            skip={(user.user_id, user.namespace)} if is_root(user) and preserve_owner else (),
            tx=tx,
        )

    # The caller owns the transaction and rolls back the whole import if a
    # sidecar scope is fenced. Memory records also have their route preflight.

    inserted_record_ids: set = set()
    rejected_persisted_ids: set = set()
    id_remap: dict[str, str] = {}
    seen_record_ids: set = set()

    matched_existing_ids: set = set()
    vault_refs: set = set()
    # Phase 1 validates each record and settles its final identity and scope;
    # nothing is written until every record has been checked against the
    # deletion log and the deletion fence under its final identity.
    prepared: list[dict[str, Any]] = []

    for record in envelope.records:
        if record.kind != "memory":
            stats.unsupported_kinds[record.kind] = stats.unsupported_kinds.get(record.kind, 0) + 1
            continue

        # A second record carrying an id this envelope already used cannot
        # become a second row. Refuse the duplicate loudly on every engine,
        # before any insert is attempted. The refusal must NOT touch the
        # first record's allowlist entry or its dependents: on the
        # root/preserve_owner path the allowlist is keyed by the persisted
        # id, which equals this record id, so adding the id to
        # rejected_persisted_ids would pop the FIRST (successfully
        # imported) record's allowlist entry and its kg_triples /
        # memory_versions sidecars would then be refused as cross-tenant
        # attachments. The duplicate is counted in stats and skipped, and
        # nothing else about the first record is disturbed.
        if record.id in seen_record_ids:
            stats.failed += 1
            stats.errors.append(f"{record.id}: duplicate record id within the envelope; skipped")
            continue
        seen_record_ids.add(record.id)

        p = record.payload
        try:
            archive = validate_memory_payload(record.payload_version, p)
        except ValueError as exc:
            stats.failed += 1
            stats.errors.append(f"{record.id}: {exc}; skipped")
            rejected_persisted_ids.add(record.id)
            continue
        source_marks_vault = is_vault_designated(p)
        if ordinary_import and source_marks_vault:
            # The file says this record is vault data. Only a trusted restore
            # carries that designation across; an ordinary import leaves the
            # record out instead of storing it in an open namespace.
            stats.skipped += 1
            stats.vault_skipped += 1
            stats.errors.append(
                f"{record.id}: marked as vault data in the file; not imported without a trusted restore"
            )
            vault_refs.add(record.id)
            continue
        if ordinary_import and archive is not None:
            # An ordinary import makes a new live memory, so it takes the text
            # itself and goes through the same checks as any other.
            p, archive = with_archived_body(p, archive, memory_id=record.id), None
        if preserve_owner:
            imported_owner = p.get("owner_id") or user.user_id
            imported_ns = p.get("namespace") or user.namespace
        else:
            imported_owner = user.user_id
            imported_ns = user.namespace

        try:
            metadata = validate_memory_fields(p, native_restore=native_restore, ordinary_import=ordinary_import)
        except ValueError as exc:
            stats.failed += 1
            stats.errors.append(f"{record.id}: {exc}; skipped")
            rejected_persisted_ids.add(record.id)
            continue
        if ordinary_import:
            metadata = metadata_for_import(metadata)
        content = p["content"]
        category = p.get("category")
        if native_restore:
            if category is None and not getattr(backend.memories, "supports_null_category", False):
                category = "imported"
        else:
            category = category or "imported"
        subcategory = p.get("subcategory")
        permission_mode = p.get("permission_mode")
        if permission_mode is None or ordinary_import:
            permission_mode = 600
        # MPF v0.2 record-level fields (provenance, valid_time_*,
        # transaction_time) are sibling-of-payload per the v0.2 spec
        # but the memories schema has no first-class columns for
        # them. Persist them as explicitly-untrusted imported data
        # under payload.metadata so a round-trip re-export restores
        # them via the serializer bridge — without ever letting them
        # authenticate identity or attribution. If the envelope's
        # payload.metadata already carries a customer-owned value at
        # the bridge key, the importer preserves that customer value
        # AND stores the imported v0.2 envelope fields at a sibling
        # sub-key so they survive the round-trip; without the sibling
        # sub-key the v0.2 fields would be silently dropped on
        # re-export (the export side reconstructs from row columns
        # rather than the bridge).
        record_level_v02: dict[str, Any] = {}
        if envelope.mpf_version.startswith(MPF_VERSION_PREFIX_V0_2):
            if record.provenance is not None:
                record_level_v02["provenance"] = record.provenance
            if record.valid_time_start is not None:
                record_level_v02["valid_time_start"] = record.valid_time_start
            if record.valid_time_end is not None:
                record_level_v02["valid_time_end"] = record.valid_time_end
            if record.transaction_time is not None:
                record_level_v02["transaction_time"] = record.transaction_time
        if record_level_v02 and not ordinary_import and envelope.source_system == SOURCE_SYSTEM:
            # This store derives those fields from the row it restores.
            record_level_v02 = {}
        if record_level_v02:
            if _MPF_V0_2_RECORD_FIELDS_METADATA_KEY not in metadata:
                # Customer hasn't claimed the bridge key — store the
                # v0.2 fields there.
                metadata[_MPF_V0_2_RECORD_FIELDS_METADATA_KEY] = record_level_v02
            else:
                # Customer owns the bridge key with their own value.
                # Preserve the customer value AND persist the imported
                # v0.2 envelope fields at a sibling sub-key so they
                # survive a re-export round-trip instead of being
                # silently dropped (asserted by
                # test_import_does_not_replace_customer_metadata_with_v02_bridge
                # — the customer value is preserved verbatim; the
                # imported v0.2 fields are stored at the sibling key).
                metadata[_MPF_V0_2_RECORD_FIELDS_METADATA_KEY + "_imported_envelope"] = record_level_v02
        # Group ownership is storage state like the access mode: a trusted
        # restore reproduces it exactly (absent means none), any other import
        # leaves the row ungrouped.
        imported_group = None if ordinary_import else p.get("group_id")
        quality_rating = p.get("quality_rating")
        if quality_rating is None:
            quality_rating = 75
        # Native exports omit null columns. Foreign records may supply only a body.
        envelope_asserts_verbatim = native_restore or p.get("verbatim_content") is not None or (
            not ordinary_import and "verbatim_content" in p
        )
        verbatim_content = p.get("verbatim_content") if envelope_asserts_verbatim else content

        # A trusted restore reproduces rows of a store. What this store wrote
        # itself (the record-field bridge and the provenance stamp) is taken
        # as stated, and not classified or added again.
        reserved: dict[str, Any] = {}
        if not ordinary_import and not native_restore:
            reserved = {
                key: value
                for key, value in (p.get("metadata") or {}).items()
                if str(key).startswith(_MPF_V0_2_RECORD_FIELDS_METADATA_KEY) or key == PROVENANCE_KEY
            }
            metadata = {key: value for key, value in metadata.items() if key not in reserved}
        if not native_restore:
            classified = classify_persisted_text_fields(
                content=content,
                verbatim_content=verbatim_content,
                metadata=metadata,
                namespace=imported_ns,
                classified_at="mpf_record_import",
                memory_id=record.id,
            )
            metadata = {**classified.metadata, **reserved}
            imported_ns = classified.namespace
        # A trusted restore keeps the designation the file states, also where
        # the text alone would not earn it.
        metadata = with_vault_designation(metadata, imported_ns, p)

        earlier_ids: set[str] = set()
        if record.id in public_aliases or (ordinary_import and concept_urns([record.id])):
            # A concept has one id per owner, whichever importer brings it in.
            persisted_id = public_memory_id(imported_owner, record.id, public_aliases.get(record.id))
            earlier_ids = earlier_concept_memory_ids(imported_owner, user.namespace, record.id, str(content))
        elif ordinary_import:
            persisted_id = recorded_memory_id(
                imported_owner,
                imported_ns,
                described_concept(record.id, p.get("metadata")),
                record.id,
                str(content),
            )
            # A copy an earlier release stored is this record all the same.
            earlier_ids = earlier_concept_memory_ids(imported_owner, user.namespace, record.id, str(content))
            earlier_ids.add(
                earlier_recorded_memory_id(
                    imported_owner,
                    imported_ns,
                    described_concept(record.id, p.get("metadata")),
                    record.id,
                    str(content),
                )
            )
        else:
            persisted_id = record.id
        id_remap[record.id] = persisted_id
        prepared.append(
            {
                "record": record,
                "payload": p,
                "archive": archive,
                "earlier_ids": earlier_ids,
                "persisted_id": persisted_id,
                "content": content,
                "category": category,
                "subcategory": subcategory,
                "metadata": metadata,
                "quality_rating": quality_rating,
                "imported_owner": imported_owner,
                "imported_ns": imported_ns,
                "permission_mode": permission_mode,
                "verbatim_content": verbatim_content,
                "envelope_asserts_verbatim": envelope_asserts_verbatim,
                "imported_group": imported_group,
            }
        )

    # Every scope a row will actually land in is probed on the write
    # transaction itself: the namespace named by the file and the namespace
    # classification settled on.
    write_scopes = _target_scopes(envelope, preserve_owner=preserve_owner, user=user)
    write_scopes.update((item["imported_owner"], item["imported_ns"]) for item in prepared)
    await assert_no_active_deletion_for_scopes(
        backend,
        write_scopes,
        skip={(user.user_id, user.namespace)} if is_root(user) and preserve_owner else (),
        tx=tx,
    )

    # Every identity this import reads or writes under is held from here to
    # commit: both spellings of each record (the id in the file and the id the
    # row is stored under), each memory a dependent row names, and each id a
    # deletion record names. A deletion of any of them either finished before
    # this point, and the reads below see it, or waits for this transaction.
    record_identities = {item["record"].id for item in prepared} | {item["persisted_id"] for item in prepared}
    # A record named only by its concept id may be one of this store's own
    # memories. The memory's id is resolved here and held, checked and checked
    # again below like the ids in the file.
    # Backups that state their native format carry literal record IDs, including URNs.
    named = set() if native_id_restore else concept_urns(item["record"].id for item in prepared)
    urns = {item["record"].id: item["imported_owner"] for item in prepared if item["record"].id in named}
    urn_owner = user.user_id if ordinary_import else None
    native_ids = await live_memories_by_urn(
        backend, tx, urns, owner_id=urn_owner, public_aliases=public_aliases, match_alias_metadata=False,
    ) if urns else {}
    for item in prepared:
        record_id = item["record"].id
        canonical = public_aliases.get(record_id)
        if canonical is not None:
            owner = item["imported_owner"]
            item["earlier_ids"].update({
                concept_memory_id(owner, record_id),
                concept_memory_id(owner, canonical),
                *earlier_concept_memory_ids(owner, item["imported_ns"], canonical, str(item["content"])),
            })
        for earlier_id in item["earlier_ids"] if item["record"].id not in native_ids else ():
            row = await backend.memories.fetch_memory_by_id(tx, earlier_id)
            if row is None:
                continue
            if item["record"].id in named:
                native_ids[item["record"].id] = [earlier_id]
            elif str(dict(row).get("id", earlier_id)) == earlier_id:
                # The same record as an earlier release stored it: the stored
                # row is compared with the file like any other collision.
                item["persisted_id"] = id_remap[item["record"].id] = earlier_id
    record_identities.update(*native_ids.values())
    record_identities.update(*(item["earlier_ids"] for item in prepared))
    # A record with an id of its own describes a concept as well, which another
    # importer may have stored under an id derived from the concept's URN.
    described = {
        item["record"].id: described_concept(item["record"].id, item["payload"].get("metadata"))
        for item in prepared if item["record"].id not in public_aliases
    }
    described_items = [item for item in prepared if item["record"].id in described]
    described_owner = {described[i["record"].id]: i["imported_owner"] for i in described_items}
    described_aliases = {
        item["record"].id: record_aliases(
            item["imported_owner"],
            item["imported_ns"],
            described[item["record"].id],
            item["record"].id,
            str(item["content"]),
        )
        for item in described_items
    }
    record_identities.update(*described_aliases.values())
    # ``{record key: concept}``: a deletion of an earlier copy is recognized
    # also when this file revises the record's text, or states another concept
    # for it, or none.
    described_keys = {
        key: described[item["record"].id]
        for item in described_items
        for key in record_keys(item["imported_owner"], item["record"].id, str(item["content"]))
    }
    record_identities.update(f"record:{key}" for key in described_keys)
    # Copies already here under ids of their own are held as well, so none of
    # them can be deleted unseen while this import runs.
    described_copies = (
        await live_memories_by_urn(backend, tx, described_owner, owner_id=urn_owner, native=described)
        if described_owner else {}
    )
    record_identities.update(*described_copies.values())
    sidecar_parent_refs = _sidecar_parent_refs(envelope)
    consolidation_targets = {
        str(item["payload"]["consolidated_into"])
        for item in prepared
        if not ordinary_import and item["payload"].get("consolidated_into") is not None
    }
    await lock_memory_identities(
        backend,
        record_identities
        | {public_aliases[urn] for urn in urns if urn in public_aliases}
        | sidecar_parent_refs
        | consolidation_targets
        | {id_remap[ref] for ref in sidecar_parent_refs if ref in id_remap}
        | {str(entry.get("record_id")) for entry in envelope.deletion_log or [] if entry.get("record_id")},
        tx=tx,
    )
    aliased_urns = {urn: owner for urn, owner in urns.items() if urn in public_aliases}
    if aliased_urns:
        current_matches = await live_memories_by_urn(
            backend, tx, aliased_urns, owner_id=urn_owner, public_aliases=public_aliases, match_alias_metadata=False,
        )
        if any(set(ids) - set(native_ids.get(urn, ())) for urn, ids in current_matches.items()):
            raise HTTPException(status_code=409, detail="A MIF concept changed during import. Retry the import.")
    # A trusted restore may attach rows to memories outside the envelope, so
    # those are looked up as well; rows naming a deleted one are left out.
    restore_parent_refs = set() if ordinary_import else sidecar_parent_refs
    # The file's own deletion records are restored first, so every check below
    # holds for them as well. A memory that is live here keeps its row.
    restored_alias_deletions: set[str] = set()
    new_deletions: set[str] = set()
    if envelope.deletion_log:
        new_deletions = await _restore_deletion_log(backend, tx, envelope.deletion_log, stats=stats)
        # A native backup states which literal rows survived each deletion.
        # A concept-only backup needs evidence of a separate copy identity.
        if native_id_restore:
            restored_alias_deletions = new_deletions
        else:
            copies = CopyIndex()
            for item in described_items:
                rid = item["record"].id
                copies.add(rid, item["imported_owner"], described[rid], str(item["content"]))
            restored_alias_deletions = {mid for mid in new_deletions if copies.originals(mid)}
    deleted = await deleted_memory_ids(backend, record_identities | restore_parent_refs | consolidation_targets, tx=tx)
    deleted_refs: set = {ref for ref in restore_parent_refs if ref in deleted}
    deleted_concepts: set[str] = set()
    if urns:
        deleted_concepts.update(await deleted_memories_by_urn(
            backend, tx, urns, owner_id=urn_owner, restored_copies=restored_alias_deletions, public_aliases=public_aliases,
        ))
        deleted.update(deleted_concepts - public_aliases.keys())
        deleted_concepts.update(urn for urn, ids in native_ids.items() if deleted.intersection(ids))
        deleted_concepts.update(item["record"].id for item in prepared if deleted & item["earlier_ids"])
        deleted.update(deleted_concepts - public_aliases.keys())
    described_removed = await deleted_memories_by_urn(
        backend, tx, described_owner, owner_id=urn_owner, records=described_keys,
        native=described, restored_copies=restored_alias_deletions,
    )
    removed_records: set[str] = set()
    match_only: set[str] = set()
    for item in described_items:
        record_id = item["record"].id
        if (
            described[record_id] in described_removed
            or (described_aliases[record_id] & deleted) - restored_alias_deletions
        ):
            destination = item["persisted_id"]
            if await holds_live_memory(backend, tx, [destination], owner_id=item["imported_owner"]):
                match_only.add(destination)
            else:
                removed_records.add(record_id)
    deleted |= removed_records

    # A side branch alone leaves the insert's initial main snapshot in place.
    recorded_history_ids = _prepare_main_history(
        envelope.memory_versions or [], prepared,
        foreign_restore=not ordinary_import and not native_restore, native_restore=native_restore,
    )
    if recorded_history_ids:
        prepared.sort(key=lambda item: str(item["record"].id) in recorded_history_ids)
    history_suppressed = False
    initial_history_ids: set = set()
    # Restored archived memories: the live row holds only a marker, and the
    # history ends in the text the archive entry has.
    archived_bodies: dict[str, str] = {}

    async def matched_archive(memory_id: str, stated: dict[str, Any] | None) -> list[str]:
        """Note the archived text of a row that was already here; name it if it differs."""
        stored = (await fetch_archives(backend, tx, [memory_id])).get(memory_id)
        if stated is not None and not same_archived_text(stored, stated):
            return ["archive"]
        if stored is not None:
            archived_bodies[memory_id] = str(stored["memory"]["content"])
        return []

    for item in prepared:
        record = item["record"]
        if str(record.id) in recorded_history_ids and not history_suppressed:
            await backend.memories.set_suppress_version_snapshot(tx)
            history_suppressed = True
        p = item["payload"]
        persisted_id = item["persisted_id"]
        content = item["content"]
        category = item["category"]
        subcategory = item["subcategory"]
        metadata = item["metadata"]
        quality_rating = item["quality_rating"]
        imported_owner = item["imported_owner"]
        imported_ns = item["imported_ns"]
        permission_mode = item["permission_mode"]
        verbatim_content = item["verbatim_content"]
        imported_group = item["imported_group"]

        # Published URNs are concept names. Direct deletions apply to the
        # actual destination row, while the concept lookup handles its aliases.
        if (
            record.id in deleted_concepts or persisted_id in deleted
            or (record.id in deleted and record.id not in public_aliases)
        ):
            stats.skipped += 1
            stats.deleted_skipped += 1
            stats.errors.append(f"{record.id}: previously deleted; skipped")
            deleted_refs.update((record.id, persisted_id))
            id_remap.pop(record.id, None)
            continue
        if record.id in native_ids:
            # The memory itself is here; the file is a copy of it.
            matches = native_ids[record.id]
            if not ordinary_import and len(matches) != 1:
                stats.failed += 1
                stats.errors.append(f"{record.id}: concept resolves to multiple memories; skipped")
                id_remap.pop(record.id, None)
                rejected_persisted_ids.add(record.id)
                continue
            native_id = matches[0]
            item["persisted_id"] = native_id
            if not ordinary_import:
                # A restore writes dependent rows against what it matches, so
                # the match has to be the row the file describes.
                stored = await backend.memories.fetch_memory_by_id(tx, native_id)
                differing = _differing_fields(stored, item, ordinary_import=False)
                differing += await matched_archive(native_id, item["archive"])
                if differing:
                    stats.failed += 1
                    stats.errors.append(_mismatch_message(record.id, differing))
                    id_remap.pop(record.id, None)
                    rejected_persisted_ids.update((record.id, native_id))
                    continue
            stats.skipped += 1
            id_remap[record.id] = native_id
            matched_existing_ids.add(native_id)
            continue

        try:
            # insert_memory does NOT signal a conflict uniformly: postgres,
            # mysql, mariadb, oracle and db2 return "INSERT 0 0", while SQLite
            # RAISES DuplicateMemoryError (deliberately -- POST /v1/memories
            # maps it to a 409). Checking only the return string would turn
            # every SQLite re-import into a hard failure. The savepoint is what
            # makes the raising path survivable: it rolls back just this
            # record's insert and leaves the enclosing import transaction
            # usable, which a bare try/except on a shared transaction would
            # not (on most backends the transaction would be poisoned).
            conflicted = False
            created_now = False
            try:
                async with tx.savepoint():
                    group_history = imported_group is not None and not history_suppressed
                    heads_before = await branch_head_ids(backend, tx, persisted_id) if group_history else set()
                    row = await backend.memories.insert_memory(
                        tx,
                        memory_id=persisted_id,
                        content=content,
                        category=category,
                        subcategory=subcategory,
                        metadata_json=json.dumps(metadata),
                        quality_rating=quality_rating,
                        owner_id=imported_owner,
                        namespace=imported_ns,
                        permission_mode=permission_mode,
                        source_model=p.get("source_model"),
                        source_provider=p.get("source_provider"),
                        source_session=p.get("source_session"),
                        source_agent=p.get("source_agent"),
                        verbatim_content=verbatim_content,
                        created=_parse_iso_naive(p.get("created")),
                        updated=_parse_iso_naive(p.get("updated")),
                    )
                    if row != "INSERT 0 0" and imported_group is not None:
                        # In the row's own savepoint: a group that cannot be
                        # stored takes the row back with it. Before any
                        # version row is written, so history that states no
                        # group of its own takes this one.
                        await backend.memories.restore_memory_group(tx, persisted_id, imported_group)
                        if group_history:
                            # The insert above already recorded the first
                            # version, before the group was known.
                            await group_first_version(backend, tx, persisted_id, imported_group, before=heads_before)
                    if row != "INSERT 0 0" and item["archive"] is not None:
                        await backend.memories.restore_memory_archive(
                            tx, persisted_id, item["archive"], keep_text=not is_archive_stub(record.id, content)
                        )
                        archived_bodies[persisted_id] = str(item["archive"]["memory"]["content"])
                    elif row != "INSERT 0 0" and preserve_owner and item["payload"].get("archived_at"):
                        # Archived without an entry: keep the state the file
                        # names rather than making the row live.
                        await backend.memories.update_memory(
                            tx,
                            persisted_id,
                            visibility=VisibilityFilter.for_system(include_vault=True),
                            fields={"archived_at": _parse_iso_naive(item["payload"].get("archived_at"))},
                        )
                conflicted = row == "INSERT 0 0"
            except Exception as exc:
                if not is_duplicate_memory_error(exc):
                    raise
                conflicted = True
            if conflicted:
                existing_mem = await backend.memories.fetch_memory_by_id(tx, persisted_id)
                mismatched_fields = _differing_fields(existing_mem, item, ordinary_import=ordinary_import)
                if not ordinary_import:
                    mismatched_fields += await matched_archive(persisted_id, item["archive"])
                if mismatched_fields:
                    stats.failed += 1
                    stats.errors.append(_mismatch_message(record.id, mismatched_fields))
                    id_remap.pop(record.id, None)
                    rejected_persisted_ids.add(persisted_id)
                    continue
                stats.skipped += 1
                matched_existing_ids.add(persisted_id)
            else:
                if not history_suppressed:
                    initial_history_ids.add(persisted_id)
                stats.imported += 1
                inserted_record_ids.add(persisted_id)
                created_now = True
        except Exception as exc:
            stats.failed += 1
            stats.errors.append(f"{record.id}: {type(exc).__name__}: {exc}")
            logger.exception("MPF import failed for record %s", record.id)
            id_remap.pop(record.id, None)
            rejected_persisted_ids.add(persisted_id)
            continue

        # Audit write happens OUTSIDE the insert try/except. An
        # enabled audit chain must fail the entire import (rolled
        # back via the outer transaction) so memory mutations
        # don't commit with permanent gaps in the tamper-evident
        # chain. Catching audit failures here would let the
        # memory row land while the chain is silently incomplete.
        if created_now and backend is not None and tx is not None:
            # Only the record this pass created gets a create entry. The audit write needs the
            # memory_id, content, category, subcategory, metadata
            # for the row that just landed; recompute them via the
            # current record iteration to keep the call self-contained.
            last_inserted = persisted_id
            await _write_mpf_import_audit_entry(
                backend,
                tx,
                memory_id=last_inserted,
                content=content,
                category=category,
                subcategory=subcategory,
                metadata=metadata,
                writer_id=user.user_id,
            )

    if inserted_record_ids & match_only:
        raise HTTPException(status_code=409, detail="Existing destination changed during import. Retry the import.")
    # A backup's deletion records and live records form one restore. Leave
    # them together for a corrected retry if preparation or insertion failed.
    if new_deletions and (stats.failed or stats.unsupported_kinds or rejected_persisted_ids):
        raise HTTPException(
            status_code=422,
            detail="A memory could not be restored with the deletion log. Nothing was imported.",
        )

    for refs, counter in ((vault_refs, stats.sidecars_vault_skipped), (deleted_refs, stats.sidecars_deleted_skipped)):
        if not refs:
            continue
        # Rows that hang off a record left out above are left out with it and
        # reported under the same reason, not as failed attachments.
        for surface, key in (
            ("kg_triples", "memory_id"),
            ("memory_versions", "record_id"),
            ("compression_manifest", "record_id"),
        ):
            entries = getattr(envelope, surface)
            if not entries:
                continue
            kept = [entry for entry in entries if entry.get(key) not in refs]
            dropped = len(entries) - len(kept)
            if dropped:
                counter[surface] = counter.get(surface, 0) + dropped
                setattr(envelope, surface, kept)

    if id_remap:
        for entry in envelope.kg_triples or []:
            mid = entry.get("memory_id")
            if mid and mid in id_remap:
                entry["memory_id"] = id_remap[mid]
        for entry in envelope.memory_versions or []:
            rid = entry.get("record_id")
            if rid and rid in id_remap:
                entry["record_id"] = id_remap[rid]
        for entry in envelope.compression_manifest or []:
            rid = entry.get("record_id")
            if rid and rid in id_remap:
                entry["record_id"] = id_remap[rid]

    if is_root(user) and preserve_owner:
        scope_owner: str | None = None
        scope_namespace: str | None = None
    else:
        scope_owner = user.user_id
        scope_namespace = user.namespace
    allowlist = await _build_referenced_memory_allowlist(
        backend,
        tx,
        envelope,
        scope_owner=scope_owner,
        scope_namespace=scope_namespace,
    )
    for rid in rejected_persisted_ids:
        allowlist.pop(rid, None)
    existing_only_record_ids: set | None = None
    if ordinary_import:
        # An ordinary import attaches dependent rows only to records carried
        # by this envelope: new rows for the ones it inserted, and for the
        # ones that were already present an exact repeat of rows that exist.
        # Other memories the caller owns are out of reach on this path.
        envelope_ids = inserted_record_ids | matched_existing_ids
        allowlist = {rid: scope for rid, scope in allowlist.items() if rid in envelope_ids}
        existing_only_record_ids = matched_existing_ids

    if envelope.kg_triples:
        await _import_kg_triples(
            backend,
            tx,
            envelope.kg_triples,
            caller_user_id=user.user_id,
            caller_namespace=user.namespace,
            preserve_owner=preserve_owner,
            stats=stats,
            allowlist=allowlist,
            inserted_record_ids=inserted_record_ids,
            existing_only_record_ids=existing_only_record_ids,
        )
    if envelope.memory_versions:
        if native_restore and envelope.mpf_version.startswith(MPF_VERSION_PREFIX_V0_2):
            for entry in envelope.memory_versions:
                original = entry.get("native_change_type")
                if (
                    isinstance(original, str) and original
                    and entry.get("change_type") == _normalize_change_type_for_mpf(original) == "update"
                ):
                    entry["change_type"] = original
        if native_restore and getattr(backend.memory_versions, "requires_category", False):
            for entry in envelope.memory_versions:
                if entry.get("category") is None:
                    entry["category"] = "imported"
        if not history_suppressed:
            await backend.memories.set_suppress_version_snapshot(tx)
        (
            authorized_version_ids,
            failed_version_record_ids,
            authorized_version_uuids,
        ) = await _import_memory_versions(
            backend,
            tx,
            envelope.memory_versions,
            caller_user_id=user.user_id,
            caller_namespace=user.namespace,
            preserve_owner=preserve_owner,
            stats=stats,
            allowlist=allowlist,
            inserted_record_ids=inserted_record_ids,
            allow_blank_content=native_restore,
        )
        fatal_record_ids = inserted_record_ids & failed_version_record_ids
        if fatal_record_ids:
            sample = sorted(fatal_record_ids)[:5]
            extra = "..." if len(fatal_record_ids) > 5 else ""
            raise HTTPException(
                status_code=500,
                detail=(
                    "CHARON import: memory_versions sidecar had failed "
                    f"entries for {len(fatal_record_ids)} newly inserted "
                    f"record(s): {sample}{extra}. Authoritative history "
                    "is all-or-nothing per record under trigger "
                    "suppression - partial history would be inconsistent. "
                    "Transaction rolled back; fix the sidecar and retry."
                ),
            )

        restored_history_ids = inserted_record_ids - initial_history_ids
        if restored_history_ids:
            await backend.memory_branches.delete_memory_branches_for_memories(
                tx,
                list(restored_history_ids),
            )
        if authorized_version_ids:
            for memory_id, branch in await _restore_memory_branches(
                backend,
                tx,
                list(authorized_version_ids),
                authorized_version_uuids=list(authorized_version_uuids),
                new_record_ids=inserted_record_ids,
            ):
                stats.sidecars_failed["memory_branches"] = stats.sidecars_failed.get("memory_branches", 0) + 1
                stats.errors.append(
                    f"[memory_branches] {memory_id}: branch {branch!r} has a different history here; "
                    "its head was left in place"
                )
    if envelope.compression_manifest:
        await _import_compression_manifest(
            backend,
            tx,
            envelope.compression_manifest,
            caller_user_id=user.user_id,
            caller_namespace=user.namespace,
            preserve_owner=preserve_owner,
            stats=stats,
            allowlist=allowlist,
            inserted_record_ids=inserted_record_ids,
            existing_only_record_ids=existing_only_record_ids,
        )

    if envelope.memory_versions:
        if inserted_record_ids:
            covered = await backend.memories.fetch_versioned_memory_ids(tx, list(inserted_record_ids))
            covered_ids = {r["memory_id"] for r in covered}
            uncovered = inserted_record_ids - covered_ids
            if uncovered:
                sample = sorted(uncovered)[:5]
                extra = "..." if len(uncovered) > 5 else ""
                raise HTTPException(
                    status_code=500,
                    detail=(
                        "CHARON import inserted "
                        f"{len(uncovered)} memory record(s) without "
                        "version history under trigger suppression: "
                        f"{sample}{extra}. Sidecar likely contained "
                        "malformed or rejected entries that did not "
                        "produce rows. Transaction rolled back."
                    ),
                )

        touched_ids = inserted_record_ids | authorized_version_ids
        if touched_ids:
            head_check = await backend.memories.fetch_memory_head_checks(tx, list(touched_ids))
            missing_inserted = []
            divergent = []
            in_db_inserted = inserted_record_ids
            for r in head_check:
                rid = r["id"]
                head_content = r["head_content"]
                memory_content = r["memory_content"]
                if head_content is None:
                    if rid in in_db_inserted:
                        missing_inserted.append(rid)
                elif memory_content != head_content and archived_bodies.get(rid) != head_content:
                    divergent.append(rid)
                elif rid not in archived_bodies:
                    head_id = await backend.memory_branches.lock_memory_branch_head(tx, memory_id=rid, name="main")
                    live = await backend.memories.fetch_memory_by_id(tx, rid)
                    head = await backend.memory_versions.fetch_memory_version_by_id(tx, head_id) if head_id else None
                    if live is None or head is None or head["memory_id"] != rid or not same_versioned_fields(live, head):
                        divergent.append(rid)
            if missing_inserted:
                sample = sorted(missing_inserted)[:5]
                extra = "..." if len(missing_inserted) > 5 else ""
                raise HTTPException(
                    status_code=500,
                    detail=(
                        "CHARON import inserted "
                        f"{len(missing_inserted)} memory record(s) with "
                        f"no main-branch HEAD: {sample}{extra}. The "
                        "envelope's memory_versions sidecar must include "
                        "a branch='main' entry for every kind:memory "
                        "record being imported. Transaction rolled back."
                    ),
                )
            if divergent:
                sample = sorted(divergent)[:5]
                extra = "..." if len(divergent) > 5 else ""
                raise HTTPException(
                    status_code=500,
                    detail=(
                        "CHARON import: live memory content diverges "
                        "from restored memory_versions HEAD for "
                        f"{len(divergent)} record(s): {sample}{extra}. "
                        "The envelope's memory_versions sidecar must "
                        "include an entry whose content matches each "
                        "touched memory's content. Transaction rolled back."
                    ),
                )

    # Identities this import wrote under or attached rows to: both spellings
    # of every record it inserted or matched, and every memory that was
    # allowed to receive dependent rows.
    written_identities: set[str] = set()
    written_sources: set[str] = set()
    for item in prepared:
        if item["persisted_id"] in inserted_record_ids or item["persisted_id"] in matched_existing_ids:
            written_sources.add(item["record"].id)
            written_identities.add(item["persisted_id"])
            written_identities.update(item["earlier_ids"])
    written_identities.update(written_sources - public_aliases.keys())
    source_by_persisted = {persisted: source for source, persisted in id_remap.items()}
    for parent in _sidecar_parent_refs(envelope) & set(allowlist):
        written_identities.add(parent)
        if parent in source_by_persisted:
            source = source_by_persisted[parent]
            written_sources.add(source)
            if source not in public_aliases:
                written_identities.add(source)

    if written_identities:
        # A deletion that completed while this import was running is honored:
        # the read is taken against current committed state after the writes,
        # and a hit rolls the whole import back for the caller to retry.
        written_copies = {
            memory_id
            for record_id in written_identities & described.keys()
            for memory_id in described_copies.get(described[record_id], ())
        }
        written_aliases = {mid for rid in written_identities & described.keys() for mid in described_aliases[rid]}
        # Check all spellings in one current read. Earlier deletions of copies
        # and aliases can be allowed, but a direct deletion always applies.
        current_deletions = await deleted_memory_ids(
            backend, written_identities | written_copies | written_aliases, tx=tx, current=True
        )
        overlapping = current_deletions - (deleted - written_identities)
        written_urns = {urn: owner for urn, owner in urns.items() if urn in written_sources or urn in written_identities}
        overlapping |= set(
            (await deleted_memories_by_urn(
                backend, tx, written_urns, owner_id=urn_owner, current=True,
                restored_copies=restored_alias_deletions, public_aliases=public_aliases,
            )).values()
        )
        written_described = {
            described[record_id]: described_owner[described[record_id]]
            for record_id in written_identities & described.keys()
        }
        described_now = await deleted_memories_by_urn(
            backend, tx, written_described, owner_id=urn_owner, current=True, records=described_keys,
            native=described, restored_copies=restored_alias_deletions,
        )
        overlapping |= {
            memory_id for urn, memory_id in described_now.items() if described_removed.get(urn) != memory_id
        }
        if overlapping:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"import overlapped a deletion of {len(overlapping)} record(s) it was writing; "
                    "nothing was imported. Retry the import."
                ),
            )

    if not ordinary_import:
        await _restore_row_state(
            backend, tx, prepared, inserted_record_ids, id_remap,
            excluded=deleted | deleted_concepts | rejected_persisted_ids | (seen_record_ids - id_remap.keys()),
        )
    logger.info(
        "[MPF] import: user=%s imported=%d skipped=%d failed=%d unsupported=%s sidecars_imported=%s",
        user.user_id,
        stats.imported,
        stats.skipped,
        stats.failed,
        stats.unsupported_kinds,
        stats.sidecars_imported,
    )
    return stats


def _prepare_main_history(
    entries: list[dict[str, Any]], prepared: list[dict[str, Any]], *, foreign_restore: bool, native_restore: bool
) -> set[str]:
    """Apply foreign record defaults to matching heads and complete filtered main lines.

    A retained older main version already occupies its number. Start a new
    main segment after it, with no reference across the omitted history.
    A repeat restore derives the same version id and commit.
    """
    heads = main_history_heads(entries, "record_id")
    if native_restore:
        categories = {
            item["record"].id: item["category"] for item in prepared
            if item["payload"].get("category") is None and item["category"] is not None
        }
        for entry in entries:
            rid = str(entry.get("record_id"))
            head = heads.get(rid)
            if rid in categories and head and entry.get("id") == head["id"] and entry.get("category") is None:
                # The destination requires a category on the live row.
                # Apply the same default to its matching main snapshot.
                entry["category"] = categories[rid]
    if foreign_restore:
        # A foreign record gets local classification and a default verbatim
        # body. Apply those same transformations to its matching main head
        # only. Explicit differences still fail the final live-row check.
        records = {item["record"].id: item for item in prepared}
        for entry in entries:
            rid = str(entry.get("record_id"))
            head = heads.get(rid)
            item = records.get(rid)
            if not item or not head or entry.get("id") != head["id"] or head.get("main_head_omitted"):
                continue
            if entry.get("content") != item["content"] or (entry.get("branch") or "main") != "main":
                continue
            payload = item["payload"]
            if "verbatim_content" not in entry and "verbatim_content" not in payload:
                entry["verbatim_content"] = item["verbatim_content"]
            if entry.get("verbatim_content") != item["verbatim_content"]:
                continue
            metadata = entry.get("metadata")
            if (metadata is None or isinstance(metadata, dict)) and same_versioned_metadata(
                metadata, payload.get("metadata") or {}
            ):
                entry["metadata"] = dict(item["metadata"])
                if metadata and "commit_message" in metadata:
                    entry["metadata"]["commit_message"] = metadata["commit_message"]
    for item in prepared:
        rid = item["record"].id
        head = heads.get(rid)
        if not head or head.get("main_head_omitted") is not True:
            continue
        row = {
            **item["payload"],
            **item,
            "owner_id": item["imported_owner"],
            "namespace": item["imported_ns"],
            "group_id": item["imported_group"],
        }
        entries.append({"record_id": rid, **snapshot_after_cut(rid, head, row)})
    return set(heads)


def _leave_out_vault_rows(envelope: MPFEnvelope, stats: ImportStats) -> None:
    """Drop the dependent rows the file itself designates as vault data.

    A graph, history or compression row states its own namespace, whatever the
    memory it hangs off says, and an ordinary import would store it in the
    caller's. Checked before any row is given a new owner.
    """
    for surface in ("kg_triples", "memory_versions", "compression_manifest"):
        entries = getattr(envelope, surface)
        if not entries:
            continue
        kept = [entry for entry in entries if not is_vault_designated(entry)]
        if len(kept) != len(entries):
            if surface == "memory_versions":
                declare_omitted_parents(kept, {str(e.get("id")) for e in entries if is_vault_designated(e)})
            stats.sidecars_vault_skipped[surface] = len(entries) - len(kept)
            setattr(envelope, surface, kept)


def _mismatch_message(record_id: str, differing: list[str]) -> str:
    return (
        f"{record_id}: existing memory row doesn't match envelope payload "
        f"({', '.join(differing)} differ); sidecar attachment refused"
    )


async def _restore_row_state(
    backend, tx: Any, prepared: list[dict[str, Any]], inserted: set, id_remap: dict, *, excluded: set[str]
) -> None:
    """Restore asserted row state in the same transaction as the rows."""
    restore = getattr(backend.memories, "restore_memory_state", None)
    replace_tags = getattr(backend.memories, "replace_memory_tags", None)
    suppressed = False
    for item in prepared:
        memory_id, payload = item["persisted_id"], item["payload"]
        if memory_id not in inserted:
            continue
        state = {name: payload[name] for name in RESTORE_STATE_COLUMNS if payload.get(name) is not None}
        tags = payload.get("memory_tags")
        derivation = payload.get("derivation")
        if tags is not None and not isinstance(tags, list):
            raise HTTPException(status_code=422, detail=f"{memory_id}: memory_tags must be an array")
        if not state and not tags and derivation is None:
            continue
        if not suppressed:
            await backend.memories.set_suppress_version_snapshot(tx)
            suppressed = True
        if derivation is not None:
            lineage = getattr(backend.memories, "restore_memory_lineage", None)
            if lineage is None or not isinstance(derivation, dict):
                raise HTTPException(status_code=422, detail=f"{memory_id}: derivation cannot be restored")
            sources = derivation.get("source_memory_ids")
            if sources is not None and (not isinstance(sources, list) or any(str(s) in excluded for s in sources)):
                raise HTTPException(status_code=422, detail=f"{memory_id}: invalid derivation sources")
            await lineage(
                tx,
                memory_id,
                provenance=derivation.get("provenance"),
                morpheus_run_id=derivation.get("morpheus_run_id"),
                source_memory_ids=[id_remap.get(str(s), str(s)) for s in sources] if sources else None,
                federation_source=None,
            )
        target = state.get("consolidated_into")
        if target is not None:
            state["consolidated_into"] = target = id_remap.get(str(target), str(target))
            if target in excluded or await backend.memories.fetch_memory_by_id(tx, target) is None:
                raise HTTPException(status_code=422, detail=f"{memory_id}: consolidation target unavailable")
        if (state and restore is None) or (tags and replace_tags is None):
            raise HTTPException(status_code=422, detail=f"{memory_id}: tags or memory state cannot be restored")
        try:
            if state:
                await restore(tx, memory_id, state)
            if tags:
                await replace_tags(tx, memory_id, [str(tag) for tag in tags])
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=f"{memory_id}: invalid memory state") from exc


def _differing_fields(existing_mem: Any, item: dict[str, Any], *, ordinary_import: bool) -> list[str]:
    """The fields in which a stored row is not the record the envelope states."""
    if existing_mem is None:
        return ["row missing"]
    p = item["payload"]

    def _caller_metadata(value: Any) -> str:
        # Compare only the caller-visible metadata. The server-only keys
        # (``secret_*`` classification markers and the ``_provenance`` stamp)
        # are derived per write: a row written before a marker existed, or
        # stamped with the writer's provenance, still holds the same record as
        # an envelope that carries none of them.
        parsed = value if isinstance(value, dict) else json.loads(value or "{}")
        return json.dumps(strip_caller_secret_metadata(parsed), sort_keys=True)

    checks = [(field, existing_mem[field], item[field]) for field in ("content", "category", "subcategory")]
    checks += [
        ("metadata", _caller_metadata(existing_mem["metadata"]), _caller_metadata(item["metadata"])),
        ("quality_rating", existing_mem["quality_rating"], item["quality_rating"]),
        ("owner_id", existing_mem["owner_id"], item["imported_owner"]),
        ("namespace", existing_mem["namespace"], item["imported_ns"]),
    ]
    checks += [
        (field, existing_mem[field], p.get(field))
        for field in ("source_model", "source_provider", "source_session", "source_agent")
    ]
    # A native restore compares null verbatim text literally. Foreign records
    # can omit the field and use the body as an insertion default.
    if item["envelope_asserts_verbatim"]:
        try:
            checks.append(("verbatim_content", existing_mem["verbatim_content"], item["verbatim_content"]))
        except (KeyError, IndexError):
            pass
    if not ordinary_import:
        # The access mode, the group and the vault designation are storage
        # state: only a restore takes them from the file, and to a restore a
        # row with another of them is a different row.
        checks.append(("permission_mode", existing_mem["permission_mode"], item["permission_mode"]))
        checks.append(
            (
                "vault designation",
                is_vault_designated(existing_mem),
                is_vault_designated({"namespace": item["imported_ns"], "metadata": item["metadata"]}),
            )
        )
        try:
            checks.append(("group_id", existing_mem["group_id"] or None, item["imported_group"]))
        except (KeyError, IndexError):
            pass
    differing = [name for name, stored, stated in checks if stored != stated]
    # Compare INSTANTS, not Python objects: SQLite returns these columns as ISO
    # strings while asyncpg returns datetimes, so a direct != flagged every
    # SQLite row as mismatched regardless of its actual value.
    for name in ("created", "updated"):
        stated = _parse_iso_naive(p.get(name))
        if stated is not None and not _same_instant(existing_mem[name], stated):
            differing.append(name)
    return differing


def _sidecar_parent_refs(envelope: MPFEnvelope) -> set[str]:
    """Every memory id the envelope's dependent rows currently name."""
    refs: set[str] = set()
    for surface, key in (
        ("kg_triples", "memory_id"),
        ("memory_versions", "record_id"),
        ("compression_manifest", "record_id"),
    ):
        for entry in getattr(envelope, surface) or []:
            if isinstance(entry, dict) and entry.get(key):
                refs.add(str(entry[key]))
    return refs


async def _restore_deletion_log(backend, tx: Transaction, entries: list[dict[str, Any]], *, stats: ImportStats) -> set[str]:
    """Reconcile a trusted restore's deletion records into the deletion log.

    Runs before the records phase, so a record the file also lists as deleted
    is not written. An entry already in the log is a repeat and is skipped. An entry naming a
    memory that is live here is skipped and reported: the log never contradicts
    a live row, and no live row is removed on the word of a file. No digest of
    erased content is taken from the file.
    """
    surface = "deletion_log"
    inserted = set()
    for entry in entries:
        record_id = entry.get("record_id")
        deleted_at = _parse_iso(entry.get("deleted_at"))
        if not record_id or deleted_at is None:
            # Checked before the import began; reaching this stops the import
            # so its transaction is rolled back.
            raise HTTPException(
                status_code=422,
                detail=f"MPF {surface} entry {entry.get('id')!r} needs a record_id and a valid deleted_at",
            )
        extra = entry.get("metadata") if isinstance(entry.get("metadata"), dict) else {}
        request_kind = extra.get("_mnemos_request_kind")
        if request_kind not in VALID_REQUEST_KINDS:
            request_kind = "admin_purge"
        source = extra.get("_mnemos_source")
        outcome = await backend.memories.restore_deletion_record(
            tx,
            memory_id=str(record_id),
            owner_id=extra.get("_mnemos_owner_id"),
            namespace=extra.get("_mnemos_namespace"),
            requested_by=entry.get("deleted_by"),
            requested_at=_parse_iso(extra.get("_mnemos_requested_at")) or deleted_at,
            executed_at=deleted_at,
            request_kind=request_kind,
            reason=entry.get("reason"),
            source=deletion_source_entries(source) if isinstance(source, (list, dict, str)) else None,
        )
        if outcome == "inserted":
            inserted.add(str(record_id))
            stats.sidecars_imported[surface] = stats.sidecars_imported.get(surface, 0) + 1
        else:
            stats.sidecars_skipped[surface] = stats.sidecars_skipped.get(surface, 0) + 1
            if outcome == "live":
                stats.errors.append(
                    f"[{surface}] {record_id}: a memory still holds this id. Deletion record not restored."
                )

    return inserted


async def _write_mpf_import_audit_entry(
    backend: AuditPersistence,
    tx: Transaction,
    *,
    memory_id: str,
    content: str,
    category: str,
    subcategory: str | None,
    metadata: dict[str, Any] | None,
    writer_id: str,
) -> None:
    if getattr(backend, "audit_chain", None) is None:
        return
    from mnemos.audit import write_audit_entry
    from mnemos.core.config import get_settings
    from mnemos.workers.audit_sealer import audit_chain_enabled

    if not audit_chain_enabled():
        return
    session_secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
    if not session_secret:
        # An enabled audit chain with no configured session_secret would
        # write a tampered/unsignable entry — that's a configuration
        # bug, not an optional degradation. Refuse the import so the
        # operator notices and either fixes the secret or disables the
        # chain explicitly (the disabled path is taken above).
        raise RuntimeError(
            "MNEMOS_AUDIT_CHAIN is enabled but session_secret is empty; "
            "refusing to import without a signing secret (set "
            "MNEMOS_SESSION_SECRET or unset MNEMOS_AUDIT_CHAIN)."
        )
    # An audit write failure re-raises so the savepoint rolls back AND
    # propagates out of the outer import transaction — without this, memory
    # mutations would commit with permanent gaps in the configured
    # tamper-evident chain. (This was `conn.transaction()`, which was a
    # savepoint only because asyncpg makes a nested transaction one; it is now
    # an explicit savepoint that behaves identically on all six backends.)
    async with tx.savepoint():
        await write_audit_entry(
            backend,
            tx,
            op="create",
            memory_id_str=memory_id,
            content=content,
            category=category,
            subcategory=subcategory,
            metadata=metadata,
            embedding=None,
            writer_id=writer_id,
            session_secret=session_secret,
            enforce_continuity=True,
        )
