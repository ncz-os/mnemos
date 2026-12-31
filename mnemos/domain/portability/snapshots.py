"""Resumable cross-request MPF v0.3 export snapshots (CROSS-T29).

Single-shot ``stream_export`` holds ONE ``repeatable_read`` transaction for
the whole response. A client that fetches pages as independent HTTP requests
has no such transaction: the deletion-log cursor only carries a best-effort
``export_as_of`` cap, so rows committed between page 1 and page 2 can sort
below the keyset and vanish.

A v0.3 snapshot freezes the ordered list of memory and deletion-log IDs
and the sidecar document in one opening transaction. It stores them under
a random snapshot ID via :class:`ExportSnapshotRepository` and gives the
client an opaque cursor into the stored membership.

Each page rechecks eligibility and reads current records. Page zero can
mark an omitted main head in the frozen history. Later pages require a new
snapshot if a record has advanced beyond its original, complete main line.

Gating: only ``mpf_version=0.3`` reaches this module. ``0.1``/``0.2`` paths
never emit or accept snapshot cursors.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
import base64
import hashlib
import json
import secrets
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import HTTPException

from mnemos.core.secret_detection import is_vault_designated
from mnemos.core.config import runtime_env_value_stripped
from mnemos.core.security import is_root
from mnemos.domain.deletion_fence import assert_no_active_deletion
from mnemos.domain.portability.archives import attach_archives, attach_restore_state, visible_memory_ids
from mnemos.domain.portability.export import (
    _build_export_sidecars,
    _resolve_export_scope,
    _resolve_export_version,
)
from mnemos.domain.portability.schemas import SOURCE_SYSTEM, SOURCE_VERSION
from mnemos.domain.portability.serializers import _memory_to_record
from mnemos.domain.portability.version_topology import declare_omitted_parents, main_history_heads, mark_current_head_cuts
from mnemos.persistence.base import require_export_snapshots
from mnemos.persistence.export_snapshot import EXPORT_SNAPSHOT_SCOPE
from mnemos.persistence.memory_references import is_vault_deletion


_SNAPSHOT_DOCUMENT_VERSION = 5


def _ttl_seconds() -> int:
    raw = runtime_env_value_stripped("MNEMOS_EXPORT_SNAPSHOT_TTL_SECONDS", "3600")
    try:
        return max(60, int(raw))
    except (ValueError, TypeError):
        return 3600


def _max_ids() -> int:
    raw = runtime_env_value_stripped("MNEMOS_EXPORT_SNAPSHOT_MAX_IDS", "200000")
    try:
        return max(1, int(raw))
    except (ValueError, TypeError):
        return 200000


def _max_live() -> int:
    raw = runtime_env_value_stripped("MNEMOS_EXPORT_SNAPSHOT_MAX_LIVE", "100")
    try:
        return max(1, int(raw))
    except (ValueError, TypeError):
        return 100


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _scope_hash(scope: Dict[str, Any]) -> str:
    canonical = json.dumps(scope, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _encode_snapshot_cursor(snapshot_id: str, page: int, scope: Dict[str, Any], offset: int) -> str:
    # `offset` is REQUIRED: the page-0 cursor binds the opening request's
    # offset, and every continuation cursor carries the absolute start of
    # its slice. A defaulted parameter would let a call site silently mint
    # offset-0 cursors and lose the opening offset.
    payload = {"v": 3, "sid": snapshot_id, "page": page, "offset": offset, "scope": _scope_hash(scope)}
    return base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode().rstrip("=")


def _decode_snapshot_cursor(token: str) -> Dict[str, Any]:
    try:
        padded = token + "=" * (-len(token) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
    except Exception as exc:
        raise HTTPException(
            status_code=400, detail=f"export snapshot cursor is malformed ({exc}); re-open the snapshot"
        ) from exc
    if not isinstance(data, dict) or data.get("v") != 3:
        raise HTTPException(status_code=400, detail="export snapshot cursor is not a v0.3 cursor; re-open the snapshot")
    if not data.get("sid") or not isinstance(data.get("page"), int):
        raise HTTPException(status_code=400, detail="export snapshot cursor is malformed; re-open the snapshot")
    if data["page"] < 0:
        raise HTTPException(status_code=400, detail="export snapshot cursor page is out of range; re-open the snapshot")
    # The offset the page-0 request asked for is part of the cursor so the
    # walk continues from the right row even if later requests change
    # `limit` (see fetch_snapshot_page). Default 0 for cursors minted
    # before the offset bind existed.
    offset = data.get("offset")
    if offset is None:
        offset = 0
    if not isinstance(offset, int) or offset < 0:
        raise HTTPException(status_code=400, detail="export snapshot cursor is malformed; re-open the snapshot")
    # Normalise the payload: the returned dict ALWAYS carries a validated
    # integer `offset`, so callers can read data["offset"] directly (or via
    # .get with a safe default) and never KeyError on a pre-bind cursor.
    data["offset"] = offset
    return data


def _require_v0_3(mpf_version: Optional[str]) -> str:
    emit_version = _resolve_export_version(mpf_version)
    if not emit_version.startswith("0.3"):
        raise HTTPException(
            status_code=400,
            detail="export snapshots require mpf_version=0.3; pass mpf_version=0.3 to open a snapshot",
        )
    return emit_version


async def open_export_snapshot(
    backend,
    *,
    user,
    category: Optional[str] = None,
    limit: int = 1000,
    offset: int = 0,
    owner_id: Optional[str] = None,
    namespace: Optional[str] = None,
    include_sidecars: bool = False,
    include_unattached_kg: bool = False,
    include_secrets: bool = False,
    mpf_version: Optional[str] = None,
    deletion_log_from: Optional[str] = None,
    deletion_log_to: Optional[str] = None,
) -> Dict[str, Any]:
    """Freeze one export's membership + sidecars; return snapshot id + cursor.

    ``offset`` is the opening page's start within the frozen membership and
    is bound into the returned page-0 cursor, so the first page read (even
    with a different ``limit``) resumes from the right row. The snapshot
    itself freezes the FULL membership: the walk never applies ``offset``.
    The page-0 cursor's bound offset is the single point of application
    (applied against the frozen list by :func:`fetch_snapshot_page`).
    """
    emit_version = _require_v0_3(mpf_version)
    effective_owner, effective_ns, redact_secrets = _resolve_export_scope(
        user,
        owner_id=owner_id,
        namespace=namespace,
        category=category,
        include_sidecars=include_sidecars,
        include_secrets=include_secrets,
    )
    scope = {
        "owner": effective_owner,
        "namespace": effective_ns,
        "category": category,
        "include_sidecars": include_sidecars,
        "include_unattached_kg": include_unattached_kg,
        "include_secrets": include_secrets,
        "mpf_version": emit_version,
        "deletion_log_from": deletion_log_from,
        "deletion_log_to": deletion_log_to,
    }
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        db_now = await backend.fetch_server_now(tx)
        export_as_of = db_now.isoformat() if hasattr(db_now, "isoformat") else str(db_now)
        memory_ids: List[str] = []
        record_cursor: Any = None
        # The snapshot freezes the ENTIRE membership (offset=0 walk). The
        # opening request's `offset` is NOT applied to the walk: it is bound
        # into the page-0 cursor and applied exactly once by the page read,
        # against the frozen list. Applying it twice (once here, once on the
        # page read) would double-skip; applying it zero times (freezing only
        # the tail) would lose the rows the caller expects to see. The
        # keyset cursor (created, id) advances purely by keyset, so the walk
        # neither replays nor drops membership rows.
        while True:
            rows = await backend.memories.fetch_memory_export(
                tx,
                effective_owner=effective_owner,
                effective_ns=effective_ns,
                category=category,
                limit=limit,
                offset=0,
                include_secrets=include_secrets,
                record_cursor=record_cursor,
            )
            if not rows:
                break
            # Membership only: the page content is re-serialized per request
            # from fetch_memory_by_id (same _memory_to_record helper), so the
            # walk keeps ids plus the RAW `created` for the keyset advance.
            candidates = [dict(row) for row in rows]
            if not include_secrets:
                await attach_archives(backend, tx, candidates)
            for row_dict in candidates:
                if not include_secrets and is_vault_designated(row_dict):
                    continue
                memory_ids.append(row_dict["id"])
            if len(memory_ids) > _max_ids():
                raise HTTPException(
                    status_code=413, detail="export snapshot exceeds the membership cap; narrow the slice and re-open"
                )
            if len(rows) < limit:
                break
            last = dict(rows[-1])
            record_cursor = (last.get("created"), last.get("id"))
        sidecars = await _build_export_sidecars(
            backend,
            tx,
            memory_ids=memory_ids,
            include_sidecars=include_sidecars,
            include_unattached_kg=include_unattached_kg,
            include_secrets=include_secrets,
            emit_version=emit_version,
            redact_secrets=redact_secrets,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
            cursor_data=None,
            cursor_dl_from=None,
            cursor_dl_to=None,
            cursor_export_as_of=export_as_of,
            cursor_executed_at=None,
            cursor_row_id=None,
            deletion_log_from=deletion_log_from,
            deletion_log_to=deletion_log_to,
        )
        if sidecars.get("deletion_log_next_cursor"):
            # A snapshot serves one frozen sidecar and no cursor past it, so
            # it cannot open with part of the deletion log.
            raise HTTPException(
                status_code=413,
                detail="export snapshot exceeds the deletion-log cap; narrow the slice and re-open",
            )
        deletion_ids: List[str] = []
        if sidecars.get("deletion_log"):
            # The deletion_log sidecar is capped per envelope; the snapshot
            # must hold EVERY tombstone, so drain the keyset directly.
            seen: set[str] = set()
            cursor_executed_at: Any = None
            cursor_row_id: Optional[str] = None
            while True:
                dl_rows = await backend.memories.fetch_deletion_log_for_export(
                    tx,
                    effective_owner=effective_owner,
                    effective_ns=effective_ns,
                    hard_limit=1000,
                    from_executed_at=deletion_log_from,
                    to_executed_at=deletion_log_to,
                    cursor_executed_at=cursor_executed_at,
                    cursor_id=cursor_row_id,
                    export_as_of=export_as_of,
                    include_secrets=include_secrets,
                )
                if not dl_rows:
                    break
                for row in dl_rows:
                    row_id = str(dict(row).get("id"))
                    if row_id in seen:
                        raise RuntimeError("export snapshot deletion-log cursor did not advance")
                    seen.add(row_id)
                    if not include_secrets and is_vault_deletion(dict(row)):
                        continue
                    deletion_ids.append(row_id)
                    if len(deletion_ids) > _max_ids():
                        raise HTTPException(
                            status_code=413,
                            detail="export snapshot exceeds the membership cap; narrow the slice and re-open",
                        )
                if len(dl_rows) < 1000:
                    break
                last = dict(dl_rows[-1])
                cursor_executed_at = last.get("executed_at")
                cursor_row_id = str(last.get("id"))
    from datetime import timedelta as _td

    expires_iso = (datetime.now(timezone.utc) + _td(seconds=_ttl_seconds())).isoformat()
    snapshot_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{secrets.token_hex(8)}"
    document = {
        "v": _SNAPSHOT_DOCUMENT_VERSION,
        "snapshot_id": snapshot_id,
        "scope": scope,
        "export_as_of": export_as_of,
        "memory_ids": memory_ids,
        "deletion_ids": deletion_ids,
        "sidecars": {
            "kg_triples": sidecars.get("kg_triples"),
            "memory_versions": sidecars.get("memory_versions"),
            "compression_manifest": sidecars.get("compression_manifest"),
            "deletion_log": sidecars.get("deletion_log"),
        },
        "created_at": _utcnow_iso(),
        "expires_at": expires_iso,
        "mpf_version": emit_version,
        "source_system": SOURCE_SYSTEM,
        "source_version": SOURCE_VERSION,
    }
    repo = require_export_snapshots(backend)
    snapshot_owner, snapshot_namespace = EXPORT_SNAPSHOT_SCOPE
    async with backend.transactional() as tx:
        await assert_no_active_deletion(backend, owner_id=snapshot_owner, namespace=snapshot_namespace, tx=tx)
        await repo.store_snapshot(tx, snapshot_id=snapshot_id, document=json.dumps(document))
    # Purge outside the store transaction to avoid holding a write lock while
    # sweeping. Retention enforcement is best-effort; if the sweep fails the
    # snapshot is still durable and readable.
    try:
        await sweep_expired_export_snapshots(backend)
    except Exception:
        # Log but do not fail the open: the snapshot itself is committed.
        pass
    return {
        "snapshot_id": snapshot_id,
        # The page-0 cursor binds the opening offset so a page read with a
        # different `limit` still resumes from the right row (exactly-once
        # membership across changing page sizes). The offset is applied
        # exactly once by the page read against the FULLY frozen membership:
        # the snapshot walk never applied it, so the page read is the single
        # point of application.
        "cursor": _encode_snapshot_cursor(snapshot_id, 0, scope, max(0, int(offset))),
        "expires_at": expires_iso,
        "record_count": len(memory_ids),
        "tombstone_count": len(deletion_ids),
    }


async def _load_document(backend, snapshot_id: str) -> Dict[str, Any]:
    repo = require_export_snapshots(backend)
    async with backend.transactional() as tx:
        row = await repo.load_snapshot(tx, snapshot_id=snapshot_id)
    if row is None:
        raise HTTPException(status_code=404, detail="export snapshot not found; re-open the snapshot")
    value = row.get("value") if isinstance(row, dict) else getattr(row, "value", None)
    try:
        document = json.loads(value) if isinstance(value, str) else dict(value)
    except (ValueError, TypeError) as exc:
        raise HTTPException(status_code=410, detail="export snapshot is unreadable; re-open the snapshot") from exc
    if document.get("expires_at") and str(document["expires_at"]) <= _utcnow_iso():
        raise HTTPException(status_code=410, detail="export snapshot expired; re-open the snapshot")
    return document


def _authorize_snapshot(user, document: Dict[str, Any]) -> Dict[str, Any]:
    scope = document.get("scope") or {}
    if is_root(user):
        return scope
    # A snapshot opened with include_secrets holds UNREDACTED content. Only
    # the root caller who opened it may read it: the opening route gates
    # include_secrets to root, but a leaked snapshot_id must not become a
    # bypass — re-check the gate on every page read (review finding: a
    # non-root caller with owner/namespace matching could otherwise read
    # unredacted secrets through fetch_snapshot_page).
    if scope.get("include_secrets") and not is_root(user):
        raise HTTPException(status_code=403, detail="export snapshot includes secrets; root access required to read it")
    if not user.user_id or not user.namespace:
        raise HTTPException(status_code=403, detail="export requires an owner and namespace")
    if scope.get("owner") != user.user_id or scope.get("namespace") != user.namespace:
        raise HTTPException(status_code=403, detail="export snapshot scope does not match authenticated user")
    return scope


#: Frozen sidecar surfaces whose entries belong to a memory, with the key
#: that names it.
_MEMORY_BOUND_SIDECARS = {
    "kg_triples": "memory_id",
    "memory_versions": "record_id",
    "compression_manifest": "record_id",
}


def _referencing_sidecars(document: Dict[str, Any]) -> Dict[str, List[tuple[Dict[str, Any], Optional[str]]]]:
    """Pair every frozen memory-bound sidecar entry with the memory it names."""
    frozen = document.get("sidecars") or {}
    paired: Dict[str, List[tuple[Dict[str, Any], Optional[str]]]] = {}
    for surface, key in _MEMORY_BOUND_SIDECARS.items():
        paired[surface] = [
            (entry, str(entry[key]) if entry.get(key) is not None else None) for entry in frozen.get(surface) or []
        ]
    return paired


async def _currently_eligible_ids(backend, tx, memory_ids: set[str], scope: Dict[str, Any]) -> set[str]:
    """Which frozen ids the snapshot's own scope may still serve right now.

    Live, inside the owner and namespace the snapshot was opened for, eligible
    under its secret setting, and not recorded in the deletion log.
    """
    from mnemos.domain.deletion_fence import deleted_memory_ids

    ordered = sorted(memory_ids)
    eligible: set[str] = set()
    for start in range(0, len(ordered), 500):
        chunk = ordered[start : start + 500]
        eligible |= await visible_memory_ids(
            backend,
            tx,
            chunk,
            effective_owner=scope.get("owner"),
            effective_ns=scope.get("namespace"),
            include_secrets=bool(scope.get("include_secrets")),
        )
    if eligible:
        eligible -= await deleted_memory_ids(backend, eligible, tx=tx)
    return eligible


def _memory_row_in_scope(row: Dict[str, Any], scope: Dict[str, Any]) -> bool:
    """Whether a memory row, as just read, is inside the snapshot's scope.

    The eligibility lookup and the read of the row are separate statements;
    checking the row itself closes the gap between them.
    """
    if row.get("deleted_at") is not None:
        return False
    if scope.get("owner") and row.get("owner_id") != scope.get("owner"):
        return False
    if scope.get("namespace") and row.get("namespace") != scope.get("namespace"):
        return False
    if not scope.get("include_secrets") and is_vault_designated(row):
        return False
    return True


async def _served_row(backend, tx, memory_id: str, scope: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The memory row a page may serve, with its archive entry, or ``None``."""
    row = await backend.memories.fetch_memory_by_id(tx, memory_id)
    if row is None:
        return None
    # Some backends omit the id from the projection.
    row_dict = {**dict(row), "id": memory_id}
    await attach_archives(backend, tx, [row_dict])
    return row_dict if _memory_row_in_scope(row_dict, scope) else None


#: The key of a frozen sidecar entry that identifies its stored row.
_SIDECAR_ROW_KEYS = {
    "kg_triples": "id",
    "memory_versions": "id",
    "compression_manifest": "record_id",
}


async def _current_sidecar_rows(
    backend,
    tx,
    sidecars: Dict[str, List[tuple[Dict[str, Any], Optional[str]]]],
    scope: Dict[str, Any],
) -> Optional[Dict[str, Dict[str, Optional[str]]]]:
    """Per surface, the frozen rows that still exist, undeleted, in scope.

    Each surviving row id maps to the memory the row belongs to now.

    A dependent row can be removed on its own while the memory it belongs to
    stays, and a graph row may belong to no memory at all, so the rows are
    looked up themselves. ``None`` when the backend has no such lookup.
    """
    lookup = getattr(getattr(backend, "memories", None), "fetch_current_dependent_rows", None)
    if lookup is None:
        return None
    current: Dict[str, Dict[str, Optional[str]]] = {}
    for surface, key in _SIDECAR_ROW_KEYS.items():
        row_ids = sorted({str(entry[key]) for entry, _ref in sidecars.get(surface) or [] if entry.get(key) is not None})
        current[surface] = (
            await lookup(
                tx,
                surface=surface,
                row_ids=row_ids,
                effective_owner=scope.get("owner"),
                effective_ns=scope.get("namespace"),
                include_secrets=bool(scope.get("include_secrets")),
            )
            if row_ids
            else {}
        )
    return current


def _sidecar_row_is_current(
    entry: Dict[str, Any], ref: Optional[str], row_key: str, current: Dict[str, Optional[str]]
) -> bool:
    """Whether a frozen entry's row still exists and still belongs to ``ref``."""
    if entry.get(row_key) is None:
        return True
    key = str(entry[row_key])
    return key in current and current[key] == ref


@asynccontextmanager
async def _consistent_read(backend):
    """One read-only view for everything a page reads.

    Repeatable read where the backend takes the option, so the eligibility
    lookup, the records and their dependent rows describe the same moment.
    """
    try:
        opened = backend.transactional(isolation="repeatable_read", readonly=True)
        tx = await opened.__aenter__()
    except (NotImplementedError, TypeError, ValueError):
        opened = backend.transactional()
        tx = await opened.__aenter__()
    try:
        yield tx
    except BaseException as exc:
        if not await opened.__aexit__(type(exc), exc, exc.__traceback__):
            raise
    else:
        await opened.__aexit__(None, None, None)


async def fetch_snapshot_page(
    backend,
    snapshot_id: str,
    cursor: Optional[str],
    *,
    user,
    limit: int = 1000,
    offset: int = 0,
) -> Dict[str, Any]:
    """Serve one page of a snapshot; disconnected from any live transaction.

    ``limit`` and ``offset`` describe the CALLER's page size, not the
    snapshot's membership. The page-0 cursor binds the opening request's
    offset, so a walk that changes ``limit`` (or omits it, defaulting to
    1000) between requests still emits every record exactly once: page 0
    starts at the bound offset, and each following page resumes from the
    end of the previous page's slice (the cursor carries the absolute
    offset). Membership never skips or duplicates because of a changed
    page size. Page 0 — whether reached by a cursor-less request or by
    the page-0 cursor returned from ``POST /v1/export/snapshots`` — carries
    the frozen sidecars and the full tombstone count; later pages carry
    records only.
    """
    document = await _load_document(backend, snapshot_id)
    scope = _authorize_snapshot(user, document)
    if (
        not scope.get("include_secrets")
        and any((document.get("sidecars") or {}).values())
        and document.get("v") != _SNAPSHOT_DOCUMENT_VERSION
    ):
        raise HTTPException(status_code=409, detail="Sidecar export policy changed. Reopen the export snapshot.")
    memory_ids: List[str] = list(document.get("memory_ids") or [])
    total = len(memory_ids)
    # ``cursor_page`` is ALWAYS bound before any read of it: a cursor-less
    # request is page 0 by definition, so it defaults to 0 and only a decoded
    # (cursor-bearing) request can move it. This keeps the page-0 sidecar gate
    # (``is_page_zero`` below) safe on BOTH shapes — there is no path where
    # ``cursor_page`` is referenced while unbound.
    cursor_page = 0
    if cursor is None:
        # Cursor-less read: page 0, start at the caller's requested offset.
        start = max(0, int(offset))
    else:
        data = _decode_snapshot_cursor(cursor)
        if data.get("sid") != snapshot_id:
            raise HTTPException(status_code=400, detail="export snapshot cursor belongs to a different snapshot")
        if data.get("scope") != _scope_hash(scope):
            raise HTTPException(status_code=400, detail="export snapshot cursor scope mismatch; re-open the snapshot")
        cursor_page = int(data["page"])
        # The cursor's own offset is authoritative for the walk; a
        # per-request `offset` only applies to a fresh (page-0) request.
        # Each cursor carries the absolute start of the slice it opens,
        # so page N's start is simply its cursor's offset. The decoder
        # normalises the payload, so the key is guaranteed present.
        start = int(data["offset"])
    # Page 0 is reached EITHER cursor-less (default cursor_page=0 above) OR
    # via the page-0 cursor minted by ``open_export_snapshot`` (page==0).
    # Both are page 0 and BOTH carry the frozen sidecars; every later page
    # (page >= 1, cursor-carried) carries records only.
    is_page_zero = cursor_page == 0
    start = max(0, min(start, total))
    # The cursor's offset is RELATIVE to the frozen membership (the snapshot
    # always freezes the whole export), so clamp it into the stored list.
    # An opening offset beyond the membership yields an empty tail rather
    # than an error; `offset` in the response is the clamped start.
    page_ids = memory_ids[start : start + limit]
    end = start + len(page_ids)
    records: List[Dict[str, Any]] = []
    emit_version = str(document.get("mpf_version") or "0.3.0")
    redact_secrets = not bool(scope.get("include_secrets"))

    def project_memory(row):
        return _memory_to_record(row, mpf_version=emit_version, redact_secrets=redact_secrets).payload

    async with _consistent_read(backend) as tx:
        # Batch the re-read: fetch each page ID directly instead of walking
        # the export stream. This is O(k) where k=len(page_ids), not O(N).
        # fetch_memory_by_id is called for each ID in the page, but without
        # the inefficiency of walking the entire export stream to find them.
        row_by_id: dict[str, dict[str, Any]] = {}
        # Membership was frozen when the snapshot opened. Every id is checked
        # again here against the scope the snapshot was opened with: a memory
        # deleted, moved out of the scope or made ineligible since then is no
        # longer served, and neither are the frozen rows that hang off it.
        sidecars = _referencing_sidecars(document) if is_page_zero else {}
        referenced_ids = {ref for entries in sidecars.values() for _entry, ref in entries if ref is not None}
        eligible_ids = await _currently_eligible_ids(backend, tx, set(page_ids) | referenced_ids, scope)
        current_rows = await _current_sidecar_rows(backend, tx, sidecars, scope) if is_page_zero else None
        if is_page_zero and sidecars.get("memory_versions"):
            versions = sidecars["memory_versions"]
            frozen_heads = main_history_heads((entry for entry, _ in versions), "record_id")
            retained_versions = [
                entry for entry, ref in versions
                if ref in eligible_ids and (
                    current_rows is None or _sidecar_row_is_current(entry, ref, "id", current_rows["memory_versions"])
                )
            ]
            # The page carries current live rows alongside frozen history.
            # Complete a cut main line from the live row on restore.
            await mark_current_head_cuts(backend, tx, retained_versions, project_memory=project_memory)
            retained_ids = {str(entry["id"]) for entry in retained_versions if entry.get("id")}
            for entry in retained_versions:
                head = frozen_heads.get(str(entry.get("record_id")))
                if head and str(head["id"]) not in retained_ids:
                    entry["main_head_omitted"] = True
        for memory_id in page_ids:
            if memory_id not in eligible_ids:
                continue
            row_dict = await _served_row(backend, tx, memory_id, scope)
            if row_dict is not None:
                row_by_id[memory_id] = row_dict
            else:
                eligible_ids.discard(memory_id)
        for memory_id in sorted((referenced_ids - set(page_ids)) & eligible_ids):
            if await _served_row(backend, tx, memory_id, scope) is None:
                # The frozen rows of a memory that is not served are not
                # served either.
                eligible_ids.discard(memory_id)
        if not is_page_zero and row_by_id:
            # Page zero has already delivered the history. A later page
            # cannot amend it to declare a newly omitted main head.
            history = (document.get("sidecars") or {}).get("memory_versions") or []
            heads = main_history_heads(
                (entry for entry in history if entry.get("record_id") in row_by_id), "record_id"
            )
            complete = [head for head in heads.values() if not head.get("main_head_omitted")]
            await mark_current_head_cuts(
                backend, tx, complete, project_memory=project_memory,
                exported_memories={mid: project_memory(row_by_id[mid]) for mid in heads},
            )
            if any(head.get("main_head_omitted") for head in complete):
                raise HTTPException(status_code=409, detail="Memory history changed. Reopen the export snapshot.")
        await attach_restore_state(backend, tx, list(row_by_id.values()))
        # Emit records in the frozen membership order.
        for memory_id in page_ids:
            row_dict = row_by_id.get(memory_id)
            if row_dict is None:
                # Deleted after the snapshot opened: the tombstone drain
                # below carries it; the record page skips it without
                # renumbering the surviving identities.
                continue
            record = _memory_to_record(
                row_dict,
                mpf_version=emit_version,
                redact_secrets=redact_secrets,
            )
            records.append(record)
        # v0.2+/v0.3 records carry provenance; scope wasInfluencedBy targets
        # against the snapshot's membership exactly like the live export
        # path (_iter_page_records calls _scope_record_provenance for
        # 0.2/0.3), so a page read cannot leak references to rows the
        # caller may not see.
        from mnemos.domain.portability.export import _scope_record_provenance

        # Consolidation links need a restorable target. A live row can have
        # been consolidated into a new memory since membership was frozen.
        targets = {
            record.payload["consolidated_into"] for record in records
            if record.payload.get("consolidated_into") is not None
        }
        if targets:
            targets.intersection_update(memory_ids)
            targets = await _currently_eligible_ids(backend, tx, targets, scope)
        await _scope_record_provenance(
            backend,
            tx,
            records,
            effective_owner=scope.get("owner"),
            effective_ns=scope.get("namespace"),
            include_secrets=bool(scope.get("include_secrets")),
            category=scope.get("category"),
            selected_ids=targets,
        )
    # The continuation cursor carries the current page + 1 and the absolute
    # start of the slice it opens, so the walk is resumable and independent
    # of any per-request offset (only the page-0 cursor binds the opening
    # request's offset).
    next_cursor = _encode_snapshot_cursor(snapshot_id, cursor_page + 1, scope, end) if end < total else None
    frozen = document.get("sidecars") or {}
    out: Dict[str, Any] = {
        "snapshot_id": snapshot_id,
        "page": cursor_page,
        "records": [record.model_dump(exclude_none=True) for record in records],
        "next_cursor": next_cursor,
        "record_count": len(records),
        "total_records": total,
        "offset": start,
        "mpf_version": document.get("mpf_version"),
    }
    # Page 0 carries the frozen sidecars and the full tombstone count. This
    # holds for BOTH shapes of a page-0 read: the cursor-less form (start at
    # the per-request offset) AND the page-0 cursor form (start at the bound
    # offset). Review finding: gating sidecars on `cursor is None` silently
    # dropped them from the page-0 cursor response, leaving a client that
    # walked from `POST /v1/export/snapshots`'s returned cursor with no
    # sidecars on its first page. ``is_page_zero`` is derived from the
    # always-bound ``cursor_page`` (default 0 for a cursor-less read), so the
    # gate is safe on both shapes and sidecars ship exactly once, on page 0.
    if is_page_zero:
        for surface in _MEMORY_BOUND_SIDECARS:
            if frozen.get(surface) is None:
                out[surface] = None
                continue
            row_key = _SIDECAR_ROW_KEYS[surface]
            out[surface] = [
                dict(entry) if surface == "memory_versions" else entry
                for entry, ref in sidecars[surface]
                if (ref is None or ref in eligible_ids)
                and (current_rows is None or _sidecar_row_is_current(entry, ref, row_key, current_rows[surface]))
            ]
            if surface == "memory_versions":
                # A cut can only refer to a version of the same memory that
                # this page held before revalidation.
                frozen_ids: dict[str, set[str]] = {}
                for entry, ref in sidecars[surface]:
                    if ref and entry.get("id"):
                        frozen_ids.setdefault(ref, set()).add(str(entry["id"]))
                retained: dict[str, list[dict[str, Any]]] = {}
                for entry in out[surface]:
                    if entry.get("record_id"):
                        retained.setdefault(str(entry["record_id"]), []).append(entry)
                for ref, versions in retained.items():
                    declare_omitted_parents(versions, frozen_ids.get(ref, set()))
        out["deletion_log"] = frozen.get("deletion_log")
        out["export_as_of"] = document.get("export_as_of")
        out["expires_at"] = document.get("expires_at")
        # The snapshot holds EVERY tombstone id drained at open time; the
        # sidecar deletion_log above is capped per envelope. Report the
        # frozen full count so a capped envelope cannot make the client
        # believe tombstones beyond the cap do not exist.
        out["tombstone_count"] = len(document.get("deletion_ids") or [])
    return out


async def close_export_snapshot(backend, snapshot_id: str, *, user) -> bool:
    """Delete a snapshot early; scope-authorized like page reads."""
    document = await _load_document(backend, snapshot_id)
    _authorize_snapshot(user, document)
    repo = require_export_snapshots(backend)
    async with backend.transactional() as tx:
        return await repo.delete_snapshot(tx, snapshot_id=snapshot_id)


async def sweep_expired_export_snapshots(backend) -> int:
    """Delete expired snapshots; return the removed count."""
    repo = require_export_snapshots(backend)
    async with backend.transactional() as tx:
        return await repo.purge_expired(tx, now_iso=_utcnow_iso(), keep_newest=_max_live())
