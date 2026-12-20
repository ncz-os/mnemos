"""Resumable cross-request MPF v0.3 export snapshots (CROSS-T29).

Single-shot ``stream_export`` holds ONE ``repeatable_read`` transaction for
the whole response. A client that fetches pages as independent HTTP requests
has no such transaction: the deletion-log cursor only carries a best-effort
``export_as_of`` cap, so rows committed between page 1 and page 2 can sort
below the keyset and vanish.

A v0.3 snapshot freezes the export instead: one opening transaction walks
the export keyset to collect the ordered membership (memory ids, deletion-log
ids) plus the per-page sidecar document, stores it under a random snapshot
id via :class:`ExportSnapshotRepository`, and hands the client an opaque
cursor. Later pages are served from the stored membership — disconnected
from any live transaction — so each record and sidecar is emitted exactly
once no matter what is committed between requests.

Consistency note (documented, not claimed away): membership is a
point-in-time cut, but row *contents* are re-read by id per page. An update
committed between pages shows fresh content for a not-yet-served row;
membership never duplicates or drops. The sidecars are frozen at snapshot
time.

Gating: only ``mpf_version=0.3`` reaches this module. ``0.1``/``0.2`` paths
never emit or accept snapshot cursors.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from fastapi import HTTPException

from mnemos.core.config import runtime_env_value_stripped
from mnemos.core.security import is_root
from mnemos.domain.deletion_fence import assert_no_active_deletion
from mnemos.domain.portability.export import (
    _build_export_sidecars,
    _resolve_export_scope,
    _resolve_export_version,
)
from mnemos.domain.portability.schemas import SOURCE_SYSTEM, SOURCE_VERSION
from mnemos.persistence.base import require_export_snapshots
from mnemos.persistence.export_snapshot import EXPORT_SNAPSHOT_SCOPE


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
            for row in rows:
                row_dict = dict(row)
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
        "v": 3,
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
        raise HTTPException(
            status_code=403, detail="export snapshot includes secrets; root access required to read it"
        )
    if scope.get("owner") != user.user_id or scope.get("namespace") != user.namespace:
        raise HTTPException(status_code=403, detail="export snapshot scope does not match authenticated user")
    return scope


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
    async with backend.transactional() as tx:
        # Batch the re-read: fetch each page ID directly instead of walking
        # the export stream. This is O(k) where k=len(page_ids), not O(N).
        # fetch_memory_by_id is called for each ID in the page, but without
        # the inefficiency of walking the entire export stream to find them.
        row_by_id: dict[str, dict[str, Any]] = {}
        for memory_id in page_ids:
            row = await backend.memories.fetch_memory_by_id(tx, memory_id)
            if row is not None:
                row_dict = dict(row)
                # Ensure the id is present for serialization (some backends
                # omit it from the projection; we have it from the membership).
                row_dict["id"] = memory_id
                row_by_id[memory_id] = row_dict
        # Emit records in the frozen membership order.
        for memory_id in page_ids:
            row_dict = row_by_id.get(memory_id)
            if row_dict is None:
                # Deleted after the snapshot opened: the tombstone drain
                # below carries it; the record page skips it without
                # renumbering the surviving identities.
                continue
            from mnemos.domain.portability.serializers import _memory_to_record

            record = _memory_to_record(
                row_dict,
                mpf_version=str(document.get("mpf_version") or "0.3.0"),
                redact_secrets=not bool(scope.get("include_secrets")),
            )
            records.append(record)
        # v0.2+/v0.3 records carry provenance; scope wasInfluencedBy targets
        # against the snapshot's membership exactly like the live export
        # path (_iter_page_records calls _scope_record_provenance for
        # 0.2/0.3), so a page read cannot leak references to rows the
        # caller may not see.
        from mnemos.domain.portability.export import _scope_record_provenance

        await _scope_record_provenance(
            backend,
            tx,
            records,
            effective_owner=scope.get("owner"),
            effective_ns=scope.get("namespace"),
            include_secrets=bool(scope.get("include_secrets")),
        )
    # The continuation cursor carries the current page + 1 and the absolute
    # start of the slice it opens, so the walk is resumable and independent
    # of any per-request offset (only the page-0 cursor binds the opening
    # request's offset).
    next_cursor = _encode_snapshot_cursor(snapshot_id, cursor_page + 1, scope, end) if end < total else None
    sidecars = document.get("sidecars") or {}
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
        out["kg_triples"] = sidecars.get("kg_triples")
        out["memory_versions"] = sidecars.get("memory_versions")
        out["compression_manifest"] = sidecars.get("compression_manifest")
        out["deletion_log"] = sidecars.get("deletion_log")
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
