"""Memory Portability Format (MPF) export / import endpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

import anyio
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import backend_or_503, require_write_allowed

from mnemos.domain.portability.export import (
    _EXPORT_HARD_LIMIT,
    _EXPORT_SIDECAR_HARD_LIMIT,
)
from mnemos.domain.portability.export import (
    export_memories as _export_memories,
)
from mnemos.domain.portability.import_ import import_memories as _import_memories
from mnemos.domain.portability.import_ import preflight_import_scope_fence
from mnemos.domain.portability.schemas import (
    MEMORY_PAYLOAD_VERSION,
    MPF_VERSION,
    MPF_VERSION_PREFIX,
    SOURCE_SYSTEM,
    SOURCE_VERSION,
    ImportStats,
    MPFEnvelope,
    MPFRecord,
)
from mnemos.domain.portability.version_topology import _topo_sort_versions


class _ClosingStreamingResponse(StreamingResponse):
    """A streaming response that always closes its body generator.

    The export generators hold a repeatable-read transaction across yields.
    When a send fails or the client disconnects, the response would otherwise
    leave the generator (and its transaction) open until garbage collection.
    """

    async def stream_response(self, send) -> None:  # type: ignore[no-untyped-def]
        try:
            await super().stream_response(send)
        finally:
            aclose = getattr(self.body_iterator, "aclose", None)
            if aclose is not None:
                with anyio.CancelScope(shield=True):
                    await aclose()


router = APIRouter(prefix="/v1", tags=["portability"])

__all__ = [
    "MEMORY_PAYLOAD_VERSION",
    "MPF_VERSION",
    "MPF_VERSION_PREFIX",
    "SOURCE_SYSTEM",
    "SOURCE_VERSION",
    "_EXPORT_HARD_LIMIT",
    "_EXPORT_SIDECAR_HARD_LIMIT",
    "ImportStats",
    "MPFEnvelope",
    "MPFRecord",
    "_topo_sort_versions",
    "export_memories",
    "import_memories",
    "router",
]


@router.get(
    "/export",
    response_model=MPFEnvelope,
    # CRITICAL: exclude None values from the JSON. Without this, the new
    # optional v0.2 record fields (provenance, valid_time_*, transaction_time)
    # serialize as `null` on v0.1 envelopes — breaking backward compat.
    # And the envelope's optional sidecars (kg_triples, memory_versions,
    # compression_manifest, deletion_log) serialize as `null` when absent —
    # the published v0.2 schema (mnemos-os/mpf/blob/master/schema/mpf-v0.2.json)
    # defines them as arrays when present, never null.
    response_model_exclude_none=True,
)
async def export_memories(
    category: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=_EXPORT_HARD_LIMIT)] = 1000,
    offset: Annotated[int, Query(ge=0)] = 0,
    owner_id: Annotated[
        str | None,
        Query(
            min_length=1,
            description=(
                "Tenant owner_id to scope export. Omit for the caller's "
                "own tenant (root may pass an explicit owner_id to target "
                "another tenant). Empty string is rejected with 422."
            ),
        ),
    ] = None,
    namespace: Annotated[
        str | None,
        Query(
            min_length=1,
            description=(
                "Tenant namespace to scope export. Omit for the caller's "
                "own namespace (root may pass an explicit namespace to "
                "target another tenant). Empty string is rejected with 422."
            ),
        ),
    ] = None,
    include_sidecars: Annotated[bool, Query()] = False,
    include_unattached_kg: Annotated[bool, Query()] = False,
    include_secrets: Annotated[
        bool,
        Query(
            description=(
                "Root-only backup escape hatch. Defaults false: vault namespace "
                "rows are excluded and credential-shaped content is redacted. "
                "When true, root exports may include vault/secret plaintext and "
                "the MPF envelope is marked includes_secrets=true."
            ),
        ),
    ] = False,
    mpf_version: Annotated[
        str | None,
        Query(
            description=(
                "Output MPF version. Default 0.1.x (legacy, backward-compatible). "
                "Pass 0.2 / 0.2.0 to emit native v0.2 envelopes with W3C PROV-DM "
                "provenance + bi-temporal fields per the published mnemos-os/mpf v0.2.0 spec."
            ),
        ),
    ] = None,
    deletion_log_from: Annotated[
        datetime | None,
        Query(
            description=(
                "Optional ISO-8601 lower bound on deletion_log.executed_at "
                "(inclusive). Must be timezone-aware (e.g. ...Z or ...+00:00). "
                "Used with mpf_version=0.2 + include_sidecars=true to chunk "
                "audit trails larger than the per-envelope cap."
            ),
        ),
    ] = None,
    deletion_log_to: Annotated[
        datetime | None,
        Query(
            description=(
                "Optional ISO-8601 upper bound on deletion_log.executed_at (inclusive). Must be timezone-aware."
            ),
        ),
    ] = None,
    deletion_log_cursor: Annotated[
        str | None,
        Query(
            min_length=1,
            description=(
                "Opaque keyset cursor for chunked deletion_log export. "
                "Pass back the `deletion_log_next_cursor` value from the "
                "previous /v1/export response to fetch the next page. "
                "Required for the bulk-wipe edge case where >50k tombstones "
                "share the same executed_at and time-window pagination "
                "alone cannot split them. Do not edit the token — it's "
                "opaque base64-JSON. To start a fresh pagination, OMIT "
                "this parameter entirely — passing an empty string is "
                "rejected with 422."
            ),
        ),
    ] = None,
    stream: Annotated[bool, Query()] = False,
    stream_records: Annotated[
        bool,
        Query(
            description=(
                "Emit one ndjson line per record instead of one line per "
                "page. Requires stream=true. Same snapshot, same records, "
                "same order as the page-at-a-time format - only the framing "
                "differs, so the server does not buffer a whole page before "
                "the client sees its first record."
            ),
        ),
    ] = False,
    user: UserContext = Depends(get_current_user),
):
    backend = backend_or_503()
    if include_secrets and user.role != "root":
        raise HTTPException(status_code=403, detail="include_secrets requires root")

    # Reject naive datetimes — timestamptz comparison would otherwise
    # be interpreted in DB session tz and silently shift the export
    # window. Same enforcement for inverted ranges.
    for name, value in (
        ("deletion_log_from", deletion_log_from),
        ("deletion_log_to", deletion_log_to),
    ):
        if value is not None and value.tzinfo is None:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"{name} must be timezone-aware (e.g. ...Z or "
                    f"...+00:00). Naive datetimes would be interpreted "
                    f"in the DB session timezone and silently shift "
                    f"the audit window."
                ),
            )
    if deletion_log_from is not None and deletion_log_to is not None and deletion_log_from > deletion_log_to:
        raise HTTPException(
            status_code=400,
            detail=(
                f"deletion_log_from ({deletion_log_from.isoformat()}) "
                f"must be <= deletion_log_to ({deletion_log_to.isoformat()})."
            ),
        )

    # Reject cursor + window-param combinations. The cursor is
    # self-contained — it carries the original page-1 window — so
    # accepting both creates ambiguity (which wins?) and an attack
    # surface for silently broadening or narrowing an audit slice.
    # Operators paginating must round-trip the cursor verbatim and
    # NOT re-send window params on subsequent pages.
    if deletion_log_cursor is not None and (deletion_log_from is not None or deletion_log_to is not None):
        raise HTTPException(
            status_code=400,
            detail=(
                "deletion_log_cursor cannot be combined with "
                "deletion_log_from / deletion_log_to. The cursor is "
                "self-contained — it carries the original page-1 "
                "window. Pass the cursor verbatim on subsequent "
                "pages and omit the window params."
            ),
        )

    # Reject cursor + tenant-scope params (owner_id / namespace) for
    # the same reason: the cursor binds the page-1 tenant scope. A
    # root operator paginating with a cursor for owner=A who passes
    # owner=B on page 2 would otherwise apply A's keyset position to
    # B's data, silently mixing audit slices across tenants. Forcing
    # the operator to omit owner_id / namespace on subsequent pages
    # makes the scope binding explicit.
    if deletion_log_cursor is not None and (owner_id is not None or namespace is not None):
        raise HTTPException(
            status_code=400,
            detail=(
                "deletion_log_cursor cannot be combined with "
                "owner_id / namespace. The cursor binds the original "
                "page-1 tenant scope. Pass the cursor verbatim on "
                "subsequent pages and omit owner_id / namespace."
            ),
        )

    # Reject deletion_log params when the surface that consumes them
    # is disabled. Without these guards the route silently 200s with
    # no deletion_log + no next_cursor, and an operator paginating
    # in a loop would terminate believing they had drained the
    # audit log when in fact the query never ran. Affects:
    # (a) include_sidecars=false: the deletion_log fetch is skipped
    #     entirely (gated under the include_sidecars block)
    # (b) mpf_version != 0.2: deletion_log is a v0.2-only sidecar;
    #     v0.1 envelopes don't carry it
    deletion_log_params_present = (
        deletion_log_cursor is not None or deletion_log_from is not None or deletion_log_to is not None
    )
    if deletion_log_params_present and not include_sidecars:
        raise HTTPException(
            status_code=400,
            detail=(
                "deletion_log_cursor / deletion_log_from / "
                "deletion_log_to require include_sidecars=true. "
                "The deletion_log surface is gated on the sidecars "
                "block; without it, the params are silently ignored "
                "and pagination loops can terminate prematurely."
            ),
        )
    if deletion_log_params_present:
        # Resolve target version up front to surface the v0.1
        # rejection here rather than letting the request proceed
        # to a no-op return. mpf_version is a query string; treat
        # None or "0.1" as v0.1.
        target = (mpf_version or "0.1").strip()
        if not (target.startswith(("0.2", "0.3")) or target == "0.2"):
            raise HTTPException(
                status_code=400,
                detail=(
                    "deletion_log_cursor / deletion_log_from / "
                    "deletion_log_to are v0.2-only fields. Pass "
                    "mpf_version=0.2 (or omit the deletion_log "
                    "params on a v0.1 export)."
                ),
            )

    # Fail loudly rather than silently serving the opposite of what was asked
    # for: without stream=true the handler falls through to the buffered JSON
    # envelope, which is exactly the buffering stream_records asked to avoid.
    if stream_records and not stream:
        raise HTTPException(
            status_code=400,
            detail=(
                "stream_records=true requires stream=true; per-record framing "
                "only exists on the ndjson streaming response."
            ),
        )

    if stream:
        from mnemos.domain.portability.export import (
            _resolve_deletion_log_cursor,
            _resolve_export_scope,
            _resolve_export_version,
        )
        from mnemos.domain.portability.stream import (
            stream_export,
            stream_export_records,
        )

        emit_version = _resolve_export_version(mpf_version)
        effective_owner, effective_ns, _ = _resolve_export_scope(
            user,
            owner_id=owner_id,
            namespace=namespace,
            category=category,
            include_sidecars=include_sidecars,
            include_secrets=include_secrets,
        )
        # An async generator does not run until StreamingResponse has sent
        # its 200 headers. Reject malformed or foreign cursors here first.
        _resolve_deletion_log_cursor(
            deletion_log_cursor,
            user=user,
            emit_version=emit_version,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
        )
        emit_stream = stream_export_records if stream_records else stream_export
        return _ClosingStreamingResponse(
            emit_stream(
                backend,
                user=user,
                category=category,
                limit=limit,
                offset=offset,
                owner_id=owner_id,
                namespace=namespace,
                include_sidecars=include_sidecars,
                include_unattached_kg=include_unattached_kg,
                include_secrets=include_secrets,
                mpf_version=mpf_version,
                deletion_log_from=deletion_log_from.isoformat() if deletion_log_from else None,
                deletion_log_to=deletion_log_to.isoformat() if deletion_log_to else None,
                deletion_log_cursor=deletion_log_cursor,
            ),
            media_type="application/x-ndjson",
            headers={"X-MNEMOS-Export-Snapshot": "repeatable-read"},
        )

    # ONE transaction owns the whole envelope's snapshot -- records, sidecars
    # and tombstones. export_memories no longer opens its own (see the comment
    # there: nested, it was a savepoint that silently ignored the isolation
    # arguments), so this is the single place the guarantee is established.
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        return await _export_memories(
            backend,
            tx,
            user=user,
            category=category,
            limit=limit,
            offset=offset,
            owner_id=owner_id,
            namespace=namespace,
            include_sidecars=include_sidecars,
            include_unattached_kg=include_unattached_kg,
            include_secrets=include_secrets,
            mpf_version=mpf_version,
            deletion_log_from=(deletion_log_from.isoformat() if deletion_log_from else None),
            deletion_log_to=(deletion_log_to.isoformat() if deletion_log_to else None),
            deletion_log_cursor=deletion_log_cursor,
        )


@router.get(
    "/export/snapshots/{snapshot_id}/records",
)
async def export_snapshot_page(
    snapshot_id: str,
    cursor: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=_EXPORT_HARD_LIMIT)] = 1000,
    offset: Annotated[int, Query(ge=0)] = 0,
    user: UserContext = Depends(get_current_user),
):
    """Serve one page of a v0.3 export snapshot as an independent request.

    Each page rechecks eligibility within the original membership. Page 0
    carries the revalidated sidecars. Later pages carry current records only.
    Reopen on HTTP 409 if a later record has advanced beyond its original
    complete main history or the frozen sidecars use an earlier redaction
    policy. Unknown IDs return 404, expired snapshots
    return 410 and cursors for a different snapshot or scope return 400.

    ``limit``/``offset`` describe this request's page window, not the
    snapshot's membership: the page-0 cursor binds the opening offset and
    each following cursor carries the absolute start of its slice, so
    changing ``limit`` (or omitting it) between requests still emits every
    record exactly once. A snapshot opened with ``include_secrets`` is
    root-only to read, even with a valid snapshot id.
    """
    from mnemos.domain.portability.snapshots import fetch_snapshot_page

    backend = backend_or_503()
    return await fetch_snapshot_page(backend, snapshot_id, cursor, user=user, limit=limit, offset=offset)


@router.post("/export/snapshots", status_code=201)
async def open_export_snapshot_route(
    category: Annotated[str | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=_EXPORT_HARD_LIMIT)] = 1000,
    offset: Annotated[int, Query(ge=0)] = 0,
    owner_id: Annotated[str | None, Query(min_length=1)] = None,
    namespace: Annotated[str | None, Query(min_length=1)] = None,
    include_sidecars: Annotated[bool, Query()] = False,
    include_unattached_kg: Annotated[bool, Query()] = False,
    include_secrets: Annotated[bool, Query()] = False,
    mpf_version: Annotated[str | None, Query()] = None,
    deletion_log_from: Annotated[
        datetime | None,
        Query(
            description=(
                "Optional ISO-8601 lower bound on deletion_log.executed_at "
                "(inclusive). Must be timezone-aware (e.g. ...Z or ...+00:00). "
                "Used to chunk audit trails larger than the per-envelope cap "
                "when the snapshot's tombstone count exceeds "
                "MNEMOS_EXPORT_SNAPSHOT_MAX_IDS."
            ),
        ),
    ] = None,
    deletion_log_to: Annotated[
        datetime | None,
        Query(
            description=(
                "Optional ISO-8601 upper bound on deletion_log.executed_at (inclusive). Must be timezone-aware."
            ),
        ),
    ] = None,
    user: UserContext = Depends(get_current_user),
):
    """Freeze one export as a v0.3 snapshot; requires mpf_version=0.3.

    Opens ONE ``repeatable_read`` readonly transaction, walks the export
    keyset to freeze membership (ordered memory ids + deletion-log ids) and
    the sidecars for page zero, stores the document, and returns the snapshot id
    plus the page-0 cursor. Later pages are served from the stored
    membership as independent requests. ``offset`` is bound into the
    page-0 cursor so the first page read resumes from the right row even
    if ``limit`` changes between requests.
    """
    from mnemos.domain.portability.snapshots import open_export_snapshot

    require_write_allowed()
    backend = backend_or_503()
    if include_secrets and user.role != "root":
        raise HTTPException(status_code=403, detail="include_secrets requires root")

    # Reject naive datetimes — timestamptz comparison would otherwise
    # be interpreted in DB session tz and silently shift the audit window.
    # Same enforcement for inverted ranges as the live export route.
    for name, value in (
        ("deletion_log_from", deletion_log_from),
        ("deletion_log_to", deletion_log_to),
    ):
        if value is not None and value.tzinfo is None:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"{name} must be timezone-aware (e.g. ...Z or "
                    f"...+00:00). Naive datetimes would be interpreted "
                    f"in the DB session timezone and silently shift "
                    f"the audit window."
                ),
            )
    if deletion_log_from is not None and deletion_log_to is not None and deletion_log_from > deletion_log_to:
        raise HTTPException(
            status_code=400,
            detail=(
                f"deletion_log_from ({deletion_log_from.isoformat()}) "
                f"must be <= deletion_log_to ({deletion_log_to.isoformat()})."
            ),
        )

    return await open_export_snapshot(
        backend,
        user=user,
        category=category,
        limit=limit,
        offset=offset,
        owner_id=owner_id,
        namespace=namespace,
        include_sidecars=include_sidecars,
        include_unattached_kg=include_unattached_kg,
        include_secrets=include_secrets,
        mpf_version=mpf_version,
        deletion_log_from=deletion_log_from.isoformat() if deletion_log_from else None,
        deletion_log_to=deletion_log_to.isoformat() if deletion_log_to else None,
    )


@router.delete("/export/snapshots/{snapshot_id}")
async def close_export_snapshot_route(
    snapshot_id: str,
    user: UserContext = Depends(get_current_user),
):
    """Delete a v0.3 export snapshot early (scope-authorized)."""
    from mnemos.domain.portability.snapshots import close_export_snapshot

    require_write_allowed()
    backend = backend_or_503()
    deleted = await close_export_snapshot(backend, snapshot_id, user=user)
    return {"snapshot_id": snapshot_id, "deleted": deleted}


@router.post("/import", response_model=ImportStats, status_code=200)
async def import_memories(
    envelope: Annotated[MPFEnvelope, Body()],
    preserve_owner: Annotated[bool, Query()] = False,
    import_unattached_kg: Annotated[bool | None, Query()] = None,
    user: UserContext = Depends(get_current_user),
):
    # There is one path now. The previous shape had a backend branch AND a
    # pool fallback, but the pool fallback was unreachable dead code: the
    # removed require_postgres_pool_or_503() gate above guaranteed a Postgres
    # pool, and the backend branch handled it first. Worse, the "neutral"
    # branch passed `tx.conn` -- a driver connection -- straight into an
    # import path that then called asyncpg-only methods on it, so it would
    # have raised AttributeError on SQLite the moment the gate was lifted. It
    # looked like an escape hatch and was not one.
    require_write_allowed()
    backend = backend_or_503()
    # CF-09 GDPR fence (MN-05): probe the import's target scopes BEFORE the
    # transaction is opened. The fence reads through a transaction of its own,
    # which cannot nest inside this one (SQLite deadlocks); doing it first also
    # means a refused import never starts a transaction it has to unwind.
    await preflight_import_scope_fence(
        backend,
        envelope=envelope,
        preserve_owner=preserve_owner,
        user=user,
    )
    async with backend.transactional() as tx:
        return await _import_memories(
            backend,
            tx,
            envelope=envelope,
            preserve_owner=preserve_owner,
            user=user,
            import_unattached_kg=import_unattached_kg,
        )
