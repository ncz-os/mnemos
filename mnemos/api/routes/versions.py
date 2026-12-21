"""Memory version history, diff, and revert endpoints."""
import difflib
import json
import logging
from typing import List, Optional

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, Query

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.history_access import record_history_read
from mnemos.api.persistence_helpers import (
    backend_or_503,
    maybe_set_pg_rls,
    require_postgres_pool_or_503,
)
from mnemos.core.security import is_root
from mnemos.core.visibility import handle_trigger_pgerror
from mnemos.persistence.visibility import (
    DEFAULT_EXCLUDED_NAMESPACES,
    VisibilityFilter,
    VisibilityScope,
)
from mnemos.api.read_policy import _should_frame_data, _should_redact_secrets
from mnemos.domain.memory_origin import extract_origin
from mnemos.domain.models import MemoryItem, MemoryOrigin, row_to_memory as _row_to_memory
from mnemos.persistence.types import MEMORY_COLS

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1", tags=["versions"])


# ── Models ────────────────────────────────────────────────────────────────────

from pydantic import BaseModel  # noqa: E402


class MemoryVersion(BaseModel):
    id: str
    memory_id: str
    version_num: int
    content: str
    category: str
    subcategory: Optional[str] = None
    metadata: Optional[dict] = None
    verbatim_content: Optional[str] = None
    owner_id: str
    namespace: str
    permission_mode: int
    source_model: Optional[str] = None
    source_provider: Optional[str] = None
    source_session: Optional[str] = None
    source_agent: Optional[str] = None
    # The snapshot's origin, read from the reserved ``origin`` metadata key
    # so version history keeps the origin through reverts.
    origin: Optional[MemoryOrigin] = None
    snapshot_at: str
    snapshot_by: Optional[str] = None
    change_type: str   # create | update | delete


class VersionSummary(BaseModel):
    version_num: int
    snapshot_at: str
    snapshot_by: Optional[str] = None
    change_type: str
    content_preview: str   # first 120 chars
    branch: Optional[str] = None  # branch name (Phase 3 DAG)


class DiffResponse(BaseModel):
    memory_id: str
    from_version: int
    to_version: int
    diff: str   # unified diff text; empty string if identical


# ── Helpers ───────────────────────────────────────────────────────────────────

def _snapshot_at_str(value) -> str:
    """Normalise a ``snapshot_at`` cell to an ISO-8601 string.

    SQLite returns TEXT; Postgres returns ``datetime``. Both shapes flow
    through here and through the list endpoint below. A NULL (legacy row
    written without the column default) normalises to ``""`` so one bad
    cell cannot AttributeError/500 the whole listing.
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _origin_from_metadata(raw_meta) -> Optional[MemoryOrigin]:
    """Read the reserved ``origin`` metadata key off a snapshot row.

    Returns ``None`` when the snapshot carries no origin or the stored
    block is not the validated shape. A block that somehow passes the
    shared extractor but fails the model's own checks is treated as
    absent here rather than raised — a read surface never 500s on a
    foreign stored block — but the refusal is logged so a corrupt block
    is visible to an operator instead of vanishing silently.
    """
    block = extract_origin(raw_meta)
    if block is None:
        return None
    try:
        return MemoryOrigin(**block)
    except Exception as exc:
        logger.warning(
            "version snapshot carries an origin block that failed model "
            "validation; treated as absent on read: %s",
            exc,
        )
        return None


def _row_to_version(row, *, redact_secrets: bool = False, frame_data: bool = False) -> MemoryVersion:
    """Build a ``MemoryVersion`` from a ``memory_versions`` row.

    M2 (code-health decisions 2026-10-31): version snapshots carry the SAME
    text the live memory does, so they go through the SAME redact-at-retrieval
    gate (``_should_redact_secrets`` / ``row_to_memory``). Before this, a
    non-root caller who could GET a memory and see ``[REDACTED]`` could walk
    the version log and read the same credential in plaintext.

    ``redact_secrets`` / ``frame_data`` default to ``False`` (full, verbatim
    content) so a forgotten caller fails toward content correctness, not
    silent masking; every history route passes them explicitly from the route
    gates. Masking reuses the spans recorded at ingest
    (``redact_field_with_stored``), exactly like the live-row path.
    """
    raw_meta = row.get("metadata")
    if isinstance(raw_meta, str):
        try:
            raw_meta = json.loads(raw_meta)
        except Exception:
            raw_meta = None
    elif not isinstance(raw_meta, dict):
        raw_meta = None

    content = row["content"]
    verbatim_content = row.get("verbatim_content")
    if redact_secrets:
        from mnemos.core.secret_detection import redact_field_with_stored

        content = redact_field_with_stored(content, raw_meta, "content")
        if verbatim_content is not None:
            verbatim_content = redact_field_with_stored(verbatim_content, raw_meta, "verbatim_content")
    if frame_data:
        from mnemos.core.injection_defense import defend

        content = defend(content)
        if verbatim_content is not None:
            verbatim_content = defend(verbatim_content)

    return MemoryVersion(
        id=str(row["id"]),
        memory_id=row["memory_id"],
        version_num=row["version_num"],
        content=content,
        category=row["category"],
        subcategory=row.get("subcategory"),
        metadata=raw_meta,
        verbatim_content=verbatim_content,
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        permission_mode=row["permission_mode"],
        source_model=row.get("source_model"),
        source_provider=row.get("source_provider"),
        source_session=row.get("source_session"),
        source_agent=row.get("source_agent"),
        origin=_origin_from_metadata(raw_meta),
        snapshot_at=_snapshot_at_str(row["snapshot_at"]),
        snapshot_by=row.get("snapshot_by"),
        change_type=row["change_type"],
    )


async def _assert_memory_exists(conn, memory_id: str) -> None:
    """Raise 404 if memory_id has no version history (i.e. never existed)."""
    row = await conn.fetchrow(
        "SELECT 1 FROM memory_versions "
        "WHERE memory_id = $1 AND deleted_at IS NULL LIMIT 1",
        memory_id,
    )
    if not row:
        raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")

async def _assert_memory_readable(conn, memory_id: str, user: UserContext) -> None:
    """Tenancy gate for version-history reads.

    Version snapshots in memory_versions inherit the live memory's
    tenancy — if a non-root caller can't read the live memory via
    list/get/search/rehydrate, they must not see its history,
    diffs, or per-version content here either. Older code only
    checked existence in memory_versions, which let any authenticated
    caller read every other tenant's full history by guessing
    memory_id.

    Root bypasses; non-root must pass the same shared
    read_visibility_predicate that gates list/get/search/rehydrate
    PLUS the namespace pin.
    """
    if is_root(user):
        # Root still needs the existence check so we 404 cleanly.
        await _assert_memory_exists(conn, memory_id)
        return

    from mnemos.core.visibility import read_visibility_predicate
    vis_clause, vis_params = read_visibility_predicate(
        user.user_id, list(user.group_ids), start_param_idx=2,
    )
    # $1 = memory_id; $2..$N = visibility params; $N+1 = namespace
    ns_ph = f"${len(vis_params) + 2}"
    row = await conn.fetchrow(
        f"SELECT 1 FROM memories WHERE id = $1 "
        f"AND deleted_at IS NULL AND {vis_clause} "
        f"AND namespace = {ns_ph} LIMIT 1",
        memory_id, *vis_params, user.namespace,
    )
    if not row:
        # 404 (not 403) keeps cross-tenant existence invisible.
        raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")


# ── Endpoints ─────────────────────────────────────────────────────────────────

def _history_visibility(user: UserContext) -> VisibilityFilter:
    """Build the per-snapshot read envelope for version-history routes.

    Root bypasses the tenancy predicate (same as the pre-ABC route SQL);
    non-root callers get the full ``READABLE`` envelope pinned to their
    namespace. Both carry the secret-vault subtraction
    (``exclude_namespaces``): a vault-namespace snapshot is outside the
    history read for every caller, so the list/get/diff routes answer "not
    found" instead of returning the row and relying on output masking
    alone. Root's explicit vault fetch is the ``GET /v1/memories/{id}``
    path, not version history.
    """
    if is_root(user):
        return VisibilityFilter(
            scope=VisibilityScope.ROOT_BYPASS,
            user_id=None,
            group_ids=(),
            namespace=None,
            exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
        )
    return VisibilityFilter(
        scope=VisibilityScope.READABLE,
        user_id=user.user_id,
        group_ids=tuple(user.group_ids),
        namespace=user.namespace,
        exclude_namespaces=DEFAULT_EXCLUDED_NAMESPACES,
    )


def _version_backend_503(route_label: str) -> HTTPException:
    """503 for a version-history read the backend cannot serve.

    NG2-MN-018 moved the SQL into ``VersionRepository``; all six backends
    now serve list/get/diff through the ABC, but a backend may still
    reject a specific call (unsupported dialect feature, missing
    migration) with ``NotImplementedError``.
    The route-level symptom is unchanged from the pre-ABC
    ``require_postgres_pool_or_503``: HTTP 503, never a silent 500.
    """
    return HTTPException(
        status_code=503,
        detail=(
            f"{route_label} requires a backend with version-history support; "
            "this deployment's backend does not implement it yet."
        ),
    )


@router.get("/memories/{memory_id}/versions", response_model=List[VersionSummary])
async def list_versions(
    memory_id: str,
    branch: str = Query("main", description="Branch name (default: main)"),
    user: UserContext = Depends(get_current_user),
):
    """List version history for a memory on a specific branch (oldest first).

    Query parameter branch defaults to 'main'. For feature branches, specify branch=name.
    """
    backend = backend_or_503()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        try:
            await backend.memories.assert_memory_readable(tx, memory_id, user)
        except PermissionError:
            raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")
        try:
            rows = await backend.memory_versions.list_memory_versions(
                tx, memory_id, branch, _history_visibility(user)
            )
        except NotImplementedError:
            raise _version_backend_503("GET /v1/memories/{memory_id}/versions")
    # M2: the preview is the first 120 chars of the SAME snapshot text, so it
    # has to be masked like every other history read (a short credential near
    # the top of the row fits entirely in a raw preview).
    redact = _should_redact_secrets(user, namespace=user.namespace)
    summaries = []
    for r in rows:
        preview = r["content"] or ""
        if redact:
            from mnemos.core.secret_detection import redact_content

            preview = redact_content(preview)
        summaries.append(
            VersionSummary(
                version_num=r["version_num"],
                snapshot_at=_snapshot_at_str(r["snapshot_at"]),
                snapshot_by=r.get("snapshot_by"),
                change_type=r["change_type"],
                content_preview=preview[:120],
                branch=r.get("branch"),
            )
        )
    return summaries


@router.get("/memories/{memory_id}/versions/{version_num}", response_model=MemoryVersion)
async def get_version(
    memory_id: str,
    version_num: int,
    branch: str = Query("main", description="Branch name (default: main)"),
    user: UserContext = Depends(get_current_user),
):
    """Retrieve memory content at a specific version on a branch."""
    backend = backend_or_503()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        try:
            await backend.memories.assert_memory_readable(tx, memory_id, user)
        except PermissionError:
            raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")
        try:
            row = await backend.memory_versions.get_memory_version(
                tx, memory_id, version_num, branch, _history_visibility(user)
            )
        except NotImplementedError:
            raise _version_backend_503("GET /v1/memories/{memory_id}/versions/{version_num}")
    if not row:
        raise HTTPException(
            status_code=404,
            detail=f"Version {version_num} not found for memory {memory_id} on branch '{branch}'",
        )
    await record_history_read(
        backend,
        user,
        memory_id=memory_id,
        version_num=version_num,
        commit_hash=row.get("commit_hash"),
        branch=branch,
        via="rest.version",
    )
    # M2: history reads honour the same redaction/framing gate as the live row.
    return _row_to_version(
        row,
        redact_secrets=_should_redact_secrets(user, namespace=row.get("namespace")),
        frame_data=_should_frame_data(user),
    )


@router.get("/memories/{memory_id}/diff", response_model=DiffResponse)
async def diff_versions(
    memory_id: str,
    from_version: int = Query(..., alias="from"),
    to_version: int = Query(..., alias="to"),
    branch: str = Query("main", description="Branch name (default: main)"),
    user: UserContext = Depends(get_current_user),
):
    """Return a unified diff between two versions on a branch.

    Both versions must exist on the specified branch.
    """
    backend = backend_or_503()
    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        try:
            await backend.memories.assert_memory_readable(tx, memory_id, user)
        except PermissionError:
            raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")
        try:
            rows = await backend.memory_versions.fetch_version_contents(
                tx, memory_id, [from_version, to_version], branch, _history_visibility(user)
            )
        except NotImplementedError:
            raise _version_backend_503("GET /v1/memories/{memory_id}/diff")
    # M2: diff the MASKED text, not the raw snapshots. Diffing raw content
    # leaked the credential in the "+ lines" of the diff even though the
    # caller could not read it via get_version.
    if _should_redact_secrets(user, namespace=user.namespace):
        from mnemos.core.secret_detection import redact_content

        versions = {r["version_num"]: redact_content(r["content"] or "") for r in rows}
    else:
        versions = {r["version_num"]: r["content"] for r in rows}
    if from_version not in versions:
        raise HTTPException(status_code=404, detail=f"Version {from_version} not found on branch '{branch}'")
    if to_version not in versions:
        raise HTTPException(status_code=404, detail=f"Version {to_version} not found on branch '{branch}'")

    # Ensure trailing newline so unified_diff doesn't concatenate last lines
    a = (versions[from_version] + "\n").splitlines(keepends=True)
    b = (versions[to_version] + "\n").splitlines(keepends=True)
    diff_lines = list(difflib.unified_diff(
        a, b,
        fromfile=f"{branch}/v{from_version}",
        tofile=f"{branch}/v{to_version}",
    ))
    return DiffResponse(
        memory_id=memory_id,
        from_version=from_version,
        to_version=to_version,
        diff="".join(diff_lines),
    )


@router.post("/memories/{memory_id}/revert/{version_num}", response_model=MemoryItem)
async def revert_memory(
    memory_id: str,
    version_num: int,
    branch: str = Query("main", description="Branch name (default: main)"),
    user: UserContext = Depends(get_current_user),
):
    """Restore a memory to the content of a previous version on a branch.

    Creates a new version snapshot on the same branch so the revert itself
    is part of the audit trail. Updates the live memory record.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    require_postgres_pool_or_503(route_label="POST /v1/memories/{memory_id}/revert/{version_num}")
    async with _lc.get_pool_manager().acquire() as conn:
        # Tenancy gate first — fail-closed before any version SELECT.
        await _assert_memory_readable(conn, memory_id, user)

        # Per-snapshot tenancy on the source version too: prevents
        # reverting TO a private historical snapshot that the caller
        # wouldn't be allowed to read directly via get_version.
        if is_root(user):
            ver_row = await conn.fetchrow(
                "SELECT id, memory_id, version_num, content, category, subcategory, metadata, "
                "verbatim_content, owner_id, namespace, permission_mode, "
                "source_model, source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type "
                "FROM memory_versions WHERE memory_id = $1 AND version_num = $2 "
                "AND branch = $3 AND deleted_at IS NULL",
                memory_id, version_num, branch,
            )
        else:
            from mnemos.core.visibility import version_visibility_predicate
            vis_clause, vis_params = version_visibility_predicate(
                user.user_id, user.group_ids, start_param_idx=4,
            )
            ns_ph = f"${len(vis_params) + 4}"
            ver_row = await conn.fetchrow(
                "SELECT id, memory_id, version_num, content, category, subcategory, metadata, "
                "verbatim_content, owner_id, namespace, permission_mode, "
                "source_model, source_provider, source_session, source_agent, "
                "snapshot_at, snapshot_by, change_type "
                f"FROM memory_versions WHERE memory_id = $1 AND version_num = $2 AND branch = $3 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}",
                memory_id, version_num, branch, *vis_params, user.namespace,
            )
        if not ver_row:
            raise HTTPException(
                status_code=404,
                detail=f"Version {version_num} not found for memory {memory_id} on branch '{branch}'",
            )

        meta_val = ver_row["metadata"]
        if isinstance(meta_val, str):
            meta_str = meta_val
        elif meta_val is not None:
            meta_str = json.dumps(dict(meta_val))
        else:
            meta_str = "{}"

        async with conn.transaction():
            # Lock-order discipline (round 27): for FEATURE-BRANCH
            # reverts, take the branch advisory lock FIRST, then the
            # live-row lock. dag.merge_branch takes locks in the
            # same order (advisory → row). Reversing them here
            # would deadlock: revert holds row, merge holds
            # advisory, each waits on the other.
            #
            # Main-branch reverts don't take the advisory lock
            # because the snapshot trigger handles main HEAD updates
            # transactionally and we don't race main-vs-feature
            # writers (memories tracks main only). Take just the
            # row lock for main.
            if branch != "main":
                from mnemos.api.routes.dag import _branch_advisory_lock_key
                _lock_key = _branch_advisory_lock_key(memory_id, branch)
                await conn.execute(
                    "SELECT pg_advisory_xact_lock($1)", _lock_key,
                )

            # Authorize against the live row — atomic with the write
            # below. Lock acquired AFTER the advisory lock per the
            # ordering above.
            if is_root(user):
                live = await conn.fetchrow(
                    f"SELECT {MEMORY_COLS} FROM memories "
                    "WHERE id=$1 AND deleted_at IS NULL FOR UPDATE",
                    memory_id,
                )
            else:
                live = await conn.fetchrow(
                    f"SELECT {MEMORY_COLS} FROM memories "
                    "WHERE id=$1 AND owner_id=$2 AND namespace=$3 "
                    "AND deleted_at IS NULL FOR UPDATE",
                    memory_id, user.user_id, user.namespace,
                )
            if live is None:
                raise HTTPException(
                    status_code=404,
                    detail=f"Memory {memory_id} not found",
                )

            if branch == "main":
                # Main-branch revert: same live-row drift guard
                # merge_branch enforces (slice 2 round 32+33+34).
                # If live has drifted from main HEAD on any of the
                # trigger-versioned fields (content, category,
                # subcategory, metadata, verbatim_content,
                # owner_id, namespace, permission_mode), refusing
                # to overwrite it silently — the trigger writes
                # the new version row from NEW.* of the UPDATE,
                # so a stale OLD live row would generate a
                # version with wrong tenancy parented to the
                # stale main HEAD.
                main_head = await conn.fetchrow(
                    """
                    SELECT mv.content, mv.category, mv.subcategory,
                           mv.metadata, mv.verbatim_content,
                           mv.owner_id, mv.namespace, mv.permission_mode,
                           mv.commit_hash
                    FROM memory_versions mv
                    INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
                    WHERE mv.memory_id = $1 AND mb.name = 'main'
                      AND mv.deleted_at IS NULL
                      AND mb.deleted_at IS NULL
                    """,
                    memory_id,
                )
                # Fail-closed if main HEAD is absent. The trigger
                # only ADVANCES an existing memory_branches row; an
                # UPDATE here without a main HEAD would mutate the
                # live row and silently create an unreachable
                # version row. Reject the request and let the
                # operator reconstruct main HEAD first.
                if main_head is None:
                    logger.error(
                        f"[VERSION] Revert aborted: memory {memory_id} "
                        f"has no main HEAD in memory_branches. Refusing "
                        f"to mutate live row when main HEAD is broken/missing."
                    )
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"main branch HEAD missing for memory "
                            f"{memory_id}; manual reconciliation required "
                            f"before revert can proceed"
                        ),
                    )
                if (
                    live["content"] != main_head["content"]
                    or live["category"] != main_head["category"]
                    or live["subcategory"] != main_head["subcategory"]
                    or live["metadata"] != main_head["metadata"]
                    or live["verbatim_content"] != main_head["verbatim_content"]
                    or live["owner_id"] != main_head["owner_id"]
                    or live["namespace"] != main_head["namespace"]
                    or live["permission_mode"] != main_head["permission_mode"]
                ):
                    logger.error(
                        f"[VERSION] Revert aborted: live memory row for "
                        f"{memory_id} has drifted from main HEAD "
                        f"({main_head['commit_hash'][:12]}). Refusing "
                        f"to overwrite live state silently."
                    )
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Live memory row has drifted from main "
                            f"HEAD; manual reconciliation required "
                            f"before revert into main"
                        ),
                    )

                # Main-branch revert: UPDATE memories under the main
                # GUC and let mnemos_version_snapshot create the
                # revert version row + advance memory_branches HEAD
                # for main. Preserves the live-row/main-HEAD invariant.
                await conn.execute(
                    "SELECT set_config('mnemos.current_branch', 'main', true)"
                )
                try:
                    row = await conn.fetchrow(
                        "UPDATE memories SET "
                        "content=$1, category=$2, subcategory=$3, metadata=$4::jsonb, "
                        "verbatim_content=$5, updated=NOW() "
                        f"WHERE id=$6 AND deleted_at IS NULL RETURNING {MEMORY_COLS}",
                        ver_row["content"],
                        ver_row["category"],
                        ver_row["subcategory"],
                        meta_str,
                        ver_row["verbatim_content"],
                        memory_id,
                    )
                except asyncpg.PostgresError as exc:
                    handle_trigger_pgerror(exc)
            else:
                # Feature-branch revert: PURE DAG operation (per
                # round-25 fix). MNEMOS convention is `memories`
                # always tracks main; feature branches diverge only
                # in memory_versions + memory_branches. Branch
                # advisory lock was already taken above (advisory
                # → row order, matching merge_branch).
                import hashlib as _hashlib_local
                import time as _time_local
                # Get current HEAD for parent linkage and target
                # tenancy. Lock the branch row first, then require
                # non-root callers to see the resolved HEAD snapshot
                # before its tenancy can be copied into the revert
                # commit.
                target_branch_row = await conn.fetchrow(
                    "SELECT head_version_id FROM memory_branches "
                    "WHERE memory_id = $1 AND name = $2 "
                    "AND deleted_at IS NULL FOR UPDATE",
                    memory_id, branch,
                )
                if (
                    target_branch_row is None
                    or target_branch_row["head_version_id"] is None
                ):
                    raise HTTPException(
                        status_code=404,
                        detail=f"Branch '{branch}' not found",
                    )
                target_head_id = target_branch_row["head_version_id"]
                from mnemos.core.visibility import _assert_target_head_visible
                await _assert_target_head_visible(
                    conn,
                    target_head_id,
                    user,
                    f"Branch '{branch}' not found",
                )
                # Resolve via id + memory_id so a corrupt branch row
                # pointing at another memory's version_id can't
                # launder a cross-memory parent edge into this
                # memory's DAG (round-38 finding). The new revert
                # commit copies CONTENT from ver_row but TENANCY from
                # the target branch head, matching main-revert and
                # merge semantics.
                target_head = await conn.fetchrow(
                    """
                    SELECT id, owner_id, namespace, permission_mode
                    FROM memory_versions
                    WHERE id = $1 AND memory_id = $2
                      AND deleted_at IS NULL
                    """,
                    target_head_id, memory_id,
                )
                if target_head is None:
                    logger.error(
                        f"[VERSION] Corrupt feature branch '{branch}' "
                        f"for memory {memory_id}: head_version_id "
                        f"points outside this memory. Refusing to "
                        f"insert a new version with a cross-memory "
                        f"parent edge. Operator reconciliation required."
                    )
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Branch '{branch}' has a head pointing "
                            f"outside this memory; manual reconciliation "
                            f"required before revert can proceed"
                        ),
                    )
                next_version_num = await conn.fetchval(
                    "SELECT COALESCE(MAX(version_num), 0) + 1 "
                    "FROM memory_versions WHERE memory_id = $1 AND branch = $2 "
                    "AND deleted_at IS NULL",
                    memory_id, branch,
                )
                revert_hash = _hashlib_local.sha256(
                    f"{memory_id}|{next_version_num}|{ver_row['content']}|"
                    f"revert-to-v{version_num}-{int(_time_local.time() * 1_000_000)}"
                    .encode()
                ).hexdigest()
                new_version_id = await conn.fetchval(
                    """
                    INSERT INTO memory_versions (
                        memory_id, version_num, content, category, subcategory,
                        metadata, verbatim_content,
                        owner_id, namespace, permission_mode,
                        source_model, source_provider, source_session, source_agent,
                        branch, commit_hash, parent_version_id,
                        snapshot_by, change_type
                    ) VALUES (
                        $1, $2, $3, $4, $5,
                        $6::jsonb, $7,
                        $8, $9, $10,
                        $11, $12, $13, $14,
                        $15, $16, $17, $18, 'update'
                    )
                    RETURNING id
                    """,
                    memory_id, next_version_num,
                    ver_row["content"], ver_row["category"], ver_row["subcategory"],
                    meta_str, ver_row["verbatim_content"],
                    target_head["owner_id"], target_head["namespace"],
                    target_head["permission_mode"],
                    ver_row["source_model"], ver_row["source_provider"],
                    ver_row["source_session"], ver_row["source_agent"],
                    branch, revert_hash, target_head_id, user.user_id,
                )
                await conn.execute(
                    "UPDATE memory_branches SET head_version_id = $1 "
                    "WHERE memory_id = $2 AND name = $3 AND deleted_at IS NULL",
                    new_version_id, memory_id, branch,
                )
                row = live  # live row unchanged; return the existing live state

    logger.info(
        f"[VERSION] Reverted {memory_id} to v{version_num} on branch '{branch}' "
        f"by {user.user_id or 'default'}"
    )
    # M2: the revert response returns the LIVE row -- same gate as GET.
    return _row_to_memory(
        row,
        redact_secrets=_should_redact_secrets(user, namespace=row.get("namespace")),
        frame_data=_should_frame_data(user),
    )
