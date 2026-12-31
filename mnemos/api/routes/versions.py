"""Memory version history, diff, and revert endpoints."""
import difflib
import logging
from typing import Annotated, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.history_access import record_history_read
from mnemos.api.persistence_helpers import (
    backend_or_503,
    maybe_set_pg_rls,
    require_write_allowed,
)
from mnemos.core.secret_detection import redact_transfer_field
from mnemos.core.security import is_root
from mnemos.persistence.visibility import (
    DEFAULT_EXCLUDED_NAMESPACES,
    VisibilityFilter,
    VisibilityScope,
)
from mnemos.api.read_policy import _should_frame_data, _should_redact_secrets, history_label
from mnemos.domain.memory_origin import extract_origin
from mnemos.domain.models import (
    MemoryItem,
    MemoryOrigin,
    _bounded_meta_json_loads,
    redact_metadata_with_stored,
    row_to_memory as _row_to_memory,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1", tags=["versions"])


# ── Models ────────────────────────────────────────────────────────────────────

from pydantic import BaseModel  # noqa: E402


class MemoryVersion(BaseModel):
    id: str
    memory_id: str
    version_num: int
    content: str
    # Snapshots restored from a source that had no category carry none.
    category: Optional[str] = None
    subcategory: Optional[str] = None
    metadata: Optional[dict] = None
    verbatim_content: Optional[str] = None
    # Rows of earlier versions may hold NULL in the fields below.
    owner_id: Optional[str] = None
    namespace: Optional[str] = None
    permission_mode: Optional[int] = None
    source_model: Optional[str] = None
    source_provider: Optional[str] = None
    source_session: Optional[str] = None
    source_agent: Optional[str] = None
    # The snapshot's origin, read from the reserved ``origin`` metadata key
    # so version history keeps the origin through reverts.
    origin: Optional[MemoryOrigin] = None
    snapshot_at: str
    snapshot_by: Optional[str] = None
    change_type: Optional[str] = None  # create | update | delete


class VersionSummary(BaseModel):
    version_num: int
    snapshot_at: str
    snapshot_by: Optional[str] = None
    change_type: Optional[str] = None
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


def _history_text(row, user) -> str:
    """A snapshot's content as ``user`` may see it in a preview or a diff.

    The snapshot's own namespace and recorded spans decide, as they do when
    the version is read on its own.
    """
    content = row["content"] or ""
    if not _should_redact_secrets(user, namespace=row.get("namespace")):
        return content
    return redact_transfer_field(row, "content")


def _row_to_version(row, *, redact_secrets: bool = False, frame_data: bool = False) -> MemoryVersion:
    """Shape a snapshot, applying the history route's masking and framing policy."""
    if redact_secrets:
        from mnemos.core.secret_detection import mask_history_fields, redact_content

        row = mask_history_fields(row, redact_content)
    raw_meta = row.get("metadata")
    metadata = raw_meta if isinstance(raw_meta, dict) else _bounded_meta_json_loads(raw_meta)

    content = row["content"]
    verbatim_content = row.get("verbatim_content")
    if redact_secrets:
        metadata = redact_metadata_with_stored(metadata)
        content = redact_transfer_field(row, "content")
        if verbatim_content is not None:
            verbatim_content = redact_transfer_field(row, "verbatim_content")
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
        metadata=metadata,
        verbatim_content=verbatim_content,
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        permission_mode=row["permission_mode"],
        source_model=row.get("source_model"),
        source_provider=row.get("source_provider"),
        source_session=row.get("source_session"),
        source_agent=row.get("source_agent"),
        origin=_origin_from_metadata(metadata),
        snapshot_at=_snapshot_at_str(row["snapshot_at"]),
        snapshot_by=row.get("snapshot_by"),
        change_type=row["change_type"],
    )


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
    summaries = []
    for r in rows:
        preview = _history_text(r, user)
        summaries.append(
            VersionSummary(
                version_num=r["version_num"],
                snapshot_at=_snapshot_at_str(r["snapshot_at"]),
                snapshot_by=history_label(r.get("snapshot_by"), user, r.get("namespace")),
                change_type=history_label(r["change_type"], user, r.get("namespace")),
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
    versions = {r["version_num"]: _history_text(r, user) for r in rows}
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
    branch: Annotated[str, Query(description="Branch name (default: main)")] = "main",
    user: UserContext = Depends(get_current_user),
):
    """Restore historical content on a branch and return the live memory."""
    require_write_allowed()
    backend = backend_or_503()
    async with backend.transactional() as tx:
        row = await backend.memory_versions.revert_memory(
            tx, memory_id, version_num, branch, user,
            memories=backend.memories, branches=backend.memory_branches,
        )
        item = _row_to_memory(
            row,
            redact_secrets=_should_redact_secrets(user, namespace=row.get("namespace")),
            frame_data=_should_frame_data(user),
        )

    logger.info("[VERSION] Reverted %s to v%s on branch %r", memory_id, version_num, branch)
    return item
