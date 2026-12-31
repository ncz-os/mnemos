"""DAG (Directed Acyclic Graph) endpoints for memory versioning.

Implements git-like operations on memory history:
- log: Walk commit DAG from HEAD to root
- branches: List all branches for a memory
- branch: Create new branch from HEAD or specific commit
- checkout: Fetch commit content by hash
- merge: Merge source_branch into target_branch
"""

import logging
from typing import Annotated, List, Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

import mnemos.core.lifecycle as _lc
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.history_access import record_history_read
from mnemos.api.persistence_helpers import backend_or_503
from mnemos.api.memory_mutations import _schedule_outbox_deliveries
from mnemos.api.read_policy import _should_redact_secrets, history_label as _history_label
from mnemos.core.secret_detection import (
    mask_history_fields,
    redact_content,
    redact_transfer_field,
)
from mnemos.persistence.visibility import VisibilityFilter


logger = logging.getLogger(__name__)


def _history_content(row, user: UserContext) -> str:
    """Mask recorded and current content spans before returning history."""
    if not _should_redact_secrets(user):
        return row["content"] or ""
    return redact_transfer_field(row, "content")


router = APIRouter(prefix="/v1/memories", tags=["dag"])


# ────────────────────────────────────────────────────────────────────────────
# Request/Response Models
# ────────────────────────────────────────────────────────────────────────────


class CommitInfo(BaseModel):
    commit_hash: str
    version_num: int
    parent_hash: Optional[str] = None
    branch: str
    content: str
    category: Optional[str] = None
    subcategory: Optional[str] = None
    snapshot_at: str
    snapshot_by: Optional[str] = None
    change_type: Optional[str] = None


class BranchInfo(BaseModel):
    name: str
    head_commit_hash: str
    created_at: str
    created_by: Optional[str] = None


class BranchCreateRequest(BaseModel):
    name: str = Field(min_length=1)
    from_commit: Optional[str] = None  # commit hash; default = HEAD


class MergeRequest(BaseModel):
    source_branch: str
    # #170: Literal[...] enforces the enum at parse time (auto-422)
    # rather than relying on the runtime check at the route handler.
    strategy: Literal["latest-wins", "manual"] = "latest-wins"


class MergeResult(BaseModel):
    success: bool
    new_commit_hash: Optional[str] = None
    message: str


async def _require_live_history(backend, tx, memory_id: str, user: UserContext) -> None:
    """Open history only while its live memory is visible."""
    if user.role != "root" and user.namespace is None:
        raise HTTPException(status_code=404, detail="Memory not found")
    visibility = (
        VisibilityFilter.for_system(include_vault=True)
        if user.role == "root"
        else VisibilityFilter.for_history(user)
    )
    live = await backend.memories.get_memory(tx, memory_id, visibility=visibility, include_archived=True)
    if live is None or live["id"] != memory_id:
        raise HTTPException(status_code=404, detail="Memory not found")


def _commit_info(row, user: UserContext) -> CommitInfo:
    if _should_redact_secrets(user):
        row = mask_history_fields(row, redact_content)
    return CommitInfo(
        commit_hash=row["commit_hash"],
        version_num=row["version_num"],
        parent_hash=row["parent_hash"],
        branch=row["branch"],
        content=_history_content(row, user),
        category=row["category"],
        subcategory=row["subcategory"],
        snapshot_at=_timestamp(row["snapshot_at"]),
        snapshot_by=row["snapshot_by"],
        change_type=row["change_type"],
    )


def _timestamp(value) -> str:
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


@router.get("/{memory_id}/log", response_model=List[CommitInfo])
async def get_memory_log(
    memory_id: str,
    branch: Annotated[str, Query(description="Branch to walk from HEAD")] = "main",
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    user: UserContext = Depends(get_current_user),
):
    """Walk the commits reachable from the branch head."""
    backend = backend_or_503()
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        await _require_live_history(backend, tx, memory_id, user)
        rows = await backend.memory_versions.fetch_dag_log(tx, memory_id, branch, limit, user)
    if not rows:
        raise HTTPException(status_code=404, detail=f"Branch '{branch}' not found")
    return [_commit_info(row, user) for row in rows]


@router.get("/{memory_id}/branches", response_model=List[BranchInfo])
async def get_memory_branches(
    memory_id: str,
    user: UserContext = Depends(get_current_user),
):
    """List branches whose heads are visible to the caller."""
    backend = backend_or_503()
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        await _require_live_history(backend, tx, memory_id, user)
        branches = await backend.memory_branches.list_dag_branches(tx, memory_id, user)
    return [
        BranchInfo(
            name=row["name"],
            head_commit_hash=row["commit_hash"],
            created_at=_timestamp(row["created_at"]),
            created_by=_history_label(row["created_by"], user),
        )
        for row in branches
    ]


@router.post("/{memory_id}/branch", response_model=BranchInfo)
async def create_branch(
    memory_id: str,
    request: BranchCreateRequest,
    user: UserContext = Depends(get_current_user),
):
    """Create new branch from HEAD or specific commit hash."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    backend = backend_or_503()
    try:
        async with backend.transactional() as tx:
            branch = await backend.memory_branches.create_rest_branch(
                tx, memory_id, request.name, request.from_commit, user,
            )
        logger.info("[DAG] Branch '%s' created for %s", request.name, memory_id)
        return BranchInfo(**{**branch, "created_at": _timestamp(branch["created_at"])})
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[DAG] Branch creation failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="internal server error")


@router.get("/{memory_id}/commits/{commit_hash}", response_model=CommitInfo)
async def get_commit(
    memory_id: str,
    commit_hash: str,
    user: UserContext = Depends(get_current_user),
):
    """Fetch commit content by hash."""
    backend = backend_or_503()
    async with backend.transactional(isolation="repeatable_read", readonly=True) as tx:
        await _require_live_history(backend, tx, memory_id, user)
        row = await backend.memory_versions.fetch_dag_commit(tx, memory_id, commit_hash, user)
    if row is None:
        raise HTTPException(status_code=404, detail="Commit not found")
    info = _commit_info(row, user)
    await record_history_read(
        backend,
        user,
        memory_id=memory_id,
        version_num=info.version_num,
        commit_hash=info.commit_hash,
        branch=info.branch,
        via="rest.commit",
    )
    return info


@router.post("/{memory_id}/merge", response_model=MergeResult)
async def merge_branch(
    memory_id: str,
    request: MergeRequest,
    target_branch: str = Query("main"),
    user: UserContext = Depends(get_current_user),
):
    """Merge source_branch into target_branch."""
    from mnemos.api.persistence_helpers import require_write_allowed
    require_write_allowed()
    backend = backend_or_503()
    try:
        async with backend.transactional() as tx:
            result = await backend.memory_branches.merge_memory_branch(
                backend, tx, memory_id, request.source_branch, target_branch, request.strategy, user,
            )
        delivery_ids = result.pop("delivery_ids", [])
        if result["success"] and target_branch == "main":
            await _lc.bump_visibility_epoch("merge_branch", drop_stats_keys=("stats:global",))
            _schedule_outbox_deliveries(delivery_ids)
        if result["success"]:
            logger.info(
                "[DAG] Merged %s -> %s for %s (merge_hash=%s...)",
                request.source_branch, target_branch, memory_id, result["new_commit_hash"][:12],
            )
        return MergeResult(**result)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[DAG] Merge failed: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="internal server error")
