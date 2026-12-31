"""The commits of a branch: its head and that head's ancestors, on every engine."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from mnemos.core.identity_sql import identity_comparison
from mnemos.persistence.base import AmbiguousVersionNumber
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

#: What a branch log reports about a commit. The content is not part of it.
LOG_COLUMNS = (
    "id, commit_hash, version_num, branch, category, change_type, "
    "snapshot_at, snapshot_by, owner_id, namespace, permission_mode"
)


async def branch_commit_ids(tx: Any, memory_id: str, branch: str) -> list[str]:
    """Version ids from the head of ``branch`` back to the first commit.

    Every undeleted commit of the memory is followed, whoever may read it: the
    caller filters afterwards, so one it may not read does not hide the ones
    behind it. A parent in another memory ends the walk, and so does a commit
    already visited.
    """
    ops = _Ops(tx, transaction_dialect(tx))
    branch_name = identity_comparison("name", "?", ops.dialect)
    head = await ops.scalar(
        f"SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND {branch_name} AND deleted_at IS NULL",
        memory_id,
        branch,
    )
    if head is None:
        return []
    rows = await ops.fetchall(
        "SELECT id, parent_version_id FROM memory_versions WHERE memory_id = ? AND deleted_at IS NULL",
        memory_id,
    )
    parents = {str(row["id"]): row["parent_version_id"] for row in rows}
    walked: dict[str, None] = {}
    current: str | None = str(head)
    while current is not None and current in parents and current not in walked:
        walked[current] = None
        parent = parents[current]
        current = None if parent is None else str(parent)
    return list(walked)


#: One statement, bound ``(branch, memory_id, branch)``: the stored head sorts
#: first when it is usable.
USABLE_HEAD_SQL = (
    "SELECT v.id FROM memory_versions v LEFT JOIN memory_branches b "
    "ON b.memory_id = v.memory_id AND b.head_version_id = v.id AND b.name = ? AND b.deleted_at IS NULL "
    "WHERE v.memory_id = ? AND v.deleted_at IS NULL "
    "AND (b.head_version_id IS NOT NULL OR (v.branch = ? AND v.version_num IS NOT NULL)) "
    "ORDER BY CASE WHEN b.head_version_id IS NOT NULL THEN 0 ELSE 1 END, "
    "CASE WHEN v.version_num IS NULL THEN 1 ELSE 0 END, v.version_num DESC"
)


def checked_branch_heads(rows: Iterable[Any]) -> list[dict[str, Any]]:
    """Accept only a unique highest eligible number on each reconstructed branch."""
    heads = []
    for row in rows:
        if row["holders"] > 1:
            raise AmbiguousVersionNumber(row["memory_id"], row["branch"], row["version_num"])
        heads.append({key: row[key] for key in ("memory_id", "branch", "head_version_id")})
    return heads


async def usable_branch_head(
    tx: Any, memory_id: str, branch: str, *, ops: Any = None, locking: bool = False
) -> str | None:
    """The commit a new commit of ``branch`` is made on.

    The stored head, when it names an undeleted version of this memory. Without
    such a head, the highest numbered undeleted version of the branch. A highest
    number is not the head of a branch that was restored or moved back, and a
    deleted version would cut the history off behind the new commit.

    ``locking`` (MySQL and MariaDB only) makes this a locking read, which sees
    commits made after the transaction's first read and holds the rows read.
    """
    if ops is None:
        ops = _Ops(tx, transaction_dialect(tx))
    statement = USABLE_HEAD_SQL + " LIMIT 1 FOR UPDATE" if locking else USABLE_HEAD_SQL
    head = await ops.fetchone(statement, branch, memory_id, branch)
    if head is not None and getattr(ops, "dialect", None) in {"oracle", "db2"}:
        # Without the unique index, an inferred head can have a twin under
        # the same number; a stored head names one commit exactly.
        twin = await ops.fetchone(
            "SELECT v.version_num FROM memory_versions v JOIN memory_versions w "
            "ON w.memory_id = v.memory_id AND w.branch = v.branch AND w.version_num = v.version_num AND w.id <> v.id "
            "AND w.deleted_at IS NULL WHERE v.id = ? AND v.memory_id = ? AND NOT EXISTS "
            "(SELECT 1 FROM memory_branches b WHERE b.memory_id = v.memory_id AND b.head_version_id = v.id "
            "AND b.name = ? AND b.deleted_at IS NULL)",
            str(head["id"]),
            memory_id,
            branch,
        )
        if twin is not None:
            raise AmbiguousVersionNumber(memory_id, branch, twin["version_num"])
    return None if head is None else str(head["id"])


def commits_in_walk_order(commit_ids: Iterable[str], rows: Iterable[Any], limit: int) -> list[Any]:
    """The readable ``rows`` of a memory that are on the walk, newest first."""
    by_id = {str(row["id"]): row for row in rows}
    return [by_id[commit_id] for commit_id in commit_ids if commit_id in by_id][:limit]


def _branch_advisory_lock_key(memory_id: str, branch: str, _hashlib_mod=None) -> int:
    """Stable signed-int64 advisory lock key for a (memory_id, branch).

    All DAG writers — merge_branch + revert_memory feature-branch path —
    must take pg_advisory_xact_lock on the same key for the same
    (memory, branch) pair so they serialize against each other and
    a revert can't orphan a concurrent merge (or vice versa). The
    "dag-branch" prefix is generic across mutation kinds; the
    function lives here in dag.py and is imported by
    api/handlers/versions.py.
    """
    if _hashlib_mod is None:
        import hashlib as _hashlib_mod
    digest = _hashlib_mod.sha256(f"dag-branch:{memory_id}:{branch}".encode("utf-8")).digest()[:8]
    key = int.from_bytes(digest, "big", signed=False)
    if key >= 2**63:
        key -= 2**64
    return key
