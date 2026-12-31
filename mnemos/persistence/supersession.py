"""Shared transaction logic for repository implementations of supersession."""

import hashlib
import json
from datetime import datetime, timezone
from uuid import uuid4

from mnemos.core.stored_metadata import normalize_stored_metadata
from mnemos.persistence.base import Transaction
from mnemos.persistence.branch_log import usable_branch_head
from mnemos.persistence.types import Row
from mnemos.persistence.visibility import VisibilityFilter, VisibilityScope
from mnemos.persistence.worker_lifecycle import transaction_dialect


class SupersessionNotFound(Exception):
    pass


class SupersessionForbidden(Exception):
    pass


class SupersessionConflict(Exception):
    pass


class SupersessionHistoryConflict(Exception):
    """The version recording the change could not be stored; nothing was changed."""


class SupersessionMixin:
    """Repository operations shared by the SQL engines."""

    async def supersede_memory(
        self,
        tx: Transaction,
        old_id: str,
        new_id: str,
        reason: str | None,
        actor: str,
        *,
        visibility: VisibilityFilter,
    ) -> tuple[Row, bool]:
        return await _change_supersession(self, tx, old_id, new_id, reason, actor, visibility)

    async def clear_supersession(
        self,
        tx: Transaction,
        old_id: str,
        actor: str,
        *,
        visibility: VisibilityFilter,
    ) -> tuple[Row, bool]:
        return await _change_supersession(self, tx, old_id, None, None, actor, visibility)


async def _change_supersession(repository, tx, old_id, new_id, reason, actor, visibility):
    unrestricted = VisibilityFilter(VisibilityScope.ROOT_BYPASS, None, (), None)
    rows = {}
    for memory_id in sorted({old_id} if new_id is None else {old_id, new_id}):
        row = await repository.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
        if row is None:
            row = await repository.get_memory(
                tx, memory_id, visibility=unrestricted, include_archived=True, for_update=True
            )
            if row is None:
                raise SupersessionNotFound(memory_id)
            raise SupersessionForbidden()
        rows[memory_id] = row

    old = rows[old_id]
    if new_id is not None and old["namespace"] != rows[new_id]["namespace"]:
        raise SupersessionForbidden()
    if old_id == new_id:
        raise SupersessionConflict()
    if old.get("consolidated_into") == new_id:
        return old, False

    # Lock each hop to keep a concurrent replacement from changing the
    # chain between validation and commit.
    visited = {old_id}
    next_id = new_id
    while next_id is not None:
        if next_id in visited:
            raise SupersessionConflict()
        visited.add(next_id)
        row = rows.get(next_id)
        if row is None:
            row = await repository.get_memory(
                tx, next_id, visibility=unrestricted, include_archived=True, for_update=True, include_deleted=True
            )
        next_id = row.get("consolidated_into") if row is not None else None

    metadata = dict(normalize_stored_metadata(old.get("metadata")) or {})
    timestamp = None
    if new_id is None:
        metadata.pop("supersession", None)
    else:
        timestamp = datetime.now(timezone.utc)
        metadata["supersession"] = {"by": new_id, "at": timestamp.isoformat(), "reason": reason, "actor": actor}
    # Supersession writes its own attributed commit. Keep the locked original
    # first, just as for a first edit through the automatic snapshot writer.
    await repository._write_baseline_snapshot(tx, memory_id=old_id, before=old)
    row = await repository.update_memory(
        tx,
        old_id,
        visibility=visibility,
        fields={
            "consolidated_into": new_id,
            "consolidated_at": timestamp,
            "metadata": json.dumps(metadata),
        },
    )
    if row is None:
        raise SupersessionForbidden()
    message = f"superseded by {new_id}" if new_id is not None else "supersession withdrawn"
    await _commit_version(repository, tx, old_id, row, metadata, actor, message)
    return row, True


async def _commit_version(repository, tx, memory_id, row, metadata, actor, message):
    versions = repository._supersession_versions
    branches = repository._supersession_branches
    parent_id = await usable_branch_head(tx, memory_id, "main", locking=transaction_dialect(tx) == "mysql")
    version_id = str(uuid4())
    commit_hash = hashlib.sha256(f"{version_id}:{parent_id}:{message}".encode()).hexdigest()
    status = await versions.insert_memory_version(
        tx,
        version_id=version_id,
        memory_id=memory_id,
        version_num=await versions.next_memory_version_number(tx, memory_id, "main"),
        content=row["content"],
        category=row.get("category"),
        subcategory=row.get("subcategory"),
        metadata_json=json.dumps({**metadata, "commit_message": message}),
        verbatim_content=row.get("verbatim_content"),
        owner_id=row["owner_id"],
        namespace=row.get("namespace"),
        permission_mode=row.get("permission_mode"),
        source_model=row.get("source_model"),
        source_provider=row.get("source_provider"),
        source_session=row.get("source_session"),
        source_agent=row.get("source_agent"),
        snapshot_at=None,
        snapshot_by=actor,
        change_type="update",
        commit_hash=commit_hash,
        parent_version_id=parent_id,
        branch="main",
        merge_parents=[],
    )
    if status != "INSERT 0 1":
        # A head may only name a stored version.
        raise SupersessionHistoryConflict(memory_id)
    await branches.upsert_memory_branch_head(tx, memory_id=memory_id, branch="main", head_version_id=version_id)
