"""Transactional memory and branch reverts."""

import json
from collections.abc import Mapping

import asyncpg
from fastapi import HTTPException

from mnemos.core.config import audit_chain_enabled_flag
from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import leaves_vault, with_vault_designation
from mnemos.core.security import is_root
from mnemos.core.server_metadata import same_versioned_fields
from mnemos.core.visibility import handle_trigger_pgerror
from mnemos.persistence.base import AmbiguousVersionNumber
from mnemos.persistence.branch_log import _branch_advisory_lock_key
from mnemos.persistence.dag_reads import snapshot_scope
from mnemos.persistence.portability_rows import required_version_commit
from mnemos.persistence.version_snapshot import new_version_id
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.persistence.worker_lifecycle import _Ops, row_lock, transaction_dialect

_CONTENT_FIELDS = ("content", "category", "subcategory", "verbatim_content")
_PROVENANCE_FIELDS = ("source_model", "source_provider", "source_session", "source_agent")
_TENANCY_FIELDS = ("owner_id", "namespace", "permission_mode", "group_id")


def _metadata(source, target):
    value = source["metadata"]
    if value is None:
        value = "{}"
    if isinstance(value, Mapping):
        value = json.dumps(dict(value))
    value = with_vault_designation(value, target["namespace"], source, target)
    return value if isinstance(value, str) else json.dumps(value)


async def revert_memory(repo, tx, memories, branches, memory_id, version_num, branch, user):
    """Hold the live row and branch through snapshot selection and mutation."""
    ops = _Ops(tx, transaction_dialect(tx))
    lock = row_lock(ops)
    await memories.lock_memory_identities(tx, [memory_id])
    if ops.dialect == "postgres" and branch != "main":
        # Merge takes the same advisory lock before it locks the live row.
        await ops.execute("SELECT pg_advisory_xact_lock(?)", _branch_advisory_lock_key(memory_id, branch))
    missing = f"Memory {memory_id} not found"
    if not is_root(user) and user.namespace is None:
        raise HTTPException(status_code=404, detail=missing)
    visibility = VisibilityFilter.for_mutation(user, namespace=None if is_root(user) else user.namespace)
    live = await memories.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
    if live is None or live["id"] != memory_id:
        raise HTTPException(status_code=404, detail=missing)

    branch_match = identity_comparison("branch", "?", ops.dialect)
    scope, params = snapshot_scope(ops.dialect, user, exclude_vault_for_root=False)
    versions = await ops.fetchall(
        "SELECT mv.content, mv.category, mv.subcategory, mv.verbatim_content, mv.metadata, mv.namespace, "
        "mv.source_model, mv.source_provider, mv.source_session, mv.source_agent FROM memory_versions mv "
        f"WHERE mv.memory_id = ? AND mv.version_num = ? AND {branch_match} "
        f"AND mv.deleted_at IS NULL AND {scope}{lock}",
        memory_id, version_num, branch, *params,
    )
    if not versions:
        raise HTTPException(
            status_code=404, detail=f"Version {version_num} not found for memory {memory_id} on branch '{branch}'"
        )
    if len(versions) != 1:
        raise AmbiguousVersionNumber(memory_id, branch, version_num)
    source = versions[0]

    if branch == "main" and leaves_vault(source, live["namespace"]):
        raise HTTPException(
            status_code=409,
            detail=f"Version {version_num} of memory {memory_id} is vault data and requires a vault destination",
        )

    name_match = identity_comparison("name", "?", ops.dialect)
    head_id = await ops.scalar(
        "SELECT head_version_id FROM memory_branches "
        f"WHERE memory_id = ? AND {name_match} AND deleted_at IS NULL{lock}",
        memory_id, branch,
    )
    if head_id is None and branch != "main":
        raise HTTPException(status_code=404, detail=f"Branch '{branch}' not found")
    head = None if head_id is None else await ops.fetchone(
        "SELECT mv.content, mv.category, mv.subcategory, mv.verbatim_content, mv.metadata, "
        "mv.owner_id, mv.namespace, mv.permission_mode, mv.group_id FROM memory_versions mv "
        f"WHERE mv.memory_id = ? AND mv.id = ? AND mv.deleted_at IS NULL{lock}",
        memory_id, head_id,
    )

    if branch == "main":
        if head is None:
            raise HTTPException(status_code=409, detail=f"main branch HEAD missing for memory {memory_id}")
        if not same_versioned_fields(live, head):
            raise HTTPException(status_code=409, detail="Live memory row has drifted from main HEAD")
        if source["category"] is None:
            raise HTTPException(status_code=409, detail="The selected version has no category")
        return await _revert_main(tx, ops, memories, memory_id, live, source, head_id, visibility, user)

    if head is None:
        if not is_root(user):
            raise HTTPException(status_code=404, detail=f"Branch '{branch}' not found")
        raise HTTPException(status_code=409, detail=f"Branch '{branch}' has a head pointing outside this memory")
    if not is_root(user) and not await ops.scalar(
        "SELECT 1 FROM memory_versions mv "
        f"WHERE mv.memory_id = ? AND mv.id = ? AND mv.deleted_at IS NULL AND {scope}{lock}",
        memory_id, head_id, *params,
    ):
        raise HTTPException(status_code=404, detail=f"Branch '{branch}' not found")

    number = await repo.next_memory_version_number(tx, memory_id, branch)
    version_id = new_version_id()
    inserted = await repo.insert_memory_version(
        tx, version_id=version_id, memory_id=memory_id, version_num=number,
        metadata_json=_metadata(source, head), snapshot_at=None, snapshot_by=user.user_id,
        change_type="update", commit_hash=required_version_commit(memory_id, version_id),
        parent_version_id=str(head_id), branch=branch, merge_parents=None,
        **{key: source[key] for key in (*_CONTENT_FIELDS, *_PROVENANCE_FIELDS)},
        **{key: head[key] for key in _TENANCY_FIELDS},
    )
    if inserted != "INSERT 0 1":
        raise HTTPException(status_code=409, detail="Could not record the revert version")
    if head["group_id"] is None and live["group_id"] is not None:
        await repo.restore_memory_version_group(tx, version_id=version_id, group_id=None)
    await branches.upsert_memory_branch_head(tx, memory_id=memory_id, branch=branch, head_version_id=version_id)
    return live


async def _revert_main(tx, ops, memories, memory_id, live, source, previous_head, visibility, user):
    fields = {key: source[key] for key in _CONTENT_FIELDS}
    fields["metadata"] = _metadata(source, live)
    if ops.dialect == "postgres":
        await ops.execute(
            "SELECT set_config('mnemos.current_branch', 'main', true), "
            "set_config('mnemos.current_user_id', ?, true), "
            "set_config('mnemos.current_role', ?, true)",
            user.user_id, user.role,
        )
    if source["content"] != live["content"]:
        await memories.clear_memory_embedding(tx, memory_id)
    try:
        row = await memories.update_memory(tx, memory_id, visibility=visibility, fields=fields)
    except asyncpg.PostgresError as exc:
        handle_trigger_pgerror(exc)
    # Some repositories return only active rows after UPDATE. The original
    # authorization still applies to archived rows and root vault reverts.
    if row is None:
        row = await memories.get_memory(tx, memory_id, visibility=visibility, include_archived=True, for_update=True)
    if row is None:
        raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")
    if ops.dialect != "postgres":
        head = await ops.scalar(
            "SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = 'main' AND deleted_at IS NULL",
            memory_id,
        )
        if head is not None and head != previous_head:
            await ops.execute(
                "UPDATE memory_versions SET snapshot_by = ? WHERE id = ? AND memory_id = ? AND deleted_at IS NULL",
                user.user_id, head, memory_id,
            )
    if audit_chain_enabled_flag():
        from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

        await write_transaction_audit(
            tx, op="update", memory_id_str=memory_id, snapshot=await fetch_audit_snapshot(tx, memory_id),
            writer_id=user.user_id, actor=user.agent_id,
        )
    return row
