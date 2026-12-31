"""Transactional branch writes shared by the SQL repositories."""

import hashlib
import json
import time
from datetime import datetime, timedelta, timezone

from fastapi import HTTPException

from mnemos.audit.route_helper import write_row_audit
from mnemos.core.eligibility import ordinary_history_sql
from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import leaves_vault, redact_transfer_field, with_vault_designation
from mnemos.core.security import is_root
from mnemos.core.server_metadata import same_versioned_fields
from mnemos.persistence.dag_reads import snapshot_scope
from mnemos.persistence.nats_events import track_federation_memory_changes
from mnemos.persistence.version_snapshot import _metadata_canonical, branch_row_id, new_version_id
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.persistence.worker_lifecycle import _Ops, row_lock, transaction_dialect

_CONTENT = ("content", "category", "subcategory", "metadata", "verbatim_content")
_PROVENANCE = ("source_model", "source_provider", "source_session", "source_agent")
_TENANCY = ("owner_id", "namespace", "permission_mode", "group_id")


async def _live(ops, memory_id, user, columns, *, lock, ordinary):
    where = "id = ? AND deleted_at IS NULL"
    params = [memory_id]
    if not is_root(user):
        if user.namespace is None:
            return None
        owner = identity_comparison("owner_id", "?", ops.dialect)
        namespace = identity_comparison("namespace", "?", ops.dialect)
        where += f" AND {owner} AND {namespace}"
        params.extend((user.user_id, user.namespace))
        if ordinary:
            where += " AND " + ordinary_history_sql(ops.dialect)
    return await ops.fetchone(f"SELECT {columns} FROM memories WHERE {where}{lock}", *params)


async def _head_id(ops, memory_id, name):
    branch = identity_comparison("name", "?", ops.dialect)
    return await ops.scalar(
        "SELECT head_version_id FROM memory_branches "
        f"WHERE memory_id = ? AND {branch} AND deleted_at IS NULL{row_lock(ops)}",
        memory_id, name,
    )


async def _snapshot(ops, memory_id, key, value, user, columns):
    if value is None:
        return None
    scope, params = snapshot_scope(ops.dialect, user, exclude_vault_for_root=False)
    return await ops.fetchone(
        f"SELECT {columns} FROM memory_versions mv WHERE mv.memory_id = ? "
        f"AND {key} AND mv.deleted_at IS NULL AND {scope}{row_lock(ops)}",
        memory_id, value, *params,
    )


async def create_rest_branch(tx, memory_id, name, from_commit, user):
    ops = _Ops(tx, transaction_dialect(tx))
    # SQLite starts write transactions with BEGIN IMMEDIATE. On the other
    # engines the locked memory serializes creators and holds the write scope.
    if not await _live(ops, memory_id, user, "id", lock=row_lock(ops), ordinary=True):
        raise HTTPException(status_code=404, detail="Memory not found")
    if from_commit:
        key = identity_comparison("mv.commit_hash", "?", ops.dialect)
        start = await _snapshot(ops, memory_id, key, from_commit, user, "mv.id, mv.commit_hash")
        if start is None:
            raise HTTPException(status_code=404, detail="Commit hash not found")
    else:
        head = await _head_id(ops, memory_id, "main")
        start = await _snapshot(ops, memory_id, "mv.id = ?", head, user, "mv.id, mv.commit_hash")
        if start is None:
            raise HTTPException(status_code=404, detail="main branch HEAD not found")

    match = identity_comparison("name", "?", ops.dialect)
    lookup = f"FROM memory_branches WHERE memory_id = ? AND {match}"
    conflict = f"Branch '{name}' already exists"
    if await ops.scalar("SELECT 1 " + lookup, memory_id, name):
        raise HTTPException(status_code=409, detail=conflict)
    row = (memory_id, name, start["id"], user.user_id)
    try:
        if ops.dialect in {"oracle", "db2"}:
            await ops.execute(
                "INSERT INTO memory_branches (id, memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?, ?)",
                branch_row_id(memory_id, name), *row,
            )
        else:
            await ops.execute(
                "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?)",
                *row,
            )
    except Exception as exc:
        # A collation-equal name can pass the lookup and still hit the unique key.
        if type(exc).__name__ != "IntegrityError" and "SQL0803N" not in str(exc):
            raise
        raise HTTPException(status_code=409, detail=conflict) from exc
    created_at = await ops.scalar("SELECT created_at " + lookup, memory_id, name)
    return dict(name=name, head_commit_hash=start["commit_hash"], created_at=created_at, created_by=user.user_id)


async def merge_memory_branch(backend, tx, memory_id, source_branch, target_branch, strategy, user):
    ops = _Ops(tx, transaction_dialect(tx))
    if not await _live(ops, memory_id, user, "id", lock="", ordinary=False):
        raise HTTPException(status_code=404, detail="Memory not found")
    if strategy == "manual":
        return dict(success=False, message="Manual merge strategy not yet implemented")
    # Match the identity-lock order used by reverts, imports and deletions.
    memories = backend.memories
    await memories.lock_memory_identities(tx, [memory_id])
    live = await _live(
        ops, memory_id, user, ", ".join((*_CONTENT, *_TENANCY, "updated")), lock=row_lock(ops), ordinary=True,
    )
    if live is None:
        raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")

    source_columns = ", ".join(f"mv.{column}" for column in (*_CONTENT, *_PROVENANCE, "namespace"))
    source_id = await _head_id(ops, memory_id, source_branch)
    source = await _snapshot(ops, memory_id, "mv.id = ?", source_id, user, source_columns)
    if source is None:
        raise HTTPException(status_code=404, detail=f"Source branch '{source_branch}' not found")
    target_columns = ", ".join(f"mv.{column}" for column in (*_CONTENT, *_TENANCY, "commit_hash"))
    target_id = await _head_id(ops, memory_id, target_branch)
    target = await _snapshot(ops, memory_id, "mv.id = ?", target_id, user, target_columns)
    if target is None:
        raise HTTPException(status_code=404, detail=f"Target branch '{target_branch}' not found")

    if (
        all(source[field] == target[field] for field in _CONTENT if field != "metadata")
        and _metadata_canonical(source["metadata"]) == _metadata_canonical(target["metadata"])
    ):
        return dict(success=False, new_commit_hash=target["commit_hash"], message=(
            f"Source branch '{source_branch}' has no versioned changes vs '{target_branch}'; no merge commit created"
        ))

    main = target_branch == "main"
    if main:
        if leaves_vault(source, live["namespace"]):
            raise HTTPException(status_code=409, detail=(
                f"Source branch '{source_branch}' holds vault data; "
                "it cannot be merged into a memory outside the vault namespace"
            ))
        if not same_versioned_fields(live, target):
            raise HTTPException(status_code=409, detail=(
                "Live memory row has drifted from main HEAD; manual reconciliation required before merge into main"
            ))

    versions = backend.memory_versions
    number = await versions.next_memory_version_number(tx, memory_id, target_branch)
    commit_hash = hashlib.sha256(
        f"{memory_id}|{number}|{source['content']}|"
        f"merge-{source_branch}->{target_branch}-{int(time.time() * 1_000_000)}".encode()
    ).hexdigest()
    version_id = new_version_id()
    metadata = with_vault_designation(source["metadata"], target["namespace"], source, target)
    metadata_json = metadata if isinstance(metadata, str) else json.dumps(metadata or {})
    fields = {field: source[field] for field in (*_CONTENT, *_PROVENANCE) if field != "metadata"}
    tenancy = {field: target[field] for field in _TENANCY}
    tenancy["group_id"] = live["group_id"] if main else target["group_id"]
    inserted = await versions.insert_memory_version(
        tx, version_id=version_id, memory_id=memory_id, version_num=number, metadata_json=metadata_json,
        snapshot_at=None, snapshot_by=user.user_id, change_type="update", commit_hash=commit_hash,
        parent_version_id=str(target_id), branch=target_branch, merge_parents=None, **fields, **tenancy,
    )
    if inserted != "INSERT 0 1":
        raise HTTPException(status_code=409, detail="Could not record the merge version")
    if not main and target["group_id"] is None and live["group_id"] is not None:
        await versions.restore_memory_version_group(tx, version_id=version_id, group_id=None)
    await backend.memory_branches.upsert_memory_branch_head(
        tx, memory_id=memory_id, branch=target_branch, head_version_id=version_id,
    )

    delivery_ids = []
    if main:
        await memories.set_suppress_version_snapshot(tx)
        await track_federation_memory_changes(tx, [memory_id])
        if live["content"] != fields["content"]:
            await memories.clear_memory_embedding(tx, memory_id)
        # The owner, namespace and vault checks above hold the live row locked.
        # Use the normal write path to maintain content hashes and the journal.
        visibility = VisibilityFilter.for_mutation(user, namespace=None if is_root(user) else user.namespace)
        updated = await _next_update_timestamp(ops, live["updated"])
        await memories.update_memory(
            tx, memory_id, visibility=visibility, fields={**fields, "metadata": metadata_json, "updated": updated},
        )
        delivery_ids = await record_main_merge(
            backend, tx, memory_id, live, source, source_branch, target_branch, user,
        )
    return merge_result(source_branch, target_branch, commit_hash, delivery_ids)


async def _next_update_timestamp(ops, previous):
    """Advance the row's update time even if the database clock has not moved."""
    if ops.dialect == "sqlite":
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        if previous is not None:
            earlier = datetime.fromisoformat(previous)
            if earlier.tzinfo is not None:
                earlier = earlier.astimezone(timezone.utc).replace(tzinfo=None)
            now = max(now, earlier + timedelta(microseconds=1))
        return now.isoformat(sep=" ", timespec="microseconds")

    clock = {
        "mysql": "SELECT NOW(6)",
        "oracle": "SELECT SYSTIMESTAMP FROM DUAL",
        "db2": "VALUES CURRENT TIMESTAMP",
    }
    now = await ops.scalar(clock[ops.dialect])
    if isinstance(now, str):
        now = datetime.fromisoformat(now)
    if previous is None:
        return now
    if isinstance(previous, str):
        previous = datetime.fromisoformat(previous)
    if now.tzinfo is None and previous.tzinfo is not None:
        now = now.replace(tzinfo=previous.tzinfo)
    elif now.tzinfo is not None and previous.tzinfo is None:
        previous = previous.replace(tzinfo=now.tzinfo)
    return max(now, previous + timedelta(microseconds=1))


async def record_main_merge(backend, tx, memory_id, live, source, source_branch, target_branch, user):
    await write_row_audit(
        backend, tx, op="update", memory_id_str=memory_id, writer_id=user.user_id,
        actor=getattr(user, "agent_id", None),
    )
    if not getattr(backend, "supports_webhooks", False):
        return []
    owner_id, namespace = live["owner_id"], live["namespace"]
    intents = await backend.webhooks.dispatch_event(
        tx, "memory.updated", {
            "memory_id": memory_id,
            "category": source["category"],
            "subcategory": source["subcategory"],
            "content": redact_transfer_field(source, "content"),
            "owner_id": owner_id,
            "namespace": namespace,
            "merge_source": source_branch,
            "merge_target": target_branch,
        },
        owner_id=owner_id, namespace=namespace,
    )
    return [intent.delivery_id for intent in intents]


def merge_result(source_branch, target_branch, commit_hash, delivery_ids):
    return dict(
        success=True, new_commit_hash=commit_hash,
        message=f"Merged {source_branch} into {target_branch}", delivery_ids=delivery_ids,
    )
