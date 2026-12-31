"""PostgreSQL branch writes and their transaction locks."""

from fastapi import HTTPException

from mnemos.core.auth_context import UserContext
from mnemos.core.eligibility import ordinary_history_sql
from mnemos.core.secret_detection import leaves_vault, with_vault_designation
from mnemos.core.server_metadata import same_versioned_fields
from mnemos.persistence.branch_log import _branch_advisory_lock_key
from mnemos.persistence.nats_events import track_federation_memory_changes


async def _assert_memory_writable(conn, memory_id: str, user: UserContext) -> None:
    """Ensure the caller can modify this memory. Raises 404 otherwise.

    Root can access any memory; non-root writers are scoped to exact
    owner_id AND namespace. We return 404 to avoid leaking existence.
    """
    row = await conn.fetchrow(
        "SELECT owner_id, namespace FROM memories WHERE id = $1 AND deleted_at IS NULL",
        memory_id,
    )
    if not row:
        raise HTTPException(status_code=404, detail="Memory not found")
    if user.role != "root" and (row["owner_id"] != user.user_id or row["namespace"] != user.namespace):
        raise HTTPException(status_code=404, detail="Memory not found")


async def create_rest_branch(tx, memory_id, name, from_commit, user):
    conn = tx.conn
    await _assert_memory_writable(conn, memory_id, user)
    # The preflight check above is not authoritative for the
    # write: lock and re-check the live memory row in the same
    # transaction that resolves the start commit and inserts the
    # branch. This closes the HTTP/MCP TOCTOU asymmetry where a
    # memory owner or namespace can change between auth and write.
    if user.role == "root":
        live = await conn.fetchrow(
            "SELECT 1 FROM memories WHERE id = $1 AND deleted_at IS NULL FOR SHARE",
            memory_id,
        )
    else:
        live = await conn.fetchrow(
            "SELECT 1 FROM memories WHERE id = $1 "
            "AND owner_id = $2 AND namespace = $3 "
            f"AND {ordinary_history_sql('postgres')} AND deleted_at IS NULL FOR SHARE",
            memory_id,
            user.user_id,
            user.namespace,
        )
    if not live:
        raise HTTPException(status_code=404, detail="Memory not found")

    # Resolve starting point (HEAD or specific commit) only after
    # the locked ownership/namespace re-check succeeds.
    if from_commit:
        if user.role == "root":
            start_version = await conn.fetchrow(
                "SELECT id, commit_hash FROM memory_versions "
                "WHERE memory_id = $1 AND commit_hash = $2 "
                "AND deleted_at IS NULL",
                memory_id,
                from_commit,
            )
        else:
            from mnemos.core.visibility import version_visibility_predicate

            vis_clause, vis_params = version_visibility_predicate(
                user.user_id,
                user.group_ids,
                start_param_idx=3,
            )
            ns_ph = f"${len(vis_params) + 3}"
            start_version = await conn.fetchrow(
                "SELECT id, commit_hash FROM memory_versions "
                "WHERE memory_id = $1 AND commit_hash = $2 "
                f"AND deleted_at IS NULL AND {vis_clause} AND namespace = {ns_ph}",
                memory_id,
                from_commit,
                *vis_params,
                user.namespace,
            )
        if not start_version:
            raise HTTPException(status_code=404, detail="Commit hash not found")
    else:
        # Default: use current main branch HEAD
        if user.role == "root":
            start_version = await conn.fetchrow(
                """
                SELECT mv.id, mv.commit_hash
                FROM memory_versions mv
                INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
                WHERE mv.memory_id = $1 AND mb.name = 'main'
                  AND mv.deleted_at IS NULL
                  AND mb.deleted_at IS NULL
                """,
                memory_id,
            )
        else:
            from mnemos.core.visibility import version_visibility_predicate

            vis_clause, vis_params = version_visibility_predicate(
                user.user_id,
                user.group_ids,
                start_param_idx=2,
                table_alias="mv",
            )
            ns_ph = f"${len(vis_params) + 2}"
            start_version = await conn.fetchrow(
                f"""
                SELECT mv.id, mv.commit_hash
                FROM memory_versions mv
                INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
                WHERE mv.memory_id = $1 AND mb.name = 'main'
                  AND mv.deleted_at IS NULL
                  AND mb.deleted_at IS NULL
                  AND {vis_clause} AND mv.namespace = {ns_ph}
                """,
                memory_id,
                *vis_params,
                user.namespace,
            )
        if not start_version:
            raise HTTPException(status_code=404, detail="main branch HEAD not found")

    # Race-safe insert: a concurrent creator for the same branch
    # yields no RETURNING row and is reported as a duplicate.
    inserted = await conn.fetchrow(
        """
        INSERT INTO memory_branches (memory_id, name, head_version_id, created_by)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (memory_id, name) DO NOTHING
        RETURNING created_at
        """,
        memory_id,
        name,
        start_version["id"],
        user.user_id,
    )
    if inserted is None:
        raise HTTPException(
            status_code=409,
            detail=f"Branch '{name}' already exists",
        )

    return dict(name=name, head_commit_hash=start_version["commit_hash"],
                created_at=inserted["created_at"], created_by=user.user_id)


async def merge_branch(backend, tx, memory_id, source_branch, target_branch, strategy, user):
    from mnemos.persistence.dag_writes import merge_result, record_main_merge

    lock_key = _branch_advisory_lock_key(memory_id, target_branch)
    delivery_ids = []
    conn = tx.conn
    await _assert_memory_writable(conn, memory_id, user)
    await conn.execute("SELECT pg_advisory_xact_lock($1)", lock_key)

    if strategy == "manual":
        return dict(success=False, message="Manual merge strategy not yet implemented")

    if user.role == "root":
        live = await conn.fetchrow(
            "SELECT id, owner_id, namespace, permission_mode, content, category, "
            "subcategory, metadata, verbatim_content, group_id FROM memories "
            "WHERE id = $1 AND deleted_at IS NULL FOR UPDATE",
            memory_id,
        )
    else:
        live = await conn.fetchrow(
            "SELECT id, owner_id, namespace, permission_mode, content, category, "
            "subcategory, metadata, verbatim_content, group_id FROM memories "
            "WHERE id = $1 AND owner_id = $2 AND namespace = $3 "
            f"AND {ordinary_history_sql('postgres')} AND deleted_at IS NULL FOR UPDATE",
            memory_id,
            user.user_id,
            user.namespace,
        )
    if live is None:
        raise HTTPException(status_code=404, detail=f"Memory {memory_id} not found")

    if user.role == "root":
        source_head = await conn.fetchrow(
            """
            SELECT mv.id, mv.commit_hash, mv.content, mv.version_num,
                   mv.category, mv.subcategory, mv.metadata, mv.verbatim_content, mv.namespace,
                   mv.source_model, mv.source_provider, mv.source_session, mv.source_agent
            FROM memory_versions mv
            INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
            WHERE mv.memory_id = $1 AND mb.name = $2
              AND mv.deleted_at IS NULL
              AND mb.deleted_at IS NULL
            """,
            memory_id,
            source_branch,
        )
    else:
        from mnemos.core.visibility import version_visibility_predicate

        vis_clause, vis_params = version_visibility_predicate(
            user.user_id,
            user.group_ids,
            start_param_idx=3,
            table_alias="mv",
        )
        ns_ph = f"${len(vis_params) + 3}"
        source_head = await conn.fetchrow(
            f"""
            SELECT mv.id, mv.commit_hash, mv.content, mv.version_num,
                   mv.category, mv.subcategory, mv.metadata, mv.verbatim_content, mv.namespace,
                   mv.source_model, mv.source_provider, mv.source_session, mv.source_agent
            FROM memory_versions mv
            INNER JOIN memory_branches mb ON mb.memory_id = mv.memory_id AND mb.head_version_id = mv.id
            WHERE mv.memory_id = $1 AND mb.name = $2
              AND mv.deleted_at IS NULL
              AND mb.deleted_at IS NULL
              AND {vis_clause} AND mv.namespace = {ns_ph}
            """,
            memory_id,
            source_branch,
            *vis_params,
            user.namespace,
        )
    if not source_head:
        raise HTTPException(status_code=404, detail=f"Source branch '{source_branch}' not found")

    target_branch_row = await conn.fetchrow(
        "SELECT head_version_id FROM memory_branches "
        "WHERE memory_id = $1 AND name = $2 AND deleted_at IS NULL FOR UPDATE",
        memory_id,
        target_branch,
    )
    if target_branch_row is None or target_branch_row["head_version_id"] is None:
        raise HTTPException(status_code=404, detail=f"Target branch '{target_branch}' not found")
    target_head_id = target_branch_row["head_version_id"]

    from mnemos.core.visibility import _assert_target_head_visible

    await _assert_target_head_visible(
        conn,
        target_head_id,
        user,
        f"Target branch '{target_branch}' not found",
    )
    target_head = await conn.fetchrow(
        """
        SELECT id, version_num, commit_hash, content, category, subcategory,
               metadata, verbatim_content, owner_id, namespace, permission_mode, group_id
        FROM memory_versions
        WHERE id = $1 AND memory_id = $2
          AND deleted_at IS NULL
        """,
        target_head_id,
        memory_id,
    )
    if not target_head:
        raise HTTPException(status_code=404, detail=f"Target branch '{target_branch}' not found")

    if (
        source_head["content"] == target_head["content"]
        and source_head["category"] == target_head["category"]
        and source_head["subcategory"] == target_head["subcategory"]
        and source_head["metadata"] == target_head["metadata"]
        and source_head["verbatim_content"] == target_head["verbatim_content"]
    ):
        return dict(
            success=False,
            new_commit_hash=target_head["commit_hash"],
            message=(
                f"Source branch '{source_branch}' has no versioned changes vs "
                f"'{target_branch}'; no merge commit created"
            ),
        )

    merge_namespace = live["namespace"]
    live_tracks_target = target_branch == "main"
    # A version of main records the live memory's group, which the
    # insert trigger fills in. Any other branch keeps its head's.
    branch_group = None if live_tracks_target else target_head["group_id"]

    if live_tracks_target and leaves_vault(source_head, merge_namespace):
        raise HTTPException(
            status_code=409,
            detail=(
                f"Source branch '{source_branch}' holds vault data; "
                "it cannot be merged into a memory outside the vault namespace"
            ),
        )

    import hashlib as _hashlib_local
    import time as _time_local

    # A deleted version keeps its number, so the head's may not be the last.
    next_version = await backend.memory_versions.next_memory_version_number(tx, memory_id, target_branch)
    merge_hash = _hashlib_local.sha256(
        f"{memory_id}|{next_version}|{source_head['content']}|"
        f"merge-{source_branch}->{target_branch}-{int(_time_local.time() * 1_000_000)}".encode()
    ).hexdigest()

    meta_val = with_vault_designation(
        source_head["metadata"], target_head["namespace"], source_head, target_head
    )
    if isinstance(meta_val, str):
        meta_str = meta_val
    elif meta_val is not None:
        import json as _json

        meta_str = _json.dumps(dict(meta_val))
    else:
        meta_str = "{}"

    new_version_id = await conn.fetchval(
        """
        INSERT INTO memory_versions (
            memory_id, version_num, content, category, subcategory,
            metadata, verbatim_content, owner_id, namespace, permission_mode,
            source_model, source_provider, source_session, source_agent,
            branch, commit_hash, parent_version_id, snapshot_by, change_type, group_id
        ) VALUES (
            $1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10,
            $11, $12, $13, $14, $15, $16, $17, $18, 'update', $19
        )
        RETURNING id
        """,
        memory_id,
        next_version,
        source_head["content"],
        source_head["category"],
        source_head["subcategory"],
        meta_str,
        source_head["verbatim_content"],
        target_head["owner_id"],
        target_head["namespace"],
        target_head["permission_mode"],
        source_head["source_model"],
        source_head["source_provider"],
        source_head["source_session"],
        source_head["source_agent"],
        target_branch,
        merge_hash,
        target_head["id"],
        user.user_id,
        branch_group,
    )
    if not live_tracks_target and branch_group is None and live["group_id"] is not None:
        # The insert trigger filled the missing group from the live memory.
        await backend.memory_versions.restore_memory_version_group(
            tx, version_id=str(new_version_id), group_id=None
        )
    await conn.execute(
        "UPDATE memory_branches SET head_version_id = $1 "
        "WHERE memory_id = $2 AND name = $3 AND deleted_at IS NULL",
        new_version_id,
        memory_id,
        target_branch,
    )

    if live_tracks_target:
        if not same_versioned_fields(live, target_head):
            raise HTTPException(
                status_code=409,
                detail=(
                    "Live memory row has drifted from main HEAD; "
                    "manual reconciliation required before merge into main"
                ),
            )
        await conn.execute("SELECT set_config('mnemos.suppress_version_snapshot', '1', true)")
        await track_federation_memory_changes(tx, [memory_id])
        await conn.execute(
            """
            UPDATE memories SET
                content = $1, category = $2, subcategory = $3,
                metadata = $4::jsonb, verbatim_content = $5,
                source_model = $6, source_provider = $7,
                source_session = $8, source_agent = $9,
                updated = GREATEST(clock_timestamp(), updated + INTERVAL '1 microsecond'),
                embedding = CASE WHEN content IS DISTINCT FROM $1 THEN NULL ELSE embedding END
            WHERE id = $10 AND deleted_at IS NULL
            """,
            source_head["content"],
            source_head["category"],
            source_head["subcategory"],
            meta_str,
            source_head["verbatim_content"],
            source_head["source_model"],
            source_head["source_provider"],
            source_head["source_session"],
            source_head["source_agent"],
            memory_id,
        )
        delivery_ids = await record_main_merge(
            backend, tx, memory_id, live, source_head, source_branch, target_branch, user,
        )
    return merge_result(source_branch, target_branch, merge_hash, delivery_ids)
