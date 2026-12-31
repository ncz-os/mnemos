"""Visibility and topology for REST memory history reads."""

from mnemos.core.eligibility import unmarked_vault_sql
from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.core.security import is_root
from mnemos.core.visibility import ACL_READ_BIT, acl_principals
from mnemos.persistence.branch_log import branch_commit_ids, commits_in_walk_order
from mnemos.persistence.version_snapshot import resolved_version_scope
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

_COMMIT_COLUMNS = (
    "mv.id, mv.parent_version_id, mv.commit_hash, mv.version_num, mv.branch, "
    "mv.content, mv.category, mv.subcategory, mv.metadata, mv.verbatim_content, "
    "mv.snapshot_at, mv.snapshot_by, mv.change_type"
)
_MAX_PRINCIPALS_PER_QUERY = 1024


def _membership(column, values, dialect):
    if dialect == "postgres":
        return f"{column} = ANY(?::text[])", [list(values)]
    left, right = identity_comparison(column, "?", dialect).split(" = ", 1)
    clauses = [
        f"{left} IN ({', '.join([right] * len(values[start : start + 1000]))})"
        for start in range(0, len(values), 1000)
    ]
    return "(" + " OR ".join(clauses) + ")", list(values)


def snapshot_scope(dialect, user, *, exclude_vault_for_root=True):
    """Scope the snapshot identified by the fixed alias mv."""
    if is_root(user) and not exclude_vault_for_root:
        return "1 = 1", []
    match = identity_comparison
    outside = match("mv.namespace", "?", dialect, operator="<>")
    clauses = [f"(mv.namespace IS NULL OR {outside})", unmarked_vault_sql("mv.metadata", dialect=dialect)]
    params = [VAULT_NAMESPACE]
    if is_root(user):
        return " AND ".join(clauses), params
    if user.namespace is None:
        return "1 = 0", []
    clauses.extend([resolved_version_scope("mv."), match("mv.namespace", "?", dialect)])
    params.append(user.namespace)
    mode = "COALESCE(mv.permission_mode, 0)"
    world = f"({mode} % 10)" if dialect in {"postgres", "sqlite"} else f"MOD({mode}, 10)"
    readable = [match("mv.owner_id", "?", dialect), f"{world} >= 4"]
    params.append(user.user_id)
    groups = tuple(user.group_ids)
    if groups:
        group_bits = (
            f"(({mode} / 10) % 10)" if dialect in {"postgres", "sqlite"}
            else f"MOD(FLOOR({mode} / 10), 10)"
        )
        group_match, group_params = _membership("mv.group_id", groups, dialect)
        params.extend(group_params)
        readable.append(f"({group_bits} >= 4 AND {group_match})")
    principals = acl_principals(user.user_id, groups)[:_MAX_PRINCIPALS_PER_QUERY]
    if principals:
        acl_match, acl_params = _membership("acl.principal", principals, dialect)
        mask = {
            "postgres": "(acl.perm & ?::smallint)",
            "oracle": "BITAND(acl.perm, ?)",
            "db2": "BITAND(acl.perm, CAST(? AS SMALLINT))",
        }.get(dialect, "(acl.perm & ?)")
        readable.append(
            f"EXISTS (SELECT 1 FROM memory_acl acl WHERE acl.memory_id = mv.memory_id "
            f"AND ({acl_match}) AND {mask} <> 0)"
        )
        params.extend([*acl_params, ACL_READ_BIT])
    clauses.append("(" + " OR ".join(readable) + ")")
    return " AND ".join(clauses), params


async def fetch_postgres_log(tx, memory_id, branch, limit, columns, scope, params):
    """Follow parents until the page has enough visible commits.

    Hidden commits do not consume the page. Keep IDs in the recursive term for
    cycle detection, and load payloads only for the visible rows returned.
    """
    if limit <= 0:
        return []
    ops = _Ops(tx, "postgres")
    return await ops.fetchall(
        f"""
        WITH RECURSIVE walk(parent_id, path, visible, admitted) AS (
            SELECT head_version_id, ARRAY[]::uuid[], 0, FALSE
            FROM memory_branches WHERE memory_id = ? AND name = ? AND deleted_at IS NULL
            UNION ALL
            SELECT mv.parent_version_id, w.path || mv.id,
                   w.visible + CASE WHEN visibility.admitted THEN 1 ELSE 0 END, visibility.admitted
            FROM walk w
            JOIN memory_versions mv ON mv.id = w.parent_id AND mv.memory_id = ? AND mv.deleted_at IS NULL
            CROSS JOIN LATERAL (SELECT COALESCE(({scope}), FALSE) AS admitted) visibility
            WHERE w.visible < ? AND NOT mv.id = ANY(w.path)
        )
        SELECT {columns} FROM walk w
        JOIN memory_versions mv ON mv.id = w.path[cardinality(w.path)]
        WHERE w.admitted ORDER BY cardinality(w.path)
        """,
        memory_id, branch, memory_id, *params, limit,
    )


async def fetch_dag_log(tx, memory_id, branch, limit, user):
    ops = _Ops(tx, transaction_dialect(tx))
    scope, params = snapshot_scope(ops.dialect, user)
    if ops.dialect == "postgres":
        selected = await fetch_postgres_log(
            tx, memory_id, branch, limit, _COMMIT_COLUMNS,
            f"mv.commit_hash IS NOT NULL AND mv.version_num IS NOT NULL AND {scope}", params,
        )
    else:
        ids = await branch_commit_ids(tx, memory_id, branch)
        selected = []
        # Fetch content only for the traversed portion needed to fill the page.
        for start in range(0, len(ids), 100):
            chunk = ids[start : start + 100]
            placeholders = ", ".join("?" for _ in chunk)
            rows = await ops.fetchall(
                f"SELECT {_COMMIT_COLUMNS} FROM memory_versions mv "
                f"WHERE mv.memory_id = ? AND mv.deleted_at IS NULL AND mv.id IN ({placeholders}) "
                f"AND mv.commit_hash IS NOT NULL AND mv.version_num IS NOT NULL AND {scope}",
                memory_id, *chunk, *params,
            )
            selected.extend(commits_in_walk_order(chunk, rows, limit - len(selected)))
            if len(selected) >= limit:
                break
    hashes = {row["id"]: row["commit_hash"] for row in selected}
    return [{**row, "parent_hash": hashes.get(row["parent_version_id"])} for row in selected]


async def fetch_dag_commit(tx, memory_id, commit_hash, user):
    ops = _Ops(tx, transaction_dialect(tx))
    scope, params = snapshot_scope(ops.dialect, user)
    hash_match = identity_comparison("mv.commit_hash", "?", ops.dialect)
    row = await ops.fetchone(
        f"SELECT {_COMMIT_COLUMNS} FROM memory_versions mv "
        f"WHERE mv.memory_id = ? AND {hash_match} AND mv.deleted_at IS NULL "
        f"AND mv.version_num IS NOT NULL AND {scope}",
        memory_id, commit_hash, *params,
    )
    if row is not None:
        parent_id = row["parent_version_id"]
        row["parent_hash"] = None if parent_id is None else await ops.scalar(
            "SELECT mv.commit_hash FROM memory_versions mv "
            f"WHERE mv.memory_id = ? AND mv.id = ? AND mv.deleted_at IS NULL AND {scope}",
            memory_id, parent_id, *params,
        )
    return row


async def list_dag_branches(tx, memory_id, user):
    ops = _Ops(tx, transaction_dialect(tx))
    scope, params = snapshot_scope(ops.dialect, user)
    return await ops.fetchall(
        "SELECT mb.name, mv.commit_hash, mb.created_at, mb.created_by FROM memory_branches mb "
        "JOIN memory_versions mv ON mv.memory_id = mb.memory_id AND mv.id = mb.head_version_id "
        "WHERE mb.memory_id = ? AND mb.deleted_at IS NULL AND mv.deleted_at IS NULL "
        f"AND mv.commit_hash IS NOT NULL AND {scope} ORDER BY mb.created_at DESC, mb.name ASC",
        memory_id, *params,
    )
