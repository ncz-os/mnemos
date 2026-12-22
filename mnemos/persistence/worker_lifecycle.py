"""Backend-neutral durable operations for deletion and PERSEPHONE workers.

The workers call this repository when handed a persistence backend instead of
an asyncpg pool.  Every operation runs inside ``backend.transactional()``;
SQLite's ``BEGIN IMMEDIATE`` and the server backends' row locks make claims
atomic across processes rather than relying on process-local worker state.
"""

from __future__ import annotations

import inspect
import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.persistence.deletion_ops import (
    DEFAULT_VERIFY_ATTEMPTS,
    _has_live_rows,
)


def backend_dialect(backend: Any) -> str:
    name = type(backend).__name__.lower()
    if "sqlite" in name:
        return "sqlite"
    if "postgres" in name:
        return "postgres"
    if "mariadb" in name:
        return "mysql"
    if "mysql" in name:
        return "mysql"
    if "db2" in name:
        return "db2"
    if "oracle" in name:
        return "oracle"
    raise TypeError(f"unsupported lifecycle worker backend: {type(backend).__name__}")


def transaction_dialect(tx: Any) -> str:
    """Resolve a lifecycle dialect from a backend transaction wrapper."""
    tx_name = type(tx).__name__.lower()
    conn_name = type(getattr(tx, "conn", None)).__name__.lower()
    conn_module = type(getattr(tx, "conn", None)).__module__.lower()
    if "postgres" in tx_name:
        return "postgres"
    if "sqlite" in tx_name or "sqlite" in conn_name:
        return "sqlite"
    if "mysql" in tx_name or "mariadb" in tx_name:
        return "mysql"
    if "db2" in conn_name or "db2" in conn_module:
        return "db2"
    if "oracle" in tx_name or "oracle" in conn_name or "oracledb" in conn_module:
        return "oracle"
    raise TypeError(f"unsupported lifecycle transaction: {type(tx).__name__}")


async def _await(value: Any) -> Any:
    return await value if inspect.isawaitable(value) else value


class _Ops:
    def __init__(self, tx: Any, dialect: str) -> None:
        self.tx = tx
        self.conn = tx.conn
        self.dialect = dialect

    def sql(self, template: str) -> str:
        if self.dialect == "postgres":
            # asyncpg cannot infer the type of a parameter used only by
            # ``IS NULL``. Every such lifecycle parameter is a namespace,
            # matching the established deletion_ops ``$N::text`` convention.
            template = template.replace("? IS NULL", "?::text IS NULL")
            marker = "${}"
        elif self.dialect in {"sqlite", "db2"}:
            if self.dialect == "db2":
                # Db2 refuses a parameter marker whose type it cannot infer
                # when it appears only in ``IS NULL`` (SQL0418N). Cast to a
                # string wide enough for any namespace column.
                template = template.replace("? IS NULL", "CAST(? AS VARCHAR(256)) IS NULL")
            marker = "?"
        elif self.dialect == "mysql":
            marker = "%s"
        else:
            marker = ":{}"
        index = 0
        pieces: list[str] = []
        for piece in template.split("?")[:-1]:
            pieces.append(piece)
            index += 1
            pieces.append(marker.format(index) if "{}" in marker else marker)
        pieces.append(template.split("?")[-1])
        return "".join(pieces)

    async def _cursor(self, sql: str, params: tuple[Any, ...]) -> Any:
        if self.dialect == "sqlite":
            return await _await(self.conn.execute(self.sql(sql), params))
        if self.dialect == "postgres":
            raise TypeError("asyncpg operations do not use DB-API cursors")
        cursor = self.conn.cursor()
        cursor = await _await(cursor)
        await _await(cursor.execute(self.sql(sql), params))
        return cursor

    async def execute(self, sql: str, *params: Any) -> int:
        if self.dialect == "postgres":
            result = await self.conn.execute(self.sql(sql), *params)
            try:
                return max(0, int(str(result).rsplit(" ", 1)[-1]))
            except (IndexError, ValueError):
                return 0
        cursor = await self._cursor(sql, tuple(params))
        try:
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await _await(close())

    async def _materialize(self, row: dict[str, Any]) -> dict[str, Any]:
        """Resolve Oracle / Db2 LOB columns into plain str/bytes.

        The enterprise drivers hand back LOB handles (``oracledb.AsyncLOB``)
        whose ``read()`` is a coroutine and whose ``repr()`` is a memory
        address. Callers here serialise the row into the archive and hash it
        into the deletion log, so a handle that reaches them stores the address
        instead of the text and the only copy is lost. The backend repositories
        already route every value through ``oracle_helpers``; this is the
        lifecycle path's equivalent.
        """
        if self.dialect not in {"oracle", "db2"}:
            return row
        from mnemos.persistence.oracle_helpers import _materialize_value

        for key, value in row.items():
            row[key] = await _materialize_value(value)
        return row

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        if self.dialect == "postgres":
            row = await self.conn.fetchrow(self.sql(sql), *params)
            return dict(row) if row is not None else None
        cursor = await self._cursor(sql, tuple(params))
        try:
            row = await _await(cursor.fetchone())
            if row is None:
                return None
            if not isinstance(row, dict):
                keys = [str(col[0]).lower() for col in (cursor.description or ())]
                row = dict(zip(keys, row))
            return await self._materialize(row)
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await _await(close())

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return next(iter(row.values())) if row else None

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        if self.dialect == "postgres":
            rows = await self.conn.fetch(self.sql(sql), *params)
            return [dict(row) for row in rows]
        cursor = await self._cursor(sql, tuple(params))
        try:
            rows = await _await(cursor.fetchall())
            if not rows:
                return []
            keys = [str(col[0]).lower() for col in (cursor.description or ())]
            materialized: list[dict[str, Any]] = []
            for row in rows:
                if not isinstance(row, dict):
                    row = dict(zip(keys, row))
                materialized.append(await self._materialize(row))
            return materialized
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await _await(close())


_OWNER_TABLES = (
    ("memories", "owner_id"),
    ("memory_versions", "owner_id"),
    ("kg_triples", "owner_id"),
    ("journal", "owner_id"),
    ("entities", "owner_id"),
    ("state", "owner_id"),
    ("graeae_consultations", "owner_id"),
    ("sessions", "user_id"),
)

_RELATED_TABLES = (
    ("memory_branches", "memory_id", "memories", "id", "owner_id"),
    ("session_messages", "session_id", "sessions", "id", "user_id"),
    ("session_memory_injections", "session_id", "sessions", "id", "user_id"),
    ("graeae_audit_log", "consultation_id", "graeae_consultations", "id", "owner_id"),
)


# Identity / credential tables. These DO NOT carry the ``owner_id`` /
# ``namespace`` / ``deleted_at`` triple that the rest of the deletion
# scope uses, so they are deleted directly during the hard-delete phase
# (no soft-delete fence). The backend-neutral path dispatches via
# ``_identity_scope`` so the same call shape works on every dialect.
_IDENTITY_TABLES: tuple[str, ...] = (
    "api_keys",
    "oauth_sessions",
    "oauth_identities",
    "user_groups",
)


def _identity_scope(dialect: str, table: str) -> tuple[str, bool]:
    """Return ``(subject column, has namespace column)`` for an identity table.

    Only ``api_keys`` was ported with the owner/namespace pair, and only on
    Oracle / Db2 (``migrations_oracle/0003_api_keys.sql``). ``oauth_sessions``,
    ``oauth_identities`` and ``user_groups`` key on ``user_id`` on every
    backend and have no ``namespace`` column (``0005:41``, ``0006:38``,
    ``0008:4``), so filtering them by ``owner_id AND namespace`` raised
    ORA-00904 / SQL0206N and rolled the whole erasure back. MySQL / MariaDB
    carry neither column set -- the OAUTH capability is not advertised there
    and the deletion worker should never reach this code path.
    """
    if table != "api_keys":
        return "user_id", False
    if dialect in {"oracle", "db2"}:
        return "owner_id", True
    return "user_id", False


async def _hard_delete_identity_rows(ops: _Ops, user_id: str, namespace: str | None) -> dict[str, int]:
    """Revoke / delete every subject-owned credential and identity row.

    GDPR erasure must not stop at the memory graph: email, raw OAuth
    claims, IP addresses, user-agent strings, and active API keys belong
    to the subject and must be removed before the request is marked
    complete. The api_keys row is revoked AND deleted (the revoke protects
    any in-flight auth check that has already loaded the row from
    accepting the credential after the DELETE commits).
    """
    counts: dict[str, int] = {}
    # Revoke api_keys first so any concurrent auth check that has already
    # read the row sees the revocation before the DELETE runs. The Oracle / Db2
    # port spells the flag ``revoked_at`` (TIMESTAMP, the revocation instant)
    # and the usage stamp ``last_used_at``; only the Postgres / SQLite / MySQL
    # table has boolean ``revoked`` + ``last_used``.
    if ops.dialect in {"oracle", "db2"}:
        revoke_sql = (
            "UPDATE api_keys SET revoked_at = COALESCE(revoked_at, CURRENT_TIMESTAMP), "
            "last_used_at = NULL WHERE owner_id = ?"
        )
    else:
        revoke_sql = "UPDATE api_keys SET revoked = TRUE, last_used = NULL WHERE user_id = ?"
    if ops.dialect in {"oracle", "db2"} and namespace is not None:
        revoke_sql += " AND namespace = ?"
    params: tuple[Any, ...] = (user_id,)
    if ops.dialect in {"oracle", "db2"} and namespace is not None:
        params = params + (namespace,)
    counts["api_keys_revoked"] = await ops.execute(revoke_sql, *params)
    for table in _IDENTITY_TABLES:
        column, namespaced = _identity_scope(ops.dialect, table)
        sql = f"DELETE FROM {table} WHERE {column} = ?"
        params = (user_id,)
        if namespaced and namespace is not None:
            sql += " AND namespace = ?"
            params = params + (namespace,)
        counts[table] = await ops.execute(sql, *params)
    # The user row itself is only removed on an all-namespace deletion.
    if namespace is None:
        counts["users"] = await ops.execute(
            "DELETE FROM users WHERE id = ?",
            user_id,
        )
    return counts


async def _scope_live_counts_identity(ops: _Ops, user_id: str, namespace: str | None) -> dict[str, int]:
    """Count identity-table rows that would still leak subject data if
    we marked the request ``hard_deleted`` now. Must return zero on every
    entry before the request can advance to ``hard_deleted``.
    """
    counts: dict[str, int] = {}
    for table in _IDENTITY_TABLES:
        # Must target exactly what ``_hard_delete_identity_rows`` deletes, or a
        # wrong column makes the verifier raise instead of clearing the entry.
        column, namespaced = _identity_scope(ops.dialect, table)
        sql = f"SELECT COUNT(*) FROM {table} WHERE {column} = ?"
        params: tuple[Any, ...] = (user_id,)
        if namespaced and namespace is not None:
            sql += " AND namespace = ?"
            params = params + (namespace,)
        counts[table] = int(await ops.scalar(sql, *params) or 0)
    # The user row only counts when the request is an all-namespace one.
    if namespace is None:
        counts["users"] = int(await ops.scalar("SELECT COUNT(*) FROM users WHERE id = ?", user_id) or 0)
    return counts


def _scope(column: str) -> str:
    """``owner_col = ? AND (? IS NULL OR namespace = ?)`` -- the canonical
    ``WHERE`` shape used across the deletion worker's owner/namespace
    scope queries."""
    return f"{column} = ? AND (? IS NULL OR namespace = ?)"


def _replica_fence(alias: str = "") -> str:
    """F-3: ```` AND federation_source IS NULL`` for the deletion sweeps.

    A replica (``federation_source IS NOT NULL``) is a copy owned by its peer.
    Its source never re-sends it -- the receiver's sequence fence rejects the
    replay -- so a local soft/hard delete of a replica is unrecoverable.
    Empty when ``MNEMOS_FEDERATION_REPLICA_FENCE`` is off.
    """
    from mnemos.core.eligibility import local_sweep_predicate

    fence = local_sweep_predicate(alias)
    return f" AND {fence}" if fence else ""


async def lock_deletion_scope(ops: _Ops, owner_id: str, *, for_sweep: bool = False) -> bool:
    """Order guarded writes and sweep activation for an owner across namespaces."""
    if ops.dialect == "postgres":
        key = int.from_bytes(
            hashlib.blake2b(owner_id.encode(), digest_size=8, person=b"deletion-sweep").digest(),
            "big",
            signed=True,
        )
        if for_sweep:
            return bool(await ops.scalar("SELECT pg_try_advisory_xact_lock(?)", key))
        await ops.execute("SELECT pg_advisory_xact_lock_shared(?)", key)
    elif ops.dialect == "mysql":
        name = "mnemos:sweep:" + hashlib.sha256(owner_id.encode()).hexdigest()[:48]
        if not ops.tx.named_lock_held(name):
            acquired = await ops.scalar("SELECT GET_LOCK(?, ?)", name, 0 if for_sweep else 10)
            if acquired != 1:
                return False
            ops.tx.hold_named_lock(name)
    elif ops.dialect in {"oracle", "db2"} and not for_sweep:
        # These engines use the table lock to order probes against the
        # sweep's status UPDATE, including scopes without a request row.
        await ops.execute("LOCK TABLE deletion_requests IN SHARE MODE")
    # SQLite already holds its writer lock.
    return True


async def _claim(ops: _Ops, *, hard: bool) -> dict[str, Any] | None:
    if hard:
        where = "status = 'soft_deleted' AND restore_by < ?"
        order = "restore_by ASC"
        params: tuple[Any, ...] = (datetime.now(timezone.utc),)
    else:
        where = "status = 'confirmed'"
        order = "confirmed_at ASC, requested_at ASC"
        params = ()
    # Claim the oldest eligible request whose owner is not mid-write. A busy
    # owner (its nonblocking scope lock is held by a guarded write) is skipped
    # for this call, so one owner with steady writes cannot hold up every
    # other owner's deletion. Bounded so one tick stays cheap.
    busy_owners: list[str] = []
    for _ in range(8):
        excluded = "" if not busy_owners else " AND target_user_id NOT IN (" + ", ".join("?" for _ in busy_owners) + ")"
        candidate_where = where + excluded
        candidate_params = (*params, *busy_owners)
        base_sql = f"SELECT * FROM deletion_requests WHERE {candidate_where} ORDER BY {order}"
        if ops.dialect in {"mysql", "postgres"}:
            sql = base_sql + " LIMIT 1 FOR UPDATE SKIP LOCKED"
        elif ops.dialect == "db2":
            # Native Db2. ROWNUM exists only under DB2_COMPATIBILITY_VECTOR=ORA,
            # so the previous shared Oracle branch made the deletion worker depend
            # on an instance-wide Oracle-compatibility setting that a Db2
            # deployment is not required to enable. FETCH FIRST, FOR UPDATE, the
            # isolation clause and SKIP LOCKED DATA are all core Db2 LUW SQL and
            # carry no such dependency.
            #
            # KEEP UPDATE LOCKS promotes the row lock at read time, so a
            # concurrent worker cannot read the same row and race to the UPDATE;
            # SKIP LOCKED DATA makes the others step over it rather than block.
            sql = base_sql + " FETCH FIRST 1 ROWS ONLY FOR UPDATE WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA"
        elif ops.dialect == "oracle":
            # Oracle rejects FOR UPDATE against an inline view carrying ROWNUM /
            # DISTINCT / GROUP BY (ORA-02014). That covers FETCH FIRST, and it
            # also covers the "SELECT * FROM (ordered) WHERE ROWNUM <= 1 FOR
            # UPDATE" form this used to build -- the lock still targets the view.
            # Measured on the production 26ai primary: the old statement raised
            # ORA-02014 every tick, so both deletion workers sat in a permanent
            # error state and /health reported degraded.
            #
            # Lock the base TABLE and let the ordering and the limit live in a
            # scalar subquery, which is only a predicate. An empty queue yields
            # NULL, so `id = NULL` matches nothing and the caller sees None --
            # the same "nothing to claim" result as the other dialects.
            inner = f"SELECT id FROM deletion_requests WHERE {candidate_where} ORDER BY {order}"
            sql = (
                "SELECT * FROM deletion_requests WHERE id = "
                f"(SELECT id FROM ({inner}) WHERE ROWNUM = 1) "
                "FOR UPDATE SKIP LOCKED"
            )
        else:
            sql = base_sql + " LIMIT 1"
        row = await ops.fetchone(sql, *candidate_params)
        if row is None:
            return None
        # The claim SELECT may already hold a row lock. The owner lock must
        # therefore be nonblocking so a foreground writer can finish its probe.
        owner_id = row["target_user_id"]
        if not await lock_deletion_scope(ops, owner_id, for_sweep=True):
            busy_owners.append(owner_id)
            continue
        expected = "soft_deleted" if hard else "confirmed"
        next_status = "hard_deleting" if hard else "sweep_verifying"
        changed = await ops.execute(
            "UPDATE deletion_requests SET status = ? WHERE id = ? AND status = ?",
            next_status,
            row["id"],
            expected,
        )
        if changed == 1:
            return row
        busy_owners.append(owner_id)
    return None


async def _scope_counts(ops: _Ops, user_id: str, namespace: str | None) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table, owner_col in _OWNER_TABLES:
        counts[table] = int(
            await ops.scalar(
                f"SELECT COUNT(*) FROM {table} WHERE {_scope(owner_col)} AND deleted_at IS NULL",
                user_id,
                namespace,
                namespace,
            )
            or 0
        )
    for table, fk, parent, parent_id, owner_col in _RELATED_TABLES:
        counts[table] = int(
            await ops.scalar(
                f"SELECT COUNT(*) FROM {table} WHERE {fk} IN "
                f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}) "
                "AND deleted_at IS NULL",
                user_id,
                namespace,
                namespace,
            )
            or 0
        )
    return counts


async def _soft_delete(
    ops: _Ops, user_id: str, namespace: str | None, at: datetime, *, records: Any = None
) -> dict[str, int]:
    counts: dict[str, int] = {}
    await _audit_scope(ops, user_id, namespace, "deleted_at IS NULL", "delete")
    if records is not None:
        sources = await ops.fetchall(
            f"SELECT id FROM memories WHERE {_scope('owner_id')} AND deleted_at IS NULL{_replica_fence()} "
            "AND EXISTS (SELECT 1 FROM pinakes_record_sources p WHERE p.source_memory_id = memories.id)",
            user_id,
            namespace,
            namespace,
        )
        for start in range(0, len(sources), 200):
            await records.mark_records_stale_for_sources(
                ops.tx,
                source_memory_ids=[str(row["id"]) for row in sources[start : start + 200]],
                reason="soft-delete",
            )
    for table, owner_col in _OWNER_TABLES:
        # F-3: a replica's lifecycle belongs to its source, not to a local sweep.
        fence = _replica_fence() if table == "memories" else ""
        counts[table] = await ops.execute(
            f"UPDATE {table} SET deleted_at = ? WHERE {_scope(owner_col)} AND deleted_at IS NULL{fence}",
            at,
            user_id,
            namespace,
            namespace,
        )
    for table, fk, parent, parent_id, owner_col in _RELATED_TABLES:
        counts[table] = await ops.execute(
            f"UPDATE {table} SET deleted_at = ? WHERE {fk} IN "
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}) AND deleted_at IS NULL",
            at,
            user_id,
            namespace,
            namespace,
        )
    return counts


async def _audit_scope(ops, user_id, namespace, predicate, op, *extra):
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if not audit_chain_enabled():
        return
    from mnemos.audit.route_helper import write_transaction_audit

    # Lock rows before signing, so an intervening writer cannot change the
    # payload between its audit snapshot and the destructive mutation.
    suffix = "" if ops.dialect == "sqlite" else " FOR UPDATE"
    rows = await ops.fetchall(
        f"SELECT id, content, category, subcategory, metadata, embedding, "
        f"owner_id, namespace, permission_mode FROM memories WHERE {_scope('owner_id')} "
        f"AND {predicate}" + suffix,
        user_id,
        namespace,
        namespace,
        *extra,
    )
    for row in rows:
        await write_transaction_audit(
            ops.tx,
            op=op,
            memory_id_str=row["id"],
            snapshot=row,
            writer_id="system:deletion-lifecycle",
        )


async def restore_soft_deleted_target(
    tx: Any,
    *,
    user_id: str,
    namespace: str | None,
    soft_deleted_at: Any,
) -> dict[str, int]:
    """Restore only rows changed by the matching soft-delete sweep."""
    ops = _Ops(tx, transaction_dialect(tx))
    counts: dict[str, int] = {}
    await _audit_scope(ops, user_id, namespace, "deleted_at = ?", "update", soft_deleted_at)
    for table, owner_col in _OWNER_TABLES:
        fence = _replica_fence() if table == "memories" else ""
        counts[table] = await ops.execute(
            f"UPDATE {table} SET deleted_at = NULL WHERE {_scope(owner_col)} AND deleted_at = ?{fence}",
            user_id,
            namespace,
            namespace,
            soft_deleted_at,
        )
    for table, fk, parent, parent_id, owner_col in _RELATED_TABLES:
        counts[table] = await ops.execute(
            f"UPDATE {table} SET deleted_at = NULL WHERE {fk} IN "
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}) AND deleted_at = ?",
            user_id,
            namespace,
            namespace,
            soft_deleted_at,
        )
    return counts


async def _hard_delete_scope(ops: _Ops, request: dict[str, Any], *, records: Any = None) -> dict[str, int]:
    user_id = request["target_user_id"]
    namespace = request.get("target_namespace")
    counts: dict[str, int] = {}
    await _audit_scope(ops, user_id, namespace, "deleted_at IS NOT NULL", "delete")
    if ops.dialect == "postgres":
        # Match the native Postgres hard-delete path: prevent the version
        # snapshot trigger from preserving rows being irreversibly erased.
        await ops.execute("SET LOCAL mnemos.suppress_version_snapshot = '1'")
    memories = await ops.fetchall(
        f"SELECT id, content, owner_id, namespace FROM memories WHERE {_scope('owner_id')} "
        f"AND deleted_at IS NOT NULL{_replica_fence()}",
        user_id,
        namespace,
        namespace,
    )
    if records is not None:
        for start in range(0, len(memories), 200):
            await records.mark_records_stale_for_sources(
                ops.tx,
                source_memory_ids=[str(row["id"]) for row in memories[start : start + 200]],
                reason="hard-delete",
            )
    for memory in memories:
        content_hash = hashlib.sha256(str(memory.get("content") or "").encode()).hexdigest()
        source = request.get("source") or ["deletion_request_worker", str(request["id"])]
        source_value = list(source) if ops.dialect == "postgres" else json.dumps(source)
        values = (
            memory["id"],
            content_hash,
            memory.get("owner_id"),
            memory.get("namespace"),
            request.get("requested_by") or "deletion_request_worker",
            request.get("requested_at") or datetime.now(timezone.utc),
            request.get("request_kind") or "tombstone_collected",
            request.get("notes"),
            source_value,
        )
        columns = (
            "memory_id, content_hash, owner_id, namespace, requested_by, requested_at, request_kind, reason, source"
        )
        if ops.dialect in {"oracle", "db2"}:
            await ops.execute(
                f"INSERT INTO deletion_log ({columns}, status) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                *values,
                "completed",
            )
        else:
            await ops.execute(
                f"INSERT INTO deletion_log (id, {columns}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                uuid.uuid4() if ops.dialect == "postgres" else uuid.uuid4().hex,
                *values,
            )
    for table, fk, parent, parent_id, owner_col in _RELATED_TABLES:
        counts[table] = await ops.execute(
            f"DELETE FROM {table} WHERE {fk} IN "
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}) AND deleted_at IS NOT NULL",
            user_id,
            namespace,
            namespace,
        )
    counts["memory_archive"] = await ops.execute(
        "DELETE FROM memory_archive WHERE id IN "
        f"(SELECT id FROM memories WHERE {_scope('owner_id')} AND deleted_at IS NOT NULL)",
        user_id,
        namespace,
        namespace,
    )
    for table, owner_col in _OWNER_TABLES:
        # F-3: never hard-delete a replica; it would have to be re-seeded.
        fence = _replica_fence() if table == "memories" else ""
        counts[table] = await ops.execute(
            f"DELETE FROM {table} WHERE {_scope(owner_col)} AND deleted_at IS NOT NULL{fence}",
            user_id,
            namespace,
            namespace,
        )
    # Subject-owned identity / credential rows. These don't carry
    # ``deleted_at`` so they're handled separately. They run last so any
    # in-flight auth check that already loaded an api_keys row sees
    # ``revoked = TRUE`` before the credential is deleted.
    identity_counts = await _hard_delete_identity_rows(ops, user_id, namespace)
    counts.update(identity_counts)
    return counts


async def hard_delete_target(tx: Any, request: dict[str, Any], *, records: Any = None) -> dict[str, int]:
    """Hard-delete one already-soft-deleted scope in the caller's transaction."""
    return await _hard_delete_scope(_Ops(tx, transaction_dialect(tx)), request, records=records)


async def process_one_deletion_request(
    backend: Any, *, verify_attempts: int, restore_days: int
) -> dict[str, Any] | None:
    dialect = backend_dialect(backend)
    records = getattr(backend, "pinakes_records", None)
    async with backend.transactional() as tx:
        ops = _Ops(tx, dialect)
        request = await _claim(ops, hard=False)
        if request is None:
            return None
        now = datetime.now(timezone.utc)
        counts = await _soft_delete(
            ops, request["target_user_id"], request.get("target_namespace"), now, records=records
        )
        remaining: dict[str, int] = {}
        for attempt in range(1, verify_attempts + 1):
            remaining = await _scope_counts(ops, request["target_user_id"], request.get("target_namespace"))
            if not any(remaining.values()):
                restore_by = now + timedelta(days=restore_days)
                await ops.execute(
                    "UPDATE deletion_requests SET status = 'soft_deleted', soft_deleted_at = ?, restore_by = ? "
                    "WHERE id = ? AND status = 'sweep_verifying'",
                    now,
                    restore_by,
                    request["id"],
                )
                return {
                    "request_id": str(request["id"]),
                    "target_user_id": request["target_user_id"],
                    "target_namespace": request.get("target_namespace"),
                    "status": "soft_deleted",
                    "row_counts": counts,
                    "soft_deleted_at": now,
                    "restore_by": restore_by,
                    "verification_attempts": attempt,
                    "remaining_counts": remaining,
                }
            retry = await _soft_delete(
                ops, request["target_user_id"], request.get("target_namespace"), now, records=records
            )
            for label, count in retry.items():
                counts[label] = counts.get(label, 0) + count
        await ops.execute(
            "UPDATE deletion_requests SET status = 'confirmed' WHERE id = ? AND status = 'sweep_verifying'",
            request["id"],
        )
        return {
            "request_id": str(request["id"]),
            "target_user_id": request["target_user_id"],
            "target_namespace": request.get("target_namespace"),
            "status": "confirmed",
            "row_counts": counts,
            "soft_deleted_at": None,
            "restore_by": None,
            "verification_attempts": verify_attempts,
            "remaining_counts": remaining,
        }


async def process_one_hard_deletion_request(backend: Any) -> dict[str, Any] | None:
    dialect = backend_dialect(backend)
    records = getattr(backend, "pinakes_records", None)
    async with backend.transactional() as tx:
        ops = _Ops(tx, dialect)
        request = await _claim(ops, hard=True)
        if request is None:
            return None
        user_id = request["target_user_id"]
        namespace = request.get("target_namespace")
        # GDPR fence (resweep+verify): the 30-day grace window lets
        # writes land on the scope after the soft-delete phase. The
        # hard-delete below only removes rows already carrying
        # ``deleted_at IS NOT NULL`` -- so a row inserted during grace
        # would otherwise be skipped while the request was still marked
        # complete. Re-run the soft-delete sweep and verify there are no
        # live rows remaining before allowing the irreversible delete.
        await _resweep_and_verify_scope(ops, user_id, namespace, records=records)
        counts = await _hard_delete_scope(ops, request, records=records)
        now = datetime.now(timezone.utc)
        await ops.execute(
            "UPDATE deletion_requests SET status = 'hard_deleted', hard_deleted_at = ? "
            "WHERE id = ? AND status = 'hard_deleting'",
            now,
            request["id"],
        )
        return {
            "request_id": str(request["id"]),
            "target_user_id": user_id,
            "target_namespace": namespace,
            "status": "hard_deleted",
            "row_counts": counts,
            "soft_deleted_at": request.get("soft_deleted_at"),
            "restore_by": request.get("restore_by"),
            "hard_deleted_at": now,
        }


async def _resweep_and_verify_scope(ops: _Ops, user_id: str, namespace: str | None, *, records: Any = None) -> None:
    """Re-run the soft-delete sweep on the scope and refuse to advance
    the request if any live rows remain.

    The backend-neutral soft-delete pass uses
    ``UPDATE ... SET deleted_at = ? WHERE owner_col = ? AND deleted_at IS NULL``,
    which catches every memory-graph / session / kg / journal / entity /
    state row that landed after the original sweep. Identity-table rows
    (api_keys / oauth_* / user_groups) don't carry ``deleted_at`` so the
    active-deletion fence at write time is what keeps them off the
    scope; this resweep only needs to handle the soft-deletable tables.
    Raises ``RuntimeError`` when the scope still has live rows after
    ``DEFAULT_VERIFY_ATTEMPTS`` retries -- the caller must leave the
    request in its current state and try again next tick.

    Uses ``_soft_delete``/``_scope_counts``, which route through ``_Ops`` and
    so speak every backend's dialect. The earlier implementation called the
    ``soft_delete_target``/``count_live_target_rows`` primitives directly;
    those bind asyncpg-style (``$1`` placeholders, variadic params), so on
    SQLite -- the default backend for the published images -- this raised
    ``TypeError: Connection.execute() takes from 2 to 3 positional arguments
    but 4 were given`` and no hard deletion could ever complete.
    """
    remaining: dict[str, int] = {}
    for _ in range(max(1, DEFAULT_VERIFY_ATTEMPTS)):
        await _soft_delete(ops, user_id, namespace, datetime.now(timezone.utc), records=records)
        remaining = await _scope_counts(ops, user_id, namespace)
        if not _has_live_rows(remaining):
            return
    raise RuntimeError(
        f"refusing to hard-delete scope user_id={user_id} namespace={namespace}: "
        f"live rows remain after resweep+verify: {remaining}"
    )


async def sweep_for_archival(
    backend: Any,
    *,
    namespace: str,
    archive_after_days: int,
    batch_size: int,
) -> int:
    """Archive a cold batch using the active backend transaction."""
    if archive_after_days < 1 or batch_size < 1:
        raise ValueError("archive_after_days and batch_size must be >= 1")
    from mnemos.persistence.archive_format import (
        ARCHIVE_CONTENT_PREFIX,
        ARCHIVE_SCHEMA_VERSION,
        DEFAULT_ARCHIVED_BY,
        _archive_payload,
        _compress_payload,
    )

    dialect = backend_dialect(backend)
    cutoff = datetime.now(timezone.utc) - timedelta(days=archive_after_days)
    async with backend.transactional() as tx:
        ops = _Ops(tx, dialect)
        # Fetch ids one at a time through the common cursor wrapper so result
        # metadata is normalized to lower-case mapping keys on enterprise DBs.
        # F-3: PERSEPHONE replaces the body with an archive marker. On a
        # replica that destroys the only copy the receiver will ever get --
        # the source's journal sequence is already fenced. Skip replicas.
        base_sql = (
            "SELECT id FROM memories WHERE deleted_at IS NULL AND archived_at IS NULL "
            "AND consolidated_into IS NULL AND (last_recalled_at IS NULL OR last_recalled_at < ?) "
            "AND created < ? AND namespace = ?" + _replica_fence() + " ORDER BY created ASC"
        )
        limit = int(batch_size)
        if dialect in {"mysql", "postgres"}:
            claim_sql = base_sql + " LIMIT ? FOR UPDATE SKIP LOCKED"
            claim_params: tuple[Any, ...] = (cutoff, cutoff, namespace, limit)
        elif dialect == "oracle":
            # Oracle rejects FOR UPDATE against an inline view carrying ROWNUM
            # (ORA-02014), which is exactly what
            # ``SELECT id FROM (<ordered>) WHERE ROWNUM <= ? FOR UPDATE`` sent:
            # the lock targets the view. Keep the ordering and the row limit in
            # a predicate subquery and lock ``memories`` itself, the way
            # ``_claim`` does for deletion_requests. Rows come back unordered, so
            # the caller re-reads each id below instead of relying on the batch
            # order.
            claim_sql = (
                "SELECT id FROM memories WHERE id IN "
                f"(SELECT id FROM ({base_sql}) WHERE ROWNUM <= ?) FOR UPDATE SKIP LOCKED"
            )
            claim_params = (cutoff, cutoff, namespace, limit)
        elif dialect == "db2":
            # Db2 needs SKIP LOCKED DATA, and FETCH FIRST takes an integer
            # rather than a marker, so the validated batch size is inlined.
            claim_sql = (
                base_sql + f" FETCH FIRST {limit} ROWS ONLY "
                "FOR UPDATE WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA"
            )
            claim_params = (cutoff, cutoff, namespace)
        else:
            claim_sql = base_sql + " LIMIT ?"
            claim_params = (cutoff, cutoff, namespace, limit)
        rows = await ops.fetchall(claim_sql, *claim_params)

        archived = 0
        for item in rows:
            row = await ops.fetchone(
                "SELECT * FROM memories WHERE id = ? AND deleted_at IS NULL AND archived_at IS NULL",
                item["id"],
            )
            if row is None:
                continue
            payload = _archive_payload(row)
            compressed, original_size = _compress_payload(payload)
            if dialect in {"oracle", "db2"}:
                # The forward migration preserves legacy NOT NULL columns while
                # adding the canonical compressed payload. Populate both until
                # operators complete the documented legacy-column cleanup.
                await ops.execute(
                    "INSERT INTO memory_archive "
                    "(id, original_memory_id, content, metadata, archived_by, compressed_content, "
                    "compression_algo, original_size_bytes, compressed_size_bytes, schema_version) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    row["id"],
                    row["id"],
                    row.get("content") or "",
                    "{}",
                    DEFAULT_ARCHIVED_BY,
                    compressed,
                    "zstd",
                    original_size,
                    len(compressed),
                    ARCHIVE_SCHEMA_VERSION,
                )
            else:
                await ops.execute(
                    "INSERT INTO memory_archive "
                    "(id, archived_by, compressed_content, compression_algo, original_size_bytes, "
                    "compressed_size_bytes, schema_version) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    row["id"],
                    DEFAULT_ARCHIVED_BY,
                    compressed,
                    "zstd",
                    original_size,
                    len(compressed),
                    ARCHIVE_SCHEMA_VERSION,
                )
            now = datetime.now(timezone.utc)
            changed = await ops.execute(
                "UPDATE memories SET content = ?, verbatim_content = NULL, archived_at = ?, updated = ? "
                "WHERE id = ? AND archived_at IS NULL AND deleted_at IS NULL",
                f"{ARCHIVE_CONTENT_PREFIX}{row['id']}",
                now,
                now,
                row["id"],
            )
            if changed != 1:
                raise RuntimeError(f"memory {row['id']!r} was not archived")
            from mnemos.audit.route_helper import write_transaction_audit

            await write_transaction_audit(
                tx,
                op="archive",
                memory_id_str=row["id"],
                snapshot=row,
                writer_id=DEFAULT_ARCHIVED_BY,
            )
            archived += 1
        return archived


async def active_deletion_for_scope(
    backend: Any,
    *,
    target_user_id: str,
    target_namespace: str | None,
) -> dict[str, Any] | None:
    """Return the active deletion row for a (user, namespace) scope, if any.

    An "active" deletion is one whose status has progressed past
    ``confirmed`` (sweep_verifying / soft_deleted / hard_deleting) but has
    not yet been hard_deleted. The backend-neutral hard-delete pass claims
    the request by moving it to ``hard_deleting`` before the resweep, so a
    write racing an in-flight (or crash-orphaned) hard delete must be
    refused too: the hard delete only removes rows that already carry
    ``deleted_at IS NOT NULL``, so a row landed during that window would
    otherwise survive while the request is marked ``hard_deleted``.
    Memory / session / kg / journal write paths call this
    before inserting a new row so a live write cannot race past the
    30-day grace window: without this fence, a memory created during
    grace would not be soft-deleted by the next sweep, and the
    subsequent hard-delete would skip it (it only removes rows that
    already carry ``deleted_at IS NOT NULL``), so the request would be
    marked ``hard_deleted`` while leaving that row behind forever.

    Returns ``None`` when no active deletion targets the scope.
    """
    sql = (
        "SELECT id, status, soft_deleted_at, restore_by "
        "FROM deletion_requests "
        "WHERE target_user_id = ? "
        "  AND (? IS NULL OR (target_namespace IS NULL OR target_namespace = ?)) "
        "  AND status IN ('sweep_verifying', 'soft_deleted', 'hard_deleting') "
        "ORDER BY COALESCE(soft_deleted_at, confirmed_at) DESC "
    )
    dialect = backend_dialect(backend)
    # Oracle has no LIMIT at all (ORA-00933) and Db2 only accepts it under a
    # compatibility vector, so this fence used to raise on both and the callers
    # -- which treat any exception as "no active deletion" -- kept accepting
    # writes inside a GDPR deletion. FETCH FIRST is core syntax on both, so the
    # fence actually applies there instead of failing open.
    sql += "FETCH FIRST 1 ROWS ONLY" if dialect in {"oracle", "db2"} else "LIMIT 1"
    async with backend.transactional() as tx:
        ops = _Ops(tx, dialect)
        return await ops.fetchone(
            sql,
            target_user_id,
            target_namespace,
            target_namespace,
        )
