"""Backend-neutral durable operations for deletion and PERSEPHONE workers.

The workers call this repository when handed a persistence backend instead of
an asyncpg pool.  Every operation runs inside ``backend.transactional()``;
SQLite's ``BEGIN IMMEDIATE`` and server row locks make claims atomic across processes.
"""

from __future__ import annotations

import inspect
import hashlib
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.persistence import nats_events
from mnemos.persistence.deletion_log import CONTENT_NOT_RECORDED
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
        # The Oracle and Db2 snapshot paths also pass bare connections.
        self.conn = getattr(tx, "conn", tx)
        self.dialect = dialect
        self.oracle_clob_index: int | None = None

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
        if self.dialect == "oracle" and self.oracle_clob_index is not None:
            import oracledb

            sizes = [None] * len(params)
            sizes[self.oracle_clob_index] = oracledb.DB_TYPE_CLOB
            from mnemos.persistence.oracle_helpers import clob_filter_value

            bound = list(params)
            bound[self.oracle_clob_index] = await clob_filter_value(self.conn, bound[self.oracle_clob_index])
            params = tuple(bound)
            cursor.setinputsizes(*sizes)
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


_ACCOUNT_IDENTITY_TABLES = ("oauth_sessions", "oauth_identities", "user_groups")


async def _api_key_scope(ops: _Ops, user_id: str, namespace: str | None) -> tuple[str, list[str]] | None:
    """Resolve the API keys in scope while holding the account namespace stable."""
    from mnemos.core.identity_sql import identity_comparison

    enterprise = ops.dialect in {"oracle", "db2"}
    owner = "owner_id" if enterprise else "user_id"
    params = [user_id]
    scope = f"{owner} = ?"
    if namespace is not None:
        scope = identity_comparison(owner, "?", ops.dialect)
        # These four engines resolve key scope through the user at sign-in.
        # On Oracle and Db2 a key can instead have its own explicit scope.
        user_match = identity_comparison("id", "?", ops.dialect)
        principal = await ops.fetchone(
            f"SELECT namespace FROM users WHERE {user_match}{row_lock(ops)}", user_id,
        )
        in_user_namespace = principal is not None and principal["namespace"] == namespace
        if enterprise:
            match = identity_comparison("namespace", "?", ops.dialect)
            scope += f" AND ({match} OR namespace IS NULL)" if in_user_namespace else f" AND {match}"
            params.append(namespace)
        elif not in_user_namespace:
            return None

    return scope, params


async def _hard_delete_identity_rows(ops: _Ops, user_id: str, namespace: str | None) -> dict[str, int]:
    """Erase credentials in scope and remove account-wide identity on full deletion."""
    keys = await _api_key_scope(ops, user_id, namespace)
    if keys is None:
        return {"api_keys_revoked": 0, "api_keys": 0}
    scope, params = keys
    stamp = (
        "revoked_at = COALESCE(revoked_at, CURRENT_TIMESTAMP), last_used_at = NULL" if ops.dialect in {"oracle", "db2"}
        else "revoked = TRUE, last_used = NULL"
    )
    counts = {
        "api_keys_revoked": await ops.execute(f"UPDATE api_keys SET {stamp} WHERE {scope}", *params),
        "api_keys": await ops.execute(f"DELETE FROM api_keys WHERE {scope}", *params),
    }
    if namespace is None:
        for table in _ACCOUNT_IDENTITY_TABLES:
            counts[table] = await ops.execute(f"DELETE FROM {table} WHERE user_id = ?", user_id)
        counts["users"] = await ops.execute("DELETE FROM users WHERE id = ?", user_id)
    return counts


async def _scope_live_counts_identity(ops: _Ops, user_id: str, namespace: str | None) -> dict[str, int]:
    """Count remaining credentials and account data in the hard-delete scope."""
    counts = {"api_keys": 0}
    keys = await _api_key_scope(ops, user_id, namespace)
    if keys is not None:
        scope, params = keys
        counts["api_keys"] = int(await ops.scalar(f"SELECT COUNT(*) FROM api_keys WHERE {scope}", *params) or 0)
    if namespace is None:
        for table in _ACCOUNT_IDENTITY_TABLES:
            counts[table] = int(await ops.scalar(f"SELECT COUNT(*) FROM {table} WHERE user_id = ?", user_id) or 0)
        counts["users"] = int(await ops.scalar("SELECT COUNT(*) FROM users WHERE id = ?", user_id) or 0)
    return counts


_COLUMN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def audit_embedding_select(ops: "_Ops") -> str:
    """The select item that reads a memory's vector for an audit snapshot.

    ``memories.embedding`` reads as it is stored on most engines. The MySQL
    driver cannot decode a VECTOR column and its text form drops digits, so the
    stored bytes are read in base64. MariaDB keeps the vector in the
    ``memory_embeddings`` join table, one row per memory. The embedding
    normalizer accepts both. The item names the ``memories`` table unqualified.
    """
    if ops.dialect != "mysql":
        return "embedding"
    from mnemos.audit.route_helper import _is_mariadb

    if _is_mariadb(ops.tx):
        return (
            "(SELECT TO_BASE64(me.embedding) FROM memory_embeddings me WHERE me.memory_id = memories.id) AS embedding"
        )
    return "TO_BASE64(embedding) AS embedding"


async def select_memory_row(ops: "_Ops", tail: str, *params: Any) -> dict[str, Any] | None:
    """One ``memories`` row with every column, the vector in a readable form.

    ``tail`` is the statement text after ``FROM memories``; callers pass a
    constant clause and bind every value. On MySQL the column list comes from
    the catalog so the VECTOR column can be read as base64. On MariaDB the
    vector is added from its join table. Other engines read the row as it is.
    """
    if ops.dialect != "mysql":
        return await ops.fetchone("SELECT * FROM memories " + tail, *params)
    from mnemos.audit.route_helper import _is_mariadb

    if _is_mariadb(ops.tx):
        row = await ops.fetchone("SELECT * FROM memories " + tail, *params)
        if row is not None:
            row["embedding"] = await ops.scalar(
                "SELECT TO_BASE64(embedding) FROM memory_embeddings WHERE memory_id = ? FOR UPDATE", row["id"]
            )
        return row
    columns = await ops.fetchall(
        "SELECT COLUMN_NAME AS column_name, DATA_TYPE AS data_type FROM information_schema.columns "
        "WHERE table_schema = DATABASE() AND table_name = 'memories' ORDER BY ordinal_position"
    )
    items: list[str] = []
    for column in columns:
        name = str(column["column_name"])
        if not _COLUMN_NAME.fullmatch(name):
            raise RuntimeError("unexpected column name in the memories table")
        if str(column["data_type"]).lower() == "vector":
            items.append(f"TO_BASE64(`{name}`) AS `{name}`")
        else:
            items.append(f"`{name}`")
    if not items:
        return None
    return await ops.fetchone("SELECT " + ", ".join(items) + " FROM memories " + tail, *params)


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


def _table_fence(table: str) -> str:
    """The replica exclusion for one deletion-scope table.

    ``memories`` carries the marker itself; a version row follows its memory.
    The audit, the sweeps, the restore and the verification counts all use
    this, so they agree on the rows a request covers. That holds for a request
    whose target is the owner of the replicas (the federation identity) too:
    it covers that owner's local rows and leaves every replica, with its
    versions, branches and archive entry, to the source peer.
    """
    if table == "memories":
        return _replica_fence()
    if table == "memory_versions" and _replica_fence():
        return (
            " AND NOT EXISTS (SELECT 1 FROM memories rm WHERE rm.id = memory_versions.memory_id "
            "AND rm.federation_source IS NOT NULL)"
        )
    return ""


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
                f"SELECT COUNT(*) FROM {table} WHERE {_scope(owner_col)} AND deleted_at IS NULL{_table_fence(table)}",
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
                f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}{_table_fence(parent)}) "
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
    from mnemos.persistence.identity_lock import lock_memory_identities

    await lock_memory_identities(ops.tx, None, dialect=ops.dialect)
    counts: dict[str, int] = {}
    await _audit_scope(ops, user_id, namespace, "deleted_at IS NULL", "delete")
    if records is not None:
        current = " LOCK IN SHARE MODE" if ops.dialect == "mysql" else ""
        sources = await ops.fetchall(
            f"SELECT id FROM memories WHERE {_scope('owner_id')} AND deleted_at IS NULL{_replica_fence()} "
            f"AND EXISTS (SELECT 1 FROM pinakes_record_sources p WHERE p.source_memory_id = memories.id{current})"
            f"{current}",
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
        fence = _table_fence(table)
        tracked = await _soft_delete_for_federation(ops, table, user_id, namespace, at, include_replicas=not fence)
        counts[table] = tracked if tracked is not None else await ops.execute(
            f"UPDATE {table} SET deleted_at = ? WHERE {_scope(owner_col)} AND deleted_at IS NULL{fence}",
            at,
            user_id,
            namespace,
            namespace,
        )
    for table, fk, parent, parent_id, owner_col in _RELATED_TABLES:
        counts[table] = await ops.execute(
            f"UPDATE {table} SET deleted_at = ? WHERE {fk} IN "
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}{_table_fence(parent)}) AND deleted_at IS NULL",
            at,
            user_id,
            namespace,
            namespace,
        )
    return counts


def row_lock(ops: _Ops) -> str:
    """Hold selected rows until the transaction ends."""
    return {"sqlite": "", "db2": " WITH RS USE AND KEEP UPDATE LOCKS"}.get(ops.dialect, " FOR UPDATE")


async def _audit_scope(ops, user_id, namespace, predicate, op, *extra, include_replicas=False):
    """Audit the memories a sweep is about to change, and only those."""
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if not audit_chain_enabled():
        return
    from mnemos.audit.route_helper import write_transaction_audit

    # Lock rows before signing, so an intervening writer cannot change the
    # payload between its audit snapshot and the destructive mutation.
    suffix = row_lock(ops)
    embedding = audit_embedding_select(ops)
    rows = await ops.fetchall(
        f"SELECT id, content, category, subcategory, metadata, {embedding}, "
        f"owner_id, namespace, permission_mode FROM memories WHERE {_scope('owner_id')} "
        f"AND {predicate}{'' if include_replicas else _replica_fence()}" + suffix,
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
    memories: Any = None,
) -> dict[str, int]:
    """Restore only rows changed by the matching soft-delete sweep."""
    from mnemos.persistence.identity_lock import lock_memory_identities

    ops = _Ops(tx, transaction_dialect(tx))
    # An import can restore a deletion record for an id while it is absent.
    # Serialize the return of the whole sweep before selecting its rows.
    await lock_memory_identities(tx, None, dialect=ops.dialect)
    counts: dict[str, int] = {}
    scope = _scope("owner_id") + " AND deleted_at = ?" + _table_fence("memories")
    params = (user_id, namespace, namespace, soft_deleted_at)
    returning = await ops.fetchall("SELECT id, archived_at FROM memories WHERE " + scope + row_lock(ops), *params)
    await nats_events.track_federation_memory_changes(tx, (row["id"] for row in returning))
    forget = getattr(memories, "forget_foreign_vectors", None)
    if forget is not None:
        await forget(tx, [str(row["id"]) for row in returning if row["archived_at"] is None])
    counts["memories"] = 0
    for start in range(0, len(returning), 200):
        ids = [row["id"] for row in returning[start : start + 200]]
        selected = " AND id IN (" + ", ".join("?" for _ in ids) + ")"
        await _audit_scope(ops, user_id, namespace, "deleted_at = ?" + selected, "update", soft_deleted_at, *ids)
        changed = await ops.execute("UPDATE memories SET deleted_at = NULL WHERE " + scope + selected, *params, *ids)
        if changed != len(ids):
            raise RuntimeError("memory restore scope changed")
        counts["memories"] += changed
    for table, owner_col in _OWNER_TABLES:
        if table == "memories":
            continue
        fence = _table_fence(table)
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
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}{_table_fence(parent)}) AND deleted_at = ?",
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
    from mnemos.persistence.identity_lock import lock_memory_identities

    if ops.dialect == "db2":
        from mnemos.persistence.db2 import require_deletion_log_times

        await require_deletion_log_times(ops.tx)
    await lock_memory_identities(ops.tx, None, dialect=ops.dialect)
    await _audit_scope(ops, user_id, namespace, "deleted_at IS NOT NULL", "delete")
    from mnemos.persistence.memory_references import release_references_to_swept

    # Before history is switched off below: memories that stay keep theirs.
    await release_references_to_swept(ops, user_id, namespace)
    if ops.dialect == "postgres":
        # Match the native Postgres hard-delete path: prevent the version
        # snapshot trigger from preserving rows being irreversibly erased.
        await ops.execute("SET LOCAL mnemos.suppress_version_snapshot = '1'")
    memories = await ops.fetchall(
        f"SELECT id, content, owner_id, namespace, metadata FROM memories WHERE {_scope('owner_id')} "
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
    from mnemos.persistence.memory_references import VAULT_DELETION_SOURCE, vault_designated_ids

    designated = await vault_designated_ids(ops, memories)
    for memory in memories:
        source = request.get("source") or ["deletion_request_worker", str(request["id"])]
        if str(memory["id"]) in designated:
            source = [*source, VAULT_DELETION_SOURCE]
        source_value = list(source) if ops.dialect == "postgres" else json.dumps(source)
        values = (
            memory["id"],
            CONTENT_NOT_RECORDED,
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
                f"INSERT INTO deletion_log ({columns}, status, executed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                *values,
                "completed",
                datetime.now(timezone.utc),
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
            f"(SELECT {parent_id} FROM {parent} WHERE {_scope(owner_col)}{_table_fence(parent)}) AND deleted_at IS NOT NULL",
            user_id,
            namespace,
            namespace,
        )
    counts["memory_archive"] = await ops.execute(
        "DELETE FROM memory_archive WHERE id IN "
        f"(SELECT id FROM memories WHERE {_scope('owner_id')} AND deleted_at IS NOT NULL{_replica_fence()})",
        user_id,
        namespace,
        namespace,
    )
    if ops.dialect == "sqlite" and memories:
        from mnemos.persistence.sqlite import _drop_native_vectors, _native_index_complete

        was_complete = await _native_index_complete(ops.conn)
    for table, owner_col in _OWNER_TABLES:
        # F-3: never hard-delete a replica; it would have to be re-seeded.
        fence = _table_fence(table)
        counts[table] = await ops.execute(
            f"DELETE FROM {table} WHERE {_scope(owner_col)} AND deleted_at IS NOT NULL{fence}",
            user_id,
            namespace,
            namespace,
        )
    if ops.dialect == "sqlite" and memories:
        await _drop_native_vectors(ops.conn, [row["id"] for row in memories], was_complete=was_complete)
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
            row = await select_memory_row(
                ops,
                "WHERE id = ? AND deleted_at IS NULL AND archived_at IS NULL"
                + (" FOR UPDATE" if dialect == "mysql" else ""),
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
                    original_size, len(compressed),
                    ARCHIVE_SCHEMA_VERSION,
                )
            now = datetime.now(timezone.utc)
            await nats_events.track_federation_memory_changes(tx, [row["id"]])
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


async def _soft_delete_for_federation(
    ops: _Ops, table: str, user_id: str, namespace: str | None, at: datetime, *, include_replicas: bool,
) -> int | None:
    """For direct federation, update the exact rows whose prior scope was recorded."""
    if table != "memories" or ops.dialect != "postgres" or not nats_events.federation_nats_enabled():
        return None
    affected = await ops.fetchall(
        "SELECT id FROM memories WHERE owner_id = ? AND (? IS NULL OR namespace = ?) "
        "AND deleted_at IS NULL AND (? OR federation_source IS NULL) ORDER BY id FOR UPDATE",
        user_id, namespace, namespace, include_replicas,
    )
    ids = [row["id"] for row in affected]
    await nats_events.track_federation_memory_changes(ops.tx, ids)
    return await ops.execute("UPDATE memories SET deleted_at = ? WHERE id = ANY(?::text[])", at, ids)
