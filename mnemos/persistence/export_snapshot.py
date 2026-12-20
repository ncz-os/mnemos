"""Resumable MPF v0.3 export-snapshot storage adapter (persistence layer).

Implements :class:`mnemos.persistence.base.ExportSnapshotRepository` — one
body serving all six shipped engines. The dialect is resolved from the
:class:`~mnemos.persistence.base.Transaction` handle and statements are
written once in the neutral ``?`` template, rendered per engine by
:class:`~mnemos.persistence.worker_lifecycle._Ops` (``$N`` for asyncpg,
``%s`` for the MySQL family, ``:N`` for Oracle/Db2, positional ``?`` for
SQLite). No caller writes a placeholder style and no pool is touched: every
method runs on the caller's transaction, so the snapshot write commits or
rolls back with the calling operation.

Storage shape: the backend's existing ``state`` key/value table
(``owner_id="export"``, ``namespace="snapshots"``, key
``"export-snapshot:<snapshot_id>"``). The JSON document carries ``expires_at``
inside the value because the ``state`` schema has no TTL column that is
portable across the six engines. ``list_namespace`` enumerates candidates
for the purge pass; expiry comparison happens in Python on the parsed
document so no engine-specific date arithmetic is needed.
"""

from __future__ import annotations

import json
from typing import Any

from mnemos.persistence.base import ExportSnapshotRepository as _ExportSnapshotABC
from mnemos.persistence.base import Transaction
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

EXPORT_SNAPSHOT_SCOPE = ("export", "snapshots")
_EXPORT_SNAPSHOT_OWNER, _EXPORT_SNAPSHOT_NAMESPACE = EXPORT_SNAPSHOT_SCOPE
_EXPORT_SNAPSHOT_PREFIX = "export-snapshot:"


def snapshot_key(snapshot_id: str) -> str:
    """Return the ``state`` key for one export snapshot."""
    return f"{_EXPORT_SNAPSHOT_PREFIX}{snapshot_id}"


def _key_col(dialect: str) -> str:
    """Return the dialect-correct identifier for the ``state.key`` column.

    ``key`` is a reserved word in the whole MySQL family — MySQL AND
    MariaDB share the same reserved-word rules — so every statement that
    names the column there must backtick it — the store upsert does, and so
    must the reads/deletes/purge below or they raise a SQL syntax error on
    the MySQL family. ``transaction_dialect`` normalises ``mariadb`` to
    ``mysql``, but the helper accepts the raw family names too so a caller
    that passes a backend-native dialect string never lands on the unquoted
    branch. The neutral ``?`` template renders per engine via
    :class:`~mnemos.persistence.worker_lifecycle._Ops`, so quoting the column
    is safe across all six dialects (Oracle and Db2 are case-insensitive on
    unquoted identifiers, hence lowercase is fine).
    """
    return "`key`" if dialect in {"mysql", "mariadb"} else "key"


def _key_alias(dialect: str) -> str:
    """Return the SELECT-list alias that pins the result-set column name to
    ``key`` on every dialect.

    The MySQL family needs the alias QUOTED (``AS `key````, backticks being
    its identifier quotes); the other four engines take the bare ``AS key``
    (backticks are MySQL-family syntax and a syntax error elsewhere). The
    alias exists so a driver that preserves the quoted source identifier
    still hands the row back under the stable name ``key``.
    """
    return "AS `key`" if dialect in {"mysql", "mariadb"} else "AS key"


class ExportSnapshotAdapter(_ExportSnapshotABC):
    """State-table export-snapshot store shared by all six backends."""

    backend_name: str = "export-snapshot"

    async def store_snapshot(self, tx: Transaction, *, snapshot_id: str, document: str) -> None:
        ops = _Ops(tx, transaction_dialect(tx))
        # Matches the per-engine state upsert shape (INSERT-or-update on the
        # (owner_id, namespace, key) row key). The conflict clause differs
        # per dialect, like the PINAKES first-write path: Postgres/SQLite use
        # ON CONFLICT on the row key, the MySQL family uses ON DUPLICATE KEY
        # UPDATE, and Oracle/Db2 use an UPDATE-then-INSERT guarded by rowcount.
        if ops.dialect == "postgres":
            await ops.execute(
                "INSERT INTO state (owner_id, namespace, key, value, updated)"
                " VALUES (?, ?, ?, ?, NOW())"
                " ON CONFLICT (owner_id, namespace, key) DO UPDATE SET"
                " value = EXCLUDED.value, updated = NOW(),"
                " version = state.version + 1, deleted_at = NULL"
                " WHERE state.deleted_at IS NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
                document,
            )
            return
        if ops.dialect == "sqlite":
            await ops.execute(
                "INSERT INTO state (owner_id, namespace, key, value, updated)"
                " VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)"
                " ON CONFLICT (owner_id, namespace, key) DO UPDATE SET"
                " value = excluded.value, updated = CURRENT_TIMESTAMP,"
                " version = state.version + 1"
                " WHERE state.deleted_at IS NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
                document,
            )
            return
        if ops.dialect == "mysql":
            await ops.execute(
                "INSERT INTO state (owner_id, namespace, `key`, value, updated)"
                " VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP(6))"
                " ON DUPLICATE KEY UPDATE value = VALUES(value),"
                " updated = CURRENT_TIMESTAMP(6),"
                " version = version + 1, deleted_at = NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
                document,
            )
            return
        # Oracle and Db2 share the UPDATE-then-INSERT shape but not the
        # clock function: Oracle uses SYSTIMESTAMP, Db2 uses CURRENT TIMESTAMP.
        now_expr = "CURRENT TIMESTAMP" if ops.dialect == "db2" else "SYSTIMESTAMP"
        key_col = _key_col(ops.dialect)
        updated = await ops.execute(
            f"UPDATE state SET value = ?, updated = {now_expr},"
            f" version = version + 1, deleted_at = NULL"
            f" WHERE owner_id = ? AND namespace = ? AND {key_col} = ?"
            " AND deleted_at IS NULL",
            document,
            _EXPORT_SNAPSHOT_OWNER,
            _EXPORT_SNAPSHOT_NAMESPACE,
            snapshot_key(snapshot_id),
        )
        if not updated and ops.dialect == "db2":
            await ops.execute(
                "INSERT INTO state (owner_id, namespace, key, value, updated, version)"
                " VALUES (?, ?, ?, ?, CURRENT TIMESTAMP, 1)",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
                document,
            )
        elif not updated:
            await ops.execute(
                "INSERT INTO state (owner_id, namespace, key, value, updated, version)"
                " VALUES (?, ?, ?, ?, SYSTIMESTAMP, 1)",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
                document,
            )

    async def load_snapshot(self, tx: Transaction, *, snapshot_id: str) -> Any | None:
        ops = _Ops(tx, transaction_dialect(tx))
        # Oracle/Db2 match their own state repositories (TO_CHAR(adapted)),
        # so the read shape is identical to what those engines already serve.
        updated_expr = "TO_CHAR(updated) AS updated" if ops.dialect in {"oracle", "db2"} else "updated"
        # The projection ALIASES the (possibly quoted) key column back to the
        # stable name ``key`` so every dialect hands the row back with the
        # same field name — a driver that preserves the backtick-quoted
        # identifier on MySQL/MariaDB must not rename the column in the
        # result set.
        key_col = _key_col(ops.dialect)
        row = await ops.fetchone(
            f"SELECT {key_col} {_key_alias(ops.dialect)}, value, {updated_expr}, version, owner_id, namespace FROM state"
            f" WHERE owner_id = ? AND namespace = ? AND {key_col} = ?"
            " AND deleted_at IS NULL",
            _EXPORT_SNAPSHOT_OWNER,
            _EXPORT_SNAPSHOT_NAMESPACE,
            snapshot_key(snapshot_id),
        )
        return row

    async def delete_snapshot(self, tx: Transaction, *, snapshot_id: str) -> bool:
        ops = _Ops(tx, transaction_dialect(tx))
        return (
            await ops.execute(
                "DELETE FROM state"
                f" WHERE owner_id = ? AND namespace = ? AND {_key_col(ops.dialect)} = ?"
                " AND deleted_at IS NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                snapshot_key(snapshot_id),
            )
            > 0
        )

    async def purge_expired(self, tx: Transaction, *, now_iso: str, keep_newest: int) -> int:
        ops = _Ops(tx, transaction_dialect(tx))
        updated_expr = "TO_CHAR(updated) AS updated" if ops.dialect in {"oracle", "db2"} else "updated"
        # Same stable-alias projection as load_snapshot: the row must come
        # back with a ``key`` field on every dialect, quoted or not.
        key_col = _key_col(ops.dialect)
        # Note: This method reads and JSON-parses every snapshot document to
        # determine expiration. For very large deployments this could be
        # expensive (hundreds of multi-megabyte documents). The review
        # finding suggested storing expires_at in a separate state row or
        # comparing key prefixes to avoid this cost. For now, the cost is
        # acceptable because: (1) the sweep runs outside the store
        # transaction, (2) retention sweeps are infrequent (on open and
        # startup), and (3) the alternative (separate expires_at rows) would
        # require a schema change and dual-write coordination. A future
        # optimization could add a small expires_at state row per snapshot.
        rows = await ops.fetchall(
            f"SELECT {key_col} {_key_alias(ops.dialect)}, value, {updated_expr}, version, owner_id, namespace FROM state"
            f" WHERE owner_id = ? AND namespace = ?"
            f" AND deleted_at IS NULL ORDER BY {key_col}",
            _EXPORT_SNAPSHOT_OWNER,
            _EXPORT_SNAPSHOT_NAMESPACE,
        )
        expired_keys: list[str] = []
        live_keys: list[str] = []
        for row in rows:
            try:
                document = json.loads(row.get("value") or "{}")
            except (ValueError, AttributeError):
                expired_keys.append(str(row.get("key")))
                continue
            expires_at = document.get("expires_at")
            if not isinstance(expires_at, str) or expires_at <= now_iso:
                expired_keys.append(str(row.get("key")))
            else:
                live_keys.append(str(row.get("key")))
        removed = 0
        for key in expired_keys:
            removed += await ops.execute(
                "DELETE FROM state"
                f" WHERE owner_id = ? AND namespace = ? AND {key_col} = ?"
                " AND deleted_at IS NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                key,
            )
        # Retention bound: keep at most keep_newest live rows — the newest
        # by key order (keys embed a timestamp prefix, see the domain layer).
        keep = max(0, int(keep_newest))
        overflow = live_keys[: max(0, len(live_keys) - keep)]
        for key in overflow:
            removed += await ops.execute(
                "DELETE FROM state"
                f" WHERE owner_id = ? AND namespace = ? AND {key_col} = ?"
                " AND deleted_at IS NULL",
                _EXPORT_SNAPSHOT_OWNER,
                _EXPORT_SNAPSHOT_NAMESPACE,
                key,
            )
        return removed
