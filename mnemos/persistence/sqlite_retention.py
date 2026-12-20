"""SQLite retention implementation.

Every statement here is written against the real SQLite schema produced by
``mnemos/db_migrations/migrations_sqlite`` — not a guessed one. The details
that matter and that a naive port from another engine gets wrong:

* ``nats_dispatch_log`` has no ``id`` and no ``created_at`` column. Its
  primary key is ``(event_id, subject)`` and its only time column is
  ``dispatched_at`` (``TEXT DEFAULT (datetime('now'))``).
* ``federation_sync_log`` time columns (``started_at``/``finished_at``/
  ``synced_at``) default to ``CURRENT_TIMESTAMP``, which is
  ``'YYYY-MM-DD HH:MM:SS'`` in UTC — a space separator, no offset. A cutoff
  rendered with ``datetime.isoformat()`` uses a ``T`` separator and would
  compare wrong lexically within a day, so every cutoff is rendered with the
  same ``strftime('%Y-%m-%d %H:%M:%S')`` shape in UTC.
* ``webhook_deliveries`` ages on ``status_updated_at`` (when the attempt became
  terminal), not ``created_at``. The terminal statuses are the dispatcher's
  own set (``succeeded``/``abandoned``), imported rather than guessed.
* There is no ``mcp_oauth_tokens`` table on SQLite. MCP OAuth persistence is
  ``oauth_mcp_*`` and lives on every engine including SQLite, but it is a
  refresh-token/signing-key store, not the short-lived token-row shape the
  other engines keep in ``mcp_oauth_tokens``. Retention of that shape therefore
  has nothing to do on SQLite and returns an empty result.

The count and the delete of each method share one predicate (including the
safety floors), so ``deleted + remaining_candidates`` is the number of rows
that were eligible before the call.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Sequence

from mnemos.core.webhook_constants import TERMINAL_DELIVERY_STATUSES
from mnemos.persistence.retention import (
    REPLAY_HORIZON_SECONDS,
    RetentionPolicy,
    RetentionRepository,
    RetentionResult,
)

_NATS_TABLE = "nats_dispatch_log"
_FEDERATION_TABLE = "federation_sync_log"
_WEBHOOK_TABLE = "webhook_deliveries"
_OAUTH_TABLE = "mcp_oauth_tokens"
_AGENT_NONCE_TABLE = "agent_identity_nonces"


def _sqlite_timestamp(value: datetime) -> str:
    """Render a datetime the way SQLite's ``CURRENT_TIMESTAMP`` renders one.

    The stored columns are naive UTC ``'YYYY-MM-DD HH:MM:SS'`` text, so both
    sides of every comparison must use that exact shape. An aware datetime is
    converted to UTC first; a naive one is already assumed UTC (which is what
    the worker passes).
    """
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _replay_floor(now: datetime) -> datetime:
    """Earliest instant that the replay/dedup horizon still protects."""
    return now - timedelta(seconds=REPLAY_HORIZON_SECONDS)


def _policy_cutoff(now: datetime, max_age_seconds: int) -> datetime:
    return now - timedelta(seconds=max_age_seconds)


def _scalar(row: Any) -> int:
    """Read the single value of a ``COUNT(*)`` row from any row shape.

    The backend installs a dict row factory, but a caller-supplied connection
    may hand back a plain tuple, so both shapes are accepted. The value is
    read by position: dict rows keep insert order, and a ``COUNT(*)`` row has
    exactly one column.
    """
    if row is None:
        return 0
    if isinstance(row, dict):
        return int(next(iter(row.values())))
    return int(row[0])


class SqliteRetentionRepository(RetentionRepository):
    """Bounded, oldest-first retention over the real SQLite schema."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def _run_with_tx(self, func):
        async with self._backend.transactional() as tx:
            return await func(tx)

    @staticmethod
    def _conn(tx: Any) -> Any:
        """Return the driver connection through the transaction accessor.

        ``SqliteTransaction.conn`` is the public accessor every SQLite
        repository uses; reaching for the private ``tx._conn`` attribute
        (as the first round did) breaks the moment the wrapper changes.
        """
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise TypeError("SQLite retention requires a transaction with .conn")
        return conn

    async def _fetch_scalar(self, conn: Any, sql: str, params: Sequence[Any]) -> int:
        cursor = await conn.execute(sql, tuple(params))
        try:
            row = await cursor.fetchone()
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await close()
        return _scalar(row)

    async def _bounded_delete(
        self,
        *,
        conn: Any,
        table: str,
        key_column: str,
        where: str,
        params: Sequence[Any],
        order_by: str,
        policy: RetentionPolicy,
    ) -> tuple[int, int]:
        """Delete the oldest matching rows, then re-count what still matches.

        Returns ``(deleted, remaining_candidates)``. ``remaining`` is measured
        by re-running the same predicate after the delete rather than by
        subtracting the delete's rowcount from a prior count: the rowcount is
        what the driver reports for the DELETE, which need not equal
        "rows that matched" if something else took the row first, and it is 0
        on drivers that do not report one. Re-counting has no such assumption
        and stays correct for any batch size, including a batch larger than
        the candidate set.

        Both statements run inside ``transactional()``, which holds the
        serialized connection under ``BEGIN IMMEDIATE`` for the whole block,
        so nothing can slip between the delete and the re-count.
        """
        count_sql = f"SELECT COUNT(*) FROM {table} WHERE {where}"

        delete_sql = f"""
            DELETE FROM {table}
            WHERE {key_column} IN (
                SELECT {key_column} FROM {table}
                WHERE {where}
                ORDER BY {order_by} ASC
                LIMIT ?
            )
        """
        cursor = await conn.execute(delete_sql, tuple(params) + (policy.batch_size,))
        try:
            deleted = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                await close()

        remaining = await self._fetch_scalar(conn, count_sql, params)
        return deleted, remaining

    # ------------------------------------------------------------------ tables

    async def retain_federation_sync_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The replay/dedup horizon is a floor: never delete anything newer than
        # it, even when the policy window is shorter.
        cutoff = min(_policy_cutoff(now, policy.max_age_seconds), _replay_floor(now))
        cutoff_str = _sqlite_timestamp(cutoff)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete(
                conn=conn,
                table=_FEDERATION_TABLE,
                key_column="id",
                where="started_at < ?",
                params=(cutoff_str,),
                order_by="started_at",
                policy=policy,
            )
            return RetentionResult(
                table=_FEDERATION_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_webhook_deliveries(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        terminal = sorted(TERMINAL_DELIVERY_STATUSES)
        placeholders = ",".join("?" for _ in terminal)
        cutoff_str = _sqlite_timestamp(_policy_cutoff(now, policy.max_age_seconds))
        now_str = _sqlite_timestamp(now)

        # Floors, all of which must hold for a row to be deletable:
        #   * terminal status (only finished attempts age out),
        #   * its terminal transition is older than the policy window,
        #   * no live lease — compared against `now`, not against the cutoff,
        #     so a lease that is still valid keeps the row regardless of age,
        #   * not superseded=0 pending replay (non-superseded rows are the live
        #     attempt the retry chain still inspects).
        where = (
            f"status IN ({placeholders})"
            " AND status_updated_at < ?"
            " AND (lease_expires_at IS NULL OR lease_expires_at <= ?)"
            " AND superseded = 1"
        )
        params: tuple[Any, ...] = (*terminal, cutoff_str, now_str)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete(
                conn=conn,
                table=_WEBHOOK_TABLE,
                key_column="id",
                where=where,
                params=params,
                order_by="status_updated_at",
                policy=policy,
            )
            return RetentionResult(
                table=_WEBHOOK_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_nats_dispatch_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        cutoff = min(_policy_cutoff(now, policy.max_age_seconds), _replay_floor(now))
        cutoff_str = _sqlite_timestamp(cutoff)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete(
                conn=conn,
                table=_NATS_TABLE,
                # The table's primary key is (event_id, subject); rowid is its
                # only stable single-column handle, and it is addressed through
                # the transaction accessor like every other SQLite repository.
                key_column="rowid",
                where="dispatched_at < ?",
                params=(cutoff_str,),
                order_by="dispatched_at",
                policy=policy,
            )
            return RetentionResult(
                table=_NATS_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_mcp_oauth_tokens(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # No ``mcp_oauth_tokens`` table exists on SQLite, so there is nothing to
        # retain: the shape the other engines store there is not part of the
        # SQLite OAuth store (``oauth_mcp_*``). Return an empty result instead of
        # inventing a table or deleting from an unrelated one.
        return RetentionResult(
            table=_OAUTH_TABLE,
            deleted=0,
            remaining_candidates=0,
            more=False,
        )

    async def retain_agent_identity_nonces(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The nonce table stores canonical-text instants (``YYYY-MM-DDTHH:MM:SS.ffffffZ``),
        # the same form ``prune_nonces`` compares as text. The bound is ``expires_at``
        # and strict: a row whose expiry equals the cutoff stays inside its window.
        # A naive ``now`` is already UTC (the worker clock); an aware one is
        # converted first, so the cutoff text is always a UTC instant.
        cutoff = _policy_cutoff(now, policy.max_age_seconds)
        aware = cutoff if cutoff.tzinfo is not None else cutoff.replace(tzinfo=timezone.utc)
        cutoff_text = aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # The nonce key is the composite (agent_id, nonce): stage the
            # ordered pairs directly, the same shape as the other engines.
            delete_sql = (
                f"DELETE FROM {_AGENT_NONCE_TABLE} WHERE (agent_id, nonce) IN ("
                f"SELECT agent_id, nonce FROM {_AGENT_NONCE_TABLE} "
                f"WHERE expires_at < ? "
                f"ORDER BY expires_at ASC LIMIT ?)"
            )
            cursor = await conn.execute(delete_sql, (cutoff_text, policy.batch_size))
            try:
                deleted = int(getattr(cursor, "rowcount", 0) or 0)
            finally:
                # Guarded close, the same form as _fetch_scalar and
                # _bounded_delete: aiosqlite cursors expose an awaitable
                # close, other drivers may not.
                close = getattr(cursor, "close", None)
                if close is not None:
                    await close()
            remaining = await self._fetch_scalar(
                conn, f"SELECT COUNT(*) FROM {_AGENT_NONCE_TABLE} WHERE expires_at < ?", (cutoff_text,)
            )
            return RetentionResult(
                table=_AGENT_NONCE_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)
