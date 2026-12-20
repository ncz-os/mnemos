"""Bounded retention for the MySQL / MariaDB engines.

Same contract as the SQLite reference
(:mod:`mnemos.persistence.sqlite_retention`): oldest-first, batch-limited,
with the shared safety floors (terminal webhook attempts only, no live
leases, superseded attempts only, unexpired OAuth tokens kept, and the
replay/dedup horizon as a floor for both log tables).

Dialect notes, all read off the live schema rather than guessed:

* Placeholders are positional ``%s`` (aiomysql convention).
* Timestamps bind as naive UTC ``datetime`` values: the backend pins the
  session time zone to ``+00:00`` and the columns are ``DATETIME(6)`` /
  ``TIMESTAMP(6)``, so an aware ``now`` is converted to UTC and stripped
  of its offset before binding.
* ``nats_dispatch_log`` has no ``id`` column; its key is the composite
  ``(event_id, subject)``. MySQL forbids selecting directly from the
  table being deleted (errno 1093), so the bounded delete stages the
  ordered keys in a derived table — the same workaround the webhook
  claim path in this backend already uses.
* ``oauth_mcp_tokens`` really exists on this engine (``mcp_oauth`` DDL);
  retention deletes only rows whose ``expires_at`` is at or before the
  policy cutoff.

MariaDB reuses this implementation unchanged (``MariadbBackend`` extends
``MysqlBackend``; the aiomysql driver serves both): the module exposes a
``MariadbRetentionRepository`` alias so the facade reads naturally.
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
    validated_identifier,
)

_FEDERATION_TABLE = "federation_sync_log"
_WEBHOOK_TABLE = "webhook_deliveries"
_NATS_TABLE = "nats_dispatch_log"
_OAUTH_TABLE = "oauth_mcp_tokens"
_AGENT_NONCE_TABLE = "agent_identity_nonces"


def _naive_utc(value: datetime) -> datetime:
    """Render a clock value for a naive-UTC ``DATETIME(6)`` column."""
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _replay_floor(now: datetime) -> datetime:
    """Earliest instant that the replay/dedup horizon still protects."""
    return now - timedelta(seconds=REPLAY_HORIZON_SECONDS)


def _policy_cutoff(now: datetime, max_age_seconds: int) -> datetime:
    return now - timedelta(seconds=max_age_seconds)


class MysqlRetentionRepository(RetentionRepository):
    """Bounded, oldest-first retention over the real MySQL/MariaDB schema."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def _run_with_tx(self, func):  # type: ignore[no-untyped-def]
        async with self._backend.transactional() as tx:
            return await func(tx)

    @staticmethod
    def _conn(tx: Any) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise TypeError("MySQL retention requires a transaction with .conn")
        return conn

    async def _scalar(self, conn: Any, sql: str, params: Sequence[Any]) -> int:
        async with conn.cursor() as cursor:
            await cursor.execute(sql, tuple(params))
            row = await cursor.fetchone()
        if row is None:
            return 0
        if isinstance(row, dict):
            return int(next(iter(row.values())))
        return int(row[0])

    async def _bounded_delete_by_id(
        self,
        *,
        conn: Any,
        table: str,
        where: str,
        params: Sequence[Any],
        order_by: str,
        policy: RetentionPolicy,
    ) -> tuple[int, int]:
        """Delete the oldest matching rows by single-column ``id`` key."""
        table = validated_identifier(table, what="retention table")
        order_by = validated_identifier(order_by, what="retention order column")
        delete_sql = (
            f"DELETE FROM {table} WHERE id IN ("
            f"SELECT id FROM (SELECT id FROM {table} WHERE {where} "
            f"ORDER BY {order_by} ASC LIMIT %s) AS _retention_keys)"
        )
        async with conn.cursor() as cursor:
            await cursor.execute(delete_sql, tuple(params) + (policy.batch_size,))
            deleted = int(getattr(cursor, "rowcount", 0) or 0)
        remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE {where}", params)
        return deleted, remaining

    # ------------------------------------------------------------------ tables

    async def retain_federation_sync_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The replay/dedup horizon is a floor: never delete anything newer
        # than it, even when the policy window is shorter.
        cutoff = min(_policy_cutoff(now, policy.max_age_seconds), _replay_floor(now))
        params = (_naive_utc(cutoff),)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete_by_id(
                conn=conn,
                table=_FEDERATION_TABLE,
                where="started_at < %s",
                params=params,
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
        placeholders = ",".join(["%s"] * len(terminal))
        cutoff = _naive_utc(_policy_cutoff(now, policy.max_age_seconds))
        now_naive = _naive_utc(now)
        # Floors, all of which must hold for a row to be deletable:
        # terminal status, terminal transition older than the policy window,
        # no live lease (compared against `now`, not the cutoff), and
        # superseded so the retry chain cannot still replay the attempt.
        where = (
            f"status IN ({placeholders})"
            " AND status_updated_at < %s"
            " AND (lease_expires_at IS NULL OR lease_expires_at <= %s)"
            " AND superseded = 1"
        )
        params: tuple[Any, ...] = (*terminal, cutoff, now_naive)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete_by_id(
                conn=conn,
                table=_WEBHOOK_TABLE,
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
        params: tuple[Any, ...] = (_naive_utc(cutoff),)
        where = "dispatched_at < %s"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # No `id` column on this table: the composite (event_id, subject)
            # key is staged through a derived table (errno 1093 workaround).
            delete_sql = (
                f"DELETE FROM {_NATS_TABLE} WHERE (event_id, subject) IN ("
                f"SELECT event_id, subject FROM "
                f"(SELECT event_id, subject FROM {_NATS_TABLE} WHERE {where} "
                f"ORDER BY dispatched_at ASC LIMIT %s) AS _retention_keys)"
            )
            # Normalize params to a tuple before appending the batch size so a
            # single scalar can never be accidentally iterated by tuple().
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            async with conn.cursor() as cursor:
                await cursor.execute(delete_sql, delete_params)
                deleted = int(getattr(cursor, "rowcount", 0) or 0)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_NATS_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_NATS_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_mcp_oauth_tokens(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        cutoff = _naive_utc(_policy_cutoff(now, policy.max_age_seconds))
        params: tuple[Any, ...] = (cutoff,)
        where = "expires_at <= %s"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # oauth_mcp_tokens uses jti as the primary key, not id.
            # Build a custom bounded delete using jti instead of id.
            delete_sql = (
                f"DELETE FROM {_OAUTH_TABLE} WHERE jti IN ("
                f"SELECT jti FROM (SELECT jti FROM {_OAUTH_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC LIMIT %s) AS _retention_keys)"
            )
            # Normalize params to a tuple before appending the batch size so a
            # single scalar can never be accidentally iterated by tuple().
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            async with conn.cursor() as cursor:
                await cursor.execute(delete_sql, delete_params)
                deleted = int(getattr(cursor, "rowcount", 0) or 0)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_OAUTH_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_OAUTH_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_agent_identity_nonces(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The nonce table stores canonical-text instants, so the cutoff binds
        # as canonical text and compares as text, exactly like ``prune_nonces``.
        # The bound is ``expires_at`` and strict: a row whose expiry equals the
        # cutoff stays inside its window. MySQL forbids selecting directly from
        # the table being deleted (errno 1093), so the ordered pairs stage
        # through a derived table, the same shape as the NATS arm.
        cutoff = _policy_cutoff(now, policy.max_age_seconds)
        aware = cutoff if cutoff.tzinfo is not None else cutoff.replace(tzinfo=timezone.utc)
        cutoff_text = aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        params: tuple[Any, ...] = (cutoff_text,)
        where = "expires_at < %s"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            delete_sql = (
                f"DELETE FROM {_AGENT_NONCE_TABLE} WHERE (agent_id, nonce) IN ("
                f"SELECT agent_id, nonce FROM "
                f"(SELECT agent_id, nonce FROM {_AGENT_NONCE_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC LIMIT %s) AS _retention_keys)"
            )
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            async with conn.cursor() as cursor:
                await cursor.execute(delete_sql, delete_params)
                deleted = int(getattr(cursor, "rowcount", 0) or 0)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_AGENT_NONCE_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_AGENT_NONCE_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)


class MariadbRetentionRepository(MysqlRetentionRepository):
    """MariaDB shares the MySQL retention SQL unchanged (aiomysql serves both)."""
