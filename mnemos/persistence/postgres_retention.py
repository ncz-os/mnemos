"""Bounded retention for the Postgres engine.

Same contract as the SQLite reference
(:mod:`mnemos.persistence.sqlite_retention`): oldest-first, batch-limited,
with the shared safety floors (terminal webhook attempts only, no live
leases, superseded attempts only, unexpired OAuth tokens kept, and the
replay/dedup horizon as a floor for both log tables).

Dialect notes, all read off the live schema rather than guessed:

* Binds are positional ``$n`` (asyncpg convention); every value travels
  as data, never formatted into the SQL.
* Timestamps bind as tz-aware ``datetime`` values against the
  ``TIMESTAMPTZ`` columns (``started_at``, ``dispatched_at``,
  ``status_updated_at``, ``lease_expires_at``, ``expires_at``).
* ``nats_dispatch_log`` has no ``id`` column; its key is the composite
  ``(event_id, subject)`` and the bounded delete stages the ordered
  pairs directly.
* ``oauth_mcp_tokens`` really exists on this engine; retention deletes
  only rows whose ``expires_at`` is at or before the policy cutoff.

The count and the delete of each method share one predicate (including
the safety floors), so ``deleted + remaining_candidates`` is the number
of rows that were eligible before the call.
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


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _replay_floor(now: datetime) -> datetime:
    """Earliest instant that the replay/dedup horizon still protects."""
    return now - timedelta(seconds=REPLAY_HORIZON_SECONDS)


def _policy_cutoff(now: datetime, max_age_seconds: int) -> datetime:
    return now - timedelta(seconds=max_age_seconds)


def _pg_count(result: str | None) -> int:
    if not result:
        return 0
    try:
        return int(str(result).rsplit(" ", 1)[-1])
    except (IndexError, ValueError):
        return 0


class PostgresRetentionRepository(RetentionRepository):
    """Bounded, oldest-first retention over the real Postgres schema."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def _run_with_tx(self, func):  # type: ignore[no-untyped-def]
        async with self._backend.transactional() as tx:
            return await func(tx)

    @staticmethod
    def _conn(tx: Any) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise TypeError("Postgres retention requires a transaction with .conn")
        return conn

    async def _scalar(self, conn: Any, sql: str, params: Sequence[Any]) -> int:
        row = await conn.fetchrow(sql, *params)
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
        limit_ph = f"${len(params) + 1}"
        delete_sql = (
            f"DELETE FROM {table} WHERE id IN "
            f"(SELECT id FROM {table} WHERE {where} "
            f"ORDER BY {order_by} ASC LIMIT {limit_ph})"
        )
        result = await conn.execute(delete_sql, *params, policy.batch_size)
        deleted = _pg_count(result)
        remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE {where}", params)
        return deleted, remaining

    # ------------------------------------------------------------------ tables

    async def retain_federation_sync_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The replay/dedup horizon is a floor: never delete anything newer
        # than it, even when the policy window is shorter.
        cutoff = min(_policy_cutoff(now, policy.max_age_seconds), _replay_floor(now))
        params = (_aware_utc(cutoff),)

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            deleted, remaining = await self._bounded_delete_by_id(
                conn=conn,
                table=_FEDERATION_TABLE,
                where="started_at < $1",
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
        placeholders = ",".join(f"${i + 1}" for i in range(len(terminal)))
        cutoff = _aware_utc(_policy_cutoff(now, policy.max_age_seconds))
        now_aware = _aware_utc(now)
        # Floors, all of which must hold for a row to be deletable:
        # terminal status, terminal transition older than the policy window,
        # no live lease (compared against `now`, not the cutoff), and
        # superseded so the retry chain cannot still replay the attempt.
        offset = len(terminal)
        where = (
            f"status IN ({placeholders})"
            f" AND status_updated_at < ${offset + 1}"
            f" AND (lease_expires_at IS NULL OR lease_expires_at <= ${offset + 2})"
            " AND superseded = TRUE"
        )
        params: tuple[Any, ...] = (*terminal, cutoff, now_aware)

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
        params: tuple[Any, ...] = (_aware_utc(cutoff),)
        where = "dispatched_at < $1"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # No `id` column on this table: the composite (event_id, subject)
            # key is staged directly.
            delete_sql = (
                f"DELETE FROM {_NATS_TABLE} WHERE (event_id, subject) IN "
                f"(SELECT event_id, subject FROM {_NATS_TABLE} WHERE {where} "
                f"ORDER BY dispatched_at ASC LIMIT $2)"
            )
            # asyncpg accepts a single sequence of positional params; build an
            # explicit tuple so a future caller cannot pass a scalar that would
            # be iterated by *params.
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            result = await conn.execute(delete_sql, *delete_params)
            deleted = _pg_count(result)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_NATS_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_NATS_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)

    async def retain_mcp_oauth_tokens(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        cutoff = _aware_utc(_policy_cutoff(now, policy.max_age_seconds))
        params: tuple[Any, ...] = (cutoff,)
        where = "expires_at <= $1"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # oauth_mcp_tokens uses jti as the primary key, not id.
            # Build a custom bounded delete using jti instead of id.
            limit_ph = f"${len(params) + 1}"
            delete_sql = (
                f"DELETE FROM {_OAUTH_TABLE} WHERE jti IN "
                f"(SELECT jti FROM {_OAUTH_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC LIMIT {limit_ph})"
            )
            # asyncpg accepts a single sequence of positional params; build an
            # explicit tuple so a future caller cannot pass a scalar that would
            # be iterated by *params.
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            result = await conn.execute(delete_sql, *delete_params)
            deleted = _pg_count(result)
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
        # cutoff stays inside its window.
        cutoff = _policy_cutoff(now, policy.max_age_seconds)
        aware = cutoff if cutoff.tzinfo is not None else cutoff.replace(tzinfo=timezone.utc)
        cutoff_text = aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        params: tuple[Any, ...] = (cutoff_text,)
        where = "expires_at < $1"

        async def _inner(tx: Any) -> RetentionResult:
            conn = self._conn(tx)
            # The nonce key is the composite (agent_id, nonce): stage the
            # ordered pairs directly, the same shape as the NATS arm.
            limit_ph = f"${len(params) + 1}"
            delete_sql = (
                f"DELETE FROM {_AGENT_NONCE_TABLE} WHERE (agent_id, nonce) IN "
                f"(SELECT agent_id, nonce FROM {_AGENT_NONCE_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC LIMIT {limit_ph})"
            )
            delete_params: tuple[Any, ...] = (*params, policy.batch_size)
            result = await conn.execute(delete_sql, *delete_params)
            deleted = _pg_count(result)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_AGENT_NONCE_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_AGENT_NONCE_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)
