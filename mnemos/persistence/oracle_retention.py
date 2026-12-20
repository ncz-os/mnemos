"""Bounded retention for the Oracle / Db2 engines.

Same contract as the SQLite reference
(:mod:`mnemos.persistence.sqlite_retention`): oldest-first, batch-limited,
with the shared safety floors (terminal webhook attempts only, no live
leases, superseded attempts only, unexpired OAuth tokens kept, and the
replay/dedup horizon as a floor for both log tables).

Dialect notes, all read off the live schema rather than guessed:

* Binds are named ``:name`` on Oracle (python-oracledb convention). Db2
  routes through the same statements: :class:`_Db2AsyncCursor.execute`
  rewrites ``:name`` binds to positional ``?`` binds at query time, so
  the Oracle spelling runs unchanged there.
* Timestamps bind as ``datetime`` values. Oracle compares them against
  ``TIMESTAMP WITH TIME ZONE`` columns; a naive value is the caller's
  UTC wall-clock and an aware value is converted to UTC first.
* Oracle has no ``LIMIT`` on DELETE; the bounded delete stages the
  ordered keys with ``FETCH FIRST :batch_size ROWS ONLY`` — the same
  idiom the Oracle duplicate-backfill path in this backend already uses.
* ``nats_dispatch_log`` has no ``id`` column; its key is the composite
  ``(event_id, subject)``.
* ``oauth_mcp_tokens`` really exists on this engine; retention deletes
  only rows whose ``expires_at`` is at or before the policy cutoff.

Db2 reuses this implementation unchanged (``Db2Backend`` extends
``OracleBackend``): the module exposes a ``Db2RetentionRepository``
alias so the facade reads naturally.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.core.webhook_constants import TERMINAL_DELIVERY_STATUSES
from mnemos.persistence.oracle_helpers import _call, _conn_from_tx
from mnemos.persistence.oracle_model_registry import _CursorScope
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


def _bind_ts(value: datetime) -> datetime:
    """Render a clock value for a ``TIMESTAMP WITH TIME ZONE`` comparison."""
    if value.tzinfo is not None:
        return value.astimezone(timezone.utc)
    return value


def _replay_floor(now: datetime) -> datetime:
    """Earliest instant that the replay/dedup horizon still protects."""
    return now - timedelta(seconds=REPLAY_HORIZON_SECONDS)


def _policy_cutoff(now: datetime, max_age_seconds: int) -> datetime:
    return now - timedelta(seconds=max_age_seconds)


class OracleRetentionRepository(RetentionRepository):
    """Bounded, oldest-first retention over the real Oracle/Db2 schema."""

    def __init__(self, backend: Any) -> None:
        self._backend = backend

    async def _run_with_tx(self, func):  # type: ignore[no-untyped-def]
        async with self._backend.transactional() as tx:
            return await func(tx)

    async def _scalar(self, conn: Any, sql: str, params: dict[str, Any]) -> int:
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, sql, params)
            row = await _call(cursor.fetchone)
        finally:
            await _call(cursor.close)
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
        params: dict[str, Any],
        order_by: str,
        batch_size: int,
    ) -> tuple[int, int]:
        """Delete the oldest matching rows by single-column ``id`` key."""
        table = validated_identifier(table, what="retention table")
        order_by = validated_identifier(order_by, what="retention order column")
        delete_sql = (
            f"DELETE FROM {table} WHERE id IN "
            f"(SELECT id FROM {table} WHERE {where} "
            f"ORDER BY {order_by} ASC FETCH FIRST :batch_size ROWS ONLY)"
        )
        cursor = await _call(conn.cursor)
        try:
            await _call(cursor.execute, delete_sql, {**params, "batch_size": int(batch_size)})
            deleted = int(getattr(cursor, "rowcount", 0) or 0)
        finally:
            await _call(cursor.close)
        remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE {where}", params)
        return deleted, remaining

    # ------------------------------------------------------------------ tables

    async def retain_federation_sync_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        # The replay/dedup horizon is a floor: never delete anything newer
        # than it, even when the policy window is shorter.
        cutoff = min(_policy_cutoff(now, policy.max_age_seconds), _replay_floor(now))
        params = {"cutoff": _bind_ts(cutoff)}

        async def _inner(tx: Any) -> RetentionResult:
            conn = _conn_from_tx(tx)
            deleted, remaining = await self._bounded_delete_by_id(
                conn=conn,
                table=_FEDERATION_TABLE,
                where="started_at < :cutoff",
                params=params,
                order_by="started_at",
                batch_size=policy.batch_size,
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
        status_params = {f"status{i}": value for i, value in enumerate(terminal)}
        placeholders = ",".join(f":status{i}" for i in range(len(terminal)))
        cutoff = _bind_ts(_policy_cutoff(now, policy.max_age_seconds))
        now_bound = _bind_ts(now)
        # Floors, all of which must hold for a row to be deletable:
        # terminal status, terminal transition older than the policy window,
        # no live lease (compared against `now`, not the cutoff), and
        # superseded so the retry chain cannot still replay the attempt.
        where = (
            f"status IN ({placeholders})"
            " AND status_updated_at < :cutoff"
            " AND (lease_expires_at IS NULL OR lease_expires_at <= :now)"
            " AND superseded = 1"
        )
        params: dict[str, Any] = {**status_params, "cutoff": cutoff, "now": now_bound}

        async def _inner(tx: Any) -> RetentionResult:
            conn = _conn_from_tx(tx)
            deleted, remaining = await self._bounded_delete_by_id(
                conn=conn,
                table=_WEBHOOK_TABLE,
                where=where,
                params=params,
                order_by="status_updated_at",
                batch_size=policy.batch_size,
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
        params = {"cutoff": _bind_ts(cutoff)}
        where = "dispatched_at < :cutoff"

        async def _inner(tx: Any) -> RetentionResult:
            conn = _conn_from_tx(tx)
            # No `id` column on this table: the composite (event_id, subject)
            # key is staged directly.
            delete_sql = (
                f"DELETE FROM {_NATS_TABLE} WHERE (event_id, subject) IN "
                f"(SELECT event_id, subject FROM {_NATS_TABLE} WHERE {where} "
                f"ORDER BY dispatched_at ASC FETCH FIRST :batch_size ROWS ONLY)"
            )
            async with _CursorScope(tx) as cursor:
                await _call(cursor.execute, delete_sql, {**params, "batch_size": int(policy.batch_size)})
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
        cutoff = _bind_ts(_policy_cutoff(now, policy.max_age_seconds))
        params: dict[str, Any] = {"cutoff": cutoff}
        where = "expires_at <= :cutoff"

        async def _inner(tx: Any) -> RetentionResult:
            conn = _conn_from_tx(tx)
            # oauth_mcp_tokens uses jti as the primary key, not id.
            # Build a custom bounded delete using jti instead of id.
            delete_sql = (
                f"DELETE FROM {_OAUTH_TABLE} WHERE jti IN "
                f"(SELECT jti FROM {_OAUTH_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC FETCH FIRST :batch_size ROWS ONLY)"
            )
            async with _CursorScope(tx) as cursor:
                await _call(cursor.execute, delete_sql, {**params, "batch_size": int(policy.batch_size)})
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
        # The nonce columns are canonical-text instants on this engine too, so
        # the cutoff binds as canonical text and compares as text, exactly
        # like ``prune_nonces``. The bound is ``expires_at`` and strict: a row
        # whose expiry equals the cutoff stays inside its window. Oracle has
        # no ``LIMIT`` on DELETE; the ordered pairs stage with ``FETCH FIRST``.
        cutoff = _policy_cutoff(now, policy.max_age_seconds)
        aware = cutoff if cutoff.tzinfo is not None else cutoff.replace(tzinfo=timezone.utc)
        cutoff_text = aware.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        params: dict[str, Any] = {"cutoff": cutoff_text}
        where = "expires_at < :cutoff"

        async def _inner(tx: Any) -> RetentionResult:
            conn = _conn_from_tx(tx)
            delete_sql = (
                f"DELETE FROM {_AGENT_NONCE_TABLE} WHERE (agent_id, nonce) IN "
                f"(SELECT agent_id, nonce FROM {_AGENT_NONCE_TABLE} WHERE {where} "
                f"ORDER BY expires_at ASC FETCH FIRST :batch_size ROWS ONLY)"
            )
            async with _CursorScope(tx) as cursor:
                await _call(cursor.execute, delete_sql, {**params, "batch_size": int(policy.batch_size)})
                deleted = int(getattr(cursor, "rowcount", 0) or 0)
            remaining = await self._scalar(conn, f"SELECT COUNT(*) FROM {_AGENT_NONCE_TABLE} WHERE {where}", params)
            return RetentionResult(
                table=_AGENT_NONCE_TABLE,
                deleted=deleted,
                remaining_candidates=remaining,
                more=remaining > 0,
            )

        return await self._run_with_tx(_inner)


class Db2RetentionRepository(OracleRetentionRepository):
    """Db2 shares the Oracle retention SQL unchanged (cursor rewrites binds)."""
