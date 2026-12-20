"""Webhook delivery lease acquisition, validation, and release (item 7).

The pre-item-7 lease module ran a hand-rolled ``UPDATE ... RETURNING``
plus multiple ``webhook_chain.*`` follow-up reads against raw asyncpg
rows. Item 7 folds the equivalent state machine into
``backend.webhooks.claim_delivery`` (cold path) and
``backend.webhooks.guard_delivery_claim`` (warm path), so this module
keeps:

1. ``_claim_remaining_send_window_seconds`` and ``_as_aware_utc`` —
   pure datetime math, untouched by the migration.
2. ``_ClaimedDelivery`` and the ``_RecordView`` adapter — they translate
   the ABC's ``WebhookDeliveryRecord`` into the subscript-style access
   the sender's HTTP pipeline still uses (``delivery["url"]``,
   ``delivery["payload"]``, etc).
3. ``_claim_delivery`` / ``_guard_preclaimed_delivery_before_send``
   that pick between the ABC route (production) and a pre-item-7 raw
   ``asyncpg`` route (test back-compat while ``test_webhook_retry_state.py``
   migrates to the ABC).

The chain-status and chain-abandon helpers this module used to
define are now the single implementations in :mod:`mnemos.webhooks.chain`
and are imported from there. The legacy raw ``asyncpg`` path in this
module therefore runs the very same helper bodies as the finalize path,
and the names stay importable from here for compatibility. The migrated
runtime does not enter the legacy code.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from mnemos.core import lifecycle as _lc  # noqa: WPS433

from . import types as webhook_types
from .chain import _CONSOLIDATED_CHAIN_HELPERS
from .chain import (
    _abandon_current_attempt_after_succeeded_chain_peer,
    _abandon_owned_attempt_after_live_successor,
    _abandon_owned_attempt_after_succeeded_chain_peer,
    _delivery_chain_lock_key,  # noqa: F401 - legacy re-export
    _has_live_successor_attempt,
    _has_succeeded_chain_attempt,
    _has_successor_attempt,
    _is_sqlite_connection,  # noqa: F401 - legacy re-export
    _load_delivery_for_claim,
    _lock_delivery_chain,
    _record_value,  # noqa: F401 - legacy re-export
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _ClaimedDelivery:
    """One claimed delivery row plus its lease token.

    Item 7: ``delivery`` is no longer an asyncpg ``Record`` — it is
    whatever the persistence backend's claim method returned. The
    sender reads it through the ``lease._RecordView`` adapter
    (subscript-style) so the existing HTTP/DNS code keeps working
    without raw DBAPI handles anywhere in the production runtime.
    """

    delivery: Any
    lease_token: str
    pre_claim_monotonic: float


def _as_mapping(record: Any) -> Mapping[str, Any]:
    """Backend-neutral view of a claimed delivery record."""
    if isinstance(record, Mapping):
        return record

    class _RecordMapping(Mapping[str, Any]):
        def __getitem__(self, key: str) -> Any:
            try:
                return getattr(record, key)
            except AttributeError as exc:
                raise KeyError(key) from exc

        def __iter__(self):  # type: ignore[no-untyped-def]
            for field in (
                "id",
                "subscription_id",
                "event_type",
                "payload",
                "payload_hash",
                "attempt_num",
                "status",
                "response_status",
                "response_body",
                "error",
                "scheduled_at",
                "delivered_at",
                "created",
                "status_updated_at",
                "superseded",
                "lease_token",
                "lease_expires_at",
                "writer_revision",
                "url",
                "secret",
                "revoked",
                "owner_id",
                "namespace",
            ):
                yield field

        def __len__(self) -> int:
            return 22

    return _RecordMapping()


class _RecordView:
    """Subscript-style proxy over ``WebhookDeliveryRecord`` (and any
    raw asyncpg-Record shape during the test migration window).

    The view stays slotted: the ABC claim path (item 7) does not mutate
    this class, it uses :class:`_ClaimedRecordView`, which carries the
    two database-clock values the claim owns.
    """

    __slots__ = ("_record",)

    def __init__(self, record: Any) -> None:
        self._record = record

    def __getitem__(self, key: str) -> Any:
        try:
            return getattr(self._record, key)
        except AttributeError as exc:
            raise KeyError(key) from exc

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and hasattr(self._record, key)

    def __iter__(self):
        return iter(_as_mapping(self._record))

    def __len__(self) -> int:
        return len(_as_mapping(self._record))


class _ClaimedRecordView(_RecordView):
    """A claimed delivery view carrying the claim's database-clock values.

    ``lease_expires_at`` and ``claim_db_now`` live on the
    ``WebhookDeliveryClaim`` wrapper, not on the ``WebhookDeliveryRecord``
    it decorates, so the ABC claim path attaches them to the view it
    hands to the sender. They get their own slotted subclass instead of
    forcing ``_RecordView`` to give up ``__slots__``: a slotted class
    rejects the assignment (AttributeError), and an unslotted one would
    have made every ABC claim on every backend a delivery crash.
    """

    __slots__ = ("claim_db_now", "lease_expires_at", "_claim")

    def __init__(self, claim: Any) -> None:
        super().__init__(claim.delivery)
        self._claim = claim

    def __getitem__(self, key: str) -> Any:
        claim_fields = {
            "url": "url",
            "secret": "secret",
            "revoked": "subscription_revoked",
            "owner_id": "owner_id",
            "namespace": "namespace",
        }
        claim_field = claim_fields.get(key)
        if claim_field is not None:
            return getattr(self._claim, claim_field)
        return super().__getitem__(key)


async def _claim_delivery(
    pool_or_backend: Any,
    delivery_id: str,
    *,
    lease_token: str,
    lease_seconds: int | None = None,
    backend: Any = None,
) -> Optional[_ClaimedDelivery]:
    """Acquire a lease for one due delivery row.

    Production path: routes through
    :meth:`backend.webhooks.claim_delivery` (Postgres / SQLite / MySQL /
    Oracle / DB2 ABC).

    Test back-compat: when no persistence backend is installed but the
    legacy ``asyncpg.Pool`` singleton is set on lifecycle, run the
    pre-item-7 hand-rolled ``UPDATE ... RETURNING`` claim — this is
    what the ``test_webhook_retry_state.py`` suite relies on while it
    migrates to the ABC over the next item or two.
    """
    if lease_seconds is None:
        lease_seconds = webhook_types.WEBHOOK_LEASE_SECONDS

    if backend is None:
        backend = _lc._persistence_backend
    if backend is not None:
        pre_claim_monotonic = time.monotonic()
        async with backend.transactional() as tx:
            claim = await backend.webhooks.claim_delivery(
                tx,
                delivery_id=delivery_id,
                lease_token=lease_token,
                lease_seconds=lease_seconds,
                max_attempts=webhook_types.MAX_ATTEMPTS,
                writer_revision=webhook_types.NEW_CODE_WRITER_REVISION,
            )
        if claim is None:
            return None
        record_view = _ClaimedRecordView(claim)
        record_view.lease_expires_at = claim.lease_expires_at  # type: ignore[attr-defined]
        record_view.claim_db_now = claim.claim_db_now  # type: ignore[attr-defined]
        return _ClaimedDelivery(
            delivery=record_view,
            lease_token=lease_token,
            pre_claim_monotonic=pre_claim_monotonic,
        )

    # F-06 slice 3: the raw-pool fallback comes through the facade accessor,
    # which returns None once any of the six persistence backends is
    # installed (the ABC owns the claim on those arms) — no direct
    # lifecycle-pool read here.
    pool = pool_or_backend or _lc.get_temporary_legacy_webhook_pool()
    if pool is None:
        raise RuntimeError(
            f"webhook delivery {delivery_id} cannot run without a supported persistence handle"
        )
    return await _legacy_claim_delivery(pool, delivery_id, lease_token=lease_token, lease_seconds=lease_seconds)


async def _guard_preclaimed_delivery_before_send(
    pool_or_backend: Any,
    delivery: Any,
    lease_token: str,
    *,
    backend: Any = None,
) -> bool:
    """Fence a recovery-preclaimed attempt.

    Production: ``backend.webhooks.guard_delivery_claim``. Test back-compat:
    legacy pre-item-7 chain path.
    """
    delivery_id = str(delivery["id"]) if hasattr(delivery, "__getitem__") else str(delivery.id)
    if backend is None:
        backend = _lc._persistence_backend
    if backend is not None:
        async with backend.transactional() as tx:
            return bool(
                await backend.webhooks.guard_delivery_claim(
                    tx,
                    delivery_id=delivery_id,
                    lease_token=lease_token,
                )
            )
    # F-06 slice 3: raw-pool fallback through the facade accessor (see
    # ``_claim_delivery`` above) — no direct lifecycle-pool read here.
    pool = pool_or_backend or _lc.get_temporary_legacy_webhook_pool()
    if pool is None:
        raise RuntimeError(
            f"webhook delivery {delivery_id} cannot run without a supported persistence handle"
        )
    return await _legacy_guard_preclaimed_delivery_before_send(pool, delivery, lease_token)


# --- legacy raw-asyncpg helpers used by test_webhook_retry_state.py --------------
# These mirror the pre-item-7 chain.sqlite-style helpers so the legacy
# test suite keeps passing. They are NOT touched by the production
# runtime; they only fire when the legacy `_pool` is set on lifecycle
# without a corresponding persistence backend. Safe to delete once the
# test suite migrates to the ABC (next item).


async def _legacy_claim_delivery(
    pool: Any,
    delivery_id: str,
    *,
    lease_token: str,
    lease_seconds: int,
) -> Optional[_ClaimedDelivery]:
    """Pre-item-7 ``asyncpg`` claim."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            delivery = await _load_delivery_for_claim(conn, delivery_id)
            if not delivery:
                return None
            await _lock_delivery_chain(conn, delivery)
            if await _has_succeeded_chain_attempt(conn, delivery, delivery_id):
                await _abandon_current_attempt_after_succeeded_chain_peer(conn, delivery_id)
                return None
            if delivery["status"] == "retrying" and await _has_successor_attempt(conn, delivery):
                await conn.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status='abandoned',
                        superseded=TRUE,
                        lease_token=NULL,
                        lease_expires_at=NULL
                    WHERE id=$1::uuid AND status='retrying' AND NOT superseded
                    """,
                    delivery_id,
                )
                return None

            pre_claim_monotonic = time.monotonic()
            claimed = await conn.fetchrow(
                """
                UPDATE webhook_deliveries d
                SET lease_token=$2::uuid,
                    lease_expires_at=claim_clock.claim_now + ($3::int * INTERVAL '1 second'),
                    status=CASE WHEN d.status = 'pending' THEN 'retrying' ELSE d.status END
                FROM webhook_subscriptions s,
                     (SELECT clock_timestamp() AS claim_now) claim_clock
                WHERE s.id = d.subscription_id
                  AND d.id=$1::uuid
                  AND d.scheduled_at <= claim_clock.claim_now
                  AND d.attempt_num <= $4
                  AND NOT d.superseded
                  AND d.status IN ('pending', 'retrying')
                  AND (d.lease_token IS NULL OR d.lease_expires_at < claim_clock.claim_now)
                  AND d.writer_revision = $5
                  AND (
                    d.status = 'pending'
                    OR (
                      d.status = 'retrying'
                      AND NOT EXISTS (
                        SELECT 1
                        FROM webhook_deliveries newer
                        WHERE newer.subscription_id = d.subscription_id
                          AND newer.event_type = d.event_type
                          AND newer.payload_hash = d.payload_hash
                          AND newer.attempt_num > d.attempt_num
                      )
                    )
                  )
                RETURNING d.id, d.subscription_id, d.event_type, d.payload,
                          d.payload_hash, d.attempt_num, d.status,
                          d.lease_expires_at, claim_clock.claim_now AS claim_db_now,
                          s.url, s.secret, s.revoked, s.owner_id, s.namespace
                """,
                delivery_id,
                lease_token,
                lease_seconds,
                webhook_types.MAX_ATTEMPTS,
                webhook_types.NEW_CODE_WRITER_REVISION,
            )
            if claimed is None:
                return None
            return _ClaimedDelivery(
                delivery=claimed,
                lease_token=lease_token,
                pre_claim_monotonic=pre_claim_monotonic,
            )


async def _legacy_guard_preclaimed_delivery_before_send(
    pool: Any,
    delivery: Any,
    lease_token: str,
) -> bool:
    """Pre-item-7 ``asyncpg`` warm-path guard."""
    delivery_id = str(delivery["id"])
    async with pool.acquire() as conn:
        async with conn.transaction():
            await _lock_delivery_chain(conn, delivery)
            if not await _preclaimed_delivery_is_live_and_owned(conn, delivery_id, lease_token):
                await _release_owned_lease_for_reclaim(conn, delivery_id, lease_token)
                return False
            if await _has_succeeded_chain_attempt(conn, delivery, delivery_id):
                await _abandon_owned_attempt_after_succeeded_chain_peer(
                    conn,
                    delivery_id,
                    lease_token,
                    webhook_types._DeliveryResult(
                        succeeded=False,
                        error="succeeded-chain-peer-before-send",
                    ),
                )
                return False
            if await _has_live_successor_attempt(conn, delivery):
                await _abandon_owned_attempt_after_live_successor(
                    conn,
                    delivery_id,
                    lease_token,
                )
                return False
            return True


async def _preclaimed_delivery_is_live_and_owned(
    conn: Any, delivery_id: str, lease_token: str
) -> bool:
    return await conn.fetchval(
        """
        SELECT EXISTS (
          SELECT 1
          FROM webhook_deliveries
          WHERE id=$1::uuid
            AND lease_token=$2::uuid
            AND lease_expires_at > clock_timestamp()
            AND status IN ('pending', 'retrying')
            AND NOT superseded
        )
        """,
        delivery_id,
        lease_token,
    )


async def _release_owned_lease_for_reclaim(
    conn: Any, delivery_id: str, lease_token: str
) -> bool:
    released = await conn.fetchrow(
        """
        UPDATE webhook_deliveries
        SET lease_token=NULL,
            lease_expires_at=NULL
        WHERE id=$1::uuid
          AND lease_token=$2::uuid
        RETURNING id, status, superseded
        """,
        delivery_id,
        lease_token,
    )
    return (
        released is not None
        and released["status"] in webhook_types.LIVE_DELIVERY_STATUSES
        and not released["superseded"]
    )


def _claim_remaining_send_window_seconds(
    delivery: Any,
    *,
    pre_claim_monotonic: float,
) -> float:
    lease_expires_at = _coerce_datetime(_read_field(delivery, "lease_expires_at"))
    claim_db_now = _coerce_datetime(_read_field(delivery, "claim_db_now"))
    db_claim_window = (lease_expires_at - claim_db_now).total_seconds()
    now_monotonic = time.monotonic()
    elapsed_since_pre_claim = max(0.0, now_monotonic - pre_claim_monotonic)
    return db_claim_window - elapsed_since_pre_claim - webhook_types.WEBHOOK_FINALIZE_BUFFER_SECONDS


def _read_field(record: Any, name: str) -> Any:
    if hasattr(record, "__getitem__") and not isinstance(record, type):
        try:
            value = record[name]
        except (KeyError, TypeError):
            value = getattr(record, name, None)
        if value is not None:
            return value
    return getattr(record, name, None)


def _coerce_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _as_aware_utc(value)
    raise TypeError(f"expected datetime, got {type(value).__name__}")


def _as_aware_utc(value: datetime) -> datetime:
    """Normalize DB timestamp values for arithmetic."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


async def _clear_stale_owned_lease_after_terminal_finalize(
    conn: Any, delivery_id: str, lease_token: str
) -> None:
    """Pre-item-7 stale-lease release used in the success-commit
    log-and-clear fallback path when the row no longer matches the
    current writer.
    """
    cleared = await conn.fetchrow(
        """
        UPDATE webhook_deliveries
        SET lease_token=NULL,
            lease_expires_at=NULL
        WHERE id=$1::uuid
          AND lease_token=$2::uuid
        RETURNING id, status, superseded
        """,
        delivery_id,
        lease_token,
    )
    if cleared is None:
        logger.warning(
            "webhook delivery %s success finalize found no live owned row; stale lease was already gone",
            delivery_id,
        )
        return
    if cleared["status"] not in webhook_types.LIVE_DELIVERY_STATUSES or cleared["superseded"]:
        logger.warning(
            "webhook delivery %s was already terminal at success finalize time; stale lease cleared",
            delivery_id,
        )
        return
    logger.warning(
        "webhook delivery %s success finalize found no live owned row; stale lease cleared",
        delivery_id,
    )


# The chain-status / chain-abandon names below are re-exports of the
# single implementations in mnemos.webhooks.chain (imported at the top
# of this module). The legacy export surface is kept unchanged: every
# name that used to be defined here stays importable from here. The
# consolidated names are spliced in from the chain module's own tuple,
# so this surface cannot drift away from the implementation.
__all__ = (
    "_claim_delivery",
    "_guard_preclaimed_delivery_before_send",
    *_CONSOLIDATED_CHAIN_HELPERS,
    "_release_owned_lease_for_reclaim",
    "_claim_remaining_send_window_seconds",
    "_as_aware_utc",
    "_ClaimedDelivery",
    "_ClaimedRecordView",
    "_RecordView",
    "_preclaimed_delivery_is_live_and_owned",
)
