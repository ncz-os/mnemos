"""NATS v0.3 consumer for webhook outbox dispatch nudges (items 7 and 9).

Item 7 type-only migration: the ``pool: asyncpg.Pool`` parameter on
``consumer_loop`` / ``handle_message`` / ``_consume_subscription`` is
renamed ``backend: Any`` because nothing in this module touches the
backend directly — it only forwards NATS nudges into the sender's
``_attempt_delivery``, which now ignores the ``pool=`` argument and
resolves the persistence backend via lifecycle.

Item 9 backend-neutral dedupe: ``_record_dispatch_once`` was a raw
``asyncpg.pool.acquire()`` round trip against the
``nats_dispatch_log`` table that was explicitly left out of item 7's
scope. Item 9 moved it onto the new
``NatsDispatchLogRepository.record_if_new`` ABC; the wrapper now
opens a real ``backend.transactional()`` and calls the ABC method,
so it works on every backend (Postgres / SQLite / MySQL / MariaDB /
Oracle / Db2).

The NATS subscribe/ack/backoff logic is byte-for-byte unchanged.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from typing import Any, Awaitable, Callable, Mapping

from mnemos.core.config import Settings, get_settings, nats_webhooks_enabled
from mnemos.core.extras import is_extra_installed
from mnemos.nats.backoff import ReconnectBackoff
from mnemos.nats.client import get_node_name
from mnemos.persistence.nats_events import WEBHOOKS_OUTBOX_SUBJECT_PREFIX

logger = logging.getLogger("mnemos.workers.webhooks_dispatch_nats_consumer")

SUBJECT = f"{WEBHOOKS_OUTBOX_SUBJECT_PREFIX}.>"
STREAM = "MNEMOS_WEBHOOKS_OUTBOX"
DURABLE = "mnemos_webhooks_outbox_dispatch"
QUEUE_ENV = "MNEMOS_NATS_WEBHOOKS_QUEUE_GROUP"


class PoisonMessageError(ValueError):
    """Message cannot be decoded into the webhook outbox event shape."""


def _enabled() -> bool:
    return nats_webhooks_enabled()


async def consumer_loop(
    backend: Any,
    *,
    settings: Settings | None = None,
    retry_seconds: float = 30.0,
    connect: Callable[[Settings], Awaitable[Any | None]] | None = None,
) -> None:
    """Consume v0.3 webhook outbox events until cancelled.

    Item 7: the previous ``pool: asyncpg.Pool`` parameter is renamed
    ``backend: Any``; the rest of the loop (subscribe / receive /
    handle / ack / drain) is byte-for-byte the same as pre-item-7
    because the migration only renames the threading parameter.
    """
    settings = settings or get_settings()
    if not _enabled():
        logger.info("webhooks outbox nats consumer disabled")
        return
    if not is_extra_installed("nats"):
        logger.info("webhooks outbox nats consumer disabled (nats extra not installed)")
        return
    if not settings.nats.url:
        logger.info("webhooks outbox nats consumer disabled (MNEMOS_NATS_URL unset)")
        return

    connect = connect or _connect
    queue_group = settings.nats.webhooks_queue_group.strip() or settings.nats.webhook_queue_group
    backoff = ReconnectBackoff(base_seconds=1.0, cap_seconds=retry_seconds)

    while True:
        nc = None
        sub = None
        try:
            connect_result = await connect(settings)
            if isinstance(connect_result, tuple) and len(connect_result) == 2:
                nc, js = connect_result
            else:
                nc, js = None, connect_result
            if js is None:
                raise RuntimeError("NATS JetStream unavailable")
            logger.info("webhooks outbox nats consumer connected subject=%s", SUBJECT)
            sub = await _subscribe(js, queue_group=queue_group)
            backoff.reset()
            sub_owned = sub
            sub = None
            try:
                await _consume_subscription(backend, sub_owned)
            finally:
                await _drain_partial(nc, [sub_owned])
                nc = None
        except asyncio.CancelledError:
            logger.info("webhooks outbox nats consumer cancelled")
            await _drain_partial(nc, [s for s in [sub] if s is not None])
            raise
        except Exception as exc:
            await _drain_partial(nc, [s for s in [sub] if s is not None])
            delay = backoff.next_delay()
            logger.warning(
                "webhooks outbox nats consumer unavailable: %s; retrying in %.1fs",
                exc,
                delay,
            )
            await asyncio.sleep(delay)


async def handle_message(
    backend: Any,
    msg: Any,
    *,
    schedule: Callable[[Awaitable[bool]], Any] | None = None,
    attempt: Callable[..., Awaitable[bool]] | None = None,
    record_dispatch: Callable[..., Awaitable[bool]] | None = None,
) -> None:
    """Record and schedule one webhook outbox event.

    Item 7 signature change: ``pool`` is renamed ``backend`` because
    the only direct DB-touching operation here — the
    ``nats_dispatch_log`` table — was originally raw ``asyncpg.pool``
    access in ``_record_dispatch_once``. Item 9 moved that dedupe onto
    the backend-neutral ``NatsDispatchLogRepository.record_if_new``
    ABC (``backend.nats_dispatch_log``), so ``_record_dispatch_once``
    now opens a real ``backend.transactional()`` and calls the ABC
    method. Tests that need to mock this function can keep using
    ``record_dispatch`` overrides.
    """
    subject = str(getattr(msg, "subject", ""))
    payload = _decode_payload(getattr(msg, "data", b""))
    _validate_payload(payload)
    if payload.get("source_node") == get_node_name():
        logger.debug("webhooks outbox skipped self-loop event subject=%s", subject)
        return

    event_id = str(payload.get("event_id") or payload["delivery_id"])
    recorder = record_dispatch or _record_dispatch_once
    if not await recorder(backend, event_id, subject):
        logger.debug("webhooks outbox duplicate event_id=%s subject=%s", event_id, subject)
        return

    delivery_id = str(payload["delivery_id"])
    attempt = attempt or _attempt_delivery
    schedule = schedule or _schedule_attempt
    if schedule(_attempt_once(delivery_id, backend, attempt)) is None:
        # The lifecycle scheduler closes the coroutine when its queue is full.
        await _attempt_once(delivery_id, backend, attempt)


async def _consume_subscription(backend: Any, sub: Any) -> None:
    while True:
        msg = None
        try:
            msg = await sub.next_msg(timeout=1)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if _is_timeout(exc):
                continue
            logger.exception("webhooks outbox nats receive error (escaping for reconnect): %s", exc)
            raise

        try:
            await handle_message(backend, msg)
        except asyncio.CancelledError:
            raise
        except PoisonMessageError as exc:
            logger.warning(
                "webhooks outbox nats poison message subject=%s detail=%s",
                getattr(msg, "subject", "?"),
                exc,
            )
            await _ack_safely(msg)
            continue
        except Exception as exc:
            logger.exception(
                "webhooks outbox nats handler error (subscription stays alive, no ack): %s",
                exc,
            )
            continue

        try:
            await _ack(msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("webhooks outbox nats ack error (escaping for reconnect): %s", exc)
            raise


async def _record_dispatch_once(backend: Any, event_id: str, subject: str) -> bool:
    """Persist a NATS dedupe row against the backend's transaction.

    Item 9: the dedupe moved onto the backend-neutral
    ``NatsDispatchLogRepository.record_if_new`` ABC; the per-call
    ``backend.acquire()`` round-trip that used to drive the raw
    ``asyncpg`` INSERT here is replaced with one round trip through
    ``backend.transactional()`` + ``backend.nats_dispatch_log.record_if_new``.
    On every backend (Postgres / SQLite / MySQL / MariaDB / Oracle / Db2)
    the dedupe primitive is the canonical ``(event_id, subject)``
    primary key on ``nats_dispatch_log`` -- the migration file is
    the same shape across all five backends.
    """
    async with backend.transactional() as tx:
        return await backend.nats_dispatch_log.record_if_new(tx, event_id, subject)


async def _attempt_once(
    delivery_id: str,
    backend: Any,
    attempt: Callable[..., Awaitable[bool]],
) -> bool:
    try:
        return await attempt(delivery_id, backend=backend)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("webhooks outbox nats delivery attempt failed delivery_id=%s", delivery_id)
        return False


def _schedule_attempt(coro: Awaitable[bool]) -> Any:
    from mnemos.core.lifecycle import _schedule_delivery_attempt  # noqa: WPS433

    return _schedule_delivery_attempt(coro)


async def _attempt_delivery(delivery_id: str, *, backend: Any) -> bool:
    from mnemos.webhooks.sender import _attempt_delivery as sender_attempt

    return await sender_attempt(delivery_id, backend=backend)


async def _connect(settings: Settings):
    try:
        import nats  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError("nats-py not installed") from exc

    connect_kwargs: dict[str, Any] = {"servers": [settings.nats.url]}
    if settings.nats.token:
        connect_kwargs["token"] = settings.nats.token
    nc = await nats.connect(**connect_kwargs)
    return nc, nc.jetstream()


async def _subscribe(js: Any, *, queue_group: str = "", stream: str = STREAM):
    if queue_group:
        durable = _queue_durable_name(queue_group)
    else:
        durable = _node_durable()
    try:
        from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy  # type: ignore

        config = ConsumerConfig(
            durable_name=durable,
            deliver_policy=DeliverPolicy.NEW,
            ack_policy=AckPolicy.EXPLICIT,
            deliver_group=durable if queue_group else None,
        )
    except ImportError:
        config = None

    kwargs: dict[str, Any] = {
        "durable": durable,
        "stream": stream,
        "config": config,
    }
    if queue_group:
        kwargs["queue"] = durable
    return await js.subscribe(SUBJECT, **kwargs)


def _node_durable() -> str:
    safe = get_node_name().replace(".", "_").replace("-", "_") or "node"
    return f"{DURABLE}_{safe}"[:128]


def _queue_durable_name(queue_group: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9_-]+", "_", queue_group).strip("_")[:48]
    digest = hashlib.sha256(queue_group.encode("utf-8")).hexdigest()[:12]
    return f"{DURABLE}_q_{safe}_{digest}"[:128]


async def _drain_partial(nc: Any, subscriptions: list[Any]) -> None:
    for sub in subscriptions:
        try:
            await sub.unsubscribe()
        except Exception:
            pass
    if nc is not None:
        try:
            await nc.drain()
        except Exception:
            try:
                await nc.close()
            except Exception:
                pass


def _decode_payload(data: bytes | bytearray | memoryview | str) -> dict[str, Any]:
    try:
        raw = data if isinstance(data, str) else bytes(data).decode("utf-8")
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PoisonMessageError("webhooks outbox nats payload is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise PoisonMessageError("webhooks outbox nats payload must be a JSON object")
    return payload


def _validate_payload(payload: Mapping[str, Any]) -> None:
    required = ("event_id", "delivery_id", "event_type", "payload_hash", "outbox_table")
    invalid = [
        field
        for field in required
        if not isinstance(payload.get(field), str)
        or not payload[field]
        or (field == "outbox_table" and payload[field] != "webhook_deliveries")
    ]
    if invalid:
        raise PoisonMessageError(f"invalid required fields: {', '.join(invalid)}")


async def _ack(msg: Any) -> None:
    ack = getattr(msg, "ack", None)
    if ack is None:
        return
    result = ack()
    if hasattr(result, "__await__"):
        await result


async def _ack_safely(msg: Any) -> None:
    try:
        await _ack(msg)
    except Exception as exc:
        logger.warning("webhooks outbox nats poison-ack failed (will be redelivered): %s", exc)


def _is_timeout(exc: Exception) -> bool:
    if isinstance(exc, asyncio.TimeoutError):
        return True
    return exc.__class__.__name__ == "TimeoutError" and exc.__class__.__module__.startswith("nats")


async def main() -> None:
    import asyncpg as _asyncpg

    from mnemos.core.config import PG_CONFIG as _PG_CONFIG
    from mnemos.persistence.pool import wrap_pool_with_timeout
    from mnemos.persistence.postgres import PostgresBackend

    raw_pool = await _asyncpg.create_pool(
        min_size=1,
        max_size=3,
        command_timeout=60,
        user=_PG_CONFIG["user"],
        password=_PG_CONFIG["password"],
        database=_PG_CONFIG["database"],
        host=_PG_CONFIG["host"],
        port=_PG_CONFIG["port"],
    )
    pool = wrap_pool_with_timeout(raw_pool)
    # Item 9: the dedupe moved onto the backend-neutral
    # NatsDispatchLogRepository ABC, so the consumer needs a real
    # backend (not a raw asyncpg pool) to resolve
    # backend.transactional() and backend.nats_dispatch_log.
    backend = PostgresBackend(pool, settings=None)
    try:
        await consumer_loop(backend)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
