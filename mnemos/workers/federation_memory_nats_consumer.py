"""NATS consumer for direct federation memory events.

Item 7 type-only migration: the ``pool: asyncpg.Pool`` parameter on
``run_configured_consumers`` / ``consumer_loop`` / ``_consume_subscription``
is renamed ``pool: Any`` because nothing in this module touches a raw
asyncpg pool directly anymore — the only direct DB-touching operation
(``_store_memory_upsert``'s dedupe INSERT) was item-9'd onto the
``NatsDispatchLogRepository.record_if_new`` ABC, which needs the
backend, not the pool. The fallback ``PostgresBackend(pool,
settings=None)`` keeps the legacy call sites working.

Item 9 backend-neutral dedupe: ``_store_memory_upsert`` previously ran
a raw ``asyncpg.fetchrow`` against ``nats_dispatch_log`` inside an
open ``backend.transactional()`` block, using the private
``_postgres_tx`` helper from ``mnemos.persistence.postgres``. Item 9
moves the dedupe onto the new ``NatsDispatchLogRepository.record_if_new``
ABC (``backend.nats_dispatch_log``) and deletes the private helper
import — each backend now uses its native INSERT … ON CONFLICT /
INSERT IGNORE / unique-violation-catch semantics under the same
``(event_id, subject)`` primary-key constraint.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Iterable, Mapping
from urllib.parse import unquote

import asyncpg

from mnemos.core.config import Settings, get_settings, nats_federation_enabled
from mnemos.core.extras import is_extra_installed
from mnemos.core.persisted_text_classification import strip_caller_secret_metadata
from mnemos.domain.federation import _store_memories
from mnemos.nats.backoff import ReconnectBackoff
from mnemos.nats.client import FEDERATION_STREAM, get_node_name, subject_filters_overlap
from mnemos.persistence.nats_events import (
    FEDERATION_MEMORY_SUBJECT_PREFIX,
    FEDERATION_SCOPE_CHANGE_EVENT,
    FEDERATION_STATE_SUBJECT_PREFIX,
    FEDERATION_UPSERT_EVENT,
    FEDERATION_WITHDRAW_EVENT,
    bounded_federation_event_id,
    federation_memory_subject,
    federation_scope_digest,
    safe_subject_segment,
)

logger = logging.getLogger("mnemos.workers.federation_memory_nats_consumer")

SUBJECT = f"{FEDERATION_MEMORY_SUBJECT_PREFIX}.>"
STREAM = FEDERATION_STREAM
DURABLE = "mnemos_federation_memory_upsert"
STATE_DURABLE = "mnemos_federation_memory_state"
QUEUE_ENV = "MNEMOS_NATS_FEDERATION_QUEUE_GROUP"


@dataclass(frozen=True)
class FederationMemoryPeer:
    name: str
    nats_url: str
    nats_token: str | None = None
    subjects: tuple[str, ...] = (SUBJECT,)
    namespace_filter: tuple[str, ...] | None = None
    category_filter: tuple[str, ...] | None = None


class PoisonMessageError(ValueError):
    """Message cannot be decoded as a supported federation memory event."""


def _enabled() -> bool:
    return nats_federation_enabled()


def configured_peers(settings: Settings | None = None) -> list[FederationMemoryPeer]:
    """Return v0.3 federation NATS peers from existing federation settings."""
    settings = settings or get_settings()
    peers: list[FederationMemoryPeer] = []
    for index, raw in enumerate(settings.federation.nats_peers):
        name = raw.name.strip()
        url = raw.nats_url.strip()
        if not name or not url:
            missing = [field for field, value in (("name", name), ("nats_url", url)) if not value]
            logger.warning("federation memory nats peer %d missing %s", index, ", ".join(missing))
            continue
        subjects = tuple(
            subject for subject in raw.subjects if subject.startswith(f"{FEDERATION_MEMORY_SUBJECT_PREFIX}.")
        ) or (SUBJECT,)
        peers.append(
            FederationMemoryPeer(
                name=name,
                nats_url=url,
                nats_token=raw.nats_token,
                subjects=subjects,
                namespace_filter=tuple(raw.namespace_filter) if raw.namespace_filter else None,
                category_filter=tuple(raw.category_filter) if raw.category_filter else None,
            )
        )
    return peers


async def run_configured_consumers(
    pool: asyncpg.Pool,
    *,
    settings: Settings | None = None,
    retry_seconds: float = 30.0,
) -> None:
    """Run all configured v0.3 federation NATS consumers until cancelled."""
    if not _enabled():
        logger.info("federation memory nats consumer disabled")
        return
    settings = settings or get_settings()
    peers = configured_peers(settings)
    if not peers:
        logger.info("federation memory nats consumer disabled (MNEMOS_FEDERATION_NATS_PEERS empty)")
        return
    queue_group = settings.nats.federation_queue_group.strip() or settings.federation.nats_queue_group
    tasks = [
        asyncio.create_task(
            consumer_loop(
                pool,
                peer,
                retry_seconds=retry_seconds,
                queue_group=queue_group,
            )
        )
        for peer in peers
    ]
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def consumer_loop(
    pool: asyncpg.Pool,
    peer: FederationMemoryPeer,
    *,
    retry_seconds: float = 30.0,
    connect: Callable[[FederationMemoryPeer], Awaitable[Any | None]] | None = None,
    queue_group: str = "",
) -> None:
    """Consume memory upserts from one upstream NATS peer."""
    if not _enabled():
        logger.info("federation memory nats consumer disabled")
        return
    if not is_extra_installed("nats"):
        logger.info("federation memory nats consumer disabled (nats extra not installed)")
        return
    connect = connect or _connect_peer
    backoff = ReconnectBackoff(base_seconds=1.0, cap_seconds=retry_seconds)

    while True:
        nc = None
        subscriptions: list[Any] = []
        try:
            connect_result = await connect(peer)
            if isinstance(connect_result, tuple) and len(connect_result) == 2:
                nc, js = connect_result
            else:
                nc, js = None, connect_result
            if js is None:
                raise RuntimeError("NATS JetStream unavailable")
            logger.info(
                "federation memory nats consumer connected peer=%s subjects=%s",
                peer.name,
                ",".join(peer.subjects),
            )
            for subject in peer.subjects:
                subscriptions.append(await _subscribe(js, peer, subject, queue_group=queue_group))
            await _subscribe_state(js, peer, subscriptions, queue_group=queue_group)
            backoff.reset()
            async with _SubscriptionGroup(pool, peer, subscriptions) as group:
                async for _ in group:
                    pass
        except asyncio.CancelledError:
            logger.info("federation memory nats consumer cancelled peer=%s", peer.name)
            await _drain_partial(nc, subscriptions)
            raise
        except Exception as exc:
            await _drain_partial(nc, subscriptions)
            delay = backoff.next_delay()
            logger.warning(
                "federation memory nats peer=%s unavailable: %s; retrying in %.1fs",
                peer.name,
                exc,
                delay,
            )
            await asyncio.sleep(delay)


async def handle_message(
    pool: asyncpg.Pool,
    peer: FederationMemoryPeer,
    msg: Any,
    *,
    record_dispatch: Callable[[asyncpg.Pool, str, str], Awaitable[bool]] | None = None,
    store_memory: Callable[[asyncpg.Pool, FederationMemoryPeer, dict[str, Any]], Awaitable[None]] | None = None,
) -> None:
    """Apply one direct federation memory event."""
    subject = str(getattr(msg, "subject", ""))
    payload = _decode_payload(getattr(msg, "data", b""))
    event_type = payload.get("event_type", FEDERATION_UPSERT_EVENT)
    if event_type not in (FEDERATION_UPSERT_EVENT, FEDERATION_WITHDRAW_EVENT, FEDERATION_SCOPE_CHANGE_EVENT):
        raise PoisonMessageError("unknown federation memory event_type")
    if payload.get("source_node") == get_node_name():
        logger.debug("federation memory nats skipped self-loop subject=%s", subject)
        return
    if event_type == FEDERATION_UPSERT_EVENT:
        if not subject.startswith(f"{FEDERATION_MEMORY_SUBJECT_PREFIX}."):
            raise PoisonMessageError("federation upsert on an unexpected subject")
        memory = _memory_from_event(payload, peer)
        if not _passes_filters(peer, memory):
            logger.debug("federation memory nats filtered peer=%s memory_id=%s", peer.name, memory["id"])
            return
    else:
        namespace = payload.get("namespace")
        if not isinstance(namespace, str) or not namespace or subject != (
            f"{FEDERATION_STATE_SUBJECT_PREFIX}.{safe_subject_segment(namespace)}"
        ):
            raise PoisonMessageError("federation state event on an unexpected subject")
        memory = _withdrawal_from_event(payload, peer)
        if event_type == FEDERATION_SCOPE_CHANGE_EVENT and not _scope_change_withdraws(peer, payload, namespace):
            return

    event_id = _event_id(payload, subject, memory["id"])
    if record_dispatch is not None:
        if not await record_dispatch(pool, event_id, subject):
            return
        if store_memory is None:
            await _store_memory_upsert(pool, peer, memory, event_id=event_id, subject=subject, already_recorded=True)
        else:
            await store_memory(pool, peer, memory)
        return

    if store_memory is not None:
        await store_memory(pool, peer, memory)
        return
    await _store_memory_upsert(pool, peer, memory, event_id=event_id, subject=subject)


async def _store_memory_upsert(
    pool: Any,
    peer: FederationMemoryPeer,
    memory: dict[str, Any],
    *,
    event_id: str,
    subject: str,
    already_recorded: bool = False,
) -> None:
    """Persist one federation memory upsert through the backend ABC.

    Item 9: the dedupe INSERT against ``nats_dispatch_log`` was a raw
    ``asyncpg.fetchrow`` inside the open ``backend.transactional()``
    block, using the *private* ``_postgres_tx`` helper from
    ``mnemos.persistence.postgres`` to unwrap the connection from
    the backend-neutral tx. That helper is no longer needed — the
    dedupe moved onto the new ``NatsDispatchLogRepository.record_if_new``
    ABC (``backend.nats_dispatch_log``) so we just call the ABC method
    and let each backend use its native INSERT … ON CONFLICT /
    INSERT IGNORE / unique-violation-catch semantics.

    The dedupe MUST happen inside the same transaction as the memory
    upsert that follows it — a duplicate redelivery has to roll back
    its dedupe row when the side-effect write fails. ``record_if_new``
    takes the caller's ``tx`` parameter precisely for this guarantee,
    so the side-effect commit/rollback semantics are preserved.
    """
    import mnemos.core.lifecycle as lifecycle
    from mnemos.persistence.postgres import PostgresBackend

    try:
        backend = lifecycle.get_persistence_backend()
    except RuntimeError:
        backend = PostgresBackend(pool, settings=None)

    async with backend.transactional() as tx:
        if not already_recorded:
            inserted = await backend.nats_dispatch_log.record_if_new(tx, event_id, subject)
            if not inserted:
                logger.debug("federation memory nats duplicate event_id=%s subject=%s", event_id, subject)
                return
        await _store_memories(backend.federation, tx, peer.name, [memory], backend=backend, copy_vectors=False)


class _SubscriptionGroup:
    def __init__(self, pool: asyncpg.Pool, peer: FederationMemoryPeer, subscriptions: Iterable[Any]):
        self.pool = pool
        self.peer = peer
        self.subscriptions = list(subscriptions)
        self.tasks: list[asyncio.Task] = []

    async def __aenter__(self):
        self.tasks = [
            asyncio.create_task(_consume_subscription(self.pool, self.peer, sub)) for sub in self.subscriptions
        ]
        return self

    async def __aexit__(self, exc_type, exc, tb):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        return False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.tasks:
            raise StopAsyncIteration
        done, _pending = await asyncio.wait(self.tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            exc = task.exception()
            if exc is not None:
                raise exc
            self.tasks.remove(task)
        raise RuntimeError("federation memory nats subscription ended unexpectedly")


async def _consume_subscription(pool: asyncpg.Pool, peer: FederationMemoryPeer, sub: Any) -> None:
    while True:
        msg = None
        try:
            msg = await sub.next_msg(timeout=1)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if _is_timeout(exc):
                continue
            logger.exception(
                "federation memory nats peer=%s receive error (escaping for reconnect): %s",
                peer.name,
                exc,
            )
            raise

        try:
            await handle_message(pool, peer, msg)
        except asyncio.CancelledError:
            raise
        except PoisonMessageError as exc:
            logger.warning(
                "federation memory nats peer=%s poison message subject=%s detail=%s",
                peer.name,
                getattr(msg, "subject", "?"),
                exc,
            )
            await _ack_safely(msg, peer_label=peer.name)
            continue
        except Exception as exc:
            logger.exception(
                "federation memory nats peer=%s handler error (subscription stays alive, no ack): %s",
                peer.name,
                exc,
            )
            continue

        try:
            await _ack(msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "federation memory nats peer=%s ack error (escaping for reconnect): %s",
                peer.name,
                exc,
            )
            raise


async def _connect_peer(peer: FederationMemoryPeer):
    try:
        import nats  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError("nats-py not installed") from exc

    connect_kwargs: dict[str, Any] = {"servers": [peer.nats_url]}
    if peer.nats_token:
        connect_kwargs["token"] = peer.nats_token
    nc = await nats.connect(**connect_kwargs)
    return nc, nc.jetstream()


async def _subscribe(
    js: Any,
    peer: FederationMemoryPeer,
    subject: str,
    *,
    queue_group: str = "",
    stream: str = STREAM,
):
    if queue_group:
        durable = _queue_durable_name(queue_group, peer.name, subject)
    else:
        durable = _durable_name(peer.name, subject)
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
    return await js.subscribe(subject, **kwargs)


async def _subscribe_state(
    js: Any, peer: FederationMemoryPeer, subscriptions: list[Any], *, queue_group: str,
) -> None:
    # Some brokers accept a consumer filter outside the stream's subjects.
    # Look at the stream when allowed, then handle subscription errors too.
    try:
        subjects = (await js.stream_info(STREAM)).config.subjects or []
    except Exception:
        subjects = None
    for memory_subject in peer.subjects:
        suffix = memory_subject.removeprefix(f"{FEDERATION_MEMORY_SUBJECT_PREFIX}.")
        subject = f"{FEDERATION_STATE_SUBJECT_PREFIX}.{suffix}"
        try:
            if subjects is not None and not any(subject_filters_overlap(subject, stored) for stored in subjects):
                raise RuntimeError(f"{STREAM} does not store this subject")
            subscriptions.append(await _subscribe(js, peer, subject, queue_group=queue_group))
        except Exception as exc:
            logger.warning(
                "federation memory nats peer=%s cannot subscribe to %s: %s. Upsert subscriptions remain active.",
                peer.name, subject, exc,
            )


def _durable_name(peer_name: str, subject: str) -> str:
    if subject.startswith(f"{FEDERATION_STATE_SUBJECT_PREFIX}."):
        digest = hashlib.sha256(f"{peer_name}|{subject}".encode("utf-8")).hexdigest()[:12]
        return f"{STATE_DURABLE}_{digest}"
    safe = re.sub(r"[^A-Za-z0-9_-]+", "_", f"{peer_name}_{subject}").strip("_")
    return f"{DURABLE}_{safe}"[:128]


def _queue_durable_name(queue_group: str, peer_name: str, subject: str) -> str:
    readable = re.sub(r"[^A-Za-z0-9_-]+", "_", f"{queue_group}_{peer_name}_{subject}").strip("_")[:52]
    digest = hashlib.sha256(f"{queue_group}|{peer_name}|{subject}".encode("utf-8")).hexdigest()[:12]
    prefix = STATE_DURABLE if subject.startswith(f"{FEDERATION_STATE_SUBJECT_PREFIX}.") else DURABLE
    return f"{prefix}_q_{readable}_{digest}"[:128]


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
        raise PoisonMessageError("federation memory nats payload is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise PoisonMessageError("federation memory nats payload must be a JSON object")
    return payload


def _memory_from_event(payload: Mapping[str, Any], peer: FederationMemoryPeer) -> dict[str, Any]:
    memory_id = payload.get("memory_id") or payload.get("id")
    if not isinstance(memory_id, str) or not memory_id:
        raise PoisonMessageError("federation memory nats event missing memory_id")
    content = payload.get("content")
    if content is None:
        content = ""
    if not isinstance(content, str):
        raise PoisonMessageError("federation memory nats content must be a string")
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}
    metadata = {**metadata, "federation_nats_source_node": payload.get("source_node")}
    # M1: ``secret_*`` metadata is server-only. A peer is a caller like any
    # other, so its keys are stripped here as well — otherwise a peer could
    # plant ``secret_redact_fields: {"content": [[0, 0]]}`` and switch off
    # read-time masking on the receiving node.
    return {
        "id": memory_id,
        "content": content,
        "verbatim_content": payload.get("verbatim_content") or content,
        "category": payload.get("category") or "federation",
        "subcategory": payload.get("subcategory"),
        "namespace": payload.get("namespace") or "default",
        "quality_rating": 75 if payload.get("quality_rating") is None else payload["quality_rating"],
        "metadata": strip_caller_secret_metadata(metadata),
        "source_model": payload.get("source_model"),
        "source_provider": payload.get("source_provider"),
        "source_session": payload.get("source_session"),
        "source_agent": payload.get("source_agent") or "federation-nats-v0.3",
        "created": payload.get("created"),
        "updated": payload.get("updated") or payload.get("created"),
        "_peer_name": peer.name,
    }


def _withdrawal_from_event(payload: Mapping[str, Any], peer: FederationMemoryPeer) -> dict[str, Any]:
    memory_id = payload.get("memory_id") or payload.get("id")
    if not isinstance(memory_id, str) or not memory_id:
        raise PoisonMessageError("federation memory nats event missing memory_id")
    updated = payload.get("updated")
    try:
        if not isinstance(updated, str) or datetime.fromisoformat(updated.replace("Z", "+00:00")).tzinfo is None:
            raise ValueError
    except ValueError as exc:
        raise PoisonMessageError("federation state event requires an updated timestamp") from exc
    return {
        "id": memory_id,
        "type": "withdrawal",
        "withdrawn_at": updated,
        "updated": updated,
        "_peer_name": peer.name,
    }


def _scope_change_withdraws(peer: FederationMemoryPeer, payload: Mapping[str, Any], namespace: str) -> bool:
    def digest_field(field: str) -> str:
        value = payload.get(field)
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise PoisonMessageError(f"federation scope change requires {field}")
        return value

    new_namespace = digest_field("new_namespace_sha256")
    new_category = digest_field("new_category_sha256")
    prefix = f"{FEDERATION_MEMORY_SUBJECT_PREFIX}."
    wildcard = SUBJECT in peer.subjects or f"{prefix}*" in peer.subjects
    if not (wildcard or federation_memory_subject(namespace) in peer.subjects):
        return False
    if peer.namespace_filter and namespace not in peer.namespace_filter:
        return False

    # Reverse the established single-token encoding for exact subscriptions.
    # Verify its canonical spelling before comparing it to the wire digest.
    subject_matches = wildcard
    if not subject_matches:
        for subject in peer.subjects:
            if not subject.startswith(prefix):
                continue
            token = subject.removeprefix(prefix)
            candidate = unquote(token.replace("_", "."))
            if safe_subject_segment(candidate) == token and federation_scope_digest(candidate) == new_namespace:
                subject_matches = True
                break
    namespace_matches = not peer.namespace_filter or any(
        federation_scope_digest(value) == new_namespace for value in peer.namespace_filter
    )
    category_matches = not peer.category_filter or any(
        federation_scope_digest(value) == new_category for value in peer.category_filter
    )
    return not (subject_matches and namespace_matches and category_matches)


def _passes_filters(peer: FederationMemoryPeer, memory: Mapping[str, Any]) -> bool:
    if peer.namespace_filter and memory.get("namespace") not in peer.namespace_filter:
        return False
    if peer.category_filter and memory.get("category") not in peer.category_filter:
        return False
    return True


def _event_id(payload: Mapping[str, Any], subject: str, memory_id: str) -> str:
    raw = payload.get("event_id")
    if isinstance(raw, str) and raw:
        return bounded_federation_event_id(raw)
    updated = payload.get("updated") or payload.get("created") or "unknown"
    return bounded_federation_event_id(f"{subject}:{memory_id}:{updated}")


async def _ack(msg: Any) -> None:
    ack = getattr(msg, "ack", None)
    if ack is None:
        return
    result = ack()
    if hasattr(result, "__await__"):
        await result


async def _ack_safely(msg: Any, *, peer_label: str) -> None:
    try:
        await _ack(msg)
    except Exception as exc:
        logger.warning(
            "federation memory nats peer=%s poison-ack failed (will be redelivered): %s",
            peer_label,
            exc,
        )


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
        await run_configured_consumers(backend)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
