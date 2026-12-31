"""NATS v0.3 event helpers for persistence-owned data changes."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import logging
from typing import Any, Iterable, Mapping

from mnemos.core.config import (
    federation_feed_include_private,
    get_settings,
    nats_federation_enabled,
    nats_webhooks_enabled,
)
from mnemos.core.secret_detection import is_vault_designated
from mnemos.core.stored_metadata import read_metadata
from mnemos.nats import client as nats_client
from mnemos.nats import publisher as nats_publisher

logger = logging.getLogger("mnemos.persistence.nats_events")

WEBHOOKS_OUTBOX_SUBJECT_PREFIX = "mnemos.webhooks.outbox"
FEDERATION_MEMORY_SUBJECT_PREFIX = nats_client.FEDERATION_MEMORY_SUBJECT_PREFIX
FEDERATION_STATE_SUBJECT_PREFIX = nats_client.FEDERATION_STATE_SUBJECT_PREFIX
FEDERATION_MEMORY_SCHEMA_VERSION = "1"
FEDERATION_UPSERT_EVENT = "memory.upsert"
FEDERATION_WITHDRAW_EVENT = "memory.withdraw"
FEDERATION_SCOPE_CHANGE_EVENT = "memory.scope_change"


async def _publish_event(subject: str, payload: Mapping[str, Any], *, msg_id: str) -> None:
    timeout = float(get_settings().nats.publish_timeout_seconds)
    try:
        await asyncio.wait_for(
            nats_publisher.publish_event(subject, payload, msg_id=msg_id),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        logger.warning("NATS publish timed out after %.3fs for %s", timeout, subject)


def webhooks_nats_enabled() -> bool:
    return nats_webhooks_enabled()


def federation_nats_enabled() -> bool:
    return nats_federation_enabled()


async def track_federation_memory_changes(tx: Any, memory_ids: Iterable[str]) -> None:
    """Capture prior state when the transaction publishes direct federation events."""
    track = getattr(tx, "track_federation_memory_changes", None)
    if track is not None:
        await track(memory_ids)


# Characters that may appear in a NATS subject token verbatim. Everything
# else is percent-encoded, so the token stays a valid, single subject segment
# no matter what an operator names a namespace.
_SUBJECT_SAFE = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-")

# The two characters the encoder deliberately re-renders instead of
# percent-encoding, because their escaped form is the established one:
# a dotted namespace has always been published with underscores
# (``alice.ns`` -> ``alice_ns``, the legacy regex behaviour).
_SUBJECT_SUBSTITUTES = {".": "_"}

# Everything else outside ``_SUBJECT_SAFE`` — '_', '%', '*', '>', whitespace,
# '@', '/', ':', non-ASCII, … — is percent-encoded per UTF-8 byte. Encoding
# '_' is what makes the mapping injective (``a_b`` -> ``a%5Fb`` cannot
# collide with the ``a_b`` that ``a.b`` produces) and encoding '%' keeps the
# encoding itself unforgeable.


def _encode_subject_char(ch: str) -> str:
    return "".join(f"%{byte:02X}" for byte in ch.encode("utf-8"))


def safe_subject_segment(value: Any, *, default: str = "default") -> str:
    """Return ``value`` as a single, unambiguous NATS subject segment.

    Two properties are required, and both come from one rule: keep only
    ``[A-Za-z0-9-]`` verbatim, render ``.`` as ``_``, and percent-encode
    every other character (UTF-8 bytes).

    *Injective* (CF-35/MN-17): collapsing reserved characters onto ``_`` is
    not — ``"a.b"`` and ``"a_b"`` both became ``"a_b"``, so two distinct
    tenants shared one NATS subject and each received the other's events.
    Encoding ``_`` and ``%`` restores reversibility:

    * ``"alice.ns"`` -> ``"alice_ns"`` (the established, documented shape)
    * ``"a.b"``      -> ``"a_b"``
    * ``"a_b"``      -> ``"a%5Fb"`` (no collision with the line above)
    * ``"a%5Fb"``    -> ``"a%255Fb"`` (no collision either)

    *Valid* under any namespace: characters the broker would reject or
    misread — wildcards ``*`` / ``>``, whitespace, ``@``, ``/``, ``:``,
    non-ASCII, … — are encoded rather than passed through, so the result is
    always exactly one subject token.

    The result is never stripped: a leading/trailing ``.`` becomes ``_`` and
    stays, otherwise ``".a"`` and ``"a"`` would share a token. Only an empty
    result (``""``, ``None``) falls back to ``default``.
    """
    raw = str(value if value is not None else default)
    safe = "".join(
        ch if ch in _SUBJECT_SAFE else _SUBJECT_SUBSTITUTES.get(ch) or _encode_subject_char(ch) for ch in raw
    )
    return safe or default


def _safe_event_type(event_type: str) -> str:
    parts = [safe_subject_segment(part, default="event") for part in event_type.split(".") if part]
    return ".".join(parts) or "event"


def webhook_outbox_subject(*, tenant: str | None, event_type: str) -> str:
    return f"{WEBHOOKS_OUTBOX_SUBJECT_PREFIX}.{safe_subject_segment(tenant)}.{_safe_event_type(event_type)}"


async def publish_webhook_outbox_insert(
    *,
    delivery_id: str,
    subscription_id: Any,
    event_type: str,
    url: str,
    payload_hash: str,
    namespace: str | None,
    owner_id: str | None,
) -> None:
    """Best-effort v0.3 webhook outbox insert fanout.

    ``webhook_deliveries`` remains the durable source of truth. This
    NATS event only wakes push consumers sooner than the polling worker.
    """
    if not webhooks_nats_enabled():
        return
    subject = webhook_outbox_subject(tenant=owner_id, event_type=event_type)
    payload = {
        "event_id": str(delivery_id),
        "delivery_id": str(delivery_id),
        "subscription_id": str(subscription_id),
        "event_type": event_type,
        "url": url,
        "payload_hash": payload_hash,
        "namespace": namespace,
        "tenant": owner_id,
        "owner_id": owner_id,
        "outbox_table": "webhook_deliveries",
        "source_node": nats_client.get_node_name(),
    }
    await _publish_event(
        subject,
        payload,
        msg_id=f"webhooks.outbox.{delivery_id}",
    )


def federation_memory_subject(namespace: str | None) -> str:
    return f"{FEDERATION_MEMORY_SUBJECT_PREFIX}.{safe_subject_segment(namespace)}"


def _row_value(row: Mapping[str, Any] | Any, key: str, default: Any = None) -> Any:
    if isinstance(row, Mapping):
        return row.get(key, default)
    try:
        return row[key]
    except (KeyError, TypeError, IndexError):
        return default


def _json_object(value: Any) -> dict[str, Any]:
    decoded = read_metadata(value)
    return dict(decoded) if isinstance(decoded, Mapping) else {}


def _wire_datetime(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        else:
            value = value.astimezone(timezone.utc)
        return value.isoformat().replace("+00:00", "Z")
    return str(value)


def is_federation_memory_publishable(row: Mapping[str, Any] | Any) -> bool:
    if _row_value(row, "federation_source") is not None:
        return False
    if _row_value(row, "deleted_at") is not None:
        return False
    if _row_value(row, "archived_at") is not None:
        return False
    if _row_value(row, "consolidated_into") is not None:
        return False
    # Secret vault is NEVER federated (credential boundary), independent of
    # the world-read gate below — mirrors the SQL feed_query vault exclusion.
    if is_vault_designated(row):
        return False
    # Trusted feed servers replicate the full corpus; the Unix world-read bit
    # only gates untrusted/multi-tenant deployments. See
    # config.federation_feed_include_private.
    if federation_feed_include_private():
        return True
    try:
        permission_mode = int(_row_value(row, "permission_mode", 0))
    except (TypeError, ValueError):
        return False
    return permission_mode % 10 >= 4


def federation_memory_upsert_event(row: Mapping[str, Any] | Any) -> dict[str, Any] | None:
    if not is_federation_memory_publishable(row):
        return None
    memory_id = _row_value(row, "id")
    if not memory_id:
        return None
    updated = _wire_datetime(_row_value(row, "updated"))
    event_id = bounded_federation_event_id(f"federation.memory.upsert.{memory_id}.{updated or 'unknown'}")
    # The redaction every federation path applies before text leaves the node.
    from mnemos.core.secret_detection import HISTORY_TEXT_FIELDS
    from mnemos.domain.federation.native_bridge import _redacted_row

    raw = {key: _row_value(row, key) for key in ("content", "verbatim_content", *HISTORY_TEXT_FIELDS)}
    raw["stored_compressed_content"] = _row_value(row, "compressed_content")
    raw["metadata"] = _row_value(row, "metadata")
    fields = _redacted_row(raw)
    content = fields["content"] or ""
    rating = _row_value(row, "quality_rating")

    return {
        "schema_version": FEDERATION_MEMORY_SCHEMA_VERSION,
        "event_id": event_id,
        "event_type": FEDERATION_UPSERT_EVENT,
        "memory_id": str(memory_id),
        "id": str(memory_id),
        "content": content,
        "verbatim_content": fields["verbatim_content"] or content,
        "category": fields["category"] or "federation",
        "subcategory": fields["subcategory"],
        "metadata": _json_object(fields["metadata"]),
        "quality_rating": 75 if rating is None else rating,
        "owner_id": _row_value(row, "owner_id"),
        "namespace": _row_value(row, "namespace") or "default",
        "permission_mode": _row_value(row, "permission_mode"),
        "source_model": fields["source_model"],
        "source_provider": fields["source_provider"],
        "source_session": fields["source_session"],
        "source_agent": fields["source_agent"],
        "created": _wire_datetime(_row_value(row, "created")),
        "updated": updated,
        "source_node": nats_client.get_node_name(),
    }


def federation_scope_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def bounded_federation_event_id(value: str) -> str:
    """Fit the narrowest dispatch-log event ID column, preserving short IDs."""
    if len(value.encode("utf-8")) <= 128:
        return value
    return f"federation.sha256.{federation_scope_digest(value)}"


def federation_memory_scope_change_event(
    upsert: Mapping[str, Any], *, old_namespace: str
) -> dict[str, Any]:
    """Describe the destination using the same values as the wire upsert."""
    memory_id = upsert["memory_id"]
    updated = upsert["updated"]
    event_id = f"federation.memory.scope_change.{memory_id}.{updated}.{safe_subject_segment(old_namespace)}"
    return {
        "schema_version": FEDERATION_MEMORY_SCHEMA_VERSION,
        "event_id": bounded_federation_event_id(event_id),
        "event_type": FEDERATION_SCOPE_CHANGE_EVENT,
        "memory_id": memory_id,
        "namespace": old_namespace,
        "updated": updated,
        "source_node": upsert["source_node"],
        "new_namespace_sha256": federation_scope_digest(upsert["namespace"]),
        "new_category_sha256": federation_scope_digest(upsert["category"]),
    }


def federation_memory_withdrawal_event(
    row: Mapping[str, Any] | Any, *, namespace: str | None = None
) -> dict[str, Any] | None:
    """The content-free event for a row that left the publication scope.

    ``namespace`` is the one the row was last published under; the notice is
    addressed there, not to where the row is now.
    """
    memory_id = _row_value(row, "id")
    if not memory_id or is_federation_memory_publishable(row):
        return None
    updated = _wire_datetime(_row_value(row, "updated"))
    return {
        "schema_version": FEDERATION_MEMORY_SCHEMA_VERSION,
        "event_id": bounded_federation_event_id(f"federation.memory.withdraw.{memory_id}.{updated or 'unknown'}"),
        "event_type": FEDERATION_WITHDRAW_EVENT,
        "memory_id": str(memory_id),
        "id": str(memory_id),
        "namespace": namespace or _row_value(row, "namespace") or "default",
        "updated": updated,
        "source_node": nats_client.get_node_name(),
    }


async def publish_federation_memory_upsert_event(event: Mapping[str, Any]) -> None:
    if not federation_nats_enabled():
        return
    namespace = str(event.get("namespace") or "default")
    if event.get("event_type") in (FEDERATION_WITHDRAW_EVENT, FEDERATION_SCOPE_CHANGE_EVENT):
        subject = f"{FEDERATION_STATE_SUBJECT_PREFIX}.{safe_subject_segment(namespace)}"
    else:
        subject = federation_memory_subject(namespace)
    await _publish_event(
        subject,
        event,
        msg_id=str(event.get("event_id") or event.get("memory_id") or ""),
    )


# #185: removed `publish_federation_memory_upsert(row)` row-form
# overload — defined but never called. Live callers all use the
# `_event(event)` variant directly (postgres.py + integration
# tests). Callers wanting row-form can call
# `federation_memory_upsert_event(row)` then
# `publish_federation_memory_upsert_event(event)` inline.
