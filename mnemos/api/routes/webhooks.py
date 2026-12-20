"""Webhook subscription CRUD — /v1/webhooks.

Outbound notifications on memory and consultation events. Delivery is handled
by `mnemos.webhooks.dispatcher`; this handler is CRUD only.
"""

import base64
import binascii
import json
import logging
import secrets
import uuid
from datetime import datetime, timezone
from typing import Annotated, List

from fastapi import APIRouter, Depends, HTTPException, Query

from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import maybe_set_pg_rls, require_webhooks_backend
from mnemos.core.ids import parse_uuid_or_404
from mnemos.domain.models import (
    VALID_WEBHOOK_EVENTS,
    WebhookCreateRequest,
    WebhookCreateResponse,
    WebhookDelivery,
    WebhookDeliveryListResponse,
    WebhookItem,
    WebhookListResponse,
)
from mnemos.persistence.base import WebhookSubscriptionCursor
from mnemos.webhooks.validation import validate_webhook_url

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])

# The listing is bounded.  The default matches the operational shape of
# the adjacent delivery listing (50 rows); the ceiling matches the
# bound on the sibling listing endpoints, so an authenticated caller
# cannot ask for an unbounded row dump in one round-trip.
_WEBHOOK_PAGE_DEFAULT = 50
_WEBHOOK_PAGE_MAX = 200


# ── Helpers ───────────────────────────────────────────────────────────────────


def _validate_events(events: List[str]) -> None:
    if not events:
        raise HTTPException(status_code=422, detail="events must not be empty")
    bad = [e for e in events if e not in VALID_WEBHOOK_EVENTS]
    if bad:
        raise HTTPException(
            status_code=422,
            detail=f"unknown events: {bad}. valid events: {sorted(VALID_WEBHOOK_EVENTS)}",
        )


# Kept as `_validate_url` alias for callers inside this module.
_validate_url = validate_webhook_url


def _field(row, name: str):
    """Read one field from a subscription row, whatever its container is.

    Repository reads return ``WebhookSubscriptionRecord`` dataclasses
    (attribute access); raw driver rows (asyncpg ``Record``, ``sqlite3.Row``)
    only support item access. The serializer accepts both so direct SQL
    probes and repository results shape identically.
    """
    try:
        return getattr(row, name)
    except AttributeError:
        return row[name]


def _to_item(row) -> WebhookItem:
    created = _field(row, "created")
    revoked_at = _field(row, "revoked_at")
    return WebhookItem(
        id=str(_field(row, "id")),
        url=_field(row, "url"),
        events=list(_field(row, "events")),
        description=_field(row, "description"),
        owner_id=_field(row, "owner_id"),
        namespace=_field(row, "namespace"),
        created=created.isoformat(),
        revoked=_field(row, "revoked"),
        revoked_at=revoked_at.isoformat() if revoked_at else None,
    )


# ── Listing cursor ─────────────────────────────────────────────────────────────
#
# The listing is a bounded keyset traversal.  The cursor is an opaque
# base64-JSON token carrying the keyset position of the last row of the
# previous page plus the tenant scope that page was served under.
#
# The scope binding is load-bearing: it means a cursor minted for one
# tenant cannot be replayed against another tenant's rows.  The scope
# that is *applied* to a query is always the server-controlled one
# derived from the caller's identity — never one carried in the cursor
# — so a cursor can only ever narrow a traversal, never redirect it.

_CURSOR_VERSION = 1


def _encode_listing_cursor(
    row,
    *,
    owner_id: str | None,
    namespace: str | None,
) -> str:
    """Pack the keyset position of ``row`` into an opaque cursor token."""
    payload = {
        "v": _CURSOR_VERSION,
        "created": row.created.isoformat(),
        "id": row.id,
        "owner_id": owner_id,
        "namespace": namespace,
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_listing_cursor(
    token: str,
    *,
    owner_id: str | None,
    namespace: str | None,
) -> WebhookSubscriptionCursor:
    """Unpack a cursor token into a keyset position.

    The token's bound scope must match the scope this request is served
    under.  A mismatch is rejected outright rather than silently
    continuing from a position that belongs to another tenant's
    traversal — the two traversals are different orderings and mixing
    them would return rows from the wrong slice.
    """
    if not token:
        raise HTTPException(
            status_code=400,
            detail=(
                "cursor must be a non-empty opaque token. Omit the "
                "parameter entirely to start the listing from page 1."
            ),
        )
    try:
        padded = token + "=" * (-len(token) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise HTTPException(status_code=400, detail="invalid cursor")
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="invalid cursor")
    if payload.get("v") != _CURSOR_VERSION:
        raise HTTPException(status_code=400, detail="unsupported cursor version")
    created_raw = payload.get("created")
    row_id = payload.get("id")
    if not isinstance(created_raw, str) or not isinstance(row_id, str) or not row_id:
        raise HTTPException(status_code=400, detail="invalid cursor")
    if payload.get("owner_id") != owner_id or payload.get("namespace") != namespace:
        raise HTTPException(
            status_code=400,
            detail=(
                "cursor was issued for a different scope. A listing "
                "cursor is bound to the tenant scope it was minted "
                "under; start a new listing instead of replaying it "
                "against another scope."
            ),
        )
    try:
        created = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid cursor")
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return WebhookSubscriptionCursor(created=created, id=row_id)


def _page_limit(limit: int) -> int:
    """Clamp the requested page size into the supported bound."""
    return max(1, min(int(limit), _WEBHOOK_PAGE_MAX))


# ── Endpoints ─────────────────────────────────────────────────────────────────


@router.post("", response_model=WebhookCreateResponse, status_code=201)
async def create_webhook(
    request: WebhookCreateRequest,
    user: UserContext = Depends(get_current_user),
):
    """Create a webhook subscription. Returns the HMAC secret exactly once."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    backend = require_webhooks_backend()

    await _validate_url(request.url)
    _validate_events(request.events)

    secret = secrets.token_urlsafe(32)

    # v3.2 Tier 3: non-root cannot create a webhook in a namespace
    # other than their own. Root may pass request.namespace for
    # cross-tenant support.
    if request.namespace and request.namespace != user.namespace:
        if user.role != "root":
            raise HTTPException(
                status_code=403,
                detail="cross-namespace webhook create requires root",
            )
    namespace = request.namespace or user.namespace or "default"

    subscription_id = str(uuid.uuid4())

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        record = await backend.webhooks.create_subscription(
            tx,
            subscription_id=subscription_id,
            url=request.url,
            events=request.events,
            secret=secret,
            description=request.description,
            owner_id=user.user_id,
            namespace=namespace,
        )

    logger.info(
        "webhook created id=%s owner=%s events=%s",
        record.id,
        user.user_id,
        list(record.events),
    )

    # NATS publish after commit (outside transaction context)
    from mnemos.nats import publish_event as _nats_publish_event
    from mnemos.nats.client import get_node_name as _nats_get_node_name
    from mnemos.persistence.nats_events import safe_subject_segment

    # CF-35/MN-17: the shared encoder, not a local "." -> "_" copy, so
    # namespaces "a.b" and "a_b" do not publish to the same subject.
    safe_ns = safe_subject_segment(namespace)
    await _nats_publish_event(
        f"mnemos.webhook.subscription.created.{safe_ns}",
        {
            "webhook_id": record.id,
            "url": record.url,
            "event_types": list(record.events),
            "namespace": record.namespace,
            "owner_id": record.owner_id,
            "source_node": _nats_get_node_name(),
        },
        msg_id=f"webhook.{record.id}.subscription.created",
    )

    return WebhookCreateResponse(
        id=record.id,
        url=record.url,
        events=list(record.events),
        description=record.description,
        owner_id=record.owner_id,
        namespace=record.namespace,
        created=record.created.isoformat(),
        revoked=record.revoked,
        secret=secret,
    )


@router.get("", response_model=WebhookListResponse)
async def list_webhooks(
    user: UserContext = Depends(get_current_user),
    include_revoked: bool = False,
    limit: Annotated[
        int,
        Query(ge=1, le=_WEBHOOK_PAGE_MAX),
    ] = _WEBHOOK_PAGE_DEFAULT,
    cursor: Annotated[
        str | None,
        Query(
            min_length=1,
            description=(
                "Opaque keyset cursor for the subscription listing. Pass "
                "back the `next_cursor` value from the previous response "
                "to fetch the next page. The cursor is bound to the "
                "tenant scope it was issued under; omit this parameter "
                "to start from page 1."
            ),
        ),
    ] = None,
):
    """List the caller's webhook subscriptions. Secrets are never returned.

    The listing is bounded: at most ``limit`` rows are returned, and
    ``next_cursor`` resumes the traversal where the previous page
    stopped.  Walking the cursor visits every subscription exactly once.
    """
    backend = require_webhooks_backend()

    # v3.2 Tier 3: scope by owner_id + namespace. Root sees all
    # (no owner / namespace filter) so ops can audit cross-tenant.
    # The applied scope is always derived from the caller's identity —
    # never from a client-supplied value — so it stays server-controlled.
    is_root = user.role == "root"
    effective_owner = None if is_root else user.user_id
    effective_namespace = None if is_root else user.namespace

    after = None
    if cursor is not None:
        after = _decode_listing_cursor(
            cursor,
            owner_id=effective_owner,
            namespace=effective_namespace,
        )

    page_limit = _page_limit(limit)

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        rows = await backend.webhooks.list_subscriptions_page(
            tx,
            owner_id=effective_owner,
            namespace=effective_namespace,
            include_revoked=include_revoked,
            limit=page_limit,
            after=after,
        )

    next_cursor = None
    if rows and len(rows) == page_limit:
        last = rows[-1]
        next_cursor = _encode_listing_cursor(
            last,
            owner_id=effective_owner,
            namespace=effective_namespace,
        )

    return WebhookListResponse(
        count=len(rows),
        webhooks=[_to_item(r) for r in rows],
        next_cursor=next_cursor,
    )


@router.get("/{webhook_id}", response_model=WebhookItem)
async def get_webhook(
    webhook_id: str,
    user: UserContext = Depends(get_current_user),
):
    """Get a webhook subscription by ID. Secrets are never returned."""
    webhook_id = parse_uuid_or_404(webhook_id, "webhook")
    backend = require_webhooks_backend()

    # v3.2 Tier 3: non-root must match owner AND namespace.
    # Root reads any webhook.
    is_root = user.role == "root"

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        row = await backend.webhooks.get_subscription(
            tx,
            subscription_id=webhook_id,
            owner_id=user.user_id if not is_root else None,
            namespace=user.namespace if not is_root else None,
        )
    if not row:
        raise HTTPException(status_code=404, detail="webhook not found")
    return _to_item(row)


@router.delete("/{webhook_id}", status_code=204)
async def revoke_webhook(
    webhook_id: str,
    user: UserContext = Depends(get_current_user),
):
    """Soft-delete: marks the subscription revoked. Delivery log preserved."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    webhook_id = parse_uuid_or_404(webhook_id, "webhook")
    backend = require_webhooks_backend()

    # v3.2 Tier 3: non-root must match owner AND namespace. Root
    # can revoke any webhook.
    is_root = user.role == "root"

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        success = await backend.webhooks.revoke_subscription(
            tx,
            subscription_id=webhook_id,
            owner_id=user.user_id if not is_root else None,
            namespace=user.namespace if not is_root else None,
        )
    if not success:
        raise HTTPException(status_code=404, detail="webhook not found or already revoked")
    logger.info("webhook revoked id=%s owner=%s", webhook_id, user.user_id)


@router.get("/{webhook_id}/deliveries", response_model=WebhookDeliveryListResponse)
async def list_deliveries(
    webhook_id: str,
    user: UserContext = Depends(get_current_user),
    # #205: cap caller-controlled limit. The default-50 case is the
    # operational shape; a 200 ceiling matches the bound on adjacent
    # listing endpoints and prevents an authenticated caller from
    # asking for a million-row delivery dump in one round-trip.
    limit: int = Query(50, ge=1, le=200),
):
    """List recent delivery attempts for a subscription."""
    webhook_id = parse_uuid_or_404(webhook_id, "webhook")
    backend = require_webhooks_backend()

    # v3.2 Tier 3: subscription must belong to caller's owner AND
    # namespace. Root bypasses both.
    is_root = user.role == "root"

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        # Verify subscription visibility
        sub = await backend.webhooks.get_subscription(
            tx,
            subscription_id=webhook_id,
            owner_id=user.user_id if not is_root else None,
            namespace=user.namespace if not is_root else None,
        )
        if not sub:
            raise HTTPException(status_code=404, detail="webhook not found")
        rows = await backend.webhooks.list_deliveries(
            tx,
            subscription_id=webhook_id,
            owner_id=user.user_id if not is_root else None,
            namespace=user.namespace if not is_root else None,
            limit=limit,
        )

    deliveries = [
        WebhookDelivery(
            id=str(r.id),
            subscription_id=str(r.subscription_id),
            event_type=r.event_type,
            attempt_num=r.attempt_num,
            status=r.status,
            superseded=r.superseded,
            response_status=r.response_status,
            response_body=r.response_body,
            error=r.error,
            scheduled_at=r.scheduled_at.isoformat(),
            delivered_at=r.delivered_at.isoformat() if r.delivered_at else None,
            created=r.created.isoformat(),
        )
        for r in rows
    ]
    return WebhookDeliveryListResponse(count=len(deliveries), deliveries=deliveries)
