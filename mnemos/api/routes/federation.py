"""Federation endpoints — /v1/federation/*.

Two halves:
  * Admin side (root only): register peers, inspect sync status, trigger manual sync.
  * Protocol side (federation role): the `/feed` endpoint that remote peers pull from.
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from mnemos.api.dependencies import UserContext, get_current_user, require_root, require_root_or_monitor
from mnemos.api.errors import database_disconnected_detail, is_db_disconnect as _is_db_disconnect
from mnemos.api.persistence_helpers import require_federation_backend
from mnemos.core.secret_detection import is_vault_designated
from mnemos.core.embedding_identity import full_model_name, verified_identity
from mnemos.core import lifecycle as _lc
from mnemos.core.ids import parse_uuid_or_404
from mnemos.domain import federation as _fed
from mnemos.domain import replication_digest as _fed_digest
from mnemos.domain.federation import native_bridge as _native_federation
from mnemos.domain.models import (
    FederationConsolidationEvent,
    FederationFeedResponse,
    FederationMemoryItem,
    FederationPeer,
    FederationAntiEntropyResponse,
    FederationPeerCreateRequest,
    FederationPeerListResponse,
    FederationPeerUpdateRequest,
    FederationStatusResponse,
    FederationSyncLogEntry,
    FederationSyncLogResponse,
    FederationSyncTriggerResponse,
    FederationWithdrawalEvent,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/federation", tags=["federation"])


# ── Per-peer Prometheus gauges (decision M12 item 1) ────────────────────────
#
# The gauges themselves live in mnemos.core.observability: they are owned by
# the shared telemetry layer, not by this route module, because the sync
# engine publishes them right after a sync pass persists a peer's new
# state. A scrape must not depend on somebody having called GET /status.
#
# Labelled by peer NAME, not id: the name is the operator-facing identity and
# it is what appears in alerts and dashboards, while the UUID changes when a
# peer is re-registered. Gauges (not counters) because these are "what is
# true right now" — lag can shrink, a failure streak resets, and a scraper
# that misses a scrape still sees the current value.
#
# Soft-optional like core.observability: a deployment without
# prometheus_client (the tests' bare venv is one) still serves /status, it just
# has no gauges to publish.
from mnemos.core.observability import (  # noqa: F401 - re-exported for callers
    FEDERATION_PEER_GAUGES,
    federation_peer_metric_values,
    publish_federation_peer_metrics,
    remove_federation_peer_metrics,
)

_PROMETHEUS_AVAILABLE = bool(FEDERATION_PEER_GAUGES)


def federation_status_values(peer: FederationPeer) -> dict:
    """The M12 item 1/2 fields of one peer, as plain values.

    One projection feeds both the metric labels and any caller that wants the
    numbers without a pydantic model; keeping it in one place stops the gauge
    and the JSON from drifting apart.
    """
    return federation_peer_metric_values(peer)


def sync_federation_metrics(values_by_peer) -> None:
    """Publish the per-peer gauges from ``federation_status_values`` output."""
    publish_federation_peer_metrics(values_by_peer)


# ── Helpers ──────────────────────────────────────────────────────────────────


async def _require_federation_role(
    user: UserContext = Depends(get_current_user),
) -> UserContext:
    """Allow feed access for roles 'federation' or 'root'."""
    if user.role not in ("federation", "root"):
        raise HTTPException(status_code=403, detail="federation role required")
    return user


def _to_peer(row, *, rows_without_embedding: int = 0) -> FederationPeer:
    # compat_mode + peer_mnemos_version + last_schema_check_at landed in
    # migrations_v3_4_federation_compat.sql. Older rows / older test
    # mocks won't have them — fall back rather than KeyError.
    def _opt(key, default=None):
        try:
            return row[key]
        except (KeyError, IndexError):
            return default

    def _as_list(value):
        if value is None:
            return None
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                return None
            return list(parsed) if isinstance(parsed, list) else None
        return list(value)

    def _iso(value):
        if value is None:
            return None
        return value.isoformat() if hasattr(value, "isoformat") else str(value)

    def _num(value):
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def _int(value, default=0):
        number = _num(value)
        return default if number is None else int(number)

    last_schema = _opt("last_schema_check_at")
    peer_embed_dim = _opt("peer_embed_dim")
    peer = FederationPeer(
        id=str(_opt("id")),
        name=_opt("name", ""),
        base_url=_opt("base_url", ""),
        namespace_filter=_as_list(_opt("namespace_filter")),
        category_filter=_as_list(_opt("category_filter")),
        enabled=bool(_opt("enabled", False)),
        sync_interval_secs=_int(_opt("sync_interval_secs"), 300),
        last_sync_at=_iso(_opt("last_sync_at")),
        last_sync_cursor=_iso(_opt("last_sync_cursor")),
        last_error=_opt("last_error"),
        last_error_at=_iso(_opt("last_error_at")),
        total_pulled=_int(_opt("total_pulled"), 0),
        compat_mode=_opt("compat_mode", "strict"),
        peer_mnemos_version=_opt("peer_mnemos_version"),
        last_schema_check_at=_iso(last_schema),
        # F-5: the peer's rows that carry no embedding.
        rows_without_embedding=int(rows_without_embedding or 0),
        # M12 items 1/2: lag/health sample, peer embedder fingerprint.
        last_cursor_ts=_iso(_opt("last_cursor_ts")),
        lag_seconds=_num(_opt("lag_seconds")),
        consecutive_failures=_int(_opt("consecutive_failures"), 0),
        rows_last_sync=(lambda value: None if value is None else int(value))(_num(_opt("rows_last_sync"))),
        peer_embed_model=_opt("peer_embed_model"),
        peer_embed_dim=(lambda value: None if value is None else int(value))(_num(peer_embed_dim)),
        embedding_status=_opt("embedding_status"),
        # Sleeping-peer runtime (docs/federation-sleeping-peers.md). The flag
        # and the reachability sample are read off the row; a peer that predates
        # migration 0081, or a row from a double that never carried them, reads
        # as "not power-managed", which is the previous behaviour.
        power_managed=_peer_flag_value(_opt("power_managed")),
        last_unreachable_at=_iso(_opt("last_unreachable_at")),
        last_unreachable_reason=_opt("last_unreachable_reason"),
        created=_iso(_opt("created")) or "",
        updated=_iso(_opt("updated")) or "",
    )
    # The status word is derived, not stored: it is the one place the
    # sleeping-peer wording lands, and it must agree with ``sleeping_count``.
    peer.status = peer_status_text(peer)
    return peer


def _peer_flag_value(value) -> bool:
    """Read the peer's ``power_managed`` flag across every engine's type."""
    from mnemos.persistence.base import peer_flag_is_true

    return peer_flag_is_true(value)


def peer_status_text(peer: FederationPeer) -> str:
    """The one-word status the dashboard shows for one projected peer.

    ``sleeping`` replaces ``degraded`` for a power-managed peer that is out of
    reach: that is the accurate word for what is happening, and it keeps an
    operator from treating a planned suspension as an incident. An
    unreachable peer that is NOT power-managed stays ``degraded``-eligible
    through its ordinary health fields, because calling an arbitrary outage
    "asleep" would be a guess.
    """
    if peer.power_managed and peer.last_unreachable_at is not None:
        return "sleeping"
    if peer.last_error:
        return "degraded"
    return "healthy"


def _iso_value(value) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _cursor_datetime(value):
    if value is None or hasattr(value, "tzinfo"):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _memory_item_from_row(
    row,
    include_compressed: bool = False,
    include_embedding: bool = False,
) -> FederationMemoryItem:
    """Build a MemoryItem from a feed row.

    ``include_compressed`` populates ``compressed_content`` from the
    LEFT JOIN against memory_compressed_variants when the row has one
    (and the caller of the row-fetch actually selected the column).
    Receivers that don't recognize compressed_content fall through
    to the raw ``content`` with no behavior change.

    ``include_embedding`` populates ``embedding`` (base64 float32),
    ``embedding_model``, and ``embedding_dim`` when the feed_query
    selected those columns (per v6.1 F-1 copy_embeddings flow). Default
    off preserves v6.0 wire format. Empty/missing fields when the row
    has no embedding (NULL column or no join match).
    """
    row = _native_federation._redacted_row(row)
    compressed = None
    if include_compressed:
        try:
            compressed = row["compressed_content"]
        except (KeyError, IndexError):
            compressed = None
    try:
        archived_at = row["archived_at"]
    except (KeyError, IndexError):
        archived_at = None
    embedding_b64: Optional[str] = None
    embedding_model: Optional[str] = None
    embedding_dim: Optional[int] = None
    if include_embedding:
        try:
            raw = row["embedding"]
        except (KeyError, IndexError):
            raw = None
        if raw is not None:
            import base64

            # Backend-specific embedding shapes:
            #   - postgres pgvector: list[float] / str representation
            #   - oracle 26ai VECTOR: array.array / list of floats
            #   - sqlite mnemos: JSON text "[0.1, 0.2, ...]"
            #   - any bytes-like blob already in float32 LE
            if isinstance(raw, (bytes, bytearray, memoryview)):
                # Assume raw is float32 LE bytes (sqlite BLOB / db2 VARBINARY)
                embedding_b64 = base64.b64encode(bytes(raw)).decode("ascii")
                embedding_dim = len(raw) // 4
            elif isinstance(raw, str):
                # JSON text — parse + repack as float32 LE bytes
                try:
                    import array as _array

                    arr = _array.array("f", [float(v) for v in json.loads(raw)])
                    embedding_b64 = base64.b64encode(arr.tobytes()).decode("ascii")
                    embedding_dim = len(arr)
                except Exception:
                    embedding_b64 = None
            else:
                # List/tuple/array of floats (pg pgvector + oracle native)
                try:
                    import array as _array

                    floats = [float(v) for v in raw]
                    arr = _array.array("f", floats)
                    embedding_b64 = base64.b64encode(arr.tobytes()).decode("ascii")
                    embedding_dim = len(floats)
                except Exception:
                    embedding_b64 = None
        try:
            embedding_model = row["embedding_model"]
        except (KeyError, IndexError):
            embedding_model = None
    # Redact-at-retrieval over the federation feed (release-blocking
    # 2026-06-13): vaulted memories are already excluded at the SQL level
    # (feed_query namespace <> 'vault'), but an incidental credential span
    # in a world-readable CLEAN/REDACT memory must NOT cross to a remote
    # peer. Federation has no fleet/root "full content" scope — a peer is a
    # separate cluster — so every feed item is masked.
    #
    # F5 (adversarial review 2026-06-28): injection-defense `defend()` is
    # DELIBERATELY NOT applied here. The feed *replicates* memory content;
    # framing/quarantining at the producer would bake injection-defense
    # transforms into the peer's stored copy (a replication-fidelity loss),
    # and the consuming peer already frames at its own read path. The feed is
    # replication DATA — LLM-bound framing belongs at the consumer's read
    # boundary, not on the wire.
    return FederationMemoryItem(
        id=row["id"],
        federation_sequence=row.get("federation_sequence"),
        federation_event_sequence=row.get("federation_event_sequence"),
        content=row["content"],
        category=row["category"],
        subcategory=row["subcategory"],
        created=_iso_value(row["created"]) or "",
        updated=_iso_value(row["updated"]),
        metadata=row["metadata"],
        quality_rating=row["quality_rating"],
        compressed_content=compressed,
        verbatim_content=row["verbatim_content"],
        owner_id=row["owner_id"],
        namespace=row["namespace"],
        permission_mode=row["permission_mode"],
        source_model=row["source_model"],
        source_provider=row["source_provider"],
        source_session=row["source_session"],
        source_agent=row["source_agent"],
        archived_at=(_iso_value(archived_at)),
        archived=archived_at is not None,
        embedding=embedding_b64,
        embedding_model=embedding_model,
        embedding_model_source="configured" if embedding_b64 and embedding_model else None,
        embedding_dim=embedding_dim,
    )


def _state_recorded_model(item: Any, records: dict[str, dict]) -> None:
    """Name the model recorded with an outbound vector instead of the configured one.

    The feed query fills ``embedding_model`` with this node's current
    embedder, which may not be the one that produced an older vector.
    """
    encoded = getattr(item, "embedding", None)
    record = records.get(str(item.id)) if encoded else None
    if record is None:
        return
    import array
    import base64

    stored = verified_identity(record, array.array("f", base64.b64decode(encoded)).tolist())
    if stored is not None:
        # The version belongs to the name: ``name@version`` is another space than ``name``.
        item.embedding_model = full_model_name(stored["model"], stored.get("model_version"))
        item.embedding_model_source = "recorded"


def _feed_item_from_row(
    row,
    *,
    include_compressed: bool = False,
    include_embedding: bool = False,
) -> FederationMemoryItem | FederationConsolidationEvent | FederationWithdrawalEvent:
    try:
        item_type = row["type"]
    except (KeyError, IndexError):
        item_type = None
    if item_type == "consolidation":
        consolidated_at = row["consolidated_at"]
        return FederationConsolidationEvent(
            id=row["id"],
            consolidated_into=row["consolidated_into"],
            consolidated_at=_iso_value(consolidated_at) or "",
            federation_sequence=row.get("federation_sequence"),
            federation_event_sequence=row.get("federation_event_sequence"),
        )
    if item_type == "withdrawal":
        # F07: explicit withdrawal/tombstone signal for a row that has
        # left the live federation feed (deleted, archived, permission
        # narrowed offsite, or moved into the secret vault). The NATS
        # path already handles the same transition via a hard delete;
        # this brings the HTTP wire shape into parity so a polling
        # replica converges regardless of transport.
        withdrawn_at_raw = row["updated"]
        namespace_val = row.get("namespace") if hasattr(row, "get") else None
        return FederationWithdrawalEvent(
            id=row["id"],
            namespace=namespace_val if namespace_val else None,
            withdrawn_at=_iso_value(withdrawn_at_raw) or "",
            reason="ineligible",
            federation_sequence=row.get("federation_sequence"),
            federation_event_sequence=row.get("federation_event_sequence"),
        )
    if is_vault_designated(row):
        # Marked as vault data in its metadata, whatever its namespace says:
        # the content stays here and a peer that holds the row drops it.
        namespace_val = row.get("namespace") if hasattr(row, "get") else row["namespace"]
        return FederationWithdrawalEvent(
            id=row["id"],
            namespace=namespace_val or None,
            withdrawn_at=_iso_value(row["updated"]) or "",
            reason="ineligible",
            federation_sequence=row.get("federation_sequence"),
            federation_event_sequence=row.get("federation_event_sequence"),
        )
    return _memory_item_from_row(
        row,
        include_compressed=include_compressed,
        include_embedding=include_embedding,
    )


def _federation_visibility_filters() -> list[str]:
    # Match `/feed`: only local, explicitly world-readable memories are visible
    # to federation peers.
    return [_fed.eligible_for_federation("m")]


# #183: removed `_federation_tombstone_filters` — defined but
# never called. The actual federation filter list is built inline
# at the call sites that need it.


# ── Schema discovery (peers query this before deciding to sync) ──────────────


@router.get("/schema")
async def federation_schema(
    _: UserContext = Depends(_require_federation_role),
):
    """Return this node's mnemos_version + a coarse schema signature.

    Federation peers query this endpoint at the start of each sync to
    decide whether the local schema is compatible with theirs. The
    `signature` is the major.minor of mnemos_version — e.g. peers
    on different minor versions are flagged for the operator's
    `compat_mode` decision (strict vs permissive).

    A future v3.5/v4.0 evolution per docs/V3_5_CHARTER.md replaces
    this with a "core fields + extensions" contract; today's check
    is the minimum safe surface.

    `migrations_fingerprint` is a SHA256-prefix of the deployed
    migration filename list — peers compare this layered on top of
    `schema_signature` to catch branch-skew within a major.minor.
    """
    from mnemos._version import __version__ as _v
    from mnemos.domain.federation import _local_migrations_fingerprint, _store_fingerprint

    parts = _v.split(".")
    major_minor = f"{parts[0]}.{parts[1]}" if len(parts) >= 2 else _v
    fingerprint = await _store_fingerprint(_lc._persistence_backend)
    return {
        "mnemos_version": _v,
        "schema_signature": major_minor,
        "migrations_fingerprint": _local_migrations_fingerprint(),
        # M12 item 2 — which embedder produces this node's vectors. A replica
        # whose width/model differs must not copy them; the value is null
        # when the instance cannot resolve its own embedder, and a replica
        # must read null as "unverifiable", never as "matches".
        "embed_model": fingerprint.get("embed_model"),
        "embed_dim": fingerprint.get("embed_dim"),
        # Optional informational fields — peers may inspect to decide
        # whether their schema matches enough to pull. Not used as a
        # hard gate yet.
        "core_fields": [
            "id",
            "content",
            "category",
            "subcategory",
            "owner_id",
            "namespace",
            "permission_mode",
            "quality_rating",
            "created",
            "updated",
        ],
    }


# ── Admin: peer CRUD ─────────────────────────────────────────────────────────


async def _validate_peer_base_url(base_url: str) -> None:
    """Require https:// and reject SSRF targets for peer base URLs. Set FEDERATION_ALLOW_INSECURE=true
    to permit http:// (lab/local testing only — the peer auth token ships
    in clear over HTTP)."""
    from urllib.parse import urlparse
    from mnemos.core.config import get_settings
    from mnemos.webhooks.validation import validate_webhook_url

    settings = get_settings().federation
    await validate_webhook_url(base_url, allow_private=settings.allow_private)
    allow_insecure = get_settings().federation.allow_insecure
    parsed = urlparse(base_url)
    if parsed.scheme == "https":
        return
    if parsed.scheme == "http" and allow_insecure:
        logger.warning(
            "federation: registering insecure peer base_url=%s — auth token will be sent in cleartext",
            base_url,
        )
        return
    raise HTTPException(
        status_code=422,
        detail="peer base_url must use https:// (set FEDERATION_ALLOW_INSECURE=true to permit http, not for prod)",
    )


@router.post("/peers", response_model=FederationPeer, status_code=201)
async def register_peer(
    request: FederationPeerCreateRequest,
    _: UserContext = Depends(require_root),
):
    """Register a remote peer to pull from."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    await _validate_peer_base_url(request.base_url)
    # #168: compat_mode is now Literal["strict", "permissive"] in
    # the request model — Pydantic auto-422s before we get here.
    backend = require_federation_backend()
    try:
        async with backend.transactional() as tx:
            row = await backend.federation.create_peer(
                tx,
                name=request.name,
                base_url=request.base_url,
                auth_token=request.auth_token,
                namespace_filter=request.namespace_filter,
                category_filter=request.category_filter,
                enabled=request.enabled,
                sync_interval_secs=request.sync_interval_secs,
                compat_mode=request.compat_mode,
                # Sleeping-peer runtime (docs/federation-sleeping-peers.md):
                # the operator's per-peer flag, forwarded to the repository
                # (which accepts the kwarg on all six engines). Wording/level
                # only, never transport or timing; defaults to false.
                power_managed=request.power_managed,
            )
    except NotImplementedError as e:
        raise HTTPException(status_code=503, detail=str(e))
    logger.info(
        "federation: peer registered name=%s compat_mode=%s power_managed=%s",
        request.name,
        request.compat_mode,
        request.power_managed,
    )
    return _to_peer(row)


@router.get("/peers", response_model=FederationPeerListResponse)
async def list_peers(_: UserContext = Depends(require_root)):
    backend = require_federation_backend()
    async with backend.transactional() as tx:
        rows = await backend.federation.list_peers(tx)
    peers = [_to_peer(r) for r in rows]
    return FederationPeerListResponse(count=len(peers), peers=peers)


@router.get("/peers/{peer_id}", response_model=FederationPeer)
async def get_peer(peer_id: str, _: UserContext = Depends(require_root)):
    peer_id = parse_uuid_or_404(peer_id, "peer")
    backend = require_federation_backend()
    async with backend.transactional() as tx:
        row = await backend.federation.get_peer(tx, peer_id)
    if not row:
        raise HTTPException(status_code=404, detail="peer not found")
    return _to_peer(row)


@router.patch("/peers/{peer_id}", response_model=FederationPeer)
async def update_peer(
    peer_id: str,
    request: FederationPeerUpdateRequest,
    _: UserContext = Depends(require_root),
):
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    peer_id = parse_uuid_or_404(peer_id, "peer")
    # NG2-MN-017: use exclude_unset so an explicit null clears the
    # nullable filter columns while an absent field stays untouched.
    # Only namespace_filter / category_filter are nullable; a null for
    # any other column (name/base_url/auth_token/...) is a 422, never a
    # silent wipe of a required credential.
    updates = request.model_dump(exclude_unset=True)
    _NULLABLE_PEER_COLS = {"namespace_filter", "category_filter"}
    null_others = sorted(k for k, v in updates.items() if v is None and k not in _NULLABLE_PEER_COLS)
    if null_others:
        raise HTTPException(status_code=422, detail=f"cannot clear required fields: {null_others}")
    if not updates:
        raise HTTPException(status_code=422, detail="no fields to update")
    if "base_url" in updates:
        await _validate_peer_base_url(updates["base_url"])
    # #168: compat_mode is now Optional[Literal["strict",
    # "permissive"]] in the update model — Pydantic auto-422s on
    # invalid values before we get here.
    # Defense-in-depth: allow only whitelisted column names in the dynamic SET
    # clause. Keys come from a Pydantic model today but this prevents future
    # additions from accidentally enabling injection.
    _ALLOWED_PEER_COLS = {
        "name",
        "base_url",
        "auth_token",
        "namespace_filter",
        "category_filter",
        "enabled",
        "sync_interval_secs",
        "compat_mode",
        # Sleeping-peer runtime (docs/federation-sleeping-peers.md): the
        # per-peer power-managed flag (migration 0081). Wording/level only.
        "power_managed",
    }
    bad = set(updates.keys()) - _ALLOWED_PEER_COLS
    if bad:
        raise HTTPException(status_code=422, detail=f"unknown fields: {sorted(bad)}")
    backend = require_federation_backend()
    async with backend.transactional() as tx:
        row = await backend.federation.update_peer(tx, peer_id, updates)
    if not row:
        raise HTTPException(status_code=404, detail="peer not found")
    return _to_peer(row)


@router.delete("/peers/{peer_id}", status_code=204)
async def delete_peer(peer_id: str, _: UserContext = Depends(require_root)):
    """Remove a peer and the durable sync state that belongs to it.

    The repository does the whole removal in the transaction below: the
    peer row, the journal cursor, the sync-log rows and the receive fence
    (which is keyed by peer NAME) go together, so a peer registered again
    under the same name starts with no fence and receives its first event.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    peer_id = parse_uuid_or_404(peer_id, "peer")
    backend = require_federation_backend()
    # The domain helper deletes the row and drops the peer's labelled metric
    # series in the same step, so a deleted peer stops being reported.
    deleted = await _fed.delete_peer(backend, peer_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="peer not found")
    logger.info("federation: peer removed id=%s", peer_id)


@router.post("/peers/{peer_id}/sync", response_model=FederationSyncTriggerResponse)
async def trigger_sync(
    peer_id: str,
    _: UserContext = Depends(require_root),
):
    """Run a sync against a peer right now (blocks on completion)."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    peer_id = parse_uuid_or_404(peer_id, "peer")
    backend = require_federation_backend()
    try:
        # raise_on_unreachable: an operator who pressed the button expects to
        # be told the peer did not answer. The background worker leaves it off
        # and gets a backoff streak instead (docs/federation-sleeping-peers.md).
        pulled, new, updated = await _fed.sync_peer(backend, peer_id, raise_on_unreachable=True)
    except _fed.FederationPeerUnreachable as e:
        # The peer never answered — refused, timed out, or no route. MNEMOS
        # sends no wake packet; 504 names "the upstream did not answer".
        raise HTTPException(status_code=504, detail=str(e))
    except _fed.FederationSchemaIncompatible as e:
        # Confirmed mismatch (signature or fingerprint differs, or
        # peer durably 4xx-rejects /schema). Operator config issue —
        # 409 Conflict is the right shape for "I see the resource but
        # it conflicts with my expectations."
        raise HTTPException(status_code=409, detail=str(e))
    except _fed.FederationSchemaUnverifiable as e:
        # Peer responded with parseable error (e.g. /schema returns 200
        # but missing fields). 409 — the resource exists but the
        # contract is broken.
        raise HTTPException(status_code=409, detail=str(e))
    except _fed.FederationSchemaTransient as e:
        # Network/timeout/5xx — peer-side transient infra issue.
        # 503 is the right "try again later" shape.
        raise HTTPException(status_code=503, detail=str(e))
    except _fed.FederationSyncError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        # Genuinely missing peer (UUID not in federation_peers).
        raise HTTPException(status_code=404, detail=str(e))
    return FederationSyncTriggerResponse(
        pulled=pulled,
        new=new,
        updated=updated,
    )


@router.post("/peers/{peer_id}/anti-entropy", response_model=FederationAntiEntropyResponse)
async def trigger_anti_entropy(
    peer_id: str,
    _: UserContext = Depends(require_root),
    namespace: Optional[str] = Query(None, description="Namespace to compare; omit for all"),
    bucket_size: Optional[int] = Query(
        None,
        ge=_fed_digest.MIN_BUCKET_SIZE,
        le=_fed_digest.MAX_BUCKET_SIZE,
        alias="bucket",
    ),
):
    """Run one digest diff + bounded repair pass against a peer (M12 item 4).

    The scheduled worker runs this on its own cadence
    (``MNEMOS_FEDERATION_ANTI_ENTROPY_INTERVAL_SECS``); this endpoint is the
    operator's "repair now" trigger and returns the same report the worker
    logs. It never advances the sync cursor — repaired rows are outside the
    feed's sequence order and advancing to them would skip real events.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    from mnemos.domain.anti_entropy import AntiEntropyError, run_anti_entropy

    peer_id = parse_uuid_or_404(peer_id, "peer")
    backend = require_federation_backend()
    try:
        report = await run_anti_entropy(backend, peer_id, namespace=namespace, bucket_size=bucket_size)
    except AntiEntropyError as e:
        # "not found" is a client error on the addressed peer; anything else
        # is the peer not speaking /digest (pre-M12 build) or answering a
        # malformed document, which the cursor sync path is unaffected by.
        if "not found" in str(e):
            raise HTTPException(status_code=404, detail=str(e))
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    diff = report.get("diff") or {}
    return FederationAntiEntropyResponse(
        peer=report["peer"],
        namespace=report.get("namespace"),
        in_sync=bool(diff.get("in_sync", False)),
        differing_buckets=list(diff.get("differing_buckets") or []),
        checked_ids=report["checked_ids"],
        pulled=report["pulled"],
        restored=report["restored"],
        failed=list(report.get("failed") or []),
        truncated=report["truncated"],
        repaired_at=report["repaired_at"],
    )


@router.get("/peers/{peer_id}/log", response_model=FederationSyncLogResponse)
async def peer_sync_log(
    peer_id: str,
    _: UserContext = Depends(require_root),
    # F-10 (2026-10-31): the raw ``limit`` was unbounded, so a caller
    # could ask for an arbitrarily large sync-log page and the
    # repository would hand it straight to the SQL ``LIMIT``. Cap it at
    # the query-parameter boundary with FastAPI's ``Query``
    # constraints -- the same shape the federation feed route already
    # uses (``Query(100, ge=1, le=500)``).
    limit: int = Query(50, ge=1, le=500),
):
    peer_id = parse_uuid_or_404(peer_id, "peer")
    backend = require_federation_backend()
    async with backend.transactional() as tx:
        rows = await backend.federation.fetch_sync_log(tx, peer_id, limit)
    entries = [
        FederationSyncLogEntry(
            id=r["id"],
            started_at=_iso_value(r["started_at"]) or "",
            finished_at=_iso_value(r["finished_at"]),
            memories_pulled=r["memories_pulled"],
            memories_new=r["memories_new"],
            memories_updated=r["memories_updated"],
            error=r["error"],
            cursor_before=_iso_value(r["cursor_before"]),
            cursor_after=_iso_value(r["cursor_after"]),
            # F-1/F-5: the wire count and the embedding gap. Older rows
            # (or a backend that has not run the 0067 migration) simply
            # report zero.
            events_received=_opt_int(r, "events_received"),
            rows_without_embedding=_opt_int(r, "rows_without_embedding"),
            # F-2: events skipped because the replica is soft-deleted here.
            skipped_deleted=_opt_int(r, "skipped_deleted"),
        )
        for r in rows
    ]
    return FederationSyncLogResponse(count=len(entries), entries=entries)


def _opt_int(row, key, default: int = 0) -> int:
    """Read an optional integer column, tolerating absent columns/None."""
    try:
        value = row[key]
    except (KeyError, IndexError, TypeError):
        return default
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


@router.get("/status", response_model=FederationStatusResponse)
async def federation_status(_: UserContext = Depends(require_root_or_monitor)):
    backend = require_federation_backend()
    async with backend.transactional() as tx:
        rows = await backend.federation.list_peers(tx)
        # F-5: how many rows each peer contributed carry no embedding.
        # A replica in this state is FTS-only, so the gap belongs next
        # to the peer's other health signals.
        try:
            without_embedding = await backend.federation.count_federated_rows_without_embedding_per_peer(tx)
        except Exception:
            logger.exception("[federation/status] could not count rows without embedding")
            without_embedding = {}
    peers = [_to_peer(r, rows_without_embedding=without_embedding.get(r["name"], 0)) for r in rows]
    # M12 item 1 — keep the labelled gauges in step with the payload so a
    # scraper sees the same numbers whether or not a sync just ran. Pruning
    # here drops the series of a peer that is no longer configured.
    if _PROMETHEUS_AVAILABLE:
        publish_federation_peer_metrics(
            [(p.name, federation_status_values(p)) for p in peers],
            prune_missing=True,
        )
    # Sleeping peers (docs/federation-sleeping-peers.md): ``error_count``
    # counts peers with a recorded FAULT. A peer that is merely unreachable is
    # not in that population — ``record_unreachable_peer`` never writes
    # ``last_error`` — so a host that sleeps every night stops inflating the
    # number an operator alert rule fires on. The separate ``sleeping_count``
    # says how many peers are power-managed and out of reach, which is the
    # accurate word for it.
    return FederationStatusResponse(
        count=len(peers),
        enabled_count=sum(1 for p in peers if p.enabled),
        # A sleeping peer is not an error: it carries no recorded fault and is
        # reported as 'sleeping' when power-managed. The count keeps meaning
        # "peers with a recorded error", so alerting rules on it do not fire
        # for a host that is simply suspended.
        error_count=sum(1 for p in peers if p.last_error),
        sleeping_count=sum(1 for p in peers if peer_status_text(p) == "sleeping"),
        peers=peers,
    )


# ── Protocol: anti-entropy digest (decision M12 item 4) ─────────────────────

# One digest answers for the whole namespace; this bounds the rows read so a
# very large corpus degrades to a partial digest (which shows up as differing
# buckets and a bounded repair) instead of an unbounded query.
_DIGEST_ROW_LIMIT = 100_000


@router.get("/digest")
async def federation_digest(
    _: Optional[UserContext] = Depends(_require_federation_role),
    namespace: Optional[str] = Query(None, description="Namespace to digest; omit for all"),
    bucket_size: Optional[int] = Query(
        None,
        ge=_fed_digest.MIN_BUCKET_SIZE,
        le=_fed_digest.MAX_BUCKET_SIZE,
        alias="bucket",
        description="Number of hash buckets (rows are bucketed by SHA-256 of their id).",
    ),
    ids: Optional[str] = Query(
        None,
        description=(
            "Optional comma-separated memory ids. When given, the response is "
            "re-folded to those ids so a repairing replica gets the expected "
            "root for the buckets it is about to re-pull instead of a second "
            "whole-corpus answer."
        ),
    ),
):
    """Cheap summary of a namespace: hash buckets over (id, content_hash, updated).

    A replica diffs this against its own digest and re-pulls only the ids of
    the buckets whose Merkle roots differ — see
    ``mnemos.domain.replication_digest`` and ``mnemos.domain.anti_entropy``.
    The rows come from the same visibility predicate the feed uses, so a
    bucket can only ever describe rows the caller is allowed to see.
    """
    backend = require_federation_backend()
    try:
        async with backend.transactional() as tx:
            # Exact row shape for digesting: id, stored content_hash, and the
            # wire timestamp. A replica stores the *wire* `updated` (not its
            # own receive time) as federation_remote_updated, so hashing that
            # column on both sides makes the buckets comparable.
            rows = await backend.federation.list_namespace_digest_rows(
                tx,
                namespace=namespace,
                limit=_DIGEST_ROW_LIMIT,
            )
    except NotImplementedError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        if _is_db_disconnect(e):
            raise HTTPException(status_code=503, detail=database_disconnected_detail(e))
        raise

    # Resolve the width once, before it is echoed back: the document's
    # bucket_size and the bucket labels must describe the same partitioning
    # (omitted => the shared default, not "every row in bucket 0").
    width = _fed_digest.normalize_bucket_size(bucket_size)
    # The ABC ``list_namespace_digest_rows`` already scopes by ``namespace`` —
    # its row shape is ``{id, content_hash, updated}`` and carries no
    # ``namespace`` key, so re-filtering in memory would drop every row for a
    # namespaced request and hand the replica an empty digest. Trust the ABC.
    document = _fed_digest.build_namespace_digest(rows, bucket_size=width, namespace=namespace)
    if ids:
        wanted = [item.strip() for item in ids.split(",") if item.strip()]
        # ``rows`` is what makes the folded bucket's merkle_root describe the
        # subset it is attached to; without it the root is None (unverifiable).
        buckets = _fed_digest.filter_digest_by_namespace(document["buckets"], wanted, bucket_size=width, rows=rows)
        document = {**document, "row_count": sum(b["count"] for b in buckets), "buckets": buckets}
    return document


# ── Protocol: embedder fingerprint handshake (decision M12 item 2) ───────────


@router.post("/fingerprint")
async def federation_fingerprint(
    request: Request,
    _: UserContext = Depends(_require_federation_role),
):
    """A replica announces its embedder before pulling vectors from us.

    412 means "your space and mine disagree; I will keep refusing until one
    of us is re-embedded" — the replica then synchronizes content without
    vectors (earlier releases stop the sync). 200 means the caller may pull
    with copy_embeddings; it still checks the model of every vector.
    """
    try:
        incoming = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="fingerprint body must be JSON")
    if not isinstance(incoming, dict):
        raise HTTPException(status_code=400, detail="fingerprint body must be a JSON object")
    local = await _fed._store_fingerprint(_lc._persistence_backend)
    reason = _fed.fingerprint_refusal(local, incoming)
    if reason:
        logger.warning("federation: fingerprint handshake rejected: %s", reason)
        raise HTTPException(status_code=412, detail=reason)
    return {"ok": True, "embed_model": local.get("embed_model"), "embed_dim": local.get("embed_dim")}


# ── Protocol: serving peers pulling from us ──────────────────────────────────


@asynccontextmanager
async def _optional_feed_audit(backend, tx):
    """Keep optional head lookups separate from the feed's journal writes."""
    from mnemos.persistence.savepoint_state import is_transaction_fatal_error
    from mnemos.workers.audit_sealer import audit_chain_enabled

    enabled = audit_chain_enabled() and getattr(backend, "audit_chain", None) is not None
    failure = None
    try:
        async with tx.savepoint() if enabled else nullcontext():
            try:
                yield enabled
            except Exception as exc:
                failure = exc
                raise
    except Exception as exc:
        # Only a failed lookup with a successful rollback is optional. A
        # cursor must describe journal positions committed by this request.
        if failure is not None and (is_transaction_fatal_error(failure) or _is_db_disconnect(failure)):
            raise failure
        if exc is not failure:
            raise
        logger.exception("[federation/feed] audit chain-head lookup failed")


@router.get("/feed", response_model=FederationFeedResponse)
async def federation_feed(
    request: Request,
    _: UserContext = Depends(_require_federation_role),
    since: Optional[str] = Query(None, description="Opaque federation cursor"),
    namespace: Optional[str] = Query(None, description="Comma-separated namespace filter"),
    category: Optional[str] = Query(None, description="Comma-separated category filter"),
    limit: int = Query(100, ge=1, le=500),
    prefer_compressed: bool = Query(
        False,
        description=(
            "When true, prefer the engine-compressed variant from "
            "memory_compressed_variants over the raw memory.content "
            "for memories that have a compressed variant. Reduces "
            "wire bytes on cross-cluster federation pulls. The peer "
            "knows compression was applied because compressed_content "
            "is populated on the MemoryItem; raw content stays "
            "fetchable via /v1/federation/memory/{id} without the "
            "flag."
        ),
    ),
    copy_embeddings: bool = Query(
        False,
        description=(
            "v6.1 F-1 — when true, response MemoryItems include the "
            "``embedding`` (base64 float32), ``embedding_model``, and "
            "``embedding_dim`` fields so the receiver can ingest "
            "pre-computed vectors instead of re-embedding locally. "
            "Default off preserves v6.0 wire format. Per-call control: "
            "receiver sets this when its local federation_peers row "
            "has copy_embeddings=1 OR an out-of-band agreement with "
            "the source peer exists. See docs/v6.1-federation-embeddings"
            "-copy.md."
        ),
    ),
):
    """Serve memories for a remote peer to pull. Requires role='federation' or 'root'."""
    backend = require_federation_backend()

    since_ts: Optional[datetime] = None
    since_id: Optional[str] = None
    if since:
        try:
            cursor = _fed._decode_feed_cursor(since)
        except ValueError:
            raise HTTPException(status_code=400, detail="invalid federation cursor")
        since_ts = _fed._cursor_timestamp_for_db(cursor.updated)
        since_id = cursor.memory_id

    namespaces = [s.strip() for s in namespace.split(",") if s.strip()] if namespace else []
    categories = [s.strip() for s in category.split(",") if s.strip()] if category else []

    audit_heads: dict[str, tuple[str, str]] = {}
    recorded_models: dict[str, dict] = {}
    try:
        async with backend.transactional() as tx:
            rows = await backend.federation.feed_query(
                tx,
                since_updated=since_ts,
                since_id=since_id,
                namespaces=namespaces,
                categories=categories,
                limit=limit + 1,
                prefer_compressed=prefer_compressed,
                include_embedding=copy_embeddings,
            )
            if copy_embeddings and hasattr(getattr(backend, "memories", None), "fetch_embedding_models"):
                recorded_models = await backend.memories.fetch_embedding_models(tx, [str(r["id"]) for r in rows])
            # v6.2 M-2.2.1 chain-head piggyback. Gated by
            # MNEMOS_AUDIT_CHAIN=on + backend.audit_chain present.
            # Batch fetch via `get_latest_audit_entries_batch` -- one
            # SQL round-trip for all rows in the feed (PG: DISTINCT ON;
            # SQLite/Oracle: ROW_NUMBER() OVER PARTITION).
            async with _optional_feed_audit(backend, tx) as enabled:
                from mnemos.audit import entry_hash as _eh, memory_id_to_audit_bytes
                from mnemos.audit.crypto import AuditEntry as _AE
                from mnemos.audit.route_helper import verified_audit_entry_from_row as _verified_entry

                if enabled:
                    # Build memory_id list (skip consolidation + withdrawal
                    # rows; only live MemoryItem payloads carry audit-chain
                    # provenance to piggyback).
                    pairs: list[tuple[str, bytes]] = []
                    for r in rows:
                        try:
                            item_type = r.get("type") if hasattr(r, "get") else None
                        except (AttributeError, TypeError, KeyError):
                            item_type = None
                        if item_type in ("consolidation", "withdrawal"):
                            continue
                        mid_str = r["id"] if r else None
                        if not mid_str:
                            continue
                        pairs.append((mid_str, memory_id_to_audit_bytes(mid_str)))

                    if pairs:
                        mid_bytes_list = [p[1] for p in pairs]
                        latest_by_mid = await backend.audit_chain.get_latest_audit_entries_batch(tx, mid_bytes_list)
                        for mid_str, mid_bytes in pairs:
                            prev_row = latest_by_mid.get(mid_bytes)
                            if prev_row is None:
                                continue
                            # The verified rebuild recovers the payload
                            # version the entry was signed under, so the
                            # published head hash is the one the next local
                            # entry will chain to. A row that verifies under
                            # no version keeps the historical rebuild.
                            ent = _verified_entry(prev_row) or _AE(
                                entry_id=prev_row["entry_id"],
                                memory_id=prev_row["memory_id"],
                                prev_entry_id=prev_row.get("prev_entry_id"),
                                prev_entry_hash=prev_row.get("prev_entry_hash"),
                                op=prev_row["op"],
                                payload_hash=prev_row["payload_hash"],
                                writer_id=prev_row["writer_id"],
                                writer_pubkey=prev_row["writer_pubkey"],
                                signed_at=(
                                    prev_row["signed_at"].isoformat()
                                    if hasattr(prev_row["signed_at"], "isoformat")
                                    else str(prev_row["signed_at"])
                                ),
                            )
                            audit_heads[mid_str] = (
                                prev_row["entry_id"].hex(),
                                _eh(ent, prev_row["signature"]).hex(),
                            )
    except NotImplementedError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        if _is_db_disconnect(e):
            logger.warning(
                "[federation/feed] backend DB disconnected: %s: %s",
                type(e).__name__,
                e,
            )
            raise HTTPException(
                status_code=503,
                detail=database_disconnected_detail(e),
            )
        logger.exception("[federation/feed] unexpected error in feed_query")
        raise

    checkpoint = getattr(rows, "checkpoint", None)
    pending = getattr(rows, "pending", False)
    page_full = len(rows) > limit
    has_more = page_full or pending
    rows = rows[:limit]

    if checkpoint is not None and not page_full:
        next_cursor = _fed._encode_feed_cursor(datetime.now(timezone.utc), f"journal:{checkpoint}")
    elif rows and rows[-1]["updated"]:
        next_cursor = _fed._encode_feed_cursor(
            _cursor_datetime(rows[-1].get("cursor_updated", rows[-1]["updated"])),
            rows[-1].get("cursor_id", rows[-1]["id"]),
        )
    else:
        next_cursor = since

    if request is not None and not copy_embeddings and not audit_heads:
        try:
            return Response(
                content=_native_federation.serialize_feed_response(
                    rows,
                    next_cursor=next_cursor,
                    has_more=has_more,
                ),
                media_type="application/json",
            )
        except Exception:
            logger.exception("[federation/feed] native serialization failed; falling back to pydantic")

    memories = [
        _feed_item_from_row(r, include_compressed=prefer_compressed, include_embedding=copy_embeddings) for r in rows
    ]
    for item in memories:
        _state_recorded_model(item, recorded_models)
    # v6.2 M-2.2.1: attach chain heads to the outbound items. Only
    # MemoryItem variants (skip FederationConsolidationEvent rows).
    if audit_heads:
        for item in memories:
            try:
                mid = getattr(item, "id", None)
                if mid and mid in audit_heads:
                    eid, ehash = audit_heads[mid]
                    item.audit_latest_entry_id = eid
                    item.audit_latest_entry_hash = ehash
            except Exception:
                pass  # best-effort; never fail the feed on attach
    return FederationFeedResponse(
        memories=memories,
        next_cursor=next_cursor,
        has_more=has_more,
    )


@router.get(
    "/memory/{memory_id}", response_model=FederationMemoryItem | FederationWithdrawalEvent | FederationConsolidationEvent,
)
async def federation_memory(
    memory_id: str,
    _: UserContext = Depends(_require_federation_role),
    namespace: Optional[str] = Query(None, description="Comma-separated namespace filter"),
    category: Optional[str] = Query(None, description="Comma-separated category filter"),
):
    """Serve one visible memory for a remote peer. Requires role='federation' or 'root'."""
    backend = require_federation_backend()

    namespaces = [s.strip() for s in namespace.split(",") if s.strip()] if namespace else []
    categories = [s.strip() for s in category.split(",") if s.strip()] if category else []

    try:
        async with backend.transactional() as tx:
            row = await backend.federation.get_feed_memory(
                tx,
                memory_id,
                namespaces=namespaces,
                categories=categories,
            )
    except NotImplementedError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except Exception as e:
        if _is_db_disconnect(e):
            logger.warning(
                "[federation/memory] backend DB disconnected: %s: %s",
                type(e).__name__,
                e,
            )
            raise HTTPException(
                status_code=503,
                detail=database_disconnected_detail(e),
            )
        logger.exception("[federation/memory] unexpected error in get_feed_memory")
        raise

    if row is None:
        raise HTTPException(status_code=404, detail="memory not found")
    return _feed_item_from_row(row)


class FederationRedispatchRequest(BaseModel):
    memory_ids: list[str] = Field(default_factory=list, max_length=5000)


class FederationRedispatchResponse(BaseModel):
    requested: int
    redispatched: int


@router.post("/redispatch", response_model=FederationRedispatchResponse)
async def federation_redispatch(
    body: FederationRedispatchRequest,
    _: UserContext = Depends(_require_federation_role),
):
    """Re-publish current state for ids a replica lost locally.

    F-15 reconcile. Only the SOURCE can do this: the journal belongs to it,
    and the receiver's durable sequence fence means the original event can
    never be re-applied. This appends a new event per id, so the replica's
    ordinary pull picks the row up again.

    Re-advertising is not a reopen. ``redispatch_memory_ids`` only writes an
    event for a row that is still exportable and has no ``federation_source``;
    a withdrawn, archived, consolidated, vault or replicated row yields no
    event at all, so a revocation can never be replayed as live data.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    backend = require_federation_backend()

    try:
        async with backend.transactional() as tx:
            redispatched = await backend.federation.redispatch_federation_journal(tx, memory_ids=body.memory_ids)
    except NotImplementedError as e:
        raise HTTPException(status_code=503, detail=str(e))
    return FederationRedispatchResponse(requested=len(body.memory_ids), redispatched=redispatched)


class FederationParityResponse(BaseModel):
    report: dict[str, Any]


class FederationReconcileResponse(BaseModel):
    result: dict[str, Any]


@router.get("/peers/{peer_id}/parity", response_model=FederationParityResponse)
async def federation_peer_parity(
    peer_id: str,
    _: UserContext = Depends(_require_federation_role),
    page_size: int = Query(500, ge=1, le=5000),
    namespace: Optional[str] = Query(None, description="Comma-separated namespace filter"),
    category: Optional[str] = Query(None, description="Comma-separated category filter"),
):
    """Compare this node's replica of ``peer_id`` with the source.

    Run on the SOURCE host for a full comparison. Run on a replica and the
    report says so honestly: ``source.available`` is false and the
    source-side populations stay empty rather than misreporting the
    replica's own corpus as the peer's.
    """
    from mnemos.domain.federation.parity import replica_parity

    backend = require_federation_backend()
    namespaces = [s.strip() for s in namespace.split(",") if s.strip()] if namespace else []
    categories = [s.strip() for s in category.split(",") if s.strip()] if category else []
    try:
        report = await replica_parity(
            backend,
            peer_id,
            namespaces=namespaces,
            categories=categories,
            page_size=page_size,
        )
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    return FederationParityResponse(report=report)


@router.post("/peers/{peer_id}/reconcile", response_model=FederationReconcileResponse)
async def federation_peer_reconcile(
    peer_id: str,
    _: UserContext = Depends(_require_federation_role),
    apply: bool = Query(False, description="False (default) is a dry run"),
    page_size: int = Query(500, ge=1, le=5000),
    limit: Optional[int] = Query(None, ge=1, description="Cap the ids requested this run"),
):
    """Re-pull the ids the parity report calls missing. Dry run by default."""
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    from mnemos.domain.federation.parity import reconcile_peer

    backend = require_federation_backend()
    try:
        result = await reconcile_peer(
            backend,
            peer_id,
            apply=apply,
            page_size=page_size,
            limit=limit,
        )
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    return FederationReconcileResponse(result=result)


class FederationRepairResponse(BaseModel):
    result: dict[str, Any]


@router.post("/peers/{peer_id}/repair", response_model=FederationRepairResponse)
async def federation_peer_repair(
    peer_id: str,
    _: UserContext = Depends(_require_federation_role),
    dry_run: bool = Query(True, description="True (default) only lists what would be repaired"),
    page_size: int = Query(500, ge=1, le=5000),
):
    """Repair replica rows damaged before the replica fence existed.

    MN-24 / D-MN5. Dry run by default: lists the locally damaged replica
    rows (soft-deleted, archived, locally consolidated) and changes nothing.
    With ``dry_run=false`` deletes the damaged local copy plus its archive
    blob, clears the row's receive-state fence and the peer's journal
    cursors, so the next ordinary sync replays and re-pulls through the
    normal write path. Rows the source withdrew and consolidations the peer
    itself published are never touched. Before each DELETE, same-peer
    consolidation pointers targeting the row are detached (counted in
    ``detached_pointers``); a LOCAL row's pointer is never touched -- if
    it still blocks the DELETE the row is reported in ``failed``.
    """
    from mnemos.api.persistence_helpers import require_write_allowed

    require_write_allowed()
    from mnemos.domain.federation.repair import repair_fenced_replicas

    backend = require_federation_backend()
    try:
        result = await repair_fenced_replicas(
            backend,
            peer_id if peer_id != "all" else None,
            dry_run=dry_run,
            page_size=page_size,
        )
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    return FederationRepairResponse(result=result)
