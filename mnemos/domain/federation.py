"""Federation sync engine — pull memories from remote MNEMOS peers.

Pull model: each peer is a remote instance; we periodically fetch their
`/v1/federation/feed` endpoint with a Bearer token they issued us. Memories
are stored locally with id = `fed:{peer_name}:{remote_id}` and
`federation_source = peer_name`, dedupable on re-pull via the id + updated
timestamp.

Peers are configured via admin endpoints (api/handlers/federation.py). A
lifespan-owned worker iterates enabled peers on their individual sync
intervals.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import logging
import os
import re
import threading
import weakref
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Tuple, Union

import httpx

from mnemos.core import eligibility as _eligibility
from mnemos.core.persisted_text_classification import classify_persisted_text_fields
from mnemos.core.safe_http import (
    FEDERATION_POLICY,
    OutboundResponseTooLarge,
    ResponseBodyLimit,
    make_safe_client,
    max_response_bytes_from_settings,
    read_bounded_body,
)
from mnemos.domain.federation_peer_state import (
    classify_contact_failure,
    describe_state_change,
)
from mnemos.domain.memory_origin import (
    OriginValidationError,
    extract_origin,
    origin_metadata_update,
    reject_malformed_reserved_origin,
)
from mnemos.persistence.base import AuditPersistence, FederationPersistence, FederationRepository, Transaction
from mnemos.persistence.row_types import NonIntegralValueError, normalize_integer_row_value

FederationBackend = Union[FederationPersistence, AuditPersistence]

logger = logging.getLogger(__name__)


def _validated_replicated_metadata(meta_raw: Any, *, local_id: str) -> Dict[str, Any]:
    """Re-validate the reserved ``origin`` key on replicated metadata.

    A peer's feed item carries its metadata verbatim. Before the row is
    stored, the ``origin`` block is re-checked through the shared validator:
    a validated block is re-merged, and a malformed block is refused — the
    record is not stored and the refusal is surfaced in the replication result.
    """
    try:
        reject_malformed_reserved_origin(meta_raw, field="metadata.origin")
        origin_block = extract_origin(meta_raw)
        if origin_block is not None:
            meta_raw = origin_metadata_update(meta_raw, origin_block)
    except OriginValidationError as exc:
        logger.warning(
            "federation pull for memory %s carries a malformed origin; record refused: %s",
            local_id,
            exc,
        )
        # Refuse the record by raising a sentinel that callers can catch.
        raise OriginValidationError(
            f"federation record {local_id} refused due to malformed origin",
            field="metadata.origin",
        ) from exc
    return meta_raw


# ── Per-peer sync lock (F-1) ─────────────────────────────────────────────────
#
# The manual ``POST /v1/federation/peers/{id}/sync`` route and the
# background worker both call ``sync_peer`` for the same peer. Without a
# lock they overlap: both pull the same pages and both apply the same rows,
# so the applied-row count and the audit trail double. The lock is per
# peer, so different peers still sync concurrently.
#
# The lock is IN-PROCESS only. Two replicas (or a replica plus its
# source) are separate processes with separate databases; the durable
# sequence fence in ``federation_receive_state`` is what keeps those
# idempotent. This lock closes the in-process gap where one node ran
# two syncs of the same peer at once.
#
# The locks are keyed by (event loop, peer id). An ``asyncio.Lock`` binds
# to the loop that first awaits it under contention, so a single process
# that serves several loops over its lifetime (a CLI ``asyncio.run`` per
# command, a test that opens a fresh loop per case, the lifespan worker
# next to a one-shot CLI) would raise "is bound to a different event
# loop" on the second loop if the lock were shared. Keying by the running
# loop keeps each loop's locks independent and keeps the lock object on
# the loop that will actually await it.
#
# The outer map is a WeakKeyDictionary keyed by the event loop, so a
# finished loop's locks are collected with it. An ``id()``-keyed map
# would be wrong: CPython reuses ``id()`` values after a loop is
# garbage-collected, so a NEW loop could inherit the OLD loop's lock and
# bind it to the wrong loop.
_SYNC_LOCKS: "weakref.WeakKeyDictionary[Any, Dict[str, asyncio.Lock]]" = weakref.WeakKeyDictionary()
_SYNC_LOCKS_NO_LOOP: Dict[str, "asyncio.Lock"] = {}
_SYNC_LOCKS_GUARD = threading.Lock()

# Per-process lock for metrics publish to serialize acquire+publish and avoid
# stale snapshots from concurrent refreshes or peer deletion.
_METRICS_PUBLISH_LOCK = asyncio.Lock()


async def _peer_still_present(repo: Any, tx: Any, peer_id: str) -> bool:
    """Whether the peer still exists, under the lock that fences a deletion.

    A peer can be removed while a sync of that peer is in flight. The
    repository takes the peer's row lock here, so the answer is stable for
    the rest of the transaction: either the deletion already committed (the
    peer is gone and this sync must write nothing), or the deletion waits
    for this transaction and then purges whatever this transaction wrote.

    Repositories that predate the fence do not implement the method; for
    those the sync keeps its previous behaviour rather than failing.
    """
    lock = getattr(repo, "lock_peer_for_sync", None)
    if lock is None:
        return True
    return bool(await lock(tx, peer_id))


def _peer_sync_lock(peer_id: str) -> "asyncio.Lock":
    """Return the in-process lock guarding syncs of one peer."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        # No running loop: this is not a real sync path (sync_peer is
        # always awaited). Use a process-wide fallback registry so the
        # lock is still stable.
        loop = None
    with _SYNC_LOCKS_GUARD:
        if loop is None:
            registry = _SYNC_LOCKS_NO_LOOP
        else:
            registry = _SYNC_LOCKS.get(loop)
            if registry is None:
                registry = {}
                _SYNC_LOCKS[loop] = registry
        lock = registry.get(peer_id)
        if lock is None:
            lock = asyncio.Lock()
            registry[peer_id] = lock
        return lock


def _federation_allow_private() -> bool:
    """Lazy-read FEDERATION_ALLOW_PRIVATE so module import never loads config."""
    from mnemos.core.config import get_settings

    return get_settings().federation.allow_private


def _replica_staleness_bound_secs() -> float:
    """The read-side staleness bound, lazily read from configuration.

    Sleeping-peer runtime (docs/federation-sleeping-peers.md): the bound
    ``replica_read_allowed()`` / ``stale_replica_reason()`` apply when no
    explicit bound is passed. ``0`` (or anything non-positive) falls back to
    the module default, exactly as the guard itself does.
    """
    from mnemos.core.config import get_settings

    try:
        return float(get_settings().federation.replica_staleness_secs)
    except (TypeError, ValueError):
        from mnemos.domain.federation_peer_state import REPLICA_STALENESS_SECS

        return float(REPLICA_STALENESS_SECS)


def _backoff_cap_secs() -> float:
    """The sleeping-peer retry cap, lazily read from configuration.

    A non-positive value falls back to the module default
    (:data:`~mnemos.domain.federation_peer_state.BACKOFF_CAP_SECS`): the
    config field rejects ``0`` at validation, but a hand-built settings
    double must not collapse every delay to the peer's own interval.
    """
    from mnemos.core.config import get_settings

    try:
        cap = float(get_settings().federation.backoff_cap_secs)
    except (TypeError, ValueError):
        cap = 0.0
    if cap > 0:
        return cap
    from mnemos.domain.federation_peer_state import BACKOFF_CAP_SECS

    return float(BACKOFF_CAP_SECS)


# Keep this legacy module import-compatible while allowing additive
# submodules under mnemos/domain/federation/.
__path__ = [os.path.join(os.path.dirname(__file__), "federation")]

FEDERATION_HTTP_TIMEOUT = 30.0
FEDERATION_BATCH_LIMIT = 100
FEDERATION_ID_PREFIX = "fed:"
FEDERATION_CURSOR_LOWER_ID = ""
# Per-field size caps for incoming peer payloads. Hostile peers can otherwise
# fill disk by pushing 50MB blobs; these caps bound a single memory to ~1.5MB.
FEDERATION_MAX_CONTENT = 1_000_000  # 1 MB per content body
FEDERATION_MAX_METADATA = 64 * 1024  # 64 KB metadata json
FEDERATION_MAX_NAME = 256  # category/subcategory/namespace length

#: Fallback cap for a peer response when the settings cannot be read (a
#: settings build failure must not silently disable the bound). 64 MiB.
FEDERATION_DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024 * 1024


class FederationPeerResponseTooLarge(Exception):
    """A peer answered with more bytes than the response cap allows.

    Raised by the bounded read helper below. It is NOT a
    ``FederationSyncError``: the schema preflight maps its own failures
    onto the typed schema errors, and the pull path maps this one onto a
    transient sync failure. The message names the byte count so an
    operator can see the peer's actual answer size in ``last_error``.
    """


def _federation_max_response_bytes() -> int:
    """The outbound byte cap for a peer response (NG2-MN-004).

    Read live from the settings so an operator can change it without a
    rebuild. A settings that cannot be read falls back to the module
    constant: an unreadable settings must never widen the bound to
    "unlimited".
    """
    return max_response_bytes_from_settings("federation", FEDERATION_DEFAULT_MAX_RESPONSE_BYTES)


def _federation_body_limit() -> ResponseBodyLimit:
    """The :class:`ResponseBodyLimit` every peer read is measured against.

    Built from ``FEDERATION_POLICY`` (the untrusted-peer policy) and the
    live settings cap above; the reader below is the only place a peer
    body is counted.
    """
    return FEDERATION_POLICY.body_limit(_federation_max_response_bytes(), decoded=True)


async def _read_bounded_json(
    client: Any,
    url: str,
    *,
    params: Optional[Mapping[str, Any]] = None,
    headers: Optional[Mapping[str, str]] = None,
    max_bytes: Optional[int] = None,
) -> Tuple[Any, int]:
    """GET a peer URL and parse its JSON body under a hard byte cap.

    See :func:`_stream_bounded_json` for the bound itself. This is the
    GET-shaped wrapper.

    Returns ``(parsed_body, status_code)``; ``parsed_body`` is ``None``
    when the status is not a success. Raises
    ``FederationPeerResponseTooLarge`` when the cap is exceeded.
    """
    return await _stream_bounded_json(
        client,
        "GET",
        url,
        params=params,
        headers=headers,
        max_bytes=max_bytes,
    )


async def _post_bounded_json(
    client: Any,
    url: str,
    *,
    json_body: Any = None,
    headers: Optional[Mapping[str, str]] = None,
    max_bytes: Optional[int] = None,
    read_error_body: bool = False,
) -> Tuple[Any, int]:
    """POST to a peer URL and parse its JSON body under a hard byte cap.

    The POST counterpart of :func:`_read_bounded_json`; same streaming read
    and same cap.
    """
    return await _stream_bounded_json(
        client,
        "POST",
        url,
        json_body=json_body,
        headers=headers,
        max_bytes=max_bytes,
        read_error_body=read_error_body,
    )


async def _stream_bounded_json(
    client: Any,
    method: str,
    url: str,
    *,
    params: Optional[Mapping[str, Any]] = None,
    json_body: Any = None,
    headers: Optional[Mapping[str, str]] = None,
    max_bytes: Optional[int] = None,
    read_error_body: bool = False,
) -> Tuple[Any, int]:
    """Call a peer URL and parse its JSON body under a hard byte cap.

    The peer response is read as a STREAM (``client.stream`` +
    ``aiter_bytes``) and abandoned the moment it exceeds the cap, so the
    process never holds more than the cap (plus the chunk in flight) of
    peer payload in memory. ``r.json()`` cannot do this: httpx buffers the
    whole body before it is parsed, so a peer that answers with a multi-GB
    body takes the worker down.

    The byte count is taken over the DECODED body (``aiter_bytes``), so a
    peer cannot smuggle a huge body past the cap with a small compressed
    one.

    Returns ``(parsed_body, status_code)``. The status code is returned
    rather than raised so each caller keeps its own status semantics (the
    schema preflight distinguishes 5xx from 4xx; the pull path maps 401 and
    403 to their own errors). Every non-2xx — 3xx included, because the
    safe client never follows a redirect — comes back with ``None`` for
    the body. The response OBJECT is deliberately not
    returned: it is closed when the ``stream`` context exits, so it no
    longer describes the request once the caller sees it, and acting on it
    there is a bug waiting to be written. Callers turn a non-2xx status
    into their own error (:func:`_raise_for_peer_status` gives the generic
    pull paths the ``httpx.HTTPStatusError`` they used to get from
    ``raise_for_status``).

    An error body is not read at all (the caller only needs the status),
    unless ``read_error_body`` asks for it — the fingerprint exchange reads
    a 412's ``detail``. Either way it is bounded: a DECLARED length over the
    cap is refused before a byte is read, an error body is exactly as
    unbounded as a success one, and the declared length is the peer's own
    promise about it.

    Raises ``FederationPeerResponseTooLarge`` when the cap is exceeded.
    """
    limit = FEDERATION_POLICY.body_limit(
        int(max_bytes) if max_bytes else _federation_max_response_bytes(),
        decoded=True,
    )
    request_kwargs: Dict[str, Any] = {"params": params, "headers": headers}
    if json_body is not None:
        request_kwargs["json"] = json_body
    async with client.stream(method, url, **request_kwargs) as response:
        status_code = response.status_code
        content_length = response.headers.get("content-length")
        encoding_header = str(response.headers.get("content-encoding", "") or "").strip().lower()
        encoded_transfer = bool(encoding_header) and encoding_header not in ("", "identity")
        if (
            not encoded_transfer
            and content_length
            and content_length.isdigit()
            and int(content_length) > limit.max_bytes
        ):
            # A declared length over the cap needs no read at all; the
            # stream is abandoned before a byte of the body is consumed.
            # An ENCODED answer's declared length is the wire size, not
            # the size the peer sends this process, so it says nothing
            # about the decoded body: such an answer is always counted as
            # it is decoded rather than cleared on its header alone.
            raise FederationPeerResponseTooLarge(
                f"peer response exceeds {limit.max_bytes} bytes (read 0 of content-length {int(content_length)})"
            )
        if status_code >= 300 and not read_error_body:
            # 3xx included: the safe client never follows a redirect, so a
            # redirect is a failure and its body is not ours to parse.
            return None, status_code
        try:
            raw = await read_bounded_body(response, limit)
        except OutboundResponseTooLarge as e:
            # Decoded-body bound (a small compressed answer cannot expand
            # past the cap). Cancellation is not caught here: it reaches
            # the caller unchanged. The exception keeps the word "exceeds"
            # so both over-cap paths read the same to an operator.
            raise FederationPeerResponseTooLarge(
                f"peer response exceeds {limit.max_bytes} bytes (read {e.received})"
            ) from e
    try:
        return json.loads(raw.decode("utf-8")), status_code
    except (json.JSONDecodeError, UnicodeDecodeError):
        if status_code >= 300:
            # An unparseable non-2xx body says nothing the status does not.
            return None, status_code
        raise


def _raise_for_peer_status(method: str, url: str, status_code: int) -> None:
    """Raise ``httpx.HTTPStatusError`` for a non-2xx peer answer.

    The bounded read no longer hands back a live response object, so the
    pull paths rebuild the exception ``response.raise_for_status()`` used
    to raise: same type, same status, same message shape, and the same
    ``except httpx.HTTPError`` behaviour upstream already relies on.

    A redirect counts as a failure, exactly as it did before the cap: the
    safe client never follows one (the DNS pin must not be bypassed), so a
    3xx here means the peer URL is wrong. Reporting it as an empty page
    would stop a pull silently.
    """
    if 200 <= status_code < 300:
        return
    response = httpx.Response(status_code)
    request = httpx.Request(method, url)
    response.request = request
    response.raise_for_status()


def eligible_for_federation(alias: str = "m") -> str:
    return _eligibility.eligible_for_federation(alias)


class FederationFeedCursor(NamedTuple):
    updated: datetime
    memory_id: str


def _cursor_timestamp_for_wire(updated: datetime) -> str:
    if updated.tzinfo is None:
        updated = updated.replace(tzinfo=timezone.utc)
    else:
        updated = updated.astimezone(timezone.utc)
    return updated.isoformat().replace("+00:00", "Z")


def _cursor_timestamp_for_db(updated: datetime) -> datetime:
    if updated.tzinfo is None:
        return updated.replace(tzinfo=timezone.utc)
    return updated.astimezone(timezone.utc)


def _parse_cursor_timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _encode_feed_cursor(updated: datetime, memory_id: str) -> str:
    payload = {
        "updated": _cursor_timestamp_for_wire(updated),
        "id": memory_id,
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _decode_feed_cursor(raw: str) -> FederationFeedCursor:
    """Decode a compound federation cursor."""
    try:
        padded = raw + "=" * (-len(raw) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("cursor payload must be an object")
        updated_raw = payload.get("updated")
        if not isinstance(updated_raw, str):
            raise ValueError("cursor payload missing updated")
        updated = _parse_cursor_timestamp(updated_raw)
        memory_id = payload.get("id")
        if not isinstance(memory_id, str):
            raise ValueError("cursor payload missing id")
        return FederationFeedCursor(updated=updated, memory_id=memory_id)
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise ValueError("invalid federation cursor")


# Canonical quality_rating string: optional '-' sign (but not '-0'), then
# ASCII digits, no leading zeros (except a bare "0"). Refuses '+80', '-0',
# Unicode digits, whitespace, exponents, and fractions.
_QUALITY_RATING_STR_RE = re.compile(r"(0|-?[1-9][0-9]{0,2})", re.ASCII)


def _replicated_quality_rating(value: Any) -> int:
    """Normalize the wire ``quality_rating`` for a replicated memory.

    ``None`` keeps the historical default of 75. An integral value
    (including a ``Decimal`` or an exactly-integral ``float``) becomes a
    plain ``int``; a fractional or otherwise non-integer value is refused
    with ``ValueError`` rather than coerced, so a peer cannot store a
    quality_rating the integer-typed column cannot hold.

    A numeric STRING from an older peer is accepted only when it is a
    canonical integer string: an optional ``-`` sign followed by ASCII
    digits, with no leading zeros beyond a bare ``0``. Unicode digits
    (Arabic-Indic, Devanagari, etc.), ``+`` signs, ``-0``, whitespace,
    exponents, and fractions are all refused. ``bool`` is refused even
    though it is an ``int`` subclass, because a peer sending ``true``/
    ``false`` for a rating is malformed, not zero/one. The result must
    fall within ``0..100``; a value outside that range is refused.
    Note ``0`` now stays ``0`` — it used to become 75 through a
    truthiness fallback (``value or 75``), which is a deliberate fix: a
    peer that genuinely rated a record 0 must not be silently rewritten
    to the default.
    """
    if value is None:
        return 75
    # bool is a subclass of int; refuse it explicitly before any int check.
    if type(value) is bool:
        raise NonIntegralValueError("quality_rating", value)
    if type(value) is int:
        result = value
    elif type(value) is str:
        # Canonical integer string only: optional '-' + ASCII digits, no
        # leading zeros (except a bare "0"), no '+', no exponent, no
        # fraction, no whitespace, no Unicode digits.
        if not _QUALITY_RATING_STR_RE.fullmatch(value):
            raise NonIntegralValueError("quality_rating", value)
        result = int(value)
    else:
        # Decimal / float / anything else: integral-or-refuse.
        result = normalize_integer_row_value("quality_rating", value)
        if not isinstance(result, int) or isinstance(result, bool):
            raise NonIntegralValueError("quality_rating", value)
    if not (0 <= result <= 100):
        raise NonIntegralValueError("quality_rating", value)
    return result


def _cap(value, limit: int):
    """Truncate strings above `limit`. Pass-through for None/non-string."""
    if isinstance(value, str) and len(value) > limit:
        return value[:limit]
    return value


def _coerce_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


# ── Pull + store ─────────────────────────────────────────────────────────────


class FederationSchemaError(Exception):
    """Schema-compat preflight aborted the sync.

    Subclasses carry the kind of failure so the API surface can map
    to the right HTTP status (vs collapsing every sync_peer ValueError
    to 404 — Codex review-round-3 finding #2).
    """


class FederationSchemaIncompatible(FederationSchemaError):
    """Confirmed mismatch: peer responded but schema_signature or
    migrations_fingerprint differs from local. → HTTP 409."""


class FederationSchemaUnverifiable(FederationSchemaError):
    """Peer responded with a definitive 4xx (no /schema endpoint, bad
    auth, etc.) — peer is durably non-v3.4-compatible. → HTTP 409."""


class FederationSchemaTransient(FederationSchemaError):
    """Could not reach peer's /schema endpoint (network error, timeout,
    5xx). Sync should NOT consume the full sync_interval_secs — the
    next worker tick can retry. → HTTP 503."""


class FederationSyncError(RuntimeError):
    """A peer feed failed after schema preflight and the failure was recorded.

    Subclasses ``RuntimeError`` on purpose: the anti-entropy repair loop
    and the NATS nudge path already treat a ``RuntimeError`` from a pull as
    "this peer fetch failed, skip it" (see
    ``mnemos.domain.anti_entropy.repair_namespace``). A plain ``Exception``
    base would let a per-id failure escape and abort the whole pass.
    """


class FederationPeerUnreachable(RuntimeError):
    """The peer never answered. Recorded, logged at INFO, and NOT a fault.

    Sleeping-peer runtime (``docs/federation-sleeping-peers.md``). Raised by
    ``sync_peer`` only when ``raise_on_unreachable=True``. The manual trigger
    route sets that flag so an operator gets an explicit 504; the background
    worker also sets it and converts the exception into a bounded backoff
    streak rather than treating it as a sync fault. Either way the pass is
    recorded through the repository and no wake packet is sent.

    Subclasses ``RuntimeError`` for the same reason
    :class:`FederationSyncError` does: existing callers that treat "a
    ``RuntimeError`` from a pull means skip this peer" must keep working.
    """


def _peer_field(peer: Any, key: str, default: Any = None) -> Any:
    """Read an optional federation_peers column without exploding on old rows.

    M12 added columns (consecutive_failures, rows_last_sync, ...) that rows
    created before the migration — and the test doubles standing in for a
    repository — may not carry.
    """
    try:
        value = peer[key]
    except (KeyError, IndexError, TypeError):
        return default
    return default if value is None else value


def _utcnow() -> datetime:
    """Wall clock for lag maths. Indirected so tests can pin it."""
    return datetime.now(timezone.utc)


def _classify_schema_abort(
    abort_kind: Optional[str],
    schema_resp: Optional[Dict[str, Any]],
):
    """Classify a strict schema abort as unreachable, or None when it is a fault.

    Only a *transient* abort whose recorded reason says the peer never answered
    is unreachable. A 5xx, an unparseable body, a 4xx and a schema mismatch are
    all answered peers or configuration problems — those stay faults, so the
    manual trigger route keeps returning 503/409 for them.
    """
    if abort_kind != "transient" or not schema_resp:
        return None
    reason = str(schema_resp.get("reason") or "")
    classification = classify_contact_failure(reason)
    return classification if classification.unreachable else None


def _local_embedding_fingerprint() -> Dict[str, Optional[Any]]:
    """This node's embedder identity: which model produces vectors, at what width.

    Two nodes only agree on a vector if both the model *and* the dimension
    match — the same model name at a different width, or two models at the
    same width, both produce vectors that are meaningless to the other side.
    Either value may be None when the instances cannot agree on a knob; None
    means "unresolved", which callers must treat as unverifiable rather than
    as a match.

    The model is the one ``mnemos.runtime.embedder`` actually loads, not the
    legacy ``providers.inference_embed_model`` field: that field is documented
    "retained for installer compatibility only, no longer read by the runtime",
    is empty on a default install, and reading it made every default-configured
    node report ``unresolved`` and durably 412 every peer — or, worse, report a
    stale name and match a peer whose vectors it cannot compare.

    Resolution order mirrors the runtime: an explicit ``MNEMOS_EMBED_HTTP_MODEL``
    only describes the model when the HTTP backend is the one in use; otherwise
    the identity is the GGUF the local backend loads (``embed_model_path``).
    """
    embed_model: Optional[str] = None
    embed_dim: Optional[int] = None
    try:
        from mnemos.core.config import (
            embed_backend_env,
            embed_http_model_env,
            embed_http_model_override,
            embed_model_path_env,
            get_settings,
            runtime_env_value,
        )

        backend = (embed_backend_env() or "").strip().lower()
        http_model = (embed_http_model_override() or "").strip()
        # ``embed_model_path_env()`` substitutes a default GGUF path, so a
        # non-empty result does not mean the operator chose a local model.
        # Only an explicitly-set path names this node's weights; the raw
        # environment value is the only way to tell "configured" from
        # "defaulted".
        explicit_path = runtime_env_value("MNEMOS_EMBED_MODEL_PATH", "").strip()
        if backend == "http" or (backend == "auto" and not explicit_path):
            # ``auto`` never selects HTTP (see embedder._select_backend), but it
            # is also what is reported when nothing is configured at all. In
            # that case the HTTP model is the fleet's stated identity and the
            # GGUF default is not a fact about this node.
            embed_model = http_model or (embed_http_model_env() or "").strip() or None
        else:
            # Every in-process backend (llamacpp / openvino / cix-npu)
            # describes the same weights by path.
            chosen_path = explicit_path or (embed_model_path_env() or "").strip()
            embed_model = os.path.basename(chosen_path) if chosen_path else (http_model or None)
        settings = get_settings()
        dim = getattr(settings.database, "embedding_dim", None)
        embed_dim = int(dim) if dim else None
    except NameError:
        # A missing module-level import (``os``, a config helper) is a code
        # defect, not an unresolved embedder. Letting it surface beats the
        # previous bare ``except Exception``, which turned it into
        # ``embed_model=None`` — every peer then durably 412s with no
        # traceback anywhere in the logs.
        raise
    except Exception:
        # Any *config-shape* problem is "unresolved", which callers treat as
        # unverifiable rather than as a match.
        embed_model = None
        embed_dim = None
    return {"embed_model": embed_model, "embed_dim": embed_dim}


def fingerprint_mismatch_reason(local: Mapping[str, Any], peer: Mapping[str, Any]) -> Optional[str]:
    """Why copying ``peer``'s vectors into ``local``'s space is unsafe, if it is.

    Returns None only when both sides are known and agree. An unknown value on
    either side is reported as unverifiable — never as compatible (the same
    fail-closed rule ``_store_memories`` applies per row).
    """
    local_model = local.get("embed_model")
    local_dim = local.get("embed_dim")
    peer_model = peer.get("embed_model")
    peer_dim = peer.get("embed_dim")
    if not local_model or not local_dim:
        return (
            f"local embedder unresolved (embed_model={local_model} embed_dim={local_dim}); cannot verify peer vectors"
        )
    if not peer_model or not peer_dim:
        return f"peer embedder unresolved (embed_model={peer_model} embed_dim={peer_dim}); cannot verify peer vectors"
    if peer_model != local_model or peer_dim != local_dim:
        return (
            f"embed_dim/embed_model mismatch: peer embed_model={peer_model} embed_dim={peer_dim} "
            f"local embed_model={local_model} embed_dim={local_dim}"
        )
    return None


async def post_peer_fingerprint(
    base_url: str,
    auth_token: str,
    fingerprint: Mapping[str, Any],
    *,
    client: Any | None = None,
) -> Dict[str, Any]:
    """Announce our embedder fingerprint to the peer before a sync.

    The *source* is the only side that can decide whether the vectors it is
    about to ship are usable by this replica, so the replica states its
    fingerprint and the peer answers. A 412 is a durable rejection of the
    sync (the peer will keep refusing until one side changes model or width);
    anything else that is not a 2xx is treated as unverifiable.

    Peers that pre-date this endpoint answer 404/405 and have no fingerprint
    to compare — we report ``ok: True`` with ``supported: False`` and the
    per-row dimension guard in ``_store_memories`` still protects the space.
    """
    url = base_url.rstrip("/") + "/v1/federation/fingerprint"
    headers = {"Authorization": f"Bearer {auth_token}"}
    owns_client = client is None
    if owns_client:
        client, _ = await make_safe_client(
            url,
            timeout=10.0,
            allow_private=_federation_allow_private(),
        )
    try:
        # NG2-MN-004: the 412 body is the only one this call reads, and a
        # peer is free to make it as large as it likes. Read it under the
        # same cap as every other peer response instead of buffering it
        # with ``resp.json()``; a body over the cap is unverifiable, the
        # same as an unparseable one.
        try:
            body, status_code = await _post_bounded_json(
                client,
                url,
                json_body=dict(fingerprint),
                headers=headers,
                read_error_body=True,
            )
        except FederationPeerResponseTooLarge as e:
            logger.warning("federation: fingerprint exchange body too large: %s", e)
            return {"ok": False, "supported": True, "status": None, "reason": str(e)}
        except (json.JSONDecodeError, UnicodeDecodeError) as parse_err:
            # A 2xx whose body is not JSON accepted nothing.
            return {
                "ok": False,
                "supported": True,
                "status": 200,
                "reason": f"fingerprint exchange response is not valid JSON: {parse_err}",
            }
    finally:
        if owns_client:
            await client.aclose()
    if status_code in (404, 405):
        return {"ok": True, "supported": False, "status": status_code}
    if status_code == 412:
        reason = "fingerprint rejected by peer (412)"
        if isinstance(body, dict) and body.get("detail"):
            reason = str(body["detail"])
        return {"ok": False, "supported": True, "status": 412, "reason": reason}
    if status_code >= 400:
        return {
            "ok": False,
            "supported": True,
            "status": status_code,
            "reason": f"fingerprint exchange failed: http {status_code}",
        }
    return {"ok": True, "supported": True, "status": status_code, "body": body if isinstance(body, dict) else {}}


async def _check_peer_schema(
    base_url: str,
    auth_token: str,
    name: str,
) -> Dict[str, Any]:
    """GET peer's /v1/federation/schema.

    Returns a dict — never raises. Shape:
        {"ok": True,  "mnemos_version": str, "schema_signature": str,
         "migrations_fingerprint": str|None, "embed_model": str|None,
         "embed_dim": int|None}
        {"ok": False, "transient": bool, "reason": str}

    ``embed_model``/``embed_dim`` are the peer's embedder fingerprint. Older
    peers omit them; they come back as None, which callers must read as
    "unverifiable", never as "matches".

    `ok=False` + `transient=False` means the peer responded but is
    durably incompatible (4xx, missing fields). Strict mode MUST
    treat as a hard fail (Codex review-round-1 finding #1).

    `ok=False` + `transient=True` means we could not reach the peer
    (network error, timeout, 5xx). Strict mode should retry on the
    next worker tick rather than burning the full sync_interval_secs
    (Codex review-round-3 finding #1).
    """
    url = f"{base_url.rstrip('/')}/v1/federation/schema"
    # F1 (adversarial review 2026-06-28): re-validate the peer URL against the
    # SSRF blocklist at fetch time and pin DNS so a DNS-rebinding TOCTOU
    # between peer registration and this sync cannot redirect the
    # authenticated pull (carrying the peer bearer token) to an
    # internal/metadata endpoint. A validation failure is durable: the
    # peer URL is misconfigured or compromised and retrying will not help.
    try:
        client, _ = await make_safe_client(
            url,
            timeout=10.0,
            allow_private=_federation_allow_private(),
        )
    except Exception as e:
        logger.warning("federation: peer %s URL rejected (SSRF/DNS): %s", name, e)
        return {"ok": False, "transient": False, "reason": f"url-rejected: {type(e).__name__}: {e}"}
    try:
        async with client:
            # NG2-MN-004: the schema body is read under the same byte cap as
            # the feed body. A peer that answers /schema with a huge body is
            # a transient failure of that peer, not a durable one: the
            # shape it would have sent is unknown, so the sync must be
            # retried rather than burning the peer's whole sync interval.
            try:
                data, status_code = await _read_bounded_json(
                    client,
                    url,
                    headers={"Authorization": f"Bearer {auth_token}"},
                )
            except FederationPeerResponseTooLarge as e:
                logger.warning(
                    "federation: peer %s /schema response too large (transient): %s",
                    name,
                    e,
                )
                return {
                    "ok": False,
                    "transient": True,
                    "reason": f"peer {name}: {e}",
                }
            except (json.JSONDecodeError, UnicodeDecodeError) as parse_err:
                # 200 but unparseable JSON — durable shape problem.
                return {
                    "ok": False,
                    "transient": False,
                    "reason": f"unparseable schema response: {parse_err}",
                }
            if status_code >= 500:
                # 5xx — transient infra failure on the peer.
                logger.warning(
                    "federation: peer %s /schema returned %d (transient)",
                    name,
                    status_code,
                )
                return {
                    "ok": False,
                    "transient": True,
                    "reason": f"http {status_code}",
                }
            if status_code >= 300:
                # A redirect is never followed (the DNS pin must not be
                # bypassed), so it is a peer-URL problem to retry, not a
                # verdict on the peer's schema.
                if status_code < 400:
                    logger.warning(
                        "federation: peer %s /schema returned %d without following it (transient)",
                        name,
                        status_code,
                    )
                    return {
                        "ok": False,
                        "transient": True,
                        "reason": f"http {status_code}",
                    }
                # 4xx — durable: peer doesn't speak the protocol or
                # rejected the auth. Pre-v3.4 peers land here too.
                logger.info(
                    "federation: peer %s /schema returned %d — peer may pre-date v3.4 federation_compat",
                    name,
                    status_code,
                )
                return {
                    "ok": False,
                    "transient": False,
                    "reason": f"http {status_code}",
                }
            if not isinstance(data, dict):
                # 200 but not a JSON object — durable shape problem.
                return {
                    "ok": False,
                    "transient": False,
                    "reason": f"unparseable schema response: expected a JSON object, got {type(data).__name__}",
                }
            mnemos_version = data.get("mnemos_version")
            schema_signature = data.get("schema_signature")
            if not mnemos_version or not schema_signature:
                return {
                    "ok": False,
                    "transient": False,
                    "reason": "missing mnemos_version or schema_signature",
                }
            embed_dim = data.get("embed_dim")
            try:
                embed_dim = int(embed_dim) if embed_dim is not None else None
            except (TypeError, ValueError):
                embed_dim = None
            return {
                "ok": True,
                "mnemos_version": mnemos_version,
                "schema_signature": schema_signature,
                # Optional — older v3.4 builds may not return it; treat
                # as None and skip fingerprint comparison if absent.
                "migrations_fingerprint": data.get("migrations_fingerprint"),
                # M12 item 2 — embedder fingerprint. None on peers older
                # than this release; callers must not read that as a match.
                "embed_model": data.get("embed_model") or None,
                "embed_dim": embed_dim,
            }
    # Codex review-round-4 finding #2 — expand transient envelope to
    # include the rest of httpx's retryable transport errors. Keep
    # local/config failures (InvalidURL, UnsupportedProtocol,
    # LocalProtocolError) durable so a misconfigured peer doesn't
    # spin forever on transient retries.
    except (
        httpx.ConnectError,
        httpx.ConnectTimeout,
        httpx.ReadTimeout,
        httpx.WriteTimeout,
        httpx.PoolTimeout,
        httpx.NetworkError,
        httpx.RemoteProtocolError,
        httpx.ProxyError,
    ) as e:
        logger.warning(
            "federation: peer %s /schema fetch failed (transient): %s",
            name,
            e,
        )
        return {
            "ok": False,
            "transient": True,
            "reason": f"{type(e).__name__}: {e}",
        }
    except (httpx.InvalidURL, httpx.UnsupportedProtocol, httpx.LocalProtocolError) as e:
        logger.warning(
            "federation: peer %s /schema config error: %s",
            name,
            e,
        )
        return {
            "ok": False,
            "transient": False,
            "reason": f"{type(e).__name__}: {e}",
        }
    except Exception as e:
        # Unrecognized — record but treat as durable so transient
        # backoff doesn't loop forever on a programming error.
        logger.warning(
            "federation: peer %s /schema fetch failed: %s",
            name,
            e,
        )
        return {
            "ok": False,
            "transient": False,
            "reason": f"{type(e).__name__}: {e}",
        }


_MIGRATIONS_FINGERPRINT_CACHE: Optional[str] = None


def _local_migrations_fingerprint() -> str:
    """Deterministic SHA256-prefix over (filename, content) of every
    migration in the deployed source tree.

    Codex review-round-1 finding #3 + round-7 finding #1: hashing
    filenames alone misses content drift — a downstream fork could
    edit the SQL inside an existing filename without changing the
    name. Hashing filename + file content catches that case. We
    cache the result at module load (migrations are immutable in a
    deployed container; recomputing on every /schema GET would burn
    disk I/O for no signal change).

    Limitations (deliberately deferred to V3_5_CHARTER):
      - We hash *deployed* migration files, not migrations *applied*
        to the running database. A migration that failed at apply-
        time still contributes to the fingerprint. Closing this gap
        means querying information_schema (or a migration ledger
        table) at /schema-serving time, which is more expensive and
        scoped for the "core fields + extensions" contract work.
      - The hash includes every deployed SQL migration, including numbered and
        backend-specific directories. Handler-level contract changes (new
        endpoints, payload shape changes) are not captured here;
        mnemos_version + schema_signature carry that signal.
    """
    global _MIGRATIONS_FINGERPRINT_CACHE
    if _MIGRATIONS_FINGERPRINT_CACHE is not None:
        return _MIGRATIONS_FINGERPRINT_CACHE
    import hashlib
    from pathlib import Path

    db_dir = Path(__file__).resolve().parents[2] / "mnemos" / "db_migrations"
    if not db_dir.is_dir():
        _MIGRATIONS_FINGERPRINT_CACHE = ""
        return ""
    h = hashlib.sha256()
    for p in sorted(db_dir.rglob("*.sql"), key=lambda path: path.relative_to(db_dir).as_posix()):
        relative_name = p.relative_to(db_dir).as_posix()
        h.update(relative_name.encode("utf-8"))
        h.update(b"\0")
        try:
            h.update(p.read_bytes())
        except OSError:
            # Permission/IO error reading a migration file — record
            # the name + a sentinel so the result still differentiates
            # this deployment from one where the file is readable.
            h.update(b"<unreadable>")
        h.update(b"\0\0")
    _MIGRATIONS_FINGERPRINT_CACHE = h.hexdigest()[:16]
    return _MIGRATIONS_FINGERPRINT_CACHE


def _peer_row_name(row: Any) -> Optional[str]:
    """The peer name of a persisted peer row, whatever shape it has.

    Rows reach the domain as dicts (SQLite/Oracle/MySQL), driver records
    (asyncpg) or test doubles, so the lookup is shape-agnostic.
    """
    getter = getattr(row, "get", None)
    name = None
    if callable(getter):
        try:
            name = getter("name", None)
        except Exception:
            name = None
    if name is None:
        name = getattr(row, "name", None)
    return str(name) if name else None


async def publish_peer_metrics(backend: FederationBackend) -> None:
    """Publish the per-peer gauges from the persisted peer rows.

    Called after a sync pass so a ``/metrics`` scrape reflects the newest
    persisted result without anybody having to call GET /status first. The
    rows are the ones the database holds, so the gauges and the status
    payload cannot drift apart.

    Peers that are no longer configured have their labelled series dropped
    here, so a stale peer name does not linger in the metric surface (and
    the label cardinality stays bounded by the configured peers).
    """
    from mnemos.core.observability import (
        federation_peer_metric_values,
        publish_federation_peer_metrics,
    )

    # Serialize acquire+publish to avoid stale snapshots from concurrent
    # refreshes or peer deletion. Gauges are process-local.
    async with _METRICS_PUBLISH_LOCK:
        try:
            async with backend.transactional() as tx:
                rows = await backend.federation.list_peers(tx)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("federation: could not read peers for metrics")
            return
        try:
            publish_federation_peer_metrics(
                [
                    (name, federation_peer_metric_values(row))
                    for row, name in ((row, _peer_row_name(row)) for row in rows)
                    if name
                ],
                prune_missing=True,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("federation: metrics publication failed")
            # Best-effort: never raise, preserve sync outcome
            return


async def delete_peer(backend: FederationBackend, peer_id: str) -> bool:
    """Delete one peer and drop its labelled metric series.

    The name is read inside the same transaction as the delete, so the
    series of the deleted peer stops being reported by the next scrape
    instead of lingering under a stale label.
    """
    from mnemos.core.observability import remove_federation_peer_metrics

    async with backend.transactional() as tx:
        row = await backend.federation.get_peer(tx, peer_id)
        deleted = await backend.federation.delete_peer(tx, peer_id)
    if not deleted:
        return False
    name = _peer_row_name(row) if row is not None else None
    if name:
        remove_federation_peer_metrics([name])
    return True


async def sync_peer(
    backend: FederationBackend,
    peer_id: str,
    *,
    raise_on_unreachable: bool = False,
) -> Tuple[int, int, int]:
    """Run a full sync against one peer. Returns (pulled, new, updated).

    Pre-flight: query peer's /v1/federation/schema and compare
    schema_signature (major.minor) against ours. If mismatched and
    peer.compat_mode == 'strict', abort the sync with a clear error.
    Operators must explicitly set compat_mode='permissive' on a peer
    to allow cross-version sync.

    F-1: the per-peer lock keeps the manual trigger route and the
    background worker from syncing the same peer at the same time.

    ``raise_on_unreachable`` (sleeping-peer runtime, see
    ``docs/federation-sleeping-peers.md``) lets a caller distinguish "the peer
    never answered" from "the peer answered with an error". The manual trigger
    route sets it and returns 504 when the peer does not answer. The background
    worker also sets it, catches :class:`FederationPeerUnreachable`, and uses
    it to build a bounded backoff streak without counting the pass as a fault.
    Either way the pass is recorded through the repository and no wake packet is
    sent.
    """
    async with _peer_sync_lock(peer_id):
        try:
            return await _sync_peer_locked(backend, peer_id, raise_on_unreachable=raise_on_unreachable)
        finally:
            # The gauges are refreshed from the persisted peer rows after
            # every pass — successful or failed — so a scrape reflects the
            # newest result without waiting for a GET /status.
            await publish_peer_metrics(backend)


async def _sync_peer_locked(
    backend: FederationBackend,
    peer_id: str,
    *,
    raise_on_unreachable: bool = False,
) -> Tuple[int, int, int]:
    """The body of :func:`sync_peer`, run under the per-peer lock."""
    repo = backend.federation
    async with backend.transactional() as tx:
        peer = await repo.get_sync_peer(tx, peer_id)
    if not peer:
        raise ValueError(f"peer {peer_id} not found")
    if not peer["enabled"]:
        logger.info("federation: peer %s disabled — skipping", peer["name"])
        return 0, 0, 0
    cursor_before = _coerce_datetime(peer["last_sync_cursor"])

    # Schema-compatibility pre-flight (added in v3.4 federation_compat).
    # See db/migrations_v3_4_federation_compat.sql for column meaning.
    from mnemos._version import __version__ as _local_v

    _local_parts = _local_v.split(".")
    local_signature = f"{_local_parts[0]}.{_local_parts[1]}" if len(_local_parts) >= 2 else _local_v
    local_migrations_fingerprint = _local_migrations_fingerprint()
    schema_resp = await _check_peer_schema(
        peer["base_url"],
        peer["auth_token"],
        peer["name"],
    )

    schema_abort_reason: Optional[str] = None
    schema_abort_kind: Optional[str] = None  # 'incompat'|'unverifiable'|'transient'
    peer_version: Optional[str] = None
    peer_fingerprint: Dict[str, Any] = {"embed_model": None, "embed_dim": None}
    local_fingerprint = _local_embedding_fingerprint()
    if schema_resp["ok"]:
        peer_fingerprint = {
            "embed_model": schema_resp.get("embed_model"),
            "embed_dim": schema_resp.get("embed_dim"),
        }
        peer_version = schema_resp["mnemos_version"]
        peer_signature = schema_resp["schema_signature"]
        peer_migrations_fingerprint = schema_resp.get("migrations_fingerprint")
        # Compatibility is decided on the MAJOR version, not major.minor.
        # Requiring an exact major.minor match meant a 6.0 peer refused a 6.1
        # peer outright, so every rolling upgrade broke federation across the
        # whole fleet until an operator hand-set compat_mode=permissive on each
        # peer. Minor releases are backwards compatible by our own versioning
        # contract, so same-major peers federate by default; a major difference
        # still aborts.
        peer_major = peer_signature.split(".")[0] if peer_signature else ""
        local_major = local_signature.split(".")[0]
        same_minor = peer_signature == local_signature
        sig_match = bool(peer_major) and peer_major == local_major
        if not sig_match:
            schema_abort_reason = (
                f"schema mismatch: peer={peer_signature} ({peer_version}) local={local_signature} ({_local_v})"
            )
            schema_abort_kind = "incompat"
        elif not same_minor:
            # Same major, different minor: the migration sets legitimately
            # differ, so a fingerprint comparison would always "mismatch" and
            # is meaningless here. Record the skew and proceed.
            logger.info(
                "federation: peer %s is %s and we are %s — same major, "
                "syncing without a migrations-fingerprint comparison",
                peer["name"],
                peer_version,
                _local_v,
            )
        elif local_migrations_fingerprint == "":
            # We can't compute our own fingerprint (e.g. test rig
            # without a db/ directory). Falling back to signature-only
            # is the only option — accept.
            pass
        elif peer_migrations_fingerprint is None:
            # Codex review-round-6 finding #1 — peer at same major.minor
            # but doesn't expose migrations_fingerprint. Treat as
            # unverifiable in strict (peer might be a forked v3.4 with
            # extra/missing migrations). Operator can flip to permissive
            # if they trust the peer.
            schema_abort_reason = (
                f"peer {peer_version} matches signature {local_signature} "
                f"but does not expose migrations_fingerprint — cannot "
                f"verify same-minor schema drift"
            )
            schema_abort_kind = "unverifiable"
        elif peer_migrations_fingerprint != local_migrations_fingerprint:
            schema_abort_reason = (
                f"migrations fingerprint mismatch within {local_signature}: "
                f"peer={peer_migrations_fingerprint} local={local_migrations_fingerprint} "
                f"(peer={peer_version} local={_local_v})"
            )
            schema_abort_kind = "incompat"
    else:
        # Codex finding #1 (round 1) + #1 (round 3) — distinguish
        # transient (network/timeout/5xx) from durable (4xx, parse).
        # Both fail strict, but transient should NOT burn the full
        # sync_interval_secs — see strict-abort branch below.
        schema_abort_reason = f"schema unverifiable ({schema_resp['reason']})"
        schema_abort_kind = "transient" if schema_resp.get("transient") else "unverifiable"
    if schema_abort_reason is not None and peer["compat_mode"] == "strict":
        # Codex review-round-2 finding #2 — schema-metadata update,
        # sync_log row, and peer last_sync_at advance MUST commit as a
        # single transaction. A crash between split connections would
        # leave the peer with last_schema_check_at fresh but no log
        # row and no last_sync_at advance, putting the worker right
        # back into a tight retry loop on its next 60s scan.
        #
        # Codex review-round-3 finding #1 — transient probe failures
        # (network/timeout/5xx) should NOT burn the full
        # sync_interval_secs. We still record the failure in the log
        # and update peer metadata, but skip the last_sync_at advance
        # so the next 60s worker tick can re-attempt. Durable failures
        # (incompat, 4xx, parse) advance last_sync_at as normal.
        #
        # Sleeping peers (docs/federation-sleeping-peers.md) — a transient
        # probe failure whose reason says the peer never answered at all is
        # NOT a fault. It is recorded through the repository's
        # unreachable path (no failure streak, no last_error, no ERROR log)
        # and the pass returns instead of raising, so the worker loop does
        # not log a traceback for a host that is merely suspended. Every
        # other transient failure (a 5xx, an unparseable body) is still a
        # real failure and still raises, so the manual trigger route keeps
        # its 503.
        schema_failed = schema_resp is not None and not schema_resp.get("ok")
        unreachable = _classify_schema_abort(schema_abort_kind, schema_resp if schema_failed else None)
        if unreachable is not None:
            async with backend.transactional() as tx:
                await repo.record_unreachable_peer(tx, peer_id, reason=unreachable.reason)
                # The pass stays auditable: one sync-log row with the recorded
                # reason (marker included) and no fault surface touched. The
                # log row is opened here because create_sync_log runs later in
                # the body than this strict-abort branch.
                log_id = await repo.create_sync_log(tx, peer_id, cursor_before)
                await repo.finish_sync_log(
                    tx,
                    log_id=log_id,
                    memories_pulled=0,
                    memories_new=0,
                    memories_updated=0,
                    error=unreachable.marked(),
                    cursor_after=None,
                    events_received=0,
                    rows_without_embedding=0,
                    skipped_deleted=0,
                )
            logger.info(
                "%s",
                describe_state_change(peer, unreachable),
            )
            if raise_on_unreachable:
                raise FederationPeerUnreachable(unreachable.reason)
            return 0, 0, 0

        is_transient = schema_abort_kind == "transient"
        async with backend.transactional() as tx:
            await repo.record_schema_abort(
                tx,
                peer_id=peer_id,
                peer_version=peer_version,
                cursor_before=cursor_before,
                error=schema_abort_reason,
                is_transient=is_transient,
            )
        logger.error(
            "federation: peer %s — strict abort (%s): %s",
            peer["name"],
            schema_abort_kind,
            schema_abort_reason,
        )
        msg = (
            f"federation peer {peer['name']}: {schema_abort_reason}. "
            f"Set compat_mode='permissive' on the peer to allow "
            f"cross-version sync."
        )
        # Codex review-round-3 finding #2 — typed exceptions so the
        # API surface can map to the right HTTP status (was: every
        # ValueError → 404 "peer not found").
        if schema_abort_kind == "incompat":
            raise FederationSchemaIncompatible(msg)
        if schema_abort_kind == "transient":
            raise FederationSchemaTransient(msg)
        raise FederationSchemaUnverifiable(msg)

    # Non-strict-abort paths: still record what we learned about the
    # peer so operators have visibility into "last seen version X".
    async with backend.transactional() as tx:
        await repo.update_peer_schema_check(
            tx,
            peer_id,
            peer_version,
            embed_model=peer_fingerprint["embed_model"],
            embed_dim=peer_fingerprint["embed_dim"],
        )

    if schema_abort_reason is not None:
        # compat_mode == 'permissive' falls through to here.
        logger.warning(
            "federation: peer %s — permissive, proceeding despite: %s",
            peer["name"],
            schema_abort_reason,
        )
    else:
        logger.debug(
            "federation: peer %s schema-aligned at %s",
            peer["name"],
            local_signature,
        )

    # M12 item 2 — embedder fingerprint preflight. Independent of the schema
    # check: two nodes can agree on schema and still embed into different
    # spaces (768-d nomic vs 1024-d bge-m3), in which case copying vectors
    # would silently poison the replica's index. The peer is the side that
    # would send them, so it decides; a 412 is a durable refusal, an
    # unreachable peer is not (the per-row guard in _store_memories still
    # keeps foreign vectors out either way).
    fingerprint_status: Optional[str] = None
    if schema_resp["ok"]:
        try:
            verdict = await post_peer_fingerprint(peer["base_url"], peer["auth_token"], local_fingerprint)
        except Exception as e:  # network/SSRF — unverifiable, not a rejection
            logger.warning("federation: peer %s fingerprint exchange failed: %s", peer["name"], e)
            verdict = {"ok": True, "supported": True, "reason": f"fingerprint exchange failed: {type(e).__name__}"}
        if not verdict.get("ok"):
            reason = str(verdict.get("reason") or "embedder fingerprint rejected")
            async with backend.transactional() as tx:
                await repo.record_schema_abort(
                    tx,
                    peer_id=peer_id,
                    peer_version=peer_version,
                    cursor_before=cursor_before,
                    error=reason,
                    is_transient=False,
                )
                await repo.record_consecutive_failures(
                    tx,
                    peer_id,
                    int(_peer_field(peer, "consecutive_failures", 0) or 0) + 1,
                )
            logger.error("federation: peer %s — fingerprint abort: %s", peer["name"], reason)
            raise FederationSchemaIncompatible(f"federation peer {peer['name']}: {reason}")
        if verdict.get("supported", True):
            local_reason = fingerprint_mismatch_reason(local_fingerprint, peer_fingerprint)
            if local_reason:
                fingerprint_status = f"copy_embeddings disabled: {local_reason}"

    async with backend.transactional() as tx:
        if not await _peer_still_present(repo, tx, peer_id):
            raise ValueError(f"peer {peer_id} not found")
        log_id = await repo.create_sync_log(tx, peer_id, cursor_before)

    total_pulled = 0
    total_new = 0
    total_updated = 0
    # F-1: the WIRE count and the APPLIED count are different numbers. A
    # journal replay emits one wire row per EVENT, so the same memory
    # arrives once per mutation; counting wire rows inflated
    # ``federation_peers.total_pulled`` on every replay (the 4.4 M
    # against 25 k symptom). ``events_received`` keeps the wire count
    # visible; ``total_pulled`` counts rows actually applied.
    total_events = 0
    # F-5: applied rows that still carry no vector.
    rows_without_embedding = 0
    # F-5: the per-sync embedding counters, filled in by _store_memories.
    embed_counters: Dict[str, int] = {}
    # F-2: inbound events whose replica this node soft-deleted locally.
    # Accumulated across pages (each page overwrites the counter with its
    # own delta), then reported ONCE per sync rather than once per row.
    total_skipped_deleted = 0
    cursor_request: Optional[datetime | FederationFeedCursor] = cursor_before
    cursor_persisted = cursor_before
    from mnemos.persistence import federation_journal as journal

    filter_signature = hashlib.sha256(
        json.dumps(
            [peer["base_url"], peer["namespace_filter"], peer["category_filter"]],
            sort_keys=True,
            default=str,
        ).encode()
    ).hexdigest()
    async with backend.transactional() as tx:
        journal_enabled = journal.supports_journal(tx)
        saved = await journal.load_peer_cursor(tx, peer_id, filter_signature) if journal_enabled else None
    if saved:
        cursor_request = _decode_feed_cursor(saved)
        no_journal_cursor = False
    else:
        # F-2: no journal cursor for this peer/scope. The request below
        # goes out as a TIMESTAMP cursor, the source reads it as "no
        # sequence" and replays EVERY journal event from sequence 0 --
        # on every poll, forever. That is the mechanism behind the
        # inflated counter, so say so loudly instead of replaying
        # silently. The event count is only known once the pages land,
        # so the count is appended to the summary afterwards.
        no_journal_cursor = journal_enabled
        if no_journal_cursor:
            logger.warning(
                "federation: peer %s has no journal cursor for this filter scope — "
                "full replay from seq 0; the cursor is bootstrapped from the "
                "first successful page",
                peer["name"],
            )
    err: Optional[str] = None
    # Sleeping-peer runtime: set when the pass never reached the peer. Carried
    # forward from the classification so the tail records the reason through
    # the repository's unreachable path rather than recovering it from an
    # error string.
    unreachable_reason: Optional[str] = None

    # v6.1 F-1: per-peer copy_embeddings flag (added by migration 0028).
    # Pass via _pull_batch query param so source emits embedding bytes.
    peer_copy_embeddings = False
    try:
        ce = peer.get("copy_embeddings") if hasattr(peer, "get") else peer["copy_embeddings"]
        peer_copy_embeddings = bool(ce) if ce is not None else False
    except (KeyError, IndexError, TypeError):
        peer_copy_embeddings = False
    # Accumulates per-sync why vectors were or were not adopted (M12 items 1/2).
    embedding_status: Optional[Dict[str, Any]] = {} if peer_copy_embeddings else None

    try:
        feed_url = peer["base_url"].rstrip("/") + "/v1/federation/feed"
        try:
            feed_client, _ = await make_safe_client(
                feed_url,
                timeout=FEDERATION_HTTP_TIMEOUT,
                allow_private=_federation_allow_private(),
            )
        except Exception as e:
            raise RuntimeError(f"federation URL rejected (SSRF/DNS): {type(e).__name__}: {e}") from e
        async with feed_client:
            while True:
                batch, next_cursor, has_more = await _pull_batch(
                    peer["base_url"],
                    peer["auth_token"],
                    cursor_request,
                    peer["namespace_filter"],
                    peer["category_filter"],
                    copy_embeddings=peer_copy_embeddings,
                    client=feed_client,
                )
                if not batch and next_cursor is None:
                    break
                if has_more and (next_cursor is None or next_cursor == cursor_request):
                    raise RuntimeError("federation peer returned a non-advancing cursor")
                async with backend.transactional() as tx:
                    # Fence: the peer may have been removed while this
                    # pull was in flight. The check holds the peer's row
                    # lock for the rest of this transaction, so a removal
                    # either already happened (nothing is written) or
                    # waits and then purges what is written here.
                    if not await _peer_still_present(repo, tx, peer_id):
                        raise FederationSyncError(
                            f"federation peer {peer['name']} was removed while the sync was in flight"
                        )
                    new_n, upd_n = await _store_memories(
                        repo,
                        tx,
                        peer["name"],
                        batch,
                        backend=backend,
                        counters=embed_counters,
                        embed_status=embedding_status,
                        local_fingerprint=local_fingerprint,
                    )
                    if journal_enabled and next_cursor is not None:
                        # F-2: bootstrap the peer cursor from the first
                        # successful page so the NEXT sync resumes from
                        # here instead of replaying the whole journal.
                        await journal.save_peer_cursor(
                            tx,
                            peer_id,
                            _encode_feed_cursor(next_cursor.updated, next_cursor.memory_id),
                            filter_signature,
                        )
                total_events += len(batch)
                total_pulled += new_n + upd_n
                total_skipped_deleted += int(embed_counters.get("skipped_deleted", 0))
                total_new += new_n
                total_updated += upd_n
                if next_cursor is not None:
                    cursor_request = next_cursor
                    cursor_persisted = next_cursor.updated
                if not has_more:
                    break
    except Exception as e:
        # Sleeping peers (docs/federation-sleeping-peers.md): a pull that
        # never reached the peer is classified before anything is logged.
        # Unreachable is a state, not a fault — no traceback, no ERROR — and
        # the reason is carried forward so the tail records it through the
        # repository's unreachable path instead of the fault path.
        _classification = classify_contact_failure(e)
        err = _classification.marked()
        if _classification.unreachable:
            unreachable_reason = _classification.reason
            logger.info(
                "%s",
                describe_state_change(peer, _classification),
            )
        else:
            logger.exception("federation: pull from %s failed", peer["name"])

    if no_journal_cursor:
        # F-2: now that the pages have landed, the size of the replay is
        # known. Report it so an operator can see the magnitude of the
        # full replay instead of only that one happened.
        logger.warning(
            "federation: peer %s full replay from seq 0 — %d events received, "
            "%d rows applied; the cursor is now bootstrapped, the next sync resumes",
            peer["name"],
            total_events,
            total_pulled,
        )

    # F-5: how many of the applied rows still carry no vector. Counted
    # per peer from the database (the durable truth), so it survives a
    # restart and covers rows applied by earlier syncs.
    try:
        async with backend.transactional() as tx:
            without_embedding = await repo.count_federated_rows_without_embedding_per_peer(tx)
        rows_without_embedding = int(without_embedding.get(peer["name"], 0))
    except Exception:
        logger.exception(
            "federation: could not count rows without embedding for peer %s",
            peer["name"],
        )
        rows_without_embedding = 0

    # M12 item 1 — per-peer lag. lag_seconds is how far behind the peer's
    # newest applied event this replica is right now: the age of the cursor
    # we hold, measured against our own clock at the end of the pass. It
    # only means anything after a successful pass, so a failed pull keeps
    # the previous sample (stale lag is itself the signal, see
    # last_error/consecutive_failures) rather than pretend it is zero.
    lag_fields: Optional[Dict[str, Any]] = None
    embed_status: Optional[str] = None
    if not err:
        cursor_ts = (
            cursor_persisted.astimezone(timezone.utc)
            if getattr(cursor_persisted, "tzinfo", None) is not None
            else (cursor_persisted.replace(tzinfo=timezone.utc) if cursor_persisted is not None else None)
        )
        now = _utcnow()
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        lag_seconds = None
        if cursor_ts is not None:
            lag_seconds = round(max(0.0, (now - cursor_ts).total_seconds()), 3)
        if embedding_status is not None:
            embed_status = embedding_status.get("reason") or (
                "copy_embeddings ok"
                if embedding_status.get("copied")
                else ("copy_embeddings idle: no vectors in feed" if embedding_status.get("checked") else None)
            )
        if fingerprint_status and not embed_status:
            embed_status = fingerprint_status
        lag_fields = {
            "last_cursor_ts": cursor_ts,
            "lag_seconds": lag_seconds,
            "rows_pulled": total_pulled,
            "rows_last_sync": total_pulled,
            "embedding_status": embed_status,
        }

    async with backend.transactional() as tx:
        # A peer removed mid-sync has no log row and no peer row left, so
        # the finalisation writes below would land on nothing. Skipping
        # them keeps the deletion the last word on the peer's state.
        if not await _peer_still_present(repo, tx, peer_id):
            raise FederationSyncError(f"federation peer {peer['name']} was removed while the sync was in flight")
        # Sleeping peers (docs/federation-sleeping-peers.md): the reachability
        # sample is written BEFORE the sync-log row, in this same
        # transaction, so the reason never has to be recovered from an error
        # string. An unreachable pass moves the peer's fault surface not at
        # all: no failure streak, no ``last_error``. Every other failure keeps
        # the fault path unchanged.
        if unreachable_reason is not None:
            await repo.record_unreachable_peer(tx, peer_id, reason=unreachable_reason)
        await repo.finish_sync_log(
            tx,
            log_id=log_id,
            memories_pulled=total_pulled,
            memories_new=total_new,
            memories_updated=total_updated,
            error=err,
            cursor_after=cursor_persisted,
            events_received=total_events,
            rows_without_embedding=rows_without_embedding,
            skipped_deleted=total_skipped_deleted,
        )
        if err:
            if unreachable_reason is None:
                await repo.record_sync_error(tx, peer_id, err)
                await repo.record_consecutive_failures(
                    tx,
                    peer_id,
                    int(_peer_field(peer, "consecutive_failures", 0) or 0) + 1,
                )
        else:
            await repo.record_sync_success(tx, peer_id, cursor_persisted, total_pulled)
            await repo.record_sync_lag(tx, peer_id, **(lag_fields or {}))
            # Reset only after a pass that actually succeeded — a schema or
            # fingerprint refusal above is still a failure and never gets here.
            await repo.record_consecutive_failures(tx, peer_id, 0)

    if err:
        if unreachable_reason is not None:
            # The peer never answered. MNEMOS sends no wake packet and has no
            # wake mechanism: the pass is recorded as unreachable and returns.
            # The worker's backoff gate is what decides when to probe again.
            if raise_on_unreachable:
                raise FederationPeerUnreachable(unreachable_reason)
            return 0, 0, 0
        raise FederationSyncError(f"federation sync with {peer['name']} failed: {err}")

    # F-5: one summary line per sync, so an operator sees the embedding
    # gap without grepping per-row warnings.
    embed_declined = int(embed_counters.get("embed_declined", 0))
    embed_absent = int(embed_counters.get("embed_absent", 0))
    if embed_declined or embed_absent:
        logger.warning(
            "federation: peer=%s embedding gap — declined=%d absent=%d "
            "rows_without_embedding=%d (rows are FTS-only until re-embedded)",
            peer["name"],
            embed_declined,
            embed_absent,
            rows_without_embedding,
        )

    # F-2: inbound events the receiver could not apply because this node
    # soft-deleted the replica. One line per sync (not one per row): the
    # count is what an operator needs, and a peer with a large deleted
    # backlog would otherwise bury the log.
    if total_skipped_deleted:
        logger.warning(
            "federation: peer=%s skipped=%d inbound event(s) for replicas deleted on this node "
            "(left deleted, not counted as applied — see federation_sync_log.skipped_deleted)",
            peer["name"],
            total_skipped_deleted,
        )

    logger.info(
        "federation: peer=%s pulled=%d new=%d updated=%d events=%d skipped_deleted=%d cursor=%s",
        peer["name"],
        total_pulled,
        total_new,
        total_updated,
        total_events,
        total_skipped_deleted,
        cursor_persisted,
    )
    return total_pulled, total_new, total_updated


async def _pull_batch(
    base_url: str,
    auth_token: str,
    since: Optional[datetime | FederationFeedCursor],
    namespace_filter: Optional[List[str]],
    category_filter: Optional[List[str]],
    *,
    copy_embeddings: bool = False,
    client: Any | None = None,
) -> Tuple[List[Dict[str, Any]], Optional[FederationFeedCursor], bool]:
    """HTTP GET one batch. Returns (memories, next_cursor, has_more).

    v6.1 F-1: when copy_embeddings=True, requests embedding bytes via
    the ?copy_embeddings=1 query param so the receiver can ingest
    pre-computed vectors without re-embedding.
    """
    url = base_url.rstrip("/") + "/v1/federation/feed"
    params: Dict[str, Any] = {"limit": FEDERATION_BATCH_LIMIT}
    if since is not None:
        if isinstance(since, FederationFeedCursor):
            params["since"] = _encode_feed_cursor(since.updated, since.memory_id)
        else:
            params["since"] = _encode_feed_cursor(since, FEDERATION_CURSOR_LOWER_ID)
    if namespace_filter:
        params["namespace"] = ",".join(namespace_filter)
    if category_filter:
        params["category"] = ",".join(category_filter)
    if copy_embeddings:
        params["copy_embeddings"] = "true"

    headers = {"Authorization": f"Bearer {auth_token}"}

    # F1 (adversarial review 2026-06-28): re-validate + DNS-pin (see _check_peer_schema).
    owns_client = client is None
    if owns_client:
        try:
            client, _ = await make_safe_client(
                url,
                timeout=FEDERATION_HTTP_TIMEOUT,
                allow_private=_federation_allow_private(),
            )
        except Exception as e:
            raise RuntimeError(f"federation URL rejected (SSRF/DNS): {type(e).__name__}: {e}") from e
    try:
        # NG2-MN-004: read the feed body as a STREAM under a byte cap. The
        # peer is not obliged to answer with the page size we asked for, and
        # ``r.json()`` would buffer the whole answer before parsing it.
        body, status_code = await _read_bounded_json(
            client,
            url,
            params=params,
            headers=headers,
        )
        if status_code == 401:
            raise RuntimeError("federation auth token rejected (401)")
        if status_code == 403:
            raise RuntimeError("federation auth insufficient role (403)")
        # Same exception the unbounded read raised for a non-2xx. This also
        # guarantees ``body`` is parsed before the row parser sees it.
        _raise_for_peer_status("GET", url, status_code)
        if not isinstance(body, dict):
            raise RuntimeError("federation peer feed response must be a JSON object")
    except FederationPeerResponseTooLarge as e:
        # A typed failure: the sync records it as a transient peer failure
        # (with the peer name and the byte count) and applies nothing.
        raise FederationSyncError(str(e)) from e
    finally:
        if owns_client:
            await client.aclose()

    memories = body.get("memories", []) or []
    next_cursor_raw = body.get("next_cursor")
    next_cursor = _decode_feed_cursor(next_cursor_raw) if next_cursor_raw else None
    has_more = bool(body.get("has_more"))
    return memories, next_cursor, has_more


async def pull_memory_by_id(
    base_url: str,
    auth_token: str,
    memory_id: str,
    namespace_filter: Optional[List[str]],
    category_filter: Optional[List[str]],
) -> List[Dict[str, Any]]:
    """Fetch one authorized memory through the explicit federation by-id path."""
    url = base_url.rstrip("/") + f"/v1/federation/memory/{memory_id}"
    params: Dict[str, Any] = {}
    if namespace_filter:
        params["namespace"] = ",".join(namespace_filter)
    if category_filter:
        params["category"] = ",".join(category_filter)
    headers = {"Authorization": f"Bearer {auth_token}"}

    # F1 (adversarial review 2026-06-28): re-validate + DNS-pin (see _check_peer_schema).
    try:
        client, _ = await make_safe_client(
            url,
            timeout=FEDERATION_HTTP_TIMEOUT,
            allow_private=_federation_allow_private(),
        )
    except Exception as e:
        raise RuntimeError(f"federation URL rejected (SSRF/DNS): {type(e).__name__}: {e}") from e
    async with client:
        # NG2-MN-004: the by-id body is read under the same byte cap as the
        # feed body. A peer that answers with a huge body for one memory is
        # bounded the same way a huge feed page is.
        try:
            body, status_code = await _read_bounded_json(
                client,
                url,
                params=params,
                headers=headers,
            )
        except FederationPeerResponseTooLarge as e:
            raise FederationSyncError(str(e)) from e
        if status_code == 401:
            raise RuntimeError("federation auth token rejected (401)")
        if status_code == 403:
            raise RuntimeError("federation auth insufficient role (403)")
        if status_code == 404:
            return []
        # Same exception the unbounded read raised for a non-2xx.
        _raise_for_peer_status("GET", url, status_code)
    if isinstance(body, dict) and body.get("id") == memory_id:
        return [body]
    raise RuntimeError("federation by-id response is invalid")


async def _repair_locally_damaged_replica(
    repo: FederationRepository,
    tx: Transaction,
    peer_name: str,
    remote_id: str,
    mem: Dict[str, Any],
) -> bool:
    """F-3: re-open a locally damaged replica when its source replays.

    Called only after ``accept_event`` rejected an already-seen sequence --
    the normal path for a re-seed, a restored backup, or a peer that
    re-numbers its journal. A healthy replica answers ``False`` here: nothing
    to repair, so the replay stays a pure no-op and does not echo back.

    Returns ``True`` only when the row was actually restored, so the caller
    can count it once. The restore is a single conditional UPDATE, which is
    what keeps two concurrent consumers from both counting it.
    """
    from mnemos.core.config import federation_replica_fence_enabled

    if not federation_replica_fence_enabled():
        return False
    restore = getattr(repo, "restore_federated_memory_after_local_damage", None)
    if not callable(restore):
        return False
    # The same caps and classification the normal write path applies, so a
    # repair can never widen what a peer may store on this host.
    content = _cap(mem.get("content", ""), FEDERATION_MAX_CONTENT)
    verbatim = _cap(
        mem.get("verbatim_content") or mem.get("content", ""),
        FEDERATION_MAX_CONTENT,
    )
    category = _cap(mem.get("category", "federation"), FEDERATION_MAX_NAME)
    subcategory = _cap(mem.get("subcategory"), FEDERATION_MAX_NAME)
    namespace = _cap(mem.get("namespace") or "default", FEDERATION_MAX_NAME)
    meta_raw = mem.get("metadata") or {}
    if isinstance(meta_raw, dict):
        meta_raw = {**meta_raw, "federation_remote_id": remote_id}
    else:
        meta_raw = {"federation_remote_id": remote_id}
    # Re-validate the reserved ``origin`` key on the replicated metadata.
    try:
        meta_raw = _validated_replicated_metadata(meta_raw, local_id=f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}")
    except OriginValidationError:
        # Record refused; do not store.
        return False
    classified = classify_persisted_text_fields(
        content=content,
        verbatim_content=verbatim,
        compressed_content=None,
        metadata=meta_raw,
        namespace=namespace,
        classified_at="federation_pull",
        memory_id=f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}",
    )
    metadata_json = json.dumps(dict(classified.metadata))
    if len(metadata_json) > FEDERATION_MAX_METADATA:
        metadata_json = json.dumps({"federation_remote_id": remote_id, "_metadata_truncated": True})
    return await restore(
        tx,
        local_id=f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}",
        peer_name=peer_name,
        content=content,
        verbatim_content=verbatim,
        category=category,
        subcategory=subcategory,
        metadata_json=metadata_json,
        namespace=classified.namespace,
    )


def _local_embed_fingerprint() -> Tuple[Optional[str], Optional[int]]:
    """Resolve this node's own embedder fingerprint: (model, dim).

    Prefer the HTTP-backend model env knob when active; fall back to
    ``settings.providers.inference_embed_model``. The settings field is
    empty on instances that route embedding via HTTP (a fallback host
    edge replica points at a fallback host :8090 bge-m3 via
    ``MNEMOS_EMBED_HTTP_MODEL=bge-m3``).

    Returns ``(None, None)`` when the fingerprint cannot be resolved.
    An unknown fingerprint is unverifiable, not compatible — see the
    fail-closed gate in :func:`_store_memories`.
    """
    try:
        from mnemos.core.config import embed_http_model_override, get_settings as _gs

        _s = _gs()
        model = (
            embed_http_model_override() or (getattr(_s.providers, "inference_embed_model", "") or "").strip() or None
        )
        dim = getattr(_s.database, "embedding_dim", None)
        return model, dim
    except Exception:
        return None, None


async def _store_memories(
    repo: FederationRepository,
    tx: Transaction,
    peer_name: str,
    memories: List[Dict[str, Any]],
    backend: Optional[FederationBackend] = None,
    counters: Optional[Dict[str, int]] = None,
    *,
    embed_status: Optional[Dict[str, Any]] = None,
    local_fingerprint: Optional[Mapping[str, Any]] = None,
) -> Tuple[int, int]:
    """Upsert a batch. Returns (newly_inserted, updated_existing).

    v6.1 F-1.4: when ``backend`` is provided, also pulls embedding bytes
    from inbound MemoryItem payloads when present + accepted by local
    model-match. The embedding is written via the existing memories
    repository ``upsert_memory_embedding`` so the join-table /
    direct-column shapes per backend are handled.

    F-5: when ``counters`` is given, it is updated in place with the
    per-sync embedding outcome:

    ``embed_declined``
        the peer sent a vector and the local fingerprint check refused
        it (model mismatch, dim mismatch, or an unresolved local
        embedder). Each of those refusals is a WARNING, not a DEBUG line.
    ``embed_absent``
        the peer sent no vector at all (the peer did not opt into
        ``copy_embeddings``), so the applied row carries no vector.

    Both mean the applied row is not semantically searchable until a
    local re-embed fills it in.

    F-2: when ``counters`` is given it also carries ``skipped_deleted`` —
    the number of inbound events whose replica this node has SOFT-DELETED
    locally, so nothing could be applied. The row stays deleted: undeleting
    a replica is a policy decision (see the repair job), not a side effect
    of a sync. Before this, a soft-deleted replica was invisible to the
    existence probe on Postgres/MySQL/Oracle/Db2, the insert-or-ignore
    wrote nothing, and the event vanished with the sync reporting a clean
    run.
    """
    from mnemos.persistence import federation_journal as journal

    journal_enabled = journal.supports_journal(tx)
    new_n = 0
    upd_n = 0
    embed_declined = 0
    embed_absent = 0
    skipped_deleted = 0
    refused_origin = 0
    refused_origin_ids: List[str] = []
    refused_quality = 0
    refused_quality_ids: List[str] = []
    local_ids = [
        f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}"
        for mem in memories
        if mem.get("type") not in ("consolidation", "withdrawal")
        for remote_id in [mem.get("id")]
        if isinstance(remote_id, str) and remote_id
    ]
    marker_fetch = getattr(repo, "fetch_federated_memory_markers", None)
    existing_markers = await marker_fetch(tx, local_ids) if callable(marker_fetch) else {}
    # v6.1 F-1.4: model match preflight. Skip embedding when peer's model
    # doesn't match ours — store the row content as before.
    local_embed_model: Optional[str] = None
    embed_dim_expected: Optional[int] = None
    if backend is not None:
        # M12 item 2: the caller may have resolved the fingerprint once for the
        # whole pass (the sync_peer handshake does); otherwise resolve it here.
        # Either way it is the same identity the fail-closed gate below uses.
        fingerprint = local_fingerprint if local_fingerprint is not None else _local_embedding_fingerprint()
        local_embed_model = fingerprint.get("embed_model")
        embed_dim_expected = fingerprint.get("embed_dim")
    for mem in memories:
        remote_id = mem.get("id")
        if not remote_id or not isinstance(remote_id, str):
            continue
        if journal_enabled and mem.get("type") != "withdrawal":
            # MN-35: read the replica's lifecycle BEFORE the fence. A
            # replica this node soft-deleted locally is not applied — the
            # row stays deleted and undeleting is a policy decision — so a
            # skipped event must not be recorded as applied. Taking the
            # probe here (read-only; F-2: it must also run before
            # prepare_versioned_update, which clears deleted_at) is what
            # keeps a later restore from being fenced against its pending
            # revision.
            pre_marker = await repo.fetch_federated_memory_marker(tx, f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}")
            skipped = pre_marker is not None and pre_marker["deleted_at"] is not None
            if not await journal.accept_event(
                tx,
                peer_name,
                remote_id,
                sequence=mem.get("federation_sequence"),
                remote_updated=mem.get("updated") or mem.get("consolidated_at") or mem.get("created"),
                withdrawn=False,
                skipped=skipped,
            ):
                # F-3: the sequence is already fenced. If a LOCAL sweep
                # damaged the replica after we applied it (an older build
                # archived or soft-deleted it), restore the row so this
                # replay repairs it instead of being discarded forever.
                if await _repair_locally_damaged_replica(repo, tx, peer_name, remote_id, mem):
                    upd_n += 1
                continue
        if mem.get("type") == "consolidation":
            upd_n += await _apply_consolidation_tombstone(repo, tx, peer_name, mem)
            continue
        if mem.get("type") == "withdrawal":
            # F07: explicit withdrawal/tombstone from the HTTP feed. NATS
            # already handles the equivalent transition by issuing a
            # hard-delete (delete_federated_memory) on the
            # `memory.deleted` subject. Mirror that here so a polling
            # replica converges regardless of transport. Idempotent —
            # missing rows count as 0 deleted, not an error.
            await _apply_withdrawal(repo, tx, peer_name, mem)
            continue
        # Cap inbound strings. A hostile peer otherwise fills the disk.
        content = _cap(mem.get("content", ""), FEDERATION_MAX_CONTENT)
        verbatim = _cap(
            mem.get("verbatim_content") or mem.get("content", ""),
            FEDERATION_MAX_CONTENT,
        )
        compressed = _cap(mem.get("compressed_content"), FEDERATION_MAX_CONTENT)
        category = _cap(mem.get("category", "federation"), FEDERATION_MAX_NAME)
        subcategory = _cap(mem.get("subcategory"), FEDERATION_MAX_NAME)
        namespace = _cap(mem.get("namespace") or "default", FEDERATION_MAX_NAME)
        local_id = f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}"
        remote_updated = _coerce_datetime(mem.get("updated") or mem.get("created"))
        # The wire field is an integer; a peer that sent a fractional,
        # out-of-range, boolean, or otherwise non-numeric quality_rating is
        # refused here rather than stored as a coerced value. ``None`` keeps
        # the historical default of 75. A single bad record must not wedge
        # the whole page: refuse ONLY that record (skip it, count it, log a
        # bounded message) exactly like the origin refusal below, so the rest
        # of the batch still stores and the sync is not re-fetched forever.
        try:
            quality_rating = _replicated_quality_rating(mem.get("quality_rating"))
        except ValueError as exc:
            refused_quality += 1
            refused_quality_ids.append(local_id)
            logger.warning(
                "federation record %s refused: quality_rating not a valid integer in 0..100: %s",
                local_id,
                _cap(str(exc), 200),
            )
            continue

        # Check existing.
        #
        # F-2: this probe has to run BEFORE the versioned-update prepare
        # below, because that prepare clears ``deleted_at`` (it exists to
        # supersede the legacy timestamp predicate). Probing afterwards
        # therefore always reported a live row and the soft-deleted replica
        # was silently written back. The probe is read-only, so taking it
        # first changes nothing else.
        existing = existing_markers.get(local_id)
        if journal_enabled:
            # MN-35: a replica this node soft-deleted locally is skipped
            # BEFORE the fence (up top), so this re-read only ever sees a
            # live row. The probe stays as a belt-and-braces guard for the
            # unsequenced fallback path.
            existing = await repo.fetch_federated_memory_marker(tx, local_id)
            if existing is not None and existing["deleted_at"] is not None:
                # F-2: this node soft-deleted the replica locally. Every
                # write path below is a no-op on a deleted row (the update
                # path requires ``deleted_at IS NULL`` on all six
                # backends), so without this branch the event is applied by
                # nobody and counted by nothing. Count it, say so once per
                # sync, and leave the row deleted — undeleting is a policy
                # decision, not a side effect of a sync.
                skipped_deleted += 1
                continue
            # Refresh after the durable fence, including other events in this batch.
            if mem.get("federation_sequence") is not None:
                await journal.prepare_versioned_update(tx, peer_name, remote_id)
            # The re-read stays AFTER the prepare: the fence nulls
            # ``federation_remote_updated`` so the versioned write supersedes a
            # source clock that moved backwards or repeats a timestamp. Reading
            # before it would hand the freshness check the pre-fence value and
            # drop exactly those events.
            existing = await repo.fetch_federated_memory_marker(tx, local_id)
        mutation_applied = False
        source_audit_provenance: dict[str, Any] = {}
        primary_eid = mem.get("audit_latest_entry_id")
        primary_hash = mem.get("audit_latest_entry_hash")
        if isinstance(primary_eid, str) and primary_eid:
            source_audit_provenance["federation_source_audit_latest_entry_id"] = primary_eid
        if isinstance(primary_hash, str) and primary_hash:
            source_audit_provenance["federation_source_audit_latest_entry_hash"] = primary_hash

        meta_raw = mem.get("metadata") or {}
        if isinstance(meta_raw, dict):
            meta_raw = {**meta_raw, "federation_remote_id": remote_id}
        else:
            meta_raw = {"federation_remote_id": remote_id}
        meta_raw.update(source_audit_provenance)
        # Re-validate the reserved ``origin`` key on the replicated metadata.
        try:
            meta_raw = _validated_replicated_metadata(meta_raw, local_id=local_id)
        except OriginValidationError:
            # The record is not stored. Count it once and carry its local id
            # so the replication result can report the per-record refusal.
            refused_origin += 1
            refused_origin_ids.append(local_id)
            continue
        meta_json = json.dumps(meta_raw)
        if len(meta_json) > FEDERATION_MAX_METADATA:
            # Drop metadata if it's absurdly large; keep the remote_id pointer.
            meta_raw = {
                "federation_remote_id": remote_id,
                "_metadata_truncated": True,
                **source_audit_provenance,
            }

        classified = classify_persisted_text_fields(
            content=content,
            verbatim_content=verbatim,
            compressed_content=compressed,
            metadata=meta_raw,
            namespace=namespace,
            classified_at="federation_pull",
            memory_id=local_id,
        )
        namespace = classified.namespace
        persisted_metadata = dict(classified.metadata)
        meta_json = json.dumps(persisted_metadata)
        if len(meta_json) > FEDERATION_MAX_METADATA:
            truncated_meta = {"federation_remote_id": remote_id, "_metadata_truncated": True}
            truncated_meta.update(source_audit_provenance)
            for key, value in classified.metadata.items():
                if str(key).startswith("secret_"):
                    truncated_meta[key] = value
            meta_json = json.dumps(truncated_meta)
            persisted_metadata = truncated_meta

        if existing is None:
            inserted = await repo.insert_federated_memory(
                tx,
                local_id=local_id,
                content=content,
                category=category,
                subcategory=subcategory,
                metadata_json=meta_json,
                verbatim_content=verbatim,
                quality_rating=quality_rating,
                namespace=namespace,
                source_model=mem.get("source_model"),
                source_provider=mem.get("source_provider"),
                source_session=mem.get("source_session"),
                source_agent=mem.get("source_agent"),
                peer_name=peer_name,
                remote_updated=remote_updated,
            )
            if inserted:
                new_n += 1
                mutation_applied = True
                # NOTE: deliberately NOT 'continue' here — fall through to
                # the F-1.4 embedding-copy block at the bottom of the loop
                # so newly inserted rows get their embedding written same
                # as updated rows. Pre-F-1.4 this 'continue' lived here.
            else:
                # Concurrent create from another federation consumer (the
                # partial-fleet rollout window with queue-mode + legacy
                # durables is the canonical trigger; both consumers see
                # the same event, both pass the existence check, both attempt
                # to insert, only one wins). Re-fetch and fall through to the
                # update-when-newer branch so the losing path still applies
                # a delta if its remote_updated is the freshest.
                existing = await repo.fetch_federated_memory_marker(tx, local_id)

        if existing is not None and existing["deleted_at"] is not None:
            # F-2: the journal is disabled here (no durable fence ran), so
            # the probe is the batch snapshot or the re-read below. Same
            # rule as the fenced path: count it, do not write, do not
            # undelete.
            skipped_deleted += 1
            continue

        if existing is not None:
            # Update only if the inbound remote_updated beats the
            # CURRENT row state — not the snapshot we read at the top
            # of this iteration. Without the WHERE-clause freshness
            # guard, two concurrent consumers handling events at
            # different remote_updated timestamps can both pass the
            # Python-side check on the same baseline and the older
            # one's write can commit second, rolling local state
            # backward to the older remote_updated. Codex round-3
            # audit (2026-05-01).
            if _coerce_datetime(existing["federation_remote_updated"]) is None or (
                remote_updated
                and _coerce_datetime(remote_updated)
                and _coerce_datetime(remote_updated) > _coerce_datetime(existing["federation_remote_updated"])
            ):
                updated = await repo.update_federated_memory_if_newer(
                    tx,
                    local_id=local_id,
                    content=content,
                    category=category,
                    subcategory=subcategory,
                    metadata_json=meta_json,
                    verbatim_content=verbatim,
                    quality_rating=quality_rating,
                    namespace=namespace,
                    remote_updated=remote_updated,
                )
                # Count only rows actually affected. A concurrent newer event
                # commits first → our WHERE filter fails → 0 rows
                # → don't increment upd_n. The state in the row is
                # already as fresh as we have, and ON CONFLICT
                # idempotency means this is a successful no-op.
                if updated:
                    upd_n += 1
                    mutation_applied = True

        # v6.1 F-1.4: optional embedding copy. Only attempt when:
        #   1. backend was passed in (caller opted in)
        #   2. payload carries an embedding field (peer sent it via F-1.3)
        #   3. embedding_model matches local config (skip on drift; row stays)
        #   4. embedding_dim matches local-DB-expected dim
        # On any mismatch the memory content still lands; embedding column
        # stays NULL until a local re-embed worker fills it.
        if backend is not None:
            emb_b64 = mem.get("embedding")
            emb_model = mem.get("embedding_model")
            emb_dim = mem.get("embedding_dim")

            def _note_embed_status(reason: Optional[str]) -> None:
                # M12 item 1/2 — the operator sees *why* vectors were or
                # were not copied on /federation/status, not just a log line.
                if embed_status is None:
                    return
                embed_status["checked"] = int(embed_status.get("checked") or 0) + 1
                if reason is None:
                    embed_status["copied"] = int(embed_status.get("copied") or 0) + 1
                else:
                    embed_status["skipped"] = int(embed_status.get("skipped") or 0) + 1
                    if not embed_status.get("reason"):
                        embed_status["reason"] = reason

            logger.info(
                "[federation/embed] check %s emb_b64_len=%d emb_model=%s emb_dim=%s local_model=%s local_dim=%s",
                local_id,
                len(emb_b64 or ""),
                emb_model,
                emb_dim,
                local_embed_model,
                embed_dim_expected,
            )
            if emb_b64 and emb_model:
                # FAIL CLOSED. A vector is only adopted when BOTH sides are
                # known AND agree. Previously each comparison was guarded by
                # the local value being truthy:
                #
                #   if local_embed_model and emb_model != local_embed_model:
                #   elif embed_dim_expected and emb_dim and ...:
                #   else: <accept>
                #
                # so a node that could not resolve its own embedder skipped
                # both checks and fell through to accept ANY peer's vector.
                # That is not theoretical -- neither MNEMOS_EMBED_HTTP_MODEL
                # nor providers.inference_embed_model is set on several fleet
                # hosts, leaving local_embed_model None.
                #
                # An unknown fingerprint is unverifiable, not compatible. The
                # content still lands either way; only the vector is declined,
                # and a local re-embed fills it in the node's own space.
                #
                # F-5: these skips used to log at DEBUG, so a replica whose
                # rows all landed without vectors looked healthy. They are
                # now WARNINGs and counted, and the per-peer total is
                # exposed as ``rows_without_embedding`` in
                # /v1/federation/status.
                if not local_embed_model or not embed_dim_expected:
                    embed_declined += 1
                    logger.warning(
                        "[federation/embed] skip %s — local embedder unresolved "
                        "(model=%s dim=%s); cannot verify the peer vector, re-embedding locally",
                        local_id,
                        local_embed_model,
                        embed_dim_expected,
                    )
                    _note_embed_status(
                        f"copy_embeddings disabled: local embedder unresolved "
                        f"(embed_model={local_embed_model} embed_dim={embed_dim_expected})"
                    )
                elif emb_model != local_embed_model:
                    embed_declined += 1
                    logger.warning(
                        "[federation/embed] skip %s — peer model=%s != local %s",
                        local_id,
                        emb_model,
                        local_embed_model,
                    )
                    _note_embed_status(
                        f"copy_embeddings disabled: embed_model/embed_dim mismatch "
                        f"(peer embed_model={emb_model} embed_dim={emb_dim} "
                        f"local embed_model={local_embed_model} embed_dim={embed_dim_expected})"
                    )
                elif not emb_dim or emb_dim != embed_dim_expected:
                    embed_declined += 1
                    logger.warning(
                        "[federation/embed] skip %s — dim=%s != expected %s",
                        local_id,
                        emb_dim,
                        embed_dim_expected,
                    )
                    _note_embed_status(
                        f"copy_embeddings disabled: embed_model/embed_dim mismatch "
                        f"(peer embed_model={emb_model} embed_dim={emb_dim} "
                        f"local embed_model={local_embed_model} embed_dim={embed_dim_expected})"
                    )
                else:
                    try:
                        import base64
                        import array as _array

                        raw_bytes = base64.b64decode(emb_b64)
                        arr = _array.array("f")
                        arr.frombytes(raw_bytes)
                        vec = list(arr)
                        logger.info(
                            "[federation/embed] decoded %s vec_len=%d expected=%s",
                            local_id,
                            len(vec),
                            embed_dim_expected,
                        )
                        if not embed_dim_expected or len(vec) == embed_dim_expected:
                            await backend.memories.upsert_memory_embedding(tx, local_id, vec)
                            logger.info("[federation/embed] upsert OK %s", local_id)
                            _note_embed_status(None)
                        else:
                            logger.warning(
                                "[federation/embed] dim mismatch %s vec=%d expected=%d",
                                local_id,
                                len(vec),
                                embed_dim_expected,
                            )
                            _note_embed_status(
                                f"copy_embeddings disabled: embed_dim mismatch "
                                f"(payload vec={len(vec)} local embed_dim={embed_dim_expected})"
                            )
                    except Exception:
                        logger.warning(
                            "[federation/embed] failed to decode/store %s",
                            local_id,
                            exc_info=True,
                        )
                        _note_embed_status("copy_embeddings disabled: peer vector undecodable")
            else:
                # F-5: the peer sent no vector at all (it did not opt into
                # ``copy_embeddings``). The applied row carries no vector,
                # so it is not semantically searchable until a local
                # re-embed fills it in. Counted, but not a WARNING per
                # row: this is the expected default posture for a peer
                # that never opted in, and the per-peer total in
                # /v1/federation/status is where the gap is reported.
                embed_absent += 1

        # v6.2 M-2.2.1 federation audit write. Replica records each
        # applied inbound write under op="replicate" with writer_id="fed:<peer>"
        # so its local audit chain is universal across local API writes and
        # federation mutations. Source peers may publish their own audit head;
        # the receiver stores that as row provenance but never treats it as the
        # predecessor for this local `fed:<peer>:<remote>` replica chain.
        # Enforced audit writes make the first pull seed a local replica chain
        # and make later pulls fail closed if the local predecessor is corrupt.
        from mnemos.core.config import audit_chain_required_flag

        if mutation_applied and audit_chain_required_flag():
            from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

            snapshot = await fetch_audit_snapshot(tx, local_id)
            await write_transaction_audit(
                tx, op="replicate", memory_id_str=local_id, snapshot=snapshot, writer_id=f"fed:{peer_name}"
            )
            continue
        if mutation_applied and backend is not None and backend.audit_chain is not None:
            from mnemos.workers.audit_sealer import audit_chain_enabled

            if audit_chain_enabled():
                from mnemos.core.config import get_settings as _gs2

                _s = _gs2()
                _ss = (getattr(_s.server, "session_secret", "") or "").encode("utf-8")
                if _ss:
                    if primary_eid or primary_hash:
                        logger.info(
                            "[federation/audit] peer=%s memory=%s carrying source_chain_head eid=%s hash=%s",
                            peer_name,
                            local_id,
                            str(primary_eid or "")[:16],
                            str(primary_hash or "")[:16],
                        )

                    from mnemos.audit import write_audit_entry

                    await write_audit_entry(
                        backend,
                        tx,
                        op="replicate",
                        memory_id_str=local_id,
                        content=content,
                        category=category,
                        subcategory=subcategory,
                        metadata=persisted_metadata,
                        embedding=None,
                        writer_id=f"fed:{peer_name}",
                        session_secret=_ss,
                        enforce_continuity=True,
                    )

    if counters is not None:
        counters["embed_declined"] = embed_declined
        counters["embed_absent"] = embed_absent
        counters["skipped_deleted"] = skipped_deleted
        counters["refused_origin"] = refused_origin
        if refused_origin_ids:
            counters["refused_origin_ids"] = list(refused_origin_ids)
        counters["refused_quality"] = refused_quality
        if refused_quality_ids:
            counters["refused_quality_ids"] = list(refused_quality_ids)
    return new_n, upd_n


async def _apply_consolidation_tombstone(
    repo: FederationRepository,
    tx: Transaction,
    peer_name: str,
    event: Dict[str, Any],
) -> int:
    remote_id = event.get("id")
    canonical_remote_id = event.get("consolidated_into")
    if not isinstance(remote_id, str) or not isinstance(canonical_remote_id, str):
        return 0
    raw_consolidated_at = event.get("consolidated_at")
    if isinstance(raw_consolidated_at, str):
        try:
            consolidated_at = datetime.fromisoformat(raw_consolidated_at.replace("Z", "+00:00"))
        except ValueError:
            consolidated_at = None
    else:
        consolidated_at = None
    local_id = f"{FEDERATION_ID_PREFIX}{peer_name}:{remote_id}"
    local_canonical_id = f"{FEDERATION_ID_PREFIX}{peer_name}:{canonical_remote_id}"
    updated = await repo.apply_consolidation_tombstone(
        tx,
        local_id=local_id,
        local_canonical_id=local_canonical_id,
        consolidated_at=consolidated_at,
        remote_id=remote_id,
        canonical_remote_id=canonical_remote_id,
        peer_name=peer_name,
    )
    if not updated and event.get("federation_sequence") is not None:
        canonical = await repo.fetch_federated_memory_marker(tx, local_canonical_id)
        if canonical is None:
            # A bootstrap page may contain the loser before the canonical.
            # Retire the loser now; the canonical arrives through its own event.
            # The source sequence was already fenced by _store_memories.
            return await _apply_withdrawal(
                repo,
                tx,
                peer_name,
                {
                    "id": remote_id,
                    "withdrawn_at": raw_consolidated_at,
                    "federation_sequence": event["federation_sequence"],
                },
                accepted=True,
            )
    if updated:
        from mnemos.workers.audit_sealer import audit_chain_enabled

        if audit_chain_enabled():
            from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

            snapshot = await fetch_audit_snapshot(tx, local_id)
            await write_transaction_audit(
                tx, op="update", memory_id_str=local_id, snapshot=snapshot, writer_id=f"fed:{peer_name}"
            )
    return 1 if updated else 0


async def _apply_withdrawal(
    repo: FederationRepository,
    tx: Transaction,
    peer_name: str,
    event: Dict[str, Any],
    *,
    accepted: bool = False,
) -> int:
    """F07: drop a federated row on receipt of an explicit HTTP-feed withdrawal.

    Mirrors the NATS-path hard-delete
    (``nats_consumer.delete_federated_memory``) so a polling replica
    converges regardless of transport. Idempotent: missing rows are
    not an error — the receiver may have never had the row, may have
    already deleted it, or may have lost it in a prior sync error.

    Returns the number of rows deleted (0 if the local row was already
    absent).
    """
    remote_id = event.get("id")
    if not isinstance(remote_id, str) or not remote_id:
        return 0
    from mnemos.persistence import federation_journal as journal

    if journal.supports_journal(tx) and not accepted:
        # Migration from legacy replicas: compare their existing timestamp before
        # installing the first unsequenced withdrawal tombstone.
        if event.get("federation_sequence") is None:
            existing = await repo.fetch_federated_memory_marker(tx, f"fed:{peer_name}:{remote_id}")
            prior = _coerce_datetime(existing["federation_remote_updated"]) if existing else None
            incoming = _coerce_datetime(event.get("withdrawn_at"))
            if prior is not None and (incoming is None or incoming < prior):
                return 0
        if not await journal.accept_event(
            tx,
            peer_name,
            remote_id,
            sequence=event.get("federation_sequence"),
            remote_updated=event.get("withdrawn_at"),
            withdrawn=True,
        ):
            return 0
    from mnemos.workers.audit_sealer import audit_chain_enabled
    from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

    local_id = f"fed:{peer_name}:{remote_id}"
    snapshot = await fetch_audit_snapshot(tx, local_id) if audit_chain_enabled() else None
    deleted = await repo.delete_federated_memory(tx, peer_name, remote_id)
    if deleted:
        await write_transaction_audit(
            tx, op="delete", memory_id_str=local_id, snapshot=snapshot, writer_id=f"fed:{peer_name}"
        )
    return int(deleted or 0)


# ── Background worker ────────────────────────────────────────────────────────


async def federation_worker_loop(backend: FederationPersistence) -> None:
    """Background loop: iterate enabled peers, sync those whose interval has elapsed.

    Started from the FastAPI lifespan. Cancels cleanly on shutdown.

    A peer that just synced cleanly is also offered an anti-entropy pass
    (decision M12 item 4) when its digest interval has elapsed. That pass is
    the only thing that can repair rows the cursor is structurally blind to —
    see ``mnemos.domain.anti_entropy`` — and it is skipped for a peer whose
    sync failed, because there is no point diffing against a peer we cannot
    reach. ``last_anti_entropy_at`` is tracked in memory per peer name so a
    restart simply schedules the first pass again.
    """
    import asyncio
    import time

    from mnemos.core.config import get_settings
    from mnemos.domain.anti_entropy import AntiEntropyError, run_anti_entropy
    from mnemos.domain.federation_peer_state import SleepingPeerBackoff, consecutive_unreachable_count

    logger.info("federation worker started")
    last_pass: dict[str, float] = {}
    # Sleeping peers (docs/federation-sleeping-peers.md): the backoff gate.
    # Keyed by peer id, holding the streak of consecutive unanswered probes.
    # It is in-process state on purpose — the durable half is the peer's
    # ``last_unreachable_at`` sample, which the repository stores and which
    # survives a restart, so a node that comes back up does not immediately
    # re-probe every host that was asleep when it went down.
    unreachable_streak: dict[str, int] = {}
    # The cap is read once when the loop starts (the same way the
    # anti-entropy interval is): an operator restarts the node to change it,
    # and a per-tick read would let a settings reload move the gate under a
    # streak that was computed against the old cap.
    backoff = SleepingPeerBackoff(cap_secs=_backoff_cap_secs())
    while True:
        try:
            await asyncio.sleep(60)  # check every minute
            async with backend.transactional() as tx:
                # Codex review-round-5 — order by computed next-due
                # time (last_sync_at + sync_interval), not last_sync_at
                # alone. Heterogeneous sync_interval_secs values mean a
                # long-interval peer's last_sync_at can be hours in the
                # past while still being LESS overdue than a short-
                # interval peer that just became due. The previous
                # `ORDER BY COALESCE(last_sync_at, epoch)` would have
                # let 10 long-interval transient-failing peers starve
                # short-interval healthy peers every 60s tick.
                due = await backend.federation.list_due_peers(tx)
                reachability = {row["name"]: row for row in await backend.federation.list_peer_reachability(tx)}
            interval = int(getattr(get_settings().federation, "anti_entropy_interval_secs", 0) or 0)
            now = time.monotonic()
            for p in due:
                # Bounded backoff for a peer that is not answering. While the
                # delay has not elapsed the peer is skipped WITHOUT a probe —
                # a sleeping host is contacted rarely, never in a tight loop.
                # The gate never shortens a healthy peer's cadence: the delay
                # is floored at the peer's own sync_interval_secs.
                sample = reachability.get(p["name"]) or {}
                # Use the in-process streak when available, but fall back to the
                # durable reachability sample so a process restart does not
                # immediately re-probe a sleeping peer.
                streak = max(
                    unreachable_streak.get(p["id"], 0),
                    consecutive_unreachable_count(sample),
                )
                if streak:
                    remaining = backoff.seconds_until_next_probe(
                        consecutive_unreachable=streak,
                        last_unreachable_at=sample.get("last_unreachable_at"),
                        sync_interval_secs=int(sample.get("sync_interval_secs") or p.get("sync_interval_secs") or 300),
                    )
                    if remaining > 0:
                        continue
                try:
                    await sync_peer(backend, p["id"], raise_on_unreachable=True)
                except FederationPeerUnreachable:
                    # Already recorded and logged at INFO by the sync body.
                    # Counting the streak here is all the worker adds.
                    unreachable_streak[p["id"]] = streak + 1
                    continue
                except Exception:
                    logger.exception("federation: sync failed for peer %s", p["name"])
                    unreachable_streak.pop(p["id"], None)
                    continue
                unreachable_streak.pop(p["id"], None)
                if interval <= 0:
                    continue
                if now - last_pass.get(p["name"], 0.0) < interval:
                    continue
                last_pass[p["name"]] = now
                try:
                    report = await run_anti_entropy(backend, p["id"])
                except AntiEntropyError as e:
                    # A peer that does not speak /digest (pre-M12 build) or
                    # whose digest is malformed is not a sync failure — the
                    # cursor path above still works and we retry next interval.
                    logger.info("federation: anti-entropy skipped for peer %s: %s", p["name"], e)
                except Exception:
                    logger.exception("federation: anti-entropy failed for peer %s", p["name"])
                else:
                    logger.info(
                        "federation: anti-entropy peer=%s differing=%s restored=%s truncated=%s",
                        p["name"],
                        report.get("diff", {}).get("differing_buckets"),
                        report.get("restored"),
                        report.get("truncated"),
                    )
        except asyncio.CancelledError:
            logger.info("federation worker cancelled")
            raise
        except Exception:  # pragma: no cover
            logger.exception("federation worker iteration failed")
