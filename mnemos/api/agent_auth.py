"""Signed agent identity request authentication (V8-O08 job J6).

The branch behind ``MNEMOS_AGENT_IDENTITY_ENABLED`` that ``get_current_user``
consults before the Bearer and cookie paths (design section 3.5). Every
decision here is fail closed:

* flag off (the default): :func:`authenticate_agent_request` returns before it
  reads a header, the body or the database, and the existing paths run
  exactly as before;
* flag on and the request carries the ``Agent`` scheme: the request either
  verifies completely or fails with ONE neutral 401 (``429`` while the failure
  budget is spent, ``503`` when the identity store cannot answer). It never
  falls through to another credential.

Order of work for a recognized request:

1. consult the failure budget (cheap rejection, before any DB read or
   signature work);
2. parse the credential and read the body under a running byte cap;
3. read the identity, check revocation, expiry and the skew window, and run
   exactly ONE Ed25519 verification (a dummy one when the identity is unknown
   or the request could not be parsed), so every failure class does the same
   work;
4. only after all of that succeeded: resolve the principal, narrow its rights
   by the identity's scopes, and record the nonce in its own committed
   transaction (the signature is verified BEFORE the nonce is stored).
"""

from __future__ import annotations

import base64
import collections
import ipaddress
import logging
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import HTTPException, Request

from mnemos.agent_identity.crypto import (
    AgentIdentityCryptoError,
    SignedRequest,
    build_signed_request,
    canonical_timestamp,
    validate_agent_id,
    verify_request,
)
from mnemos.core.auth_context import UserContext
from mnemos.core.roles import OPERATOR_ROLES
from mnemos.persistence.base import (
    AGENT_IDENTITY_SCOPES,
    AgentIdentityCapExceeded,
    AgentIdentityError,
    BackendCapabilityMissing,
    require_agent_identities,
)

logger = logging.getLogger(__name__)

#: The one body of every agent-auth refusal (design section 3.10). It names no
#: check that failed, no agent id and no principal.
AGENT_AUTH_FAILED_DETAIL = "agent authentication failed"

#: The one body of a store outage. It carries no detail of the failure.
AGENT_AUTH_UNAVAILABLE_DETAIL = "agent authentication unavailable"

AGENT_TIMESTAMP_HEADER = "x-mnemos-timestamp"
AGENT_NONCE_HEADER = "x-mnemos-nonce"

#: Cap on one header value, in characters, before it is parsed.
_HEADER_MAX_LENGTH = 4096

#: Characters of the claimed id kept for the limiter key and the log line.
_CLAIMED_ID_MAX = 64

#: Seconds of nonce grace past the skew window (a nonce row must outlive the
#: window in which the same nonce could still arrive, design section 3.3).
_NONCE_GRACE_SECONDS = 60

#: Failure budget window, and the bound on each limiter table.
_FAILURE_WINDOW_SECONDS = 60.0
_FAILURE_TABLE_MAX = 50_000

#: The per-source budget is this many times the per-(id, source) budget, so one
#: source spraying many claimed ids is throttled well before it can matter, while
#: the pair budget alone stops a source hammering one id.
_SOURCE_BUDGET_FACTOR = 5

#: Expired nonce rows removed per sweep: after a store-full refusal, and every
#: ``_PRUNE_EVERY``-th nonce write in this process.
_PRUNE_CAP_BATCH = 1000
_PRUNE_BATCH = 200
_PRUNE_EVERY = 64

#: One signature on the wire: unpadded url-safe base64 of 64 bytes (86
#: characters), the same unpadded url-safe form the nonce uses.
_SIGNATURE_RE = re.compile(r"[A-Za-z0-9_-]{86}")

#: Default bound on the body the auth layer buffers and hashes.
_DEFAULT_BODY_MAX_BYTES = 5 * 1024 * 1024

#: A fixed, public Ed25519 key (RFC 8032 test vector) used for the dummy
#: verification on an unknown id or an unparseable request. A verification
#: against it always fails; the work is what keeps the failure paths uniform.
_DUMMY_PUBLIC_KEY = bytes.fromhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a")
_DUMMY_SIGNATURE = bytes(64)
_DUMMY_AGENT_ID = "agent-dummy-lookup"
_DUMMY_SIGNED = build_signed_request(
    agent_id=_DUMMY_AGENT_ID,
    audience="mnemos",
    method="GET",
    path="/",
    timestamp=0,
    nonce="AAAAAAAAAAAAAAAAAAAAAA",
)

#: Rights of each principal role, in the closed scope vocabulary
#: (``AGENT_IDENTITY_SCOPES``). A role not listed here has no rights, so an
#: identity enrolled for it is refused (fail closed).
_ROLE_RIGHTS: dict[str, frozenset[str]] = {
    "root": frozenset(AGENT_IDENTITY_SCOPES),
    "operator": frozenset(AGENT_IDENTITY_SCOPES),
    "user": frozenset({"read", "write", "delete"}),
}

#: The scope an HTTP method needs. A method not listed needs a scope nobody
#: holds, so it is refused.
_METHOD_SCOPE: dict[str, str] = {
    "GET": "read",
    "HEAD": "read",
    "OPTIONS": "read",
    "POST": "write",
    "PUT": "write",
    "PATCH": "write",
    "DELETE": "delete",
}


# ── Configuration (set once by ``configure_auth``) ───────────────────────────

_enabled: bool = False
_audience: str = "mnemos"
_skew_seconds: int = 300
_failure_limit: int = 10
_body_max_bytes: int = _DEFAULT_BODY_MAX_BYTES


def configure_agent_auth(settings: Any, *, body_max_bytes: int | None = None) -> None:
    """Read the agent-identity knobs from ``settings.auth`` (flag defaults OFF).

    The flag is read with ``getattr(..., False)`` and accepted only when it is
    the bool ``True``: a stripped-down settings object, a missing attribute or
    any other value leaves the feature off. A configured value that is not a
    valid boolean never gets here: settings validation rejects it at load.
    """
    global _enabled, _audience, _skew_seconds, _failure_limit, _body_max_bytes
    _enabled = getattr(settings, "agent_identity_enabled", False) is True
    _audience = str(getattr(settings, "agent_audience", "mnemos") or "mnemos")
    _skew_seconds = int(getattr(settings, "agent_skew_seconds", 300))
    _failure_limit = int(getattr(settings, "agent_auth_failure_limit", 10))
    _body_max_bytes = int(body_max_bytes) if body_max_bytes else _DEFAULT_BODY_MAX_BYTES
    _limiter.clear()


# ── Failure limiter ──────────────────────────────────────────────────────────


class _FailureLimiter:
    """Two failure budgets: one per (claimed id, source) pair, one per source.

    There is deliberately NO budget keyed on the claimed id alone: an
    unauthenticated caller who knows an agent id could otherwise spend that
    id's budget from anywhere and lock the real agent out. A source can only
    exhaust its own pair budget and its own source budget; the victim, coming
    from another source, has fresh budgets. The price is that a caller with
    many source addresses is throttled per address, not per target.

    Each table is bounded and ordered by last update. A budget is spent when
    its limit of failures falls inside the window. When a table is full,
    expired entries at the front are dropped first and then the least recently
    updated entry is evicted, so eviction is deterministic. State is per
    process and is lost on restart.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_pair: "collections.OrderedDict[tuple[str, str], collections.deque[float]]" = collections.OrderedDict()
        self._by_source: "collections.OrderedDict[str, collections.deque[float]]" = collections.OrderedDict()

    def clear(self) -> None:
        with self._lock:
            self._by_pair.clear()
            self._by_source.clear()

    @staticmethod
    def _live(stamps: "collections.deque[float]", now: float) -> int:
        cutoff = now - _FAILURE_WINDOW_SECONDS
        while stamps and stamps[0] <= cutoff:
            stamps.popleft()
        return len(stamps)

    def _budgets(self, claimed: str, source: str):
        yield self._by_pair, (claimed, source), max(1, _failure_limit)
        yield self._by_source, source, max(1, _failure_limit) * _SOURCE_BUDGET_FACTOR

    def retry_after(self, claimed: str, source: str, now: float) -> Optional[int]:
        """Seconds to wait when either budget is spent, else ``None``."""
        wait: Optional[int] = None
        with self._lock:
            for table, key, limit in self._budgets(claimed, source):
                stamps = table.get(key)
                if stamps is None:
                    continue
                if self._live(stamps, now) >= limit:
                    seconds = max(1, int(stamps[0] + _FAILURE_WINDOW_SECONDS - now) + 1)
                    wait = seconds if wait is None else max(wait, seconds)
        return wait

    def record(self, claimed: str, source: str, now: float) -> None:
        """Count one failure on both budgets."""
        with self._lock:
            for table, key, limit in self._budgets(claimed, source):
                stamps = table.get(key)
                if stamps is None:
                    self._make_room(table, now)
                    stamps = collections.deque(maxlen=limit)
                    table[key] = stamps
                else:
                    table.move_to_end(key)
                self._live(stamps, now)
                stamps.append(now)

    def _make_room(self, table: "collections.OrderedDict", now: float) -> None:
        while len(table) >= _FAILURE_TABLE_MAX:
            oldest_key = next(iter(table))
            if self._live(table[oldest_key], now) == 0:
                del table[oldest_key]
                continue
            table.popitem(last=False)

    def sizes(self) -> tuple[int, int]:
        with self._lock:
            return len(self._by_pair), len(self._by_source)


_limiter = _FailureLimiter()

#: Monotonic clock for the limiter; tests replace it.
_monotonic = time.monotonic


def _utcnow() -> datetime:
    """The server clock for skew, expiry and nonce times; tests replace it."""
    return datetime.now(timezone.utc)


def reset_agent_auth_state() -> None:
    """Drop the failure budget (called when auth is reconfigured)."""
    _limiter.clear()


# ── Internal signals ─────────────────────────────────────────────────────────


class _AgentAuthFailure(Exception):
    """A client-attributable refusal; the message is for the operator log."""


class _AgentScopeRefused(_AgentAuthFailure):
    """A verified identity asked for something its scopes do not cover.

    Same neutral 401 as every other refusal, but not counted against the
    failure budget: the caller proved possession of the key.
    """


class _AgentAuthUnavailable(Exception):
    """The identity store could not answer; not the client's failure."""


@dataclass(frozen=True)
class _Credential:
    value: str
    claimed: str


def _safe_claimed(text: str) -> str:
    """The claimed id as a bounded, escaped token for keys and logs."""
    return text[:_CLAIMED_ID_MAX]


def _loggable(text: str) -> str:
    return ascii(_safe_claimed(text))


# ── Request reading ──────────────────────────────────────────────────────────


def _agent_credential(request: Request) -> Optional[_Credential]:
    """The ``Agent`` credential of this request, or ``None`` for any other scheme.

    More than one ``Authorization`` header is ambiguous: when one of them uses
    the ``Agent`` scheme the request is recognized and fails closed instead of
    letting a second header decide.
    """
    values = request.headers.getlist("authorization")
    agent_values = [v for v in values if v.strip().partition(" ")[0].lower() == "agent"]
    if not agent_values:
        return None
    if len(values) > 1:
        return _Credential(value="", claimed="")
    rest = agent_values[0].strip().partition(" ")[2].strip()
    claimed = _safe_claimed(rest.partition(":")[0])
    return _Credential(value=rest, claimed=claimed)


def _single_header(request: Request, name: str) -> Optional[str]:
    values = request.headers.getlist(name)
    if len(values) != 1:
        return None
    value = values[0]
    if not value or len(value) > _HEADER_MAX_LENGTH:
        return None
    return value


def _normalize_ip(text: str) -> Optional[str]:
    """Canonical budget key of an IP address, or ``None`` when it is not one.

    IPv4-mapped IPv6 addresses collapse to their IPv4 form and every other
    IPv6 address collapses to its /64, so a client holding a whole /64 cannot
    mint a fresh budget per address. A trailing port (``1.2.3.4:5678`` or
    ``[2001:db8::1]:80``) is dropped before parsing.
    """
    text = text.strip()
    if text.startswith("[") and "]" in text:
        text = text[1 : text.index("]")]
    elif text.count(":") == 1:
        text = text.split(":", 1)[0]
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return None
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return str(address.ipv4_mapped)
        return str(ipaddress.ip_network(f"{address}/64", strict=False))
    return str(address)


def _source_address(request: Request) -> str:
    """The source the failure budget keys on.

    The address comes from the same place the HTTP rate limiter takes it:
    ``mnemos.core.rate_limit._client_ip``, which trusts ``X-Forwarded-For``
    only when ``RATE_LIMIT_TRUST_PROXY`` is on and then counts in from the
    right by ``RATE_LIMIT_TRUSTED_PROXY_HOPS``. A forwarded value that is not
    an IP address is ignored in favor of the direct peer.
    """
    from mnemos.core import rate_limit

    direct = getattr(request.client, "host", None)
    direct = direct if isinstance(direct, str) else ""
    try:
        chosen = rate_limit._client_ip(request)
    except Exception:
        chosen = direct
    for candidate in (chosen, direct):
        key = _normalize_ip(candidate)
        if key is not None:
            return key
    return direct[:_CLAIMED_ID_MAX]


def _decode_signature(text: str) -> bytes:
    """Decode the one accepted wire form of a signature.

    Exactly 86 characters of the url-safe alphabet with no padding, whose
    re-encoding is the input (so non-canonical trailing bits are refused).
    Standard-alphabet, padded and whitespace-bearing input is refused.
    """
    if not _SIGNATURE_RE.fullmatch(text):
        raise ValueError("signature must be 86-character unpadded base64url")
    raw = base64.urlsafe_b64decode(text + "==")
    if base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=") != text:
        raise ValueError("signature is not canonical base64url")
    return raw


async def _read_bounded_body(request: Request, limit: int) -> bytes:
    """Read the request body under a running byte cap, then cache it.

    The declared ``Content-Length`` is checked first; the stream is then read
    with a running count and abandoned the moment it passes the cap, so the
    peak memory of an unauthenticated request is bounded by the cap plus one
    chunk whatever the client declared. The accepted bytes are cached on the
    request so the handler reads the same bytes afterwards.
    """
    cached = getattr(request, "_body", None)
    if cached is not None:
        if len(cached) > limit:
            raise _AgentAuthFailure("body over limit")
        return bytes(cached)
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            declared_length = int(declared)
        except ValueError:
            raise _AgentAuthFailure("bad content-length") from None
        if declared_length < 0 or declared_length > limit:
            raise _AgentAuthFailure("body over limit")
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > limit:
            raise _AgentAuthFailure("body over limit")
        chunks.append(bytes(chunk))
    data = b"".join(chunks)
    request._body = data  # type: ignore[attr-defined]  # Starlette's body cache
    return data


def _canonical_instant(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


# ── Rights ───────────────────────────────────────────────────────────────────


def effective_rights(role: str, scopes: tuple[str, ...] | None) -> frozenset[str]:
    """The principal's rights narrowed by the identity's scopes.

    ``scopes`` of ``None`` means the design default (all of the principal's
    rights); an explicit empty tuple means no rights. The result is never wider
    than the principal's own rights.
    """
    rights = _ROLE_RIGHTS.get(role, frozenset())
    if scopes is None:
        return rights
    return rights & frozenset(scopes)


def _scoped_role(role: str, rights: frozenset[str]) -> str:
    """The role the agent request acts under: operator roles need ``admin``."""
    if role in OPERATOR_ROLES and "admin" not in rights:
        return "user"
    return role


# ── Verification ─────────────────────────────────────────────────────────────


async def _prune_expired_nonces(backend: Any, identities: Any, now_text: str, batch: int) -> int:
    """Delete up to ``batch`` nonce rows whose ``expires_at`` is before now.

    A row expires ``2 * skew + grace`` seconds after its first use, which is
    past the last instant a request carrying that nonce could still pass the
    timestamp window, so a pruned nonce can never be replayed. The repository
    keeps rows whose ``expires_at`` is not strictly earlier than the bound.
    """
    async with backend.transactional() as tx:
        return await identities.prune_nonces(tx, older_than=now_text, now=now_text, limit=batch)


_nonce_writes = 0
_nonce_writes_lock = threading.Lock()


async def _maybe_sweep_nonces(backend: Any, identities: Any, now_text: str) -> None:
    """Every ``_PRUNE_EVERY``-th nonce write, prune one bounded batch (best effort)."""
    global _nonce_writes
    with _nonce_writes_lock:
        _nonce_writes += 1
        due = _nonce_writes % _PRUNE_EVERY == 0
    if not due:
        return
    try:
        await _prune_expired_nonces(backend, identities, now_text, _PRUNE_BATCH)
    except Exception as exc:  # the request already verified; a failed sweep must not fail it
        logger.warning("[AGENT] nonce sweep failed (%s)", type(exc).__name__)


async def _verify_agent_credential(request: Request, credential: _Credential) -> UserContext:
    """Run the whole chain; raises on every failure class.

    Every failure path performs the same expensive steps: the body read, one
    identity read and exactly one signature verification (a dummy one when the
    request could not be parsed or the identity is unknown). The reason is
    remembered and raised after the verification, so no failure class returns
    earlier than another.
    """
    reason: Optional[str] = None

    def fail(why: str) -> None:
        nonlocal reason
        if reason is None:
            reason = why

    agent_id: Optional[str] = None
    signature: bytes = _DUMMY_SIGNATURE
    signed: Optional[SignedRequest] = None
    try:
        if not credential.value or len(credential.value) > _HEADER_MAX_LENGTH:
            raise _AgentAuthFailure("malformed credential")
        id_text, sep, signature_text = credential.value.partition(":")
        timestamp_header = _single_header(request, AGENT_TIMESTAMP_HEADER)
        nonce_header = _single_header(request, AGENT_NONCE_HEADER)
        if not sep or timestamp_header is None or nonce_header is None:
            raise _AgentAuthFailure("malformed credential")
        agent_id = validate_agent_id(id_text)
        signature = _decode_signature(signature_text)
        timestamp = canonical_timestamp(timestamp_header)
        body = await _read_bounded_body(request, _body_max_bytes)
        signed = build_signed_request(
            agent_id=agent_id,
            audience=_audience,
            method=request.method,
            path=request.scope["path"],
            query=request.scope.get("query_string", b"").decode("latin-1"),
            body=body,
            timestamp=timestamp,
            nonce=nonce_header,
        )
    except _AgentAuthFailure as exc:
        fail(str(exc))
    except (AgentIdentityCryptoError, ValueError) as exc:
        fail("malformed signed request (%s)" % type(exc).__name__)

    backend = getattr(request.app.state, "persistence_backend", None)
    if backend is None:
        raise _AgentAuthUnavailable("no persistence backend")
    try:
        identities = require_agent_identities(backend)
    except BackendCapabilityMissing as exc:
        raise _AgentAuthUnavailable("capability missing") from exc

    record = None
    try:
        async with backend.transactional() as tx:
            record = await identities.get_agent_identity(tx, agent_id or _DUMMY_AGENT_ID)
    except AgentIdentityError as exc:
        fail("repository refusal (%s)" % type(exc).__name__)
    except Exception as exc:
        raise _AgentAuthUnavailable("identity read failed (%s)" % type(exc).__name__) from exc

    now_instant = _utcnow()
    now_text = _canonical_instant(now_instant)
    if record is None:
        fail("unknown agent id")
    else:
        if record.revoked_at is not None and record.revoked_at <= now_text:
            fail("revoked")
        if record.expires_at is not None and now_text > record.expires_at:
            fail("expired")
    if signed is not None:
        skew = max(0, _skew_seconds)
        if abs(int(now_instant.timestamp()) - int(signed.timestamp)) > skew:
            fail("timestamp outside window")

    public_key = record.public_key if record is not None else _DUMMY_PUBLIC_KEY
    signature_ok = verify_request(signed if signed is not None else _DUMMY_SIGNED, signature, public_key)
    if not signature_ok:
        fail("signature")
    if reason is not None or record is None or signed is None:
        raise _AgentAuthFailure(reason or "refused")

    # Verified. Resolve the principal and narrow its rights BEFORE the nonce is
    # consumed: a refusal that does not depend on replay never burns a nonce.
    try:
        async with backend.transactional() as tx:
            principal = await _principal_row(backend, tx, record.user_id)
    except Exception as exc:
        raise _AgentAuthUnavailable("principal read failed (%s)" % type(exc).__name__) from exc
    if principal is None:
        raise _AgentAuthFailure("principal missing")
    if record.owner_id != record.user_id or principal["user_id"] != record.user_id:
        raise _AgentAuthFailure("owner mismatch")
    rights = effective_rights(principal["role"], record.scopes)
    if _METHOD_SCOPE.get(request.method.upper()) not in rights:
        raise _AgentScopeRefused("scope")

    skew = max(0, _skew_seconds)
    nonce_expiry = _canonical_instant(
        datetime.fromtimestamp(now_instant.timestamp() + 2 * skew + _NONCE_GRACE_SECONDS, tz=timezone.utc)
    )

    async def write_nonce():
        async with backend.transactional() as tx:
            return await identities.record_nonce(
                tx,
                agent_id=record.agent_id,
                nonce=signed.nonce,
                first_seen_at=now_text,
                expires_at=nonce_expiry,
            )

    try:
        try:
            nonce_result = await write_nonce()
        except AgentIdentityCapExceeded:
            # The store (or this agent's share of it) is full: remove rows
            # whose replay window has passed and try once more.
            await _prune_expired_nonces(backend, identities, now_text, _PRUNE_CAP_BATCH)
            nonce_result = await write_nonce()
    except AgentIdentityCapExceeded as exc:
        # Full of unexpired rows: a store condition, not the client's failure.
        raise _AgentAuthUnavailable("nonce store at its bound") from exc
    except AgentIdentityError as exc:
        raise _AgentAuthFailure("nonce refusal (%s)" % type(exc).__name__) from exc
    except Exception as exc:
        raise _AgentAuthUnavailable("nonce write failed (%s)" % type(exc).__name__) from exc
    await _maybe_sweep_nonces(backend, identities, now_text)
    if not nonce_result.first_seen:
        raise _AgentAuthFailure("nonce replay")

    return UserContext(
        user_id=principal["user_id"],
        group_ids=list(principal.get("group_ids") or []),
        role=_scoped_role(principal["role"], rights),
        namespace=principal["namespace"],
        authenticated=True,
        agent_id=record.agent_id,
        agent_scopes=tuple(sorted(rights)),
    )


async def _principal_row(backend: Any, tx: Any, user_id: str) -> Optional[dict]:
    """The enrolled principal row through the backend-neutral OAuth repository."""
    lookup = getattr(getattr(backend, "oauth", None), "lookup_principal", None)
    if lookup is None:
        raise _AgentAuthUnavailable("principal lookup missing")
    return await lookup(tx, user_id)


async def authenticate_agent_request(request: Request) -> Optional[UserContext]:
    """Authenticate a request that carries the ``Agent`` scheme.

    Returns the verified ``UserContext``, or ``None`` when the feature is off
    or the request does not use the ``Agent`` scheme (the caller then runs the
    existing paths). A recognized request never returns ``None``: it verifies
    or raises.
    """
    if _enabled is not True:
        return None
    credential = _agent_credential(request)
    if credential is None:
        return None
    source = _source_address(request)
    now = _monotonic()
    wait = _limiter.retry_after(credential.claimed, source, now)
    if wait is not None:
        logger.warning("[AGENT] authentication budget spent for claimed id %s", _loggable(credential.claimed))
        raise HTTPException(
            status_code=429,
            detail=AGENT_AUTH_FAILED_DETAIL,
            headers={"Retry-After": str(wait)},
        )
    try:
        return await _verify_agent_credential(request, credential)
    except _AgentAuthUnavailable as exc:
        logger.error("[AGENT] identity store unavailable (%s)", exc)
        raise HTTPException(status_code=503, detail=AGENT_AUTH_UNAVAILABLE_DETAIL) from None
    except Exception as exc:
        logger.warning(
            "[AGENT] authentication failed for claimed id %s (%s: %s)",
            _loggable(credential.claimed),
            type(exc).__name__,
            exc if isinstance(exc, _AgentAuthFailure) else "",
        )
        if not isinstance(exc, _AgentScopeRefused):
            _limiter.record(credential.claimed, source, _monotonic())
        raise HTTPException(status_code=401, detail=AGENT_AUTH_FAILED_DETAIL) from None
