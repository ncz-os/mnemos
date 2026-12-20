"""Sleeping-peer federation runtime — unreachable is a state, not a fault.

Some fleet hosts are suspended by a power keeper when idle and woken on
demand. A peer in that state answers nothing: the connection is refused or
times out, exactly like a host that is down. To MNEMOS it is simply
*unreachable*, and being unreachable is **not** a fault.

Three rules follow from that, and this module is where they live. None of
them needs SQL, so the whole thing is engine-neutral: every durable read and
write goes through the federation repository ABC
(:class:`mnemos.persistence.base.FederationRepository`), which each of the
six shipped backends implements.

1. **Asleep is not a fault.** An unreachable pass is not logged above INFO,
   does not raise an alert, does not move ``consecutive_failures``, and does
   not touch ``last_error``. A power-managed peer that sleeps every night
   must not drive a failure gauge up once a minute — that is what an operator
   alert rule fires on, and it fires on nothing here.

2. **Bounded backoff.** A peer whose last pass was unreachable is not probed
   again until a delay has elapsed: ``2 ** n`` seconds with +/-25 % jitter,
   capped at :data:`BACKOFF_CAP_SECS` (15 minutes) and floored at the peer's
   own ``sync_interval_secs`` so a healthy peer's cadence is never shortened.
   While the delay has not elapsed the peer is skipped **without a probe** —
   a sleeping host is contacted rarely, never in a tight loop.

3. **MNEMOS never sends a wake packet.** There is no wake mechanism of any
   kind in this codebase and none is added here. The only outbound contact
   with a peer is the ordinary probe a sync pass makes; a peer that is
   asleep stays asleep until something outside MNEMOS wakes it.

The ``power_managed`` column (migration 0081) does not change transport or
timing. It changes wording and level only: the dashboard status becomes
``sleeping`` instead of ``degraded``, and the state-change line says the peer
is most likely asleep.
"""

from __future__ import annotations

import errno
import logging
import random
import socket
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

logger = logging.getLogger(__name__)

#: Prefix that marks a sync-log ``error`` string as "the peer never answered".
#:
#: The sync tail raises :class:`~mnemos.domain.federation.FederationSyncError`
#: with the recorded reason for every failure. ``sync_peer`` needs to tell an
#: unreachable pass apart from a real one *without* guessing from an arbitrary
#: error string, so the tail stamps this prefix and the classifier reads it.
#: Every other failure keeps its plain text and still raises.
UNREACHABLE_ERROR_PREFIX = "unreachable: "

#: Longest a peer is left alone between probes, in seconds.
BACKOFF_CAP_SECS = 900

#: Longest a peer's last successful sync may be old before reads fall back to
#: the primary. A replica whose sync cursor stopped advancing is stale, and
#: serving reads from it would serve data the peer never got to send.
REPLICA_STALENESS_SECS = 900

#: Jitter band applied to a computed backoff delay, +/- 25 %.
_BACKOFF_JITTER = 0.25

#: The shortest backoff a peer can be given, in seconds. The peer's own
#: ``sync_interval_secs`` is the real floor; this only guards a zero/negative
#: interval from producing a no-op gate.
_MIN_BACKOFF_SECS = 1.0


# ── Classification ───────────────────────────────────────────────────────────

#: Error *types* whose presence means the peer never answered at all.
_TRANSPORT_ERROR_TYPES: tuple[type[BaseException], ...] = (
    ConnectionError,
    socket.gaierror,
    TimeoutError,
    OSError,
)

#: httpx transport types raised by ``_check_peer_schema``'s retryable band and
#: by the feed pull. httpx wraps every low-level failure in its own hierarchy
#: (``httpx.TransportError``), so checking Python builtins alone would classify
#: a sleeping host's refusal as an answered fault. ``ProxyError`` is included
#: (also ``httpx.TransportError``); the local-config ``httpx`` failures
#: (``InvalidURL``, ``UnsupportedProtocol``, ``LocalProtocolError``) are
#: deliberately NOT transport types — a misconfigured peer URL is a fault.
_HTTPX_TRANSPORT_ERROR_TYPES: tuple[type[BaseException], ...] = ()
try:
    import httpx

    _HTTPX_TRANSPORT_ERROR_TYPES = (
        httpx.ConnectError,
        httpx.ConnectTimeout,
        httpx.ReadTimeout,
        httpx.WriteTimeout,
        httpx.PoolTimeout,
        httpx.NetworkError,
        httpx.ProxyError,
    )
except ImportError:  # pragma: no cover
    pass

#: ``OSError`` errno values that mean "no route to this host right now".
#: A bare ``OSError`` is too broad a type to trust on its own, so the errno is
#: what decides it.
_UNREACHABLE_ERRNOS: frozenset[int] = frozenset(
    value
    for value in (
        getattr(errno, name, None)
        for name in (
            "EHOSTUNREACH",
            "ENETUNREACH",
            "EHOSTDOWN",
            "ECONNREFUSED",
            "ECONNRESET",
            "ECONNABORTED",
            "ETIMEDOUT",
        )
    )
    if value is not None
)


#: Reason *text* recorded by the schema probe that means the peer never
#: answered. Matched case-insensitively as a substring.
_UNREACHABLE_REASON_MARKERS: tuple[str, ...] = (
    "connect refused",
    "connect timeout",
    "connection refused",
    "connection timeout",
    "connection reset",
    "timeout",
    "timed out",
    "no route",
    "network is unreachable",
    "host is down",
    "name or service not known",
    "temporary failure in name resolution",
    "all connection attempts failed",
    "url-rejected: httpx.connect",
)


@dataclass(frozen=True)
class PeerClassification:
    """What one contact failure means.

    ``unreachable`` is the failure set of a host that is asleep or down: the
    peer never answered. ``error`` is everything else — the peer answered and
    the answer was wrong, or something in our own configuration is broken.
    """

    kind: str  # "unreachable" | "error"
    reason: str

    @property
    def unreachable(self) -> bool:
        return self.kind == "unreachable"

    def marked(self) -> str:
        """The error string the sync tail records, carrying the marker."""
        if self.unreachable:
            return f"{UNREACHABLE_ERROR_PREFIX}{self.reason}"
        return self.reason


def classify_contact_failure(error: BaseException | str | None) -> PeerClassification:
    """Classify one failed contact with a peer.

    Accepts the exception itself, or the reason text a probe recorded. Both
    are classified by the same rule: transport-level failure means unreachable,
    anything else means error.
    """
    if isinstance(error, BaseException):
        reason = f"{type(error).__name__}: {error}"
        if _is_transport_exception(error):
            return PeerClassification("unreachable", reason)
        return PeerClassification("error", reason)

    text = str(error or "")
    lowered = text.lower()
    if lowered.startswith(UNREACHABLE_ERROR_PREFIX.strip().lower()):
        reason = text[len(UNREACHABLE_ERROR_PREFIX.strip()) :].lstrip(": ")
        return PeerClassification("unreachable", reason)
    if any(marker in lowered for marker in _UNREACHABLE_REASON_MARKERS):
        return PeerClassification("unreachable", text)
    return PeerClassification("error", text)


def _is_transport_exception(error: BaseException) -> bool:
    """True when the exception says the peer never answered.

    Checked by type first (``ConnectionError`` and friends, plus httpx's own
    transport types, carry the meaning themselves), then by ``errno`` for a
    bare ``OSError`` whose type alone is too broad to trust.
    """
    if isinstance(error, (ConnectionError, socket.gaierror, TimeoutError)):
        return True
    if _HTTPX_TRANSPORT_ERROR_TYPES and isinstance(error, _HTTPX_TRANSPORT_ERROR_TYPES):
        return True
    if isinstance(error, OSError):
        return getattr(error, "errno", None) in _UNREACHABLE_ERRNOS
    return False


def is_marked_unreachable(error: BaseException | str | None) -> bool:
    """True when an error string carries the unreachable marker.

    This is the *only* thing ``sync_peer`` trusts to translate the tail's
    ``FederationSyncError`` into a non-raising result: it reads the marker the
    tail wrote, not an arbitrary error string.
    """
    text = str(error) if not isinstance(error, BaseException) else f"{type(error).__name__}: {error}"
    return UNREACHABLE_ERROR_PREFIX in text


# ── Bounded backoff ──────────────────────────────────────────────────────────


class SleepingPeerBackoff:
    """Exponential, jittered, bounded retry delay per peer.

    Pure arithmetic over values the repository already stores, so the same
    instance works on every engine: the delay is derived from the peer's own
    ``last_unreachable_at`` and ``sync_interval_secs``, and reset by the
    caller after a successful pass.

    The jitter is what keeps a fleet of peers that all went idle at the same
    moment from coming back all at once: without it every sleeping host's
    retry lands on the same second.
    """

    def __init__(
        self,
        *,
        cap_secs: float = BACKOFF_CAP_SECS,
        jitter: float = _BACKOFF_JITTER,
        rng: random.Random | None = None,
    ) -> None:
        self.cap_secs = float(cap_secs)
        self.jitter = float(jitter)
        self._rng = rng if rng is not None else random.Random()

    def delay_for(self, consecutive_unreachable: int, *, sync_interval_secs: int = 300) -> float:
        """The delay that follows ``consecutive_unreachable`` failed probes.

        ``2 ** n`` seconds, +/-25 % jitter, capped at :attr:`cap_secs` and
        floored at the peer's own ``sync_interval_secs``.
        """
        exponent = max(0, int(consecutive_unreachable))
        # Bound the exponent before the pow: 2 ** 1000 is a 300-digit int and
        # the cap makes every value past ~9 identical anyway.
        base = float(2 ** min(exponent, 16))
        delay = min(base, self.cap_secs)
        floor = max(float(sync_interval_secs), _MIN_BACKOFF_SECS)
        delay = max(delay, floor)
        if self.jitter > 0:
            delay *= 1.0 + self._rng.uniform(-self.jitter, self.jitter)
        return max(_MIN_BACKOFF_SECS, min(delay, max(self.cap_secs, floor)))

    def seconds_until_next_probe(
        self,
        *,
        consecutive_unreachable: int,
        last_unreachable_at: Any,
        now: datetime | None = None,
        sync_interval_secs: int = 300,
    ) -> float:
        """Seconds left before this peer may be probed again. ``0.0`` when due.

        ``last_unreachable_at`` is the durable sample the repository stores, so
        the gate survives a restart: a node that comes back up does not
        immediately re-probe every host that was asleep when it went down.
        """
        if consecutive_unreachable <= 0 or last_unreachable_at is None:
            return 0.0
        elapsed = _seconds_since(last_unreachable_at, now)
        if elapsed is None:
            return 0.0
        remaining = self.delay_for(consecutive_unreachable, sync_interval_secs=sync_interval_secs) - elapsed
        return max(0.0, remaining)


def _seconds_since(value: Any, now: datetime | None = None) -> Optional[float]:
    """Whole seconds between an aware/naive timestamp and ``now``.

    Returns ``None`` when the value cannot be read at all — an unreadable
    timestamp is treated as "no gate", never as "gate forever".
    """
    if value is None:
        return None
    moment = value
    if isinstance(moment, str):
        try:
            moment = datetime.fromisoformat(moment.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(moment, datetime):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    reference = now or datetime.now(timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=timezone.utc)
    return (reference - moment).total_seconds()


# ── Reachability sample ──────────────────────────────────────────────────────


def peer_power_managed(peer: Any) -> bool:
    """Read the peer's ``power_managed`` flag, tolerating rows without it.

    A peer created before migration 0081, or a test double that never carried
    the column, reads as ``False`` — the previous behaviour.
    """
    from mnemos.persistence.base import peer_flag_is_true

    for key in ("power_managed",):
        try:
            if key in peer:
                return peer_flag_is_true(peer[key])
        except (KeyError, TypeError):
            continue
        try:
            return peer_flag_is_true(peer[key])
        except (KeyError, IndexError, TypeError, AttributeError):
            continue
    return False


def consecutive_unreachable_count(peer: Any) -> int:
    """How many probes in a row this peer failed to answer.

    Derived from the durable reachability sample rather than a new counter:
    ``last_unreachable_at`` is set by every unreachable pass and cleared by a
    successful one, so its age against the peer's interval is the streak. The
    backoff gate reads this, so it must stay engine-neutral.
    """
    last_unreachable_at = _peer_value(peer, "last_unreachable_at")
    if last_unreachable_at is None:
        return 0
    last_sync_at = _peer_value(peer, "last_sync_at")
    # A successful pass clears the marker, so any remaining marker means the
    # peer has not answered since that success.  Age is measured from the last
    # successful sync; last_unreachable_at only confirms the peer is currently
    # unreachable.  This keeps the count independent of clock representation
    # and avoids always returning 1 (which happened when age <= since_success).
    interval = _peer_value(peer, "sync_interval_secs") or 300
    if last_sync_at is not None:
        since_success = _seconds_since(last_sync_at)
        if since_success is not None and since_success >= 0:
            return max(1, int(since_success // max(float(interval), 1.0)) + 1)
    # No reliable last_sync_at: fall back to the marker's age.
    age = _seconds_since(last_unreachable_at)
    if age is None or age < 0:
        return 1
    return max(1, int(age // max(float(interval), 1.0)) + 1)


def peer_is_sleeping(peer: Any) -> bool:
    """True when this peer is a power-managed host we have not reached.

    The dashboard's ``sleeping`` status. Only a power-managed peer gets that
    wording; an unreachable peer that is *not* power-managed is still reported
    through its ordinary health fields, because calling an arbitrary outage
    "asleep" would be a guess.
    """
    return peer_power_managed(peer) and _peer_value(peer, "last_unreachable_at") is not None


def peer_status(peer: Any) -> str:
    """The one-word status the dashboard shows for a peer.

    ``sleeping`` replaces ``degraded`` for a power-managed peer that is out of
    reach: that is the accurate word for what is happening, and it keeps an
    operator from treating a planned suspension as an incident.
    """
    if peer_is_sleeping(peer):
        return "sleeping"
    if _peer_value(peer, "last_error"):
        return "degraded"
    return "healthy"


def stale_replica_reason(peer: Any, *, max_age_secs: float = REPLICA_STALENESS_SECS) -> Optional[str]:
    """Why federated reads must not be served from this peer. ``None`` when allowed.

    MNEMOS has no per-peer read routing today: federated data is a replica of
    remote rows held locally, so the guard is a rule about *staleness*, not a
    routing layer. A peer that is unreachable, or whose last successful sync is
    older than ``max_age_secs``, is never a source of federated reads — the
    caller falls back to the primary (live) rows.
    """
    limit = float(max_age_secs) if max_age_secs and max_age_secs > 0 else float(REPLICA_STALENESS_SECS)
    if _peer_value(peer, "last_unreachable_at") is not None and not _peer_value(peer, "last_sync_cursor"):
        return "peer has never completed a sync and is unreachable"
    last_sync_at = _peer_value(peer, "last_sync_at")
    if last_sync_at is None:
        return "peer has no successful sync sample"
    age = _seconds_since(last_sync_at)
    if age is None:
        return "peer's last successful sync time is unreadable"
    if age > limit:
        return f"peer's last successful sync is {int(age)}s old (limit {int(limit)}s)"
    return None


def replica_read_allowed(peer: Any, *, max_age_secs: float = REPLICA_STALENESS_SECS) -> bool:
    """Whether a federated read may be served from this peer's replica."""
    return stale_replica_reason(peer, max_age_secs=max_age_secs) is None


def _peer_value(peer: Any, key: str, default: Any = None) -> Any:
    """Read an optional federation_peers column without exploding on old rows."""
    try:
        value = peer[key]
    except (KeyError, IndexError, TypeError):
        return default
    return default if value is None else value


# ── The state-change line ────────────────────────────────────────────────────


def describe_state_change(peer: Any, classification: PeerClassification) -> str:
    """One line per state change — not one per tick.

    A power-managed peer gets the accurate wording ("most likely asleep");
    anything else gets the plain fact. Logged at INFO either way: an
    unreachable peer is a state, and a state is not an error.
    """
    if peer_power_managed(peer):
        return (
            f"federation: peer {_peer_value(peer, 'name', '?')} is most likely asleep "
            f"({classification.reason}) — no wake is sent, retry backs off"
        )
    return f"federation: peer {_peer_value(peer, 'name', '?')} is unreachable ({classification.reason})"


# ── Monotonic clock indirection (tests pin it) ───────────────────────────────


def monotonic() -> float:
    """Wall-clock-free seconds, indirected so tests can pin it."""
    return time.monotonic()


__all__ = [
    "BACKOFF_CAP_SECS",
    "REPLICA_STALENESS_SECS",
    "UNREACHABLE_ERROR_PREFIX",
    "PeerClassification",
    "SleepingPeerBackoff",
    "classify_contact_failure",
    "consecutive_unreachable_count",
    "describe_state_change",
    "is_marked_unreachable",
    "monotonic",
    "peer_is_sleeping",
    "peer_power_managed",
    "peer_status",
    "replica_read_allowed",
    "stale_replica_reason",
]
