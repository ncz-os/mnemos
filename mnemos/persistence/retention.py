"""Retention contract for durable logs.

This module defines the retention policy, result types, and the abstract
repository interface for bounded log retention. The contract is backend-neutral
and enforced through the ABC-first persistence layer.

Four tables are covered:
* federation_sync_log
* webhook_deliveries (TERMINAL attempts only)
* nats_dispatch_log
* mcp_oauth_tokens (expired records only; engines that do not keep that
  table return an empty result rather than invent one)

Safety floors prevent deletion of rows that must remain:
* webhook attempts that are not terminal
* live leases (a lease expiring after ``now`` keeps the row, whatever its age)
* rows that are not yet superseded, so the retry chain can still replay them
* unexpired OAuth tokens
* rows inside the replay/dedup horizon, applied as a floor to both
  ``nats_dispatch_log`` and ``federation_sync_log``
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime

# Safety floor descriptions. These document the contract; each backend renders
# them with its own bind-parameter syntax and its own terminal status set, so
# they are never pasted into SQL verbatim.
# Table carrying the agent replay-nonce rows the retention sweep bounds.
NONCE_TABLE = "agent_identity_nonces"

WEBHOOK_NON_TERMINAL_FLOOR = "status IN (<terminal statuses>)"
"""Only terminal webhook attempts are eligible; the live set is
``mnemos.webhooks.types.TERMINAL_DELIVERY_STATUSES`` and has one source."""

WEBHOOK_LEASE_FLOOR = "lease_expires_at IS NULL OR lease_expires_at <= :now"
"""A lease that is still valid at ``now`` keeps the row."""

WEBHOOK_SUPERSEDED_FLOOR = "superseded = 1"
"""Rows not yet superseded stay so the retry chain can still replay them."""

OAUTH_UNEXPIRED_FLOOR = "expires_at IS NULL OR expires_at > ?"
"""Unexpired OAuth tokens must never be deleted."""

REPLAY_HORIZON_SECONDS = 86400 * 7
"""Rows inside the replay/dedup horizon are never deletable."""


@dataclass(frozen=True)
class RetentionPolicy:
    """Per-table retention policy.

    max_age: maximum age in seconds before a row is eligible for deletion.
    batch_size: maximum rows deleted per call, ordered oldest first.
    """

    max_age_seconds: int
    batch_size: int

    def __post_init__(self) -> None:
        if self.max_age_seconds < 0:
            raise ValueError("max_age_seconds must be non-negative")
        if self.batch_size <= 0:
            raise ValueError("batch_size must be positive")


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validated_identifier(name: str, *, what: str = "identifier") -> str:
    """Return *name* after validating it is a bare SQL identifier.

    Retention deletes from tables named by module constants and orders by a
    fixed timestamp column. The builder interpolates those names into the
    statement text, so it calls this helper first: a name that is not a bare
    identifier (a dotted or qualified name, a space, a quote) is refused
    rather than pasted in. The return value is the name unchanged.
    """
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValueError(f"invalid {what}: {name!r}")
    return name


@dataclass(frozen=True)
class RetentionResult:
    """Result of a retention operation."""

    table: str
    deleted: int
    remaining_candidates: int
    more: bool


class RetentionRepository(ABC):
    """Abstract retention repository.

    Implementations must provide bounded deletion methods that accept a clock
    parameter for deterministic testing. Deletion is ordered oldest first and
    limited to batch_size rows per call.
    """

    @abstractmethod
    async def retain_federation_sync_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult: ...

    @abstractmethod
    async def retain_webhook_deliveries(self, policy: RetentionPolicy, now: datetime) -> RetentionResult: ...

    @abstractmethod
    async def retain_nats_dispatch_log(self, policy: RetentionPolicy, now: datetime) -> RetentionResult: ...

    @abstractmethod
    async def retain_mcp_oauth_tokens(self, policy: RetentionPolicy, now: datetime) -> RetentionResult: ...

    @abstractmethod
    async def retain_agent_identity_nonces(self, policy: RetentionPolicy, now: datetime) -> RetentionResult:
        """Delete nonce rows whose ``expires_at`` is before the policy cutoff.

        The bound is ``expires_at``, never ``first_seen_at``, and it is
        strict: a row whose expiry EQUALS the cutoff is kept, because the
        nonce is still inside its replay window at that instant. Oldest
        first, at most ``batch_size`` rows per call. Idempotent and safe to
        retry: repeating the sweep deletes nothing further. ``now`` is the
        injected sweep instant (the worker's clock); the cutoff is
        ``now - max_age_seconds`` and the instant form is engine-native
        (canonical text on engines that store canonical-text instants,
        datetime binds on engines with native timestamp columns).
        """
        ...
