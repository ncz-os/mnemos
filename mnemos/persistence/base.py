"""EPIMONE — the backend-neutral persistence layer for MNEMOS.

EPIMONE (Greek Επιμονή, "persistence / perseverance / tenacity") is the
storage abstraction layer: a single ``abc.ABC`` repository contract that
every subsystem and all of ``domain/`` + ``api/`` depend on, with swappable
backends behind it (SQLite by default; PostgreSQL, Oracle, IBM Db2, MySQL).
It is the trunk of the system, not a carve-out leaf — pull it and nothing
has a place to live. The import path stays ``mnemos.persistence.*``;
EPIMONE is the name of the layer, not a module rename.

D.1 backend abstraction is complete for the primary memory graph,
federation, and state key-value surfaces; API and domain orchestration
code should depend on this facade instead of driver-specific SQL.
"""

from __future__ import annotations

import re
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, replace
from contextlib import asynccontextmanager
from dataclasses import field
from mnemos.core.config import runtime_env_bool_from, runtime_env_snapshot
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncContextManager,
    Literal,
    NoReturn,
    Protocol,
    TypeAlias,
    Union,
    runtime_checkable,
)

from fastapi import HTTPException  # used by DeletionFenceUnavailable and BackendCapabilityMissing

from mnemos.core.auth_context import UserContext
from mnemos.persistence.morpheus_queue import MorpheusQueueUnavailable, OutstandingRun
from mnemos.persistence.types import Row
from mnemos.persistence.visibility import VisibilityFilter


if TYPE_CHECKING:
    from mnemos.core.embedding_identity import VectorIdentity
    from mnemos.persistence.schedule_store import ScheduleAuditRow, ScheduleClaim, ScheduleHistoryRow


class DuplicateMemoryError(ValueError):
    """Raised when an explicit memory id already exists."""


class MemoryReferencedError(ValueError):
    """Raised when live memories are consolidated into the one to be deleted."""

    def __init__(self, memory_id: str, referrers: list[str]) -> None:
        super().__init__(f"{len(referrers)} memories are consolidated into {memory_id}")
        self.memory_id = memory_id
        self.referrers = referrers


class SessionNotFound(LookupError):
    """A scoped session operation matched no live session row.

    Raised by ``SessionsRepository`` implementations when a write that is
    fenced on a live session row finds no match. The miss may be *global*
    (no session with that id exists, or it was deleted) or *scoped* (the
    session exists but belongs to a different ``user_id``/``namespace``).
    Both are surfaced explicitly — instead of silently affecting zero rows —
    so a concurrent delete or an out-of-scope caller is never reported as a
    successful turn. The fence is evaluated atomically with the write itself
    (a fenced ``INSERT ... SELECT`` / ``UPDATE``), not as a separate
    check-then-write, so a delete racing the write cannot leave orphaned
    rows. Callers map this to HTTP 404.
    """


class ModelRegistryUnavailable(Exception):
    """The model_registry query failed on a backend that reports errors.

    Postgres raises this out of ``ConsultationAuditRepository.fetch_model_provider``
    on a query failure, preserving the OpenAI-compat gateway's historical
    503 mapping. The other five backends swallow query errors and return
    ``None`` with a logged reason (the null-with-reason contract).

    ``mnemos.db.openai_compat_repo`` re-exports this class so the gateway's
    public import path (``openai_compat_repo.ModelRegistryUnavailable``) is
    unchanged; the canonical definition lives here so the persistence layer
    does not import from the db layer.
    """


class DeletionLogTimesUnavailable(RuntimeError):
    """The deletion log timestamp columns could not be verified."""


class DeletionFenceUnavailable(HTTPException):
    """The deletion scope cannot be validated; callers may retry.

    503 with ``Retry-After`` — an unavailable probe is never a silently
    accepted write. Raised by the storage adapter when the scope lock or the
    probe cannot be obtained, and by the domain helper when the probe fails
    or the facade's repository is not wired on a caller transaction.

    The canonical definition lives here, in the layer that owns the storage
    capability, so the persistence adapter does not import ``mnemos.domain``
    (which would break the layered import contract). ``mnemos.domain.
    deletion_fence`` re-exports this same class, so every caller keeps the
    historical import path and ``except DeletionFenceUnavailable`` matches
    either spelling.
    """

    def __init__(self):
        super().__init__(status_code=503, detail="Deletion scope validation unavailable", headers={"Retry-After": "1"})


PINAKES_STALE_HASH_REASON = "stale_hash"
"""Stable reason code carried by :class:`StaleContentHash`.

Mirrors ``mnemos.domain.pinakes.review.REVIEW_STALE_HASH``; this module holds
the canonical copy because the persistence layer does not import the domain.
"""


class _PinakesUnset:
    """Marker meaning "no compare-and-set fence was supplied".

    ``record_source_metadata`` needs to tell three apart: a fence of ``None``
    (the stored document must be NULL), a fence of a mapping (the stored
    document must equal it), and no fence at all. ``None`` alone cannot express
    the third, so this singleton does. It is a module-level object, not a
    literal, so identity comparison is a normal ``is``/``is not``.
    """

    __slots__ = ()

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "PINAKES_UNSET"


PINAKES_UNSET = _PinakesUnset()


class AmbiguousVersionNumber(HTTPException):
    """Multiple eligible rows match a number where one snapshot is required."""

    def __init__(self, memory_id: str, branch: str, version_num: Any) -> None:
        super().__init__(
            status_code=409,
            detail=(
                f"memory {memory_id} branch '{branch}' holds version {version_num} more than once; "
                "renumber the duplicate rows (see docs/version_number_reconciliation.md)"
            ),
        )


def require_one_per_number(rows: list, memory_id: str, branch: str) -> list:
    """``rows`` when each version number in them names one snapshot."""
    seen: set = set()
    for row in rows:
        number = row.get("version_num")
        if number in seen:
            raise AmbiguousVersionNumber(memory_id, branch, number)
        seen.add(number)
    return rows


class StaleContentHash(ValueError):
    """A PINAKES content write carried a hash the stored row no longer has.

    Raised by :meth:`PinakesReviewRepository.record_content_write` when the
    letter was edited (by hand or by another compiler) after the write was
    prepared. Nothing is written; the caller re-reads and recompiles. This is
    the hand-edit protection: a manual edit changes the stored hash, so the
    next stale compiler pass is refused instead of overwriting the edit.

    ``reason`` is the stable code a caller can match on; the domain layer
    re-exports this class so the two import paths name the same type.
    """

    def __init__(self, reason: str = PINAKES_STALE_HASH_REASON) -> None:
        self.reason = reason
        super().__init__(reason)


class ModelRegistryNotSupported(NotImplementedError):
    """A backend cannot serve ``ModelRegistryRepository`` at all.

    Raised from the repository *class* of every backend that does not yet
    implement the model-registry contract (phase 2 covers Oracle, DB2, MySQL,
    MariaDB and the remaining Postgres operations). This is deliberately a
    ``NotImplementedError`` subclass so the historical ``except
    NotImplementedError`` call sites keep working, but it is a *named*,
    documented error carrying the backend id and the phase that will fix it:

        unsupported backend: oracle — phase 2

    The check is explicit — every non-conforming repository class lists
    :data:`MODEL_REGISTRY_MISSING` (the operations it cannot serve) and the
    contract suite reports it by name instead of silently passing.
    """

    def __init__(self, backend_name: str, operation: str | None = None, phase: str = "phase 2"):
        self.backend_name = backend_name
        self.operation = operation
        self.phase = phase
        detail = f"unsupported backend: {backend_name} — {phase}"
        if operation is not None:
            detail = f"{detail} (operation: {operation})"
        super().__init__(detail)


# ── Agent identity (V8-O08) — contract constants and typed errors ────────────
#
# The repository contract, its dataclasses, and the typed errors below are the
# persistence half of job J2a (docs/design/AGENT_IDENTITY.md § 3.1, § 3.3,
# § 3.4, § 3.7, § 3.10). The validators they reuse live in
# ``mnemos.agent_identity.crypto`` (job J1) and are imported lazily inside the
# dataclass ``__post_init__`` hooks: a module-level import would cycle through
# ``mnemos.audit`` (whose package ``__init__`` imports ``route_helper``, which
# imports this module), exactly the cycle the deferred imports in
# ``admin_lifecycle.py`` / ``worker_lifecycle.py`` avoid.

#: Upper bound on the number of rows one bounded list page may return.
AGENT_IDENTITY_LIST_MAX_LIMIT = 500

#: Upper bound on the ``limit`` argument of the nonce prune sweep.
AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT = 10_000

#: The closed scope vocabulary an enrolled agent may be narrowed to (§ 3.1).
#: The server intersects the requested scopes with the principal's rights, so
#: an agent can be narrower than its principal, never wider.
AGENT_IDENTITY_SCOPES: tuple[str, ...] = ("read", "write", "delete", "admin")

#: Upper bound on the number of scopes one identity may carry. The vocabulary
#: above is already closed and small, so this bound only pins the argument
#: shape: a caller may not pass a sequence longer than the vocabulary, which
#: makes an accidental wide ``scopes`` value a typed refusal instead of a
#: stored row that can never satisfy the vocabulary check.
AGENT_IDENTITY_MAX_SCOPES = 64

#: Upper bound on a stored label, in UTF-8 BYTES. The engines carry the label
#: in a fixed-width character column (``VARCHAR2(128)`` on Oracle,
#: ``VARCHAR(128)`` on MySQL/MariaDB), so the bound is a byte bound: a
#: multi-byte label that fits in characters can still overflow the column.
AGENT_IDENTITY_LABEL_MAX_BYTES = 128

#: Upper bound on a stored principal string (``user_id`` / ``owner_id`` /
#: ``enrolled_by`` / ``rotated_by``), in UTF-8 BYTES, for the same
#: fixed-width-column reason as the label.
AGENT_IDENTITY_PRINCIPAL_MAX_BYTES = 128

#: Upper bound on a stored possession proof, in bytes. The route verifies the
#: proof and never stores it (§ 3.1); the bound exists so a caller cannot hand
#: the repository an unbounded buffer to length-check.
AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES = 4096

#: Upper bound on ``key_version``: the largest signed 32-bit integer, which is
#: the widest integer column the six engines agree on. A version above it
#: cannot be stored on every engine, so it is a typed refusal, not a
#: dialect-specific truncation.
AGENT_IDENTITY_KEY_VERSION_MAX = 2**31 - 1

#: Upper bound on the number of superseded key generations one identity
#: retains. Rotation is bounded: past this many rotations the 65th is refused
#: with a typed error rather than silently dropping the head of the chain, so
#: the chain back to the first enrollment is never lost quietly.
AGENT_IDENTITY_MAX_KEY_HISTORY = 64

#: Upper bound the reference implementation accepts for ``max_identities``.
AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING = 1_000_000

#: Upper bound the reference implementation accepts for ``max_nonces``.
AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING = 10_000_000

#: The ``agent_id`` shape, per § 3.1. No ``:`` and no whitespace, so the
#: ``Authorization: Agent <agent_id>:<signature>`` header parses
#: unambiguously. Matched with ``fullmatch`` so a trailing newline — which
#: ``$`` would happily allow — cannot slip through. Mirrors
#  ``mnemos.agent_identity.crypto.AGENT_ID_RE``; the crypto module stays the
#: authority and this copy only keeps the dataclass free of a lazy import.
AGENT_IDENTITY_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]{2,63}")

#: Upper bound on the ``agent_id`` length, in UTF-8 BYTES. The shape regex
#: caps the character count at 64, but the engines carry the id in a
#: fixed-width byte column, so the byte bound is the storage-safe one.
AGENT_IDENTITY_AGENT_ID_MAX_BYTES = 64

#: The one canonical timestamp form the contract accepts (design § 3.3
#: clarification 7). UTC only, ``Z`` suffix, fixed six-digit microsecond
#: precision, ASCII digits only:
#: ``YYYY-MM-DDTHH:MM:SS.ffffffZ``. One form means string order equals
#: instant order on every engine, so a lexicographic comparison of two
#: stored instants is a correct instant comparison — which is what the
#: expiry gate, the prune sweep and the keyset page cursor all rely on.
#: A non-canonical spelling (an offset zone, a space separator, a naive
#: instant, fewer or more fractional digits, Unicode digits, an
#: out-of-range field) is REFUSED, never normalized: normalizing would let
#: two callers store two spellings of one instant and compare them as text.
_AGENT_IDENTITY_TIMESTAMP_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")


class AgentIdentityError(ValueError):
    """Base of the typed agent-identity repository errors.

    Every agent-identity repository failure is one of the subclasses below.
    Driver exceptions never escape a repository: implementations translate
    duplicate-key races, missing rows, and constraint violations into these
    types so the auth path can map them to the generic 401 (§ 3.10) without
    knowing which engine ran the statement.
    """


class AgentIdentityDuplicate(AgentIdentityError):
    """An ``agent_id`` is already enrolled.

    Raised by a first creation whose ``agent_id`` already exists. Per § 3.1 a
    duplicate id is a conflict (the admin route answers 409), and a revoked
    id is never reused: re-enrolling needs a new id. The message names the
    field only — never the enrolled row's key material or principal — so it
    is safe for operator logs but never for a client response.
    """


class AgentIdentityRevoked(AgentIdentityError):
    """The identity exists but has been revoked.

    Raised when a mutating call (rotation) targets a revoked identity. The
    auth path never surfaces this to a client — a revoked identity is a 401
    with the same generic body as every other failure (§ 3.10) — but the
    repository distinguishes it so an operator-facing call can explain the
    refusal.
    """


class AgentIdentityExpired(AgentIdentityError):
    """The identity exists but its ``expires_at`` has passed.

    Raised by a mutating call against an expired identity. Like revocation,
    the auth path folds this into the generic 401; the type exists so the
    distinction survives the repository boundary for diagnosis.
    """


class AgentIdentityNotFound(AgentIdentityError):
    """No identity matches the given ``agent_id``.

    Raised by calls that require the identity to exist (rotation) or by a
    read that must distinguish "absent" from "present". The auth path turns
    an absent identity into the same generic 401 as every other failure
    (§ 3.10), so the type is for repository-level clarity, not for the
    client response.
    """


class AgentIdentityInvalid(AgentIdentityError):
    """A field of the enrollment or nonce record is malformed.

    Raised when a value fails its structural validation (bad ``agent_id``
    shape, wrong public-key length, out-of-vocabulary scope, negative page
    bound). The message names the field and the rule, never the rejected
    value, so it is safe for operator logs.
    """


class AgentIdentityConflict(AgentIdentityError):
    """A compare-and-set fence did not match the stored state.

    Raised by :meth:`AgentIdentityRepository.rotate` when the caller's
    ``expected_key_version`` is not the version currently stored: the caller
    read an older generation than the one the rotation would build on, so
    applying it would silently drop the rotation that landed in between. The
    message names the field and the rule only, never the stored key material.
    """


class AgentIdentityCapExceeded(AgentIdentityError):
    """A per-principal or per-agent bound would be exceeded.

    Raised when an enrollment would take a principal past
    ``max_active``, or when a nonce write would take one agent past
    ``max_nonces_per_agent``. Both bounds are enforced inside the same
    critical section as the write they guard (§ 3.1), so 200 racing
    enrollments produce exactly ``max_active`` winners and one agent's nonce
    flood can never exhaust another agent's budget.
    """


def _agent_identity_crypto() -> Any:
    """Return ``mnemos.agent_identity.crypto`` without an import cycle.

    The crypto module is the authority for the ``agent_id`` shape and the
    canonical nonce form (§ 3.2). A module-level import would cycle:
    ``mnemos.audit.route_helper`` imports this module, and the crypto module
    imports ``mnemos.audit.crypto``. The lazy import keeps the single
    authority while leaving the import graph acyclic, exactly the pattern the
    dataclass ``__post_init__`` hooks already use.
    """
    from mnemos.agent_identity import crypto

    return crypto


def _require_exact_type(value: Any, expected: type, field_name: str) -> None:
    """Refuse anything that is not EXACTLY ``expected`` (subclasses included).

    A ``str`` subclass with a mutating ``__hash__`` defeats a duplicate check
    that keys on the value; one whose ``__eq__`` is always true makes every
    identity in a store compare equal; a ``bytes`` subclass with a changing
    ``__bytes__`` can store different bytes than the caller handed over. An
    ``int`` subclass can carry a coercion hook. Only the exact base type is
    accepted, so the validator sees the value the caller actually wrote.
    ``bool`` is refused explicitly even where ``int`` is expected: it is a
    different type, and ``True`` as a page bound is a caller defect.
    """
    if type(value) is not expected:
        raise AgentIdentityInvalid(f"{field_name} must be exactly {expected.__name__}")


def _require_utf8_bytes(value: str, field_name: str) -> None:
    """Refuse a string that cannot be stored as UTF-8.

    A lone surrogate has no UTF-8 encoding, so an engine that stores the
    value as bytes or as a NUL-terminated string either truncates it or
    raises a driver error that escapes as an untyped exception. Both are
    refusals here, at the boundary.
    """
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise AgentIdentityInvalid(f"{field_name} must be UTF-8 encodable") from exc


def _require_no_nul(value: str, field_name: str) -> None:
    """Refuse an embedded NUL.

    A NUL byte terminates a C string, so several engines would truncate the
    stored value at the NUL and compare the truncated prefix — which makes
    two different inputs the same row. Refused at the boundary instead.
    """
    if "\x00" in value:
        raise AgentIdentityInvalid(f"{field_name} must not contain a NUL")


def _bounded_utf8(value: str, field_name: str, max_bytes: int) -> str:
    """Validate a bounded stored string: exact ``str``, UTF-8, no NUL, byte cap.

    The bound is measured in UTF-8 BYTES, not characters: the engines carry
    these columns in fixed-width byte columns, and a multi-byte label that
    fits the character count can still overflow the column. A subclass is
    normalized to the exact base type by the caller's exact-type check.
    """
    _require_utf8_bytes(value, field_name)
    _require_no_nul(value, field_name)
    size = len(value.encode("utf-8"))
    if size > max_bytes:
        raise AgentIdentityInvalid(f"{field_name} must not exceed {max_bytes} bytes")
    return str(value)


def _agent_identity_timestamp(value: Any, field_name: str, *, required: bool = True) -> str | None:
    """Validate one canonical UTC timestamp and return it unchanged.

    The accepted form is pinned by :data:`_AGENT_IDENTITY_TIMESTAMP_RE`:
    ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` — UTC only, ``Z`` suffix, exactly six
    fractional digits, ASCII digits only (design § 3.3 clarification 7).
    One form is the whole point: with a single canonical spelling, string
    order equals instant order on every engine, so the expiry gate, the
    prune sweep and the keyset page cursor can all compare stored instants
    as text and get the right answer.

    Every non-canonical spelling is REFUSED, never normalized: an offset
    zone, a space separator, a naive (zone-less) instant, a different
    fractional precision, Unicode digits, or an out-of-range field (month 13,
    hour 24) is a typed invalid. Normalizing would let two callers store two
    spellings of the same instant, which the text comparison above then
    orders wrongly.

    ``required=True`` (the default) refuses ``None``: a required instant has
    no safe default, and accepting ``None`` would store a record whose
    expiry or revocation gate can never be evaluated. Pass ``required=False``
    only for genuinely optional fields (``expires_at``).
    """
    if value is None:
        if required:
            raise AgentIdentityInvalid(f"{field_name} is required")
        return None
    # Exact type first: a ``datetime`` is not the pinned text form, and an
    # exact-type check placed after the datetime branch would let a ``datetime``
    # SUBCLASS through to the coercion branch below. Refusing the exact type
    # refuses every datetime (naive has no zone, aware is a different shape)
    # and every subclass in one step, with the typed error.
    _require_exact_type(value, str, field_name)
    if not _AGENT_IDENTITY_TIMESTAMP_RE.fullmatch(value):
        raise AgentIdentityInvalid(f"{field_name} must be 'YYYY-MM-DDTHH:MM:SS.ffffffZ' (UTC, Z suffix)")
    # The regex pins the shape; these pin the VALUES the shape admits. A
    # month of 13 matches the pattern but is not an instant, and accepting it
    # would store a row whose expiry gate compares a non-instant as text.
    year = int(value[0:4])
    month = int(value[5:7])
    day = int(value[8:10])
    hour = int(value[11:13])
    minute = int(value[14:16])
    second = int(value[17:19])
    if not 1 <= month <= 12:
        raise AgentIdentityInvalid(f"{field_name} has a month outside 1-12")
    if hour > 23 or minute > 59 or second > 59:
        raise AgentIdentityInvalid(f"{field_name} has an out-of-range time field")
    if year < 1:
        raise AgentIdentityInvalid(f"{field_name} has a year outside the supported range")
    # The day must be a real calendar day for that month and year: 2026-02-31
    # matches the shape but is not an instant, and a stored non-instant would
    # compare wrongly against every other stored instant. ``datetime`` does
    # the calendar arithmetic (month lengths, leap years) without parsing the
    # string into a zone-aware value, so the stored text stays untouched.
    try:
        datetime(year, month, day)
    except ValueError as exc:
        raise AgentIdentityInvalid(f"{field_name} is not a real calendar date") from exc
    return value


def _agent_identity_public_key(value: Any) -> bytes:
    """Validate a raw Ed25519 public key and return immutable ``bytes``.

    The key must be exactly ``bytes`` (not a subclass) and exactly 32 bytes
    (§ 3.1: the server stores public keys only). A ``bytes`` subclass with a
    changing ``__bytes__`` could store different bytes than the caller handed
    over, so the exact type is required and the copy is taken from the value
    itself, never from a coercion hook.

    The on-curve and small-order checks live in
    ``mnemos.agent_identity.crypto.load_public_key`` and are applied by the
    enrollment route before the key reaches the repository; this layer
    enforces the shape and immutability so a stored key is never mutable
    state.
    """
    _require_exact_type(value, bytes, "public_key")
    if len(value) != 32:
        raise AgentIdentityInvalid("public_key must be exactly 32 bytes")
    return bytes(value)


def _agent_identity_scopes(value: Any, field_name: str = "scopes") -> tuple[str, ...] | None:
    """Validate an optional scope sequence against the closed vocabulary.

    Returns a frozen tuple in the CALLER'S order, or ``None`` when the
    argument is ``None``. ``None`` and ``()`` are DIFFERENT answers and stay
    different: ``None`` means "unset — the identity keeps the default rights"
    and ``()`` means "explicitly narrowed to no rights". Collapsing them
    would let an empty scope list read as all rights (§ 3.1).

    Only ``list`` and ``tuple`` are accepted, exactly: the contract types
    ``scopes`` as ``Sequence[str]``, and an ordered sequence is the one input
    whose stored order is deterministic. An unordered or one-shot iterable —
    a ``set``, ``frozenset``, ``dict``, a dict view, an iterator, a
    generator — is REFUSED with :class:`AgentIdentityInvalid`, because its
    iteration order is not the caller's stated order (a set's order depends
    on the hash seed and changes between processes), so storing it would make
    the stored scope order non-deterministic across engines and runs. ``str``
    and ``bytes`` are refused too: they are sequences of characters, not
    sequences of scope names.

    Duplicate entries are COLLAPSED, keeping the first occurrence: a scope
    set is a set of rights, and listing ``("read", "read")`` means the same
    rights as ``("read",)``. The collapsed order is the caller's order with
    the repeats removed, so the stored tuple is deterministic.

    Every scope must be one of :data:`AGENT_IDENTITY_SCOPES`; an
    out-of-vocabulary scope is a caller defect and raises
    :class:`AgentIdentityInvalid`.
    """
    if value is None:
        return None
    # Only an ordered sequence of scope names is accepted: list or tuple,
    # exactly. A set/frozenset/dict/dict-view has no caller-stated order, and
    # an iterator/generator is one-shot (it cannot be re-read and its order is
    # not guaranteed to be the caller's); storing either would make the stored
    # scope order non-deterministic. ``str``/``bytes`` are sequences of
    # characters, not of scope names.
    if type(value) not in (list, tuple):
        raise AgentIdentityInvalid(f"{field_name} must be a list or tuple of scope names")
    items = value
    if len(items) > AGENT_IDENTITY_MAX_SCOPES:
        raise AgentIdentityInvalid(f"{field_name} must not exceed {AGENT_IDENTITY_MAX_SCOPES} entries")
    result: list[str] = []
    for item in items:
        _require_exact_type(item, str, f"{field_name} entry")
        _require_utf8_bytes(item, f"{field_name} entry")
        if item not in AGENT_IDENTITY_SCOPES:
            raise AgentIdentityInvalid("a scope outside the closed vocabulary was requested")
        if item not in result:
            result.append(item)
    return tuple(result)


def _agent_identity_label(value: Any, field_name: str = "label") -> str | None:
    """Validate an optional label: ``None``, or a bounded non-empty string.

    The empty string is REFUSED, not stored: Oracle stores ``''`` as ``NULL``,
    so an empty label and an absent label would become the same stored row on
    one engine and different rows on another. A label that is present must be
    present and mean something.
    """
    if value is None:
        return None
    _require_exact_type(value, str, field_name)
    if not value:
        raise AgentIdentityInvalid(f"{field_name} must not be empty")
    return _bounded_utf8(value, field_name, AGENT_IDENTITY_LABEL_MAX_BYTES)


def _agent_identity_principal(value: Any, field_name: str) -> str:
    """Validate a required principal string (owner / enroller / creator).

    The empty string is refused for the same reason as the label: Oracle
    stores ``''`` as ``NULL``, so an empty principal would be an absent
    principal on one engine and a present one on another.
    """
    _require_exact_type(value, str, field_name)
    if not value:
        raise AgentIdentityInvalid(f"{field_name} must not be empty")
    return _bounded_utf8(value, field_name, AGENT_IDENTITY_PRINCIPAL_MAX_BYTES)


def _agent_identity_agent_id(value: Any) -> str:
    """Validate an ``agent_id`` against the § 3.1 shape.

    Delegates the shape to ``mnemos.agent_identity.crypto.validate_agent_id``
    — the single authority — so this layer can never drift from the signing
    side. The exact-type check runs first: a ``str`` subclass whose ``__eq__``
    is always true would let every principal compare equal inside a store.
    """
    _require_exact_type(value, str, "agent_id")
    crypto = _agent_identity_crypto()
    try:
        return crypto.validate_agent_id(str(value))
    except crypto.AgentIdentityCryptoError as exc:
        raise AgentIdentityInvalid("agent_id is not a valid agent identifier") from exc


def _agent_identity_nonce(value: Any) -> str:
    """Validate a nonce against the canonical wire form (§ 3.2).

    Delegates to ``mnemos.agent_identity.crypto.validate_nonce`` — the single
    authority — so the stored value is exactly the value the signing side
    produced. Accepting a looser shape here would be a replay-alias hole: two
    text spellings that decode to the same nonce would be two rows, and the
    second would read as a first use.
    """
    _require_exact_type(value, str, "nonce")
    crypto = _agent_identity_crypto()
    try:
        return crypto.validate_nonce(str(value))
    except crypto.AgentIdentityCryptoError as exc:
        raise AgentIdentityInvalid("nonce must be the canonical 22-character base64url form") from exc


def _agent_identity_positive_int(value: Any, field_name: str, *, maximum: int | None = None) -> int:
    """Validate a bounded integer argument and return it.

    ``bool`` is refused (it is not an integer, however Python compares it) and
    so is any subclass, so a coercion hook never reaches the arithmetic.
    ``maximum`` is the inclusive ceiling; ``None`` means unbounded above, and
    callers pass a ceiling wherever the value is stored in a fixed-width
    column.

    Zero is admitted: the paging and sweep bounds document ``0`` as a valid
    no-op request (an empty page, a no-op sweep), and a negative bound is a
    caller defect refused by the caller's own check where one is required.
    """
    _require_exact_type(value, int, field_name)
    if maximum is not None and value > maximum:
        raise AgentIdentityInvalid(f"{field_name} must not exceed {maximum}")
    return value


def _agent_identity_bounded_int(value: Any, field_name: str, *, maximum: int) -> int:
    """Validate an integer that must be non-negative and at most ``maximum``.

    Used for the paging and sweep bounds, where zero is a valid no-op and a
    negative bound is a caller defect: the contract refuses it rather than
    clamping, because a silent zero-removal reading would hide a sweep request
    that asked for something impossible.
    """
    _require_exact_type(value, int, field_name)
    if value < 0:
        raise AgentIdentityInvalid(f"{field_name} must not be negative")
    if value > maximum:
        raise AgentIdentityInvalid(f"{field_name} must not exceed {maximum}")
    return value


def _agent_identity_key_id(value: Any) -> tuple[str, int]:
    """Parse a ``"<agent_id>:v<key_version>"`` key id into its parts.

    Splits on the LAST colon. The version digits are length-capped before
    ``int()`` is called: Python refuses ``int()`` on a decimal string over
    4300 digits, which would surface as a bare ``ValueError`` instead of the
    typed error, and ``str.isdigit`` accepts superscript and other
    non-ASCII digits, which would store a version the engines cannot hold.

    The version digits must be the CANONICAL spelling: a ``v`` followed by
    one or more ASCII digits with no leading zero. ``'agent-a:v01'`` and
    ``'agent-a:v0000000001'`` would otherwise resolve to the same stored
    record as ``'agent-a:v1'`` — two spellings of one key id — and the
    contract allows exactly one spelling per key id, so every non-canonical
    version is refused with the typed invalid.
    """
    _require_exact_type(value, str, "key_id")
    _require_utf8_bytes(value, "key_id")
    _require_no_nul(value, "key_id")
    if ":" not in value:
        raise AgentIdentityInvalid("key_id must be '<agent_id>:v<key_version>'")
    agent_id, _, version_text = value.rpartition(":")
    if not version_text.startswith("v") or len(version_text) < 2:
        raise AgentIdentityInvalid("key_id version must be 'v' followed by ASCII digits")
    digits = version_text[1:]
    # ASCII-only digit check: ``str.isdigit`` also accepts superscripts and
    # other Unicode decimal digits, which are not the digits this contract
    # stores. Length is capped before the conversion so a 5000-digit string
    # never reaches ``int()`` (Python refuses conversions over 4300 digits
    # with a bare ValueError), and the shared bounded-int validator then
    # enforces the 2**31-1 ceiling centrally, exactly where every other
    # key-version check enforces it.
    if not all("0" <= ch <= "9" for ch in digits):
        raise AgentIdentityInvalid("key_id version must be 'v' followed by ASCII digits")
    if len(digits) > 10:
        raise AgentIdentityInvalid(f"key_id version must not exceed {AGENT_IDENTITY_KEY_VERSION_MAX}")
    # Canonical spelling only: no leading zero. ``v0`` is still refused (the
    # version must be at least 1), and ``v01`` / ``v0001`` are refused here
    # so one key id has exactly one spelling on every engine.
    if digits[0] == "0":
        raise AgentIdentityInvalid("key_id version must not carry leading zeros")
    version = _agent_identity_positive_int(int(digits), "key_id version", maximum=AGENT_IDENTITY_KEY_VERSION_MAX)
    if version < 1:
        raise AgentIdentityInvalid("key_id version must be at least 1")
    return _agent_identity_agent_id(agent_id), version


# Operations every ``ModelRegistryRepository`` implementation must provide.
# Kept as a module constant so non-conforming backends and the contract suite
# name the same list (the suite skips on exactly these names).
#
# This tuple is the operation *set* of the contract, so it must match the
# abstract methods of ``ModelRegistryRepository`` exactly — the contract suite
# asserts that equality (``test_operation_set_matches_the_abc``), which is what
# keeps the constant from drifting away from the ABC again. ``export_snapshot``
# is the export operation by name; ``snapshot_digest`` is the digest-only
# convenience built on top of it.
MODEL_REGISTRY_OPERATIONS: tuple[str, ...] = (
    "upsert_model",
    "list_models",
    "get_model",
    "set_alias",
    "resolve_alias",
    "upsert_price",
    "record_field_obs",
    "merge_fields",
    "upsert_benchmark",
    "curated_routing_get",
    "curated_routing_replace",
    "sync_log_append",
    "export_snapshot",
    "snapshot_digest",
    "health_read",
    "health_write",
)

# Backend ids that do not implement ``ModelRegistryRepository``. The contract
# suite skips on this set with ``unsupported backend: <name> — phase 2``. The
# tuple is empty: SQLite, Postgres, MySQL, MariaDB, Oracle and Db2 are all
# fully conformant (Db2 in ``mnemos.persistence.db2_model_registry``). The
# constant stays so the suite's skip path remains exercised by a named
# unsupported repository.
MODEL_REGISTRY_PHASE2_BACKENDS: tuple[str, ...] = ()

PRICING_MODELS: tuple[str, ...] = ("payg", "subscription", "free_tier", "local", "unknown")
PRICE_BANDS: tuple[str, ...] = ("standard", "peak", "off_peak")


@dataclass(frozen=True)
class ModelRecord:
    """One ``model_registry`` row, backend-neutral.

    ``context_window`` and every price field use ``None`` for "unknown".
    ``None`` is the ONLY unknown marker — a price of ``0.0`` means the model is
    demonstrably free (``local`` / ``free_tier``), never "we did not look".
    """

    provider: str
    model_id: str
    display_name: str | None = None
    family: str | None = None
    context_window: int | None = None
    max_output_tokens: int | None = None
    capabilities: tuple[str, ...] = ()
    price_in: float | None = None
    price_out: float | None = None
    price_cached: float | None = None
    pricing_model: str = "unknown"
    band: str = "standard"
    available: bool = True
    deprecated: bool = False
    alias_of: str | None = None
    price_updated_at: str | None = None


@dataclass(frozen=True)
class ModelFilter:
    """Filter for :meth:`ModelRegistryRepository.list_models`.

    Every field is optional; ``None`` means "no constraint". Filters combine
    with AND. Ordering is deterministic: ``provider ASC, model_id ASC``.
    """

    provider: str | None = None
    family: str | None = None
    capability: str | None = None
    available: bool | None = None
    deprecated: bool | None = None
    priced: bool | None = None


@dataclass(frozen=True)
class PriceBand:
    """One (model, pricing_model, band) price row.

    ``price_in`` / ``price_out`` / ``price_cached`` are USD per million tokens
    and may be ``None`` (unpriced — never coerced to ``0``).
    """

    provider: str
    model_id: str
    pricing_model: str
    band: str
    price_in: float | None = None
    price_out: float | None = None
    price_cached: float | None = None
    observed_at: str | None = None


@dataclass(frozen=True)
class FieldObservation:
    """One per-field observation with its own provenance.

    ``field`` names the registry attribute (``context_window``,
    ``price_in``, ``arena_score``, ...). ``source`` names the upstream that
    supplied it and ``fetched_at`` is that source's observation timestamp —
    both are per FIELD, not per row, so a catalog sweep can refresh
    ``context_window`` without stamping the price observation as fresh.
    ``value`` is stored as text (``None`` for a known-unknown).
    """

    provider: str
    model_id: str
    field: str
    value: str | None
    source: str
    fetched_at: str


@dataclass(frozen=True)
class CuratedRouting:
    """Versioned curated routing snapshot.

    The curated layer is operator-owned. :meth:`curated_routing_replace` bumps
    ``version`` and writes a new row; the catalog *refresh* path calls
    :meth:`curated_routing_get` only — it has no write access by contract.
    """

    version: int
    rules: tuple[dict[str, Any], ...]
    created_at: str
    note: str | None = None


@dataclass(frozen=True)
class SyncLogEntry:
    """One provider-sync audit row."""

    provider: str
    models_found: int
    models_added: int
    models_updated: int
    models_deprecated: int
    error: str | None
    duration_ms: int
    synced_at: str


@dataclass(frozen=True)
class ModelRegistryHealth:
    """Liveness/coverage counters for the registry."""

    backend: str
    model_count: int
    priced_count: int
    unpriced_count: int
    curated_version: int
    last_sync_at: str | None


def memory_insert_succeeded(result: str) -> bool:
    """Normalize the insert status shared by all six repositories."""
    return result != "INSERT 0 0"


def is_duplicate_memory_error(exc: BaseException) -> bool:
    """Best-effort "this row already exists" detection across backends.

    Necessary because ``insert_memory`` does NOT signal a conflict uniformly:
    five backends (postgres, mysql, mariadb, oracle, db2) return the string
    ``"INSERT 0 0"``, while SQLite RAISES :class:`DuplicateMemoryError`. That
    divergence is deliberate on the SQLite side — ``POST /v1/memories`` maps
    the exception to a 409 and ``tests/test_sqlite_insert_dup.py`` pins it — so
    callers that need idempotent inserts must handle BOTH shapes:

        try:
            result = await backend.memories.insert_memory(tx, ...)
            conflicted = result == "INSERT 0 0"
        except Exception as exc:
            if not is_duplicate_memory_error(exc):
                raise
            conflicted = True

    Checking only the return string silently turns a SQLite re-import into a
    hard failure; checking only the exception silently turns a Postgres
    re-import into a phantom success.

    Kept deliberately NARROW: anything that is not clearly a
    uniqueness/duplicate signal propagates, so real failures still surface.
    """
    name = type(exc).__name__
    if name == "DuplicateMemoryError":
        return True
    if name in {"IntegrityError", "UniqueViolation", "DuplicateKeyError", "UniqueViolationError"}:
        msg = str(exc).lower()
        if "unique" in msg or "duplicate" in msg or "primary key" in msg:
            return True
    return False


@dataclass(frozen=True)
class MemoryStatsRow:
    """Backend-neutral aggregate snapshot for ``GET /stats``.

    One round-trip per backend. ``avg_quality_rating`` is ``None`` when
    no scored rows exist; the handler picks the published default.
    """

    total_memories: int
    native_memories: int
    federated_memories: int
    memories_by_peer: dict[str, int] = field(default_factory=dict)
    memories_by_category: dict[str, int] = field(default_factory=dict)
    memories_by_subcategory: dict[str, dict[str, int]] = field(default_factory=dict)
    avg_quality_rating: float | None = None


@dataclass(frozen=True)
class CompressionStatsRow:
    """Backend-neutral aggregate snapshot for the compression slice of
    ``GET /stats``."""

    total_compressions: int
    average_compression_ratio: float | None
    unreviewed_compressions: int


@dataclass(frozen=True)
class UsageLedgerRecord:
    """Input payload for a usage_ledger insert."""

    provider: str
    model: str
    task_kind: str
    tokens_in: int
    tokens_out: int
    tokens_reasoning: int
    latency_ms: int
    outcome: str
    caller_subsystem: str
    tier: str
    session_id: str | None = None
    request_count: int = 1
    plan_window_id: str | None = None
    path_kind: str = "api"
    est_cost_usd: Decimal | None = None


@dataclass(frozen=True)
class UsageLedgerResult:
    """Backend-neutral result returned after recording usage."""

    id: int
    est_cost_usd: Decimal


WebhookDeliveryStatus: TypeAlias = Literal["pending", "retrying", "succeeded", "abandoned"]

WEBHOOK_LIVE_STATUSES: frozenset[WebhookDeliveryStatus] = frozenset(("pending", "retrying"))
WEBHOOK_TERMINAL_STATUSES: frozenset[WebhookDeliveryStatus] = frozenset(("succeeded", "abandoned"))


@dataclass(frozen=True, slots=True)
class WebhookSubscriptionRecord:
    """Backend-neutral webhook subscription returned by repository reads."""

    id: str
    url: str
    events: tuple[str, ...]
    description: str | None
    owner_id: str
    namespace: str
    created: datetime
    revoked: bool
    revoked_at: datetime | None


@dataclass(frozen=True, slots=True)
class WebhookSubscriptionCursor:
    """Keyset position for a bounded webhook subscription listing.

    The listing is ordered newest-first by ``(created, id)``. A cursor
    carries the ``(created, id)`` pair of the last row of the previous
    page so the next page can resume strictly after that position
    instead of re-reading the prefix. ``id`` is the tiebreaker, so two
    rows sharing a ``created`` instant still produce a total order and
    a traversal that neither duplicates nor skips a row.

    ``created`` is the *stored* value in the backend's own domain (a
    ``datetime`` for the typed engines, the raw column text for the
    text-column engines). Implementations normalize it to the domain
    their column comparison uses.
    """

    created: datetime | str
    id: str


def webhook_subscription_sort_key(created: Any, subscription_id: str) -> tuple[float, str]:
    """The total order of the bounded webhook subscription listing.

    The listing is newest-first by ``created``, with ``id`` ascending
    within one instant. The key is expressed as ``(-instant, id)`` so
    an ascending sort of the key reproduces the listing order exactly.

    This is the ONE definition of the order. Every backend's SQL, every
    in-memory stand-in used by a test, and the cursor comparison all
    derive from it, so a page boundary is reached the same way
    everywhere: a row follows the cursor when it is strictly greater in
    this key.
    """
    return (-_webhook_instant(created), str(subscription_id))


def _webhook_instant(value: Any) -> float:
    """The numeric instant of a webhook ``created`` value, in UTC seconds.

    ``created`` reaches the persistence layer either as a ``datetime``
    (the typed engines) or as the raw column text (the text-column
    engines). Both denote the same instant, so both are normalized
    through UTC before they are ordered.
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (bytes, bytearray)):
        parsed = datetime.fromisoformat(value.decode("utf-8").strip().replace("Z", "+00:00"))
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ValueError(
            f"webhook listing cursor position must be a datetime or an ISO-8601 string, got {type(value).__name__}"
        )
    if parsed.tzinfo is None:
        # A naive value is UTC — the domain every engine stores — never a
        # local wall clock.
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).timestamp()


def webhook_subscription_follows_cursor(row: Any, after: WebhookSubscriptionCursor) -> bool:
    """True when ``row`` sits strictly after the cursor position.

    "Strictly after" is defined by :func:`webhook_subscription_sort_key`:
    the row's key must be strictly greater than the cursor's key. Rows
    that share the cursor's instant therefore need a greater ``id``.
    """
    row_key = webhook_subscription_sort_key(row.created, row.id)
    cursor_key = webhook_subscription_sort_key(after.created, after.id)
    return row_key > cursor_key


@dataclass(frozen=True, slots=True)
class WebhookDeliveryRecord:
    """One canonical row-per-attempt webhook delivery audit record."""

    id: str
    subscription_id: str
    event_type: str
    payload: str
    payload_hash: str
    attempt_num: int
    status: WebhookDeliveryStatus
    response_status: int | None
    response_body: str | None
    error: str | None
    scheduled_at: datetime
    delivered_at: datetime | None
    created: datetime
    status_updated_at: datetime
    superseded: bool
    lease_token: str | None
    lease_expires_at: datetime | None
    writer_revision: int


@dataclass(frozen=True, slots=True)
class WebhookDeliveryClaim:
    """A claimed attempt plus the subscription data required for one HTTP send."""

    delivery: WebhookDeliveryRecord
    lease_token: str
    lease_expires_at: datetime
    claim_db_now: datetime
    url: str
    secret: str
    subscription_revoked: bool
    owner_id: str
    namespace: str


@dataclass(frozen=True, slots=True)
class WebhookDeliveryOutcome:
    """Bounded HTTP result handed to atomic delivery finalization."""

    succeeded: bool
    response_status: int | None = None
    response_body: str | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class WebhookDeliveryIntent:
    """Per-delivery outbox row, returned from ``dispatch_event``.

    Carries the routing fields ``webhooks/dispatcher`` and
    ``webhooks/outbox`` used to publish post-commit NATS nudges — the
    delivery row itself is in the durable outbox table; this value
    object just lets the dispatcher avoid a second read in the same
    call to assemble the queued-delivery payload.

    NOTE: this is an in-process dataclass, not a persisted row. Adding
    fields here changes the ABC return contract on all five backends.
    """

    delivery_id: str
    subscription_id: str
    url: str
    namespace: str
    owner_id: str


@dataclass(frozen=True, slots=True)
class WebhookFinalizationResult:
    """Result of an ownership-fenced delivery finalization attempt."""

    applied: bool
    status: WebhookDeliveryStatus | None = None
    successor_delivery_id: str | None = None


@dataclass(frozen=True)
class AgentIdentityRecord:
    """One enrolled agent identity, backend-neutral (§ 3.3).

    The server stores public keys only: ``public_key`` is the raw 32-byte
    Ed25519 key the agent submitted with its proof of possession, and the
    private key never reaches this layer (§ 3.1). The record is frozen and
    carries its timestamps as arguments the caller supplied — the repository
    never reads the clock, so a record's ``created_at`` / ``revoked_at`` are
    exactly the instants the enroll/revoke calls were given.

    ``key_version`` starts at 1 and is bumped by every rotation (§ 3.7);
    ``rotated_from`` names the exact ``key_id`` this generation replaced, so
    the rotation chain is walkable back to the first enrollment. The chain
    invariants are enforced at construction: version 1 has no ``rotated_from``
    (it IS the first enrollment), and a version above 1 must name the same
    ``agent_id`` at version ``N-1`` — a chain that names a different agent, or
    skips a version, is a construction defect, not stored data.

    ``owner_id`` is the principal the agent acts for, ``enrolled_by`` the
    principal that performed the original enrollment, and ``rotated_by`` the
    principal that performed the rotation that produced THIS generation
    (``None`` on the first generation). ``enrolled_by`` therefore keeps the
    original enroller across every rotation, and the rotation author is a
    separate field: an audit can name both who authorized the identity and
    who last changed its key.

    ``proof_recorded`` states whether a verified possession proof
    accompanied the enrollment or rotation that produced this generation
    (§ 3.1): a boolean flag, not the signature bytes — the proof is verified
    at the route and never stored, so the record carries the fact, never the
    material.

    ``superseded_at`` is the instant this generation stopped being the current
    key, set by :meth:`AgentIdentityRepository.rotate`. It is ``None`` on the
    current generation and an instant on every retained predecessor. A
    verifier MUST refuse a request signed under a key whose record is
    ``revoked``, ``superseded``, or past ``expires_at``: resolving a key id is
    not authorization, it names the key generation a signature was made
    under (§ 3.7).
    """

    agent_id: str
    user_id: str
    public_key: bytes
    label: str | None
    scopes: tuple[str, ...] | None
    key_version: int
    created_at: str
    expires_at: str | None
    revoked_at: str | None
    rotated_from: str | None
    owner_id: str
    enrolled_by: str
    proof_recorded: bool = False
    rotated_by: str | None = None
    superseded_at: str | None = None

    def __post_init__(self) -> None:
        # Frozen dataclass: validation runs here so every construction path
        # (direct, ``dataclasses.replace``, a repository read) carries the
        # same invariants. The public key is copied to immutable bytes so a
        # caller's mutable buffer can never mutate a stored record.
        object.__setattr__(self, "agent_id", _agent_identity_agent_id(self.agent_id))
        object.__setattr__(self, "user_id", _agent_identity_principal(self.user_id, "user_id"))
        object.__setattr__(self, "public_key", _agent_identity_public_key(self.public_key))
        object.__setattr__(self, "label", _agent_identity_label(self.label))
        # ``None`` (unset — default rights) and ``()`` (explicitly no rights)
        # stay distinct all the way into the record; collapsing them here is
        # what would let an empty scope list read as all rights (§ 3.1).
        object.__setattr__(self, "scopes", _agent_identity_scopes(self.scopes))
        object.__setattr__(self, "owner_id", _agent_identity_principal(self.owner_id, "owner_id"))
        object.__setattr__(self, "enrolled_by", _agent_identity_principal(self.enrolled_by, "enrolled_by"))
        if self.rotated_by is not None:
            object.__setattr__(self, "rotated_by", _agent_identity_principal(self.rotated_by, "rotated_by"))
        object.__setattr__(self, "proof_recorded", self.proof_recorded is True)
        object.__setattr__(
            self,
            "key_version",
            _agent_identity_positive_int(self.key_version, "key_version", maximum=AGENT_IDENTITY_KEY_VERSION_MAX),
        )
        if self.key_version < 1:
            raise AgentIdentityInvalid("key_version must be at least 1")
        object.__setattr__(self, "created_at", _agent_identity_timestamp(self.created_at, "created_at"))
        object.__setattr__(self, "expires_at", _agent_identity_timestamp(self.expires_at, "expires_at", required=False))
        object.__setattr__(self, "revoked_at", _agent_identity_timestamp(self.revoked_at, "revoked_at", required=False))
        # No lifecycle instant may precede the enrollment instant: a revocation
        # or an expiry stamped before the identity existed would make the
        # record's own gate order its own creation wrongly.
        if self.expires_at is not None and self.expires_at < self.created_at:
            raise AgentIdentityInvalid("expires_at must not precede created_at")
        if self.revoked_at is not None and self.revoked_at < self.created_at:
            raise AgentIdentityInvalid("revoked_at must not precede created_at")
        if self.superseded_at is not None and self.superseded_at < self.created_at:
            raise AgentIdentityInvalid("superseded_at must not precede created_at")
        if self.rotated_from is None:
            # Version 1 IS the first enrollment: it has no predecessor, and a
            # higher version with no predecessor is a chain that lost its head.
            if self.key_version != 1:
                raise AgentIdentityInvalid("a key_version above 1 must name its rotated_from key id")
            object.__setattr__(self, "rotated_from", None)
        else:
            # ``rotated_from`` records the predecessor's ``key_id``
            # (``"<agent_id>:v<key_version>"``) so the rotation chain names
            # the exact key generation it replaced (§ 3.7). The head must be
            # this same agent id and the version must be exactly this
            # generation's version minus one.
            head_agent_id, head_version = _agent_identity_key_id(self.rotated_from)
            if head_agent_id != self.agent_id:
                raise AgentIdentityInvalid("rotated_from must name the same agent_id")
            if head_version != self.key_version - 1:
                raise AgentIdentityInvalid("rotated_from must name the immediately preceding key version")
            object.__setattr__(self, "rotated_from", f"{self.agent_id}:v{head_version}")

    @property
    def revoked(self) -> bool:
        """True once a revocation instant has been recorded."""
        return self.revoked_at is not None

    @property
    def superseded(self) -> bool:
        """True once this generation stopped being the current key.

        A superseded generation is retained so the rotation chain stays
        walkable, NOT so it can still authorize: a verifier must refuse a
        signature made under a superseded key exactly as it refuses a revoked
        one (§ 3.7).
        """
        return self.superseded_at is not None

    @property
    def key_id(self) -> str:
        """The stable key identifier: ``agent_id`` plus the key version.

        Rotation swaps the public key under the same ``agent_id`` and bumps
        ``key_version``, so this is the value a verifier names when it needs
        to distinguish one key generation from the next (§ 3.7).
        """
        return f"{self.agent_id}:v{self.key_version}"

    def __repr__(self) -> str:
        """Render the record without printing key material.

        The dataclass default would print the full public key, and a log line
        that carries a record is a log line that carries key material. Only a
        short prefix of the key is printed; the rest is a length.
        """
        prefix = self.public_key[:4].hex()
        return (
            f"AgentIdentityRecord(agent_id={self.agent_id!r}, key_id={self.key_id!r}, "
            f"user_id={self.user_id!r}, owner_id={self.owner_id!r}, "
            f"public_key=<{prefix}… ({len(self.public_key)} bytes)>, "
            f"label={self.label!r}, scopes={self.scopes!r}, key_version={self.key_version}, "
            f"created_at={self.created_at!r}, expires_at={self.expires_at!r}, "
            f"revoked_at={self.revoked_at!r}, rotated_from={self.rotated_from!r}, "
            f"rotated_by={self.rotated_by!r}, superseded_at={self.superseded_at!r}, "
            f"proof_recorded={self.proof_recorded!r})"
        )


@dataclass(frozen=True)
class AgentNonceRecord:
    """One replay-nonce record (§ 3.4).

    A nonce is recorded once per request and is never reused: the row's
    existence IS the replay decision. ``first_seen_at`` is the instant the
    nonce was recorded (a caller argument — the repository never reads the
    clock) and ``expires_at`` is the instant after which the nonce can no
    longer be replayed because the timestamp check rejects the request
    first. The pair ``(agent_id, nonce)`` is the primary key; a second
    record of the same pair is a replay, not an update.

    Both instants are REQUIRED: ``first_seen_at`` is what the retention
    sweep's ordering is measured against, and ``expires_at`` is what the
    sweep deletes on (§ 3.3 time bound). Accepting ``None`` for either would
    leave a row the sweep can never bound. ``expires_at`` must not precede
    ``first_seen_at``: a nonce that expired before it was seen could never be
    replayed, and storing one would make the sweep's bound meaningless.
    """

    agent_id: str
    nonce: str
    first_seen_at: str
    expires_at: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "agent_id", _agent_identity_agent_id(self.agent_id))
        object.__setattr__(self, "nonce", _agent_identity_nonce(self.nonce))
        # Both instants are REQUIRED (``required=True`` is explicit, not left
        # to the default): a nonce row whose expiry is unknown can never be
        # bounded by the retention sweep, and a row whose first-seen instant is
        # unknown cannot be ordered against a sweep cursor at all.
        first_seen_at = _agent_identity_timestamp(self.first_seen_at, "first_seen_at", required=True)
        expires_at = _agent_identity_timestamp(self.expires_at, "expires_at", required=True)
        if first_seen_at is None or expires_at is None:
            # Unreachable while both calls pass ``required=True``; stated so a
            # future change to the validator cannot silently reintroduce a
            # row with a null instant, which the prune sweep would then fail
            # to bound.
            raise AgentIdentityInvalid("a nonce record requires both first_seen_at and expires_at")
        object.__setattr__(self, "first_seen_at", first_seen_at)
        object.__setattr__(self, "expires_at", expires_at)
        if self.expires_at < self.first_seen_at:
            raise AgentIdentityInvalid("expires_at must not precede first_seen_at")

    def __repr__(self) -> str:
        """Render the record without printing the nonce value in full.

        A nonce is a replay token; a log line that carries one in full carries
        a token an operator could replay. Only a short prefix is printed.
        """
        prefix = self.nonce[:4]
        return (
            f"AgentNonceRecord(agent_id={self.agent_id!r}, nonce=<{prefix}… ({len(self.nonce)} chars), "
            f"first_seen_at={self.first_seen_at!r}, expires_at={self.expires_at!r})"
        )


@dataclass(frozen=True)
class AgentNonceRecordResult:
    """Typed outcome of :meth:`AgentIdentityRepository.record_nonce`.

    ``first_seen`` is ``True`` when this call recorded the nonce for the
    first time — the caller may proceed — and ``False`` when the nonce was
    already present, which is a replay and must be refused (§ 3.4). The
    result is atomic with the insert: there is no window between the check
    and the write in which a second writer could also claim first use.
    """

    first_seen: bool
    record: AgentNonceRecord | None = None


IsolationLevel: TypeAlias = Literal["read_committed", "repeatable_read", "serializable"]
"""Backend-neutral transaction isolation levels.

Only the three levels MNEMOS actually asks for are modelled. ``read_uncommitted``
is deliberately absent: no MNEMOS caller wants dirty reads, and two of the six
backends (Postgres, Oracle) silently promote it to ``read_committed`` anyway, so
offering it would advertise a guarantee that varies by backend.

The critical consumer is the MPF export path, which requires ``repeatable_read``
+ ``readonly`` so every page, sidecar and tombstone read in one export observes
a single snapshot. See :meth:`PersistenceCapabilityBase.transactional` for the
per-backend mapping, including the SQLite caveat.
"""


@runtime_checkable
class Transaction(Protocol):
    """Backend-neutral transaction handle.

    Repository methods accept this protocol instead of exposing driver-specific
    connection objects. Concrete repositories are responsible for translating
    the handle into their backend's private connection/session type.
    """

    async def commit(self) -> None:
        """Commit the transaction."""
        ...

    async def rollback(self) -> None:
        """Rollback the transaction."""
        ...


#: Width, in bytes, of the audit key stored on an audit-chain entry:
#: the first 16 bytes of ``sha256(memory_id)``. The value is fixed by the
#: audit-chain format (``mnemos.audit.route_helper.memory_id_to_audit_bytes``)
#: and every backend's audit-key lookup must resolve exactly this key.
AUDIT_KEY_WIDTH = 16


def audit_key_bytes(audit_key: Any) -> bytes:
    """Normalize an audit key to exactly ``AUDIT_KEY_WIDTH`` bytes.

    Accepts the canonical ``bytes`` (also ``bytearray``/``memoryview``) or a
    32-character hex ``str``. Anything else — including a wrong-width value —
    returns ``b""``, which every lookup treats as "cannot match" and resolves
    to ``None`` instead of probing the database with a key that could never
    be correct.
    """
    if isinstance(audit_key, str):
        try:
            raw = bytes.fromhex(audit_key)
        except ValueError:
            return b""
    elif isinstance(audit_key, (bytes, bytearray, memoryview)):
        raw = bytes(audit_key)
    else:
        return b""
    return raw if len(raw) == AUDIT_KEY_WIDTH else b""


def memory_id_audit_key(memory_id: Any) -> bytes:
    """The canonical audit key for ``memory_id``: ``sha256(text)[:16]``.

    This is the reference computed in Python. Every backend's SQL helper
    (``SHA256(convert_to(...))`` on PostgreSQL, ``STANDARD_HASH`` on Oracle,
    ``SHA2`` on MySQL/MariaDB, the two-argument ``HASH(..., 2)`` on Db2)
    must produce the same 16 bytes for the same id text, and every lookup
    re-checks the SQL result with this function before returning a row.
    """
    return hashlib.sha256(str(memory_id).encode("utf-8")).digest()[:AUDIT_KEY_WIDTH]


@runtime_checkable
class NestableTransaction(Transaction, Protocol):
    """A :class:`Transaction` that can also open nested savepoint scopes.

    Deliberately a SEPARATE protocol rather than two more lines on
    :class:`Transaction`, for two reasons:

    1. ``Transaction`` is ``runtime_checkable`` and is the handle every test
       double and fake backend fabricates. ``isinstance(x, Transaction)``
       checks member PRESENCE, so widening ``Transaction`` would retroactively
       invalidate every stub that only implements commit/rollback — including
       fakes in downstream repositories this package cannot see.
    2. Savepoints are a capability, and this codebase already models optional
       capabilities separately (see :class:`BackendCapabilityMissing`) rather
       than forcing every implementation to carry every method.

    All six shipped backends DO implement this; the split is about not
    breaking doubles, not about expected coverage.

    Why it exists at all: the MPF import path needs per-entry failure
    isolation — one malformed sidecar row must not abort a whole import.
    Postgres got that implicitly, because asyncpg turns a nested
    ``conn.transaction()`` into a SAVEPOINT; no other driver replicates that.
    Making it explicit is what lets one piece of import code run on all six.
    """

    def savepoint(self) -> AsyncContextManager["Transaction"]:
        """Open a nested savepoint scope inside this transaction.

        Yields a handle for the nested scope (in practice ``self`` — a
        savepoint is a rollback marker within one transaction, not a separate
        session). On clean exit the savepoint is released; on any exception it
        is rolled back to and the exception propagates, leaving the *outer*
        transaction alive and usable.

        Implementations must NOT reuse one savepoint name within a
        transaction: ``ROLLBACK TO <name>`` targets the most recent savepoint
        of that name, so a shared name lets an inner scope's failure silently
        unwind an outer one.
        """
        ...

    def raw_connection(self) -> Any:
        """Return the driver-level connection this transaction runs on.

        The escape hatch the §0b rule exists to make nearly
        unnecessary: everything reachable from this handle stays
        backend-neutral, so callers reach the raw driver only when the
        capability genuinely has no repository surface yet. All six
        shipped backends implement this (the same "optional
        capabilities modelled separately" discipline as
        :meth:`savepoint` — a test double that does not need it simply
        omits it).

        F-06: added so the last ``_lc._pool`` reference outside
        ``mnemos/persistence/`` (the API-layer pool guard) can be routed
        through the facade instead of the lifecycle module global.
        """
        ...


class MemoryRepository(ABC):
    """Memory row, memory export, and memory DAG read operations."""

    supports_null_category: bool = False
    supports_empty_category: bool = True

    # Declarative description of the raw vector-score column that this
    # backend's semantic_search() emits, so the route can convert it to a
    # normalized cosine similarity (0..1) without backend-specific code or
    # brittle class-name sniffing. (semantic_score_column, metric) where
    # metric is one of mnemos.domain.models.METRIC_*. Subclasses override.
    # Default = oracle/mysql convention (COSINE distance under rank_score).
    SEMANTIC_SCORE_COLUMN: str = "rank_score"
    SEMANTIC_SCORE_METRIC: str = "cosine_distance"

    @abstractmethod
    async def assert_memory_readable(self, tx: Transaction, memory_id: str, user: UserContext) -> None: ...

    @abstractmethod
    async def fetch_memory_log(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        limit: int,
        user: UserContext,
    ) -> list[Row]: ...

    @abstractmethod
    async def fetch_diff_commit_pair(
        self,
        tx: Transaction,
        memory_id: str,
        commit_a: str,
        commit_b: str,
        user: UserContext,
    ) -> tuple[Row | None, Row | None]:
        """Return both snapshots with content, verbatim_content and metadata."""
        ...

    @abstractmethod
    async def fetch_checkout_commit(
        self,
        tx: Transaction,
        memory_id: str,
        commit_hash: str,
        user: UserContext,
    ) -> Row | None:
        """Return a commit with content, verbatim_content and metadata."""
        ...

    @abstractmethod
    async def fetch_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        user: UserContext,
    ) -> list[Row]:
        """Return version snapshots for ``memory_id`` on ``branch`` (oldest first).

        Include content, verbatim_content and metadata for preview masking.

        Same visibility contract as the other history reads: non-root
        callers must pass ``assert_memory_readable`` first (the MCP tools
        do) and only see rows their own ``owner_id`` / group / world /
        ACL grants plus namespace pin entitle them to; the vault
        namespace never surfaces on the default path. Root sees every
        non-deleted row.
        """
        ...

    @abstractmethod
    async def fetch_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        user: UserContext,
    ) -> Row | None:
        """Return one version snapshot by ``(memory_id, version_num, branch)``.

        Same visibility contract as :meth:`fetch_memory_versions`.
        """
        ...

    @abstractmethod
    async def fetch_memory_export(
        self,
        tx: Transaction,
        *,
        effective_owner: str | None,
        effective_ns: str | None,
        category: str | None,
        limit: int,
        offset: int,
        include_secrets: bool = False,
        record_cursor: tuple[Any, str] | None = None,
    ) -> list[Row]:
        """Return one page of exportable memory rows in ``(created, id)`` order.

        Empty strings and ``None`` omit the owner, namespace, or category filter.

        ``include_secrets`` is the root-only backup escape hatch. When ``False``
        (the default, and the only value a non-root caller can reach) rows in
        the vault namespace are excluded outright. Implementations MUST apply
        this as a SQL predicate, not a post-filter, or a page of vault rows
        would silently shrink the page below ``limit`` and make the caller
        believe the walk had finished.

        ``record_cursor`` is a ``(created, id)`` keyset position; when supplied
        the page resumes strictly after it. ``(created, id)`` is a TOTAL order
        because ``id`` is the primary key, so keyset resumption is gap-free and
        overlap-free. Callers combine ``offset`` (first page only) with the
        cursor for subsequent pages — re-applying ``offset`` after a cursor
        would skip rows a second time.
        """
        ...

    @abstractmethod
    async def fetch_visible_export_memory_ids(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        include_secrets: bool = False,
        category: str | None = None,
    ) -> set[str]:
        """Return the subset of ``memory_ids`` the export scope may reference.

        Used to resolve MPF v0.2 PROV-DM ``wasInfluencedBy`` targets that point
        at memories outside the current page. A reference to another tenant's
        memory must not survive into the envelope, and a reference to a row
        that is merely on a different page must not be dropped — so visibility
        is resolved against the whole snapshot rather than against the page.

        Without a category this also allows provenance references to other
        categories. With a category it uses the same selection predicate as
        :meth:`fetch_memory_export`. Any row on the
        current page is therefore visible by construction, which is what makes
        it safe to seed the in-scope set from the page and query only the
        remainder.

        Returns a set of ids, not rows: callers only ever test membership.
        """
        ...

    @abstractmethod
    async def restore_deletion_record(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        owner_id: str | None,
        namespace: str | None,
        requested_by: str | None,
        requested_at: Any,
        executed_at: Any,
        request_kind: str,
        reason: str | None,
        source: Sequence[str] | None,
    ) -> str:
        """Put one deletion record back during a trusted restore.

        Returns ``"inserted"``, ``"exists"`` (the log already records the
        memory) or ``"live"`` (a memory still holds the id, including during
        the deletion grace period, so nothing is written).
        """
        ...

    async def restore_memory_group(self, tx: Transaction, memory_id: str, group_id: str | None) -> None:
        """Set a memory's group to exactly ``group_id`` during a trusted restore.

        Changes nothing else on the row: no timestamp, no version snapshot.
        """
        from mnemos.persistence.portability_rows import restore_memory_group

        await restore_memory_group(tx, memory_id, group_id)

    async def fetch_current_dependent_rows(
        self,
        tx: Transaction,
        *,
        surface: str,
        row_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        include_secrets: bool = False,
    ) -> dict[str, str | None]:
        """Return which previously exported dependent rows can still be served.

        ``surface`` names the export surface: ``kg_triples`` and
        ``memory_versions`` take row ids, ``compression_manifest`` takes
        memory ids. A row is returned when it still exists, is not deleted and
        is inside the given owner, namespace and secret scope. The result maps
        its lower-case id to the memory it belongs to now, ``None`` for none.
        """
        from mnemos.persistence.portability_rows import fetch_current_dependent_rows

        return await fetch_current_dependent_rows(
            tx,
            surface=surface,
            row_ids=row_ids,
            effective_owner=effective_owner,
            effective_ns=effective_ns,
            include_secrets=include_secrets,
        )

    async def lock_memory_identities(self, tx: Transaction, memory_ids: Sequence[str] | None) -> None:
        """Serialize ``tx`` against other work on the same memory ids.

        Held until ``tx`` ends. Imports, deletions and deletion-record
        restores take it for every id they act on, so none of them reads
        state another is midway through changing. ``None`` covers every id.
        """
        from mnemos.persistence.identity_lock import lock_memory_identities

        await lock_memory_identities(tx, memory_ids)

    @abstractmethod
    async def fetch_deletion_log_ids(
        self, tx: Transaction, *, owner_id: str | None, current: bool = False
    ) -> list[str]:
        """Internal deletion identities, including historical entries with no owner."""
        ...

    @abstractmethod
    async def fetch_deleted_memory_ids(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        current: bool = False,
    ) -> list[str]:
        """Return which of ``memory_ids`` the deletion log records.

        ``current=True`` reads committed state as of the statement, not the
        transaction's earlier view.
        """
        ...

    @abstractmethod
    async def fetch_deletion_log_for_export(
        self,
        tx: Transaction,
        *,
        effective_owner: str | None,
        effective_ns: str | None,
        hard_limit: int,
        from_executed_at: Any = None,
        to_executed_at: Any = None,
        cursor_executed_at: Any = None,
        cursor_id: str | None = None,
        export_as_of: Any = None,
        include_secrets: bool = False,
    ) -> list[Row]:
        """Return deletion_log (tombstone) rows for an MPF v0.2 export.

        Lives on ``MemoryRepository`` rather than a repository of its own
        because deletion_log is the tombstone half of the memory lifecycle: its
        rows are memories, just deleted ones. It is the ONLY export surface not
        bound to a set of live memory ids — binding it to live rows would defeat
        its entire purpose — so it scopes by owner/namespace alone.

        Pagination has two independent, combinable shapes:

        * ``from_executed_at`` / ``to_executed_at`` — inclusive time window.
        * ``cursor_executed_at`` + ``cursor_id`` — keyset over the composite
          ``(executed_at, id)``, strict-greater. Required for the bulk-wipe
          case where thousands of tombstones share one ``executed_at`` and a
          time window alone cannot split them.

        ``export_as_of`` caps ``executed_at`` so rows committed after the export
        began cannot bleed into a later page. It is a best-effort anchor, NOT a
        true cross-call snapshot — a transaction that stamped ``executed_at`` at
        BEGIN but committed after page 1 can sort below the keyset and be
        skipped. That caveat is inherited from the shape of the data, not from
        any backend, and is documented at the charon export entry point.

        Order is ``executed_at ASC, id ASC`` on every backend — the cursor is
        only stable if the sort is.

        Implementations MUST return ``hard_limit + 1`` rows at most, so the
        caller can detect overflow and mint a next-page cursor rather than
        truncating silently.
        """
        ...

    @abstractmethod
    async def fetch_referenced_memory_allowlist(
        self,
        tx: Transaction,
        *,
        referenced_ids: Sequence[str],
        scope_owner: str | None = None,
        scope_namespace: str | None = None,
    ) -> list[Row]: ...

    @abstractmethod
    async def insert_memory(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        content: str,
        category: str | None,
        subcategory: str | None,
        metadata_json: str,
        quality_rating: int,
        owner_id: str,
        namespace: str,
        permission_mode: int,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        verbatim_content: str | None,
        embedding: Sequence[float] | None = None,
        created: Any,
        updated: Any,
    ) -> str:
        """Return INSERT 0 1 for insertion or INSERT 0 0 for an unchanged conflict.

        SQLite may instead raise DuplicateMemoryError for a conflict.
        """
        ...

    @abstractmethod
    async def replace_memory_tags(
        self,
        tx: Transaction,
        memory_id: str,
        tags: Sequence[str],
        *,
        visibility: VisibilityFilter | None = None,
    ) -> bool:
        """Replace a memory's complete tag set inside the caller's transaction.

        Tags are mutable retrieval metadata stored in ``memory_tags``; this
        operation must not update ``memories`` or create a version snapshot.
        Implementations lock the active parent row before replacing tags so
        concurrent complete-set writes serialize. When ``visibility`` is
        supplied, authorization is evaluated by that same locking read.
        """
        ...

    @abstractmethod
    async def fetch_memory_tags(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, list[str]]:
        """Return sorted tags keyed by memory id for the requested rows."""
        ...

    @abstractmethod
    async def record_embedding_model(
        self,
        tx: Transaction,
        memory_id: str,
        record: Mapping[str, Any] | None,
    ) -> bool:
        """Record which model produced the vector just written for ``memory_id``.

        ``record`` is the mapping built by
        :func:`mnemos.core.embedding_identity.identity_record` (``model``,
        optional ``model_version``, ``normalized``, ``check``), or ``None``
        when the producer of the vector is not known. Any earlier record
        of the memory is removed either way, so a record never outlives
        the vector it was written for. Call it in the transaction that
        writes the vector. Returns whether a record was stored; nothing is
        stored for an absent memory.
        """
        ...

    @abstractmethod
    async def fetch_embedding_models(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        """Return the recorded embedding-model rows keyed by memory id.

        Memories without a record are absent from the result. A reader
        must still confirm a record against the stored vector with
        :func:`mnemos.core.embedding_identity.verified_identity`.
        """
        ...

    @abstractmethod
    async def complete_embedding_records(self, tx: Transaction, limit: int = 500) -> int:
        """Fill the vector space and dimension of records written before they were stored.

        Returns how many records this call completed; repeat until 0. The
        values follow from the recorded model and fingerprint alone.
        """
        ...

    @abstractmethod
    async def embedding_space_summary(self, tx: Transaction) -> dict[str, Any]:
        """Count live vectors by the model space they are recorded in.

        ``spaces`` lists ``vector_space``, ``dimension``, ``attribution``
        and ``rows``; ``without_model`` counts vectors with no record;
        ``pending`` counts live memories with no vector.
        """
        ...

    @abstractmethod
    async def list_vectors_without_model(
        self, tx: Transaction, *, after_id: str | None = None, limit: int = 500, in_use: bool = False
    ) -> list[str]:
        """Return ids, in order, of memories whose vector has no model record.

        Deleted and archived memories are included unless ``in_use`` is set.
        """
        ...

    @abstractmethod
    async def list_vectors_outside_space(
        self, tx: Transaction, space: str, *, after_id: str | None = None, limit: int = 500
    ) -> list[str]:
        """Return ids, in order, of live memories whose vector is recorded in another space."""
        ...

    @abstractmethod
    async def declare_embedding_models(self, tx: Transaction, memory_ids: Sequence[str], model: str) -> dict[str, int]:
        """Record ``model`` as the operator's statement for vectors that have no record.

        The rows are locked and read again first. A row that gained a
        record is left alone; a vector whose width the named model cannot
        produce is refused. Returns ``{"declared": n, "refused": n}``.
        """
        ...

    @abstractmethod
    async def claimed_embedding_space(self, tx: Transaction) -> str | None:
        """The vector space this store is claimed by, or ``None`` for an unclaimed store.

        The claim is set by the first vector that names its model and stays
        when no memory in use holds a vector.
        """
        ...

    @abstractmethod
    async def adopt_embedding_claim(self, tx: Transaction) -> str | None:
        """Claim an unclaimed store for the one space its recorded vectors in use have; return the claim.

        For a store written before the claim was kept. A store without such
        vectors, or with vectors of several spaces, stays unclaimed.
        """
        ...

    @abstractmethod
    async def claim_embedding_space(self, tx: Transaction, space: str) -> str | None:
        """Make ``space`` the one this store's vectors belong to; return the space it replaces.

        For moving a store to another model. Writers of a vector wait for
        ``tx`` to end and are then held to ``space``.
        """
        ...

    @abstractmethod
    async def forget_foreign_vectors(
        self, tx: Transaction, memory_ids: Sequence[str], *, restored: Mapping[str, Mapping[str, Any]] | None = None
    ) -> list[str]:
        """Clear the vectors of memories about to come back into use from another space.

        Pass the restored content and metadata by id when replacing archive
        markers. Returns the ids whose vector and model record were cleared.
        """

    @abstractmethod
    async def plan_vector_release(
        self, tx: Transaction, memory_ids: Sequence[str], space: str, *, replace_unverified: bool = False
    ) -> dict[str, list[str]]:
        """What a release of ``memory_ids`` to ``space`` concerns; nothing is written.

        Returns ``{"release": [...], "without_text": [...], "stale": [...]}``:
        the vectors to clear and compute again, those that could not be
        computed again because the memory has no text, and those left alone
        because their record describes an earlier vector.
        """
        ...

    @abstractmethod
    async def release_vectors_outside_space(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        space: str,
        *,
        replace_unverified: bool = False,
        discard_unreproducible: bool = False,
    ) -> list[str]:
        """Clear the vectors of ``memory_ids`` recorded outside ``space``, for the backfill.

        The rows are locked and read again first, so a vector replaced in
        the meantime stays. A vector of a memory without text stays unless
        ``discard_unreproducible``. The memories stay. Returns the ids whose
        vector was cleared.
        """
        ...

    @abstractmethod
    async def count_pending_embeddings(self, tx: Transaction) -> int:
        """Count live, unarchived memories that have content and no vector."""
        ...

    @abstractmethod
    async def has_pending_embeddings(self, tx: Transaction) -> bool:
        """Whether any live, unarchived memory with nonblank text needs a vector."""
        ...

    @abstractmethod
    async def list_pending_embeddings(
        self, tx: Transaction, *, after_id: str | None = None, limit: int = 100, skip_blank: bool = False
    ) -> list[dict[str, Any]]:
        """Return ``id``, ``content``, ``metadata`` and ``content_hash`` of rows without a vector.

        In ``id`` order, for keyset paging. ``metadata`` holds the stored
        secret classification the caller redacts with; ``content_hash`` is
        the revision :meth:`fill_pending_embedding` compares.
        ``skip_blank`` limits the page to rows with nonblank text.
        """
        ...

    @abstractmethod
    async def fill_pending_embedding(
        self,
        tx: Transaction,
        memory_id: str,
        embedding: Any,
        *,
        revision: str,
        identity: VectorIdentity | None = None,
        attribution: str = "recorded",
    ) -> bool:
        """Store a vector computed for a pending row, and the model that produced it.

        Applies only while the row is live, still has no vector and still
        holds the content of ``revision``; returns whether it did.
        ``identity`` defaults to the one the vector carries.
        """
        ...

    @abstractmethod
    async def fetch_memory_by_id(self, tx: Transaction, memory_id: str) -> Row | None:
        """Return the undeleted memory, including its id, ownership scope and archived_at."""
        ...

    @abstractmethod
    async def set_suppress_version_snapshot(self, tx: Transaction) -> None: ...

    @abstractmethod
    async def fetch_versioned_memory_ids(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]: ...

    @abstractmethod
    async def fetch_memory_head_checks(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]: ...

    @abstractmethod
    async def fetch_memory_context(
        self,
        tx: Transaction,
        query: str,
        user: Any,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Return up to ``limit`` prompt-ready memory rows for ``query``.

        Each row carries at least ``id`` and ``content``, where ``content``
        is the compression winner (``COALESCE(compressed_content, content)``).
        Implementations also return ``namespace`` unchanged so callers can
        apply the secret-vault subtraction without re-querying.

        Vault rows are **never** returned: the subtraction applies to every
        scope, root included, exactly as :meth:`VisibilityFilter.for_read`
        renders ``exclude_namespaces``. A backend that cannot supply
        ``namespace`` reports ``None`` rather than inventing a value.
        """
        ...

    # --- v4.1 handler-through-backend surface ---------------------------------

    @abstractmethod
    async def list_memories(
        self,
        tx: Transaction,
        *,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        limit: int = 20,
        offset: int = 0,
        include_archived: bool = False,
        exclude_superseded: bool = False,
        metadata_eq: Mapping[str, str] | None = None,
    ) -> tuple[list[Row], int]:
        """List memories under the given visibility filter, ordered
        ``created DESC``.

        Returns ``(rows, total_count)`` where ``total_count`` is the
        ``COUNT(*)`` over the same predicate (pre-LIMIT/OFFSET) so the
        handler can populate paged response totals without a second
        round-trip.

        ``metadata_eq`` is an exact-match filter on top-level metadata
        string fields, ANDed together: ``{"job_id": "J-1"}`` returns only
        rows whose stored metadata has ``job_id`` exactly ``"J-1"``. It is
        how a structured status checkpoint is read back — FTS / substring
        search also matches rows that merely mention the id. Keys and
        values are validated by ``normalize_metadata_eq``; the value is
        always a bind parameter, only the (validated) JSON path is
        interpolated. A backend that cannot express the predicate in SQL
        must still honour it rather than ignore it, and the filter must
        narrow the ``COUNT(*)`` as well.
        """
        ...

    @abstractmethod
    async def get_memory_by_audit_key(
        self,
        tx: Transaction,
        audit_key: bytes,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
    ) -> Row | None:
        """Resolve an audit key to its memory row with a bounded lookup.

        ``audit_key`` is :func:`memory_id_audit_key` — the first 16 bytes of
        ``sha256(memory_id)``. The audit-inclusion route calls this once per
        request, so a lookup must never page through the caller's visible
        memory set to find the match. Every backend expresses the audit key
        in its own SQL (the first 16 bytes of a SHA-256 digest, with the key
        itself bound as a parameter) and returns only the rows that match;
        the caller re-checks each returned id with :func:`memory_id_audit_key`
        before trusting it.

        ``visibility`` and ``include_archived`` must be applied exactly as
        :meth:`get_memory` applies them, so a row the caller cannot see (or a
        soft-deleted one) resolves to ``None`` — the same 404-vs-403 collapse
        ``get_memory`` gives.
        """
        ...

    @abstractmethod
    async def get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        include_archived: bool = False,
        for_update: bool = False,
        include_deleted: bool = False,
    ) -> Row | None:
        """Fetch a memory by id, applying the visibility filter.

        Returns ``None`` when the memory does not exist OR when the
        filter excludes it. The 404-vs-403 distinction is intentionally
        collapsed at this layer to keep cross-tenant existence
        invisible; the handler returns 404 for both. Supersession walks
        existing pointers with `include_deleted` so restored intermediate
        rows cannot reveal a cycle. `for_update` holds the row until the
        caller's write transaction ends.
        """
        ...

    @abstractmethod
    async def restore_memory_lineage(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        provenance: str | None,
        morpheus_run_id: str | None,
        source_memory_ids: Sequence[str] | None,
        federation_source: str | None,
    ) -> None:
        """Restore derivation lineage when importing an exported memory."""
        ...

    @abstractmethod
    async def supersede_memory(
        self,
        tx: Transaction,
        old_id: str,
        new_id: str,
        reason: str | None,
        actor: str,
        *,
        visibility: VisibilityFilter,
    ) -> tuple[Row, bool]:
        """Set a replacement pointer and return the row and whether it changed."""
        ...

    @abstractmethod
    async def clear_supersession(
        self,
        tx: Transaction,
        old_id: str,
        actor: str,
        *,
        visibility: VisibilityFilter,
    ) -> tuple[Row, bool]:
        """Clear a replacement pointer, including pointers set by consolidation."""
        ...

    @abstractmethod
    async def update_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        fields: dict[str, Any],
    ) -> Row | None:
        """Apply ``fields`` patch to a memory. Returns the updated row,
        or ``None`` if the memory does not exist or the filter excludes
        it. Mutation paths use ``VisibilityScope.OWN_ONLY`` — non-owner
        callers cannot edit a row they merely have read access to via
        group/world bits.

        The returned row is the POST-WRITE image, not a pre-update
        fetch, and MUST carry the committed ``content_hash`` whenever a
        content write committed (callers fence the post-commit vector
        write on it via :meth:`fetch_memory_content_revision` — never a
        recompute from content, never the old hash).

        The shared projection is what makes this uniform:
          * Postgres: ``UPDATE ... RETURNING`` over the shared
            ``MEMORY_COLS`` projection (which includes ``content_hash``),
            so the returned row image carries the committed revision.
          * SQLite: ``RETURNING`` over ``_sqlite_memory_cols()``, which is
            derived from ``MEMORY_COLS`` and therefore includes
            ``content_hash`` — the returned image carries the revision
            directly, no extra read.
          * MySQL / MariaDB: no ``UPDATE ... RETURNING`` and ``get_memory``
            uses a fixed SELECT list that omits ``content_hash``. A content
            write therefore also sets ``content_hash`` in the same UPDATE
            (kept current for ARTEMIS dedup and the fence), and the method
            then reads that committed hash back with an explicit
            same-transaction ``SELECT`` and injects it into the returned
            row image.
          * Oracle / Db2: no ``UPDATE ... RETURNING``, but ``get_memory``
            already projects ``content_hash`` in its fixed SELECT list, so
            the post-write ``get_memory`` image carries the revision.

        ``fields`` keys are validated and translated by the handler;
        the repository assumes they map cleanly to memory columns.
        """
        ...

    @abstractmethod
    async def find_active_duplicate_by_content_hash(
        self,
        tx: Transaction,
        *,
        owner_id: str,
        namespace: str,
        content_hash: str,
        cross_namespace: bool = False,
    ) -> Row | None:
        """Find an active memory with identical normalized content."""
        ...

    @abstractmethod
    async def bump_recall_and_get_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """Increment recall counters for one memory and return it."""
        ...

    @abstractmethod
    async def bump_recall_counts(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> int:
        """Increment recall counters for a whole hit set in ONE statement.

        Search returns N hits; the recall-frequency bump must cost one
        round-trip, not N. This is the batch form of
        :meth:`bump_recall_and_get_memory` and exists because the
        previous route-level implementation hand-wrote Postgres-only
        SQL (``WHERE id = ANY($1::text[])``) through the backend-neutral
        ``backend.transactional()`` seam: on SQLite / MySQL / MariaDB /
        Oracle / Db2 that statement raises, the error is swallowed, and
        recall counters never move on any backend except Postgres.

        Implementations must:
          * issue a single UPDATE for the whole id set,
          * skip rows that are soft-deleted (``deleted_at IS NOT NULL``)
            or archived (``archived_at IS NOT NULL``),
          * bump ``recall_count`` by 1 and stamp ``last_recalled_at``,
          * return the number of rows actually updated.

        An empty ``memory_ids`` is a no-op that returns 0.

        ``Sequence`` here is ``collections.abc.Sequence``, imported at the
        top of this module and of every backend module that implements this
        method -- not ``typing.Sequence``. That is the convention across
        ``mnemos/persistence/``; adding a ``typing`` import alongside the
        existing one would be an F811 redefinition.
        """
        ...

    async def backfill_missing_content_hashes(
        self,
        tx: Transaction,
        *,
        batch_size: int = 500,
        apply: bool = False,
    ) -> int:
        """Count or backfill NULL content_hash values.

        Dry-run (``apply=False``) returns the count of currently NULL hashes
        without mutating rows. Apply mode updates at most ``batch_size`` rows,
        computing the same newline-normalized SHA-256 digest used on creation.
        The operation is idempotent and only updates rows whose hash is still
        NULL.
        """
        raise NotImplementedError("content_hash backfill is not implemented for this backend")

    async def soft_delete_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        requested_by: str | None = None,
        requested_at: Any = None,
        request_kind: str = "admin_purge",
        reason: str | None = None,
        source: Sequence[str] | None = None,
    ) -> Row | None:
        """Reversibly mark a memory deleted by setting deleted_at.

        Backends may override for efficient atomic UPDATE..RETURNING. The
        default delegates to delete_memory for legacy soft-delete backends.
        """
        return await self.delete_memory(
            tx,
            memory_id,
            visibility=visibility,
            requested_by=requested_by,
            requested_at=requested_at,
            request_kind=request_kind,
            reason=reason,
            source=source,
        )

    @abstractmethod
    async def find_duplicate_content_groups(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
    ) -> list[Row]:
        """Return active duplicate-content groups for ARTEMIS sweeps."""
        ...

    async def fetch_daily_recall_counts(self, tx: Transaction, *, namespace: str, start: Any, end: Any) -> list[Row]:
        """Read UTC daily counts in the complete half-open interval."""
        from mnemos.persistence.recall_observations import fetch_daily_recall_counts

        return await fetch_daily_recall_counts(tx, namespace=namespace, start=start, end=end)

    async def mutate_exact_duplicates(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
        owner_id: str,
        namespace: str,
        content_hash: str,
        consolidate: bool = False,
    ) -> list[Row]:
        """Lock and validate an exact group; return only changed rows.

        All six backends use their transaction dialect through the shared
        persistence implementation. Locks remain held until the caller commits.
        """
        from mnemos.persistence.exact_groups import mutate_exact_duplicates

        return await mutate_exact_duplicates(
            tx,
            canonical_id=canonical_id,
            duplicate_ids=duplicate_ids,
            owner_id=owner_id,
            namespace=namespace,
            content_hash=content_hash,
            consolidate=consolidate,
        )

    @abstractmethod
    async def consolidate_duplicate_memories(
        self,
        tx: Transaction,
        *,
        canonical_id: str,
        duplicate_ids: Sequence[str],
    ) -> int:
        """Soft-consolidate duplicate memories into a canonical row."""
        ...

    @abstractmethod
    async def delete_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        visibility: VisibilityFilter,
        requested_by: str | None = None,
        requested_at: Any = None,
        request_kind: str = "admin_purge",
        reason: str | None = None,
        source: Sequence[str] | None = None,
    ) -> Row | None:
        """Delete a memory if it exists and the filter admits.

        Returns the deleted row including metadata, verbatim_content and compressed_content
        for webhook redaction if a row was deleted. Non-owner
        callers see ``None`` even for memories they could otherwise read.
        """
        ...

    @abstractmethod
    async def semantic_search(
        self,
        tx: Transaction,
        *,
        embedding: Sequence[float],
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        boost_recency: bool = False,
        recency_weight: float = 0.15,
        exclude_superseded: bool = False,
    ) -> list[Row]:
        """Vector search over memory embeddings, applying visibility.

        Returns full memory rows (not the join-only shape used by the
        legacy SQLite helper), so the handler can hand them straight to
        ``row_to_memory`` without a second fetch.

        Vector ranking is backend-owned: Postgres ranks with pgvector
        ``ORDER BY embedding <=>`` and SQLite ranks in SQL via
        ``mnemos_cosine_similarity``. Postgres can optionally rerank a
        wider vector candidate set with a decayed recency boost.
        """
        ...

    @abstractmethod
    async def fts_search(
        self,
        tx: Transaction,
        *,
        query: str,
        limit: int,
        visibility: VisibilityFilter,
        category: str | None = None,
        subcategory: str | None = None,
        tags: Sequence[str] | None = None,
        source_provider: str | None = None,
        source_model: str | None = None,
        source_agent: str | None = None,
        include_archived: bool = False,
        exclude_superseded: bool = False,
    ) -> list[Row]:
        """Full-text search over memory content, applying visibility."""
        ...

    @abstractmethod
    async def gather_stats(self, tx: Transaction) -> MemoryStatsRow:
        """Aggregate counters used by ``GET /stats``. System-level view
        with no visibility filter — only operators reach this path."""
        ...

    @abstractmethod
    async def embedding_column_dim(self, tx: Transaction) -> int | None:
        """Return the LIVE width of this backend's embedding column.

        ``None`` means "could not be determined" — the table is absent, the
        catalog is unreadable, or the column carries no fixed width. A
        backend that cannot answer MUST NOT guess: the F-6 startup
        contract treats an unknown width as "no evidence", and a wrong
        width would size the check against a column that does not exist.

        The width is what the column was actually CREATED at, not what the
        configuration says — the disagreement between the two is exactly
        the drift this method exists to detect.
        """
        ...

    async def upsert_memory_embedding(self, tx: Transaction, memory_id: str, embedding: Sequence[float]) -> None:
        """Write a precomputed embedding vector for ``memory_id``.

        Idempotent; a no-op when the embedding is empty or when no live
        memories row matches ``memory_id`` (a vector side-table row is
        never created for an absent memory). Every backend implements
        this (inline ``memories.embedding`` column on
        Postgres/Oracle/Db2/MySQL, the ``memory_embeddings`` join table
        plus ``memories.embedding`` mirror on SQLite, the
        ``memory_embeddings`` join table on MariaDB).
        """
        ...

    async def clear_memory_embedding(self, tx: Transaction, memory_id: str) -> None:
        """Clear the stored vector for ``memory_id`` (set it NULL).

        NG-MN-13: when a content PATCH re-embed fails, the old vector
        must not survive — semantic search would keep matching the
        previous text. Clearing marks the row for the embedding
        backfill (which selects ``embedding IS NULL`` rows).
        """
        ...

    @abstractmethod
    async def embedding_present_at_revision(
        self, tx: Transaction, memory_id: str, *, expected_revision: str
    ) -> bool | None:
        """Read vector presence and content revision together. Return None for a different or absent row."""
        ...

    async def fetch_memory_content_revision(self, tx: Transaction, memory_id: str) -> str | None:
        """Return the committed content revision of a live row, or ``None``.

        The revision is the stored ``content_hash`` column itself — read
        straight from the row, never recomputed from content. That keeps
        the persisted hash the single source of truth for the fence used
        by :meth:`set_memory_embedding_if_revision` and
        :meth:`clear_memory_embedding_if_revision`: the value captured
        here is exactly the value those conditional mutations compare
        against, so no normalization or hashing logic can drift between
        the capture and the guard. Callers read it inside the same
        transaction as the content write, so it is the revision that
        write commits.

        Returns ``None`` when the row is absent or soft-deleted
        (``deleted_at IS NOT NULL``), matching the live-row predicate the
        conditional mutations fence on.

        Encoding: every backend computes its stored hash with the same
        CRLF-normalized ``sha256(...).hexdigest()`` (64 lowercase hex
        characters), so live rows always expose a 64-character revision —
        contract suites may assert that shape rather than re-deriving it.
        """
        ...

    async def set_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        embedding: Sequence[float],
        *,
        expected_revision: str,
    ) -> bool:
        """Write a precomputed vector only if the row still matches a committed revision.

        ``expected_revision`` is the content revision (the stored
        ``content_hash``) captured from the row AFTER the content write
        committed. The write is a single conditional statement fenced on
        ``id = memory_id AND content_hash = expected_revision AND
        deleted_at IS NULL`` so a vector computed for an older revision
        cannot land on a row that has since been updated, soft-deleted,
        or deleted and recreated. The model round trip that produced
        ``embedding`` runs OUTSIDE any transaction; this method only
        opens the short write transaction the caller supplies, so no DB
        lock is held while embedding.

        Returns ``True`` when the fence matched and the vector was
        applied (including a re-apply of the identical vector — the
        signal is the fence match, not a value delta), ``False`` when
        the fence did not match (the row moved on) and nothing was
        written. A no-op returning ``False`` when ``embedding`` is
        empty. Every
        backend implements this on the same storage its unconditional
        :meth:`upsert_memory_embedding` uses (inline ``memories.embedding``
        on Postgres/Oracle/Db2/MySQL, the ``memory_embeddings`` join table
        plus mirror on SQLite, the ``memory_embeddings`` join table on
        MariaDB), keeping the vector side tables atomic with the fence.
        """
        ...

    async def clear_memory_embedding_if_revision(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        expected_revision: str,
    ) -> bool:
        """Clear the stored vector only if the row still matches a committed revision.

        The failure-path counterpart of
        :meth:`set_memory_embedding_if_revision`: an older re-embed that
        failed must not clear a vector a newer committed revision already
        owns. Same fence (``id`` + ``content_hash`` + ``deleted_at IS
        NULL``) and same side-table atomicity as the conditional set.

        Returns ``True`` when the fence matched and the vector was
        cleared (including an idempotent clear of an already-cleared
        row — the signal is the fence match, not row presence),
        ``False`` when the fence did not match and nothing was
        written.
        """
        ...


MCP_AUDIT_OUTCOMES = frozenset({"called", "success", "failure", "error", "denied", "root_bypass"})


class MCPAuditRepository(ABC):
    """Persistence for redacted MCP tool-call records."""

    @abstractmethod
    async def write(
        self,
        *,
        caller_user_id: str,
        role: str,
        tool: str,
        parameter_shape: dict[str, Any],
        outcome: str,
        error_class: str | None = None,
    ) -> None: ...


class KGRepository(ABC):
    """Knowledge graph triple persistence."""

    async def create_scoped_triple(
        self, tx: Transaction, triple_id: str, user: UserContext, *, fields: Mapping[str, Any]
    ) -> Row | None:
        """Create a new live triple and return its stored fields."""
        from mnemos.persistence.kg_routes import kg_timestamp

        fields = dict(fields)
        for key in ("valid_from", "valid_until"):
            fields[key] = kg_timestamp(fields.get(key), tx)
        inserted = await self.insert_kg_triple(
            tx, triple_id=triple_id, owner_id=user.user_id, namespace=user.namespace, created=None, **fields
        )
        if inserted == "INSERT 0 0":
            return None
        return await self.get_scoped_triple(tx, triple_id, user)

    async def list_scoped_triples(
        self, tx: Transaction, user: UserContext, *,
        filters: Mapping[str, str | None], limit: int, offset: int = 0, timeline: bool = False,
    ) -> tuple[list[Row], int]:
        """Read a live triple page or a subject's chronological timeline."""
        from mnemos.persistence.kg_routes import list_scoped_triples

        return await list_scoped_triples(tx, user, filters=filters, limit=limit, offset=offset, timeline=timeline)

    async def get_scoped_triple(
        self, tx: Transaction, triple_id: str, user: UserContext, *, for_update: bool = False,
    ) -> Row | None:
        """Read one live triple, optionally locking it for a write."""
        from mnemos.persistence.kg_routes import get_scoped_triple

        return await get_scoped_triple(tx, triple_id, user, for_update=for_update)

    async def update_scoped_triple(
        self, tx: Transaction, triple_id: str, user: UserContext, *, fields: Mapping[str, Any]
    ) -> Row | None:
        """Patch an authorized live triple and return the resulting row."""
        from mnemos.persistence.kg_routes import update_scoped_triple

        return await update_scoped_triple(tx, triple_id, user, fields)

    async def delete_scoped_triple(self, tx: Transaction, triple_id: str, user: UserContext) -> bool:
        """Remove an authorized live triple."""
        from mnemos.persistence.kg_routes import delete_scoped_triple

        return await delete_scoped_triple(tx, triple_id, user)
    @abstractmethod
    async def fetch_kg_triples_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        include_unattached: bool,
        hard_limit: int,
        include_secrets: bool = False,
    ) -> list[Row]:
        """Return kg_triples attached to ``memory_ids`` (plus, optionally,
        unattached ones) for an MPF export.

        ``include_secrets=False`` excludes vault-namespace triples, matching
        :meth:`MemoryRepository.fetch_memory_export`. A triple's namespace is
        independent of its memory's, so this filter is needed here in its own
        right — it is not implied by the records page already being filtered.
        """
        ...

    @abstractmethod
    async def insert_kg_triple(
        self,
        tx: Transaction,
        *,
        triple_id: str,
        subject: str,
        predicate: str,
        obj: str,
        subject_type: str | None,
        object_type: str | None,
        valid_from: Any,
        valid_until: Any,
        memory_id: str | None,
        confidence: float | None,
        created: Any,
        owner_id: str,
        namespace: str | None,
    ) -> str: ...

    @abstractmethod
    async def fetch_kg_triple_by_id(self, tx: Transaction, triple_id: str) -> Row | None: ...

    @abstractmethod
    async def fetch_kg_triples_for_page(
        self,
        tx: Transaction,
        *,
        subject: str | None,
        obj: str | None,
        predicates: Sequence[str],
        namespace: str | None,
        owner_id: str | None,
        limit: int,
        offset: int,
    ) -> tuple[list[Row], int]:
        """Read one endpoint's page edges for a corpus, with a total count.

        PINAKES page edges are ``subject -> predicate -> object`` triples
        whose endpoints are page slugs inside one namespace. The wiki verbs
        read them in two directions: outbound (``subject`` set, ``obj``
        ``None``) for a page's neighbours, and backlinks (``obj`` set,
        ``subject`` ``None``) for the pages that link *to* it. Backlinks are
        derived here at query time — the index stores no inverse edge — so
        editing one page can never drift a neighbour's graph.

        ``predicates`` restricts the read to a known edge-type set (for
        example ``links_to`` alone, or the typed page edges ``cites``,
        ``supersedes`` and ``part_of``); an empty sequence reads every
        predicate. The row window is ``LIMIT``/``OFFSET`` and the returned
        total is the count of matching live rows, so a paged reader can tell
        a complete read from a truncated one without a second query.

        ``namespace`` and ``owner_id`` scope the read to one corpus and one
        owner when given; a ``None`` leaves that dimension unfiltered for
        callers that already enforce scope elsewhere. Rows carry the same
        projection as :meth:`fetch_kg_triple_by_id` plus ``id``.
        """
        ...


class VersionRepository(ABC):
    """Memory version persistence and topology lookups."""

    # A restore preserves a missing hash on engines with a nullable column.
    requires_commit_hash = False
    requires_category = False

    async def revert_memory(
        self, tx: Transaction, memory_id: str, version_num: int, branch: str, user: UserContext, *,
        memories: MemoryRepository, branches: BranchRepository,
    ) -> Row:
        """Restore a version with the live row, branch head, and audit in one write transaction."""
        from mnemos.persistence.revert import revert_memory

        return await revert_memory(self, tx, memories, branches, memory_id, version_num, branch, user)

    async def fetch_dag_log(
        self, tx: Transaction, memory_id: str, branch: str, limit: int, user: UserContext
    ) -> list[Row]:
        """Walk the stored head and return readable commits in ancestry order."""
        from mnemos.persistence.dag_reads import fetch_dag_log

        return await fetch_dag_log(tx, memory_id, branch, limit, user)

    async def fetch_dag_commit(
        self, tx: Transaction, memory_id: str, commit_hash: str, user: UserContext
    ) -> Row | None:
        """Read a commit and any visible parent within the same memory."""
        from mnemos.persistence.dag_reads import fetch_dag_commit

        return await fetch_dag_commit(tx, memory_id, commit_hash, user)

    @abstractmethod
    async def fetch_memory_versions_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        effective_ns: str | None,
        hard_limit: int,
        include_secrets: bool = False,
    ) -> list[Row]:
        """Return version history rows for ``memory_ids`` for an MPF export.

        ``include_secrets=False`` excludes vault-namespace versions. A version
        row carries its own namespace, so a memory can be non-vault while an
        older version of it is vaulted; filtering only the parent would leak
        that version's plaintext.
        """
        ...

    @abstractmethod
    async def fetch_memory_versions_by_ids(self, tx: Transaction, version_ids: Sequence[str]) -> list[Row]: ...

    async def fetch_version_parent_states(
        self, tx: Transaction, version_ids: Sequence[str]
    ) -> dict[str, str | None]:
        """Map live versions to their memory, deleted versions to None and omit absent ids."""
        from mnemos.persistence.portability_rows import fetch_version_parent_states

        return await fetch_version_parent_states(tx, version_ids)

    @abstractmethod
    async def insert_memory_version(
        self,
        tx: Transaction,
        *,
        version_id: str,
        memory_id: str,
        version_num: int,
        content: str,
        category: str | None,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str | None,
        owner_id: str,
        namespace: str | None,
        permission_mode: int | None,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        snapshot_at: Any,
        snapshot_by: str | None,
        change_type: str | None,
        commit_hash: str | None,
        parent_version_id: str | None,
        branch: str | None,
        merge_parents: Any,
        group_id: str | None = None,
    ) -> str: ...

    @abstractmethod
    async def fetch_memory_version_by_id(self, tx: Transaction, version_id: str) -> Row | None: ...

    async def next_memory_version_number(self, tx: Transaction, memory_id: str, branch: str) -> int:
        """The next free version number of ``branch``; deleted versions keep theirs."""
        from mnemos.persistence.portability_rows import next_memory_version_number

        return await next_memory_version_number(tx, memory_id, branch)

    async def restore_memory_version_group(self, tx: Transaction, *, version_id: str, group_id: str | None) -> None:
        """Set one version row's group to exactly ``group_id``.

        ``insert_memory_version`` fills a missing group from the live memory.
        A trusted restore of a snapshot that had no group calls this with
        ``None`` so the stored row matches the source.
        """
        from mnemos.persistence.portability_rows import restore_memory_version_group

        await restore_memory_version_group(tx, version_id=version_id, group_id=group_id)

    async def fetch_memory_version_groups(self, tx: Transaction, version_ids: Sequence[str]) -> dict[str, str | None]:
        """Return the stored group of each given version row, keyed by lower-case id."""
        from mnemos.persistence.portability_rows import fetch_memory_version_groups

        return await fetch_memory_version_groups(tx, version_ids)

    @abstractmethod
    async def list_memory_versions(
        self,
        tx: Transaction,
        memory_id: str,
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """Return version-history summaries for ``memory_id``/``branch``, oldest first.

        Include content, verbatim_content and metadata for preview masking.

        ``visibility`` carries the caller's tenancy envelope
        (``ROOT_BYPASS`` for root, otherwise ``READABLE`` pinned to the
        caller's namespace). Implementations MUST filter on the
        *snapshot's own* tenancy columns (``owner_id`` / ``namespace`` /
        ``permission_mode`` / ``group_id`` plus the ACL escape hatch on
        the parent ``memory_id``), never the live memory's: a snapshot
        that was private at v1 stays hidden after a later public flip.
        """
        ...

    @abstractmethod
    async def get_memory_version(
        self,
        tx: Transaction,
        memory_id: str,
        version_num: int,
        branch: str,
        visibility: VisibilityFilter,
    ) -> Row | None:
        """Return the full version row for ``version_num`` or ``None``.

        Include the stored ``commit_hash`` for the history read journal. A
        legacy snapshot may have no hash.

        Same per-snapshot visibility contract as
        :meth:`list_memory_versions`.
        """
        ...

    @abstractmethod
    async def fetch_version_contents(
        self,
        tx: Transaction,
        memory_id: str,
        version_nums: Sequence[int],
        branch: str,
        visibility: VisibilityFilter,
    ) -> list[Row]:
        """Return version numbers, content, verbatim_content and metadata.

        Powers ``GET .../diff``. Same per-snapshot visibility contract
        as :meth:`list_memory_versions`: snapshots the caller could not
        read directly are omitted, so the route 404s instead of
        diffing text the caller must never see.
        """
        ...


class BranchRepository(ABC):
    """Memory branch persistence."""

    async def list_dag_branches(self, tx: Transaction, memory_id: str, user: UserContext) -> list[Row]:
        """List live branches with visible, undeleted heads of the same memory."""
        from mnemos.persistence.dag_reads import list_dag_branches

        return await list_dag_branches(tx, memory_id, user)

    async def create_rest_branch(
        self, tx: Transaction, memory_id: str, name: str, from_commit: str | None, user: UserContext,
    ) -> Row:
        """Create a branch under the live memory lock and reject duplicate names."""
        from mnemos.persistence.dag_writes import create_rest_branch

        return await create_rest_branch(tx, memory_id, name, from_commit, user)

    async def merge_memory_branch(
        self, backend: PersistenceBackend, tx: Transaction, memory_id: str,
        source_branch: str, target_branch: str, strategy: str, user: UserContext,
    ) -> Row:
        """Merge visible branches in one transaction and return any webhook deliveries."""
        from mnemos.persistence.dag_writes import merge_memory_branch

        return await merge_memory_branch(backend, tx, memory_id, source_branch, target_branch, strategy, user)

    @abstractmethod
    async def create_memory_branch(
        self,
        tx: Transaction,
        memory_id: str,
        name: str,
        from_commit: str | None,
        user: UserContext,
    ) -> dict[str, Any]: ...

    @abstractmethod
    async def delete_memory_branches_for_memories(self, tx: Transaction, memory_ids: Sequence[str]) -> None: ...

    @abstractmethod
    async def fetch_memory_branch_heads(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        authorized_version_uuids: Sequence[str] | None = None,
    ) -> list[Row]: ...

    @abstractmethod
    async def omitted_main_heads(self, tx: Transaction, exported: Mapping[str, str]) -> set[str]:
        """Memory ids whose main head differs from the last exported main version."""
        ...

    @abstractmethod
    async def fetch_memory_branches_for_export(self, tx: Transaction, memory_ids: Sequence[str]) -> list[Row]:
        """Every named branch row for ``memory_ids``."""
        ...

    @abstractmethod
    async def restore_memory_branch(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        name: str,
        head_version_id: str | None,
        created_by: str | None,
        created_at: Any,
    ) -> None:
        """Create or overwrite one branch exactly as exported."""
        ...

    @abstractmethod
    async def upsert_memory_branch_head(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        branch: str,
        head_version_id: Any,
    ) -> None: ...


class CompressionRepository(ABC):
    """Compressed memory variant persistence."""

    @abstractmethod
    async def fetch_compressed_variants_for_export(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
        effective_owner: str | None,
        hard_limit: int,
    ) -> list[Row]: ...

    @abstractmethod
    async def compression_candidate_exists(
        self,
        tx: Transaction,
        *,
        candidate_id: str,
        memory_id: str,
        owner_id: str,
    ) -> bool: ...

    @abstractmethod
    async def insert_compressed_variant(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        owner_id: str,
        winner_candidate_id: str | None,
        engine_id: str,
        engine_version: str | None,
        compressed_content: str | None,
        compressed_tokens: int | None,
        compression_ratio: float | None,
        quality_score: float | None,
        composite_score: float | None,
        scoring_profile: str | None,
        judge_model: str | None,
        selected_at: Any,
    ) -> str: ...

    @abstractmethod
    async def fetch_compressed_variant_by_memory_id(self, tx: Transaction, memory_id: str) -> Row | None: ...

    @abstractmethod
    async def gather_stats(self, tx: Transaction) -> CompressionStatsRow:
        """Aggregate compression counters used by ``GET /stats``."""
        ...


class WebhookRepository(ABC):
    """Canonical webhook subscription, outbox, and delivery state contract.

    The canonical model is row-per-attempt. A chain is identified by
    ``(subscription_id, event_type, payload_hash)`` and ``attempt_num`` is
    one-based within that chain. ``pending`` and ``retrying`` are live;
    ``succeeded`` and ``abandoned`` are terminal. ``superseded`` distinguishes
    an abandoned attempt that advanced to a successor from a final failure.
    See ``docs/WEBHOOK_PERSISTENCE_CONTRACT.md`` for the complete invariants.

    New methods in sequence item 2 deliberately provide staged
    ``NotImplementedError`` defaults rather than becoming abstract immediately.
    That records the target interface without making the existing backend
    repository classes uninstantiable before their implementation items land.
    Capability advertising remains the source of truth during the transition;
    method presence alone never means delivery is supported.
    """

    async def create_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        url: str,
        events: Sequence[str],
        secret: str,
        description: str | None,
        owner_id: str,
        namespace: str,
    ) -> WebhookSubscriptionRecord:
        """Create a subscription and return it without exposing ``secret``.

        The caller generates ``subscription_id`` and ``secret`` so all backends
        receive identical values. URL and event validation happens above the
        repository boundary. The insert and returned row are part of ``tx``.
        """
        raise NotImplementedError("create_subscription not implemented for this backend")

    async def list_subscriptions(
        self,
        tx: Transaction,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
    ) -> list[WebhookSubscriptionRecord]:
        """List newest subscriptions within an optional owner/namespace scope.

        ``None`` for both scope fields is the root/operator view. Implementations
        must reject a partial scope (exactly one field ``None``) and must not
        return secrets.
        """
        raise NotImplementedError("list_subscriptions not implemented for this backend")

    async def list_subscriptions_page(
        self,
        tx: Transaction,
        *,
        owner_id: str | None,
        namespace: str | None,
        include_revoked: bool,
        limit: int,
        after: WebhookSubscriptionCursor | None = None,
    ) -> list[WebhookSubscriptionRecord]:
        """List one bounded page of newest subscriptions within a scope.

        The listing is a *bounded* keyset traversal, not an unbounded
        dump. Rows are ordered newest-first by ``(created, id)`` and the
        page contains at most ``limit`` rows.

        ``after`` is the resume position: when it is not ``None`` the
        page contains only rows strictly after that ``(created, id)``
        position in the same total order, so a caller that walks the
        cursor sees every row exactly once. ``after`` never widens the
        scope — the ``owner_id``/``namespace`` pair still applies, and a
        position from another tenant simply yields the rows that follow
        it *within the caller's own scope*.

        Implementations must:

        * reject a partial scope (exactly one of ``owner_id`` /
          ``namespace`` is ``None``);
        * never return secrets;
        * order by ``(created, id)`` descending so ``id`` breaks ties
          between rows sharing a ``created`` instant;
        * honor the bound — never return more than ``limit`` rows.

        ``list_subscriptions`` remains the unbounded-prefix convenience
        read; new callers that surface rows to a client should use this
        method so the response size stays bounded.
        """
        raise NotImplementedError("list_subscriptions_page not implemented for this backend")

    async def get_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> WebhookSubscriptionRecord | None:
        """Return one scoped subscription, or ``None`` when it is not visible.

        Both scope fields must be present for a tenant read or absent for a
        root/operator read; implementations reject a partial scope.
        """
        raise NotImplementedError("get_subscription not implemented for this backend")

    async def revoke_subscription(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
    ) -> bool:
        """Soft-revoke one visible active subscription, idempotently.

        Return ``True`` only when this call changed the row from active to
        revoked. Both scope fields must be present or absent together. Delivery
        history is never deleted.
        """
        raise NotImplementedError("revoke_subscription not implemented for this backend")

    async def list_deliveries(
        self,
        tx: Transaction,
        *,
        subscription_id: str,
        owner_id: str | None,
        namespace: str | None,
        limit: int,
    ) -> list[WebhookDeliveryRecord]:
        """List newest attempts for one visible subscription, without secrets.

        Both scope fields must be present or absent together.
        """
        raise NotImplementedError("list_deliveries not implemented for this backend")

    @abstractmethod
    async def dispatch_event(
        self,
        tx: Transaction,
        event_type: str,
        payload: dict[str, Any],
        *,
        owner_id: str | None = None,
        namespace: str | None = None,
    ) -> list[WebhookDeliveryIntent]:
        """Append one first-attempt row per matching active subscription.

        The rows must commit atomically with the triggering data write. Each
        row starts at ``attempt_num=1``, ``status='pending'``, is not
        superseded, has no lease, and records the canonical serialized payload
        plus its SHA-256 hex digest. This method performs no HTTP or NATS I/O;
        nudges are post-commit orchestration. The returned intents carry the
        delivery id and the per-subscription URL / ownership fields the
        post-commit NATS path needs to publish a queued-delivery nudge without
        a second database round-trip.
        """
        ...

    async def claim_delivery(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> WebhookDeliveryClaim | None:
        """Atomically lease one due, live attempt for an HTTP send.

        A claim is allowed only for the requested writer revision, with no
        unexpired competing lease, no succeeded chain peer, and no live newer
        attempt. Expired leases are reclaimable. The returned timestamps are
        database-clock values and must be timezone-aware UTC values.
        """
        raise NotImplementedError("claim_delivery not implemented for this backend")

    async def claim_due_deliveries(
        self,
        tx: Transaction,
        *,
        lease_token: str,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
        writer_revision: int,
    ) -> list[WebhookDeliveryClaim]:
        """Atomically claim up to ``limit`` due attempts for crash recovery.

        Competing workers must not claim the same attempt. Backends with
        ``SKIP LOCKED`` should use it; single-writer backends may serialize the
        claim transaction. Ordering is oldest ``scheduled_at`` first.
        """
        raise NotImplementedError("claim_due_deliveries not implemented for this backend")

    async def guard_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        """Fence a preclaimed attempt immediately before its HTTP POST.

        Return ``True`` only while the token still owns an unexpired live row
        whose chain has neither succeeded nor advanced. Otherwise converge or
        release the row as appropriate and return ``False``.
        """
        raise NotImplementedError("guard_delivery_claim not implemented for this backend")

    async def release_delivery_claim(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
    ) -> bool:
        """Release an owned lease when no HTTP POST began.

        This must not consume an attempt or schedule a successor. Return
        ``True`` only when the resulting row remains live and reclaimable.
        """
        raise NotImplementedError("release_delivery_claim not implemented for this backend")

    async def finalize_delivery(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        lease_token: str,
        outcome: WebhookDeliveryOutcome,
        max_attempts: int,
        backoff_schedule: Sequence[int],
    ) -> WebhookFinalizationResult:
        """Atomically persist an HTTP result and converge its retry chain.

        A 2xx success becomes the chain's sole terminal ``succeeded`` row and
        abandons free successors. A retryable failure abandons/supersedes the
        owned attempt and inserts at most one ``attempt_num + 1`` successor at
        the configured exponential-backoff time. Exhaustion or revocation ends
        at ``abandoned`` without a successor. Failure finalization requires an
        unexpired owned lease; success may commit after expiry when the fencing
        token still matches, preserving a received 2xx while still converging
        races. A stale or losing writer returns ``applied=False``.

        ``max_attempts`` must be positive. The schedule must contain at least
        ``max_attempts - 1`` positive delays; implementations validate these
        policy inputs before mutating the chain.
        """
        raise NotImplementedError("finalize_delivery not implemented for this backend")

    async def store_delivery_response_body(
        self,
        tx: Transaction,
        *,
        delivery_id: str,
        response_body: str,
    ) -> bool:
        """Attach bounded post-finalization response audit text.

        Body capture intentionally follows durable status finalization so a
        slow body cannot hold a lease. This audit-only update must never alter
        status, retry, superseded, or lease fields.
        """
        raise NotImplementedError("store_delivery_response_body not implemented for this backend")

    async def repair_delivery_chains(self, tx: Transaction) -> int:
        """Terminalize unleased live attempts made obsolete by chain peers.

        The idempotent sweep abandons/supersedes a live row when a newer attempt
        exists or any chain peer succeeded. It must not steal unexpired leases.
        Return the number of rows changed.
        """
        raise NotImplementedError("repair_delivery_chains not implemented for this backend")


class NatsDispatchLogRepository(ABC):
    """Idempotent NATS dispatch-dedupe log, backend-neutral (item 9/12).

    NATS delivers at-least-once. Both the v0.3 webhook outbox consumer
    (``mnemos/workers/webhooks_dispatch_nats_consumer.py``) and the v0.3
    federation memory upsert consumer
    (``mnemos/workers/federation_memory_nats_consumer.py``) record a
    ``(event_id, subject)`` row before applying side effects, so that a
    redelivery is acknowledged as a duplicate without a second side effect.

    The dedupe MUST be atomic against the side-effect write when both live in
    the same outer transaction (the federation consumer uses ``INSERT ...
    nats_dispatch_log`` then ``INSERT ... memories`` in one transaction).
    That is the contract of ``record_if_new`` -- it must perform the
    check-and-insert under the caller's transaction, so the side effect can
    rollback the dedupe row on failure.

    Table shape (all backends must implement this exactly -- see
    ``mnemos/db_migrations/migrations_v5_2_0_nats_outbox_idempotency.sql``
    and its SQLite / MySQL / MariaDB / Oracle / Db2 mirrors):

        event_id      TEXT NOT NULL,
        subject       TEXT NOT NULL,
        dispatched_at <TIMESTAMPTZ-or-equivalent> NOT NULL DEFAULT <now>,
        PRIMARY KEY (event_id, subject)

    The legacy Oracle/DB2 ``(id, subject, payload, published_at, acked_at)``
    shape is incompatible with the dedupe contract; item 9 retconned those
    tables to match the canonical Postgres/SQLite shape.
    """

    @abstractmethod
    async def record_if_new(
        self,
        tx: Transaction,
        event_id: str,
        subject: str,
    ) -> bool:
        """Atomically record ``(event_id, subject)`` and return ``True``.

        Return ``True`` when this call inserted a new dedupe row -- the
        caller is now responsible for applying the side effect.

        Return ``False`` when the ``(event_id, subject)`` pair already
        exists -- the caller MUST treat the delivery as a duplicate and
        skip the side effect.

        Implementations must:

        * run the check-and-insert under the caller's ``tx`` so the side
          effect and dedupe row commit/rollback together;
        * rely on the canonical ``(event_id, subject)`` unique constraint,
          not on a SELECT-then-INSERT pair, so concurrent redeliveries
          cannot both insert;
        * not raise on duplicate-row conflict; the semantic is a clean
          ``False`` return.
        """
        ...


def canonical_registry_number(value: Any) -> str | None:
    """Canonical string form of a numeric registry cell, for hashing.

    ``None`` stays ``None`` — "unpriced" is never conflated with ``"0"``.
    Floats go through ``repr`` (shortest round-trip form) so an identical
    value encodes bit-identically on every backend, whatever the driver
    returns it as (``Decimal``, ``float``, ``int`` or ``str``).
    """
    if value is None:
        return None
    if isinstance(value, Decimal):
        if value == value.to_integral_value():
            return str(int(value))
        return repr(float(value))
    number = float(value)
    if number == int(number) and abs(number) < 1e15:
        return str(int(number))
    return repr(number)


def model_registry_snapshot_digest(snapshot: Mapping[str, Any]) -> str:
    """SHA-256 over an :meth:`ModelRegistryRepository.export_snapshot` document.

    Defined once, here, so every backend hashes the export with the same
    canonical encoding (sorted keys, no insignificant whitespace) and the
    digest cannot drift between backends. ``snapshot_digest`` implementations
    call this with their ``export_snapshot`` result rather than building a
    second, independently-encoded payload.
    """
    canonical = json.dumps(snapshot, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class ModelRegistryRepository(ABC):
    """Backend-neutral model registry contract (provider/pricing DB, phase 1.5).

    The registry is the authoritative catalog of ``(provider, model_id)`` rows,
    the per-(model, pricing_model, band) price rows, per-FIELD observations
    with provenance, the operator-owned curated routing layer, the sync audit
    log, and the registry health counters. Every operation below is an
    ``@abstractmethod``: there are no ``NotImplementedError`` defaults, so a
    backend is either fully conformant (``not type(cls).__abstractmethods__``)
    or it does not claim the capability at all and raises
    :class:`ModelRegistryNotSupported` from its class with a named reason.

    Invariants every implementation must honour:

    * **NULL means unpriced.** A price column that is ``None`` is unknown. It
      is never coerced to ``0`` — ``0.0`` means "demonstrably free", which is
      a different fact. ``priced`` filters and the health counters treat
      ``NULL`` and ``0`` as distinct.
    * **Per-field provenance.** ``source`` and ``fetched_at`` are recorded per
      observation (:class:`FieldObservation`), so merging an observation from
      one upstream never stamps a sibling field as fresh.
    * **Price rows are keyed by (provider, model_id, pricing_model, band).**
      ``pricing_model`` is one of :data:`PRICING_MODELS`; ``band`` is one of
      :data:`PRICE_BANDS`. Both round-trip verbatim.
    * **Aliases never collide with real ids.** ``set_alias`` is the only write
      path. Alias IDs are unique per provider. SQLite allows one alias per
      target, while PostgreSQL allows multiple. An alias may not point at
      itself or at another alias (one hop only), and a lookalike id that
      differs only in case/separators is rejected rather than silently
      inserted. ``list_models`` never surfaces alias rows.
    * **Curated routing is versioned and read-only to refresh.**
      ``curated_routing_replace`` bumps the version monotonically; the catalog
      refresh path only ever calls ``curated_routing_get``.
    * **Snapshots are deterministic.** ``export_snapshot`` returns the
      canonical export document (sorted, stable encoding) and
      ``snapshot_digest`` is the hex digest of exactly that document, so two
      registries with the same logical contents hash identically regardless of
      insertion order or backend.
    * **All writes take the caller's ``tx``** so a registry write commits or
      rolls back with the calling operation.

    See ``docs/model-registry-repository.md`` for the full contract.
    """

    backend_name: str = "unknown"

    @abstractmethod
    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        """Insert or update one model row; return ``True`` when it was inserted.

        The ``(provider, model_id)`` pair is the identity. An update refreshes
        ``display_name``/``family``/``capabilities``/``context_window``/
        ``max_output_tokens`` and clears ``deprecated``; it does not touch the
        price columns (those belong to :meth:`upsert_price`) or overwrite
        ``alias_of`` when the incoming value is ``None``.
        """
        ...

    @abstractmethod
    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        """Return models matching ``filters`` in ``(provider, model_id)`` order.

        Ordering is part of the contract: deterministic, backend-independent.
        """
        ...

    @abstractmethod
    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        """Return one model row, or ``None``. Never fabricates a default row."""
        ...

    @abstractmethod
    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        """Register ``alias`` as a pointer to ``target_model_id`` for ``provider``.

        Raises :class:`ValueError` when the alias is unusable, so a caller can
        never half-apply one:

        * ``alias`` equals ``target_model_id`` (an alias may not point at itself);
        * ``target_model_id`` is itself an alias (one hop only);
        * ``alias`` case/separator-insensitively collides with an existing
          model id or alias in the same provider (lookalike pair).

        Re-pointing an existing alias at a new target is allowed.
        """
        ...

    @abstractmethod
    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        """Resolve ``alias`` to the model it points at, or ``None``.

        Resolution is exactly one hop: an alias pointing at another alias is
        rejected at write time, so this never loops. A non-alias id resolves to
        itself when the model exists.
        """
        ...

    @abstractmethod
    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        """Insert or replace one price row keyed by (model, pricing_model, band).

        ``None`` price values are stored as SQL ``NULL`` — never as ``0``.
        """
        ...

    @abstractmethod
    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        """Upsert one per-field observation, replacing any prior value for that field.

        The observation's ``source`` and ``fetched_at`` are stored alongside the
        value and round-trip verbatim.
        """
        ...

    @abstractmethod
    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        """Project the field observations onto the model row; return the row.

        Only fields whose observation ``source`` equals ``authoritative_source``
        (or all fields when it is ``None``) are applied. Fields with no
        observation are left untouched. Returns ``None`` when the model row is
        absent — an observation never creates a model.
        """
        ...

    @abstractmethod
    async def upsert_benchmark(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        benchmark: str,
        score: float,
        source: str,
        fetched_at: str,
    ) -> None:
        """Upsert one (model, benchmark) score with its own provenance."""
        ...

    @abstractmethod
    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        """Return the newest curated routing snapshot, or ``None`` if never set."""
        ...

    @abstractmethod
    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        """Append a new curated snapshot at ``version = previous + 1``.

        The previous snapshots are retained (history is never rewritten). This
        is the ONLY write path to the curated layer; the refresh path takes the
        read-only :meth:`curated_routing_get`.
        """
        ...

    @abstractmethod
    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        """Append one provider-sync audit row. Never mutates prior rows."""
        ...

    @abstractmethod
    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        """Return the canonical, backend-neutral export document for the registry.

        This is the export operation: the returned mapping is the registry's
        logical contents in one deterministic document, and
        :meth:`snapshot_digest` is defined as the SHA-256 of exactly this
        document's canonical encoding (``json.dumps(snapshot, sort_keys=True,
        separators=(",", ":"))``). Implementations therefore build the digest
        from this method rather than hashing independently — an export and its
        digest can never disagree.

        Shape (every key always present, so a consumer never has to guess):

        ``{"models": [...], "prices": [...], "benchmarks": [...],
        "curated_version": int}``

        Determinism is part of the contract, not an implementation detail:

        * ``models`` is sorted by ``(provider, model_id)`` and contains a dict
          per model row with ``provider``, ``model_id``, ``display_name``,
          ``family``, ``context_window``, ``max_output_tokens``,
          ``capabilities`` (sorted list), ``price_in``, ``price_out``,
          ``price_cached``, ``pricing_model``, ``band``, ``available``,
          ``deprecated`` and ``alias_of``;
        * ``prices`` is sorted by
          ``(provider, model_id, pricing_model, band)`` and carries the same
          price scalars per row;
        * ``benchmarks`` is sorted by ``(provider, model_id, benchmark)`` with
          its ``score``;
        * ``curated_version`` is the newest curated version, ``0`` when the
          curated layer was never written;
        * price and score scalars are rendered in their canonical numeric
          string form (``0.0`` -> ``"0"``, ``1.5`` -> ``"1.5"``,
          ``0.000001`` -> ``"1e-06"``) so an identical value encodes identically
          on every backend; ``None`` stays ``None``. The distinction survives:
          an unpriced model exports ``null`` and a free one exports ``"0"``, so
          the two never converge;
        * alias rows (``alias_of`` set) are pointers, not models: they are
          excluded from ``models`` exactly as :meth:`list_models` excludes
          them, so registering an alias never changes an export.
        """
        ...

    @abstractmethod
    async def snapshot_digest(self, tx: Transaction) -> str:
        """Return a stable hex digest over the registry's logical contents.

        Equal to the SHA-256 of :meth:`export_snapshot`'s canonical encoding
        (see that method), so the digest is identical on every backend and in
        every insertion order for the same logical registry.
        """
        ...

    @abstractmethod
    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        """Return registry counters, treating ``NULL`` and ``0`` prices as distinct."""
        ...

    @abstractmethod
    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        """Record a health snapshot (used by the sync worker's liveness probe)."""
        ...


class UnsupportedModelRegistryRepository(ModelRegistryRepository):
    """Base for backends that do not implement the registry yet.

    Every operation raises :class:`ModelRegistryNotSupported` naming the
    backend and ``phase 2``. Nothing here returns ``None``, an empty list, or
    a zero counter: a caller on an unsupported backend must see a raise, never
    a plausible-looking empty result. Subclasses set ``backend_name``; the
    contract suite skips them with exactly that named reason.
    """

    backend_name: str = "unsupported"

    def _unsupported(self, operation: str) -> ModelRegistryNotSupported:
        return ModelRegistryNotSupported(self.backend_name, operation)

    async def upsert_model(self, tx: Transaction, model: ModelRecord) -> bool:
        raise self._unsupported("upsert_model")

    async def list_models(self, tx: Transaction, filters: ModelFilter | None = None) -> list[ModelRecord]:
        raise self._unsupported("list_models")

    async def get_model(self, tx: Transaction, provider: str, model_id: str) -> ModelRecord | None:
        raise self._unsupported("get_model")

    async def set_alias(self, tx: Transaction, provider: str, alias: str, target_model_id: str) -> None:
        raise self._unsupported("set_alias")

    async def resolve_alias(self, tx: Transaction, provider: str, alias: str) -> ModelRecord | None:
        raise self._unsupported("resolve_alias")

    async def upsert_price(self, tx: Transaction, band: PriceBand) -> None:
        raise self._unsupported("upsert_price")

    async def record_field_obs(self, tx: Transaction, obs: FieldObservation) -> None:
        raise self._unsupported("record_field_obs")

    async def merge_fields(
        self,
        tx: Transaction,
        provider: str,
        model_id: str,
        *,
        authoritative_source: str | None = None,
    ) -> ModelRecord | None:
        raise self._unsupported("merge_fields")

    async def upsert_benchmark(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        benchmark: str,
        score: float,
        source: str,
        fetched_at: str,
    ) -> None:
        raise self._unsupported("upsert_benchmark")

    async def curated_routing_get(self, tx: Transaction) -> CuratedRouting | None:
        raise self._unsupported("curated_routing_get")

    async def curated_routing_replace(
        self,
        tx: Transaction,
        *,
        rules: Sequence[Mapping[str, Any]],
        note: str | None = None,
    ) -> CuratedRouting:
        raise self._unsupported("curated_routing_replace")

    async def sync_log_append(self, tx: Transaction, entry: SyncLogEntry) -> None:
        raise self._unsupported("sync_log_append")

    async def export_snapshot(self, tx: Transaction) -> dict[str, Any]:
        raise self._unsupported("export_snapshot")

    async def snapshot_digest(self, tx: Transaction) -> str:
        raise self._unsupported("snapshot_digest")

    async def health_read(self, tx: Transaction) -> ModelRegistryHealth:
        raise self._unsupported("health_read")

    async def health_write(self, tx: Transaction, health: ModelRegistryHealth) -> None:
        raise self._unsupported("health_write")


class ReplicaConsistencyError(ValueError):
    """Raised when a replica read barrier is given an unusable request."""


class ReplicaConsistencyRepository(ABC):
    """Opt-in read-your-writes barrier for hot-standby replica reads.

    A writer on the primary returns the commit LSN (``pg_current_wal_lsn``);
    a reader directed at a replica carries that LSN through
    :meth:`wait_for_commit` before issuing reads. The barrier is OFF unless
    requested: a ``None`` LSN is a no-op returning immediately, and every
    keyword defaults to the primary path (no wait). Other engines return
    immediately; only Postgres waits.
    """

    @abstractmethod
    async def commit_lsn(self, tx: Transaction) -> str | None:
        """LSN of the newest commit visible to this transaction, or None.

        Postgres reads ``pg_current_wal_lsn()`` (the write-ahead position
        the primary has reached, so a replica can wait for it). Other
        engines have no LSN and return None; callers pass the None
        straight into :meth:`wait_for_commit`, which treats it as a
        no-op.
        """
        ...

    @abstractmethod
    async def wait_for_commit(
        self,
        tx: Transaction,
        lsn: str | None,
        *,
        timeout_ms: int | None = None,
    ) -> bool:
        """Block until the backend has replayed ``lsn``, then return True.

        ``lsn`` None returns True immediately (no barrier requested).
        Postgres on a standby waits up to ``timeout_ms`` (None means wait
        without a bound) and returns False on timeout instead of raising,
        so callers can retry against the primary. A Postgres primary is
        already at or beyond its current position and returns True at once.
        Other engines return True without waiting. A malformed non-None LSN
        or negative timeout raises :class:`ReplicaConsistencyError`.
        """
        ...


class UnsupportedReplicaConsistencyRepository(ReplicaConsistencyRepository):
    """No-op barrier for engines without a commit position.

    ``commit_lsn`` returns None and ``wait_for_commit`` returns True at
    once, so replica-directed reads behave exactly like primary reads on
    these engines. Postgres overrides this class with a real barrier.
    """

    async def commit_lsn(self, tx: Transaction) -> str | None:
        return None

    async def wait_for_commit(
        self,
        tx: Transaction,
        lsn: str | None,
        *,
        timeout_ms: int | None = None,
    ) -> bool:
        return True


class ConsultationAuditRepository(ABC):
    """OpenAI-compatible gateway and consultation audit persistence lookups."""

    @abstractmethod
    async def fetch_recommended_model(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float,
        quality_floor: float,
    ) -> tuple[dict[str, Any] | None, list[str]]:
        """Return the best model for ``task_type`` within budget/quality.

        Returns a ``(model, required_caps)`` tuple. ``model`` is a dict with
        keys ``provider``, ``model_id``, ``display_name``, ``cost_per_mtok``
        (average of input+output, or None when either is unknown),
        ``quality_score``, and ``context_window``; or ``None`` when no
        available, non-deprecated model satisfies the constraints.
        ``required_caps`` is the canonical capability list the policy
        applied, for audit/debugging. All backends delegate to
        ``mnemos.core.recommendation.choose_recommended_model`` so the
        selection policy is identical regardless of backend.
        """
        ...

    @abstractmethod
    async def fetch_model_recommendation(
        self,
        tx: Transaction,
        task_type: str,
        cost_budget: float = 10.0,
        quality_floor: float = 0.85,
    ) -> dict[str, Any] | None: ...

    @abstractmethod
    async def lookup_provider_for_model(self, tx: Transaction, model: str) -> str | None: ...

    @abstractmethod
    async def fetch_available_models(self, tx: Transaction) -> list[Row]: ...

    @abstractmethod
    async def fetch_model_provider(self, tx: Transaction, model_id: str) -> str | None:
        """Return the registry provider for ``model_id``, or None if absent.

        Backends that cannot supply a value report ``None`` with a logged
        reason (SQLite, Oracle, DB2, MySQL) — never a fabricated default.
        Postgres is the one backend that raises ``ModelRegistryUnavailable``
        (defined in this module, re-exported by ``mnemos.db.openai_compat_repo``
        for the gateway's historical import path) on a *query failure*,
        preserving the OpenAI-compat gateway's historical 503 mapping.
        Callers that only care about the value must handle both ``None``
        and that exception.
        """
        ...

    # ── model-registry WRITES (daily provider sync; backend-overridable) ───────
    # Non-abstract so existing backends keep instantiating; backends that own a
    # live model_registry (Oracle) override these.
    async def upsert_model(self, tx: Transaction, model: dict[str, Any]) -> bool:
        raise NotImplementedError("upsert_model not implemented for this backend")

    async def mark_models_unavailable(self, tx: Transaction, provider: str, seen_model_ids: Sequence[str]) -> int:
        raise NotImplementedError("mark_models_unavailable not implemented for this backend")

    async def write_model_sync_log(
        self,
        tx: Transaction,
        *,
        provider: str,
        models_found: int,
        added: int,
        updated: int,
        deprecated: int,
        error: str | None,
        duration_ms: int,
    ) -> None:
        raise NotImplementedError("write_model_sync_log not implemented for this backend")

    async def update_arena_score(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        family: str,
        arena_score: float,
        arena_rank: int,
        graeae_weight: float,
    ) -> int:
        raise NotImplementedError("update_arena_score not implemented for this backend")

    # ── model-registry PRICING (KNEMON Step 2: llm_provider_registry.json ingest) ─

    async def upsert_model_pricing(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        price_in: float,
        price_out: float,
        price_cached: float,
    ) -> tuple[int, dict | None]:
        """Upsert price_in/price_out/price_cached/price_updated_at into model_registry.

        Returns (rows_updated, old_prices_dict_or_None). old_prices_dict is None
        when the pricing did not change or the model row was not found.
        """
        raise NotImplementedError("upsert_model_pricing not implemented for this backend")

    async def write_price_history(
        self,
        tx: Transaction,
        *,
        provider: str,
        model_id: str,
        price_in: float,
        price_out: float,
        price_cached: float,
        prices: dict | None = None,
    ) -> None:
        """Write a price_history row for audit trail.

        Called after upsert_model_pricing returns old_prices (prices changed).
        """
        raise NotImplementedError("write_price_history not implemented for this backend")


def _api_key_timestamp(value: Any) -> str | None:
    """Normalise a backend timestamp column to ISO-8601 text.

    The six backends hand the same logical column back in three
    different shapes: ``datetime`` (asyncpg, oracledb, aiomysql), an
    ISO ``str`` (SQLite stores TEXT), or ``None``. Pinning the neutral
    Row to "ISO-8601 string or None" keeps a per-backend
    ``.isoformat()`` branch out of the route handlers.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    isoformat = getattr(value, "isoformat", None)
    return isoformat() if callable(isoformat) else str(value)


def build_api_key_row(
    *,
    key_id: Any,
    user_id: str,
    key_prefix: str | None,
    label: str | None,
    created_at: Any,
    last_used: Any,
    revoked: Any,
) -> Row:
    """Assemble the backend-neutral ``api_keys`` Row.

    Every backend's ``create_api_key`` / ``list_api_keys`` funnels
    through here so six divergent physical schemas surface one shape.
    Column-name divergence is resolved by the caller before it gets
    here: Oracle and Db2 store ``owner_id`` / ``name`` / ``revoked_at``
    where Postgres stores ``user_id`` / ``label`` / ``revoked``.
    """
    return {
        "id": str(key_id),
        "user_id": user_id,
        "key_prefix": key_prefix,
        "label": label,
        "created_at": _api_key_timestamp(created_at),
        "last_used": _api_key_timestamp(last_used),
        "revoked": bool(revoked),
    }


class OAuthRepository(ABC):
    """OAuth provider, identity, and browser-session persistence."""

    @abstractmethod
    async def mcp_get_signing_key(self, tx: Transaction) -> str | None: ...

    @abstractmethod
    async def mcp_save_signing_key(self, tx: Transaction, *, key_id: str, signing_key: str) -> None:
        """Insert a signing key if absent; concurrent first boots retain the first writer."""

    @abstractmethod
    async def mcp_save_client(self, tx: Transaction, row: Row) -> None: ...

    @abstractmethod
    async def mcp_get_client(self, tx: Transaction, client_id: str) -> Row | None: ...

    @abstractmethod
    async def mcp_save_code(self, tx: Transaction, row: Row) -> None: ...

    @abstractmethod
    async def mcp_consume_code(self, tx: Transaction, code: str) -> Row | None:
        """Atomically consume an unexpired, unused PKCE authorization code."""

    @abstractmethod
    async def mcp_save_token(self, tx: Transaction, row: Row) -> None: ...

    @abstractmethod
    async def mcp_rotate_refresh(self, tx: Transaction, token_hash: str, client_id: str, successor: Row) -> str:
        """Return rotated/invalid/reused, serializing the entire refresh family.

        Reuse revokes all active descendants. Revocation and successor insertion
        share the caller's transaction, so insertion failure rolls back both.
        """

    @abstractmethod
    async def list_enabled_providers(self, tx: Transaction) -> list[Row]: ...

    @abstractmethod
    async def get_provider(self, tx: Transaction, name: str) -> Row | None: ...

    @abstractmethod
    async def provision_or_link_user(
        self,
        tx: Transaction,
        *,
        provider: str,
        external_id: str,
        claims: dict[str, Any],
    ) -> tuple[str, str]: ...

    @abstractmethod
    async def create_session(
        self,
        tx: Transaction,
        *,
        session_id: str,
        user_id: str,
        identity_id: str | None,
        expires_at: Any,
        user_agent: str,
        ip_address: str | None,
    ) -> str: ...

    @abstractmethod
    async def revoke_session(self, tx: Transaction, session_id: str) -> bool: ...

    @abstractmethod
    async def revoke_all_sessions(self, tx: Transaction, user_id: str) -> int: ...

    @abstractmethod
    async def get_identity_for_session(self, tx: Transaction, session_id: str) -> Row | None: ...

    @abstractmethod
    async def lookup_api_key(self, tx: Transaction, key_hash: str) -> Row | None:
        """Resolve an API key to its user context (role/namespace/groups).

        Returns a backend-neutral Row carrying ``id``, ``user_id``,
        ``revoked``, ``role``, ``namespace``, and ``group_ids`` (list of
        group ids). Returns ``None`` when no key matches the hash or the
        key has been revoked. Implementations must NOT raise on missing
        rows — the auth path turns ``None`` into a 401.
        """

    @abstractmethod
    async def touch_api_key(self, tx: Transaction, key_id: Any) -> None:
        """Bump the ``last_used`` timestamp on the given api_keys row."""

    @abstractmethod
    async def user_exists(self, tx: Transaction, user_id: str) -> bool:
        """Return True when ``users`` holds a row with this id.

        Backend-neutral existence probe for the admin API-key routes,
        which must 404 on an unknown user before minting a key. It is
        deliberately narrower than a full user read: the six ``users``
        tables do not share a column set (SQLite carries no
        ``display_name``/``email``, MySQL no ``created_at``), but every
        one of them has ``id``.
        """

    @abstractmethod
    async def count_active_api_keys(self, tx: Transaction, user_id: str) -> int:
        """Count this user's non-revoked ``api_keys`` rows.

        "Non-revoked" is spelled differently per backend — Postgres,
        SQLite and MySQL carry a ``revoked`` flag; Oracle and Db2
        record ``revoked_at IS NULL`` instead — so the predicate lives
        in the implementations and the caller just compares the count
        against the per-user cap.
        """

    @abstractmethod
    async def create_api_key(
        self,
        tx: Transaction,
        *,
        user_id: str,
        key_hash: str,
        key_prefix: str,
        label: str | None,
    ) -> Row:
        """Persist a new API key and return its backend-neutral Row.

        The caller generates the secret, hashes it, and derives the
        display prefix. That is the same split ``lookup_api_key``
        already uses — it takes a ``key_hash``, never a raw key — so
        the plaintext secret never reaches the persistence layer and
        each backend is responsible only for storage.

        Returns the Row shape built by :func:`build_api_key_row`:
        ``id`` (str), ``user_id`` (str), ``key_prefix`` (str),
        ``label`` (str | None), ``created_at`` (ISO-8601 str),
        ``last_used`` (ISO-8601 str | None), ``revoked`` (bool).
        """

    @abstractmethod
    async def list_api_keys(self, tx: Transaction, user_id: str) -> list[Row]:
        """Return every API key row for ``user_id``, oldest first.

        Same Row shape as :meth:`create_api_key`. Revoked keys are
        included and flagged rather than filtered, matching the
        pre-existing Postgres listing behaviour.
        """

    @abstractmethod
    async def revoke_api_key(self, tx: Transaction, key_id: Any) -> bool:
        """Soft-delete an API key; return True when a row changed.

        Returns False both for an unknown id and for an
        already-revoked key, so the caller can 404 the two identically
        without a second round-trip.
        """

    @abstractmethod
    async def resolve_active_session(self, tx: Transaction, session_id: str, *, now: Any) -> Row | None:
        """Resolve an oauth_sessions row, validate it is still active.

        Returns the row carrying ``user_id`` and ``identity_id`` for
        valid, non-revoked, non-expired sessions, and updates
        ``last_used_at`` as a side effect (matching the previous
        asyncpg path's behaviour). Returns ``None`` for unknown,
        revoked, or expired sessions. ``now`` is the backend's
        "current timestamp" sentinel — implementations substitute their
        native ``NOW()`` / ``CURRENT_TIMESTAMP`` / sysdate literal so
        the same caller code works on every backend.
        """

    @abstractmethod
    async def gc_expired_sessions(
        self,
        tx: Transaction,
        *,
        now: Any,
        expired_grace: timedelta,
        revoked_grace: timedelta,
    ) -> int:
        """Garbage-collect stale ``oauth_sessions`` rows.

        Deletes rows whose ``expires_at`` is older than ``now - expired_grace``
        or whose ``revoked`` flag is set AND ``revoked_at`` is older than
        ``now - revoked_grace`` (NULL ``revoked_at`` on a revoked row counts as
        very old, so a row revoked without a timestamp is always eligible).
        Returns the count of rows deleted. ``now`` is the backend's "current
        timestamp" sentinel so implementations substitute their native
        ``NOW()`` / ``CURRENT_TIMESTAMP`` / ``SYSTIMESTAMP`` literal and the
        same caller code works on every backend.
        """


class SessionsRepository(ABC):
    """Stateful chat session persistence."""

    @abstractmethod
    async def create_session(
        self,
        tx: Transaction,
        *,
        user_id: str,
        namespace: str,
        model: str,
        initial_context: str | None,
    ) -> Row: ...

    @abstractmethod
    async def get_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> Row | None: ...

    @abstractmethod
    async def list_injected_memory_ids(self, tx: Transaction, session_id: str, limit: int = 10) -> list[str]: ...

    @abstractmethod
    async def add_message(
        self,
        tx: Transaction,
        *,
        session_id: str,
        role: str,
        content: str,
        model: str | None = None,
        tokens_used: int | None = None,
        memories_injected: int | None = None,
    ) -> Any: ...

    @abstractmethod
    async def fetch_provider_history(self, tx: Transaction, session_id: str) -> list[Row]: ...

    @abstractmethod
    async def add_memory_injections(
        self,
        tx: Transaction,
        *,
        session_id: str,
        message_id: Any,
        memory_ids: Sequence[str],
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> None:
        """Record the memories injected for a turn.

        Each row is written by a single fenced ``INSERT ... SELECT`` that
        reads the live session row in the same statement, so the existence
        check and the insert are atomic — a session deleted concurrently
        cannot leave an orphaned injection row. When ``user_id``/``namespace``
        are supplied the fence is scoped to that owner/namespace as well;
        when omitted it is scoped to ``session_id`` alone (backwards
        compatible). A global or scoped miss raises ``SessionNotFound``
        rather than silently inserting zero rows. An empty ``memory_ids``
        is a no-op. The batch is all-or-nothing: a miss raises
        ``SessionNotFound``, which the caller's transaction rolls back,
        undoing any rows already written earlier in the batch.
        """
        ...

    @abstractmethod
    async def update_metrics(
        self,
        tx: Transaction,
        *,
        session_id: str,
        user_id: str,
        namespace: str,
        tokens_used: int,
    ) -> None:
        """Advance the per-turn counters once for a completed turn.

        The update is fenced by ``(session_id, user_id, namespace)``. When no
        live session matches, implementations raise ``SessionNotFound`` rather
        than silently updating zero rows, so a concurrent delete or an
        out-of-scope caller is not reported as a successful turn.
        """
        ...

    @abstractmethod
    async def fetch_history(
        self, tx: Transaction, session_id: str, limit: int, offset: int
    ) -> tuple[list[Row], int]: ...

    @abstractmethod
    async def delete_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> bool: ...


class ConsultationsRepository(ABC):
    """GRAEAE consultation persistence separate from model recommendation audit."""

    @abstractmethod
    async def resolve_tier_lineup(self, tx: Transaction, tier: str) -> list[Row]: ...

    @abstractmethod
    async def resolve_models(self, tx: Transaction, model_ids: Sequence[str]) -> list[Row]: ...

    @abstractmethod
    async def create_consultation_with_audit(
        self,
        tx: Transaction,
        *,
        prompt: str,
        task_type: str,
        consensus_response: str,
        consensus_score: float,
        winning_muse: str | None,
        cost: float,
        latency_ms: int,
        mode: str,
        owner_id: str,
        namespace: str,
        memory_ids: Sequence[str],
        genesis_hash: str,
    ) -> Any: ...

    @abstractmethod
    async def list_audit_log(
        self,
        tx: Transaction,
        *,
        root: bool,
        user_id: str,
        namespace: str | None,
        limit: int,
        offset: int,
    ) -> list[Row]: ...

    @abstractmethod
    async def fetch_audit_chain(
        self,
        tx: Transaction,
        *,
        root: bool,
        user_id: str,
        namespace: str | None,
    ) -> list[Row]: ...

    @abstractmethod
    async def get_consultation(
        self,
        tx: Transaction,
        *,
        consultation_id: str,
        root: bool,
        user_id: str,
        namespace: str | None,
    ) -> Row | None: ...

    @abstractmethod
    async def get_consultation_artifacts(
        self,
        tx: Transaction,
        *,
        consultation_id: str,
        root: bool,
        user_id: str,
        namespace: str | None,
    ) -> tuple[Row | None, list[Row]]: ...

    @abstractmethod
    async def fetch_consultation_full(
        self,
        tx: Transaction,
        consultation_id: str,
        *,
        root: bool = False,
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any] | None:
        """Assemble a verbatim classified view of one GRAEAE consultation.

        Owner-scoped: non-root callers only resolve their own consultations
        (``owner_id == user_id``); an invisible/unknown id returns ``None``.

        Reads the single ``graeae_consultations`` row plus every
        ``graeae_audit_log`` row for that consultation (ordered by
        ``sequence_num``) and materialises them into a structured dict:

            {
              "consultation_id": str,
              "source":   {prompt, context, task_type, mode, created},
              "quorum":   {consensus_score, winning_muse, cost, latency_ms,
                           model_variants, muses: [{provider, model,
                           quality_score, latency_ms}]},
              "synthesis": {text},
              "muses":    [{provider, model, response_text}],
            }

        Returns ``None`` when the consultation id is unknown. CLOB /
        large-text columns are materialised to ``str`` so callers can
        JSON-serialise the result without further unwrapping.
        """
        ...


def peer_flag_is_true(value: Any) -> bool:
    """Read a boolean peer column across every engine's storage type.

    The same flag is stored as ``BOOLEAN`` (Postgres, MariaDB/MySQL
    ``TINYINT(1)``), ``INTEGER`` (SQLite), ``NUMBER(1)`` (Oracle) and
    ``SMALLINT`` (Db2), and a row that predates the column arrives as ``None``
    from a repository whose SELECT does not carry it. All of those mean the
    same thing here: only a truthy value is "yes".

    ``"0"`` and ``""`` are text spellings of false, not truthy strings.
    """
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, (bytes, bytearray)):
        return any(value)
    if isinstance(value, str):
        return value.strip().lower() not in ("", "0", "false", "no", "off")
    return bool(value)


class FederationRepository(ABC):
    """Federation persistence surface."""

    # ── MN-24 / D-MN5: repair rows fenced before the replica fence ────────
    #
    # A replica row damaged by a LOCAL lifecycle sweep (soft-delete,
    # archival, local consolidation) *before* the replica fence shipped can
    # never heal: the receiver's durable sequence fence drops the source's
    # replay before any write. The repair is a one-off, operator-applied
    # cleanup: list the damaged population (dry run), then delete the local
    # copy plus its archive blob, clear the row's receive-state fence and
    # the peer's journal cursors, so the next ordinary sync replays and
    # re-pulls through the normal write path. Rows the source withdrew and
    # consolidations the PEER itself published are never candidates.
    #
    # The default implementations below are no-ops (empty page / 0 rows),
    # like ``compact_journal``: backends that implement the journal override
    # them. Test doubles and backends that do not implement the journal keep
    # the semantics they had before MN-24.

    async def fetch_fenced_damaged_replicas(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        """One keyset page of a peer's locally damaged replica rows.

        Returns rows with ``federation_source = peer_name`` and any of
        ``deleted_at`` / ``archived_at`` / ``consolidated_into`` set, in
        ``id`` order, resumed with ``after_id`` so a repair sweep never
        loads the whole population. Each row carries ``local_id`` (the
        ``fed:<peer>:<remote_id>`` key), ``remote_id`` (derived from the
        key, like ``fetch_parity_page``), the three damage markers, the
        row's ``metadata`` (the peer-consolidation marker lives there) and
        ``withdrawn`` from ``federation_receive_state`` (NULL when the
        receiver holds no fence row at all).
        """
        return []

    async def clear_federation_receive_fence(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        remote_id: str,
    ) -> int:
        """Drop one ``federation_receive_state`` fence row. Returns rows deleted."""
        return 0

    async def clear_federation_peer_cursors(
        self,
        tx: Transaction,
        *,
        peer_id: str,
    ) -> int:
        """Drop every ``federation_peer_cursors`` row for a peer.

        The next sync then has no journal cursor for any filter scope and
        replays from the source, which is what re-pulls rows whose fence
        the repair cleared. Returns rows deleted.
        """
        return 0

    async def delete_federated_archive_blob(
        self,
        tx: Transaction,
        *,
        local_id: str,
    ) -> int:
        """Delete one ``memory_archive`` blob row. Returns rows deleted (0/1).

        The archive table references ``memories(id)`` with
        ``ON DELETE RESTRICT``, so the blob must go before the row it
        shadows. A live row has no blob; deleting nothing is not an error.
        """
        return 0

    async def release_federation_consolidation_targets(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
    ) -> int:
        """Detach same-peer pointers with the same history and audit as a withdrawal."""
        from mnemos.persistence.memory_references import release_peer_references

        return await release_peer_references(tx, local_id, peer_name)

    @abstractmethod
    async def fetch_memory_page(
        self,
        tx: Transaction,
        *,
        updated_after: Any | None = None,
        id_after: str | None = None,
        limit: int = 100,
        include_content_hash: bool = False,
    ) -> list[Row]:
        """Page memories in (updated, id) order for the federation feed.

        ``include_content_hash=True`` (M12 item 4) additionally selects a
        ``content_hash`` column on backends that store one, so
        /v1/federation/digest can bucket on the *stored* hash instead of
        re-hashing content per row. Backends without the column simply omit
        the key; the digest falls back to hashing content.
        """
        ...

    @abstractmethod
    async def create_peer(
        self,
        tx: Transaction,
        *,
        name: str,
        base_url: str,
        auth_token: str,
        namespace_filter: Sequence[str] | None,
        category_filter: Sequence[str] | None,
        enabled: bool,
        sync_interval_secs: int,
        compat_mode: str,
        power_managed: bool = False,
    ) -> Row:
        """Create a peer.

        ``power_managed`` marks a host that is suspended when idle. It only
        changes how an unreachable peer is reported ('sleeping' instead of
        'degraded') and the log level of its state change; it is never a
        reason to contact the host, and nothing here wakes one.
        """
        ...

    @abstractmethod
    async def list_peers(self, tx: Transaction) -> list[Row]: ...

    @abstractmethod
    async def get_peer(self, tx: Transaction, peer_id: str) -> Row | None: ...

    @abstractmethod
    async def update_peer(self, tx: Transaction, peer_id: str, updates: dict[str, Any]) -> Row | None: ...

    @abstractmethod
    async def upsert_peer(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        base_url: str,
        name: str | None = None,
        enabled: bool = True,
    ) -> None: ...

    @abstractmethod
    async def delete_peer(self, tx: Transaction, peer_id: str) -> bool:
        """Remove one peer and every durable sync-state row scoped to it.

        Deleting the ``federation_peers`` row alone leaves the node holding
        state that belongs to a peer that no longer exists: the journal
        cursor that says where the last pull stopped, the receive fence
        that rejects a replayed inbound event, the consolidation
        tombstones and the sync-log rows. The cleanup is therefore one
        transaction that covers BOTH keys of the peer -- the peer ID
        (cursor, sync log) and the peer NAME (receive fence, consolidation
        tombstones) -- because the receive fence is keyed by name: a peer
        re-created under the same name would otherwise inherit the old
        fence and silently reject its own first inbound event.

        Implementations call :meth:`purge_peer_state` for the state and
        then remove the peer row, and they fence a concurrent sync through
        :meth:`lock_peer_for_sync`. Returns True when a peer was removed,
        False when the peer id was unknown.

        Only the peer's SYNC STATE is removed. The replica content rows
        (``memories.federation_source`` = peer name) are content this node
        holds, not sync state: they stay, and a peer registered again under
        the same name re-pulls and updates them.
        """
        ...

    @abstractmethod
    async def purge_peer_state(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        peer_name: str,
    ) -> dict[str, int]:
        """Delete every durable sync-state row scoped to one peer.

        The rows covered are the ones a backend keeps about a peer:

        * ``federation_peer_cursors`` -- keyed by peer ID; where the last
          pull stopped for a filter scope.
        * ``federation_sync_log`` -- keyed by peer ID; the per-pull audit
          rows.
        * ``federation_receive_state`` -- keyed by peer NAME; the inbound
          sequence fence that rejects a replayed event.
        * ``federation_consolidation_tombstones`` -- keyed by peer NAME;
          present only on the backends that keep a side table for them
          (Oracle, Db2). On every other backend consolidation is recorded
          in-place on the row (``memories.consolidated_into``), which is
          replica content, not sync state, so there is no peer-scoped tombstone
          row to delete -- but the key is still returned, as ``0``.

        Every backend returns a dict with the SAME four keys. That makes the
        engines parity-equivalent: an engine that keeps the tombstones as a
        table deletes them; an engine that records them in-place reports
        ``0`` rather than omitting the kind. A caller never has to special-
        case a missing key to know whether consolidation state was cleared.

        Retention policy (explicit): no row scoped to a deleted peer is
        retained. The sync log is peer-scoped, so it goes with the peer --
        which is also what the ``ON DELETE CASCADE`` foreign key already
        does on the backends that declare one, and the explicit delete
        keeps the remaining backends at parity. A retained peer-scoped row
        could be misread as belonging to a future peer that reuses the same
        name, so the audit trail of a removal is the operator's own access
        log, not a leftover row in the database.

        Returns the number of rows removed per state kind -- always all four.
        """
        ...

    @abstractmethod
    async def lock_peer_for_sync(self, tx: Transaction, peer_id: str) -> bool:
        """Fence an in-flight sync against a concurrent peer deletion.

        Returns True when the peer still exists, False when it is gone.
        Where the engine supports one, the implementation takes the peer's
        row lock, so a deletion that is already under way either completed
        before this call (the peer is gone and the caller must not write
        anything) or waits for this transaction to finish and then purges
        whatever this transaction wrote.

        A sync calls this in the same transaction as its replica writes
        and its cursor write. That makes the outcome deterministic: either
        the sync's writes are all purged by the deletion, or the sync sees
        no peer and writes nothing. Neither leaves an orphaned cursor, log
        row or fence behind.
        """
        ...

    @abstractmethod
    async def fetch_sync_log(self, tx: Transaction, peer_id: str, limit: int) -> list[Row]: ...

    @abstractmethod
    async def feed_query(
        self,
        tx: Transaction,
        *,
        since_updated: Any | None,
        since_id: str | None,
        namespaces: Sequence[str],
        categories: Sequence[str],
        limit: int,
        prefer_compressed: bool,
        include_embedding: bool = False,
    ) -> list[Row]:
        """Return federation feed rows.

        A selected journal variant is in ``compressed_content``. The serializer
        masks the original fields before projecting it into the wire body.

        When ``include_embedding=True``, rows additionally include the
        ``embedding`` column (raw vector bytes/list) and ``embedding_model``
        literal column.  Used by the v6.1 F-1 ``copy_embeddings`` flow so
        replicas can ingest pre-computed vectors instead of re-embedding.
        Default ``False`` preserves v6.0 wire format / bandwidth profile.
        See ``docs/v6.1-federation-embeddings-copy.md``.
        """
        ...

    @abstractmethod
    async def get_feed_memory(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        namespaces: Sequence[str],
        categories: Sequence[str],
    ) -> Row | None: ...

    async def compact_journal(self, tx: Transaction, *, older_than_days: int = 30, batch: int | None = None) -> int:
        """F-4: drop superseded federation journal events; return the count.

        Keep the newest published event for each memory and each transition
        out of publication so its previous audience remains available.

        One call removes **at most ``batch``** events inside ``tx`` (the
        backend's default cap when ``None``), so the caller bounds the work
        and the locks of a single transaction. An eligible backlog larger
        than the cap is drained by calling again, or in one operation with
        :meth:`compact_journal_all`. Neither form ever removes the newest
        published event of a memory or an unpublished event, and an
        interruption between calls loses no progress: the remaining events
        are still eligible.

        The default implementation is a no-op returning ``0``; backends that
        implement the journal override it. A backend that does not override it
        keeps its full journal, exactly as before F-4.
        """
        return 0

    def transactional(self, *, isolation: Any | None = None, readonly: bool = False) -> Any:
        """Open a backend-neutral transaction on this repository's backend.

        The default implementation raises: a bare ``FederationRepository``
        (e.g. a test double) has no engine to open one on, and the only
        caller -- :meth:`compact_journal_all` -- must fail loudly rather than
        silently report "nothing to compact". Backends override this to
        delegate to their facade (``self._backend.transactional(...)``), so
        every per-transaction method continues to take the caller's ``tx``
        and never reaches for this seam. Declared here so the ABC owns the
        boundary the draining form depends on, and a backend that forgets to
        wire it trips a clear error at the first drain instead of leaking an
        ``AttributeError`` from the middle of a loop.
        """
        raise NotImplementedError("this federation repository cannot open its own transactions")

    async def compact_journal_all(
        self,
        *,
        older_than_days: int = 30,
        batch: int | None = None,
        max_batches: int | None = None,
    ) -> int:
        """Drain an eligible journal backlog in bounded transactions.

        Composes :meth:`compact_journal` over consecutive transactions and
        returns the total removed, opening each transaction through
        :meth:`transactional`. Stops on the first short batch or after
        ``max_batches`` passes. The default implementation is a no-op
        returning ``0``, matching :meth:`compact_journal`; backends that
        implement the journal override it to delegate to the shared loop.
        A backend that overrides it must also provide a working
        :meth:`transactional`.
        """
        return 0

    @abstractmethod
    async def get_sync_peer(self, tx: Transaction, peer_id: str) -> Row | None: ...

    @abstractmethod
    async def update_peer_schema_check(
        self,
        tx: Transaction,
        peer_id: str,
        peer_version: str | None,
        embed_model: str | None = None,
        embed_dim: int | None = None,
    ) -> None:
        """Record the peer's version and (M12 item 2) embedder fingerprint."""
        ...

    async def record_sync_lag(
        self,
        tx: Transaction,
        peer_id: str,
        *,
        last_cursor_ts: Any | None = None,
        lag_seconds: float | None = None,
        rows_pulled: int | None = None,
        rows_last_sync: int | None = None,
        embedding_status: str | None = None,
    ) -> None:
        """Record per-peer lag/health after a successful sync (M12 item 1).

        Not abstract: the value is telemetry, and a backend that has not been
        taught the columns yet degrades to "no lag samples" rather than
        refusing every sync at runtime.
        """
        return None

    async def record_consecutive_failures(self, tx: Transaction, peer_id: str, value: int) -> None:
        """Set the peer's consecutive-failure counter (M12 item 1)."""
        return None

    @abstractmethod
    async def list_namespace_digest_rows(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        limit: int = 100_000,
    ) -> list[Row]:
        """``[{id, content_hash, updated}]`` for /v1/federation/digest (M12 item 4).

        ``updated`` is the value peers see on the wire (the column the feed
        cursor is built from), not the local-only bookkeeping timestamps, so a
        replica holding the same rows computes the same buckets.
        """
        ...

    @abstractmethod
    async def list_federated_memory_hashes(
        self,
        tx: Transaction,
        *,
        peer_name: str,
        namespace: str | None = None,
    ) -> list[Row]:
        """``[{id, content_hash, updated}]`` for the replica rows we hold.

        ``id`` is the LOCAL id (``fed:<peer>:<remote>``); anti-entropy strips
        the prefix so both sides hash the same id. Used by
        ``mnemos.domain.anti_entropy.build_local_digest``.
        """
        ...

    @abstractmethod
    async def record_schema_abort(
        self,
        tx: Transaction,
        *,
        peer_id: str,
        peer_version: str | None,
        cursor_before: Any,
        error: str,
        is_transient: bool,
    ) -> None: ...

    @abstractmethod
    async def create_sync_log(self, tx: Transaction, peer_id: str, cursor_before: Any) -> Any: ...

    @abstractmethod
    async def finish_sync_log(
        self,
        tx: Transaction,
        *,
        log_id: Any,
        memories_pulled: int,
        memories_new: int,
        memories_updated: int,
        error: str | None,
        cursor_after: Any,
        events_received: int = 0,
        rows_without_embedding: int = 0,
        skipped_deleted: int = 0,
    ) -> None:
        """Close out one sync-log row.

        ``memories_pulled`` counts APPLIED rows (``new_n + upd_n``), not
        wire events: a journal replay emits one wire row per event, so
        counting wire rows inflated ``federation_peers.total_pulled`` on
        every replay (the 4.4 M-against-25 k symptom).

        ``events_received`` keeps the wire count visible separately, and
        ``rows_without_embedding`` records how many of the peer's
        federated rows still have no vector (F-5) so the embedding gap
        is visible. That count is the PER-PEER TOTAL at the time of the
        sync, not a per-sync delta: it covers rows applied by earlier
        syncs too.

        ``skipped_deleted`` is a per-sync DELTA: how many inbound events
        targeted a replica this node has SOFT-DELETED locally, so the
        write was not applied and the replica stayed deleted. It is
        counted rather than swallowed because the row is otherwise
        invisible — a soft-deleted replica is excluded from every read
        path, so the divergence has no other number in the system.
        """
        ...

    @abstractmethod
    async def record_sync_error(self, tx: Transaction, peer_id: str, error: str) -> None: ...

    @abstractmethod
    async def record_sync_success(
        self,
        tx: Transaction,
        peer_id: str,
        cursor: Any,
        total_pulled: int,
    ) -> None:
        """Record a successful sync and clear any sleeping-peer sample."""
        ...

    # ── Sleeping-peer state (docs/federation-sleeping-peers.md) ───────────
    #
    # Some fleet hosts are suspended by a power keeper when idle and woken on
    # demand. To MNEMOS such a peer is simply unreachable, and being
    # unreachable is NOT a fault: it must not raise an ERROR, must not move a
    # failure streak, and must never be answered with a wake packet (MNEMOS
    # has no wake mechanism of any kind — the only outbound contact is the
    # ordinary probe this pass already makes).
    #
    # The two methods below are the durable half of that behaviour. The rest
    # (classification, backoff, wording) is engine-neutral and lives in
    # ``mnemos.domain.federation_peer_state``; nothing about it needs SQL.
    # ``power_managed`` is the per-peer column migration 0081 adds — it changes
    # wording and log level only, never transport or timing.

    @abstractmethod
    async def record_unreachable_peer(
        self,
        tx: Transaction,
        peer_id: str,
        *,
        reason: str,
    ) -> None:
        """Record a pass that could not reach the peer at all.

        The sync-log row is still written by the caller (the pass is
        auditable), but the peer's FAULT surface is deliberately untouched:

        * ``consecutive_failures`` is NOT incremented — an unreachable peer is
          not a failing peer, and a streak that grows every 60 s tick is what
          an operator alert fires on;
        * ``last_error`` / ``last_error_at`` keep whatever the last recorded
          *fault* was. The pass neither sets nor clears them, so
          ``/v1/federation/status``'s ``error_count`` keeps reporting the real
          fault population.

        What IS recorded is the reachability sample itself:
        ``last_unreachable_at`` / ``last_unreachable_reason`` name why and
        when the peer last failed to answer. ``last_sync_at`` is NOT touched —
        it remains the timestamp of the last *successful* sync, and the
        bounded-backoff gate reads ``last_unreachable_at`` for its retry
        timing.
        """
        ...

    @abstractmethod
    async def list_peer_reachability(self, tx: Transaction) -> list[Row]:
        """Every enabled peer's reachability sample, for the backoff gate.

        ``[{id, name, power_managed, sync_interval_secs, last_sync_at,
        last_unreachable_at, last_unreachable_reason}]`` — the columns the
        worker's bounded-backoff gate reads to decide whether a peer may be
        probed again yet. One row per enabled peer, ordered by ``name`` so the
        pass is deterministic across engines.
        """
        ...

    @abstractmethod
    async def count_federated_rows_without_embedding_per_peer(self, tx: Transaction) -> dict[str, int]:
        """Count federated rows with no embedding, keyed by peer name.

        A replica that copied no vectors is FTS-only: vector search
        excludes NULL embeddings, so the corpus silently loses semantic
        recall. This is the per-peer number that
        ``/v1/federation/status`` exposes as ``rows_without_embedding``.
        """
        ...

    # ── F-3: the local-embed queue (the durable backfill for replicas) ────
    #
    # A pulled row lands with ``embedding IS NULL`` unless the peer copied a
    # vector this node could verify. The queue is the PREDICATE itself, not a
    # side table: nothing is held in memory between passes, so a restart
    # simply resumes and the row can never be "lost" between the sync and the
    # worker. The worker (mnemos.domain.federation.local_embed) drains it.

    @abstractmethod
    async def list_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        after_id: str | None = None,
        limit: int = 100,
        peer_name: str | None = None,
    ) -> list[Row]:
        """F-3: list pulled rows still waiting for an embedding.

        Returns the rows the local embedder still owes a vector for, in
        ``id`` order, keyset-paginated by ``after_id`` so a pass can walk the
        whole queue without holding it in memory. Each row carries ``id``,
        ``content``, ``metadata`` (the secret-redaction source) and
        ``content_hash`` (the revision the finished vector is checked against).

        Every backend implements this: the "has no vector" test is
        per-dialect (an inline ``memories.embedding`` column on
        Postgres/Oracle/Db2/MySQL, a ``memory_embeddings`` join table on
        SQLite/MariaDB), so it lives on the backend's repository. A silent
        no-op here would report "nothing to do" forever on the backends that
        inherited it -- the exact failure mode the ABC-first rule exists to
        prevent.
        """
        ...

    @abstractmethod
    async def count_federated_missing_embeddings(
        self,
        tx: Transaction,
        *,
        peer_name: str | None = None,
    ) -> int:
        """F-3: how many pulled rows are still waiting for an embedding.

        The queue depth. ``peer_name`` narrows it to one peer so an
        operator can see WHICH peer lags; ``None`` is the whole queue.

        Implemented on every backend for the same reason as
        :meth:`list_federated_missing_embeddings`.
        """
        ...

    @abstractmethod
    async def list_due_peers(self, tx: Transaction, *, limit: int = 10) -> list[Row]: ...

    @abstractmethod
    @abstractmethod
    async def fetch_federated_memory_marker(self, tx: Transaction, local_id: str) -> Row | None:
        """Lock the row and return federation_remote_updated, deleted_at, id and federation_source.

        MUST NOT filter on ``deleted_at``. This is the receiver's existence
        probe: ``mnemos.domain.federation._store_memories`` uses it to choose
        insert-or-update for an inbound event. Hiding a soft-deleted replica
        here does not skip the write — ``insert_federated_memory`` is
        insert-or-ignore on the primary key, so the write silently lands
        nowhere and the row stays deleted with no counter to say so
        (Postgres/MySQL/Oracle/Db2 used to do exactly that while SQLite did
        not). The probe returns the row whether or not it is deleted, and
        carries ``deleted_at`` so the receiver can count the skip.
        """
        ...

    async def restore_federated_memory_after_local_damage(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
        content: str,
        verbatim_content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        namespace: str,
    ) -> bool:
        """F-3: undo LOCAL lifecycle damage on a replica whose source replayed.

        A replica must never be rewritten by a local sweep, but an older build
        did exactly that (PERSEPHONE archival, ARTEMIS/MORPHEUS consolidation,
        the deletion sweeps), and a receiver's durable sequence fence then
        rejects the source's replay before any write -- so the row could only
        come back from a full re-seed. When a fenced sequence IS replayed, this
        restores the row to the state its source asserts: the source's content
        plus a live, unarchived, unconsolidated lifecycle.

        It is deliberately narrow and idempotent: one conditional UPDATE, only
        on a row that still belongs to ``peer_name``, and only when the row is
        actually damaged -- so a replay of a row the replica already holds
        stays a pure no-op (no second count, no ``updated`` bump that would
        echo back to the peer, and no write at all).

        A soft-deleted row with a deletion log entry stays deleted.

        The default implementation is a no-op returning ``False``; backends
        that can express it override it. A backend that does not override it
        keeps the fence semantics it had before F-3.
        """
        return False

    @abstractmethod
    async def insert_federated_memory(
        self,
        tx: Transaction,
        *,
        local_id: str,
        content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str,
        quality_rating: int,
        namespace: str,
        source_model: str | None,
        source_provider: str | None,
        source_session: str | None,
        source_agent: str | None,
        peer_name: str,
        remote_updated: Any,
    ) -> bool: ...

    @abstractmethod
    async def update_federated_memory_if_newer(
        self,
        tx: Transaction,
        *,
        local_id: str,
        peer_name: str,
        content: str,
        category: str,
        subcategory: str | None,
        metadata_json: str,
        verbatim_content: str,
        quality_rating: int,
        namespace: str,
        remote_updated: Any,
    ) -> bool: ...

    @abstractmethod
    async def apply_consolidation_tombstone(
        self,
        tx: Transaction,
        *,
        local_id: str,
        local_canonical_id: str,
        consolidated_at: Any,
        remote_id: str,
        canonical_remote_id: str,
        peer_name: str,
    ) -> bool: ...

    async def delete_federated_memory(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        """Withdraw a peer's replica, its archive and its references atomically."""
        from mnemos.persistence.memory_references import remove_replica

        deleted, _ = await remove_replica(self, tx, peer_name, memory_id, repair=False)
        return deleted

    async def locked_replica_revision(
        self, tx: Transaction, peer_name: str, memory_id: str,
    ) -> tuple[Any, ...] | None:
        """Identify an exact local replica for comparison across a source lookup."""
        from mnemos.persistence import federation_journal as journal

        local_id = f"fed:{peer_name}:{memory_id}"
        await journal.lock_receive_page(tx, [local_id])
        marker = await self.fetch_federated_memory_marker(tx, local_id)
        if marker is None or marker["id"] != local_id or marker["federation_source"] != peer_name:
            return None
        return (
            marker["federation_remote_updated"], marker["deleted_at"],
            await journal.receive_revision(tx, peer_name, memory_id),
        )

    async def confirm_replica_withdrawal(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        """Record a confirmed source withdrawal at the known revision and remove the exact replica."""
        from mnemos.persistence import federation_journal as journal

        if not peer_name or not memory_id:
            raise ValueError("a peer name and remote memory ID are required")
        local_id = f"fed:{peer_name}:{memory_id}"
        await journal.lock_receive_page(tx, [local_id])
        marker = await self.fetch_federated_memory_marker(tx, local_id)
        if marker is not None and (marker["id"] != local_id or marker["federation_source"] != peer_name):
            raise ValueError(f"replica ownership conflict for {local_id}")
        await journal.record_confirmed_withdrawal(
            tx, peer_name, memory_id, remote_updated=marker["federation_remote_updated"] if marker else None
        )
        return await self.delete_federated_memory(tx, peer_name, memory_id)

    async def reconcile_legacy_receive_group(
        self, tx: Transaction, peer_name: str, original_id: str, checkpoint_id: str, *, remote_ids: Sequence[str] = (),
    ) -> bool:
        """Resolve a legacy comparison group using an operator-verified source inventory."""
        from mnemos.persistence.federation_journal import reconcile_verified_receive_group

        return await reconcile_verified_receive_group(tx, peer_name, original_id, checkpoint_id, remote_ids)

    async def remove_replica_for_repair(self, tx: Transaction, peer_name: str, memory_id: str) -> tuple[int, int]:
        """Remove a damaged replica, detaching only references from that peer."""
        from mnemos.persistence.memory_references import remove_replica

        return await remove_replica(self, tx, peer_name, memory_id, repair=True)

    async def _delete_replica_row(self, tx: Transaction, peer_name: str, memory_id: str) -> int:
        """Delete the locked replica after dependent rows have been handled."""
        raise NotImplementedError

    # ── F-15 parity / reconcile (read-only, keyset-paged) ────────────────

    @abstractmethod
    async def fetch_parity_page(
        self,
        tx: Transaction,
        *,
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        """One keyset page of THIS node's ``fed:<peer>:*`` population.

        Returns ``local_id`` (the ``fed:<peer>:<remote_id>`` key),
        ``remote_id`` (derived from the key, so a receiver and its source
        agree on identity without trusting a column), ``peer_name``,
        ``content_hash`` (NULL when the backend has none stored) and
        ``has_embedding`` (0/1). Ordered by ``local_id`` and resumed with
        ``after_id`` so a parity sweep never loads the whole population.
        """
        ...

    @abstractmethod
    async def fetch_source_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        """One keyset page of the rows a peer is entitled to receive.

        Applies ``eligible_for_federation`` -- the same predicate the live
        feed and the by-id route use -- and returns ``id`` + the stored
        ``content_hash`` (NULL when absent) in ``id`` order. The parity
        report compares this population with a replica's ``fed:*`` rows.
        """
        ...

    @abstractmethod
    async def count_exportable_rows(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
    ) -> int:
        """Count of ``fetch_source_export_keyset_page``'s population."""
        ...

    @abstractmethod
    async def fetch_source_pullable_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        """One keyset page of the rows the source can actually PUBLISH.

        This is the PULLABLE population: the rows the live feed serves and
        the by-id route answers for. It applies ``eligible_for_federation``
        -- the same predicate ``fetch_source_export_keyset_page`` uses --
        so the two pages agree by construction.

        The pair (pullable, CHARON-exportable) is what makes the F-2
        population observable. A row that is CHARON-exportable but NOT
        pullable is exportable by definition and yet has no publishable
        event (the journal triggers only fire for rows whose
        ``federation_source`` IS NULL), so the source's own by-id route
        answers 404 for it and no replica can ever receive it. Reading
        both sets is what lets the parity report say "unreachable"
        (a different bug, with a different fix) instead of "missing" (a
        deficit the reconcile would chase forever).

        Returns ``id`` + the stored ``content_hash`` (NULL when absent) in
        ``id`` order, so a sweep never loads the whole population.
        """
        ...

    @abstractmethod
    async def fetch_source_charon_export_keyset_page(
        self,
        tx: Transaction,
        *,
        namespaces: Sequence[str] = (),
        categories: Sequence[str] = (),
        after_id: str | None = None,
        limit: int = 500,
    ) -> list[Row]:
        """One keyset page of the rows CHARON's export counts.

        CHARON's export predicate (``eligible_for_federation_export``) is
        deliberately WIDER than the feed's (``eligible_for_federation``):
        it has no ``federation_source`` term, so a row that arrived here
        from another peer is exportable by CHARON's definition even though
        the journal never fires for it and the feed can therefore never
        serve it. That difference is the F-2 "exportable but never pulled"
        population -- the rows a replica can never receive, and the rows the
        source's own by-id route answers with a 404.

        The parity report needs BOTH sets to tell those rows apart: an id
        that is exportable but not feed-servable is ``unreachable`` (a
        different bug with a different fix), while an id that IS
        feed-servable but absent from the replica is ``missing`` (the
        deficit reconcile repairs). Comparing the CHARON set against the
        replica without also reading the feed set conflates the two and
        makes reconcile request ids the source can never serve.

        Returns ``id`` + the stored ``content_hash`` (NULL when absent) in
        ``id`` order, so a sweep never loads the whole population.
        """
        ...

    @abstractmethod
    async def redispatch_federation_journal(
        self,
        tx: Transaction,
        *,
        memory_ids: Sequence[str],
    ) -> int:
        """Give an unpublishable change a NEW sequence so it can be served.

        The receiver's fence rejects an event whose sequence it has already
        applied, so a replica that lost a row locally can never re-apply
        the original event. Reconcile appends "serve this id again" to the
        source's own journal, in the source's own clock order -- no schema
        change, no diagnostic-history deletion (the F-4 ledger compaction
        that decides what history to keep is a separate step).

        Returns the number of ids that now have a publishable event.
        """
        ...


class StateRepository(ABC):
    """State key-value persistence surface."""

    @abstractmethod
    async def get(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> Row | None: ...

    @abstractmethod
    async def set(
        self,
        tx: Transaction,
        key: str,
        value: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        expires_at: Any | None = None,
    ) -> Row | None: ...

    @abstractmethod
    async def delete(
        self,
        tx: Transaction,
        key: str,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> bool: ...

    @abstractmethod
    async def list_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Row]: ...

    @abstractmethod
    async def delete_namespace(
        self,
        tx: Transaction,
        *,
        owner_id: str = "default",
        namespace: str = "default",
    ) -> int: ...


class ExportSnapshotRepository(ABC):
    """Resumable cross-request MPF v0.3 export snapshots.

    A snapshot freezes one export's membership (the ordered memory-id list
    plus deletion-log ids and the per-page sidecar document) so pages served
    as independent HTTP requests stay consistent after the opening
    transaction closes. Implementations persist the snapshot document in the
    backend's existing ``state`` key/value table
    (``owner_id="export"``, ``namespace="snapshots"``, key
    ``"export-snapshot:<snapshot_id>"``) with the expiry carried inside the
    JSON value — no new table, no DDL, identical shape on all six engines —
    and expose it through ``Backend.export_snapshots``.

    Lifecycle: :meth:`store_snapshot` writes the document; :meth:`load_snapshot`
    reads it back (returning ``None`` for unknown ids so the route answers
    404); :meth:`delete_snapshot` removes it early; :meth:`purge_expired`
    deletes expired rows and returns their count. Expiry is compared in the
    database where the engine has a reliable now() and in Python as a
    fallback, so the contract holds even on engines whose clock functions
    differ.
    """

    @abstractmethod
    async def store_snapshot(self, tx: Transaction, *, snapshot_id: str, document: str) -> None:
        """Persist one snapshot document under ``snapshot_id`` (upsert)."""
        ...

    @abstractmethod
    async def load_snapshot(self, tx: Transaction, *, snapshot_id: str) -> Row | None:
        """Return the snapshot row for ``snapshot_id``, or ``None``."""
        ...

    @abstractmethod
    async def delete_snapshot(self, tx: Transaction, *, snapshot_id: str) -> bool:
        """Delete one snapshot; return ``True`` when a row was removed."""
        ...

    @abstractmethod
    async def purge_expired(self, tx: Transaction, *, now_iso: str, keep_newest: int) -> int:
        """Delete expired snapshots; return the number removed.

        ``now_iso`` is the caller's UTC instant in ISO-8601. ``keep_newest``
        bounds retention: after expiry deletion, at most ``keep_newest`` live
        rows remain (oldest first by key order).
        """
        ...


class AuditChainRepository(ABC):
    """v6.2 M-2.2.1 per-memory append-only audit chain.

    Backends provide two operations: fetch the latest entry for a
    memory (so the next builder call has prev_entry_id +
    prev_entry_hash) and atomically insert a new entry alongside the
    memory upsert. Sealer worker (mnemos/workers/audit_sealer.py)
    additionally claims unsealed-window entries via SELECT ... FOR
    UPDATE SKIP LOCKED and stamps global_root + global_seq columns.

    Schema reference: db/migrations*/0029_memory_audit_chain.sql +
    0030_memory_audit_roots.sql (shipped at 614d483).

    Implementations are intentionally minimal — the canonical
    bytes/signing/hash logic lives in mnemos/audit/ and is backend-
    agnostic. The backend only persists the bytes.
    """

    @abstractmethod
    async def get_latest_audit_entry(
        self,
        tx: Transaction,
        memory_id: bytes,
    ) -> Row | None:
        """Return the most-recent audit chain row for ``memory_id``.

        Used by the route handler to populate the next entry's
        ``prev_entry_id`` and ``prev_entry_hash``. Returns ``None`` for
        first-write memories. Implementations should ``ORDER BY
        signed_at DESC LIMIT 1`` over the memory_audit_chain table.
        """
        ...

    @abstractmethod
    async def insert_audit_entry(
        self,
        tx: Transaction,
        *,
        entry_id: bytes,
        memory_id: bytes,
        prev_entry_id: bytes | None,
        prev_entry_hash: bytes | None,
        op: str,
        payload_hash: bytes,
        writer_id: str,
        writer_pubkey: bytes,
        signature: bytes,
        signed_at: Any,
        actor: str = "",
    ) -> None:
        """Insert a signed audit entry; commits in the caller's tx so
        the memory UPSERT and the audit entry are atomic.

        ``op`` MUST be one of: ``create``, ``update``, ``delete``,
        ``archive``, ``replicate`` (enforced by CHECK constraint;
        callers usually pass a build_entry() AuditOp Literal).

        ``actor`` names the acting agent (payload version 3); the empty
        string means no signed agent acted. Backends persist it where
        the column exists and read it back on the latest-entry reads so
        verification can rebuild the signed bytes.
        """
        ...

    @abstractmethod
    async def claim_unsealed_window(
        self,
        tx: Transaction,
        *,
        max_window_seconds: int,
        limit: int,
    ) -> list[Row]:
        """Sealer-side: claim the next unsealed window.

        Backends pick rows where ``global_root IS NULL`` AND
        ``signed_at <= now - max_window_seconds``, oldest-first, up
        to ``limit`` entries, using a SKIP-LOCKED row lock so multiple
        sealer instances coexist safely. Caller computes the Merkle
        root + signs it + writes ``memory_audit_roots`` + UPDATEs
        these rows' ``global_root`` + ``global_seq`` in the same tx.
        """
        ...

    @abstractmethod
    async def stamp_window_with_root(
        self,
        tx: Transaction,
        *,
        entry_ids: list[bytes],
        global_root: bytes,
        starting_seq: int,
    ) -> None:
        """Sealer-side: UPDATE memory_audit_chain SET global_root,
        global_seq for the given entry_ids. Order preserved — entry
        at position ``i`` gets ``starting_seq + i``.
        """
        ...

    @abstractmethod
    async def insert_audit_root(
        self,
        tx: Transaction,
        *,
        global_root: bytes,
        window_start: Any,
        window_end: Any,
        entry_count: int,
        root_signature: bytes,
        signer_pubkey: bytes,
        sealed_at: Any,
    ) -> None:
        """Sealer-side: INSERT into memory_audit_roots."""
        ...

    @abstractmethod
    async def get_audit_root(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> Row | None:
        """Fetch the sealed-window record for ``global_root``.

        Read side of :meth:`insert_audit_root`, used by lineage
        verification to check a window's root signature. Returns a row
        with ``global_root``, ``entry_count``, ``root_signature``,
        ``signer_pubkey`` (all binary values as ``bytes``) and
        ``sealed_at``; ``None`` when no window was sealed under that root.
        """
        ...

    @abstractmethod
    async def list_window_entries(
        self,
        tx: Transaction,
        global_root: bytes,
    ) -> list[Row]:
        """Return all entries sealed under ``global_root`` ordered by
        (signed_at, entry_id) -- the SAME order the sealer used to
        compute the Merkle leaves. Critical for the inclusion-proof
        endpoint to reconstruct the tree deterministically.

        Returns ``[]`` when no entries match (root unknown OR
        empty-window seal). Caller treats empty as 404.
        """
        ...

    @abstractmethod
    async def get_audit_entry_by_id(
        self,
        tx: Transaction,
        entry_id: bytes,
    ) -> Row | None:
        """Fetch a single audit entry by its primary-key ``entry_id``.

        Used by the inclusion-proof endpoint to look up the target
        entry without going through ``get_latest_audit_entry`` (which
        scans by memory_id). Returns ``None`` when entry_id is
        unknown. Caller treats None as 404.
        """
        ...

    @abstractmethod
    async def get_chain_stats(self, tx: Transaction) -> dict:
        """Return per-backend audit-chain health snapshot.

        Used by the `/v1/audit/health` endpoint + operator dashboards.
        Returns:
            {
                "total_entries": int,
                "unsealed_count": int,
                "oldest_unsealed_signed_at": str | None,  # ISO 8601
                "sealed_root_count": int,
                "last_sealed_at": str | None,             # ISO 8601
            }
        """
        ...

    async def get_latest_audit_entries_batch(
        self,
        tx: Transaction,
        memory_ids: list[bytes],
    ) -> dict[bytes, Row]:
        """Batch version of ``get_latest_audit_entry`` for N memories.

        Default fallback impl serially calls
        ``get_latest_audit_entry`` per id; backends override with a
        single SQL query (typically `WHERE memory_id = ANY(...)` +
        window function or a CTE picking the max signed_at per
        memory_id). The federation-feed audit-head piggyback hot-path
        is the canonical caller -- N+1 audit reads otherwise.

        Returns a dict keyed by ``memory_id`` for entries that have
        any audit history; absent keys mean no audit entries for
        that memory_id.
        """
        result: dict[bytes, Row] = {}
        for mid in memory_ids:
            row = await self.get_latest_audit_entry(tx, mid)
            if row is not None:
                result[mid] = row
        return result


class AclRepository(ABC):
    """Per-principal memory ACL escape hatch — the ``memory_acl`` table.

    A grant widens *read* visibility on top of a memory's own UNIX mode
    bits: it lets a second group or a named user see a memory they would
    not otherwise reach. The read predicate (see
    ``mnemos.core.visibility`` / the per-backend renderers) honors these
    rows via an EXISTS disjunct on every multi-user backend. This
    repository is the *management* surface for those rows.

    ``principal`` is a typed string ``'user:<id>'`` or ``'group:<id>'``;
    ``perm`` is a Unix-style bitmask (read=4, write=2). Only multi-user
    backends advertise ``ACL_CAPABILITY`` — SQLite (single-user laptop
    tier) omits it and the route degrades to 503.

    Authorization (who may grant/revoke) is enforced at the route layer,
    not here: the SQL contract is principal-agnostic so callers stay
    responsible for the owner/root/group-admin gate.
    """

    @abstractmethod
    async def grant_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
        perm: int,
        granted_by: str | None,
    ) -> Row:
        """Insert or update a grant. Upserts on (memory_id, principal).

        Returns the resulting row. Implementations MUST treat a repeat
        grant to the same principal as an idempotent update of ``perm``
        / ``granted_by`` (ON CONFLICT / MERGE), never a duplicate-key
        error.
        """
        ...

    @abstractmethod
    async def revoke_acl(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        principal: str,
    ) -> bool:
        """Delete a grant. Returns True if a row was removed, else False
        (so the route can 404 a revoke of a non-existent grant)."""
        ...

    @abstractmethod
    async def list_acl(self, tx: Transaction, memory_id: str) -> list[Row]:
        """Return all grants for ``memory_id`` ordered by principal.

        Rows carry ``principal``, ``perm``, ``granted_by``, and the
        creation timestamp. Returns ``[]`` when the memory has no
        grants (the common case)."""
        ...

    @abstractmethod
    async def is_group_admin(
        self,
        tx: Transaction,
        *,
        user_id: str,
        group_id: str,
    ) -> bool:
        """True if ``user_id`` is a delegated admin of ``group_id``.

        Backs the group-admin tier of the ACL-management authz gate:
        a non-owner who is ``is_admin`` of the memory's ``group_id`` may
        grant/revoke on memories in that group. Reads
        ``user_groups.is_admin`` for the (user, group) edge; returns
        ``False`` when no membership row exists."""
        ...


class AgentIdentityRepository(ABC):
    """Signed agent identity and replay-nonce persistence (§ 3.3).

    One row per enrolled agent in ``agent_identities`` carries the public
    key only — the server never generates or stores a private key (§ 3.1) —
    plus the principal the agent acts for, the enrollment provenance, the
    optional scope narrowing, the key version, and the revocation instant.
    A second table, ``agent_nonces``, carries one row per recorded nonce
    keyed by ``(agent_id, nonce)``; the row's existence IS the replay
    decision (§ 3.4).

    Every method runs inside the caller's :class:`Transaction` and never
    reads the clock: every timestamp and every key-material argument is
    supplied by the caller, so the same call replays to the same stored
    state on every engine and the contract tests can pin exact instants.
    Implementations raise the typed errors above — never a driver exception
    — so the auth path can map every failure to the generic 401 (§ 3.10)
    without knowing which engine ran the statement.

    Idempotency is per method and stated in each docstring: a call that Hive,
    the admin API, or a retry can re-run either repeats cleanly (revoke,
    prune, record_nonce) or raises the typed duplicate (:meth:`enroll`,
    :meth:`rotate`). Ordering, bounds, and duplicate-key behavior are part
    of the contract, not caller hygiene.

    Input typing is part of the contract, not caller hygiene. Every argument
    is accepted only as the exact ``str`` / ``bytes`` / ``int`` type named in
    its signature — a subclass, a ``bool`` where an ``int`` is asked for, a
    generator with a raising hook, and any other shape is refused with
    :class:`AgentIdentityInvalid`. No bare ``TypeError``, ``ValueError`` or
    ``RuntimeError`` escapes a repository method on any engine.

    Timestamps are one canonical form everywhere (design § 3.3
    clarification 7): ``YYYY-MM-DDTHH:MM:SS.ffffffZ``, UTC only, ASCII
    digits, fixed precision. A required instant refuses ``None``. One form is
    what makes a text comparison of two stored instants a correct instant
    comparison on all six engines, which the expiry gate, the prune sweep and
    the page cursor all depend on.

    .. note:: Engine notes an SQL implementation must honor

       These statements are part of the contract, not advice. Each names the
       behavior an engine's SQL can and cannot produce, so a later job cannot
       satisfy the contract with a clause its engine does not have.

       * **MySQL / MariaDB — no ``RETURNING``.** Neither engine supports a
         ``RETURNING`` clause, so the first-creation write cannot read the
         stored row back from the insert. Use
         ``INSERT ... ON DUPLICATE KEY UPDATE <pk> = <pk>`` (a no-op update on
         the primary key) and then either read the row back by primary key in
         the same transaction, or map the duplicate signal from the
         no-op/no-change result. ``INSERT IGNORE`` is NOT acceptable: it
         downgrades every ignored error to a warning, so a duplicate key is
         indistinguishable from a foreign-key violation, a data-truncation or
         any other ignored condition, and the repository would report a
         duplicate where the caller passed a bad value. A duplicate must be a
         :class:`AgentIdentityDuplicate` and every other constraint violation
         must stay a distinct typed error.
       * **Oracle / Db2 — duplicate-key mapping.** Both engines signal a
         unique-constraint violation as a driver error code, not as a row
         count: ORA-00001 and Db2 SQLSTATE 23505 / SQLCODE -803. The
         implementation must translate exactly that code to
         :class:`AgentIdentityDuplicate` and let every other code surface as
         its own typed error. A blanket ``except IntegrityError`` mapping
         would report a duplicate for a not-null violation.
       * **Rows changed vs rows matched — the idempotent ``revoke`` bool.**
         Postgres and Oracle report rows MATCHED by an UPDATE; MySQL/MariaDB
         report rows CHANGED unless ``CLIENT_FOUND_ROWS`` is set, and Db2
         reports rows affected. Reading a driver row count for the ``revoke``
         result would therefore answer differently per engine for the same
         stored state. The contract defines the result as the STATE AFTER THE
         CALL (see :meth:`revoke`), so an implementation derives it from the
         read-back state and never from a row count.
       * **Collation of the stored identifier columns.** ``user_id``,
         ``owner_id``, ``enrolled_by``, ``rotated_by`` and ``label`` are
         matched and compared exactly. Several engine collations
         (``utf8mb4_unicode_ci`` on MySQL/MariaDB, ``NLS_COMP=LINGUISTIC`` on
         Oracle) are case- and trailing-space-insensitive, which would make
         two distinct principals the same row and would compare ``'alice'``
         with ``'Alice '``. The contract REFUSES that: an implementation must
         compare with an explicit binary / case-sensitive comparison so the
         stored bytes and the matched bytes are the same, and the enrollment
         path rejects a trailing space so a value that could be padded by a
         collation is never stored. ``agent_id`` is lowercase-only by the § 3.1
         shape, so a case-insensitive collation cannot collide two valid ids —
         but the refusal above is what keeps it true on every engine.
       * **Paging.** ``list_agent_identities`` pages by keyset cursor, not by
         offset (see its docstring). An offset page is unstable under
         concurrent inserts on every engine, and the canonical timestamp form
         is what makes the cursor's text comparison an instant comparison.
    """

    @abstractmethod
    async def enroll(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        user_id: str,
        public_key: bytes,
        label: str | None,
        scopes: Sequence[str] | None,
        created_at: str,
        expires_at: str | None,
        owner_id: str,
        enrolled_by: str,
        max_active: int,
        possession_proof: bytes | None = None,
    ) -> AgentIdentityRecord:
        """Create one agent identity and return its record.

        Atomicity: the per-principal cap check and the insert are ONE
        critical section under the caller's transaction. The cap is never a
        separate count-then-write: 200 racing enrollments against a principal
        with ``max_active = N`` produce exactly ``N`` winners and
        ``200 - N`` :class:`AgentIdentityCapExceeded`, on every engine.

        Duplicate-key behavior: an ``agent_id`` that already exists — enrolled,
        revoked, or expired — raises :class:`AgentIdentityDuplicate`. A
        revoked id is never reused (§ 3.1); re-enrolling needs a new id. The
        method is NOT idempotent: a retry of a lost first enrollment sees the
        duplicate and must not overwrite the stored key.

        ``scopes`` distinguishes two different answers and the
        implementation must keep them distinct: ``None`` means "unset — the
        identity carries the default rights" and is stored as ``None``;
        ``()`` means "explicitly narrowed to no rights" and is stored as the
        empty tuple. An empty scope list is NEVER read as all rights (§ 3.1).
        The signature types ``scopes`` as ``Sequence[str]``, but the
        validator accepts ONLY an exact ``list`` or ``tuple``: every
        unordered or one-shot iterable (set, frozenset, dict, dict views,
        iterators, generators) and ``str``/``bytes`` is refused with
        :class:`AgentIdentityInvalid`, because their order is not the
        caller's stated order. The argument length is bounded by
        :data:`AGENT_IDENTITY_MAX_SCOPES` (the bound runs before duplicate
        collapse), duplicate entries collapse to the first occurrence, and
        a passed ``list`` mutated after the call cannot change the stored
        scopes: the boundary copies the argument at the call.

        ``possession_proof`` is the signature by the new private key over the
        canonical bytes of the enrollment request (§ 3.1). The route verifies
        it before calling. The repository's recording obligation is the
        boolean :attr:`AgentIdentityRecord.proof_recorded` flag — True when a
        non-empty proof was presented, False otherwise — NOT the signature
        bytes: the proof is verified at the route and never stored, so the
        record carries the fact that a proof accompanied the enrollment and
        the public key only. A present proof must be exactly ``bytes`` within
        :data:`AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES`.

        ``max_active`` is the per-principal cap for this enrollment and must
        be an ``int`` of at least 1.

        The cap counts identities active at the NEW identity's ``created_at``
        under the same injected-instant definition
        :meth:`count_active_agent_identities` uses: an identity counts as
        active when its ``revoked_at`` is ``None`` or later than
        ``created_at`` and its ``expires_at`` is ``None`` or not earlier than
        ``created_at``. An identity whose expiry passed before ``created_at``
        therefore does NOT consume a slot — the cap and the active count are
        one definition, so a principal at its cap by expiry still enrolls.

        Raises: :class:`AgentIdentityInvalid` (malformed field),
        :class:`AgentIdentityDuplicate` (id already enrolled),
        :class:`AgentIdentityCapExceeded` (principal at its cap).
        """
        ...

    @abstractmethod
    async def get_agent_identity(self, tx: Transaction, agent_id: str) -> AgentIdentityRecord | None:
        """Return the identity for ``agent_id``, or ``None``.

        Idempotent read. Returns the record regardless of revocation or
        expiry — the auth path decides what a revoked or expired identity
        means (§ 3.5); this layer only reports what is stored. An unknown id
        is ``None``, never an error, so the caller can answer the generic 401
        without a second round-trip.

        A caller that gets a record here must still refuse it when
        :attr:`AgentIdentityRecord.revoked`, :attr:`AgentIdentityRecord.superseded`
        or ``expires_at`` says so; resolution is not authorization (§ 3.7).

        Raises: :class:`AgentIdentityInvalid` (malformed ``agent_id``, or any
        type other than exact ``str``).
        """
        ...

    @abstractmethod
    async def get_agent_identity_by_key_id(self, tx: Transaction, key_id: str) -> AgentIdentityRecord | None:
        """Return the identity whose ``key_id`` matches, or ``None``.

        ``key_id`` is ``"<agent_id>:v<key_version>"`` (:attr:`AgentIdentityRecord.key_id`).
        Resolves the current generation AND the superseded generations the
        implementation retains. Every record this method returns is
        authoritative about its own state: a superseded generation carries
        its ``superseded_at`` instant, and a revoked identity's retained
        generations all carry ``revoked_at`` — a past key id therefore never
        reads as a live key.

        The key id has ONE canonical spelling: the version digits carry no
        leading zero (``'agent-a:v1'``, never ``'agent-a:v01'`` or
        ``'agent-a:v0000000001'``). A non-canonical spelling is refused with
        :class:`AgentIdentityInvalid` rather than normalized or resolved, so
        exactly one text resolves one key on every engine — a second spelling
        would be a second name for the same stored row and an alias surface.

        Idempotent read; an unknown key id is ``None``. Used by a verifier
        that needs to name the exact key generation a signature was made
        under (§ 3.7). The verifier MUST then refuse the request when the
        record is superseded or revoked: resolving a key id names the key,
        it does not authorize the request.

        Raises: :class:`AgentIdentityInvalid` (malformed ``key_id``, a
        non-canonical version spelling, or any type other than exact ``str``).
        """
        ...

    @abstractmethod
    async def list_agent_identities(
        self,
        tx: Transaction,
        user_id: str,
        *,
        after: tuple[str, str] | None = None,
        limit: int = 100,
    ) -> list[AgentIdentityRecord]:
        """Return one bounded, stably-ordered page of a principal's identities.

        Ordering: ``created_at`` ascending, ties broken by ``agent_id``
        ascending — a total order, because ``agent_id`` is unique. Paging is
        by KEYSET, not by offset: pass the cursor ``after=(created_at,
        agent_id)`` of the last row of the previous page and the next page
        starts strictly after it. An offset page is not stable under
        concurrent inserts (a row inserted before the current page shifts
        every later row by one, so a row is either skipped or repeated); the
        keyset cursor is stable by construction, and the canonical timestamp
        form is what makes the text comparison of ``created_at`` an instant
        comparison. ``after=None`` starts at the beginning.

        Bounds: ``limit`` must be an ``int`` of at least 0 and at most
        :data:`AGENT_IDENTITY_LIST_MAX_LIMIT`; a larger or negative value
        raises :class:`AgentIdentityInvalid` rather than being clamped, so a
        page never silently differs in size from the request. ``after`` must
        be an exact two-element ``(str, str)`` tuple or list of
        canonical-timestamp / agent-id text, or ``None``.

        Revoked and expired identities are included and flagged rather than
        filtered, matching the API-key listing behavior.

        Idempotent read. Raises: :class:`AgentIdentityInvalid` (a negative or
        wrongly-typed bound, a malformed cursor).

        Collation note for the SQL engines: ``user_id`` is matched exactly.
        The contract REFUSES trailing-space and case variants rather than
        normalizing them — the enrollment path stores what the caller wrote,
        and a case- or space-insensitive engine collation would make two
        distinct principals the same listing. An implementation whose column
        collation is case- or space-insensitive must compare with an
        explicit binary/case-sensitive comparison so the stored value and the
        matched value are the same bytes.
        """
        ...

    @abstractmethod
    async def count_active_agent_identities(self, tx: Transaction, user_id: str, *, now: str) -> int:
        """Count this principal's non-revoked, non-expired identities at ``now``.

        ``now`` is REQUIRED and is an injected instant, never a clock read:
        the same call with the same arguments returns the same count on every
        engine, which is what makes the per-principal cap testable. An
        identity counts as active when it is not revoked AT ``now`` and its
        ``expires_at`` is ``None`` or not earlier than ``now``: a revocation
        stamped after ``now`` does not count against the identity at ``now``,
        exactly as an expiry stamped after ``now`` does not. The comparison
        is text on the canonical form, which is instant order.

        Idempotent read. Raises: :class:`AgentIdentityInvalid` (a malformed
        or wrongly-typed ``user_id`` or ``now``).
        """
        ...

    @abstractmethod
    async def revoke(self, tx: Transaction, agent_id: str, *, revoked_at: str) -> bool:
        """Record the revocation instant; return whether THIS call changed it.

        Atomicity: one fenced update under the caller's transaction, applied
        to the current generation AND to every retained superseded generation
        of the same identity — a retained predecessor must never read as a
        live key after the identity it belongs to is revoked (§ 3.7).

        Return value: the result is "did THIS call change the revocation
        state", not a rows-affected count and not "is it revoked after".
        ``True`` means this call changed the revocation state: it either
        recorded the first revocation, or moved an already-revoked identity
        to an EARLIER stamp (see below). ``False`` means this call changed
        nothing: an unknown id, or an identity already revoked AT OR BEFORE
        the stamp this call carries. Defining it this way is deliberate: the
        engines disagree about what an UPDATE reports (Postgres and Oracle
        count matched rows, MySQL/MariaDB report changed rows and are off by
        default for ``CLIENT_FOUND_ROWS``, Db2 reports affected rows), so a
        rows-affected reading would make the same call answer differently per
        engine. An implementation that needs the "did anything change" signal
        for logging must derive it from the read-back state, never from a
        driver row count.

        Scheduled revocation can be made immediate. A revocation stamped in
        the future is a SCHEDULED revocation: it does not take effect until
        its own instant. An operator can make it immediate by revoking again
        with an EARLIER stamp: a later ``revoke`` whose ``revoked_at`` is
        earlier than the stored ``revoked_at`` moves the revocation earlier
        and returns ``True``. A later ``revoke`` whose ``revoked_at`` is NOT
        earlier than the stored stamp (a repeat, or a later stamp) returns
        ``False`` and changes nothing — the revocation is never moved later.
        The history records and any rotate successor carry the new earlier
        stamp consistently, and :meth:`count_active_agent_identities` follows
        the moved stamp.

        A revocation stamp may not be earlier than the latest rotation
        instant of the chain — the maximum of the chain's retained
        generations' ``superseded_at`` instants (each is the instant that
        generation stopped being current, i.e. a rotation instant). Such a
        revoke returns ``False`` and changes nothing; it is NOT a typed
        error, matching the unknown-id and already-revoked answers. The
        reason is the documented consequence of moving a revocation earlier:
        a stamp earlier than a rotation that already happened would place
        the revocation BEFORE that rotation, and moving a revocation earlier
        retroactively invalidates the nonces accepted AFTER the new stamp —
        a nonce accepted at an instant after the new stamp would be refused
        on replay at that same instant, because the revocation now reads as
        effective from the earlier stamp. (Replay safety is unchanged either
        way: a replay always returns ``first_seen=False`` — the nonce row
        exists and is never stored twice — what the move changes is only
        whether the REVOCATION gate reads the nonce's acceptance instant as
        revoked.) A stamp AT or AFTER the latest rotation instant is
        accepted and may move the revocation earlier, as above.

        Idempotency: repeating the revoke of an already-revoked identity with
        the same or a later stamp returns ``False`` rather than raising, so
        an admin retry and a concurrent revocation converge. An unknown id
        also returns ``False`` — the caller 404s both identically without a
        second round-trip, exactly like :meth:`OAuthRepository.revoke_api_key`.

        ``revoked_at`` is a REQUIRED caller argument; the repository never
        reads the clock. It must not precede the identity's ``created_at``:
        that check fires BEFORE the rotation floor above (a stamp before
        creation is typed :class:`AgentIdentityInvalid`; a stamp at or after
        creation but earlier than the latest rotation instant is the floor's
        ``False``). The two rules never conflict — a stamp before creation
        necessarily precedes every rotation of the chain — so a stamp before
        creation is never allowed to move the revocation.
        Raises: :class:`AgentIdentityInvalid` (malformed id, a missing or
        malformed timestamp, or a revocation that precedes creation).
        """
        ...

    @abstractmethod
    async def rotate(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        public_key: bytes,
        rotated_at: str,
        rotated_by: str,
        possession_proof: bytes,
        expected_key_version: int,
        expires_at: str | None = None,
        scopes: Sequence[str] | None = None,
        label: str | None = None,
    ) -> AgentIdentityRecord:
        """Swap the stored public key under the same ``agent_id`` (§ 3.7).

        Atomicity: the key swap, the version bump and the ``expected_key_version``
        fence are one critical section; the old key stops verifying
        immediately and the private key never transits the server.

        Chain integrity: ``key_version`` is bumped by one and ``rotated_from``
        records the predecessor's ``key_id``, so the rotation chain is
        walkable back to the first enrollment. The predecessor generation is
        marked ``superseded_at = rotated_at`` and is retained. A revocation
        that is already effective at ``rotated_at`` is REFUSED, not carried
        over: a revoked identity raises :class:`AgentIdentityRevoked`, and an
        expired one raises :class:`AgentIdentityExpired`. The revocation gate
        is relative to ``rotated_at`` — the same injected-instant definition
        :meth:`count_active_agent_identities` uses: an identity is revoked
        only once its ``revoked_at`` is not later than ``rotated_at``, so a
        revocation stamped after ``rotated_at`` does not block the rotation.
        A revocation stamped after ``rotated_at`` is a SCHEDULED revocation:
        it is CARRIED to the successor record (the successor's ``revoked_at``
        is that same scheduled instant), because a rotation that does not
        block the revocation must not erase it — the revocation was recorded
        against the identity, and every gate keeps its relative definition, so
        the carried revocation still takes effect only at its own instant.
        ``enrolled_by`` keeps the ORIGINAL enroller across every rotation; the
        principal that performed THIS rotation is recorded separately as
        ``rotated_by``.

        Possession proof: ``possession_proof`` is REQUIRED, exactly like
        enrollment (§ 3.1) — a rotation without a proof of possession of the
        new private key is not a rotation the server may accept. The route
        verifies it; the repository records the boolean
        :attr:`AgentIdentityRecord.proof_recorded` flag from it and never
        stores the bytes.

        Same-key refusal: rotating onto the public key already stored raises
        :class:`AgentIdentityInvalid`. A rotation that changes nothing bumps
        the version and invalidates the key that was in fact in use, which is
        never what the caller meant.

        Retry fence: ``expected_key_version`` is the ``key_version`` the
        caller read before it built this request. It is checked inside the
        same critical section as the write:

        * an EXACT retry whose result is already stored — the same
          ``expected_key_version`` whose successor is the current generation
          with a matching ``rotated_from`` and public key — returns the
          EXISTING successor record, unchanged, and does not bump again;
        * any other mismatch raises :class:`AgentIdentityConflict`, so a
          rotation built on a generation another caller already rotated
          cannot silently drop that rotation.

        ``scopes`` and ``label`` inherit the previous generation when the
        argument is ``None``; an explicit ``()`` clears the scopes to no
        rights and an explicit label replaces the previous one. ``expires_at``
        behaves the same way: ``None`` keeps the previous expiry. The
        ``scopes`` signature types the argument as ``Sequence[str]``, but the
        validator accepts ONLY an exact ``list`` or ``tuple`` — every
        unordered or one-shot iterable and ``str``/``bytes`` is refused with
        :class:`AgentIdentityInvalid`, the same boundary ``enroll`` uses —
        and the argument length is bounded by
        :data:`AGENT_IDENTITY_MAX_SCOPES` before duplicate collapse; a
        passed ``list`` mutated after the call cannot change the stored
        scopes, because the boundary copies the argument at the call.

        Raises: :class:`AgentIdentityInvalid` (a malformed field, a rotation
        onto the same key), :class:`AgentIdentityNotFound` (unknown id),
        :class:`AgentIdentityRevoked`, :class:`AgentIdentityExpired`,
        :class:`AgentIdentityConflict` (fence mismatch),
        :class:`AgentIdentityCapExceeded` (the key history is at its bound).
        """
        ...

    @abstractmethod
    async def record_nonce(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        nonce: str,
        first_seen_at: str,
        expires_at: str,
    ) -> AgentNonceRecordResult:
        """Atomically record a nonce and report first use (§ 3.4).

        The agent must be ENROLLED and NOT REVOKED at ``first_seen_at``: a
        nonce recorded for an unknown or revoked identity would be a row the
        auth path can never reach, and would let one caller fill another's
        nonce budget. Both are refused with :class:`AgentIdentityNotFound` /
        :class:`AgentIdentityRevoked` rather than relying on a foreign key,
        because a foreign key alone would surface as a driver error and this
        contract promises typed errors only.

        The revocation gate is relative to ``first_seen_at``, the same
        injected-instant definition :meth:`count_active_agent_identities`
        uses: an identity counts as revoked only once its ``revoked_at`` is
        not later than ``first_seen_at``. A revocation stamped after
        ``first_seen_at`` therefore does NOT block this call — the nonce is
        recorded for a request the auth path would have accepted at that
        instant — exactly as an identity revoked at ``T3`` still counts as
        active at ``now < T3``.

        Atomicity: the check-and-insert is one statement under the caller's
        transaction, relying on the ``(agent_id, nonce)`` primary key — never
        a SELECT-then-INSERT pair — so two concurrent writers cannot both
        claim first use. Exactly one wins; the loser sees ``first_seen``
        ``False``.

        Idempotency: repeating the same nonce returns ``first_seen=False``
        with the existing record — a replay is detected, never stored twice
        and never treated as a failure of the request itself. On engines
        without a native upsert-conflict read the implementation follows the
        lost-claim pattern: insert first, treat a duplicate-key error as
        "already seen".

        The nonce row is written in its own short transaction that commits
        before the route handler runs, so a handler rollback cannot make a
        consumed nonce replayable.

        The per-agent nonce bound is PER AGENT, not global: one agent's flood
        exhausts its own budget and raises
        :class:`AgentIdentityCapExceeded` for that agent only, so it can
        never make another agent's ``record_nonce`` fail.

        Raises: :class:`AgentIdentityInvalid` (malformed id, nonce, or
        timestamps), :class:`AgentIdentityNotFound` (never enrolled),
        :class:`AgentIdentityRevoked`, :class:`AgentIdentityCapExceeded` (the
        agent's nonce budget is exhausted).
        """
        ...

    @abstractmethod
    async def prune_nonces(
        self,
        tx: Transaction,
        *,
        older_than: str,
        limit: int,
        now: str | None = None,
    ) -> int:
        """Delete nonce records that EXPIRED before ``older_than``; return the count.

        Atomicity: a single bounded delete under the caller's transaction.

        The time bound is ``expires_at``, never ``first_seen_at`` (design
        § 3.3): a nonce row is deleted only once its ``expires_at`` is
        earlier than ``older_than``, because ``expires_at`` is the instant
        after which the row can no longer be replayed at all (§ 3.2 step 5
        rejects the request first). Deleting by ``first_seen_at`` would delete
        rows that are still live — and the very same nonce text would then be
        a first use again, which reopens the replay window. A row whose
        ``expires_at`` EQUALS ``older_than`` is KEPT: the bound is strict, and
        the nonce is still inside its replay window at that instant.

        The bound must not lie about the past: ``older_than`` may not be
        later than ``now``. A sweep bound in the future would delete rows
        that are still inside their replay window (the retention worker's
        clock is the authority on what "expired" means, and a bound ahead of
        it is a caller defect), so it is refused with
        :class:`AgentIdentityInvalid` — error code ``prune_in_future`` —
        rather than deleting live nonces. ``now`` is the injected instant the
        sweep is measured against: an optional caller argument that DEFAULTS
        to the repository's own clock reading. The repository never reads the
        clock for any stored value, but the sweep's own bound check is the
        one place a clock reading is allowed, and passing ``now`` explicitly
        keeps the sweep fully deterministic for the contract tests. An
        injected ``now`` may NEVER be later than the repository's own clock
        reading: a future ``now`` with a future ``older_than`` would delete
        rows still inside their replay window — the same ``prune_in_future``
        defect the default clock path refuses — so it is refused with
        :class:`AgentIdentityInvalid` (error code ``prune_in_future``) too.
        Every engine honors the same rule: an ``older_than`` later than
        ``now``, and a ``now`` later than the repository clock, are typed
        refusals on every engine.

        Idempotency: repeating the prune with the same ``older_than`` deletes
        nothing the second time and returns ``0`` — the sweep is safe to re-run
        by the retention worker. Bounds: ``limit`` must be an ``int`` of at
        least 0 and at most :data:`AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT`; a
        caller may sweep in several calls. A ``limit`` above the ceiling or a
        negative ``limit`` both raise :class:`AgentIdentityInvalid` rather
        than being clamped: a bound above the ceiling is a request the store
        cannot bound, and a negative bound has no sensible zero-removal
        reading here (it would silently turn a sweep request into a no-op).
        ``older_than`` is a REQUIRED caller argument in the canonical form.

        Raises: :class:`AgentIdentityInvalid` (a negative or wrongly-typed
        ``limit``, a missing/malformed ``older_than``, a malformed ``now``,
        an ``older_than`` later than ``now``, or a ``now`` later than the
        repository clock reading — all with code ``prune_in_future``).
        """
        ...


class CompressionQueueRepository(ABC):
    """v3.1 distillation/compression work queue — backend-agnostic.

    GAP 1 of job 019e7049: the queue + worker-pool claim were written
    directly against asyncpg/Postgres (``workers/distillation.py``
    imports ``asyncpg``; ``domain/compression/worker_contest.py`` runs
    raw ``FOR UPDATE SKIP LOCKED``; ``domain/admin_lifecycle_repo.py``
    enqueue is asyncpg-only). On Oracle the admin enqueue routes 503 and
    the contest never drains. This ABC moves the queue mechanics behind
    the persistence surface so every hive backend (Postgres, Oracle,
    DB2, MySQL) runs the contest with an IDENTICAL schema + feature set
    (architectural law mem_1780005765033). SQLite implements it for
    ABC-completeness only — not a hive target.

    The six primitives below are the SQL-level contract. Worker-side
    orchestration (asyncpg pool management, infra-retry connection
    resets) stays in the worker layer and is rewired to call these
    primitives in CHILD C.

    Schema reference (canonical): db/migrations_v3_1_compression.sql
    (Postgres) + db/migrations_oracle/0040_memory_compression_queue_parity.sql.
    Columns: id, memory_id, owner_id, reason, status, priority,
    scoring_profile, attempts, enqueued_at, started_at, finished_at,
    error.

    Concurrency contract: ``dequeue`` and ``sweep_stale`` MUST claim
    rows with a SKIP-LOCKED row lock so multiple contest workers
    coexist without double-processing. Backends without SKIP LOCKED
    (SQLite) serialise via a single-writer transaction
    (``BEGIN IMMEDIATE``) instead.

    GRAEAE consult 1c3e8a7f (athena/hephaestus/metis).
    """

    @abstractmethod
    async def enqueue_compression(
        self,
        tx: Transaction,
        *,
        memory_ids: list[str],
        reason: str,
        priority: int,
        scoring_profile: str,
    ) -> list[str]:
        """Enqueue specific memories for compression.

        Skips ids that don't resolve to a live (non-deleted) memory;
        resolves each row's ``owner_id`` from ``memories`` and inserts a
        ``pending`` queue row. Returns the list of memory_ids that were
        actually enqueued (subset of ``memory_ids``). ``reason`` is one
        of ``on_write|manual|scheduled|reprocess``; ``scoring_profile``
        is ``balanced|quality_first|speed_first|custom`` (CHECK-enforced).
        Queue-row ids are DB-default generated (the INSERT omits ``id`` on
        every backend, matching PG's ``gen_random_uuid()`` default).
        """
        ...

    @abstractmethod
    async def enqueue_all_compression(
        self,
        tx: Transaction,
        *,
        reason: str,
        priority: int,
        scoring_profile: str,
        category: str | None,
        only_uncompressed: bool,
        limit: int,
    ) -> int:
        """Bulk-enqueue eligible memories, longest-content-first.

        Selects live memories (optionally filtered by ``category`` and,
        when ``only_uncompressed``, those with no row in
        ``memory_compressed_variants``), ordered by content length DESC,
        capped at ``limit``, and inserts a ``pending`` queue row for
        each in a single set-based statement. Returns the number of rows
        enqueued.
        """
        ...

    @abstractmethod
    async def dequeue_compression(
        self,
        tx: Transaction,
        *,
        limit: int,
    ) -> list[Row]:
        """Atomically claim the next ``limit`` pending tasks.

        Selects ``status = 'pending'`` rows ordered by ``priority DESC,
        enqueued_at`` under a SKIP-LOCKED row lock, flips them to
        ``running`` (stamping ``started_at`` and incrementing
        ``attempts``) in the same statement/transaction, and returns the
        claimed rows with at least ``id, memory_id, owner_id, reason,
        scoring_profile, attempts``. Returns ``[]`` when the queue is
        empty or all candidates are locked by peers.
        """
        ...

    @abstractmethod
    async def mark_compression_done(
        self,
        tx: Transaction,
        *,
        queue_id: str,
    ) -> None:
        """Mark a claimed task ``done`` (sets finished_at, clears error)."""
        ...

    @abstractmethod
    async def mark_compression_failed(
        self,
        tx: Transaction,
        *,
        queue_id: str,
        error: str,
    ) -> None:
        """Mark a claimed task ``failed`` (sets finished_at + error)."""
        ...

    @abstractmethod
    async def sweep_stale_compression(
        self,
        tx: Transaction,
        *,
        stale_threshold_secs: int,
        max_attempts: int,
    ) -> int:
        """Reclaim ``running`` rows stranded past ``stale_threshold_secs``.

        Claims stale rows under SKIP-LOCKED and applies the
        terminalization rules (identical on every backend):

        * ``attempts >= max_attempts`` AND ``error`` is a recorded
          content/contest failure (NOT NULL and not an ``infra_retry:``
          breadcrumb) → mark ``failed``.
        * ``attempts >= max_attempts`` but ``error`` is NULL or an
          ``infra_retry:`` breadcrumb → reset to ``pending`` AND
          decrement ``attempts`` (the wedged-pool path: don't
          terminalize a content-OK row from pure infra pressure).
        * ``attempts < max_attempts`` → reset to ``pending`` (next
          dequeue retries), attempts preserved.

        Returns the number of rows reclaimed/terminalized.
        """
        ...

    @abstractmethod
    async def get_queue_stats(self, tx: Transaction) -> dict[str, int]:
        """Return the v3.5 stats snapshot the distillation worker logs.

        Returns a backend-neutral dict with exactly these keys
        (callers / log format depend on the exact names — don't drop
        or rename any):

        * ``total`` — total rows in ``memory_compression_queue``.
        * ``pending`` — rows whose ``status = 'pending'``.
        * ``running`` — rows whose ``status = 'running'``.
        * ``done`` — rows whose ``status = 'done'``.
        * ``failed`` — rows whose ``status = 'failed'``.
        * ``variants`` — total rows in ``memory_compressed_variants``
          (non-negative int; a missing variants table reports ``0``).

          This field is a **monitoring depth number** consumed by the
          distillation worker's ``log_stats()`` every 30s; it is NOT
          the F-15 admin-route variant count. A missing table is
          indistinguishable from an empty one for monitoring purposes
          (the worker logs the number unconditionally and has no
          null/reason shape), so the snapshot clamps the helper's
          ``-1`` absence sentinel to ``0``. The §0b "never a
          fabricated zero" rule applies to fields the **admin route**
          cannot supply — that is ``get_compressed_variants_count``
          (below), which carries the ``-1`` sentinel and which the
          route maps to ``null`` + reason. Do not confuse the two:
          the snapshot's ``variants`` field and the ABC count are
          different fields with different contracts.

        Implementations MUST compute the status counts and the variant
        count in a single round-trip pair (or one query that joins
        both counts) — the distillation worker calls this every
        ``CHECK_INTERVAL`` (30s) and the prior raw-SQL path issued
        two round-trips per call. Backends without ``FOR UPDATE`` /
        row-locking concerns (SQLite) may compute both counts in a
        single SELECT against two tables; backends that need a
        transaction wrapper for atomicity (Postgres, Oracle, MySQL)
        can issue two SELECTs inside the supplied ``tx``.
        """
        ...

    @abstractmethod
    async def get_compressed_variants_count(self, tx: Transaction) -> int:
        """Return the row count of ``memory_compressed_variants``.

        F-15 read-only introspection surface: the admin compression
        status route reports the variant count through this method so
        the route calls the ABC rather than hand-rolled SQL. MUST be a
        read-only aggregate — the route that exposes it is documented
        as read-only and MUST NOT mutate anything.

        A backend that cannot supply the count (e.g. the
        ``memory_compressed_variants`` table is absent on a pre-v3.1
        schema) MUST return ``-1`` rather than fabricating a zero: a
        fabricated zero is indistinguishable from "compression has
        never run", which is the exact ambiguity F-03/F-15 exist to
        close. The route maps ``-1`` to ``null`` with a reason.
        """
        ...

    async def get_compression_queue_status(self, tx: Transaction) -> dict:
        """F-15 read-only compression introspection bundle.

        Returns a backend-neutral dict with exactly two keys:

        * ``"queue"`` — the ``get_queue_stats`` snapshot (total /
          pending / running / done / failed / variants).
        * ``"variant_count"`` — the
          ``get_compressed_variants_count`` result; ``-1`` when the
          backend cannot supply the count (the route maps that to
          ``null`` with a reason — never a fabricated zero).

        Both values are plain aggregates read inside the supplied
        read transaction. MUST NOT mutate anything and MUST NOT call
        the enqueue primitives — the admin status route that exposes
        this is documented read-only, and calling the enqueue routes
        from an introspection endpoint is the exact defect this method
        exists to avoid (backlog F-15).

        The default implementation delegates to the two ABC
        primitives. Backends with a genuinely cheaper combined
        round-trip may override this and return the same two keys —
        the contract is the shape, not the query plan.
        """
        queue_stats = await self.get_queue_stats(tx)
        variant_count = await self.get_compressed_variants_count(tx)
        return {"queue": queue_stats, "variant_count": variant_count}


class MorpheusRepository(ABC):
    """v3.3 MORPHEUS run lifecycle and phase persistence — backend-agnostic.

    Item 11a of the 12-item ABC migration: the run-lifecycle functions
    (``begin_run`` / ``set_phase`` / ``update_counters`` /
    ``increment_extract_counters`` / ``finish_run`` / ``fail_run`` /
    ``sweep_orphan_runs`` / ``rollback_run``) used to live in
    ``mnemos/domain/morpheus/runner.py`` as raw ``asyncpg.Pool``-typed
    module-level functions. Every hive backend (Postgres, SQLite, MySQL,
    MariaDB, Oracle, Db2) was drifting on its ``morpheus_runs`` schema —
    Postgres's canonical shape (split across migrations_v3_3_morpheus.sql
    + namespace + consolidate + extract) had 19 columns; the other
    backends were stubs or early-iteration shapes (``run_type`` /
    ``metrics`` on Oracle/DB2; the SQLite stub even used ``status
    DEFAULT 'pending'`` which isn't a valid value in the Postgres
    CHECK constraint).

    This ABC moves every run-lifecycle SQL operation behind the
    persistence surface so the runner calls ``backend.morpheus.<method>
    (tx, ...)`` instead of raw ``pool.acquire()`` and the schema is
    canonical on every backend.

    Schema reference (canonical): ``db/migrations_v3_3_morpheus.sql``
    + ``migrations_v3_3_morpheus_namespace.sql`` +
    ``migrations_v4_2_morpheus_consolidate.sql`` +
    ``migrations_v4_2_morpheus_extract.sql`` (Postgres). The other
    backends were retconned in item 11a's
    ``0061c_morpheus_runs_parity.sql`` (Oracle/DB2) /
    ``migrations_v6_3_morpheus_runs_parity_sqlite.sql`` /
    ``0061c_morpheus_runs_parity_mysql.sql`` /
    ``0061c_morpheus_runs_parity_mariadb.sql`` files.

    Concurrency contract: ``sweep_orphan_runs`` and ``rollback_run``
    open the supplied ``tx`` and the SQL inside MUST keep the entire
    rollback in a single transaction — partial rollback (some
    memories deleted, some triples still pointing at the run) would
    leave the corpus inconsistent. The Postgres multi-CTE pattern is
    decomposed into portable sequential statements on backends that
    don't support writable CTEs feeding an UPDATE.

    JSON-operator contract: ``rollback_run`` touches ``memories.metadata``
    to delete the ``pre_consolidate_permission_mode`` key Postgres
    wrote during the CONSOLIDATE phase. Postgres uses JSONB operators
    (``metadata->>$1``, ``? $1``, ``COALESCE(metadata, '{}'::jsonb) - $1``);
    each backend translates these to its own JSON dialect
    (MySQL/MariaDB: ``JSON_EXTRACT`` / ``JSON_CONTAINS_PATH`` /
    ``JSON_REMOVE``; SQLite: ``json_extract`` + ``json_remove``;
    Oracle 26ai: ``JSON_VALUE`` / ``JSON_EXISTS`` +
    ``JSON_TRANSFORM``/read-modify-write; Db2: read-modify-write
    because Db2 has no native JSON update function in ORA-compat
    mode). Read-modify-write is acceptable on the read-modify-write
    fallbacks because ``rollback_run`` is an admin path, not a hot
    loop.

    Item 11c moves the CONSOLIDATE, SYNTHESISE, and EXTRACT phase SQL
    behind this surface.  The orchestration layer deliberately retains
    summary/triple generation: provider calls MUST happen outside database
    transactions.  Repository methods therefore expose short transactional
    load/store operations around those calls.  A successful EXTRACT store
    atomically claims the source memory, clears its retry row, records the
    run-memory association, inserts all triples, and increments run counters.

    CONSOLIDATE preserves the rollback audit contract above exactly: before
    changing ``permission_mode`` it writes the original value under
    ``pre_consolidate_permission_mode``.  A row is claimed only while it is not
    consolidated, so the recorded value is always the mode it has then; an
    earlier value under the key is replaced.  Native
    JSON dialects are backend-owned (Postgres JSONB, SQLite JSON1,
    MySQL/MariaDB JSON functions); Oracle and Db2 may use the established
    read-modify-write fallback while holding the supplied transaction.
    """

    @abstractmethod
    async def begin_run(
        self,
        tx: Transaction,
        *,
        triggered_by: str,
        window_hours: int,
        cluster_min_size: int,
        config: dict | None,
        namespace: str | None,
    ) -> str:
        """Open a new ``morpheus_runs`` row and return its id as a string.

        Caller is responsible for advancing the row through phases via
        :meth:`set_phase` and finalising via :meth:`finish_run` (or
        :meth:`fail_run` on exception). The row is created with
        ``status='running'`` so an inspector polling ``/v1/morpheus/runs``
        sees the dream in flight. ``namespace`` set scopes the run to
        memories with that ``namespace`` value; NULL means "all namespaces"
        (the default).
        """
        ...

    @abstractmethod
    async def set_phase(self, tx: Transaction, run_id: str, phase: str) -> None:
        """Stamp ``morpheus_runs.phase`` with the current phase name."""
        ...

    @abstractmethod
    async def update_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        memories_scanned: int | None = None,
        clusters_found: int | None = None,
        summaries_created: int | None = None,
        memories_consolidated: int | None = None,
        clusters_consolidated: int | None = None,
        triples_extracted: int | None = None,
        memories_processed_for_extraction: int | None = None,
    ) -> None:
        """Bump a subset of counters on ``morpheus_runs``.

        Only the kwargs explicitly passed are written — the partial-update
        semantic matches the original ``runner.update_counters`` shape so
        phase functions can update one counter at a time without
        overwriting the rest.
        """
        ...

    @abstractmethod
    async def increment_extract_counters(
        self,
        tx: Transaction,
        run_id: str,
        *,
        triples_extracted: int,
        memories_processed: int,
    ) -> None:
        """Increment the extract counters by the per-memory deltas.

        Used by the EXTRACT phase as each source memory commits — the
        counter accumulates rather than replacing, matching the prior
        runner-side ``COALESCE(..., 0) + $n`` pattern.
        """
        ...

    @abstractmethod
    async def finish_run(self, tx: Transaction, run_id: str) -> None:
        """Mark the run ``status='success'`` and stamp ``finished_at``."""
        ...

    @abstractmethod
    async def fail_run(self, tx: Transaction, run_id: str, error: str) -> None:
        """Mark the run ``status='failed'`` and stamp ``finished_at + error``."""
        ...

    @abstractmethod
    async def sweep_orphan_runs(
        self,
        tx: Transaction,
        *,
        threshold_hours: float,
    ) -> list[Row]:
        """Fail ``morpheus_runs`` rows stranded in ``status='running'``.

        Marks every ``running`` row whose ``started_at`` is older than
        ``threshold_hours`` ago as ``failed`` with a synthetic
        ``orphan_timeout_sweep`` error. Returns the list of reclaimed
        rows with ``id`` and ``started_at`` so callers can log each
        reclaimed run's timestamp. Mirrors the compression worker
        contest stale-running sweep — best-effort reclaim path for
        workers/API triggers that crashed after opening a run row but
        before any terminal status.
        """
        ...

    @abstractmethod
    async def rollback_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        requested_by: str,
    ) -> tuple[int, int]:
        """Undo every memory mutation tagged with this run.

        Returns ``(memories_deleted, run_rows_updated)``. Synthesised
        rows (those with ``provenance='morpheus_local'``) are deleted;
        consolidated originals are restored in place from the metadata
        audit key (``pre_consolidate_permission_mode``) the CONSOLIDATE
        phase wrote; KG triples tagged with the run are removed; the
        ``memories.triples_extracted_at`` mark is cleared on affected
        memories; and the ``morpheus_runs`` row is flipped to
        ``status='rolled_back'``. The full sequence runs inside the
        supplied ``tx`` so a partial rollback cannot leak.

        ``memories.metadata`` is touched to delete the
        ``pre_consolidate_permission_mode`` key — each backend
        translates the Postgres JSONB operators to its own dialect
        (MySQL ``JSON_REMOVE``, SQLite ``json_remove``, Oracle
        ``JSON_TRANSFORM``/read-modify-write, Db2 read-modify-write).
        """
        ...

    @abstractmethod
    async def fetch_cluster_candidates(
        self,
        tx: Transaction,
        *,
        run_id: str,
        max_input_count: int,
    ) -> ClusterCandidateRow | None:
        """Return the run-window config + candidate memories for CLUSTER phase.

        Item 11b of the 12-item ABC migration: ``phase_cluster`` was a
        raw-asyncpg blob that depended on Postgres-specific pgvector
        ``embedding::text`` casting, ``IS DISTINCT FROM`` (Oracle/DB2
        dialect mismatch), and Postgres ``jsonb_build_object`` merge.
        This method bundles all three backend-specific concerns behind
        the ABC so the runner only sees plain Python types.

        Returns :class:`ClusterCandidateRow` — the run's
        ``cluster_min_size``, ``window_started_at``, ``window_ended_at``,
        ``namespace``, and an ordered list of ``(memory_id, embedding)``
        tuples ready for online cosine clustering. Embeddings are
        pre-materialised to ``list[float]`` using each backend's own
        convention (Postgres: ``embedding::text`` parse; SQLite: the
        ``_parse_embedding`` helper on the joined ``memory_embeddings``
        TEXT; MySQL/MariaDB: ``FROM_VECTOR(m.embedding)`` JSON
        ``json.loads``; Oracle 26ai: the ``array.array('f', ...)``
        ``oracledb`` returns for ``VECTOR`` columns converted via
        ``list(...)``; Db2: same shape via ``ibm_db``).

        Returns ``None`` if the run row does not exist — matches the
        pre-11b runner's ``run_row is None`` early-exit contract.

        Order is by ``memories.created ASC`` so the single-pass online
        clustering walks the corpus in chronological order, identical
        to the pre-11b path.

        The candidate eligibility predicate
        (``provenance IS DISTINCT FROM 'morpheus_local'`` +
        ``morpheus_run_id IS NULL`` + ``embedding IS NOT NULL`` +
        :func:`eligible_for_morpheus` + optional namespace filter) is
        the responsibility of the impl — the runner doesn't repeat it.
        Each backend translates ``IS DISTINCT FROM`` to its own
        dialect (Oracle/DB2 fall back to ``NOT (provenance = ... OR
        provenance IS NULL)`` style; MySQL/MariaDB use ``<=>``;
        SQLite/Postgres use ``IS DISTINCT FROM`` directly).
        """
        ...

    @abstractmethod
    async def replay_scan_count(
        self,
        tx: Transaction,
        *,
        run_id: str,
    ) -> int:
        """Count memories eligible for the run's REPLAY window.

        Item 11d of the 12-item ABC migration: ``phase_replay`` only
        needs one scalar count; it does not read embeddings or any other
        vector-specific column.  The implementation joins the run row to
        obtain its inclusive ``window_started_at`` / ``window_ended_at``
        bounds and namespace, then applies the canonical MORPHEUS
        eligibility predicate.

        Returns zero for a missing run, matching ``COUNT(*)`` semantics.
        Implementations own their placeholder syntax and the portable
        spelling of the provenance exclusion: Postgres/SQLite support
        ``IS DISTINCT FROM``; MySQL/MariaDB use ``<=>``; Oracle/Db2 use
        explicit equality plus ``IS NULL``.
        """
        ...

    @abstractmethod
    async def merge_run_config(
        self,
        tx: Transaction,
        run_id: str,
        *,
        patch: dict[str, Any],
    ) -> None:
        """Merge ``patch`` keys into ``morpheus_runs.config``.

        Item 11b of the 12-item ABC migration: ``phase_cluster`` writes
        the survived cluster payload to
        ``morpheus_runs.config["clusters"]`` so ``phase_synthesise``
        can consume it via :func:`_parse_run_config` without a
        separate table. The original runner used Postgres-specific
        ``config || jsonb_build_object('clusters', $2::jsonb)``;
        every other backend either lacks JSONB merge entirely (Oracle
        26ai / Db2) or has a different dialect (MySQL ``JSON_SET``,
        SQLite ``json_set``).

        Every backend uses the safer Python-side read-modify-write
        pattern (item 11a's ``rollback_run`` already established this
        approach for the metadata JSONB translation): ``SELECT config
        FROM morpheus_runs``, ``json.loads`` it, merge ``patch`` keys,
        ``json.dumps``, ``UPDATE morpheus_runs SET config = :new``.
        The read+write lives inside the supplied ``tx`` so a partial
        write cannot leak.

        Postgres MAY still use its native ``||`` operator if it is
        faster on a hot path — every other backend uses RMW because
        its native merge dialect is either absent or surprising
        (Oracle ``JSON_MERGEPATCH`` rejects path expressions as bind
        variables — same ORA-40454 that Oracle's ``rollback_run``
        step-4 worked around; Db2 has no JSON update function in
        ORA-compat mode; MySQL/MariaDB's ``JSON_MERGE_PATCH`` is
        whole-document-level and would clobber sibling keys, hence RMW
        on those too).
        """
        ...

    @abstractmethod
    async def phase_consolidate(
        self,
        tx: Transaction,
        *,
        run_id: str,
        consolidated_permission_mode: int,
    ) -> "MorpheusConsolidationResult | None":
        """Apply the run's persisted cluster payload to live memories.

        Returns ``None`` when the run row does not exist.  Otherwise returns
        stable counts that include rows this same run consolidated earlier,
        making a retry idempotent.  Canonical selection is highest
        ``recall_count``, then earliest ``created``, then lexical memory id.

        The full phase runs in the supplied transaction so concurrent phase
        attempts cannot split canonical selection from member updates.
        Implementations must preserve the rollback metadata key contract
        documented on the class.
        """
        ...

    @abstractmethod
    async def phase_synthesise_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
    ) -> "tuple[int, list[MorpheusSynthesisCluster]] | None":
        """Load the run's ``cluster_min_size`` plus visible member rows for
        each persisted cluster.

        Returns ``None`` for a missing run and ``(cluster_min_size, [])``
        for a run with no usable clusters. The ``cluster_min_size`` is
        read from ``morpheus_runs`` in the same SELECT that pulls
        ``config`` — it is logged by ``phase_synthesise`` for audit
        purposes (it is NOT re-applied after the F01 (b5ca7829)
        per-(owner_id, namespace) partition: the cluster already passed
        the size check at CLUSTER time, and the partition is purely a
        privacy scoping).

        Array membership is backend-specific: Postgres uses
        ``ANY(text[])``; SQLite/MySQL-family/Oracle/Db2 expand bound
        ``IN`` placeholders. The returned Python values let provider
        work happen after this read transaction closes.
        """
        ...

    @abstractmethod
    async def phase_synthesise_store(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        content: str,
        category: str | None,
        owner_id: str,
        namespace: str,
        run_id: str,
        source_memory_ids: Sequence[str],
        metadata: Mapping[str, Any],
    ) -> None:
        """Insert one append-only ``morpheus_local`` summary memory."""
        ...

    @abstractmethod
    async def phase_extract_load(
        self,
        tx: Transaction,
        *,
        run_id: str,
        min_chars: int,
        max_input_count: int,
    ) -> "MorpheusExtractBatch | None":
        """Load run config and retryable EXTRACT candidates.

        Candidates are ordered by ``created, id`` and bounded by
        ``max_input_count``.  Dead-letter rows are excluded.  Returns ``None``
        when the run does not exist; provider calls consume the materialised
        batch outside the transaction.
        """
        ...

    @abstractmethod
    async def phase_extract_failure(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        max_failures: int,
        error: str,
    ) -> "MorpheusExtractFailure | None":
        """Lock a still-pending source and upsert its retry/dead-letter row.

        Returns ``None`` if another worker already processed the source.
        Postgres/SQLite use ``ON CONFLICT``; MySQL/MariaDB use
        ``ON DUPLICATE KEY``; Oracle/Db2 use ``MERGE``.  Lock + upsert must be
        one transaction so concurrent failures cannot lose an attempt.
        """
        ...

    @abstractmethod
    async def phase_extract_store(
        self,
        tx: Transaction,
        *,
        run_id: str,
        candidate: "MorpheusExtractCandidate",
        triples: Sequence[tuple[str, str, str, str, float]],
    ) -> bool:
        """Atomically mark one source processed and persist its triples.

        ``triples`` entries are ``(id, subject, predicate, object,
        confidence)``.  Returns ``False`` if another worker won the
        ``triples_extracted_at IS NULL`` claim.  On ``True``, failure cleanup,
        run-memory upsert, triple inserts, and counter increments commit with
        that claim.
        """
        ...

    # ── Queued execution (lease-based) ─────────────────────────────────
    #
    # The queue contract is orchestrated by
    # :mod:`mnemos.persistence.morpheus_queue`; each backend supplies the
    # dialect-specific statements below inside the caller's ``tx``.
    # ``supports_queue`` is the single capability flag: a backend that can
    # claim a run can serve the queue, and the API gate reads only it.

    #: Whether this engine implements the queued-execution methods below.
    #: An engine that sets it implements every method in this section. An
    #: engine that does not inherits the refusing bodies here, so a facade
    #: without the queue can still be constructed; its calls answer
    #: :class:`MorpheusQueueUnavailable` and the API maps that to 503.
    supports_queue: bool = False

    def _queue_unsupported(self) -> NoReturn:
        raise MorpheusQueueUnavailable(f"{type(self).__name__} does not serve the queued MORPHEUS contract")

    async def list_outstanding_runs(self, tx: Transaction) -> Sequence["OutstandingRun"]:
        """Return every unfinished run row admission has to consider.

        Each entry carries the run id, its namespace (``None`` when the run
        covers all namespaces) and the already-parsed ``durable_queue``
        flag. "Unfinished" is the engine's own notion of a live run row
        (``status = 'running'`` on every engine today), so a terminated run
        never consumes an admission slot.

        MUST run inside the caller's write transaction: ``admit_run``
        decides on this set and inserts into it in the same unit of work,
        and the promise that two admissions cannot both pass the limit
        rests on nothing changing between the read and the insert.
        """
        self._queue_unsupported()

    async def fetch_run(self, tx: Transaction, run_id: str) -> Row | None:
        """Return one run row in the canonical column shape, or ``None``.

        The columns are exactly the ones the run read surface renders:
        ``id, started_at, finished_at, status, phase, triggered_by,
        window_started_at, window_ended_at, window_hours, cluster_min_size,
        memories_scanned, clusters_found, summaries_created,
        memories_consolidated, clusters_consolidated, triples_extracted,
        memories_processed_for_extraction, error, config, namespace``.
        The trigger route reads back the run it just admitted through this
        method instead of reaching for a driver connection.
        """
        self._queue_unsupported()

    async def begin_queued_run(
        self,
        tx: Transaction,
        *,
        triggered_by: str,
        window_hours: int,
        cluster_min_size: int,
        config: dict,
        namespace: str | None,
    ) -> str:
        """Create a run row through :meth:`begin_run` and mark it ``queued``.

        Returns the new ``run_id``. ``config`` already carries the
        ``durable_queue`` marker the caller merged in; the row is created
        with the canonical shape and its phase stamped
        :data:`~mnemos.persistence.morpheus_queue.QUEUED_PHASE`.
        """
        self._queue_unsupported()

    async def claim_next_run(
        self,
        tx: Transaction,
        *,
        owner: str,
        lease_seconds: float,
    ) -> tuple[str, dict, str] | None:
        """Lease the oldest queued run, or ``None`` when none waits.

        Returns ``(run_id, config, token)``: the run this owner now holds,
        its parsed config, and the lease token that fences every later
        heartbeat and release.

        Only runs still in phase ``queued`` are eligible. A run whose lease
        expired keeps phase ``claimed`` and is NOT re-claimed — see the
        module docstring on why partial destructive work is never replayed
        implicitly.

        The select-and-claim MUST be atomic with respect to a competing
        claimer: either one statement group inside a transaction that
        re-checks the phase, or a select taken under a write lock that
        covers the following lease insert. Two processes claiming at once
        must not both observe the same candidate as still queued.

        Where the facade also enforces the one-execution-at-a-time
        invariant with a liveness check ("is another lease live?"), that
        check and the lease insert it gates MUST be covered by the same
        lock: an unlocked check lets two concurrent claimers each observe
        "no live lease" and take different runs, leaving two live leases
        at once. A single lock row taken ``FOR UPDATE`` for the life of
        the claim transaction is one way to provide it (the MySQL family
        does exactly this with ``morpheus_claim_gate``).
        """
        self._queue_unsupported()

    async def heartbeat_run(
        self,
        tx: Transaction,
        run_id: str,
        *,
        owner: str,
        token: str,
        lease_seconds: float,
    ) -> bool:
        """Extend the lease ``(run_id, owner, token)`` and return success.

        ``False`` means the lease is gone (released, expired, or never
        held) — the caller should abort instead of continuing to write. An
        expired lease is not revived: the fence closes at the deadline, not
        when the worker next asks.
        """
        self._queue_unsupported()

    async def release_run(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Delete the lease row when ``(owner, token)`` still holds it.

        Returns ``True`` when a row was removed. Releasing never touches
        the run row's status; the run's terminal state is decided by
        :meth:`finish_run` / :meth:`fail_run` / :meth:`rollback_run`.
        """
        self._queue_unsupported()

    async def verify_execution_lease(self, tx: Transaction, run_id: str, *, owner: str, token: str) -> bool:
        """Lock the lease row and report whether ``(owner, token)`` still holds it live.

        This is the execution fence. A worker that claimed a run presents its
        token at the top of every transaction it writes the run through; when
        this answers ``False`` the caller raises
        :class:`~mnemos.persistence.morpheus_queue.LeaseLost` and the
        transaction aborts, so no write lands after the lease expired, was
        released, or was superseded by another claim.

        Liveness is judged with the **database clock at the check itself**,
        not a timestamp captured when the transaction began. An engine that
        opens the transaction with a start-time clock (Postgres ``NOW()``)
        must read the clock again for this comparison, otherwise a
        transaction that waited on a lock past the deadline would pass on a
        stale reading.

        The row must be read with a lock that is held until the caller's
        transaction ends (Postgres ``FOR UPDATE``), so a concurrent release or
        re-claim cannot commit between the check and the writes it guards. On
        a single-writer engine the write lock the caller already holds serves
        the same purpose.
        """
        self._queue_unsupported()

    async def rollback_blocked_by_lease(self, tx: Transaction, run_id: str) -> bool:
        """Whether a live, unexpired lease still owns ``run_id``.

        Rollback refuses while this answers ``True`` so a live worker
        cannot keep writing after its work was undone. An expired lease
        does not block: the worker holding it can no longer heartbeat and
        its writes are already fenced off by the failed heartbeat.

        The check must run inside the same transaction as the rollback
        (see :func:`~mnemos.domain.morpheus.runner.rollback_run`), and it
        must lock the rows it inspects so a concurrent claim cannot pass its
        own guard and commit a lease between this read and the rollback that
        follows.
        """
        self._queue_unsupported()

    async def rollback_blocked_by_live_lease(self, tx: Transaction, run_id: str) -> bool:
        """Check the engine's lease fence for rollback when supported.

        Normally this delegates to the queued-execution contract. Engines
        that retain a separate queue admission mechanism may override it to
        add the lease check without advertising the lease queue itself.
        """
        return await self.rollback_blocked_by_lease(tx, run_id)


@dataclass(frozen=True, slots=True)
class MorpheusConsolidationMemory:
    id: str
    content: str
    category: str | None
    subcategory: str | None
    metadata: dict[str, Any] | None


@dataclass(frozen=True, slots=True)
class MorpheusConsolidationResult:
    memories_consolidated: int
    clusters_consolidated: int
    changed_memories: tuple[MorpheusConsolidationMemory, ...] = ()


@dataclass(frozen=True, slots=True)
class MorpheusSynthesisMember:
    id: str
    content: str
    category: str | None
    owner_id: str | None
    namespace: str | None


@dataclass(frozen=True, slots=True)
class MorpheusSynthesisCluster:
    cluster_id: Any
    members: tuple[MorpheusSynthesisMember, ...]


@dataclass(frozen=True, slots=True)
class MorpheusExtractCandidate:
    id: str
    verbatim_content: str
    owner_id: str
    namespace: str


@dataclass(frozen=True, slots=True)
class MorpheusExtractBatch:
    config: dict[str, Any]
    namespace: str | None
    candidates: tuple[MorpheusExtractCandidate, ...]


@dataclass(frozen=True, slots=True)
class MorpheusExtractFailure:
    attempts: int
    status: str


@dataclass(frozen=True)
class ClusterCandidateRow:
    """Bundle returned by :meth:`MorpheusRepository.fetch_cluster_candidates`.

    Item 11b: keeps ``phase_cluster`` runner-side single-call:
    the run's cluster config + the candidate ``(memory_id, embedding)``
    pairs in the same backend-neutral struct. Backends translate their
    own ``embedding`` column type into a plain ``list[float]`` here so
    the runner's :func:`_parse_pgvector` and per-row text casts become
    per-impl-only.
    """

    cluster_min_size: int
    window_started_at: Any
    window_ended_at: Any
    namespace: str | None
    candidates: list[tuple[str, list[float]]]


CapabilityName: TypeAlias = Literal[
    "core",
    "oauth",
    "sessions",
    "consultations",
    "federation",
    "audit",
    "state",
    "acl",
    "pinakes_review",
    "pinakes_records",
]


CORE_CAPABILITY: CapabilityName = "core"
OAUTH_CAPABILITY: CapabilityName = "oauth"
SESSIONS_CAPABILITY: CapabilityName = "sessions"
CONSULTATIONS_CAPABILITY: CapabilityName = "consultations"
FEDERATION_CAPABILITY: CapabilityName = "federation"
AUDIT_CAPABILITY: CapabilityName = "audit"
STATE_CAPABILITY: CapabilityName = "state"
ACL_CAPABILITY: CapabilityName = "acl"
# PINAKES review lifecycle (draft/verified/published + content-hash fence).
# Delivered on every shipped engine through one adapter, so it is part of
# the base capability set rather than a per-backend extra.
PINAKES_REVIEW_CAPABILITY: CapabilityName = "pinakes_review"
# Resumable MPF v0.3 export snapshots (CROSS-T29). Served through the
# existing ``state`` table on every engine, so it joins the base set with
# PINAKES rather than as a per-backend extra.
EXPORT_SNAPSHOT_CAPABILITY: CapabilityName = "export_snapshot"
# PINAKES compiled-record layer (ID_EGO_ARCHITECTURE section 3): one
# structured, derived record per (namespace, slug) with claims, provenance,
# a reverse index, and a permission never broader than the most restricted
# source. The adapter is shared and engine-neutral; it is advertised only on
# the engines whose migrations and facade ship with this slice (SQLite and
# PostgreSQL today — the MySQL family, Oracle and Db2 follow with their own
# migrations), so ``require_pinakes_records`` answers 503 everywhere else
# rather than pointing at tables that do not exist.
PINAKES_RECORDS_CAPABILITY: CapabilityName = "pinakes_records"
ALL_CAPABILITIES: frozenset[CapabilityName] = frozenset(
    {
        CORE_CAPABILITY,
        OAUTH_CAPABILITY,
        SESSIONS_CAPABILITY,
        CONSULTATIONS_CAPABILITY,
        FEDERATION_CAPABILITY,
        AUDIT_CAPABILITY,
        STATE_CAPABILITY,
        PINAKES_REVIEW_CAPABILITY,
        EXPORT_SNAPSHOT_CAPABILITY,
        PINAKES_RECORDS_CAPABILITY,
    }
)

DetailedCapabilityName: TypeAlias = str

MEMORY_CRUD_CAPABILITY: DetailedCapabilityName = "memory_crud"
VECTOR_SEARCH_CAPABILITY: DetailedCapabilityName = "vector_search"
FTS_CAPABILITY: DetailedCapabilityName = "fts"
WEBHOOKS_CAPABILITY: DetailedCapabilityName = "webhooks"
JOURNAL_CAPABILITY: DetailedCapabilityName = "journal"
LEDGER_CAPABILITY: DetailedCapabilityName = "ledger"
KG_CAPABILITY: DetailedCapabilityName = "kg"
VERSIONS_CAPABILITY: DetailedCapabilityName = "versions"
BRANCHES_CAPABILITY: DetailedCapabilityName = "branches"
COMPRESSION_CAPABILITY: DetailedCapabilityName = "compression"
COMPRESSION_QUEUE_CAPABILITY: DetailedCapabilityName = "compression_queue"
OAUTH_DETAIL_CAPABILITY: DetailedCapabilityName = "oauth"
SESSIONS_DETAIL_CAPABILITY: DetailedCapabilityName = "sessions"
CONSULTATIONS_DETAIL_CAPABILITY: DetailedCapabilityName = "consultations"
FEDERATION_DETAIL_CAPABILITY: DetailedCapabilityName = "federation"
STATE_DETAIL_CAPABILITY: DetailedCapabilityName = "state"
AUDIT_DETAIL_CAPABILITY: DetailedCapabilityName = "audit"
PINAKES_REVIEW_DETAIL_CAPABILITY: DetailedCapabilityName = "pinakes_review"
# PINAKES compiled-record storage (``pinakes_records`` in base.py): the
# detailed surface follows the coarse capability — only the engines that
# advertise ``PINAKES_RECORDS_CAPABILITY`` serve it, and neither facade
# names it in ``capability_details`` (SQLite's is the full-storage set,
# Postgres derives from it), so the two stay in sync by construction.
PINAKES_RECORDS_DETAIL_CAPABILITY: DetailedCapabilityName = "pinakes_records"
# Bounded, engine-neutral recall-series read behind KRONOS analysis
# (recall_series in ``mnemos.persistence.kronos_repository``). Advertised
# only on backends that implement the read — SQLite, Postgres, MySQL,
# MariaDB and Db2 in this slice. The KRONOS routes and MCP tools answer a
# reason-bearing null on every engine that does not advertise the capability.
KRONOS_SERIES_CAPABILITY: DetailedCapabilityName = "kronos_series"
# Signed agent identity persistence (V8-O08 job J2a): the enrolled-public-key
# and replay-nonce contract in ``AgentIdentityRepository``. Advertised ONLY by
# backends that implement the repository; the default for every existing
# backend is "not supported", so nothing changes until a later job wires an
# engine. The in-memory reference implementation
# (``mnemos.persistence.agent_identity_memory``) is not a backend facade and
# does not advertise the capability.
AGENT_IDENTITY_CAPABILITY: DetailedCapabilityName = "agent_identities"
# Source-intake registration, per-source pull state, and the content-hash
# index (V8-P11 job J1): the repository contract in ``SourceIntakeRepository``.
# Advertised ONLY by backends that implement the repository; the default for
# every existing backend is "not supported", so nothing changes until a later
# job (design § 18 J2–J5) wires an engine. The in-memory reference
# implementation (``mnemos.persistence.intake``) is not a backend facade and
# does not advertise the capability.
SOURCE_INTAKE_CAPABILITY: DetailedCapabilityName = "source_intake"
# Retrieval-weight transition ledger (V8-O07, job J3): the ABC above plus the
# six engine implementations of jobs J4-J7. Advertised ONLY by backends that
# implement the repository; the default for every existing backend is "not
# supported", so nothing changes until a later job wires an engine. The
# in-memory reference implementation
# (``mnemos.persistence.retrieval_weight_memory``) is not a backend facade
# and does not advertise the capability.
RETRIEVAL_WEIGHT_CAPABILITY: DetailedCapabilityName = "retrieval_weight"
ROW_LEVEL_SECURITY_CAPABILITY: DetailedCapabilityName = "row_level_security"
LISTEN_NOTIFY_CAPABILITY: DetailedCapabilityName = "listen_notify"
ADVISORY_LOCKS_CAPABILITY: DetailedCapabilityName = "advisory_locks"

FULL_STORAGE_CAPABILITY_DETAILS: frozenset[DetailedCapabilityName] = frozenset(
    {
        MEMORY_CRUD_CAPABILITY,
        VECTOR_SEARCH_CAPABILITY,
        FTS_CAPABILITY,
        WEBHOOKS_CAPABILITY,
        JOURNAL_CAPABILITY,
        LEDGER_CAPABILITY,
        KG_CAPABILITY,
        VERSIONS_CAPABILITY,
        BRANCHES_CAPABILITY,
        COMPRESSION_CAPABILITY,
        COMPRESSION_QUEUE_CAPABILITY,
        OAUTH_DETAIL_CAPABILITY,
        SESSIONS_DETAIL_CAPABILITY,
        CONSULTATIONS_DETAIL_CAPABILITY,
        FEDERATION_DETAIL_CAPABILITY,
        STATE_DETAIL_CAPABILITY,
        AUDIT_DETAIL_CAPABILITY,
        PINAKES_REVIEW_DETAIL_CAPABILITY,
        PINAKES_RECORDS_DETAIL_CAPABILITY,
        KRONOS_SERIES_CAPABILITY,
        SOURCE_INTAKE_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
)

POSTGRES_CAPABILITY_DETAILS: frozenset[DetailedCapabilityName] = frozenset(
    {
        *FULL_STORAGE_CAPABILITY_DETAILS,
        ROW_LEVEL_SECURITY_CAPABILITY,
        LISTEN_NOTIFY_CAPABILITY,
        ADVISORY_LOCKS_CAPABILITY,
        RETRIEVAL_WEIGHT_CAPABILITY,
    }
)

MYSQL_CAPABILITY_DETAILS: frozenset[DetailedCapabilityName] = frozenset(
    {
        MEMORY_CRUD_CAPABILITY,
        VECTOR_SEARCH_CAPABILITY,
        FTS_CAPABILITY,
        WEBHOOKS_CAPABILITY,
        KG_CAPABILITY,
        VERSIONS_CAPABILITY,
        BRANCHES_CAPABILITY,
        COMPRESSION_CAPABILITY,
        FEDERATION_DETAIL_CAPABILITY,
        STATE_DETAIL_CAPABILITY,
    }
)


class PinakesReviewRepository(ABC):
    """PINAKES review lifecycle storage contract — backend-agnostic.

    One row per ``(namespace, slug)`` in ``pinakes_review`` holds the letter's
    review state, the ``content_hash`` the current content was compiled with,
    a confidence score, a monotonic ``revision``, and the reviewer who last
    touched it. Feedback lives in ``pinakes_review_rejections``, one row per
    rejection of a revision. Both tables are created by the shipped schema
    for every engine (``pinakes_review`` in each backend's core schema).

    The state machine itself lives in :mod:`mnemos.domain.pinakes.review`;
    this contract only stores the outcome and enforces the fences atomically,
    inside the caller's :class:`Transaction`:

    * :meth:`record_content_write` is a compare-and-set on
      ``expected_content_hash`` and, when the caller supplies them, on the
      observed ``expected_state`` and ``expected_revision``. A write whose
      expected hash is no longer the stored hash, or whose row version moved
      under it (a concurrent verify or publish does not change the hash),
      raises :class:`StaleContentHash` and changes nothing — a stale compiler
      pass cannot overwrite a hand edit or a newer review state.
    * :meth:`transition` claims the row only while it is still in
      ``expected_state`` *and* ``expected_revision`` is
      unchanged. A lost transition returns ``None`` rather than applying the
      new state, so two reviewers racing on the same revision cannot both
      publish.
    * :meth:`clear_rejection` removes feedback that a later revision should
      no longer inherit.
    * the feedback pair (``append_rejection`` / ``list_rejections``) is
      bounded in both directions: a reason or detail longer than the columns
      the shipped migrations declare is stored clipped, and every read window
      is bounded, so one page's rejection history can never grow without
      limit or be read back without limit (PINAKES feature 5.4).

    A first creation (``create_only=True``) creates the row in the default
    state, so an existing corpus starts from ``draft`` without a backfill; it
    is a conflict-safe insert-if-absent, so a creator that loses the race
    raises :class:`StaleContentHash` instead of replacing the row that won.
    A write to a row that already exists must name the hash it was prepared
    against and must not be ``create_only``.
    """

    @abstractmethod
    async def get(self, tx: Transaction, *, namespace: str, slug: str) -> Row | None:
        """Return the review row for ``slug`` in ``namespace``, or ``None``."""
        ...

    @abstractmethod
    async def record_content_write(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        content_hash: str,
        expected_content_hash: str | None,
        confidence: float | None = None,
        state: str | None = None,
        author: str | None = None,
        invalidate: bool = False,
        expected_state: str | None = None,
        expected_revision: int | None = None,
        create_only: bool = False,
        source_metadata: Mapping[str, Any] | None = None,
    ) -> Row:
        """Create or update the review row after content is written.

        ``expected_content_hash`` is the fence: when the row exists and its
        stored hash differs, raise :class:`StaleContentHash` and write
        nothing. A write to an existing row must supply it — there is no
        "unspecified" hash that matches whatever is stored. When
        ``expected_state`` / ``expected_revision`` are supplied they join the
        compare-and-set predicate, so a transition that changed the row
        between the caller's read and its write (the hash does not change on
        a verify or publish) loses the claim and raises
        :class:`StaleContentHash`.

        ``create_only=True`` is the first-creation path: it inserts the row
        in a conflict-safe form and raises :class:`StaleContentHash` when a
        row already exists. Without it, a missing row is also a lost claim.
        ``state``/``confidence`` default to the row's current values (or the
        lifecycle defaults for a new row). Every successful write bumps
        ``revision`` by one. ``invalidate`` stamps ``invalidated_at`` with the
        write timestamp, so a write that replaces already-reviewed content is
        visibly stale until a reviewer verifies it again.
        """
        ...

    @abstractmethod
    async def record_source_metadata(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        source_metadata: Mapping[str, Any],
        expected_source_metadata: object = PINAKES_UNSET,
    ) -> Row | None:
        """Atomically replace the source trust metadata on an existing row.

        Only the ``source_metadata`` document changes -- the review state,
        content hash, confidence and revision are untouched -- so a tier
        attribution is not a content write and does not invalidate a
        verification.

        The write is a compare-and-set. ``expected_source_metadata`` defaults
        to :data:`PINAKES_UNSET`,
        which means "no fence: write unconditionally". Supplying a value --
        a mapping, or an explicit ``None`` meaning "the column must be NULL"
        -- turns the write into a guarded one: it applies only if the stored
        document still equals that value. If another transaction changed the
        metadata since the caller read it, no row matches and
        :class:`StaleContentHash` is raised with nothing written. A caller that
        wants to preserve a prior attribution must therefore take the fence,
        not read-modify-write blindly.

        Returns ``None`` when the review row does not exist -- there is no page
        to attribute -- so the caller can refuse rather than create a review
        row from an attribution.
        """
        ...

    @abstractmethod
    async def transition(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        expected_state: str,
        target_state: str,
        expected_revision: int | None = None,
        confidence: float | None = None,
        reviewer: str | None = None,
        invalidate: bool = False,
        clear_invalidation: bool = False,
    ) -> Row | None:
        """Claim a review-state transition.

        Applies ``target_state`` only if the row is currently in
        ``expected_state`` (and, when supplied, ``expected_revision`` matches).
        Returns the updated row, or ``None`` when the claim was lost — the
        caller decides how to report a lost race.

        ``invalidate`` stamps ``invalidated_at``; ``clear_invalidation``
        clears it (a ``verify`` re-attests to the content the marker said was
        unreviewed). They are mutually exclusive.
        """
        ...

    @abstractmethod
    async def append_rejection(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int,
        reason: str,
        detail: str = "",
        rejected_by: str | None = None,
    ) -> Row:
        """Record feedback against ``revision`` and return the new row.

        The row is bounded: the reason and the detail are stored clipped to
        the widths the shipped migrations declare for the columns, so a value
        longer than the column cannot fail the write on any engine. The text
        itself is stored as written — framing it as untrusted data is a
        read-side decision (PINAKES 5.4), made by the lifecycle when the
        feedback is turned into material for the next compile.
        """
        ...

    @abstractmethod
    async def list_rejections(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int | None = None,
        limit: int | None = None,
    ) -> list[Row]:
        """Return feedback for ``slug``, newest first, optionally by revision.

        Every read is bounded. ``limit`` defaults to a small window and is
        capped at the contract's ceiling, so a call that names no window still
        reads a bounded one; newest-first ordering makes that window the most
        recent feedback rather than the oldest.
        """
        ...

    @abstractmethod
    async def clear_rejection(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        revision: int,
    ) -> int:
        """Delete feedback recorded against ``revision``; return the count."""
        ...


COMPILED_AUDIT_EVENT_RECORD_MUTATION: str = "pinakes.record.mutation"
COMPILED_AUDIT_EVENT_SOURCE_STALE: str = "pinakes.source.stale"


@dataclass(frozen=True)
class CompiledRecordMutationEvent:
    """One bounded, canonical compiled-record mutation audit event."""

    event: str
    decision: str
    operation_id: str
    task_id: str
    namespace: str
    slug: str
    #: Revision after the mutation, or ``None`` for a delete (the post-state
    #: has no revision).
    revision: int | None
    reason: str
    source_ids: Sequence[str]
    content_hash: str | None = None
    compiler_version: str | None = None
    prior_revision: int | None = None
    prior_content_hash: str | None = None
    record_count: int = 1
    budget_remaining_batches: int = 0
    source_hashes: Sequence[tuple[str, str | None]] = ()
    merged_from: Sequence[str] = ()
    #: Lifecycle state the record was written in (``None`` for a delete).
    state: str | None = None
    #: Digest over every provenance row; see ``provenance_digest``.
    provenance_digest: str | None = None


@dataclass(frozen=True)
class SourceImpactEvent:
    """One bounded, canonical source-impact (first stale marking) event."""

    event: str
    decision: str
    operation_id: str
    task_id: str
    source_ids: Sequence[str]
    reason: str
    record_count: int
    prior_version: int | None = None
    version: int | None = None
    prior_content_hash: str | None = None
    content_hash: str | None = None
    affected_records: Sequence[tuple[str, str]] = ()
    affected_count: int = 0


#: The lifecycle states a compiled record moves through (ID_EGO_ARCHITECTURE
#: section 4): ``candidate`` -> ``compiled`` -> ``verified`` -> ``published``,
#: with ``stale`` / ``quarantined`` meaning "not served as fresh".
COMPILED_RECORD_STATES: frozenset[str] = frozenset(
    {"candidate", "compiled", "verified", "published", "stale", "quarantined"}
)

#: The state a record is written in when the compiler has not attested it
#: through the review lifecycle yet.
COMPILED_RECORD_DEFAULT_STATE = "compiled"

#: The default confidence score of a record the compiler did not score.
COMPILED_RECORD_DEFAULT_CONFIDENCE = 0.5


class CompiledRecordRepository(ABC):
    """PINAKES compiled-record storage contract — backend-agnostic.

    A compiled record (ID_EGO_ARCHITECTURE section 3) is a structured memory
    in a per-corpus namespace: a subject, claims (each with its text, source
    citation list, source span and hash), entities, a validity window, a
    confidence score, three tiers (a one-line gist, a compact body, and
    pointers to the verbatim sources), provenance, a permission that is
    never broader than the most restricted source, and a stable slug plus a
    monotonic revision so a reader can detect that a record was rebuilt.

    Three tables carry one record:

    * ``pinakes_records`` — one row per ``(namespace, slug)``: the header,
      the tier texts, the entity list, the validity window, the confidence,
      the lifecycle state, the stale marker, the revision, the record
      content hash, the permission document and the compile provenance
      (compiler version and compile time).
    * ``pinakes_record_claims`` — one row per claim, in ordinal order, with
      its source memory ids, the quoted span and the quote and source
      hashes.
    * ``pinakes_record_sources`` — provenance AND reverse index: one row per
      ``(namespace, slug, source_memory_id)`` with the raw memory's version,
      content hash and the permission / vault state the record's permission
      was computed against. A changed or deleted source maps directly to the
      records that cite it, which is what makes the stale marking
      incremental (:meth:`mark_records_stale_for_sources`) and same-
      transaction (the marker and the source change commit together).

    The **raw memories are never written**. Records are derived data: the
    compiler rebuilds them from the Id at any time, and nothing is authored
    only in a compiled record.

    Every method runs inside a caller-supplied :class:`Transaction`, so a
    compile (header + claims + sources), a recompile (drop the old rows,
    insert the new ones) or a source-change marking (update + reverse index)
    commits or rolls back as one unit.

    Fencing contract:

    * :meth:`replace_record` is the single write path. A first creation
      (``expected_revision=None``) inserts the row if, and only if, none
      exists, in a conflict-safe form, and raises :class:`StaleContentHash`
      when a row already exists — a creator that lost the race never read
      the winning row, so it cannot claim it. A rebuild must name the
      ``expected_revision`` it read; a write whose expected revision no
      longer matches raises :class:`StaleContentHash` and writes nothing,
      so two compilers racing on one record cannot interleave their rows
      and a stale compiler pass cannot overwrite a newer build. Every
      accepted write bumps the revision by one.
    * :meth:`mark_records_stale_for_sources` stamps ``stale_at`` on exactly
      the records whose sources changed, through the reverse index, so the
      stale marking is one statement the caller's transaction commits with
      the source change.
    * :meth:`set_record_permission` recomputes the permission document
      without touching the revision: a source's permission or vault state
      changing narrows or re-widens the record's permission, and that is a
      permission write, not a content rebuild.

    The permission contract (never broader than the most restricted source)
    is decided by the caller that computes it — this layer stores the
    computed document and the per-source permission / vault state it was
    computed from, and keeps the two consistent through the fenced writes.
    """

    @abstractmethod
    async def get_record(self, tx: Transaction, *, namespace: str, slug: str) -> Row | None:
        """Return the compiled record row for ``slug``, or ``None``.

        The returned mapping carries the header columns plus the decoded
        ``entities``, ``permission`` and JSON document columns; claims and
        sources are read through :meth:`list_claims` /
        :meth:`list_record_sources`.
        """
        ...

    @abstractmethod
    async def get_revision(self, tx: Transaction, *, namespace: str, slug: str) -> int | None:
        """Return the stored revision of ``slug``, or ``None`` when no row exists."""
        ...

    @abstractmethod
    async def list_records(
        self,
        tx: Transaction,
        *,
        namespace: str,
        state: str | None = None,
        states: Sequence[str] | None = None,
        limit: int | None = None,
        after_slug: str | None = None,
    ) -> list[Row]:
        """Return record rows in ``namespace`` in slug order, optionally capped.

        ``state`` narrows to one lifecycle state; ``states`` narrows to one
        of a set of lifecycle states; ``None`` returns every state. When both
        are given they must agree on the one state they name (a caller that
        narrows to one state through both arguments cannot ask for two), and
        every named state must be a known lifecycle state — an unknown one is
        refused before any statement runs, so a misspelled state cannot
        silently return an empty window. ``limit`` is a bound, never a promise
        that the corpus was read whole — a caller that needs every record
        pages, it does not widen the bound.

        The state narrowing happens in the query itself, on every engine, so
        a caller that reads a window of records in several states fills the
        window with rows it can serve: rows in states it did not name are
        never read into the window only to be dropped afterwards.
        """
        ...

    @abstractmethod
    async def list_claims(self, tx: Transaction, *, namespace: str, slug: str, limit: int | None = None) -> list[Row]:
        """Return the claims of ``slug`` in ordinal order, optionally capped."""
        ...

    @abstractmethod
    async def list_record_sources(
        self, tx: Transaction, *, namespace: str, slug: str, limit: int | None = None
    ) -> list[Row]:
        """Return the provenance rows of ``slug`` in source-id order, optionally capped."""
        ...

    @abstractmethod
    async def records_for_source(
        self, tx: Transaction, *, source_memory_id: str, namespace: str | None = None, current: bool = False
    ) -> list[Row]:
        """Reverse index: the records whose sources include ``source_memory_id``.

        Each returned row names ``(namespace, slug)`` plus the source's
        recorded version and content hash, so a caller deciding what to
        recompile or mark stale does not have to re-read each record. When
        ``namespace`` is given the search stays inside it. ``current=True``
        reads the reverse index after acquiring a source identity lock.
        """
        ...

    @abstractmethod
    async def replace_record(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        subject: str | None,
        gist: str | None,
        body: str | None,
        entities: Sequence[str],
        valid_from: Any,
        valid_until: Any,
        confidence: float,
        content_hash: str,
        permission: Mapping[str, Any] | None,
        compiler_version: str,
        claims: Sequence[Mapping[str, Any]],
        sources: Sequence[Mapping[str, Any]],
        state: str | None = None,
        expected_revision: int | None = None,
        compiled_at: Any = None,
        audit: Mapping[str, Any] | None = None,
    ) -> Row:
        """Write one revision of ``slug``'s record: header, claims and sources.

        ``claims`` entries carry ``claim_text`` and optionally
        ``source_memory_ids``, ``quote``, ``source_span``, ``quote_hash``
        and ``source_hashes``. ``sources`` entries carry
        ``source_memory_id`` and optionally ``source_version``,
        ``content_hash``, ``permission`` and ``vault_state``.

        The existing claim and source rows of ``slug`` are deleted first, so
        the result is exactly the rows passed in. Every claim and provenance
        entry is validated (claim text, a non-empty unique
        ``source_memory_id``) before the first write statement, so a
        refused compile leaves the previously stored record — header,
        claims and provenance — untouched instead of a half-written one.
        A source's ``vault_state`` is recorded as-is when present (only a
        non-string value is refused); the export-time source gate redacts
        records whose provenance is not ``open`` or ``clean``. Writes into
        ``VAULT_NAMESPACE`` are refused before the first statement.
        ``expected_revision`` is
        the compare-and-set fence: ``None`` asserts no record exists yet (a
        record that already exists raises :class:`StaleContentHash`), and
        otherwise the stored revision must equal it. ``state`` defaults to
        :data:`COMPILED_RECORD_DEFAULT_STATE`; ``compiled_at`` defaults to
        the write timestamp. The returned row is the stored record header.
        """
        ...

    @abstractmethod
    async def set_record_permission(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        permission: Mapping[str, Any] | None,
        expected_revision: int | None = None,
    ) -> Row | None:
        """Recompute-only permission write on an existing record.

        Replaces the stored permission document (and, when ``sources`` were
        re-attested through :meth:`replace_record`, the per-source
        permission / vault state the document was computed from). The
        revision is NOT bumped: a permission change is not a content rebuild,
        and a reader's staleness fence keys on the revision.

        When ``expected_revision`` is supplied it joins the predicate, so a
        permission write prepared against an older revision is refused with
        :class:`StaleContentHash` rather than applied to a newer build.
        Returns ``None`` when the record does not exist.
        """
        ...

    @abstractmethod
    async def mark_records_stale_for_sources(
        self,
        tx: Transaction,
        *,
        source_memory_ids: Sequence[str],
        stale_at: Any = None,
        record_key: tuple[str, str] | None = None,
        reason: str = "source-change",
        operation_id: str | None = None,
        task_id: str = "pinakes-stale-mark",
        source_change: tuple[tuple[Any, Any], tuple[Any, Any]] | None = None,
    ) -> int:
        """Stamp ``stale_at`` on every record that cites one of ``source_memory_ids``.

        This is the same-transaction staleness write: the caller runs it
        inside the transaction that changed the source (an update, delete,
        permission or vault-state change), so the marker and the cause
        commit together and there is no window in which a stale record is
        served as fresh. ``stale_at`` defaults to the current timestamp.
        Returns the number of record rows stamped.

        Records already marked stale keep their original marker — the first
        change is what a reader needs to know — so a repeat sweep is a
        no-op rather than a refresh.
        """
        ...

    @abstractmethod
    async def clear_stale(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
    ) -> int:
        """Clear ``stale_at`` after a record was recompiled or re-verified.

        Returns the number of rows cleared. A recompile that re-attests to
        the current sources should run this in the same transaction, so the
        record stops being reported stale the moment its rebuild lands.
        """
        ...

    @abstractmethod
    async def delete_record(
        self,
        tx: Transaction,
        *,
        namespace: str,
        slug: str,
        audit: Mapping[str, Any] | None = None,
    ) -> int:
        """Delete the record with its claims and provenance rows.

        Returns the number of record rows deleted. A record whose sources
        are all gone is deleted rather than left empty; the reverse index
        rows go with it, so the deleted record is never reported as a
        dependant of its (now absent) sources.
        """
        ...


class AdminLifecycleRepository(ABC):
    """Operator lifecycle storage contract — backend-agnostic.

    Covers the two operator-facing storage families that used to live
    hand-rolled inside the admin routes: the PERSEPHONE
    archive/restore/sweep path (``memories`` + ``memory_archive``) and the
    GDPR deletion-request lifecycle (``deletion_requests`` +
    ``deletion_log``). Every method runs inside a caller-supplied
    :class:`Transaction`, so the route composes several of them in one
    unit of work (e.g. lock the request row, restore its scope, then
    flip its status) and the audit/restore coupling commits or rolls back
    together.

    Fencing contract (preserved exactly by every implementation):

    * restore is scoped. A non-root caller passes ``expected_owner_id``
      and/or ``expected_namespace``; a restore whose live row does not
      match either bound records no change (``ValueError``) rather than
      resurrecting a memory outside the caller's scope.
    * live-row predicates always carry ``deleted_at IS NULL`` (and
      ``archived_at IS NOT NULL`` / ``IS NULL`` where the step requires
      the state transition). The sweeps never touch a tombstoned row.
    * deletion-request overlap checks treat a blank / NULL namespace as
      "whole user" (a request scoped to the user overlaps one scoped to
      any specific namespace), so a second request cannot shadow an
      in-flight erasure.
    * status guards on the confirm/cancel/restore/purge transitions are
      part of the UPDATE predicate, so two operators racing a request
      cannot both move it out of the same source state.

    Scope-to-namespace matching is dialect-neutral: NULL and blank
    strings are erased together, and the comparison avoids a
    parameter-only ``IS NULL`` (some drivers cannot infer that type).

    Implementations live in ``mnemos.persistence.admin_lifecycle`` and are
    exposed on every backend facade as ``backend.admin_lifecycle``.
    """

    @abstractmethod
    async def sweep_for_archival(
        self,
        tx: Transaction,
        *,
        namespace: str,
        archive_after_days: int,
        batch_size: int,
    ) -> int:
        """Archive up to ``batch_size`` cold memories in ``namespace``.

        A memory is eligible when it is live (``deleted_at IS NULL``, never
        archived, not consolidated into another row), has not been recalled
        within ``archive_after_days``, and was created before the same
        cutoff. Returns the number of rows archived in this call.

        Raises ``ValueError`` when ``archive_after_days`` or ``batch_size``
        is below 1.
        """
        ...

    @abstractmethod
    async def archive_memory(self, tx: Transaction, memory_id: str, archived_by: str) -> None:
        """Move one live memory's body into ``memory_archive``.

        Idempotent: an already-archived row is a no-op. Raises
        ``ValueError`` when the memory does not exist (or is tombstoned),
        and ``RuntimeError`` when the guarded state transition updates no
        row. The audit entry is written inside the same transaction.
        """
        ...

    @abstractmethod
    async def fetch_memory_archive_state(self, tx: Transaction, memory_id: str) -> Row | None:
        """Return ``id``/``owner_id``/``namespace``/``archived_at`` for a live row.

        ``None`` when the memory is absent or tombstoned.
        """
        ...

    @abstractmethod
    async def fetch_memory_archive_snapshot(self, tx: Transaction, memory_id: str) -> Row | None:
        """Return the pre-archive fields used for the audit hash.

        ``content``, ``category``, ``subcategory``, ``metadata`` and
        ``embedding`` for a live, not-yet-archived row; ``None`` otherwise.
        """
        ...

    @abstractmethod
    async def restore_memory(
        self,
        tx: Transaction,
        memory_id: str,
        restored_by: str,
        *,
        expected_owner_id: str | None = None,
        expected_namespace: str | None = None,
    ) -> None:
        """Restore an archived memory back into the live table.

        Raises ``ValueError`` when the memory is not archived, when the
        stored archive format is unsupported, or when the live row does not
        match a bound ``expected_owner_id``/``expected_namespace``;
        ``RuntimeError`` when the guarded restore updates no row. The
        archive row is removed and, when the audit chain is enabled, the
        restore entry is written in the same transaction.
        """
        ...

    @abstractmethod
    async def fetch_persephone_status(self, tx: Transaction, *, namespace: str | None) -> tuple[int, Any, Any]:
        """Return ``(archived_count, last_archive_at, oldest_unrecalled_at)``.

        ``namespace`` scopes every read; ``None`` spans all namespaces.
        """
        ...

    @abstractmethod
    async def fetch_deletion_log(
        self,
        tx: Transaction,
        *,
        from_ts: Any,
        to_ts: Any,
        owner_id: str | None,
        page: int,
        page_size: int,
    ) -> tuple[list[Row], int]:
        """Return ``(rows, total)`` for one page of the deletion log.

        Rows are newest-first by ``requested_at``, then ``executed_at``,
        then ``id``. ``source`` is deserialised to a list when it was
        stored as a JSON string.
        """
        ...

    @abstractmethod
    async def create_deletion_request(
        self,
        tx: Transaction,
        *,
        target_user_id: str,
        target_namespace: str | None,
        requested_by: str,
        notes: str | None,
    ) -> Row:
        """Insert a ``requested`` deletion row and return it.

        Refuses to create a second active request that overlaps an
        existing one for the same user (``target_namespace`` NULL/blank
        means "whole user"). Raises ``DeletionRequestOverlapError`` for an
        overlap and ``DeletionRequestActiveDuplicateError`` when a
        concurrent insert wins the race. ``overlap_classes`` names those
        exception types so the route can map them without importing the
        adapter's private error module.
        """
        ...

    @classmethod
    def overlap_classes(cls) -> tuple[type[BaseException], ...]:
        """Exception types raised by :meth:`create_deletion_request` on overlap.

        Default empty so a backend may implement the method without the
        adapter's specific error classes; the shipped adapter overrides it.
        """
        return ()

    @abstractmethod
    async def list_deletion_requests(
        self,
        tx: Transaction,
        *,
        status: str | None,
        target_user_id: str | None,
        limit: int,
    ) -> list[Row]:
        """List deletion requests newest-first, filtered and bounded."""
        ...

    @abstractmethod
    async def get_deletion_request(self, tx: Transaction, request_id: str) -> Row | None:
        """Return one deletion request row, or ``None`` when absent."""
        ...

    @abstractmethod
    async def confirm_deletion_request(self, tx: Transaction, request_id: str) -> Row | None:
        """Move a ``requested``/``confirmed`` row to ``confirmed``; return it.

        ``None`` when the row is absent or not in a confirmable state.
        """
        ...

    @abstractmethod
    async def cancel_deletion_request(self, tx: Transaction, request_id: str) -> Row | None:
        """Move a ``requested``/``confirmed`` row to ``cancelled``; return it.

        ``None`` when the row is absent or not in a cancellable state.
        """
        ...

    @abstractmethod
    async def fetch_deletion_request_status(self, tx: Transaction, request_id: str) -> Row | None:
        """Return the ``status`` of one deletion request, or ``None``."""
        ...

    @abstractmethod
    async def lock_deletion_request(self, tx: Transaction, request_id: str) -> Row | None:
        """Lock and return one deletion request row for a state transition.

        Backends without row locks use the transaction's own serialisation
        (SQLite's write lock); server backends take a row lock.
        """
        ...

    @abstractmethod
    async def restore_soft_deleted_request(
        self, tx: Transaction, *, request_id: str, existing: Row | Mapping[str, Any]
    ) -> Row | None:
        """Restore a ``soft_deleted`` request's scope to live rows.

        Restores the target's rows and moves the request to ``restored`` in
        one transaction. ``None`` when the row is not ``soft_deleted``.
        """
        ...

    @abstractmethod
    async def force_purge_soft_deleted_request(
        self,
        tx: Transaction,
        *,
        request_id: str,
        existing: Row | Mapping[str, Any],
        requested_by: str,
        reason: str | None,
    ) -> Row | None:
        """Hard-delete a ``soft_deleted`` request's scope ahead of grace.

        Deletes the target's rows, writes the ``admin_purge`` deletion-log
        entry, and moves the request to ``hard_deleted`` in one
        transaction. ``None`` when the row is not ``soft_deleted``.
        """
        ...


#: Deletion-request statuses that mean "this scope is being erased right
#: now". A write onto such a scope must be refused: the soft-delete sweep has
#: already tombstoned the rows and the hard-delete phase only removes rows
#: that already carry ``deleted_at IS NOT NULL``, so a row landed during the
#: grace window is never swept again and survives past ``hard_deleted`` while
#: the audit log records the scope as erased.
#:
#: ``hard_deleting`` is included deliberately: the backend-neutral hard-delete
#: pass claims the request by moving it to that state BEFORE the resweep, so a
#: write racing an in-flight (or crash-orphaned) hard delete must be refused
#: too.
DELETION_FENCE_ACTIVE_STATUSES: tuple[str, ...] = (
    "sweep_verifying",
    "soft_deleted",
    "hard_deleting",
)


class DeletionFenceRepository(ABC):
    """Non-memory deletion write fence — backend-agnostic.

    Scope decision (see
    ``docs/adr/ADR-CROSS-T33-non-memory-deletion-fences.md``): the fence unit
    is the deletion request's own scope, ``(target_user_id, target_namespace)``,
    where a NULL/blank ``target_namespace`` means "every namespace of that
    principal". That is the scope the soft-delete and hard-delete sweeps
    already erase with (``deletion_ops._OWNER_NAMESPACE_SOFT_DELETE_SQL`` and
    ``worker_lifecycle._OWNER_TABLES``), so the fence and the sweep can never
    disagree about which rows a confirmed deletion covers. A memory-id-shaped
    fence cannot be the base unit: there is no object id to compare against
    until the row exists, and the row we are trying to prevent is exactly that
    row. Object scope is a refinement (a session that has been tombstoned is
    no longer a live object to append to), never the base.

    Surfaces that consult this before writing: knowledge-graph triples,
    journal entries, state keys, entities and sessions. A refused write is
    raised by the CALLER as 409 — this repository only answers the question,
    so the same refusal shape reaches every route and every import path.

    One implementation (``mnemos.persistence.deletion_fence``) serves all six
    shipped engines; it is exposed on every facade as
    ``backend.deletion_fence``.
    """

    @abstractmethod
    async def active_for_scope(
        self,
        tx: Transaction,
        *,
        target_user_id: str,
        target_namespace: str | None,
    ) -> Row | None:
        """Return the active deletion row for one scope, or ``None``.

        A row is *active* when its status is one of
        :data:`DELETION_FENCE_ACTIVE_STATUSES`. A request scoped to the whole
        principal (``target_namespace`` NULL/blank) fences every namespace of
        that principal; a request scoped to one namespace fences only that
        namespace. Rows in ``requested``/``confirmed`` are NOT active — those
        are pre-sweep states where the scope is still live and ordinary writes
        are correct.

        The read runs inside the caller's transaction, so a write path can
        probe and then write in one unit of work and the two cannot be
        separated by a concurrent confirmation.

        Returns the newest matching row by ``(soft_deleted_at, confirmed_at)``
        so the caller can report the restore deadline.
        """
        ...


# ── PINAKES lifecycle shared policy (docs/design/PINAKES_LIFECYCLE.md §7 step 1) ─

PINAKES_LIFECYCLE_ENABLED_ENV = "MNEMOS_PINAKES_LIFECYCLE_ENABLED"
PINAKES_SCHEDULER_ENABLED_ENV = "MNEMOS_MORPHEUS_SCHEDULED_ENABLED"
PINAKES_COMPILED_AUDIT_ENABLED_ENV = "MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED"
PINAKES_LIFECYCLE_KILL_SWITCH_ENV = "MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH"

LIFECYCLE_BUDGET_ACCOUNTING_UNITS: tuple[str, ...] = ("provider_tokens", "write_batches", "attempts")
LIFECYCLE_EVENT_NAMES: tuple[str, ...] = (
    "schedule.decision",
    "morpheus.run.transition",
    "pinakes.record.mutation",
    "pinakes.source.stale",
    "pinakes.record.refresh",
    "pinakes.review.rejection",
)
LIFECYCLE_DECISIONS: tuple[str, ...] = (
    "admitted",
    "deferred",
    "skipped",
    "started",
    "completed",
    "failed",
    "cancelled",
    "exhausted",
    "rejected",
)
LIFECYCLE_BUDGET_MAX_TOKENS = 2**31 - 1
LIFECYCLE_BUDGET_MAX_BATCHES = 2**31 - 1
LIFECYCLE_BUDGET_MAX_ATTEMPTS = 2**31 - 1


def _require_lifecycle_identifier(value: object, field_name: str) -> str:
    if type(value) is not str or not value.strip() or len(value.encode("utf-8")) > 128:
        raise ValueError(f"{field_name} must be a non-empty string of at most 128 UTF-8 bytes")
    return value


@dataclass(frozen=True, slots=True)
class LifecycleBudget:
    """Validated envelope shared by every automated lifecycle task."""

    deadline_at: datetime
    reserved_tokens: int
    consumed_tokens: int
    accounting_unit: str
    write_batch_limit: int
    attempt_limit: int
    remaining_batches: int | None = None
    remaining_attempts: int | None = None

    def __post_init__(self) -> None:
        if (
            type(self.deadline_at) is not datetime
            or self.deadline_at.tzinfo is None
            or self.deadline_at.utcoffset() is None
        ):
            raise ValueError("deadline_at must be a timezone-aware datetime")
        if self.accounting_unit not in LIFECYCLE_BUDGET_ACCOUNTING_UNITS:
            raise ValueError("accounting_unit is outside the shared lifecycle vocabulary")
        for field_name in ("reserved_tokens", "consumed_tokens", "write_batch_limit", "attempt_limit"):
            value = getattr(self, field_name)
            if type(value) is not int:
                raise ValueError(f"{field_name} must be a non-bool int")
        if not 0 <= self.reserved_tokens <= LIFECYCLE_BUDGET_MAX_TOKENS:
            raise ValueError("reserved_tokens is outside the supported range")
        if not 0 <= self.consumed_tokens <= LIFECYCLE_BUDGET_MAX_TOKENS:
            raise ValueError("consumed_tokens is outside the supported range")
        if self.consumed_tokens > self.reserved_tokens:
            raise ValueError("consumed_tokens may not exceed reserved_tokens")
        if not 0 <= self.write_batch_limit <= LIFECYCLE_BUDGET_MAX_BATCHES:
            raise ValueError("write_batch_limit is outside the supported range")
        if not 0 <= self.attempt_limit <= LIFECYCLE_BUDGET_MAX_ATTEMPTS:
            raise ValueError("attempt_limit is outside the supported range")
        if self.remaining_batches is None:
            object.__setattr__(self, "remaining_batches", self.write_batch_limit)
        elif type(self.remaining_batches) is not int:
            raise ValueError("remaining_batches must be a non-bool int")
        if self.remaining_attempts is None:
            object.__setattr__(self, "remaining_attempts", self.attempt_limit)
        elif type(self.remaining_attempts) is not int:
            raise ValueError("remaining_attempts must be a non-bool int")
        if not 0 <= self.remaining_batches <= LIFECYCLE_BUDGET_MAX_BATCHES:
            raise ValueError("remaining_batches is outside the supported range")
        if not 0 <= self.remaining_attempts <= LIFECYCLE_BUDGET_MAX_ATTEMPTS:
            raise ValueError("remaining_attempts is outside the supported range")
        if self.remaining_batches > self.write_batch_limit:
            raise ValueError("remaining_batches may not exceed write_batch_limit")
        if self.remaining_attempts > self.attempt_limit:
            raise ValueError("remaining_attempts may not exceed attempt_limit")

    @property
    def tokens_remaining(self) -> int:
        return max(0, self.reserved_tokens - self.consumed_tokens)

    def can_reserve_tokens(self, requested: int) -> bool:
        if type(requested) is not int or requested < 0:
            raise ValueError("requested tokens must be a non-negative int")
        return requested <= self.tokens_remaining

    def charge_tokens(self, requested: int) -> "LifecycleBudget":
        if not self.can_reserve_tokens(requested):
            raise ValueError("requested tokens exceed the remaining reservation")
        return replace(self, consumed_tokens=self.consumed_tokens + requested)

    def can_write_batch(self, requested: int = 1) -> bool:
        if type(requested) is not int or requested < 0:
            raise ValueError("requested batches must be a non-negative int")
        return requested <= self.remaining_batches

    def charge_write_batch(self, requested: int = 1) -> "LifecycleBudget":
        if not self.can_write_batch(requested):
            raise ValueError("requested batches exceed the remaining allowance")
        return replace(self, remaining_batches=self.remaining_batches - requested)

    def can_attempt(self) -> bool:
        return self.remaining_attempts > 0

    def start_attempt(self) -> "LifecycleBudget":
        if not self.can_attempt():
            raise ValueError("the lifecycle attempt allowance is exhausted")
        return replace(self, remaining_attempts=self.remaining_attempts - 1)


@dataclass(frozen=True, slots=True)
class LifecycleEvent:
    """Canonical, bounded lifecycle audit record.

    ``details`` is intentionally excluded from this first interface slice so an
    implementation cannot carry source text, prompts, generated content, spans,
    credentials, or filesystem paths.
    """

    event: str
    decision: str | None
    operation_id: str
    task_id: str
    revision: int
    reason: str
    budget: LifecycleBudget

    def __post_init__(self) -> None:
        if self.event not in LIFECYCLE_EVENT_NAMES:
            raise ValueError("event is outside the canonical lifecycle vocabulary")
        if self.decision is not None and self.decision not in LIFECYCLE_DECISIONS:
            raise ValueError("decision is outside the canonical lifecycle vocabulary")
        for field_name in ("operation_id", "task_id"):
            _require_lifecycle_identifier(getattr(self, field_name), field_name)
        if type(self.revision) is not int or self.revision < 0:
            raise ValueError("revision must be a non-negative int")
        if type(self.reason) is not str or len(self.reason.encode("utf-8")) > 256:
            raise ValueError("reason must be a string of at most 256 UTF-8 bytes")


def resolve_lifecycle_switch(
    *,
    global_enabled: bool = False,
    scheduler_enabled: bool = False,
    compiled_audit_enabled: bool = True,
    kill_switch: bool = False,
    global_override: bool | None = None,
    scheduler_override: bool | None = None,
    kill_switch_override: bool | None = None,
) -> bool:
    """Resolve lifecycle switches and return whether automation may run.

    Every feature defaults off except compiled audit, which defaults on. A
    global or explicit kill switch wins over every feature switch.

    compiled_audit_enabled is accepted so the mapping returned by
    lifecycle_switch_environment can be passed as keyword arguments; compiled
    audit does not gate lifecycle automation, so it does not change the result.
    """
    resolved_global = global_enabled if global_override is None else global_override
    resolved_scheduler = scheduler_enabled if scheduler_override is None else scheduler_override
    resolved_kill = kill_switch if kill_switch_override is None else kill_switch_override
    return not resolved_kill and resolved_global and resolved_scheduler


def lifecycle_switch_environment(env: Mapping[str, str] | None = None) -> dict[str, bool]:
    """Read the canonical lifecycle flags with their documented defaults."""
    source = runtime_env_snapshot() if env is None else env
    return {
        "global_enabled": runtime_env_bool_from(source.get(PINAKES_LIFECYCLE_ENABLED_ENV), False),
        "scheduler_enabled": runtime_env_bool_from(source.get(PINAKES_SCHEDULER_ENABLED_ENV), False),
        "compiled_audit_enabled": runtime_env_bool_from(source.get(PINAKES_COMPILED_AUDIT_ENABLED_ENV), True),
        "kill_switch": runtime_env_bool_from(source.get(PINAKES_LIFECYCLE_KILL_SWITCH_ENV), False),
    }


#: Upper bound on a lock identifier, in UTF-8 bytes. Lock identifiers are
#: opaque caller-provided scope names rather than SQL fragments.
LIFECYCLE_LOCK_SCOPE_MAX_BYTES = 128

#: Upper bound on a lock-owner token, in UTF-8 bytes.
LIFECYCLE_LOCK_OWNER_MAX_BYTES = 128


def validate_lifecycle_lock(scope: object, owner: object) -> tuple[str, str]:
    """Validate bounded, non-empty lock scope and owner strings."""
    values = []
    for value, field_name, maximum in (
        (scope, "scope", LIFECYCLE_LOCK_SCOPE_MAX_BYTES),
        (owner, "owner", LIFECYCLE_LOCK_OWNER_MAX_BYTES),
    ):
        if type(value) is not str or not value.strip() or len(value.encode("utf-8")) > maximum:
            raise ValueError(f"{field_name} must be a non-empty string of at most {maximum} UTF-8 bytes")
        values.append(value)
    return values[0], values[1]


class DistributedSharedLock(ABC):
    """Cross-process write-lock ABC for shared lifecycle sections.

    ``acquire`` is bounded by an explicit deadline and returns ``False`` when
    another process holds the scope. ``release`` removes the caller's own
    reservation. Server implementations own their connection or transaction
    scope until ``release`` is called; cancellation of a caller that has not
    released must not leave a lock held by a different owner.
    """

    @abstractmethod
    async def acquire(
        self,
        tx: Transaction,
        *,
        scope: str,
        owner: str,
        deadline_at: datetime,
    ) -> bool:
        """Acquire ``scope`` for ``owner`` before its deadline; ``False`` on timeout."""

    @abstractmethod
    async def release(self, tx: Transaction, *, scope: str, owner: str) -> bool:
        """Release a lock held by ``owner``; ``False`` if it was not held."""


# ── Source-intake contract (V8-P11 job J1; docs/design/SOURCE_INTAKE.md) ──────

#: Upper bound on ``limit`` for one ``list_sources`` page.
SOURCE_INTAKE_LIST_MAX_LIMIT = 500

#: Upper bound on ``limit`` for one ``prune_intake_history`` sweep.
SOURCE_INTAKE_PRUNE_MAX_LIMIT = 10_000

#: Ceiling a store may be configured with for registered sources.
SOURCE_INTAKE_MAX_SOURCES = 10_000

#: Ceiling a store may be configured with for content-hash rows.
SOURCE_INTAKE_MAX_HASHES = 100_000

#: Upper bounds on stored text fields, in UTF-8 bytes.
SOURCE_INTAKE_SOURCE_ID_MAX_BYTES = 128
SOURCE_INTAKE_CONNECTOR_MAX_BYTES = 64
SOURCE_INTAKE_NAMESPACE_MAX_BYTES = 128
SOURCE_INTAKE_OWNER_MAX_BYTES = 128
SOURCE_INTAKE_STATUS_MAX_BYTES = 64
SOURCE_INTAKE_ERROR_CLASS_MAX_BYTES = 128
SOURCE_INTAKE_MEMORY_ID_MAX_BYTES = 64

#: Upper bound on ``failure_count`` and ``schedule_minutes`` (signed 32-bit,
#: the widest integer column all six engines agree on).
SOURCE_INTAKE_FAILURE_COUNT_MAX = 2**31 - 1
SOURCE_INTAKE_SCHEDULE_MINUTES_MAX = 2**31 - 1

#: Upper bound on the serialized (compact JSON, UTF-8) size of ``config``.
SOURCE_INTAKE_CONFIG_MAX_BYTES = 16_384

#: Upper bound on nesting depth of ``config`` (a dict or list adds one level).
SOURCE_INTAKE_CONFIG_MAX_DEPTH = 16

#: The one canonical instant form: UTC, ``Z`` suffix, six fractional digits.
#: String order is then instant order on every engine.
_SOURCE_INTAKE_TIMESTAMP_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")

#: A content hash: exactly 64 lowercase hex characters (SHA-256).
_SOURCE_INTAKE_CONTENT_HASH_RE = re.compile(r"[0-9a-f]{64}")


class SourceIntakeError(Exception):
    """Base of the typed source-intake repository errors.

    Deliberately not a ``ValueError``: nothing catches these as value errors,
    and a store-full or not-found refusal is not a malformed argument.
    Driver exceptions never escape a repository; implementations translate
    them into one of the subclasses below.
    """


class SourceIntakeInvalid(SourceIntakeError):
    """An argument is malformed. The message names the field and the rule,
    never the rejected value."""


class SourceIntakeDuplicate(SourceIntakeError):
    """The ``source_id`` is already registered."""


class SourceIntakeNotFound(SourceIntakeError):
    """No source matches the given ``source_id``."""


class SourceIntakeFull(SourceIntakeError):
    """A store is at its configured ceiling (``max_sources`` or
    ``max_hashes``). Distinct from :class:`SourceIntakeInvalid` so the
    pipeline can answer a capacity refusal differently from a validation
    refusal."""


def _si_exact(value: Any, expected: type, field_name: str) -> None:
    """Accept only EXACTLY ``expected`` (no subclasses; ``bool`` is not ``int``)."""
    if type(value) is not expected:
        raise SourceIntakeInvalid(f"{field_name} must be exactly {expected.__name__}")


def _si_text(value: Any, field_name: str, max_bytes: int) -> str:
    """Validate a bounded, non-blank, NUL-free, UTF-8 encodable string."""
    _si_exact(value, str, field_name)
    if not value.strip():
        raise SourceIntakeInvalid(f"{field_name} must not be blank")
    if "\x00" in value:
        raise SourceIntakeInvalid(f"{field_name} must not contain a NUL")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise SourceIntakeInvalid(f"{field_name} must be UTF-8 encodable") from exc
    if size > max_bytes:
        raise SourceIntakeInvalid(f"{field_name} must not exceed {max_bytes} bytes")
    return value


def _si_timestamp(value: Any, field_name: str) -> str:
    """Validate a canonical UTC instant and return it unchanged."""
    _si_exact(value, str, field_name)
    if not _SOURCE_INTAKE_TIMESTAMP_RE.fullmatch(value):
        raise SourceIntakeInvalid(f"{field_name} must be 'YYYY-MM-DDTHH:MM:SS.ffffffZ' (UTC, Z suffix)")
    try:
        datetime(
            int(value[0:4]),
            int(value[5:7]),
            int(value[8:10]),
            int(value[11:13]),
            int(value[14:16]),
            int(value[17:19]),
        )
    except ValueError as exc:
        raise SourceIntakeInvalid(f"{field_name} is not a real calendar instant") from exc
    return value


def _si_optional_timestamp(value: Any, field_name: str) -> str | None:
    return None if value is None else _si_timestamp(value, field_name)


def _si_content_hash(value: Any, field_name: str = "content_hash") -> str:
    _si_exact(value, str, field_name)
    if not _SOURCE_INTAKE_CONTENT_HASH_RE.fullmatch(value):
        raise SourceIntakeInvalid(f"{field_name} must be a sha256 hex digest (64 lowercase hex characters)")
    return value


def _si_optional_content_hash(value: Any) -> str | None:
    return None if value is None else _si_content_hash(value, "last_content_hash")


def _si_memory_id(value: Any) -> bytes:
    _si_exact(value, bytes, "memory_id")
    if not value:
        raise SourceIntakeInvalid("memory_id must not be empty")
    if len(value) > SOURCE_INTAKE_MEMORY_ID_MAX_BYTES:
        raise SourceIntakeInvalid(f"memory_id must not exceed {SOURCE_INTAKE_MEMORY_ID_MAX_BYTES} bytes")
    return value


def _si_int(value: Any, field_name: str, *, minimum: int, maximum: int) -> int:
    _si_exact(value, int, field_name)
    if value < minimum:
        raise SourceIntakeInvalid(f"{field_name} must be at least {minimum}")
    if value > maximum:
        raise SourceIntakeInvalid(f"{field_name} must not exceed {maximum}")
    return value


def source_intake_validate_config(config: Any) -> dict[str, Any]:
    """Validate a connector config and return a DEEP copy of it.

    Accepted: a ``dict`` with ``str`` keys whose values are JSON-only
    (``None``, ``bool``, ``int``, finite ``float``, ``str``, ``list``,
    ``dict``), nested at most :data:`SOURCE_INTAKE_CONFIG_MAX_DEPTH` deep and
    at most :data:`SOURCE_INTAKE_CONFIG_MAX_BYTES` serialized. Tuples, sets,
    ``bytes``, NaN and infinities, non-``str`` keys and every subclass of
    these types are refused with :class:`SourceIntakeInvalid`.
    """
    _si_exact(config, dict, "config")
    _si_check_json(config, 1)
    try:
        serialized = json.dumps(config, allow_nan=False, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise SourceIntakeInvalid("config is not JSON-serializable") from exc
    if len(serialized.encode("utf-8")) > SOURCE_INTAKE_CONFIG_MAX_BYTES:
        raise SourceIntakeInvalid(f"config must not exceed {SOURCE_INTAKE_CONFIG_MAX_BYTES} bytes serialized")
    return json.loads(serialized)


def _si_json_text(value: str) -> None:
    if "\x00" in value:
        raise SourceIntakeInvalid("config text must not contain a NUL")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise SourceIntakeInvalid("config text must be UTF-8 encodable") from exc


def _si_check_json(value: Any, depth: int) -> None:
    if depth > SOURCE_INTAKE_CONFIG_MAX_DEPTH:
        raise SourceIntakeInvalid(f"config must not nest deeper than {SOURCE_INTAKE_CONFIG_MAX_DEPTH}")
    kind = type(value)
    if kind is str:
        _si_json_text(value)
        return
    if value is None or kind is bool:
        return
    if kind is int:
        return
    if kind is float:
        if value != value or value in (float("inf"), float("-inf")):
            raise SourceIntakeInvalid("config must not contain NaN or infinity")
        return
    if kind is list:
        for item in value:
            _si_check_json(item, depth + 1)
        return
    if kind is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise SourceIntakeInvalid("config keys must be str")
            _si_json_text(key)
            _si_check_json(item, depth + 1)
        return
    raise SourceIntakeInvalid("config values must be JSON-only (None, bool, int, float, str, list, dict)")


@dataclass(frozen=True)
class SourceRecord:
    """One registered source and its per-source pull state (design § 5, § 12).

    Construction validates every field and DEEP-copies ``config``, so a
    record is never a live view of the caller's mapping. ``last_content_hash``
    is ``None`` until a pull records one and a failed pull does not move it
    (§ 9). ``last_error`` is an error class only, never raw exception text
    (§ 11). ``failure_count`` is the transport-failure retry counter (§ 11).
    """

    source_id: str
    connector: str
    config: dict[str, Any]
    namespace: str
    owner_id: str
    created_at: str
    enabled: bool
    schedule_minutes: int | None
    last_pull_at: str | None
    last_content_hash: str | None
    last_status: str
    failure_count: int
    last_error: str | None

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _set(self, "source_id", _si_text(self.source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES))
        _set(self, "connector", _si_text(self.connector, "connector", SOURCE_INTAKE_CONNECTOR_MAX_BYTES))
        _set(self, "config", source_intake_validate_config(self.config))
        _set(self, "namespace", _si_text(self.namespace, "namespace", SOURCE_INTAKE_NAMESPACE_MAX_BYTES))
        _set(self, "owner_id", _si_text(self.owner_id, "owner_id", SOURCE_INTAKE_OWNER_MAX_BYTES))
        _set(self, "created_at", _si_timestamp(self.created_at, "created_at"))
        _si_exact(self.enabled, bool, "enabled")
        if self.schedule_minutes is not None:
            _si_int(self.schedule_minutes, "schedule_minutes", minimum=1, maximum=SOURCE_INTAKE_SCHEDULE_MINUTES_MAX)
        _set(self, "last_pull_at", _si_optional_timestamp(self.last_pull_at, "last_pull_at"))
        _set(self, "last_content_hash", _si_optional_content_hash(self.last_content_hash))
        _set(self, "last_status", _si_text(self.last_status, "last_status", SOURCE_INTAKE_STATUS_MAX_BYTES))
        _si_int(self.failure_count, "failure_count", minimum=0, maximum=SOURCE_INTAKE_FAILURE_COUNT_MAX)
        if self.last_error is not None:
            _set(self, "last_error", _si_text(self.last_error, "last_error", SOURCE_INTAKE_ERROR_CLASS_MAX_BYTES))


@dataclass(frozen=True)
class HashHit:
    """One row of the content-hash index (design § 8, § 12).

    ``source_id`` and ``memory_id`` are the ORIGIN: the first source that
    produced the hash. ``recorded_at`` is the first-seen instant and never
    changes; ``last_seen_at`` is the latest instant any source saw the hash
    and never moves backwards. ``prune_intake_history`` sweeps on
    ``last_seen_at``.
    """

    content_hash: str
    memory_id: bytes
    source_id: str
    recorded_at: str
    last_seen_at: str

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _set(self, "content_hash", _si_content_hash(self.content_hash))
        _set(self, "memory_id", _si_memory_id(self.memory_id))
        _set(self, "source_id", _si_text(self.source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES))
        _set(self, "recorded_at", _si_timestamp(self.recorded_at, "recorded_at"))
        _set(self, "last_seen_at", _si_timestamp(self.last_seen_at, "last_seen_at"))
        if self.last_seen_at < self.recorded_at:
            raise SourceIntakeInvalid("last_seen_at must not be earlier than recorded_at")


@dataclass(frozen=True)
class RecordHashResult:
    """Outcome of :meth:`SourceIntakeRepository.record_hash`.

    ``hit`` is the WINNING row (the origin), whether this call inserted it or
    found it. ``inserted`` is True for exactly one caller per content hash
    (until the row is released or pruned), decided atomically.
    """

    hit: HashHit
    inserted: bool

    def __post_init__(self) -> None:
        if type(self.hit) is not HashHit:
            raise SourceIntakeInvalid("hit must be a HashHit")
        _si_exact(self.inserted, bool, "inserted")


class SourceIntakeRepository(ABC):
    """Source registration, per-source pull state and the content-hash index
    (design § 5.1, § 8, § 12). Backend-agnostic; later jobs add one
    implementation per engine family, exposed as ``backend.source_intake``.

    Contract rules:

    * **Typed records, fresh copies.** Reads and writes return frozen records
      that are never live views of stored state, nested ``config`` included.
    * **Instants are caller arguments** in the canonical form
      ``YYYY-MM-DDTHH:MM:SS.ffffffZ``. The one place an implementation reads
      a clock is :meth:`prune_intake_history`, to refuse a bound in the
      future; implementations expose a clock seam so tests inject it.
    * **Typed errors only** (:class:`SourceIntakeError` subclasses), and
      refusals never echo rejected values.
    * **Bounded.** Page and sweep ``limit`` are 1..ceiling; the source and
      hash stores each have a configured ceiling and raise
      :class:`SourceIntakeFull` rather than grow without bound.
    * **Atomic where stated.** Each method is one atomic unit; a check and
      its write never interleave with another caller's.
    * **Origin source is the first source.** The hash index never lets a
      later source overwrite the origin (§ 8).
    * **No source lookup on hash writes.** ``source_id`` in the hash index is
      an origin reference, not a foreign key: ``record_hash`` does not need
      the source to be registered, and deleting a source leaves its hash
      rows (the pruner reaps them).

    Methods added beyond the design's first sketch, for job J6 (pipeline and
    retries, § 9, § 10, § 11): ``set_source_enabled``, ``delete_source``,
    ``record_source_failure`` (atomic counter increment), ``release_hash``,
    and the ``enabled`` filter on ``list_sources``. There is no due-sources
    query: the pipeline derives due sources from
    ``list_sources(enabled=True)`` using ``last_pull_at``,
    ``schedule_minutes`` and ``failure_count`` (§ 10, § 11), keeping the
    contract engine-neutral.
    """

    @abstractmethod
    async def register_source(
        self,
        tx: Transaction,
        *,
        source_id: str,
        connector: str,
        config: dict[str, Any],
        namespace: str,
        owner_id: str,
        created_at: str,
        enabled: bool,
        schedule_minutes: int | None,
    ) -> SourceRecord:
        """Create one source with initial state (status ``registered``,
        failure_count 0) and return it. The duplicate check, the store-full
        check and the insert are one atomic unit.

        ``config`` must be exactly a ``dict`` (other mappings are refused with
        :class:`SourceIntakeInvalid`) and is stored as a deep copy; later mutation of the caller's
        object does not change stored state.

        Raises: :class:`SourceIntakeInvalid`, :class:`SourceIntakeDuplicate`,
        :class:`SourceIntakeFull`.
        """

    @abstractmethod
    async def get_source(self, tx: Transaction, source_id: str) -> SourceRecord | None:
        """Return the source or ``None`` (an unknown id is not an error)."""

    @abstractmethod
    async def list_sources(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        after: tuple[str, str] | None = None,
        limit: int = 100,
        enabled: bool | None = None,
    ) -> list[SourceRecord]:
        """Return up to ``limit`` sources ordered by ``(created_at,
        source_id)``, strictly after the keyset cursor ``after`` if given,
        filtered by ``namespace`` and ``enabled`` when not ``None``.

        ``limit`` must be 1..:data:`SOURCE_INTAKE_LIST_MAX_LIMIT`.
        """

    @abstractmethod
    async def set_source_enabled(self, tx: Transaction, *, source_id: str, enabled: bool) -> SourceRecord:
        """Flip the enabled flag only. Raises :class:`SourceIntakeNotFound`."""

    @abstractmethod
    async def delete_source(self, tx: Transaction, source_id: str) -> bool:
        """Delete the source row; return True if it existed. Hash rows that
        name the source stay (they are origin references)."""

    @abstractmethod
    async def update_source_state(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_content_hash: str | None,
        last_status: str,
        failure_count: int,
        last_error: str | None,
    ) -> SourceRecord:
        """Set the pull-state fields to the given absolute values (a success
        passes ``failure_count=0``). Use :meth:`record_source_failure` for
        failures so concurrent updates cannot lose an increment.

        Raises: :class:`SourceIntakeNotFound`, :class:`SourceIntakeInvalid`.
        """

    @abstractmethod
    async def record_source_failure(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_status: str,
        last_error: str | None,
    ) -> SourceRecord:
        """Atomically increment ``failure_count`` (saturating at
        :data:`SOURCE_INTAKE_FAILURE_COUNT_MAX`) and set ``last_pull_at``,
        ``last_status`` and ``last_error``. ``last_content_hash`` is left
        unchanged (§ 9). The record returned carries the new count, which the
        caller uses for backoff (§ 11).

        Raises: :class:`SourceIntakeNotFound`, :class:`SourceIntakeInvalid`.
        """

    @abstractmethod
    async def hash_seen(self, tx: Transaction, *, content_hash: str) -> HashHit | None:
        """Return the index row for ``content_hash`` or ``None``. A read; it
        does not refresh ``last_seen_at``. Dedup is global across sources
        (§ 8), so there is no ``source_id`` argument."""

    @abstractmethod
    async def record_hash(
        self,
        tx: Transaction,
        *,
        content_hash: str,
        memory_id: bytes,
        source_id: str,
        seen_at: str,
    ) -> RecordHashResult:
        """Atomically record that ``source_id`` saw ``content_hash`` at
        ``seen_at`` for ``memory_id``.

        * Unseen hash: insert with ``recorded_at = last_seen_at = seen_at``;
          ``inserted=True``. Raises :class:`SourceIntakeFull` at the ceiling.
        * Seen hash: the row's ``source_id`` and ``memory_id`` are NOT
          changed (the origin is the first source), ``recorded_at`` is
          unchanged, ``last_seen_at`` becomes ``max(existing, seen_at)`` (it
          never moves backwards); ``inserted=False``. A repeat never raises
          for a full store.

        Exactly one concurrent caller per hash gets ``inserted=True``.
        """

    @abstractmethod
    async def release_hash(self, tx: Transaction, *, content_hash: str, memory_id: bytes | None = None) -> bool:
        """Delete the row for ``content_hash`` so a failed memory write does
        not leave a dangling row blocking re-ingest. When ``memory_id`` is
        given the row is deleted only if it still names that memory
        (compare-and-delete). Returns True if a row was deleted."""

    @abstractmethod
    async def prune_intake_history(self, tx: Transaction, *, older_than: str, limit: int) -> int:
        """Delete up to ``limit`` hash rows whose ``last_seen_at`` is strictly
        earlier than ``older_than`` (a row at exactly the bound is kept).
        A row still being re-seen is not pruned however old ``recorded_at``
        is. ``older_than`` later than the implementation's clock is refused
        with :class:`SourceIntakeInvalid` (``prune_in_future``). Returns the
        number deleted. ``limit`` must be 1..:data:`SOURCE_INTAKE_PRUNE_MAX_LIMIT`.
        """


# ── Retrieval weight (V8-O07, job J3) ─────────────────────────────────────────
#
# The bounded, signed retrieval weight (docs/design/RETRIEVAL_WEIGHT.md): an
# append-only ledger ``memory_retrieval_weight_transitions`` plus a
# materialized head column ``memories.retrieval_weight``. J1 (configuration
# parser, bound/step rules) and J2 (canonical payload, hash, verifier) are
# pure domain code in ``mnemos/domain/retrieval_weight/``; this section adds
# only the storage contract — the ABC, the frozen row dataclasses, the
# capability name and the ``require_`` helper. The six engine
# implementations and their migrations arrive in later jobs (J4–J7), which
# is why every engine is unsupported until then: the capability is
# advertised nowhere and the in-memory reference
# (``mnemos.persistence.retrieval_weight_memory``) is not a backend facade.

#: Storage operation names of :class:`RetrievalWeightRepository`. The tuple
#: matches the abstract methods of the ABC exactly; the contract suite
#: asserts that equality so the constant cannot drift from the ABC.
RETRIEVAL_WEIGHT_OPERATIONS: tuple[str, ...] = (
    "lock_memory_for_weight_update",
    "get_current_weight",
    "append_transition",
    "latest_transition",
    "list_transitions",
    "transition_window",
    "verify_head",
)

#: Backend ids that do not implement :class:`RetrievalWeightRepository`.
#: Contract-suite arms skip on this set with a named reason; the tuple is
#: contains only engines whose repository implementations have not shipped.
RETRIEVAL_WEIGHT_UNSUPPORTED_BACKENDS: tuple[str, ...] = ("db2",)

#: Nominal default weight text used when a memory carries no stored head.
#: Informational only: the real default comes from the resolved
#: retrieval-weight configuration, never from this constant.
RETRIEVAL_WEIGHT_DEFAULT_TEXT = "1.0000"

#: Largest ``limit`` a bounded list/window read accepts.
RETRIEVAL_WEIGHT_LIST_MAX_LIMIT = 1000


class RetrievalWeightError(Exception):
    """Base error for retrieval-weight storage failures."""


class RetrievalWeightInvalid(RetrievalWeightError):
    """A caller-supplied argument failed validation (shape, bound, limit)."""


class RetrievalWeightNotFound(RetrievalWeightError):
    """The named memory or transition row does not exist (or is not visible)."""


class RetrievalWeightDuplicate(RetrievalWeightError):
    """The transition idempotency key is already recorded (replay fence)."""


class RetrievalWeightConflict(RetrievalWeightError):
    """A concurrent writer won the transition first (stale ``from_weight``)."""


class RetrievalWeightUnavailable(RetrievalWeightError):
    """The backend cannot serve retrieval-weight storage in this build."""


def _rw_exact(value: Any, expected: type, field_name: str) -> None:
    """Accept only EXACTLY ``expected`` (no subclasses; ``bool`` is not ``int``)."""
    if type(value) is not expected:
        raise RetrievalWeightInvalid(f"{field_name} must be exactly {expected.__name__}")


def _rw_text(value: Any, field_name: str, max_bytes: int) -> str:
    """Validate a bounded, non-blank, NUL-free, UTF-8 encodable string."""
    _rw_exact(value, str, field_name)
    if not value.strip():
        raise RetrievalWeightInvalid(f"{field_name} must not be blank")
    if "\x00" in value:
        raise RetrievalWeightInvalid(f"{field_name} must not contain a NUL")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise RetrievalWeightInvalid(f"{field_name} must be UTF-8 encodable") from exc
    if size > max_bytes:
        raise RetrievalWeightInvalid(f"{field_name} must not exceed {max_bytes} bytes")
    return value


def _rw_optional_text(value: Any, field_name: str, max_bytes: int) -> str | None:
    if value is None:
        return None
    return _rw_text(value, field_name, max_bytes)


def _rw_int(value: Any, field_name: str, *, minimum: int, maximum: int) -> int:
    _rw_exact(value, int, field_name)
    if value < minimum:
        raise RetrievalWeightInvalid(f"{field_name} must be at least {minimum}")
    if value > maximum:
        raise RetrievalWeightInvalid(f"{field_name} must not exceed {maximum}")
    return value


def _rw_limit(value: Any, field_name: str = "limit") -> int:
    return _rw_int(value, field_name, minimum=1, maximum=RETRIEVAL_WEIGHT_LIST_MAX_LIMIT)


_HEX16_RE = re.compile(r"[0-9a-f]{32}\Z")


def _rw_hex16(value: Any, field_name: str) -> bytes:
    """Validate 16 bytes given as ``bytes`` (or lowercase hex ``str``)."""
    if type(value) is bytes:
        raw = value
    elif type(value) is str:
        if not _HEX16_RE.fullmatch(value):
            raise RetrievalWeightInvalid(f"{field_name} must be 32 lowercase hex characters")
        raw = bytes.fromhex(value)
    else:
        raise RetrievalWeightInvalid(f"{field_name} must be bytes or hex text")
    if len(raw) != 16:
        raise RetrievalWeightInvalid(f"{field_name} must be exactly 16 bytes")
    return raw


def _rw_hex32(value: Any, field_name: str) -> bytes:
    """Validate 32 bytes given as ``bytes`` (or 64-char lowercase hex ``str``)."""
    if type(value) is bytes:
        raw = value
    elif type(value) is str:
        if not re.fullmatch(r"[0-9a-f]{64}", value):
            raise RetrievalWeightInvalid(f"{field_name} must be 64 lowercase hex characters")
        raw = bytes.fromhex(value)
    else:
        raise RetrievalWeightInvalid(f"{field_name} must be bytes or hex text")
    if len(raw) != 32:
        raise RetrievalWeightInvalid(f"{field_name} must be exactly 32 bytes")
    return raw


def _rw_hex64(value: Any, field_name: str) -> bytes:
    """Validate 64 bytes given as ``bytes`` (or 128-char lowercase hex ``str``)."""
    if type(value) is bytes:
        raw = value
    elif type(value) is str:
        if not re.fullmatch(r"[0-9a-f]{128}", value):
            raise RetrievalWeightInvalid(f"{field_name} must be 128 lowercase hex characters")
        raw = bytes.fromhex(value)
    else:
        raise RetrievalWeightInvalid(f"{field_name} must be bytes or hex text")
    if len(raw) != 64:
        raise RetrievalWeightInvalid(f"{field_name} must be exactly 64 bytes")
    return raw


_CANONICAL_WEIGHT_RE = re.compile(r"-?(0|[1-9][0-9]{0,2})\.[0-9]{4}\Z")

_CANONICAL_INSTANT_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{6})?\+00:00\Z")


def _rw_weight_text(value: Any, field_name: str) -> str:
    """Validate a canonical four-decimal weight spelling (design §4.5)."""
    _rw_exact(value, str, field_name)
    if value == "-0.0000" or not _CANONICAL_WEIGHT_RE.fullmatch(value):
        raise RetrievalWeightInvalid(f"{field_name} must be canonical four-decimal text")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise RetrievalWeightInvalid(f"{field_name} must be UTF-8 encodable") from exc
    if size > 32:
        raise RetrievalWeightInvalid(f"{field_name} must not exceed 32 bytes")
    return value


def _rw_optional_weight_text(value: Any, field_name: str) -> str | None:
    if value is None or (type(value) is str and value == ""):
        return None
    return _rw_weight_text(value, field_name)


def _rw_instant(value: Any, field_name: str) -> str:
    """Validate a canonical UTC instant spelling and return it unchanged."""
    _rw_exact(value, str, field_name)
    if not _CANONICAL_INSTANT_RE.fullmatch(value):
        raise RetrievalWeightInvalid(f"{field_name} must be a canonical UTC instant")
    try:
        datetime(
            int(value[0:4]),
            int(value[5:7]),
            int(value[8:10]),
            int(value[11:13]),
            int(value[14:16]),
            int(value[17:19]),
        )
    except ValueError as exc:
        raise RetrievalWeightInvalid(f"{field_name} is not a real calendar instant") from exc
    return value


def _rw_optional_instant(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    return _rw_instant(value, field_name)


@dataclass(frozen=True)
class MemoryWeightRow:
    """The locked ``memories`` row projected to the weight-writer fields.

    Returned by
    :meth:`RetrievalWeightRepository.lock_memory_for_weight_update`: the
    memory the writer locked, with its nullable stored head plus the scope
    fields the writer re-checks. ``weight`` is ``None`` until the first
    materialized transition; it is never a float.
    """

    memory_id: str
    owner_id: str
    namespace: str
    weight: str | None

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _set(self, "memory_id", _rw_text(self.memory_id, "memory_id", 128))
        _set(self, "owner_id", _rw_text(self.owner_id, "owner_id", 128))
        _set(self, "namespace", _rw_text(self.namespace, "namespace", 128))
        if self.weight is not None:
            _set(self, "weight", _rw_weight_text(self.weight, "weight"))


@dataclass(frozen=True)
class RetrievalWeightTransitionRecord:
    """One proposed ledger row: the signed transition the writer stores.

    Field-for-field with the canonical payload of design §4.4: weights are
    canonical four-decimal strings, ``policy_version`` is an int carried as
    canonical integer text in the signed bytes, and ``reverses_transition_id``
    / ``target_weight`` are empty strings when the transition names no
    reversed transition and no explicit target. ``signal_id`` is the
    mandatory idempotency key of §11.2: it is part of the signed transition
    but NOT part of the §4.4 evidence hash (the §4.4 list wins), and the
    uniqueness fence is the per-``(memory_id, subject_id, signal_id)``
    constraint the engine jobs install. Byte fields accept ``bytes`` (or
    lowercase hex text) and normalize to ``bytes``.
    """

    transition_id: bytes
    memory_id: str
    audit_memory_key: bytes
    owner_id: str
    namespace: str
    direction: str
    signal_source: str
    signal_id: str
    subject_id: str
    observed_at: str
    effective_at: str
    from_weight: str
    to_weight: str
    delta: str
    policy_version: int
    reason_code: str
    reverses_transition_id: bytes | None
    target_weight: str | None
    evidence_hash: bytes
    payload_hash: bytes
    writer_id: str
    writer_pubkey: bytes
    signed_at: str

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _set(self, "transition_id", _rw_hex16(self.transition_id, "transition_id"))
        _set(self, "memory_id", _rw_text(self.memory_id, "memory_id", 128))
        _set(self, "audit_memory_key", _rw_hex16(self.audit_memory_key, "audit_memory_key"))
        _set(self, "owner_id", _rw_text(self.owner_id, "owner_id", 128))
        _set(self, "namespace", _rw_text(self.namespace, "namespace", 128))
        _set(self, "direction", _rw_text(self.direction, "direction", 16))
        _set(self, "signal_source", _rw_text(self.signal_source, "signal_source", 64))
        _set(self, "signal_id", _rw_text(self.signal_id, "signal_id", 256))
        _set(self, "subject_id", _rw_text(self.subject_id, "subject_id", 256))
        _set(self, "observed_at", _rw_instant(self.observed_at, "observed_at"))
        _set(self, "effective_at", _rw_instant(self.effective_at, "effective_at"))
        _set(self, "from_weight", _rw_weight_text(self.from_weight, "from_weight"))
        _set(self, "to_weight", _rw_weight_text(self.to_weight, "to_weight"))
        _set(self, "delta", _rw_weight_text(self.delta, "delta"))
        _set(self, "policy_version", _rw_int(self.policy_version, "policy_version", minimum=1, maximum=2**31 - 1))
        _set(self, "reason_code", _rw_text(self.reason_code, "reason_code", 64))
        if self.reverses_transition_id is not None:
            _set(
                self,
                "reverses_transition_id",
                _rw_hex16(self.reverses_transition_id, "reverses_transition_id"),
            )
        _set(self, "target_weight", _rw_optional_weight_text(self.target_weight, "target_weight"))
        _set(self, "evidence_hash", _rw_hex32(self.evidence_hash, "evidence_hash"))
        _set(self, "payload_hash", _rw_hex32(self.payload_hash, "payload_hash"))
        _set(self, "writer_id", _rw_text(self.writer_id, "writer_id", 128))
        _set(self, "writer_pubkey", _rw_hex32(self.writer_pubkey, "writer_pubkey"))
        _set(self, "signed_at", _rw_instant(self.signed_at, "signed_at"))


@dataclass(frozen=True)
class RetrievalWeightTransitionRow:
    """One stored ledger row: the committed transition plus its signature.

    The fields mirror :class:`RetrievalWeightTransitionRecord` with the
    server-recorded ``signature`` appended. ``transition_id`` doubles as
    the linked audit-chain ``entry_id`` (design §4.3): one id, two rows,
    one transaction.
    """

    transition_id: bytes
    memory_id: str
    audit_memory_key: bytes
    owner_id: str
    namespace: str
    direction: str
    signal_source: str
    signal_id: str
    subject_id: str
    observed_at: str
    effective_at: str
    from_weight: str
    to_weight: str
    delta: str
    policy_version: int
    reason_code: str
    reverses_transition_id: bytes | None
    target_weight: str | None
    evidence_hash: bytes
    payload_hash: bytes
    writer_id: str
    writer_pubkey: bytes
    signature: bytes
    signed_at: str

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _set(self, "transition_id", _rw_hex16(self.transition_id, "transition_id"))
        _set(self, "memory_id", _rw_text(self.memory_id, "memory_id", 128))
        _set(self, "audit_memory_key", _rw_hex16(self.audit_memory_key, "audit_memory_key"))
        _set(self, "owner_id", _rw_text(self.owner_id, "owner_id", 128))
        _set(self, "namespace", _rw_text(self.namespace, "namespace", 128))
        _set(self, "direction", _rw_text(self.direction, "direction", 16))
        _set(self, "signal_source", _rw_text(self.signal_source, "signal_source", 64))
        _set(self, "signal_id", _rw_text(self.signal_id, "signal_id", 256))
        _set(self, "subject_id", _rw_text(self.subject_id, "subject_id", 256))
        _set(self, "observed_at", _rw_instant(self.observed_at, "observed_at"))
        _set(self, "effective_at", _rw_instant(self.effective_at, "effective_at"))
        _set(self, "from_weight", _rw_weight_text(self.from_weight, "from_weight"))
        _set(self, "to_weight", _rw_weight_text(self.to_weight, "to_weight"))
        _set(self, "delta", _rw_weight_text(self.delta, "delta"))
        _set(self, "policy_version", _rw_int(self.policy_version, "policy_version", minimum=1, maximum=2**31 - 1))
        _set(self, "reason_code", _rw_text(self.reason_code, "reason_code", 64))
        if self.reverses_transition_id is not None:
            _set(
                self,
                "reverses_transition_id",
                _rw_hex16(self.reverses_transition_id, "reverses_transition_id"),
            )
        _set(self, "target_weight", _rw_optional_weight_text(self.target_weight, "target_weight"))
        _set(self, "evidence_hash", _rw_hex32(self.evidence_hash, "evidence_hash"))
        _set(self, "payload_hash", _rw_hex32(self.payload_hash, "payload_hash"))
        _set(self, "writer_id", _rw_text(self.writer_id, "writer_id", 128))
        _set(self, "writer_pubkey", _rw_hex32(self.writer_pubkey, "writer_pubkey"))
        _set(self, "signature", _rw_hex64(self.signature, "signature"))
        _set(self, "signed_at", _rw_instant(self.signed_at, "signed_at"))

    @classmethod
    def from_record(
        cls, record: RetrievalWeightTransitionRecord, *, signature: bytes
    ) -> "RetrievalWeightTransitionRow":
        """Build the stored row from the proposed record and its signature."""
        if type(record) is not RetrievalWeightTransitionRecord:
            raise RetrievalWeightInvalid("record must be a RetrievalWeightTransitionRecord")
        return cls(
            transition_id=record.transition_id,
            memory_id=record.memory_id,
            audit_memory_key=record.audit_memory_key,
            owner_id=record.owner_id,
            namespace=record.namespace,
            direction=record.direction,
            signal_source=record.signal_source,
            signal_id=record.signal_id,
            subject_id=record.subject_id,
            observed_at=record.observed_at,
            effective_at=record.effective_at,
            from_weight=record.from_weight,
            to_weight=record.to_weight,
            delta=record.delta,
            policy_version=record.policy_version,
            reason_code=record.reason_code,
            reverses_transition_id=record.reverses_transition_id,
            target_weight=record.target_weight,
            evidence_hash=record.evidence_hash,
            payload_hash=record.payload_hash,
            writer_id=record.writer_id,
            writer_pubkey=record.writer_pubkey,
            signature=_rw_hex64(signature, "signature"),
            signed_at=record.signed_at,
        )


@dataclass(frozen=True)
class RetrievalWeightVerification:
    """The outcome of :meth:`RetrievalWeightRepository.verify_head`.

    ``valid`` says whether the materialized head matches the latest signed
    ledger row and that row verifies. ``reason_codes`` names every failure
    in check order (empty when valid); ``skipped_checks`` names the checks
    that did not run, so a partial check is never mistaken for a pass.
    ``current_weight`` is the materialized head the ranking path reads, and
    ``verified_weight`` is the latest ledger ``to_weight`` it is checked
    against — the two agree exactly when valid.
    """

    valid: bool
    reason_codes: tuple[str, ...] = ()
    skipped_checks: tuple[str, ...] = ()
    transition_id: bytes | None = None
    memory_id: str = ""
    from_weight: str | None = None
    to_weight: str | None = None
    delta: str | None = None
    policy_version: int = 0
    reason_code: str = ""
    signal_source: str = ""
    subject_id: str = ""
    observed_at: str | None = None
    effective_at: str | None = None
    signed_at: str | None = None
    payload_hash: bytes | None = None
    evidence_hash: bytes | None = None
    signature: bytes | None = None
    writer_id: str = ""
    current_weight: str | None = None
    verified_weight: str | None = None

    def __post_init__(self) -> None:
        _set = object.__setattr__
        _rw_exact(self.valid, bool, "valid")
        if type(self.reason_codes) is not tuple or any(type(c) is not str for c in self.reason_codes):
            raise RetrievalWeightInvalid("reason_codes must be a tuple of str")
        if type(self.skipped_checks) is not tuple or any(type(c) is not str for c in self.skipped_checks):
            raise RetrievalWeightInvalid("skipped_checks must be a tuple of str")
        if self.transition_id is not None:
            _set(self, "transition_id", _rw_hex16(self.transition_id, "transition_id"))
        _rw_exact(self.memory_id, str, "memory_id")
        if self.from_weight is not None:
            _set(self, "from_weight", _rw_weight_text(self.from_weight, "from_weight"))
        if self.to_weight is not None:
            _set(self, "to_weight", _rw_weight_text(self.to_weight, "to_weight"))
        if self.delta is not None:
            _set(self, "delta", _rw_weight_text(self.delta, "delta"))
        _rw_exact(self.policy_version, int, "policy_version")
        _rw_exact(self.reason_code, str, "reason_code")
        _rw_exact(self.signal_source, str, "signal_source")
        _rw_exact(self.subject_id, str, "subject_id")
        if self.observed_at is not None:
            _set(self, "observed_at", _rw_instant(self.observed_at, "observed_at"))
        if self.effective_at is not None:
            _set(self, "effective_at", _rw_instant(self.effective_at, "effective_at"))
        if self.signed_at is not None:
            _set(self, "signed_at", _rw_instant(self.signed_at, "signed_at"))
        if self.payload_hash is not None:
            _set(self, "payload_hash", _rw_hex32(self.payload_hash, "payload_hash"))
        if self.evidence_hash is not None:
            _set(self, "evidence_hash", _rw_hex32(self.evidence_hash, "evidence_hash"))
        if self.signature is not None:
            _set(self, "signature", _rw_hex64(self.signature, "signature"))
        _rw_exact(self.writer_id, str, "writer_id")
        if self.current_weight is not None:
            _set(self, "current_weight", _rw_weight_text(self.current_weight, "current_weight"))
        if self.verified_weight is not None:
            _set(self, "verified_weight", _rw_weight_text(self.verified_weight, "verified_weight"))

    @property
    def primary_reason(self) -> str:
        """The first failure reason, or ``"ok"`` when valid."""
        if self.valid:
            return "ok"
        return self.reason_codes[0] if self.reason_codes else "record_invalid"


class UnsupportedRetrievalWeightRepository:
    """Base for backends that do not implement the weight ledger yet.

    Every operation raises :class:`RetrievalWeightUnavailable` naming the
    backend. Nothing here returns ``None``, an empty list, or a zero
    counter: a caller on an unsupported backend must see a raise, never a
    plausible-looking empty result. Subclasses set ``backend_name``; the
    contract suite skips them with exactly that named reason.
    """

    backend_name: str = "unsupported"

    def _unsupported(self, operation: str) -> RetrievalWeightUnavailable:
        return RetrievalWeightUnavailable(f"retrieval-weight {operation} is not supported on {self.backend_name}")

    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        raise self._unsupported("lock_memory_for_weight_update")

    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        raise self._unsupported("get_current_weight")

    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        raise self._unsupported("append_transition")

    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        raise self._unsupported("latest_transition")

    async def list_transitions(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
        since: str | None = None,
        until: str | None = None,
        limit: int = 100,
    ) -> list[RetrievalWeightTransitionRow]:
        raise self._unsupported("list_transitions")

    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        raise self._unsupported("transition_window")

    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        raise self._unsupported("verify_head")


class RetrievalWeightRepository(ABC):
    """Bounded, signed retrieval-weight transition storage (design §14).

    The append-only ledger ``memory_retrieval_weight_transitions`` plus the
    materialized head ``memories.retrieval_weight``. Every method runs
    inside the caller's :class:`Transaction` and never reads the clock:
    every timestamp arrives as a caller argument in canonical UTC text, so
    the same call replays to the same stored state on every engine.

    Contract rules:

    * **Typed records, fresh copies.** Reads return frozen records that are
      never live views of stored state; ``bytes`` fields are immutable.
    * **Exact-type arguments.** Every argument is accepted only as the
      exact ``str`` / ``bytes`` / ``int`` type named in its signature — a
      subclass, a ``bool`` where an ``int`` is asked for, and any other
      shape is refused with :class:`RetrievalWeightInvalid`. Bare
      ``TypeError`` / ``ValueError`` / ``RuntimeError`` never escape.
    * **Typed errors only** (:class:`RetrievalWeightError` subclasses), and
      refusals never echo rejected values.
    * **Bounded.** ``limit`` is 1..:data:`RETRIEVAL_WEIGHT_LIST_MAX_LIMIT`;
      ``since``/``until`` windows are validated like the sibling ``UTC
      window`` helpers (both set or both unset, ``since`` before ``until``).
    * **Atomic where stated.** The memory-row lock, current-weight read,
      ledger insert and materialized update are one transaction and one
      critical section (§7.1). The ABC read used for a transition write is
      the dedicated locking read :meth:`lock_memory_for_weight_update`;
      the ordinary read :meth:`get_current_weight` is for readers only.
    * **Deterministic order.** ``signed_at DESC, transition_id DESC``, so
      equal timestamps still order deterministically (§4.2).
    * **No engine rounding.** Implementations persist the quantized
      canonical strings the caller signed; rounding is application-layer
      Python ``Decimal`` only (design §4.5), never engine ``ROUND``.

    .. note:: Engine notes an SQL implementation must honor

       * **MySQL / MariaDB — no ``RETURNING``.** Neither engine supports a
         ``RETURNING`` clause, so the ledger insert reads the row back by
         primary key in the same transaction.
       * **Oracle / Db2 — duplicate-key mapping.** Both engines signal a
         unique-constraint violation as a driver error code, not as a row
         count: ORA-00001 and Db2 SQLSTATE 23505. A
         ``(memory_id, subject_id, signal_id)`` replay maps to
         :class:`RetrievalWeightDuplicate`; a duplicate
         ``transition_id`` maps to :class:`RetrievalWeightConflict`.
       * **Oracle — named binds, ``FETCH FIRST``.** Oracle spells
         parameters ``:name`` and pages with ``FETCH FIRST n ROWS ONLY``.
       * **Db2 — positional binds, ``FETCH FIRST``.** Db2-native SQL uses
         ``?`` positional binds and ``FETCH FIRST n ROWS ONLY``.
    """

    @abstractmethod
    async def lock_memory_for_weight_update(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow:
        """Lock the ``memories`` row for a transition write and return it.

        The dedicated locking read of design §7.1 and §14 — the ONLY read
        the transition writer may use for its step-3 current-weight read.
        It locks the row for the caller's transaction (``FOR UPDATE``
        where the engine supports row locks; SQLite's serialized writer
        makes the same transaction exclusive) and returns the locked row
        projected to the writer fields. It is never ``None``: a missing or
        invisible memory raises :class:`RetrievalWeightNotFound`.
        """

    @abstractmethod
    async def get_current_weight(self, tx: Transaction, *, memory_id: str) -> MemoryWeightRow | None:
        """Return the current materialized head, or ``None`` when missing.

        An ordinary non-locking read for ranking, verification and KRONOS.
        The transition writer path never calls this; it calls
        :meth:`lock_memory_for_weight_update`.
        """

    @abstractmethod
    async def append_transition(
        self, tx: Transaction, *, record: RetrievalWeightTransitionRecord, signature: bytes
    ) -> RetrievalWeightTransitionRow:
        """Insert one ledger row and update the materialized head atomically.

        The caller signs ``record`` first; ``signature`` is the Ed25519
        signature over the canonical bytes. The insert and the
        ``memories.retrieval_weight`` update commit together or roll back
        together — never one without the other. A ``signal_id`` replay
        raises :class:`RetrievalWeightDuplicate` and writes nothing; a
        stale ``from_weight`` (a concurrent writer won first) raises
        :class:`RetrievalWeightConflict`.
        """

    @abstractmethod
    async def latest_transition(
        self, tx: Transaction, *, audit_memory_key: bytes
    ) -> RetrievalWeightTransitionRow | None:
        """Return the ledger head for ``audit_memory_key`` or ``None``.

        Selected through the audit memory key and ordered by ``signed_at
        DESC, transition_id DESC`` (§4.2), so equal timestamps still pick
        one deterministic head.
        """

    @abstractmethod
    async def list_transitions(
        self,
        tx: Transaction,
        *,
        audit_memory_key: bytes,
        since: str | None = None,
        until: str | None = None,
        limit: int = 100,
    ) -> list[RetrievalWeightTransitionRow]:
        """List ledger rows for one memory in deterministic head order.

        ``since``/``until`` are an optional half-open ``[since, until)``
        canonical-instant window (both set or both unset); ``limit`` is
        1..:data:`RETRIEVAL_WEIGHT_LIST_MAX_LIMIT`.
        """

    @abstractmethod
    async def transition_window(
        self, tx: Transaction, *, namespace: str, since: str, until: str, limit: int = 100
    ) -> list[RetrievalWeightTransitionRow]:
        """List ledger rows for one namespace in a mandatory UTC window.

        The bounded read behind KRONOS (§8.2, §10): ``since`` and ``until``
        are both required canonical UTC instants with ``since`` before
        ``until``; ``limit`` is 1..:data:`RETRIEVAL_WEIGHT_LIST_MAX_LIMIT`.
        Rows come back in deterministic order (``signed_at``, then
        ``transition_id``), never unbounded.
        """

    @abstractmethod
    async def verify_head(self, tx: Transaction, *, memory_id: str) -> RetrievalWeightVerification:
        """Compare the materialized head with the latest signed ledger row.

        Reports agreement separately from signature failure: a materialized
        mismatch is its own reason, never folded into the signature codes.
        A memory with no ledger row verifies only when its materialized head
        is ``None``; a non-NULL head with no ledger row is a
        ``materialization_mismatch``. A missing or invisible memory raises
        :class:`RetrievalWeightNotFound`.
        """


class BackendCapabilityMissing(HTTPException):
    """Raised when a caller reaches a repository unsupported by a backend."""

    def __init__(self, capability: str, backend_name: str | None = None, status_code: int = 503):
        self.capability = capability
        self.backend_name = backend_name
        suffix = f" for {backend_name}" if backend_name else ""
        super().__init__(
            status_code=status_code,
            detail=f"persistence backend does not support {capability!r}{suffix}",
        )


def require_utc_window(
    since: Any, until: Any, *, order: tuple[str, str] = ("since", "until")
) -> tuple[datetime, datetime]:
    """Validate a mandatory half-open ``[since, until)`` window.

    Both bounds are required, both must be timezone-aware (a naive datetime
    names no instant), and ``since`` must precede ``until``. A read whose
    window is ambiguous or empty is a caller defect; reporting a fabricated
    empty series instead would look like "no traffic".
    """
    for name, value in ((order[0], since), (order[1], until)):
        if not isinstance(value, datetime):
            raise TypeError(f"{name} must be a datetime")
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{name} must be timezone-aware")
    start = since.astimezone(timezone.utc)
    end = until.astimezone(timezone.utc)
    if start >= end:
        raise ValueError("window must be non-empty: since must precede until")
    return start, end


class PersistenceCapabilityBase(Protocol):
    """Common facade shape shared by every persistence capability."""

    def transactional(
        self,
        *,
        isolation: IsolationLevel | None = None,
        readonly: bool = False,
    ) -> AsyncContextManager[Transaction]:
        """Open a backend-neutral transaction context.

        ``readonly=True`` must reject writes or fail before yielding.
        Unsupported combinations raise ValueError.

        ``isolation=None`` keeps each backend's existing default, so every
        pre-existing call site is unchanged. A non-None value is a REAL
        request that the backend must honor or refuse — never silently ignore.

        Per-backend mapping of ``isolation="repeatable_read", readonly=True``
        (the MPF export's requirement — one snapshot for every read in the
        export, and no writes):

        ===========  =====================================================
        Postgres     ``BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY``.
                     True MVCC snapshot taken at first statement.
        MySQL /      ``SET TRANSACTION ISOLATION LEVEL REPEATABLE READ``
        MariaDB      then ``START TRANSACTION READ ONLY``. InnoDB takes a
                     consistent read view at the first read.
        Oracle       ``SET TRANSACTION READ ONLY``. Oracle has no
                     REPEATABLE READ keyword; read-only transactions give
                     statement-set read consistency from a single SCN,
                     which is the guarantee REPEATABLE READ names
                     elsewhere. Read-write SERIALIZABLE maps to
                     ``ISOLATION LEVEL SERIALIZABLE``.
        Db2          Read-only requests raise ValueError before checkout.
        SQLite       **Different mechanism, equivalent guarantee — see
                     below.** This is the one row that is NOT the same
                     thing under a different name. ``readonly`` is
                     enforced here via ``PRAGMA query_only=1`` (backlog
                     F-01); a write on a ``readonly=True`` SQLite
                     transaction raises, like the other five backends.
        ===========  =====================================================

        SQLite, honestly stated
        -----------------------
        SQLite has no ``READ COMMITTED`` / ``REPEATABLE READ`` vocabulary at
        all; it has ``DEFERRED`` / ``IMMEDIATE`` / ``EXCLUSIVE`` *locking*
        modes. Mapping our level names onto those names would be a lie.

        What SQLite genuinely provides, and what this implementation uses, is:
        in **WAL mode** (which MNEMOS enables — ``PRAGMA journal_mode=WAL``),
        a read transaction takes a snapshot of the database as of its first
        read and sees NOTHING committed by any writer afterwards, until it
        ends. That is precisely the consistency property ``repeatable_read``
        is being asked for here — a stable snapshot for the duration of the
        export — arrived at by a different mechanism.

        Two real caveats, not papered over:

        1. A ``BEGIN DEFERRED`` does not acquire the read snapshot until the
           first actual read. This implementation therefore issues a trivial
           ``SELECT`` immediately after BEGIN so the snapshot is pinned at
           ``transactional()`` entry, matching the other five backends. Without
           that, rows committed between BEGIN and the first real query would be
           visible and the guarantee would be silently weaker.
        2. ``readonly=True`` IS enforced on SQLite now (backlog F-01), though
           not with a keyword: SQLite has no ``START TRANSACTION READ ONLY``,
           so the implementation sets ``PRAGMA query_only=1`` for the
           transaction and restores the prior value afterwards — on commit,
           rollback, exception and all other exit paths. A write (or DDL)
           issued on a ``readonly=True`` SQLite transaction now raises
           ``sqlite3.OperationalError`` ("attempt to write a readonly
           database") and rolls the transaction back, matching the other
           five backends' native server-side rejection.

        Raises ``ValueError`` for an isolation level the backend cannot honor,
        rather than downgrading — a silently downgraded export snapshot is the
        exact failure this parameter exists to prevent.
        """
        ...

    @property
    def capabilities(self) -> set[str]:
        """Capability names implemented by this backend."""
        ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...


@runtime_checkable
class CorePersistence(PersistenceCapabilityBase, Protocol):
    """Core memory/category/search persistence surface."""

    _supports_core_persistence: Literal[True]

    async def fetch_server_now(self, tx: Transaction) -> datetime:
        """Return the DATABASE server's current timestamp, timezone-aware.

        Lives on the backend facade rather than a repository because it is a
        property of the session, not of any table.

        Why the app clock is not acceptable here: the MPF export stamps an
        ``export_as_of`` anchor into its pagination cursor, and every later
        page filters ``executed_at <= export_as_of``. That comparison happens
        in the database, against values the database wrote. If the anchor came
        from the app's clock, any skew between app host and DB host would
        either admit rows that committed after the export began (clock ahead)
        or silently drop rows that committed before it (clock behind). Both are
        wrong, and both are invisible in testing on a single host where the two
        clocks agree.

        Implementations return an aware ``datetime`` in UTC. Backends whose
        native "now" is naive or session-local (Db2's ``CURRENT TIMESTAMP``,
        SQLite's ``CURRENT_TIMESTAMP``) MUST attach UTC explicitly rather than
        handing back a naive value — a naive anchor compared against a
        timestamptz column is exactly the skew bug this method exists to avoid.
        """
        raise NotImplementedError("fetch_server_now is not implemented")

    async def record_usage_ledger(
        self,
        tx: Transaction,
        record: UsageLedgerRecord,
    ) -> UsageLedgerResult:
        """Record model-token usage.

        Only the Postgres backend implements KNEMON MVP Step 1.
        """
        raise NotImplementedError("usage_ledger is Postgres-only")

    async def insert_pantheon_routing_audit(
        self,
        tx: Transaction,
        record: Mapping[str, Any],
    ) -> None:
        """Insert one PANTHEON routing audit row using this backend's SQL dialect."""
        raise NotImplementedError("pantheon routing audit is not implemented")

    async def fetch_category_decay_rows(self, tx: Transaction) -> list[Row]:
        """Return rows from the per-category decay table."""
        raise NotImplementedError("category decay is not implemented")

    async def upsert_category_decay(
        self,
        tx: Transaction,
        *,
        category: str,
        half_life_days: float,
        decay_kind: str,
        floor: float,
    ) -> None:
        """Insert or update one per-category decay row."""
        raise NotImplementedError("category decay is not implemented")

    async def create_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
        entry_date: Any | None,
        topic: str,
        content: str,
        metadata: dict[str, Any] | None,
    ) -> Row:
        """Create one journal entry."""
        raise NotImplementedError("journal persistence is not implemented")

    async def list_journal_entries(
        self,
        tx: Transaction,
        *,
        owner_id: str,
        namespace: str,
        entry_date: Any | None,
        topic: str | None,
        search: str | None,
        limit: int,
    ) -> list[Row]:
        """List journal entries within one owner namespace."""
        raise NotImplementedError("journal persistence is not implemented")

    async def delete_journal_entry(
        self,
        tx: Transaction,
        *,
        entry_id: str,
        owner_id: str,
        namespace: str,
    ) -> bool:
        """Delete one journal entry by scoped id."""
        raise NotImplementedError("journal persistence is not implemented")

    @property
    def memories(self) -> MemoryRepository: ...

    @property
    def kg_triples(self) -> KGRepository: ...

    @property
    def memory_versions(self) -> VersionRepository: ...

    @property
    def memory_branches(self) -> BranchRepository: ...

    @property
    def compression(self) -> CompressionRepository: ...

    @property
    def compression_queue(self) -> CompressionQueueRepository: ...

    @property
    def morpheus(self) -> MorpheusRepository:
        """v3.3 MORPHEUS run-lifecycle CRUD repository.

        Item 11a of the 12-item ABC migration: the runner now routes
        every ``begin_run`` / ``set_phase`` / ``update_counters`` /
        ``increment_extract_counters`` / ``finish_run`` / ``fail_run``
        / ``sweep_orphan_runs`` / ``rollback_run`` call through this
        property so the same caller code works on Postgres, SQLite,
        MySQL/MariaDB, Oracle, and Db2.

        Default :class:`NotImplementedError` so a backend that hasn't
        shipped this ABC yet fails loudly at first call rather than
        silently pretending to support MORPHEUS — concrete backends
        override this property when the implementation lands.
        """
        raise NotImplementedError("morpheus run-lifecycle repository is not implemented")

    @property
    def webhooks(self) -> WebhookRepository: ...

    @property
    def nats_dispatch_log(self) -> NatsDispatchLogRepository: ...

    @property
    def admin_lifecycle(self) -> AdminLifecycleRepository:
        """Operator archive/restore and deletion-request lifecycle contract.

        Every backend facade exposes this so the admin routes call
        ``backend.admin_lifecycle.<method>(tx, ...)`` instead of holding a
        module-level adapter that reaches for a raw driver pool. Default
        :class:`NotImplementedError` so a facade that has not wired the
        repository fails loudly at first call.
        """
        raise NotImplementedError("admin lifecycle repository is not implemented")

    @property
    def deletion_fence(self) -> DeletionFenceRepository:
        """Non-memory deletion write fence (CROSS-T33).

        Every backend facade exposes this so the KG / journal / state /
        entities / sessions write paths probe the deletion scope through the
        persistence ABC instead of reaching for a raw driver pool. Default
        :class:`NotImplementedError` so a facade that has not wired the
        repository fails loudly at first call rather than silently accepting
        a write inside a GDPR deletion.
        """
        raise NotImplementedError("deletion fence repository is not implemented")

    @property
    def consultations_audit(self) -> ConsultationAuditRepository: ...


@runtime_checkable
class OAuthPersistence(PersistenceCapabilityBase, Protocol):
    """OAuth provider, identity, token, and browser-session persistence."""

    _supports_oauth_persistence: Literal[True]

    @property
    def oauth(self) -> OAuthRepository: ...


@runtime_checkable
class SessionsPersistence(PersistenceCapabilityBase, Protocol):
    """Chat session and session-log persistence."""

    _supports_sessions_persistence: Literal[True]

    @property
    def sessions(self) -> SessionsRepository: ...


@runtime_checkable
class ConsultationsPersistence(PersistenceCapabilityBase, Protocol):
    """GRAEAE consultation persistence."""

    _supports_consultations_persistence: Literal[True]

    @property
    def consultations(self) -> ConsultationsRepository: ...


@runtime_checkable
class FederationPersistence(PersistenceCapabilityBase, Protocol):
    """Federation peers, sync log, and feed-query persistence."""

    _supports_federation_persistence: Literal[True]

    @property
    def federation(self) -> FederationRepository: ...


@runtime_checkable
class AuditPersistence(PersistenceCapabilityBase, Protocol):
    """Memory audit-chain and audit-root persistence."""

    _supports_audit_persistence: Literal[True]

    @property
    def audit_chain(self) -> AuditChainRepository | None:
        """v6.2 M-2.2.1 audit chain repository.

        Returns ``None`` on backends that haven't shipped the audit
        chain rows yet — callers should treat None as
        ``MNEMOS_AUDIT_CHAIN=off`` (no audit writes attempted).
        Concrete backends override this property when the implementation
        lands.
        """
        return None


@runtime_checkable
class StatePersistence(PersistenceCapabilityBase, Protocol):
    """Job-state, distillation-state, and generic state-kv persistence."""

    _supports_state_persistence: Literal[True]

    @property
    def state_kv(self) -> StateRepository: ...


@runtime_checkable
class ExportSnapshotPersistence(PersistenceCapabilityBase, Protocol):
    """Resumable MPF v0.3 export-snapshot persistence."""

    _supports_export_snapshot_persistence: Literal[True]

    @property
    def export_snapshots(self) -> ExportSnapshotRepository: ...


@runtime_checkable
class PinakesReviewPersistence(PersistenceCapabilityBase, Protocol):
    """PINAKES letter review lifecycle persistence."""

    _supports_pinakes_review_persistence: Literal[True]

    @property
    def pinakes_review(self) -> "PinakesReviewRepository": ...


@runtime_checkable
class PinakesRecordsPersistence(PersistenceCapabilityBase, Protocol):
    """PINAKES compiled-record layer persistence.

    Advertised only where the layer is verified: today that is the engines
    whose facade implements the repository and whose migrations create the
    tables (SQLite and PostgreSQL in this slice). An engine that keeps the
    tables but has no verified implementation does not advertise the
    capability, so ``require_pinakes_records`` answers with the usual
    capability error instead of a half-working record layer.
    """

    _supports_pinakes_records_persistence: Literal[True]

    @property
    def pinakes_records(self) -> "CompiledRecordRepository": ...


@runtime_checkable
class AclPersistence(PersistenceCapabilityBase, Protocol):
    """Per-principal memory ACL grant/revoke/list persistence.

    Advertised only by multi-user backends (Postgres/Oracle/Db2);
    single-user SQLite omits ``ACL_CAPABILITY`` so the management
    routes degrade to 503 there.
    """

    _supports_acl_persistence: Literal[True]

    @property
    def acl(self) -> AclRepository: ...


@runtime_checkable
class AgentIdentityPersistence(PersistenceCapabilityBase, Protocol):
    """Signed agent identity and replay-nonce persistence (V8-O08 job J2a).

    Advertised only by backends that implement :class:`AgentIdentityRepository`
    and expose it through the ``agent_identities`` facade property. The
    default for every existing backend is "not supported" — the capability is
    absent from ``capabilities`` and the ``agent_identities`` property is not
    wired — so nothing changes until a later job (design § 7 J2–J5) ships an
    engine. A caller that reaches for the capability on an unsupported backend
    uses :func:`require_agent_identities`, which raises
    :class:`BackendCapabilityMissing` (the 503-mapped error) rather than an
    ``AttributeError``.
    """

    _supports_agent_identities_persistence: Literal[True]

    @property
    def agent_identities(self) -> AgentIdentityRepository: ...


@runtime_checkable
class SourceIntakePersistence(PersistenceCapabilityBase, Protocol):
    """Source-intake registration and content-hash index persistence (V8-P11 job J1).

    Advertised only by backends that implement :class:`SourceIntakeRepository`
    and expose it through the ``source_intake`` facade property. The default
    for every existing backend is "not supported" — the capability is absent
    from ``capabilities`` and the ``source_intake`` property is not wired — so
    nothing changes until a later job (design § 18 J2–J5) ships an engine. A
    caller that reaches for the capability on an unsupported backend uses
    :func:`require_source_intake`, which raises :class:`BackendCapabilityMissing`
    (the 503-mapped error) rather than an ``AttributeError``.
    """

    _supports_source_intake_persistence: Literal[True]

    @property
    def source_intake(self) -> SourceIntakeRepository: ...


class ScheduleStoreRepository(ABC):
    """Durable history, token accounting, fenced claims, and audit decisions."""

    @abstractmethod
    async def history_row(self, tx: Transaction | None, *, schedule_key: str) -> ScheduleHistoryRow | None: ...

    @abstractmethod
    async def record_run(self, tx: Transaction | None, *, schedule_key: str, last_run_at: str, ok: bool) -> None: ...

    @abstractmethod
    async def tokens_today(self, tx: Transaction | None, *, ledger_day: str) -> int: ...

    @abstractmethod
    async def add_tokens(self, tx: Transaction | None, *, ledger_day: str, tokens: int) -> int: ...

    @abstractmethod
    async def claim(
        self,
        tx: Transaction | None,
        *,
        due_window_key: str,
        schedule_key: str,
        namespace: str,
        owner: str,
        fencing_token: int,
        lease_expires_at: str,
        claimed_at: str,
    ) -> ScheduleClaim | None: ...

    @abstractmethod
    async def claim_live(self, tx: Transaction | None, *, due_window_key: str) -> ScheduleClaim | None: ...

    @abstractmethod
    async def renew_lease(
        self, tx: Transaction | None, *, due_window_key: str, owner: str, fencing_token: int, lease_expires_at: str
    ) -> bool: ...

    @abstractmethod
    async def complete_claim(
        self, tx: Transaction | None, *, due_window_key: str, owner: str, fencing_token: int
    ) -> bool: ...

    @abstractmethod
    async def release_expired_claims(self, tx: Transaction | None, *, before: str, limit: int) -> int: ...

    @abstractmethod
    async def log_decision(
        self,
        tx: Transaction | None,
        *,
        operation_id: str,
        decision: str,
        schedule_key: str,
        namespace: str,
        reason: str | None,
        recorded_at: str,
    ) -> None: ...

    @abstractmethod
    async def audit_trail(self, tx: Transaction | None, *, limit: int = 100) -> list[ScheduleAuditRow]: ...


@runtime_checkable
class ScheduleStorePersistence(PersistenceCapabilityBase, Protocol):
    """Backend facade for scheduler claims, history, budgets, and audit."""

    _supports_schedule_store_persistence: Literal[True]

    @property
    def schedule_store(self) -> ScheduleStoreRepository: ...


@runtime_checkable
class RetrievalWeightPersistence(PersistenceCapabilityBase, Protocol):
    """Retrieval-weight transition ledger persistence (V8-O07 job J3).

    Advertised only by backends that implement
    :class:`RetrievalWeightRepository` and expose it through the
    ``retrieval_weights`` facade property. The default for every existing
    backend is "not supported" — the capability is absent from
    ``capabilities`` and the ``retrieval_weights`` property is not wired
    — so nothing changes until a later job (design § 16 J4–J7) ships an
    engine. A caller that reaches for the capability on an unsupported
    backend uses :func:`require_retrieval_weights`, which raises
    :class:`BackendCapabilityMissing` (the 503-mapped error) rather than an
    ``AttributeError``.
    """

    _supports_retrieval_weight_persistence: Literal[True]

    @property
    def retrieval_weights(self) -> RetrievalWeightRepository: ...


def require_pinakes_review(backend: object) -> PinakesReviewRepository:
    """Return ``backend.pinakes_review`` or raise :class:`BackendCapabilityMissing`.

    Domain code (``mnemos.domain.pinakes.lifecycle``) calls this instead of
    reaching for the attribute directly, so a backend that has not advertised
    the review capability fails with the same 503-mapped error as every other
    storage capability rather than an ``AttributeError``.
    """
    require_capability(backend, PINAKES_REVIEW_CAPABILITY)
    return backend.pinakes_review  # type: ignore[attr-defined]


def require_export_snapshots(backend: object) -> ExportSnapshotRepository:
    """Return ``backend.export_snapshots`` or raise :class:`BackendCapabilityMissing`.

    The v0.3 resumable-export domain calls this instead of reaching for the
    attribute directly, so a backend that has not advertised the snapshot
    capability fails with the same 503-mapped error as every other storage
    capability rather than an ``AttributeError``.
    """
    require_capability(backend, EXPORT_SNAPSHOT_CAPABILITY)
    return backend.export_snapshots  # type: ignore[attr-defined]


def require_pinakes_records(backend: object) -> CompiledRecordRepository:
    """Return ``backend.pinakes_records`` or raise :class:`BackendCapabilityMissing`.

    Compiler and read-path code calls this instead of reaching for the
    attribute directly, so a backend that has not advertised the compiled-
    record capability fails with the same 503-mapped error as every other
    storage capability rather than an ``AttributeError``.
    """
    require_capability(backend, PINAKES_RECORDS_CAPABILITY)
    return backend.pinakes_records  # type: ignore[attr-defined]


def require_agent_identities(backend: object) -> AgentIdentityRepository:
    """Return ``backend.agent_identities`` or raise :class:`BackendCapabilityMissing`.

    Auth-path and admin-route code calls this instead of reaching for the
    attribute directly, so a backend that has not advertised the agent-identity
    capability fails with the same 503-mapped error as every other storage
    capability rather than an ``AttributeError``.
    """
    require_capability(backend, AGENT_IDENTITY_CAPABILITY)
    return backend.agent_identities  # type: ignore[attr-defined]


def require_retrieval_weights(backend: object) -> RetrievalWeightRepository:
    """Return ``backend.retrieval_weights`` or raise :class:`BackendCapabilityMissing`.

    Writer, ranking, verification and KRONOS code calls this instead of
    reaching for the attribute directly, so a backend that has not advertised
    the retrieval-weight capability fails with the same 503-mapped error as
    every other storage capability rather than an ``AttributeError``.
    """
    require_capability(backend, RETRIEVAL_WEIGHT_CAPABILITY)
    return backend.retrieval_weights  # type: ignore[attr-defined]


def require_source_intake(backend: object) -> SourceIntakeRepository:
    """Return ``backend.source_intake`` or raise :class:`BackendCapabilityMissing`.

    Pipeline and admin-route code calls this instead of reaching for the
    attribute directly, so a backend that has not advertised the source-intake
    capability fails with the same 503-mapped error as every other storage
    capability rather than an ``AttributeError``.
    """
    require_capability(backend, SOURCE_INTAKE_CAPABILITY)
    return backend.source_intake  # type: ignore[attr-defined]


PersistenceBackend: TypeAlias = Union[
    CorePersistence,
    OAuthPersistence,
    SessionsPersistence,
    ConsultationsPersistence,
    FederationPersistence,
    AuditPersistence,
    StatePersistence,
    ExportSnapshotPersistence,
    PinakesReviewPersistence,
    PinakesRecordsPersistence,
    AclPersistence,
    AgentIdentityPersistence,
    SourceIntakePersistence,
    RetrievalWeightPersistence,
    ScheduleStorePersistence,
]


def has_capability(backend: object, capability: str) -> bool:
    capabilities = getattr(backend, "capabilities", set())
    return capability in capabilities


# ── Feature-layer support matrix (GRAEAE consult de8f4b2b, 2026-06-01) ────────
# Each install layer needs a set of backend capabilities. A backend "supports" a
# layer only if it implements all required capabilities — derived from the
# existing per-backend ``capabilities`` set, so no per-backend edits are needed.
# core is always supported. See docs/LAYERED_INSTALL.md.
#   graeae -> "consultations": GRAEAE persists muse consultations; a backend
#             lacking it (e.g. a Db2 build that NotImplementedErrors consultation
#             persistence) cannot serve GRAEAE and fails fast at startup.
#   hive   -> no ADDITIONAL persistence-backend capability: the hive job bus is a
#             self-contained SQLite store, and KNEMON usage_ledger recording is
#             best-effort (degrades, never loses the row). The hive layer's real
#             requirement is GRAEAE (enforced by Settings.enforce_layer_direction
#             + the graeae gate), so it transitively needs "consultations".
LAYER_REQUIRED_CAPABILITIES: dict[str, set[str]] = {
    "core": set(),
    "graeae": {"consultations"},
    "hive": set(),
}


def backend_supported_layers(backend: object) -> set[str]:
    """Return the install layers a backend can fully serve (always incl. core)."""
    caps = set(getattr(backend, "capabilities", set()))
    supported = {"core"}
    for layer, required in LAYER_REQUIRED_CAPABILITIES.items():
        if layer == "core":
            continue
        if required <= caps:
            supported.add(layer)
    return supported


def assert_backend_supports_layers(backend: object, active_layers: set[str]) -> None:
    """Fail fast at startup if the backend cannot serve an enabled layer."""
    unsupported = set(active_layers) - backend_supported_layers(backend)
    if unsupported:
        backend_name = type(backend).__name__
        raise NotImplementedError(
            f"persistence backend {backend_name!r} does not support enabled "
            f"layer(s): {sorted(unsupported)}. Disable the layer "
            f"(MNEMOS_ENABLE_*) or choose a backend that implements it. "
            f"See docs/LAYERED_INSTALL.md."
        )


def capability_details_for_backend(backend: object) -> set[str]:
    details = getattr(backend, "capability_details", None)
    if details is not None:
        out = set(details)
        # ``webhooks`` means end-to-end delivery, not merely that the
        # backend can append an outbox row.  Until a backend has a compatible
        # claim/send/finalize worker it must not advertise this capability:
        # doing so makes health/doctor report a feature whose rows will never
        # leave the database.
        if not getattr(backend, "supports_webhooks", False):
            out.discard(WEBHOOKS_CAPABILITY)
        return out

    legacy = set(getattr(backend, "capabilities", set()) or set())
    out: set[str] = set()
    if CORE_CAPABILITY in legacy:
        out.update(
            {
                MEMORY_CRUD_CAPABILITY,
                VECTOR_SEARCH_CAPABILITY,
                FTS_CAPABILITY,
                WEBHOOKS_CAPABILITY,
                JOURNAL_CAPABILITY,
                LEDGER_CAPABILITY,
                KG_CAPABILITY,
                VERSIONS_CAPABILITY,
                BRANCHES_CAPABILITY,
                COMPRESSION_CAPABILITY,
                COMPRESSION_QUEUE_CAPABILITY,
            }
        )
    if OAUTH_CAPABILITY in legacy:
        out.add(OAUTH_DETAIL_CAPABILITY)
    if SESSIONS_CAPABILITY in legacy:
        out.add(SESSIONS_DETAIL_CAPABILITY)
    if CONSULTATIONS_CAPABILITY in legacy:
        out.add(CONSULTATIONS_DETAIL_CAPABILITY)
    if FEDERATION_CAPABILITY in legacy:
        out.add(FEDERATION_DETAIL_CAPABILITY)
    if STATE_CAPABILITY in legacy:
        out.add(STATE_DETAIL_CAPABILITY)
    if AUDIT_CAPABILITY in legacy:
        out.add(AUDIT_DETAIL_CAPABILITY)
    if PINAKES_REVIEW_CAPABILITY in legacy:
        out.add(PINAKES_REVIEW_DETAIL_CAPABILITY)
    if PINAKES_RECORDS_CAPABILITY in legacy:
        out.add(PINAKES_RECORDS_DETAIL_CAPABILITY)
    if getattr(backend, "supports_row_level_security", False):
        out.add(ROW_LEVEL_SECURITY_CAPABILITY)
    if getattr(backend, "supports_listen_notify", False):
        out.add(LISTEN_NOTIFY_CAPABILITY)
    if getattr(backend, "supports_advisory_locks", False):
        out.add(ADVISORY_LOCKS_CAPABILITY)
    if not getattr(backend, "supports_webhooks", False):
        out.discard(WEBHOOKS_CAPABILITY)
    return out


def require_capability(backend: object, capability: str) -> None:
    if not has_capability(backend, capability):
        raise BackendCapabilityMissing(capability, type(backend).__name__)


@asynccontextmanager
async def null_transaction(tx: Transaction) -> AsyncIterator[Transaction]:
    """Yield an existing transaction without managing its lifecycle."""
    yield tx
