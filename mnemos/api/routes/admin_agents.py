"""MNEMOS v1 admin endpoints — signed agent identity (root only, V8-O08 J7).

Root-only enrollment with proof of possession, listing, revocation and
rotation. Every route writes through the ``AgentIdentityRepository`` ABC
(design section 3.3), never raw SQL, and every failure body is uniform:
it names the outcome, never a key, a principal, or which of the
caller's inputs was wrong.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from mnemos.agent_identity.crypto import (
    AgentIdentityCryptoError,
    canonical_timestamp,
    decode_public_key,
    verify_enrollment_proof,
    verify_rotation_proof,
)
from mnemos.api.dependencies import UserContext, require_root
from mnemos.api.persistence_helpers import (
    backend_or_503,
    require_oauth_backend,
    require_write_allowed,
)
from mnemos.core.config import get_settings
from mnemos.persistence.base import (
    AGENT_IDENTITY_AGENT_ID_MAX_BYTES,
    AGENT_IDENTITY_LIST_MAX_LIMIT,
    AGENT_IDENTITY_MAX_SCOPES,
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityExpired,
    AgentIdentityInvalid,
    AgentIdentityNotFound,
    AgentIdentityRevoked,
    require_agent_identities,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/admin/agents", tags=["admin"])

#: Per-principal cap for enrolled agent identities.
AGENT_MAX_ACTIVE = 10

#: Upper bound on request-body-driven fields the route layer accepts
#: before the repository validates them.
_BODY_FIELD_MAX_BYTES = 2048


async def require_root_without_agent(user: UserContext = Depends(require_root)) -> UserContext:
    """Root only, and never through a signed agent identity.

    The identity routes mint, rotate and revoke credentials, so a request
    that authenticated as an agent (``agent_id`` set on the context) is
    refused even when the principal behind it is root. The message is
    fixed and echoes no value from the request or the context.
    """
    if getattr(user, "agent_id", None) is not None:
        raise HTTPException(status_code=403, detail="Agent identities cannot manage agent identities")
    return user


def _enrollment_failure() -> HTTPException:
    return HTTPException(status_code=400, detail="agent enrollment failed")


def _rotation_failure() -> HTTPException:
    return HTTPException(status_code=400, detail="agent rotation failed")


def _utc_now_text() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


class AgentEnrollRequest(BaseModel):
    """Enrollment payload: the operator-chosen stable id, the principal
    the agent acts for, the candidate public key, and the proof that the
    enrollee holds the matching private key."""

    agent_id: str = Field(..., min_length=1, max_length=AGENT_IDENTITY_AGENT_ID_MAX_BYTES)
    user_id: str = Field(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES)
    public_key: str = Field(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES)
    proof: str = Field(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES)
    timestamp: int = Field(...)
    label: Optional[str] = Field(default=None, max_length=_BODY_FIELD_MAX_BYTES)
    # One over the repository bound so an over-long list reaches the
    # repository and is refused there as a 400, rather than being
    # truncated silently by the request layer.
    scopes: Optional[List[str]] = Field(default=None, max_length=AGENT_IDENTITY_MAX_SCOPES + 1)
    expires_at: Optional[str] = Field(default=None, max_length=64)


class AgentRotateRequest(BaseModel):
    """Rotation payload: the replacement public key with its proof."""

    public_key: str = Field(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES)
    proof: str = Field(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES)
    timestamp: int = Field(...)
    expected_key_version: int = Field(..., ge=1)
    # One over the repository bound, same rationale as enrollment.
    scopes: Optional[List[str]] = Field(default=None, max_length=AGENT_IDENTITY_MAX_SCOPES + 1)
    expires_at: Optional[str] = Field(default=None, max_length=64)
    label: Optional[str] = Field(default=None, max_length=_BODY_FIELD_MAX_BYTES)


class AgentIdentityResponse(BaseModel):
    """One enrolled identity. Carries the key id and status, never key
    material or principal internals beyond the enrolled principal."""

    agent_id: str
    user_id: str
    key_id: str
    key_version: int
    label: Optional[str] = None
    scopes: Optional[List[str]] = None
    created_at: str
    expires_at: Optional[str] = None
    revoked_at: Optional[str] = None
    proof_recorded: bool = False


class AgentIdentityListResponse(BaseModel):
    items: List[AgentIdentityResponse]
    # Opaque keyset cursor for the next page: "<created_at>|<agent_id>".
    # A single string (not a pair) so the parse rule is one split.
    next_after: Optional[str] = None


def _to_response(record: object) -> AgentIdentityResponse:
    scopes = getattr(record, "scopes", None)
    return AgentIdentityResponse(
        agent_id=record.agent_id,  # type: ignore[attr-defined]
        user_id=record.user_id,  # type: ignore[attr-defined]
        key_id=record.key_id,  # type: ignore[attr-defined]
        key_version=record.key_version,  # type: ignore[attr-defined]
        label=record.label,  # type: ignore[attr-defined]
        scopes=None if scopes is None else list(scopes),
        created_at=record.created_at,  # type: ignore[attr-defined]
        expires_at=record.expires_at,  # type: ignore[attr-defined]
        revoked_at=record.revoked_at,  # type: ignore[attr-defined]
        proof_recorded=bool(getattr(record, "proof_recorded", False)),
    )


def _proof_window_ok(timestamp: int | str) -> bool:
    """The proof instant must be inside the configured skew window.

    Accepts the canonical timestamp text the proof is verified against,
    so the window check and the cryptographic check always see the one
    normalized instant.
    """
    try:
        skew = int(getattr(get_settings(), "agent_skew_seconds", 300))
    except Exception:
        skew = 300
    now = int(datetime.now(timezone.utc).timestamp())
    return abs(now - int(timestamp)) <= skew


def _audience() -> str:
    try:
        return str(getattr(get_settings(), "agent_audience", "mnemos") or "mnemos")
    except Exception:
        return "mnemos"


def _decode_proof_text(proof: object) -> bytes:
    """Decoded proof bytes, bounded and canonical.

    Rejects over-long input up front and defers the canonical-form
    check to the crypto layer, so there is exactly one decoder for the
    wire form and the route never carries a second copy of it.
    """
    from mnemos.agent_identity import crypto as _crypto

    if not isinstance(proof, str):
        raise _enrollment_failure()
    if len(proof) > _BODY_FIELD_MAX_BYTES:
        raise _enrollment_failure()
    text = proof.strip()
    if not text:
        raise _enrollment_failure()
    raw = _crypto.decode_proof_signature(text)
    if raw is None:
        raise _enrollment_failure()
    return raw


@router.post("", response_model=AgentIdentityResponse, status_code=201)
async def enroll_agent(
    request: AgentEnrollRequest,
    user: UserContext = Depends(require_root_without_agent),
):
    """Enroll one agent identity (root only).

    Verifies the possession proof against the candidate public key
    before writing anything, then records the identity through the
    repository ABC. A revoked id is never reused.

    The proof binds the client-chosen instant: it must fall inside the
    configured skew window or the enrollment is refused. The stored
    ``created_at`` is the server clock at write time, not the proof
    instant — the skew window bounds how far apart the two can be, and
    a replayed proof re-enrolls the same tuple, which the repository
    refuses as a duplicate.
    """
    require_write_allowed()
    backend = backend_or_503()
    try:
        identities = require_agent_identities(backend)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    try:
        stamp = canonical_timestamp(request.timestamp)
    except AgentIdentityCryptoError:
        raise _enrollment_failure() from None
    # The skew window is checked on the SAME normalized instant the
    # proof is verified against, so normalization (e.g. "00123" -> "123")
    # can never make the two checks disagree.
    if not _proof_window_ok(int(stamp)):
        raise _enrollment_failure()
    try:
        raw_key = decode_public_key(request.public_key)
    except AgentIdentityCryptoError:
        raise _enrollment_failure() from None
    proof_bytes = _decode_proof_text(request.proof)
    audience = _audience()
    oauth_backend = require_oauth_backend()
    now_text = _utc_now_text()
    try:
        async with backend.transactional() as tx:
            # Every state-dependent validation and the write share one
            # transaction, so the proof check, the principal check and
            # the enroll observe one consistent snapshot and cannot be
            # interleaved with a concurrent delete or re-enroll.
            if not verify_enrollment_proof(
                agent_id=request.agent_id,
                user_id=request.user_id,
                public_key=raw_key,
                audience=audience,
                timestamp=stamp,
                proof=proof_bytes,
            ):
                raise _enrollment_failure()
            if not await oauth_backend.oauth.user_exists(tx, request.user_id):
                raise HTTPException(status_code=404, detail="principal not found")
            record = await identities.enroll(
                tx,
                agent_id=request.agent_id,
                user_id=request.user_id,
                public_key=raw_key,
                label=request.label,
                scopes=request.scopes,
                created_at=now_text,
                expires_at=request.expires_at,
                owner_id=request.user_id,
                enrolled_by=user.user_id,
                max_active=AGENT_MAX_ACTIVE,
                possession_proof=proof_bytes,
            )
    except HTTPException:
        raise
    except AgentIdentityDuplicate:
        raise HTTPException(status_code=409, detail="agent already enrolled") from None
    except AgentIdentityCapExceeded:
        raise HTTPException(status_code=422, detail="principal is at the agent cap") from None
    except AgentIdentityInvalid:
        raise _enrollment_failure() from None
    except (AgentIdentityError, AgentIdentityConflict, AgentIdentityRevoked, AgentIdentityExpired) as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    logger.info("[ADMIN] Enrolled agent id=%s for principal", record.agent_id)
    return _to_response(record)


@router.get("", response_model=AgentIdentityListResponse)
async def list_agents(
    user_id: str = Query(..., min_length=1, max_length=_BODY_FIELD_MAX_BYTES),
    after: Optional[str] = Query(default=None, max_length=_BODY_FIELD_MAX_BYTES),
    limit: int = Query(default=100, ge=0, le=AGENT_IDENTITY_LIST_MAX_LIMIT),
    _: UserContext = Depends(require_root_without_agent),
):
    """List one principal's identities, keyset-paged and bounded."""
    backend = backend_or_503()
    try:
        identities = require_agent_identities(backend)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    cursor: tuple[str, str] | None = None
    if after is not None:
        parts = after.split("|", 1)
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise HTTPException(status_code=400, detail="agent listing failed")
        cursor = (parts[0], parts[1])
    try:
        async with backend.transactional() as tx:
            oauth_backend = require_oauth_backend()
            if not await oauth_backend.oauth.user_exists(tx, user_id):
                raise HTTPException(status_code=404, detail="principal not found")
            records = await identities.list_agent_identities(tx, user_id, after=cursor, limit=limit)
    except HTTPException:
        raise
    except AgentIdentityInvalid:
        raise HTTPException(status_code=400, detail="agent listing failed") from None
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    items = [_to_response(record) for record in records]
    next_after = None
    if records and len(records) == limit and limit > 0:
        last = records[-1]
        next_after = f"{last.created_at}|{last.agent_id}"
    return AgentIdentityListResponse(items=items, next_after=next_after)


@router.delete("/{agent_id}", status_code=204)
async def revoke_agent(
    agent_id: str,
    _: UserContext = Depends(require_root_without_agent),
):
    """Revoke one agent identity (root only).

    Unknown ids and already-revoked ids answer identically.
    """
    require_write_allowed()
    backend = backend_or_503()
    try:
        identities = require_agent_identities(backend)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    if len(agent_id) > AGENT_IDENTITY_AGENT_ID_MAX_BYTES:
        raise HTTPException(status_code=404, detail="agent not found")
    now_text = _utc_now_text()
    try:
        async with backend.transactional() as tx:
            changed = await identities.revoke(tx, agent_id, revoked_at=now_text)
    except AgentIdentityInvalid:
        raise HTTPException(status_code=404, detail="agent not found") from None
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    if not changed:
        raise HTTPException(status_code=404, detail="agent not found")
    logger.info("[ADMIN] Revoked agent id=%s", agent_id)
    return None


@router.put("/{agent_id}", response_model=AgentIdentityResponse)
async def rotate_agent(
    agent_id: str,
    request: AgentRotateRequest,
    user: UserContext = Depends(require_root_without_agent),
):
    """Rotate one agent identity onto a replacement key (root only)."""
    require_write_allowed()
    backend = backend_or_503()
    try:
        identities = require_agent_identities(backend)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    if len(agent_id) > AGENT_IDENTITY_AGENT_ID_MAX_BYTES:
        raise _rotation_failure()
    try:
        stamp = canonical_timestamp(request.timestamp)
    except AgentIdentityCryptoError:
        raise _rotation_failure() from None
    # Check the skew window on the SAME normalized instant the proof is
    # verified against (see the enrollment route).
    if not _proof_window_ok(int(stamp)):
        raise _rotation_failure()
    try:
        raw_key = decode_public_key(request.public_key)
    except AgentIdentityCryptoError:
        raise _rotation_failure() from None
    proof_bytes = _decode_proof_text(request.proof)
    audience = _audience()
    now_text = _utc_now_text()
    try:
        async with backend.transactional() as tx:
            # The proof check and the rotate share one transaction so the
            # fenced version the proof was bound to is the version the
            # rotate observes — no concurrent re-key can slip between.
            if not verify_rotation_proof(
                agent_id=agent_id,
                public_key=raw_key,
                audience=audience,
                timestamp=stamp,
                proof=proof_bytes,
                expected_key_version=request.expected_key_version,
            ):
                raise _rotation_failure()
            record = await identities.rotate(
                tx,
                agent_id=agent_id,
                public_key=raw_key,
                rotated_at=now_text,
                rotated_by=user.user_id,
                possession_proof=proof_bytes,
                expected_key_version=request.expected_key_version,
                expires_at=request.expires_at,
                scopes=request.scopes,
                label=request.label,
            )
    except HTTPException:
        raise
    except AgentIdentityNotFound:
        raise HTTPException(status_code=404, detail="agent not found") from None
    except AgentIdentityConflict:
        raise HTTPException(status_code=409, detail="agent rotation conflicts") from None
    except (AgentIdentityRevoked, AgentIdentityExpired):
        raise HTTPException(status_code=404, detail="agent not found") from None
    except AgentIdentityInvalid:
        raise _rotation_failure() from None
    except Exception as exc:
        raise HTTPException(status_code=503, detail="agent identity store unavailable") from exc
    logger.info("[ADMIN] Rotated agent id=%s", record.agent_id)
    return _to_response(record)


__all__ = [
    "AGENT_MAX_ACTIVE",
    "AgentEnrollRequest",
    "AgentIdentityListResponse",
    "AgentIdentityResponse",
    "AgentRotateRequest",
    "enroll_agent",
    "list_agents",
    "revoke_agent",
    "rotate_agent",
    "router",
]
