"""v6.2 M-2.2.1 audit-chain HTTP endpoints.

Public surface:

* ``GET /v1/audit/pubkey`` -> per-instance root Ed25519 public key
  (base64), plus optional ``writer_id`` lookup for a per-writer key.
* ``GET /v1/audit/proof?memory_id_str=...`` -> chain head for one
  memory (latest entry_id + global_root + global_seq if sealed).
  Full Merkle-inclusion-proof is a follow-up; this endpoint returns
  enough metadata for replicas to verify chain head + look up the
  containing window.

Both endpoints require authentication via the standard bearer-token
dependency. The pubkey endpoint exposes only public-key material —
no signing key leakage.

The audit chain is keyed by memory id, not by tenant, so every endpoint
that takes one has to apply the memories read predicate itself:
``/proof`` resolves the memory under ``VisibilityFilter.for_read`` before
touching the chain and 404s a memory the caller cannot see. Without that
check the endpoint is a cross-tenant existence oracle (CF-22).
"""

from __future__ import annotations

import base64
import logging
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from mnemos.api.audit_lineage import (
    audit_chain_repo_or_503,
    checked_audit_backend,
    read_audit_lineage,
)
from mnemos.api.dependencies import UserContext, get_current_user
from mnemos.api.persistence_helpers import (
    backend_or_503 as _backend_or_503,
    maybe_set_pg_rls,
)
from mnemos.audit import derive_writer_keypair, load_root_keypair
from mnemos.audit.crypto import merkle_leaf, merkle_proof, merkle_root
from mnemos.audit.route_helper import memory_id_to_audit_bytes, verified_audit_entry_from_row
from mnemos.core.security import is_root
from mnemos.persistence.visibility import VisibilityFilter
from mnemos.workers.audit_sealer import audit_chain_enabled

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/audit", tags=["audit"])


def _require_audit_backend():
    return checked_audit_backend(_backend_or_503())


@router.get("/pubkey")
async def audit_pubkey(
    writer_id: Optional[str] = Query(
        None,
        description=(
            "When set, returns the per-writer Ed25519 public key derived "
            "from session_secret + writer_id (HKDF-SHA256). Use this to "
            "verify a specific user's audit signatures."
        ),
    ),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Return audit pubkey material (root + optionally per-writer)."""
    if not audit_chain_enabled():
        raise HTTPException(
            status_code=503,
            detail="audit chain disabled (MNEMOS_AUDIT_CHAIN not 'on')",
        )
    try:
        _, root_pub = load_root_keypair()
    except ValueError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"audit root key not loaded: {exc}",
        )

    payload: dict = {
        "root_pubkey": base64.b64encode(root_pub).decode("ascii"),
        "algorithm": "Ed25519",
    }

    if writer_id:
        from mnemos.core.config import get_settings

        settings = get_settings()
        session_secret = (getattr(settings.server, "session_secret", "") or "").encode("utf-8")
        if not session_secret:
            raise HTTPException(
                status_code=503,
                detail="session_secret unavailable; cannot derive writer key",
            )
        try:
            _, writer_pub = derive_writer_keypair(session_secret, writer_id)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        payload["writer_id"] = writer_id
        payload["writer_pubkey"] = base64.b64encode(writer_pub).decode("ascii")

    return payload


@router.get("/proof")
async def audit_proof_head(
    memory_id_str: str = Query(
        ...,
        description="Memory ID (string form, e.g. 'mem_1779637500000_abc123')",
    ),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Return chain head + sealed-window metadata for one memory.

    Full Merkle inclusion proof over a sealed window's leaves is a
    follow-up; this endpoint returns the chain head sufficient for
    replicas to look up the containing root in ``memory_audit_roots``
    and re-derive the inclusion path from their own copy of the chain.

    CF-22 (2026-11-07 audit, F12): the chain head is only returned
    when the memory itself is VISIBLE to the caller. The audit chain
    is a forensic log of what exists, so answering it without the
    visibility predicate would let any authenticated caller confirm
    the existence (op, writer_id, signed_at, sealed state) of a
    memory that ``GET /v1/memories/{id}`` would 404 for them — a
    cross-tenant existence oracle, even after the memory row is
    deleted. The route now resolves the memory through the caller's
    read visibility first and answers 404 with the SAME body as a
    missing id, so "invisible to me" and "does not exist" are
    indistinguishable:

    * root bypasses the predicate (``namespace=None``,
      ``include_secrets=True`` — the same explicit-fetch contract as
      GET-by-id, so root can fetch the proof of a vault-namespace
      memory by exact id);
    * non-root is pinned to their namespace with the vault
      subtracted, so vault rows 404 for everyone but root;
    * ``include_archived=True`` mirrors GET-by-id: archiving is
      retention, not deletion, so an archived memory's proof stays
      readable by its readers;
    * a soft-deleted memory is invisible to EVERYONE (root included):
      the memories read predicate already excludes
      ``deleted_at IS NOT NULL`` rows, and making a dead row's
      forensic head readable again would re-open the oracle through
      the delete path. The proof of a deleted memory is an operator
      job (direct store access), not an API surface.
    """
    if not audit_chain_enabled():
        raise HTTPException(
            status_code=503,
            detail="audit chain disabled (MNEMOS_AUDIT_CHAIN not 'on')",
        )
    backend = _require_audit_backend()
    audit_chain_repo = audit_chain_repo_or_503(backend)

    try:
        memory_id_bytes = memory_id_to_audit_bytes(memory_id_str)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    # CF-22: resolve the memory with the caller's visibility BEFORE
    # touching the chain (see the contract in the docstring). The chain is
    # keyed by memory id, not by tenant, so without this probe the endpoint
    # is a cross-tenant existence oracle -- 200 + audit metadata for
    # somebody else's memory, 404 otherwise -- and the 404 body has to be
    # the one used for a missing id, not a distinct "not visible" body.
    # Archived rows are included: an archive writes an audit entry that its
    # owner must still be able to prove. Root keeps the GET-by-id
    # explicit-fetch contract (include_secrets), which is what lets root
    # prove a vault-namespace memory by exact id.
    visibility = VisibilityFilter.for_read(
        user,
        namespace=None if is_root(user) else user.namespace,
        include_secrets=is_root(user),
    )
    async with backend.transactional() as tx:
        # Postgres RLS GUCs before the first repository read, exactly as
        # every other read endpoint that opens a transaction does.
        await maybe_set_pg_rls(tx, user)
        memory_row = await backend.memories.get_memory(
            tx,
            memory_id_str,
            visibility=visibility,
            include_archived=True,
        )
        if memory_row is None:
            raise HTTPException(
                status_code=404,
                detail=f"no audit entries for memory_id={memory_id_str}",
            )
        row = await audit_chain_repo.get_latest_audit_entry(tx, memory_id_bytes)

    if row is None:
        # Memory row is visible but has no chain entry (audit chain
        # was off when it was written). Same body as above: this
        # endpoint's only job is the chain head, and its absence must
        # not leak anything the row-visibility check already gated.
        raise HTTPException(
            status_code=404,
            detail=f"no audit entries for memory_id={memory_id_str}",
        )

    out: dict = {
        "memory_id": memory_id_str,
        "memory_id_audit_key": memory_id_bytes.hex(),
        "entry_id": row["entry_id"].hex(),
        "op": row["op"],
        "writer_id": row["writer_id"],
        "writer_pubkey": base64.b64encode(row["writer_pubkey"]).decode("ascii"),
        "payload_hash": row["payload_hash"].hex(),
        "signature": base64.b64encode(row["signature"]).decode("ascii"),
        "signed_at": _to_iso(row["signed_at"]),
        "sealed": row.get("global_root") is not None,
    }
    # Which canonical payload the head entry was signed over: 1 covers the
    # content fields, 2 also covers owner, namespace and permission mode.
    # ``None`` means the stored signature verifies under no known version.
    verified = verified_audit_entry_from_row(row)
    out["payload_version"] = verified.payload_version if verified is not None else None
    if row.get("global_root") is not None:
        out["global_root"] = row["global_root"].hex()
        out["global_seq"] = row.get("global_seq")
    if row.get("prev_entry_id") is not None:
        out["prev_entry_id"] = row["prev_entry_id"].hex()
    if row.get("prev_entry_hash") is not None:
        out["prev_entry_hash"] = row["prev_entry_hash"].hex()
    return out


@router.get("/inclusion_proof")
async def audit_inclusion_proof(
    entry_id: str = Query(
        ...,
        description="Hex-encoded entry_id whose inclusion proof to return",
    ),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Return Merkle inclusion proof for one audit entry.

    Caller passes ``entry_id`` (hex, 32 chars = 16 bytes). Endpoint:
    1. Looks up the entry in ``memory_audit_chain``.
    2. Errors 422 if entry is not yet sealed (global_root IS NULL).
    3. Fetches ALL entries in the same sealed window
       (WHERE global_root = X, ORDER BY signed_at, entry_id) -- the
       SAME order the sealer used to build the leaves.
    4. Computes the sibling-hash path from leaf to root via
       `mnemos.audit.crypto.merkle_proof`.

    Verifier uses `mnemos.audit.crypto.verify_inclusion(leaf, proof, root)`
    -- walks the sibling list pairwise SHA-256-hashing, returns True
    iff the reconstructed root matches the published ``global_root``.
    """
    if not audit_chain_enabled():
        raise HTTPException(
            status_code=503,
            detail="audit chain disabled (MNEMOS_AUDIT_CHAIN not 'on')",
        )
    backend = _require_audit_backend()
    audit_chain_repo = audit_chain_repo_or_503(backend)

    try:
        entry_id_bytes = bytes.fromhex(entry_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"entry_id must be hex: {exc}",
        )
    if len(entry_id_bytes) != 16:
        raise HTTPException(
            status_code=400,
            detail=f"entry_id must be 32 hex chars (got {len(entry_id_bytes)} bytes)",
        )

    async with backend.transactional() as tx:
        await maybe_set_pg_rls(tx, user)
        target_row = await audit_chain_repo.get_audit_entry_by_id(tx, entry_id_bytes)
        visibility = VisibilityFilter.for_read(
            user,
            namespace=None if is_root(user) else user.namespace,
            include_secrets=is_root(user),
        )
        memory_row = None
        if target_row is not None:
            memory_row = await backend.memories.get_memory_by_audit_key(
                tx,
                target_row["memory_id"],
                visibility=visibility,
                include_archived=True,
            )
        if memory_row is None:
            raise HTTPException(
                status_code=404,
                detail=f"audit entry {entry_id} not found",
            )
        if target_row.get("global_root") is None:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"audit entry {entry_id} is not yet sealed "
                    "(sealer hasn't claimed its window). Retry after "
                    "the next seal cadence."
                ),
            )

        global_root_bytes = target_row["global_root"]
        window_rows = await audit_chain_repo.list_window_entries(tx, global_root_bytes)

    if not window_rows:
        # Should never happen — target said it was sealed under this
        # root, but the window is empty. Defensive guard for caller
        # debugging.
        raise HTTPException(
            status_code=500,
            detail="audit window is empty despite sealed target; chain inconsistency",
        )

    # Build leaves in the same order the sealer used.
    leaves = [merkle_leaf(r["entry_id"], r["signature"]) for r in window_rows]
    target_idx: int | None = None
    for i, r in enumerate(window_rows):
        if r["entry_id"] == entry_id_bytes:
            target_idx = i
            break
    if target_idx is None:
        raise HTTPException(
            status_code=500,
            detail=("target entry not found in its own window; chain " "inconsistency between get + list"),
        )

    proof = merkle_proof(leaves, target_idx)

    # Self-check: reconstructed root must match the published one.
    # Fail loud if not — server-side bug, not a client error.
    computed = merkle_root(leaves)
    if computed != global_root_bytes:
        raise HTTPException(
            status_code=500,
            detail=("computed Merkle root does not match stored global_root; " "sealer/proof routine drift"),
        )

    return {
        "entry_id": entry_id,
        "leaf_hash": leaves[target_idx].hex(),
        "leaf_index": target_idx,
        "window_size": len(window_rows),
        "global_root": global_root_bytes.hex(),
        "global_seq": target_row.get("global_seq"),
        "proof": [{"sibling": sib.hex(), "position": pos} for sib, pos in proof],
    }


@router.get("/lineage")
async def audit_lineage(
    memory_id_str: str = Query(
        ...,
        description="Memory ID (string form, e.g. 'mem_1779637500000_abc123')",
    ),
    entries: bool = Query(True, description="Include the per-entry chain listing"),
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Verify the lineage of one memory end to end. Read-only.

    Returns a structured report with five sections: the
    per-memory audit chain (every signature, every link back to the first
    entry, every writer key compared against the deployment's session
    secret), Merkle inclusion of every sealed entry in its sealed window
    (root recomputed, inclusion proof, root signature against the current
    root key), the signed origin
    (an ``origin`` block is covered by the head entry's signature over
    the row as stored now), version contiguity on the main branch, and
    the trust comparison behind the verdict.
    ``verified`` is true when no check failed; ``failures`` and
    ``warnings`` carry stable codes. A broken lineage is a 200 with
    ``verified: false``, never an error status.

    Visibility is the same as ``GET /v1/audit/proof``: the memory must be
    readable by the caller, and "not visible" answers with the same 404
    as "does not exist". The report describes the memory's own entries
    only; other entries of a shared sealed window are counted, not listed.
    """
    return await read_audit_lineage(memory_id_str, entries, user)


class ReceiptVerifyRequest(BaseModel):
    """A recall receipt to check, optionally with the result set it came with."""

    #: The ``receipt`` object of a search response.
    receipt: Dict[str, Any]
    #: Optional: the ``memories`` list of the same response (each item needs
    #: ``id`` and ``content``, or ``id`` and ``content_sha256``). When given,
    #: the receipt must name exactly these results in this order.
    results: Optional[List[Dict[str, Any]]] = Field(None, max_length=1000)
    #: Optional: the search request the receipt answers. A mapping with any
    #: of ``namespace``, ``category``, ``tags``, ``limit``, ``mode``; extra
    #: keys are ignored and missing keys take the receipt defaults
    #: (``mode`` defaults to ``"lexical"``). Malformed values (non-list
    #: tags, non-integer limit) fail the check with ``request_malformed``.
    #: Bounded to 20 keys and short scalar values so a stateless check
    #: cannot be used as a CPU probe.
    request: Optional[Dict[str, Any]] = Field(None, max_length=20)


@router.post("/receipt/verify")
async def audit_verify_receipt(
    body: ReceiptVerifyRequest,
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Check a signed recall receipt against this instance's audit root key.

    Stateless and read-only: nothing about the receipt is stored or looked
    up. ``valid`` is true when the signature verifies under the root key
    (the one ``GET /v1/audit/pubkey`` returns), when a supplied ``results``
    names exactly the receipt's result set, and when a supplied ``request``
    hashes to the receipt's request hash. A receipt proves
    what this server returned for one search; it does not prove the
    content is true or still current. A verifier that does not want to
    trust this endpoint can run the same check offline with
    ``mnemos.audit.receipts.verify_recall_receipt`` and the public key.

    503 when the audit chain is off or the root key is not loaded.
    """
    from mnemos.api.recall_receipts import recall_receipt_public_key
    from mnemos.audit.receipts import verify_recall_receipt

    public_key = recall_receipt_public_key()
    return verify_recall_receipt(
        body.receipt, public_key=public_key, results=body.results, request=body.request
    ).as_dict()


@router.get("/health")
async def audit_health(
    user: UserContext = Depends(get_current_user),
) -> dict:
    """Per-backend audit-chain health snapshot.

    Returns:
    * `chain_configured`: ``MNEMOS_AUDIT_CHAIN`` flag state.
    * `chain_enabled`: true only when the flag is on and both writer and
      root signing keys are usable.
    * `chain_error`: configuration error when the flag is on but signing is
      not operational, otherwise null.
    * `backend_has_audit_chain`: backend.audit_chain attribute non-None.
    * `total_entries`, `unsealed_count`, `oldest_unsealed_signed_at`,
      `sealed_root_count`, `last_sealed_at`: live counts from the
      chain tables. Useful for operator dashboards + alerts on
      unsealed-growth ("sealer is wedged").

    Returns 503 if backend has no audit_chain repo. Returns the
    snapshot with `chain_enabled=False` if env is off or signing is not
    operational, but tables
    still exist (lets operators inspect a disabled chain without
    re-enabling).
    """
    backend = _require_audit_backend()
    audit_chain_repo = audit_chain_repo_or_503(backend)
    chain_configured = audit_chain_enabled()
    chain_errors: list[str] = []
    if chain_configured:
        try:
            load_root_keypair()
        except (TypeError, ValueError) as exc:
            chain_errors.append(f"audit root key is unusable: {exc}")
        from mnemos.core.config import get_settings

        session_secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
        try:
            derive_writer_keypair(session_secret, "health-check")
        except (TypeError, ValueError) as exc:
            chain_errors.append(f"audit writer signing key is unusable: {exc}")
    chain_error = "; ".join(chain_errors) or None
    out: dict = {
        "chain_configured": chain_configured,
        "chain_enabled": chain_configured and chain_error is None,
        "chain_error": chain_error,
        "backend_has_audit_chain": True,
    }
    try:
        async with backend.transactional() as tx:
            stats = await audit_chain_repo.get_chain_stats(tx)
        out.update(stats)
    except Exception as exc:
        logger.exception("[audit/health] get_chain_stats failed")
        raise HTTPException(
            status_code=503,
            detail=f"audit_chain stats fetch failed: {exc}",
        )

    # Lag computation: time since oldest_unsealed_signed_at.
    # Useful for alerting "sealer stuck for >5 min".
    oldest = out.get("oldest_unsealed_signed_at")
    if oldest:
        try:
            from datetime import datetime, timezone

            o = datetime.fromisoformat(str(oldest).replace("Z", "+00:00"))
            if o.tzinfo is None:
                o = o.replace(tzinfo=timezone.utc)
            now = datetime.now(tz=timezone.utc)
            out["oldest_unsealed_age_seconds"] = max(0.0, (now - o).total_seconds())
        except Exception:
            out["oldest_unsealed_age_seconds"] = None
    else:
        out["oldest_unsealed_age_seconds"] = None
    return out


def _to_iso(value) -> str:
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)
