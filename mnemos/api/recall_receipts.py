"""Route-side support for signed recall receipts (V8-O03).

The receipt format and its verifier live in ``mnemos.audit.receipts``;
this module only resolves the key a route signs or verifies with, and
maps "cannot sign" to a 503 the same way the audit endpoints do.
"""

from __future__ import annotations

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi import HTTPException

from mnemos.audit import load_root_keypair
from mnemos.core.config import audit_chain_enabled_flag


def _root_keypair_or_503() -> tuple[Ed25519PrivateKey, bytes]:
    if not audit_chain_enabled_flag():
        raise HTTPException(
            status_code=503,
            detail="recall receipts need the audit chain (MNEMOS_AUDIT_CHAIN is off)",
        )
    try:
        return load_root_keypair()
    except ValueError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"recall receipts unavailable: audit root key not loaded: {exc}",
        ) from exc


def recall_receipt_signing_key() -> Ed25519PrivateKey:
    """The audit root key a receipt is signed with, or 503."""
    return _root_keypair_or_503()[0]


def recall_receipt_public_key() -> bytes:
    """The audit root public key a receipt is verified against, or 503."""
    return _root_keypair_or_503()[1]
