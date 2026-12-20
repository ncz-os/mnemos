"""v6.2 M-2.2.1 audit chain primitives.

Public surface:

    from mnemos.audit import (
        canonical_payload_hash,
        canonical_entry_bytes,
        derive_writer_keypair,
        load_root_keypair,
        sign_entry,
        verify_entry,
        merkle_root,
    )

Schemas shipped in db/migrations*/0029-0030 (commit 932b127).
Sealer worker + route wiring follow in later commits.
"""

from __future__ import annotations

from .crypto import (
    CURRENT_PAYLOAD_VERSION,
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    SUPPORTED_PAYLOAD_VERSIONS,
    AuditEntry,
    canonical_entry_bytes,
    canonical_payload_hash,
    derive_writer_keypair,
    entry_hash,
    load_root_keypair,
    merkle_leaf,
    merkle_root,
    sign_entry,
    verify_entry,
)
from .route_helper import (
    AuditChainContinuityError,
    memory_id_to_audit_bytes,
    verified_audit_entry_from_row,
    write_audit_entry,
)
from .writer import build_entry, latest_hash
from .intake import INTAKE_AUDIT_OPS

__all__ = [
    "AuditChainContinuityError",
    "AuditEntry",
    "INTAKE_AUDIT_OPS",
    "CURRENT_PAYLOAD_VERSION",
    "PAYLOAD_VERSION_ACCESS",
    "PAYLOAD_VERSION_ACTOR",
    "PAYLOAD_VERSION_CONTENT",
    "SUPPORTED_PAYLOAD_VERSIONS",
    "build_entry",
    "canonical_entry_bytes",
    "canonical_payload_hash",
    "derive_writer_keypair",
    "entry_hash",
    "latest_hash",
    "load_root_keypair",
    "memory_id_to_audit_bytes",
    "merkle_leaf",
    "merkle_root",
    "sign_entry",
    "verified_audit_entry_from_row",
    "verify_entry",
    "write_audit_entry",
]
