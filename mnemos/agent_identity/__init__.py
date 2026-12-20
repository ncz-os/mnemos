"""Optional signed agent identity (V8-O08) — crypto core.

Public surface of job J1 (docs/design/AGENT_IDENTITY.md § 7):

    from mnemos.agent_identity import (
        SignedRequest,
        build_signed_request,
        canonical_signed_bytes,
        sign_request,
        verify_request,
        new_nonce,
    )

This slice is the crypto core only: canonical request bytes, the
version marker, and the sign/verify helpers. It has no persistence, no
routes, no schema, and is not wired into authentication. The repository
ABC, migrations, and the auth branch are later jobs (J2–J6).

Nothing in this package imports the API or persistence layers, so it is
importable and testable on its own.
"""

from __future__ import annotations

from .crypto import (
    NONCE_BYTES,
    PUBLIC_KEY_BYTES,
    SIGNATURE_BYTES,
    SIGNING_VERSION,
    AgentIdentityCryptoError,
    SignedRequest,
    build_enrollment_proof,
    build_rotation_proof,
    build_signed_request,
    canonical_query,
    canonical_signed_bytes,
    canonical_timestamp,
    compute_body_hash,
    constant_time_eq,
    decode_proof_signature,
    decode_public_key,
    load_public_key,
    new_nonce,
    public_key_bytes,
    sign_request,
    validate_agent_id,
    validate_audience,
    validate_body_hash,
    validate_nonce,
    verify_enrollment_proof,
    verify_request,
    verify_rotation_proof,
)

from .keyfile import (
    AGENT_ID_ENV_VAR,
    KEY_FILE_ENV_VAR,
    AgentKeyFileError,
    enrollment_public_key_text,
    generate_private_key,
    key_file_path,
    load_private_key,
    save_private_key,
    signed_headers,
    signing_context,
)

__all__ = [
    "AGENT_ID_ENV_VAR",
    "KEY_FILE_ENV_VAR",
    "AgentKeyFileError",
    "SIGNATURE_BYTES",
    "SIGNING_VERSION",
    "AgentIdentityCryptoError",
    "SignedRequest",
    "build_enrollment_proof",
    "build_rotation_proof",
    "build_signed_request",
    "canonical_query",
    "canonical_signed_bytes",
    "canonical_timestamp",
    "compute_body_hash",
    "constant_time_eq",
    "decode_proof_signature",
    "decode_public_key",
    "load_public_key",
    "NONCE_BYTES",
    "PUBLIC_KEY_BYTES",
    "new_nonce",
    "public_key_bytes",
    "enrollment_public_key_text",
    "generate_private_key",
    "key_file_path",
    "load_private_key",
    "save_private_key",
    "sign_request",
    "signed_headers",
    "signing_context",
    "validate_agent_id",
    "validate_audience",
    "validate_body_hash",
    "validate_nonce",
    "verify_enrollment_proof",
    "verify_request",
    "verify_rotation_proof",
]
