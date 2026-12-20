"""Cryptographic primitives for the v6.2 audit chain.

This module is pure: no DB access, no logging side effects. It defines
the canonical-bytes representation, key derivation, signing, and the
Merkle leaf-hash + tree-root used by the sealer.

Design reference: docs/v6.2-nexus-pattern-adoption.md § 1.

JCS-lite canonicalization
-------------------------
RFC 8785 requires UTF-16 code-unit key sorting. We approximate with
``json.dumps(..., sort_keys=True, separators=(',', ':'),
ensure_ascii=False)``. For ASCII-only object keys (our case for
memory rows: id, content, category, subcategory, metadata, embedding_hash)
the two are bytewise identical. Non-ASCII key surrogate-pair edge
cases are out of scope for v6.2 ship; we'll swap in a real RFC-8785
implementation (e.g. ``rfc8785`` PyPI) if any non-ASCII key ever
enters the canonical set. nexus PR #9 (UTF-16 fix) noted in the
design doc.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Iterable, Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from mnemos.core.config import runtime_env_value_stripped


# ---------- JCS-lite ----------


def _jcs(payload: Mapping[str, object]) -> bytes:
    """Sorted-keys compact JSON; ASCII-key-safe approximation of RFC 8785."""
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


# ---------- Payload versions ----------

#: Version 1 (the original shape): the payload hash covers id, content,
#: category, subcategory, metadata and the embedding hash. Entries signed
#: before payload versions existed are version 1 and keep verifying
#: unchanged: a version 1 entry's canonical bytes carry no version key.
PAYLOAD_VERSION_CONTENT = 1

#: Version 2: version 1 plus the access fields of the memory row (owner,
#: namespace and permission mode). The version number is part of both the
#: payload hash and the signed entry bytes, so a version 2 entry can never
#: be replayed as a version 1 entry or the other way round.
PAYLOAD_VERSION_ACCESS = 2

#: Version 3: version 2 plus the acting agent id (``actor``) of the request
#: that caused the mutation. ``actor`` is the empty string when no signed
#: agent acted (API key, OAuth, daemon or federation path); the version 3
#: canonical payload always carries the key so a version 2 entry can never
#: be replayed as a version 3 entry.
PAYLOAD_VERSION_ACTOR = 3

#: The newest payload version this build writes.
CURRENT_PAYLOAD_VERSION = PAYLOAD_VERSION_ACTOR

#: Every payload version this build can verify, newest first. A verifier
#: that reads an entry without knowing its version tries these in order
#: (see ``mnemos.audit.route_helper.verified_audit_entry_from_row``).
SUPPORTED_PAYLOAD_VERSIONS: tuple[int, ...] = (
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_ACCESS,
    PAYLOAD_VERSION_CONTENT,
)

#: Upper bound on the actor value carried in a version 3 payload, in
#: characters. Bounds the work a verifier does on a stored value.
ACTOR_MAX_LENGTH = 128


def _check_actor(actor: object | None) -> str:
    """The actor value as a plain ``str`` for the signed payload.

    ``None`` means no signed agent acted and signs as the empty string.
    A non-string, over-long, or non-UTF-8-encodable value is refused.
    """
    if actor is None:
        return ""
    if not isinstance(actor, str):
        raise ValueError("actor must be a string or None")
    try:
        actor.encode("utf-8")
    except (UnicodeEncodeError, ValueError) as exc:
        raise ValueError("actor is not encodable") from exc
    if len(actor) > ACTOR_MAX_LENGTH:
        raise ValueError(f"actor exceeds {ACTOR_MAX_LENGTH} characters")
    return actor


def _check_payload_version(payload_version: object) -> int:
    # ``bool`` is an ``int`` subclass; refuse it so ``True`` is never read as 1.
    if type(payload_version) is not int or payload_version not in SUPPORTED_PAYLOAD_VERSIONS:
        raise ValueError(
            f"unsupported audit payload version {payload_version!r}; supported: {sorted(SUPPORTED_PAYLOAD_VERSIONS)}"
        )
    return payload_version


def normalize_permission_mode(value: object) -> int | None:
    """The permission mode as a plain ``int`` (or ``None``) for signing.

    Drivers hand the column back as ``int``, ``Decimal`` or an integral
    ``float``; the signed payload always carries a plain integer so the
    same row hashes identically on every engine. A value that is not a
    whole number is refused rather than rounded.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("permission_mode must be an integer, not a boolean")
    if isinstance(value, int):
        return int(value)
    try:
        as_int = int(value)  # Decimal, float, numeric text
    except (TypeError, ValueError) as exc:
        raise ValueError(f"permission_mode is not an integer: {value!r}") from exc
    if as_int != value and str(as_int) != str(value).strip():
        raise ValueError(f"permission_mode is not a whole number: {value!r}")
    return as_int


# ---------- Payload hash (used in payload_hash column) ----------


def canonical_payload_hash(
    *,
    memory_id: str,
    content: str,
    category: str,
    subcategory: str | None,
    metadata: Mapping[str, object] | None,
    embedding: bytes | None,
    payload_version: int = PAYLOAD_VERSION_CONTENT,
    owner_id: str | None = None,
    namespace: str | None = None,
    permission_mode: object = None,
    actor: str | None = None,
) -> bytes:
    """SHA-256 over the canonical payload of one memory. Returns 32 bytes.

    Version 1 hashes JCS({id, content, category, subcategory, metadata,
    embedding_hash}) and is byte-for-byte what every entry signed before
    payload versions existed carries.

    Version 2 adds ``payload_version``, ``owner_id``, ``namespace`` and
    ``permission_mode``, so the signature also attests who owned the
    memory, which namespace it lived in and its permission mode at the
    time of the mutation.

    Version 3 adds ``actor``: the acting agent id, or the empty string
    when no signed agent acted. The actor is part of the signed bytes so
    a stored row cannot be relabeled after the fact.

    Embedding goes in as SHA-256 of its raw float32 bytes (not the
    bytes themselves) so reshipping the same memory under copy_embeddings
    doesn't perturb the audit hash if the model is unchanged.
    """
    payload_version = _check_payload_version(payload_version)
    embedding_hash = hashlib.sha256(embedding).hexdigest() if embedding else ""
    payload: dict[str, object] = {
        "id": memory_id,
        "content": content,
        "category": category,
        "subcategory": subcategory or "",
        "metadata": dict(metadata or {}),
        "embedding_hash": embedding_hash,
    }
    if payload_version == PAYLOAD_VERSION_CONTENT:
        if owner_id is not None or namespace is not None or permission_mode is not None or actor is not None:
            raise ValueError("payload version 1 does not cover owner, namespace, permission mode or actor")
    elif payload_version == PAYLOAD_VERSION_ACCESS:
        if actor is not None:
            raise ValueError("payload version 2 does not cover actor")
        payload["payload_version"] = payload_version
        payload["owner_id"] = "" if owner_id is None else str(owner_id)
        payload["namespace"] = "" if namespace is None else str(namespace)
        payload["permission_mode"] = normalize_permission_mode(permission_mode)
    else:
        payload["payload_version"] = payload_version
        payload["owner_id"] = "" if owner_id is None else str(owner_id)
        payload["namespace"] = "" if namespace is None else str(namespace)
        payload["permission_mode"] = normalize_permission_mode(permission_mode)
        payload["actor"] = _check_actor(actor)
    return hashlib.sha256(_jcs(payload)).digest()


# ---------- Entry canonical bytes (used in signature) ----------


@dataclass(frozen=True)
class AuditEntry:
    """One row of memory_audit_chain pre-signature."""

    entry_id: bytes  # 16 bytes (UUIDv7 bytes)
    memory_id: bytes  # 16 bytes
    prev_entry_id: bytes | None  # 16 bytes or None
    prev_entry_hash: bytes | None  # 32 bytes or None
    op: str
    payload_hash: bytes  # 32 bytes
    writer_id: str
    writer_pubkey: bytes  # 32 bytes
    signed_at: str  # ISO 8601 UTC; included in signed payload
    #: Which canonical payload ``payload_hash`` was computed over. Version 1
    #: entries (everything signed before payload versions existed) carry no
    #: version key in their signed bytes, so they verify unchanged.
    payload_version: int = PAYLOAD_VERSION_CONTENT
    #: The acting agent id, signed as part of the payload from version 3.
    #: The empty string means no signed agent acted. Never part of the
    #: signed bytes for older versions.
    actor: str = ""

    def __post_init__(self) -> None:
        _check_payload_version(self.payload_version)
        if not isinstance(self.actor, str):
            raise ValueError("actor must be a string")
        if self.payload_version != PAYLOAD_VERSION_ACTOR and self.actor != "":
            raise ValueError("actor is only carried by payload version 3")
        _check_actor(self.actor)

    def _signing_payload(self) -> Mapping[str, object]:
        """Columns that are part of the signed bytes — every column
        except ``signature``, ``global_root``, ``global_seq`` — plus the
        payload version for every version after the first, plus the actor
        from version 3."""
        payload = self._signing_columns()
        if self.payload_version != PAYLOAD_VERSION_CONTENT:
            payload["payload_version"] = self.payload_version
        if self.payload_version == PAYLOAD_VERSION_ACTOR:
            payload["actor"] = self.actor
        return payload

    def _signing_columns(self) -> dict[str, object]:
        return {
            "entry_id": self.entry_id.hex(),
            "memory_id": self.memory_id.hex(),
            "prev_entry_id": (self.prev_entry_id.hex() if self.prev_entry_id else ""),
            "prev_entry_hash": (self.prev_entry_hash.hex() if self.prev_entry_hash else ""),
            "op": self.op,
            "payload_hash": self.payload_hash.hex(),
            "writer_id": self.writer_id,
            "writer_pubkey": self.writer_pubkey.hex(),
            "signed_at": self.signed_at,
        }


def canonical_entry_bytes(entry: AuditEntry) -> bytes:
    """Canonical bytes signed by the writer key."""
    return _jcs(entry._signing_payload())


def entry_hash(entry: AuditEntry, signature: bytes) -> bytes:
    """SHA-256 over canonical bytes || signature.

    This is what next entry's ``prev_entry_hash`` column stores —
    chains the linked list cryptographically. Returns 32 bytes.
    """
    h = hashlib.sha256()
    h.update(canonical_entry_bytes(entry))
    h.update(signature)
    return h.digest()


# ---------- Key derivation ----------

_HKDF_INFO_PREFIX = b"mnemos.audit.writer.v1:"


def derive_writer_keypair(
    session_secret: bytes,
    writer_id: str,
) -> tuple[Ed25519PrivateKey, bytes]:
    """HKDF-SHA256 derive a writer's Ed25519 private key.

    ``session_secret`` is normally ``settings.server.session_secret``
    bytes. ``writer_id`` is the caller user_id (or e.g. ``"fed:the production host"``
    for federation replicates). Returns (private_key, public_key_bytes_raw).

    Same writer_id under the same session secret derives the same key.
    Rotating the session secret rotates all writer keys.
    """
    if not session_secret:
        raise ValueError("session_secret is empty; cannot derive writer key")
    if not writer_id:
        raise ValueError("writer_id is empty; cannot derive writer key")
    hkdf = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=b"mnemos.audit.writer.v1",
        info=_HKDF_INFO_PREFIX + writer_id.encode("utf-8"),
    )
    seed = hkdf.derive(session_secret)
    private = Ed25519PrivateKey.from_private_bytes(seed)
    public_bytes = private.public_key().public_bytes_raw()
    return private, public_bytes


# ---------- Root key (per-instance) ----------


def load_root_keypair(
    env_var: str = "MNEMOS_AUDIT_ROOT_PRIVKEY",
) -> tuple[Ed25519PrivateKey, bytes]:
    """Load Ed25519 root key from env (base64-encoded 32-byte seed).

    Returns (private_key, public_key_bytes_raw).
    Raises ``ValueError`` when ``MNEMOS_AUDIT_CHAIN=on`` (default in
    v6.2) but the env var is unset or malformed — same fail-loud
    pattern as session-secret hardening (v6.1 P3 #38).
    """
    raw = runtime_env_value_stripped(env_var)
    if not raw:
        raise ValueError(
            f"{env_var} is unset; required when MNEMOS_AUDIT_CHAIN is on. "
            'Generate with: python -c "import os, base64; '
            'print(base64.b64encode(os.urandom(32)).decode())"'
        )
    try:
        seed = base64.b64decode(raw)
    except Exception as exc:
        raise ValueError(f"{env_var} is not valid base64: {exc}") from exc
    if len(seed) != 32:
        raise ValueError(f"{env_var} must decode to exactly 32 bytes (got {len(seed)})")
    private = Ed25519PrivateKey.from_private_bytes(seed)
    return private, private.public_key().public_bytes_raw()


# ---------- Signing / verifying ----------


def sign_entry(entry: AuditEntry, private_key: Ed25519PrivateKey) -> bytes:
    """Sign canonical entry bytes. Returns 64-byte Ed25519 signature."""
    return private_key.sign(canonical_entry_bytes(entry))


def verify_entry(
    entry: AuditEntry,
    signature: bytes,
    writer_pubkey: bytes | None = None,
) -> bool:
    """Verify Ed25519 signature against canonical entry bytes.

    Defaults to using ``entry.writer_pubkey``; override for testing
    e.g. that a fabricated entry with mismatched pubkey rejects.
    Returns ``True`` iff valid (constant time via ``cryptography``).
    """
    pk = writer_pubkey if writer_pubkey is not None else entry.writer_pubkey
    if len(pk) != 32:
        return False
    if len(signature) != 64:
        return False
    try:
        Ed25519PublicKey.from_public_bytes(pk).verify(signature, canonical_entry_bytes(entry))
        return True
    except InvalidSignature:
        return False


# ---------- Merkle helpers ----------


def merkle_leaf(entry_id: bytes, signature: bytes) -> bytes:
    """Leaf hash = SHA-256(entry_id || signature). 32 bytes."""
    h = hashlib.sha256()
    h.update(entry_id)
    h.update(signature)
    return h.digest()


def merkle_proof(leaves: list[bytes], target_index: int) -> list[tuple[bytes, str]]:
    """Compute the Merkle inclusion proof path for ``leaves[target_index]``.

    Returns a list of ``(sibling_hash, position)`` tuples from leaf up
    to the root, where ``position`` is ``"L"`` if the sibling sits on
    the *left* of the running hash at that level, ``"R"`` otherwise.

    Pads to power of two with zero leaves -- same shape as
    ``merkle_root``. Empty / single-leaf inputs return ``[]`` since
    there are no siblings to hash with.
    """
    if not leaves:
        return []
    if not (0 <= target_index < len(leaves)):
        raise IndexError(f"target_index {target_index} out of range for {len(leaves)} leaves")
    level = [bytes(leaf) for leaf in leaves]
    n = 1
    while n < len(level):
        n <<= 1
    if len(level) < n:
        zero = b"\x00" * 32
        level.extend([zero] * (n - len(level)))
    proof: list[tuple[bytes, str]] = []
    idx = target_index
    while len(level) > 1:
        sibling_idx = idx ^ 1  # XOR 1 flips the last bit -> left<->right partner
        sibling = level[sibling_idx]
        position = "L" if sibling_idx < idx else "R"
        proof.append((sibling, position))
        # Compute next level
        next_level = []
        for i in range(0, len(level), 2):
            h = hashlib.sha256()
            h.update(level[i])
            h.update(level[i + 1])
            next_level.append(h.digest())
        level = next_level
        idx >>= 1
    return proof


def verify_inclusion(
    leaf: bytes,
    proof: list[tuple[bytes, str]],
    expected_root: bytes,
) -> bool:
    """Verify a Merkle inclusion proof.

    Walks ``leaf`` up through the ``proof`` siblings; returns
    ``True`` iff the computed root matches ``expected_root``.
    """
    current = bytes(leaf)
    for sibling, position in proof:
        h = hashlib.sha256()
        if position == "L":
            h.update(sibling)
            h.update(current)
        elif position == "R":
            h.update(current)
            h.update(sibling)
        else:
            return False
        current = h.digest()
    return constant_time_eq(current, expected_root)


def merkle_root(leaves: Iterable[bytes]) -> bytes:
    """SHA-256 Merkle tree root with zero-padding to power-of-two width.

    Returns 32 zero bytes for an empty leaves iterable (sentinel for
    "sealed window with no entries"; sealer skips empty windows).
    """
    level = [bytes(leaf) for leaf in leaves]
    if not level:
        return b"\x00" * 32
    # Pad to next power of two with the zero leaf.
    n = 1
    while n < len(level):
        n <<= 1
    if len(level) < n:
        zero = b"\x00" * 32
        level.extend([zero] * (n - len(level)))
    while len(level) > 1:
        next_level = []
        for i in range(0, len(level), 2):
            h = hashlib.sha256()
            h.update(level[i])
            h.update(level[i + 1])
            next_level.append(h.digest())
        level = next_level
    return level[0]


# ---------- Convenience: constant-time bytes-equal for tests ----------


def constant_time_eq(a: bytes, b: bytes) -> bool:
    """Wrapper around ``hmac.compare_digest`` — useful in callers
    that want to compare hashes / signatures without leaking timing.
    """
    return hmac.compare_digest(a, b)
