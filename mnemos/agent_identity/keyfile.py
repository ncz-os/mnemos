"""Agent-side private key file for optional signed agent identity (V8-O08 J8).

The bridge (MCP stdio transport) signs each outbound REST call with the
agent's Ed25519 private key instead of presenting a bearer token. The key
file path comes from the ``MNEMOS_AGENT_KEY_FILE`` environment variable; the
server never sees this material — it holds only the enrolled public key
(design section 3.1).

Key material handling rules, enforced by every function here:

* the private key is read from a file path named by the environment, never
  from an environment value itself, so it never appears in process listings;
* loading and saving never log the material, and every error names the path
  or the failure, never the bytes;
* a written key file is created ``0600`` (owner read/write only) through an
  exclusive create of a sibling file that then replaces the target, a
  symlink at the target is refused, and a file that is readable by anyone
  else, or owned by another user, is refused at load. The load checks run on
  the opened descriptor, so the file that is checked is the file that is read.

Wire helpers in this module build the ``Authorization: Agent ...`` headers
for one outbound request from the stored key; they never send it.
"""

from __future__ import annotations

import base64
import os
import secrets
import stat
import time
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.core.config import agent_identity_env

from mnemos.agent_identity.crypto import (
    SignedRequest,
    build_signed_request,
    new_nonce,
    public_key_bytes,
    sign_request,
)

#: The environment variable naming the agent's private key file.
KEY_FILE_ENV_VAR = "MNEMOS_AGENT_KEY_FILE"

#: The environment variable naming the enrolled agent id that signs.
AGENT_ID_ENV_VAR = "MNEMOS_AGENT_ID"

#: A stored key file holds exactly 32 raw private-key bytes.
_PRIVATE_KEY_BYTES = 32

#: Upper bound on a key file, in bytes, before it is refused as malformed.
#: A raw 32-byte seed is tiny; anything larger is not a key file.
_MAX_KEY_FILE_BYTES = 4096

#: Upper bound on one signed header value, in characters.
_MAX_HEADER_CHARS = 4096


class AgentKeyFileError(ValueError):
    """The key file is missing, unreadable, or malformed.

    The message names the path or the failure class, never the material.
    """


def key_file_path(env_var: str = KEY_FILE_ENV_VAR) -> Path:
    """The configured key file path, or raise when it is not configured.

    The variable names a FILE; an empty or unset variable is a configuration
    failure, not a default. The returned path is absolute and expanded so
    callers compare one canonical form.
    """
    raw = agent_identity_env(env_var).strip()
    if not raw:
        raise AgentKeyFileError(f"{env_var} is not set; it must name the agent key file")
    try:
        named = Path(raw).expanduser()
        # Resolve the directory only: a symlink as the final component stays
        # visible so ``save_private_key`` can refuse it.
        path = named.parent.resolve() / named.name
    except (OSError, RuntimeError, ValueError) as exc:
        raise AgentKeyFileError(f"{env_var} does not name a readable file path") from exc
    return path


def _check_key_file_descriptor(fd: int, path: Path) -> None:
    """Refuse an opened key file that is not a private regular file of this user.

    Runs on the descriptor that is then read, so there is no gap between the
    check and the use in which the path could be swapped.
    """
    try:
        info = os.fstat(fd)
    except OSError as exc:
        raise AgentKeyFileError(f"the agent key file cannot be read: {path}") from exc
    if not stat.S_ISREG(info.st_mode):
        raise AgentKeyFileError(f"the agent key file is not a regular file: {path}")
    if info.st_mode & (stat.S_IRGRP | stat.S_IWGRP | stat.S_IROTH | stat.S_IWOTH):
        raise AgentKeyFileError(f"the agent key file is readable beyond its owner: {path}")
    geteuid = getattr(os, "geteuid", None)
    if geteuid is not None and info.st_uid != geteuid():
        raise AgentKeyFileError(f"the agent key file is not owned by the running user: {path}")


def load_private_key(path: str | Path | None = None) -> Ed25519PrivateKey:
    """Load the agent's Ed25519 private key from its file.

    When ``path`` is ``None`` the path comes from ``MNEMOS_AGENT_KEY_FILE``.
    The file must hold exactly 32 raw bytes, be a regular file owned by the
    running user, and not be readable beyond its owner. A symlink to such a
    file is followed (secret mounts use them); the checks apply to the file
    it leads to. Every failure raises :class:`AgentKeyFileError` with a
    message that names the path, never the material.
    """
    resolved = Path(path) if path is not None else key_file_path()
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOCTTY", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(resolved, flags)
    except OSError as exc:
        raise AgentKeyFileError(f"the agent key file cannot be read: {resolved}") from exc
    try:
        _check_key_file_descriptor(fd, resolved)
        try:
            raw = os.read(fd, _MAX_KEY_FILE_BYTES + 1)
        except OSError as exc:
            raise AgentKeyFileError(f"the agent key file cannot be read: {resolved}") from exc
    finally:
        os.close(fd)
    if len(raw) != _PRIVATE_KEY_BYTES:
        raise AgentKeyFileError(f"the agent key file must hold exactly {_PRIVATE_KEY_BYTES} bytes")
    try:
        return Ed25519PrivateKey.from_private_bytes(bytes(raw))
    except Exception as exc:
        raise AgentKeyFileError("the agent key file is not a usable Ed25519 key") from exc


def save_private_key(
    private_key: Ed25519PrivateKey,
    path: str | Path | None = None,
) -> Path:
    """Write a private key to its file with owner-only permissions.

    When ``path`` is ``None`` the path comes from ``MNEMOS_AGENT_KEY_FILE``.
    The bytes are written to a new sibling file created exclusively with mode
    ``0600`` (never following a link), flushed, then moved over the target,
    so the key is never readable beyond its owner at any point and an
    existing file is replaced as a whole. A symlink at the target is
    refused. The parent directory is created when missing. Returns the
    resolved path. The key bytes are never logged.
    """
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentKeyFileError("a private key object is required to save")
    resolved = Path(path) if path is not None else key_file_path()
    resolved = resolved.parent.resolve() / resolved.name
    raw = bytes(private_key.private_bytes_raw())
    staging = resolved.parent / f".{resolved.name}.{secrets.token_hex(8)}.tmp"
    created = False
    try:
        resolved.parent.mkdir(parents=True, exist_ok=True)
        if resolved.is_symlink():
            raise AgentKeyFileError(f"the agent key file path is a symlink: {resolved}")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(staging, flags, 0o600)
        created = True
        try:
            if hasattr(os, "fchmod"):
                os.fchmod(fd, 0o600)
            view = memoryview(raw)
            while view:
                view = view[os.write(fd, view) :]
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(staging, resolved)
        created = False
    except OSError as exc:
        raise AgentKeyFileError(f"the agent key file cannot be written: {resolved}") from exc
    finally:
        if created:
            try:
                os.unlink(staging)
            except OSError:
                pass
    return resolved


def generate_private_key(path: str | Path | None = None) -> Ed25519PrivateKey:
    """Generate a fresh Ed25519 key pair and store the private half.

    The private key is written with :func:`save_private_key` (``0600``) and
    returned; the caller submits the public half (see
    :func:`public_key_bytes` and :func:`enrollment_public_key_text`) to the
    enrollment route. The key bytes are never logged.
    """
    private_key = Ed25519PrivateKey.generate()
    save_private_key(private_key, path)
    return private_key


def enrollment_public_key_text(private_key: Ed25519PrivateKey) -> str:
    """The enrollment payload text for a private key's public half.

    This is the canonical wire form the enrollment route accepts
    (``mnemos.agent_identity.crypto.decode_public_key``): standard base64 of
    the 32 raw public-key bytes.
    """
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentKeyFileError("a private key object is required to read its public half")
    return base64.b64encode(public_key_bytes(private_key)).decode("ascii")


def _bounded_text(value: str, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise AgentKeyFileError(f"{field} must be a non-empty string")
    if len(value) > _MAX_HEADER_CHARS:
        raise AgentKeyFileError(f"{field} is too long")
    return value


def signed_headers(
    *,
    private_key: Ed25519PrivateKey,
    agent_id: str,
    audience: str,
    method: str,
    path: str,
    body: bytes | bytearray | memoryview | None = None,
    query: str | None = None,
    timestamp: int | None = None,
    nonce: str | None = None,
    body_hash: str | None = None,
) -> dict[str, str]:
    """Build the signed headers for one outbound REST request.

    Returns the ``Authorization`` / timestamp / nonce headers that carry an
    ``Agent``-scheme credential for ``(method, path, query, body)``. The
    caller sends them alongside the exact ``body`` bytes hashed here; the
    server hashes what it receives, so identical bytes verify. A fresh nonce
    is minted per call unless one is supplied (tests pin it for replay).

    Every refusal raises :class:`AgentKeyFileError` or
    :class:`AgentIdentityCryptoError`; neither names any key material.
    """
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentKeyFileError("a private key object is required to sign")
    _bounded_text(agent_id, "agent id")
    _bounded_text(audience, "audience")
    _bounded_text(method, "method")
    _bounded_text(path, "path")
    if query is not None and len(query) > _MAX_HEADER_CHARS:
        raise AgentKeyFileError("query is too long")

    signed = build_signed_request(
        agent_id=agent_id,
        audience=audience,
        method=method,
        path=path,
        body=body,
        query=query,
        timestamp=timestamp if timestamp is not None else int(time.time()),
        nonce=nonce or new_nonce(),
        body_hash=body_hash,
    )
    signature = sign_request(signed, private_key)
    encoded = base64.urlsafe_b64encode(bytes(signature)).decode("ascii").rstrip("=")
    return _signed_headers_for(signed, encoded)


def _signed_headers_for(signed: SignedRequest, encoded_signature: str) -> dict[str, str]:
    """Render the header mapping for an already-encoded signature."""
    _bounded_text(encoded_signature, "signature")
    _bounded_text(signed.timestamp, "timestamp")
    _bounded_text(signed.nonce, "nonce")
    return {
        "Authorization": f"Agent {signed.agent_id}:{encoded_signature}",
        "X-MNEMOS-Timestamp": signed.timestamp,
        "X-MNEMOS-Nonce": signed.nonce,
    }


def signing_context(settings: Any = None) -> tuple[str, str] | None:
    """The ``(agent_id, audience)`` to sign with, or ``None`` when unset.

    Reads ``MNEMOS_AGENT_ID`` for the enrolled id and the configured
    deployment audience. ``None`` means the bridge keeps its bearer-token
    behavior; a configured id with no key file is a startup failure raised
    at first use by :func:`load_private_key`, not here.
    """
    agent_id = agent_identity_env(AGENT_ID_ENV_VAR).strip()
    if not agent_id:
        return None
    if settings is None:
        from mnemos.core.config import get_settings

        settings = get_settings()
    auth = getattr(settings, "auth", settings)
    audience = str(getattr(auth, "agent_audience", "mnemos") or "mnemos")
    return (_bounded_text(agent_id, "agent id"), _bounded_text(audience, "audience"))


__all__ = [
    "AGENT_ID_ENV_VAR",
    "KEY_FILE_ENV_VAR",
    "AgentKeyFileError",
    "enrollment_public_key_text",
    "generate_private_key",
    "key_file_path",
    "load_private_key",
    "save_private_key",
    "signed_headers",
    "signing_context",
]
