"""Cryptographic primitives for optional signed agent identity (V8-O08).

This module is the crypto core of job J1: canonical request bytes, the
version marker, and the sign/verify helpers an enrolled agent uses to
sign each request. It is pure — no DB access, no HTTP, no logging side
effects, no persistence, no routes.

Design reference: docs/design/AGENT_IDENTITY.md § 3.2, § 3.6 and § 7
job J1.

What is signed
--------------
The signed payload is the JCS-lite canonical bytes of the request tuple
(method, path, query, body hash, timestamp, nonce, agent_id, audience)
under a version marker, serialized with the same canonicalization the
audit chain already uses (``mnemos.audit.crypto._jcs``):

    signed_bytes = JCS({
      "v": 1,
      "agent_id": agent_id,
      "audience": audience,
      "method": method.upper(),
      "path": path,
      "query": canonical_query,
      "body_hash": sha256(request_body).hexdigest(),
      "timestamp": timestamp,
      "nonce": nonce,
    })

Design decisions carried over from the spec:

- **Path AND query are signed.** Many routes take security-relevant
  parameters in the query string. The query is canonicalized —
  parameters sorted by name then value, percent-decoded once, ``""``
  when absent — so a proxy that reorders parameters cannot change what
  a valid signature authorizes. Each parameter is recorded per
  occurrence as a ``(name, has_value, value)`` triple and the canonical
  output is sorted by that triple, so the bare form of a name (``?x``)
  and its explicit form (``?x=``) are distinct signed parameters and
  the canonical form never depends on the wire order.
- **Audience is signed.** A signature made for one MNEMOS deployment
  never verifies on another that happens to hold the same public key.
- **Body hash, not body.** The signature binds the SHA-256 of the body,
  so streaming bodies work and the verifier never needs the body in
  canonical form. A bodyless request signs the hash of the empty
  string.
- **Timestamp is unix seconds as a string**, integer, no fractional
  part, so every engine's clock comparison is exact.
- **Nonce is 128 random bits**, base64url, per request.

Versioning
----------
The payload carries ``"v": 1``. A future format change bumps the marker
and gets its own builder/verifier; a v1 verifier never accepts a v2
payload (§ 3.6).

Errors
------
:func:`sign_request` and :func:`verify_request` fail closed. Every
malformed input — bad key length, non-integer or negative timestamp,
empty agent id, wrong audience type, oversized or non-base64url nonce,
body hash that is not a lowercase hex SHA-256 — raises
:class:`AgentIdentityCryptoError`. Verification never raises: it
returns ``False`` for every input that cannot be verified, malformed or
forged alike, including a first argument that is not a
:class:`SignedRequest` and untrusted signature or key material whose
conversion hooks raise. Callers must map every failure to the same
generic 401 (§ 3.10); this module deliberately does not name which
check failed in any message that could reach a client.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import re
import secrets
import string
import unicodedata
from dataclasses import dataclass
from typing import Mapping
from urllib.parse import quote

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from mnemos.audit.crypto import _jcs

# ---------- Wire-format constants (frozen by § 3.2 / § 3.6) ----------

#: The only canonical-bytes version this module builds or verifies.
SIGNING_VERSION = 1

#: Length of an Ed25519 raw public key, in bytes.
PUBLIC_KEY_BYTES = 32

#: Length of an Ed25519 signature, in bytes.
SIGNATURE_BYTES = 64

#: Length of a nonce in bytes: 128 random bits (§ 3.2).
NONCE_BYTES = 16

#: Length of a SHA-256 hex digest.
_BODY_HASH_HEX_LEN = 64

#: ``agent_id`` shape, per § 3.1. No ``:`` and no whitespace so the
#: ``Authorization: Agent <agent_id>:<signature>`` header parses
#: unambiguously. Matched with ``fullmatch`` so a trailing newline —
#: which ``$`` would happily allow — cannot slip through.
AGENT_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]{2,63}")

#: Exactly ASCII decimal digits: the timestamp wire format. ``str.isdecimal``
#: is not used because it also accepts Unicode decimal digits (for example
#: Arabic-Indic), which would be signed under a different representation
#: than the one sent.
_TIMESTAMP_RE = re.compile(r"[0-9]+")

#: Exactly ASCII lowercase hex: the body-hash wire format. ``int(value, 16)``
#: is not used on its own because Python's integer parser accepts Unicode
#: decimal digits, which would put a non-ASCII value in the canonical bytes.
_HEX_DIGEST_RE = re.compile(r"[0-9a-f]{64}")

#: The set of ASCII hex digits, for strict percent-escape validation.
#: Python's ``int(text, 16)`` accepts ``+``, whitespace, and non-ASCII
#: digits; this frozenset ensures only ``[0-9A-Fa-f]`` are accepted.
_ASCII_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")

#: A raw query string is ASCII-only printable per RFC 3986: the
#: characters ``0x21``-``0x7E``. Raw control characters, raw whitespace
#: (``0x20``), DEL (``0x7F``), and any non-ASCII character are refused
#: with the package error type, so a raw character can never be treated
#: as equal to its percent-encoded form. ``+`` keeps its documented
#: meaning as space; the percent-encoded forms are the way to carry the
#: characters a raw query may not.
_RAW_QUERY_CHAR_RE = re.compile(r"[^\x21-\x7e]")

#: Query canonical form is percent-decoded once then re-encoded with
#: this safe set. The separators ``=`` and ``&`` are deliberately NOT in
#: the set, so a decoded ``=`` or ``&`` inside a name or value is always
#: re-emitted percent-encoded and can never become a separator on
#: re-parse. Every other reserved character (``+``, ``,``/``, ``;``,
#: ``?``, ``:``, ``@`` and the rest) is also encoded, so the canonical
#: string is reversible: decoding it once recovers the exact decoded
#: (name, value) pairs.
_QUERY_SAFE = ""

#: Upper bound on the canonical query string, in characters. Bounds the
#: work the verifier does re-canonicalizing a hand-built query.
MAX_QUERY_LENGTH = 4096

#: Upper bound on the number of parameters in a query string.
MAX_QUERY_PARAMS = 128

#: Upper bound on the request path, in characters.
MAX_PATH_LENGTH = 2048

#: Upper bound on the audience string, in characters.
MAX_AUDIENCE_LENGTH = 256

#: Upper bound on the principal (``user_id``) string, in characters.
#: Separate from :data:`MAX_AUDIENCE_LENGTH` so the two bounds move
#: independently; the enrollment proof binds the principal by name and
#: must cap it on its own terms.
MAX_USER_ID_LENGTH = 256

_EMPTY_BODY_HASH = hashlib.sha256(b"").hexdigest()


class AgentIdentityCryptoError(ValueError):
    """Raised when a request tuple cannot be signed or verified at all.

    Fail-closed: callers treat this like every other failure and return
    the generic agent-auth 401 (§ 3.10). The message is for operator
    diagnosis only and never names a key, a principal, or which of the
    client's inputs was wrong beyond the field name.
    """


# ---------- Field normalization ----------


def canonical_query(query: str | None) -> str:
    """Canonical form of a request query string (§ 3.2).

    Parses the raw query string, percent-decodes each name and value
    once, sorts the parameters, and re-encodes with a fixed safe set.
    Reordering in the wire form therefore produces byte-identical
    canonical output, which is what makes a proxy that shuffles
    parameters harmless.

    The re-encode uses an empty safe set, so the separators ``=`` and
    ``&`` — and every other reserved character — can only ever be the
    ones this function writes. A name or value carrying an encoded
    ``=`` or ``&`` is re-emitted percent-encoded, never raw, so two
    different requests can never share one canonical string.

    Decoding is strict: a percent-escape that is not valid UTF-8 is a
    malformed query and is rejected, not replaced with U+FFFD, so
    ``a=%FF`` and ``a=%FE`` do not collapse onto one canonical string.

    The raw query string is ASCII-only printable (RFC 3986): every
    character must be in ``0x21``-``0x7E``. Raw control characters, raw
    whitespace, and raw non-ASCII characters are refused with the
    package error type, so a raw character is never treated as equal to
    its percent-encoded form (a raw ``\n`` is a rejection, never ``%0A``).
    ``+`` keeps its documented meaning as space.

    Canonical form
    --------------
    Each raw segment (a ``&``-separated part of the query, empty segments
    dropped) becomes one parameter, recorded as a triple
    ``(name, has_value, value)`` where ``name`` and ``value`` are the
    decoded components:

    - a segment **without** ``=`` is *bare*: ``has_value`` is ``False``,
      there is no value, and the parameter is re-emitted as just its
      encoded name (``?x`` canonicalizes to ``x``);
    - a segment **with** ``=`` is *explicit*, even when its value is
      empty: ``has_value`` is ``True`` and the parameter is re-emitted
      as ``name=value`` (``?x=`` canonicalizes to ``x=``, ``?x=&y`` keeps
      both forms distinct).

    The bare-versus-explicit decision is made per occurrence from the raw
    segment, never by counting occurrences of a decoded name: a
    non-empty occurrence of a name can never turn a later bare occurrence
    of the same name into an empty-valued one. So ``?a=1&a`` (explicit
    ``a=1``, then bare ``a``) and ``?a=1&a=`` (explicit ``a=1``, then
    explicit empty ``a=``) are different parameter multisets and never
    share one canonical string. The decision is on the raw segment, so
    ``?%78`` (bare ``x``) and ``?%78=`` (empty-valued ``x``) stay
    distinct as well.

    The output is the parameters sorted by ``(name, has_value, value)``
    and joined with ``&``. The sort key includes the bare flag, so the
    canonical output is a pure function of the multiset of
    ``(name, has_value, value)`` triples and never of the wire order:
    the canonical form is injective over distinct multisets, equal
    multisets always produce one canonical string, and canonicalizing a
    canonical string is idempotent (it decodes to the same multiset).

    The sort is a plain ascending comparison of that triple, so within one
    name the bare form (``has_value`` ``False``) always precedes the
    explicit form (``has_value`` ``True``): ``?x&x=`` canonicalizes to
    ``x&x=`` and ``?x=&x`` is the same request reordered. The explicit
    forms then order among themselves by value.

    For a repeated parameter this means the signature binds the multiset
    of ``(name, has_value, value)`` triples, not their wire order; a
    route that needs order-sensitive repeats must not rely on query
    order alone.

    ``None`` and ``""`` both canonicalize to ``""`` — a bodyless request
    signs an empty query.

    Raises:
        AgentIdentityCryptoError: when ``query`` is not a ``str``, is
            longer than :data:`MAX_QUERY_LENGTH`, carries more than
            :data:`MAX_QUERY_PARAMS` parameters, contains a character
            outside printable ASCII (``0x21``-``0x7E``), or carries a
            percent-escape that is not valid UTF-8.
    """
    if query is None:
        return ""
    if not isinstance(query, str):
        raise AgentIdentityCryptoError("query must be a string or None")
    # Fail closed on the raw character set before any parsing: a raw
    # query string is ASCII-only printable (RFC 3986), so a raw control
    # character, raw whitespace, or raw non-ASCII character is a
    # malformed query, never data equal to its percent-encoded form.
    if _RAW_QUERY_CHAR_RE.search(query):
        raise AgentIdentityCryptoError("query must contain only printable ASCII characters")
    if len(query) > MAX_QUERY_LENGTH:
        raise AgentIdentityCryptoError(f"query must not exceed {MAX_QUERY_LENGTH} characters")
    parameters = _parse_query_parameters(query)
    if len(parameters) > MAX_QUERY_PARAMS:
        raise AgentIdentityCryptoError(f"query must not carry more than {MAX_QUERY_PARAMS} parameters")
    # Sort by (name, has_value, value) so the output is a pure function
    # of the multiset of triples. The bare flag is part of the key, so
    # the bare form of a name always orders before its explicit form,
    # independent of the wire order.
    ordered = sorted(parameters, key=lambda item: (item[0], item[1], item[2]))
    canonical = "&".join(
        _quote_component(name) if not has_value else f"{_quote_component(name)}={_quote_component(value)}"
        for name, has_value, value in ordered
    )
    if len(canonical) > MAX_QUERY_LENGTH:
        raise AgentIdentityCryptoError(f"canonical query must not exceed {MAX_QUERY_LENGTH} characters")
    return canonical


def _quote_component(component: str) -> str:
    """Percent-encode one name or value with the canonical safe set.

    The safe set is empty, so ``=``, ``&``, ``+``, ``,``/``, ``;`` and
    every other reserved character are encoded. The result is reversible:
    decoding it once recovers the exact decoded component.
    """
    return quote(component, safe=_QUERY_SAFE)


def _parse_query_parameters(query: str) -> list[tuple[str, bool, str]]:
    """Split and decode a raw query into ``(name, has_value, value)`` triples.

    One triple per non-empty ``&``-separated segment. A segment with no
    ``=`` is bare (``has_value`` is ``False`` and there is no value); a
    segment with ``=`` is explicit, even when its value is empty
    (``has_value`` is ``True``). The bare-versus-explicit decision is
    therefore made per occurrence from the raw segment, never by
    counting occurrences of a decoded name.

    Both components are decoded strictly: ``+`` is space, percent-escapes
    must be valid ASCII-hex UTF-8, and anything else raises
    :class:`AgentIdentityCryptoError`. A raw ``?`` is never treated as a
    boundary — it is ordinary data inside a parameter name or value.
    """
    parameters: list[tuple[str, bool, str]] = []
    for segment in query.split("&"):
        if not segment:
            continue
        name, sep, value = segment.partition("=")
        decoded_name = _decode_qsl_component(name)
        if not sep:
            # Bare: no "=" in the raw segment, whatever follows.
            parameters.append((decoded_name, False, ""))
        else:
            parameters.append((decoded_name, True, _decode_qsl_component(value)))
    return parameters


def _decode_qsl_component(component: str) -> str:
    """Decode one query component: ``+`` as space, then strict UTF-8.

    Mirrors ``urllib.parse.unquote`` except that an invalid UTF-8
    sequence is rejected instead of replaced with U+FFFD.

    Percent-escape validation is strict: a ``%`` is followed by exactly
    two characters that must both be ASCII hex digits ``[0-9A-Fa-f]``.
    Any other character (including ``+``, whitespace, and non-ASCII
    digits that Python's ``int()`` would accept) causes the escape to be
    rejected with :class:`AgentIdentityCryptoError`. The design choice is
    to reject rather than treat ``%`` as a literal, consistent with the
    module's fail-closed philosophy: a malformed escape is a malformed
    query, not something to silently pass through.
    """
    if "%" not in component:
        return component.replace("+", " ")
    raw = bytearray()
    index = 0
    length = len(component)
    while index < length:
        char = component[index]
        if char == "+":
            raw.append(0x20)
            index += 1
        elif char == "%":
            if index + 2 >= length:
                raise AgentIdentityCryptoError("query contains a truncated percent-escape")
            hi = component[index + 1]
            lo = component[index + 2]
            if hi not in _ASCII_HEX_DIGITS or lo not in _ASCII_HEX_DIGITS:
                raise AgentIdentityCryptoError("query contains an invalid percent-escape")
            raw.append(int(hi + lo, 16))
            index += 3
        else:
            raw.extend(char.encode("utf-8"))
            index += 1
    try:
        return raw.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise AgentIdentityCryptoError("query contains an invalid UTF-8 escape") from exc


def _require_utf8_encodable(value: str, field: str) -> None:
    """Reject a string that does not encode to UTF-8.

    A lone surrogate (or any other non-UTF-8-encodable character) would
    surface as a bare ``UnicodeEncodeError`` from the JSON serializer
    instead of the package error type. Every text field validator calls
    this first, so the failure is always :class:`AgentIdentityCryptoError`.
    """
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise AgentIdentityCryptoError(f"{field} must be UTF-8 encodable") from exc


def compute_body_hash(body: bytes | bytearray | memoryview | None) -> str:
    """Lowercase hex SHA-256 of the request body (§ 3.2).

    ``None`` and empty bodies both produce the SHA-256 of the empty
    string, which is the documented bodyless case.

    Named ``compute_body_hash`` rather than ``body_hash`` because
    :class:`SignedRequest` carries a ``body_hash`` field; a bare
    ``body_hash`` name inside the module would resolve to that field and
    shadow the function.
    """
    if body is None:
        return _EMPTY_BODY_HASH
    if isinstance(body, str):
        raise AgentIdentityCryptoError("body must be bytes-like, not str")
    if not isinstance(body, (bytes, bytearray, memoryview)):
        raise AgentIdentityCryptoError("body must be bytes-like")
    return hashlib.sha256(bytes(body)).hexdigest()


#: Upper bound on timestamp digits. Python refuses ``int()`` on decimal
#: strings over 4300 digits, which would surface as a bare ``ValueError``
#: instead of the package error type; a unix-seconds value nowhere near
#: this length is a malformed field.
_MAX_TIMESTAMP_DIGITS = 20


def canonical_timestamp(timestamp: int | str) -> str:
    """Normalize a timestamp to unsigned unix seconds as a string.

    Accepts an ``int`` or a ``str`` of decimal digits with no surrounding
    whitespace. A negative value, a fractional value, or any leading
    ``+``/``-`` form is rejected: the wire format is exactly ``^[0-9]+$``
    so every engine's clock comparison is exact. Whitespace is not
    stripped — a padded timestamp is a malformed field, not a tolerant
    one. Leading zeroes are stripped, so ``"00123"`` and ``"123"`` are
    the same request. A string that does not encode to UTF-8 is rejected.
    """
    if isinstance(timestamp, bool) or not isinstance(timestamp, (int, str)):
        raise AgentIdentityCryptoError("timestamp must be an integer or a decimal string")
    if isinstance(timestamp, int):
        if timestamp < 0:
            raise AgentIdentityCryptoError("timestamp must not be negative")
        text = str(timestamp)
        if len(text) > _MAX_TIMESTAMP_DIGITS:
            raise AgentIdentityCryptoError("timestamp is too large to be a unix seconds value")
        return text
    _require_utf8_encodable(timestamp, "timestamp")
    if not _TIMESTAMP_RE.fullmatch(timestamp) or len(timestamp) > _MAX_TIMESTAMP_DIGITS:
        raise AgentIdentityCryptoError("timestamp must be a decimal integer string")
    return str(int(timestamp))


def validate_agent_id(agent_id: str) -> str:
    """Validate ``agent_id`` against the § 3.1 shape and return it.

    Raises:
        AgentIdentityCryptoError: when the id is empty, too long,
            contains ``:``, whitespace, or any character outside
            ``[a-z0-9._-]`` after a leading alphanumeric. A string that
            does not encode to UTF-8 is rejected too, so a lone surrogate
            never reaches the canonical bytes.
    """
    if not isinstance(agent_id, str):
        raise AgentIdentityCryptoError("agent_id must be a string")
    _require_utf8_encodable(agent_id, "agent_id")
    if not AGENT_ID_RE.fullmatch(agent_id):
        raise AgentIdentityCryptoError("agent_id is not a valid agent identifier")
    return agent_id


def validate_audience(audience: str) -> str:
    """Validate the deployment audience binding (§ 3.2).

    The audience is this server's configured id
    (``MNEMOS_AGENT_AUDIENCE``). It must be a non-empty string with no
    control characters — ASCII C0/C1 and the rest of the Unicode ``Cc``
    category — so a signed audience can never carry a newline or other
    separator into the canonical bytes. It must also encode to UTF-8 and
    stay within :data:`MAX_AUDIENCE_LENGTH`.
    """
    if not isinstance(audience, str):
        raise AgentIdentityCryptoError("audience must be a string")
    _require_utf8_encodable(audience, "audience")
    if not audience:
        raise AgentIdentityCryptoError("audience must not be empty")
    if len(audience) > MAX_AUDIENCE_LENGTH:
        raise AgentIdentityCryptoError(f"audience must not exceed {MAX_AUDIENCE_LENGTH} characters")
    if any(unicodedata.category(ch) == "Cc" for ch in audience):
        raise AgentIdentityCryptoError("audience must not contain control characters")
    return audience


def validate_nonce(nonce: str) -> str:
    """Validate a base64url nonce of exactly 128 bits (§ 3.2).

    Accepts exactly one wire form: unpadded url-safe base64 of 16 bytes,
    the canonical form :func:`new_nonce` produces. A padded form, the
    standard base64 alphabet, or any surrounding whitespace is rejected —
    there is one text form per nonce, so a signed and a verified nonce
    always agree byte-for-byte.

    Raises:
        AgentIdentityCryptoError: when the nonce is not the canonical
            url-safe form or does not decode to exactly 16 bytes.
    """
    if not isinstance(nonce, str):
        raise AgentIdentityCryptoError("nonce must be a string")
    _require_utf8_encodable(nonce, "nonce")
    if not nonce:
        raise AgentIdentityCryptoError("nonce must not be empty")
    # The canonical form is a fixed length, so the length is checked BEFORE
    # the per-character alphabet scan: a hostile multi-megabyte nonce is
    # refused in constant time here instead of walking every character in
    # the Python-level scan below.
    if len(nonce) != _NONCE_B64_LEN:
        raise AgentIdentityCryptoError(f"nonce must be {_NONCE_B64_LEN}-character unpadded base64url")
    if any(ch not in _URLSAFE_ALPHABET_NO_PADDING for ch in nonce):
        raise AgentIdentityCryptoError(f"nonce must be {_NONCE_B64_LEN}-character unpadded base64url")
    try:
        raw = base64.urlsafe_b64decode(nonce + "=" * (-len(nonce) % 4))
    except Exception as exc:  # binascii.Error, ValueError
        raise AgentIdentityCryptoError(f"nonce must decode to {NONCE_BYTES} base64url bytes") from exc
    if len(raw) != NONCE_BYTES:
        raise AgentIdentityCryptoError(f"nonce must decode to {NONCE_BYTES} base64url bytes")
    canonical = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    if canonical != nonce:
        raise AgentIdentityCryptoError("nonce must be the canonical unpadded base64url form")
    return canonical


#: Characters the url-safe base64 alphabet accepts, padding excluded: the
#: one canonical text form of a nonce.
_URLSAFE_ALPHABET_NO_PADDING = frozenset(string.ascii_letters + string.digits + "-_")

#: Length of the canonical unpadded url-safe base64 form of 16 bytes.
_NONCE_B64_LEN = 22


def validate_body_hash(digest: str) -> str:
    """Validate a body-hash field as a lowercase hex SHA-256 digest.

    Returns the digest unchanged. Uppercase hex and non-ASCII digits are
    rejected so the wire form has exactly one representation per body.
    A string that does not encode to UTF-8 is rejected too.
    """
    if not isinstance(digest, str):
        raise AgentIdentityCryptoError("body_hash must be a string")
    _require_utf8_encodable(digest, "body_hash")
    if not _HEX_DIGEST_RE.fullmatch(digest):
        raise AgentIdentityCryptoError("body_hash must be a 64-character lowercase hex digest")
    return digest


def new_nonce() -> str:
    """Fresh 128-bit nonce in canonical base64url, for agent-side use.

    Reads the OS CSPRNG. One nonce per request (§ 3.2); the server
    records it in the nonce store (§ 3.3).
    """
    return base64.urlsafe_b64encode(secrets.token_bytes(NONCE_BYTES)).decode("ascii").rstrip("=")


# ---------- Canonical signed bytes ----------


@dataclass(frozen=True)
class SignedRequest:
    """One canonical request tuple, ready to sign or verify.

    Every field is already normalized and validated: ``timestamp`` is an
    unsigned-seconds string, ``nonce`` is canonical base64url,
    ``body_hash`` is lowercase hex, ``query`` is in canonical form, and
    ``method`` is upper-case. Build it with :func:`build_signed_request`
    rather than by hand.
    """

    version: int
    agent_id: str
    audience: str
    method: str
    path: str
    query: str
    body_hash: str
    timestamp: str
    nonce: str

    def _payload(self) -> Mapping[str, object]:
        """JCS-serialized field set. ``v`` is always an int (§ 3.6)."""
        return {
            "v": self.version,
            "agent_id": self.agent_id,
            "audience": self.audience,
            "method": self.method,
            "path": self.path,
            "query": self.query,
            "body_hash": self.body_hash,
            "timestamp": self.timestamp,
            "nonce": self.nonce,
        }

    def canonical_bytes(self) -> bytes:
        """The exact bytes an agent signs and the server verifies."""
        return _jcs(self._payload())


def build_signed_request(
    *,
    agent_id: str,
    audience: str,
    method: str,
    path: str,
    body: bytes | bytearray | memoryview | None = None,
    timestamp: int | str,
    nonce: str,
    query: str | None = None,
    body_hash: str | None = None,
    version: int = SIGNING_VERSION,
) -> SignedRequest:
    """Normalize and validate a request tuple into :class:`SignedRequest`.

    ``body_hash`` is optional: when given it must be a lowercase hex
    SHA-256 and takes precedence over ``body`` (a streaming server can
    hash the body as it arrives); when omitted the hash is computed from
    ``body``. Supplying neither signs the empty-body hash.

    Raises:
        AgentIdentityCryptoError: when any field is malformed, or when
            ``version`` is not a supported signing version.
    """
    if isinstance(version, bool) or not isinstance(version, int) or version != SIGNING_VERSION:
        raise AgentIdentityCryptoError(
            "unsupported signing version; the marker must be the integer %d" % SIGNING_VERSION
        )
    normalized_method = _validate_method(method)

    if body_hash is not None:
        digest = validate_body_hash(body_hash)
    else:
        digest = compute_body_hash(body)

    return SignedRequest(
        version=version,
        agent_id=validate_agent_id(agent_id),
        audience=validate_audience(audience),
        method=normalized_method,
        path=_validate_path(path),
        query=canonical_query(query),
        body_hash=digest,
        timestamp=canonical_timestamp(timestamp),
        nonce=validate_nonce(nonce),
    )


def _validate_path(path: str) -> str:
    """Validate the request path and return it unchanged.

    The path must be a string that encodes to UTF-8, stay within
    :data:`MAX_PATH_LENGTH`, and must not carry NUL, newline, CR, DEL,
    or any other C0/C1 control character (Unicode category ``Cc``):
    those are control characters that would let a forged path carry a
    separator into the canonical bytes or the header form.
    """
    if not isinstance(path, str):
        raise AgentIdentityCryptoError("path must be a string")
    _require_utf8_encodable(path, "path")
    if "\x00" in path or "\n" in path or "\r" in path:
        raise AgentIdentityCryptoError("path must not contain NUL or newline")
    if len(path) > MAX_PATH_LENGTH:
        raise AgentIdentityCryptoError(f"path must not exceed {MAX_PATH_LENGTH} characters")
    if any(unicodedata.category(ch) == "Cc" for ch in path):
        raise AgentIdentityCryptoError("path must not contain control characters")
    return path


def _validate_method(method: str) -> str:
    """Validate the request method and return its upper-case form.

    The method must be a non-empty ASCII string that encodes to UTF-8,
    contain no whitespace, and carry no control characters (NUL, newline,
    CR, DEL, or any Unicode ``Cc`` character).  All security-critical
    checks (ASCII, whitespace, control characters) are performed on the
    *raw* input before any normalization, so a character that changes
    category under ``upper()`` cannot bypass a check.  The method is
    upper-cased only after passing every check.

    The verifier's non-raising counterpart is :func:`_field_ok_method`,
    which checks that a :class:`SignedRequest` field is already in this
    canonical (upper-case) form rather than normalizing it.
    """
    if not isinstance(method, str) or not method:
        raise AgentIdentityCryptoError("method must be a non-empty string")
    _require_utf8_encodable(method, "method")
    if not method.isascii():
        raise AgentIdentityCryptoError("method must be ASCII")
    # Check whitespace and control characters on the RAW input, before
    # upper() transforms it.  For ASCII this is equivalent (upper() does
    # not change whitespace or Cc categories), but checking first is the
    # safe pattern: it prevents a future code change from introducing a
    # bypass via normalization.
    if any(ch.isspace() for ch in method):
        raise AgentIdentityCryptoError("method must not contain whitespace")
    if any(unicodedata.category(ch) == "Cc" for ch in method):
        raise AgentIdentityCryptoError("method must not contain control characters")
    return method.upper()


def _field_ok_method(value: object) -> bool:
    """Non-raising check: does ``value`` satisfy the method field rules?

    Exact mirror of :func:`_validate_method` (which raises on failure)
    but returns ``False`` instead of raising.  The value must already be
    in canonical form — upper-case ASCII, no whitespace, no control
    characters — because it comes from a :class:`SignedRequest` produced
    by :func:`build_signed_request`.  Every check here corresponds to a
    check in :func:`_validate_method`, plus the canonical-form check
    (``value == value.upper()``) that the builder enforces by
    normalization.
    """
    if not isinstance(value, str) or not value:
        return False
    if not value.isascii():
        return False
    # The canonical form is upper-case; a mixed-case value is non-canonical.
    if value != value.upper():
        return False
    if any(ch.isspace() for ch in value):
        return False
    if any(unicodedata.category(ch) == "Cc" for ch in value):
        return False
    return True


def _field_ok_path(value: object) -> bool:
    """Non-raising check: does ``value`` satisfy the path field rules?

    Exact mirror of :func:`_validate_path` (which raises on failure)
    but returns ``False`` instead of raising.  Both check: type,
    length cap, explicit NUL/LF/CR, and the full Unicode ``Cc`` sweep.
    """
    if not isinstance(value, str):
        return False
    if len(value) > MAX_PATH_LENGTH:
        return False
    # Explicit checks for the most dangerous separators, then the full Cc sweep.
    # These match _validate_path's explicit checks exactly.
    if "\x00" in value or "\n" in value or "\r" in value:
        return False
    if any(unicodedata.category(ch) == "Cc" for ch in value):
        return False
    return True


def _field_ok_audience(value: object) -> bool:
    """Non-raising check: does ``value`` satisfy the audience field rules?

    Exact mirror of :func:`validate_audience` (which raises on failure)
    but returns ``False`` instead of raising.  Both check: type,
    non-empty, length cap, and the full Unicode ``Cc`` sweep.
    """
    if not isinstance(value, str) or not value:
        return False
    if len(value) > MAX_AUDIENCE_LENGTH:
        return False
    if any(unicodedata.category(ch) == "Cc" for ch in value):
        return False
    return True


def canonical_signed_bytes(
    *,
    agent_id: str,
    audience: str,
    method: str,
    path: str,
    body: bytes | bytearray | memoryview | None = None,
    timestamp: int | str,
    nonce: str,
    query: str | None = None,
    body_hash: str | None = None,
    version: int = SIGNING_VERSION,
) -> bytes:
    """Canonical bytes for a request tuple. See :func:`build_signed_request`."""
    return build_signed_request(
        agent_id=agent_id,
        audience=audience,
        method=method,
        path=path,
        body=body,
        timestamp=timestamp,
        nonce=nonce,
        query=query,
        body_hash=body_hash,
        version=version,
    ).canonical_bytes()


# ---------- Key helpers ----------


def load_public_key(public_key: bytes) -> Ed25519PublicKey:
    """Load a raw 32-byte Ed25519 public key.

    Raises:
        AgentIdentityCryptoError: when the key is not bytes-like, not
            exactly 32 bytes, not a valid curve point, or a small-order
            point. A small-order point (the identity point, or any point
            of small order) makes one fixed signature verify for every
            message, so it is refused at load rather than accepted and
            failed at verification time.
    """
    if not isinstance(public_key, (bytes, bytearray, memoryview)):
        raise AgentIdentityCryptoError("public_key must be bytes-like")
    raw = bytes(public_key)
    if len(raw) != PUBLIC_KEY_BYTES:
        raise AgentIdentityCryptoError(f"public_key must be {PUBLIC_KEY_BYTES} bytes")
    _reject_small_order_public_key(raw)
    try:
        return Ed25519PublicKey.from_public_bytes(raw)
    except Exception as exc:
        raise AgentIdentityCryptoError("public_key is not a valid Ed25519 public key") from exc


def decode_public_key(encoded: str) -> bytes:
    """Decode the canonical wire form of an enrolled public key.

    This is the wire form used by the enrollment payload (§ 3.1):
    ``base64(32-byte Ed25519 public key)``, standard alphabet, padded.
    Exactly one text form is accepted: the url-safe alphabet, stripped
    padding, surrounding whitespace, and a mixed alphabet are all
    rejected, and the decoded bytes must be a usable, non-small-order
    curve point.

    Raises:
        AgentIdentityCryptoError: when the input is not the canonical
            form, does not decode to 32 bytes, or decodes to a
            small-order or non-canonical public key.
    """
    if not isinstance(encoded, str):
        raise AgentIdentityCryptoError("encoded public key must be a string")
    _require_utf8_encodable(encoded, "encoded public key")
    if not encoded:
        raise AgentIdentityCryptoError("encoded public key must not be empty")
    if any(ch not in _STANDARD_B64_ALPHABET for ch in encoded):
        raise AgentIdentityCryptoError("encoded public key must be standard base64")
    try:
        raw = base64.b64decode(encoded, validate=True)
    except Exception as exc:
        raise AgentIdentityCryptoError(f"encoded public key must decode to {PUBLIC_KEY_BYTES} bytes") from exc
    if len(raw) != PUBLIC_KEY_BYTES:
        raise AgentIdentityCryptoError(f"encoded public key must decode to {PUBLIC_KEY_BYTES} bytes")
    # The canonical encoding of 32 bytes re-encodes to the input; a
    # mismatch means trailing bits were non-zero, which is a different
    # (non-canonical) text form of the same bytes.
    if base64.b64encode(raw).decode("ascii") != encoded:
        raise AgentIdentityCryptoError("encoded public key is not the canonical base64 form")
    _reject_small_order_public_key(raw)
    return raw


#: Characters the standard base64 alphabet accepts, padding included: the
#: one canonical text form of an enrolled public key.
_STANDARD_B64_ALPHABET = frozenset(string.ascii_letters + string.digits + "+/=")


def _reject_small_order_public_key(raw: bytes) -> None:
    """Reject a small-order or non-canonical Ed25519 public key.

    Ed25519 public keys are points on the curve. A point of small order —
    the identity point (order 1) above all — makes the verification
    equation collapse so that one fixed signature verifies for every
    message, which is exactly the forgery an enrollment must not allow.
    The check is exact: the bytes must decode to a curve point whose
    order does not divide the cofactor (8). A point in the kernel of
    multiplication by 8 is a torsion point and is refused.

    The check is pure Python (no extra dependency): it decodes the
    ``y`` coordinate from the encoding, recovers ``x`` from the curve
    equation with a Tonelli-Shanks square root, and multiplies by 8 with
    twisted-Edwards arithmetic. A key that is not a curve point, or whose
    ``y`` is not a field element, is refused too.
    """
    if _is_small_order_public_key(raw):
        raise AgentIdentityCryptoError("public_key is a small-order or invalid curve point and cannot be used")


# Ed25519 curve constants, for the small-order check only.
_ED25519_P = 2**255 - 19
_ED25519_D = 37095705934669439343138083508754565189542113879843219016388785533085940283555


def _mod_inv(value: int) -> int:
    return pow(value, _ED25519_P - 2, _ED25519_P)


def _tonelli_shanks(n: int) -> int | None:
    """A square root of ``n`` mod p, or ``None`` when ``n`` is not a square."""
    p = _ED25519_P
    if n % p == 0:
        return 0
    if pow(n, (p - 1) // 2, p) != 1:
        return None
    if p % 4 == 3:
        return pow(n, (p + 1) // 4, p)
    q = p - 1
    s = 0
    while q % 2 == 0:
        q //= 2
        s += 1
    z = 2
    while pow(z, (p - 1) // 2, p) != p - 1:
        z += 1
    m = s
    c = pow(z, q, p)
    t = pow(n, q, p)
    r = pow(n, (q + 1) // 2, p)
    while t != 1:
        i = 0
        t2 = t
        while t2 != 1:
            t2 = t2 * t2 % p
            i += 1
        b = pow(c, 1 << (m - i - 1), p)
        m = i
        c = b * b % p
        t = t * c % p
        r = r * b % p
    return r


def _ed25519_add(p1: tuple[int, int], p2: tuple[int, int]) -> tuple[int, int]:
    """Twisted-Edwards addition (a = -1) in affine coordinates."""
    x1, y1 = p1
    x2, y2 = p2
    d = _ED25519_D
    dx = (1 + d * x1 * x2 * y1 * y2) % _ED25519_P
    dy = (1 - d * x1 * x2 * y1 * y2) % _ED25519_P
    return ((x1 * y2 + y1 * x2) * _mod_inv(dx) % _ED25519_P, (y1 * y2 + x1 * x2) * _mod_inv(dy) % _ED25519_P)


def _ed25519_mul(point: tuple[int, int], n: int) -> tuple[int, int]:
    """Scalar multiplication of an Ed25519 point by ``n``."""
    result = (0, 1)  # identity
    addend = point
    while n:
        if n & 1:
            result = _ed25519_add(result, addend)
        addend = _ed25519_add(addend, addend)
        n >>= 1
    return result


def _is_small_order_public_key(raw: bytes) -> bool:
    """True when ``raw`` is not a usable, non-small-order Ed25519 point.

    Returns ``True`` (reject) when the bytes are the wrong length, the
    ``y`` coordinate is not a field element, the point is not on the
    curve, or the point lies in the kernel of multiplication by 8 (the
    torsion subgroup, whose members make one fixed signature verify for
    every message).
    """
    if len(raw) != PUBLIC_KEY_BYTES:
        return True
    value = int.from_bytes(raw, "little")
    y = value & ((1 << 255) - 1)
    if y >= _ED25519_P:
        return True
    d = _ED25519_D
    denominator = (1 + d * y * y) % _ED25519_P
    if denominator == 0:
        return True
    x_squared = (y * y - 1) * _mod_inv(denominator) % _ED25519_P
    x = _tonelli_shanks(x_squared)
    if x is None:
        return True
    # [8]P == identity means P is a torsion point (order divides 8).
    return _ed25519_mul((x, y), 8) == (0, 1)


def public_key_bytes(private_key: Ed25519PrivateKey) -> bytes:
    """Raw 32-byte public key for an agent's private key."""
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentIdentityCryptoError("private_key must be an Ed25519PrivateKey")
    return private_key.public_key().public_bytes_raw()


# ---------- Sign / verify ----------


def sign_request(
    signed: SignedRequest,
    private_key: Ed25519PrivateKey,
) -> bytes:
    """Sign canonical request bytes. Returns a 64-byte Ed25519 signature.

    Raises:
        AgentIdentityCryptoError: when ``signed`` is not a
            :class:`SignedRequest` instance, when ``private_key`` is not
            an :class:`Ed25519PrivateKey`, or when the canonical bytes of
            ``signed`` cannot be produced (a field that does not encode
            to UTF-8, a lone surrogate for example, or a hand-built
            tuple that carries no fields at all) — the failure is the
            package error type, never a bare ``AttributeError`` or
            ``UnicodeEncodeError`` escaping the call.
    """
    if not isinstance(signed, SignedRequest):
        raise AgentIdentityCryptoError("signed must be a SignedRequest instance")
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentIdentityCryptoError("private_key must be an Ed25519PrivateKey")
    try:
        payload = signed.canonical_bytes()
    except UnicodeEncodeError as exc:
        raise AgentIdentityCryptoError("signed request fields must be UTF-8 encodable") from exc
    except Exception as exc:
        # A hand-built tuple that carries no fields at all (built with
        # object.__new__) must not surface a bare AttributeError.
        raise AgentIdentityCryptoError("signed request cannot be canonicalized") from exc
    return private_key.sign(payload)


def _is_hex_digest(value: object) -> bool:
    """True for a lowercase-hex SHA-256 digest of the right length."""
    return isinstance(value, str) and bool(_HEX_DIGEST_RE.fullmatch(value))


def _is_normalized(signed: SignedRequest) -> bool:
    """True when every field of ``signed`` is in its canonical form.

    :func:`build_signed_request` is the only supported way to produce a
    :class:`SignedRequest`; this check is the backstop for a tuple built
    by hand, so the verifier re-applies the same field rules instead of
    trusting the constructor. The field checks for method, path, and
    audience are shared with :func:`build_signed_request` via the
    ``_field_ok_*`` helpers, ensuring both paths enforce identical rules.
    """
    checks = (
        (signed.agent_id, lambda v: isinstance(v, str) and bool(AGENT_ID_RE.fullmatch(v))),
        (signed.audience, _field_ok_audience),
        (signed.method, _field_ok_method),
        (signed.path, _field_ok_path),
        (signed.query, lambda v: isinstance(v, str) and v == canonical_query(v)),
        (signed.body_hash, _is_hex_digest),
        (
            signed.timestamp,
            lambda v: isinstance(v, str)
            and bool(_TIMESTAMP_RE.fullmatch(v))
            and len(v) <= _MAX_TIMESTAMP_DIGITS
            and v == canonical_timestamp(v),
        ),
        (signed.nonce, lambda v: isinstance(v, str) and bool(v) and v == _canonical_nonce_or_none(v)),
    )
    for value, ok in checks:
        try:
            if not ok(value):
                return False
        except AgentIdentityCryptoError:
            return False
    return True


def _canonical_nonce_or_none(nonce: str) -> str | None:
    """Canonical nonce form, or ``None`` when the input is not a nonce."""
    try:
        return validate_nonce(nonce)
    except AgentIdentityCryptoError:
        return None


def verify_request(
    signed: SignedRequest,
    signature: bytes,
    public_key: bytes | Ed25519PublicKey,
) -> bool:
    """Verify an Ed25519 signature against canonical request bytes.

    Returns ``True`` iff valid. Never raises for any input, including a
    first argument that is not a :class:`SignedRequest` (``None``, an
    ``int``, a ``str``, etc.), a hand-built :class:`SignedRequest` with a
    hostile field, a wrong-length signature, a wrong-length, off-curve,
    or small-order public key, a forged signature, an unsupported version
    marker, a non-canonical field, and a field that does not encode to
    UTF-8 (a lone surrogate, for example) — all return ``False`` rather
    than raising.

    The signature and a raw public key are accepted only as the exact
    types ``bytes``, ``bytearray``, and ``memoryview``: a subclass with
    conversion hooks is refused up front, and every conversion of
    untrusted input runs inside the guarded block, so any exception it
    raises is a plain ``False`` (``KeyboardInterrupt`` and
    ``SystemExit`` still propagate, because they are not ``Exception``).

    Two structural checks run before any crypto, and both return
    ``False`` rather than raising, so a caller can never mistake a
    malformed tuple for a crash of the auth path:

    - the first argument must be a :class:`SignedRequest` instance;
    - the version marker must be the supported one (§ 3.6): a v1 verifier
      never accepts a payload stamped with another version, so a
      hand-built tuple carrying ``version=2`` is rejected outright rather
      than verified against v1 canonical bytes;
    - every field must already be in its canonical form, as produced by
      :func:`build_signed_request`. A tuple assembled by hand with a
      non-canonical query, an upper-case body hash, a non-ASCII timestamp,
      or an unvalidated nonce is rejected instead of signed over as-is.

    The Ed25519 verification itself is constant time inside the
    ``cryptography`` library; :func:`constant_time_eq` is the wrapper
    used for the field comparisons this module does itself.
    """
    if not isinstance(signed, SignedRequest):
        return False
    pk_obj: Ed25519PublicKey | None = None
    sig: bytes | None = None
    try:
        # Every structural read of ``signed`` lives inside this try, so an
        # instance that carries no fields at all (for example one built
        # with ``object.__new__``) is a plain False, never an
        # AttributeError escaping the auth path.
        if isinstance(signed.version, bool) or not isinstance(signed.version, int) or signed.version != SIGNING_VERSION:
            return False
        if not _is_normalized(signed):
            return False
        # The signature and a raw public key are accepted only as the
        # exact bytes-like types. A subclass with conversion hooks never
        # reaches a conversion: it is refused here, up front.
        if type(signature) not in (bytes, bytearray, memoryview):
            return False
        sig = bytes(signature)
        if len(sig) != SIGNATURE_BYTES:
            return False
        if isinstance(public_key, Ed25519PublicKey):
            pk_obj = public_key
        else:
            if type(public_key) not in (bytes, bytearray, memoryview):
                return False
            raw = bytes(public_key)
            if len(raw) != PUBLIC_KEY_BYTES:
                return False
            if _is_small_order_public_key(raw):
                return False
            pk_obj = Ed25519PublicKey.from_public_bytes(raw)
    except Exception:
        # Any exception from untrusted input — a conversion hook on a
        # bytes-like object, a hostile field, a malformed curve point —
        # is a verification failure, never a crash of the auth path.
        # KeyboardInterrupt and SystemExit are BaseException, not
        # Exception, so they still propagate.
        return False
    if pk_obj is None or sig is None:
        return False
    try:
        payload = signed.canonical_bytes()
    except Exception:
        # A field that does not encode to UTF-8 (a lone surrogate, for
        # example) is a hostile input, never a crash of the auth path.
        return False
    try:
        pk_obj.verify(sig, payload)
    except InvalidSignature:
        return False
    except Exception:
        # Any other failure from the crypto layer (for example a
        # payload that is not bytes) is a verification failure, never a
        # crash of the auth path.
        return False
    return True


def constant_time_eq(a: bytes, b: bytes) -> bool:
    """Constant-time bytes comparison for signature/hash values.

    Re-exported from :mod:`mnemos.audit.crypto` so callers have one
    place to reach for. Length differences return ``False`` without
    leaking the common prefix length.
    """
    if not isinstance(a, (bytes, bytearray, memoryview)) or not isinstance(b, (bytes, bytearray, memoryview)):
        return False
    return hmac.compare_digest(bytes(a), bytes(b))


# ---------- Enrollment and rotation proofs (job J7) ----------

#: The signed method and path a possession proof binds to. The proof is
#: an enrollment-carrying request tuple over the fixed admin path, so a
#: proof built for enrollment never verifies as a rotation proof and
#: neither verifies as a live API request.
_ENROLL_PROOF_METHOD = "POST"
_ENROLL_PROOF_PATH = "/admin/agents"
_ROTATE_PROOF_METHOD = "PUT"
_ROTATE_PROOF_PATH_PREFIX = "/admin/agents/"


def _enrollment_payload(agent_id: str, user_id: str, raw_key: bytes, audience: str, stamp: str) -> bytes:
    """Canonical bytes both the signer and the verifier use for enrollment."""
    return _jcs(
        {
            "v": SIGNING_VERSION,
            "kind": "enroll",
            "agent_id": agent_id,
            "audience": audience,
            "method": _ENROLL_PROOF_METHOD,
            "path": _ENROLL_PROOF_PATH,
            "public_key": base64.urlsafe_b64encode(raw_key).decode("ascii").rstrip("="),
            "timestamp": stamp,
            "user_id": user_id,
        }
    )


def _rotation_payload(agent_id: str, raw_key: bytes, audience: str, stamp: str, version: int) -> bytes:
    """Canonical bytes both the signer and the verifier use for rotation."""
    return _jcs(
        {
            "v": SIGNING_VERSION,
            "kind": "rotate",
            "agent_id": agent_id,
            "audience": audience,
            "method": _ROTATE_PROOF_METHOD,
            "path": "%s%s" % (_ROTATE_PROOF_PATH_PREFIX, agent_id),
            "public_key": base64.urlsafe_b64encode(raw_key).decode("ascii").rstrip("="),
            "timestamp": stamp,
            "expected_key_version": version,
        }
    )


def _encode_proof_signature(signature: bytes) -> str:
    """Unpadded base64url text of a 64-byte proof signature."""
    return base64.urlsafe_b64encode(bytes(signature)).decode("ascii").rstrip("=")


def _decode_proof_signature(encoded: str) -> bytes | None:
    """Decoded proof bytes, or ``None`` when the text is not canonical."""
    if not isinstance(encoded, str) or not encoded:
        return None
    try:
        raw = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    except Exception:
        return None
    if len(raw) != SIGNATURE_BYTES:
        return None
    if base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=") != encoded:
        return None
    return raw


def decode_proof_signature(encoded: str) -> bytes | None:
    """Decode the wire form of an enrollment or rotation proof.

    The accepted text is the unpadded base64url form of the 64 proof
    bytes. Returns the bytes, or ``None`` for every input that is not
    the canonical text — including a non-string, the empty string, a
    wrong-length decoding, and a text whose trailing bits are not
    canonical. Never raises for any input.
    """
    return _decode_proof_signature(encoded)


def build_enrollment_proof(
    *,
    agent_id: str,
    user_id: str,
    public_key: bytes | bytearray | memoryview,
    audience: str,
    timestamp: int | str,
    private_key: Ed25519PrivateKey,
) -> str:
    """Sign the enrollment tuple and return the wire-form proof text.

    The signed tuple binds the new ``agent_id``, the enrolled principal,
    the raw public-key bytes, the deployment audience and the instant.
    The caller serializes the tuple to canonical form; this helper only
    applies the field validators shared with the request path.

    Raises:
        AgentIdentityCryptoError: when any field is malformed or the
            private key does not match the public key being enrolled.
    """
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentIdentityCryptoError("private_key must be an Ed25519PrivateKey")
    validated_agent = validate_agent_id(agent_id)
    validated_audience = validate_audience(audience)
    if not isinstance(user_id, str):
        raise AgentIdentityCryptoError("user_id must be a string")
    _require_utf8_encodable(user_id, "user_id")
    if not user_id:
        raise AgentIdentityCryptoError("user_id must not be empty")
    if len(user_id) > MAX_USER_ID_LENGTH:
        raise AgentIdentityCryptoError("user_id must not exceed %d characters" % MAX_USER_ID_LENGTH)
    if type(public_key) not in (bytes, bytearray, memoryview):
        raise AgentIdentityCryptoError("public_key must be bytes-like")
    raw_key = bytes(public_key)
    if len(raw_key) != PUBLIC_KEY_BYTES:
        raise AgentIdentityCryptoError("public_key must be %d bytes" % PUBLIC_KEY_BYTES)
    if public_key_bytes(private_key) != raw_key:
        raise AgentIdentityCryptoError("private_key does not match the enrolled public_key")
    stamp = canonical_timestamp(timestamp)
    payload = _enrollment_payload(validated_agent, user_id, raw_key, validated_audience, stamp)
    return _encode_proof_signature(private_key.sign(payload))


def verify_enrollment_proof(
    *,
    agent_id: str,
    user_id: str,
    public_key: bytes | bytearray | memoryview,
    audience: str,
    timestamp: int | str,
    proof: str | bytes | bytearray | memoryview,
) -> bool:
    """Verify an enrollment proof against the candidate public key.

    Returns ``True`` iff the proof is valid. Never raises for any input,
    including hostile field values: every failure is ``False``.
    """
    try:
        if type(public_key) not in (bytes, bytearray, memoryview):
            return False
        raw_key = bytes(public_key)
        validated_agent = validate_agent_id(agent_id)
        validated_audience = validate_audience(audience)
        if not isinstance(user_id, str) or not user_id or len(user_id) > MAX_USER_ID_LENGTH:
            return False
        _require_utf8_encodable(user_id, "user_id")
        stamp = canonical_timestamp(timestamp)
        if isinstance(proof, str):
            signature = _decode_proof_signature(proof)
        elif type(proof) in (bytes, bytearray, memoryview):
            signature = bytes(proof)
            if len(signature) != SIGNATURE_BYTES:
                return False
        else:
            return False
        if signature is None:
            return False
        payload = _enrollment_payload(validated_agent, user_id, raw_key, validated_audience, stamp)
        load_public_key(raw_key).verify(signature, payload)
    except Exception:
        return False
    return True


def _validate_proof_version(value: object) -> int:
    """The rotation generation the proof authorizes, or raise."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise AgentIdentityCryptoError("expected_key_version must be a positive integer")
    return value


def build_rotation_proof(
    *,
    agent_id: str,
    public_key: bytes | bytearray | memoryview,
    audience: str,
    timestamp: int | str,
    private_key: Ed25519PrivateKey,
    expected_key_version: int,
) -> str:
    """Sign the rotation tuple and return the wire-form proof text.

    The signed tuple binds the ``agent_id`` to the replacement public
    key AND to the generation being replaced: a proof minted against
    version N never authorizes a rotation built on version M.

    Raises:
        AgentIdentityCryptoError: when any field is malformed or the
            private key does not match the replacement public key.
    """
    if not isinstance(private_key, Ed25519PrivateKey):
        raise AgentIdentityCryptoError("private_key must be an Ed25519PrivateKey")
    validated_agent = validate_agent_id(agent_id)
    validated_audience = validate_audience(audience)
    version = _validate_proof_version(expected_key_version)
    if type(public_key) not in (bytes, bytearray, memoryview):
        raise AgentIdentityCryptoError("public_key must be bytes-like")
    raw_key = bytes(public_key)
    if len(raw_key) != PUBLIC_KEY_BYTES:
        raise AgentIdentityCryptoError("public_key must be %d bytes" % PUBLIC_KEY_BYTES)
    if public_key_bytes(private_key) != raw_key:
        raise AgentIdentityCryptoError("private_key does not match the replacement public_key")
    stamp = canonical_timestamp(timestamp)
    payload = _rotation_payload(validated_agent, raw_key, validated_audience, stamp, version)
    return _encode_proof_signature(private_key.sign(payload))


def verify_rotation_proof(
    *,
    agent_id: str,
    public_key: bytes | bytearray | memoryview,
    audience: str,
    timestamp: int | str,
    proof: str | bytes | bytearray | memoryview,
    expected_key_version: int,
) -> bool:
    """Verify a rotation proof against the replacement public key.

    The proof must name the same generation the caller fences on: a
    proof minted for one version never verifies for another.

    Returns ``True`` iff the proof is valid. Never raises for any input:
    every failure is ``False``.
    """
    try:
        if type(public_key) not in (bytes, bytearray, memoryview):
            return False
        raw_key = bytes(public_key)
        validated_agent = validate_agent_id(agent_id)
        validated_audience = validate_audience(audience)
        version = _validate_proof_version(expected_key_version)
        stamp = canonical_timestamp(timestamp)
        if isinstance(proof, str):
            signature = _decode_proof_signature(proof)
        elif type(proof) in (bytes, bytearray, memoryview):
            signature = bytes(proof)
            if len(signature) != SIGNATURE_BYTES:
                return False
        else:
            return False
        if signature is None:
            return False
        payload = _rotation_payload(validated_agent, raw_key, validated_audience, stamp, version)
        load_public_key(raw_key).verify(signature, payload)
    except Exception:
        return False
    return True


__all__ = [
    "AgentIdentityCryptoError",
    "SIGNATURE_BYTES",
    "SIGNING_VERSION",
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
    "sign_request",
    "validate_agent_id",
    "validate_audience",
    "validate_body_hash",
    "validate_nonce",
    "verify_enrollment_proof",
    "verify_request",
    "verify_rotation_proof",
]
