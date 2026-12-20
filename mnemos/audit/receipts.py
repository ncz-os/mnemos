"""Signed recall receipts (MNEMOS 8, V8-O03).

A recall receipt is an optional, signed statement attached to a search
response. It names the memories the server returned for one search, in
the order it returned them, with a SHA-256 of each returned ``content``,
and is signed with the instance's audit root key, so anyone holding the
audit public key (``GET /v1/audit/pubkey``) can check it later.

What a receipt proves, and what it does not:

* it proves that this server returned exactly these ids, with exactly
  this content, in this order, to this principal at this time;
* it does not prove the content is true, complete or current, and it
  does not prove a memory was unmodified before or after the search.

Receipts are stateless: nothing is stored. This module is pure (no DB
access, no logging side effects); the search route supplies the result
set and the key.

Canonical form
--------------
The signed bytes are a fixed domain tag followed by the receipt payload
in the same canonical JSON the audit chain uses (sorted keys, compact
separators, UTF-8). The domain tag keeps a receipt signature from ever
being valid as anything else the root key signs (a sealed window root is
32 raw bytes).

Verification never raises for any input: a malformed receipt is a
structured refusal with a reason code.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

from .crypto import _jcs, constant_time_eq

RECEIPT_TYPE = "mnemos.recall_receipt"
RECEIPT_VERSION = 2
RECEIPT_ALGORITHM = "Ed25519"

#: Prefix of the signed bytes (domain separation for the root key).
#: Bumped with the version so a version 1 signature can never verify as
#: version 2 (or the reverse).
RECEIPT_DOMAIN = b"mnemos.recall_receipt.v2\n"

#: Upper bound on results one receipt names; the search route's own hard
#: cap on a result set is at or below this.
MAX_RECEIPT_RESULTS = 1000

# Reason codes (stable; documented in docs/RECALL_RECEIPTS.md).
REASON_RECEIPT_MALFORMED = "receipt_malformed"
REASON_PAYLOAD_MALFORMED = "payload_malformed"
REASON_TYPE_UNSUPPORTED = "type_unsupported"
REASON_VERSION_UNSUPPORTED = "version_unsupported"
REASON_ALGORITHM_UNSUPPORTED = "algorithm_unsupported"
REASON_SIGNATURE_MALFORMED = "signature_malformed"
REASON_PUBLIC_KEY_MALFORMED = "public_key_malformed"
REASON_PUBLIC_KEY_MISMATCH = "public_key_mismatch"
REASON_SIGNATURE_INVALID = "signature_invalid"
REASON_COUNT_MISMATCH = "count_mismatch"
REASON_RESULTS_MALFORMED = "results_malformed"
REASON_RESULTS_MISMATCH = "results_mismatch"
REASON_REQUEST_MALFORMED = "request_malformed"
REASON_REQUEST_MISMATCH = "request_mismatch"

_PAYLOAD_KEYS = frozenset(
    {
        "type",
        "version",
        "receipt_id",
        "issued_at",
        "principal",
        "query_sha256",
        "request_sha256",
        "request_salt",
        "count",
        "results",
        "signer_public_key",
    }
)
_RESULT_KEYS = frozenset({"rank", "id", "content_sha256"})


def content_sha256(content: str | None) -> str:
    """Lowercase hex SHA-256 of one returned ``content`` (``None`` hashes as empty)."""
    return hashlib.sha256((content or "").encode("utf-8")).hexdigest()


def request_fingerprint(
    *,
    namespace: str | None,
    category: str | None,
    tags: Sequence[str] | None,
    limit: int | None,
    mode: str,
) -> str:
    """Lowercase hex SHA-256 of the normalized search request the receipt covers.

    Only the fields that can change which rows come back are covered: the
    namespace scope, the category filter, the tag filter (sorted, so order
    does not matter), the result limit and the retrieval mode
    (``"vector"`` for a semantic search, ``"lexical"`` otherwise). The
    query text itself stays under ``query_sha256``; the free-text
    provenance filters (source model/provider/agent) and the display-only
    flags (framing, compression, decay) cannot change the attested row
    set without changing one of the covered fields, so they are out.
    """
    normalized = {
        "namespace": "" if namespace is None else str(namespace),
        "category": "" if category is None else str(category),
        "tags": sorted(str(tag) for tag in tags) if tags else [],
        "limit": int(limit) if limit is not None else 0,
        "mode": str(mode),
    }
    return hashlib.sha256(_jcs(normalized)).hexdigest()


def build_recall_receipt_payload(
    *,
    results: Sequence[tuple[str, str | None]],
    query: str,
    principal: str,
    signer_public_key: bytes,
    issued_at: datetime | None = None,
    receipt_id: str | None = None,
    namespace: str | None = None,
    category: str | None = None,
    tags: Sequence[str] | None = None,
    limit: int | None = None,
    mode: str = "lexical",
    request_salt: str | None = None,
) -> dict[str, Any]:
    """The payload a receipt signs.

    ``results`` is the returned result set in response order, as
    ``(memory id, returned content)`` pairs; the content is hashed here
    and never placed in the receipt. The query is carried as a hash so a
    receipt can be shown to a third party without disclosing the query.
    The rest of the request is carried as ``request_sha256`` — a hash of
    the normalized request (namespace, category, tags, limit, mode) — so
    a receipt cannot be replayed as the answer to a different request.
    ``request_salt`` is a fresh random hex string per receipt; it keeps
    the request hash from being a dictionary probe (two receipts for the
    same request carry different salts and different hashes).
    """
    if len(results) > MAX_RECEIPT_RESULTS:
        raise ValueError(f"a recall receipt names at most {MAX_RECEIPT_RESULTS} results (got {len(results)})")
    if len(signer_public_key) != 32:
        raise ValueError("signer_public_key must be 32 bytes")
    stamp = issued_at or datetime.now(tz=timezone.utc)
    if stamp.tzinfo is None:
        raise ValueError("issued_at must be timezone-aware")
    salt = request_salt or uuid.uuid4().hex
    fingerprint = request_fingerprint(namespace=namespace, category=category, tags=tags, limit=limit, mode=mode)
    return {
        "type": RECEIPT_TYPE,
        "version": RECEIPT_VERSION,
        "receipt_id": receipt_id or uuid.uuid4().hex,
        "issued_at": stamp.astimezone(timezone.utc).isoformat(timespec="microseconds"),
        "principal": str(principal),
        "query_sha256": hashlib.sha256(query.encode("utf-8")).hexdigest(),
        "request_sha256": hashlib.sha256(f"{fingerprint}:{salt}".encode("utf-8")).hexdigest(),
        "request_salt": salt,
        "count": len(results),
        "results": [
            {"rank": rank, "id": str(memory_id), "content_sha256": content_sha256(content)}
            for rank, (memory_id, content) in enumerate(results, start=1)
        ],
        "signer_public_key": bytes(signer_public_key).hex(),
    }


def canonical_receipt_bytes(payload: Mapping[str, Any]) -> bytes:
    """The bytes a receipt signature covers: domain tag, then canonical JSON."""
    return RECEIPT_DOMAIN + _jcs(payload)


def issue_recall_receipt(
    *,
    results: Sequence[tuple[str, str | None]],
    query: str,
    principal: str,
    private_key: Ed25519PrivateKey,
    issued_at: datetime | None = None,
    receipt_id: str | None = None,
    namespace: str | None = None,
    category: str | None = None,
    tags: Sequence[str] | None = None,
    limit: int | None = None,
    mode: str = "lexical",
    request_salt: str | None = None,
) -> dict[str, Any]:
    """Build and sign a receipt for one returned result set.

    Returns the wire shape: ``{"payload", "signature", "algorithm",
    "public_key"}``, with the signature and key base64-encoded (the key
    in the same encoding ``GET /v1/audit/pubkey`` uses). The search
    request the receipt answers (namespace, category, tags, limit,
    retrieval mode) is bound into the signed payload through
    ``request_sha256``; pass ``request=...`` to check it on verify.
    """
    public_bytes = private_key.public_key().public_bytes_raw()
    payload = build_recall_receipt_payload(
        results=results,
        query=query,
        principal=principal,
        signer_public_key=public_bytes,
        issued_at=issued_at,
        receipt_id=receipt_id,
        namespace=namespace,
        category=category,
        tags=tags,
        limit=limit,
        mode=mode,
        request_salt=request_salt,
    )
    signature = private_key.sign(canonical_receipt_bytes(payload))
    return {
        "payload": payload,
        "signature": base64.b64encode(signature).decode("ascii"),
        "algorithm": RECEIPT_ALGORITHM,
        "public_key": base64.b64encode(public_bytes).decode("ascii"),
    }


@dataclass(frozen=True)
class ReceiptVerification:
    """Outcome of checking one receipt.

    ``valid`` is true only when the signature verifies under the expected
    audit public key, when a supplied result set names exactly the
    receipt's results, and when a supplied request hashes to the
    receipt's ``request_sha256``. ``reasons`` lists every failed check.
    """

    valid: bool
    signature_valid: bool
    #: ``None`` when no result set was supplied to compare against.
    results_match: bool | None
    #: ``None`` when no request was supplied to compare against.
    request_match: bool | None = None
    reasons: tuple[str, ...] = ()
    receipt_id: str | None = None
    issued_at: str | None = None
    principal: str | None = None
    count: int | None = None
    result_ids: tuple[str, ...] = field(default_factory=tuple)

    def as_dict(self) -> dict[str, Any]:
        return {
            "valid": self.valid,
            "signature_valid": self.signature_valid,
            "results_match": self.results_match,
            "request_match": self.request_match,
            "reasons": list(self.reasons),
            "receipt_id": self.receipt_id,
            "issued_at": self.issued_at,
            "principal": self.principal,
            "count": self.count,
            "result_ids": list(self.result_ids),
        }


def _refused(*reasons: str) -> ReceiptVerification:
    return ReceiptVerification(
        valid=False, signature_valid=False, results_match=None, request_match=None, reasons=tuple(reasons)
    )


def _b64_exact(value: Any, width: int) -> bytes | None:
    if type(value) is not str:
        return None
    try:
        raw = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        return None
    return raw if len(raw) == width else None


def _is_hex(value: Any, width: int) -> bool:
    if type(value) is not str or len(value) != width:
        return False
    return all(ch in "0123456789abcdef" for ch in value)


def _payload_shape_ok(payload: Any) -> bool:
    if type(payload) is not dict or set(payload) != _PAYLOAD_KEYS:
        return False
    if type(payload["receipt_id"]) is not str or type(payload["issued_at"]) is not str:
        return False
    if type(payload["principal"]) is not str:
        return False
    if not _is_hex(payload["query_sha256"], 64) or not _is_hex(payload["signer_public_key"], 64):
        return False
    if not _is_hex(payload["request_sha256"], 64):
        return False
    if type(payload["request_salt"]) is not str or not payload["request_salt"]:
        return False
    count = payload["count"]
    results = payload["results"]
    if type(count) is not int or type(results) is not list or len(results) > MAX_RECEIPT_RESULTS:
        return False
    for position, item in enumerate(results, start=1):
        if type(item) is not dict or set(item) != _RESULT_KEYS:
            return False
        if type(item["rank"]) is not int or item["rank"] != position:
            return False
        if type(item["id"]) is not str or not _is_hex(item["content_sha256"], 64):
            return False
    return True


def _returned_pairs(results: Any) -> list[tuple[str, str]] | None:
    """Normalize a caller's result set to ``(id, content hash)`` pairs."""
    if not isinstance(results, (list, tuple)):
        return None
    pairs: list[tuple[str, str]] = []
    for item in results:
        if isinstance(item, Mapping):
            memory_id = item.get("id")
            if type(memory_id) is not str:
                return None
            if "content_sha256" in item:
                digest = item["content_sha256"]
                if not _is_hex(digest, 64):
                    return None
            else:
                content = item.get("content")
                if content is not None and type(content) is not str:
                    return None
                digest = content_sha256(content)
            pairs.append((memory_id, digest))
        elif isinstance(item, (list, tuple)) and len(item) == 2:
            memory_id, content = item
            if type(memory_id) is not str or (content is not None and type(content) is not str):
                return None
            pairs.append((memory_id, content_sha256(content)))
        else:
            return None
    return pairs


def _normalized_request(value: Any) -> dict[str, Any] | None:
    """The request fields a receipt covers, or ``None`` when unreadable.

    Accepts the search request as a mapping (``namespace``, ``category``,
    ``tags``, ``limit``, ``mode``; extra keys ignored) so the verify
    route can forward the caller's request object unchanged. ``mode`` is
    the retrieval mode the receipt was issued for (``"vector"`` for a
    semantic search, ``"lexical"`` otherwise).
    """
    if not isinstance(value, Mapping):
        return None
    if len(value) > 20:
        return None
    try:
        tags = value.get("tags")
        if tags is not None and not isinstance(tags, (list, tuple)):
            return None
        if tags is not None and len(tags) > 100:
            return None
        normalized_tags = None if tags is None else [str(tag)[:200] for tag in tags]
        limit = value.get("limit")
        if limit is not None and (type(limit) is bool or not isinstance(limit, int)):
            return None
        namespace = value.get("namespace")
        category = value.get("category")
        mode = value.get("mode")
        for scalar in (namespace, category, mode):
            if scalar is not None and not isinstance(scalar, (str, int)):
                return None
            if isinstance(scalar, str) and len(scalar) > 200:
                return None
        return {
            "namespace": None if namespace is None else str(namespace)[:200],
            "category": None if category is None else str(category)[:200],
            "tags": normalized_tags,
            "limit": limit,
            "mode": str(mode or "lexical")[:200],
        }
    except (TypeError, ValueError):
        return None


def verify_recall_receipt(
    receipt: Any,
    *,
    public_key: bytes,
    results: Any = None,
    request: Any = None,
) -> ReceiptVerification:
    """Check one receipt against the audit public key. Never raises.

    ``public_key`` is the 32-byte audit root public key the verifier
    trusts (from ``GET /v1/audit/pubkey``); the key a receipt carries is
    only compared against it, never trusted on its own.

    ``results`` (optional) is the result set the caller holds, in order:
    the ``memories`` list of the search response, or ``(id, content)``
    pairs. When given, the receipt must name exactly those ids with
    exactly those content hashes in that order.

    ``request`` (optional) is the search request the receipt answers: a
    mapping with ``namespace``, ``category``, ``tags``, ``limit`` and
    ``mode``. When given, its normalized hash must equal the receipt's
    ``request_sha256`` when recombined with the receipt's own salt, so a
    receipt for one request does not verify as the answer to another.
    """
    try:
        return _verify(receipt, public_key=public_key, results=results, request=request)
    except Exception:  # noqa: BLE001 - a verifier must refuse, not raise
        return _refused(REASON_RECEIPT_MALFORMED)


def _verify(receipt: Any, *, public_key: Any, results: Any, request: Any) -> ReceiptVerification:
    if not isinstance(public_key, (bytes, bytearray)) or len(public_key) != 32:
        return _refused(REASON_PUBLIC_KEY_MALFORMED)
    public_key = bytes(public_key)
    if type(receipt) is not dict or not {"payload", "signature"} <= set(receipt):
        return _refused(REASON_RECEIPT_MALFORMED)
    if receipt.get("algorithm", RECEIPT_ALGORITHM) != RECEIPT_ALGORITHM:
        return _refused(REASON_ALGORITHM_UNSUPPORTED)
    payload = receipt["payload"]
    if type(payload) is not dict:
        return _refused(REASON_PAYLOAD_MALFORMED)
    if payload.get("type") != RECEIPT_TYPE:
        return _refused(REASON_TYPE_UNSUPPORTED)
    if type(payload.get("version")) is not int or payload.get("version") != RECEIPT_VERSION:
        return _refused(REASON_VERSION_UNSUPPORTED)
    if not _payload_shape_ok(payload):
        return _refused(REASON_PAYLOAD_MALFORMED)
    signature = _b64_exact(receipt["signature"], 64)
    if signature is None:
        return _refused(REASON_SIGNATURE_MALFORMED)

    reasons: list[str] = []
    # The key the receipt names (inside the signed payload, and beside it)
    # must be the key the verifier trusts.
    named = bytes.fromhex(payload["signer_public_key"])
    beside = receipt.get("public_key")
    if not constant_time_eq(named, public_key):
        reasons.append(REASON_PUBLIC_KEY_MISMATCH)
    elif beside is not None and _b64_exact(beside, 32) != public_key:
        reasons.append(REASON_PUBLIC_KEY_MISMATCH)

    try:
        Ed25519PublicKey.from_public_bytes(public_key).verify(signature, canonical_receipt_bytes(payload))
        signature_valid = True
    except InvalidSignature:
        signature_valid = False
        reasons.append(REASON_SIGNATURE_INVALID)

    listed = [(item["id"], item["content_sha256"]) for item in payload["results"]]
    if payload["count"] != len(listed):
        reasons.append(REASON_COUNT_MISMATCH)

    results_match: bool | None = None
    if results is not None:
        returned = _returned_pairs(results)
        if returned is None:
            results_match = False
            reasons.append(REASON_RESULTS_MALFORMED)
        else:
            results_match = returned == listed
            if not results_match:
                reasons.append(REASON_RESULTS_MISMATCH)

    request_match: bool | None = None
    if request is not None:
        normalized = _normalized_request(request)
        if normalized is None:
            request_match = False
            reasons.append(REASON_REQUEST_MALFORMED)
        else:
            fingerprint = request_fingerprint(**normalized)
            expected = hashlib.sha256(f"{fingerprint}:{payload['request_salt']}".encode("utf-8")).hexdigest()
            request_match = constant_time_eq(expected, payload["request_sha256"])
            if not request_match:
                reasons.append(REASON_REQUEST_MISMATCH)

    return ReceiptVerification(
        valid=not reasons,
        signature_valid=signature_valid,
        results_match=results_match,
        request_match=request_match,
        reasons=tuple(reasons),
        receipt_id=payload["receipt_id"],
        issued_at=payload["issued_at"],
        principal=payload["principal"],
        count=payload["count"],
        result_ids=tuple(memory_id for memory_id, _ in listed),
    )
