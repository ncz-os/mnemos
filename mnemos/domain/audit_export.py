"""Pure primitives for portable audit exports and memory deletion receipts."""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit.crypto import AuditEntry, canonical_entry_bytes, entry_hash, verify_entry

EXPORT_TYPE = "mnemos.audit_export"
EXPORT_VERSION = 1
EXPORT_DOMAIN = b"mnemos.audit_export.v1\n"
RECEIPT_TYPE = "mnemos.deletion_receipt"
RECEIPT_VERSION = 1
RECEIPT_DOMAIN = b"mnemos.deletion_receipt.v1\n"


def canonical_json_bytes(value: Mapping[str, Any]) -> bytes:
    """JCS-lite bytes used by the audit chain: UTF-8, sorted keys, compact JSON."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def serialize_entry(entry: AuditEntry, signature: bytes) -> dict[str, Any]:
    """Return the stable, content-free wire representation of one signed entry."""
    if len(signature) != 64:
        raise ValueError("signature must be 64 bytes")
    return {
        "entry": json.loads(canonical_entry_bytes(entry)),
        "signature": base64.b64encode(signature).decode("ascii"),
    }


def build_signed_export(
    *, namespace: str, entries: Sequence[tuple[AuditEntry, bytes]],
    root_private_key: Ed25519PrivateKey,
) -> dict[str, Any]:
    """Build and root-sign a namespace export, preserving supplied chain order."""
    if not namespace:
        raise ValueError("namespace must not be empty")
    payload = {
        "type": EXPORT_TYPE,
        "version": EXPORT_VERSION,
        "namespace": namespace,
        "entries": [serialize_entry(entry, signature) for entry, signature in entries],
    }
    public_key = root_private_key.public_key().public_bytes_raw()
    signature = root_private_key.sign(EXPORT_DOMAIN + canonical_json_bytes(payload))
    return {
        "payload": payload,
        "signature": base64.b64encode(signature).decode("ascii"),
        "algorithm": "Ed25519",
        "root_public_key": base64.b64encode(public_key).decode("ascii"),
    }


def verify_export_chain(entries: Sequence[Mapping[str, Any]]) -> tuple[bool, str | None]:
    """Verify signatures and adjacent hash links in an export's ordered entries."""
    previous_by_memory: dict[bytes, tuple[AuditEntry, bytes]] = {}
    try:
        for item in entries:
            raw = item["entry"]
            signature = base64.b64decode(item["signature"], validate=True)
            entry = AuditEntry(
                entry_id=bytes.fromhex(raw["entry_id"]), memory_id=bytes.fromhex(raw["memory_id"]),
                prev_entry_id=bytes.fromhex(raw["prev_entry_id"]) if raw["prev_entry_id"] else None,
                prev_entry_hash=bytes.fromhex(raw["prev_entry_hash"]) if raw["prev_entry_hash"] else None,
                op=raw["op"], payload_hash=bytes.fromhex(raw["payload_hash"]),
                writer_id=raw["writer_id"], writer_pubkey=bytes.fromhex(raw["writer_pubkey"]),
                signed_at=raw["signed_at"], payload_version=raw.get("payload_version", 1),
                actor=raw.get("actor", ""),
            )
            if not verify_entry(entry, signature):
                return False, "entry_signature_invalid"
            previous = previous_by_memory.get(entry.memory_id)
            if previous is None:
                if entry.prev_entry_id is not None or entry.prev_entry_hash is not None:
                    return False, "first_entry_has_predecessor"
            elif (entry.prev_entry_id != previous[0].entry_id or
                  entry.prev_entry_hash != entry_hash(previous[0], previous[1])):
                return False, "entry_link_invalid"
            previous_by_memory[entry.memory_id] = (entry, signature)
    except (KeyError, TypeError, ValueError, UnicodeError):
        return False, "entry_malformed"
    return True, None


def build_deletion_receipt(
    *, namespace: str, memory_id: str, deletion_entry: AuditEntry | None,
    deletion_signature: bytes | None, deleted_at: datetime,
    root_private_key: Ed25519PrivateKey,
) -> dict[str, Any]:
    """Record deletion facts without retaining the erased memory content."""
    if deleted_at.tzinfo is None:
        raise ValueError("deleted_at must be timezone-aware")
    if (deletion_entry is None) != (deletion_signature is None):
        raise ValueError("deletion entry and signature must be supplied together")
    if deletion_entry is not None and deletion_entry.op != "delete":
        raise ValueError("deletion_entry must describe a delete operation")
    payload: dict[str, Any] = {
        "type": RECEIPT_TYPE,
        "version": RECEIPT_VERSION,
        "namespace": namespace,
        "memory_id": memory_id,
        "deleted_at": deleted_at.astimezone(timezone.utc).isoformat(timespec="microseconds"),
        "content_included": False,
        "audit_entry": serialize_entry(deletion_entry, deletion_signature)
        if deletion_entry is not None and deletion_signature is not None else None,
    }
    digest = hashlib.sha256(RECEIPT_DOMAIN + canonical_json_bytes(payload)).hexdigest()
    payload["receipt_sha256"] = digest
    signature = root_private_key.sign(RECEIPT_DOMAIN + canonical_json_bytes(payload))
    return {
        "payload": payload,
        "signature": base64.b64encode(signature).decode("ascii"),
        "algorithm": "Ed25519",
        "root_public_key": base64.b64encode(root_private_key.public_key().public_bytes_raw()).decode("ascii"),
    }
