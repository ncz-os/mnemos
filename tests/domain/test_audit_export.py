from datetime import datetime, timezone

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from mnemos.audit.crypto import AuditEntry, entry_hash, sign_entry
from mnemos.domain.audit_export import (
    build_deletion_receipt,
    build_signed_export,
    canonical_json_bytes,
    verify_export_chain,
)


def _entry(key, *, entry_id, previous=None, op="create"):
    return AuditEntry(
        entry_id=entry_id, memory_id=b"m" * 16,
        prev_entry_id=previous[0].entry_id if previous else None,
        prev_entry_hash=entry_hash(*previous) if previous else None,
        op=op, payload_hash=b"p" * 32, writer_id="writer",
        writer_pubkey=key.public_key().public_bytes_raw(), signed_at="2026-12-16T12:00:00+00:00",
    )


def test_canonical_export_and_chain_verification_detect_tampering():
    writer = Ed25519PrivateKey.generate()
    root = Ed25519PrivateKey.generate()
    first = _entry(writer, entry_id=b"1" * 16)
    first_sig = sign_entry(first, writer)
    second = _entry(writer, entry_id=b"2" * 16, previous=(first, first_sig), op="delete")
    second_sig = sign_entry(second, writer)
    export = build_signed_export(namespace="team-a", entries=[(first, first_sig), (second, second_sig)], root_private_key=root)

    assert canonical_json_bytes({"z": 1, "a": "é"}) == b'{"a":"\xc3\xa9","z":1}'
    assert verify_export_chain(export["payload"]["entries"]) == (True, None)
    damaged = [dict(export["payload"]["entries"][0]), dict(export["payload"]["entries"][1])]
    damaged[1]["entry"] = dict(damaged[1]["entry"], op="update")
    assert verify_export_chain(damaged) == (False, "entry_signature_invalid")


def test_deletion_receipt_is_signed_and_does_not_retain_memory_content():
    writer = Ed25519PrivateKey.generate()
    root = Ed25519PrivateKey.generate()
    deletion = _entry(writer, entry_id=b"d" * 16, op="delete")
    signature = sign_entry(deletion, writer)
    receipt = build_deletion_receipt(
        namespace="team-a", memory_id="memory-1", deletion_entry=deletion,
        deletion_signature=signature, deleted_at=datetime(2026, 12, 16, tzinfo=timezone.utc),
        root_private_key=root,
    )
    assert receipt["payload"]["content_included"] is False
    assert "content" not in receipt["payload"]
    root.public_key().verify(
        __import__("base64").b64decode(receipt["signature"]),
        b"mnemos.deletion_receipt.v1\n" + canonical_json_bytes(receipt["payload"]),
    )
