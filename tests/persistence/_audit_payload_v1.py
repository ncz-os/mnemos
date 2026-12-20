"""Frozen copy of the audit signing format used before payload versions.

Every audit entry written before the signed payload gained a version (and
began covering owner, namespace and permission mode) was produced by
exactly the two canonical forms below. They are restated here, without
importing the production canonicalization, so a compatibility test can
produce such an entry at run time (with per-run ids, on any engine) and
prove the current build still verifies it. The static fixture
``GOLDEN_FIELDS`` / ``GOLDEN_VALUES`` is one entry signed by the build
that preceded the change; ``tests/test_audit_payload_version.py`` proves
this frozen copy reproduces it byte for byte, so the copy cannot drift
into "whatever the current code does".

Nothing here may be edited to follow a production change: the point of
the file is that it does not move.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from mnemos.audit.crypto import derive_writer_keypair

#: One entry signed by the build before payload versions. Field names and
#: hex values are kept as two parallel tuples.
GOLDEN_FIELDS = (
    "memory_id_str",
    "entry_id",
    "memory_id",
    "op",
    "payload_hash",
    "writer_id",
    "writer_pubkey",
    "signature",
    "signed_at",
    "entry_hash",
)
GOLDEN_VALUES = (
    "mem_1790000000000_f1x7ur",
    "0190a1b2c3d47e8f9a0b1c2d3e4f5061",
    "192babf468acd9ca142ab6869ea9a373",
    "create",
    "ecf966631ad7befe5f5cf08a39fc83c2c211a47647e6218821181394969c3fba",
    "fixture-writer",
    "804d2fe5a591a03a642f6175d2f01d5b3c84640fe04275a395343aefcf5a109c",
    "d8542c8da3400c2e6192e99b0a5b302ac5e53dded745fce70da6e7df76a3c490"
    "95baea2bb5cf78ab1354a7dba11c8490e978af01f687222844b4ed59a9d3b307",
    "2026-11-30T12:34:56.789012+00:00",
    "394d77cd177d9411848a1d17e2568069be7243fc001d968d8e770b140f5d0874",
)
GOLDEN = dict(zip(GOLDEN_FIELDS, GOLDEN_VALUES))

#: The memory state the golden entry's payload hash was computed over.
GOLDEN_CONTENT = "entry signed before payload versions"
GOLDEN_CATEGORY = "facts"
GOLDEN_METADATA = {"origin": {"kind": "url", "ref": "https://example.com/a"}, "n": 1}

#: Label the golden entry's signing input was derived from (sha256 of it).
GOLDEN_MATERIAL_LABEL = b"mnemos-audit-payload-v1-fixture"


def golden_material() -> bytes:
    return hashlib.sha256(GOLDEN_MATERIAL_LABEL).digest()


def golden_row() -> dict[str, Any]:
    """The golden entry in the shape an audit repository row has."""
    return {
        "entry_id": bytes.fromhex(GOLDEN["entry_id"]),
        "memory_id": bytes.fromhex(GOLDEN["memory_id"]),
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": GOLDEN["op"],
        "payload_hash": bytes.fromhex(GOLDEN["payload_hash"]),
        "writer_id": GOLDEN["writer_id"],
        "writer_pubkey": bytes.fromhex(GOLDEN["writer_pubkey"]),
        "signature": bytes.fromhex(GOLDEN["signature"]),
        "signed_at": GOLDEN["signed_at"],
        "global_root": None,
        "global_seq": None,
    }


def _canonical(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def legacy_payload_hash(
    *,
    memory_id: str,
    content: str,
    category: str,
    subcategory: str | None,
    metadata: dict[str, Any] | None,
) -> bytes:
    """The payload hash as computed before payload versions (no embedding)."""
    return hashlib.sha256(
        _canonical(
            {
                "id": memory_id,
                "content": content,
                "category": category,
                "subcategory": subcategory or "",
                "metadata": dict(metadata or {}),
                "embedding_hash": "",
            }
        )
    ).digest()


def legacy_entry_bytes(row: dict[str, Any]) -> bytes:
    """The bytes a pre-version build signed for ``row`` (nine columns, no version)."""
    return _canonical(
        {
            "entry_id": row["entry_id"].hex(),
            "memory_id": row["memory_id"].hex(),
            "prev_entry_id": row["prev_entry_id"].hex() if row.get("prev_entry_id") else "",
            "prev_entry_hash": row["prev_entry_hash"].hex() if row.get("prev_entry_hash") else "",
            "op": row["op"],
            "payload_hash": row["payload_hash"].hex(),
            "writer_id": row["writer_id"],
            "writer_pubkey": row["writer_pubkey"].hex(),
            "signed_at": row["signed_at"],
        }
    )


def legacy_entry_hash(row: dict[str, Any]) -> bytes:
    """What the next entry's ``prev_entry_hash`` stores for a pre-version entry."""
    return hashlib.sha256(legacy_entry_bytes(row) + row["signature"]).digest()


def sign_legacy_row(
    *,
    entry_id: bytes,
    memory_key: bytes,
    op: str,
    payload_hash: bytes,
    writer_id: str,
    material: bytes,
    signed_at: str,
) -> dict[str, Any]:
    """Build and sign one first-in-chain entry exactly as a pre-version build did."""
    private_key, public_bytes = derive_writer_keypair(material, writer_id)
    row: dict[str, Any] = {
        "entry_id": entry_id,
        "memory_id": memory_key,
        "prev_entry_id": None,
        "prev_entry_hash": None,
        "op": op,
        "payload_hash": payload_hash,
        "writer_id": writer_id,
        "writer_pubkey": public_bytes,
        "signed_at": signed_at,
    }
    row["signature"] = private_key.sign(legacy_entry_bytes(row))
    return row
