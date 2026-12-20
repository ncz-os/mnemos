# Audit export and deletion receipts

Status: design plus pure domain primitives. This slice does not add routes,
database methods, migrations, or receipt persistence.

## Namespace export format

An export is UTF-8 JSON with sorted object keys and compact separators. The
canonical bytes are the JCS-lite representation already used by the audit
chain (`json.dumps(sort_keys=True, separators=(",", ":"),
ensure_ascii=False).encode("utf-8")`). The top-level object contains
`payload`, `signature`, `algorithm`, and `root_public_key`. The payload is
`{"type":"mnemos.audit_export","version":1,"namespace":"…","entries":[…]}`.
Each entry contains the chain's signed fields in their canonical form and its
writer signature in base64. Export order is oldest to newest for each memory
chain; the source must select memories by exact namespace before collecting
their entries. The root Ed25519 signature covers
`b"mnemos.audit_export.v1\n" + canonical_json(payload)`.

Entries contain identifiers, operation names, hashes, writer keys, timestamps,
link fields, and signatures. They never contain memory content. Namespace is
covered by the root signature; the signed memory payload version also binds
namespace for entries written with payload version 2 or later. Older entries
remain verifiable under their original payload version.

## Stand-alone verification

The verification input is the exported JSON file and does not require MNEMOS
or database access. A verifier needs Python 3 and the `cryptography` package
for Ed25519. A single-file verifier performs these steps:

1. Parse JSON and require the supported type and version.
2. Re-serialize `payload` with UTF-8, sorted keys, compact separators, and
   `ensure_ascii=False`; verify `signature` with `root_public_key` over the
   export domain prefix plus those bytes.
3. For each per-memory chain in `entries`, reconstruct the audit entry's
   signed object, canonicalize it the same way, and verify the writer
   Ed25519 signature.
4. Require the first entry to have empty predecessor fields. For every later
   entry, require `prev_entry_id` to equal the preceding `entry_id` and
   `prev_entry_hash` to equal SHA-256 of the preceding canonical signed bytes
   concatenated with its signature. Reject malformed fields or any mismatch.
5. Print a concise result and return nonzero on any failed check.

The matching in-process primitives are `canonical_json_bytes`,
`verify_export_chain`, and `build_signed_export` in
`mnemos/domain/audit_export.py`. The eventual CLI is `python verify_audit_export.py
EXPORT.json`; its verifier source is designed to be copied as one file and
uses only Python's standard library plus `cryptography`.

## Per-memory deletion receipt

A receipt records the namespace, memory identifier, UTC deletion time, a
`content_included: false` marker, and (when the audit chain was enabled) the
signed `delete` chain entry. The instance root key signs the canonical receipt
with the `mnemos.deletion_receipt.v1` domain prefix. A receipt does not include
memory content, metadata, embeddings, or a reversible content hash. It proves
that the instance recorded deletion of that identifier at that time; it does
not prove every replica, backup, or external copy has been erased. When the
audit chain is disabled, the receipt may still attest the server's deletion
record, but has no linked delete entry and must say so explicitly.

Vault-namespace deletion follows the same receipt shape. The receipt retains
the memory identifier and namespace needed to identify the deletion event;
vault content and encryption material are not copied into the receipt. Key
destruction and purge behavior remain governed by the vault lifecycle.
Retention and delivery of receipts require a later persistence and route
change; this design does not imply that receipt storage already exists.

## Behavior on the six engines

All six engines currently provide the audit-chain repository: SQLite,
PostgreSQL, Oracle, Db2, MySQL, and MariaDB. The export and receipt
canonicalization and cryptographic checks are engine-independent. A future
export reader must scope the memory selection to the requested namespace,
collect each memory's chain in predecessor order, and return the same format
on all six engines. Backend-specific bind syntax, pagination, and transaction
handling stay inside each engine's repository implementation. Db2 remains
amd64-only at deployment time; this does not change the export format.

No persistence interface or engine implementation changes are part of this
slice. Receipt creation is a pure domain operation and is not persisted yet.
