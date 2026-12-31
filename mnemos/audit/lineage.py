"""End-to-end lineage verification for one memory (MNEMOS 8, V8-O06).

``verify_memory_lineage`` reads everything the store holds about how one
memory came to be in its current state and checks that it is internally
consistent. It is read-only: it takes no row locks, writes nothing, and
returns a structured report instead of raising for a broken lineage.

Five checks, each reported on its own:

* **chain** — the per-memory audit chain, walked from the head back to
  the first entry: every entry's signature verifies under the writer key
  it names, every entry names the hash of the entry before it, and the
  writer key of every entry is compared against the known audit material
  (``trusted_writer_pubkeys``, derived from the session secret the
  deployment signs with). An entry signed under a key the deployment
  does not know is a forgery, not a valid signature.
* **merkle** — every sealed entry of that chain is included in its
  sealed window: the window's Merkle root recomputes from its leaves, an
  inclusion proof for the entry verifies against it, the stored root
  signature verifies, and the window's signer is the current root key.
* **origin** — when the memory carries an ``origin`` block, the head
  entry's signed payload covers the row as stored now, so the origin is
  attested by a signature rather than merely present.
* **versions** — the version history of the memory on its main branch is
  contiguous (no missing or duplicated version numbers).
* **trust** — whether the keys that signed the chain and sealed the
  windows are the keys the deployment trusts.

What the report does and does not cover: ``verified`` is true only when
every entry signature verifies, every entry links to the entry before
it, every sealed window verifies against the current root key, the
stored row still hashes to the head payload hash, the origin (when
present) is covered by that signature, and the version history has no
gaps. It does not prove the content is true, that the origin reference
is itself genuine, or that no entry was removed from the END of the
chain (the newest stored entry is taken as the head).
"""

from __future__ import annotations

import base64
import json
from typing import Any, Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .crypto import (
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    canonical_payload_hash,
    constant_time_eq,
    derive_writer_keypair,
    merkle_leaf,
    merkle_proof,
    merkle_root,
    verify_inclusion,
)
from .route_helper import (
    ACCESS_FIELDS,
    fetch_audit_snapshot,
    memory_id_to_audit_bytes,
    fetch_vector_text,
    normalize_embedding,
    verified_audit_entry_from_row,
)
from .writer import latest_hash

#: Upper bound on chain entries one report walks. A longer chain is
#: reported as truncated (and not verified) rather than read without end.
MAX_LINEAGE_ENTRIES = 5000

#: The branch whose version history is checked.
LINEAGE_BRANCH = "main"

STATUS_OK = "ok"
STATUS_FAILED = "failed"
STATUS_ABSENT = "absent"
STATUS_PENDING = "pending"
STATUS_NOT_APPLICABLE = "not_applicable"

# Failure codes (stable; documented in docs/AUDIT_CHAIN.md).
FAIL_NO_CHAIN = "chain_absent"
FAIL_SIGNATURE = "entry_signature_invalid"
FAIL_UNTRUSTED_WRITER = "entry_writer_untrusted"
FAIL_LINK = "chain_link_broken"
FAIL_FOREIGN_ENTRY = "chain_entry_of_another_memory"
FAIL_MISSING_ENTRY = "chain_entry_missing"
FAIL_CYCLE = "chain_cycle"
FAIL_TRUNCATED = "chain_too_long"
FAIL_WINDOW_ROOT = "merkle_root_mismatch"
FAIL_NOT_IN_WINDOW = "merkle_entry_not_in_window"
FAIL_INCLUSION = "merkle_inclusion_invalid"
FAIL_ROOT_MISSING = "merkle_root_record_missing"
FAIL_ROOT_SIGNATURE = "merkle_root_signature_invalid"
FAIL_FOREIGN_ROOT = "merkle_root_signed_by_foreign_key"
FAIL_ORIGIN_INVALID = "origin_malformed"
FAIL_ORIGIN_UNSIGNED = "origin_not_covered_by_head_signature"
FAIL_STATE_DIFFERS = "current_row_differs_from_head_payload"
FAIL_VERSION_GAP = "version_gap"

WARN_UNSEALED = "entries_not_yet_sealed"
WARN_ROOT_KEY_OTHER = "window_sealed_by_another_root_key"
WARN_ROOT_KEY_UNKNOWN = "root_key_not_loaded"
WARN_VERSIONS_START_LATE = "version_history_does_not_start_at_one"

#: Kept for compatibility: older callers import it from this module.
#: A row that differs from the head payload is now a failure, not a
#: warning (see ``FAIL_STATE_DIFFERS``).
WARN_STATE_DIFFERS = "current_row_differs_from_head_payload"


def _hex(value: Any) -> str | None:
    return bytes(value).hex() if value is not None else None


def _iso(value: Any) -> str | None:
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


async def verify_memory_lineage(
    backend: Any,
    tx: Any,
    *,
    memory_id: str,
    visibility: Any,
    trusted_root_pubkey: bytes | None = None,
    trusted_writer_pubkeys: Mapping[str, bytes] | None = None,
    trusted_session_secret: bytes | None = None,
    trusted_writer_key_fn: Any = None,
    include_entries: bool = True,
) -> dict[str, Any]:
    """Build the lineage report for ``memory_id`` inside ``tx``.

    The caller has already established that the memory is visible to the
    requester; ``visibility`` is passed on to the version listing so a
    caller sees only the version rows they may read. ``trusted_root_pubkey``
    is the instance's audit root public key when it is loaded; without it
    a window's root signature is still checked against the key stored
    beside it, and the report says the signer could not be compared.
    ``trusted_writer_pubkeys`` maps the ``writer_id`` values the
    deployment signs with to their expected Ed25519 public keys (derived
    from the session secret the same way the writer derived them); an
    entry whose stored writer key differs is reported
    ``entry_writer_untrusted``. ``trusted_session_secret`` is the same
    material as raw bytes: when given, the expected key is derived for
    every writer the chain names, so no caller has to list writer ids up
    front. ``trusted_writer_key_fn`` is the preferred form: a callable
    taking a writer id and returning the expected public key bytes (or
    ``None`` when unknown), kept inside the caller's scope so the raw
    secret never crosses into this module. Without any of these, every
    entry whose signature verifies under its own stored key passes the
    trust check, and the report says the
    writer keys could not be compared.
    """
    audit_key = memory_id_to_audit_bytes(memory_id)
    failures: list[str] = []
    warnings: list[str] = []

    chain, rows = await _check_chain(
        backend,
        tx,
        audit_key,
        failures,
        warnings,
        trusted_writer_pubkeys,
        trusted_session_secret,
        trusted_writer_key_fn,
    )
    merkle = await _check_merkle(backend, tx, rows, failures, warnings, trusted_root_pubkey)
    state, origin = await _check_state_and_origin(tx, memory_id, rows, failures, warnings)
    versions = await _check_versions(backend, tx, memory_id, visibility, failures, warnings)
    trust = _trust_section(rows, merkle)

    if not include_entries:
        chain = {name: value for name, value in chain.items() if name != "entries"}

    return {
        "memory_id": memory_id,
        "memory_id_audit_key": audit_key.hex(),
        "verified": not failures,
        "failures": _unique(failures),
        "warnings": _unique(warnings),
        "chain": chain,
        "merkle": merkle,
        "origin": origin,
        "current_state": state,
        "versions": versions,
        "trust": trust,
    }


def _unique(items: list[str]) -> list[str]:
    seen: list[str] = []
    for item in items:
        if item not in seen:
            seen.append(item)
    return seen


# ---------- chain ----------


async def _check_chain(
    backend: Any,
    tx: Any,
    audit_key: bytes,
    failures: list[str],
    warnings: list[str],
    trusted_writer_pubkeys: Mapping[str, bytes] | None,
    trusted_session_secret: bytes | None,
    trusted_writer_key_fn: Any = None,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Walk the chain head to first entry. Returns the section and the rows (newest first).

    Each entry's signature is checked exactly once here and the verified
    entry cached on the row as ``_signed``; the Merkle check reuses that
    cached entry instead of verifying again.
    """
    repo = backend.audit_chain
    head = await repo.get_latest_audit_entry(tx, audit_key)
    if head is None:
        failures.append(FAIL_NO_CHAIN)
        return {"status": STATUS_ABSENT, "length": 0, "entries": []}, []

    rows: list[dict[str, Any]] = []
    described: list[dict[str, Any]] = []
    seen: set[bytes] = set()
    problems: list[str] = []
    complete = False
    truncated = False
    row: Any = head
    while True:
        row = dict(row)
        entry_id = bytes(row["entry_id"])
        if entry_id in seen:
            problems.append(FAIL_CYCLE)
            break
        if len(rows) >= MAX_LINEAGE_ENTRIES:
            problems.append(FAIL_TRUNCATED)
            truncated = True
            break
        seen.add(entry_id)
        rows.append(row)

        signed = verified_audit_entry_from_row(row)
        row["_signed"] = signed
        signature_valid = signed is not None
        if not signature_valid:
            problems.append(FAIL_SIGNATURE)
        foreign = bytes(row["memory_id"]) != audit_key
        if foreign:
            problems.append(FAIL_FOREIGN_ENTRY)
        writer_trusted: bool | None = None
        writer_checked = False
        expected: bytes | None = None
        key_fn_failed = False
        if trusted_writer_pubkeys is not None:
            # An explicit allowlist names every trusted writer: a chain
            # entry from an unlisted writer is untrusted, not unchecked.
            expected = trusted_writer_pubkeys.get(str(row.get("writer_id")))
            writer_checked = True
            if expected is None:
                writer_trusted = False
                problems.append(FAIL_UNTRUSTED_WRITER)
        elif trusted_writer_key_fn is not None:
            try:
                expected = trusted_writer_key_fn(str(row.get("writer_id")))
            except (ValueError, TypeError):
                # A key function that cannot derive must not bypass the
                # trust check: treat the writer as checked-and-untrusted
                # so the report fails instead of silently passing.
                expected = None
                key_fn_failed = True
            if key_fn_failed:
                writer_checked = True
                writer_trusted = False
                problems.append(FAIL_UNTRUSTED_WRITER)
            elif expected is None:
                # The deployment has trusted material but no key for this
                # writer: untrusted, not unchecked.
                writer_checked = True
                writer_trusted = False
                problems.append(FAIL_UNTRUSTED_WRITER)
            else:
                writer_checked = True
        elif trusted_session_secret:
            try:
                expected = derive_writer_keypair(trusted_session_secret, str(row.get("writer_id")))[1]
                writer_checked = True
            except (ValueError, TypeError):
                # Same fail-closed rule as the key-function path: a
                # secret that cannot derive must fail the report, not
                # leave the writer unchecked and passing.
                expected = None
                writer_checked = True
                writer_trusted = False
                problems.append(FAIL_UNTRUSTED_WRITER)
        if not key_fn_failed and writer_trusted is not False and writer_checked and expected is not None:
            # Trust compares the entry's stored key against the expected
            # one. An entry whose signature does not verify already fails
            # on ``entry_signature_invalid``; only a verifying signature
            # under the wrong key is a trust failure.
            writer_trusted = constant_time_eq(bytes(row["writer_pubkey"]), bytes(expected))
            if signature_valid and not writer_trusted:
                problems.append(FAIL_UNTRUSTED_WRITER)
        row["_writer_trusted"] = writer_trusted
        row["_writer_checked"] = writer_checked

        prev_id = row.get("prev_entry_id")
        prev_hash = row.get("prev_entry_hash")
        link_valid: bool | None
        prev_row: Any = None
        if prev_id is None and prev_hash is None:
            link_valid = None  # first entry: nothing to link to
        elif prev_id is None or prev_hash is None:
            link_valid = False
            problems.append(FAIL_LINK)
        else:
            prev_row = await repo.get_audit_entry_by_id(tx, bytes(prev_id))
            if prev_row is None:
                link_valid = False
                problems.append(FAIL_MISSING_ENTRY)
            else:
                prev_signed = verified_audit_entry_from_row(prev_row)
                # The link is the hash of the previous entry's signed bytes
                # and signature; an entry whose signature does not verify
                # has no trustworthy hash to link to.
                link_valid = prev_signed is not None and constant_time_eq(
                    latest_hash(prev_signed, bytes(prev_row["signature"])), bytes(prev_hash)
                )
                if not link_valid:
                    problems.append(FAIL_LINK)

        described.append(
            {
                "entry_id": entry_id.hex(),
                "op": row["op"],
                "writer_id": row["writer_id"],
                "signed_at": _iso(row["signed_at"]),
                "payload_version": signed.payload_version if signed is not None else None,
                "payload_hash": _hex(row["payload_hash"]),
                "signature_valid": signature_valid,
                "writer_trusted": writer_trusted,
                "link_valid": link_valid,
                "prev_entry_id": _hex(prev_id),
                "sealed": row.get("global_root") is not None,
                "global_root": _hex(row.get("global_root")),
            }
        )
        if prev_row is None:
            complete = prev_id is None and prev_hash is None
            break
        row = prev_row

    failures.extend(problems)
    if truncated:
        # A chain longer than the cap is a bounded, still-usable report
        # about its newest entries: the truncation is flagged and the
        # verdict fails, without pretending the walked part is complete.
        warnings.append(FAIL_TRUNCATED)
    section: dict[str, Any] = {
        "status": STATUS_FAILED if problems else STATUS_OK,
        "length": len(rows),
        "complete": complete and not truncated,
        "truncated": truncated,
        "head_entry_id": bytes(rows[0]["entry_id"]).hex(),
        "first_entry_id": bytes(rows[-1]["entry_id"]).hex() if complete and not truncated else None,
        "signatures_valid": all(item["signature_valid"] for item in described),
        "links_valid": all(item["link_valid"] is not False for item in described),
    }
    # ``include_entries`` is applied by the caller (see
    # ``verify_memory_lineage``); the chain walk always describes entries
    # so the trust section can name them.
    section["entries"] = described
    return section, rows


# ---------- merkle ----------


async def _check_merkle(
    backend: Any,
    tx: Any,
    rows: list[dict[str, Any]],
    failures: list[str],
    warnings: list[str],
    trusted_root_pubkey: bytes | None,
) -> dict[str, Any]:
    if not rows:
        return {"status": STATUS_NOT_APPLICABLE, "sealed_entries": 0, "unsealed_entries": 0, "windows": []}
    repo = backend.audit_chain
    by_root: dict[bytes, list[dict[str, Any]]] = {}
    unsealed = 0
    for row in rows:
        root = row.get("global_root")
        if root is None:
            unsealed += 1
        else:
            by_root.setdefault(bytes(root), []).append(row)
    if unsealed:
        warnings.append(WARN_UNSEALED)

    problems: list[str] = []
    windows: list[dict[str, Any]] = []
    for root, members in by_root.items():
        window_rows = await repo.list_window_entries(tx, root)
        leaves = [merkle_leaf(bytes(item["entry_id"]), bytes(item["signature"])) for item in window_rows]
        proofs = {index: merkle_proof(leaves, index) for index in range(len(leaves))}
        root_matches = bool(leaves) and constant_time_eq(merkle_root(leaves), root)
        if not root_matches:
            problems.append(FAIL_WINDOW_ROOT)
        positions = {bytes(item["entry_id"]): index for index, item in enumerate(window_rows)}
        included: list[dict[str, Any]] = []
        for member in members:
            entry_id = bytes(member["entry_id"])
            index = positions.get(entry_id)
            if index is None:
                problems.append(FAIL_NOT_IN_WINDOW)
                included.append({"entry_id": entry_id.hex(), "leaf_index": None, "inclusion_valid": False})
                continue
            # The leaf is rebuilt from the CHAIN row (the entry the chain
            # walk verified), not from the window listing, so a window that
            # lists a different signature for this entry does not pass.
            leaf = merkle_leaf(entry_id, bytes(member["signature"]))
            inclusion_valid = verify_inclusion(leaf, proofs[index], root)
            if not inclusion_valid:
                problems.append(FAIL_INCLUSION)
            included.append({"entry_id": entry_id.hex(), "leaf_index": index, "inclusion_valid": inclusion_valid})

        record = await repo.get_audit_root(tx, root)
        root_signature_valid: bool | None = None
        signer: str | None = None
        signer_is_trusted: bool | None = None
        sealed_at: str | None = None
        if record is None:
            problems.append(FAIL_ROOT_MISSING)
        else:
            signer_bytes = bytes(record["signer_pubkey"])
            signer = base64.b64encode(signer_bytes).decode("ascii")
            sealed_at = _iso(record.get("sealed_at"))
            root_signature_valid = _root_signature_ok(signer_bytes, bytes(record["root_signature"]), root)
            if not root_signature_valid:
                problems.append(FAIL_ROOT_SIGNATURE)
            if trusted_root_pubkey is None:
                warnings.append(WARN_ROOT_KEY_UNKNOWN)
            else:
                signer_is_trusted = constant_time_eq(signer_bytes, bytes(trusted_root_pubkey))
                if not signer_is_trusted:
                    # A window sealed by a key the deployment no longer
                    # trusts is not evidence for this lineage.
                    problems.append(FAIL_FOREIGN_ROOT)
        windows.append(
            {
                "global_root": root.hex(),
                "window_size": len(window_rows),
                "root_matches": root_matches,
                "root_signature_valid": root_signature_valid,
                "signer_pubkey": signer,
                "signer_is_current_root_key": signer_is_trusted,
                "sealed_at": sealed_at,
                "entries": included,
            }
        )

    failures.extend(problems)
    if problems:
        status = STATUS_FAILED
    elif not by_root:
        status = STATUS_PENDING
    else:
        status = STATUS_OK
    return {
        "status": status,
        "sealed_entries": len(rows) - unsealed,
        "unsealed_entries": unsealed,
        "windows": windows,
    }


def _root_signature_ok(signer: bytes, signature: bytes, root: bytes) -> bool:
    try:
        Ed25519PublicKey.from_public_bytes(signer).verify(signature, root)
        return True
    except (InvalidSignature, ValueError):
        return False


# ---------- current state and origin ----------


async def _check_state_and_origin(
    tx: Any,
    memory_id: str,
    rows: list[dict[str, Any]],
    failures: list[str],
    warnings: list[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    from mnemos.domain.memory_origin import ORIGIN_METADATA_KEY, OriginValidationError, validate_origin

    snapshot = await _read_row(tx, memory_id)
    metadata = snapshot.get("metadata") if snapshot is not None else None
    raw_origin = metadata.get(ORIGIN_METADATA_KEY) if isinstance(metadata, Mapping) else None

    head = rows[0] if rows else None
    head_signed = head.get("_signed") if head is not None else None
    matches: bool | None = None
    if snapshot is not None and head is not None and head_signed is not None:
        matches = _row_matches_payload(
            memory_id,
            snapshot,
            head_signed.payload_version,
            bytes(head["payload_hash"]),
            actor=head_signed.actor,
        )
    state: dict[str, Any] = {
        "status": "not_checked" if matches is None else ("matches_head" if matches else "differs_from_head"),
        "head_op": head["op"] if head is not None else None,
        "payload_version": head_signed.payload_version if head_signed is not None else None,
    }
    if matches is False:
        # The chain itself may be intact (every signature verifies, every
        # link holds) while the row no longer hashes to the head payload:
        # the row was edited — content or permission mode — without a new
        # audit entry. The signature is valid but it no longer covers the
        # row as stored, so the lineage fails.
        failures.append(FAIL_STATE_DIFFERS)
        # Kept as a warning too, so readers written before this failure
        # existed still see the state difference where they looked.
        warnings.append(WARN_STATE_DIFFERS)

    if raw_origin is None:
        return state, {"status": STATUS_ABSENT, "origin": None, "signed": None}
    try:
        origin = validate_origin(raw_origin)
    except OriginValidationError:
        failures.append(FAIL_ORIGIN_INVALID)
        return state, {"status": STATUS_FAILED, "origin": None, "signed": False}
    if matches is not True:
        # The origin is stored, but no verified signature covers the row
        # as it is now, so nothing attests it.
        failures.append(FAIL_ORIGIN_UNSIGNED)
        return state, {"status": STATUS_FAILED, "origin": origin, "signed": False}
    return state, {
        "status": STATUS_OK,
        "origin": origin,
        "signed": True,
        "signed_by_entry_id": bytes(head["entry_id"]).hex(),
    }


async def _read_row(tx: Any, memory_id: str) -> dict[str, Any] | None:
    """The signed fields of the row as stored now, without locking it."""
    from mnemos.persistence.worker_lifecycle import _await

    row = await fetch_audit_snapshot(tx, memory_id, lock=False)
    if row is None:
        return None
    values = dict(row)
    for name in ("content", "metadata", "embedding"):
        value = values.get(name)
        if hasattr(value, "read"):
            values[name] = await _await(value.read())
    metadata = values.get("metadata")
    if isinstance(metadata, (bytes, bytearray)):
        metadata = bytes(metadata).decode("utf-8")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata) if metadata.strip() else {}
        except ValueError:
            metadata = None
    values["metadata"] = metadata
    if values.get("embedding") is not None:
        values["embedding_text"] = await fetch_vector_text(tx, memory_id)
    return values


def _row_matches_payload(
    memory_id: str,
    values: Mapping[str, Any],
    payload_version: int,
    expected: bytes,
    *,
    actor: str = "",
) -> bool:
    """Whether the stored row hashes to ``expected`` under the head's payload version.

    Writers sign either with or without the vector (a row is often signed
    before its embedding is computed), so both are tried, as is the shorter
    text form of the vector that earlier versions signed. The memory row
    carries no actor: a version 3 head's hash is rebuilt with the actor the
    head entry itself signed (``actor``), never with a guess.
    """
    metadata = values.get("metadata")
    if metadata is not None and not isinstance(metadata, Mapping):
        return False
    access: dict[str, Any] = {}
    if payload_version != PAYLOAD_VERSION_CONTENT:
        access = {name: values.get(name) for name in ACCESS_FIELDS}
    embeddings: list[bytes | None] = [None]
    for name in ("embedding", "embedding_text"):
        try:
            stored = normalize_embedding(values.get(name))
        except (ValueError, TypeError):
            stored = None
        if stored is not None and stored not in embeddings:
            embeddings.append(stored)
    if payload_version == PAYLOAD_VERSION_ACTOR:
        access["actor"] = actor
    for embedding in embeddings:
        try:
            candidate = canonical_payload_hash(
                memory_id=memory_id,
                content=values.get("content") or "",
                category=values.get("category") or "",
                subcategory=values.get("subcategory"),
                metadata=metadata,
                embedding=embedding,
                payload_version=payload_version,
                **access,
            )
        except (ValueError, TypeError):
            return False
        if constant_time_eq(candidate, expected):
            return True
    return False


# ---------- versions ----------


async def _check_versions(
    backend: Any,
    tx: Any,
    memory_id: str,
    visibility: Any,
    failures: list[str],
    warnings: list[str],
) -> dict[str, Any]:
    rows = await backend.memory_versions.list_memory_versions(tx, memory_id, LINEAGE_BRANCH, visibility)
    numbers = sorted(int(dict(row)["version_num"]) for row in rows)
    if not numbers:
        return {"status": STATUS_ABSENT, "branch": LINEAGE_BRANCH, "count": 0, "first": None, "last": None, "gaps": []}
    present = set(numbers)
    gaps = [number for number in range(numbers[0], numbers[-1] + 1) if number not in present]
    counts: dict[int, int] = {}
    duplicates: list[int] = []
    for number in numbers:
        counts[number] = counts.get(number, 0) + 1
        if counts[number] == 2:
            duplicates.append(number)
    duplicates.sort()
    if gaps or duplicates:
        failures.append(FAIL_VERSION_GAP)
    if numbers[0] != 1:
        warnings.append(WARN_VERSIONS_START_LATE)
    return {
        "status": STATUS_FAILED if (gaps or duplicates) else STATUS_OK,
        "branch": LINEAGE_BRANCH,
        "count": len(numbers),
        "first": numbers[0],
        "last": numbers[-1],
        "gaps": gaps[:100],
        "duplicates": duplicates[:100],
    }


# ---------- trust ----------


def _trust_section(
    rows: list[dict[str, Any]],
    merkle: dict[str, Any],
) -> dict[str, Any]:
    """Which keys the report compared, and what the comparison said.

    The chain check already fails the report for an untrusted writer or
    a foreign root key; this section names the verdict per key so an
    operator can see at a glance what was compared. ``checked`` is false
    only when the deployment supplied no trusted material at all for
    that key kind; it is never a pass.
    """
    writers: list[dict[str, Any]] = []
    for row in rows:
        checked = bool(row.get("_writer_checked"))
        writers.append(
            {
                "writer_id": str(row.get("writer_id")),
                "entry_id": bytes(row["entry_id"]).hex(),
                "trusted": row.get("_writer_trusted"),
                "checked": checked,
            }
        )
    roots: list[dict[str, Any]] = []
    for window in merkle.get("windows", []):
        roots.append(
            {
                "global_root": window["global_root"],
                "signer_pubkey": window["signer_pubkey"],
                "signer_is_current_root_key": window["signer_is_current_root_key"],
                "checked": window["signer_is_current_root_key"] is not None,
            }
        )
    writer_checked_items = [item for item in writers if item["checked"]]
    root_checked_items = [item for item in roots if item["checked"]]
    writer_ok = all(item["trusted"] is True for item in writer_checked_items)
    root_ok = all(item["signer_is_current_root_key"] is True for item in root_checked_items)
    unchecked = len(writer_checked_items) != len(writers) or len(root_checked_items) != len(roots)
    if not rows and not roots:
        status = STATUS_ABSENT
    elif not (writer_ok and root_ok):
        status = STATUS_FAILED
    elif unchecked:
        status = STATUS_PENDING
    else:
        status = STATUS_OK
    return {"status": status, "writers": writers, "seal_signers": roots}
