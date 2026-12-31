"""Compiled records and their signed history in a complete bundle.

A ``full`` export carries the compiled records of the exported namespaces
(header, claims, provenance) and, for each, the signed history the store
kept for it. A restore writes a record only after checking it:

* the bundle's history for the record is well formed: every entry's
  signature verifies, the entries link, each stored payload matches the
  digest its entry signed, and the newest entry is a write of exactly this
  record (namespace, slug, revision, content hash and provenance);
* that history is complete and was signed by this deployment's own
  compiled-record writer key, unless the operator states that an unattested
  record is acceptable;
* every source memory the record cites is live in the target store and may be
  served from it.

The lifecycle state comes from the signed history. An unconfirmed state
restores as a candidate. A servable state also requires a signed snapshot
showing no stale marker and matching source rows in the target. Otherwise
the record stays stale until refreshed.
A record whose fields do not produce the content hash its history names has
nothing vouching for it: if the operator accepts it, it is stored as a
candidate under the hash of the fields as they are.

The restored record is written through the ordinary compiled-record write
path, so the target store's own history records the restore. The history
carried in the bundle is evidence: it is verified and counted, and never
written into the target's signed history.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Collection, Iterable, Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import Any

from mnemos.core.json_depth import load_stored_json
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.persistence.base import (
    COMPILED_AUDIT_EVENT_RECORD_MUTATION,
    COMPILED_RECORD_STATES,
    memory_id_audit_key,
)
from mnemos.persistence.pinakes_compiled_audit import canonical_json_bytes, provenance_digest, record_chain_key

logger = logging.getLogger(__name__)

RECORDS_SIDECAR = "compiled_records.jsonl"
AUDIT_SIDECAR = "compiled_audit.jsonl"
PAGE_SIZE = 200
#: Upper bound on the history entries exported for one record.
MAX_CHAIN_ENTRIES = 5000
#: Events that write a record; a history's newest entry must be one of them.
_WRITE_EVENTS = frozenset({COMPILED_AUDIT_EVENT_RECORD_MUTATION, "pinakes.record.refresh"})
#: The state given to a restored record whose history states none.
UNSERVED_STATE = "candidate"
#: The state given to a restored record that has to be refreshed before it is served.
STALE_STATE = "stale"

_BYTE_FIELDS = (
    "entry_id",
    "memory_id",
    "prev_entry_id",
    "prev_entry_hash",
    "payload_hash",
    "writer_pubkey",
    "signature",
    "global_root",
)
_RECORD_FIELDS = (
    "namespace",
    "slug",
    "subject",
    "gist",
    "body",
    "entities",
    "valid_from",
    "valid_until",
    "confidence",
    "state",
    "stale_at",
    "revision",
    "content_hash",
    "permission",
    "compiler_version",
    "compiled_at",
    "updated_at",
)
_CLAIM_FIELDS = (
    "claim_index",
    "claim_text",
    "source_memory_ids",
    "quote",
    "source_span",
    "quote_hash",
    "source_hashes",
)
_SOURCE_FIELDS = ("source_memory_id", "source_version", "content_hash", "permission", "vault_state", "compiled_at")


chain_key = record_chain_key


def _chain_keys(namespace: str, slug: str) -> list[str]:
    """The key a record's history is under now, then the unescaped older form."""
    return list(dict.fromkeys((chain_key(namespace, slug), f"pinakes/{namespace}/{slug}")))


def _plain(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, Mapping):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


def _pick(row: Any, fields: Sequence[str]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for field in fields:
        try:
            value = row[field]
        except (KeyError, IndexError, TypeError):
            continue
        out[field] = _plain(value)
    return out


def _records_repo(backend: Any) -> Any:
    try:
        return getattr(backend, "pinakes_records", None)
    except Exception:  # a backend without the compiled-record store
        return None


async def _chain_entries(
    backend: Any, repo: Any, key: str, record: Mapping[str, Any]
) -> tuple[list[dict[str, Any]], bool]:
    """The signed history of ``key`` up to the exported state, oldest first.

    The history is read after the export's snapshot, so entries newer than the
    exported record (same content hash and revision) are left off: what is
    written is the history as it stood when the record was read. Returns the
    entries and whether the walk was cut at the size bound.

    The older key form can be shared by two records. A history that names any
    other record is not exported at all: the record then travels without one.
    """
    chain = getattr(backend, "audit_chain", None)
    if chain is None:
        return [], False
    fetch_payload = getattr(repo, "fetch_audit_payload", None)
    entries: list[dict[str, Any]] = []
    async with backend.transactional() as tx:
        row = await chain.get_latest_audit_entry(tx, memory_id_audit_key(key))
        walked = 0
        while row is not None and walked < MAX_CHAIN_ENTRIES:
            walked += 1
            entry = {field: _plain(row.get(field)) for field in _BYTE_FIELDS}
            entry.update(
                op=row.get("op"),
                writer_id=row.get("writer_id"),
                signed_at=_plain(row.get("signed_at")),
                actor=row.get("actor"),
                global_seq=_plain(row.get("global_seq")),
            )
            entry["payload"] = await fetch_payload(tx, entry["entry_id"]) if fetch_payload is not None else None
            if entries or _describes(entry["payload"], record):
                if not _names_record(entry["payload"], record):
                    return [], False
                entries.append(entry)
            previous = row.get("prev_entry_id")
            row = await chain.get_audit_entry_by_id(tx, bytes(previous)) if previous else None
    entries.reverse()
    return entries, row is not None


def _decoded(payload: Any) -> Mapping[str, Any]:
    if not isinstance(payload, Mapping):
        try:
            payload = load_stored_json(payload)
        except (TypeError, ValueError):
            return {}
    return payload if isinstance(payload, Mapping) else {}


def _names_record(payload: Any, record: Mapping[str, Any]) -> bool:
    """Whether a history payload (text or decoded) is about ``record``, in any revision."""
    payload = _decoded(payload)
    return payload.get("namespace") == record.get("namespace") and payload.get("slug") == record.get("slug")


def _describes(payload: Any, record: Mapping[str, Any]) -> bool:
    """Whether a history payload (text or decoded) is a write of exactly ``record``."""
    payload = _decoded(payload)
    revision = record.get("revision")
    return (
        isinstance(payload.get("event"), str)
        and payload["event"] in _WRITE_EVENTS
        and _names_record(payload, record)
        and bool(record.get("content_hash"))
        and payload.get("content_hash") == record.get("content_hash")
        and type(revision) is int
        and type(payload.get("revision")) is int
        and payload["revision"] == revision
    )


def _provenance_agrees(payload: Mapping[str, Any], sources: Sequence[Mapping[str, Any]]) -> tuple[bool, bool]:
    """``(agrees, complete)`` for the signed provenance against the bundle's.

    A payload with a provenance digest settles every field of every source.
    One without it (an older history) settles the count and, for the sources
    it lists, their ids and content hashes; versions, permissions and vault
    states are then not vouched for.
    """
    stated = payload.get("provenance_digest")
    if stated is not None:
        try:
            agrees = stated == provenance_digest(sources)
        except (TypeError, ValueError, AttributeError, KeyError):
            agrees = False
        return agrees, agrees
    listed = payload.get("source_ids")
    if not isinstance(listed, list) or not all(isinstance(name, str) for name in listed):
        return False, False
    if payload.get("source_count") != len(sources):
        return False, False
    hashes = {str(source["source_memory_id"]): source.get("content_hash") or "" for source in sources}
    if len(hashes) != len(sources) or not set(listed) <= set(hashes):
        return False, False
    if len(listed) != len(sources):
        # The list was cut at its bound, so some sources are not vouched for.
        return False, False
    try:
        signed = {str(name): digest for name, digest in payload.get("source_hashes") or ()}
    except (TypeError, ValueError):
        return False, False
    return all(signed.get(name, "") == digest for name, digest in hashes.items()), False


def _sidecar_target(sidecar_dir: Path, name: str) -> Path:
    """``name`` in the bundle's own sidecar directory, never through a link."""
    if sidecar_dir.is_symlink():
        raise ValueError(f"sidecar directory is a link: {sidecar_dir}")
    return sidecar_dir / name


def _served(vault_state: Any) -> bool:
    """The reader's own rule for a source's vault state."""
    from mnemos.domain.pinakes.tiered_read import is_source_served

    return is_source_served({"vault_state": vault_state})


def source_is_protected(row: Any, designated: bool) -> bool:
    from mnemos.persistence.pinakes_source_impact import source_snapshot

    snapshot = source_snapshot(row)
    return designated or snapshot is None or not _served(snapshot[3])


async def _protected_sources(
    backend: Any, tx: Any, sources: Sequence[Mapping[str, Any]], claims: Sequence[Mapping[str, Any]]
) -> set[str]:
    """The record's vault sources, as recorded or as stored now.

    A source that cannot be read cannot be shown to be open, so it counts as
    protected.
    """
    from mnemos.domain.portability.archives import read_protected_memories
    protected = {str(source["source_memory_id"]) for source in sources if not _served(source.get("vault_state"))}
    ids = {str(source["source_memory_id"]) for source in sources}
    ids |= {str(item) for claim in claims for item in (claim.get("source_memory_ids") or ())}
    checked = await read_protected_memories(backend, tx, ids - protected)
    return protected | {mid for mid, (row, designated) in checked.items() if source_is_protected(row, designated)}


async def export_compiled_records(
    backend: Any, namespaces: Iterable[str], sidecar_dir: Path, *, include_vault: bool = False
) -> dict[str, dict[str, Any]]:
    """Write the compiled-record sidecar; returns its manifest block.

    A record compiled from vault memories quotes them, so it is carried only
    with ``include_vault`` (a complete, unredacted backup). Records left out
    are counted under ``protected_omitted``.
    """
    from mnemos.portability.charon import _private_export_open

    repo = _records_repo(backend)
    if repo is None:
        return {}
    keypair = _local_keypair()
    records = 0
    omitted = 0
    records_path = _sidecar_target(sidecar_dir, RECORDS_SIDECAR)
    sidecar_dir.mkdir(parents=True, exist_ok=True)
    wanted = {str(item) for item in namespaces if item and (include_vault or item != VAULT_NAMESPACE)}
    with _private_export_open(records_path, encoding="utf-8") as record_file:
        for namespace in sorted(wanted):
            after: str | None = None
            while True:
                async with backend.transactional() as tx:
                    page = await repo.list_records(tx, namespace=namespace, limit=PAGE_SIZE, after_slug=after)
                    for row in page:
                        slug = str(row["slug"])
                        sources = [
                            _pick(source, _SOURCE_FIELDS)
                            for source in await repo.list_record_sources(tx, namespace=namespace, slug=slug)
                        ]
                        claims = [
                            _pick(claim, _CLAIM_FIELDS)
                            for claim in await repo.list_claims(tx, namespace=namespace, slug=slug)
                        ]
                        protected = await _protected_sources(backend, tx, sources, claims)
                        if protected and not include_vault:
                            omitted += 1
                            continue
                        line: dict[str, Any] = {
                            "record": _pick(row, _RECORD_FIELDS),
                            "claims": claims,
                            "sources": sources,
                            # A cited row can be outside this export's namespace.
                            # Keep its current designation apart from the signed
                            # provenance recorded at compilation.
                            "protected_source_ids": sorted(protected),
                        }
                        # Source changes can stamp stale_at independently of the
                        # record's write history. Sign the snapshot while reading it.
                        if keypair is not None and "stale_at" in line["record"]:
                            line["freshness_signature"] = keypair[0].sign(_freshness_bytes(line)).hex()
                        record_file.write(json.dumps(line, ensure_ascii=False) + "\n")
                        records += 1
                if len(page) < PAGE_SIZE:
                    break
                after = str(page[-1]["slug"])
    if not records and not omitted:
        records_path.unlink(missing_ok=True)
        return {}
    block: dict[str, Any] = {"path": f"_sidecars/{RECORDS_SIDECAR}", "count": records, "truncated": False}
    if omitted:
        block["protected_omitted"] = omitted
    return {"compiled_records": block}


async def export_compiled_audit(backend: Any, sidecar_dir: Path) -> dict[str, dict[str, Any]]:
    """Write the signed history of the exported records; returns its manifest block.

    Runs on ordinary transactions, after the export's read snapshot: reading
    the head of a history takes a row lock on some engines.
    """
    from mnemos.portability.charon import _private_export_open

    repo = _records_repo(backend)
    records_path = _sidecar_target(sidecar_dir, RECORDS_SIDECAR)
    if repo is None or not records_path.exists():
        return {}
    chains = 0
    cut = False
    audit_path = _sidecar_target(sidecar_dir, AUDIT_SIDECAR)
    with (
        records_path.open(encoding="utf-8") as record_file,
        _private_export_open(audit_path, encoding="utf-8") as audit_file,
    ):
        for text in record_file:
            if not text.strip():
                continue
            record = json.loads(text)["record"]
            for key in _chain_keys(record["namespace"], record["slug"]):
                entries, truncated = await _chain_entries(backend, repo, key, record)
                if not entries:
                    continue
                cut = cut or truncated
                line = {"key": key, "entries": entries, **({"truncated": True} if truncated else {})}
                audit_file.write(json.dumps(line, ensure_ascii=False) + "\n")
                chains += 1
                break
    if not chains:
        audit_path.unlink(missing_ok=True)
        return {}
    return {"compiled_audit": {"path": f"_sidecars/{AUDIT_SIDECAR}", "count": chains, "truncated": cut}}


def _unhex(value: Any) -> bytes | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("Expected hexadecimal text")
    return bytes.fromhex(value)


def verify_chain(entries: Sequence[Mapping[str, Any]], key: str) -> tuple[bool, bytes | None, dict[str, Any] | None]:
    """Check one exported history.

    Returns ``(ok, signer, newest payload)``: ``signer`` is the public key
    every entry was signed with (``None`` when they differ or nothing
    verifies).
    """
    from mnemos.audit.route_helper import verified_audit_entry_from_row
    from mnemos.audit.writer import latest_hash

    expected_key = memory_id_audit_key(key)
    previous_id: bytes | None = None
    previous_hash: bytes | None = None
    signer: bytes | None = None
    newest: dict[str, Any] | None = None
    if not isinstance(entries, (list, tuple)) or not entries or len(entries) > MAX_CHAIN_ENTRIES:
        return False, None, None
    try:
        for position, item in enumerate(entries):
            if not isinstance(item, Mapping):
                return False, None, None
            if not all(isinstance(item.get(name), str) for name in ("op", "writer_id", "signed_at", "payload")):
                return False, None, None
            row = {field: _unhex(item.get(field)) for field in _BYTE_FIELDS}
            row.update(
                op=item.get("op"),
                writer_id=item.get("writer_id"),
                signed_at=item.get("signed_at"),
                actor=item.get("actor"),
            )
            if row["memory_id"] != expected_key or not all(
                row[name] for name in ("entry_id", "payload_hash", "signature", "writer_pubkey")
            ):
                return False, None, None
            # A cut history starts mid-chain (see ``has_origin``); from its
            # second entry on, every link is checked.
            if position and (row["prev_entry_id"] != previous_id or row["prev_entry_hash"] != previous_hash):
                return False, None, None
            entry = verified_audit_entry_from_row(row)
            if entry is None:
                return False, None, None
            payload_text = item["payload"]
            if hashlib.sha256(payload_text.encode("utf-8")).digest() != row["payload_hash"]:
                return False, None, None
            if signer is not None and signer != row["writer_pubkey"]:
                return False, None, None
            signer = row["writer_pubkey"]
            previous_id = row["entry_id"]
            previous_hash = latest_hash(entry, row["signature"])
            payload = load_stored_json(payload_text)
            if not isinstance(payload, dict) or (newest is not None and not _names_record(payload, newest)):
                return False, None, None
            newest = payload
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        return False, None, None
    return True, signer, newest


def has_origin(entries: Sequence[Mapping[str, Any]]) -> bool:
    """Whether an exported history starts at its first entry."""
    return bool(entries) and not entries[0].get("prev_entry_id") and not entries[0].get("prev_entry_hash")


def _local_keypair() -> tuple[Any, bytes] | None:
    from mnemos.audit.crypto import derive_writer_keypair
    from mnemos.persistence import pinakes_compiled_audit as audit

    try:
        secret = audit._require_session_secret()
    except Exception:
        return None
    return derive_writer_keypair(secret, audit.COMPILED_AUDIT_WRITER_ID)


def local_signer() -> bytes | None:
    """This deployment's compiled-record writer key, when one is configured."""
    pair = _local_keypair()
    return pair[1] if pair else None


def _freshness_bytes(line: Mapping[str, Any]) -> bytes:
    """Bind the exported stale marker to this record revision and its sources."""
    record = line["record"]
    fields = ("namespace", "slug", "revision", "content_hash", "state", "stale_at", "compiled_at", "updated_at")
    snapshot = {name: record.get(name) for name in fields}
    snapshot["provenance_digest"] = provenance_digest(line["sources"])
    if "protected_source_ids" in line:
        snapshot["protected_source_ids"] = line["protected_source_ids"]
    return b"mnemos.mif.compiled-freshness.v1\x00" + canonical_json_bytes(snapshot)


def _verified_snapshot(line: Mapping[str, Any], signer: bytes | None) -> bool:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

    signature = line.get("freshness_signature")
    if signer is None or "stale_at" not in line["record"]:
        return False
    if not isinstance(signature, str) or len(signature) != 128:
        return False
    try:
        Ed25519PublicKey.from_public_bytes(signer).verify(bytes.fromhex(signature), _freshness_bytes(line))
    except (TypeError, ValueError, OverflowError, InvalidSignature):
        return False
    return True


def _claims_in_order(claims: Sequence[Any]) -> list[Mapping[str, Any]] | None:
    """The claims by their index, or ``None`` unless the indexes are exactly 0..n-1."""
    if not all(isinstance(claim, Mapping) and type(claim.get("claim_index")) is int for claim in claims):
        return None
    ordered = sorted(claims, key=lambda claim: claim["claim_index"])
    if [claim["claim_index"] for claim in ordered] != list(range(len(ordered))):
        return None
    return ordered


def _citations_problem(line: Mapping[str, Any]) -> bool:
    """Whether the provenance rows and the claims' citations disagree."""
    hashes = {str(source["source_memory_id"]): source.get("content_hash") or None for source in line["sources"]}
    if len(hashes) != len(line["sources"]):
        return True
    for claim in line["claims"]:
        ids, stated = claim.get("source_memory_ids"), claim.get("source_hashes")
        if stated is None:
            stated = []
        if not isinstance(ids, list) or not isinstance(stated, list) or not ids:
            return True
        if not all(isinstance(item, str) and item in hashes for item in ids):
            return True
        if stated and (len(stated) != len(ids) or not all(_text_or_none(item) for item in stated)):
            return True
        if any(digest and hashes[item] and digest != hashes[item] for item, digest in zip(ids, stated)):
            return True
    return False


def _text_or_none(value: Any) -> bool:
    return value is None or isinstance(value, str)


def _canonical_time(value: Any) -> str | None:
    """A stored time as one UTC instant; a time without an offset is UTC."""
    if value in (None, ""):
        return None
    if not isinstance(value, str):
        raise ValueError("a stored time is not text")
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    moment = moment.replace(tzinfo=timezone.utc) if moment.tzinfo is None else moment.astimezone(timezone.utc)
    return moment.isoformat()


def _fields_problem(line: Mapping[str, Any]) -> bool:
    """Whether a field is not of the kind the store keeps for it.

    What is verified against the content hash and what is written must be the
    same value, so nothing is left for a column to convert.
    """
    record = line["record"]
    if not all(_text_or_none(record.get(name)) for name in ("subject", "gist", "body")):
        return True
    entities = record.get("entities")
    if entities is not None and not (isinstance(entities, list) and all(isinstance(item, str) for item in entities)):
        return True
    if record.get("permission") is not None and not isinstance(record["permission"], Mapping):
        return True
    confidence = record.get("confidence")
    if confidence is not None and (type(confidence) not in (int, float) or not 0 <= confidence <= 1):
        return True
    if not _text_or_none(record.get("compiler_version")):
        return True
    if any(not claim.get("claim_text") for claim in line["claims"]):
        return True
    try:
        for name in ("valid_from", "valid_until", "stale_at", "compiled_at"):
            _canonical_time(record.get(name))
    except (ValueError, OverflowError):
        return True
    return not all(
        _text_or_none(claim.get(name))
        for claim in line["claims"]
        for name in ("claim_text", "quote", "source_span", "quote_hash")
    )


def _shape_problem(line: Any) -> str | None:
    if not isinstance(line, Mapping) or not isinstance(line.get("record"), Mapping):
        return "malformed"
    record = line["record"]
    namespace, slug = record.get("namespace"), record.get("slug")
    if not isinstance(namespace, str) or not namespace or not isinstance(slug, str) or not slug:
        return "malformed"
    if namespace == VAULT_NAMESPACE:
        # The record store excludes this namespace even on a vault restore.
        return "vault"
    if not isinstance(record.get("state"), str) or record["state"] not in COMPILED_RECORD_STATES:
        return "malformed"
    if not isinstance(record.get("content_hash"), str) or not record["content_hash"]:
        return "malformed"
    if not isinstance(line.get("claims"), list) or not isinstance(line.get("sources"), list):
        return "malformed"
    for source in line["sources"]:
        if not isinstance(source, Mapping) or not isinstance(source.get("source_memory_id"), str):
            return "malformed"
        if not source["source_memory_id"].strip():
            return "malformed"
        if source.get("source_version") is not None and type(source["source_version"]) is not int:
            return "malformed"
        if not all(_text_or_none(source.get(name)) for name in ("content_hash", "vault_state")):
            return "malformed"
        if source.get("permission") is not None and not isinstance(source["permission"], Mapping):
            return "malformed"
    if _claims_in_order(line["claims"]) is None or _citations_problem(line) or _fields_problem(line):
        return "malformed"
    protected = line.get("protected_source_ids", [])
    if not isinstance(protected, list) or not all(isinstance(mid, str) for mid in protected):
        return "malformed"
    if protected and not set(protected) <= _source_ids(line):
        return "malformed"
    return None


def _source_ids(line: Mapping[str, Any]) -> set[str]:
    return {source["source_memory_id"] for source in line["sources"]} | {
        mid for claim in line["claims"] for mid in (claim.get("source_memory_ids") or ())
    }


def bundle_source_ids(lines: Sequence[Any]) -> set[str]:
    """Identities a compiled restore can read or attach to."""
    return {mid for line in lines if _shape_problem(line) is None for mid in _source_ids(line)}


def _time_forms(value: Any) -> list[Any]:
    """The renderings a stored time may have had when its record was hashed.

    All but the value itself describe its UTC instant, which is what a restore
    stores, so no other instant can be verified in its place.
    """
    if value in (None, ""):
        return [None]
    forms = [str(value)]
    try:
        stated = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        moment = datetime.fromisoformat(str(_canonical_time(value)))
    except (ValueError, OverflowError):
        return forms
    for item in (stated, moment, moment.replace(tzinfo=None)):
        forms += [str(item), item.isoformat()]
    forms.append(moment.isoformat().replace("+00:00", "Z"))
    return list(dict.fromkeys(forms))


def _text_forms(value: Any) -> list[Any]:
    """An absent tier text may have been hashed as empty, or as none at all."""
    return ["", None] if value in (None, "") else [value]


def _hashable_claims(line: Mapping[str, Any]) -> list[Any]:
    from types import SimpleNamespace

    return [
        SimpleNamespace(
            text=claim.get("claim_text"),
            citation=SimpleNamespace(
                source_memory_ids=tuple(claim.get("source_memory_ids") or ()),
                quote=claim.get("quote"),
                source_span=claim.get("source_span"),
                quote_hash=claim.get("quote_hash"),
                source_hashes=tuple(claim.get("source_hashes") or ()),
            ),
        )
        for claim in _claims_in_order(line["claims"]) or []
    ]


def content_digest(line: Mapping[str, Any]) -> str:
    """The content hash of a record's fields as a restore stores them."""
    from mnemos.core.pinakes_rules import record_content_hash

    record = line["record"]
    return record_content_hash(
        subject=record.get("subject"),
        claims=_hashable_claims(line),
        entities=list(record.get("entities") or ()),
        gist=record.get("gist"),
        body=record.get("body"),
        confidence=float(record.get("confidence") if record.get("confidence") is not None else 0.5),
        valid_from=_canonical_time(record.get("valid_from")),
        valid_until=_canonical_time(record.get("valid_until")),
        permission=record.get("permission"),
    )


def content_matches(line: Mapping[str, Any]) -> bool:
    """Whether the record's text, claims and citations hash to its content hash.

    The signed history names a content hash; this ties the fields in the
    bundle to that hash with the compiler's own hash function. The store keeps
    an empty tier as NULL, and some engines read any empty text back as NULL,
    so both renderings are tried.
    """
    from itertools import product

    from mnemos.core.pinakes_rules import record_content_hash

    record = line["record"]
    try:
        claims = _hashable_claims(line)
        # Keep every stated location. Try the exact sequence and at most two
        # historical renderings of absent locations, regardless of claim count.
        absent = [claim.citation for claim in claims if claim.citation.source_span in (None, "")]
        original = tuple(citation.source_span for citation in absent)
        spans = dict.fromkeys((original, ("",) * len(absent), (None,) * len(absent)))
        forms = product(*(_text_forms(record.get(name)) for name in ("subject", "gist", "body")), spans)
        times = list(product(_time_forms(record.get("valid_from")), _time_forms(record.get("valid_until"))))
        for subject, gist, body, locations in forms:
            for citation, location in zip(absent, locations):
                citation.source_span = location
            for valid_from, valid_until in times:
                digest = record_content_hash(
                    subject=subject,
                    claims=claims,
                    entities=list(record.get("entities") or ()),
                    gist=gist,
                    body=body,
                    confidence=float(record.get("confidence") if record.get("confidence") is not None else 0.5),
                    valid_from=valid_from,
                    valid_until=valid_until,
                    permission=record.get("permission"),
                )
                if digest == record["content_hash"]:
                    return True
    except Exception:  # noqa: BLE001 - a row that cannot be hashed does not match
        return False
    return False


async def restore_compiled(
    backend: Any,
    tx: Any,
    lines: Sequence[Any],
    audit_lines: Sequence[Any],
    *,
    live_memory_ids: Any,
    restored_sources: dict[str, bool],
    accept_unattested: bool = False,
    parse_time: Any = None,
    restore_vault: bool = False,
    includes_unredacted_vault: bool = False,
    bundled_memory_ids: Collection[str] = (),
    protected_source_ids: Any = (),
    deleted_source_ids: Any = (),
    source_deletion_scopes: Mapping[str, set[str]] | None = None,
    unscoped_protected_names: set[str] | None = None,
    source_deletion_exceptions: Mapping[str, set[str]] | None = None,
) -> dict[str, int]:
    """Write verified compiled records; returns the counts for the report.

    ``live_memory_ids`` is an awaitable ``(tx, ids) -> set`` naming which of
    ``ids`` are live, undeleted memories in the target. ``restored_sources``
    collects each stored record's checked sources and their protection state.
    A history without its first entry is counted as partial when its line says
    it was cut. Its record needs ``accept_unattested`` and stays unserved.
    """
    from mnemos.domain.pinakes.tiered_read import SERVABLE_STATES
    from mnemos.domain.portability.archives import read_protected_memories
    from mnemos.domain.portability.concept_ids import ConceptIndex, public_deletion_index, record_aliases, record_keys
    from mnemos.persistence.identity_lock import shared_identities
    from mnemos.persistence.pinakes_source_impact import source_snapshot
    from mnemos.portability.mif import concept_urn, foreign_concept_id

    protected_source_ids = set(protected_source_ids)
    deleted_source_ids = set(deleted_source_ids)
    references = protected_source_ids | deleted_source_ids
    scoped_deletions = public_deletion_index((), scopes=source_deletion_scopes)
    if unscoped_protected_names is None:
        unscoped_protected_names = protected_source_ids
    copies: dict[str, set[str]] = {}
    for name in references:
        if name.startswith("mem_mif_"):
            for identity in shared_identities(name):
                copies.setdefault(identity, set()).add(name)

    @lru_cache(maxsize=1)
    def owner_index(owner: str) -> ConceptIndex:
        # A native id can itself be a public URN, and a copy keeps the
        # source key even when its published concept name changes.
        return public_deletion_index(references, owner)

    def source_names(mid: str, row: Mapping[str, Any], owner: str) -> set[str]:
        urn = foreign_concept_id(row.get("metadata")) or concept_urn(mid)
        names = {mid, concept_urn(mid), urn}
        if mid.startswith("mem_mif_"):
            names.update(owner_index(owner).named_by(mid))
        # Either the cited row or the deletion can be a copy. Compare both
        # directions, including copies that kept only the original record key.
        content = str(row.get("content") or "")
        namespace = str(row.get("namespace") or "default")
        aliases = record_aliases(owner, namespace, urn, mid, content)
        names.update(aliases)
        names.update(concept_urn(alias) for alias in aliases)
        if copies:
            for key in record_keys(owner, mid, content):
                names.update(copies.get(f"record:{key}", ()))
            for source in (mid, *aliases):
                for identity in shared_identities(source):
                    names.update(copies.get(identity, ()))
        return names

    counts = {
        "compiled_records_restored": 0,
        "compiled_records_existing": 0,
        "compiled_records_unverified": 0,
        "compiled_records_unattested": 0,
        "compiled_records_content_unmatched": 0,
        "compiled_records_sources_missing": 0,
        "compiled_records_sources_protected": 0,
        "compiled_records_vault_skipped": 0,
        "compiled_records_restored_stale": 0,
        "compiled_records_restored_unserved": 0,
        "compiled_records_malformed": 0,
        "compiled_audit_chains_verified": 0,
        "compiled_audit_chains_partial": 0,
        "compiled_audit_chains_failed": 0,
    }
    repo = _records_repo(backend)
    if repo is None or not lines:
        return {}
    chains: dict[str, Mapping[str, Any]] = {}
    for item in audit_lines:
        if isinstance(item, Mapping) and isinstance(item.get("key"), str):
            key = item["key"]
            # A record must have one unambiguous history.
            chains[key] = item if key not in chains else {}
    own_key = local_signer()
    when = parse_time or (lambda value: value)
    for line in lines:
        problem = _shape_problem(line)
        if problem == "vault":
            counts["compiled_records_vault_skipped"] += 1
            continue
        if problem is not None:
            counts["compiled_records_malformed"] += 1
            continue
        record = line["record"]
        namespace, slug = record["namespace"], record["slug"]
        key = next((name for name in _chain_keys(namespace, slug) if name in chains), None)
        attested = False
        signed_state = None
        sources_attested = False
        if key is not None:
            entries = chains[key].get("entries") or []
            ok, signer, newest = verify_chain(entries, key)
            partial = ok and not has_origin(entries)
            agrees, sources_attested = (
                _provenance_agrees(newest, line["sources"]) if ok and newest is not None else (False, False)
            )
            if (
                not ok
                or newest is None
                or entries[-1].get("op") not in ("create", "update")
                or not _describes(newest, record)
                or newest.get("compiler_version", "") != (record.get("compiler_version") or "")
                or not agrees
                or (partial and chains[key].get("truncated") is not True)
            ):
                counts["compiled_audit_chains_failed"] += 1
                counts["compiled_records_unverified"] += 1
                continue
            counts["compiled_audit_chains_partial" if partial else "compiled_audit_chains_verified"] += 1
            attested = own_key is not None and signer == own_key and not partial
            if attested:
                signed_state = newest.get("state")
            sources_attested = sources_attested and attested
        content_hash = record["content_hash"]
        if not content_matches(line):
            # The history vouches for a content hash these fields do not
            # produce, so nothing ties them to it.
            counts["compiled_records_content_unmatched"] += 1
            attested = False
            signed_state = None
            sources_attested = False
            content_hash = content_digest(line)
        if not attested and not accept_unattested:
            counts["compiled_records_unattested"] += 1
            continue
        # The times are stored as UTC instants. A hash computed from another
        # spelling of them would not match the next backup of this store.
        stored_times = {name: _canonical_time(record.get(name)) for name in ("valid_from", "valid_until")}
        stored_line = {**line, "record": {**record, **stored_times}}
        if not content_matches(stored_line):
            content_hash = content_digest(stored_line)
        if await repo.get_revision(tx, namespace=namespace, slug=slug) is not None:
            counts["compiled_records_existing"] += 1
            continue
        wanted = _source_ids(line)
        # The backup's own designation counts whatever the target now holds.
        # A compiled source can be absent from the concept files. Check its
        # public name directly as well as any identities resolved by the reader.
        checked = await read_protected_memories(backend, tx, wanted)
        recorded_owners = {}
        if sources_attested:
            for source in line["sources"]:
                permission = _decoded(source.get("permission"))
                owner = permission.get("owner_id")
                if isinstance(owner, str) and owner:
                    recorded_owners[source["source_memory_id"]] = owner
        snapshot_verified = _verified_snapshot(line, own_key)
        designated = set(line.get("protected_source_ids", ()))
        needs_designations = includes_unredacted_vault or any(mid not in bundled_memory_ids for mid in wanted)
        if needs_designations and (not snapshot_verified or "protected_source_ids" not in line):
            # Mixed backups and references outside the memory sidecar
            # need the export-time designation for each source.
            designated.update(wanted)
        deleted = False
        for mid in wanted:
            names = {mid, concept_urn(mid)}
            row, _ = checked[mid]
            if references:
                stored_owner = row.get("owner_id") if row is not None else None
                recorded_owner = recorded_owners.get(mid)
                if not isinstance(stored_owner, str) or not stored_owner:
                    deleted = True
                for owner in {stored_owner, recorded_owner} - {None, ""}:
                    if isinstance(owner, str):
                        names.update(source_names(mid, row or {}, owner))
                names.update(scoped_deletions.named_by(mid))
                # A source attestation describes its permissions at compile
                # time. Only a scoped reference supplies a derivation owner
                # for comparison with an opaque derived identity.
                if mid.startswith("mem_mif_") and unscoped_protected_names:
                    designated.add(mid)
            if names.intersection(protected_source_ids):
                designated.add(mid)
            if (names & deleted_source_ids) - (source_deletion_exceptions or {}).get(mid, set()):
                deleted = True
        if designated and not restore_vault:
            counts["compiled_records_sources_protected"] += 1
            continue
        if deleted or not wanted or wanted - set(await live_memory_ids(tx, sorted(wanted))):
            counts["compiled_records_sources_missing"] += 1
            continue
        # Permission, vault state and version come from the target's own rows;
        # the bundle's hashes are kept as what the record was compiled from.
        fresh = sources_attested and snapshot_verified and record["state"] != STALE_STATE and record["stale_at"] is None
        source_rows = []
        protected = any(flag for _row, flag in checked.values())
        for source in line["sources"]:
            row, row_protected = checked[str(source["source_memory_id"])]
            current = source_snapshot(row)
            if current is None:
                break
            version, _current_hash, permission, vault_state = current
            sealed = row_protected or not _served(vault_state)
            if str(source["source_memory_id"]) in designated:
                fresh = fresh and sealed
                sealed = True
            if not _served(source.get("vault_state")):
                # Recorded as protected: that stands until the record is
                # compiled again, whatever the target says about the memory.
                vault_state = vault_state if not _served(vault_state) else source["vault_state"]
                sealed = True
            protected = protected or sealed
            recorded = tuple(
                _plain(source.get(name)) for name in ("source_version", "content_hash", "permission", "vault_state")
            )
            if recorded != tuple(_plain(item) for item in current):
                fresh = False
            if sealed and _served(vault_state):
                # The row is vault data, whatever its own state field says.
                fresh = False
                vault_state = "sealed"
            source_rows.append(
                {
                    "source_memory_id": source["source_memory_id"],
                    "source_version": version,
                    "content_hash": source.get("content_hash"),
                    "permission": permission,
                    "vault_state": vault_state,
                }
            )
        if len(source_rows) != len(line["sources"]):
            counts["compiled_records_sources_missing"] += 1
            continue
        if protected and not restore_vault:
            counts["compiled_records_sources_protected"] += 1
            continue
        state = record["state"]
        if signed_state != state:
            state = UNSERVED_STATE
            counts["compiled_records_restored_unserved"] += 1
        elif not fresh and state in SERVABLE_STATES:
            # Readers go by the state, not by the stale mark.
            state = STALE_STATE
        compiler_version = record.get("compiler_version") or "restored"
        stored = await repo.replace_record(
            tx,
            namespace=namespace,
            slug=slug,
            subject=record.get("subject"),
            gist=record.get("gist"),
            body=record.get("body"),
            entities=list(record.get("entities") or ()),
            valid_from=when(_canonical_time(record.get("valid_from"))),
            valid_until=when(_canonical_time(record.get("valid_until"))),
            confidence=float(record.get("confidence") if record.get("confidence") is not None else 0.5),
            content_hash=content_hash,
            permission=record.get("permission"),
            compiler_version=compiler_version,
            claims=[
                {name: value for name, value in claim.items() if name != "claim_index"}
                for claim in _claims_in_order(line["claims"]) or ()
            ],
            sources=source_rows,
            state=state,
            expected_revision=None,
            compiled_at=when(record.get("compiled_at")),
            audit={"reason": "restored", "task_id": "bundle-restore"},
        )
        # A destination column can have a smaller range or width than the
        # source. Verify the actual header and children in this transaction.
        written = {
            "record": _pick(stored, _RECORD_FIELDS),
            "claims": [_pick(row, _CLAIM_FIELDS) for row in await repo.list_claims(tx, namespace=namespace, slug=slug)],
        }
        written_sources = await repo.list_record_sources(tx, namespace=namespace, slug=slug)
        if (
            not _names_record(written["record"], record)
            or written["record"].get("compiler_version") != compiler_version
            or written["record"].get("state") != state
            or written["record"].get("content_hash") != content_hash
            or not content_matches(written)
            or provenance_digest(written_sources) != provenance_digest(source_rows)
        ):
            from mnemos.portability.charon import BundleImportConflict

            raise BundleImportConflict("The destination could not preserve the verified compiled record.")
        for mid, (row, was_protected) in checked.items():
            restored_sources.setdefault(mid, source_is_protected(row, was_protected))
        if not fresh:
            await repo.mark_records_stale_for_sources(
                tx,
                source_memory_ids=[str(source_rows[0]["source_memory_id"])],
                stale_at=when(record.get("stale_at")),
                record_key=(namespace, slug),
                reason="restore",
                task_id="bundle-restore",
            )
            counts["compiled_records_restored_stale"] += 1
        counts["compiled_records_restored"] += 1
    return {name: value for name, value in counts.items() if value}
