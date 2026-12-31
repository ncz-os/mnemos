"""Route-handler bridge for v6.2 M-2.2.1 audit-chain writes.

Memory IDs in production are the string format ``mem_<timestamp>_<hex6>``
(per ``mnemos.core.ids.new_memory_id``), not 16-byte UUIDs. The audit
schema uses RAW(16) / BYTEA(16) / BLOB columns for `memory_id` — we
bridge by taking the first 16 bytes of ``SHA-256(memory_id_str)`` as
the canonical audit-side memory key. Hashing is deterministic so
lookups still work; the actual string mem_id stays in the memories
table for joinability.

Public surface::

    from mnemos.audit.route_helper import (
        memory_id_to_audit_bytes,
        write_audit_entry,
    )
"""

from __future__ import annotations

import base64
import hashlib
import logging
import json
import math
import struct
from datetime import timezone
from typing import Any, Literal

from .crypto import (
    CURRENT_PAYLOAD_VERSION,
    PAYLOAD_VERSION_ACTOR,
    PAYLOAD_VERSION_CONTENT,
    SUPPORTED_PAYLOAD_VERSIONS,
    AuditEntry,
    canonical_payload_hash,
    normalize_permission_mode,
    verify_entry,
)
from .writer import build_entry, latest_hash
from mnemos.persistence.base import AuditPersistence
from mnemos.persistence.savepoint_state import is_transaction_fatal_error

logger = logging.getLogger(__name__)

AuditOp = Literal["create", "update", "delete", "archive", "replicate"]


class AuditChainContinuityError(ValueError):
    """Raised when a caller requires a specific prior chain head."""


class AuditActorUnattestableError(AuditChainContinuityError):
    """Raised when a signed agent acted but the entry cannot attest the actor.

    The actor is signed from payload version 3, which also attests the
    access fields. When those cannot be established the writer would fall
    back to version 1, which carries no actor, and the acting agent would be
    dropped from the record. The write is refused instead, in every audit
    mode, so a mutation made under a signed agent never lands without it.
    """


#: The access fields a version 2 payload attests, as ``memories`` columns.
ACCESS_FIELDS: tuple[str, ...] = ("owner_id", "namespace", "permission_mode")


class _Unset:
    """Marker for "the caller did not supply this access field"."""

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "<unset>"


_UNSET: Any = _Unset()


def normalize_embedding(value: Any) -> bytes | None:
    """Canonical little-endian float32 encoding across driver representations.

    Text is a JSON list of numbers or, from MySQL and MariaDB, the stored
    bytes in base64.
    """
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        if not value.lstrip().startswith("["):
            return base64.b64decode(value)
        value = json.loads(value)
    numbers = [float(v) for v in value]
    if not all(math.isfinite(v) for v in numbers):
        raise ValueError("audit embedding contains non-finite values")
    return struct.pack(f"<{len(numbers)}f", *numbers)


async def fetch_audit_snapshot(tx, memory_id_str, *, lock: bool = True):
    """Read the fields an audit entry signs, as stored now.

    ``lock=True`` (the default) also locks the row: the pre-image of an
    imminent destructive mutation. ``lock=False`` is the plain read a
    verifier uses; it takes no row lock.
    """
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    ops = _Ops(tx, transaction_dialect(tx))
    if ops.dialect == "mysql" and not _is_mariadb(tx):
        # The driver decodes a VECTOR column as text, and VECTOR_TO_STRING
        # drops digits; read the stored bytes, which are the signed form.
        return await ops.fetchone(
            "SELECT content, category, subcategory, metadata, "
            "TO_BASE64(embedding) AS embedding, "
            "owner_id, namespace, permission_mode FROM memories WHERE id = ?" + (" FOR UPDATE" if lock else ""),
            memory_id_str,
        )
    if ops.dialect == "mysql" and _is_mariadb(tx):
        # MariaDB keeps the vector in the ``memory_embeddings`` join table,
        # not on ``memories``; read the stored bytes there.
        return await ops.fetchone(
            "SELECT m.content, m.category, m.subcategory, m.metadata, "
            "TO_BASE64(me.embedding) AS embedding, "
            "m.owner_id, m.namespace, m.permission_mode "
            "FROM memories m LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            "WHERE m.id = ?" + (" FOR UPDATE" if lock else ""),
            memory_id_str,
        )
    return await ops.fetchone(
        "SELECT content, category, subcategory, metadata, embedding, "
        "owner_id, namespace, permission_mode FROM memories WHERE id = ?"
        + ("" if ops.dialect == "sqlite" or not lock else " FOR UPDATE"),
        memory_id_str,
    )


async def fetch_vector_text(tx: Any, memory_id: str) -> str | None:
    """The stored vector as MySQL or MariaDB prints it; None on other engines.

    Earlier versions signed this form, which has fewer digits than the vector.
    """
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    ops = _Ops(tx, transaction_dialect(tx))
    if ops.dialect != "mysql":
        return None
    if _is_mariadb(tx):
        return await ops.scalar("SELECT VEC_ToText(embedding) FROM memory_embeddings WHERE memory_id = ?", memory_id)
    return await ops.scalar("SELECT VECTOR_TO_STRING(embedding) FROM memories WHERE id = ?", memory_id)


def _is_mariadb(tx: Any) -> bool:
    """Whether a MySQL-family transaction is talking to a MariaDB server."""
    version = getattr(getattr(tx, "conn", None), "server_version", "") or ""
    return "mariadb" in str(version).lower()


async def write_row_audit(backend: AuditPersistence, tx, *, op, memory_id_str, writer_id, actor: str | None = None):
    """Sign the row as ``tx`` now holds it, when the audit chain is on."""
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if not audit_chain_enabled():
        return
    await write_configured_audit_entry(
        backend,
        tx,
        op=op,
        memory_id_str=memory_id_str,
        snapshot=await fetch_audit_snapshot(tx, memory_id_str),
        writer_id=writer_id,
        actor=actor,
    )


async def write_transaction_audit(tx, *, op, memory_id_str, snapshot, writer_id, actor: str | None = None):
    """Audit repository/lifecycle mutations without consulting global app state."""
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if not audit_chain_enabled():
        return
    from types import SimpleNamespace
    from mnemos.persistence.worker_lifecycle import transaction_dialect

    dialect = transaction_dialect(tx)
    if dialect == "sqlite":
        from mnemos.persistence.sqlite import SqliteAuditChainRepository

        repo = SqliteAuditChainRepository()
    elif dialect == "postgres":
        from mnemos.persistence.postgres import PostgresAuditChainRepository

        repo = PostgresAuditChainRepository()
    elif dialect == "oracle":
        from mnemos.persistence.oracle import OracleAuditChainRepository

        repo = OracleAuditChainRepository()
    elif dialect == "db2":
        from mnemos.persistence.db2 import Db2AuditChainRepository

        repo = Db2AuditChainRepository()
    elif dialect == "mysql":
        # MySQL and MariaDB share one audit chain repository.
        from mnemos.persistence.mysql import MysqlAuditChainRepository

        repo = MysqlAuditChainRepository()
    else:
        repo = None
    await write_configured_audit_entry(
        SimpleNamespace(audit_chain=repo),
        tx,
        op=op,
        memory_id_str=memory_id_str,
        snapshot=snapshot,
        writer_id=writer_id,
        actor=actor,
    )


async def write_configured_audit_entry(
    backend, tx, *, op, memory_id_str, snapshot, writer_id, actor: str | None = None
):
    """Apply deployment policy to a real mutation snapshot in the caller's tx.

    `on` retains best-effort compatibility. `required` propagates failures so
    the data write and any durable federation cursor roll back together.

    ``actor`` names the acting agent and is signed from payload version 3;
    ``None`` means no signed agent acted. An agent write whose access fields
    cannot be attested raises ``AuditActorUnattestableError`` in every mode.
    """
    from mnemos.core.config import audit_chain_required_flag, get_settings
    from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

    if not audit_chain_enabled():
        return
    required = audit_chain_required_flag()
    try:
        secret = (getattr(get_settings().server, "session_secret", "") or "").encode("utf-8")
        if not secret:
            raise AuditChainContinuityError("audit signing requires a session secret")
        await write_snapshot_audit_entry(
            backend,
            tx,
            op=op,
            memory_id_str=memory_id_str,
            snapshot=snapshot,
            writer_id=writer_id,
            session_secret=secret,
            required=required,
            actor=actor,
        )
    except Exception as exc:
        if is_transaction_fatal_error(exc):
            # The server has ended the transaction, and the memory write with
            # it. Reporting success would lose the write, so this propagates
            # in best-effort mode too, unwrapped for the caller's retry logic.
            raise
        if isinstance(exc, AuditActorUnattestableError):
            # An agent request must never be recorded without its actor, so
            # this refuses the write in best-effort (`on`) mode too. It is
            # raised only when an actor is present.
            raise
        if required:
            if isinstance(exc, AuditChainContinuityError):
                raise
            raise AuditChainContinuityError("required mutation audit failed") from exc
        logger.exception("[AUDIT] best-effort mutation audit failed op=%s", op)


async def write_snapshot_audit_entry(
    backend: AuditPersistence,
    tx: Any,
    *,
    op: AuditOp,
    memory_id_str: str,
    snapshot: Any,
    writer_id: str,
    session_secret: bytes,
    required: bool = False,
    enforce_continuity: bool = False,
    actor: str | None = None,
) -> None:
    """Write an entry from stored values using the caller's audit repository."""
    from mnemos.persistence.worker_lifecycle import _await

    if snapshot is None:
        raise AuditChainContinuityError("audit mutation snapshot is missing")
    values = dict(snapshot)
    for name in ("content", "metadata", "embedding"):
        value = values.get(name)
        if hasattr(value, "read"):
            values[name] = await _await(value.read())
    metadata = values.get("metadata")
    if isinstance(metadata, str):
        metadata = json.loads(metadata)
    # The snapshot supplies the access fields it carries. The writer reads
    # any missing fields from the memory in the same transaction.
    access = {name: values[name] for name in ACCESS_FIELDS if name in values}
    await write_audit_entry(
        backend,
        tx,
        op=op,
        memory_id_str=memory_id_str,
        content=values.get("content") or "",
        category=values.get("category") or "",
        subcategory=values.get("subcategory"),
        metadata=metadata,
        embedding=values.get("embedding"),
        writer_id=writer_id,
        session_secret=session_secret,
        required=required,
        enforce_continuity=enforce_continuity,
        actor=actor,
        **access,
    )


def memory_id_to_audit_bytes(memory_id_str: str) -> bytes:
    """Deterministic 16-byte audit key for a string memory_id."""
    if not memory_id_str:
        raise ValueError("memory_id_str is empty")
    return hashlib.sha256(memory_id_str.encode("utf-8")).digest()[:16]


async def write_audit_entry(
    backend: AuditPersistence,
    tx: Any,
    *,
    op: AuditOp,
    memory_id_str: str,
    content: str,
    category: str,
    subcategory: str | None,
    metadata: dict[str, Any] | None,
    embedding: bytes | None,
    writer_id: str,
    session_secret: bytes,
    expected_prev_entry_id_hex: str | None = None,
    expected_prev_entry_hash_hex: str | None = None,
    enforce_continuity: bool = False,
    required: bool = False,
    owner_id: Any = _UNSET,
    namespace: Any = _UNSET,
    permission_mode: Any = _UNSET,
    actor: str | None = None,
) -> None:
    """Build + insert one audit entry inside the caller's tx.

    The signed payload covers the access fields of the memory (owner,
    namespace, permission mode) plus the acting agent (``actor``) as
    payload version 3. A caller that has
    them passes ``owner_id`` / ``namespace`` / ``permission_mode``;
    anything left out is read from the ``memories`` row through the same
    transaction, so the entry attests the row as this mutation leaves it.
    When the access fields cannot be established (no row and nothing
    supplied) the entry is written as payload version 1, which attests
    the content fields only, and a warning is logged.

    Fetches the prior entry for this memory (via SHA-256 16-byte key)
    to populate ``prev_entry_id`` + ``prev_entry_hash``. Computes
    payload_hash, signs the new entry with the writer's HKDF-derived
    Ed25519 key, then INSERTs.

    Default behavior is BEST-EFFORT: errors are LOGGED but not
    re-raised. The audit chain is a consistency-guarantee on top of the
    write, not a write prerequisite; callers running inside their own
    ``async with backend.transactional()`` get the rollback safety from
    the outer transaction already.

    Callers that pass ``enforce_continuity=True`` opt into hard failure
    for continuity/insert errors (federation uses this for replica-chain
    audit writes).

    F16: callers that document audit coverage as REQUIRED (e.g.,
    archive + delete paths where the chain MUST capture every mutation)
    pass ``required=True``. With ``required=True``, a failed
    ``insert_audit_entry`` propagates out of the call so the surrounding
    transaction rolls back -- preventing the "memory row committed,
    audit row missed" silent drift documented at
    ``docs/AUDIT_CHAIN.md`` failure-mode table.
    """
    from mnemos.core.config import audit_chain_required_flag

    required = required or audit_chain_required_flag()
    if required and not session_secret:
        raise AuditChainContinuityError("required audit signing requires a session secret")
    if backend.audit_chain is None:
        if required:
            raise AuditChainContinuityError(
                f"required audit write for op={op} memory={memory_id_str!r} "
                "but backend has no audit_chain repository"
            )
        return  # backend hasn't shipped audit_chain; silently no-op

    savepoint_ops = None
    if not required and not enforce_continuity:
        from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

        try:
            dialect = transaction_dialect(tx)
        except TypeError:
            dialect = None
        if dialect is not None:
            savepoint_ops = _Ops(tx, dialect)
            await savepoint_ops.execute(
                "SAVEPOINT mnemos_audit_append" + (" ON ROLLBACK RETAIN CURSORS" if dialect == "db2" else "")
            )
    try:
        memory_id_bytes = memory_id_to_audit_bytes(memory_id_str)
        prev_row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id_bytes)
        prev_entry_id, prev_entry_hash = _audit_prev_head(prev_row)
        override_prev = _decode_expected_prev_head(
            expected_prev_entry_id_hex=expected_prev_entry_id_hex,
            expected_prev_entry_hash_hex=expected_prev_entry_hash_hex,
        )
        if override_prev is not None:
            # Federation continuity is a claim about the predecessor this
            # replica is extending. Do not install a nonzero peer-supplied head
            # unless it exactly matches the local chain head for this memory.
            if prev_entry_id is None or prev_entry_hash is None:
                raise AuditChainContinuityError("expected prev head supplied but local audit chain has no predecessor")
            if override_prev != (prev_entry_id, prev_entry_hash):
                raise AuditChainContinuityError("expected prev head does not match local audit chain head")

        access = await _resolve_access_fields(
            tx,
            memory_id_str,
            owner_id=owner_id,
            namespace=namespace,
            permission_mode=permission_mode,
        )
        if access is None:
            if actor:
                raise AuditActorUnattestableError(
                    f"audit entry for op={op} memory={memory_id_str!r} cannot attest the acting agent: "
                    "the access fields are unavailable"
                )
            payload_version = PAYLOAD_VERSION_CONTENT
            access_kwargs: dict[str, Any] = {}
            logger.warning(
                "[AUDIT] access fields unavailable for op=%s memory=%s; "
                "writing a payload version %d entry (content fields only)",
                op,
                memory_id_str,
                PAYLOAD_VERSION_CONTENT,
            )
        else:
            payload_version = CURRENT_PAYLOAD_VERSION
            access_kwargs = access
        from .crypto import _check_actor

        actor_value = _check_actor(actor)
        payload_hash = canonical_payload_hash(
            memory_id=memory_id_str,
            content=content,
            category=category,
            subcategory=subcategory,
            metadata=metadata,
            embedding=normalize_embedding(embedding),
            payload_version=payload_version,
            actor=actor_value if payload_version == PAYLOAD_VERSION_ACTOR else None,
            **access_kwargs,
        )
        entry, signature = build_entry(
            op=op,
            memory_id=memory_id_bytes,
            prev_entry_id=prev_entry_id,
            prev_entry_hash=prev_entry_hash,
            payload_hash=payload_hash,
            writer_id=writer_id,
            session_secret=session_secret,
            payload_version=payload_version,
            actor=actor_value,
        )
        await backend.audit_chain.insert_audit_entry(
            tx,
            entry_id=entry.entry_id,
            memory_id=entry.memory_id,
            prev_entry_id=entry.prev_entry_id,
            prev_entry_hash=entry.prev_entry_hash,
            op=entry.op,
            payload_hash=entry.payload_hash,
            writer_id=entry.writer_id,
            writer_pubkey=entry.writer_pubkey,
            signature=signature,
            signed_at=entry.signed_at,
            actor=entry.actor,
        )
        logger.debug(
            "[AUDIT] op=%s memory_id=%s entry_id=%s",
            op,
            memory_id_str,
            entry.entry_id.hex()[:16],
        )
    except Exception as exc:  # noqa: BLE001 - audit must not block writes unless requested
        if is_transaction_fatal_error(exc):
            # The transaction is gone, and its savepoints with it: a rollback
            # or release here would only hide the error that says so.
            savepoint_ops = None
            raise
        if savepoint_ops is not None:
            await savepoint_ops.execute(
                "ROLLBACK TO SAVEPOINT mnemos_audit_append"
                if savepoint_ops.dialect != "oracle"
                else "ROLLBACK TO mnemos_audit_append"
            )
        if isinstance(exc, AuditActorUnattestableError):
            # Fail closed in every mode: dropping the actor would make the
            # record claim no agent acted.
            logger.error("[AUDIT] %s", exc)
            raise
        logger.exception(
            "[AUDIT] write_audit_entry failed for op=%s memory=%s required=%s",
            op,
            memory_id_str,
            required,
        )
        if enforce_continuity:
            raise
        if required:
            # F16: REQUIRED audit writes must propagate so the outer
            # transaction rolls back. Re-raise with the original
            # exception chained; the caller (route handler / repo)
            # typically sits inside ``async with backend.transactional()
            # as tx`` and the rollback handles the rest.
            raise AuditChainContinuityError(
                f"required audit write failed for op={op} memory={memory_id_str!r}"
            ) from exc
    finally:
        if savepoint_ops is not None and savepoint_ops.dialect != "oracle":
            await savepoint_ops.execute("RELEASE SAVEPOINT mnemos_audit_append")


async def _resolve_access_fields(
    tx: Any,
    memory_id_str: str,
    *,
    owner_id: Any,
    namespace: Any,
    permission_mode: Any,
) -> dict[str, Any] | None:
    """The access fields to sign, or ``None`` when they cannot be established.

    Caller-supplied values win. Whatever the caller left out is read from
    the ``memories`` row through the caller's own transaction, so it sees
    the mutation being audited. ``None`` means at least one field is
    unknown: nothing supplied for it and no row to read it from.
    """
    supplied = {"owner_id": owner_id, "namespace": namespace, "permission_mode": permission_mode}
    missing = [name for name, value in supplied.items() if value is _UNSET]
    if missing:
        row = await _fetch_access_row(tx, memory_id_str)
        if row is None:
            return None
        for name in missing:
            supplied[name] = row.get(name)
    return {
        "owner_id": None if supplied["owner_id"] is None else str(supplied["owner_id"]),
        "namespace": None if supplied["namespace"] is None else str(supplied["namespace"]),
        "permission_mode": normalize_permission_mode(supplied["permission_mode"]),
    }


async def _fetch_access_row(tx: Any, memory_id_str: str) -> dict[str, Any] | None:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    try:
        dialect = transaction_dialect(tx)
    except TypeError:
        # Not a transaction of a shipped engine (a caller-built stand-in):
        # there is no row to read, so the caller's values are all there is.
        return None
    return await _Ops(tx, dialect).fetchone(
        "SELECT owner_id, namespace, permission_mode FROM memories WHERE id = ?",
        memory_id_str,
    )


def verified_audit_entry_from_row(row: Any) -> AuditEntry | None:
    """Rebuild the signed entry a stored chain row carries, or ``None``.

    The chain table stores the signed columns but neither the exact
    ``signed_at`` text that was signed (drivers hand back their own
    timestamp shape) nor the payload version. Both are recovered the same
    way: every supported payload version is tried against every plausible
    ``signed_at`` spelling, and the combination whose canonical bytes the
    stored signature verifies under is the entry that was signed. The
    payload version is part of the signed bytes, so exactly one version
    can verify. ``None`` means no combination verifies: the row is not a
    valid signed entry under any payload version this build knows.
    """
    signature = row["signature"]
    for signed_at in _signed_at_candidates(row["signed_at"]):
        for payload_version in SUPPORTED_PAYLOAD_VERSIONS:
            for actor in _actor_candidates(row, payload_version):
                entry = _audit_entry_from_row(row, signed_at=signed_at, payload_version=payload_version, actor=actor)
                if verify_entry(entry, signature):
                    return entry
    return None


def _audit_prev_head(prev_row: Any | None) -> tuple[bytes | None, bytes | None]:
    if prev_row is None:
        return None, None
    prev_ae = verified_audit_entry_from_row(prev_row)
    if prev_ae is None:
        raise AuditChainContinuityError("local audit chain latest entry signature is invalid")
    return prev_row["entry_id"], latest_hash(prev_ae, prev_row["signature"])


def _audit_entry_from_row(
    prev_row: Any,
    *,
    signed_at: str,
    payload_version: int = PAYLOAD_VERSION_CONTENT,
    actor: str = "",
) -> AuditEntry:
    return AuditEntry(
        entry_id=prev_row["entry_id"],
        memory_id=prev_row["memory_id"],
        prev_entry_id=prev_row.get("prev_entry_id"),
        prev_entry_hash=prev_row.get("prev_entry_hash"),
        op=prev_row["op"],
        payload_hash=prev_row["payload_hash"],
        writer_id=prev_row["writer_id"],
        writer_pubkey=prev_row["writer_pubkey"],
        signed_at=signed_at,
        payload_version=payload_version,
        actor=actor,
    )


def _actor_candidates(row: Any, payload_version: int) -> tuple[str, ...]:
    """The one actor value a stored entry may be rebuilt with.

    The stored column is the claim; the signature is what proves it. The
    entry is rebuilt with exactly the stored value, so a relabeled column
    fails verification instead of verifying under a different actor. NULL
    and the empty string both mean no signed agent acted. Payload versions
    before 3 sign no actor, so a stored non-empty actor on such an entry is
    not a valid combination and yields no candidate.
    """
    stored = row.get("actor") if hasattr(row, "get") else None
    if stored is None and not hasattr(row, "get"):
        try:
            stored = row["actor"]
        except (KeyError, TypeError, IndexError):
            stored = None
    if stored is None:
        stored = ""
    if not isinstance(stored, str):
        return ()
    if payload_version != PAYLOAD_VERSION_ACTOR:
        return ("",) if stored == "" else ()
    return (stored,)


def _signed_at_candidates(value: Any) -> tuple[str, ...]:
    candidates: list[str] = []

    def add(candidate: str | None) -> None:
        if candidate and candidate not in candidates:
            candidates.append(candidate)

    add(_to_iso(value))
    if hasattr(value, "isoformat"):
        try:
            if getattr(value, "tzinfo", None) is None:
                add(value.replace(tzinfo=timezone.utc).isoformat())
            else:
                add(value.astimezone(timezone.utc).isoformat())
        except Exception:
            pass
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z"):
            add(text[:-1] + "+00:00")
        if " " in text:
            add(text.replace(" ", "T"))
        if "+" not in text and not text.endswith("Z"):
            add(text + "+00:00")
    return tuple(candidates)


def _decode_expected_hex(value: str | None, *, label: str, length: int) -> bytes | None:
    if value in (None, ""):
        return None
    try:
        out = bytes.fromhex(value)
    except ValueError as exc:
        raise AuditChainContinuityError(f"{label} is not valid hex") from exc
    if len(out) != length:
        raise AuditChainContinuityError(f"{label} must decode to {length} bytes")
    if not any(out):
        raise AuditChainContinuityError(f"{label} must not be all-zero bytes")
    return out


def _decode_expected_prev_head(
    *,
    expected_prev_entry_id_hex: str | None,
    expected_prev_entry_hash_hex: str | None,
) -> tuple[bytes, bytes] | None:
    expected_entry_id = _decode_expected_hex(
        expected_prev_entry_id_hex,
        label="expected_prev_entry_id_hex",
        length=16,
    )
    expected_entry_hash = _decode_expected_hex(
        expected_prev_entry_hash_hex,
        label="expected_prev_entry_hash_hex",
        length=32,
    )
    if expected_entry_id is None and expected_entry_hash is None:
        return None
    if expected_entry_id is None or expected_entry_hash is None:
        raise AuditChainContinuityError("expected prev entry id/hash must both be supplied or both be empty")
    return expected_entry_id, expected_entry_hash


def _to_iso(value: Any) -> str:
    if hasattr(value, "isoformat"):
        return value.isoformat()  # type: ignore[attr-defined]
    return str(value)
