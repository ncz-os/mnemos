"""Admin lifecycle storage adapters (persistence layer).

This module owns the storage-adapter bodies behind
``AdminLifecycleRepository``: PERSEPHONE archive/restore sweeps, the
deletion-request lifecycle, the deletion-log read path, and the GRAEAE
provider-manifest reload. Routes call these through the backend facade
(``backend.admin_lifecycle``) on the caller's transaction, never through
a raw driver pool.

``AdminLifecycleRepository`` implements the ABC declared in
``mnemos.persistence.base``. One implementation serves all six shipped
engines:

* The dialect is resolved from the :class:`~mnemos.persistence.base.Transaction`
  handle, so Postgres is a first-class path here rather than a shim.
* Statements are written once in the neutral ``?`` template and rendered
  per dialect by :class:`~mnemos.persistence.worker_lifecycle._Ops`
  (``$N`` for asyncpg, ``%s`` for the MySQL family, ``:N`` for
  Oracle/Db2, positional ``?`` for SQLite), so no caller ever hand-writes
  a placeholder style.
* Row limits use valid syntax for every engine: ``LIMIT`` for SQLite and
  Postgres, ``LIMIT .. FOR UPDATE SKIP LOCKED`` for MySQL, and
  ``FETCH FIRST ? ROWS ONLY`` for Oracle/Db2.

No pool is involved — the caller's transaction is the unit of work, so
the audit entries written by the archive/restore path, the soft-delete /
hard-delete scope work, and the deletion-request status transitions
commit or roll back together.

``mnemos.domain.admin_lifecycle_repo`` forwards existing imports.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

from mnemos.core.secret_detection import with_vault_designation
from mnemos.persistence.nats_events import track_federation_memory_changes
from mnemos.persistence.archive_format import (
    ARCHIVE_CONTENT_PREFIX,
    ARCHIVE_SCHEMA_VERSION,
    DEFAULT_ARCHIVED_BY,
    _archive_payload,
    _compress_payload,
    _decompress_payload,
)
from mnemos.persistence.base import AdminLifecycleRepository as _AdminLifecycleABC
from mnemos.persistence.base import Transaction
from mnemos.persistence.worker_lifecycle import _Ops, select_memory_row, transaction_dialect

# ── Shared dialect fragments ─────────────────────────────────────────────────

# Scope-to-namespace matching. ``target IS NULL`` (a whole-user request)
# overlaps every namespace, and NULL/blank stored namespaces compare equal.
# Rendered as a bound value against a real column on every backend so no
# driver has to type-infer a parameter that only appears in ``IS NULL``
# (``_Ops.sql`` supplies the Postgres/Db2 cast where it is still needed).
_SCOPE_MATCH_TEMPLATE = "(target_namespace IS NULL OR {blank} OR ? IS NULL OR target_namespace = ?)"


def _scope_match(dialect: str) -> str:
    """Scope predicate for one dialect.

    Postgres uses the Unicode-aware ``mnemos_is_blank_namespace`` function so
    stored legacy values made of any whitespace count as blank; the other
    engines compare the trimmed value with the empty string.
    """
    blank = "mnemos_is_blank_namespace(target_namespace)" if dialect == "postgres" else "TRIM(target_namespace) = ''"
    return _SCOPE_MATCH_TEMPLATE.format(blank=blank)


_ACTIVE_REQUEST_STATUSES = (
    "requested",
    "confirmed",
    "sweep_verifying",
    "soft_deleted",
    "hard_deleting",
)

# Placeholder list for the ``IN (...)`` predicate over the active statuses.
# The values travel as bound parameters (see ``_overlap_predicate``), so no
# status literal is ever spliced into the statement text.
_REQUEST_LIFECYCLE_SQL = ",".join("?" for _ in _ACTIVE_REQUEST_STATUSES)


def _overlap_predicate() -> tuple[str, tuple[str, ...]]:
    """Return the ``status IN (...)`` fragment and its bound status values.

    The status members are module constants, but they are still bound rather
    than interpolated: the statement text stays a fixed template so a future
    change to ``_ACTIVE_REQUEST_STATUSES`` (or a status value carrying a
    quote) cannot alter the SQL.
    """
    return f"status IN ({_REQUEST_LIFECYCLE_SQL})", tuple(_ACTIVE_REQUEST_STATUSES)


# Backends that take a row lock with ``FOR UPDATE`` on a plain SELECT.
_ROW_LOCK_DIALECTS = frozenset({"postgres", "mysql"})

# Backends whose row limit is expressed with the SQL standard clause.
_FETCH_FIRST_DIALECTS = frozenset({"oracle", "db2"})

# Closed shape of the eligibility module's replica sweep fence:
# ``federation_source IS NULL`` optionally qualified by a table alias.
_SWEEP_FENCE_PATTERN = re.compile(r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?federation_source IS NULL")


def _advisory_lock_key(target_user_id: str) -> int:
    """Derive the Postgres advisory-lock key for one target user.

    ``pg_advisory_xact_lock`` takes a signed 64-bit key, so the 8-byte digest
    is interpreted *directly* as a signed big-endian integer. ``signed=True``
    maps the digest's range ``[0, 2**64)`` one-to-one onto ``[-2**63, 2**63)``
    for ``big`` byte order, so every distinct digest yields a distinct key
    with no manual offset that could overflow the accepted range. The key is
    a pure function of the target id, so every creator for the same user
    contends on the same lock.
    """
    digest = hashlib.blake2b(target_user_id.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big", signed=True)


def _assert_fence_fragment(fragment: str) -> None:
    """Reject a sweep-fence fragment that is not one of the known constants.

    ``local_sweep_predicate`` returns either the empty string (fence off) or
    a fixed ``"<alias>federation_source IS NULL"`` predicate. The fragment is
    spliced into the selection statement, so it is validated against that
    closed shape before use: anything carrying a quote, comment marker,
    semicolon or other statement separator raises instead of reaching the
    SQL text.
    """
    if not fragment:
        return
    if _SWEEP_FENCE_PATTERN.fullmatch(fragment):
        return
    raise ValueError(f"refusing to splice an unrecognised sweep fence: {fragment!r}")


class DeletionRequestOverlapError(ValueError):
    """A new request overlaps an existing active request for the same user."""

    def __init__(self, row: Any):
        super().__init__("overlapping deletion request")
        self.row = row


class DeletionRequestActiveDuplicateError(ValueError):
    """Two operators raced to create an overlapping active request."""


def _ops(tx: Transaction) -> _Ops:
    """Resolve the dialect-neutral operation handle for ``tx``.

    Raises ``TypeError`` for a transaction whose backend cannot be
    identified — the six shipped backends all resolve.
    """
    return _Ops(tx, transaction_dialect(tx))


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    """Read one column from a mapping-shaped row, driver-agnostically."""
    getter = getattr(row, "get", None)
    if callable(getter):
        return getter(key, default)
    try:
        return row[key]
    except (KeyError, IndexError, TypeError):
        return default


def _limited(sql: str, dialect: str, limit: int) -> tuple[str, list[Any]]:
    """Append a portable row limit to ``sql``.

    Returns ``(sql, trailing_params)`` so the limit travels as a bound
    value on every engine. Oracle and Db2 use the standard
    ``FETCH FIRST ? ROWS ONLY`` clause, which accepts a parameter marker;
    the remaining engines accept ``LIMIT ?``.
    """
    if dialect in _FETCH_FIRST_DIALECTS:
        return f"{sql} FETCH FIRST ? ROWS ONLY", [int(limit)]
    return f"{sql} LIMIT ?", [int(limit)]


def _is_duplicate_key(exc: BaseException) -> bool:
    """Backend-agnostic duplicate-key detection for a compare-and-insert.

    Postgres raises ``asyncpg.UniqueViolationError``, Oracle raises
    ``oracledb.IntegrityError`` (ORA-00001), SQLite raises
    ``sqlite3.IntegrityError``; the MySQL family reports a duplicate
    through the driver's integrity error or the server error code.
    """
    name = type(exc).__name__
    text = str(exc).upper()
    if "Unique" in name or "Integrity" in name or "Duplicate" in name:
        return True
    return "UNIQUE" in text or "DUPLICATE" in text


class AdminLifecycleRepository(_AdminLifecycleABC):
    """Backend-neutral operator archive/restore + deletion lifecycle.

    See :class:`mnemos.persistence.base.AdminLifecycleRepository` for the
    fencing contract each method preserves.
    """

    def __init__(self, memories: Any = None) -> None:
        self._memories = memories

    async def _forget_foreign_vectors(
        self, tx: Transaction, memory_ids: list[str], *, restored: Mapping[str, Mapping[str, Any]] | None = None
    ) -> None:
        forget = getattr(self._memories, "forget_foreign_vectors", None)
        if forget is not None:
            await forget(tx, memory_ids, restored=restored)

    @classmethod
    def overlap_classes(cls) -> tuple[type[BaseException], ...]:
        return (DeletionRequestOverlapError, DeletionRequestActiveDuplicateError)

    # ── PERSEPHONE archive ───────────────────────────────────────────────

    async def sweep_for_archival(
        self,
        tx: Transaction,
        *,
        namespace: str,
        archive_after_days: int,
        batch_size: int,
    ) -> int:
        from mnemos.core.eligibility import local_sweep_predicate

        if archive_after_days < 1:
            raise ValueError("archive_after_days must be >= 1")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")

        ops = _ops(tx)
        cutoff = datetime.now(timezone.utc) - timedelta(days=archive_after_days)
        # F-3: never archive a replica -- the archive marker replaces the
        # body and the source never re-sends a fenced sequence. The fence is
        # a constant predicate fragment chosen by the eligibility module;
        # when it is off it is the empty string and the selection is the
        # pre-fix shape exactly. No caller value reaches this string.
        fence = local_sweep_predicate("")
        fence_sql = f" AND {fence}" if fence else ""
        _assert_fence_fragment(fence)
        base = (
            "SELECT id FROM memories WHERE deleted_at IS NULL AND archived_at IS NULL "
            "AND consolidated_into IS NULL"
            f"{fence_sql}"
            " AND (last_recalled_at IS NULL OR last_recalled_at < ?) "
            "AND created < ? AND namespace = ? ORDER BY created ASC"
        )
        params: list[Any] = [cutoff, cutoff, namespace]
        # Postgres and the MySQL family claim the batch with a row lock that
        # skips rows another sweeper holds; the locking clause must follow
        # the row limit. Oracle and Db2 take the standard FETCH FIRST clause,
        # SQLite serialises writers and needs no clause.
        sql, tail = _limited(base, ops.dialect, batch_size)
        if ops.dialect in _ROW_LOCK_DIALECTS:
            sql += " FOR UPDATE SKIP LOCKED"
        rows = await ops.fetchall(sql, *params, *tail)
        for row in rows:
            await self.archive_memory(tx, row["id"], DEFAULT_ARCHIVED_BY)
        return len(rows)

    async def archive_memory(self, tx: Transaction, memory_id: str, archived_by: str) -> None:
        ops = _ops(tx)
        # Lock the row before reading the payload so a concurrent content
        # update cannot commit between this read and the archive write.
        archive_lock = " FOR UPDATE" if ops.dialect in _ROW_LOCK_DIALECTS else ""
        row = await select_memory_row(ops, f"WHERE id = ? AND deleted_at IS NULL{archive_lock}", memory_id)
        if row is None:
            raise ValueError(f"memory {memory_id!r} not found")
        if _row_get(row, "archived_at") is not None:
            return
        payload = _archive_payload(row)
        compressed, original_size = _compress_payload(payload)
        if ops.dialect in _FETCH_FIRST_DIALECTS:
            await ops.execute(
                "INSERT INTO memory_archive "
                "(id, original_memory_id, content, metadata, archived_by, compressed_content, "
                "compression_algo, original_size_bytes, compressed_size_bytes, schema_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                memory_id,
                memory_id,
                _row_get(row, "content") or "",
                "{}",
                archived_by,
                compressed,
                "zstd",
                original_size,
                len(compressed),
                ARCHIVE_SCHEMA_VERSION,
            )
        else:
            await ops.execute(
                "INSERT INTO memory_archive "
                "(id, archived_by, compressed_content, compression_algo, original_size_bytes, "
                "compressed_size_bytes, schema_version) VALUES (?, ?, ?, ?, ?, ?, ?)",
                memory_id,
                archived_by,
                compressed,
                "zstd",
                original_size, len(compressed),
                ARCHIVE_SCHEMA_VERSION,
            )
        now = datetime.now(timezone.utc)
        await track_federation_memory_changes(tx, [memory_id])
        changed = await ops.execute(
            "UPDATE memories SET content = ?, verbatim_content = NULL, archived_at = ?, updated = ? "
            "WHERE id = ? AND archived_at IS NULL AND deleted_at IS NULL",
            f"{ARCHIVE_CONTENT_PREFIX}{memory_id}",
            now,
            now,
            memory_id,
        )
        if changed != 1:
            raise RuntimeError(f"memory {memory_id!r} was not archived")
        from mnemos.audit.route_helper import write_transaction_audit

        await write_transaction_audit(tx, op="archive", memory_id_str=memory_id, snapshot=row, writer_id=archived_by)

    async def fetch_memory_archive_state(self, tx: Transaction, memory_id: str) -> Any | None:
        ops = _ops(tx)
        return await ops.fetchone(
            "SELECT id, owner_id, namespace, archived_at FROM memories WHERE id = ? AND deleted_at IS NULL"
            + (" FOR UPDATE" if ops.dialect == "mysql" else ""),
            memory_id,
        )

    async def fetch_memory_archive_snapshot(self, tx: Transaction, memory_id: str) -> Any | None:
        # F16: also fetch ``embedding`` so the route-side audit write can
        # include the real embedding in payload_hash. Without it the archive
        # chain entry drops the embedding field and payload_hash shifts from
        # the audit's signed value.
        return await _ops(tx).fetchone(
            "SELECT content, category, subcategory, metadata, embedding FROM memories "
            "WHERE id = ? AND archived_at IS NULL AND deleted_at IS NULL",
            memory_id,
        )

    async def restore_memory(
        self,
        tx: Transaction,
        memory_id: str,
        restored_by: str,
        *,
        expected_owner_id: str | None = None,
        expected_namespace: str | None = None,
    ) -> None:
        ops = _ops(tx)
        # Hold both rows through the update and deletion. On MySQL a locking
        # read also selects the current payload under REPEATABLE READ.
        archive_stamp = ""
        if ops.dialect == "postgres":
            restore_lock = " FOR UPDATE OF m, a"
        elif ops.dialect == "mysql":
            from mnemos.persistence.embedding_models import use_current_locking_reads

            await use_current_locking_reads(tx, ops)
            # Match the memory-first lock order used by both archive writers.
            locked = await ops.fetchone(
                "SELECT id FROM memories WHERE id = ? AND deleted_at IS NULL FOR UPDATE",
                memory_id,
            )
            if locked is None:
                raise ValueError(f"memory {memory_id!r} is not archived")
            restore_lock = " FOR UPDATE"
            archive_stamp = ", a.archived_at AS archive_stamp"
        elif ops.dialect == "oracle":
            restore_lock = " FOR UPDATE OF m.id, a.id"
        elif ops.dialect == "db2":
            # Db2 takes no FOR UPDATE on a join; its isolation clause holds the rows.
            restore_lock = " WITH RS USE AND KEEP UPDATE LOCKS"
        else:
            restore_lock = ""
        row = await ops.fetchone(
            "SELECT m.id, m.archived_at, m.owner_id, m.namespace, m.metadata, "
            f"a.compressed_content, a.compression_algo{archive_stamp} "
            "FROM memories m JOIN memory_archive a ON a.id = m.id "
            "WHERE m.id = ? AND m.deleted_at IS NULL"
            f"{restore_lock}",
            memory_id,
        )
        if row is None or _row_get(row, "archived_at") is None:
            raise ValueError(f"memory {memory_id!r} is not archived")
        if (
            (expected_owner_id is not None and row["owner_id"] != expected_owner_id)
            or (expected_namespace is not None and row["namespace"] != expected_namespace)
        ):
            raise ValueError("memory ownership or namespace changed before restore")
        if _row_get(row, "compression_algo") != "zstd":
            raise ValueError("unsupported memory archive compression_algo")
        memory = _decompress_payload(_row_get(row, "compressed_content"))["memory"]
        metadata = with_vault_designation(memory.get("metadata") or {}, _row_get(row, "namespace"), row, memory)
        await self._forget_foreign_vectors(
            tx, [memory_id], restored={memory_id: {"content": memory["content"], "metadata": metadata}}
        )
        predicates = ["id = ?", "archived_at IS NOT NULL", "deleted_at IS NULL"]
        params: list[Any] = [
            memory["content"],
            memory.get("verbatim_content"),
            json.dumps(metadata, sort_keys=True, separators=(",", ":")),
            datetime.now(timezone.utc),
            memory_id,
        ]
        revision = ""
        if ops.dialect != "postgres":
            from mnemos.core.embedding_identity import content_revision
            revision = "content_hash = ?, "
            params.insert(3, content_revision(memory["content"]))
        if expected_owner_id is not None:
            predicates.append("owner_id = ?")
            params.append(expected_owner_id)
        if expected_namespace is not None:
            predicates.append("namespace = ?")
            params.append(expected_namespace)
        archive_where = "id = ?"
        archive_params = [memory_id]
        if ops.dialect == "mysql":
            predicates.append("archived_at = ?")
            params.append(row["archived_at"])
            archive_where += " AND archived_at = ?"
            archive_params.append(row["archive_stamp"])
        if ops.dialect == "postgres":
            await ops.execute("SELECT set_config('mnemos.current_user_id', ?, TRUE)", restored_by)
        await track_federation_memory_changes(tx, [memory_id])
        changed = await ops.execute(
            "UPDATE memories SET content = ?, verbatim_content = ?, metadata = ?, "
            f"{revision}archived_at = NULL, updated = ? WHERE {' AND '.join(predicates)}",
            *params,
        )
        if changed != 1:
            raise RuntimeError(f"memory {memory_id!r} was not restored")
        if await ops.execute("DELETE FROM memory_archive WHERE " + archive_where, *archive_params) != 1:
            raise RuntimeError(f"archive for memory {memory_id!r} changed during restore")
        from mnemos.core.config import audit_chain_enabled_flag as audit_chain_enabled

        if audit_chain_enabled():
            from mnemos.audit.route_helper import fetch_audit_snapshot, write_transaction_audit

            # Same transaction handle as the restore above, so the audit
            # entry sees the post-restore row and commits with it.
            restored = await fetch_audit_snapshot(tx, memory_id)
            await write_transaction_audit(
                tx, op="update", memory_id_str=memory_id, snapshot=restored, writer_id=restored_by
            )

    async def fetch_persephone_status(self, tx: Transaction, *, namespace: str | None) -> tuple[int, Any, Any]:
        ops = _ops(tx)
        # Two fully static statements per query (with and without a namespace
        # scope) rather than an interpolated WHERE tail: the namespace travels
        # as a bound value in both, and no fragment is spliced into the text.
        if namespace is None:
            archive_row = await ops.fetchone(
                "SELECT COUNT(*) AS archived_count, MAX(a.archived_at) AS last_run_at "
                "FROM memory_archive a JOIN memories m ON m.id = a.id"
            )
            oldest = await ops.scalar(
                "SELECT MIN(COALESCE(last_recalled_at, created)) FROM memories "
                "WHERE deleted_at IS NULL AND archived_at IS NULL "
                "AND consolidated_into IS NULL"
            )
        else:
            archive_row = await ops.fetchone(
                "SELECT COUNT(*) AS archived_count, MAX(a.archived_at) AS last_run_at "
                "FROM memory_archive a JOIN memories m ON m.id = a.id "
                "WHERE m.namespace = ?",
                namespace,
            )
            oldest = await ops.scalar(
                "SELECT MIN(COALESCE(last_recalled_at, created)) FROM memories "
                "WHERE deleted_at IS NULL AND archived_at IS NULL "
                "AND consolidated_into IS NULL AND namespace = ?",
                namespace,
            )
        return (
            int(_row_get(archive_row, "archived_count") or 0) if archive_row else 0,
            _row_get(archive_row, "last_run_at") if archive_row else None,
            oldest,
        )

    # ── GRAEAE provider manifest ─────────────────────────────────────────

    async def reload_graeae_providers(
        self,
        engine: Any,
        *,
        records: Mapping[str, Sequence[Any]],
    ) -> dict[str, str]:
        """Hand the GRAEAE engine registry records to rotate model_ids.

        ``records`` maps a GRAEAE provider name to the ordered
        ``ModelRecord`` list the route read through the
        ``ModelRegistryRepository`` ABC. The engine owns candidate
        ranking and the live probe; this method only shapes the input and
        returns the ``{provider: "old -> new"}`` change map. No pool is
        consulted on either side of the call.
        """
        shaped = {name: list(models) for name, models in records.items() if models}
        if not shaped:
            return {}
        return await engine.reload_from_records(shaped)

    # ── Deletion log read path ───────────────────────────────────────────

    async def fetch_deletion_log(
        self,
        tx: Transaction,
        *,
        from_ts: datetime,
        to_ts: datetime,
        owner_id: str | None,
        page: int,
        page_size: int,
    ) -> tuple[list[Any], int]:
        ops = _ops(tx)
        if ops.dialect == "db2":
            from mnemos.persistence.db2 import require_deletion_log_times

            await require_deletion_log_times(tx)
        # Every clause below is a fixed fragment; all values travel in
        # ``args`` (or the trailing limit/offset) as bound parameters.
        clauses = ["requested_at >= ?", "requested_at <= ?"]
        args: list[Any] = [from_ts, to_ts]
        if owner_id:
            clauses.append("owner_id = ?")
            args.append(owner_id)
        where = " AND ".join(clauses)
        total = int(await ops.scalar(f"SELECT COUNT(*) FROM deletion_log WHERE {where}", *args) or 0)
        offset = (page - 1) * page_size
        order = "ORDER BY requested_at DESC, executed_at DESC, id DESC"
        if ops.dialect in _FETCH_FIRST_DIALECTS:
            # Windowed window-subset: portable across Oracle and Db2 and
            # keeps the page bounds as bound values.
            rows = await ops.fetchall(
                "SELECT * FROM (SELECT q.*, ROW_NUMBER() OVER ("
                f"{order}) AS rn FROM deletion_log q WHERE {where}) "
                "WHERE rn > ? AND rn <= ?",
                *args,
                offset,
                offset + page_size,
            )
        else:
            rows = await ops.fetchall(
                f"SELECT * FROM deletion_log WHERE {where} {order} LIMIT ? OFFSET ?",
                *args,
                page_size,
                offset,
            )
        for row in rows:
            source = _row_get(row, "source")
            if isinstance(source, str):
                try:
                    row["source"] = json.loads(source)
                except json.JSONDecodeError:
                    row["source"] = []
        return rows, total

    # ── Deletion-request lifecycle ───────────────────────────────────────

    async def create_deletion_request(
        self,
        tx: Transaction,
        *,
        target_user_id: str,
        target_namespace: str | None,
        requested_by: str,
        notes: str | None,
    ) -> Any:
        ops = _ops(tx)
        if ops.dialect == "mysql":
            # MySQL/MariaDB: a transaction-scoped named lock serialises the
            # NULL-vs-specific overlap check that a nullable unique key
            # cannot represent.
            lock_name = f"mnemos:deletion:{hashlib.sha256(target_user_id.encode()).hexdigest()}"
            acquired = await ops.scalar("SELECT GET_LOCK(?, ?)", lock_name, 10)
            if int(acquired or 0) != 1:
                raise RuntimeError("timed out acquiring deletion-request scope lock")
            hold = getattr(tx, "hold_named_lock", None)
            if callable(hold):
                hold(lock_name)
        elif ops.dialect == "postgres":
            # Postgres: a transaction-scoped advisory lock keyed by the
            # target user, so the overlap check and the insert run while no
            # other creator for the same user can slip between them. The key
            # is derived from the target id only, never from caller input, so
            # it is a fixed fragment with one bound value.
            lock_key = _advisory_lock_key(target_user_id)
            await ops.execute("SELECT pg_advisory_xact_lock(?)", lock_key)
        elif ops.dialect in _FETCH_FIRST_DIALECTS:
            # Oracle/Db2 have no transaction-scoped advisory lock. Request
            # creation is rare; a short table lock is the portable way to
            # serialise the overlap check.
            await ops.execute("LOCK TABLE deletion_requests IN EXCLUSIVE MODE")
        else:
            # SQLite serialises writers for the whole transaction itself, so
            # its connection-level write lock already fences the overlap
            # check; no extra statement is needed.
            pass
        status_predicate, status_values = _overlap_predicate()
        overlap = await ops.fetchone(
            "SELECT id, target_namespace, status FROM deletion_requests "
            "WHERE target_user_id = ? "
            f"AND {status_predicate} "
            f"AND {_scope_match(ops.dialect)}",
            target_user_id,
            *status_values,
            target_namespace,
            target_namespace,
        )
        if overlap is not None:
            raise DeletionRequestOverlapError(overlap)
        request_id = str(uuid.uuid4())
        try:
            await ops.execute(
                "INSERT INTO deletion_requests "
                "(id, target_user_id, target_namespace, requested_by, notes, status) "
                "VALUES (?, ?, ?, ?, ?, 'requested')",
                request_id,
                target_user_id,
                target_namespace,
                requested_by,
                notes,
            )
        except Exception as exc:
            if _is_duplicate_key(exc):
                raise DeletionRequestActiveDuplicateError from exc
            raise
        row = await ops.fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)
        if row is None:
            raise RuntimeError("created deletion request could not be read back")
        return row

    async def list_deletion_requests(
        self,
        tx: Transaction,
        *,
        status: str | None,
        target_user_id: str | None,
        limit: int,
    ) -> list[Any]:
        ops = _ops(tx)
        clauses: list[str] = []
        args: list[Any] = []
        if status:
            clauses.append("status = ?")
            args.append(status)
        if target_user_id:
            clauses.append("target_user_id = ?")
            args.append(target_user_id)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        ordered = f"SELECT * FROM deletion_requests{where} ORDER BY requested_at DESC"
        # Clauses above are fixed fragments; the limit travels as a bound
        # value rendered for the engine by _limited().
        sql, tail = _limited(ordered, ops.dialect, limit)
        return await ops.fetchall(sql, *args, *tail)

    async def get_deletion_request(self, tx: Transaction, request_id: str) -> Any | None:
        return await _ops(tx).fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)

    async def confirm_deletion_request(self, tx: Transaction, request_id: str) -> Any | None:
        ops = _ops(tx)
        changed = await ops.execute(
            "UPDATE deletion_requests SET status = 'confirmed', "
            "confirmed_at = COALESCE(confirmed_at, ?) WHERE id = ? "
            "AND status IN ('requested', 'confirmed')",
            datetime.now(timezone.utc),
            request_id,
        )
        if not changed:
            return None
        return await ops.fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)

    async def cancel_deletion_request(self, tx: Transaction, request_id: str) -> Any | None:
        ops = _ops(tx)
        changed = await ops.execute(
            "UPDATE deletion_requests SET status = 'cancelled' WHERE id = ? AND status IN ('requested', 'confirmed')",
            request_id,
        )
        if not changed:
            return None
        return await ops.fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)

    async def fetch_deletion_request_status(self, tx: Transaction, request_id: str) -> Any | None:
        return await _ops(tx).fetchone("SELECT status FROM deletion_requests WHERE id = ?", request_id)

    async def lock_deletion_request(self, tx: Transaction, request_id: str) -> Any | None:
        ops = _ops(tx)
        # Two fixed statements rather than an interpolated clause: SQLite
        # serialises writers itself, every server engine takes a row lock.
        if ops.dialect == "sqlite":
            sql = "SELECT * FROM deletion_requests WHERE id = ?"
        else:
            sql = "SELECT * FROM deletion_requests WHERE id = ? FOR UPDATE"
        return await ops.fetchone(sql, request_id)

    async def restore_soft_deleted_request(self, tx: Transaction, *, request_id: str, existing: Any) -> Any | None:
        ops = _ops(tx)
        from mnemos.persistence.worker_lifecycle import restore_soft_deleted_target as restore_portable

        # Claim the status transition first. The guard is part of the UPDATE
        # predicate, so a concurrent operator that already moved the row out
        # of ``soft_deleted`` wins and this call records no change. Doing the
        # guarded update before the scope restore keeps the two coupled: the
        # scope is resurrected only by the caller that actually claimed the
        # transition, never by a loser that would leave restored rows behind.
        changed = await ops.execute(
            "UPDATE deletion_requests SET status = 'restored', restored_at = ? "
            "WHERE id = ? AND status = 'soft_deleted'",
            datetime.now(timezone.utc),
            request_id,
        )
        if changed != 1:
            # The row moved out of ``soft_deleted`` between the caller's
            # lock and this update; the caller reports a conflict, not a
            # successful restore.
            return None
        await restore_portable(
            tx,
            memories=self._memories,
            user_id=_row_get(existing, "target_user_id"),
            namespace=_row_get(existing, "target_namespace"),
            soft_deleted_at=_row_get(existing, "soft_deleted_at"),
        )
        return await ops.fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)

    async def force_purge_soft_deleted_request(
        self,
        tx: Transaction,
        *,
        request_id: str,
        existing: Any,
        requested_by: str,
        reason: str | None,
    ) -> Any | None:
        ops = _ops(tx)
        from mnemos.persistence.worker_lifecycle import hard_delete_target as hard_delete_portable

        # Claim the status transition before the irreversible scope hard
        # delete, mirroring restore_soft_deleted_request: a caller that does
        # not win the guarded transition must not erase rows. Both the claim
        # and the delete run on the caller's single transaction, so if the
        # hard delete raises the claim rolls back with it and the request is
        # never left marked ``hard_deleted`` over data that still exists.
        changed = await ops.execute(
            "UPDATE deletion_requests SET status = 'hard_deleted', hard_deleted_at = ? "
            "WHERE id = ? AND status = 'soft_deleted'",
            datetime.now(timezone.utc),
            request_id,
        )
        if changed != 1:
            return None
        request = dict(existing)
        # The request being purged is exactly ``request_id``; pin it so a
        # stale ``existing`` row cannot redirect the delete to another id.
        request["id"] = request_id
        request.update(
            requested_by=requested_by,
            request_kind="admin_purge",
            notes=reason,
            source=["admin.force_purge_deletion_request", request_id],
        )
        await hard_delete_portable(tx, request, records=getattr(self, "_source_records", None))
        # Read the row back inside the same transaction so the returned state
        # is the one the hard delete committed with, not a pre-delete view.
        return await ops.fetchone("SELECT * FROM deletion_requests WHERE id = ?", request_id)
