"""In-repository version snapshots for backends without a snapshot trigger.

PostgreSQL records memory history with the ``mnemos_version_snapshot()``
trigger and SQLite writes the same rows from its repository
(``SqliteMemoryRepository._write_version_snapshot``). MySQL, MariaDB, Oracle
and Db2 have no such trigger, so their memory repositories mix in
:class:`VersionSnapshotMixin`, which writes the same rows inside the caller's
transaction:

* ``insert_memory`` records a ``create`` version;
* ``update_memory`` records an ``update`` version when the stored value of a
  versioned column (:data:`VERSIONED_COLUMNS`) actually changes. A write that
  leaves every versioned value as it was records nothing;
* the transaction-scoped suppression flag set by
  ``set_suppress_version_snapshot`` skips both, exactly as on SQLite.

Current versions use ``INSERT ... SELECT``. The first edit of an unversioned
row also records its locked pre-write image. The repository write methods
carry no actor, so ``snapshot_by`` is ``NULL`` here just as it is on SQLite.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
from typing import Any

from mnemos.persistence.branch_log import usable_branch_head
from mnemos.persistence.worker_lifecycle import _Ops

logger = logging.getLogger(__name__)

__all__ = [
    "VERSIONED_COLUMNS",
    "VersionSnapshotMixin",
    "_metadata_canonical",
    "_versioned_value_changed",
    "branch_row_id",
    "new_version_id",
    "report_repeated_version_numbers",
    "versioned_columns_touched",
]

#: Columns whose change mints a version, in the order the PostgreSQL trigger
#: lists them (``OLD.x IS DISTINCT FROM NEW.x``).
VERSIONED_COLUMNS: tuple[str, ...] = (
    "content",
    "category",
    "subcategory",
    "metadata",
    "verbatim_content",
    "permission_mode",
    "namespace",
    "owner_id",
)

# Group and provenance are recorded but their changes alone do not make a version.
_IMAGE_COLUMNS = (
    "category", "subcategory", "permission_mode", "namespace", "owner_id", "group_id",
    "source_model", "source_provider", "source_session", "source_agent",
    # Oracle binds long values last.
    "content", "metadata", "verbatim_content",
)

# Oracle and Db2 allow these values to be NULL on memories only. A reserved
# value in either identity column keeps the version restricted until verified.
UNRESOLVED_IDENTITY = "[mnemos-unresolved]"
MISSING_CONTENT = "[No recorded content]"


def resolved_version_scope(prefix: str = "") -> str:
    """Ordinary history reads and exports require both historical identities."""
    return (
        f"{prefix}owner_id <> '{UNRESOLVED_IDENTITY}' "
        f"AND {prefix}namespace <> '{UNRESOLVED_IDENTITY}'"
    )


def new_version_id() -> str:
    """Id of a new ``memory_versions`` row: a UUID, the type PostgreSQL stores."""
    return str(uuid.uuid4())


#: Width of ``memory_branches.id`` on Oracle and Db2, in bytes.
_BRANCH_ID_BYTES = 100


def branch_row_id(memory_id: str, name: str) -> str:
    """The surrogate key of a branch row on Oracle and Db2.

    ``<memory>:<branch>`` when it fits the column and can be read only one way,
    else a digest of both values: a memory id may use the whole width by
    itself, and either value may contain the separator. Rows are looked up by
    ``(memory_id, name)``, so a row stored under another key stays valid.
    """
    plain = f"{memory_id}:{name}"
    # "branch" is the prefix of the digest form, so it is not used in the plain one.
    if (
        memory_id != "branch"
        and ":" not in memory_id
        and ":" not in name
        and len(plain.encode("utf-8")) <= _BRANCH_ID_BYTES
    ):
        return plain
    text = f"{len(memory_id)}:{plain}"
    return f"branch:{hashlib.sha256(text.encode('utf-8')).hexdigest()}"


async def report_repeated_version_numbers(pool: Any, call: Any) -> int:
    """Log the branches whose history repeats a version number (Oracle, Db2).

    Migration 0100 counts all stored versions. Numbered reads check the
    undeleted rows in scope. Returns how many numbers repeat.
    """
    try:
        async with pool.acquire() as conn:
            cursor = await call(conn.cursor)
            try:
                await call(
                    cursor.execute,
                    "SELECT memory_id, branch, version_num, COUNT(*) FROM memory_versions "
                    "GROUP BY memory_id, branch, version_num HAVING COUNT(*) > 1",
                )
                rows = await call(cursor.fetchall) or []
            finally:
                await call(cursor.close)
    except Exception:
        logger.warning("the check for repeated version numbers could not run", exc_info=True)
        return 0
    if rows:
        logger.error(
            "memory_versions repeats %d version number(s), first at %s (memory, branch, number). "
            "Verify stored versions before installing the unique index of migration 0100. "
            "See docs/version_number_reconciliation.md.",
            len(rows),
            tuple(rows[0])[:3],
        )
    return len(rows)


def versioned_columns_touched(columns: Any) -> list[str]:
    """Versioned columns named by a write, in :data:`VERSIONED_COLUMNS` order."""
    named = set(columns)
    return [column for column in VERSIONED_COLUMNS if column in named]


def _versioned_value_changed(old: Any, new: Any, column: str) -> bool:
    """IS DISTINCT FROM for the eight versioned columns.

    Mirrors the Postgres trigger's UPDATE guard: NULL is distinct from
    any non-NULL, and for ``metadata`` (stored TEXT, callers pass dicts
    or JSON strings) both sides are compared in canonical JSON form so
    ``{"a": 1}`` vs ``'{"a": 1}'`` is not a phantom change. Everything
    else compares as text, matching the trigger's row-type comparison.
    """
    if column == "metadata":
        return _metadata_canonical(old) != _metadata_canonical(new)
    if old is None or new is None:
        return old is not new
    return str(old) != str(new)


def _metadata_canonical(value: Any) -> str:
    """Canonical JSON for metadata comparison; unparseable stays raw."""
    if value is None:
        return ""
    if isinstance(value, str):
        try:
            return json.dumps(json.loads(value), sort_keys=True, separators=(",", ":"))
        except (json.JSONDecodeError, ValueError):
            return value
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError):
        return str(value)


def _is_duplicate_key(exc: BaseException) -> bool:
    """MySQL / MariaDB duplicate-key error (1062)."""
    args = getattr(exc, "args", ())
    return bool(args) and args[0] == 1062


# Row-lock suffix for the pre-write read of the live row. The lock is the one
# the UPDATE that follows takes anyway; taking it one statement earlier makes
# the "did a versioned value change" comparison read the row as it will be
# when the UPDATE runs, not as a concurrent writer left it a moment before.
_ROW_LOCK = {
    "mysql": " FOR UPDATE",
    "oracle": " FOR UPDATE",
    "db2": " WITH RS USE AND KEEP UPDATE LOCKS",
}

_VERSION_COLUMNS = (
    "id, memory_id, version_num, content, category, subcategory, metadata, "
    "verbatim_content, owner_id, namespace, permission_mode, "
    "source_model, source_provider, source_session, source_agent, "
    "snapshot_by, change_type, commit_hash, parent_version_id, branch"
)


def _insert_version_sql(dialect: str, *, lifecycle: bool = False) -> str:
    """``INSERT ... SELECT`` copying the live row into ``memory_versions``.

    Bind order: version id, version number, snapshot_by, change_type,
    commit_hash, parent_version_id, branch, memory id.
    """
    if dialect == "db2":
        # Db2 cannot infer the type of a bare parameter marker in a select
        # list (SQL0418N), so every marker there is cast.
        text, number = "CAST(? AS VARCHAR(256))", "CAST(? AS INTEGER)"
    else:
        text = number = "?"
    content = "m.content"
    identity = "m.owner_id, m.namespace"
    if dialect in {"oracle", "db2"}:
        clob = "TO_CLOB" if dialect == "oracle" else "CLOB"
        content = f"COALESCE(m.content, {clob}('{MISSING_CONTENT}'))"
        identity = f"COALESCE(m.owner_id, '{UNRESOLVED_IDENTITY}'), COALESCE(m.namespace, '{UNRESOLVED_IDENTITY}')"
    deleted_column = ", deleted_at" if lifecycle else ""
    deleted_value = ", m.deleted_at" if lifecycle else ""
    return (
        f"INSERT INTO memory_versions ({_VERSION_COLUMNS}, group_id{deleted_column}) "
        f"SELECT {text}, m.id, {number}, {content}, m.category, m.subcategory, m.metadata, m.verbatim_content, "
        f"{identity}, COALESCE(m.permission_mode, 600), "
        "m.source_model, m.source_provider, m.source_session, m.source_agent, "
        f"{text}, {text}, {text}, {text}, {text}, m.group_id{deleted_value} "
        "FROM memories m WHERE m.id = ?"
    )


_BACKFILL_MARKER = "initial-version-backfill"
_BACKFILL_SCOPE = {"owner_id": "system", "namespace": "schema"}
_BACKFILL_ATTEMPTS = 3


async def backfill_initial_versions(backend: Any) -> None:
    """Record the current image of each memory with no stored version, once.

    A stored marker skips the scan on later starts. Each memory has its own
    short transaction; one that keeps failing is left for the next start.
    """
    from mnemos.persistence.worker_lifecycle import transaction_dialect

    async with backend.transactional() as tx:
        if await backend.state_kv.get(tx, _BACKFILL_MARKER, **_BACKFILL_SCOPE):
            return
    after, left = None, 0
    while True:
        async with backend.transactional() as tx:
            ops = _Ops(tx, transaction_dialect(tx))
            limit = " LIMIT 100" if ops.dialect == "mysql" else " FETCH FIRST 100 ROWS ONLY"
            boundary = "" if after is None else " AND m.id > ?"
            params = () if after is None else (after,)
            candidates = await ops.fetchall(
                "SELECT m.id FROM memories m WHERE m.federation_source IS NULL AND NOT EXISTS "
                "(SELECT 1 FROM memory_versions v WHERE v.memory_id = m.id)"
                f"{boundary} ORDER BY m.id{limit}",
                *params,
            )
        for candidate in candidates:
            if not await _backfill_one(backend, candidate["id"]):
                left += 1
        if len(candidates) < 100:
            break
        after = candidates[-1]["id"]
    if left:
        logger.warning("Initial version history: %d memories left for the next start", left)
        return
    try:
        async with backend.transactional() as tx:
            await backend.state_kv.set(tx, _BACKFILL_MARKER, "done", **_BACKFILL_SCOPE)
    except Exception:
        # Another replica may have stored it; otherwise the next start rescans.
        logger.warning("Initial version history marker was not stored", exc_info=True)


async def _backfill_one(backend: Any, memory_id: str) -> bool:
    from mnemos.persistence.worker_lifecycle import row_lock, transaction_dialect

    for attempt in range(_BACKFILL_ATTEMPTS):
        try:
            async with backend.transactional() as tx:
                ops = _Ops(tx, transaction_dialect(tx))
                live = await ops.fetchone(
                    "SELECT content, deleted_at FROM memories WHERE id = ?" + row_lock(ops), memory_id,
                )
                # Recheck after locking: a normal writer or another upgrader
                # may already have recorded history since the candidate read.
                if live is None or await ops.scalar("SELECT 1 FROM memory_versions WHERE memory_id = ?", memory_id):
                    return True
                version_id = new_version_id()
                content = MISSING_CONTENT if live["content"] is None else live["content"]
                digest = hashlib.sha256(f"{memory_id}|1|{content}".encode("utf-8")).hexdigest()
                await ops.execute(
                    _insert_version_sql(ops.dialect, lifecycle=True),
                    version_id, 1, None, "create", digest, None, "main", memory_id,
                )
                await backend.memory_branches.upsert_memory_branch_head(
                    tx, memory_id=memory_id, branch="main", head_version_id=version_id,
                )
                if live["deleted_at"] is not None:
                    await ops.execute(
                        "UPDATE memory_branches SET deleted_at = "
                        "(SELECT deleted_at FROM memories WHERE id = ?) WHERE memory_id = ? AND name = 'main'",
                        memory_id, memory_id,
                    )
            return True
        except Exception:
            if attempt + 1 == _BACKFILL_ATTEMPTS:
                logger.warning("Initial version history failed for one memory", exc_info=True)
                return False
            await asyncio.sleep(0.1 * (attempt + 1))
    return False


async def snapshot_consolidation_release(ops: _Ops, row: dict[str, Any]) -> None:
    """Record a pointer release, including the deletion state of the survivor.

    Consolidation columns are outside the version trigger's field list.
    Identify this update by its writer and keep a restorable branch and
    its new snapshot under the same deletion timestamp as the memory.
    """
    mid = row["id"]
    writer = "system:consolidation-release"
    lock = " FOR UPDATE" if ops.dialect == "mysql" else ""
    limit = " FETCH FIRST 1 ROW ONLY" if ops.dialect in {"oracle", "db2"} else " LIMIT 1"
    latest = await ops.fetchone(
        "SELECT version_num FROM memory_versions WHERE memory_id = ? AND branch = 'main' "
        "AND version_num IS NOT NULL ORDER BY version_num DESC"
        + limit + lock,
        mid,
    )
    number = int(latest["version_num"]) + 1 if latest else 1
    branch = await ops.fetchone(
        "SELECT head_version_id, deleted_at FROM memory_branches WHERE memory_id = ? AND name = 'main'" + lock,
        mid,
    )
    deleted = row["deleted_at"]
    if deleted is not None and branch and branch["deleted_at"] == deleted:
        parent = await ops.scalar(
            "SELECT id FROM memory_versions WHERE id = ? AND memory_id = ? AND deleted_at = ?" + lock,
            branch["head_version_id"], mid, deleted,
        )
    else:
        parent = await usable_branch_head(ops.tx, mid, "main", ops=ops, locking=bool(lock))
    version_id = uuid.uuid4() if ops.dialect == "postgres" else new_version_id()
    if ops.dialect == "postgres" and parent is not None:
        parent = uuid.UUID(str(parent))
    content = MISSING_CONTENT if row["content"] is None else row["content"]
    digest = hashlib.sha256(f"{mid}|{number}|{content}".encode("utf-8")).hexdigest()
    await ops.execute(
        _insert_version_sql(ops.dialect, lifecycle=True),
        version_id, number, writer, "update", digest, parent, "main", mid,
    )
    if branch:
        await ops.execute(
            "UPDATE memory_branches SET head_version_id = ?, "
            "deleted_at = (SELECT deleted_at FROM memories WHERE id = ?) WHERE memory_id = ? AND name = 'main'",
            version_id, mid, mid,
        )
    elif ops.dialect in {"oracle", "db2"}:
        await ops.execute(
            "INSERT INTO memory_branches (id, memory_id, name, head_version_id, created_by, deleted_at) "
            "VALUES (?, ?, 'main', ?, ?, ?)",
            branch_row_id(mid, "main"), mid, version_id, writer, deleted,
        )
    else:
        await ops.execute(
            "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by, deleted_at) "
            "VALUES (?, 'main', ?, ?, ?)",
            mid, version_id, writer, deleted,
        )


class VersionSnapshotMixin:
    """Version-snapshot writes shared by the trigger-less memory repositories."""

    #: ``_Ops`` dialect of the repository mixing this in.
    _version_snapshot_dialect: str = ""

    async def _version_snapshot_suppressed(self, tx: Any) -> bool:
        """Return True when the import path asked to skip snapshots this tx."""
        try:
            return bool(getattr(tx, "_suppress_version_snapshot", False))
        except Exception:
            return False

    def _version_snapshot_ops(self, tx: Any) -> _Ops:
        return _Ops(tx, self._version_snapshot_dialect)

    async def _read_versioned_image(self, tx: Any, memory_id: str, *, lock: bool = False) -> dict[str, Any] | None:
        """Read the versioned columns of the live row inside ``tx``."""
        suffix = _ROW_LOCK[self._version_snapshot_dialect] if lock else ""
        return await self._version_snapshot_ops(tx).fetchone(
            f"SELECT {', '.join(_IMAGE_COLUMNS)} FROM memories WHERE id = ?{suffix}",
            memory_id,
        )

    async def _version_snapshot_gate(self, tx: Any, columns: Any, fields: dict[str, Any]) -> list[str]:
        """Versioned columns an update must compare, or ``[]`` to skip history.

        Same rule as the SQLite repository: a write that names no versioned
        column, a consolidation stamp, and a suppressed transaction record no
        version.
        """
        touched = versioned_columns_touched(columns)
        if not touched or "consolidated_at" in fields:
            return []
        if await self._version_snapshot_suppressed(tx):
            return []
        return touched

    async def _snapshot_created_memory(self, tx: Any, *, memory_id: str, content: str | None) -> None:
        """Record the ``create`` version of a row ``insert_memory`` just wrote."""
        if await self._version_snapshot_suppressed(tx):
            return
        await self._write_version_snapshot(
            tx,
            memory_id=memory_id,
            branch="main",
            change_type="create",
            snapshot_by=None,
            content=content,
        )

    async def _snapshot_consolidation_update(
        self, tx: Any, memory_id: str, before: dict[str, Any] | None
    ) -> None:
        """Record the versioned changes made by consolidation or rollback."""
        if await self._version_snapshot_suppressed(tx):
            return
        await self._snapshot_updated_memory(
            tx, memory_id=memory_id, touched=["permission_mode", "metadata"], before=before,
        )

    async def _snapshot_updated_memory(
        self,
        tx: Any,
        *,
        memory_id: str,
        touched: list[str],
        before: dict[str, Any] | None,
    ) -> None:
        """Record an ``update`` version when a versioned value changed.

        ``before`` is the image read before the UPDATE; the image after it is
        read here, in the same transaction. Comparing stored values (not the
        values the caller sent) keeps engine normalization, such as Oracle
        storing ``''`` as NULL, from minting a version for a write that
        changed nothing. A missing ``before`` fails toward writing history.
        """
        after = await self._read_versioned_image(tx, memory_id)
        if after is None:
            return
        if before is not None and not any(
            _versioned_value_changed(before.get(column), after.get(column), column) for column in touched
        ):
            return
        if before is not None:
            await self._write_baseline_snapshot(tx, memory_id=memory_id, before=before)
        await self._write_version_snapshot(
            tx,
            memory_id=memory_id,
            branch="main",
            change_type="update",
            snapshot_by=None,
            content=after.get("content"),
        )

    async def _write_baseline_snapshot(self, tx: Any, *, memory_id: str, before: dict[str, Any]) -> None:
        """Record version 1 of a memory that has none, from its pre-write image.

        Rows stored before this engine kept history have no version, so the
        first edit records what the row held until now ahead of what it holds
        after. A restored main line can start at any positive number.
        """
        ops = self._version_snapshot_ops(tx)
        mysql = self._version_snapshot_dialect == "mysql"
        probe = "SELECT id FROM memory_versions WHERE memory_id = ? AND branch = ?"
        if mysql:
            # Use the consistent view only to find a candidate. Locking an
            # empty index range before inserting can deadlock first edits of
            # unrelated memories. Verify any candidate by its primary key.
            candidate = await ops.fetchone(probe + " LIMIT 1", memory_id, "main")
            if candidate and await ops.fetchone(
                probe + " AND id = ? FOR UPDATE", memory_id, "main", candidate["id"]
            ):
                return
        elif await ops.fetchone(probe, memory_id, "main"):
            return
        image = dict(before)
        if isinstance(image.get("metadata"), (dict, list)):
            image["metadata"] = json.dumps(image["metadata"])
        for column in ("owner_id", "namespace"):
            if image.get(column) is None:
                image[column] = UNRESOLVED_IDENTITY
        if image.get("permission_mode") is None:
            image["permission_mode"] = 600
        if image.get("content") is None:
            image["content"] = MISSING_CONTENT
        content = image["content"]
        version_id = new_version_id()
        try:
            written = await ops.execute(
                "INSERT INTO memory_versions (id, memory_id, version_num, change_type, commit_hash, branch, "
                f"{', '.join(_IMAGE_COLUMNS)}) VALUES (?, ?, 1, 'create', ?, 'main', "
                f"{', '.join('?' for _ in _IMAGE_COLUMNS)})",
                version_id,
                memory_id,
                hashlib.sha256(f"{memory_id}|1|{content}".encode("utf-8")).hexdigest(),
                *(image.get(column) for column in _IMAGE_COLUMNS),
            )
        except Exception as exc:
            if mysql and _is_duplicate_key(exc) and await ops.fetchone(
                probe + " AND version_num = 1 FOR UPDATE", memory_id, "main"
            ):
                return
            raise
        if not written:
            return
        if mysql and await ops.fetchone(
            probe + " AND id <> ? LIMIT 1 FOR UPDATE", memory_id, "main", version_id
        ):
            # The locked memory already has history outside the earlier
            # view. Discard just this transaction's provisional first row.
            await ops.execute("DELETE FROM memory_versions WHERE id = ?", version_id)
            return
        if image.get("group_id") is None and self._version_snapshot_dialect in {"oracle", "db2"}:
            # The insert trigger fills a missing group from the post-edit row.
            await ops.execute("UPDATE memory_versions SET group_id = NULL WHERE id = ?", version_id)
        await self._advance_branch_head(ops, memory_id, "main", version_id, None)

    async def _advance_branch_head(
        self, ops: _Ops, memory_id: str, branch: str, version_id: str, created_by: str | None
    ) -> None:
        """Point the branch at ``version_id``, creating the branch row if needed."""
        if self._version_snapshot_dialect == "mysql":
            # One statement: an UPDATE that matches nothing takes an InnoDB gap
            # lock, which blocks the INSERT of every writer beside it.
            await ops.execute(
                "INSERT INTO memory_branches (memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?) "
                "ON DUPLICATE KEY UPDATE head_version_id = VALUES(head_version_id), deleted_at = NULL",
                memory_id,
                branch,
                version_id,
                created_by,
            )
            return
        # Oracle and Db2 read committed data and take no gap locks, and the
        # caller holds the memory row, so one writer at a time gets here.
        advanced = await ops.execute(
            "UPDATE memory_branches SET head_version_id = ?, deleted_at = NULL WHERE memory_id = ? AND name = ?",
            version_id,
            memory_id,
            branch,
        )
        if advanced:
            return
        # Oracle and Db2 key memory_branches on a surrogate id.
        await ops.execute(
            "INSERT INTO memory_branches (id, memory_id, name, head_version_id, created_by) VALUES (?, ?, ?, ?, ?)",
            branch_row_id(memory_id, branch),
            memory_id,
            branch,
            version_id,
            created_by,
        )

    async def _write_version_snapshot(
        self,
        tx: Any,
        *,
        memory_id: str,
        branch: str,
        change_type: str,
        snapshot_by: str | None,
        content: str | None = None,
    ) -> None:
        """Write one ``memory_versions`` row and advance the branch HEAD.

        The row captures the post-write state of the live memory, numbered one
        past the branch maximum and parented to the previous HEAD (see
        :func:`~mnemos.persistence.branch_log.usable_branch_head`).

        The caller's INSERT or UPDATE on ``memories`` holds that row's lock
        for the rest of the transaction, so writers of one memory reach this
        point one at a time. Oracle and Db2 read committed data per statement,
        so the maximum read below is current. InnoDB uses locking reads for
        both the number and the parent, including on the first attempt.
        """
        if await self._version_snapshot_suppressed(tx):
            return
        dialect = self._version_snapshot_dialect
        ops = self._version_snapshot_ops(tx)
        if content is None:
            live = await ops.fetchone("SELECT content FROM memories WHERE id = ?", memory_id)
            if live is None:
                return
            content = live.get("content")
            if content is None:
                content = MISSING_CONTENT
        version_id = new_version_id()
        insert_sql = _insert_version_sql(dialect)
        locking = dialect == "mysql"
        for attempt in range(2):
            if locking and change_type == "create" and not attempt:
                # Both InnoDB tables reference the newly inserted memory.
                # Start its history without locking empty index ranges.
                next_num, parent_id = 1, None
            elif locking:
                # A locking read applies to the outer query block alone.
                latest = await ops.fetchone(
                    "SELECT id, version_num FROM memory_versions WHERE memory_id = ? AND branch = ? "
                    "ORDER BY version_num DESC LIMIT 1 FOR UPDATE",
                    memory_id,
                    branch,
                )
                next_num = int(latest["version_num"]) + 1 if latest else 1
                parent_id = await usable_branch_head(tx, memory_id, branch, ops=ops, locking=True)
            else:
                latest = await ops.fetchone(
                    "SELECT id, version_num FROM memory_versions "
                    "WHERE memory_id = ? AND branch = ? AND version_num = ("
                    "SELECT MAX(version_num) FROM memory_versions WHERE memory_id = ? AND branch = ?)",
                    memory_id,
                    branch,
                    memory_id,
                    branch,
                )
                next_num = int(latest["version_num"]) + 1 if latest else 1
                parent_id = await usable_branch_head(tx, memory_id, branch, ops=ops)
            commit_hash = hashlib.sha256(f"{memory_id}|{next_num}|{content}".encode("utf-8")).hexdigest()
            try:
                written = await ops.execute(
                    insert_sql,
                    version_id,
                    next_num,
                    snapshot_by,
                    change_type,
                    commit_hash,
                    parent_id,
                    branch,
                    memory_id,
                )
            except Exception as exc:
                if locking and not attempt and _is_duplicate_key(exc):
                    continue
                raise
            break
        if not written:
            # The live row is gone; there is nothing to point a HEAD at.
            return
        await self._advance_branch_head(ops, memory_id, branch, version_id, snapshot_by)
