"""Backend-neutral reads and writes that lossless export/import needs.

The six backends share the lifecycle workers' SQL dialect adapter.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.core.identity_sql import identity_comparison
from mnemos.core.secret_detection import VAULT_NAMESPACE
from mnemos.persistence.nats_events import track_federation_memory_changes
from mnemos.persistence.archive_format import (
    ARCHIVE_CONTENT_PREFIX,
    ARCHIVE_SCHEMA_VERSION,
    DEFAULT_ARCHIVED_BY,
    _compress_payload,
    _decompress_payload,
)
from mnemos.persistence.base import Transaction
from mnemos.persistence.worker_lifecycle import _Ops, row_lock, transaction_dialect


def _ops(tx: Transaction) -> _Ops:
    return _Ops(tx, transaction_dialect(tx))


def _marks(values: Sequence[Any]) -> str:
    return ", ".join("?" for _ in values)


def _archive_marks(ops: _Ops, values: Sequence[Any]) -> str:
    """Markers for memory ids compared with ``memory_archive.id``, which is narrower on Db2."""
    if ops.dialect == "db2":
        return ", ".join("CAST(? AS VARCHAR(100))" for _ in values)
    return _marks(values)


def _instant(value: Any) -> datetime:
    """``value`` as an aware datetime; a time without a zone is UTC."""
    moment = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=timezone.utc)


#: Row state a trusted restore carries that no insert path takes.
RESTORE_STATE_COLUMNS = ("consolidated_into", "consolidated_at", "federation_source", "federation_remote_updated")
_RESTORE_STATE_TIMES = ("consolidated_at", "federation_remote_updated")


def _derivation(row: Mapping[str, Any], *, replica: bool) -> dict[str, Any]:
    """What a row records about where it was derived from, if anything."""
    sources = row.get("source_memories")
    if isinstance(sources, str):
        sources = json.loads(sources or "[]")
    run = row.get("morpheus_run_id")
    if not (sources or run or replica or row.get("provenance")):
        return {}
    values = {
        "provenance": row.get("provenance"),
        "morpheus_run_id": None if run is None else str(run),
        "source_memory_ids": [str(item) for item in sources or ()] or None,
    }
    return {name: value for name, value in values.items() if value is not None}


async def read_memory_archives(
    ops: _Ops, memory_ids: Sequence[str], *, current: bool = False
) -> dict[str, dict[str, Any]]:
    """The archive entries of ``memory_ids``, read through ``ops``.

    ``current`` asks for committed state as of now where the store's plain
    read would show the transaction's earlier view.
    """
    ids = [str(item) for item in memory_ids]
    found: dict[str, dict[str, Any]] = {}
    suffix = " LOCK IN SHARE MODE" if current and ops.dialect == "mysql" else ""
    for start in range(0, len(ids), 100):
        chunk = ids[start : start + 100]
        rows = await ops.fetchall(
            "SELECT id, archived_at, archived_by, compressed_content, compression_algo FROM memory_archive "
            f"WHERE id IN ({_archive_marks(ops, chunk)}){suffix}",
            *chunk,
        )
        for row in rows:
            if row.get("compressed_content") is None or row.get("compression_algo") != "zstd":
                continue
            try:
                payload = _decompress_payload(row["compressed_content"])
            except ValueError:
                continue
            found[str(row["id"])] = {
                "archived_at": _instant(row["archived_at"]).isoformat(),
                "archived_by": row.get("archived_by"),
                "memory": payload["memory"],
            }
    return found


class MemoryLineagePortabilityMixin:
    """Lineage columns and archive entries that have no insert path of their own."""

    async def fetch_restore_state(self, tx: Transaction, memory_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """``{memory id: {column: value}}`` of :data:`RESTORE_STATE_COLUMNS` that are set."""
        ops = _ops(tx)
        sources = (
            "COALESCE(source_memories, source_memory_ids) AS source_memories"
            if ops.dialect == "sqlite" else "source_memories"
        )
        ids = [str(item) for item in memory_ids]
        found: dict[str, dict[str, Any]] = {}
        for start in range(0, len(ids), 100):
            chunk = ids[start : start + 100]
            rows = await ops.fetchall(
                f"SELECT id, {', '.join(RESTORE_STATE_COLUMNS)}, provenance, morpheus_run_id, {sources} "
                f"FROM memories WHERE id IN ({_marks(chunk)})",
                *chunk,
            )
            for row in rows:
                state = {name: row.get(name) for name in RESTORE_STATE_COLUMNS if row.get(name) is not None}
                for name in _RESTORE_STATE_TIMES:
                    if isinstance(state.get(name), datetime):
                        state[name] = _instant(state[name]).isoformat()
                derivation = _derivation(row, replica=row.get("federation_source") is not None)
                if derivation:
                    state["derivation"] = derivation
                if state:
                    found[str(row["id"])] = state
        return found

    async def restore_memory_state(self, tx: Transaction, memory_id: str, state: Mapping[str, Any]) -> None:
        """Set the carried state of a restored memory; no timestamp changes."""
        ops = _ops(tx)
        values = {name: str(state[name]) for name in RESTORE_STATE_COLUMNS if state.get(name) is not None}
        if not values:
            return
        binds = dict.fromkeys(values, "?")
        for name in (field for field in _RESTORE_STATE_TIMES if field in values):
            try:
                moment = _instant(values[name]).astimezone(timezone.utc)
            except (ValueError, OverflowError) as exc:
                raise ValueError(f"{name} must be a timestamp") from exc
            if ops.dialect == "oracle":
                utc_text = moment.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
                values[name] = f"{utc_text} +00:00"
                binds[name] = "TO_TIMESTAMP_TZ(?, 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM')"
            elif ops.dialect != "sqlite":
                values[name] = moment if ops.dialect == "postgres" else moment.replace(tzinfo=None)
        assignments = ", ".join(f"{column} = {bind}" for column, bind in binds.items())
        await track_federation_memory_changes(tx, [memory_id])
        await ops.execute(f"UPDATE memories SET {assignments} WHERE id = ?", *values.values(), memory_id)

    async def fetch_memory_archives(self, tx: Transaction, memory_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """``{memory id: {archived_at, archived_by, memory}}`` for the archived memories.

        An entry without a readable payload, such as one written before the
        payload was stored, is left out.
        """
        return await read_memory_archives(_ops(tx), memory_ids)

    async def restore_memory_archive(
        self, tx: Transaction, memory_id: str, archive: Mapping[str, Any], *, keep_text: bool = False
    ) -> None:
        """Put a restored memory back into its archived state.

        ``archive`` is an entry of :meth:`fetch_memory_archives`. The live row
        exists already; it gets the archive marker and the entry gets the body.
        ``keep_text`` leaves the row's own text in place, for a memory that was
        edited after it was archived.
        """
        ops = _ops(tx)
        memory = {**archive["memory"], "id": memory_id}
        compressed, original_size = _compress_payload({"schema_version": ARCHIVE_SCHEMA_VERSION, "memory": memory})
        archived_at = _instant(archive.get("archived_at") or datetime.now(timezone.utc))
        values: dict[str, Any] = {"id": memory_id}
        if ops.dialect in {"oracle", "db2"}:
            # Older columns that are still NOT NULL on these engines.
            # An empty string is NULL to Oracle; the entry's payload holds the body.
            values.update(original_memory_id=memory_id, content=memory["content"] or " ", metadata="{}")
        values.update(
            archived_at=archived_at,
            archived_by=archive.get("archived_by") or DEFAULT_ARCHIVED_BY,
            compressed_content=compressed,
            compression_algo="zstd",
            original_size_bytes=original_size,
            compressed_size_bytes=len(compressed),
            schema_version=ARCHIVE_SCHEMA_VERSION,
        )
        await ops.execute(
            f"INSERT INTO memory_archive ({', '.join(values)}) VALUES ({_marks(list(values))})", *values.values()
        )
        await track_federation_memory_changes(tx, [memory_id])
        if keep_text:
            await ops.execute("UPDATE memories SET archived_at = ? WHERE id = ?", archived_at, memory_id)
            return
        await ops.execute("UPDATE memories SET content = ?, verbatim_content = NULL, archived_at = ? WHERE id = ?",
            f"{ARCHIVE_CONTENT_PREFIX}{memory_id}",
            archived_at,
            memory_id,
        )

    async def restore_memory_lineage(
        self,
        tx: Transaction,
        memory_id: str,
        *,
        provenance: str | None,
        morpheus_run_id: str | None,
        source_memory_ids: Sequence[str] | None,
        federation_source: str | None,
    ) -> None:
        ops = _ops(tx)
        values: dict[str, Any] = {}
        if provenance is not None:
            values["provenance"] = provenance
        if morpheus_run_id is not None:
            # Backups carry run identities, without scheduling or execution
            # state. Record a completed restore for each missing parent before
            # setting the reference. Existing runs retain their own state.
            if not await ops.scalar("SELECT id FROM morpheus_runs WHERE id = ?", morpheus_run_id):
                await ops.execute(
                    "INSERT INTO morpheus_runs (id, status, phase, triggered_by, finished_at) "
                    "VALUES (?, 'success', 'restored', 'api', CURRENT_TIMESTAMP)", morpheus_run_id,
                )
            values["morpheus_run_id"] = morpheus_run_id
        if federation_source is not None:
            values["federation_source"] = federation_source
            await track_federation_memory_changes(tx, [memory_id])
        if source_memory_ids:
            ids = [str(item) for item in source_memory_ids]
            values["source_memories"] = ids if ops.dialect == "postgres" else json.dumps(ids)
            if ops.dialect == "sqlite":
                values["source_memory_ids"] = values["source_memories"]
        if not values:
            return
        assignments = ", ".join(f"{column} = ?" for column in values)
        await ops.execute(f"UPDATE memories SET {assignments} WHERE id = ?", *values.values(), memory_id)

    async def restore_deletion_record(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        owner_id: str | None,
        namespace: str | None,
        requested_by: str | None,
        requested_at: Any,
        executed_at: Any,
        request_kind: str,
        reason: str | None,
        source: Sequence[str] | None,
    ) -> str:
        """Put one deletion record back during a trusted restore.

        Returns ``"exists"`` when the log already records ``memory_id``
        (nothing is rewritten), ``"live"`` when a retained memory holds that id
        (the record is not written and the memory is left alone), otherwise
        ``"inserted"``. No digest of erased content is stored.
        """
        from mnemos.persistence.deletion_log import record_direct_deletion

        ops = _ops(tx)
        # Nothing else may create, import or delete this id between the two
        # checks and the insert; both checks read committed state as of now.
        await self.lock_memory_identities(tx, [memory_id])
        current = " LOCK IN SHARE MODE" if ops.dialect == "mysql" else ""
        # Keep the indexed lookup and verify the spelling even on a store
        # still using the earlier comparison during its upgrade.
        logged = await ops.fetchall(f"SELECT memory_id FROM deletion_log WHERE memory_id = ?{current}", memory_id)
        if any(str(row["memory_id"]) == memory_id for row in logged):
            return "exists"
        # A memory still in the grace period can return with this same id.
        retained = await ops.fetchall(f"SELECT id FROM memories WHERE id = ?{current}", memory_id)
        if any(str(row["id"]) == memory_id for row in retained):
            return "live"
        await record_direct_deletion(
            tx,
            {"id": memory_id, "owner_id": owner_id, "namespace": namespace},
            requested_by=requested_by,
            requested_at=requested_at,
            request_kind=request_kind,
            reason=reason,
            source=list(source) if source else None,
            executed_at=executed_at,
        )
        return "inserted"

    async def fetch_deletion_log_ids(
        self, tx: Transaction, *, owner_id: str | None, current: bool = False
    ) -> list[str]:
        """Deletion identities for this owner and older unscoped backups (``None``: all).

        ``current`` is as in :meth:`fetch_deleted_memory_ids`; the locking read
        also holds off a new record in this scope until the transaction ends.
        """
        ops = _ops(tx)
        suffix = " LOCK IN SHARE MODE" if current and ops.dialect == "mysql" else ""
        if owner_id is None:
            rows = await ops.fetchall(f"SELECT memory_id FROM deletion_log{suffix}")
        else:
            owner = identity_comparison("owner_id", "?", ops.dialect)
            rows = await ops.fetchall(
                f"SELECT memory_id FROM deletion_log WHERE {owner} OR owner_id IS NULL{suffix}", str(owner_id)
            )
        return [str(row["memory_id"]) for row in rows]

    async def count_vault_memories_for_export(
        self,
        tx: Transaction,
        *,
        effective_owner: str | None,
        include_archived: bool = False,
    ) -> int:
        """How many live vault memories an export in this owner scope leaves out."""
        ops = _ops(tx)
        where = ["deleted_at IS NULL", identity_comparison("namespace", "?", ops.dialect)]
        params = [VAULT_NAMESPACE]
        if effective_owner is not None:
            where.append(identity_comparison("owner_id", "?", ops.dialect))
            params.append(str(effective_owner))
        if not include_archived:
            where.append("archived_at IS NULL")
        rows = await ops.fetchall(f"SELECT COUNT(*) AS n FROM memories WHERE {' AND '.join(where)}", *params)
        for row in rows:
            return int(next(iter(row.values())) or 0)
        return 0

    async def fetch_deleted_memory_ids(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        *,
        current: bool = False,
    ) -> list[str]:
        """Which of ``memory_ids`` were removed here, by indexed lookup.

        That is the deletion log, and for a federated replica also the
        receive state: a memory its peer withdrew is gone from this store
        without an entry in the log. A later publication by the peer clears
        that state, and the federation write path does not read it here.

        ``current=True`` asks for committed state as of the statement rather
        than the transaction's earlier view. PostgreSQL, Oracle and Db2 read
        that way by default; MySQL and MariaDB need a locking read under
        their default isolation; SQLite has a single writer.
        """
        ops = _ops(tx)
        found: list[str] = []
        ids = [str(item) for item in memory_ids]
        suffix = " LOCK IN SHARE MODE" if current and ops.dialect == "mysql" else ""
        for start in range(0, len(ids), 500):
            chunk = ids[start : start + 500]
            rows = await ops.fetchall(
                f"SELECT memory_id FROM deletion_log WHERE memory_id IN ({_marks(chunk)}){suffix}", *chunk
            )
            exact = set(chunk)
            found.extend(str(row["memory_id"]) for row in rows if str(row["memory_id"]) in exact)
        found.extend(await self._withdrawn_replica_ids(ops, ids, suffix))
        return list(dict.fromkeys(found))

    @staticmethod
    async def _withdrawn_replica_ids(ops: _Ops, memory_ids: Sequence[str], suffix: str) -> list[str]:
        """Which ids name a replica (``fed:<peer>:<remote id>``) its peer withdrew."""
        wanted: dict[tuple[str, str], str] = {}
        for memory_id in memory_ids:
            if not memory_id.startswith("fed:"):
                continue
            rest = memory_id[len("fed:") :]
            # Both parts may contain a colon, so every split is asked about.
            for index, char in enumerate(rest):
                if char == ":" and 0 < index < len(rest) - 1:
                    wanted[(rest[:index], rest[index + 1 :])] = memory_id
        pairs = list(wanted)
        found: list[str] = []
        for start in range(0, len(pairs), 200):
            chunk = pairs[start : start + 200]
            if ops.dialect == "mysql":
                # Let the database compare candidates under the original
                # collation, including spellings absent from the old key.
                candidates = " UNION ALL ".join(
                    "SELECT ? COLLATE utf8mb4_unicode_ci AS peer, ? COLLATE utf8mb4_bin AS rid" for _ in chunk
                )
                rows = await ops.fetchall(
                    f"SELECT ids.peer, ids.rid FROM ({candidates}) ids "
                    "LEFT JOIN federation_receive_state r ON r.peer_name = ids.peer AND r.remote_id = ids.rid "
                    "LEFT JOIN federation_receive_legacy pending ON pending.peer_name = ids.peer "
                    "AND pending.remote_id = ids.rid COLLATE utf8mb4_unicode_ci "
                    "WHERE r.withdrawn = 1 OR (r.peer_name IS NULL AND pending.peer_name IS NOT NULL)" + suffix,
                    *(part for pair in chunk for part in pair),
                )
                found.extend(wanted[(row["peer"], row["rid"])] for row in rows)
                continue
            match = " OR ".join("(peer_name = ? AND remote_id = ?)" for _ in chunk)
            rows = await ops.fetchall(
                f"SELECT peer_name, remote_id FROM federation_receive_state WHERE withdrawn = 1 AND ({match}){suffix}",
                *(part for pair in chunk for part in pair),
            )
            for row in rows:
                memory_id = wanted.get((str(row["peer_name"]), str(row["remote_id"])))
                if memory_id is not None:
                    found.append(memory_id)
        return found

    async def fetch_withdrawn_replica_ids(
        self, tx: Transaction, *, current: bool = False, require_resolved_groups: bool = True,
    ) -> list[str]:
        """The ids of every replica its peer has withdrawn and not published again.

        For the importers that know a memory only by an identity derived from
        its id and so have no id to look up. ``current`` is as in
        :meth:`fetch_deleted_memory_ids`. Callers with literal memory IDs
        check pending groups through that method using the original collation.
        """
        ops = _ops(tx)
        suffix = " LOCK IN SHARE MODE" if current and ops.dialect == "mysql" else ""
        if ops.dialect == "mysql" and require_resolved_groups:
            pending = await ops.fetchone("SELECT 1 FROM federation_receive_legacy LIMIT 1" + suffix)
            if pending is not None:
                raise RuntimeError(
                    "Reconcile pending federation receive groups before importing concept IDs "
                    "(docs/FEDERATION_JOURNAL.md)."
                )
        rows = await ops.fetchall(
            "SELECT peer_name, remote_id FROM federation_receive_state WHERE withdrawn = 1" + suffix
        )
        return [f"fed:{row['peer_name']}:{row['remote_id']}" for row in rows]


class BranchPortabilityMixin:
    """Named branches, including those whose head is not the newest version."""

    async def omitted_main_heads(self, tx: Transaction, exported: Mapping[str, str]) -> set[str]:
        """Compare main alone, including recorded heads without a version number."""
        ops = _ops(tx)
        ids = list(exported)
        omitted = set()
        for start in range(0, len(ids), 500):
            batch = ids[start : start + 500]
            recorded = await ops.fetchall(
                "SELECT memory_id, head_version_id FROM memory_branches "
                f"WHERE name = 'main' AND deleted_at IS NULL AND memory_id IN ({_marks(batch)})",
                *batch,
            )
            missing = set(batch)
            for row in recorded:
                mid = str(row["memory_id"])
                missing.discard(mid)
                if str(row["head_version_id"]) != exported[mid]:
                    omitted.add(mid)
            if missing:
                # Older stores can have numbered history without a branch row.
                inferred = await ops.fetchall(
                    "SELECT memory_id, id FROM (SELECT memory_id, id, "
                    "DENSE_RANK() OVER (PARTITION BY memory_id ORDER BY version_num DESC) AS position_num "
                    "FROM memory_versions WHERE branch = 'main' AND deleted_at IS NULL "
                    f"AND version_num IS NOT NULL AND memory_id IN ({_marks(list(missing))})) ranked "
                    "WHERE position_num = 1",
                    *missing,
                )
                omitted.update(
                    str(row["memory_id"]) for row in inferred
                    if str(row["id"]) != exported[str(row["memory_id"])]
                )
        return omitted

    async def lock_memory_branch_head(self, tx: Transaction, *, memory_id: str, name: str) -> str | None:
        """The current head of one branch, held until the transaction ends."""
        ops = _ops(tx)
        lock = row_lock(ops)
        rows = await ops.fetchall(
            f"SELECT head_version_id FROM memory_branches WHERE memory_id = ? AND name = ?{lock}", memory_id, name
        )
        head = rows[0].get("head_version_id") if rows else None
        return None if head is None else str(head)

    async def fetch_memory_branches_for_export(
        self, tx: Transaction, memory_ids: Sequence[str]
    ) -> list[dict[str, Any]]:
        if not memory_ids:
            return []
        return await _ops(tx).fetchall(
            "SELECT memory_id, name, head_version_id, created_by, created_at FROM memory_branches "
            f"WHERE memory_id IN ({_marks(memory_ids)}) AND deleted_at IS NULL ORDER BY memory_id, name",
            *memory_ids,
        )

    async def restore_memory_branch(
        self,
        tx: Transaction,
        *,
        memory_id: str,
        name: str,
        head_version_id: str | None,
        created_by: str | None,
        created_at: Any,
    ) -> None:
        # The upsert supplies the engine-specific row identity.
        await self.upsert_memory_branch_head(tx, memory_id=memory_id, branch=name, head_version_id=head_version_id)
        ops = _ops(tx)
        if created_at is not None and ops.dialect == "sqlite" and not isinstance(created_at, str):
            created_at = created_at.isoformat()
        values: dict[str, Any] = {"head_version_id": head_version_id, "created_by": created_by}
        if created_at is not None:
            values["created_at"] = created_at
        assignments = ", ".join(f"{column} = ?" for column in values)
        await ops.execute(
            f"UPDATE memory_branches SET {assignments} WHERE memory_id = ? AND name = ?",
            *values.values(),
            memory_id,
            name,
        )
