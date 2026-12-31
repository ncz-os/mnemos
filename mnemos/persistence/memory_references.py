"""References one memory holds to another, resolved before a row is removed."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from mnemos.core.json_depth import load_stored_json, names_json_marker
from mnemos.core.secret_detection import is_vault_designated
from mnemos.persistence.base import MemoryReferencedError


def _ops(tx: Any) -> Any:
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    return _Ops(tx, transaction_dialect(tx))


#: A source entry of a deletion record: the deleted memory was designated as
#: vault data, which the record states nowhere else.
VAULT_DELETION_SOURCE = "mnemos:vault-designated"


def deletion_source_entries(source: Any) -> list[str]:
    """The source of a deletion record as a list with one entry per item.

    Stores keep the source as a list, as comma-separated text or as an object,
    depending on the engine and on what wrote the record. Every reader that
    exports, restores or checks a record asks here, so the vault designation
    is always an entry of its own and the other entries are kept.
    """
    entries: list[str] = []
    pending = [(source, True)]
    while pending:
        item, outer = pending.pop()
        if item is None:
            continue
        if isinstance(item, (bytes, bytearray)):
            item = item.decode("utf-8", "replace")
        if isinstance(item, Mapping):
            pending.extend(
                (key if key == VAULT_DELETION_SOURCE else value, False)
                for key, value in reversed(list(item.items()))
                if key != VAULT_DELETION_SOURCE or value
            )
            continue
        if isinstance(item, (list, tuple)):
            pending.extend((value, False) for value in reversed(item))
            continue
        entry = str(item).strip()
        if entry.startswith(("[", "{")):
            try:
                parsed = load_stored_json(entry)
            except ValueError:
                if names_json_marker(entry, VAULT_DELETION_SOURCE) and VAULT_DELETION_SOURCE not in entries:
                    entries.append(VAULT_DELETION_SOURCE)
                entries.append(entry)
                continue
            else:
                pending.append((parsed, False))
                continue
        if "," in entry:
            parts = [part.strip() for part in entry.split(",")]
            if outer or VAULT_DELETION_SOURCE in parts:
                pending.extend((part, False) for part in reversed(parts))
                continue
        if entry and not (entry == VAULT_DELETION_SOURCE and entry in entries):
            entries.append(entry)
    return entries


def _id_mark(ops: Any) -> str:
    """A parameter marker for a memory id compared with a narrower id column.

    Db2 types an untyped marker from the column and refuses a longer value;
    ``memories.id`` is wider than ``consolidated_into`` and ``memory_archive.id``.
    """
    return "CAST(? AS VARCHAR(100))" if ops.dialect == "db2" else "?"


async def vault_designated_ids(ops: Any, rows: Sequence[Any], *, current: bool = False) -> set[str]:
    """Ids of ``rows`` designated as vault data by the row or its archive entry.

    ``rows`` carry ``id``, ``namespace`` and ``metadata`` of memories.
    ``current`` reads the archive entries as committed now, where the store's
    plain read would show the transaction's earlier view.
    """
    from mnemos.persistence.portability_state import read_memory_archives

    rows = [dict(row) for row in rows]
    found = {str(row["id"]) for row in rows if is_vault_designated(row)}
    rest = [str(row["id"]) for row in rows if str(row["id"]) not in found]
    if rest:
        archives = await read_memory_archives(ops, rest, current=current)
        found |= {key for key, entry in archives.items() if is_vault_designated(entry["memory"])}
    return found


async def vault_designated_run_ids(tx: Any, run_id: str) -> set[str]:
    """Vault-designated ids among the memories a run rollback is about to delete."""
    ops = _ops(tx)
    lock = {"sqlite": "", "db2": " WITH RS USE AND KEEP UPDATE LOCKS"}.get(ops.dialect, " FOR UPDATE")
    rows = await ops.fetchall(
        "SELECT id, namespace, metadata FROM memories WHERE morpheus_run_id = ? "
        "AND provenance = 'morpheus_local' AND deleted_at IS NULL" + lock,
        run_id,
    )
    return await vault_designated_ids(ops, rows, current=True)


def rollback_source(run_id: str, designated: bool) -> dict[str, Any]:
    """The object form of a run rollback's deletion-record source."""
    source: dict[str, Any] = {"operation": "morpheus.rollback", "run_id": run_id}
    if designated:
        source[VAULT_DELETION_SOURCE] = True
    return source


async def release_attached_graph_rows(tx: Any, memory_id: str) -> None:
    """Soft-delete the graph rows of a memory whose direct delete keeps the row."""
    ops = _ops(tx)
    sql = "UPDATE kg_triples SET deleted_at = CURRENT_TIMESTAMP WHERE memory_id = ? AND deleted_at IS NULL"
    params = [memory_id]
    if ops.dialect == "mysql":
        # Exact whatever the column's collation; the first comparison keeps the index.
        sql += " AND memory_id = CAST(? AS BINARY)"
        params.append(memory_id)
    await ops.execute(sql, *params)


async def prepare_direct_removal(
    tx: Any,
    memory_id: str,
    *,
    removes_row: bool,
    source: Sequence[str] | None = None,
    image: Any = None,
) -> list[str] | None:
    """Refuse or resolve what would stand in the way of deleting ``memory_id``.

    A live memory consolidated into this one keeps it from being deleted. Where
    the delete removes the row, the memory's own archive entry goes with it and
    the pointers of already deleted memories are released. The caller has
    checked that the row is visible to the requester. Returns the source list
    the deletion record takes.

    ``image`` is the memory's row as the caller read it under its row lock.
    The designation is then taken from that image and from the archive entry
    as committed now, so it describes the row the delete removes.
    """
    ops = _ops(tx)
    target = _id_mark(ops)
    referrers = await _locked_referrers(ops, memory_id)
    live = [str(row["id"]) for row in referrers if row["deleted_at"] is None]
    if live:
        raise MemoryReferencedError(memory_id, sorted(live))
    entries = None if source is None else list(source)
    if image is not None:
        row = {"namespace": dict(image).get("namespace"), "metadata": dict(image).get("metadata")}
    else:
        row = await ops.fetchone("SELECT namespace, metadata FROM memories WHERE id = ?", memory_id)
    if row is not None and await vault_designated_ids(ops, [{**dict(row), "id": memory_id}], current=image is not None):
        entries = [*(entries or ()), VAULT_DELETION_SOURCE]
    if not removes_row:
        return entries
    await _release_references(ops, referrers)
    await ops.execute(f"DELETE FROM memory_archive WHERE id = {target}", memory_id)
    return entries


def _referrer_columns(ops: Any) -> str:
    from mnemos.persistence.worker_lifecycle import audit_embedding_select

    return (
        f"id, content, category, subcategory, metadata, {audit_embedding_select(ops)}, "
        "owner_id, namespace, permission_mode, deleted_at, federation_source"
    )


async def _locked_referrers(
    ops: Any, memory_id: str, *, replica: bool = False
) -> list[dict[str, Any]]:
    from mnemos.persistence.worker_lifecycle import row_lock

    if replica and ops.dialect == "postgres":
        # Older PostgreSQL rows may also reference their original memory.
        return await ops.fetchall(
            f"SELECT {_referrer_columns(ops)}, consolidated_into, original_reference FROM memories "
            "WHERE (consolidated_into = ? OR original_reference = ?) AND id <> ?" + row_lock(ops),
            memory_id, memory_id, memory_id,
        )
    return await ops.fetchall(
        f"SELECT {_referrer_columns(ops)} FROM memories "
        f"WHERE consolidated_into = {_id_mark(ops)} AND id <> ?" + row_lock(ops),
        memory_id, memory_id,
    )


async def _source_consolidation(ops: Any, row: dict[str, Any], peer: str, target: str) -> bool:
    """Check the source's recorded decision for this exact pair of replicas."""
    prefix = f"fed:{peer}:"
    if row["federation_source"] != peer or not row["id"].startswith(prefix):
        return False
    if ops.dialect == "postgres" and row["consolidated_into"] != target:
        return False
    remote = row["id"][len(prefix):]
    if ops.dialect in {"oracle", "db2"}:
        return bool(await ops.fetchone(
            "SELECT local_id FROM federation_consolidation_tombstones "
            "WHERE peer_name = ? AND remote_id = ? AND local_id = ? AND local_canonical_id = ?",
            peer, remote, row["id"], target,
        ))
    metadata = row["metadata"]
    if isinstance(metadata, (str, bytes, bytearray)):
        try:
            metadata = load_stored_json(metadata)
        except ValueError:
            return False
    marker = metadata.get("federation_consolidation") if isinstance(metadata, Mapping) else None
    return (
        isinstance(marker, Mapping)
        and marker.get("peer") == peer
        and marker.get("remote_id") == remote
        and marker.get("remote_consolidated_into") == target[len(prefix):]
    )


async def _retire_consolidated_replica(ops: Any, row: dict[str, Any], peer: str) -> None:
    """Keep the survivor's history and sequence, hidden until the source publishes it again."""
    from mnemos.persistence.worker_lifecycle import row_lock

    remote = row["id"][len(f"fed:{peer}:"):]
    state = await ops.fetchone(
        "SELECT withdrawn FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?" + row_lock(ops),
        peer, remote,
    )
    if state is None:
        await ops.execute(
            "INSERT INTO federation_receive_state (peer_name, remote_id, withdrawn) VALUES (?, ?, 1)", peer, remote
        )
    else:
        await ops.execute(
            "UPDATE federation_receive_state SET withdrawn = 1 WHERE peer_name = ? AND remote_id = ?", peer, remote
        )
    await ops.execute(
        "UPDATE memories SET deleted_at = COALESCE(deleted_at, CURRENT_TIMESTAMP) "
        "WHERE id = ? AND federation_source = ?", row["id"], peer,
    )
    row["deleted_at"] = await ops.scalar("SELECT deleted_at FROM memories WHERE id = ?", row["id"])


async def _release_references(
    ops: Any, rows: Sequence[dict[str, Any]], *, writer: str = "system:deletion-lifecycle",
    replica_id: str | None = None,
) -> None:
    """Record every changed survivor in the same transaction as the removal."""
    from mnemos.audit.route_helper import write_transaction_audit
    from mnemos.persistence import nats_events, version_snapshot
    for row in rows:
        await nats_events.track_federation_memory_changes(ops.tx, [row["id"]])
        if replica_id is not None and ops.dialect == "postgres":
            changed = await ops.execute(
                "UPDATE memories SET original_reference = NULLIF(original_reference, ?), "
                "consolidated_at = CASE WHEN consolidated_into = ? THEN NULL ELSE consolidated_at END, "
                "consolidated_into = NULLIF(consolidated_into, ?) WHERE id = ?",
                replica_id, replica_id, replica_id, row["id"],
            )
        else:
            changed = await ops.execute(
                "UPDATE memories SET consolidated_into = NULL, consolidated_at = NULL WHERE id = ?",
                row["id"],
            )
        if changed != 1:
            raise RuntimeError("consolidation reference changed during removal")
        if row.get("purging"):
            continue
        await version_snapshot.snapshot_consolidation_release(ops, row)
        await write_transaction_audit(
            ops.tx, op="update", memory_id_str=row["id"], snapshot=row, writer_id=writer,
        )


async def release_references_to_swept(
    ops: Any, user_id: str, namespace: str | None, *, include_replicas: bool = False
) -> None:
    """Use the purge predicate for both the target and each locked referrer."""
    from mnemos.persistence.worker_lifecycle import _replica_fence, _scope, row_lock

    fence = "" if include_replicas else _replica_fence()
    purging = f"{_scope('owner_id')} AND deleted_at IS NOT NULL{fence}"
    params = (user_id, namespace, namespace)
    rows = await ops.fetchall(
        f"SELECT {_referrer_columns(ops)}, CASE WHEN {purging} THEN 1 ELSE 0 END AS purging "
        f"FROM memories WHERE consolidated_into IN (SELECT id FROM memories WHERE {purging})" + row_lock(ops),
        *params, *params,
    )
    await _release_references(ops, rows)


async def remove_replica_archive(tx: Any, local_id: str) -> None:
    """Discard the archive of an exact replica while its memory row is locked."""
    ops = _ops(tx)
    if ops.dialect == "db2":
        # Compare the full identity even though archival uses a narrower ID column.
        await ops.execute("DELETE FROM memory_archive WHERE id = CAST(? AS VARCHAR(256))", local_id)
    else:
        await ops.execute("DELETE FROM memory_archive WHERE id = ?", local_id)


async def remove_replica(repo: Any, tx: Any, peer_name: str, remote_id: str, *, repair: bool) -> tuple[int, int]:
    """Remove the exact replica and return its row count and detached pointer count."""
    from mnemos.audit.route_helper import write_transaction_audit
    from mnemos.persistence.identity_lock import lock_memory_identities
    from mnemos.persistence.worker_lifecycle import row_lock

    ops = _ops(tx)
    local_id = f"fed:{peer_name}:{remote_id}"
    await lock_memory_identities(tx, [local_id], dialect=ops.dialect)
    row = await ops.fetchone(
        f"SELECT {_referrer_columns(ops)} FROM memories WHERE id = ? AND federation_source = ?" + row_lock(ops),
        local_id, peer_name,
    )
    if row is None or row["id"] != local_id or row["federation_source"] != peer_name:
        return 0, 0
    holders = await _locked_referrers(ops, local_id, replica=True)
    if repair and any(holder["federation_source"] != peer_name for holder in holders):
        raise MemoryReferencedError(local_id, [str(holder["id"]) for holder in holders])
    for holder in holders:
        if await _source_consolidation(ops, holder, peer_name, local_id):
            await _retire_consolidated_replica(ops, holder, peer_name)
    writer = f"fed:{peer_name}"
    await _release_references(ops, holders, writer=writer, replica_id=local_id)
    if ops.dialect == "mysql":
        await ops.execute(
            "DELETE FROM kg_triples WHERE memory_id = ? AND memory_id = CAST(? AS BINARY)", local_id, local_id
        )
    else:
        await ops.execute("DELETE FROM kg_triples WHERE memory_id = ?", local_id)
    if ops.dialect in {"oracle", "db2"}:
        await ops.execute("DELETE FROM memory_branches WHERE memory_id = ?", local_id)
    await remove_replica_archive(tx, local_id)
    deleted = await repo._delete_replica_row(tx, peer_name, remote_id)
    if deleted != 1:
        raise RuntimeError("replica changed during removal")
    if ops.dialect == "postgres":
        # PostgreSQL records a final snapshot on DELETE. Other engines
        # cascade replica history through the memory foreign key.
        await ops.execute("DELETE FROM memory_branches WHERE memory_id = ?", local_id)
        await ops.execute("DELETE FROM memory_versions WHERE memory_id = ?", local_id)
    await write_transaction_audit(tx, op="delete", memory_id_str=local_id, snapshot=row, writer_id=writer)
    return deleted, len(holders)


async def release_swept_references_on_postgres(conn: Any, user_id: str, namespace: str | None) -> None:
    """``release_references_to_swept`` for the entry points that hold a connection.

    Their delete statements carry no replica fence, so none is applied here.
    """
    from mnemos.persistence.postgres import PostgresTransaction
    from mnemos.persistence.worker_lifecycle import _Ops

    ops = _Ops(PostgresTransaction(conn, None), "postgres")
    await release_references_to_swept(ops, user_id, namespace, include_replicas=True)


def is_vault_deletion(row: Mapping[str, Any]) -> bool:
    """Whether a stored deletion carries a vault designation in its scope or source."""
    return is_vault_designated(row) or VAULT_DELETION_SOURCE in deletion_source_entries(row.get("source"))


# PostgreSQL holds both individual tokens and serialized source entries.
POSTGRES_PUBLIC_DELETION_FILTER = (
    "(namespace IS NULL OR namespace <> $1) AND strpos(COALESCE(array_to_string(source, ','), ''), $2::text) = 0"
)


async def release_peer_references(tx: Any, local_id: str, peer_name: str) -> int:
    """Release the references held by one peer, keeping the target itself."""
    from mnemos.persistence.worker_lifecycle import row_lock

    ops = _ops(tx)
    holders = await ops.fetchall(
        f"SELECT {_referrer_columns(ops)} FROM memories "
        f"WHERE consolidated_into = {_id_mark(ops)} AND federation_source = ?" + row_lock(ops),
        local_id, peer_name,
    )
    holders = [row for row in holders if row["federation_source"] == peer_name]
    await _release_references(ops, holders, writer=f"fed:{peer_name}")
    return len(holders)
