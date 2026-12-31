"""Durable, content-free federation change tracking.

Database triggers append an identity-keyed outbox without locking the publisher
clock. A short feed transaction assigns sequences only to committed outbox rows.
The cursor orders published changes, while each payload represents the latest
authorized state. A scope change therefore revokes an old subscriber and gives
a still-authorized subscriber the current row, using the same source version.

Compaction eligibility follows master's rule: a published event is removable only
when a later published event exists for the same memory and that successor is
itself older than the cutoff. This prevents retiring the only published event
older than the cutoff when the successor is still recent.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from typing import Any

from mnemos.core.secret_detection import is_vault_designated
from mnemos.core.config import federation_feed_include_private
from mnemos.persistence.identity_lock import lock_memory_identities
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

CURSOR_PREFIX = "journal:"
LEGACY_CURSOR_SCOPE = "pre-binary"
# Rows sequenced per ``_publish`` call; bounds the CASE/IN statement size.
_PUBLISH_BATCH = 256
_JOURNAL_EMBEDDING_FRAGMENTS = frozenset(
    {
        (
            "VEC_ToText(journal_embedding.embedding)",
            " LEFT JOIN memory_embeddings journal_embedding ON journal_embedding.memory_id = m.id",
        ),
        ("FROM_VECTOR(m.embedding)", ""),
    }
)


def _journal_embedding_projection_allowed(embedding_sql, embedding_join_sql):
    """True when a backend's embedding projection is a known-safe fragment.

    Backends advertise their embedding projection through
    ``_journal_embedding_sql`` / ``_journal_embedding_join``; those strings are
    spliced into the query, so only the exact literals below are permitted. The
    comparison normalises inter-token whitespace first so a purely cosmetic
    difference (extra space, trailing newline) cannot break federation reads.
    """

    def norm(fragment):
        return " ".join(str(fragment or "").split())

    allowed = {(norm(sql), norm(join)) for sql, join in _JOURNAL_EMBEDDING_FRAGMENTS}
    return (norm(embedding_sql), norm(embedding_join_sql)) in allowed


class FeedRows(list):
    """List-compatible page with a content-free publisher checkpoint."""

    def __init__(self, rows, *, checkpoint, pending):
        super().__init__(rows)
        self.checkpoint = checkpoint
        self.pending = pending


def _ops(tx: Any) -> _Ops:
    return _Ops(tx, transaction_dialect(tx))


def supports_journal(tx: Any) -> bool:
    """Legacy asyncpg-shaped test/extension adapters retain their old contract."""
    try:
        transaction_dialect(tx)
    except TypeError:
        return False
    return True


async def prepare_versioned_update(tx, peer_name, remote_id):
    """The durable sequence fence supersedes the legacy timestamp predicate.

    Clear the legacy marker only inside the fenced mutation transaction; the
    existing repository then writes the actual remote timestamp with the data.
    This handles source clocks moving backwards and changes sharing a timestamp.

    ``archived_at`` is cleared for the same reason as ``deleted_at``: a local
    sweep that archived a replica replaced the body with an ``ARCHIVED:<id>``
    marker, so without this the fresh source content lands on a row that stays
    hidden as a stub, and a later restore writes the stale payload back over it.
    """
    from mnemos.persistence.memory_references import remove_replica_archive

    ops = _ops(tx)
    peer = "CAST(? AS BINARY)" if ops.dialect == "mysql" else "?"
    local_id = f"fed:{peer_name}:{remote_id}"
    changed = await ops.execute(
        "UPDATE memories SET federation_remote_updated = NULL, deleted_at = NULL, "
        "consolidated_into = NULL, consolidated_at = NULL, archived_at = NULL "
        f"WHERE id = ? AND federation_source = {peer}",
        local_id,
        peer_name,
    )
    if changed:
        await remove_replica_archive(tx, local_id)
    if ops.dialect in {"oracle", "db2"}:
        # The new content supersedes the source's previous consolidation.
        await ops.execute(
            "DELETE FROM federation_consolidation_tombstones WHERE peer_name = ? AND remote_id = ? AND local_id = ?",
            peer_name, remote_id, local_id,
        )


def _scope_clause(namespaces, categories, *, alias: str = "e"):
    branches, params = [], []
    for side in ("old", "new"):
        prefix = f"{alias}.{side}"
        parts = [f"{prefix}_exportable = 1"]
        if not federation_feed_include_private():
            parts.append(f"{prefix}_public = 1")
        for column, values in (("namespace", namespaces), ("category", categories)):
            if values:
                parts.append(f"{prefix}_{column} IN ({','.join('?' for _ in values)})")
                params.extend(values)
        branches.append("(" + " AND ".join(parts) + ")")
    return "(" + " OR ".join(branches) + ")", params


def _limit(ops: _Ops, limit: int) -> str:
    value = max(1, min(int(limit), 10001))
    return f" FETCH FIRST {value} ROWS ONLY" if ops.dialect in {"oracle", "db2"} else f" LIMIT {value}"


async def _publish(ops: _Ops, memory_id=None, *, memory_ids=None):
    """Assign cursor positions after commit, without blocking source writers.

    An identity allocated by an uncommitted mutation may be lower than an
    already published ID. That is harmless: it gets a higher published sequence
    on a later poll, so a consumer never advances past an invisible event.

    ``memory_ids`` narrows the sweep to a known set of rows. Redispatch uses it
    so it publishes *its own* events and never claims a concurrent publisher's
    pending outbox row -- a global sweep would report those as re-advertised.

    Returns how many rows this call sequenced: at most one ``_PUBLISH_BATCH``.
    """
    await ops.execute("UPDATE federation_change_clock SET value = value WHERE id = 1")
    where = ""
    params: list[Any] = []
    if memory_ids is not None:
        ids_in = [str(mid) for mid in memory_ids]
        if not ids_in:
            return 0
        where = " AND memory_id IN (" + ",".join("?" for _ in ids_in) + ")"
        params = ids_in
    elif memory_id is not None:
        where = " AND memory_id = ?"
        params = [memory_id]
    pending = await ops.fetchall(
        "SELECT event_id FROM federation_changes WHERE seq IS NULL"
        + where
        + " ORDER BY event_id"
        + _limit(ops, _PUBLISH_BATCH),
        *params,
    )
    if not pending:
        return 0
    value = int(await ops.scalar("SELECT value FROM federation_change_clock WHERE id = 1"))
    ids = [int(row["event_id"]) for row in pending]
    cases = " ".join(f"WHEN ? THEN {index}" for index, _ in enumerate(ids, 1))
    integer_type = {"oracle": "NUMBER(19)", "mysql": "SIGNED"}.get(ops.dialect, "BIGINT")
    await ops.execute(
        f"UPDATE federation_changes SET seq = CAST(? AS {integer_type}) + CASE event_id {cases} END "
        f"WHERE event_id IN ({','.join('?' for _ in ids)}) AND seq IS NULL",
        value,
        *ids,
        *ids,
    )
    await ops.execute("UPDATE federation_change_clock SET value = ? WHERE id = 1", value + len(ids))
    return len(ids)


async def _current_states(ops, ids, prefer_compressed=False, *, repo=None, include_embedding=False):
    if not ids:
        return {}
    placeholders = _id_placeholders(ids)
    # One statement snapshot binds the row to its latest source sequence, even
    # on READ COMMITTED. Reading these separately can label new data with an
    # older sequence (or old data with a newer one) during concurrent writes.
    compressed_column = (
        ", NULL AS stored_compressed_content"
        if ops.dialect == "sqlite"
        else ", m.compressed_content AS stored_compressed_content"
    )
    if prefer_compressed:
        compressed_column += ", v.compressed_content AS journal_compressed"
    compressed_join = " LEFT JOIN memory_compressed_variants v ON v.memory_id = m.id" if prefer_compressed else ""
    embedding_column = ", m.embedding" if include_embedding else ""
    embedding_join = ""
    if include_embedding and getattr(repo, "_journal_embedding_sql", None):
        # Backend fragments are selected only from the constant set below.
        embedding_sql = getattr(repo, "_journal_embedding_sql")
        # Backends with no join (e.g. MySQL ``FROM_VECTOR``) may omit the attr;
        # default to the empty-string fragment, not ``None``.
        embedding_join_sql = getattr(repo, "_journal_embedding_join", "")
        if not _journal_embedding_projection_allowed(embedding_sql, embedding_join_sql):
            raise ValueError("Unsupported journal embedding projection")
        embedding_column = ", " + embedding_sql + " AS journal_embedding_value"
        embedding_join = embedding_join_sql
    # Do not fetch multi-kilobyte vectors when the peer did not request them.
    memory_columns = ", ".join(
        "m." + name
        for name in (
            "id",
            "content",
            "category",
            "subcategory",
            "metadata",
            "quality_rating",
            "verbatim_content",
            "source_model",
            "source_provider",
            "source_session",
            "source_agent",
            "owner_id",
            "namespace",
            "permission_mode",
            "federation_source",
            "deleted_at",
            "archived_at",
            "consolidated_into",
            "consolidated_at",
            "created",
            "updated",
        )
    )
    rows = await ops.fetchall(
        "SELECT e.memory_id AS journal_memory_id, e.seq AS journal_sequence, "
        "e.changed_at AS journal_updated, "
        "c.id AS target_id, c.federation_source AS target_federation_source, c.metadata AS target_metadata, "
        "c.deleted_at AS target_deleted_at, c.archived_at AS target_archived_at, "
        "c.consolidated_into AS target_consolidated_into, c.permission_mode AS target_permission_mode, "
        "c.namespace AS target_namespace, c.category AS target_category, "
        + memory_columns
        + compressed_column
        + embedding_column
        + " FROM federation_changes e "
        "JOIN (SELECT memory_id, MAX(seq) AS latest_seq FROM federation_changes "
        f"WHERE memory_id IN ({placeholders}) GROUP BY memory_id) latest "
        # M2: matched on the memory too. ``seq`` is assigned from one clock, so a
        # duplicated value means the journal diverged -- joining on it alone then
        # cross-multiplies the latest row of *every* memory into each event.
        "ON e.seq = latest.latest_seq AND e.memory_id = latest.memory_id "
        "LEFT JOIN memories m ON m.id = e.memory_id "
        "LEFT JOIN memories c ON c.id = m.consolidated_into" + compressed_join + embedding_join,
        *ids,
    )
    return {row["journal_memory_id"]: row for row in rows}


def _id_placeholders(ids):
    """Return one bound placeholder per supplied identifier."""
    return ",".join("?" for _ in ids)


def _authorized(row, namespaces, categories):
    return (
        row.get("id") is not None
        and row.get("federation_source") is None
        and not is_vault_designated(row)
        and row.get("deleted_at") is None
        and row.get("archived_at") is None
        and row.get("consolidated_into") is None
        and (federation_feed_include_private() or int(row.get("permission_mode") or 0) % 10 >= 4)
        and (not namespaces or row.get("namespace") in namespaces)
        and (not categories or row.get("category") in categories)
    )


async def _resolve(event, current, namespaces, categories, include_embedding=False):
    if _authorized(current, namespaces, categories):
        result = {key: value for key, value in current.items() if not key.startswith("target_")}
        if "journal_embedding_value" in result:
            result["embedding"] = result.pop("journal_embedding_value")
        # Oracle LOBs must be consumed before the connection leaves its tx.
        from mnemos.persistence.worker_lifecycle import _await

        for name in (
            "content", "verbatim_content", "metadata", "embedding", "journal_compressed", "stored_compressed_content"
        ):
            value = result.get(name)
            if hasattr(value, "read"):
                result[name] = await _await(value.read())
        result["type"] = None
        result["compressed_content"] = None
        compressed = result.get("journal_compressed")

        def wire_size(value):
            return len(json.dumps(value, ensure_ascii=False).encode("utf-8")) if value is not None else 0

        if compressed and 2 * wire_size(compressed) < wire_size(result["content"]) + wire_size(
            result.get("verbatim_content")
        ):
            # Preserve each original field until the serializer applies
            # its recorded spans, then project the selected variant.
            result["compressed_content"] = compressed
        if include_embedding:
            from mnemos.core.config import embed_http_model_override, get_settings

            result["embedding_model"] = (
                embed_http_model_override() or get_settings().providers.inference_embed_model or "unknown"
            )
        else:
            result.pop("embedding", None)
    elif (
        current.get("consolidated_into")
        and current.get("target_id") == current["consolidated_into"]
        and _authorized(
            {k.removeprefix("target_"): v for k, v in current.items() if k.startswith("target_")},
            namespaces,
            categories,
        )
        and current.get("federation_source") is None
        and not is_vault_designated(current)
        and current.get("deleted_at") is None
        and current.get("archived_at") is None
        and (federation_feed_include_private() or int(current.get("permission_mode") or 0) % 10 >= 4)
        and (not namespaces or current.get("namespace") in namespaces)
        and (not categories or current.get("category") in categories)
    ):
        result = {
            "id": event["memory_id"],
            "type": "consolidation",
            "consolidated_into": current["consolidated_into"],
            "consolidated_at": current.get("consolidated_at") or current["journal_updated"],
            "updated": current["journal_updated"],
            "created": current["journal_updated"],
        }
    else:
        previous = (
            event.get("old_exportable")
            and (federation_feed_include_private() or event.get("old_public"))
            and (not namespaces or event.get("old_namespace") in namespaces)
            and (not categories or event.get("old_category") in categories)
        )
        result = {
            "id": event["memory_id"],
            "type": "withdrawal",
            "namespace": event.get("old_namespace" if previous else "new_namespace"),
            "updated": current["journal_updated"],
            "created": current["journal_updated"],
        }
    result["federation_sequence"] = int(current["journal_sequence"])
    result["federation_event_sequence"] = int(event["seq"])
    result["cursor_id"] = f"{CURSOR_PREFIX}{event['seq']}"
    result["cursor_updated"] = event["changed_at"]
    return result


async def feed_query(
    repo, tx, *, since_updated, since_id, namespaces, categories, limit, prefer_compressed, include_embedding=False
):
    ops = _ops(tx)
    await _publish(ops)
    sequence = 0
    if isinstance(since_id, str) and since_id.startswith(CURSOR_PREFIX):
        raw = since_id[len(CURSOR_PREFIX) :]
        if not raw.isdecimal():
            raise ValueError("invalid federation journal cursor")
        sequence = int(raw)
    await _withdraw_protected_publications(repo, ops, since=sequence)
    # A legacy timestamp cannot locate a sequence reliably, especially across
    # migration. Replaying current authorized state is safe and lossless.
    scope, params = _scope_clause(namespaces, categories)
    events = await ops.fetchall(
        "SELECT e.* FROM federation_changes e WHERE e.seq > ? AND " + scope + " ORDER BY e.seq" + _limit(ops, limit),
        sequence,
        *params,
    )
    current = await _current_states(
        ops,
        list(dict.fromkeys(e["memory_id"] for e in events)),
        prefer_compressed,
        repo=repo,
        include_embedding=include_embedding,
    )
    rows = [
        await _resolve(event, current[event["memory_id"]], namespaces, categories, include_embedding)
        for event in events
    ]
    checkpoint = int(await ops.scalar("SELECT value FROM federation_change_clock WHERE id = 1"))
    pending = await ops.fetchone("SELECT event_id FROM federation_changes WHERE seq IS NULL" + _limit(ops, 1))
    return FeedRows(rows, checkpoint=checkpoint, pending=pending is not None)


# ── F-3: the local-embed queue ─────────────────────────────────────────────
#
# A pulled row lands with ``embedding IS NULL`` unless the peer copied a vector
# this node could verify. Those rows are invisible to semantic search until
# something embeds them, so they are the durable work queue of the local
# embedder (mnemos.domain.federation.local_embed).
#
# The queue is the PREDICATE, not a side table: nothing is held in memory
# between passes, so a restart resumes and no row can be lost between the sync
# and the worker.
#
# The vector lives in a different place per dialect -- an inline
# ``memories.embedding`` column on Postgres/Oracle/Db2/MySQL, a
# ``memory_embeddings`` join table on SQLite/MariaDB -- so the "has no
# vector" test is per-dialect and lives on each backend's repository.
#
# Two dialect facts have to travel WITH the query, not be guessed from it:
#
# * the SHAPE (inline column vs. join table) -- pushed in as ``join_table``;
# * the PLACEHOLDER STYLE -- qmark (``?``) for SQLite/Db2, percent (``%s``)
#   for MySQL/MariaDB, dollar (``$N``) for Postgres, named (``:name``) for
#   Oracle.
#
# The placeholder style was the defect this helper used to have: it hardcoded
# the qmark form while accepting only a boolean dialect hint, so every caller
# that routes through it bound a qmark against a driver that wants ``%s`` or
# ``:n``. The style is now resolved from the transaction's dialect by
# ``_Ops.sql``, exactly like every other shared lifecycle query.

#: The inline-``memories.embedding`` predicate (Postgres/Oracle/Db2/MySQL).
_MISSING_EMBEDDING_INLINE = (
    "federation_source IS NOT NULL AND embedding IS NULL "
    "AND deleted_at IS NULL AND archived_at IS NULL AND consolidated_into IS NULL"
)

#: The ``memory_embeddings`` join-table predicate (SQLite/MariaDB).
_MISSING_EMBEDDING_JOIN = (
    "m.federation_source IS NOT NULL "
    "AND m.deleted_at IS NULL "
    "AND m.archived_at IS NULL "
    "AND m.consolidated_into IS NULL "
    "AND me.embedding IS NULL"
)


def missing_embedding_predicate(*, join_table: bool) -> str:
    """The "pulled row with no vector" predicate for one dialect shape.

    ``join_table=True`` for the backends that keep the vector in the
    ``memory_embeddings`` table (SQLite, MariaDB); ``False`` for the
    backends with an inline ``memories.embedding`` column (Postgres, Oracle,
    Db2, MySQL).
    """
    return _MISSING_EMBEDDING_JOIN if join_table else _MISSING_EMBEDDING_INLINE


async def count_federated_missing_embeddings(tx, *, peer_name=None, join_table: bool) -> int:
    """Depth of the local-embed queue, optionally for one peer.

    The query is written with the qmark placeholder and handed to ``_Ops``,
    which rewrites the marker to the transaction's dialect (``%s`` for
    MySQL/MariaDB, ``$N`` for Postgres, ``:n`` for Oracle, ``?`` for
    SQLite/Db2). The peer filter is bound as a PARAMETER, never
    interpolated, so a peer name can never become SQL.
    """
    ops = _ops(tx)
    predicate = missing_embedding_predicate(join_table=join_table)
    if join_table:
        sql = (
            "SELECT COUNT(*) AS n FROM memories m "
            "LEFT JOIN memory_embeddings me ON me.memory_id = m.id "
            f"WHERE {predicate}"
        )
        peer_column = "m.federation_source"
    else:
        sql = f"SELECT COUNT(*) AS n FROM memories WHERE {predicate}"
        peer_column = "federation_source"
    params: list[Any] = []
    if peer_name is not None:
        sql += f" AND {peer_column} = ?"
        params.append(peer_name)
    row = await ops.fetchone(sql, *params)
    return int(next(iter(row.values()))) if row else 0


async def get_feed_memory(repo, tx, memory_id, *, namespaces, categories):
    ops = _ops(tx)
    await _publish(ops, memory_id)
    await _withdraw_protected_publications(repo, ops, memory_id=memory_id)
    scope, params = _scope_clause(namespaces, categories)
    event = await ops.fetchone(
        "SELECT e.* FROM federation_changes e WHERE e.memory_id = ? AND e.seq IS NOT NULL AND "
        + scope
        + " ORDER BY e.seq DESC"
        + _limit(ops, 1),
        memory_id,
        *params,
    )
    if event is None:
        return None
    current = await _current_states(ops, [memory_id])
    return await _resolve(event, current[memory_id], namespaces, categories)


def _datetime(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return None


async def preserve_mysql_receive_state(cursor) -> None:
    """Stage the old comparison groups before either engine commits its ALTER."""
    await cursor.execute(
        "INSERT INTO federation_receive_legacy(peer_name, remote_id, last_sequence, remote_updated, withdrawn) "
        "SELECT peer_name, remote_id, last_sequence, remote_updated, withdrawn FROM federation_receive_state "
        "ON DUPLICATE KEY UPDATE remote_id = federation_receive_legacy.remote_id"
    )
    await cursor.execute(
        "UPDATE federation_peer_cursors c JOIN federation_peers p ON p.id = c.peer_id "
        "SET c.filter_signature = %s WHERE EXISTS "
        "(SELECT 1 FROM federation_receive_state r WHERE r.peer_name = p.name)",
        (LEGACY_CURSOR_SCOPE,),
    )
    await cursor.execute("DELETE FROM federation_receive_state")
    await cursor.execute("COMMIT")


async def _restore_mysql_checkpoint(ops, peer_name, remote_id, group):
    """Restore the saved revision under its verified spelling, without advancing it."""
    await ops.execute(
        "INSERT INTO federation_receive_state(peer_name, remote_id, last_sequence, remote_updated, withdrawn) "
        "VALUES (?, ?, ?, ?, ?)",
        peer_name, remote_id, group["last_sequence"], group["remote_updated"], group["withdrawn"],
    )
    return {**group, "remote_id": remote_id}


async def _mysql_reconcile_revision(
    ops, peer_name, remote_id, sequence, timestamp, withdrawn, event_sequence, *, state, skipped, replica_missing,
):
    """Order a publication against the unresolved legacy comparison group."""
    legacy = await ops.fetchone(
        "SELECT remote_id, last_sequence, remote_updated, withdrawn, checkpoint_confirmed "
        "FROM federation_receive_legacy WHERE peer_name = ? AND remote_id = ? FOR UPDATE",
        peer_name, remote_id,
    )
    if legacy is None:
        return True, state

    original = legacy["remote_id"]
    previous = legacy["last_sequence"]
    prior = _datetime(legacy["remote_updated"])
    group_withdrawn = bool(legacy["withdrawn"])
    checkpoint_confirmed = bool(legacy["checkpoint_confirmed"])
    # The feed resolves the selected event to current state. Its original
    # journal position still identifies the spelling of the saved checkpoint.
    confirmed_now = sequence is not None and (
        (event_sequence is not None and event_sequence == previous and sequence > event_sequence)
        or (sequence == previous and withdrawn == group_withdrawn)
    )
    if skipped and (not confirmed_now or group_withdrawn):
        return True, state
    if (
        withdrawn and (state is None or (state["withdrawn"] and state["last_sequence"] is None))
        and not checkpoint_confirmed and not confirmed_now and not group_withdrawn
    ):
        # Any matching spelling could own the saved active revision. Keep
        # its row until replay identifies the checkpoint. A withdrawal for
        # an absent spelling still needs its own exact receive record.
        older = (
            (sequence is None or sequence <= previous) if previous is not None
            else (sequence is None and prior is not None and (timestamp is None or timestamp < prior))
        )
        if older and (
            state is not None
            or await ops.fetchone(
                "SELECT id FROM memories WHERE id = ? AND federation_source = ? FOR UPDATE",
                f"fed:{peer_name}:{remote_id}", peer_name,
            )
        ):
            return False, state
    if confirmed_now and state is not None and state["withdrawn"] and state["last_sequence"] is None:
        # A confirmed withdrawal recorded during conversion has no sequence
        # until replay identifies the exact spelling of the saved position.
        await ops.execute(
            "UPDATE federation_receive_state SET last_sequence = ? WHERE peer_name = ? AND remote_id = ?",
            previous, peer_name, remote_id,
        )
        state = {**dict(state), "last_sequence": previous}
    if state is None and confirmed_now and (skipped or (replica_missing and sequence == previous)):
        # A locally deleted replica still has a receive position. Apply the
        # same replay and local deletion checks as for an existing exact key.
        state = await _restore_mysql_checkpoint(ops, peer_name, remote_id, legacy)
    if not withdrawn and not confirmed_now:
        if sequence is None:
            if previous is not None or timestamp is None or (prior is not None and timestamp <= prior):
                return False, state
            if group_withdrawn and prior is None:
                return False, state
        elif previous is not None and (
            sequence == previous or (sequence < previous and not (checkpoint_confirmed and remote_id == original))
        ):
            return False, state

    # The recorded sequence and original key may refer to different spellings.
    # Keep the group until both have an authoritative exact receive record.
    if confirmed_now or checkpoint_confirmed:
        original_known = original == remote_id or await ops.fetchone(
            "SELECT remote_id FROM federation_receive_state WHERE peer_name = ? AND remote_id = ? FOR UPDATE",
            peer_name, original,
        )
        if original_known:
            await ops.execute(
                "DELETE FROM federation_receive_legacy WHERE peer_name = ? AND remote_id = ?",
                peer_name, original,
            )
        elif not checkpoint_confirmed:
            await ops.execute(
                "UPDATE federation_receive_legacy SET checkpoint_confirmed = 1 WHERE peer_name = ? AND remote_id = ?",
                peer_name, original,
            )
    return True, state


async def recover_mysql_staged_receive_state(cursor, configured_peers) -> None:
    """Move tagged records from an earlier release candidate into the group table."""
    staged = "BINARY LEFT(peer_name, 12) = '!pre-binary!' AND withdrawn BETWEEN 4 AND 7"
    await cursor.execute("SELECT 1 FROM federation_receive_state WHERE " + staged + " LIMIT 1")
    if not await cursor.fetchall():
        return
    # A tagged key can also be a configured peer in an earlier candidate.
    # Recover such a store from its pre-conversion copy, which has both keys.
    peers = (
        "EXISTS (SELECT 1 FROM federation_peers p WHERE p.name = r.peer_name) OR "
        "EXISTS (SELECT 1 FROM memories m WHERE m.federation_source = r.peer_name)"
    )
    if configured_peers:
        peers += " OR r.peer_name IN (" + ", ".join(["%s"] * len(configured_peers)) + ")"
    await cursor.execute(
        "SELECT r.peer_name FROM federation_receive_state r WHERE " + staged + " AND (" + peers + ") LIMIT 1",
        tuple(configured_peers),
    )
    if await cursor.fetchall():
        raise RuntimeError("Restore the pre-conversion backup for tagged receive groups with matching peer names")
    await cursor.execute(
        "INSERT INTO federation_receive_legacy "
        "(peer_name, remote_id, last_sequence, remote_updated, withdrawn, checkpoint_confirmed) "
        "SELECT SUBSTRING(peer_name, 13), remote_id, last_sequence, remote_updated, withdrawn & 1, "
        "(withdrawn & 2) <> 0 FROM federation_receive_state "
        "WHERE " + staged + " "
        "ON DUPLICATE KEY UPDATE remote_id = federation_receive_legacy.remote_id"
    )
    await cursor.execute(
        "DELETE FROM federation_receive_state WHERE " + staged
    )


async def replay_checkpoint(tx, peer_id, peer_name):
    """Check a MySQL-family replay against both durable sources of progress."""
    ops = _ops(tx)
    if ops.dialect != "mysql":
        return None, 0
    cursor = await load_peer_cursor(tx, peer_id, LEGACY_CURSOR_SCOPE)
    sequence = await ops.scalar(
        "SELECT MAX(last_sequence) FROM ("
        "SELECT MAX(last_sequence) AS last_sequence FROM federation_receive_state WHERE peer_name = ? "
        "UNION ALL SELECT MAX(last_sequence) FROM federation_receive_legacy WHERE peer_name = ?"
        ") checkpoints",
        peer_name, peer_name,
    )
    return cursor, int(sequence or 0)


async def has_pending_receive_groups(tx, peer_name) -> bool:
    """Whether a MySQL-family peer still has a comparison group to reconcile."""
    ops = _ops(tx)
    if ops.dialect != "mysql":
        return False
    pending = await ops.fetchone(
        "SELECT remote_id FROM federation_receive_legacy WHERE peer_name = ? LIMIT 1",
        peer_name,
    )
    return pending is not None


async def reconcile_verified_receive_group(tx, peer_name, original_id, checkpoint_id, remote_ids) -> bool:
    """Retire one MySQL-family group after the operator verifies its source inventory."""
    ops = _ops(tx)
    if ops.dialect != "mysql":
        raise ValueError("receive group reconciliation requires MySQL or MariaDB")

    ids = {original_id, checkpoint_id, *remote_ids}
    if not peer_name or not all(ids):
        raise ValueError("a peer name and exact remote IDs are required")
    await lock_receive_page(tx, [f"fed:{peer_name}:{remote_id}" for remote_id in ids])
    group = await ops.fetchone(
        "SELECT remote_id, last_sequence, remote_updated, withdrawn FROM federation_receive_legacy "
        "WHERE peer_name = ? AND remote_id = ? FOR UPDATE",
        peer_name, original_id,
    )
    if group is None:
        return False
    if group["remote_id"] != original_id:
        raise ValueError("use the original ID spelling recorded in the receive group")
    exact_records = {}
    restored_checkpoint = False
    for remote_id in sorted(ids):
        matched = await ops.fetchone(
            "SELECT remote_id FROM federation_receive_legacy WHERE peer_name = ? AND remote_id = ? FOR UPDATE",
            peer_name, remote_id,
        )
        if matched is None or matched["remote_id"] != original_id:
            raise ValueError(f"{remote_id} is outside this receive group")
        exact = await ops.fetchone(
            "SELECT remote_id, last_sequence, remote_updated, withdrawn FROM federation_receive_state "
            "WHERE peer_name = ? AND remote_id = ? FOR UPDATE",
            peer_name, remote_id,
        )
        if exact is None:
            # A locally deleted row need not apply another publication to
            # identify the old checkpoint. Never transfer that position to a
            # different spelling, even when both belonged to the old group.
            local_id = f"fed:{peer_name}:{remote_id}"
            replica = await ops.fetchone(
                "SELECT id, federation_source, deleted_at FROM memories WHERE id = ? FOR UPDATE",
                local_id,
            )
            if replica is None:
                deleted = await ops.fetchone(
                    "SELECT memory_id FROM deletion_log WHERE memory_id = ? LIMIT 1 LOCK IN SHARE MODE", local_id,
                )
            else:
                deleted = (
                    replica["id"] == local_id and replica["federation_source"] == peer_name
                    and replica["deleted_at"] is not None
                )
            if deleted and remote_id == checkpoint_id:
                exact = await _restore_mysql_checkpoint(ops, peer_name, remote_id, group)
                restored_checkpoint = True
            elif deleted and replica is not None:
                # The inventory identifies this local copy, but its sequence
                # was never stored separately. Leave its position unset.
                exact = await _restore_mysql_checkpoint(
                    ops, peer_name, remote_id, {"last_sequence": None, "remote_updated": None, "withdrawn": 0},
                )
        if exact is None or exact["remote_id"] != remote_id:
            raise ValueError(f"receive the current revision or confirm withdrawal for {remote_id} first")
        exact_records[remote_id] = exact
    checkpoint = exact_records[checkpoint_id]
    previous, sequence = group["last_sequence"], checkpoint["last_sequence"]
    prior, timestamp = _datetime(group["remote_updated"]), _datetime(checkpoint["remote_updated"])
    if checkpoint["withdrawn"]:
        # A confirmed retirement also carries the saved revision floor.
        await ops.execute(
            "UPDATE federation_receive_state SET last_sequence = ?, remote_updated = ? "
            "WHERE peer_name = ? AND remote_id = ?",
            max((value for value in (previous, sequence) if value is not None), default=None),
            max((value for value in (prior, timestamp) if value is not None), default=None),
            peer_name, checkpoint_id,
        )
    elif not restored_checkpoint:
        retired = bool(group["withdrawn"])
        if previous is not None:
            stale = sequence is None or sequence < previous or (retired and sequence == previous)
        elif sequence is not None:
            stale = False
        else:
            stale = (
                timestamp is None or (prior is not None and timestamp < prior)
                or (retired and (prior is None or timestamp == prior))
            )
        if stale:
            raise ValueError("receive a current source revision at or above the saved checkpoint first")
    await ops.execute(
        "DELETE FROM federation_receive_legacy WHERE peer_name = ? AND remote_id = ?", peer_name, original_id,
    )
    return True


async def is_withdrawn(tx, peer_name, remote_id) -> bool:
    """A retired replica may return with a later source revision."""
    ops = _ops(tx)
    return bool(await ops.scalar(
        "SELECT withdrawn FROM federation_receive_state WHERE peer_name = ? AND remote_id = ?"
        + (" FOR UPDATE" if ops.dialect == "mysql" else ""),
        peer_name, remote_id,
    ))


async def receive_revision(tx, peer_name, remote_id):
    """Read the durable revision while the receiver holds the identity and clock."""
    ops = _ops(tx)
    state = await ops.fetchone(
        "SELECT last_sequence, remote_updated, withdrawn FROM federation_receive_state "
        "WHERE peer_name = ? AND remote_id = ?" + (" FOR UPDATE" if ops.dialect == "mysql" else ""),
        peer_name,
        remote_id,
    )
    return dict(state) if state else None


async def is_applied_revision(tx, peer_name, remote_id, *, sequence, remote_updated) -> bool:
    """Whether an event is the revision this node last applied, not an older one."""
    state = await receive_revision(tx, peer_name, remote_id)
    if not state or state["withdrawn"]:
        return False
    if state["last_sequence"] is not None:
        # A sequenced fence is only matched by its own sequence.
        return sequence is not None and sequence == int(state["last_sequence"])
    timestamp = _datetime(remote_updated)
    return timestamp is not None and timestamp == _datetime(state["remote_updated"])


async def lock_receive_page(tx, local_ids):
    """Take identity locks and the receive clock before locking any replica.

    A withdrawal can also lock the replicas consolidated into its target.
    Every receiver takes the clock first so those rows follow the same order.
    """
    ops = _ops(tx)
    await lock_memory_identities(tx, local_ids, dialect=ops.dialect)
    await ops.execute("UPDATE federation_change_clock SET value = value WHERE id = 1")


def _receive_timestamp_bind(dialect: str, timestamp: datetime | None) -> tuple[str, datetime | str | None]:
    if dialect == "oracle":
        # A plain datetime bind becomes an Oracle DATE with whole seconds.
        utc_text = timestamp.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds") if timestamp else None
        return "TO_TIMESTAMP(?, 'YYYY-MM-DD HH24:MI:SS.FF6')", utc_text
    return "?", timestamp


async def record_confirmed_withdrawal(tx, peer_name, remote_id, *, remote_updated):
    """Keep the receive position when the caller has confirmed withdrawal under the receive lock."""
    ops = _ops(tx)
    timestamp = _datetime(remote_updated)
    updated = await ops.execute(
        "UPDATE federation_receive_state SET withdrawn = 1 WHERE peer_name = ? AND remote_id = ?",
        peer_name, remote_id,
    )
    if not updated and not await is_withdrawn(tx, peer_name, remote_id):
        await ops.execute(
            "INSERT INTO federation_receive_state(peer_name, remote_id, withdrawn) VALUES (?, ?, 1)",
            peer_name, remote_id,
        )
    if timestamp is None:
        return
    timestamp_sql, timestamp_param = _receive_timestamp_bind(ops.dialect, timestamp)
    await ops.execute(
        f"UPDATE federation_receive_state SET remote_updated = {timestamp_sql} "
        "WHERE peer_name = ? AND remote_id = ? AND remote_updated IS NULL",
        timestamp_param, peer_name, remote_id,
    )


async def accept_event(
    tx, peer_name, remote_id, *, sequence, remote_updated, withdrawn, skipped=False, page_locked=False,
    event_sequence=None, replica_missing=False,
):
    """Fence replay and persist deletion knowledge in the mutation transaction.

    MN-35: when the row this event targets is soft-deleted on THIS node,
    the caller passes ``skipped=True``: the fence is still READ (an already
    fenced replay takes the F-3 repair branch the same way), but the
    position does not advance. Key conversion can recover a position the
    receiver already held. ``accept_event`` records an inbound sequence as *applied*; a
    replica this node soft-deleted is deliberately not applied — the row
    stays deleted and undeleting is a policy decision — so a skipped event
    must leave the fence where the replica's content actually is. A
    replica restored later (PERSEPHONE restore, the deletion-request
    restore phase) is not fenced against its pending revision, and the
    replay applies normally.
    """
    ops = _ops(tx)
    if not page_locked:
        await lock_receive_page(tx, [f"fed:{peer_name}:{remote_id}"])
    state = await ops.fetchone(
        "SELECT last_sequence, remote_updated, withdrawn FROM federation_receive_state "
        "WHERE peer_name = ? AND remote_id = ?" + (" FOR UPDATE" if ops.dialect == "mysql" else ""),
        peer_name,
        remote_id,
    )
    timestamp = _datetime(remote_updated)
    if sequence is not None and (isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1):
        raise ValueError("invalid federation source sequence")
    if event_sequence is not None and (
        type(event_sequence) is not int or sequence is None or not 1 <= event_sequence <= sequence
    ):
        raise ValueError("invalid federation event sequence")
    if ops.dialect == "mysql":
        allowed, state = await _mysql_reconcile_revision(
            ops, peer_name, remote_id, sequence, timestamp, withdrawn, event_sequence,
            state=state, skipped=skipped, replica_missing=replica_missing,
        )
        if not allowed:
            return False
    if sequence is not None:
        if state and state["last_sequence"] is not None and sequence <= int(state["last_sequence"]):
            # A data row missing after key conversion can be rebuilt from its
            # exact active checkpoint. Check local retirement in the same transaction.
            if (
                ops.dialect == "mysql" and replica_missing and not skipped and not withdrawn and not state["withdrawn"]
                and sequence == int(state["last_sequence"])
            ):
                return not await ops.fetchone(
                    "SELECT memory_id FROM deletion_log WHERE memory_id = ? LIMIT 1 LOCK IN SHARE MODE",
                    f"fed:{peer_name}:{remote_id}",
                )
            return False
    elif state:
        if state["last_sequence"] is not None:
            return False
        prior = _datetime(state["remote_updated"])
        if state["withdrawn"] and prior is None and not withdrawn:
            return False
        # A legacy withdrawal can share the timestamp of its last publication.
        if prior is not None and (
            timestamp is None
            or timestamp < prior
            or (timestamp == prior and (not withdrawn or state["withdrawn"]))
        ):
            return False
    if skipped:
        # MN-35: the event is deliberately not applied (its replica is
        # soft-deleted on this node). The read above already settled the
        # replay decision; writing the fence would claim the sequence as
        # applied when nothing was.
        return True
    timestamp_sql, timestamp_param = _receive_timestamp_bind(ops.dialect, timestamp)
    if state:
        await ops.execute(
            f"UPDATE federation_receive_state SET last_sequence = ?, remote_updated = {timestamp_sql}, withdrawn = ? "
            "WHERE peer_name = ? AND remote_id = ?",
            sequence,
            timestamp_param,
            int(withdrawn),
            peer_name,
            remote_id,
        )
    else:
        await ops.execute(
            "INSERT INTO federation_receive_state(peer_name, remote_id, last_sequence, remote_updated, withdrawn) "
            f"VALUES (?, ?, ?, {timestamp_sql}, ?)",
            peer_name,
            remote_id,
            sequence,
            timestamp_param,
            int(withdrawn),
        )
    return True


def _peer_cursor_scope_sql(dialect: str) -> tuple[str, int]:
    """The NULL-safe ``filter_signature`` scope predicate for one dialect.

    Returns ``(predicate, extra_binds)``: the predicate text and how many
    times the caller must bind ``filter_signature`` beyond the one the
    ``peer_id`` equality already consumes.

    The caller in ``mnemos/domain/federation.py`` always derives a sha256
    hex signature, so the stored value is normally non-NULL and plain ``=``
    is enough. A legacy or manually-seeded row can still carry NULL, and
    ``filter_signature = NULL`` is never true there -- the reader would
    report "no cursor" forever and every poll would replay the journal from
    sequence 0. The predicate therefore has to compare NULL-safely, and no
    single spelling works on all six backends:

    * ``IS <parameter>`` parses only on SQLite, and there a non-NULL
      operand makes it identical to ``=`` anyway -- so it fixes nothing.
    * ``IS NOT DISTINCT FROM`` is the NULL-safe equality on Postgres and
      SQLite (the repository's documented null-safe form for those two,
      base.py).
    * ``<=>`` is the NULL-safe equality on MySQL/MariaDB.
    * Oracle and Db2 reject a parameter as the right operand of ``IS``
      entirely and have no ``IS NOT DISTINCT FROM``; the portable form
      there is the explicit ``= ? OR (col IS NULL AND ? IS NULL)``
      identity test, the same shape the lifecycle ``_scope`` helper
      already uses on those dialects. ``_Ops.sql`` rewrites the second
      ``? IS NULL`` to a typed form (``CAST(? AS VARCHAR(256)) IS NULL``
      on Db2), so the marker keeps a type for ibm_db to infer.
    """
    if dialect in {"postgres", "sqlite"}:
        return "filter_signature IS NOT DISTINCT FROM ?", 0
    if dialect == "mysql":
        # MySQL and MariaDB share the ``_Ops`` "mysql" dialect.
        return "filter_signature <=> ?", 0
    # Oracle and Db2: NULL-safe equality without a dialect-specific operator.
    return "(filter_signature = ? OR (filter_signature IS NULL AND ? IS NULL))", 1


async def load_peer_cursor(tx, peer_id, filter_signature):
    """The cursor stored for this peer and filter scope, or ``None``.

    The scope comparison is NULL-safe on every backend via
    :func:`_peer_cursor_scope_sql`: a stored ``NULL`` signature (a legacy or
    manually-seeded row) matches a ``NULL`` request instead of reading as
    "no cursor" and forcing a full journal replay on every poll. The normal
    path -- a non-NULL sha256 signature from ``sync_peer`` -- behaves
    identically to plain ``=``, and the statement stays valid on all six
    dialects (``IS <parameter>`` is not: it parses only on SQLite).
    """
    ops = _ops(tx)
    predicate, extra_binds = _peer_cursor_scope_sql(ops.dialect)
    row = await ops.fetchone(
        f"SELECT cursor_value FROM federation_peer_cursors WHERE peer_id = ? AND {predicate}",
        peer_id,
        *([filter_signature] * (1 + extra_binds)),
    )
    return row["cursor_value"] if row else None


async def save_peer_cursor(tx, peer_id, cursor_value, filter_signature):
    ops = _ops(tx)
    await ops.execute("UPDATE federation_change_clock SET value = value WHERE id = 1")
    row = await ops.fetchone("SELECT peer_id FROM federation_peer_cursors WHERE peer_id = ?", peer_id)
    if row:
        await ops.execute(
            "UPDATE federation_peer_cursors SET cursor_value = ?, filter_signature = ? WHERE peer_id = ?",
            cursor_value,
            filter_signature,
            peer_id,
        )
    else:
        await ops.execute(
            "INSERT INTO federation_peer_cursors(peer_id,cursor_value,filter_signature) VALUES (?,?,?)",
            peer_id,
            cursor_value,
            filter_signature,
        )


def _cutoff(days: int, dialect: str | None = None) -> datetime | str:
    """The retention cutoff, as a tz-aware UTC ``datetime``.

    Never a pre-formatted string by default: ``_Ops.sql`` only rewrites ``?``
    to ``$n`` for Postgres, and the column type differs per backend
    (TIMESTAMPTZ on Postgres, an ISO-8601 TEXT on SQLite) -- the ``_Ops``
    wrapper decides how a ``datetime`` is bound for each dialect.

    SQLite is the exception the wrapper does not cover. ``federation_changes.
    changed_at`` is TEXT there (migration 0062), and the driver's text
    comparison is only chronological for the exact spelling the trigger
    writes. Two distinct mismatches made this a silent no-op:

    * An unadapted ``datetime`` is bound by its default adapter to a
      space-separated form that not even the row's own value matches, so
      every age comparison quietly answered "not older". The caller therefore
      passes the dialect and SQLite gets the ISO-8601 ``T`` spelling.
    * The trigger writes ``strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now')``,
      whose ``%f`` is SQLite's **milliseconds** (three fractional digits), not
      Python's microseconds (six). A six-digit cutoff is longer than every
      stored value, so for the same instant ``'...T..:SS.981+00:00' <
      '...T..:SS.981643+00:00'`` -- and more generally two instants inside the
      same second compare on their (differently long) tails, not on time.
      Truncating to the trigger's three digits keeps the comparison both
      chronological and format-identical.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, int(days)))
    if dialect == "sqlite":
        # Milliseconds, matching ``strftime('%Y-%m-%dT%H:%M:%f+00:00')``
        # exactly -- the spelling the trigger writes.
        return cutoff.strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "+00:00"
    return cutoff


def compaction_sql(dialect: str, batch: int | None = None) -> str:
    """``DELETE`` superseded journal events; one dialect-valid statement each.

    Three shapes, because the statement cannot be written once:

    * MySQL/MariaDB forbid a correlated subquery that references the table
      being deleted from (error 1093), so the newest event per memory is
      materialised by a derived table and the delete joins ``NOT IN``. MySQL
      also refuses ``DELETE FROM (<derived>)``, so the bound is applied by a
      join against a ``SELECT ... LIMIT`` derived table.
    * Oracle has no ``DELETE FROM t WHERE ...`` over a joined target unless
      the target is aliased, and Db2 rejects the unaliased form for the same
      statement, so those two use the ``stale`` alias one level up from the
      correlation.
    * Everything else -- SQLite and Postgres -- takes the plain correlated
      ``EXISTS``. SQLite does not accept ``DELETE FROM (<select>)`` (verified
      on 3.53.4), so its bound is a ``rowid IN (SELECT ... LIMIT)``
      subquery, which every SQLite version since 3.8.3 accepts.

    Keep transitions out of the feed (old_exportable = 1, new_exportable = 0).
    They record the audience of a consolidation or withdrawal even when
    later events have no eligible side.

    Eligibility requires a compactable successor: a row is removable only
    when a later published event exists for the same memory *and* that
    successor is itself older than the cutoff (newer.changed_at < cutoff).
    This keeps a consumer from losing its only published event when the
    newest successor is still recent. Only rows with a compactable successor
    are candidates; the cutoff is applied to both the candidate and its
    successor.

    ``batch`` bounds one transaction's work: the statement deletes at most
    that many eligible rows, so a caller can resume from exactly where it
    stopped without holding row locks over the whole eligible set. The cap is
    applied to the *eligible* rows at every layer that has one, so a full
    batch means more eligible rows exist and a short one means they do not --
    the signal :func:`compact_all` terminates on. When ``batch`` is ``None``
    the statement is unbounded -- the single-statement form every earlier
    release shipped, kept for the dialect-shape tests.

    The ``batch`` value is interpolated, never bound: Oracle and Db2 take
    ``FETCH FIRST`` as a literal, and every caller passes an ``int`` that was
    already normalised by :func:`compaction_batch_size`. No user text can
    reach the statement.
    """
    cap = None if batch is None else max(1, int(batch))
    if dialect == "mysql":
        # The survivor set is "the newest published event of each memory"
        # among rows older than the cutoff. The keeper set is age-filtered:
        # a row is kept only if it is the newest published event *and* it is
        # itself older than the cutoff, or if it is the newest published event
        # overall and therefore not a candidate for removal. A recent successor
        # does not retire its older predecessor because the successor is not
        # compactable; the age filter belongs on both the candidate and the
        # keeper set.
        #
        # ``batch`` is applied to the eligible rows themselves, not to
        # ``event_id`` or ``seq`` (which are opaque text): a bounded DELETE
        # has no ``LIMIT`` on this dialect until 8.0.19, so the targets are
        # materialised first -- the eligible rows, minus the keepers, ordered
        # and capped -- and the delete joins that derived table. MySQL rejects
        # a subquery over the delete target unless it is wrapped in its own
        # derived table, hence the two levels.
        eligible = (
            "SELECT event_id FROM federation_changes "
            "WHERE seq IS NOT NULL AND changed_at < ? "
            "AND (old_exportable = 0 OR new_exportable = 1) "
            "AND seq NOT IN ("
            "  SELECT keep_seq FROM ("
            "    SELECT MAX(seq) AS keep_seq FROM federation_changes "
            "    WHERE seq IS NOT NULL AND changed_at < ? "
            "    GROUP BY memory_id"
            "  ) AS keep"
            ")"
        )
        if cap is None:
            return f"DELETE FROM federation_changes WHERE event_id IN ({eligible})"
        return (
            "DELETE FROM federation_changes WHERE event_id IN ("
            "  SELECT event_id FROM ("
            f"    {eligible} ORDER BY changed_at, event_id LIMIT {cap}"
            "  ) AS bounded"
            ")"
        )
    if dialect in {"oracle", "db2"}:
        stale_where = (
            "WHERE stale.seq IS NOT NULL "
            "AND stale.changed_at < ? "
            "AND (stale.old_exportable = 0 OR stale.new_exportable = 1) "
            "AND EXISTS ("
            "  SELECT 1 FROM federation_changes newer "
            "  WHERE newer.memory_id = stale.memory_id "
            "  AND newer.seq IS NOT NULL "
            "  AND newer.seq > stale.seq "
            "  AND newer.changed_at < ?"
            ")"
        )
        if cap is None:
            return f"DELETE FROM federation_changes stale {stale_where}"
        # Neither engine accepts a row-limiting clause on DELETE itself, so
        # the cap is applied to a derived table of target keys that the
        # delete selects from. The derived-table alias carries no ``AS``
        # (Oracle rejects it).
        return (
            "DELETE FROM federation_changes WHERE event_id IN ("
            "  SELECT event_id FROM ("
            "    SELECT stale.event_id FROM federation_changes stale "
            f"    {stale_where} "
            f"    ORDER BY stale.changed_at, stale.event_id FETCH FIRST {cap} ROWS ONLY"
            "  ) bounded"
            ")"
        )
    if cap is not None:
        if dialect == "sqlite":
            # Two levels, and both are load-bearing.
            #
            # The inner SELECT materialises the stale rows and the cap; the
            # outer one deletes them. With the cap *and* a correlated
            # ``EXISTS`` in one statement, SQLite stops the inner subquery as
            # soon as the outer statement has consumed ``cap`` rows, so a
            # correlated predicate that discards a candidate leaves the
            # delete short of its cap -- and a short batch is the signal that
            # ends the drain, so the loop would stop with work left.
            #
            # The keeper is the row the feed resolves to: ``MAX(seq)`` per
            # memory (``_current_states`` joins on it). ``seq`` is assigned at
            # *publish* time from one clock while ``rowid``/``event_id`` track
            # *insert* order, and the two invert -- a batch published later
            # gets higher sequences than one inserted earlier. Selecting the
            # keeper by ``MAX(rowid)`` kept an arbitrary row and deleted the
            # live one. The keeper set is built from ``MAX(seq)`` per memory
            # and maps straight back to its ``event_id``; ``seq IS NOT NULL``
            # guards the ``MAX`` (unpublished rows have a NULL seq) exactly as
            # the other dialects do.
            #
            # ``DELETE ... WHERE event_id IN (... LIMIT)`` rather than
            # ``rowid IN``: ``event_id`` is the integer PRIMARY KEY (an alias
            # for ``rowid``) and, unlike ``rowid``, cannot be shadowed by a
            # column. The uncorrelated ``NOT IN (bounded keepers)`` paired
            # with the ``EXISTS`` successor test is what keeps a single-pass
            # drain possible: a stale row is one with a later published event
            # of the same memory above it that is itself older than the cutoff,
            # i.e. one that is not its memory's newest *compactable* published
            # row.
            return (
                "DELETE FROM federation_changes WHERE event_id IN ("
                "  SELECT event_id FROM ("
                "    SELECT event_id FROM federation_changes "
                "    WHERE seq IS NOT NULL "
                "    AND changed_at < ? "
                "    AND (old_exportable = 0 OR new_exportable = 1) "
                "    AND event_id NOT IN ("
                "      SELECT event_id FROM ("
                "        SELECT federation_changes.event_id FROM federation_changes "
                "        JOIN ("
                "          SELECT memory_id, MAX(seq) AS keep_seq FROM federation_changes "
                "          WHERE seq IS NOT NULL GROUP BY memory_id"
                "        ) AS keep ON keep.memory_id = federation_changes.memory_id "
                "        AND keep.keep_seq = federation_changes.seq"
                "      ) AS keepers"
                "    ) "
                "    AND EXISTS ("
                "      SELECT 1 FROM federation_changes AS newer "
                "      WHERE newer.memory_id = federation_changes.memory_id "
                "      AND newer.seq IS NOT NULL "
                "      AND newer.seq > federation_changes.seq "
                "      AND newer.changed_at < ?"
                "    ) "
                f"    ORDER BY seq LIMIT {cap}"
                "  ) AS bounded"
                ")"
            )
        # Postgres: the stale rows are selected and capped first, then the
        # correlation is applied to that set, so the cap counts rows the
        # statement can actually delete.
        return (
            "DELETE FROM federation_changes "
            "WHERE event_id IN ("
            "  SELECT event_id FROM federation_changes "
            "  WHERE seq IS NOT NULL AND changed_at < ? "
            "  AND (old_exportable = 0 OR new_exportable = 1) "
            "  AND EXISTS ("
            "    SELECT 1 FROM federation_changes AS newer "
            "    WHERE newer.memory_id = federation_changes.memory_id "
            "    AND newer.seq IS NOT NULL "
            "    AND newer.seq > federation_changes.seq "
            "    AND newer.changed_at < ?"
            "  ) "
            f"  ORDER BY event_id LIMIT {cap}"
            ")"
        )
    return (
        "DELETE FROM federation_changes "
        "WHERE seq IS NOT NULL "
        "AND changed_at < ? "
        "AND (old_exportable = 0 OR new_exportable = 1) "
        "AND EXISTS ("
        "  SELECT 1 FROM federation_changes AS newer "
        "  WHERE newer.memory_id = federation_changes.memory_id "
        "  AND newer.seq IS NOT NULL "
        "  AND newer.seq > federation_changes.seq "
        "  AND newer.changed_at < ?"
        ")"
    )


def compaction_eligible_sql(dialect: str) -> str:
    """The *selection* clause shared by :func:`compaction_backlog` and the drain.

    Three predicates decide what compaction may ever remove:

    * transitions out of publication keep their audience.
    * ``seq IS NOT NULL`` -- an unpublished event has not been handed to a
      consumer yet; ``_publish`` owns that backlog and compaction never races
      it.
    * a compactable successor exists -- the feed resolves a memory through its
      newest published event, so a published event is removable only when a
      later published event exists *and* that successor is itself older than
      the cutoff. This prevents retiring an event whose only successor is
      still recent.

    Kept in one place so the count a caller schedules on and the rows a
    delete removes cannot drift apart: a backlog that reports work the delete
    will never do makes ``compact_all`` spin, and one that reports none hides
    a backlog forever. The statement forms differ per dialect -- MySQL cannot
    correlate a subquery with the delete target -- so the eligibility is
    expressed in whatever shape that dialect accepts.
    """
    if dialect == "mysql":
        return (
            "seq IS NOT NULL AND changed_at < ? AND (old_exportable = 0 OR new_exportable = 1) AND seq NOT IN ("
            "  SELECT keep_seq FROM ("
            "    SELECT MAX(seq) AS keep_seq FROM federation_changes "
            "    WHERE seq IS NOT NULL AND changed_at < ? "
            "    GROUP BY memory_id"
            "  ) AS keep"
            ")"
        )
    alias = "" if dialect in {"oracle", "db2"} else "AS "
    exists = (
        "EXISTS ("
        f"  SELECT 1 FROM federation_changes {alias}newer "
        "  WHERE newer.memory_id = e.memory_id "
        "  AND newer.seq IS NOT NULL "
        "  AND newer.seq > e.seq "
        "  AND newer.changed_at < ?"
        ")"
    )
    return f"e.seq IS NOT NULL AND e.changed_at < ? AND (e.old_exportable = 0 OR e.new_exportable = 1) AND {exists}"


#: Events one compaction transaction removes by default. Bounds the row locks
#: a single DELETE holds on a large outbox; the next transaction resumes from
#: whatever is still eligible, so a run over a big backlog is a sequence of
#: short transactions rather than one long one.
COMPACTION_BATCH = 500

#: Upper bound accepted for one bounded transaction. A larger request is
#: clamped, never rejected: the statement size is the operator's cost knob,
#: not a correctness input.
MAX_COMPACTION_BATCH = 100_000


def compaction_batch_size(batch: int | None = None) -> int:
    """Normalise a compaction batch cap to ``[1, MAX_COMPACTION_BATCH]``.

    ``None`` is the default cap. A non-integer raises: silently coercing it
    would hide a caller bug behind an unpredictable bound.
    """
    if batch is None:
        return COMPACTION_BATCH
    if isinstance(batch, bool) or not isinstance(batch, int):
        raise TypeError("compaction batch must be an int")
    return max(1, min(int(batch), MAX_COMPACTION_BATCH))


async def compaction_backlog(tx: Any, *, older_than_days: int = 30, batch: int | None = None) -> int:
    """How many more eligible events one bounded request would try to remove.

    The *selection* is exactly what a bounded :func:`compact` call attempts
    -- the same eligibility predicate, published, older than the cutoff and
    inside the same cap -- so it is the batch size the next drain would try,
    capped the same way :func:`compact` caps it. A positive value means a
    further call is worthwhile; ``0`` means this read saw nothing to remove.

    It is only an upper bound, never a promise, and the two steps are not
    atomic: rows published or re-aged between this count and the delete change
    the answer. ``0`` therefore means "nothing eligible *as of this read*",
    not "the journal can never grow again" -- a concurrent publisher can make
    a later call worthwhile. Conversely a positive count here can still be
    followed by a delete of ``0`` if the rows stopped being eligible in
    between. Callers use this to decide whether to *schedule* work; the drain
    itself (:func:`compact_all`) stops on a short delete, not on this count.

    Returns ``0`` when ``MNEMOS_FEDERATION_JOURNAL_COMPACTION`` is off, so a
    disabled deployment never schedules work.
    """
    from mnemos.core.config import federation_journal_compaction_enabled

    if not federation_journal_compaction_enabled():
        return 0
    ops = _ops(tx)
    cap = compaction_batch_size(batch)
    # The same literal cap the bounded DELETE carries -- not ``_limit``, whose
    # 10 001-row clamp belongs to page reads. A larger compaction cap that the
    # backlog silently topped out at would under-report work the delete would
    # happily remove, so the two shapes must agree on the bound.
    if ops.dialect in {"oracle", "db2"}:
        bound = f" FETCH FIRST {cap} ROWS ONLY"
    else:
        bound = f" LIMIT {cap}"
    sql = (
        "SELECT e.event_id FROM federation_changes e WHERE "
        + compaction_eligible_sql(ops.dialect)
        + " ORDER BY e.event_id"
        + bound
    )
    # Two binds where the dialect filters the age of the row, plus one where
    # a correlated form repeats nothing. ``compaction_eligible_sql`` owns the
    # count, so the caller never has to know which shape it got.
    rows = await ops.fetchall(sql, *([_cutoff(older_than_days, ops.dialect)] * sql.count("?")))
    return len(rows)


async def compact(
    tx: Any,
    *,
    older_than_days: int = 30,
    batch: int | None = None,
) -> int:
    """F-4: drop superseded journal events, keeping one per memory.

    The feed resolves each memory through its newest published event, so
    every event except that one contributes nothing to any future consumer
    and has already been acknowledged by every cursor past it. This deletes
    those.

    One call removes **at most ``batch`` events** (default
    :data:`COMPACTION_BATCH`) inside the caller's transaction, so the locks
    it holds cover a bounded slice of the outbox rather than every eligible
    row. Accumulated work is drained by calling again -- or by
    :func:`compact_all` / ``mnemos db compact-federation-journal``, which
    repeat the bounded call until it returns a short batch. An interruption
    between two transactions loses nothing: the unwritten remainder is still
    eligible for the next batch, because eligibility is a predicate on the
    stored rows, not in-memory progress.

    Two guards make it safe to run on a live source:

    * ``seq IS NOT NULL`` -- an unpublished event has not been handed to a
      consumer yet; ``_publish`` owns draining that backlog and compaction
      must never race it. Only *published* events are candidates, so the
      survivor is the newest published event, which is the one the feed
      already resolves to.
    * ``changed_at < cutoff`` -- a recent event may still be inside a
      consumer's in-flight page.

    The newest event is kept *whatever its age*: dropping it would make the
    memory invisible to a consumer that has not caught up, and a
    re-appearing row is worse than one extra row per memory.

    Ordered by ``seq``, never by ``event_id``/``changed_at``: the two are
    independent (``seq`` is assigned at publish time, events can publish out
    of insertion order), so "the newest published event" is the ``MAX(seq)``
    the feed itself uses -- see :func:`compaction_sql`.

    Returns the number of events removed by this call. ``0`` when
    ``MNEMOS_FEDERATION_JOURNAL_COMPACTION`` is off, and ``0`` when nothing
    eligible remains. A return equal to ``batch`` means the cap was reached
    and another call may still have work.
    """
    from mnemos.core.config import federation_journal_compaction_enabled

    if not federation_journal_compaction_enabled():
        return 0
    ops = _ops(tx)
    cap = compaction_batch_size(batch)
    cutoff = _cutoff(older_than_days, ops.dialect)
    sql = compaction_sql(ops.dialect, cap)
    # Dialect statement shapes take the cutoff twice or three times: the
    # candidate filter, the "is there a compactable successor" test and, on
    # MySQL/SQLite/Postgres, the bounded selection of the delete itself.
    binds = sql.count("?")
    return int(await ops.execute(sql, *([cutoff] * binds)))


async def compact_all(
    repo: Any,
    *,
    older_than_days: int = 30,
    batch: int | None = None,
    max_batches: int | None = None,
) -> int:
    """Drain the eligible backlog in bounded transactions; return the total.

    ``repo`` is a federation repository -- the ABC surface, not the backend
    engine. A pass opens ``repo.transactional()``, deletes at most ``batch``
    events with :func:`compact_sql` for that transaction's dialect, and
    commits before the next pass opens, so the row locks a run holds never
    cover more than one batch.

    The loop ends on the first *short* batch. That answer is definitive
    rather than a guess: every eligible row is selected by one predicate, so
    a pass that removed fewer than ``batch`` rows saw fewer than ``batch``
    that qualified -- there was nothing else to remove at that moment.
    (Counting matches first and deleting the survivors would blur that: rows
    the delete skips leave the count full and the run spinning.)

    ``max_batches`` caps one run's work; a backlog left behind is picked up
    by the next call or scheduled run. Nothing is carried between passes, so
    a crash, a cancellation or a skipped tick loses nothing: the next run
    re-reads eligibility from the stored rows and resumes at the first one.
    """
    from mnemos.core.config import federation_journal_compaction_enabled

    if not federation_journal_compaction_enabled():
        return 0
    cap = compaction_batch_size(batch)
    if max_batches is None:
        remaining_passes = None
    else:
        if isinstance(max_batches, bool) or not isinstance(max_batches, int):
            raise TypeError("max_batches must be an int")
        if max_batches < 1:
            raise ValueError("max_batches must be >= 1")
        remaining_passes = max_batches
    removed = 0
    while remaining_passes is None or remaining_passes > 0:
        async with repo.transactional() as tx:
            ops = _ops(tx)
            sql = compaction_sql(ops.dialect, cap)
            deleted = int(await ops.execute(sql, *([_cutoff(older_than_days, ops.dialect)] * sql.count("?"))))
        if deleted <= 0:
            break
        removed += deleted
        if remaining_passes is not None:
            remaining_passes -= 1
        if deleted < cap:
            break
    return removed


def _changed_at(dialect: str | None) -> datetime | str:
    """The present instant, as ``federation_changes.changed_at`` stores it.

    SQLite keeps the column as text in the trigger's millisecond spelling;
    every other backend has a timestamp column and takes an aware datetime.
    """
    now = datetime.now(timezone.utc)
    if dialect == "sqlite":
        return now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:23] + "+00:00"
    return now


async def _append_change(ops: _Ops, row, *, old: tuple[int, int], new: tuple[int, int]) -> None:
    """Journal one change of ``row``; ``old`` and ``new`` are (public, exportable)."""
    await ops.execute(
        "INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,"
        "old_public,old_exportable,new_namespace,new_category,new_public,new_exportable,event_kind) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        row["id"],
        _changed_at(ops.dialect),
        row.get("namespace"),
        row.get("category"),
        *old,
        row.get("namespace"),
        row.get("category"),
        *new,
        "content" if new[1] else "withdrawal",
    )


async def _withdraw_protected_publications(repo, ops: _Ops, *, memory_id=None, since=0) -> None:
    """Reconcile publication audiences recorded before the marker-aware triggers.

    Only sequenced changes were available to a peer. A consolidation can
    leave the previous body on the receiver, so include the old side of
    the transition even if the initial publication has been compacted.
    """
    from mnemos.core.eligibility import unmarked_vault_sql

    selected = ""
    params = []
    if memory_id is not None:
        selected = " AND m.id = ?"
        params = [memory_id]
    elif since and getattr(repo, "_protected_publications_withdrawn", False) is True:
        # Once upgrade reconciliation is complete, check only later changes.
        selected = " AND e.seq > ?"
        params = [since]
    rows = await ops.fetchall(
        "SELECT m.id FROM memories m JOIN federation_changes e ON e.memory_id = m.id AND e.seq = "
        "(SELECT MAX(x.seq) FROM federation_changes x WHERE x.memory_id = m.id) "
        "WHERE m.federation_source IS NULL AND (e.new_exportable = 1 OR "
        "(m.consolidated_into IS NOT NULL AND COALESCE(e.event_kind,'content') <> 'withdrawal' "
        "AND EXISTS (SELECT 1 FROM federation_changes p WHERE p.memory_id = m.id AND p.seq IS NOT NULL "
        "AND (p.old_exportable = 1 OR p.new_exportable = 1) "
        "AND p.seq > COALESCE((SELECT MAX(w.seq) FROM federation_changes w "
        "WHERE w.memory_id = p.memory_id AND w.event_kind = 'withdrawal'), 0)))) "
        f"AND NOT ({unmarked_vault_sql('m.metadata', dialect=ops.dialect)})"
        + selected + _limit(ops, _PUBLISH_BATCH),
        *params,
    )
    if not rows:
        if memory_id is None and repo is not None:
            repo._protected_publications_withdrawn = True
        return
    ids = [row["id"] for row in rows]
    marks = _id_placeholders(ids)
    audiences = await ops.fetchall(
        "SELECT id, namespace, category, MAX(was_public) AS was_public FROM ("
        "SELECT memory_id AS id, new_namespace AS namespace, new_category AS category, new_public AS was_public "
        f"FROM federation_changes WHERE memory_id IN ({marks}) AND seq IS NOT NULL AND new_exportable = 1 "
        "UNION ALL SELECT memory_id, old_namespace, old_category, old_public "
        f"FROM federation_changes WHERE memory_id IN ({marks}) AND seq IS NOT NULL AND old_exportable = 1"
        ") audiences GROUP BY id, namespace, category",
        *ids, *ids,
    )
    for row in audiences:
        await _append_change(ops, row, old=(int(row["was_public"]), 1), new=(0, 0))
    while await _publish(ops, memory_ids=ids) == _PUBLISH_BATCH:
        pass


def _redispatch_eligible_predicate(dialect: str) -> str:
    """The feed's own export predicate, as an unaliased ``memories`` filter.

    ``redispatch_memory_ids`` re-advertises CURRENT STATE, so the only rows it
    may publish are the ones the live feed itself would serve. Reusing
    ``eligible_for_federation`` is what keeps the two definitions from
    drifting: it already carries the ``federation_source IS NULL`` loop-guard,
    the lifecycle exclusions, the vault credential boundary and the world-read
    gate. Hand-writing a subset of those terms (the round-1 defect) let a vault
    row through and published a revocation as live content.
    """
    from mnemos.core.eligibility import eligible_for_federation

    return eligible_for_federation("", dialect=dialect)


async def redispatch_memory_ids(tx, memory_ids):
    """Append a fresh, publishable change for each id that needs re-serving.

    F-15 reconcile: the receiver's durable fence drops any event whose
    sequence it already applied, so a replica that lost a row locally can
    never re-apply the original one. Publishing a NEW event for the current
    state -- stamped in the source's clock order by the next ``_publish`` --
    is how the row becomes reachable again without touching the fence, the
    receiver, or the diagnostic history.

    Only the current state of an exportable row is re-advertised: a row that
    left the feed (deleted, archived, consolidated, vault, or became private
    offsite) already produces its own withdrawal/consolidation event, and
    re-advertising it would mislabel a revocation as live data. Rows with
    ``federation_source`` set are skipped for the same reason they are never
    on the feed: they have no publishable event to replay.
    """
    ids = [str(mid) for mid in memory_ids if mid]
    if not ids:
        return 0
    ops = _ops(tx)
    placeholders = ",".join("?" for _ in ids)
    rows = await ops.fetchall(
        "SELECT id, namespace, category, permission_mode, updated FROM memories "
        f"WHERE id IN ({placeholders}) AND " + _redispatch_eligible_predicate(ops.dialect),
        *ids,
    )
    if not rows:
        # Nothing to publish: no clock touch, no write lock on the journal.
        return 0
    for row in rows:
        public = int(int(row.get("permission_mode") or 0) % 10 >= 4)
        await _append_change(ops, row, old=(public, 1), new=(public, 1))
    # Reserve the sequences here rather than leaving them to the next
    # ``_publish``: a replica whose cursor is already at ``journal:N`` would
    # never see a replayed event that happened to land on N. _publish bumps
    # the clock by the number of rows it assigns, so the re-advertised events
    # are strictly after every sequence already handed out. One _publish call
    # sequences at most _PUBLISH_BATCH rows, so drain until a short batch:
    # otherwise ids past the first batch stay pending and the count below
    # would claim events that were never published.
    published_ids = [row["id"] for row in rows]
    while await _publish(ops, memory_ids=published_ids) == _PUBLISH_BATCH:
        pass
    return len(rows)
