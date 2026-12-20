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

from mnemos.core.config import federation_feed_include_private
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

CURSOR_PREFIX = "journal:"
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
    await _ops(tx).execute(
        "UPDATE memories SET federation_remote_updated = NULL, deleted_at = NULL, "
        "consolidated_into = NULL, consolidated_at = NULL, archived_at = NULL "
        "WHERE id = ? AND federation_source = ?",
        f"fed:{peer_name}:{remote_id}",
        peer_name,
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
    compressed_column = ", v.compressed_content AS journal_compressed" if prefer_compressed else ""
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
        "LEFT JOIN memories m ON m.id = e.memory_id" + compressed_join + embedding_join,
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
        and row.get("namespace") != "vault"
        and row.get("deleted_at") is None
        and row.get("archived_at") is None
        and row.get("consolidated_into") is None
        and (federation_feed_include_private() or int(row.get("permission_mode") or 0) % 10 >= 4)
        and (not namespaces or row.get("namespace") in namespaces)
        and (not categories or row.get("category") in categories)
    )


async def _resolve(event, current, namespaces, categories, include_embedding=False):
    if _authorized(current, namespaces, categories):
        result = dict(current)
        if "journal_embedding_value" in result:
            result["embedding"] = result.pop("journal_embedding_value")
        # Oracle LOBs must be consumed before the connection leaves its tx.
        from mnemos.persistence.worker_lifecycle import _await

        for name in ("content", "verbatim_content", "metadata", "embedding", "journal_compressed"):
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
            result["content"] = compressed
            result["compressed_content"] = compressed
            result["verbatim_content"] = None
        if include_embedding:
            from mnemos.core.config import embed_http_model_override, get_settings

            result["embedding_model"] = (
                embed_http_model_override() or get_settings().providers.inference_embed_model or "unknown"
            )
        else:
            result.pop("embedding", None)
    elif (
        current.get("consolidated_into")
        and current.get("federation_source") is None
        and current.get("namespace") != "vault"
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
        result = {
            "id": event["memory_id"],
            "type": "withdrawal",
            "namespace": event.get("old_namespace") or event.get("new_namespace"),
            "updated": current["journal_updated"],
            "created": current["journal_updated"],
        }
    result["federation_sequence"] = int(current["journal_sequence"])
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


async def accept_event(tx, peer_name, remote_id, *, sequence, remote_updated, withdrawn, skipped=False):
    """Fence replay and persist deletion knowledge in the mutation transaction.

    MN-35: when the row this event targets is soft-deleted on THIS node,
    the caller passes ``skipped=True``: the fence is still READ (an already
    fenced replay takes the F-3 repair branch the same way), but nothing is
    WRITTEN. ``accept_event`` records an inbound sequence as *applied*; a
    replica this node soft-deleted is deliberately not applied — the row
    stays deleted and undeleting is a policy decision — so a skipped event
    must leave the fence where the replica's content actually is. A
    replica restored later (PERSEPHONE restore, the deletion-request
    restore phase) is not fenced against its pending revision, and the
    replay applies normally.
    """
    ops = _ops(tx)
    # Also serializes the first insert, for which a SELECT FOR UPDATE has no
    # row to lock. This lock shares the source clock but does not increment it.
    await ops.execute("UPDATE federation_change_clock SET value = value WHERE id = 1")
    state = await ops.fetchone(
        "SELECT last_sequence, remote_updated, withdrawn FROM federation_receive_state "
        "WHERE peer_name = ? AND remote_id = ?",
        peer_name,
        remote_id,
    )
    timestamp = _datetime(remote_updated)
    if sequence is not None:
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 1:
            raise ValueError("invalid federation source sequence")
        if state and state["last_sequence"] is not None and sequence <= int(state["last_sequence"]):
            return False
    elif state:
        if state["last_sequence"] is not None:
            return False
        prior = _datetime(state["remote_updated"])
        if prior is not None and (timestamp is None or timestamp <= prior):
            return False
    if skipped:
        # MN-35: the event is deliberately not applied (its replica is
        # soft-deleted on this node). The read above already settled the
        # replay decision; writing the fence would claim the sequence as
        # applied when nothing was.
        return True
    if state:
        await ops.execute(
            "UPDATE federation_receive_state SET last_sequence = ?, remote_updated = ?, withdrawn = ? "
            "WHERE peer_name = ? AND remote_id = ?",
            sequence,
            timestamp,
            int(withdrawn),
            peer_name,
            remote_id,
        )
    else:
        await ops.execute(
            "INSERT INTO federation_receive_state(peer_name, remote_id, last_sequence, remote_updated, withdrawn) "
            "VALUES (?, ?, ?, ?, ?)",
            peer_name,
            remote_id,
            sequence,
            timestamp,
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
        "SELECT cursor_value FROM federation_peer_cursors "
        f"WHERE peer_id = ? AND {predicate}",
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

    Two predicates decide what compaction may ever remove:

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
            "seq IS NOT NULL AND changed_at < ? AND seq NOT IN ("
            "  SELECT keep_seq FROM ("
            "    SELECT MAX(seq) AS keep_seq FROM federation_changes "
            "    WHERE seq IS NOT NULL AND changed_at < ? "
            "    GROUP BY memory_id"
            "  ) AS keep"
            ")"
        )
    exists = (
        "EXISTS ("
        "  SELECT 1 FROM federation_changes AS newer "
        "  WHERE newer.memory_id = e.memory_id "
        "  AND newer.seq IS NOT NULL "
        "  AND newer.seq > e.seq "
        "  AND newer.changed_at < ?"
        ")"
    )
    return f"e.seq IS NOT NULL AND e.changed_at < ? AND {exists}"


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


def _redispatch_eligible_predicate() -> str:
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

    return eligible_for_federation("")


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
        f"WHERE id IN ({placeholders}) AND " + _redispatch_eligible_predicate(),
        *ids,
    )
    if not rows:
        # Nothing to publish: no clock touch, no write lock on the journal.
        return 0
    for row in rows:
        public = 1 if (federation_feed_include_private() or int(row.get("permission_mode") or 0) % 10 >= 4) else 0
        await ops.execute(
            "INSERT INTO federation_changes(memory_id,changed_at,old_namespace,old_category,"
            "old_public,old_exportable,new_namespace,new_category,new_public,new_exportable) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            row["id"],
            datetime.now(timezone.utc).isoformat(),
            row.get("namespace"),
            row.get("category"),
            public,
            1,
            row.get("namespace"),
            row.get("category"),
            public,
            1,
        )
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
