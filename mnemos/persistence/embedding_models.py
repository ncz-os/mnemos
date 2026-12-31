"""Which model produced a memory's stored vector: one implementation for all backends.

The ``memory_embedding_models`` table holds at most one row per memory.
The statements are portable SQL run through the dialect adapter the
lifecycle workers use, so the six backends share this code. See
:mod:`mnemos.core.embedding_identity` for the record itself.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from typing import Any

from mnemos.core.config import embed_unattributed_rows_env
from mnemos.core.embedding_identity import (
    ATTRIBUTION_DECLARED,
    ATTRIBUTION_RECORDED,
    ATTRIBUTIONS,
    CHECK_MAX_LENGTH,
    MODEL_MAX_LENGTH,
    MODEL_VERSION_MAX_LENGTH,
    VectorIdentity,
    VectorRefused,
    admit_vector,
    can_have_width,
    check_matches,
    checked_vector,
    content_revision,
    identity_record,
    record_vector_model,
    vector_identity,
    vector_space,
)
from mnemos.core.secret_detection import redact_field_with_stored
from mnemos.persistence.archive_format import is_archive_stub
from mnemos.persistence.base import Transaction
from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

logger = logging.getLogger(__name__)

#: Ids per ``IN`` list; below the limit of every supported engine.
_FETCH_BATCH = 500

#: The one row of ``embedding_store_claim``: the space this store's recorded vectors belong to.
_CLAIM_READ = "SELECT vector_space AS vector_space FROM embedding_store_claim WHERE claim_id = 1"

# The whitespace characters recognized by str.strip().
_BLANK_CHARS = (
    "\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
)


def _pending_text_filter(dialect: str) -> tuple[str, str]:
    if dialect == "sqlite":
        return " AND TRIM(m.content, ?) <> ''", _BLANK_CHARS
    pattern = f"[^{_BLANK_CHARS}]"
    if dialect == "postgres":
        return " AND m.content ~ ?", pattern
    if dialect == "mysql":  # The transaction adapter also uses this dialect for MariaDB.
        return " AND m.content REGEXP ?", pattern
    if dialect == "db2":
        return " AND REGEXP_LIKE(m.content, CAST(? AS VARCHAR(128)))", pattern
    return " AND REGEXP_LIKE(m.content, ?)", pattern


_RECORD_COLUMNS = (
    "memory_id, model, model_version, normalized, vector_check, vector_space, vector_dimension, attribution"
)


def embeddable_text(row: Any) -> str:
    """The text of a memory row that is sent to the embedder; blank when there is none."""
    return redact_field_with_stored(row.get("content"), row.get("metadata"), "content")


def _ops(tx: Transaction) -> _Ops | None:
    """The dialect adapter for ``tx``; ``None`` for a wrapper with no known engine."""
    try:
        return _Ops(tx, transaction_dialect(tx))
    except TypeError:
        return None


def _flag(value: Any) -> int | None:
    return None if value is None else int(bool(value))


def _page(ops: _Ops, limit: int) -> str:
    value = max(1, min(int(limit), _FETCH_BATCH))
    return f" FETCH FIRST {value} ROWS ONLY" if ops.dialect in {"oracle", "db2"} else f" LIMIT {value}"


def _floats(value: Any) -> list[float]:
    """A stored vector as floats, from any driver's representation of it."""
    if value is None:
        return []
    if isinstance(value, (bytes, bytearray)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        value = json.loads(value)
    return [float(item) for item in value]


async def use_current_locking_reads(tx: Transaction, ops: _Ops) -> bool:
    """Use MySQL's current locking reads for the rest of a MariaDB transaction.

    With ``innodb_snapshot_isolation``, MariaDB refuses (error 1020) a locking
    read or vector-index write once another writer committed after this
    transaction's first read. The transaction restores the setting when it
    ends. Returns False where the server has no such setting.
    """
    if getattr(tx, "restore_snapshot_isolation", None) is not False:
        return True  # already done, or not a transaction that can restore it
    rows = await ops.fetchall("SHOW VARIABLES LIKE 'innodb_snapshot_isolation'")
    if not rows:
        return False
    setting = {str(key).lower(): value for key, value in rows[0].items()}
    if str(setting.get("value", "")).upper() == "ON":
        await ops.execute("SET SESSION innodb_snapshot_isolation = OFF")
        tx.restore_snapshot_isolation = True
    return True


class EmbeddingModelMixin:
    """Record and read the model that produced a memory's stored vector."""

    # Where this backend keeps vectors. The backends with a separate
    # ``memory_embeddings`` table (SQLite, MariaDB) override these.
    _VECTOR_FROM = "memories m"
    _VECTOR_COLUMN = "m.embedding"
    #: An expression that reads the vector in a form ``_floats`` accepts.
    _VECTOR_TEXT = "m.embedding"

    # How this backend finds a memory without a vector. The backends with a
    # separate ``memory_embeddings`` table override these.
    _PENDING_FROM = "memories m"
    _PENDING_CONDITION = "m.embedding IS NULL"

    #: Query spaces already reported as sharing the store with other spaces.
    _reported_mixed_spaces: frozenset[str] = frozenset()
    _reported_unnamed_query = False

    async def _insert_model_record(self, ops: _Ops, memory_id: str, record: Mapping[str, Any]) -> bool:
        model, check = record.get("model"), record.get("check")
        if not isinstance(model, str) or not model or len(model) > MODEL_MAX_LENGTH:
            return False
        if not isinstance(check, str) or not check or len(check) > CHECK_MAX_LENGTH:
            return False
        version = record.get("model_version")
        if not isinstance(version, str) or not version or len(version) > MODEL_VERSION_MAX_LENGTH:
            version = None
        attribution = record.get("attribution")
        replace = ""
        if ops.dialect == "mysql":
            # Replaced in place: InnoDB locks the gap around a key that a
            # DELETE did not find, and concurrent first writes then deadlock.
            columns = [name.strip() for name in _RECORD_COLUMNS.split(",")][1:]
            replace = " ON DUPLICATE KEY UPDATE " + ", ".join(f"{name} = VALUES({name})" for name in columns)
        await ops.execute(
            f"INSERT INTO memory_embedding_models ({_RECORD_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?){replace}",
            memory_id,
            model,
            version,
            _flag(record.get("normalized")),
            check,
            vector_space(model, version),
            int(check.partition(":")[0]),
            attribution if attribution in ATTRIBUTIONS else ATTRIBUTION_RECORDED,
        )
        return True

    # ── admission: the one rule for storing a vector ─────────────────────────

    def unstorable_vector(self, vector: Sequence[float]) -> str | None:
        """Why this backend cannot hold ``vector`` at all, or ``None``."""
        require = getattr(self, "_require_dim", None)
        if require is not None:
            try:
                require(vector, "vector admission")
            except Exception as exc:  # noqa: BLE001 - the backend's own width error
                return str(exc)
        return None

    _no_snapshot_setting = False  # set once a server turns out not to have it

    async def vector_refusal(self, tx: Transaction, vector: Any, identity: VectorIdentity | None = None) -> str | None:
        """Why ``vector`` must not be stored in this store, or ``None``.

        A vector is stored only when it is one this backend can hold, of the
        store's width, and of a model the store's vectors come from. The
        first recorded vector of a store claims its model. The claim is kept
        in ``embedding_store_claim`` and stays when no memory in use holds a
        vector; it is read under a lock held until ``tx`` ends, so it cannot
        change while a vector is stored and two processes cannot claim two
        models. A vector that names no model is stored only while the store
        has no claim.
        """
        ops = _ops(tx)
        if ops is None:
            return None
        try:
            numbers = checked_vector(vector)
        except ValueError as exc:
            return str(exc)
        identity = identity or vector_identity(vector)
        space = None
        if identity is not None:
            record = identity_record(numbers, identity)
            if record is None or record["vector_space"] is None:
                return "the record of its model cannot be stored (the model's name or a value is missing or too long)"
            space = record["vector_space"]
        problem = self.unstorable_vector(numbers)
        if problem is not None:
            return problem
        await self._standard_snapshot_reads(tx, ops)
        async with self._whole_store(ops):
            return await self._claim_refusal(ops, numbers, space)

    @asynccontextmanager
    async def _whole_store(self, ops: _Ops):
        """Read every row of the store, whoever the transaction acts for.

        The model claim belongs to the database, not to one user. With row
        level security the user of the transaction sees only some memories, so
        the claim is read with that user unset and the user is set back.
        """
        previous = ""
        if ops.dialect == "postgres":
            rows = await ops.fetchall("SELECT current_setting('mnemos.current_user_id', TRUE) AS value")
            previous = (rows[0].get("value") if rows else "") or ""
        if not previous:
            yield
            return
        setting = "SELECT set_config('mnemos.current_user_id', ?, TRUE) AS value"
        await ops.fetchall(setting, "")
        try:
            yield
        except BaseException:
            # A failed statement leaves a transaction that only rolls back.
            with suppress(Exception):
                await ops.fetchall(setting, previous)
            raise
        await ops.fetchall(setting, previous)

    async def _claim_refusal(self, ops: _Ops, numbers: list[float], space: str | None) -> str | None:
        """:meth:`vector_refusal` once the vector itself is acceptable."""
        claim = await self._held_claim(ops, space)
        if claim is None or claim == space:
            return await self._width_refusal(ops, len(numbers))
        if space is None:
            return f"it names no model and the vectors of this store come from {claim}"
        return f"its model is {space} but the vectors of this store come from {claim}"

    # ── the store's claim: the one space its recorded vectors belong to ──────

    async def _store_claim(self, ops: _Ops, *, lock: str | None = None) -> str | None:
        """The space this store is claimed by, or ``None``.

        ``lock`` holds the claim until the transaction ends: ``"share"``
        beside other writers and against a change, ``"exclusive"`` to change
        it. A locking read answers with the committed claim, whichever
        snapshot the transaction reads from; where the engine cannot give
        that (a snapshot transaction on PostgreSQL after the claim changed)
        the statement fails and the transaction is rolled back.
        """
        sql = _CLAIM_READ
        if lock is not None and ops.dialect in {"oracle", "db2"}:
            mode = "SHARE" if lock == "share" else "EXCLUSIVE"
            await ops.execute(f"LOCK TABLE embedding_store_claim IN {mode} MODE")
        elif lock is not None and ops.dialect == "postgres":
            sql += " FOR SHARE" if lock == "share" else " FOR UPDATE"
        elif lock is not None and ops.dialect == "mysql":
            sql += " LOCK IN SHARE MODE" if lock == "share" else " FOR UPDATE"
        # SQLite: a write transaction already excludes every other writer.
        rows = await ops.fetchall(sql)
        if not rows and lock == "exclusive" and ops.dialect in {"postgres", "mysql"}:
            # The row is what these engines lock; a store that lost it gets it back.
            await ops.execute(
                "INSERT INTO embedding_store_claim (claim_id) VALUES (1) ON CONFLICT (claim_id) DO NOTHING"
                if ops.dialect == "postgres"
                else "INSERT IGNORE INTO embedding_store_claim (claim_id) VALUES (1)"
            )
            rows = await ops.fetchall(sql)
        return (rows[0].get("vector_space") or None) if rows else None

    async def _set_store_claim(self, ops: _Ops, space: str | None) -> None:
        """Write the claim. The caller holds it exclusively."""
        if await ops.fetchall(_CLAIM_READ):
            await ops.execute(
                "UPDATE embedding_store_claim SET vector_space = ?, claimed_at = CURRENT_TIMESTAMP WHERE claim_id = 1",
                space,
            )
        else:
            await ops.execute("INSERT INTO embedding_store_claim (claim_id, vector_space) VALUES (1, ?)", space)

    async def _claim_unused(self, ops: _Ops, *, current: bool = False) -> bool:
        """Whether the store holds no model record at all, so its claim describes nothing.

        ``current`` is asked with the claim held exclusively and answers for
        the committed state. A PostgreSQL transaction that reads from one
        snapshot cannot see what was recorded after it began, so there the
        claim counts as in use.
        """
        if current and ops.dialect == "postgres":
            rows = await ops.fetchall("SELECT current_setting('transaction_isolation') AS value")
            if str((rows[0].get("value") if rows else "") or "").lower() != "read committed":
                return False
        sql = "SELECT memory_id AS memory_id FROM memory_embedding_models" + _page(ops, 1)
        return not await ops.fetchall(sql + (self._current_read(ops) if current else ""))

    async def _lock_space_claim(self, ops: _Ops, space: str | None = None, *, replace: bool = False) -> str | None:
        """Take the claim exclusively until the transaction ends, settle it, and return it.

        An unclaimed store takes the space of its recorded vectors in use
        (records written before the claim was kept): ``space`` when it is one
        of them. Without such vectors it takes ``space``. With ``replace``, a
        claim of another space gives way to ``space`` once no model record is
        left in the store.
        """
        stored = claim = await self._store_claim(ops, lock="exclusive")
        if replace and claim is not None and claim != space and await self._claim_unused(ops, current=True):
            claim = None
        if claim is None and space is not None and await self._space_in_use(ops, space, current=True):
            claim = space
        if claim is None:
            claim = await self._other_space_in_use(ops, current=True) or space
        if claim != stored:
            await self._set_store_claim(ops, claim)
        return claim

    async def _held_claim(self, ops: _Ops, space: str | None) -> str | None:
        """The claim a vector of ``space`` is checked against, held until the transaction ends.

        A vector of the claimed space shares the claim with other writers.
        The first vector of an unclaimed store claims it, and so does one that
        arrives when no model record is left, both with the claim held
        exclusively. A vector of another space is answered without a lock.
        """
        claim = await self._store_claim(ops)
        if claim is not None and claim == space:
            claim = await self._store_claim(ops, lock="share")
            if claim is not None:
                return claim
        elif claim is not None and not await self._claim_unused(ops):
            return claim
        return await self._lock_space_claim(ops, space, replace=True)

    def _claims_sql(self, columns: str, condition: str, ops: _Ops, current: bool) -> str:
        """One record of a vector in use: of a live, unarchived memory."""
        return (
            f"SELECT {columns} FROM {self._VECTOR_FROM} JOIN memory_embedding_models emm ON emm.memory_id = m.id "
            f"WHERE m.deleted_at IS NULL AND m.archived_at IS NULL AND {self._VECTOR_COLUMN} IS NOT NULL{condition}"
            + _page(ops, 1)
            + (self._current_read(ops) if current else "")
        )

    async def _space_in_use(self, ops: _Ops, space: str, *, current: bool = False) -> bool:
        sql = self._claims_sql("m.id AS id", " AND emm.vector_space = ?", ops, current)
        return bool(await ops.fetchall(sql, space))

    async def _other_space_in_use(self, ops: _Ops, *, current: bool = False) -> str | None:
        columns = "emm.vector_space AS vector_space, emm.model AS model, emm.model_version AS model_version"
        rows = await ops.fetchall(self._claims_sql(columns, "", ops, current))
        if not rows:
            return None
        row = rows[0]
        return row.get("vector_space") or vector_space(row["model"], row.get("model_version")) or str(row["model"])

    async def _standard_snapshot_reads(self, tx: Transaction, ops: _Ops) -> None:
        """Use current locking reads for MariaDB vector writes and deletions."""
        if ops.dialect != "mysql" or self._no_snapshot_setting:
            return
        if not await use_current_locking_reads(tx, ops):
            self._no_snapshot_setting = True

    async def _width_refusal(self, ops: _Ops, width: int) -> str | None:
        """SQLite has no column of a fixed width; its stored vectors state it."""
        if ops.dialect != "sqlite":
            return None
        for table in ("memory_embeddings", "memories"):
            rows = await ops.fetchall(
                "SELECT CASE WHEN json_valid(CAST(embedding AS TEXT)) "
                "THEN json_array_length(CAST(embedding AS TEXT)) ELSE -1 END AS width "
                f"FROM {table} WHERE embedding IS NOT NULL LIMIT 1"
            )
            if rows and rows[0]["width"] is not None and int(rows[0]["width"]) != width:
                return f"it has {width} dimensions and this store holds {int(rows[0]['width'])}"
        return None

    async def record_embedding_model(
        self,
        tx: Transaction,
        memory_id: str,
        record: Mapping[str, Any] | None,
    ) -> bool:
        ops = _ops(tx)
        if ops is None:
            return False
        forget = "DELETE FROM memory_embedding_models WHERE memory_id = ?"
        if record is None or not await ops.fetchall("SELECT id FROM memories WHERE id = ?", memory_id):
            await ops.execute(forget, str(memory_id))
            return False
        if ops.dialect != "mysql":
            await ops.execute(forget, str(memory_id))
        if await self._insert_model_record(ops, memory_id, record):
            return True
        if ops.dialect == "mysql":
            await ops.execute(forget, str(memory_id))
        return False

    async def forget_foreign_vectors(
        self, tx: Transaction, memory_ids: Sequence[str], *, restored: Mapping[str, Mapping[str, Any]] | None = None
    ) -> list[str]:
        """Clear the vectors of memories about to come back into use from another space.

        Call before restoring archived or deleted memories: a re-embed passes
        them over, so their vectors can be of a model the store no longer
        uses, which search never compares and backfill never replaces. A
        vector without a model record is left alone, and so is one whose
        memory has no text to embed again.
        """
        ops = _ops(tx)
        ids = sorted({str(item) for item in memory_ids})
        cleared: list[str] = []
        if ops is None or not ids:
            return cleared
        recorded: dict[str, str] = {}
        for start in range(0, len(ids), _FETCH_BATCH):
            batch = ids[start : start + _FETCH_BATCH]
            marks = ", ".join("?" for _ in batch)
            rows = await ops.fetchall(
                "SELECT memory_id, model, model_version, vector_space FROM memory_embedding_models "
                f"WHERE memory_id IN ({marks})",
                *batch,
            )
            for row in rows:
                space = row.get("vector_space") or vector_space(row["model"], row.get("model_version"))
                recorded[str(row["memory_id"])] = str(space or row["model"])
        if not recorded:
            return cleared
        async with self._whole_store(ops):
            # Held until commit: the claim does not change while these rows return.
            store = await self._store_claim(ops)
            if store is not None:
                store = await self._store_claim(ops, lock="share")
            if store is None:
                # An unclaimed store: the largest of the returning spaces claims it.
                spaces = list(recorded.values())
                store = await self._lock_space_claim(ops, max(sorted(set(spaces)), key=spaces.count))
        # A preserved vector of another model belongs only to its own memory.
        foreign = sorted(memory_id for memory_id, space in recorded.items() if space != store)
        texts = {key: embeddable_text(row) for key, row in (restored or {}).items()}
        lookup = [key for key in foreign if key not in texts]
        for start in range(0, len(lookup), _FETCH_BATCH):
            batch = lookup[start : start + _FETCH_BATCH]
            marks = ", ".join("?" for _ in batch)
            rows = await ops.fetchall(
                f"SELECT m.id AS id, m.content AS content, m.metadata AS metadata FROM memories m WHERE m.id IN ({marks})",
                *batch,
            )
            for row in rows:
                if not is_archive_stub(row["id"], row["content"]):
                    texts[str(row["id"])] = embeddable_text(row)
        # A vector whose memory has no text cannot be computed again: it stays
        # with its record, which keeps it out of the store's own space.
        without_text = [memory_id for memory_id in foreign if not texts.get(memory_id, "").strip()]
        if without_text:
            logger.warning(
                "[EMBED] %d restored memories without text keep their vectors of another model (for example %s); "
                "`mnemos db release-embeddings --discard-unreproducible` removes them",
                len(without_text),
                ", ".join(without_text[:10]),
            )
        for memory_id in foreign:
            if memory_id in without_text:
                continue
            await self.clear_memory_embedding(tx, memory_id)  # type: ignore[attr-defined]
            await ops.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
            cleared.append(memory_id)
        if cleared:
            logger.warning(
                "[EMBED] %d restored memories had vectors of another model than %s; they were cleared "
                "(`mnemos db backfill-embeddings --apply` embeds them again)",
                len(cleared),
                store,
            )
        return cleared

    async def fetch_embedding_models(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        ops = _ops(tx)
        ids = list(dict.fromkeys(str(item) for item in memory_ids))
        found: dict[str, dict[str, Any]] = {}
        if ops is None:
            return found
        for start in range(0, len(ids), _FETCH_BATCH):
            batch = ids[start : start + _FETCH_BATCH]
            marks = ", ".join("?" for _ in batch)
            rows = await ops.fetchall(
                f"SELECT {_RECORD_COLUMNS} FROM memory_embedding_models WHERE memory_id IN ({marks})",
                *batch,
            )
            for row in rows:
                normalized = row.get("normalized")
                dimension = row.get("vector_dimension")
                found[str(row["memory_id"])] = {
                    "model": row.get("model"),
                    "model_version": row.get("model_version"),
                    "normalized": None if normalized is None else bool(int(normalized)),
                    "check": row.get("vector_check"),
                    "vector_space": row.get("vector_space") or vector_space(row.get("model"), row.get("model_version")),
                    "dimension": None if dimension is None else int(dimension),
                    "attribution": row.get("attribution") or ATTRIBUTION_RECORDED,
                }
        return found

    async def complete_embedding_records(self, tx: Transaction, limit: int = _FETCH_BATCH) -> int:
        ops = _ops(tx)
        if ops is None:
            return 0
        rows = await ops.fetchall(
            "SELECT memory_id, model, model_version, vector_check FROM memory_embedding_models "
            "WHERE vector_space IS NULL ORDER BY memory_id" + _page(ops, limit)
        )
        for row in rows:
            await ops.execute(
                "UPDATE memory_embedding_models SET vector_space = ?, vector_dimension = ? "
                "WHERE memory_id = ? AND vector_space IS NULL",
                # A name with no space of its own still leaves the queue.
                vector_space(row["model"], row.get("model_version")) or str(row["model"]),
                int(str(row["vector_check"]).partition(":")[0]),
                str(row["memory_id"]),
            )
        return len(rows)

    async def embedding_space_summary(self, tx: Transaction) -> dict[str, Any]:
        ops = _ops(tx)
        summary: dict[str, Any] = {"spaces": [], "without_model": 0, "without_model_deleted": 0, "pending": 0}
        if ops is None:
            return summary
        rows = await ops.fetchall(
            "SELECT emm.vector_space AS vector_space, emm.vector_dimension AS vector_dimension, "
            "emm.attribution AS attribution, COUNT(*) AS n "
            f"FROM {self._VECTOR_FROM} JOIN memory_embedding_models emm ON emm.memory_id = m.id "
            f"WHERE m.deleted_at IS NULL AND {self._VECTOR_COLUMN} IS NOT NULL "
            "GROUP BY emm.vector_space, emm.vector_dimension, emm.attribution"
        )
        summary["spaces"] = sorted(
            (
                {
                    "vector_space": row.get("vector_space"),
                    "dimension": None if row.get("vector_dimension") is None else int(row["vector_dimension"]),
                    "attribution": row.get("attribution") or ATTRIBUTION_RECORDED,
                    "rows": int(row["n"]),
                }
                for row in rows
            ),
            key=lambda item: (-item["rows"], str(item["vector_space"]), item["attribution"]),
        )
        summary["without_model"] = int(
            await ops.scalar(
                f"SELECT COUNT(*) AS n FROM {self._VECTOR_FROM} "
                f"WHERE m.deleted_at IS NULL AND {self._VECTOR_COLUMN} IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id)"
            )
            or 0
        )
        summary["without_model_deleted"] = int(
            await ops.scalar(
                f"SELECT COUNT(*) AS n FROM {self._VECTOR_FROM} "
                f"WHERE m.deleted_at IS NOT NULL AND {self._VECTOR_COLUMN} IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id)"
            )
            or 0
        )
        live = int(await ops.scalar("SELECT COUNT(*) AS n FROM memories WHERE deleted_at IS NULL") or 0)
        summary["pending"] = max(0, live - summary["without_model"] - sum(item["rows"] for item in summary["spaces"]))
        return summary

    async def list_vectors_without_model(
        self, tx: Transaction, *, after_id: str | None = None, limit: int = _FETCH_BATCH, in_use: bool = False
    ) -> list[str]:
        # Deleted memories too: restoring one brings its vector back into search.
        condition = "NOT EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id)"
        if in_use:
            condition = f"m.archived_at IS NULL AND {condition}"
        return await self._list_vector_ids(tx, condition, [], after_id, limit, live_only=in_use)

    async def list_vectors_outside_space(
        self, tx: Transaction, space: str, *, after_id: str | None = None, limit: int = _FETCH_BATCH
    ) -> list[str]:
        return await self._list_vector_ids(
            tx,
            # An archived memory would not be embedded again; it keeps its vector.
            "m.archived_at IS NULL AND "
            "EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id AND emm.vector_space <> ?)",
            [space],
            after_id,
            limit,
        )

    async def list_recorded_vectors(
        self, tx: Transaction, *, after_id: str | None = None, limit: int = _FETCH_BATCH
    ) -> list[str]:
        """Ids, in order, of live unarchived memories whose vector has a model record."""
        return await self._list_vector_ids(
            tx,
            "m.archived_at IS NULL AND EXISTS (SELECT 1 FROM memory_embedding_models emm WHERE emm.memory_id = m.id)",
            [],
            after_id,
            limit,
        )

    async def _list_vector_ids(
        self,
        tx: Transaction,
        condition: str,
        params: list[Any],
        after_id: str | None,
        limit: int,
        *,
        live_only: bool = True,
    ) -> list[str]:
        ops = _ops(tx)
        if ops is None:
            return []
        params = list(params)
        after = ""
        if after_id is not None:
            after = "AND m.id > ? "
            params.append(after_id)
        live = "m.deleted_at IS NULL AND " if live_only else ""
        rows = await ops.fetchall(
            f"SELECT m.id AS id FROM {self._VECTOR_FROM} WHERE {live}"
            f"{self._VECTOR_COLUMN} IS NOT NULL AND {condition} {after}ORDER BY m.id" + _page(ops, limit),
            *params,
        )
        return [str(row["id"]) for row in rows]

    async def _lock_memories(self, ops: _Ops, ids: Sequence[str]) -> None:
        """Hold the rows, so no writer replaces a vector between its read and its record."""
        if ops.dialect == "sqlite":  # one writer at a time already
            return
        marks = ", ".join("?" for _ in ids)
        # Db2 has no FOR UPDATE on an ordered query; its isolation clause takes the same locks.
        lock = " WITH RS USE AND KEEP UPDATE LOCKS" if ops.dialect == "db2" else " FOR UPDATE"
        await ops.fetchall(f"SELECT id FROM memories WHERE id IN ({marks}) ORDER BY id{lock}", *ids)

    @staticmethod
    def _current_read(ops: _Ops) -> str:
        """Suffix that makes a read after the row lock see the committed state.

        InnoDB's default isolation answers a plain read from the
        transaction's first snapshot, even for a row it has since locked.
        The other engines take a new snapshot for every statement.
        """
        return " FOR UPDATE" if ops.dialect == "mysql" else ""

    async def _locked_vectors(self, ops: _Ops, ids: Sequence[str], *, in_use: bool = False) -> dict[str, list[float]]:
        """The stored vectors of ``ids``, read after :meth:`_lock_memories`.

        ``in_use`` leaves out memories that were deleted or archived meanwhile.
        """
        live = " AND m.deleted_at IS NULL AND m.archived_at IS NULL" if in_use else ""
        marks = ", ".join("?" for _ in ids)
        rows = await ops.fetchall(
            f"SELECT m.id AS id, {self._VECTOR_TEXT} AS vector_value FROM {self._VECTOR_FROM} "
            f"WHERE m.id IN ({marks}) AND {self._VECTOR_COLUMN} IS NOT NULL{live}{self._current_read(ops)}",
            *ids,
        )
        return {str(row["id"]): _floats(row["vector_value"]) for row in rows}

    async def _locked_records(
        self, ops: _Ops, ids: Sequence[str], *, current: bool = True
    ) -> dict[str, dict[str, Any]]:
        """The model records of ``ids``, read after :meth:`_lock_memories`."""
        marks = ", ".join("?" for _ in ids)
        rows = await ops.fetchall(
            "SELECT memory_id, model, model_version, vector_space, vector_check FROM memory_embedding_models "
            f"WHERE memory_id IN ({marks}){self._current_read(ops) if current else ''}",
            *ids,
        )
        return {str(row["memory_id"]): row for row in rows}

    async def declare_embedding_models(self, tx: Transaction, memory_ids: Sequence[str], model: str) -> dict[str, int]:
        ops = _ops(tx)
        ids = sorted({str(item) for item in memory_ids})[:_FETCH_BATCH]
        result = {"declared": 0, "refused": 0}
        if ops is None or not ids:
            return result
        await self._lock_memories(ops, ids)
        async with self._whole_store(ops):
            claim = await self._lock_space_claim(ops, replace=True)
        recorded = await self._locked_records(ops, ids)
        for memory_id, vector in sorted((await self._locked_vectors(ops, ids)).items()):
            if memory_id in recorded:
                continue
            record = identity_record(vector, VectorIdentity(model), attribution=ATTRIBUTION_DECLARED)
            # The declaration cannot be true for a vector of another width.
            if record is None or not can_have_width(model, len(vector)):
                result["refused"] += 1
                continue
            stored = await self._insert_model_record(ops, memory_id, record)
            result["declared" if stored else "refused"] += 1
            if stored and claim is None and record.get("vector_space"):
                # The first records of an unclaimed store say what it holds.
                claim = record["vector_space"]
                await self._set_store_claim(ops, claim)
        return result

    async def claimed_embedding_space(self, tx: Transaction) -> str | None:
        ops = _ops(tx)
        return None if ops is None else await self._store_claim(ops)

    async def adopt_embedding_claim(self, tx: Transaction) -> str | None:
        ops = _ops(tx)
        if ops is None:
            return None
        claim = await self._store_claim(ops)
        if claim is not None:
            return claim
        rows = await ops.fetchall(
            f"SELECT DISTINCT emm.vector_space AS vector_space FROM {self._VECTOR_FROM} "
            "JOIN memory_embedding_models emm ON emm.memory_id = m.id "
            f"WHERE m.deleted_at IS NULL AND m.archived_at IS NULL AND {self._VECTOR_COLUMN} IS NOT NULL"
            + _page(ops, 2)
        )
        spaces = [row.get("vector_space") for row in rows]
        if len(spaces) != 1 or not spaces[0]:
            return None  # nothing recorded, or several models: the first writer's decides
        async with self._whole_store(ops):
            return await self._lock_space_claim(ops, str(spaces[0]))

    async def claim_embedding_space(self, tx: Transaction, space: str) -> str | None:
        ops = _ops(tx)
        if ops is None:
            return None
        previous = await self._store_claim(ops, lock="exclusive")
        if previous != space:
            await self._set_store_claim(ops, space)
        return previous

    async def _release_plan(
        self, ops: _Ops, ids: Sequence[str], space: str, *, replace_unverified: bool, current: bool
    ) -> dict[str, list[str]]:
        """Which of ``ids`` hold a vector a release to ``space`` concerns.

        The one rule behind both the count and the release. ``release``: to be
        cleared and embedded again. ``without_text``: to be cleared, but the
        memory has no text to embed again. ``stale``: of another space by a
        record that describes an earlier vector, and not to be replaced.
        """
        plan: dict[str, list[str]] = {"release": [], "without_text": [], "stale": []}
        vectors: dict[str, list[float]] = {}
        texts: dict[str, str] = {}
        marks = ", ".join("?" for _ in ids)
        suffix = self._current_read(ops) if current else ""
        rows = await ops.fetchall(
            f"SELECT m.id AS id, {self._VECTOR_TEXT} AS vector_value FROM {self._VECTOR_FROM} "
            f"WHERE m.id IN ({marks}) AND {self._VECTOR_COLUMN} IS NOT NULL "
            f"AND m.deleted_at IS NULL AND m.archived_at IS NULL{suffix}",
            *ids,
        )
        vectors = {str(row["id"]): _floats(row["vector_value"]) for row in rows}
        rows = await ops.fetchall(
            f"SELECT m.id AS id, m.content AS content, m.metadata AS metadata FROM memories m "
            f"WHERE m.id IN ({marks}){suffix}",
            *ids,
        )
        texts = {str(row["id"]): embeddable_text(row) for row in rows}
        for memory_id, record in sorted((await self._locked_records(ops, ids, current=current)).items()):
            vector = vectors.get(memory_id)
            if vector is None:
                continue
            recorded = (
                record.get("vector_space")
                or vector_space(record.get("model"), record.get("model_version"))
                or str(record.get("model"))
            )
            verified = check_matches(record.get("vector_check"), vector)
            if verified and recorded == space:
                continue
            if not verified and not replace_unverified:
                if recorded != space:
                    plan["stale"].append(memory_id)
                continue
            plan["release" if texts.get(memory_id, "").strip() else "without_text"].append(memory_id)
        return plan

    async def plan_vector_release(
        self, tx: Transaction, memory_ids: Sequence[str], space: str, *, replace_unverified: bool = False
    ) -> dict[str, list[str]]:
        """What :meth:`release_vectors_outside_space` would do; nothing is locked or written."""
        ops = _ops(tx)
        ids = sorted({str(item) for item in memory_ids})[:_FETCH_BATCH]
        if ops is None or not ids:
            return {"release": [], "without_text": [], "stale": []}
        return await self._release_plan(ops, ids, space, replace_unverified=replace_unverified, current=False)

    async def release_vectors_outside_space(
        self,
        tx: Transaction,
        memory_ids: Sequence[str],
        space: str,
        *,
        replace_unverified: bool = False,
        discard_unreproducible: bool = False,
    ) -> list[str]:
        ops = _ops(tx)
        ids = sorted({str(item) for item in memory_ids})[:_FETCH_BATCH]
        released: list[str] = []
        if ops is None or not ids:
            return released
        await self._lock_memories(ops, ids)
        plan = await self._release_plan(ops, ids, space, replace_unverified=replace_unverified, current=True)
        for memory_id in plan["stale"]:
            # Kept with its record: without one the vector would be searched
            # as if it were of the current model.
            logger.warning(
                "[EMBED] %s: the model record describes an earlier vector; neither is changed "
                "(`mnemos db reembed` replaces the vector)",
                memory_id,
            )
        chosen = plan["release"] + (plan["without_text"] if discard_unreproducible else [])
        for memory_id in sorted(chosen):
            await self.clear_memory_embedding(tx, memory_id)  # type: ignore[attr-defined]
            released.append(memory_id)
            await ops.execute("DELETE FROM memory_embedding_models WHERE memory_id = ?", memory_id)
        return released

    # ── backfill ─────────────────────────────────────────────────────────────

    async def embedding_present_at_revision(
        self, tx: Transaction, memory_id: str, *, expected_revision: str
    ) -> bool | None:
        ops = _ops(tx)
        if ops is None:
            return None
        row = await ops.fetchone(
            f"SELECT m.content_hash, CASE WHEN {self._PENDING_CONDITION} THEN 0 ELSE 1 END AS has_vector "
            f"FROM {self._PENDING_FROM} WHERE m.id = ? AND m.deleted_at IS NULL AND m.archived_at IS NULL",
            memory_id,
        )
        if row is None or row["content_hash"] is None or str(row["content_hash"]) != expected_revision:
            return None
        return bool(int(row["has_vector"]))

    def _pending_where(self) -> str:
        return (
            f"FROM {self._PENDING_FROM} WHERE m.deleted_at IS NULL AND m.archived_at IS NULL "
            f"AND m.content IS NOT NULL AND {self._PENDING_CONDITION}"
        )

    async def count_pending_embeddings(self, tx: Transaction) -> int:
        ops = _ops(tx)
        return 0 if ops is None else int(await ops.scalar(f"SELECT COUNT(*) AS n {self._pending_where()}") or 0)

    async def has_pending_embeddings(self, tx: Transaction) -> bool:
        ops = _ops(tx)
        if ops is None:
            return False
        text_filter, pattern = _pending_text_filter(ops.dialect)
        sql = f"SELECT 1 AS present {self._pending_where()}{text_filter}" + _page(ops, 1)
        return (await ops.scalar(sql, pattern)) is not None

    async def list_pending_embeddings(
        self, tx: Transaction, *, after_id: str | None = None, limit: int = 100, skip_blank: bool = False
    ) -> list[dict[str, Any]]:
        ops = _ops(tx)
        if ops is None:
            return []
        text_filter, pattern = _pending_text_filter(ops.dialect) if skip_blank else ("", None)
        text_params = [pattern] if pattern is not None else []
        after, params = ("", []) if after_id is None else (" AND m.id > ?", [after_id])
        return await ops.fetchall(
            "SELECT m.id AS id, m.content AS content, m.metadata AS metadata, m.content_hash AS content_hash "
            f"{self._pending_where()}{text_filter}{after} ORDER BY m.id" + _page(ops, limit),
            *text_params,
            *params,
        )

    async def fill_pending_embedding(
        self,
        tx: Transaction,
        memory_id: str,
        embedding: Any,
        *,
        revision: str,
        identity: VectorIdentity | None = None,
        attribution: str = ATTRIBUTION_RECORDED,
    ) -> bool:
        ops = _ops(tx)
        if ops is None or not embedding:
            return False
        vector = checked_vector(embedding)
        if attribution == ATTRIBUTION_RECORDED and (identity or vector_identity(embedding)) is None:
            raise ValueError("a vector computed here must name the model that produced it")
        memory_id = str(memory_id)
        await self._lock_memories(ops, [memory_id])
        row = await ops.fetchone(
            f"SELECT m.content_hash AS content_hash, m.content AS content FROM {self._PENDING_FROM} "
            f"WHERE m.id = ? AND m.deleted_at IS NULL AND m.archived_at IS NULL "
            f"AND {self._PENDING_CONDITION}{self._current_read(ops)}",
            memory_id,
        )
        if row is None or (row["content_hash"] or content_revision(row["content"])) != str(revision):
            return False
        if not await admit_vector(self, tx, embedding, identity):
            if attribution == ATTRIBUTION_RECORDED:
                raise VectorRefused("the store cannot take a vector of this model or width")
            return False
        if not row["content_hash"]:
            # An older version stored the row without its hash.
            await ops.execute("UPDATE memories SET content_hash = ? WHERE id = ?", str(revision), memory_id)
        if not await self.set_memory_embedding_if_revision(  # type: ignore[attr-defined]
            tx, memory_id, list(vector), expected_revision=str(revision)
        ):
            return False
        recorded = await record_vector_model(self, tx, memory_id, embedding, identity, attribution=attribution)
        if not recorded and attribution == ATTRIBUTION_RECORDED:
            # Raised inside the caller's transaction, so the vector is not kept either.
            raise RuntimeError("the model of the vector could not be recorded")
        return True

    # ── search ───────────────────────────────────────────────────────────────

    async def _recorded_space_bounds(self, ops: _Ops) -> tuple[Any, Any]:
        """The first and last recorded space in index order; equal when there is one."""

        # Two statements: each is one index probe, a combined one is a scan on some engines.
        low = await ops.scalar("SELECT MIN(vector_space) AS bound FROM memory_embedding_models")
        high = await ops.scalar("SELECT MAX(vector_space) AS bound FROM memory_embedding_models")
        return low, high

    async def _vector_space_condition(
        self, tx: Transaction, query_vector: Any, *, id_column: str = "m.id"
    ) -> tuple[str, list[Any]]:
        """The WHERE condition that keeps a search inside the query's vector space.

        Returns qmark SQL and its parameters. Rows recorded in another
        space are never compared with the query. Rows with no record follow
        ``MNEMOS_EMBED_UNATTRIBUTED_ROWS``: searched (``include``, the
        default) or left to lexical search (``exclude``). A query that names
        no model cannot be matched with a record: it is searched as before
        under ``include`` (``("", [])``) and finds nothing under ``exclude``,
        so the caller answers from lexical search.

        The condition is part of the search statement itself. Deciding it
        from an earlier statement would let a vector of another model that
        is committed in between into the results.
        """
        identity = vector_identity(query_vector)
        space = vector_space(identity.model, identity.model_version) if identity is not None else None
        exclude = embed_unattributed_rows_env() == "exclude"
        if space is None:
            if not self._reported_unnamed_query:
                self._reported_unnamed_query = True
                logger.warning(
                    "[EMBED] a semantic query vector arrived without the name of its model; %s",
                    "semantic search is skipped because unattributed vectors are excluded"
                    if exclude
                    else "its results are not limited to one vector space",
                )
            return ("1 = 0" if exclude else ""), []
        ops = _ops(tx)
        if ops is None:
            return "", []
        if exclude:
            return (
                "EXISTS (SELECT 1 FROM memory_embedding_models emm "
                f"WHERE emm.memory_id = {id_column} AND emm.vector_space = ?)",
                [space],
            )
        await self._report_mixed_spaces(ops, space)
        return (
            "NOT EXISTS (SELECT 1 FROM memory_embedding_models emm "
            # A record whose space is not filled in yet identifies nothing.
            f"WHERE emm.memory_id = {id_column} AND (emm.vector_space IS NULL OR emm.vector_space <> ?))",
            [space],
        )

    async def _report_mixed_spaces(self, ops: _Ops, space: str) -> None:
        """Say once per query space that the store also holds vectors of other models."""
        if space in self._reported_mixed_spaces:
            return
        low, high = await self._recorded_space_bounds(ops)
        if low is None or (low == space and high == space):
            return
        self._reported_mixed_spaces = self._reported_mixed_spaces | {space}
        logger.warning(
            "[EMBED] the store holds vectors of other models than the query's %s "
            "(for example %s); those rows are left out of semantic search. "
            "See `mnemos db embedding-models`.",
            space,
            low if low != space else high,
        )
