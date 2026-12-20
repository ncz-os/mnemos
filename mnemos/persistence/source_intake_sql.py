"""Neutral repository core of the source-intake persistence contract.

This module is the SQL analogue of
:mod:`mnemos.persistence.intake`: the same semantics, the same typed
errors and the same shared validators from
:mod:`mnemos.persistence.base` — but stored in rows instead of a dict.
It implements :class:`~mnemos.persistence.base.SourceIntakeRepository`
for the engines that ship it, and each engine's facade module
(``sqlite.py``, ``postgres.py``) exposes an instance through its
``source_intake`` property, following the pattern ``pinakes_records``
already uses.

The semantics copied from the in-memory reference are the contract, not
the storage:

* **No clock reads for a stored value.** Every stored instant is a
  caller argument. The ONE exception is the prune sweep's own bound
  check, which reads the repository clock only to refuse a bound ahead
  of the present instant (``prune_in_future``).
* **Database-side fences, never read-then-write.** The first
  registration of a ``source_id`` is the engine's conflict-safe insert
  (``ON CONFLICT DO NOTHING`` with its row count where the engine has
  it, a duplicate-key error where it does not) and the database's own
  key is the decision; the per-store ``max_sources`` ceiling is a count
  taken under the same transaction as that insert; the hash insert is a
  create-or-nothing whose row count (or command
  tag) is the whole ``inserted`` decision — exactly one caller per
  hash reports True — plus a guarded refresh that touches only
  ``last_seen_at`` under a strictly-newer guard); ``record_source_failure``
  increments the stored counter in one ``UPDATE`` (``LEAST(... + 1)``
  for the saturating ceiling) rather than reading it in Python; the
  enabled flip and the state write are fenced ``UPDATE`` statements;
  ``release_hash`` is a guarded ``DELETE`` that reports whether a row
  went away.
* **One canonical instant form.** Every engine stores the canonical
  ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` spelling as TEXT, never a native
  timestamp type: a native type would renormalize the fractional
  precision on the way in and break the comparison the list keyset
  order, the never-backwards ``last_seen_at`` move and the prune sweep
  rely on. The boundary values ``...000000Z`` and ``...999999Z`` are
  the two ends of that guarantee and both round-trip byte-identically.
* **Fresh copies out.** Every read and every write path returns a
  fresh :class:`~mnemos.persistence.base.SourceRecord` or
  :class:`~mnemos.persistence.base.HashHit`, so a handed-out record is
  never a live view of the stored row.

The template is engine-neutral SQL rendered per dialect by the
caller's ``_SourceIntakeOps``: SQLite and PostgreSQL render it here;
MySQL, MariaDB, Oracle and Db2 render it from their own modules in a
follow-up slice. ``config`` travels as canonical JSON text on both
engines here (SQLite ``TEXT``, PostgreSQL ``JSONB`` — asyncpg returns
JSONB as its text form without a registered codec, so the reader
accepts ``str``, ``dict`` and LOB-shaped values the same way). The
page cap is always a bound parameter, never spliced text; an engine
whose row-limit vocabulary differs renders that one clause and never
builds the number into the text.
"""

from __future__ import annotations

import contextlib
import inspect
import json
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    SOURCE_INTAKE_ERROR_CLASS_MAX_BYTES,
    SOURCE_INTAKE_FAILURE_COUNT_MAX,
    SOURCE_INTAKE_LIST_MAX_LIMIT,
    SOURCE_INTAKE_MAX_HASHES,
    SOURCE_INTAKE_MAX_SOURCES,
    SOURCE_INTAKE_MEMORY_ID_MAX_BYTES,
    SOURCE_INTAKE_NAMESPACE_MAX_BYTES,
    SOURCE_INTAKE_PRUNE_MAX_LIMIT,
    SOURCE_INTAKE_SOURCE_ID_MAX_BYTES,
    SOURCE_INTAKE_STATUS_MAX_BYTES,
    HashHit,
    RecordHashResult,
    SourceIntakeDuplicate,
    SourceIntakeError,
    SourceIntakeFull,
    SourceIntakeInvalid,
    SourceIntakeNotFound,
    SourceIntakeRepository,
    SourceRecord,
    Transaction,
    _si_content_hash,
    _si_exact,
    _si_int,
    _si_memory_id,
    _si_text,
    _si_timestamp,
    source_intake_validate_config,
)

#: The tables. One shape per engine, rendered by the engine migration.
SOURCE_TABLE = "intake_sources"
HASH_TABLE = "intake_hashes"

#: The fence keys. These are per-table, not per-store: source
#: registration and hash claiming never share a fence, so a burst of
#: hash sightings cannot stall source onboarding (or the reverse).
#: Engines hash each key into their own lock space (SQLite relies on
#: its write lock; PostgreSQL takes a transaction-scoped advisory
#: lock), and the strings are namespaced so no sibling subsystem's
#: key can collide with them.
SOURCE_INTAKE_FENCE = "source-intake"
SOURCE_INTAKE_HASH_FENCE = "source-intake-hashes"

#: The stored columns of the source table, in the order the row reader
#: expects. ``config`` is canonical JSON text on the wire.
SOURCE_COLUMNS = (
    "source_id",
    "connector",
    "config",
    "namespace",
    "owner_id",
    "created_at",
    "enabled",
    "schedule_minutes",
    "last_pull_at",
    "last_content_hash",
    "last_status",
    "failure_count",
    "last_error",
)

#: The stored columns of the hash table, in the order the row reader
#: expects.
HASH_COLUMNS = (
    "content_hash",
    "memory_id",
    "source_id",
    "recorded_at",
    "last_seen_at",
)

_SELECT_SOURCE_COLUMNS = ", ".join(SOURCE_COLUMNS)
_SELECT_HASH_COLUMNS = ", ".join(HASH_COLUMNS)


def _decode_memory_id(value: Any) -> bytes:
    """Read the stored memory id back as exact ``bytes``.

    SQLite and PostgreSQL return ``bytes`` already. Other drivers hand
    back a buffer view or a ``bytearray``; those are copied to
    ``bytes``. Anything else is a corrupt row and is refused with the
    typed store error instead of reaching the record.
    """
    if isinstance(value, (bytearray, memoryview)):
        value = bytes(value)
    if type(value) is not bytes:
        raise SourceIntakeError("the stored memory_id column is not a byte string (corrupt row)")
    if not value:
        raise SourceIntakeError("the stored memory_id column is empty (corrupt row)")
    if len(value) > SOURCE_INTAKE_MEMORY_ID_MAX_BYTES:
        raise SourceIntakeError("the stored memory_id column exceeds its bound (corrupt row)")
    return value


#: The deepest chain of LOB handles ``_decode_config`` will follow
#: before declaring the stored column unreadable. A LOB handle is
#: expected to resolve to text or a mapping on the first read; a bounded
#: depth keeps a handle that returns itself (or a chain of handles) from
#: recursing without end into a ``RecursionError``.
_DECODE_CONFIG_MAX_HOPS = 4


def _decode_config(value: Any, _hops: int = 0, _seen: set[int] | None = None) -> dict[str, Any]:
    """Read the stored config back as a validated deep copy.

    The writer stores canonical JSON text (SQLite ``TEXT``,
    PostgreSQL ``JSONB`` which asyncpg hands back as its text form
    without a registered codec). A driver may hand the value back
    parsed, as text, or as a LOB handle; the reader accepts text and
    mappings and routes everything else through the validator, which
    refuses a non-``dict`` with the typed error. The returned mapping
    is a deep copy: mutating it changes no stored row.

    A LOB-handle chain is bounded both by a hop limit and by the
    visited ids along this one chain, so a cycle (whether ``A -> A``
    or ``A -> B -> A``) is refused as a corrupt row rather than
    recursing without end. Each handle resolves to a single value, so
    the chain never branches and a revisited id is always a cycle.
    """
    if value is None:
        raise SourceIntakeError("the stored config column is NULL (corrupt row)")
    if isinstance(value, (bytes, bytearray, memoryview)):
        try:
            value = bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            raise SourceIntakeError("the stored config column is not valid JSON (corrupt row)") from None
    if isinstance(value, str):
        try:
            return source_intake_validate_config(json.loads(value))
        except ValueError:
            raise SourceIntakeError("the stored config column is not valid JSON (corrupt row)") from None
    if isinstance(value, dict):
        return source_intake_validate_config(value)
    read = getattr(value, "read", None)
    if callable(read):  # pragma: no cover - LOB handles are engine-specific
        if _hops >= _DECODE_CONFIG_MAX_HOPS:
            raise SourceIntakeError("the stored config column is an unreadable LOB handle (corrupt row)")
        if _seen is None:
            _seen = set()
        handle_id = id(value)
        if handle_id in _seen:
            raise SourceIntakeError("the stored config column is a cyclic LOB handle (corrupt row)")
        _seen.add(handle_id)
        result = read()
        if inspect.isawaitable(result):  # pragma: no cover - async LOB handles
            raise SourceIntakeError("the stored config column is unreadable here (corrupt row)")
        return _decode_config(result, _hops + 1, _seen)
    raise SourceIntakeError("the stored config column is not JSON text (corrupt row)")


def _decode_enabled(value: Any) -> bool:
    """Read the stored enabled flag back as an exact ``bool``.

    SQLite stores ``0``/``1`` integers, PostgreSQL a native boolean.
    Any other spelling is a corrupt row.
    """
    if type(value) is bool:
        return value
    if type(value) is int and value == 1:
        return True
    if type(value) is int and value == 0:
        return False
    raise SourceIntakeError("the stored enabled column is not a boolean (corrupt row)")


async def _close_cursor(cursor: Any) -> None:
    """Close a statement cursor without ever masking the operation's error."""
    close = getattr(cursor, "close", None)
    if close is None:
        return
    try:
        result = close()
        if inspect.isawaitable(result):
            await result
    except Exception:  # noqa: BLE001 - hygiene only; never mask the real error
        pass


def _first_column_value(row: Any) -> Any:
    """The single value of a one-column row, or ``None`` for no row.

    The ops seam returns rows as mappings (the backend's dict factory)
    and a ``scalar`` query selects exactly one column from at most one
    row. A missing row, an empty mapping, or a mapping with no value is
    ``None`` rather than ``StopIteration`` — a scalar read of an absent
    row is a null result, not a crash.
    """
    if not row:
        return None
    values = getattr(row, "values", None)
    if callable(values):
        iterator = iter(values())
        return next(iterator, None)
    try:
        return row[0]
    except (KeyError, IndexError, TypeError):
        return next(iter(row), None)


class SqliteSourceIntakeOps:
    """The SQLite rendering of the ops seam.

    The backend's connection speaks DB-API: ``?`` markers, a rowcount
    after an execute, and rows through the backend's dict factory.
    Every statement runs on the caller's connection, so the whole
    operation is inside the transaction the caller opened.
    """

    dialect = "sqlite"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    async def execute(self, sql: str, *params: Any) -> int:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            await _close_cursor(cursor)

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return await cursor.fetchone()
        finally:
            await _close_cursor(cursor)

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return list(await cursor.fetchall())
        finally:
            await _close_cursor(cursor)

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return _first_column_value(row)


#: Command-tag verbs whose trailing token is the affected-row count.
_ROW_COUNT_COMMANDS = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE"})


def _command_tag_row_count(status: Any) -> int:
    """The affected-row count carried by an asyncpg command tag.

    ``asyncpg.Connection.execute`` returns the server's command tag as a
    string (``INSERT 0 1``, ``UPDATE 2``, ``DELETE 0``): for a write the
    final whitespace-separated token is the affected-row count. Only a
    tag whose leading verb is one of the row-count-bearing writes is
    parsed — a tag with no row count (``SELECT 1``, ``BEGIN``, anything
    unrecognised) reads as zero rather than reporting a spurious one,
    and a negative or non-integer trailing token is clamped/ignored.
    The same rule the agent-identity ops seam
    (``mnemos.persistence.agent_identity_sql``) and the postgres
    backend's ``_pg_result_count`` apply.
    """
    if status is None:
        return 0
    try:
        text = status if isinstance(status, str) else str(status)
    except Exception:  # noqa: BLE001 - a status with no string form is unreadable
        return 0
    parts = text.split()
    if len(parts) < 2 or parts[0] not in _ROW_COUNT_COMMANDS:
        return 0
    try:
        return max(0, int(parts[-1]))
    except ValueError:
        return 0


class PostgresSourceIntakeOps:
    """The PostgreSQL rendering of the ops seam.

    asyncpg binds ``$n`` markers positionally, so the neutral ``?``
    template is rendered here. Memory ids travel as ``bytes`` (the
    column is ``BYTEA``) and ``enabled`` travels as a native boolean.
    """

    dialect = "postgres"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    @staticmethod
    def render(sql: str) -> str:
        """Render the neutral ``?`` template as asyncpg's ``$n`` markers.

        A bare ``?`` is a bind marker; a ``?`` inside a single-quoted
        string literal (``''`` escaping the quote) is data and is left
        alone, as are the JSONB operators ``?|``, ``?&`` and ``??``
        (a ``?`` immediately followed by ``|``, ``&`` or ``?``). Only
        the bind-marker question marks are numbered, in order, so a
        literal or operator in the SQL text can never shift the $n
        indices the parameters bind to.
        """
        out: list[str] = []
        index = 0
        in_string = False
        i = 0
        n = len(sql)
        while i < n:
            ch = sql[i]
            if in_string:
                out.append(ch)
                if ch == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        out.append("'")
                        i += 1
                    else:
                        in_string = False
                i += 1
                continue
            if ch == "'":
                in_string = True
                out.append(ch)
                i += 1
                continue
            if ch == "?" and i + 1 < n and sql[i + 1] in "|&?":
                # JSONB operators ?| ?& ?? are not bind markers.
                out.append(sql[i : i + 2])
                i += 2
                continue
            if ch == "?":
                index += 1
                out.append(f"${index}")
                i += 1
                continue
            out.append(ch)
            i += 1
        return "".join(out)

    async def execute(self, sql: str, *params: Any) -> int:
        # asyncpg reports the affected rows in the command tag's trailing
        # word (``INSERT 0 1`` for a fresh insert, ``INSERT 0 0`` for a
        # ``DO NOTHING`` conflict hit) — the project's existing conflict
        # classification on every server version. Anything unparseable
        # reads as zero rows rather than raising out of a write.
        status = await self.conn.execute(self.render(sql), *params)
        return _command_tag_row_count(status)

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        row = await self.conn.fetchrow(self.render(sql), *params)
        return dict(row) if row is not None else None

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        rows = await self.conn.fetch(self.render(sql), *params)
        return [dict(row) for row in rows]

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return _first_column_value(row)


def _now_canonical() -> str:
    """The repository clock reading in the ONE canonical timestamp form."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class SourceIntakeSqlRepository(SourceIntakeRepository):
    """Engine-neutral source-intake repository over a dialect-aware ops seam.

    Subclasses supply :meth:`_ops` (the transaction plus the dialect it
    speaks), :meth:`_insert_first` (the engine's conflict-safe first
    registration) and :meth:`_claim_hash` (the engine's conflict-safe
    first-seen claim). Everything else — validation, the ceilings, the
    copies, the typed errors — is shared, so an engine joining the
    suite cannot drift from the reference semantics.

    The bounds are constructor arguments validated the same way the
    in-memory reference validates them: a non-positive or absurd bound
    is a typed :class:`~mnemos.persistence.base.SourceIntakeInvalid`,
    never a store that cannot hold anything.
    """

    def __init__(
        self,
        *,
        max_sources: int = SOURCE_INTAKE_MAX_SOURCES,
        max_hashes: int = SOURCE_INTAKE_MAX_HASHES,
    ) -> None:
        self._max_sources = _si_int(max_sources, "max_sources", minimum=1, maximum=SOURCE_INTAKE_MAX_SOURCES)
        self._max_hashes = _si_int(max_hashes, "max_hashes", minimum=1, maximum=SOURCE_INTAKE_MAX_HASHES)

    # -- the seam subclasses supply -------------------------------------------

    def _ops(self, tx: Transaction) -> Any:  # pragma: no cover - abstract seam
        raise NotImplementedError

    def _tx(self, tx: Transaction | None) -> Transaction | None:
        """Return the handle every statement of this call runs on."""
        return tx

    @contextlib.asynccontextmanager
    async def _call(self, tx: Transaction | None) -> Any:
        """The scope one call runs in.

        A caller's handle is its own scope and is left untouched. A
        handle-less call gets one from the engine, which opens a
        transaction, yields the handle, and commits it when the call
        returns — so the whole call is one atomic unit and no later
        caller inherits a half-written state.
        """
        if tx is not None:
            yield self._ops(tx)
            return
        async with self._call_scope() as ops:
            yield ops

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open the scope a handle-less call runs in and yield its ops."""
        raise NotImplementedError

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:  # pragma: no cover - abstract seam
        """Store the first registration; return False when the id exists."""
        raise NotImplementedError

    async def _claim_hash(self, ops: Any, params: dict[str, Any]) -> bool:  # pragma: no cover - abstract seam
        """Store the first sighting of a hash, moving ``last_seen_at`` forward.

        Returns True exactly when this call created the row, False when
        the hash was already indexed. A repeat refreshes only
        ``last_seen_at``, and only when the new sighting is strictly
        newer than the stored one, so a stale repeat changes nothing.
        The caller reads the winning row back to report the outcome;
        the boolean is the whole ``inserted`` decision.
        """
        raise NotImplementedError

    async def _write_fence(self, ops: Any, key: str) -> None:
        """The engine's fence for a ceiling-checked critical section.

        The default is a no-op: SQLite serializes every writer for the
        whole transaction with its own write lock (``BEGIN IMMEDIATE``),
        so the ceiling count and the insert it guards are already one
        atomic unit there. An engine whose transaction isolation does
        NOT serialize writers overrides this and takes the engine's own
        transaction-scoped lock primitive keyed by ``key`` (PostgreSQL
        takes a ``pg_advisory_xact_lock``), so the count and the write
        it guards can never interleave with another writer's.
        """
        return None

    # -- plumbing --------------------------------------------------------------

    @staticmethod
    def _source_from_row(row: dict[str, Any]) -> SourceRecord:
        """Build a fresh record from a stored row.

        Every field goes back through the dataclass constructor, so a
        row read from the database is validated exactly like an
        argument and the handed-out record is never the stored row.
        """
        return SourceRecord(
            source_id=row["source_id"],
            connector=row["connector"],
            config=_decode_config(row["config"]),
            namespace=row["namespace"],
            owner_id=row["owner_id"],
            created_at=row["created_at"],
            enabled=_decode_enabled(row["enabled"]),
            schedule_minutes=row["schedule_minutes"],
            last_pull_at=row["last_pull_at"],
            last_content_hash=row["last_content_hash"],
            last_status=row["last_status"],
            failure_count=row["failure_count"],
            last_error=row["last_error"],
        )

    @staticmethod
    def _source_params(record: SourceRecord) -> dict[str, Any]:
        """The bind-parameter mapping for one source's stored columns."""
        return {
            "source_id": record.source_id,
            "connector": record.connector,
            "config": json.dumps(record.config, allow_nan=False, sort_keys=True, separators=(",", ":")),
            "namespace": record.namespace,
            "owner_id": record.owner_id,
            "created_at": record.created_at,
            "enabled": record.enabled,
            "schedule_minutes": record.schedule_minutes,
            "last_pull_at": record.last_pull_at,
            "last_content_hash": record.last_content_hash,
            "last_status": record.last_status,
            "failure_count": record.failure_count,
            "last_error": record.last_error,
        }

    @staticmethod
    def _hash_from_row(row: dict[str, Any]) -> HashHit:
        """Build a fresh hash hit from a stored row."""
        return HashHit(
            content_hash=row["content_hash"],
            memory_id=_decode_memory_id(row["memory_id"]),
            source_id=row["source_id"],
            recorded_at=row["recorded_at"],
            last_seen_at=row["last_seen_at"],
        )

    @staticmethod
    def _validate_cursor(after: Any) -> tuple[str, str] | None:
        """Validate the keyset cursor and return it as a pair."""
        if after is None:
            return None
        _si_exact(after, tuple, "after")
        if len(after) != 2:
            raise SourceIntakeInvalid("after must be a (created_at, source_id) pair")
        return (
            _si_timestamp(after[0], "after created_at"),
            _si_text(after[1], "after source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES),
        )

    # -- reads -----------------------------------------------------------------

    async def get_source(self, tx: Transaction, source_id: str) -> SourceRecord | None:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE} WHERE source_id = ?", source_id
            )
            return self._source_from_row(row) if row is not None else None

    async def list_sources(
        self,
        tx: Transaction,
        *,
        namespace: str | None = None,
        after: tuple[str, str] | None = None,
        limit: int = 100,
        enabled: bool | None = None,
    ) -> list[SourceRecord]:
        if namespace is not None:
            namespace = _si_text(namespace, "namespace", SOURCE_INTAKE_NAMESPACE_MAX_BYTES)
        limit = _si_int(limit, "limit", minimum=1, maximum=SOURCE_INTAKE_LIST_MAX_LIMIT)
        if enabled is not None:
            _si_exact(enabled, bool, "enabled")
        cursor = self._validate_cursor(after)
        async with self._call(tx) as ops:
            # Deterministic total order: created_at ascending, ties by
            # source_id ascending. On the canonical timestamp form the
            # text comparison IS the instant comparison.
            sql = f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE}"
            clauses: list[str] = []
            params: list[Any] = []
            if namespace is not None:
                clauses.append("namespace = ?")
                params.append(namespace)
            if enabled is not None:
                clauses.append("enabled = ?")
                params.append(enabled)
            if cursor is not None:
                # Keyset paging: strictly after the cursor in the total
                # order, so a page never shifts under a concurrent insert
                # the way an offset page would.
                clauses.append("(created_at > ? OR (created_at = ? AND source_id > ?))")
                params.extend([cursor[0], cursor[0], cursor[1]])
            if clauses:
                sql += " WHERE " + " AND ".join(clauses)
            sql += " ORDER BY created_at ASC, source_id ASC LIMIT ?"
            # The page size is a BOUND parameter, never spliced into the
            # statement text.
            params.append(limit)
            rows = await ops.fetchall(sql, *params)
            return [self._source_from_row(row) for row in rows]

    # -- writes ----------------------------------------------------------------

    async def register_source(
        self,
        tx: Transaction,
        *,
        source_id: str,
        connector: str,
        config: dict[str, Any],
        namespace: str,
        owner_id: str,
        created_at: str,
        enabled: bool,
        schedule_minutes: int | None,
    ) -> SourceRecord:
        # Construction validates every field and deep-copies the config.
        record = SourceRecord(
            source_id=source_id,
            connector=connector,
            config=config,
            namespace=namespace,
            owner_id=owner_id,
            created_at=created_at,
            enabled=enabled,
            schedule_minutes=schedule_minutes,
            last_pull_at=None,
            last_content_hash=None,
            last_status="registered",
            failure_count=0,
            last_error=None,
        )
        async with self._call(tx) as ops:
            await self._write_fence(ops, SOURCE_INTAKE_FENCE)
            stored_count = int(await ops.scalar(f"SELECT COUNT(*) FROM {SOURCE_TABLE}") or 0)
            if stored_count >= self._max_sources:
                raise SourceIntakeFull("the source store is full")
            inserted = await self._insert_first(ops, self._source_params(record))
            if not inserted:
                # The conflict was decided by the database's own unique
                # index, so two racers on the same id cannot both report
                # the registration.
                raise SourceIntakeDuplicate("source_id is already registered")
            # Hand back a fresh copy of the STORED row, read back through
            # the same reader every read path uses: what the caller
            # receives is the database's own state, never a locally
            # constructed record that could diverge from it.
            row = await ops.fetchone(
                f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE} WHERE source_id = ?",
                record.source_id,
            )
            if row is None:  # pragma: no cover - the conflict-free insert implies the row
                raise SourceIntakeError("the registered row vanished between the insert and the read-back")
            return self._source_from_row(row)

    async def set_source_enabled(self, tx: Transaction, *, source_id: str, enabled: bool) -> SourceRecord:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        _si_exact(enabled, bool, "enabled")
        async with self._call(tx) as ops:
            updated = await ops.execute(
                f"UPDATE {SOURCE_TABLE} SET enabled = ? WHERE source_id = ?",
                enabled,
                source_id,
            )
            if not updated:
                raise SourceIntakeNotFound("no such source")
            row = await ops.fetchone(
                f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE} WHERE source_id = ?",
                source_id,
            )
            if row is None:  # pragma: no cover - the matched update implies the row
                raise SourceIntakeNotFound("no such source")
            return self._source_from_row(row)

    async def delete_source(self, tx: Transaction, source_id: str) -> bool:
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        async with self._call(tx) as ops:
            return bool(await ops.execute(f"DELETE FROM {SOURCE_TABLE} WHERE source_id = ?", source_id))

    async def update_source_state(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_content_hash: str | None,
        last_status: str,
        failure_count: int,
        last_error: str | None,
    ) -> SourceRecord:
        last_pull_at = _si_timestamp(last_pull_at, "last_pull_at")
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        probe = SourceRecord(
            source_id="probe",
            connector="probe",
            config={},
            namespace="probe",
            owner_id="probe",
            created_at=last_pull_at,
            enabled=True,
            schedule_minutes=None,
            last_pull_at=last_pull_at,
            last_content_hash=last_content_hash,
            last_status=last_status,
            failure_count=failure_count,
            last_error=last_error,
        )
        async with self._call(tx) as ops:
            updated = await ops.execute(
                f"UPDATE {SOURCE_TABLE} SET last_pull_at = ?, last_content_hash = ?,"
                " last_status = ?, failure_count = ?, last_error = ?"
                " WHERE source_id = ?",
                probe.last_pull_at,
                probe.last_content_hash,
                probe.last_status,
                probe.failure_count,
                probe.last_error,
                source_id,
            )
            if not updated:
                raise SourceIntakeNotFound("no such source")
            row = await ops.fetchone(
                f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE} WHERE source_id = ?",
                source_id,
            )
            if row is None:  # pragma: no cover - the matched update implies the row
                raise SourceIntakeNotFound("no such source")
            return self._source_from_row(row)

    async def record_source_failure(
        self,
        tx: Transaction,
        *,
        source_id: str,
        last_pull_at: str,
        last_status: str,
        last_error: str | None,
    ) -> SourceRecord:
        last_pull_at = _si_timestamp(last_pull_at, "last_pull_at")
        source_id = _si_text(source_id, "source_id", SOURCE_INTAKE_SOURCE_ID_MAX_BYTES)
        _si_text(last_status, "last_status", SOURCE_INTAKE_STATUS_MAX_BYTES)
        if last_error is not None:
            _si_text(last_error, "last_error", SOURCE_INTAKE_ERROR_CLASS_MAX_BYTES)
        async with self._call(tx) as ops:
            # The counter moves in one UPDATE off the stored value
            # (saturating at the ceiling), so two concurrent failures
            # cannot both read the same count and lose an increment.
            updated = await ops.execute(
                f"UPDATE {SOURCE_TABLE} SET last_pull_at = ?, last_status = ?, last_error = ?,"
                f" failure_count = CASE WHEN failure_count >= {SOURCE_INTAKE_FAILURE_COUNT_MAX}"
                " THEN failure_count ELSE failure_count + 1 END"
                " WHERE source_id = ?",
                last_pull_at,
                last_status,
                last_error,
                source_id,
            )
            if not updated:
                raise SourceIntakeNotFound("no such source")
            row = await ops.fetchone(
                f"SELECT {_SELECT_SOURCE_COLUMNS} FROM {SOURCE_TABLE} WHERE source_id = ?",
                source_id,
            )
            if row is None:  # pragma: no cover - the matched update implies the row
                raise SourceIntakeNotFound("no such source")
            return self._source_from_row(row)

    # -- hash index ------------------------------------------------------------

    async def hash_seen(self, tx: Transaction, *, content_hash: str) -> HashHit | None:
        content_hash = _si_content_hash(content_hash)
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT {_SELECT_HASH_COLUMNS} FROM {HASH_TABLE} WHERE content_hash = ?", content_hash
            )
            return self._hash_from_row(row) if row is not None else None

    async def record_hash(
        self,
        tx: Transaction,
        *,
        content_hash: str,
        memory_id: bytes,
        source_id: str,
        seen_at: str,
    ) -> RecordHashResult:
        # Construction validates every field up front.
        candidate = HashHit(
            content_hash=content_hash,
            memory_id=memory_id,
            source_id=source_id,
            recorded_at=seen_at,
            last_seen_at=seen_at,
        )
        async with self._call(tx) as ops:
            await self._write_fence(ops, SOURCE_INTAKE_HASH_FENCE)
            # The existence probe is only a hint for the ceiling: a
            # repeat must never raise for a full store, so the
            # re-sighting of an indexed hash skips the ceiling instead
            # of counting toward it. The ``inserted`` decision comes
            # from the claim write itself, never from this probe.
            pre_existing = await ops.fetchone(
                f"SELECT {_SELECT_HASH_COLUMNS} FROM {HASH_TABLE} WHERE content_hash = ?",
                candidate.content_hash,
            )
            if pre_existing is None:
                stored_count = int(await ops.scalar(f"SELECT COUNT(*) FROM {HASH_TABLE}") or 0)
                if stored_count >= self._max_hashes:
                    raise SourceIntakeFull("the hash index is full")
            inserted = await self._claim_hash(
                ops,
                {
                    "content_hash": candidate.content_hash,
                    "memory_id": candidate.memory_id,
                    "source_id": candidate.source_id,
                    "recorded_at": candidate.recorded_at,
                    "last_seen_at": candidate.last_seen_at,
                },
            )
            row = await ops.fetchone(
                f"SELECT {_SELECT_HASH_COLUMNS} FROM {HASH_TABLE} WHERE content_hash = ?",
                candidate.content_hash,
            )
            if row is None:  # pragma: no cover - the claim implies the row
                raise SourceIntakeError("the hash row vanished between the claim and the read-back")
            winner = self._hash_from_row(row)
            return RecordHashResult(hit=winner, inserted=inserted)

    async def release_hash(self, tx: Transaction, *, content_hash: str, memory_id: bytes | None = None) -> bool:
        content_hash = _si_content_hash(content_hash)
        if memory_id is not None:
            memory_id = _si_memory_id(memory_id)
        async with self._call(tx) as ops:
            if memory_id is None:
                return bool(
                    await ops.execute(f"DELETE FROM {HASH_TABLE} WHERE content_hash = ?", content_hash),
                )
            # Compare-and-delete: the row goes away only while it still
            # names the memory the caller holds.
            return bool(
                await ops.execute(
                    f"DELETE FROM {HASH_TABLE} WHERE content_hash = ? AND memory_id = ?",
                    content_hash,
                    memory_id,
                ),
            )

    async def prune_intake_history(self, tx: Transaction, *, older_than: str, limit: int) -> int:
        older_than = _si_timestamp(older_than, "older_than")
        limit = _si_int(limit, "limit", minimum=1, maximum=SOURCE_INTAKE_PRUNE_MAX_LIMIT)
        now = _now_canonical()
        if older_than > now:
            raise SourceIntakeInvalid("older_than must not be in the future (prune_in_future)")
        async with self._call(tx) as ops:
            # The bound is ``last_seen_at`` and never ``recorded_at``, and
            # it is STRICT: a row sighted exactly at the bound is kept. A
            # row still being re-seen is not pruned however old its first
            # sighting is. The page size is a BOUND parameter, never
            # spliced text.
            doomed = await ops.fetchall(
                f"SELECT content_hash FROM {HASH_TABLE} WHERE last_seen_at < ?"
                " ORDER BY last_seen_at ASC, content_hash ASC LIMIT ?",
                older_than,
                limit,
            )
            removed = 0
            for row in doomed:
                # The delete re-states the bound: a row re-seen after the
                # page was selected no longer satisfies it and is kept.
                removed += await ops.execute(
                    f"DELETE FROM {HASH_TABLE} WHERE content_hash = ? AND last_seen_at < ?",
                    row["content_hash"],
                    older_than,
                )
            return removed
