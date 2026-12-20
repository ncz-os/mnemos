"""Neutral repository core of the signed-agent-identity persistence contract.

This module is the SQL analogue of
:mod:`mnemos.persistence.agent_identity_memory`: the same semantics, the same
typed errors and the same shared validators from :mod:`mnemos.persistence.base`
— but stored in rows instead of a dict. It implements
:class:`~mnemos.persistence.base.AgentIdentityRepository` for the engines that
ship it, and each engine's facade module (``sqlite.py``, ``postgres.py``)
exposes an instance through its ``agent_identities`` property, following the
pattern ``pinakes_records`` already uses.

The semantics copied from the in-memory reference are the contract, not the
storage:

* **No clock reads for a stored value.** Every stored instant is a caller
  argument. The ONE exception is the prune sweep's own bound check, which reads
  the repository clock only to refuse a bound ahead of the present instant
  (``prune_in_future``).
* **Database-side fences, never read-then-write.** The first enrollment of an
  ``agent_id`` is the engine's conflict-safe insert (``ON CONFLICT DO NOTHING``
  with its row count where the engine has it, a duplicate-key error where it
  does not) and the database's own key is the decision; the per-principal cap
  is a count taken under the same transaction as that insert; rotation is a fenced ``UPDATE`` whose
  ``WHERE`` names the expected ``key_version``; revocation is a fenced
  ``UPDATE`` guarded on ``revoked_at IS NULL OR revoked_at > :stamp`` with the
  earlier-stamp move additionally guarded on the chain's latest rotation
  instant. The result of ``revoke`` is read back from the stored state, never
  taken from a rows-changed count.
* **One definition of "active" and "revoked".** A revocation counts only once
  its instant is not later than the instant the gate compares against, and an
  expiry counts only once it is not earlier than that instant. Text comparison
  on the canonical timestamp form is instant comparison, which is why every
  engine stores the canonical ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` spelling as
  TEXT and never a native timestamp type: a native type would renormalize the
  fractional precision on the way in and break the comparison the gates rely
  on. The boundary values ``...000000Z`` and ``...999999Z`` are the two ends
  of that guarantee and both round-trip byte-identically.
* **Bounded key history.** Rotation replaces the current row and retains at
  most ``max_key_history`` superseded generations per agent; a rotation past
  the bound raises the typed cap error rather than dropping the head of the
  chain.
* **Fresh copies out.** Every read and every write path returns a fresh
  :class:`~mnemos.persistence.base.AgentIdentityRecord`, so a handed-out
  record is never a live view of the stored row.

The template is engine-neutral SQL rendered per dialect by the caller's
``_AgentIdentityOps``: SQLite and PostgreSQL render it here, Oracle and Db2 from
their own modules (``oracle_agent_identity``, ``db2_agent_identity``). The
page cap is always the final ``LIMIT ?`` clause of a statement, with the bound
value as the last parameter; an engine whose row-limit vocabulary differs
renders that one clause (:func:`rewrite_trailing_limit`) and never builds the
number into the text.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import re
import zlib
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from mnemos.persistence.base import (
    AGENT_IDENTITY_KEY_VERSION_MAX,
    AGENT_IDENTITY_LIST_MAX_LIMIT,
    AGENT_IDENTITY_MAX_KEY_HISTORY,
    AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING,
    AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING,
    AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT,
    AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES,
    AgentIdentityCapExceeded,
    AgentIdentityConflict,
    AgentIdentityDuplicate,
    AgentIdentityError,
    AgentIdentityExpired,
    AgentIdentityInvalid,
    AgentIdentityNotFound,
    AgentIdentityRecord,
    AgentIdentityRepository,
    AgentIdentityRevoked,
    AgentNonceRecord,
    AgentNonceRecordResult,
    Transaction,
    _agent_identity_agent_id,
    _agent_identity_bounded_int,
    _agent_identity_key_id,
    _agent_identity_label,
    _agent_identity_nonce,
    _agent_identity_positive_int,
    _agent_identity_principal,
    _agent_identity_public_key,
    _agent_identity_scopes,
    _agent_identity_timestamp,
    _require_exact_type,
)

#: The default per-principal active-identity cap an ``enroll`` call is given
#: when the caller does not pass one. The enrollment route passes the real
#: cap; this is the repository's own floor.
AGENT_IDENTITY_SQL_DEFAULT_MAX_ACTIVE = 8

#: Default ceiling on the identities the store holds.
AGENT_IDENTITY_SQL_MAX_IDENTITIES = AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING

#: Default ceiling on the nonce rows the store holds.
AGENT_IDENTITY_SQL_MAX_NONCES = AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING

#: Default per-agent nonce budget.
AGENT_IDENTITY_SQL_MAX_NONCES_PER_AGENT = 10_000

#: The table names. One shape per engine, rendered by the engine migration.
IDENTITY_TABLE = "agent_identities"
HISTORY_TABLE = "agent_identity_key_history"
NONCE_TABLE = "agent_identity_nonces"

#: The stored columns of the current-generation and history tables, in the
#: order the row reader expects. ``scopes`` is stored as canonical JSON text
#: so ``NULL`` (unset — default rights) and ``'[]'`` (explicitly no rights)
#: stay distinct through the round trip.
IDENTITY_COLUMNS = (
    "agent_id",
    "user_id",
    "public_key",
    "label",
    "scopes",
    "key_version",
    "created_at",
    "expires_at",
    "revoked_at",
    "rotated_from",
    "owner_id",
    "enrolled_by",
    "proof_recorded",
    "rotated_by",
    "superseded_at",
)

_SELECT_IDENTITY_COLUMNS = ", ".join(IDENTITY_COLUMNS)

#: The stored columns, in the order an INSERT binds them.
INSERT_COLUMNS = IDENTITY_COLUMNS

#: The superseded-generation table carries the SAME fifteen columns as the
#: current-generation table in the SAME order (the migration gives both tables
#: one shape). This constant is the single source for the history INSERT's
#: column list AND for ``_history_param_order``'s bind order, so the statement
#: text and the parameter mapping are derived from one definition and can
#: never drift apart.
HISTORY_INSERT_COLUMNS = IDENTITY_COLUMNS

_HISTORY_INSERT_PLACEHOLDERS = ", ".join("?" for _ in HISTORY_INSERT_COLUMNS)

#: The history INSERT in the neutral ``?`` template each engine renders.
HISTORY_INSERT_SQL = (
    f"INSERT INTO {HISTORY_TABLE} ({', '.join(HISTORY_INSERT_COLUMNS)}) VALUES ({_HISTORY_INSERT_PLACEHOLDERS})"
)

#: The fence key for the nonce critical section. The global nonce ceiling is a
#: store-wide invariant, so the engine's write fence for ``record_nonce`` is
#: keyed by this one constant: every nonce write is serialized by the engine's
#: own lock primitive (PostgreSQL's transaction-scoped advisory lock; SQLite's
#: transaction write lock already does this), exactly like the reference's
#: single critical section covering both the per-agent budget and the global
#: ceiling.
NONCE_FENCE_KEY = "mnemos:agent-identity-nonces"

#: The fence key for the per-identity revocation critical section. A revoke is
#: a read-then-fenced-update over the identity row and its retained history, so
#: on an engine whose transaction isolation does not serialize writers the
#: critical section takes the engine's own lock primitive keyed by the agent
#: id: SQLite's transaction write lock already serializes, PostgreSQL takes a
#: transaction-scoped advisory lock on the agent id.
IDENTITY_FENCE_PREFIX = "mnemos:agent-identity:"

#: The fence key for the store-wide identity ceiling. The per-principal fence
#: serializes one principal's enrollments only, so two principals could each
#: pass the ``max_identities`` count the other's insert should have failed.
#: ``enroll`` therefore takes this second fence AFTER the principal fence (the
#: fixed order is principal, then store; no other path takes both), and the
#: store-wide count and the insert run inside it.
STORE_FENCE_KEY = "mnemos:agent-identity-store"

#: Namespace of the per-principal fence key, so no principal id can alias a
#: reserved key such as :data:`STORE_FENCE_KEY`.
PRINCIPAL_FENCE_PREFIX = "mnemos:agent-identity-principal:"

#: The fence table of the engines that fence through rows (Oracle, Db2): a
#: fixed set of pre-seeded rows, each locked with ``SELECT ... FOR UPDATE``
#: for the rest of the transaction. Fence keys map onto the rows with
#: :func:`fence_slot`; two keys that share a row are merely serialized more
#: than necessary, never unfenced.
FENCE_TABLE = "agent_identity_fences"

#: How many fence rows the migration seeds. Slot 0 fences the nonce critical
#: section, slot 1 the store-wide identity ceiling, slots 2..N-1 hold the
#: per-principal and per-agent fences by key hash.
FENCE_SLOT_COUNT = 64
_FENCE_NONCE_SLOT = 0
_FENCE_STORE_SLOT = 1


def fence_slot(key: str) -> int:
    """The fence row a fence key locks.

    The two store-wide keys own their own slots; every other key (a principal,
    or ``IDENTITY_FENCE_PREFIX`` plus an agent id) hashes with CRC-32 — stable
    across processes, unlike ``hash()`` — onto the remaining slots. The result
    is always inside ``0 .. FENCE_SLOT_COUNT - 1``, so it always names a row
    the migration seeded.
    """
    if key == NONCE_FENCE_KEY:
        return _FENCE_NONCE_SLOT
    if key == STORE_FENCE_KEY:
        return _FENCE_STORE_SLOT
    return 2 + zlib.crc32(key.encode("utf-8")) % (FENCE_SLOT_COUNT - 2)


_DB2_LOCK_FAILURE_MARKERS = ("SQL0911N", "SQL0913N", "SQLCODE=-911", "SQLCODE=-913")
_DB2_REASON_CODE = re.compile(r"reason\s+code\s*[:=]?\s*[\"']?(\w+)", re.IGNORECASE)
_DB2_LOCK_TIMEOUT_REASON = "68"


def _is_lock_failure_classification(message: str) -> bool | None:
    """True/False for a definitive lock outcome; None when this message is inconclusive."""
    if "ORA-00060" in message:
        return False
    if "ORA-30006" in message or "ORA-00054" in message:
        return True
    if any(marker in message for marker in _DB2_LOCK_FAILURE_MARKERS):
        reason = _DB2_REASON_CODE.search(message)
        if reason is None:
            return None
        return reason.group(1) == _DB2_LOCK_TIMEOUT_REASON
    return None


def is_fence_lock_wait_failure(exc: BaseException) -> bool:
    """True when a fence row lock failed because the WAIT ran out (a timeout).

    Only a genuine timeout matches: Oracle ORA-30006 (the ``WAIT n`` expired)
    and ORA-00054 (a NOWAIT refusal), and Db2 SQL0911N / SQL0913N with reason
    code 68. A deadlock victim (ORA-00060; Db2 reason code 2) and every other
    driver error are NOT timeouts: they surface as themselves, unchanged,
    because a deadlock means this session's work was rolled back (Db2 rolls the
    whole transaction back on SQL0911N), so presenting it as a retryable lock
    wait would hide a dead transaction. Follow each exception's explicit
    ``__cause__`` first; otherwise follow ``__context__`` unless Python is
    suppressing it. The retry decision belongs to the caller, who owns the
    transaction handle.
    """
    current: BaseException | None = exc
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        classification = _is_lock_failure_classification(str(current))
        if classification is not None:
            return classification
        if current.__cause__ is not None:
            current = current.__cause__
        elif current.__context__ is not None and not current.__suppress_context__:
            current = current.__context__
        else:
            break
    return False


_TRAILING_LIMIT = re.compile(r" LIMIT \?$")
_ANY_LIMIT = re.compile(r"\bLIMIT\b", re.IGNORECASE)


def rewrite_trailing_limit(sql: str) -> str:
    """Render the neutral trailing ``LIMIT ?`` as ``FETCH FIRST ? ROWS ONLY``.

    The page cap stays a bound parameter in every dialect: only the clause
    spelling changes, never the value. Oracle (12c and later) and Db2 both
    accept ``FETCH FIRST ? ROWS ONLY`` with a parameter marker after an
    ``ORDER BY``. The neutral clause must be the LAST thing in the statement; a
    ``LIMIT`` anywhere else is refused rather than rendered as invalid SQL.
    """
    if _TRAILING_LIMIT.search(sql):
        return _TRAILING_LIMIT.sub(" FETCH FIRST ? ROWS ONLY", sql)
    if _ANY_LIMIT.search(sql):
        raise ValueError("a LIMIT clause must be the final clause of the statement")
    return sql


def _decode_public_key(value: Any) -> bytes:
    """Read the stored public key back as exact ``bytes``.

    SQLite and PostgreSQL return ``bytes`` already. Other drivers hand back a
    buffer view (Db2's ``ibm_db_dbi`` returns a ``memoryview`` for a BLOB) or a
    ``bytearray``; those are copied to ``bytes``. The column is a fixed
    32-byte value, so any other length — or any other type — is a corrupt row
    and is refused with the typed store error instead of reaching the record.
    """
    if isinstance(value, (bytearray, memoryview)):
        value = bytes(value)
    if type(value) is not bytes:
        raise AgentIdentityError("the stored public_key column is not a byte string (corrupt row)")
    if len(value) != 32:
        raise AgentIdentityError("the stored public_key column is not exactly 32 bytes (corrupt row)")
    return value


def _canonical_scopes_text(scopes: tuple[str, ...] | None) -> str | None:
    """Serialize a validated scope tuple to the stored JSON text.

    The form is canonical (compact separators, no whitespace) so two writes of
    the same scopes produce byte-identical text, and ``None`` stays ``None``:
    unset and empty are distinct all the way into storage.
    """
    if scopes is None:
        return None
    return json.dumps(list(scopes), separators=(",", ":"), ensure_ascii=False)


def _decode_scopes(value: Any) -> tuple[str, ...] | None:
    """Read the stored scope text back as a tuple, or ``None`` when unset.

    The writer (:func:`_canonical_scopes_text`) only ever stores a JSON array
    or ``NULL``, so anything else in the column is a corrupt row: the decode
    refuses it with the typed store error rather than iterating whatever
    ``json.loads`` happened to return.
    """
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        value = bytes(value).decode("utf-8")
    if isinstance(value, str):
        decoded = json.loads(value)
    else:
        decoded = value
    if not isinstance(decoded, (list, tuple)):
        raise AgentIdentityError("the stored scopes column is not a JSON array (corrupt row)")
    return tuple(str(item) for item in decoded)


async def _close_cursor(cursor: Any) -> None:
    """Close a statement cursor without ever masking the operation's error.

    aiosqlite's cursor ``close`` is a coroutine; a plain DB-API cursor's is
    not. Either way a close failure is hygiene noise, never the reason the
    call is failing, so it is swallowed: the operation's own exception (if
    any) is the one the caller must see, unwrapped and unmasked.
    """
    close = getattr(cursor, "close", None)
    if close is None:
        return
    try:
        result = close()
        if inspect.isawaitable(result):
            await result
    except Exception:  # noqa: BLE001 - hygiene only; never mask the real error
        pass


class SqliteAgentIdentityOps:
    """The SQLite rendering of the ops seam.

    Aiosqlite's connection speaks DB-API: ``?`` markers, a ``rowcount`` after
    an execute, and rows built by the backend's dict factory. Every statement
    runs on the caller's connection, so the whole operation is inside the
    transaction the caller opened.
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
        return next(iter(row.values())) if row else None


def _command_tag_row_count(status: Any) -> int:
    """The affected-row count carried by an asyncpg command tag.

    ``asyncpg.Connection.execute`` returns the server's command tag as a
    string (``INSERT 0 1``, ``UPDATE 2``, ``DELETE 0``): for every statement
    this repository issues, the final whitespace-separated token is the
    affected-row count. This is the project's existing fresh-vs-conflict
    classification — the postgres backend's ``_pg_result_count`` parses the
    same tag the same way — spelled out here so the one place that relies on
    the tag shape documents it, validates the token is an integer, and clamps
    a negative reading to zero.
    """
    if status is None:
        return 0
    text = status if isinstance(status, str) else str(status)
    parts = text.split()
    if not parts:
        return 0
    try:
        return max(0, int(parts[-1]))
    except ValueError:
        return 0


class PostgresAgentIdentityOps:
    """The PostgreSQL rendering of the ops seam.

    asyncpg binds ``$n`` markers positionally, so the neutral ``?`` template is
    rendered here the same way the lifecycle ops render it. A parameter that
    appears only inside an ``IS NULL`` test is cast, because asyncpg cannot
    infer its type; the agent-identity statements never do, so the plain
    positional rendering is the whole job.
    """

    dialect = "postgres"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    @staticmethod
    def render(sql: str) -> str:
        """Render the neutral ``?`` template as asyncpg's ``$n`` markers."""
        pieces = sql.split("?")
        out = pieces[0]
        for index, piece in enumerate(pieces[1:], start=1):
            out += f"${index}" + piece
        return out

    async def execute(self, sql: str, *params: Any) -> int:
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
        return next(iter(row.values())) if row else None


def _now_canonical() -> str:
    """The repository clock reading in the ONE canonical timestamp form.

    Read only by the prune sweep's bound check. The format string is fixed
    width with exactly six fractional digits and a ``Z`` suffix, so the reading
    is directly comparable to every stored instant as text.
    """
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class PoolConnectionHandle:
    """A transaction handle backed by one connection taken from a pool.

    It exists for a caller that supplies no handle: every statement of the call
    then runs on the SAME connection, which is what keeps the statements of one
    operation ordered with respect to each other. The race decisions stay the
    database's own unique indexes either way — this is about ordering within a
    call, not about deciding conflicts.

    The connection is acquired on first use and released by :meth:`close`; the
    async context manager form does both.
    """

    def __init__(self, pool: Any) -> None:
        self._pool = pool
        self.conn: Any = None
        self._stack: Any = None

    async def open(self) -> "PoolConnectionHandle":
        if self.conn is None:
            stack = self._pool.acquire()
            conn = await stack.__aenter__()
            self._stack = stack
            self.conn = conn
        return self

    async def close(self) -> None:
        if self._stack is not None:
            await self._stack.__aexit__(None, None, None)
            self._stack = None
            self.conn = None

    async def __aenter__(self) -> "PoolConnectionHandle":
        return await self.open()

    async def __aexit__(self, *_exc: Any) -> None:
        await self.close()


class AgentIdentitySqlRepository(AgentIdentityRepository):
    """Engine-neutral agent-identity repository over a dialect-aware ops seam.

    Subclasses supply :meth:`_ops` (the transaction plus the dialect it speaks)
    and :meth:`_insert_first` (the engine's conflict-safe first-creation write).
    Everything else — validation, the fences, the copies, the typed errors — is
    shared, so an engine joining the suite cannot drift from the reference
    semantics.

    The bounds are constructor arguments validated the same way the in-memory
    reference validates them: a non-positive or absurd bound is a typed
    :class:`~mnemos.persistence.base.AgentIdentityInvalid`, never a store that
    cannot hold anything.
    """

    def __init__(
        self,
        *,
        max_identities: int = AGENT_IDENTITY_SQL_MAX_IDENTITIES,
        max_nonces: int = AGENT_IDENTITY_SQL_MAX_NONCES,
        max_nonces_per_agent: int = AGENT_IDENTITY_SQL_MAX_NONCES_PER_AGENT,
        max_key_history: int = AGENT_IDENTITY_MAX_KEY_HISTORY,
    ) -> None:
        _require_exact_type(max_identities, int, "max_identities")
        _require_exact_type(max_nonces, int, "max_nonces")
        _require_exact_type(max_nonces_per_agent, int, "max_nonces_per_agent")
        _require_exact_type(max_key_history, int, "max_key_history")
        if max_identities < 1 or max_identities > AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING:
            raise AgentIdentityInvalid(
                f"max_identities must be between 1 and {AGENT_IDENTITY_MEMORY_MAX_IDENTITIES_CEILING}"
            )
        if max_nonces < 1 or max_nonces > AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING:
            raise AgentIdentityInvalid(f"max_nonces must be between 1 and {AGENT_IDENTITY_MEMORY_MAX_NONCES_CEILING}")
        if max_nonces_per_agent < 1 or max_nonces_per_agent > max_nonces:
            raise AgentIdentityInvalid("max_nonces_per_agent must be between 1 and max_nonces")
        if max_key_history < 1 or max_key_history > AGENT_IDENTITY_MAX_KEY_HISTORY:
            raise AgentIdentityInvalid(f"max_key_history must be between 1 and {AGENT_IDENTITY_MAX_KEY_HISTORY}")
        self._max_identities = max_identities
        self._max_nonces = max_nonces
        self._max_nonces_per_agent = max_nonces_per_agent
        self._max_key_history = max_key_history

    # -- the seam subclasses supply -------------------------------------------

    def _ops(self, tx: Transaction) -> Any:  # pragma: no cover - abstract seam
        raise NotImplementedError

    def _tx(self, tx: Transaction | None) -> Transaction | None:
        """Return the handle every statement of this call runs on.

        The contract never requires a repository to open a transaction of its
        own: the caller's handle is the unit of atomicity, and every
        multi-statement operation runs inside it. A caller that passes ``None``
        — the contract suite does, because the in-memory reference commits each
        call immediately — gets whatever the engine supplies here, so the same
        suite runs against an engine that needs a connection.
        """
        return tx

    @contextlib.asynccontextmanager
    async def _call(self, tx: Transaction | None) -> Any:
        """The scope one call runs in.

        A caller's handle is its own scope and is left untouched. A handle-less
        call gets one from the engine, which opens a transaction, yields the
        handle, and commits it when the call returns — so the whole call is one
        atomic unit and no later call inherits a half-written state.
        """
        if tx is not None:
            yield self._ops(tx)
            return
        async with self._call_scope() as ops:
            yield ops

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open the scope a handle-less call runs in and yield its ops.

        Subclasses override this to open a transaction on their engine
        (SQLite: BEGIN IMMEDIATE on the backend's connection; PostgreSQL:
        acquire a connection from the pool and open one transaction on it,
        the same ``conn.transaction()`` scope the backend's ``transactional``
        opens). The yielded value is the ops object that runs the statements.
        """
        raise NotImplementedError

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:  # pragma: no cover - abstract seam
        """Store the first generation; return False when the id already exists.

        The decision is the engine's own: SQLite and PostgreSQL answer it with
        the row count of an ``ON CONFLICT DO NOTHING`` insert, which is a
        single atomic statement rather than a check followed by a write.
        """
        raise NotImplementedError

    async def _insert_nonce(self, ops: Any, params: dict[str, Any]) -> bool:
        """The engine's conflict-safe first-use write of a replay nonce.

        Returns ``True`` when this call stored the row and ``False`` when the
        ``(agent_id, nonce)`` primary key already held it (a replay). The
        decision is the database's own: the default is the portable
        ``ON CONFLICT ... DO NOTHING`` form with the affected-row count as the
        answer; an engine without that clause overrides this hook.
        """
        inserted = await ops.execute(
            "INSERT INTO " + NONCE_TABLE + " (agent_id, nonce, first_seen_at, expires_at) VALUES (?, ?, ?, ?)"
            " ON CONFLICT (agent_id, nonce) DO NOTHING",
            params["agent_id"],
            params["nonce"],
            params["first_seen_at"],
            params["expires_at"],
        )
        return bool(inserted)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """The engine's fence for a cap-checked critical section.

        The default is a no-op: SQLite serializes every writer for the whole
        transaction with its own write lock (``BEGIN IMMEDIATE``), so the cap
        count and the insert it guards are already one atomic unit there and
        no extra statement is needed — the same reasoning the project's
        admin-lifecycle path applies to SQLite. An engine whose transaction
        isolation does NOT serialize writers overrides this and takes the
        engine's own transaction-scoped lock primitive keyed by ``key``
        (PostgreSQL takes a ``pg_advisory_xact_lock``), so the count and the
        write it guards can never interleave with another writer's. Oracle and
        Db2 take a row lock on a pre-seeded fence row (``FENCE_TABLE``), held
        until the transaction ends.
        """
        return None

    #: Whether ``enroll`` also takes the store-wide fence
    #: (:data:`STORE_FENCE_KEY`) after the principal's, so the
    #: ``max_identities`` ceiling holds across principals: the per-principal
    #: fence alone lets racers for different principals all pass one count.
    #: The order is fixed (principal, then store) so two enrollments can never
    #: wait on each other. SQLite's write lock already serializes everything,
    #: so the fence is a no-op there.
    ENROLL_STORE_FENCE = True

    # -- record plumbing -------------------------------------------------------

    @staticmethod
    def _record_from_row(row: dict[str, Any]) -> AgentIdentityRecord:
        """Build a fresh record from a stored row.

        Every field goes back through the dataclass constructor, so a row read
        from the database is validated exactly like an argument and the handed
        -out record is never the stored row.
        """
        return AgentIdentityRecord(
            agent_id=row["agent_id"],
            user_id=row["user_id"],
            public_key=_decode_public_key(row["public_key"]),
            label=row["label"],
            scopes=_decode_scopes(row["scopes"]),
            key_version=row["key_version"],
            created_at=row["created_at"],
            expires_at=row["expires_at"],
            revoked_at=row["revoked_at"],
            rotated_from=row["rotated_from"],
            owner_id=row["owner_id"],
            enrolled_by=row["enrolled_by"],
            proof_recorded=bool(row["proof_recorded"]),
            rotated_by=row["rotated_by"],
            superseded_at=row["superseded_at"],
        )

    @staticmethod
    def _record_params(record: AgentIdentityRecord) -> dict[str, Any]:
        """The bind-parameter mapping for one record's stored columns."""
        return {
            "agent_id": record.agent_id,
            "user_id": record.user_id,
            "public_key": record.public_key,
            "label": record.label,
            "scopes": _canonical_scopes_text(record.scopes),
            "key_version": record.key_version,
            "created_at": record.created_at,
            "expires_at": record.expires_at,
            "revoked_at": record.revoked_at,
            "rotated_from": record.rotated_from,
            "owner_id": record.owner_id,
            "enrolled_by": record.enrolled_by,
            "proof_recorded": 1 if record.proof_recorded else 0,
            "rotated_by": record.rotated_by,
            "superseded_at": record.superseded_at,
        }

    @staticmethod
    def _copy_nonce(record: AgentNonceRecord) -> AgentNonceRecord:
        return AgentNonceRecord(
            agent_id=record.agent_id,
            nonce=record.nonce,
            first_seen_at=record.first_seen_at,
            expires_at=record.expires_at,
        )

    # -- reads -----------------------------------------------------------------

    async def get_agent_identity(self, tx: Transaction, agent_id: str) -> AgentIdentityRecord | None:
        agent_id = _agent_identity_agent_id(agent_id)
        async with self._call(tx) as ops:
            row = await ops.fetchone(
                f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {IDENTITY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            return self._record_from_row(row) if row is not None else None

    async def get_agent_identity_by_key_id(self, tx: Transaction, key_id: str) -> AgentIdentityRecord | None:
        agent_id, version = _agent_identity_key_id(key_id)
        async with self._call(tx) as ops:
            # The current generation first: the design requires it to resolve the
            # CURRENT generation.
            row = await ops.fetchone(
                f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {IDENTITY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            if row is not None and int(row["key_version"]) == version:
                return self._record_from_row(row)
            # Then the retained superseded generations, so the rotation chain stays
            # walkable back to the first enrollment for the bounded window.
            row = await ops.fetchone(
                f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {HISTORY_TABLE} "
                "WHERE agent_id = ? AND key_version = ? ORDER BY superseded_at DESC LIMIT ?",
                agent_id,
                version,
                1,
            )
            return self._record_from_row(row) if row is not None else None

    async def list_agent_identities(
        self,
        tx: Transaction,
        user_id: str,
        *,
        after: tuple[str, str] | None = None,
        limit: int = 100,
    ) -> list[AgentIdentityRecord]:
        user_id = _agent_identity_principal(user_id, "user_id")
        limit = _agent_identity_bounded_int(limit, "limit", maximum=AGENT_IDENTITY_LIST_MAX_LIMIT)
        cursor = self._validate_cursor(after)
        async with self._call(tx) as ops:
            # Deterministic total order: created_at ascending, ties by agent_id
            # ascending. On the canonical timestamp form the text comparison IS the
            # instant comparison.
            sql = f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {IDENTITY_TABLE} WHERE user_id = ?"
            params: list[Any] = [user_id]
            if cursor is not None:
                # Keyset paging: strictly after the cursor in the total order, so a
                # page never shifts under a concurrent insert the way an offset
                # page would.
                sql += " AND (created_at > ? OR (created_at = ? AND agent_id > ?))"
                params.extend([cursor[0], cursor[0], cursor[1]])
            sql += " ORDER BY created_at ASC, agent_id ASC LIMIT ?"
            # The page size is a BOUND parameter, never spliced into the
            # statement text. The neutral ``LIMIT ?`` is the final clause; an
            # engine with another row-limit vocabulary (Oracle and Db2:
            # ``FETCH FIRST ? ROWS ONLY``) renders that clause in its ops seam.
            params.append(limit)
            rows = await ops.fetchall(sql, *params)
            return [self._record_from_row(row) for row in rows]

    @staticmethod
    def _validate_cursor(after: Any) -> tuple[str, str] | None:
        """Validate the keyset cursor and return it as a ``(str, str)`` tuple."""
        if after is None:
            return None
        if type(after) not in (tuple, list) or len(after) != 2:
            raise AgentIdentityInvalid("after must be a (created_at, agent_id) pair or None")
        items = list(after)
        created_at = _agent_identity_timestamp(items[0], "after created_at")
        agent_id = _agent_identity_agent_id(items[1])
        assert created_at is not None  # the timestamp validator refuses None
        return (created_at, agent_id)

    async def count_active_agent_identities(self, tx: Transaction, user_id: str, *, now: str) -> int:
        user_id = _agent_identity_principal(user_id, "user_id")
        now = _agent_identity_timestamp(now, "now")
        async with self._call(tx) as ops:
            # Active = not revoked AT ``now`` AND (no expiry OR the expiry is not
            # earlier than ``now``). The revocation gate is strict (``>``) and the
            # expiry gate is closed (``>=``), both as text on the canonical form.
            count = await ops.scalar(
                "SELECT COUNT(*) FROM "
                + IDENTITY_TABLE
                + " WHERE user_id = ? AND (revoked_at IS NULL OR revoked_at > ?)"
                " AND (expires_at IS NULL OR expires_at >= ?)",
                user_id,
                now,
                now,
            )
            return int(count or 0)

    # -- writes ----------------------------------------------------------------

    async def enroll(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        user_id: str,
        public_key: bytes,
        label: str | None,
        scopes: Sequence[str] | None,
        created_at: str,
        expires_at: str | None,
        owner_id: str,
        enrolled_by: str,
        max_active: int,
        possession_proof: bytes | None = None,
    ) -> AgentIdentityRecord:
        agent_id = _agent_identity_agent_id(agent_id)
        user_id = _agent_identity_principal(user_id, "user_id")
        owner_id = _agent_identity_principal(owner_id, "owner_id")
        enrolled_by = _agent_identity_principal(enrolled_by, "enrolled_by")
        public_key = _agent_identity_public_key(public_key)
        label = _agent_identity_label(label)
        scopes = _agent_identity_scopes(scopes)
        created_at = _agent_identity_timestamp(created_at, "created_at")
        expires_at = _agent_identity_timestamp(expires_at, "expires_at", required=False)
        if expires_at is not None and expires_at < created_at:
            raise AgentIdentityInvalid("expires_at must not precede created_at")
        max_active = _agent_identity_positive_int(max_active, "max_active")
        if max_active < 1:
            raise AgentIdentityInvalid("max_active must be at least 1")
        if possession_proof is not None:
            _require_exact_type(possession_proof, bytes, "possession_proof")
            if len(possession_proof) > AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES:
                raise AgentIdentityInvalid(
                    f"possession_proof must not exceed {AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES} bytes"
                )
        proof_recorded = possession_proof is not None and len(possession_proof) > 0
        async with self._call(tx) as ops:
            # The engine's per-principal write fence: the cap count and the
            # insert it guards are one critical section under the engine's own
            # lock primitive (PostgreSQL takes a transaction-scoped advisory
            # lock keyed by the principal; SQLite's transaction write lock
            # already serializes), so two racers can never both pass a count
            # the other's write should have failed.
            await self._write_fence(ops, PRINCIPAL_FENCE_PREFIX + user_id)
            # The store-wide fence, taken second (fixed order: principal, then
            # store), so the store-wide ceiling check below and the insert are
            # one critical section across principals too.
            if self.ENROLL_STORE_FENCE:
                await self._write_fence(ops, STORE_FENCE_KEY)
            # The cap counts identities active at the NEW identity's ``created_at``
            # under the SAME definition ``count_active_agent_identities`` uses, so
            # a principal at its cap by expiry still enrolls. The count and the
            # insert share one transaction; the insert itself is the fence for the
            # duplicate-id race.
            active = int(
                await ops.scalar(
                    "SELECT COUNT(*) FROM "
                    + IDENTITY_TABLE
                    + " WHERE user_id = ? AND (revoked_at IS NULL OR revoked_at > ?)"
                    " AND (expires_at IS NULL OR expires_at >= ?)",
                    user_id,
                    created_at,
                    created_at,
                )
                or 0
            )
            if active >= max_active:
                raise AgentIdentityCapExceeded("this principal is at its active identity cap")
            stored_count = int(await ops.scalar(f"SELECT COUNT(*) FROM {IDENTITY_TABLE}") or 0)
            if stored_count >= self._max_identities:
                raise AgentIdentityError("the agent identity store is full")

            record = AgentIdentityRecord(
                agent_id=agent_id,
                user_id=user_id,
                public_key=public_key,
                label=label,
                scopes=scopes,
                key_version=1,
                created_at=created_at,
                expires_at=expires_at,
                revoked_at=None,
                rotated_from=None,
                owner_id=owner_id,
                enrolled_by=enrolled_by,
                proof_recorded=proof_recorded,
                rotated_by=None,
                superseded_at=None,
            )
            inserted = await self._insert_first(ops, self._record_params(record))
            if not inserted:
                # The conflict was decided by the database's own unique index, so
                # two racers on the same id cannot both report the enrollment.
                raise AgentIdentityDuplicate("that agent_id is already enrolled")
            # Hand back a fresh copy of the STORED row, read back through the
            # same reader every read path uses: what the caller receives is the
            # database's own state, never a locally constructed record that
            # could diverge from it (a database-side default included). A
            # caller that mutated the returned object mutates a copy only.
            row = await ops.fetchone(
                f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {IDENTITY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            if row is None:  # pragma: no cover - the conflict-free insert implies the row
                raise AgentIdentityConflict("the enrolled row vanished between the insert and the read-back")
            return self._record_from_row(row)

    async def revoke(self, tx: Transaction, agent_id: str, *, revoked_at: str) -> bool:
        agent_id = _agent_identity_agent_id(agent_id)
        revoked_at = _agent_identity_timestamp(revoked_at, "revoked_at")
        async with self._call(tx) as ops:
            # The engine's write fence for the revocation critical section,
            # taken before anything is read or written: on PostgreSQL this
            # serializes every revoke of this identity (the read-then-update
            # below is one critical section under the engine's own lock
            # primitive), on SQLite the transaction's own write lock already
            # does. Without it, two concurrent revokes at the same stamp can
            # both read the pre-revocation state and both report the change.
            await self._write_fence(ops, IDENTITY_FENCE_PREFIX + agent_id)
            row = await ops.fetchone(
                f"SELECT revoked_at, created_at FROM {IDENTITY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            if row is None:
                # An unknown id returns False, so the caller 404s it the same way
                # as an already-revoked id without a second round trip.
                return False
            stored_revoked_at = row["revoked_at"]
            if stored_revoked_at is not None and revoked_at >= stored_revoked_at:
                # Already revoked AT OR BEFORE this stamp: this call changes
                # nothing, and the revocation is never moved later.
                return False
            created_at = row["created_at"]
            if revoked_at < created_at:
                raise AgentIdentityInvalid("revoked_at must not precede created_at")
            # A revoke stamp may not be earlier than the chain's latest rotation
            # instant — the maximum of the retained generations' ``superseded_at``.
            latest_rotation = await ops.scalar(
                f"SELECT MAX(superseded_at) FROM {HISTORY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            if latest_rotation is not None and revoked_at < latest_rotation:
                # Moving the revocation earlier than a rotation that already
                # happened would place it before that rotation; the move is
                # refused as "no change", not as an error.
                return False
            # The fence: the current generation AND every retained superseded
            # generation. ``revoked_at IS NULL OR revoked_at > :stamp`` keeps the
            # first revocation and the earlier-stamp move, and drops a later stamp.
            await ops.execute(
                f"UPDATE {IDENTITY_TABLE} SET revoked_at = ? WHERE agent_id = ?"
                " AND (revoked_at IS NULL OR revoked_at > ?)",
                revoked_at,
                agent_id,
                revoked_at,
            )
            await ops.execute(
                f"UPDATE {HISTORY_TABLE} SET revoked_at = ? WHERE agent_id = ?"
                " AND (revoked_at IS NULL OR revoked_at > ?)",
                revoked_at,
                agent_id,
                revoked_at,
            )
            # The result is derived from the read-back state, never from a
            # rows-changed count: a repeat of the same stamp matches no row but
            # must still report False, and a move that matched must report True.
            stored_revoked_at = await ops.scalar(
                f"SELECT revoked_at FROM {IDENTITY_TABLE} WHERE agent_id = ?",
                agent_id,
            )
            return stored_revoked_at == revoked_at

    async def rotate(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        public_key: bytes,
        rotated_at: str,
        rotated_by: str,
        possession_proof: bytes,
        expected_key_version: int,
        expires_at: str | None = None,
        scopes: Sequence[str] | None = None,
        label: str | None = None,
    ) -> AgentIdentityRecord:
        agent_id = _agent_identity_agent_id(agent_id)
        rotated_at = _agent_identity_timestamp(rotated_at, "rotated_at")
        rotated_by = _agent_identity_principal(rotated_by, "rotated_by")
        public_key = _agent_identity_public_key(public_key)
        expected_key_version = _agent_identity_positive_int(
            expected_key_version, "expected_key_version", maximum=AGENT_IDENTITY_KEY_VERSION_MAX
        )
        if expected_key_version < 1:
            raise AgentIdentityInvalid("expected_key_version must be at least 1")
        label = _agent_identity_label(label)
        scopes = _agent_identity_scopes(scopes)
        expires_at = _agent_identity_timestamp(expires_at, "expires_at", required=False)
        _require_exact_type(possession_proof, bytes, "possession_proof")
        if not possession_proof:
            raise AgentIdentityInvalid("possession_proof must not be empty")
        if len(possession_proof) > AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES:
            raise AgentIdentityInvalid(
                f"possession_proof must not exceed {AGENT_IDENTITY_POSSESSION_PROOF_MAX_BYTES} bytes"
            )
        async with self._call(tx) as ops:
            # The same per-identity fence ``revoke`` takes, before anything is
            # read: the read of the stored generation and the fenced UPDATE
            # below are one critical section, so a racing rotation either
            # finishes first (and this call reads its result) or waits.
            await self._write_fence(ops, IDENTITY_FENCE_PREFIX + agent_id)
            row = await ops.fetchone(
                f"SELECT {_SELECT_IDENTITY_COLUMNS} FROM {IDENTITY_TABLE} WHERE agent_id = ?", agent_id
            )
            if row is None:
                raise AgentIdentityNotFound(f"no agent identity for {agent_id!r}")
            record = self._record_from_row(row)
            # The revocation gate is relative to ``rotated_at``: a scheduled
            # (future) revocation does not block a rotation stamped before it.
            if record.revoked_at is not None and record.revoked_at <= rotated_at:
                raise AgentIdentityRevoked(f"agent identity {agent_id!r} is revoked and cannot be rotated")
            # A rotation exactly AT the expiry is still allowed; the per-request
            # expiry check is what refuses an expired identity.
            if record.expires_at is not None and rotated_at > record.expires_at:
                raise AgentIdentityExpired(f"agent identity {agent_id!r} is expired and cannot be rotated")

            # The fence. An EXACT retry whose successor is already stored returns
            # that record unchanged; any other mismatch is a conflict.
            if record.key_version != expected_key_version:
                if record.key_version == expected_key_version + 1:
                    predecessor_key_id = f"{agent_id}:v{expected_key_version}"
                    if (
                        record.rotated_from == predecessor_key_id
                        and public_key == record.public_key
                        and expires_at == record.expires_at
                    ):
                        return record
                raise AgentIdentityConflict("expected_key_version does not match the stored key_version")

            if public_key == record.public_key:
                raise AgentIdentityInvalid("public_key must differ from the stored public_key")
            if rotated_at < record.created_at:
                raise AgentIdentityInvalid("rotated_at must not precede created_at")
            if expires_at is not None:
                if expires_at < record.created_at:
                    raise AgentIdentityInvalid("expires_at must not precede created_at")
                if expires_at < rotated_at:
                    raise AgentIdentityInvalid("expires_at must not precede rotated_at")
            if record.key_version >= AGENT_IDENTITY_KEY_VERSION_MAX:
                raise AgentIdentityCapExceeded("the key version has reached its ceiling")
            history_size = int(
                await ops.scalar(f"SELECT COUNT(*) FROM {HISTORY_TABLE} WHERE agent_id = ?", agent_id) or 0
            )
            if history_size >= self._max_key_history:
                # Refuse rather than drop the head of the chain.
                raise AgentIdentityCapExceeded(f"the retained key history is at its bound of {self._max_key_history}")

            successor = AgentIdentityRecord(
                agent_id=record.agent_id,
                user_id=record.user_id,
                public_key=public_key,
                # ``None`` inherits the previous value; an explicit ``()`` clears
                # the scopes to no rights.
                label=label if label is not None else record.label,
                scopes=scopes if scopes is not None else record.scopes,
                key_version=record.key_version + 1,
                created_at=record.created_at,
                expires_at=expires_at if expires_at is not None else record.expires_at,
                # A scheduled revocation is CARRIED to the successor: a rotation
                # that does not block it must not erase it.
                revoked_at=record.revoked_at,
                rotated_from=record.key_id,
                owner_id=record.owner_id,
                # ``enrolled_by`` keeps the ORIGINAL enroller across generations.
                enrolled_by=record.enrolled_by,
                proof_recorded=True,
                rotated_by=rotated_by,
                superseded_at=None,
            )
            # Retain the superseded generation, marked with the instant it stopped
            # being current, so the chain stays walkable and never reads as live.
            superseded = AgentIdentityRecord(
                agent_id=record.agent_id,
                user_id=record.user_id,
                public_key=record.public_key,
                label=record.label,
                scopes=record.scopes,
                key_version=record.key_version,
                created_at=record.created_at,
                expires_at=record.expires_at,
                revoked_at=record.revoked_at,
                rotated_from=record.rotated_from,
                owner_id=record.owner_id,
                enrolled_by=record.enrolled_by,
                proof_recorded=record.proof_recorded,
                rotated_by=record.rotated_by,
                superseded_at=rotated_at,
            )
            # The fenced UPDATE is the decision and runs FIRST: it names the
            # expected generation in its WHERE, so two racers on the same
            # generation cannot both apply — the second matches no row and
            # reports the conflict. The history manipulation is strictly tied
            # to its success: a conflict leaves the retained history exactly
            # as it was, never carrying a superseded generation for a rotation
            # that did not happen.
            updated = await ops.execute(
                f"UPDATE {IDENTITY_TABLE} SET public_key = ?, label = ?, scopes = ?, key_version = ?,"
                " expires_at = ?, rotated_from = ?, rotated_by = ?, proof_recorded = 1,"
                " superseded_at = NULL"
                " WHERE agent_id = ? AND key_version = ?",
                successor.public_key,
                successor.label,
                _canonical_scopes_text(successor.scopes),
                successor.key_version,
                successor.expires_at,
                successor.rotated_from,
                successor.rotated_by,
                agent_id,
                record.key_version,
            )
            if not updated:
                raise AgentIdentityConflict("expected_key_version does not match the stored key_version")
            # The fenced write committed; NOW retain the superseded generation,
            # marked with the instant it stopped being current, so the chain
            # stays walkable and never reads as live. The DELETE first clears
            # any row already stored at this generation (a no-op on the normal
            # path), and the INSERT binds through the one column definition
            # the statement text is derived from.
            await ops.execute(
                f"DELETE FROM {HISTORY_TABLE} WHERE agent_id = ? AND key_version = ?", agent_id, record.key_version
            )
            await ops.execute(HISTORY_INSERT_SQL, *self._history_param_order(superseded))
            # The retention INTERSECTS the revocation critical section. A revoke
            # that committed after ``record`` was read but before this row was
            # inserted moved the then-current generation (read above as
            # unreleased) and found no retained row yet to stamp, so the row
            # just inserted would carry the pre-revocation state and read as
            # live. This guarded UPDATE is the same fence ``revoke`` applies: a
            # revocation already stored at or before this rotation is carried
            # onto the retained generation, and the same statement picks up any
            # revocation that lands later. It is a database-side decision made
            # in one statement, never a Python-side read-then-write, so the
            # ordering of the two operations cannot leave a generation behind.
            await ops.execute(
                f"UPDATE {HISTORY_TABLE} SET revoked_at ="
                f" (SELECT {IDENTITY_TABLE}.revoked_at FROM {IDENTITY_TABLE}"
                f" WHERE {IDENTITY_TABLE}.agent_id = ?)"
                f" WHERE agent_id = ? AND key_version = ?"
                f" AND (revoked_at IS NULL"
                f" OR revoked_at > (SELECT {IDENTITY_TABLE}.revoked_at FROM {IDENTITY_TABLE}"
                f" WHERE {IDENTITY_TABLE}.agent_id = ?))",
                agent_id,
                agent_id,
                record.key_version,
                agent_id,
            )
            # The returned record is a fresh copy of the successor the row now
            # holds.
            return successor

    def _history_param_order(self, record: AgentIdentityRecord) -> tuple[Any, ...]:
        """The positional bind values for the history insert.

        The order is derived from :data:`HISTORY_INSERT_COLUMNS` — the same
        constant the history INSERT's column list is built from — so the
        values can never bind into the wrong columns.
        """
        params = self._record_params(record)
        return tuple(params[column] for column in HISTORY_INSERT_COLUMNS)

    async def record_nonce(
        self,
        tx: Transaction,
        *,
        agent_id: str,
        nonce: str,
        first_seen_at: str,
        expires_at: str,
    ) -> AgentNonceRecordResult:
        agent_id = _agent_identity_agent_id(agent_id)
        nonce = _agent_identity_nonce(nonce)
        first_seen_at = _agent_identity_timestamp(first_seen_at, "first_seen_at")
        expires_at = _agent_identity_timestamp(expires_at, "expires_at")
        async with self._call(tx) as ops:
            # The engine's write fence for the nonce critical section, taken
            # before anything is read or written: on PostgreSQL this
            # serializes every nonce write store-wide (the global ceiling is a
            # store-wide invariant), on SQLite the transaction's own write
            # lock already does. The budget checks below run INSIDE this fence
            # and inside the same transaction as the insert, so no concurrent
            # writer can pass a count this call's own row should have failed.
            await self._write_fence(ops, NONCE_FENCE_KEY)
            # The agent must be enrolled: a nonce for an unknown identity is a row
            # the auth path can never reach.
            row = await ops.fetchone(f"SELECT revoked_at FROM {IDENTITY_TABLE} WHERE agent_id = ?", agent_id)
            if row is None:
                raise AgentIdentityNotFound(f"no agent identity for {agent_id!r}")
            # The REPLAY check runs FIRST: a nonce that is already recorded is a
            # replay regardless of the identity's state, and a replay must ALWAYS
            # report ``first_seen=False`` with the stored record — never a
            # revocation error and never a cap error. Replay safety is the row's
            # existence, and it is unchanged by anything the identity does
            # afterwards (including a revocation moved earlier than this nonce's
            # acceptance instant): the row exists, so the replay is detected and
            # never stored twice. The gates below guard only the FIRST-use path.
            existing = await ops.fetchone(
                "SELECT agent_id, nonce, first_seen_at, expires_at FROM "
                + NONCE_TABLE
                + " WHERE agent_id = ? AND nonce = ?",
                agent_id,
                nonce,
            )
            if existing is not None:
                return AgentNonceRecordResult(
                    first_seen=False,
                    record=AgentNonceRecord(
                        agent_id=existing["agent_id"],
                        nonce=existing["nonce"],
                        first_seen_at=existing["first_seen_at"],
                        expires_at=existing["expires_at"],
                    ),
                )
            # First use. The revocation gate is relative to ``first_seen_at`` —
            # the same injected-instant definition
            # ``count_active_agent_identities`` uses — so a revocation stamped
            # after ``first_seen_at`` does not block this call.
            revoked_at = row["revoked_at"]
            if revoked_at is not None and revoked_at <= first_seen_at:
                raise AgentIdentityRevoked(f"agent identity {agent_id!r} is revoked")
            # The per-agent budget and the global ceiling are checked inside
            # the fenced transaction above, in the same transaction as the
            # insert, so a refused record stores nothing and no concurrent
            # writer can slip a row past a count. One agent's flood exhausts
            # its own budget only, so it cannot make another agent's call
            # fail; the global ceiling bounds the store as a whole, so the row
            # that would grow it past ``max_nonces`` is the one refused.
            used = int(await ops.scalar(f"SELECT COUNT(*) FROM {NONCE_TABLE} WHERE agent_id = ?", agent_id) or 0)
            if used >= self._max_nonces_per_agent:
                raise AgentIdentityCapExceeded("this agent has reached its nonce budget")
            total = int(await ops.scalar(f"SELECT COUNT(*) FROM {NONCE_TABLE}") or 0)
            if total + 1 > self._max_nonces:
                raise AgentIdentityCapExceeded("the nonce store has reached its global ceiling")
            stored = AgentNonceRecord(
                agent_id=agent_id,
                nonce=nonce,
                first_seen_at=first_seen_at,
                expires_at=expires_at,
            )
            # The first-use claim is STILL one atomic statement: between the
            # replay check above and this insert a concurrent writer may have
            # landed the same nonce, and the (agent_id, nonce) primary key is
            # the fence that decides who won. A zero rowcount here is a replay,
            # not a failure.
            inserted = await self._insert_nonce(
                ops,
                {"agent_id": agent_id, "nonce": nonce, "first_seen_at": first_seen_at, "expires_at": expires_at},
            )
            if not inserted:
                winner = await ops.fetchone(
                    "SELECT agent_id, nonce, first_seen_at, expires_at FROM "
                    + NONCE_TABLE
                    + " WHERE agent_id = ? AND nonce = ?",
                    agent_id,
                    nonce,
                )
                if winner is None:  # pragma: no cover - the conflict implies the row
                    raise AgentIdentityConflict("the nonce row vanished between the claim and the read-back")
                return AgentNonceRecordResult(
                    first_seen=False,
                    record=AgentNonceRecord(
                        agent_id=winner["agent_id"],
                        nonce=winner["nonce"],
                        first_seen_at=winner["first_seen_at"],
                        expires_at=winner["expires_at"],
                    ),
                )
            # The result carries a fresh copy, never the stored row.
            return AgentNonceRecordResult(first_seen=True, record=self._copy_nonce(stored))

    async def prune_nonces(
        self,
        tx: Transaction,
        *,
        older_than: str,
        limit: int,
        now: str | None = None,
    ) -> int:
        older_than = _agent_identity_timestamp(older_than, "older_than")
        # The sweep bound may not lie about the past. ``now`` defaults to the
        # repository's own clock reading; an injected ``now`` keeps the check
        # deterministic but may NEVER be later than that reading, so a caller
        # cannot lift the guard.
        if now is None:
            now = _now_canonical()
        now = _agent_identity_timestamp(now, "now")
        assert now is not None  # the timestamp validator refuses None
        wall_now = _now_canonical()
        if now > wall_now:
            raise AgentIdentityInvalid(
                "now must not be later than the repository clock reading (code: prune_in_future)"
            )
        if older_than > now:
            raise AgentIdentityInvalid("older_than must not be later than now (code: prune_in_future)")
        limit = _agent_identity_bounded_int(limit, "limit", maximum=AGENT_IDENTITY_NONCE_PRUNE_MAX_LIMIT)
        async with self._call(tx) as ops:
            # The bound is ``expires_at`` and never ``first_seen_at``, and it is
            # STRICT: a row whose expiry EQUALS the bound is kept, because the
            # nonce is still inside its replay window at that instant. The page
            # size is a BOUND parameter (the final neutral ``LIMIT ?``, rendered
            # per engine by the ops seam), never spliced into the statement
            # text.
            doomed = await ops.fetchall(
                "SELECT agent_id, nonce FROM "
                + NONCE_TABLE
                + " WHERE expires_at < ? ORDER BY expires_at ASC, agent_id ASC, nonce ASC"
                + " LIMIT ?",
                older_than,
                limit,
            )
            removed = 0
            for row in doomed:
                removed += await ops.execute(
                    "DELETE FROM " + NONCE_TABLE + " WHERE agent_id = ? AND nonce = ?",
                    row["agent_id"],
                    row["nonce"],
                )
            return removed
