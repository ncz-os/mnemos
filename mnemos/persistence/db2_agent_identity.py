"""Db2 rendering of the agent-identity persistence ops seam (V8-O08 J4).

The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this module
supplies the Db2 dialect for three pieces:

* :class:`Db2AgentIdentityOps` — the ops seam over an ``ibm_db_dbi`` cursor:
  ``?`` positional binds (the one bind style Db2 has), the neutral trailing
  ``LIMIT ?`` rendered as ``FETCH FIRST ? ROWS ONLY`` (the page size stays a
  bound parameter), row values materialized through the shared Oracle row
  helpers, and the row-lock fence.
* :class:`Db2AgentIdentityRepository` — the repository class the
  :class:`~mnemos.persistence.db2.Db2Backend` facade wires, with the
  handle-less call scope (one pooled connection inside one transaction that is
  committed when the call returns and rolled back when it raises, with a
  bounded lock timeout) and the SQLSTATE 23505 / SQL0803N duplicate
  classification of the first-creation insert and of the nonce first-use claim.
* the read-back of the ``BLOB(32)`` public key: ``ibm_db_dbi`` returns a BLOB
  as a ``memoryview``, which the shared reader copies to exact ``bytes`` and
  length-checks (:func:`~mnemos.persistence.agent_identity_sql._decode_public_key`).

One SQL spelling serves BOTH Db2 cursors. The Db2 backend ships two cursor
paths — the compatibility cursor (which rewrites Oracle tokens) and the native
pass-through cursor (which rejects them). This repository emits Db2-native SQL
only (``?`` binds, no Oracle-only tokens), so the same statements run on both.

The write fence. Db2's default isolation does not serialize writers, and a
primary key fences only the single row it names, never a ``COUNT``. So every
cap-checked critical section (the per-principal active cap, the store identity
ceiling, the nonce budgets and global ceiling, the revoke critical section)
first locks one pre-seeded row of ``agent_identity_fences`` with
``SELECT ... FOR UPDATE WITH RS USE AND KEEP EXCLUSIVE LOCKS`` and holds it
until the transaction ends (the plain ``FOR UPDATE`` update lock would be
released as soon as the cursor is closed under cursor stability, which is why
the explicit keep-locks clause is required). The count and the insert it guards
run inside that lock. The fence rows come from
``migrations_db2/0088_agent_identities.sql``; a missing row is a typed store
error, never a silently unfenced section. The handle-less scope bounds the wait
with ``SET CURRENT LOCK TIMEOUT``; a timeout surfaces as the driver's own
error (SQL0911N) and is not swallowed.
"""

from __future__ import annotations

import contextlib
import logging
from typing import Any

from mnemos.persistence.agent_identity_sql import (
    is_fence_lock_wait_failure,
    FENCE_TABLE,
    IDENTITY_COLUMNS,
    IDENTITY_TABLE,
    NONCE_TABLE,
    AgentIdentitySqlRepository,
    PoolConnectionHandle,
    fence_slot,
    rewrite_trailing_limit,
)
from mnemos.persistence.base import AgentIdentityConflict, AgentIdentityError, Transaction
from mnemos.persistence.duplicate_errors import (  # noqa: E402
    is_oracle_db2_unique_violation as _is_unique_violation,
)
from mnemos.persistence.oracle_helpers import _call, _row_to_dict

_LOG = logging.getLogger(__name__)

#: The columns the INSERT binds, in order. ``IDENTITY_COLUMNS`` is the single
#: source the shared repository builds the statement and the bind mapping
#: from, so this re-export keeps the two aligned.
_INSERT_COLUMNS = IDENTITY_COLUMNS

#: The neutral first-creation INSERT template: plain repeated ``?`` markers,
#: derived from ``IDENTITY_COLUMNS`` so the column list and the marker count can
#: never drift apart.
_INSERT_FIRST_SQL = (
    f"INSERT INTO {IDENTITY_TABLE} ({', '.join(_INSERT_COLUMNS)}) VALUES ({', '.join('?' for _ in _INSERT_COLUMNS)})"
)

#: The nonce first-use claim template (Db2 has no conflict clause; the
#: ``(agent_id, nonce)`` primary key decides the claim).
_NONCE_CLAIM_SQL = (
    f"INSERT INTO {NONCE_TABLE} (agent_id, nonce, first_seen_at, expires_at)"
    f" VALUES ({', '.join('?' for _ in range(4))})"
)

#: The fence lock statement. ``WITH RS USE AND KEEP EXCLUSIVE LOCKS`` holds the
#: row lock to the end of the transaction regardless of the cursor closing.
_FENCE_LOCK_SQL = (
    f"SELECT fence_id FROM {FENCE_TABLE} WHERE fence_id = ? FOR UPDATE WITH RS USE AND KEEP EXCLUSIVE LOCKS"
)

#: How long a handle-less scope waits for a lock another transaction holds, in
#: seconds. A constant of this module spliced as a literal integer
#: (``SET CURRENT LOCK TIMEOUT`` accepts no marker); never a caller value.
LOCK_TIMEOUT_SECONDS = 30


def _set_lock_timeout_sql() -> str:
    """The lock-wait statement; the wait is read from ``LOCK_TIMEOUT_SECONDS`` at call time."""
    return f"SET CURRENT LOCK TIMEOUT {LOCK_TIMEOUT_SECONDS}"


class Db2AgentIdentityOps:
    """The Db2 rendering of the ops seam.

    ``ibm_db_dbi`` cursors bind ``?`` positionally, and the fetch helpers
    materialize LOB and numeric values through the shared Oracle row helpers —
    the same helpers every Db2 repository in this package uses, so the row
    shape the shared repository reads is the shape every other Db2 surface
    produces.

    Every statement runs on the caller's connection, so the whole operation is
    inside the transaction the caller opened.
    """

    dialect = "db2"

    def __init__(self, conn: Any) -> None:
        self.conn = conn
        #: Whether THIS ops object already bounded the session's lock wait. The
        #: register is per session, but a caller-handle call builds a fresh ops
        #: object, so the statement is re-issued once per repository call there
        #: (one cheap, idempotent round trip), and once per scope on the
        #: handle-less path.
        self.lock_wait_bounded = False

    async def bound_lock_wait(self) -> None:
        """Bound this session's lock wait so a stuck fence is an error, not a hang."""
        if not self.lock_wait_bounded:
            await self.execute(_set_lock_timeout_sql())
            self.lock_wait_bounded = True

    async def _cursor(self) -> Any:
        return await _call(self.conn.cursor)

    @staticmethod
    def render(sql: str, params: tuple[Any, ...]) -> tuple[str, tuple[Any, ...]]:
        """Render the neutral statement for Db2.

        The neutral trailing ``LIMIT ?`` becomes ``FETCH FIRST ? ROWS ONLY``
        (Db2 accepts a parameter marker there); the ``?`` markers are already
        Db2's own. A marker count that does not equal the parameter count is
        refused instead of binding the wrong values.
        """
        statement = rewrite_trailing_limit(sql)
        values = tuple(params)
        if statement.count("?") != len(values):
            raise ValueError(f"statement has {statement.count('?')} markers but {len(values)} parameters")
        return statement, values

    async def _run(self, cursor: Any, sql: str, params: tuple[Any, ...]) -> None:
        statement, values = self.render(sql, params)
        if values:
            await _call(cursor.execute, statement, values)
        else:
            await _call(cursor.execute, statement)

    async def execute(self, sql: str, *params: Any) -> int:
        cursor = await self._cursor()
        try:
            await self._run(cursor, sql, params)
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            await _call(cursor.close)

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        cursor = await self._cursor()
        try:
            await self._run(cursor, sql, params)
            row = await _call(cursor.fetchone)
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        cursor = await self._cursor()
        try:
            await self._run(cursor, sql, params)
            rows = await _call(cursor.fetchall)
            out: list[dict[str, Any]] = []
            for raw in rows or []:
                item = await _row_to_dict(cursor, raw)
                if item is not None:
                    out.append(item)
            return out
        finally:
            await _call(cursor.close)

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return next(iter(row.values())) if row else None

    async def lock_fence(self, slot: int) -> None:
        """Lock one fence row until the transaction ends.

        The keep-exclusive-locks clause makes Db2 hold the row lock to commit
        or rollback instead of releasing it with the cursor. A row that is not
        there means the migration did not seed it, which is a store defect and
        refuses the call.
        """
        await self.bound_lock_wait()
        try:
            row = await self.fetchone(_FENCE_LOCK_SQL, slot)
        except Exception as exc:  # noqa: BLE001 - classified; every other error is re-raised untouched
            if is_fence_lock_wait_failure(exc):
                raise AgentIdentityConflict(
                    f"the agent identity fence {slot} could not be locked in time; retry the request"
                ) from exc
            raise
        if row is None:
            raise AgentIdentityError(f"fence row {slot} is missing; apply migration 0088_agent_identities")


class Db2AgentIdentityRepository(AgentIdentitySqlRepository):
    """Db2 rendering of the agent-identity and replay-nonce contract.

    The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this
    class supplies the dialect: ``?`` positional binds, ``FETCH FIRST ? ROWS
    ONLY`` page caps, SQLSTATE 23505 / SQL0803N as the duplicate classification
    of the first-creation insert and the nonce first-use claim, and the
    fence-row write fence. The tables come from
    ``migrations_db2/0088_agent_identities.sql``.

    The SQL is Db2-native on BOTH Db2 cursors (compatibility and native
    pass-through): ``?`` binds and no Oracle-only token.
    """

    #: The store identity ceiling spans principals, so enroll also locks the
    #: store-wide fence row.
    ENROLL_STORE_FENCE = True

    def __init__(
        self,
        pool: Any,
        *,
        max_identities: int | None = None,
        max_nonces: int | None = None,
        max_nonces_per_agent: int | None = None,
        max_key_history: int | None = None,
    ) -> None:
        bounds: dict[str, int] = {}
        for name, value in (
            ("max_identities", max_identities),
            ("max_nonces", max_nonces),
            ("max_nonces_per_agent", max_nonces_per_agent),
            ("max_key_history", max_key_history),
        ):
            if value is not None:
                bounds[name] = value
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> Any:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise AgentIdentityConflict("the agent identity repository needs an open transaction")
        return Db2AgentIdentityOps(conn)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """Lock the fence row ``key`` maps to, for the rest of the transaction."""
        await ops.lock_fence(fence_slot(key))

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one pooled connection inside one transaction and yield its ops.

        A handle-less call acquires a connection from the pool, bounds its lock
        wait, runs inside one transaction on it, and ends it: COMMIT when the
        call returns, ROLLBACK when it raises (any exception, cancellation
        included). A rollback that itself fails is logged and never replaces
        the error that caused it; a commit that fails is rolled back and
        raised. The connection always goes back to the pool.
        """
        async with PoolConnectionHandle(self._pool) as handle:
            conn = handle.conn
            tx = await self._begin(conn)
            ops = Db2AgentIdentityOps(conn)
            try:
                await ops.bound_lock_wait()
                yield ops
            except BaseException:
                await self._rollback_quietly(tx)
                raise
            try:
                await tx.commit()
            except BaseException:
                await self._rollback_quietly(tx)
                raise

    @staticmethod
    async def _rollback_quietly(tx: Any) -> None:
        """Roll the transaction back without ever masking the error in flight."""
        if tx.closed:
            return
        try:
            await tx.rollback()
        except Exception:  # noqa: BLE001 - the original error is the one to surface
            _LOG.warning("agent identity scope rollback failed", exc_info=True)

    async def _begin(self, conn: Any) -> Any:
        """Open the transaction handle the scope commits on."""
        from mnemos.persistence.db2 import _Db2Transaction

        return _Db2Transaction(conn)

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-creation write; SQLSTATE 23505 / SQL0803N decides the conflict.

        A plain ``INSERT`` into ``agent_identities``: the ``agent_id`` primary
        key is the fence for the duplicate-id race, and the unique-key violation
        (SQLSTATE 23505, SQLCODE -803 / SQL0803N) is the engine's answer that
        the id is already enrolled. It is classified through the shared
        Oracle/Db2 duplicate predicate; every other driver error surfaces
        untouched.
        """
        try:
            rowcount = await ops.execute(_INSERT_FIRST_SQL, *(params[column] for column in _INSERT_COLUMNS))
        except Exception as exc:  # noqa: BLE001 - re-raised unless it is the duplicate key
            if _is_unique_violation(exc):
                return False
            raise
        return rowcount > 0

    async def _insert_nonce(self, ops: Any, params: dict[str, Any]) -> bool:
        """Nonce first-use claim; SQLSTATE 23505 / SQL0803N decides the replay.

        A plain ``INSERT`` into ``agent_identity_nonces``: the
        ``(agent_id, nonce)`` primary key is the fence, and the unique-key
        violation is the engine's answer that the nonce was already claimed. A
        duplicate key reads as a replay and is never a failure of the request;
        every other driver error surfaces untouched.
        """
        try:
            rowcount = await ops.execute(
                _NONCE_CLAIM_SQL,
                params["agent_id"],
                params["nonce"],
                params["first_seen_at"],
                params["expires_at"],
            )
        except Exception as exc:  # noqa: BLE001 - re-raised unless it is the duplicate key
            if _is_unique_violation(exc):
                return False
            raise
        return rowcount > 0
