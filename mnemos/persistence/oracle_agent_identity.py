"""Oracle rendering of the agent-identity persistence ops seam (V8-O08 J4).

The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this module
supplies the Oracle dialect for three pieces:

* :class:`OracleAgentIdentityOps` — the ops seam over an ``oracledb`` cursor:
  ``:pN`` named binds rendered from the neutral ``?`` template, the neutral
  trailing ``LIMIT ?`` rendered as ``FETCH FIRST :pN ROWS ONLY`` (the page size
  stays a bound parameter; ``ROWNUM`` is never used because Oracle applies it
  before ``ORDER BY``), row values materialized through the shared Oracle row
  helpers, and the row-lock fence.
* :class:`OracleAgentIdentityRepository` — the repository class the
  :class:`~mnemos.persistence.oracle.OracleBackend` facade wires, with the
  handle-less call scope (one pooled connection inside one transaction that is
  committed when the call returns and rolled back when it raises) and the
  ORA-00001 duplicate classification of the first-creation insert and of the
  nonce first-use claim.

The write fence. Oracle's READ COMMITTED isolation does not serialize writers,
and a primary key fences only the single row it names, never a ``COUNT``: two
sessions can both count "one below the cap" and both insert. So every
cap-checked critical section (the per-principal active cap, the store identity
ceiling, the nonce budgets and global ceiling, the revoke critical section)
first locks one pre-seeded row of ``agent_identity_fences`` with
``SELECT ... FOR UPDATE WAIT n`` and holds it until the transaction ends. The
count and the insert it guards then run inside that lock. The fence rows come
from ``migrations_oracle/0085_agent_identities.sql``; a missing row is a typed
store error, never a silently unfenced section. A lock wait that exceeds the
bound surfaces as the driver's own error (ORA-30006) and is not swallowed.

The Db2 rendering of the same seam lives in
:mod:`mnemos.persistence.db2_agent_identity`.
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

#: The neutral first-creation INSERT template. The markers are plain repeated
#: ``?`` — the one placeholder form the shared repository emits and the ops
#: seam renders — never indexed spellings like ``?0``/``?1``: Oracle has no
#: indexed marker style, and an indexed spelling would bind into no column at
#: all. The statement is derived from ``IDENTITY_COLUMNS`` so the column list
#: and the marker count can never drift apart.
_INSERT_FIRST_SQL = (
    f"INSERT INTO {IDENTITY_TABLE} ({', '.join(_INSERT_COLUMNS)}) VALUES ({', '.join('?' for _ in _INSERT_COLUMNS)})"
)

#: How long a session waits for a fence row another transaction holds, in
#: seconds. A constant of this module, spliced into the statement text as a
#: literal integer (``FOR UPDATE WAIT`` accepts no bind marker); it is never a
#: caller value.
FENCE_WAIT_SECONDS = 30


def _fence_lock_sql() -> str:
    """The fence row lock statement; the wait is read from ``FENCE_WAIT_SECONDS`` at call time."""
    return f"SELECT fence_id FROM {FENCE_TABLE} WHERE fence_id = ? FOR UPDATE WAIT {FENCE_WAIT_SECONDS}"


class OracleAgentIdentityOps:
    """The Oracle rendering of the ops seam.

    ``oracledb`` async cursors bind ``:name`` markers through a mapping, and
    the fetch helpers materialize LOBs and ``DECIMAL`` values through the
    shared Oracle row helpers — the same helpers every Oracle repository in
    this package uses, so the row shape the shared repository reads is the
    shape every other Oracle surface produces.

    Every statement runs on the caller's connection, so the whole operation is
    inside the transaction the caller opened.
    """

    dialect = "oracle"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    async def _cursor(self) -> Any:
        return await _call(self.conn.cursor)

    @staticmethod
    def render(sql: str, params: tuple[Any, ...]) -> tuple[str, dict[str, Any]]:
        """Render the neutral statement with ``?`` markers for Oracle.

        The neutral trailing ``LIMIT ?`` becomes ``FETCH FIRST ? ROWS ONLY``
        first; then every ``?`` is replaced by the synthetic ``:pN`` marker (in
        order) and the positional bind mapping is returned. The replacement is
        positional by construction, so the statement text and the parameter
        mapping are derived from one definition, and a marker count that does
        not equal the parameter count is refused instead of binding the wrong
        values.
        """
        pieces = rewrite_trailing_limit(sql).split("?")
        if len(pieces) - 1 != len(params):
            raise ValueError(f"statement has {len(pieces) - 1} markers but {len(params)} parameters")
        out = pieces[0]
        binds: dict[str, Any] = {}
        for index, piece in enumerate(pieces[1:]):
            out += f":p{index}" + piece
            binds[f"p{index}"] = params[index]
        return out, binds

    async def execute(self, sql: str, *params: Any) -> int:
        cursor = await self._cursor()
        try:
            statement, binds = self.render(sql, params)
            await _call(cursor.execute, statement, binds)
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            await _call(cursor.close)

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        cursor = await self._cursor()
        try:
            statement, binds = self.render(sql, params)
            await _call(cursor.execute, statement, binds)
            row = await _call(cursor.fetchone)
            return await _row_to_dict(cursor, row)
        finally:
            await _call(cursor.close)

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        cursor = await self._cursor()
        try:
            statement, binds = self.render(sql, params)
            await _call(cursor.execute, statement, binds)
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

        ``SELECT ... FOR UPDATE WAIT n`` takes the row lock and keeps it for
        the transaction (Oracle releases it only at commit or rollback). A row
        that is not there means the migration did not seed it, which is a
        store defect and refuses the call.
        """
        try:
            row = await self.fetchone(_fence_lock_sql(), slot)
        except Exception as exc:  # noqa: BLE001 - classified; every other error is re-raised untouched
            if is_fence_lock_wait_failure(exc):
                raise AgentIdentityConflict(
                    f"the agent identity fence {slot} could not be locked in time; retry the request"
                ) from exc
            raise
        if row is None:
            raise AgentIdentityError(f"fence row {slot} is missing; apply migration 0085_agent_identities")


class OracleAgentIdentityRepository(AgentIdentitySqlRepository):
    """Oracle rendering of the agent-identity and replay-nonce contract.

    The semantics live in :mod:`mnemos.persistence.agent_identity_sql`; this
    class supplies the dialect: ``:pN`` binds, ``FETCH FIRST ? ROWS ONLY`` page
    caps, ``DECIMAL`` row values materialized through the shared Oracle row
    helpers, ORA-00001 as the duplicate classification of the first-creation
    insert and the nonce claim, and the fence-row write fence. The tables come
    from ``migrations_oracle/0085_agent_identities.sql``.

    Every statement runs on the caller's transaction. The duplicate-id race and
    the nonce replay race are decided by the primary keys; the count ceilings
    are decided inside the fence-row lock (see the module docstring).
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
        # The facade builds with defaults; a test arm may pass explicit bounds
        # so every contract case runs against the same small bound on every
        # engine. ``None`` means "use the shared default".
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
        return OracleAgentIdentityOps(conn)

    async def _write_fence(self, ops: Any, key: str) -> None:
        """Lock the fence row ``key`` maps to, for the rest of the transaction."""
        await ops.lock_fence(fence_slot(key))

    @contextlib.asynccontextmanager
    async def _call_scope(self) -> Any:
        """Open one pooled connection inside one transaction and yield its ops.

        A handle-less call acquires a connection from the pool, runs inside one
        transaction on it, and ends it: COMMIT when the call returns, ROLLBACK
        when it raises (any exception, cancellation included). The explicit
        transaction is what keeps the fence lock, the cap count and the insert
        one atomic unit. A rollback that itself fails is logged and never
        replaces the error that caused it; a commit that fails is rolled back
        and raised. The connection always goes back to the pool.
        """
        async with PoolConnectionHandle(self._pool) as handle:
            conn = handle.conn
            tx = await self._begin(conn)
            try:
                yield OracleAgentIdentityOps(conn)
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
        from mnemos.persistence.oracle import _OracleTransaction

        return _OracleTransaction(conn)

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        """First-creation write; ORA-00001 decides the conflict.

        A plain ``INSERT`` into ``agent_identities``: the ``agent_id`` primary
        key is the fence for the duplicate-id race, and the duplicate-key
        violation (ORA-00001) is the engine's answer that the id is already
        enrolled. It is classified through the shared Oracle/Db2 duplicate
        predicate; every other driver error surfaces untouched.
        """
        try:
            rowcount = await ops.execute(_INSERT_FIRST_SQL, *(params[column] for column in _INSERT_COLUMNS))
        except Exception as exc:  # noqa: BLE001 - re-raised unless it is the duplicate key
            if _is_unique_violation(exc):
                return False
            raise
        return rowcount > 0

    async def _insert_nonce(self, ops: Any, params: dict[str, Any]) -> bool:
        """Nonce first-use claim; ORA-00001 decides the replay.

        A plain ``INSERT`` into ``agent_identity_nonces``: the
        ``(agent_id, nonce)`` primary key is the fence, and ORA-00001 is the
        engine's answer that the nonce was already claimed. A duplicate key
        reads as a replay and is never a failure of the request; every other
        driver error surfaces untouched.
        """
        try:
            rowcount = await ops.execute(
                "INSERT INTO " + NONCE_TABLE + " (agent_id, nonce, first_seen_at, expires_at) VALUES (?, ?, ?, ?)",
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
