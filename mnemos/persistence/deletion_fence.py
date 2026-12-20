"""Non-memory deletion write fence (CROSS-T33) — storage adapter.

One implementation of :class:`~mnemos.persistence.base.DeletionFenceRepository`
serves all six shipped engines. The question it answers is "is there a deletion
request in flight that covers this (principal, namespace) scope?", and the
answer must come from the same scope the erasure sweeps use, or the fence and
the sweep disagree about which rows a confirmed deletion covers.

Why the scope is ``(target_user_id, target_namespace)`` and not an object id
----------------------------------------------------------------------------

A memory-id-shaped fence cannot express "this principal's whole namespace is
being erased": there is no object id to compare against until a row exists, and
the row we are trying to prevent is exactly that row. The deletion request's
own scope is the unit — ``target_user_id`` is the principal and a NULL/blank
``target_namespace`` means every namespace of that principal — which is also
exactly the scope ``deletion_ops``'s soft/hard-delete statements and
``worker_lifecycle._OWNER_TABLES`` erase with. Object scope is a refinement
(a tombstoned session is no longer a live object to append to), never the base.

Dialect handling
----------------

The statement is written once in the neutral ``?`` template and rendered per
engine by :class:`~mnemos.persistence.worker_lifecycle._Ops`: ``$N`` for
asyncpg, ``%s`` for the MySQL family, ``:N`` named binds for Oracle/Db2,
positional ``?`` for SQLite. Two constructs differ per engine:

* The row limiter. Oracle has no ``LIMIT`` at all (ORA-00933) and Db2 only
  accepts it under a compatibility vector, so both use
  ``FETCH FIRST 1 ROWS ONLY``; SQLite, PostgreSQL and the MySQL family use
  ``LIMIT 1``.
* The ``? IS NULL`` namespace marker, which carries the parameter's type
  context. ``_Ops.sql`` already renders it type-bearing on the engines that
  refuse an untyped marker (PostgreSQL: asyncpg raises
  ``IndeterminateDatatypeError`` on a parameter that appears only inside
  ``IS NULL``; Db2: SQL0418N) — ``?::text IS NULL`` and
  ``CAST(? AS VARCHAR(256)) IS NULL`` respectively. Oracle is the one engine
  ``_Ops.sql`` does not type (its renderer leaves the marker untouched), so
  this module splices ``CAST(? AS VARCHAR2(256)) IS NULL`` for it before
  rendering. The split is deliberate: the two casts live where each engine's
  renderer lives, and the dialect-rendering tests below pin the type context
  on every engine so a future renderer change cannot drop it silently.

The active statuses travel as bound values, so no status literal is ever
spliced into the statement text.

Two caller shapes, one transaction
----------------------------------

The read runs on the caller's transaction, which is what makes the fence usable
as the first statement of a write's own unit of work. Callers arrive either
through a backend facade (``async with backend.transactional() as tx``, whose
handle wraps the connection and exposes ``tx.conn``) or through a legacy raw
Postgres handle borrowed straight from the lifecycle pool wrapper
(``async with get_pool_manager().transactional() as conn``, whose object IS the
borrowed connection). ``_Ops`` always reads ``tx.conn``, so a bare connection
handle is wrapped in a thin holder before rendering rather than being handed to
``_Ops`` directly; both shapes then render ``$N`` binds against the same
PostgreSQL dialect. Every caller passes its own write transaction; a raw MySQL
or SQLite connection never reaches this repository.
"""

from __future__ import annotations

from typing import Any

from mnemos.persistence.base import (
    DELETION_FENCE_ACTIVE_STATUSES,
    DeletionFenceRepository,
    DeletionFenceUnavailable,
    Row,
    Transaction,
)
from mnemos.persistence.worker_lifecycle import _Ops, lock_deletion_scope, transaction_dialect

#: Backends whose row limiter is the SQL-standard clause. Oracle rejects
#: ``LIMIT`` outright and Db2 only accepts it under an instance-wide
#: compatibility vector a Db2 deployment is not obliged to enable.
_FETCH_FIRST_DIALECTS = frozenset({"oracle", "db2"})

#: Placeholder list for the ``status IN (...)`` predicate. Rendered per
#: dialect by ``_Ops.sql`` like every other marker.
_STATUS_MARKERS = ",".join("?" for _ in DELETION_FENCE_ACTIVE_STATUSES)


def _is_bare_handle(tx: Any) -> bool:
    """Return True when the caller passed a borrowed connection directly.

    The legacy PostgreSQL route paths yield ``PoolManager.transactional()``,
    whose context manager exposes the asyncpg connection itself (no ``conn``
    wrapper). Every backend transactional facade yields a wrapper with a
    ``conn`` attribute. Duck-typing this check (rather than checking
    ``isinstance(tx, (Connection, PoolConnectionProxy))``) covers proxies,
    connection test doubles, and raw handles without requiring driver-class
    imports.
    """
    return not hasattr(tx, "conn")


class _RawPostgresHandle:
    """Thin holder that gives a bare transaction handle the ``conn`` attribute.

    ``_Ops`` reads ``tx.conn`` from whatever transaction handle it is built
    with. Backend facades hand over a wrapper that already exposes it; the
    legacy PostgreSQL route paths hand over the borrowed connection itself.
    This holder makes that shape readable without teaching ``_Ops`` about
    driver connection types, so both shapes render identically.
    """

    __slots__ = ("conn",)

    def __init__(self, conn: Any):
        self.conn = conn


class DeletionFenceAdapter(DeletionFenceRepository):
    """Backend-neutral deletion-fence probe.

    Constructed per backend facade (it holds no connection and no pool); every
    method takes the caller's :class:`~mnemos.persistence.base.Transaction`.
    """

    async def active_for_scope(
        self,
        tx: Transaction,
        *,
        target_user_id: str,
        target_namespace: str | None,
    ) -> Row | None:
        # Legacy PostgreSQL handlers own their transaction through PoolManager,
        # which yields the borrowed connection directly instead of a wrapper.
        if _is_bare_handle(tx):
            in_tx = getattr(tx, "is_in_transaction", None)
            if in_tx is not None and not in_tx():
                raise RuntimeError("deletion fence requires an open transaction")
            ops = _Ops(_RawPostgresHandle(tx), "postgres")
        else:
            ops = _Ops(tx, transaction_dialect(tx))
        if not await lock_deletion_scope(ops, target_user_id):
            raise DeletionFenceUnavailable()
        scope_probe = target_namespace if target_namespace and target_namespace.strip() else None
        sql = (
            "SELECT id, status, soft_deleted_at, restore_by "
            "FROM deletion_requests "
            "WHERE target_user_id = ? "
            # A request scoped to the whole principal fences every namespace;
            # a NULL namespace in the row means "all namespaces", so the row
            # matches regardless of the scope being probed. A blank probe
            # namespace is normalised to NULL above, so a request that names
            # no real namespace fences the whole principal on every engine,
            # matching the sweep; a legacy whitespace-only stored namespace
            # counts the same way via TRIM.
            "AND (? IS NULL OR (target_namespace IS NULL OR TRIM(target_namespace) = '' "
            "OR target_namespace = ?)) "
            f"AND status IN ({_STATUS_MARKERS}) "
            "ORDER BY COALESCE(soft_deleted_at, confirmed_at) DESC "
        )
        if ops.dialect == "oracle":
            # Oracle is the one engine ``_Ops.sql`` leaves untyped: its
            # renderer does not splice a cast into ``? IS NULL`` the way the
            # PostgreSQL (``?::text``) and Db2 (``CAST(? AS VARCHAR(256))``)
            # branches do, so the type context for the namespace probe has to
            # be spliced here, before rendering. Without it Oracle raises
            # ORA-00932 / inconsistent datatypes on the bare marker.
            sql = sql.replace("? IS NULL", "CAST(? AS VARCHAR2(256)) IS NULL")
        sql += "FETCH FIRST 1 ROWS ONLY" if ops.dialect in _FETCH_FIRST_DIALECTS else "LIMIT 1"
        if ops.dialect == "mysql":
            # Use a current read after GET_LOCK even at REPEATABLE READ.
            sql += " LOCK IN SHARE MODE"
        params: tuple[Any, ...] = (
            target_user_id,
            scope_probe,
            scope_probe,
            *DELETION_FENCE_ACTIVE_STATUSES,
        )
        return await ops.fetchone(sql, *params)
