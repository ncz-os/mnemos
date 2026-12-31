"""Transaction-scoped mutual exclusion on memory identities.

An import, a deletion and a deletion-record restore that name the same memory
id must not interleave: each one reads state the others write. They take the
lock for every id they act on before the first statement that depends on that
state, and hold it until their transaction ends.

Ids are hashed onto a fixed number of stripes so the cost is bounded whatever
the size of the batch. Stripes are always taken in ascending order.

* PostgreSQL: ``pg_advisory_xact_lock`` per stripe.
* SQLite: nothing to do. A write transaction is ``BEGIN IMMEDIATE`` and there
  is one writer.
* MySQL, MariaDB, Oracle, Db2: one row per stripe in
  ``memory_identity_locks``, locked by an update. The table is created and
  seeded when the backend opens.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from typing import Any

STRIPE_COUNT = 128

#: First key of the two-key PostgreSQL advisory lock; the second is the stripe.
_PG_LOCK_CLASS = 0x4D4E4944  # "MNID"

LOCK_TABLE = "memory_identity_locks"

MYSQL_LOCK_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS memory_identity_locks ("
    "stripe INT NOT NULL PRIMARY KEY, holds BIGINT NOT NULL DEFAULT 0) "
    "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
)
_MYSQL_SEED = "INSERT IGNORE INTO memory_identity_locks (stripe, holds) VALUES " + ", ".join(
    f"({stripe}, 0)" for stripe in range(STRIPE_COUNT)
)
ORACLE_LOCK_SCHEMA = (
    "CREATE TABLE memory_identity_locks ("
    "stripe NUMBER(10) NOT NULL, holds NUMBER(19) DEFAULT 0 NOT NULL, "
    "CONSTRAINT memory_identity_locks_pk PRIMARY KEY (stripe))"
)
DB2_LOCK_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS memory_identity_locks ("
    "stripe INTEGER NOT NULL, holds BIGINT NOT NULL DEFAULT 0, "
    "CONSTRAINT memory_identity_locks_pk PRIMARY KEY (stripe))"
)


def identity_stripe(memory_id: Any) -> int:
    digest = hashlib.sha256(str(memory_id).encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") % STRIPE_COUNT


def concept_copy_key(derived_id: str) -> str:
    """The 16 digits of an owner-scoped concept id carried by an aliased copy."""
    return derived_id[8:24]


def shared_identities(memory_id: Any) -> tuple[str, ...]:
    """``memory_id`` and the identities it shares with other ids.

    A derived id (``mem_mif_<concept>[_<record key>...]``) also holds its
    concept and its record key, so a deletion, a deletion-record restore and an
    import of any copy of either one exclude each other.
    """
    text = str(memory_id)
    if not text.startswith("mem_mif_"):
        return (text,)
    found = [text, text[:40]]
    if len(text) >= 40:
        found.append(f"concept:{concept_copy_key(text)}")
    # A public concept with a distinct canonical name carries its second
    # concept key after "_u". Ordinary record keys use hexadecimal digits.
    if len(text) >= 58 and text[40:42] == "_u":
        found.append(f"concept:{text[42:58]}")
    elif len(text) >= 57 and text[40] == "_":
        found.append(f"record:{text[41:53]}")
    return tuple(found)


def identity_stripes(memory_ids: Iterable[Any] | None) -> list[int]:
    """Ascending stripes covering ``memory_ids``; every stripe for ``None``."""
    if memory_ids is None:
        return list(range(STRIPE_COUNT))
    return sorted(
        {identity_stripe(name) for item in memory_ids if item is not None for name in shared_identities(item)}
    )


#: One round trip; the stripes arrive sorted, so every caller takes them in
#: the same order.
_PG_LOCK_STRIPES = "SELECT pg_advisory_xact_lock($1::int, stripe) FROM unnest($2::int[]) AS stripe ORDER BY stripe"


async def lock_memory_identities(tx: Any, memory_ids: Iterable[Any] | None, *, dialect: str | None = None) -> None:
    """Hold the identity lock for ``memory_ids`` until ``tx`` ends.

    ``None`` takes every stripe, for an operation whose targets are chosen by
    a query and are not known up front.
    """
    from mnemos.persistence.worker_lifecycle import _Ops, transaction_dialect

    stripes = identity_stripes(memory_ids)
    if not stripes:
        return
    dialect = dialect or transaction_dialect(tx)
    if dialect == "sqlite":
        return
    if dialect == "postgres":
        await tx.conn.execute(_PG_LOCK_STRIPES, _PG_LOCK_CLASS, stripes)
        return
    ops = _Ops(tx, dialect)
    missing = RuntimeError(
        "memory_identity_locks has no row for a stripe; the backend must be opened "
        "(schema ensured) before imports or deletions run"
    )
    if dialect in {"mysql", "oracle"}:
        # A locking read leaves the rows unchanged, so a transaction that
        # already holds a read view can still take the lock afterwards.
        marks = ", ".join("?" for _ in stripes)
        rows = await ops.fetchall(
            f"SELECT stripe FROM memory_identity_locks WHERE stripe IN ({marks}) ORDER BY stripe FOR UPDATE", *stripes
        )
        if len(rows) != len(stripes):
            raise missing
        return
    for stripe in stripes:
        if not await ops.execute("UPDATE memory_identity_locks SET holds = holds + 1 WHERE stripe = ?", stripe):
            raise missing


async def lock_all_identities_on_postgres(conn: Any) -> None:
    """Every stripe, for code that holds a bare PostgreSQL connection."""
    await conn.execute(_PG_LOCK_STRIPES, _PG_LOCK_CLASS, list(range(STRIPE_COUNT)))


def _row_count(row: Any) -> int:
    """The count a ``SELECT COUNT(*)`` row carries; 0 when it cannot be read, so the caller seeds."""
    try:
        value = next(iter(row.values())) if isinstance(row, dict) else row[0]
        return int(value or 0)
    except (TypeError, ValueError, IndexError, KeyError, StopIteration):
        return 0


def _is_duplicate_key(exc: Exception) -> bool:
    code = getattr(exc, "code", None)
    args = getattr(exc, "args", ()) or ()
    first = args[0] if args else None
    full_code = str(getattr(first, "full_code", "") or "")
    text = str(exc)
    return (
        code in {1, -803}
        or first == 1062
        or full_code == "ORA-00001"
        or "ORA-00001" in text
        or "SQL0803N" in text
        or "Duplicate entry" in text
    )


def _table_already_exists(exc: Exception) -> bool:
    # The drivers report the server code in different places; the message
    # carries it on all of them.
    text = str(exc)
    return "ORA-00955" in text or "SQL0601N" in text


async def ensure_mysql_identity_lock_schema(conn: Any) -> None:
    """Create and seed the stripe table on a MySQL-family connection."""
    async with conn.cursor() as cursor:
        await cursor.execute(MYSQL_LOCK_SCHEMA)
        await cursor.execute("SELECT COUNT(*) FROM memory_identity_locks")
        rows = await cursor.fetchall()
        if _row_count(rows[0] if rows else None) < STRIPE_COUNT:
            await cursor.execute(_MYSQL_SEED)


async def ensure_dbapi_identity_lock_schema(pool: Any, *, dialect: str) -> None:
    """Create and seed the stripe table on Oracle or Db2."""
    from mnemos.persistence.pinakes_lock import _call, _is_benign_lock_table_error

    schema = ORACLE_LOCK_SCHEMA if dialect == "oracle" else DB2_LOCK_SCHEMA
    marker = ":1" if dialect == "oracle" else "?"
    async with pool.acquire() as conn:
        cursor = await _call(conn.cursor)
        try:
            try:
                await _call(cursor.execute, schema)
            except Exception as exc:  # noqa: BLE001
                if not (_is_benign_lock_table_error(exc) or _table_already_exists(exc)):
                    raise
            await _call(conn.commit)
            await _call(cursor.execute, "SELECT COUNT(*) FROM memory_identity_locks")
            row = await _call(cursor.fetchone)
            if _row_count(row) < STRIPE_COUNT:
                for stripe in range(STRIPE_COUNT):
                    try:
                        await _call(
                            cursor.execute,
                            f"INSERT INTO memory_identity_locks (stripe, holds) VALUES ({marker}, 0)",
                            (stripe,),
                        )
                    except Exception as exc:  # noqa: BLE001 - seeded by another opener
                        if not _is_duplicate_key(exc):
                            raise
            await _call(conn.commit)
        finally:
            await _call(cursor.close)


__all__ = [
    "STRIPE_COUNT",
    "ensure_dbapi_identity_lock_schema",
    "ensure_mysql_identity_lock_schema",
    "identity_stripe",
    "identity_stripes",
    "lock_all_identities_on_postgres",
    "lock_memory_identities",
]
