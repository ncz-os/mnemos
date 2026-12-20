"""Oracle and Db2 renderings of the source-intake repository."""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from typing import Any

from mnemos.persistence.base import SourceIntakeError, Transaction
from mnemos.persistence.duplicate_errors import is_oracle_db2_unique_violation
from mnemos.persistence.oracle_helpers import _call, _row_to_dict
from mnemos.persistence.source_intake_sql import SourceIntakeSqlRepository


class OracleSourceIntakeOps:
    def __init__(self, conn: Any, *, db2: bool = False) -> None:
        self.conn, self.db2 = conn, db2

    @staticmethod
    def _limit(sql: str) -> str:
        return re.sub(r"\s+LIMIT\s+\?$", " FETCH FIRST ? ROWS ONLY", sql, flags=re.I)

    async def _run(self, sql: str, params: tuple[Any, ...]) -> Any:
        sql = self._limit(sql)
        cursor = await _call(self.conn.cursor)
        try:
            if self.db2:
                await _call(cursor.execute, sql, tuple(int(v) if type(v) is bool else v for v in params))
            else:
                binds = {f"p{i}": (int(v) if type(v) is bool else v) for i, v in enumerate(params)}
                index = iter(range(len(params)))
                sql = re.sub(r"\?", lambda _: f":p{next(index)}", sql)
                # Build bind names in SQL order; no values are interpolated.
                names = re.findall(r":(p\d+)", sql)
                await _call(cursor.execute, sql, {name: binds[name] for name in names})
            return cursor
        except BaseException:
            await _call(cursor.close)
            raise

    async def execute(self, sql: str, *params: Any) -> int:
        cursor = await self._run(sql, params)
        try:
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            await _call(cursor.close)

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        cursor = await self._run(sql, params)
        try:
            return await _row_to_dict(cursor, await _call(cursor.fetchone))
        finally:
            await _call(cursor.close)

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        cursor = await self._run(sql, params)
        try:
            rows = await _call(cursor.fetchall)
            return [row for row in [await _row_to_dict(cursor, r) for r in rows] if row is not None]
        finally:
            await _call(cursor.close)

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return next(iter(row.values()), None) if row else None


class OracleSourceIntakeRepository(SourceIntakeSqlRepository):
    """Oracle SQL implementation; duplicates are decided by unique indexes."""

    def __init__(self, pool: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> OracleSourceIntakeOps:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise SourceIntakeError("the source intake repository needs an open transaction")
        return OracleSourceIntakeOps(conn)

    @asynccontextmanager
    async def _call_scope(self):
        if self._pool is None:
            raise SourceIntakeError("the source intake repository has no pool")
        async with self._pool.acquire() as conn:
            try:
                yield OracleSourceIntakeOps(conn)
            except BaseException:
                await _call(conn.rollback)
                raise
            else:
                await _call(conn.commit)

    async def _write_fence(self, ops: Any, key: str) -> None:
        # Lock the one table row matching this fence. This serializes count
        # checks and inserts across sessions without engine-specific lock APIs.
        await ops.fetchone("SELECT fence_key FROM intake_fences WHERE fence_key = ? FOR UPDATE", key)

    async def _insert_first(self, ops: Any, params: dict[str, Any]) -> bool:
        from mnemos.persistence.source_intake_sql import SOURCE_COLUMNS

        cols = ", ".join(SOURCE_COLUMNS)
        marks = ", ".join("?" for _ in SOURCE_COLUMNS)
        try:
            await ops.execute(
                f"INSERT INTO intake_sources ({cols}) VALUES ({marks})", *(params[c] for c in SOURCE_COLUMNS)
            )
            return True
        except Exception as exc:
            if is_oracle_db2_unique_violation(exc):
                return False
            raise

    async def _claim_hash(self, ops: Any, params: dict[str, Any]) -> bool:
        try:
            await ops.execute(
                "INSERT INTO intake_hashes (content_hash, memory_id, source_id, recorded_at, last_seen_at) VALUES (?, ?, ?, ?, ?)",
                params["content_hash"],
                params["memory_id"],
                params["source_id"],
                params["recorded_at"],
                params["last_seen_at"],
            )
            return True
        except Exception as exc:
            if not is_oracle_db2_unique_violation(exc):
                raise
            await ops.execute(
                "UPDATE intake_hashes SET last_seen_at = ? WHERE content_hash = ? AND last_seen_at < ?",
                params["last_seen_at"],
                params["content_hash"],
                params["last_seen_at"],
            )
            return False


class Db2SourceIntakeRepository(OracleSourceIntakeRepository):
    """Db2 native positional-bind rendering, sharing the contract logic."""

    def _ops(self, tx: Transaction) -> OracleSourceIntakeOps:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise SourceIntakeError("the source intake repository needs an open transaction")
        return OracleSourceIntakeOps(conn, db2=True)

    @asynccontextmanager
    async def _call_scope(self):
        if self._pool is None:
            raise SourceIntakeError("the source intake repository has no pool")
        async with self._pool.acquire() as conn:
            try:
                yield OracleSourceIntakeOps(conn, db2=True)
            except BaseException:
                await _call(conn.rollback)
                raise
            else:
                await _call(conn.commit)
