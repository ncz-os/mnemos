"""Oracle and Db2 renderings of the schedule-store repository."""

from __future__ import annotations

import contextlib
import re
from typing import Any

from mnemos.persistence.base import Transaction
from mnemos.persistence.duplicate_errors import is_oracle_db2_unique_violation
from mnemos.persistence.oracle_helpers import _call, _row_to_dict
from mnemos.persistence.schedule_store import (
    SCHEDULE_AUDIT_TABLE,
    SCHEDULE_CLAIMS_TABLE,
    SCHEDULE_HISTORY_TABLE,
    SCHEDULE_TOKENS_TABLE,
    SqlScheduleStoreRepository,
    ScheduleStoreError,
)

#: The Oracle/Db2 column bounds: VARCHAR2(128) text columns and
#: VARCHAR2(27) instants in the canonical UTC form.
_ORACLE_TEXT_MAX = 128
_ORACLE_INSTANT_MAX = 27


class OracleScheduleOps:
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


class OracleScheduleStoreRepository(SqlScheduleStoreRepository):
    """Oracle SQL implementation; duplicates are decided by unique indexes."""

    def __init__(self, pool: Any, **bounds: int) -> None:
        super().__init__(**bounds)
        self._pool = pool

    def _ops(self, tx: Transaction) -> OracleScheduleOps:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise ScheduleStoreError("the schedule store needs an open transaction")
        return OracleScheduleOps(conn)

    @contextlib.asynccontextmanager
    async def _call_scope(self):
        if self._pool is None:
            raise ScheduleStoreError("the schedule store has no pool")
        async with self._pool.acquire() as conn:
            try:
                yield OracleScheduleOps(conn)
            except BaseException:
                await _call(conn.rollback)
                raise
            else:
                await _call(conn.commit)

    def _assert_widths(
        self,
        *,
        schedule_key: str | None = None,
        namespace: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
        due_window_key: str | None = None,
        operation_id: str | None = None,
        instant: str | None = None,
        instant_claim_instants: tuple[str | None, ...] = (),
    ) -> None:
        """Refuse text wider than one engine's column bound (ValueError,
        never echoing the value). The Oracle/Db2 DDL is narrower than the
        canonical contract limits (``VARCHAR2(128)`` text columns,
        ``VARCHAR2(27)`` instants), so every write path calls this before
        SQL."""
        for name, value, limit in (
            ("schedule_key", schedule_key, _ORACLE_TEXT_MAX),
            ("due_window_key", due_window_key, _ORACLE_TEXT_MAX),
            ("operation_id", operation_id, _ORACLE_TEXT_MAX),
            ("namespace", namespace, _ORACLE_TEXT_MAX),
            ("owner", owner, _ORACLE_TEXT_MAX),
            ("reason", reason, 256),
            ("instant", instant, _ORACLE_INSTANT_MAX),
            *[(f"instant[{index}]", value, _ORACLE_INSTANT_MAX) for index, value in enumerate(instant_claim_instants)],
        ):
            if isinstance(value, str) and len(value) > limit:
                raise ValueError(f"{name} must not exceed {limit} characters on this engine")

    async def _insert_first(self, ops: Any, params: dict[str, Any], *, table: str) -> bool:
        from mnemos.persistence.schedule_ops import INSERT_FIRST_SQL_STRICT

        columns = {
            SCHEDULE_HISTORY_TABLE: ("schedule_key", "last_run_at", "consecutive_failures"),
            SCHEDULE_TOKENS_TABLE: ("ledger_day", "tokens_used"),
            SCHEDULE_CLAIMS_TABLE: (
                "due_window_key",
                "schedule_key",
                "namespace",
                "owner",
                "fencing_token",
                "lease_expires_at",
                "claimed_at",
            ),
            SCHEDULE_AUDIT_TABLE: ("operation_id", "decision", "schedule_key", "namespace", "reason", "recorded_at"),
        }[table]
        self._assert_widths(
            schedule_key=params.get("schedule_key"),
            due_window_key=params.get("due_window_key"),
            operation_id=params.get("operation_id"),
            namespace=params.get("namespace"),
            owner=params.get("owner"),
            reason=params.get("reason"),
            instant=params.get("last_run_at"),
            instant_claim_instants=(params.get("lease_expires_at"), params.get("claimed_at")),
        )
        try:
            await ops.execute(INSERT_FIRST_SQL_STRICT[table], *(params[column] for column in columns))
            return True
        except Exception as exc:
            if is_oracle_db2_unique_violation(exc):
                return False
            raise

    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        """Atomic upsert using the Oracle MERGE statement."""
        from mnemos.persistence.schedule_ops import UPSERT_TOKENS_SQL_ORACLE

        self._assert_widths(instant=ledger_day)
        # Three parameters match the three placeholders: source day, source
        # tokens, and increment. The insert tail references the source alias.
        await ops.execute(UPSERT_TOKENS_SQL_ORACLE, ledger_day, tokens, tokens)

    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        """Atomic upsert using the Oracle MERGE statement."""
        from mnemos.persistence.schedule_ops import UPSERT_RUN_SQL_ORACLE

        self._assert_widths(schedule_key=schedule_key, instant=last_run_at)
        # Four parameters match the four placeholders in template order:
        # source key, source instant, initial failures, and the 1/0 CASE flag.
        initial_failures = 0 if ok else 1
        await ops.execute(
            UPSERT_RUN_SQL_ORACLE,
            schedule_key,
            last_run_at,
            initial_failures,
            self._ok_flag(ok),
        )


class Db2ScheduleStoreRepository(OracleScheduleStoreRepository):
    """Db2 native positional-bind rendering, sharing the contract logic."""

    def _ops(self, tx: Transaction) -> OracleScheduleOps:
        conn = getattr(tx, "conn", None)
        if conn is None:
            raise ScheduleStoreError("the schedule store needs an open transaction")
        return OracleScheduleOps(conn, db2=True)

    @contextlib.asynccontextmanager
    async def _call_scope(self):
        if self._pool is None:
            raise ScheduleStoreError("the schedule store has no pool")
        async with self._pool.acquire() as conn:
            try:
                yield OracleScheduleOps(conn, db2=True)
            except BaseException:
                await _call(conn.rollback)
                raise
            else:
                await _call(conn.commit)

    async def _upsert_tokens(self, ops: Any, ledger_day: str, tokens: int) -> None:
        """Atomic upsert using the Db2 MERGE INTO statement."""
        from mnemos.persistence.schedule_ops import UPSERT_TOKENS_SQL_DB2

        self._assert_widths(instant=ledger_day)
        # Three parameters match the three placeholders: source day, source
        # tokens, and increment. The insert tail references the source alias.
        await ops.execute(UPSERT_TOKENS_SQL_DB2, ledger_day, tokens, tokens)

    async def _upsert_run(self, ops: Any, schedule_key: str, last_run_at: str, ok: bool) -> None:
        """Atomic upsert using the Db2 MERGE INTO statement."""
        from mnemos.persistence.schedule_ops import UPSERT_RUN_SQL_DB2

        self._assert_widths(schedule_key=schedule_key, instant=last_run_at)
        # Four parameters match the four placeholders in template order:
        # source key, source instant, initial failures, and the 1/0 CASE flag.
        initial_failures = 0 if ok else 1
        await ops.execute(
            UPSERT_RUN_SQL_DB2,
            schedule_key,
            last_run_at,
            initial_failures,
            self._ok_flag(ok),
        )
