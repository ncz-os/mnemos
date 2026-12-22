"""Dialect-aware ops seams and SQL templates for the schedule store.

One canonical ``?``-marker template per statement is rendered through the
engine's own ops seam: SQLite and PostgreSQL run here
(``PostgresScheduleOps`` renders ``?`` to asyncpg's ``$n`` markers),
Oracle and Db2 render from ``mnemos/persistence/schedule_oracle.py``,
and MySQL/MariaDB render from ``mnemos/persistence/mysql.py``. Every
statement carries its placeholders as BOUND parameters; table names and
column lists are module constants, never runtime values.
"""

from __future__ import annotations

from typing import Any

from mnemos.persistence.schedule_store import (
    SCHEDULE_AUDIT_TABLE,
    SCHEDULE_CLAIMS_TABLE,
    SCHEDULE_HISTORY_TABLE,
    SCHEDULE_TOKENS_TABLE,
)

#: Canonical UTC-text column widths per engine DDL (instant columns are
#: VARCHAR(27)/TEXT storing ``YYYY-MM-DDTHH:MM:SS.ffffffZ``), used by the
#: per-engine width guards in ``schedule_store``/``schedule_oracle``.
INSTANT_MAX_CHARS = 27
KEY_MAX_CHARS = 128
NAMESPACE_MAX_CHARS = 128
OWNER_MAX_CHARS = 128
REASON_MAX_CHARS = 256


class SqliteScheduleOps:
    """The SQLite rendering: ``?`` markers, rowcount after execute."""

    dialect = "sqlite"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    async def execute(self, sql: str, *params: Any) -> int:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return max(0, int(getattr(cursor, "rowcount", 0) or 0))
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                result = close()
                if result is not None and hasattr(result, "__await__"):
                    await result

    async def fetchone(self, sql: str, *params: Any) -> dict[str, Any] | None:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return await cursor.fetchone()
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                result = close()
                if result is not None and hasattr(result, "__await__"):
                    await result

    async def fetchall(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        cursor = await self.conn.execute(sql, tuple(params))
        try:
            return list(await cursor.fetchall())
        finally:
            close = getattr(cursor, "close", None)
            if close is not None:
                result = close()
                if result is not None and hasattr(result, "__await__"):
                    await result

    async def scalar(self, sql: str, *params: Any) -> Any:
        row = await self.fetchone(sql, *params)
        return next(iter(row.values()), None) if row else None


class PostgresScheduleOps(SqliteScheduleOps):
    """The PostgreSQL rendering: asyncpg ``$n`` markers and command tags."""

    dialect = "postgres"

    def __init__(self, conn: Any) -> None:
        self.conn = conn

    @staticmethod
    def render(sql: str) -> str:
        from mnemos.persistence.source_intake_sql import PostgresSourceIntakeOps

        return PostgresSourceIntakeOps.render(sql)

    async def execute(self, sql: str, *params: Any) -> int:
        from mnemos.persistence.source_intake_sql import _command_tag_row_count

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
        return next(iter(row.values()), None) if row else None


#: Conflict-safe first inserts (SQLite ``INSERT OR IGNORE``). One
#: placeholder per column; the caller passes the columns in the template's
#: own order.
INSERT_FIRST_SQL = {
    SCHEDULE_HISTORY_TABLE: f"INSERT OR IGNORE INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures) VALUES (?, ?, ?)",
    SCHEDULE_TOKENS_TABLE: f"INSERT OR IGNORE INTO {SCHEDULE_TOKENS_TABLE}" " (ledger_day, tokens_used) VALUES (?, ?)",
    SCHEDULE_CLAIMS_TABLE: f"INSERT OR IGNORE INTO {SCHEDULE_CLAIMS_TABLE}"
    " (due_window_key, schedule_key, namespace, owner, fencing_token, lease_expires_at, claimed_at)"
    " VALUES (?, ?, ?, ?, ?, ?, ?)",
    SCHEDULE_AUDIT_TABLE: f"INSERT OR IGNORE INTO {SCHEDULE_AUDIT_TABLE}"
    " (operation_id, decision, schedule_key, namespace, reason, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
}

#: Atomic upserts (SQLite + PostgreSQL via ``?`` rendering). SQLite has no
#: ``VALUES(col)`` row-reference, so it exposes the conflicting row through
#: ``excluded``; PostgreSQL supports both spellings. Every right-hand
#: reference to the existing row is QUALIFIED with the table name so the
#: increment is never ambiguous, whatever scope rules apply to
#: ``excluded``/row aliases.
#:
#: ``UPSERT_RUN_SQL`` has exactly four placeholders in order: schedule_key,
#: last_run_at, initial failure count (0 on success, 1 on failure), and one
#: bound CASE flag (1 resets to 0, 0 increments by 1).
UPSERT_TOKENS_SQL = (
    f"INSERT INTO {SCHEDULE_TOKENS_TABLE} (ledger_day, tokens_used) VALUES (?, ?)"
    f" ON CONFLICT(ledger_day) DO UPDATE SET tokens_used = {SCHEDULE_TOKENS_TABLE}.tokens_used + ?"
)

UPSERT_RUN_SQL = (
    f"INSERT INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures)"
    " VALUES (?, ?, ?)"
    " ON CONFLICT(schedule_key) DO UPDATE SET"
    " last_run_at = excluded.last_run_at,"
    f" consecutive_failures = CASE WHEN ? = 1 THEN 0 ELSE {SCHEDULE_HISTORY_TABLE}.consecutive_failures + 1 END"
)

#: The same upserts in explicit asyncpg ``$n`` form. PostgreSQL accepts
#: ``$n`` markers directly, so the repository never renders through
#: ``?`` for these two statements and each marker keeps its own index.
#: Placeholder order matches the ``?`` templates above.
UPSERT_TOKENS_SQL_PG = (
    f"INSERT INTO {SCHEDULE_TOKENS_TABLE} (ledger_day, tokens_used) VALUES ($1, $2)"
    f" ON CONFLICT(ledger_day) DO UPDATE SET tokens_used = {SCHEDULE_TOKENS_TABLE}.tokens_used + $3"
)

UPSERT_RUN_SQL_PG = (
    f"INSERT INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures)"
    " VALUES ($1, $2, $3)"
    " ON CONFLICT(schedule_key) DO UPDATE SET"
    " last_run_at = excluded.last_run_at,"
    f" consecutive_failures = CASE WHEN $4::int = 1 THEN 0 ELSE {SCHEDULE_HISTORY_TABLE}.consecutive_failures + 1 END"
)

#: MySQL and MariaDB share ON DUPLICATE KEY UPDATE. Bind the incoming
#: values again in the update clause so both engines use the same SQL.
UPSERT_TOKENS_SQL_MYSQL = (
    f"INSERT INTO {SCHEDULE_TOKENS_TABLE} (ledger_day, tokens_used) VALUES (?, ?)"
    f" ON DUPLICATE KEY UPDATE tokens_used = {SCHEDULE_TOKENS_TABLE}.tokens_used + ?"
)

UPSERT_RUN_SQL_MYSQL = (
    f"INSERT INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures)"
    " VALUES (?, ?, ?)"
    " ON DUPLICATE KEY UPDATE"
    " last_run_at = ?,"
    " consecutive_failures = CASE WHEN ? = 1 THEN 0"
    f" ELSE {SCHEDULE_HISTORY_TABLE}.consecutive_failures + 1 END"
)

#: Atomic upserts (Oracle 23ai / Db2 12.1) as MERGE statements with a
#: one-row source (``dual`` on Oracle, a VALUES constructor on Db2).
#: Every bound value is declared as a typed column of the source row and
#: referenced through the ``s`` alias — a literal inside ``CASE WHEN``
#: would bind the wrong placeholder. The MERGE target is aliased (``t``)
#: and every right-hand reference is qualified: ``s`` for the source row,
#: ``t`` for the existing row.
#:
#: ``UPSERT_*_ORACLE`` / ``UPSERT_*_DB2`` run templates have exactly four
#: placeholders in order: schedule_key, last_run_at, initial failure count,
#: and one bound CASE flag.
UPSERT_TOKENS_SQL_ORACLE = (
    f"MERGE INTO {SCHEDULE_TOKENS_TABLE} t"
    " USING (SELECT CAST(? AS VARCHAR2(27)) AS ledger_day,"
    " CAST(? AS NUMBER(19, 0)) AS tokens_used FROM dual) s"
    " ON (t.ledger_day = s.ledger_day)"
    " WHEN MATCHED THEN UPDATE SET t.tokens_used = t.tokens_used + ?"
    " WHEN NOT MATCHED THEN INSERT (ledger_day, tokens_used) VALUES (s.ledger_day, s.tokens_used)"
)

UPSERT_RUN_SQL_ORACLE = (
    f"MERGE INTO {SCHEDULE_HISTORY_TABLE} t"
    " USING (SELECT CAST(? AS VARCHAR2(128)) AS schedule_key,"
    " CAST(? AS VARCHAR2(27)) AS last_run_at,"
    " CAST(? AS NUMBER(19, 0)) AS ok_flag FROM dual) s"
    " ON (t.schedule_key = s.schedule_key)"
    " WHEN MATCHED THEN UPDATE SET"
    " t.last_run_at = s.last_run_at,"
    " t.consecutive_failures = CASE WHEN s.ok_flag = 1 THEN 0 ELSE t.consecutive_failures + 1 END"
    " WHEN NOT MATCHED THEN INSERT (schedule_key, last_run_at, consecutive_failures)"
    " VALUES (s.schedule_key, s.last_run_at, ?)"
)

UPSERT_TOKENS_SQL_DB2 = (
    f"MERGE INTO {SCHEDULE_TOKENS_TABLE} t"
    " USING (VALUES (CAST(? AS VARCHAR(27)), CAST(? AS BIGINT))) s(ledger_day, tokens_used)"
    " ON t.ledger_day = s.ledger_day"
    " WHEN MATCHED THEN UPDATE SET t.tokens_used = t.tokens_used + ?"
    " WHEN NOT MATCHED THEN INSERT (ledger_day, tokens_used) VALUES (s.ledger_day, s.tokens_used)"
)

UPSERT_RUN_SQL_DB2 = (
    f"MERGE INTO {SCHEDULE_HISTORY_TABLE} t"
    " USING (VALUES (CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(27)), CAST(? AS INTEGER)))"
    " s(schedule_key, last_run_at, ok_flag)"
    " ON t.schedule_key = s.schedule_key"
    " WHEN MATCHED THEN UPDATE SET"
    " t.last_run_at = s.last_run_at,"
    " t.consecutive_failures = CASE WHEN s.ok_flag = 1 THEN 0 ELSE t.consecutive_failures + 1 END"
    " WHEN NOT MATCHED THEN INSERT (schedule_key, last_run_at, consecutive_failures)"
    " VALUES (s.schedule_key, s.last_run_at, ?)"
)

#: PostgreSQL conflict-safe first inserts (``ON CONFLICT DO NOTHING``;
#: asyncpg reports the conflict as ``INSERT 0 0``).
INSERT_FIRST_SQL_PG = {
    SCHEDULE_HISTORY_TABLE: f"INSERT INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures) VALUES ($1, $2, $3)"
    " ON CONFLICT (schedule_key) DO NOTHING",
    SCHEDULE_TOKENS_TABLE: f"INSERT INTO {SCHEDULE_TOKENS_TABLE}"
    " (ledger_day, tokens_used) VALUES ($1, $2)"
    " ON CONFLICT (ledger_day) DO NOTHING",
    SCHEDULE_CLAIMS_TABLE: f"INSERT INTO {SCHEDULE_CLAIMS_TABLE}"
    " (due_window_key, schedule_key, namespace, owner, fencing_token, lease_expires_at, claimed_at)"
    " VALUES ($1, $2, $3, $4, $5, $6, $7)"
    " ON CONFLICT (due_window_key) DO NOTHING",
    SCHEDULE_AUDIT_TABLE: f"INSERT INTO {SCHEDULE_AUDIT_TABLE}"
    " (operation_id, decision, schedule_key, namespace, reason, recorded_at)"
    " VALUES ($1, $2, $3, $4, $5, $6)"
    " ON CONFLICT (operation_id) DO NOTHING",
}

#: Plain inserts for engines whose repositories handle duplicate-key errors.
INSERT_FIRST_SQL_STRICT = {
    SCHEDULE_HISTORY_TABLE: f"INSERT INTO {SCHEDULE_HISTORY_TABLE}"
    " (schedule_key, last_run_at, consecutive_failures) VALUES (?, ?, ?)",
    SCHEDULE_TOKENS_TABLE: f"INSERT INTO {SCHEDULE_TOKENS_TABLE}" " (ledger_day, tokens_used) VALUES (?, ?)",
    SCHEDULE_CLAIMS_TABLE: f"INSERT INTO {SCHEDULE_CLAIMS_TABLE}"
    " (due_window_key, schedule_key, namespace, owner, fencing_token, lease_expires_at, claimed_at)"
    " VALUES (?, ?, ?, ?, ?, ?, ?)",
    SCHEDULE_AUDIT_TABLE: f"INSERT INTO {SCHEDULE_AUDIT_TABLE}"
    " (operation_id, decision, schedule_key, namespace, reason, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
}
