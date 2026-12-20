"""MySQL / MariaDB end of the stateful chat-session contract.

``MysqlSessionsRepository`` implements every operation of
``mnemos.persistence.base.SessionsRepository`` against the session tables
(``sessions``, ``session_messages``, ``session_memory_injections``) with the
dialect constraints of both engines:

* placeholders are positional ``%s`` — every caller value is bound, never
  formatted into the SQL text;
* identifiers are plain (no backtick quoting) so the same statements run on
  both MySQL and MariaDB;
* there is no ``RETURNING`` — inserted ids are allocated in Python, and an
  update that must report a miss uses the cursor's row count with a scoped
  existence check as the fallback (the MySQL/aiomysql driver reports
  affected-row counts, but not every release reports them identically, so a
  negative/unreported count is resolved explicitly rather than trusted);
* duplicate-key writes use ``INSERT ... ON DUPLICATE KEY UPDATE`` — never
  ``ON CONFLICT`` — and no statement assumes ``ADD COLUMN IF NOT EXISTS``.

MariaDB is wire-compatible with MySQL and the session SQL is identical on both
engines, so ``MariadbSessionsRepository`` inherits the class and only overrides
``backend_name``. Neither engine is exercised against a live server in CI; the
statement shapes and the behaviours they encode are asserted through a
recording transaction in ``tests/persistence/test_sessions_mysql.py``.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any

from mnemos.persistence.base import (
    Row,
    SessionNotFound,
    SessionsRepository,
    Transaction,
)


class MysqlSessionsRepository(SessionsRepository):
    """MySQL implementation of the stateful chat-session contract.

    The connection is reached through ``_mysql_tx``, the same guard every
    other MySQL repository uses, so an instance can be constructed without a
    pool (the backend owns one) and only needs a real transaction when an
    operation runs. Every read and delete is scoped by
    ``(session_id, user_id, namespace)`` so another namespace cannot read or
    delete a session.
    """

    backend_name = "mysql"

    # ── cursor helpers ──────────────────────────────────────────────────────

    @staticmethod
    async def _fetch_all(cursor: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        await cursor.execute(sql, tuple(params))
        rows = await cursor.fetchall()
        if not rows:
            return []
        columns = [column[0].lower() for column in cursor.description]
        return [dict(zip(columns, row)) for row in rows]

    @staticmethod
    async def _fetch_one(cursor: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        await cursor.execute(sql, tuple(params))
        row = await cursor.fetchone()
        if row is None:
            return None
        columns = [column[0].lower() for column in cursor.description]
        return dict(zip(columns, row))

    @staticmethod
    async def _fetch_val(cursor: Any, sql: str, params: Sequence[Any] = ()) -> Any:
        await cursor.execute(sql, tuple(params))
        row = await cursor.fetchone()
        if row is None:
            return None
        return row[0]

    # ── session lifecycle ───────────────────────────────────────────────────

    async def create_session(
        self,
        tx: Transaction,
        *,
        user_id: str,
        namespace: str,
        model: str,
        initial_context: str | None,
    ) -> Row:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        session_id = uuid.uuid4().hex
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO sessions (id, user_id, namespace, model, last_activity) VALUES (%s, %s, %s, %s, NOW(6))",
                (session_id, user_id, namespace, model),
            )
            if initial_context:
                # session_messages.id has no server default on the MySQL
                # family (Postgres/SQLite default it, Oracle binds it), so
                # bind a generated id exactly like add_message does.
                message_id = uuid.uuid4().hex
                await cursor.execute(
                    "INSERT INTO session_messages (id, session_id, role, content) VALUES (%s, %s, 'system', %s)",
                    (message_id, session_id, initial_context),
                )
            return await self._fetch_one(
                cursor,
                "SELECT id, created_at, model FROM sessions "
                "WHERE id = %s AND user_id = %s AND namespace = %s AND deleted_at IS NULL",
                (session_id, user_id, namespace),
            )

    async def get_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> Row | None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            return await self._fetch_one(
                cursor,
                "SELECT * FROM sessions WHERE id = %s AND user_id = %s AND namespace = %s AND deleted_at IS NULL",
                (session_id, user_id, namespace),
            )

    async def list_injected_memory_ids(self, tx: Transaction, session_id: str, limit: int = 10) -> list[str]:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            rows = await self._fetch_all(
                cursor,
                "SELECT memory_id FROM session_memory_injections "
                "WHERE session_id = %s AND deleted_at IS NULL "
                "GROUP BY memory_id ORDER BY MAX(injected_at) DESC LIMIT %s",
                (session_id, limit),
            )
        return [row["memory_id"] for row in rows]

    async def add_message(
        self,
        tx: Transaction,
        *,
        session_id: str,
        role: str,
        content: str,
        model: str | None = None,
        tokens_used: int | None = None,
        memories_injected: int | None = None,
    ) -> Any:
        from mnemos.persistence.mysql import _mysql_tx

        message_id = uuid.uuid4().hex
        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "INSERT INTO session_messages (id, session_id, role, content, model, tokens_used, memories_injected) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (message_id, session_id, role, content, model, tokens_used, memories_injected),
            )
        return message_id

    async def fetch_provider_history(self, tx: Transaction, session_id: str) -> list[Row]:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        # The SQLite reference tie-breaks on rowid; Postgres tie-breaks on id.
        # Here id is the insertion-ordered primary key of the table on both
        # engines, so it serves as the tie-break.
        async with conn.cursor() as cursor:
            return await self._fetch_all(
                cursor,
                """
                WITH first_system AS (
                    SELECT id, role, content, timestamp FROM session_messages
                    WHERE session_id = %s AND role = 'system' AND deleted_at IS NULL
                    ORDER BY timestamp ASC, id ASC LIMIT 1
                ), later_system AS (
                    SELECT s.id, s.role, s.content, s.timestamp FROM session_messages s
                    WHERE s.session_id = %s AND s.role = 'system' AND s.deleted_at IS NULL
                    AND s.id <> (SELECT id FROM first_system)
                    ORDER BY s.timestamp DESC, s.id DESC LIMIT 4
                ), pinned AS (
                    SELECT id, role, content, timestamp, 0 AS k FROM first_system
                    UNION ALL SELECT id, role, content, timestamp, 0 AS k FROM later_system
                ), recent AS (
                    SELECT id, role, content, timestamp, 1 AS k FROM session_messages
                    WHERE session_id = %s AND role <> 'system' AND deleted_at IS NULL
                    ORDER BY timestamp DESC, id DESC LIMIT 10
                )
                SELECT role, content FROM (
                    SELECT * FROM pinned UNION ALL SELECT * FROM recent
                ) all_msgs ORDER BY k, timestamp ASC, id ASC
                """,
                (session_id, session_id, session_id),
            )

    # ── scoped writes (injections and metrics) ──────────────────────────────

    # Fully static scoped-statement templates — one per scope combination
    # (none, user-only, namespace-only, both). Every caller value is bound
    # positionally; no caller value is ever formatted into the SQL text.
    _CHECK_SQLS: tuple[str, str, str, str] = (
        "SELECT 1 FROM sessions WHERE id = %s AND deleted_at IS NULL",
        "SELECT 1 FROM sessions WHERE id = %s AND deleted_at IS NULL AND user_id = %s",
        "SELECT 1 FROM sessions WHERE id = %s AND deleted_at IS NULL AND namespace = %s",
        "SELECT 1 FROM sessions WHERE id = %s AND deleted_at IS NULL AND user_id = %s AND namespace = %s",
    )
    _INJECT_SQLS: tuple[str, str, str, str] = (
        "INSERT INTO session_memory_injections (id, session_id, message_id, memory_id, relevance_score) "
        "SELECT %s, %s, %s, %s, %s FROM sessions WHERE id = %s AND deleted_at IS NULL",
        "INSERT INTO session_memory_injections (id, session_id, message_id, memory_id, relevance_score) "
        "SELECT %s, %s, %s, %s, %s FROM sessions WHERE id = %s AND deleted_at IS NULL AND user_id = %s",
        "INSERT INTO session_memory_injections (id, session_id, message_id, memory_id, relevance_score) "
        "SELECT %s, %s, %s, %s, %s FROM sessions WHERE id = %s AND deleted_at IS NULL AND namespace = %s",
        "INSERT INTO session_memory_injections (id, session_id, message_id, memory_id, relevance_score) "
        "SELECT %s, %s, %s, %s, %s FROM sessions WHERE id = %s AND deleted_at IS NULL AND user_id = %s AND namespace = %s",
    )

    @staticmethod
    def _scope_index(user_id: str | None, namespace: str | None) -> int:
        if user_id is not None and namespace is not None:
            return 3
        if user_id is not None:
            return 1
        if namespace is not None:
            return 2
        return 0

    @classmethod
    def _scope_params(cls, session_id: str, user_id: str | None, namespace: str | None) -> tuple[Any, ...]:
        params: list[Any] = [session_id]
        if user_id is not None:
            params.append(user_id)
        if namespace is not None:
            params.append(namespace)
        return tuple(params)

    async def _scoped_session_present(
        self,
        cursor: Any,
        session_id: str,
        user_id: str | None,
        namespace: str | None,
    ) -> bool:
        index = self._scope_index(user_id, namespace)
        await cursor.execute(self._CHECK_SQLS[index], self._scope_params(session_id, user_id, namespace))
        return await cursor.fetchone() is not None

    async def add_memory_injections(
        self,
        tx: Transaction,
        *,
        session_id: str,
        message_id: Any,
        memory_ids: Sequence[str],
        user_id: str | None = None,
        namespace: str | None = None,
    ) -> None:
        if not memory_ids:
            return
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        # The batch is all-or-nothing: each row is a fenced INSERT ... SELECT
        # that reads the live (scoped) session in the same statement, and a
        # SessionNotFound raised below propagates out of the caller's
        # transactional() block, which rolls back every insert in the batch.
        # The statement is one of the four static templates above; every
        # caller value is appended to its bound parameter list — the four
        # inserted values, then the session id for the fence, then the
        # optional owner/namespace scopes.
        index = self._scope_index(user_id, namespace)
        inject_sql = self._INJECT_SQLS[index]
        scope_tail = self._scope_params(session_id, user_id, namespace)[1:]
        async with conn.cursor() as cursor:
            saw_zero = False
            reported = True
            for i, memory_id in enumerate(memory_ids):
                await cursor.execute(
                    inject_sql,
                    (uuid.uuid4().hex, session_id, message_id, memory_id, 0.9 - (i * 0.1), session_id, *scope_tail),
                )
                rowcount = int(getattr(cursor, "rowcount", -1))
                if rowcount < 0:
                    reported = False
                elif rowcount == 0:
                    saw_zero = True
            # One check for the whole batch — no per-row SELECT. A fenced
            # insert affects zero rows iff the live scoped session is absent,
            # so any reported zero is a definitive global/scoped miss. A
            # negative (unreported) count falls back to a single scoped
            # existence check.
            if reported:
                if saw_zero:
                    raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")
            elif not await self._scoped_session_present(cursor, session_id, user_id, namespace):
                raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

    async def update_metrics(
        self,
        tx: Transaction,
        *,
        session_id: str,
        user_id: str,
        namespace: str,
        tokens_used: int,
    ) -> None:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            # The counter advances exactly as the SQLite reference does:
            # message_count by 2 for one completed turn (the user message plus
            # the assistant reply) and total_tokens by the bound turn count.
            await cursor.execute(
                "UPDATE sessions SET message_count = message_count + 2, total_tokens = total_tokens + %s, "
                "last_activity = NOW(6) WHERE id = %s AND user_id = %s AND namespace = %s AND deleted_at IS NULL",
                (tokens_used, session_id, user_id, namespace),
            )
            affected = int(getattr(cursor, "rowcount", -1))
            if affected > 0:
                return
            if affected == 0 or not await self._scoped_session_present(cursor, session_id, user_id, namespace):
                raise SessionNotFound(f"session {session_id!r} is not a live session for this owner/namespace")

    # ── history and deletion ────────────────────────────────────────────────

    async def fetch_history(self, tx: Transaction, session_id: str, limit: int, offset: int) -> tuple[list[Row], int]:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            rows = await self._fetch_all(
                cursor,
                "SELECT role, content, timestamp, model FROM session_messages "
                "WHERE session_id = %s AND deleted_at IS NULL ORDER BY timestamp ASC, id ASC LIMIT %s OFFSET %s",
                (session_id, limit, offset),
            )
            total = await self._fetch_val(
                cursor,
                "SELECT COUNT(*) FROM session_messages WHERE session_id = %s AND deleted_at IS NULL",
                (session_id,),
            )
        return rows, int(total or 0)

    async def delete_session(self, tx: Transaction, session_id: str, user_id: str, namespace: str) -> bool:
        from mnemos.persistence.mysql import _mysql_tx

        conn = _mysql_tx(tx).conn
        async with conn.cursor() as cursor:
            await cursor.execute(
                "DELETE FROM sessions WHERE id = %s AND user_id = %s AND namespace = %s AND deleted_at IS NULL",
                (session_id, user_id, namespace),
            )
            return int(getattr(cursor, "rowcount", 0)) > 0


class MariadbSessionsRepository(MysqlSessionsRepository):
    """MariaDB end of the session contract.

    MariaDB is wire-compatible with MySQL and the session SQL is identical on
    both engines, so the whole implementation is inherited and the only
    difference is ``backend_name`` (which the contract suite and the health
    snapshot report).
    """

    backend_name = "mariadb"


__all__ = [
    "MariadbSessionsRepository",
    "MysqlSessionsRepository",
]
