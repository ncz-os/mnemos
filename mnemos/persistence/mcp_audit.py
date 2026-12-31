"""Database writers for redacted MCP tool-call records."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from mnemos.persistence.base import MCP_AUDIT_OUTCOMES, MCPAuditRepository, PersistenceCapabilityBase
from mnemos.persistence.worker_lifecycle import _Ops

_SQLITE_INSERT = """
    INSERT INTO mcp_audit_log
        (id, caller_user_id, role, tool, parameter_shape, outcome, error_class, created_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
"""


def _json(value: dict[str, Any]) -> str:
    return json.dumps(value, default=str, separators=(",", ":"))


def _write_sqlite_file(path: Path, params: tuple[Any, ...]) -> None:
    uri = path.absolute().as_uri() + "?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, timeout=0.1)) as conn, conn:
        conn.execute(_SQLITE_INSERT, params)


class MCPAuditWriter(MCPAuditRepository):
    def __init__(
        self,
        backend: PersistenceCapabilityBase,
        dialect: Literal["sqlite", "postgres", "mysql", "oracle", "db2"],
        *,
        sqlite_path: Path | None = None,
    ) -> None:
        self._backend = backend
        self._dialect = dialect
        self._sqlite_path = sqlite_path

    async def write(
        self,
        *,
        caller_user_id: str,
        role: str,
        tool: str,
        parameter_shape: dict[str, Any],
        outcome: str,
        error_class: str | None = None,
    ) -> None:
        if outcome not in MCP_AUDIT_OUTCOMES:
            raise ValueError(f"invalid mcp_audit_log outcome {outcome!r}")

        fields = (caller_user_id, role, tool, _json(parameter_shape), outcome, error_class)
        if self._dialect == "sqlite":
            params = (str(uuid4()), *fields, datetime.now(timezone.utc).isoformat())
            if self._sqlite_path is not None:
                # Keep the audit write's lock wait independent of store transactions.
                await asyncio.to_thread(_write_sqlite_file, self._sqlite_path, params)
            else:
                async with self._backend.transactional() as tx:
                    await _Ops(tx, "sqlite").execute(_SQLITE_INSERT, *params)
            return

        async with self._backend.transactional() as tx:
            ops = _Ops(tx, self._dialect)
            if self._dialect == "postgres":
                await ops.execute(
                    """
                    INSERT INTO mcp_audit_log (caller_user_id, role, tool, parameter_shape, outcome, error_class)
                    VALUES (?, ?, ?, ?::jsonb, ?, ?)
                    """,
                    *fields,
                )
            elif self._dialect == "mysql":
                await ops.execute(
                    """
                    INSERT INTO mcp_audit_log (id, caller_user_id, `role`, tool, parameter_shape, outcome, error_class)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    str(uuid4()),
                    *fields,
                )
            else:
                await ops.execute(
                    "INSERT INTO mcp_audit_log (id, tool_name, request, response) VALUES (?, ?, ?, ?)",
                    str(uuid4()),
                    tool,
                    _json({"caller_user_id": caller_user_id, "role": role, "parameter_shape": parameter_shape}),
                    _json({"outcome": outcome, "error_class": error_class}),
                )


async def ensure_mysql_mcp_audit_schema(conn: Any, directory: str) -> None:
    path = Path(__file__).resolve().parents[1] / "db_migrations" / directory / "0106_mcp_audit_log.sql"
    async with conn.cursor() as cursor:
        await cursor.execute(path.read_text(encoding="utf-8"))
