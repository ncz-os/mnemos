"""Contract: ``get_latest_audit_entry`` breaks a signed_at tie by entry_id DESC.

Entry ids are time-ordered UUIDs, so when two entries for one memory share a
``signed_at`` value the head is the one with the larger ``entry_id``. MySQL and
the Db2 batch read already order ``signed_at DESC, entry_id DESC``; the Db2
single-row read must match.

* The fake-cursor arm runs everywhere and fails against a statement that
  orders by ``signed_at`` alone.
* The live Db2 arm runs only when ``MNEMOS_TEST_DB2_DSN`` is set and skips with
  a reason naming the variable otherwise.
"""

from __future__ import annotations

import os
import re
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from mnemos.persistence.db2 import Db2AuditChainRepository

DB2_DSN_ENV = "MNEMOS_TEST_DB2_DSN"
_NS = uuid.UUID("0d2b6a52-6f0e-4d6d-8d3c-5a4f4b0e7c11")


class _Cursor:
    description = [(c,) for c in ("ENTRY_ID", "MEMORY_ID")]

    def __init__(self, log: list[tuple[str, Any]]) -> None:
        self.log = log

    def execute(self, sql: str, params: Any = None) -> None:
        self.log.append((re.sub(r"\s+", " ", sql).strip(), params))

    def fetchone(self) -> Any:
        return (b"e", b"m")

    def close(self) -> None:
        return None


class _Conn:
    def __init__(self) -> None:
        self.log: list[tuple[str, Any]] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self.log)


@pytest.mark.asyncio
async def test_db2_latest_entry_statement_orders_by_entry_id_tiebreak() -> None:
    conn = _Conn()
    tx = SimpleNamespace(conn=conn)
    row = await Db2AuditChainRepository().get_latest_audit_entry(tx, b"m" * 16)
    assert row == {"entry_id": b"e", "memory_id": b"m"}
    ((sql, params),) = conn.log
    assert params == (b"m" * 16,)
    assert "ORDER BY signed_at DESC, entry_id DESC" in sql
    assert "FETCH FIRST 1 ROWS ONLY" in sql
    assert "ROWNUM" not in sql and ":memory_id" not in sql


@pytest.mark.asyncio
async def test_db2_live_equal_signed_at_returns_largest_entry_id() -> None:
    dsn = os.environ.get(DB2_DSN_ENV) or os.environ.get(DB2_DSN_ENV.replace("_DSN", ""))
    if not dsn:
        pytest.skip(f"db2 backend not configured - set {DB2_DSN_ENV} to a live database to run this arm")
    from mnemos.persistence.db2 import Db2Backend, create_db2_pool
    from mnemos.persistence.oracle_helpers import _call
    from mnemos.persistence.schema import read_db2_embedding_column_dim
    from tests.persistence._embedding_dim import provisioned_settings

    pool = await create_db2_pool(dsn)
    async with pool.acquire() as conn:
        width = await read_db2_embedding_column_dim(conn)
    backend = Db2Backend(pool, provisioned_settings(width, db2_dialect="compat"))
    await backend.open()
    memory_id = uuid.uuid5(_NS, "latest-order").bytes
    stamp = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc)

    async def _cleanup() -> None:
        async with backend.transactional() as tx:
            cur = await _call(tx.conn.cursor)
            try:
                await _call(cur.execute, "DELETE FROM memory_audit_chain WHERE memory_id = ?", (memory_id,))
                await _call(tx.conn.commit)
            finally:
                await _call(cur.close)

    try:
        await _cleanup()
        ids = sorted(uuid.uuid5(_NS, f"entry-{i}").bytes for i in range(3))
        async with backend.transactional() as tx:
            # Insert the largest id first so insertion order cannot explain the result.
            for entry_id in reversed(ids):
                await backend.audit_chain.insert_audit_entry(
                    tx,
                    entry_id=entry_id,
                    memory_id=memory_id,
                    prev_entry_id=None,
                    prev_entry_hash=None,
                    op="create",
                    payload_hash=b"\x01" * 32,
                    writer_id="contract",
                    writer_pubkey=b"\x02" * 32,
                    signature=b"\x03" * 64,
                    signed_at=stamp,
                )
        async with backend.transactional() as tx:
            row = await backend.audit_chain.get_latest_audit_entry(tx, memory_id)
        assert row is not None and bytes(row["entry_id"]) == ids[-1]
    finally:
        try:
            await _cleanup()
        finally:
            try:
                await backend.close()
            except Exception:  # noqa: BLE001
                pass
